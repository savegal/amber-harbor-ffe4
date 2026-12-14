"""Exercise real inbox dispatch/requeue with equal-second Telegram requests.

Uses temporary SQLite by default; CHANNEL_ADMIN_TEST_DATABASE_URL selects an
isolated test database. No polling or Telegram requests are performed.
"""
from __future__ import annotations

import asyncio
import sys
from datetime import timedelta, datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import check_admin_worker_attribution as fixture
from sqlalchemy import delete, select

app, db = fixture.app, fixture.db


async def noop(*args, **kwargs):
    pass


app._background_updates = noop
app._evaluate_offer_lead_milestone = noop
app._schedule_traffic_quality_check = lambda *args, **kwargs: None


def enqueue(case, url, update_id, *, at=fixture.BASE):
    event_id, created = app._enqueue_lead_ingest_once_sync(
        case[0], url, url.rsplit("+", 1)[-1], 4242, at,
        telegram_update_id=update_id,
        invite_metadata={"creator_tg_id": 7001 if url != case[3] else 9000 + fixture.SCENE_ID,
                         "creator_is_bot": False},
    )
    assert created
    return event_id


def apply_next(event_id):
    payloads = app._claim_lead_ingest_batch_sync(20)
    assert [row["id"] for row in payloads] == [event_id], payloads
    asyncio.run(app._apply_lead_ingest_event(payloads[0]))
    with db.session() as s:
        assert s.get(db.LeadIngestEvent, event_id).status == "done"
    return payloads[0]


def quarantine(event_id):
    payloads = app._claim_lead_ingest_batch_sync(20)
    assert [row["id"] for row in payloads] == [event_id]
    assert app._retry_lead_ingest_sync(
        event_id, app.CFG.LEAD_INGEST_MAX_ATTEMPTS - 1, "test quarantine")


def requeue(event_id):
    # Same state changes as the supported requeue_failed_leads command.
    with db.session() as s, s.begin():
        row = s.get(db.LeadIngestEvent, event_id)
        assert row.status == "failed"
        row.status, row.attempts = "pending", 0
        row.next_attempt_at = row.claimed_at = row.processed_at = None


def replay_old(*, old_is_worker=False, legacy=False, archive=False, upgrade=False):
    case = fixture.scene()
    external = "https://t.me/+ExternalQuarantine"
    old_url, new_url = (case[3], external) if old_is_worker else (external, case[3])
    old = enqueue(case, old_url, None if legacy else 1001)
    quarantine(old)
    newer = enqueue(case, new_url, None if legacy else 1002)
    apply_next(newer)
    if upgrade:
        # Simulate done deliveries made before this fix existed.
        with db.session() as s, s.begin():
            s.execute(delete(db.LeadAttributionCursor).where(
                db.LeadAttributionCursor.source_channel_id == case[0]))
    if archive:
        with db.session() as s, s.begin():
            s.get(db.LeadIngestEvent, newer).processed_at = datetime.now(timezone.utc) - timedelta(
                days=app.CFG.LEAD_INGEST_RETENTION_DAYS + 1)
        assert app._cleanup_processed_lead_ingest_sync() == 1
        with db.session() as s:
            assert s.get(db.LeadIngestEvent, newer) is None
            assert s.scalar(select(db.JoinRequestFact).where(
                db.JoinRequestFact.source_event_id == newer)) is not None
    before = fixture.core_projection(case)
    requeue(old)
    apply_next(old)
    assert fixture.core_projection(case) == before, "Old replay changed leads/intersections"
    assert fixture.state(case)[:2] == ((0, 0) if old_is_worker else (1, 1))


def equal_second_and_replay():
    case = fixture.scene()
    first = enqueue(case, case[3], 2001)
    payload = apply_next(first)
    # Core transaction committed, completion not committed: reapplying must
    # not alter the unique lead, its rate/date or intersection history.
    before = fixture.core_projection(case)
    with db.session() as s, s.begin():
        s.get(db.LeadIngestEvent, first).status = "processing"
    asyncio.run(app._apply_lead_ingest_event(payload))
    assert fixture.core_projection(case) == before
    repeat = enqueue(case, case[3], 2003)
    apply_next(repeat)
    late = enqueue(case, "https://t.me/+DelayedExternal", 2002)
    apply_next(late)
    assert fixture.core_projection(case) == before, "Same-link observation lost its ordering cursor"
    latest = enqueue(case, "https://t.me/+NewestExternal", 2004)
    apply_next(latest)
    assert fixture.state(case)[:2] == (0, 0)
    back = enqueue(case, case[3], 2005)
    apply_next(back)
    assert fixture.state(case)[:2] == (1, 1)


def newer_failed_does_not_block_recovery():
    case = fixture.scene()
    old = enqueue(case, case[3], 3001)
    quarantine(old)
    newer = enqueue(case, "https://t.me/+StillFailedExternal", 3002)
    quarantine(newer)
    requeue(old)
    apply_next(old)
    assert fixture.state(case)[:2] == (1, 1)
    requeue(newer)
    apply_next(newer)
    assert fixture.state(case)[:2] == (0, 0)


def existing_schema_upgrade():
    case = fixture.scene()
    event_id = enqueue(case, case[3], None)
    # A real upgrade adds the column/table without replacing existing facts.
    with db.engine.begin() as connection:
        connection.exec_driver_sql("ALTER TABLE lead_ingest_events DROP COLUMN telegram_update_id")
        connection.exec_driver_sql("DROP TABLE lead_attribution_cursors")
    db._SCHEMA_READY = False
    db.ensure_schema()
    with db.session() as s:
        row = s.get(db.LeadIngestEvent, event_id)
        assert row.invite_link == case[3] and row.telegram_update_id is None
    apply_next(event_id)
    assert fixture.state(case)[:2] == (1, 1)


def main():
    db.ensure_schema()
    existing_schema_upgrade()
    print("OK existing schema migration preserves requests")
    for kwargs in ({}, {"old_is_worker": True}, {"legacy": True},
                   {"archive": True}, {"upgrade": True}):
        replay_old(**kwargs)
        print(f"OK quarantine/requeue {kwargs}")
    equal_second_and_replay()
    print("OK same-second transitions, same-link checkpoint, replay after commit")
    newer_failed_does_not_block_recovery()
    print("OK failed newer events allow recovery; successful newer events take ownership")
    db.engine.dispose()
    fixture.scratch.cleanup()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
