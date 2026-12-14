"""Isolated acceptance checks for worker/admin request attribution.

No bot polling or Telegram methods are called. Defaults to a temporary SQLite
database; CHANNEL_ADMIN_TEST_DATABASE_URL may point to an isolated test server.
"""
from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
scratch = TemporaryDirectory(prefix="statbot_admin_worker_")
os.environ["DATABASE_URL"] = (os.environ.get("CHANNEL_ADMIN_TEST_DATABASE_URL") or
    "sqlite:///" + (Path(scratch.name) / "check.db").as_posix())
os.environ["APP_ENV"] = "development"
os.environ["BOT_TOKEN"] = "123456:TESTTOKEN"
os.environ["ADMIN_IDS"] = "1"

import app  # noqa: E402
import channel_admin_service as admins  # noqa: E402
import db  # noqa: E402
from request_history import archive_request_events_tx, request_facts  # noqa: E402
from sqlalchemy import delete, func, select  # noqa: E402
from stats_service import build_worker_total_snapshot  # noqa: E402


BASE = datetime(2026, 9, 29, 10, 0, tzinfo=timezone.utc)
ADMIN_ID = 7001
MASKED = "https://t.me/+…"
UPDATE_ID = 1000
SCENE_ID = 0


def scene():
    global SCENE_ID
    SCENE_ID += 1
    channel_id = -10099000 - SCENE_ID
    code = f"WorkerAttribution{SCENE_ID}"
    url = "https://t.me/+" + code
    with db.session() as s, s.begin():
        worker = db.Worker(tg_id=9000 + SCENE_ID, username=code,
                           display_name=code, is_approved=True, is_blocked=False)
        offer = db.Offer(title=code, channel_id=channel_id, description="Test",
                         start_at=BASE - timedelta(hours=1), price_uah=100,
                         is_open=True, auto_start_queued=False)
        s.add_all([worker, offer])
        s.flush()
        s.add(db.WorkerOfferLink(offer_id=offer.id, worker_id=worker.id,
                                invite_link=url, invite_code=code, is_active=True,
                                link_name="Worker link"))
        return channel_id, int(offer.id), int(worker.id), url, code


def core_projection(case):
    with db.session() as s:
        leads = s.execute(select(
            db.Lead.id, db.Lead.offer_id, db.Lead.worker_id, db.Lead.user_tg_id,
            db.Lead.invited_by_link, db.Lead.invited_by_code,
            db.Lead.created_at, db.Lead.attribution_observed_at,
            db.Lead.worker_price_uah, db.Lead.language_code,
        ).where(db.Lead.offer_id == case[1]).order_by(db.Lead.id)).all()
        history = s.execute(select(
            db.LeadAttributionEvent.id, db.LeadAttributionEvent.user_tg_id,
            db.LeadAttributionEvent.previous_offer_id,
            db.LeadAttributionEvent.previous_worker_id,
            db.LeadAttributionEvent.previous_invite_link,
            db.LeadAttributionEvent.new_offer_id,
            db.LeadAttributionEvent.new_worker_id,
            db.LeadAttributionEvent.new_invite_link,
            db.LeadAttributionEvent.attribution_kind,
            db.LeadAttributionEvent.occurred_at,
        ).where(db.LeadAttributionEvent.source_channel_id == case[0]).order_by(
            db.LeadAttributionEvent.id)).all()
        return tuple(map(tuple, leads)), tuple(map(tuple, history))


def receive(case, user_id: int, url: str, code: str, seconds: int,
            creator: int | None = None, *, replay_core: bool = True):
    global UPDATE_ID
    UPDATE_ID += 1
    metadata = ({"creator_tg_id": creator, "creator_name": f"Admin {creator}",
                 "creator_is_bot": False} if creator is not None else {})
    at = BASE + timedelta(seconds=seconds)
    inbox_id, created = app._enqueue_lead_ingest_once_sync(
        case[0], url, code, user_id, at,
        telegram_update_id=UPDATE_ID, invite_metadata=metadata)
    assert created
    with db.session() as s, s.begin():
        s.get(db.LeadIngestEvent, inbox_id).status = "processing"
    result = app._process_lead_sync(case[0], url, code, user_id, at,
                                    ingest_event_id=inbox_id, telegram_update_id=UPDATE_ID,
                                    raise_on_failure=True)
    if replay_core:
        # Model a process crash after core commit, before inbox completion.
        # No later event for this person has been enqueued or processed.
        before = core_projection(case)
        with db.session() as s:
            unfinished = s.scalars(select(db.LeadIngestEvent.id).where(
                db.LeadIngestEvent.source_channel_id == case[0],
                db.LeadIngestEvent.user_tg_id == user_id,
                db.LeadIngestEvent.status.in_(("pending", "processing")))).all()
            assert unfinished == [inbox_id], unfinished
        result = app._process_lead_sync(case[0], url, code, user_id, at,
                                        ingest_event_id=inbox_id, telegram_update_id=UPDATE_ID,
                                        raise_on_failure=True)
        assert core_projection(case) == before, (
            "Replaying the same processing inbox row changed attribution", inbox_id)
    app._complete_lead_ingest_sync(inbox_id, result[0] if result else None)
    return inbox_id


def state(case):
    with db.session() as s:
        snapshot = build_worker_total_snapshot(s, case[2])
        overlap = app._get_offer_link_overlap_rows(s, case[1], per_page=10)
        rows = overlap["rows"]
        link = next(row for row in rows if row["invite_link"] == case[3])
        leads = int(s.scalar(select(func.count(db.Lead.id)).where(
            db.Lead.offer_id == case[1])) or 0)
        issued = s.scalars(select(db.WorkerOfferLink).where(
            db.WorkerOfferLink.offer_id == case[1],
            db.WorkerOfferLink.worker_id == case[2])).all()
        worker_links = app._build_offer_link_attribution_snapshot(
            s, offer_id=case[1], worker_id=case[2], links_all=issued)
        assert worker_links["current_total"] == int(snapshot["lead_count"])
        assert worker_links["counts_by_link"].get(case[3], 0) == int(snapshot["lead_count"])
        assert overlap["links_current_total"] == overlap["current_total"] == leads
        issued_urls = set(s.scalars(select(db.WorkerOfferLink.invite_link).where(
            db.WorkerOfferLink.offer_id == case[1])).all())
        assert {row["invite_link"] for row in rows} == issued_urls, rows
        worker = s.get(db.Worker, case[2])
    worker_view = app._render_offer_links(None, worker, case[1], force_refresh=True)
    assert f"Заявок: *{int(snapshot['lead_count'])}*" in worker_view["text"], worker_view
    assert case[3] in worker_view["text"]
    report = admins.project_report(case[1])
    return leads, int(snapshot["lead_count"]), link, report


def current(report, kind: str, source_id: int) -> int:
    return sum(int(row["current"]) for row in report["sources"]
               if row["kind"] == kind and row["id"] == source_id)


def assert_screen_summaries(case, *, credited: int, incoming: int, outgoing: int):
    with db.session() as s:
        rows = app._get_offer_worker_overlap_rows(s, case[1])["rows"]
        row = next(item for item in rows if item["worker_id"] == case[2])
        assert (row["current_leads"], row["incoming_users"], row["outgoing_users"]) == (
            credited, incoming, outgoing), row
        summary = app._get_offer_audience_overlap_summary(s, case[1], case[0])
        assert (summary["incoming_users"], summary["outgoing_users"]) == (
            incoming, outgoing), summary


def exact_return_late_and_archive():
    case = scene()
    user = 101
    receive(case, user, case[3], case[4], 0)
    receive(case, user, "https://t.me/+AdminExact", "AdminExact", 2, ADMIN_ID)
    leads, count, link, report = state(case)
    assert (leads, count) == (0, 0), (leads, count)
    assert current(report, "admin", ADMIN_ID) == 1, report
    outgoing_after_admin = int(link["outgoing_users"])
    assert_screen_summaries(case, credited=0, incoming=0, outgoing=1)
    receive(case, user, case[3], case[4], 4)
    receive(case, user, case[3], case[4], 6)
    receive(case, user, "https://t.me/+AdminLate", "AdminLate", 3, ADMIN_ID)
    leads, count, link, report = state(case)
    assert (leads, count) == (1, 1), (leads, count)
    assert current(report, "worker", case[2]) == 1, report
    assert report["audience"] == 1 and report["source_crossings"] == 1, report
    assert_screen_summaries(case, credited=1, incoming=1, outgoing=1)
    last_update = UPDATE_ID
    with db.session() as s, s.begin():
        ids = s.scalars(select(db.LeadIngestEvent.id).where(
            db.LeadIngestEvent.source_channel_id == case[0])).all()
        archive_request_events_tx(s, ids)
        s.execute(delete(db.LeadIngestEvent).where(db.LeadIngestEvent.id.in_(ids)))
    with db.session() as s:
        facts = request_facts()
        assert int(s.scalar(select(func.count()).select_from(facts).where(
            facts.c.source_channel_id == case[0])) or 0) == 5
    archived = state(case)
    assert archived[:2] == (1, 1)
    assert archived[3]["events"] == report["events"] == 5
    duplicate_id, created = app._enqueue_lead_ingest_once_sync(
        case[0], "https://t.me/+AdminLate", "AdminLate", user,
        BASE + timedelta(seconds=3), telegram_update_id=last_update,
        invite_metadata={"creator_tg_id": ADMIN_ID, "creator_is_bot": False})
    assert duplicate_id in ids and created is False
    assert state(case)[3]["events"] == 5
    assert outgoing_after_admin == 1, link
    assert (archived[2]["outgoing_users"], archived[2]["incoming_users"]) == (1, 1), archived[2]


def equal_second_worker_to_worker_predecessor():
    case = scene()
    second_url = "https://t.me/+SecondWorkerSameSecond"
    second_code = "SecondWorkerSameSecond"
    with db.session() as s, s.begin():
        worker = db.Worker(tg_id=19001, username=second_code,
                           display_name=second_code, is_approved=True, is_blocked=False)
        s.add(worker)
        s.flush()
        second_worker_id = int(worker.id)
        s.add(db.WorkerOfferLink(offer_id=case[1], worker_id=second_worker_id,
                                invite_link=second_url, invite_code=second_code,
                                is_active=True, link_name="Second worker"))
    receive(case, 106, "https://t.me/+AdminBeforeWorkers", "AdminBeforeWorkers", 0, ADMIN_ID)
    receive(case, 106, case[3], case[4], 0)
    receive(case, 106, second_url, second_code, 0)
    with db.session() as s:
        latest = s.scalar(select(db.LeadAttributionEvent).where(
            db.LeadAttributionEvent.user_tg_id == 106).order_by(
            db.LeadAttributionEvent.id.desc()).limit(1))
        assert (latest.previous_worker_id, latest.previous_invite_link) == (
            case[2], case[3]), (latest.previous_worker_id, latest.previous_invite_link)
        assert latest.new_worker_id == second_worker_id
        assert int(build_worker_total_snapshot(s, second_worker_id)["lead_count"]) == 1
        event_count = int(s.scalar(select(func.count(db.LeadAttributionEvent.id)).where(
            db.LeadAttributionEvent.user_tg_id == 106)) or 0)
    receive(case, 106, second_url, second_code, 0)
    repeated_update = UPDATE_ID
    with db.session() as s:
        assert int(s.scalar(select(func.count(db.LeadAttributionEvent.id)).where(
            db.LeadAttributionEvent.user_tg_id == 106)) or 0) == event_count
    duplicate_id, created = app._enqueue_lead_ingest_once_sync(
        case[0], second_url, second_code, 106, BASE,
        telegram_update_id=repeated_update)
    assert created is False
    with db.session() as s:
        assert s.get(db.LeadIngestEvent, duplicate_id).status == "done"
    leads, count, link, report = state(case)
    assert (leads, count) == (1, 0)
    assert current(report, "worker", second_worker_id) == 1, report
    assert (link["incoming_users"], link["outgoing_users"]) == (1, 1), link


def masked_known_creator():
    case = scene()
    receive(case, 102, case[3], case[4], 0)
    receive(case, 102, MASKED, "", 2, ADMIN_ID)
    leads, count, link, report = state(case)
    assert (leads, count) == (0, 0)
    assert current(report, "admin", ADMIN_ID) == 1, report
    assert (report["hidden_events"], report["source_crossings"],
            report["link_crossings"]) == (1, 1, 0), report
    assert link["outgoing_users"] == 1, link
    assert_screen_summaries(case, credited=0, incoming=0, outgoing=1)


def masked_unknown_creator():
    case = scene()
    receive(case, 103, case[3], case[4], 0)
    receive(case, 103, MASKED, "", 2)
    leads, count, link, report = state(case)
    assert (leads, count) == (0, 0)
    assert (report["current_unknown"], report["unknown_events"],
            report["source_crossings"]) == (1, 1, 0), report
    assert not any(row["kind"] == "admin" for row in report["sources"]), report
    assert link["outgoing_users"] == 1, link
    assert_screen_summaries(case, credited=0, incoming=0, outgoing=1)


def equal_second_new_admin_request():
    case = scene()
    receive(case, 104, "https://t.me/+AdminSameSecond", "AdminSameSecond", 0, ADMIN_ID)
    receive(case, 104, case[3], case[4], 0)
    receive(case, 104, "https://t.me/+AdminSameSecond", "AdminSameSecond", 0, ADMIN_ID)
    leads, count, link, report = state(case)
    assert current(report, "admin", ADMIN_ID) == 1, report
    assert (leads, count) == (0, 0), (
        "Newest distinct Telegram update uses the admin link, but worker still owns the lead",
        leads, count, link)


def external_to_external_history():
    case = scene()
    first = "https://t.me/+AdminHistoryA"
    second = "https://t.me/+AdminHistoryB"
    receive(case, 105, first, "AdminHistoryA", 0, ADMIN_ID)
    receive(case, 105, second, "AdminHistoryB", 2, ADMIN_ID + 1)
    with db.session() as s:
        events = s.scalars(select(db.LeadAttributionEvent).where(
            db.LeadAttributionEvent.user_tg_id == 105).order_by(
            db.LeadAttributionEvent.id)).all()
        assert len(events) == 2
        assert events[1].previous_invite_link == first, (
            "External-to-external event loses the preceding source",
            events[1].previous_invite_link, events[1].new_invite_link)


def processing_replay_then_done_and_archive_duplicate():
    case = scene()
    user = 107
    steps = (
        ("https://t.me/+ReplayAdmin", "ReplayAdmin", 0, ADMIN_ID),
        (case[3], case[4], 0, None),
        ("https://t.me/+ReplayAdmin", "ReplayAdmin", 0, ADMIN_ID),
        (case[3], case[4], 0, None),
        (MASKED, "", 2, ADMIN_ID),
    )
    for step_number, (url, code, seconds, creator) in enumerate(steps, start=1):
        inbox_id = receive(case, user, url, code, seconds, creator)
        original_update = UPDATE_ID
        before = core_projection(case)
        report_before = admins.project_report(case[1])
        metadata = ({"creator_tg_id": creator, "creator_name": f"Admin {creator}",
                     "creator_is_bot": False} if creator is not None else {})
        duplicate_id, created = app._enqueue_lead_ingest_once_sync(
            case[0], url, code, user, BASE + timedelta(seconds=seconds),
            telegram_update_id=original_update, invite_metadata=metadata)
        assert (duplicate_id, created) == (inbox_id, False)
        with db.session() as s, s.begin():
            assert s.get(db.LeadIngestEvent, inbox_id).status == "done"
            archive_request_events_tx(s, [inbox_id])
            s.execute(delete(db.LeadIngestEvent).where(db.LeadIngestEvent.id == inbox_id))
        duplicate_id, created = app._enqueue_lead_ingest_once_sync(
            case[0], url, code, user, BASE + timedelta(seconds=seconds),
            telegram_update_id=original_update, invite_metadata=metadata)
        assert (duplicate_id, created) == (inbox_id, False)
        assert core_projection(case) == before
        report_after = admins.project_report(case[1])
        for key in ("events", "audience", "source_crossings", "link_crossings",
                    "sources", "links", "current_unknown"):
            assert report_after[key] == report_before[key], (key, report_after[key], report_before[key])
        with db.session() as s:
            assert s.get(db.LeadIngestEvent, inbox_id) is None
            facts = request_facts()
            assert int(s.scalar(select(func.count()).select_from(facts).where(
                facts.c.source_channel_id == case[0])) or 0) == step_number
    leads, count, link, report = state(case)
    assert (leads, count) == (0, 0)
    assert current(report, "admin", ADMIN_ID) == 1
    assert (link["outgoing_users"], link["incoming_users"]) == (1, 1)


def exceeded_limit_removes_prior_worker_history():
    case = scene()
    limited_url = "https://t.me/+LimitedWorkerHistory"
    limited_code = "LimitedWorkerHistory"
    with db.session() as s, s.begin():
        limited = db.Worker(tg_id=19002, username=limited_code,
                            display_name=limited_code, is_approved=True, is_blocked=False)
        s.add(limited)
        s.flush()
        limited_id = int(limited.id)
        s.add(db.WorkerOfferLink(offer_id=case[1], worker_id=limited_id,
                                invite_link=limited_url, invite_code=limited_code,
                                is_active=True, link_name="Limited worker"))
        s.flush()
        app._set_worker_global_lead_limit_tx(s, limited_id, 1)
    receive(case, 108, limited_url, limited_code, 0)
    receive(case, 109, case[3], case[4], 1)
    receive(case, 109, limited_url, limited_code, 2)
    with db.session() as s:
        assert int(build_worker_total_snapshot(s, case[2])["lead_count"]) == 0
        assert int(build_worker_total_snapshot(s, limited_id)["lead_count"]) == 1
        overflow = s.scalar(select(db.LeadAttributionEvent).where(
            db.LeadAttributionEvent.user_tg_id == 109,
            db.LeadAttributionEvent.source_channel_id == case[0]).order_by(
            db.LeadAttributionEvent.id.desc()).limit(1))
        assert overflow.attribution_kind == "limit_exceeded"
        assert (overflow.previous_worker_id, overflow.new_worker_id) == (case[2], limited_id)
        workers = {row["worker_id"]: row for row in app._get_offer_worker_overlap_rows(
            s, case[1])["rows"]}
        links = {row["invite_link"]: row for row in app._get_offer_link_overlap_rows(
            s, case[1], per_page=10)["rows"]}
        summary = app._get_offer_audience_overlap_summary(s, case[1], case[0])
        assert workers[limited_id]["incoming_users"] == links[limited_url]["incoming_users"] == 0
        observed = (workers[case[2]]["outgoing_users"], links[case[3]]["outgoing_users"],
                    summary["outgoing_users"])
        assert observed == (1, 1, 1), (
            "The limit rejection removes W1's lead but disappears from outgoing history", observed)


def concurrent_request_during_link_screen_read():
    """A PostgreSQL writer cannot split a link screen across two DB states."""
    case = scene()
    with db.session() as s:
        worker = s.get(db.Worker, case[2])
    original_switch = app._transition_automation_enabled_tx
    written = False

    def switch_and_receive(s):
        nonlocal written
        enabled = original_switch(s)
        if not written:
            written = True
            # The screen already read its Offer. Ingest commits on a separate
            # connection before it reads the per-link counts and total.
            receive(case, 110, case[3], case[4], 0)
        return enabled

    app._transition_automation_enabled_tx = switch_and_receive
    try:
        first = app._render_offer_links(None, worker, case[1], force_refresh=True)
    finally:
        app._transition_automation_enabled_tx = original_switch
    assert written
    assert first["total_leads"] == 0, first
    assert "Заявок: *0*" in first["text"], first
    second = app._render_offer_links(None, worker, case[1], force_refresh=True,
                                     show_refresh_delta=True)
    assert second["total_leads"] == 1, second
    assert "Заявок: *1* `(+1)`" in second["text"], second
    assert state(case)[:2] == (1, 1)


def main() -> int:
    db.ensure_schema()
    failures = []
    checks = [exact_return_late_and_archive, masked_known_creator,
              masked_unknown_creator, equal_second_new_admin_request,
              external_to_external_history, equal_second_worker_to_worker_predecessor,
              processing_replay_then_done_and_archive_duplicate,
              exceeded_limit_removes_prior_worker_history]
    if db.engine.dialect.name == "postgresql":
        checks.append(concurrent_request_during_link_screen_read)
    for check in checks:
        try:
            check()
        except Exception as error:
            failures.append(check.__name__)
            print(f"FAIL {check.__name__}: {type(error).__name__}: {error}")
        else:
            print(f"OK {check.__name__}")
    db.engine.dispose()
    scratch.cleanup()
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
