"""Exact worker sources survive stop, offer deletion, and later requests."""
from __future__ import annotations

import os
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
scratch = tempfile.TemporaryDirectory(prefix="statbot_admin_source_history_")
os.environ["DATABASE_URL"] = (os.environ.get("CHANNEL_ADMIN_TEST_DATABASE_URL") or
    "sqlite:///" + (Path(scratch.name) / "check.db").as_posix())
os.environ["APP_ENV"] = "development"
os.environ["BOT_TOKEN"] = "123456:TESTTOKEN"

import channel_admin_service as service  # noqa: E402
import db  # noqa: E402
from sqlalchemy import delete, select  # noqa: E402

CHANNEL, OTHER_CHANNEL = -100820001, -100820002
URL, CODE = "https://t.me/+HistoryExactCode", "HistoryExactCode"
at = datetime.now(timezone.utc) - timedelta(hours=2)


def request(key: str, user_id: int, minute: int, *, url: str = URL,
            creator: int = 123456) -> None:
    with db.session() as s, s.begin():
        service.record_request_tx(s, ingest_key=key, channel_id=CHANNEL,
            user_tg_id=user_id, event_at=at + timedelta(minutes=minute),
            invite_link=url, metadata={"creator_tg_id": creator,
                "creator_is_bot": creator == 123456})


def signature(report: dict) -> tuple:
    return (report["events"], report["audience"], report["current_unknown"],
            report["source_crossings"], report["link_crossings"],
            sorted(tuple(row[field] for field in (
                "kind", "id", "current", "audience", "incoming", "outgoing", "unattributed"))
                for row in report["sources"]), report["source_pairs"])


try:
    db.ensure_schema()
    with db.session() as s, s.begin():
        worker = db.Worker(tg_id=881001, display_name="Owner", is_approved=True,
            is_blocked=False)
        other_worker = db.Worker(tg_id=881002, display_name="Other channel",
            is_approved=True, is_blocked=False)
        s.add_all([worker, other_worker])
        s.flush()
        worker_id = int(worker.id)
        closed = db.Offer(title="Closed", channel_id=CHANNEL, description="",
            price_uah=0, start_at=at, stop_at=at + timedelta(minutes=5),
            is_open=False, auto_start_queued=False)
        other = db.Offer(title="Other", channel_id=OTHER_CHANNEL, description="",
            price_uah=0, start_at=at, is_open=True, auto_start_queued=False)
        s.add_all([closed, other])
        s.flush()
        closed_id = int(closed.id)
        s.add_all([
            db.WorkerOfferLink(worker_id=worker_id, offer_id=closed_id,
                invite_link=URL, invite_code=CODE, link_name="Closed link"),
            db.WorkerOfferLink(worker_id=int(other_worker.id), offer_id=int(other.id),
                invite_link=URL, invite_code=CODE, link_name="Other channel link"),
        ])
        # Older versions captured closed-link creators; the report recovers
        # this worker only while the offer's exact ownership rows still exist.
        s.add(db.ChannelTrafficEvent(event_key="request:legacy-closed", event_kind="request",
            channel_id=CHANNEL, user_tg_id=882001, event_at=at + timedelta(minutes=6),
            received_at=at, offer_id=None, admission="outside", source_kind="bot",
            source_id=123456, creator_tg_id=123456, invite_link=URL,
            invite_code=CODE, link_quality="exact"))
    request("closed-new", 882002, 7)
    request("peer", 882001, 8, url="https://t.me/+PeerExactCode", creator=883001)
    request("hidden-own", 882002, 9, url="https://t.me/+…", creator=881001)
    with db.session() as s:
        event = s.scalar(select(db.ChannelTrafficEvent).where(
            db.ChannelTrafficEvent.event_key == "request:closed-new"))
        assert (event.source_kind, event.source_id, event.worker_offer_link_id,
                event.offer_id, event.admission) == ("worker", worker_id, None, None, "outside")
    before = service.project_report(CHANNEL, pairs_kind="sources")
    assert (before["audience"], before["source_crossings"], before["link_crossings"]) == (2, 1, 1)

    # A new launch may admit this channel observation without owning the old
    # exact link, and its worker identity remains the earlier link's owner.
    with db.session() as s, s.begin():
        renewed = db.Offer(title="Renewed", channel_id=CHANNEL, description="",
            price_uah=0, start_at=at + timedelta(minutes=10), is_open=True,
            auto_start_queued=False)
        s.add(renewed)
        s.flush()
        renewed_id = int(renewed.id)
    request("renewed-old-link", 882002, 11)
    with db.session() as s:
        event = s.scalar(select(db.ChannelTrafficEvent).where(
            db.ChannelTrafficEvent.event_key == "request:renewed-old-link"))
        assert (event.source_kind, event.source_id, event.worker_offer_link_id,
                event.offer_id, event.admission) == ("worker", worker_id, None, renewed_id, "pending")
    before_delete = service.project_report(CHANNEL, pairs_kind="sources")
    with db.session() as s, s.begin():
        service.snapshot_offer_sources_tx(s, closed_id)
        s.execute(delete(db.WorkerOfferLink).where(db.WorkerOfferLink.offer_id == closed_id))
        s.execute(delete(db.Offer).where(db.Offer.id == closed_id))
    after_delete = service.project_report(CHANNEL, pairs_kind="sources")
    assert signature(after_delete) == signature(before_delete)
    with db.session() as s:
        legacy = s.scalar(select(db.ChannelTrafficEvent).where(
            db.ChannelTrafficEvent.event_key == "request:legacy-closed"))
        assert (legacy.source_kind, legacy.source_id, legacy.worker_offer_link_id) == (
            "worker", worker_id, None)

    request("deleted-old-link", 882001, 12)
    after_new = service.project_report(CHANNEL, pairs_kind="sources")
    assert after_new["audience"] == after_delete["audience"] == 2
    assert after_new["events"] == after_delete["events"] + 1
    assert (after_new["source_crossings"], after_new["link_crossings"]) == (1, 1)
    sources = {(row["kind"], row["id"]): row for row in after_new["sources"]}
    assert sources[("worker", worker_id)]["current"] == 2
    assert sources[("worker", worker_id)]["incoming"] == 1
    assert sources[("admin", 883001)]["outgoing"] == 1
    assert after_new["current_unknown"] + sum(row["current"] for row in sources.values()) == 2
    assert service.source_details(CHANNEL, "worker", worker_id)["external_crossings"] == 1
    assert service.crossings_page(CHANNEL, "sources")["crossings"] == 1
    print("Channel source history after stop/deletion: OK", flush=True)
finally:
    db.engine.dispose()
    scratch.cleanup()
