"""Focused regressions for critical findings A1, A2 and A7."""

from __future__ import annotations

import asyncio
from datetime import timedelta
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

from sqlalchemy import select
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from billable_units_service import get_billable_summary
from db import Base, MembershipEvent, Offer, Worker
from membership_service import (
    accept_membership_event,
    finalize_subscriber_offer_tx,
    ingest_membership_event,
    process_pending_membership_events,
)
from subscriber_stats import get_project_subscriber_stats
from check_subscriber_review_regressions import START, _event, _offer_and_links


def _stop(Session, offer_id: int, minute: int = 5) -> dict[str, object]:
    with Session.begin() as s:
        offer = s.get(Offer, int(offer_id))
        assert offer is not None
        offer.is_open = False
        offer.stop_at = START + timedelta(minutes=minute)
        offer.finalization_status = "finalizing"
        return finalize_subscriber_offer_tx(s, offer)


def _accept_join(Session, *, key: str, channel: int, user: int, link: str) -> int:
    result = accept_membership_event(
        Session,
        event_key=key,
        bot_id=77,
        channel_id=channel,
        affected_user_tg_id=user,
        actor_tg_id=user,
        event_at=START + timedelta(minutes=1),
        old_status="left",
        new_status="member",
        invite_link=link,
        invite_creates_join_request=False,
    )
    return int(result["event_id"])


def run() -> None:
    previous_token = os.environ.get("BOT_TOKEN")
    os.environ["BOT_TOKEN"] = "123456789:" + "A" * 35
    try:
        with TemporaryDirectory(prefix="critical-audit-") as tmp:
            engine = create_engine(f"sqlite:///{Path(tmp) / 'critical.sqlite3'}")
            Base.metadata.create_all(engine)
            Session = sessionmaker(bind=engine, expire_on_commit=False)
            with Session.begin() as s:
                worker = Worker(
                    tg_id=99001,
                    display_name="Critical audit worker",
                    is_approved=True,
                    is_blocked=False,
                    approved_at=START - timedelta(days=1),
                )
                pending_worker = Worker(
                    tg_id=99002,
                    display_name="Pending audit worker",
                    is_approved=False,
                    is_blocked=False,
                )
                s.add_all([worker, pending_worker])
                s.flush()
                worker_id = int(worker.id)
                pending_worker_id = int(pending_worker.id)

            # A1: every explicit absence before stop wins over an open episode.
            absence_cases = (
                ("left", "kicked", None),
                ("kicked", "left", None),
                ("member", "restricted", False),
            )
            for index, (old_status, new_status, new_is_member) in enumerate(absence_cases):
                channel = -1009100 - index
                offer_id, _link_ids, links = _offer_and_links(
                    Session,
                    channel=channel,
                    basis="subscriber",
                    workers=[worker_id],
                    suffix=f"absence{index}",
                )
                _event(
                    Session,
                    key=f"absence-{index}-join",
                    channel=channel,
                    user=100 + index,
                    minute=1,
                    old="left",
                    new="member",
                    link=links[0],
                )
                ingest_membership_event(
                    Session,
                    event_key=f"absence-{index}-proof",
                    bot_id=77,
                    channel_id=channel,
                    affected_user_tg_id=100 + index,
                    actor_tg_id=100 + index,
                    event_at=START + timedelta(minutes=2),
                    old_status=old_status,
                    new_status=new_status,
                    new_is_member=new_is_member,
                )
                with Session() as s:
                    assert get_billable_summary(s, worker_id, offer_id)["quantity"] == 0
                assert _stop(Session, offer_id)["quantity"] == 0

            # An actual exit after the stop must not rewrite a ready final.
            offer_id, _link_ids, links = _offer_and_links(
                Session, channel=-1009110, basis="subscriber",
                workers=[worker_id], suffix="afterstop",
            )
            _event(Session, key="afterstop-join", channel=-1009110, user=110,
                   minute=1, old="left", new="member", link=links[0])
            assert _stop(Session, offer_id)["quantity"] == 1
            _event(Session, key="afterstop-leave", channel=-1009110, user=110,
                   minute=6, old="member", new="left")
            with Session() as s:
                assert get_billable_summary(s, worker_id, offer_id)["quantity"] == 1

            # A2: the access decision is frozen at acceptance, not projection.
            offer_id, _link_ids, links = _offer_and_links(
                Session, channel=-1009120, basis="subscriber",
                workers=[worker_id], suffix="acceptedactive",
            )
            accepted_id = _accept_join(
                Session, key="accepted-while-active", channel=-1009120,
                user=120, link=links[0],
            )
            with Session() as s:
                accepted = s.get(MembershipEvent, accepted_id)
                assert accepted is not None and accepted.subscriber_admission_eligible is True
            with Session.begin() as s:
                s.get(Worker, worker_id).is_blocked = True
            process_pending_membership_events(Session, force=True)
            with Session() as s:
                assert get_billable_summary(s, worker_id, offer_id)["quantity"] == 1

            offer_id, _link_ids, links = _offer_and_links(
                Session, channel=-1009121, basis="subscriber",
                workers=[worker_id], suffix="acceptedblocked",
            )
            accepted_id = _accept_join(
                Session, key="accepted-while-blocked", channel=-1009121,
                user=121, link=links[0],
            )
            with Session() as s:
                accepted = s.get(MembershipEvent, accepted_id)
                assert accepted is not None and accepted.subscriber_admission_eligible is False
            with Session.begin() as s:
                s.get(Worker, worker_id).is_blocked = False
            process_pending_membership_events(Session, force=True)
            with Session() as s:
                assert get_billable_summary(s, worker_id, offer_id)["quantity"] == 0

            offer_id, _link_ids, links = _offer_and_links(
                Session, channel=-1009122, basis="subscriber",
                workers=[pending_worker_id], suffix="acceptedpending",
            )
            _accept_join(
                Session, key="accepted-before-approval", channel=-1009122,
                user=122, link=links[0],
            )
            with Session.begin() as s:
                s.get(Worker, pending_worker_id).is_approved = True
            process_pending_membership_events(Session, force=True)
            with Session() as s:
                assert get_billable_summary(s, pending_worker_id, offer_id)["quantity"] == 0

            # A7: a placeholder ID and token-derived ID resolve to one key.
            offer_id, _link_ids, links = _offer_and_links(
                Session, channel=-1009130, basis="subscriber",
                workers=[worker_id], suffix="stablebot",
            )
            first = ingest_membership_event(
                Session, bot_id=0, update_id=9130, channel_id=-1009130,
                affected_user_tg_id=130, actor_tg_id=130,
                event_at=START + timedelta(minutes=1), old_status="left",
                new_status="member", invite_link=links[0],
                invite_creates_join_request=False,
            )
            second = ingest_membership_event(
                Session, bot_id=123456789, update_id=9130, channel_id=-1009130,
                affected_user_tg_id=130, actor_tg_id=130,
                event_at=START + timedelta(minutes=1), old_status="left",
                new_status="member", invite_link=links[0],
                invite_creates_join_request=False,
            )
            assert first["event_id"] == second["event_id"] and second["duplicate"]
            with Session() as s:
                stats = get_project_subscriber_stats(s, offer_id)
                assert stats["join_events"] == 1
                assert s.scalar(select(MembershipEvent.bot_id).where(
                    MembershipEvent.id == int(first["event_id"])
                )) == 123456789
            engine.dispose()

        # The handler obtains the same identity locally and never needs getMe.
        import app

        class OfflineBot:
            id = 123456789

            async def get_me(self):
                raise AssertionError("getMe must not be called for bot identity")

        original_bot = app.bot
        original_cache = app._BOT_ID_CACHE
        app.bot = OfflineBot()
        app._BOT_ID_CACHE = None
        try:
            assert asyncio.run(app._get_current_bot_id()) == 123456789
        finally:
            app.bot = original_bot
            app._BOT_ID_CACHE = original_cache
    finally:
        if previous_token is None:
            os.environ.pop("BOT_TOKEN", None)
        else:
            os.environ["BOT_TOKEN"] = previous_token

    print("critical final-audit fixes A1/A2/A7: OK")


if __name__ == "__main__":
    run()
