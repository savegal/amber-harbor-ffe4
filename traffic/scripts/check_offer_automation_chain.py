"""Regression checks for threshold stop -> 15s queue -> transition replacement."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import sessionmaker


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app  # noqa: E402
from db import (  # noqa: E402
    AdminNotification,
    Base,
    InviteLinkRevocation,
    Lead,
    Offer,
    OfferWorkerFinalLead,
    TransitionChannel,
    TransitionJob,
    Worker,
    WorkerNotification,
    WorkerOfferLink,
)
from stats_service import (  # noqa: E402
    admin_global_snapshot_from_ledger,
    build_admin_global_ledger,
    build_admin_global_snapshot,
)


def _seconds_between(later: datetime, earlier: datetime) -> float:
    later_utc = app._utc_aware_datetime(later)
    earlier_utc = app._utc_aware_datetime(earlier)
    assert later_utc is not None and earlier_utc is not None
    return (later_utc - earlier_utc).total_seconds()


def main() -> int:
    with TemporaryDirectory(prefix="offer_automation_chain_") as temp_dir:
        engine = create_engine(
            f"sqlite:///{Path(temp_dir) / 'automation.sqlite3'}",
            future=True,
        )
        Session = sessionmaker(
            bind=engine,
            autoflush=False,
            expire_on_commit=False,
        )
        Base.metadata.create_all(engine)

        original_session = app.session
        original_access_probe = app._probe_offer_channel_access
        app.session = Session
        try:
            now_utc = datetime.now(timezone.utc)
            with Session.begin() as s:
                worker = Worker(
                    tg_id=77001,
                    username="night_traffer",
                    display_name="Night Traffer",
                    is_approved=True,
                    is_blocked=False,
                    last_started_bot_username="automation_bot",
                    last_started_at=now_utc,
                )
                active = Offer(
                    title="Night active",
                    channel_id=-10077001,
                    price_uah=2500,
                    description="",
                    is_open=True,
                    lead_notification_threshold=2,
                    lead_notification_action="stop",
                )
                queued_first = Offer(
                    title="Queued first",
                    channel_id=-10077001,
                    price_uah=2600,
                    description="",
                    is_open=False,
                    payment_enabled=False,
                    auto_start_queued=True,
                    auto_start_queued_at=now_utc,
                    lead_notification_threshold=5,
                    lead_notification_action="notify",
                )
                queued_second = Offer(
                    title="Queued second",
                    channel_id=-10077002,
                    price_uah=2700,
                    description="",
                    is_open=False,
                    payment_enabled=False,
                    auto_start_queued=True,
                    auto_start_queued_at=now_utc + timedelta(seconds=1),
                )
                s.add_all([worker, active, queued_first, queued_second])
                s.flush()
                worker_id = int(worker.id)
                active_id = int(active.id)
                first_id = int(queued_first.id)
                second_id = int(queued_second.id)
                active_link = "https://t.me/+night-active"
                s.add(WorkerOfferLink(
                    worker_id=worker_id,
                    offer_id=active_id,
                    invite_link=active_link,
                    invite_code="night-active",
                    link_name="Night active",
                    is_active=True,
                ))
                alternate_link = "https://t.me/+night-active-alt"
                s.add(WorkerOfferLink(
                    worker_id=worker_id,
                    offer_id=active_id,
                    invite_link=alternate_link,
                    invite_code="night-active-alt",
                    link_name="Night active alternate",
                    is_active=True,
                ))
                s.add(TransitionChannel(
                    worker_id=worker_id,
                    channel_id=-10077999,
                    channel_title="Traffer bridge",
                    channel_username="night_bridge",
                    message_id=55,
                    message_kind="text",
                    snapshot_json="{}",
                    content_fingerprint="snapshot",
                    auto_replace_enabled=True,
                    status="active",
                    version=1,
                ))
                s.flush()
                old_transition = s.scalar(select(TransitionChannel).where(
                    TransitionChannel.worker_id == worker_id
                ))
                assert old_transition is not None
                old_job = app.queue_transition_job_tx(s, old_transition, active)
                s.add(WorkerNotification(
                    worker_id=worker_id,
                    tg_id=77001,
                    category=f"offer_announcement:{active_id}",
                    text="Old active offer announcement",
                    status="held",
                    attempts=0,
                ))
                s.flush()
                old_job_id = int(old_job.id)

            # A queued offer is a future project, not a closed one. It must not
            # leak into worker history, payment accounting or global project
            # statistics before activation, and a stale Stop callback must not
            # accidentally finalize it.
            assert app._manual_stop_offer_and_freeze_sync(first_id)["status"] == "queued"
            with Session() as s:
                direct_snapshot = build_admin_global_snapshot(s)
                ledger_snapshot = admin_global_snapshot_from_ledger(
                    build_admin_global_ledger(s)
                )
                for snapshot in (direct_snapshot, ledger_snapshot):
                    assert int(snapshot["offers_total"]) == 1
                    assert {
                        str(row["offer_title"])
                        for row in snapshot["project_rows"]
                    } == {"Night active"}
                assert [
                    int(offer.id)
                    for offer in app._worker_history_closed_offers_tx(s)
                ] == []

            first_result = app._process_lead_sync(
                -10077001,
                active_link,
                "night-active",
                88001,
                now_utc,
                "uk",
                raise_on_failure=True,
            )
            assert first_result[0] == active_id
            with Session() as s:
                assert bool(s.get(Offer, active_id).is_open)
                assert int(s.scalar(select(func.count(Lead.id))) or 0) == 1

            # The same person can request again or change links, but the
            # channel-wide attribution remains one lead and cannot consume the
            # threshold twice.
            duplicate_result = app._process_lead_sync(
                -10077001,
                alternate_link,
                "night-active-alt",
                88001,
                now_utc + timedelta(seconds=1),
                "uk",
                raise_on_failure=True,
            )
            assert duplicate_result[0] == active_id
            with Session() as s:
                assert bool(s.get(Offer, active_id).is_open)
                assert int(s.scalar(select(func.count(Lead.id))) or 0) == 1

            threshold_result = app._process_lead_sync(
                -10077001,
                active_link,
                "night-active",
                88002,
                now_utc + timedelta(seconds=2),
                "en",
                raise_on_failure=True,
            )
            assert threshold_result[0] == active_id

            with Session() as s:
                stopped = s.get(Offer, active_id)
                first = s.get(Offer, first_id)
                second = s.get(Offer, second_id)
                assert stopped is not None and not bool(stopped.is_open)
                assert stopped.stop_reason == "lead_threshold"
                assert int(stopped.lead_notification_reached_count or 0) == 2
                assert stopped.stop_at is not None
                assert first is not None and first.auto_start_due_at is not None
                assert second is not None and second.auto_start_due_at is None
                assert _seconds_between(first.auto_start_due_at, stopped.stop_at) == 15.0
                assert int(s.scalar(
                    select(func.count(OfferWorkerFinalLead.id)).where(
                        OfferWorkerFinalLead.offer_id == active_id
                    )
                ) or 0) == 2
                assert int(s.scalar(
                    select(func.count(InviteLinkRevocation.id)).where(
                        InviteLinkRevocation.chat_id == -10077001
                    )
                ) or 0) == 2
                old_job = s.get(TransitionJob, old_job_id)
                assert old_job is not None and old_job.status == "skipped"
                old_announcement = s.scalar(
                    select(WorkerNotification).where(
                        WorkerNotification.category
                        == f"offer_announcement:{active_id}"
                    )
                )
                assert old_announcement is not None
                assert old_announcement.status == "superseded"
                assert [
                    int(offer.id)
                    for offer in app._worker_history_closed_offers_tx(s)
                ] == [active_id]

            # The threshold is a hard cutoff: even an event that arrives with
            # a valid old link after finalization cannot become lead #3.
            post_stop_result = app._process_lead_sync(
                -10077001,
                active_link,
                "night-active",
                88003,
                now_utc + timedelta(seconds=3),
                "uk",
                raise_on_failure=True,
            )
            assert post_stop_result == (None, None)
            with Session() as s:
                assert int(s.scalar(select(func.count(Lead.id))) or 0) == 2

            recovered_stop = app._auto_stop_offer_for_lead_threshold_sync(active_id)
            assert recovered_stop["status"] == "already_stopped"
            with Session() as s:
                assert int(s.scalar(
                    select(func.count(OfferWorkerFinalLead.id)).where(
                        OfferWorkerFinalLead.offer_id == active_id
                    )
                ) or 0) == 2
                assert int(s.scalar(
                    select(func.count(InviteLinkRevocation.id)).where(
                        InviteLinkRevocation.chat_id == -10077001
                    )
                ) or 0) == 2

            # Simulate process recovery: the original due timestamp is read,
            # not replaced by another 15-second delay.
            recovered = app._ensure_auto_start_schedule_sync()
            assert recovered is not None and recovered["offer_id"] == first_id
            due_at = app._utc_aware_datetime(recovered["due_at"])
            assert due_at is not None
            waiting = app._activate_due_queued_offer_sync(
                first_id,
                "automation_bot",
                now_utc=due_at - timedelta(microseconds=1),
            )
            assert waiting["status"] == "waiting"

            async def _lost_access(_channel_id: int):
                return "lost", "not_administrator"

            app._probe_offer_channel_access = _lost_access
            assert not asyncio.run(
                app._verify_queued_offer_channel_before_auto_start(first_id)
            )
            with Session.begin() as s:
                queued = s.get(Offer, first_id)
                assert queued is not None and not bool(queued.is_open)
                assert int(queued.auto_start_attempts or 0) == 1
                assert "not_administrator" in str(queued.auto_start_last_error or "")
                # Restore the original durable deadline to continue the happy
                # path below after proving that failed access never opens it.
                queued.auto_start_due_at = due_at
                s.add(queued)
            app._probe_offer_channel_access = original_access_probe

            activated = app._activate_due_queued_offer_sync(
                first_id,
                "automation_bot",
                now_utc=due_at,
            )
            assert activated["status"] == "activated"
            assert int(activated["transition_jobs_queued"]) == 1
            assert int(activated["waiting_transition"]) == 1

            with Session() as s:
                open_ids = list(s.scalars(
                    select(Offer.id).where(Offer.is_open == True)  # noqa: E712
                ).all())
                assert open_ids == [first_id]
                second = s.get(Offer, second_id)
                assert second is not None and bool(second.auto_start_queued)
                assert second.auto_start_due_at is None
                transition_job = s.scalar(
                    select(TransitionJob).where(TransitionJob.offer_id == first_id)
                )
                assert transition_job is not None
                assert transition_job.status == "pending"
                announcement = s.scalar(
                    select(WorkerNotification).where(
                        WorkerNotification.category
                        == f"offer_announcement:{first_id}"
                    )
                )
                assert announcement is not None
                assert announcement.status == "held"
                activated_snapshot = build_admin_global_snapshot(s)
                assert int(activated_snapshot["offers_total"]) == 2
                assert {
                    str(row["offer_title"])
                    for row in activated_snapshot["project_rows"]
                } == {"Night active", "Queued first"}

            # A completed threshold snapshot is immutable. After the same user
            # moves to the newly auto-started offer in the same channel, a
            # notification-recovery pass for the old offer must not rebuild its
            # final rows from the now-changed live attribution table.
            first_link = "https://t.me/+queued-first"
            with Session.begin() as s:
                s.add(WorkerOfferLink(
                    worker_id=worker_id,
                    offer_id=first_id,
                    invite_link=first_link,
                    invite_code="queued-first",
                    link_name="Queued first",
                    is_active=True,
                ))
            moved_result = app._process_lead_sync(
                -10077001,
                first_link,
                "queued-first",
                88001,
                now_utc + timedelta(seconds=16),
                "uk",
                raise_on_failure=True,
            )
            assert moved_result[0] == first_id
            assert app._auto_stop_offer_for_lead_threshold_sync(active_id)["status"] == "already_stopped"
            with Session() as s:
                assert int(s.scalar(
                    select(func.count(OfferWorkerFinalLead.id)).where(
                        OfferWorkerFinalLead.offer_id == active_id
                    )
                ) or 0) == 2
                assert int(s.scalar(
                    select(func.count(Lead.id)).where(Lead.offer_id == first_id)
                ) or 0) == 1
                failure_notices = list(s.scalars(
                    select(AdminNotification).where(
                        AdminNotification.category == f"offer_auto_start_failed:{first_id}"
                    )
                ).all())
                assert all(row.status == "superseded" for row in failure_notices)
                success_notices = list(s.scalars(
                    select(AdminNotification).where(
                        AdminNotification.category == f"offer_auto_start_success:{first_id}"
                    )
                ).all())
                assert len(success_notices) == len({int(value) for value in app.CFG.ADMIN_IDS})

            repeated_activation = app._activate_due_queued_offer_sync(
                first_id,
                "automation_bot",
                now_utc=due_at + timedelta(seconds=1),
            )
            assert repeated_activation["status"] == "not_queued"

            # A normal manual stop schedules the next FIFO item with the same
            # exact 15-second contract.
            manual_stop = app._manual_stop_offer_and_freeze_sync(first_id)
            assert manual_stop["status"] == "ok"
            assert manual_stop["scheduled_auto_start"]["offer_id"] == second_id
            with Session() as s:
                first = s.get(Offer, first_id)
                second = s.get(Offer, second_id)
                assert first is not None and first.stop_at is not None
                assert second is not None and second.auto_start_due_at is not None
                assert _seconds_between(second.auto_start_due_at, first.stop_at) == 15.0
                assert app._offer_payment_state(second) == "queued"
        finally:
            app._probe_offer_channel_access = original_access_probe
            app.session = original_session
            engine.dispose()

    print("OK: exact threshold stop, durable 15s FIFO auto-start and transition queue passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
