"""Focused regressions for realistic payment and subscriber lifecycle failures."""

from __future__ import annotations

import asyncio
from datetime import timedelta
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import sessionmaker


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import app
from db import (
    Base,
    InviteLinkRevocation,
    Lead,
    MembershipEvent,
    Offer,
    OfferWorkerFinal,
    Payment,
    PaymentItem,
    PaymentProjectClaim,
    SubscriberFinalDiscrepancy,
    SubscriberProjectFinal,
    Worker,
)
from membership_service import (
    finalize_subscriber_offer_tx,
    ingest_membership_event,
    set_membership_coverage,
)
from stats_service import build_worker_total_snapshot
from scripts.check_subscriber_review_regressions import START, _event, _offer_and_links


def _close_subscriber_offer(Session, offer_id: int, *, minute: int = 10) -> None:
    with Session.begin() as s:
        offer = s.get(Offer, int(offer_id))
        offer.is_open = False
        offer.stop_at = START + timedelta(minutes=minute)
        offer.finalization_status = "finalizing"
        result = finalize_subscriber_offer_tx(s, offer)
        assert result["status"] == "ready", result


async def _restore_coverage_and_evaluate(offer_id: int) -> None:
    original_retry = app._retry_invite_link_revocations
    original_notify = app._queue_auto_stop_worker_notifications
    original_report = app._send_access_loss_report
    original_deliver = app._deliver_offer_lead_notification

    async def _noop(*_args, **_kwargs):
        return True

    async def _zero(*_args, **_kwargs):
        return 0

    app._retry_invite_link_revocations = _noop
    app._queue_auto_stop_worker_notifications = _zero
    app._send_access_loss_report = _noop
    app._deliver_offer_lead_notification = _noop
    try:
        await app._evaluate_offer_lead_milestone(int(offer_id))
    finally:
        app._retry_invite_link_revocations = original_retry
        app._queue_auto_stop_worker_notifications = original_notify
        app._send_access_loss_report = original_report
        app._deliver_offer_lead_notification = original_deliver


def run() -> None:
    with TemporaryDirectory() as tmp:
        engine = create_engine(f"sqlite:///{Path(tmp) / 'realistic-p1.sqlite3'}")
        Base.metadata.create_all(engine)
        Session = sessionmaker(bind=engine, expire_on_commit=False)
        original_session = app.session
        app.session = Session
        try:
            with Session.begin() as s:
                worker = Worker(
                    tg_id=91001,
                    username="p1-worker",
                    display_name="P1 Worker",
                    is_approved=True,
                )
                s.add(worker)
                s.flush()
                worker_id = int(worker.id)

            # A late discrepancy must invalidate an already-open confirmation
            # and block the final paid transition.
            pay_offer, _ids, pay_links = _offer_and_links(
                Session,
                channel=-10091001,
                basis="subscriber",
                workers=[worker_id],
                suffix="p1pay",
            )
            _event(
                Session,
                key="p1-pay-join",
                channel=-10091001,
                user=101,
                minute=1,
                old="left",
                new="member",
                link=pay_links[0],
            )
            _close_subscriber_offer(Session, pay_offer)
            with Session.begin() as s:
                offer = s.get(Offer, pay_offer)
                offer.payment_enabled = True
                payment = Payment(
                    worker_id=worker_id,
                    usdt_trc20="TTestWallet",
                    payout_network="trc20",
                    wallets_snapshot='["TTestWallet"]',
                    amount_uah=1000,
                    status="pending",
                    origin="worker_request",
                )
                s.add(payment)
                s.flush()
                payment_id = int(payment.id)
                final = s.scalar(select(SubscriberProjectFinal).where(
                    SubscriberProjectFinal.offer_id == pay_offer
                ))
                s.add(PaymentItem(
                    payment_id=payment_id,
                    offer_id=pay_offer,
                    leads_count=1,
                    price_uah=1000,
                    subtotal_uah=1000,
                    billing_basis="subscriber",
                    quantity=1,
                    unit_price_cents=1000,
                    subtotal_cents=1000,
                    final_version=int(final.version),
                    correction_revision=int(final.correction_revision),
                ))
                s.add(PaymentProjectClaim(
                    payment_id=payment_id,
                    worker_id=worker_id,
                    offer_id=pay_offer,
                ))
            with Session() as s:
                app._assert_payment_subscriber_finals_payable_tx(s, payment_id)
                clean_fingerprint = app._payment_confirmation_fingerprint(s, payment_id)
            with Session.begin() as s:
                event = s.scalar(select(MembershipEvent).where(
                    MembershipEvent.event_key == "p1-pay-join"
                ))
                s.add(SubscriberFinalDiscrepancy(
                    offer_id=pay_offer,
                    membership_event_id=int(event.id),
                    user_tg_id=101,
                    kind="late_pre_stop_event",
                    details="regression",
                    status="open",
                ))
                s.get(Offer, pay_offer).payment_enabled = False
            with Session() as s:
                changed_fingerprint = app._payment_confirmation_fingerprint(s, payment_id)
                assert changed_fingerprint != clean_fingerprint
                try:
                    app._assert_payment_subscriber_finals_payable_tx(s, payment_id)
                except ValueError:
                    pass
                else:
                    raise AssertionError("late subscriber discrepancy did not block payment")

            # Simulate a crash immediately after the atomic threshold stop.
            # The scanner must find the unfinished lifecycle and queue link revocation once.
            crash_offer, _ids, crash_links = _offer_and_links(
                Session,
                channel=-10091002,
                basis="subscriber",
                workers=[worker_id],
                suffix="p1crash",
            )
            with Session.begin() as s:
                offer = s.get(Offer, crash_offer)
                offer.lead_notification_threshold = 1
                offer.lead_notification_action = "stop"
            _event(
                Session,
                key="p1-crash-join",
                channel=-10091002,
                user=102,
                minute=1,
                old="left",
                new="member",
                link=crash_links[0],
            )
            assert crash_offer in app._pending_subscriber_auto_stop_completion_ids_sync()
            with Session() as s:
                assert s.scalar(select(func.count(InviteLinkRevocation.id))) == 0
            completed = app._complete_subscriber_auto_stop_sync(crash_offer)
            assert completed["status"] == "ok", completed
            assert app._complete_subscriber_auto_stop_sync(crash_offer)["status"] == "already_completed"
            assert crash_offer not in app._pending_subscriber_auto_stop_completion_ids_sync()
            with Session() as s:
                final = s.scalar(select(SubscriberProjectFinal).where(
                    SubscriberProjectFinal.offer_id == crash_offer
                ))
                assert final.lifecycle_completed_at is not None
                assert s.scalar(select(func.count(InviteLinkRevocation.id)).where(
                    InviteLinkRevocation.invite_link == crash_links[0]
                )) == 1

            # A threshold reached while rights are missing must stop as soon as
            # healthy coverage returns and the normal milestone scanner runs.
            restored_offer, _ids, restored_links = _offer_and_links(
                Session,
                channel=-10091003,
                basis="subscriber",
                workers=[worker_id],
                suffix="p1restore",
            )
            with Session.begin() as s:
                offer = s.get(Offer, restored_offer)
                offer.lead_notification_threshold = 1
                offer.lead_notification_action = "stop"
            set_membership_coverage(
                Session,
                channel_id=-10091003,
                status="no_rights",
                reason="bot_status:left",
                observed_at=START,
            )
            _event(
                Session,
                key="p1-restore-join",
                channel=-10091003,
                user=103,
                minute=1,
                old="left",
                new="member",
                link=restored_links[0],
            )
            with Session() as s:
                assert s.get(Offer, restored_offer).is_open is True
            set_membership_coverage(
                Session,
                channel_id=-10091003,
                status="healthy",
                observed_at=START + timedelta(minutes=2),
            )
            asyncio.run(_restore_coverage_and_evaluate(restored_offer))
            with Session() as s:
                offer = s.get(Offer, restored_offer)
                final = s.scalar(select(SubscriberProjectFinal).where(
                    SubscriberProjectFinal.offer_id == restored_offer
                ))
                assert offer.is_open is False
                assert offer.stop_reason == "subscriber_threshold"
                assert final is not None and final.lifecycle_completed_at is not None

            # Join-request telemetry inside a subscriber project may count as
            # activity, but must never add a second financial unit.
            stats_offer, _ids, stats_links = _offer_and_links(
                Session,
                channel=-10091004,
                basis="subscriber",
                workers=[worker_id],
                suffix="p1stats",
            )
            result = app._process_lead_sync(
                -10091004,
                stats_links[0],
                stats_links[0].split("+")[-1],
                104,
                START + timedelta(minutes=1),
                raise_on_failure=True,
            )
            assert int(result[0]) == stats_offer
            with Session() as s:
                lead = s.scalar(select(Lead).where(Lead.offer_id == stats_offer))
                assert int(lead.worker_price_uah or 0) == 0
            _event(
                Session,
                key="p1-stats-join",
                channel=-10091004,
                user=104,
                minute=2,
                old="left",
                new="member",
                link=stats_links[0],
            )
            _close_subscriber_offer(Session, stats_offer)
            # Historical rows written by an older version are also excluded.
            with Session.begin() as s:
                s.scalar(select(Lead).where(Lead.offer_id == stats_offer)).worker_price_uah = 1000
            with Session() as s:
                totals = build_worker_total_snapshot(s, worker_id)
                assert int(totals["lead_earned_cents"]) == 0, totals
                assert int(totals["subscriber_earned_cents"]) >= 1000, totals
                assert int(totals["total_earned_cents"]) == int(
                    totals["subscriber_earned_cents"]
                ), totals
            with Session.begin() as s:
                s.add(OfferWorkerFinal(
                    offer_id=stats_offer,
                    worker_id=worker_id,
                    raw_leads=1,
                    final_earned_cents=1000,
                    snapshot_complete=True,
                ))
            with Session() as s:
                frozen_totals = build_worker_total_snapshot(s, worker_id)
                assert int(frozen_totals["lead_earned_cents"]) == 0, frozen_totals
                assert int(frozen_totals["total_earned_cents"]) == int(
                    frozen_totals["subscriber_earned_cents"]
                ), frozen_totals
        finally:
            app.session = original_session
            engine.dispose()

    print("realistic P1 regressions: OK")


if __name__ == "__main__":
    run()
