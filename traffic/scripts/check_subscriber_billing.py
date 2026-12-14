"""Deterministic regressions for subscriber membership and billing semantics."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import sessionmaker


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import membership_service as membership_module
from billable_units_service import (
    apply_subscriber_count_correction_tx,
    assert_subscriber_summary_payable,
    get_billable_summary,
    preview_subscriber_count_correction,
)
from db import (
    Base,
    Lead,
    LeadIngestEvent,
    MembershipEpisode,
    MembershipEvent,
    MembershipCoverage,
    MembershipReconcileJob,
    MembershipState,
    Offer,
    OfferWorkerUnitLimit,
    ProjectSubscriberAcquisition,
    SubscriberFinalDiscrepancy,
    SubscriberParticipation,
    SubscriberProjectFinal,
    SubscriberProjectFinalLine,
    Worker,
    WorkerOfferLink,
    WorkerUnitLimit,
    WorkerUnitRate,
    WorkerUnitRateHistory,
)
from lead_count_corrections import LeadCountCorrectionError, load_pair_snapshot
from membership_service import (
    confirm_subscriber_source,
    finalize_subscriber_offer_tx,
    ingest_membership_event,
    reset_worker_unit_rate_tx,
    set_worker_unit_rate_tx,
    apply_membership_reconcile_result,
    claim_membership_reconcile_jobs,
    fail_membership_reconcile_job,
    queue_known_membership_reconciliations,
)
from subscriber_stats import get_project_subscriber_stats
from stats_service import build_admin_global_snapshot


def _event(Session, *, key: str, channel_id: int, user_id: int, at: datetime,
           old: str, new: str, link: str = "", actor: int | None = None):
    return ingest_membership_event(
        Session,
        event_key=key,
        bot_id=999,
        channel_id=channel_id,
        affected_user_tg_id=user_id,
        actor_tg_id=user_id if actor is None else actor,
        event_at=at,
        old_status=old,
        new_status=new,
        invite_link=link,
        invite_creates_join_request=False if link else None,
    )


def run() -> None:
    with TemporaryDirectory() as tmp:
        engine = create_engine(f"sqlite:///{Path(tmp) / 'subscriber.sqlite3'}")
        Base.metadata.create_all(engine)
        Session = sessionmaker(bind=engine, expire_on_commit=False)
        start = datetime(2026, 9, 1, 8, 0, tzinfo=timezone.utc)
        channel_id = -100777000111

        with Session.begin() as s:
            a = Worker(tg_id=101, username="a", display_name="A", is_approved=True)
            b = Worker(tg_id=102, username="b", display_name="B", is_approved=True)
            s.add_all([a, b])
            s.flush()
            offer = Offer(
                title="Subscriber regression",
                channel_id=channel_id,
                price_uah=1000,
                billing_basis="subscriber",
                join_mode="direct",
                finalization_status="open",
                description="",
                payment_enabled=False,
                start_at=start,
                is_open=True,
            )
            s.add(offer)
            s.flush()
            link_a = WorkerOfferLink(
                worker_id=a.id, offer_id=offer.id,
                invite_link="https://t.me/+subscriberA", invite_code="subscriberA",
                link_name="A1", expected_join_mode="direct",
                observed_join_mode="direct", mode_verified_at=start,
                mode_mismatch=False,
            )
            link_b = WorkerOfferLink(
                worker_id=b.id, offer_id=offer.id,
                invite_link="https://t.me/+subscriberB", invite_code="subscriberB",
                link_name="B1", expected_join_mode="direct",
                observed_join_mode="direct", mode_verified_at=start,
                mode_mismatch=False,
            )
            s.add_all([link_a, link_b])
            s.flush()
            s.add_all([
                WorkerUnitRate(
                    worker_id=a.id,
                    billing_basis="subscriber",
                    rate_cents=1500,
                    revision=1,
                    updated_at=start - timedelta(minutes=1),
                ),
                WorkerUnitLimit(
                    worker_id=b.id,
                    billing_basis="subscriber",
                    max_units=1,
                ),
            ])
            s.add_all([
                LeadIngestEvent(
                    ingest_key="request-event-1",
                    source_channel_id=channel_id,
                    user_tg_id=50,
                    invite_link=link_a.invite_link,
                    invite_code=link_a.invite_code,
                    event_at=start + timedelta(seconds=10),
                    status="processed",
                ),
                LeadIngestEvent(
                    ingest_key="request-event-2",
                    source_channel_id=channel_id,
                    user_tg_id=50,
                    invite_link=link_a.invite_link,
                    invite_code=link_a.invite_code,
                    event_at=start + timedelta(seconds=20),
                    status="processed",
                ),
                Lead(
                    worker_id=a.id,
                    offer_id=offer.id,
                    user_tg_id=50,
                    source_channel_id=channel_id,
                    invited_by_link=link_a.invite_link,
                    invited_by_code=link_a.invite_code,
                    worker_price_uah=1000,
                    created_at=start + timedelta(seconds=10),
                ),
            ])
            offer_id = int(offer.id)
            worker_a_id = int(a.id)
            worker_b_id = int(b.id)
            link_a_id = int(link_a.id)

        # u1 stays with A. u2 moves A -> leave -> B. u3 is removed before stop.
        assert _event(Session, key="u1-join", channel_id=channel_id, user_id=1,
                      at=start + timedelta(minutes=1), old="left", new="member",
                      link="https://t.me/+subscriberA")["source_confidence"] == "telegram_link_exact"
        _event(Session, key="u2-a", channel_id=channel_id, user_id=2,
               at=start + timedelta(minutes=2), old="left", new="member",
               link="https://t.me/+subscriberA")
        _event(Session, key="u2-left", channel_id=channel_id, user_id=2,
               at=start + timedelta(minutes=3), old="member", new="left")
        _event(Session, key="u2-b", channel_id=channel_id, user_id=2,
               at=start + timedelta(minutes=4), old="left", new="member",
               link="https://t.me/+subscriberB")
        _event(Session, key="u3-join", channel_id=channel_id, user_id=3,
               at=start + timedelta(minutes=5), old="left", new="member",
               link="https://t.me/+subscriberB")
        removed = _event(Session, key="u3-kick", channel_id=channel_id, user_id=3,
                         at=start + timedelta(minutes=6), old="member", new="kicked",
                         actor=500)
        assert removed["transition_kind"] == "leave"
        # B's typed subscriber limit admits the earliest retained subscriber
        # and keeps the next one in analytics without creating a paid unit.
        _event(Session, key="u5-b", channel_id=channel_id, user_id=5,
               at=start + timedelta(minutes=8), old="left", new="member",
               link="https://t.me/+subscriberB")

        # A role change and a replay are facts but never extra paid units.
        _event(Session, key="u1-role", channel_id=channel_id, user_id=1,
               at=start + timedelta(minutes=7), old="member", new="administrator")
        duplicate = _event(Session, key="u1-role", channel_id=channel_id, user_id=1,
                           at=start + timedelta(minutes=7), old="member", new="administrator")
        assert duplicate["duplicate"] is True

        # A direct join without source remains a fact but not a paid unit until
        # an authorized manual decision ties this exact episode to a link.
        unresolved = _event(
            Session,
            key="u6-unknown",
            channel_id=channel_id,
            user_id=6,
            at=start + timedelta(minutes=9),
            old="left",
            new="member",
        )
        assert unresolved["source_confidence"] == "unknown"
        with Session() as s:
            u6 = s.scalar(
                select(SubscriberParticipation)
                .where(SubscriberParticipation.offer_id == offer_id)
                .where(SubscriberParticipation.user_tg_id == 6)
            )
            assert u6 is not None and not u6.is_billable
            u6_episode_id = int(u6.current_episode_id)
        confirmed = confirm_subscriber_source(
            Session,
            offer_id=offer_id,
            user_tg_id=6,
            membership_episode_id=u6_episode_id,
            worker_offer_link_id=link_a_id,
            decided_by_tg_id=500,
            comment="confirmed from admin evidence",
        )
        assert confirmed["resolution_revision"] == 1
        assert confirmed["quantity"] == 3

        with Session.begin() as s:
            offer = s.get(Offer, offer_id)
            offer.is_open = False
            offer.stop_at = start + timedelta(minutes=10)
            offer.stop_reason = "manual"
            offer.finalization_status = "finalizing"
            final = finalize_subscriber_offer_tx(s, offer)
            assert final["status"] == "ready", final
            assert final["quantity"] == 3, final
            assert final["gross_cents"] == 4000, final
            assert final["worker_counts"] == {worker_a_id: 2, worker_b_id: 1}, final

        with Session() as s:
            stats = get_project_subscriber_stats(s, offer_id)
            assert stats["request_events"] == 2
            assert stats["request_users"] == 1
            a_summary = get_billable_summary(s, worker_a_id, offer_id)
            b_summary = get_billable_summary(s, worker_b_id, offer_id)
            assert a_summary["is_final"] and b_summary["is_final"]
            assert (a_summary["quantity"], a_summary["amount_cents"]) == (2, 3000)
            assert (b_summary["quantity"], b_summary["amount_cents"]) == (1, 1000)
            global_stats = build_admin_global_snapshot(s)
            assert (global_stats["subscriber_final_quantity"], global_stats["subscriber_final_cents"]) == (3, 4000)
            assert s.scalar(select(func.count(SubscriberProjectFinalLine.id))) == 3
            assert s.scalar(select(func.count(MembershipEpisode.id))) == 6
            assert s.scalar(select(func.count(MembershipEvent.id))) == 9
            b_limit = s.scalar(
                select(OfferWorkerUnitLimit)
                .where(OfferWorkerUnitLimit.offer_id == offer_id)
                .where(OfferWorkerUnitLimit.worker_id == worker_b_id)
                .where(OfferWorkerUnitLimit.billing_basis == "subscriber")
            )
            assert b_limit is not None and b_limit.max_units == 1
            excluded = s.scalar(
                select(SubscriberParticipation)
                .where(SubscriberParticipation.offer_id == offer_id)
                .where(SubscriberParticipation.user_tg_id == 5)
            )
            assert excluded is not None and not excluded.is_billable
            assert excluded.exclusion_reason == "worker_limit"
            try:
                load_pair_snapshot(s, offer_id, worker_a_id)
            except LeadCountCorrectionError as exc:
                assert exc.code == "wrong_billing_basis"
            else:
                raise AssertionError("lead correction accepted a subscriber project")

        # The subscriber correction changes only financial Q, not frozen people.
        with Session.begin() as s:
            preview = preview_subscriber_count_correction(
                s,
                offer_id=offer_id,
                worker_id=worker_a_id,
                worker_offer_link_id=link_a_id,
                accepted_count=0,
            )
            assert preview.finance_state == "clear"
            correction, applied, duplicate = apply_subscriber_count_correction_tx(
                s,
                operation_key="subscriber-correction-a",
                offer_id=offer_id,
                worker_id=worker_a_id,
                worker_offer_link_id=link_a_id,
                accepted_count=0,
                reason_code="bad_audience",
                comment="reviewed",
                admin_tg_id=500,
            )
            assert not duplicate
            assert correction.correction_revision == 1
            assert applied.accepted_amount_cents == 0
        with Session.begin() as s:
            correction, _applied, duplicate = apply_subscriber_count_correction_tx(
                s,
                operation_key="subscriber-correction-a",
                offer_id=offer_id,
                worker_id=worker_a_id,
                worker_offer_link_id=link_a_id,
                accepted_count=0,
                reason_code="bad_audience",
                comment="reviewed",
                admin_tg_id=500,
            )
            assert duplicate and correction.correction_revision == 1
        with Session() as s:
            assert (get_billable_summary(s, worker_a_id, offer_id)["quantity"],
                    get_billable_summary(s, worker_a_id, offer_id)["amount_cents"]) == (0, 0)
            global_stats = build_admin_global_snapshot(s)
            assert (global_stats["subscriber_final_quantity"], global_stats["subscriber_final_cents"]) == (1, 1000)
            assert s.scalar(select(func.count(SubscriberProjectFinalLine.id))) == 3

        # A post-stop leave changes live analytics but never the immutable final.
        _event(Session, key="u1-post-stop-left", channel_id=channel_id, user_id=1,
               at=start + timedelta(minutes=11), old="administrator", new="left")
        with Session() as s:
            final = s.scalar(select(SubscriberProjectFinal).where(
                SubscriberProjectFinal.offer_id == offer_id
            ))
            assert final is not None and final.quantity == 3 and final.gross_cents == 4000
            assert final.correction_revision == 1
            assert s.scalar(select(func.count(SubscriberProjectFinalLine.id))) == 3
            stop_stats = get_project_subscriber_stats(
                s, offer_id, as_of=start + timedelta(minutes=10)
            )
            current_stats = get_project_subscriber_stats(s, offer_id)
            assert stop_stats["retention"]["cohort"] == 5
            assert stop_stats["retention"]["present"] == 4
            assert current_stats["retention"]["cohort"] == 5
            assert current_stats["retention"]["present"] == 3
            assert current_stats["retention"]["voluntary_absent"] == 1

        # A first-ever join through a closed project's exact link remains a
        # membership fact/funnel continuation, but never expands its fixed
        # subscriber cohort or creates a financial participation.
        _event(
            Session,
            key="u88-post-stop-first-join",
            channel_id=channel_id,
            user_id=88,
            at=start + timedelta(minutes=12),
            old="left",
            new="member",
            link="https://t.me/+subscriberA",
        )
        with Session() as s:
            assert s.scalar(select(SubscriberParticipation).where(
                SubscriberParticipation.offer_id == offer_id,
                SubscriberParticipation.user_tg_id == 88,
            )) is None
            assert s.scalar(select(ProjectSubscriberAcquisition).where(
                ProjectSubscriberAcquisition.offer_id == offer_id,
                ProjectSubscriberAcquisition.user_tg_id == 88,
            )) is None
            assert get_project_subscriber_stats(
                s, offer_id, as_of=start + timedelta(minutes=10)
            )["retention"]["cohort"] == 5

        # Late pre-stop evidence is quarantined instead of silently rewriting ready money.
        _event(Session, key="late-pre-stop", channel_id=channel_id, user_id=4,
               at=start + timedelta(minutes=8), old="left", new="member",
               link="https://t.me/+subscriberA")
        with Session() as s:
            final = s.scalar(select(SubscriberProjectFinal).where(
                SubscriberProjectFinal.offer_id == offer_id
            ))
            assert final is not None and final.quantity == 3
            assert s.scalar(select(func.count(SubscriberFinalDiscrepancy.id))) == 1
            disputed_summary = get_billable_summary(s, worker_a_id, offer_id)
            assert disputed_summary["is_final"]
            assert disputed_summary["blocking_reasons"] == [
                "subscriber_final_discrepancies:1"
            ]
            global_stats = build_admin_global_snapshot(s)
            assert (global_stats["subscriber_final_quantity"], global_stats["subscriber_final_cents"]) == (0, 0)
            try:
                assert_subscriber_summary_payable(disputed_summary)
            except ValueError:
                pass
            else:
                raise AssertionError("late pre-stop evidence did not block a new payout")
        with Session.begin() as s:
            discrepancy = s.scalar(select(SubscriberFinalDiscrepancy).where(
                SubscriberFinalDiscrepancy.offer_id == offer_id,
                SubscriberFinalDiscrepancy.status == "open",
            ))
            discrepancy.status = "resolved"
            discrepancy.resolved_by_tg_id = 500
            discrepancy.resolved_at = datetime.now(timezone.utc)
            discrepancy.resolution_comment = "verified; keep frozen final"
        with Session() as s:
            resolved_summary = get_billable_summary(s, worker_a_id, offer_id)
            assert not resolved_summary["blocking_reasons"]
            assert_subscriber_summary_payable(resolved_summary)
            global_stats = build_admin_global_snapshot(s)
            assert (global_stats["subscriber_final_quantity"], global_stats["subscriber_final_cents"]) == (1, 1000)

        # A review-required final can be completed by an explicit audited-style
        # decision to exclude unresolved people; membership facts remain.
        review_channel_id = channel_id - 1
        with Session.begin() as s:
            review_offer = Offer(
                title="Subscriber review exclusion",
                channel_id=review_channel_id,
                price_uah=1000,
                billing_basis="subscriber",
                join_mode="direct",
                finalization_status="open",
                description="",
                payment_enabled=False,
                start_at=start,
                is_open=True,
            )
            s.add(review_offer)
            s.flush()
            review_offer_id = int(review_offer.id)
        _event(
            Session,
            key="review-unknown",
            channel_id=review_channel_id,
            user_id=77,
            at=start + timedelta(minutes=1),
            old="left",
            new="member",
        )
        with Session.begin() as s:
            review_offer = s.get(Offer, review_offer_id)
            review_offer.is_open = False
            review_offer.stop_at = start + timedelta(minutes=2)
            review_offer.stop_reason = "manual"
            review_offer.finalization_status = "finalizing"
            review = finalize_subscriber_offer_tx(s, review_offer)
            assert review["status"] == "review_required"
            assert review["unresolved"] == 1
        with Session.begin() as s:
            forced = finalize_subscriber_offer_tx(
                s,
                s.get(Offer, review_offer_id),
                force_exclude_unresolved=True,
            )
            assert forced["status"] == "ready"
            assert forced["quantity"] == 0
            assert forced["membership_quality"] == "manual_exclusions"
        with Session() as s:
            assert s.scalar(select(func.count(MembershipEvent.id)).where(
                MembershipEvent.channel_id == review_channel_id
            )) == 1

        # Delayed events use the rate rule that was effective at Telegram's
        # event time. Rebuilding a previously admitted episode after a later
        # worker deactivation reuses the immutable event snapshot.
        temporal_channel_id = channel_id - 2
        with Session.begin() as s:
            temporal_worker = Worker(
                tg_id=103,
                username="temporal",
                display_name="Temporal",
                is_approved=True,
                approved_at=start - timedelta(days=1),
            )
            s.add(temporal_worker)
            s.flush()
            temporal_offer = Offer(
                title="Temporal subscriber rate",
                channel_id=temporal_channel_id,
                price_uah=1000,
                billing_basis="subscriber",
                join_mode="direct",
                finalization_status="open",
                description="",
                payment_enabled=False,
                start_at=start,
                is_open=True,
            )
            s.add(temporal_offer)
            s.flush()
            temporal_link = WorkerOfferLink(
                worker_id=int(temporal_worker.id),
                offer_id=int(temporal_offer.id),
                invite_link="https://t.me/+temporalRate",
                invite_code="temporalRate",
                link_name="Temporal",
                expected_join_mode="direct",
                observed_join_mode="direct",
                mode_verified_at=start,
                mode_mismatch=False,
                created_at=start,
            )
            s.add(temporal_link)
            s.flush()
            temporal_worker_id = int(temporal_worker.id)
            temporal_offer_id = int(temporal_offer.id)
            set_worker_unit_rate_tx(
                s,
                worker_id=temporal_worker_id,
                billing_basis="subscriber",
                rate_cents=1500,
                updated_by_tg_id=500,
                effective_at=start + timedelta(minutes=1),
            )
            set_worker_unit_rate_tx(
                s,
                worker_id=temporal_worker_id,
                billing_basis="subscriber",
                rate_cents=2500,
                updated_by_tg_id=500,
                effective_at=start + timedelta(minutes=3),
            )
            reset_worker_unit_rate_tx(
                s,
                worker_id=temporal_worker_id,
                billing_basis="subscriber",
                updated_by_tg_id=500,
                effective_at=start + timedelta(minutes=5),
            )

        _event(
            Session,
            key="temporal-join-1",
            channel_id=temporal_channel_id,
            user_id=90,
            at=start + timedelta(minutes=2),
            old="left",
            new="member",
            link="https://t.me/+temporalRate",
        )
        with Session.begin() as s:
            worker = s.get(Worker, temporal_worker_id)
            worker.is_approved = False
            worker.is_blocked = True
        _event(
            Session,
            key="temporal-role-rebuild",
            channel_id=temporal_channel_id,
            user_id=90,
            at=start + timedelta(minutes=2, seconds=30),
            old="member",
            new="administrator",
        )
        with Session() as s:
            episode = s.scalar(select(MembershipEpisode).where(
                MembershipEpisode.offer_id == temporal_offer_id,
                MembershipEpisode.user_tg_id == 90,
            ))
            assert episode is not None
            assert episode.rate_cents == 1500 and episode.rate_version == 1
            assert episode.admission_eligible
            opening_event = s.get(MembershipEvent, int(episode.opening_event_id))
            assert opening_event.subscriber_rate_cents == 1500
            assert opening_event.subscriber_admission_eligible is True
            assert s.scalar(select(func.count(WorkerUnitRateHistory.id)).where(
                WorkerUnitRateHistory.worker_id == temporal_worker_id
            )) == 3

        with Session.begin() as s:
            worker = s.get(Worker, temporal_worker_id)
            worker.is_approved = True
            worker.is_blocked = False
        _event(
            Session,
            key="temporal-left-1",
            channel_id=temporal_channel_id,
            user_id=90,
            at=start + timedelta(minutes=3, seconds=30),
            old="administrator",
            new="left",
        )
        _event(
            Session,
            key="temporal-join-2",
            channel_id=temporal_channel_id,
            user_id=90,
            at=start + timedelta(minutes=4),
            old="left",
            new="member",
            link="https://t.me/+temporalRate",
        )
        _event(
            Session,
            key="temporal-left-2",
            channel_id=temporal_channel_id,
            user_id=90,
            at=start + timedelta(minutes=4, seconds=30),
            old="member",
            new="left",
        )
        _event(
            Session,
            key="temporal-join-3",
            channel_id=temporal_channel_id,
            user_id=90,
            at=start + timedelta(minutes=6),
            old="left",
            new="member",
            link="https://t.me/+temporalRate",
        )
        with Session() as s:
            rates = list(s.scalars(
                select(MembershipEpisode.rate_cents)
                .where(MembershipEpisode.offer_id == temporal_offer_id)
                .where(MembershipEpisode.user_tg_id == 90)
                .order_by(MembershipEpisode.joined_at, MembershipEpisode.id)
            ).all())
            assert rates == [1500, 2500, 1000], rates

        # The immutable event commits before its projection. A simulated
        # projection crash leaves a retryable row instead of losing Telegram's
        # only delivery; the recovery pass completes it once.
        original_rebuild = membership_module._rebuild_person_tx
        def _simulated_projection_failure(*_args, **_kwargs):
            raise RuntimeError("simulated membership projection failure")
        membership_module._rebuild_person_tx = _simulated_projection_failure
        try:
            try:
                membership_module.ingest_membership_event(
                    Session,
                    event_key="durable-before-projection",
                    bot_id=999,
                    channel_id=temporal_channel_id,
                    affected_user_tg_id=91,
                    actor_tg_id=91,
                    event_at=start + timedelta(minutes=7),
                    old_status="left",
                    new_status="member",
                    invite_link="https://t.me/+temporalRate",
                    invite_creates_join_request=False,
                )
            except RuntimeError as exc:
                assert "simulated membership projection failure" in str(exc)
            else:
                raise AssertionError("simulated projection failure did not propagate")
        finally:
            membership_module._rebuild_person_tx = original_rebuild
        with Session() as s:
            durable_event = s.scalar(select(MembershipEvent).where(
                MembershipEvent.event_key == "durable-before-projection"
            ))
            assert durable_event is not None and durable_event.processed_at is None
            assert durable_event.processing_attempts == 1
        with Session.begin() as s:
            temporal_offer = s.get(Offer, temporal_offer_id)
            temporal_offer.is_open = False
            temporal_offer.stop_at = start + timedelta(minutes=8)
            temporal_offer.stop_reason = "manual"
            temporal_offer.finalization_status = "finalizing"
            blocked_final = finalize_subscriber_offer_tx(s, temporal_offer)
            assert blocked_final["status"] == "review_required", blocked_final
            assert blocked_final["membership_quality"] == "pending_events"
            assert blocked_final["pending_membership_events"] == 1
            assert "pending_membership_events:1" in blocked_final["blocking_reasons"]
        # Model the terminal retry state as well: a successful forced retry
        # must clear the live quarantine/coverage blocker without erasing the
        # historical attempt count.
        with Session.begin() as s:
            durable_event = s.scalar(select(MembershipEvent).where(
                MembershipEvent.event_key == "durable-before-projection"
            ))
            durable_event.processing_attempts = 8
            durable_event.quarantined_at = start + timedelta(minutes=7, seconds=30)
            coverage = s.get(MembershipCoverage, temporal_channel_id)
            coverage.status = "quarantine"
            coverage.reason = f"membership_event:{durable_event.id} failed 8 times"
        recovery = membership_module.process_pending_membership_events(
            Session, limit=10, force=True
        )
        assert recovery["processed"] == 1 and not recovery["failed"], recovery
        assert recovery["refinalized_offer_ids"] == [temporal_offer_id], recovery
        with Session() as s:
            durable_event = s.scalar(select(MembershipEvent).where(
                MembershipEvent.event_key == "durable-before-projection"
            ))
            assert durable_event.processed_at is not None
            assert durable_event.quarantined_at is None
            assert durable_event.processing_attempts == 8
            coverage = s.get(MembershipCoverage, temporal_channel_id)
            assert coverage.status == "healthy" and coverage.reason == ""
            ready_final = s.scalar(select(SubscriberProjectFinal).where(
                SubscriberProjectFinal.offer_id == temporal_offer_id
            ))
            assert ready_final is not None and ready_final.status == "ready"
            assert ready_final.quantity == 2
            assert s.scalar(select(SubscriberParticipation).where(
                SubscriberParticipation.offer_id == temporal_offer_id,
                SubscriberParticipation.user_tg_id == 91,
            )) is not None

        # Reconciliation is a durable point-in-time observation, not a made-up
        # membership event. It can update the current state, but cannot create
        # an episode/source/unit; a newer Telegram event wins by revision.
        membership_module.set_membership_coverage(
            Session,
            channel_id=temporal_channel_id,
            status="no_rights",
            reason="test gap",
            observed_at=start + timedelta(minutes=9),
        )
        coverage_change = membership_module.set_membership_coverage(
            Session,
            channel_id=temporal_channel_id,
            status="healthy",
            observed_at=start + timedelta(minutes=10),
        )
        assert coverage_change["previous_status"] == "no_rights"
        queued = queue_known_membership_reconciliations(
            Session,
            channel_id=temporal_channel_id,
            requested_at=start + timedelta(minutes=10),
        )
        assert queued["known"] == 2 and queued["queued"] == 2, queued
        duplicate_queue = queue_known_membership_reconciliations(
            Session,
            channel_id=temporal_channel_id,
            requested_at=start + timedelta(minutes=10),
        )
        assert duplicate_queue["queued"] == 0
        claimed = claim_membership_reconcile_jobs(Session, limit=1)
        assert len(claimed) == 1
        first_job = claimed[0]
        with Session() as s:
            event_count_before = int(s.scalar(select(func.count(MembershipEvent.id))) or 0)
            episode_count_before = int(s.scalar(select(func.count(MembershipEpisode.id))) or 0)
            participation_count_before = int(s.scalar(select(func.count(SubscriberParticipation.id))) or 0)
        applied_reconcile = apply_membership_reconcile_result(
            Session,
            job_id=int(first_job["job_id"]),
            observed_status="left",
            observed_at=start + timedelta(minutes=10, seconds=1),
        )
        assert applied_reconcile["status"] == "applied"
        with Session() as s:
            state = s.scalar(select(MembershipState).where(
                MembershipState.channel_id == temporal_channel_id,
                MembershipState.user_tg_id == int(first_job["user_tg_id"]),
            ))
            assert state is not None and state.is_present is False
            assert state.confidence == "reconciled"
            assert int(s.scalar(select(func.count(MembershipEvent.id))) or 0) == event_count_before
            assert int(s.scalar(select(func.count(MembershipEpisode.id))) or 0) == episode_count_before
            assert int(s.scalar(select(func.count(SubscriberParticipation.id))) or 0) == participation_count_before

        second_job = claim_membership_reconcile_jobs(Session, limit=1)[0]
        _event(
            Session,
            key="reconcile-newer-event-wins",
            channel_id=temporal_channel_id,
            user_id=int(second_job["user_tg_id"]),
            at=start + timedelta(minutes=11),
            old="member",
            new="administrator",
        )
        stale_reconcile = apply_membership_reconcile_result(
            Session,
            job_id=int(second_job["job_id"]),
            observed_status="left",
            observed_at=start + timedelta(minutes=11, seconds=1),
        )
        assert stale_reconcile["status"] == "stale"
        with Session() as s:
            state = s.scalar(select(MembershipState).where(
                MembershipState.channel_id == temporal_channel_id,
                MembershipState.user_tg_id == int(second_job["user_tg_id"]),
            ))
            job = s.get(MembershipReconcileJob, int(second_job["job_id"]))
            assert state is not None and state.is_present is True
            assert state.confidence == "event"
            assert job is not None and job.status == "stale"

        # A failed network check keeps the last known state untouched and is
        # retried durably rather than converting anybody to absent.
        membership_module.set_membership_coverage(
            Session,
            channel_id=temporal_channel_id,
            status="gap",
            reason="retry generation",
        )
        membership_module.set_membership_coverage(
            Session,
            channel_id=temporal_channel_id,
            status="healthy",
        )
        queue_known_membership_reconciliations(
            Session, channel_id=temporal_channel_id
        )
        retry_job = claim_membership_reconcile_jobs(Session, limit=1)[0]
        with Session() as s:
            state_before = s.scalar(select(MembershipState).where(
                MembershipState.channel_id == temporal_channel_id,
                MembershipState.user_tg_id == int(retry_job["user_tg_id"]),
            ))
            state_before_snapshot = (
                state_before.is_present,
                state_before.status,
                state_before.confidence,
                state_before.revision,
            )
        failed_reconcile = fail_membership_reconcile_job(
            Session,
            job_id=int(retry_job["job_id"]),
            error="simulated timeout",
        )
        assert failed_reconcile["status"] == "pending"
        with Session() as s:
            state_after = s.scalar(select(MembershipState).where(
                MembershipState.channel_id == temporal_channel_id,
                MembershipState.user_tg_id == int(retry_job["user_tg_id"]),
            ))
            assert (
                state_after.is_present,
                state_after.status,
                state_after.confidence,
                state_after.revision,
            ) == state_before_snapshot

        engine.dispose()

    print("subscriber billing regression: OK")


if __name__ == "__main__":
    run()
