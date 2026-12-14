"""Regressions for the nine findings in SUBSCRIBERS_REVIEW_FINDINGS.md."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

from sqlalchemy import create_engine, event, select
from sqlalchemy.orm import sessionmaker


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from billable_units_service import get_billable_summary
from db import (
    Base,
    MembershipCoverage,
    MembershipCoverageGap,
    MembershipEpisode,
    MembershipState,
    Offer,
    OfferWorkerRateOverride,
    SubscriberAttributionResolution,
    SubscriberParticipation,
    Worker,
    WorkerOfferLink,
)
from membership_service import (
    _record_membership_projection_failure,
    accept_membership_event,
    apply_membership_reconcile_result,
    claim_membership_reconcile_jobs,
    confirm_subscriber_source,
    finalize_subscriber_offer_tx,
    ingest_membership_event,
    queue_known_membership_reconciliations,
    recalculate_offer_allocations_tx,
    set_membership_coverage,
)
from stats_service import build_admin_global_snapshot, build_worker_total_snapshot
from subscriber_stats import get_project_subscriber_stats


START = datetime(2026, 9, 15, 8, 0, tzinfo=timezone.utc)


def _event(Session, *, key: str, channel: int, user: int, minute: int,
           old: str, new: str, link: str = ""):
    return ingest_membership_event(
        Session,
        event_key=key,
        bot_id=77,
        channel_id=channel,
        affected_user_tg_id=user,
        actor_tg_id=user,
        event_at=START + timedelta(minutes=minute),
        old_status=old,
        new_status=new,
        invite_link=link,
        invite_creates_join_request=False if link else None,
    )


def _offer_and_links(Session, *, channel: int, basis: str, workers: list[int], suffix: str):
    with Session.begin() as s:
        offer = Offer(
            title=f"Review {suffix}",
            channel_id=channel,
            price_uah=1000,
            billing_basis=basis,
            join_mode="direct" if basis == "subscriber" else "approval_required",
            finalization_status="open",
            description="",
            payment_enabled=False,
            start_at=START,
            is_open=True,
        )
        s.add(offer)
        s.flush()
        links = []
        for index, worker_id in enumerate(workers):
            code = f"{suffix}{index}"
            link = WorkerOfferLink(
                worker_id=worker_id,
                offer_id=int(offer.id),
                invite_link=f"https://t.me/+{code}",
                invite_code=code,
                link_name=code,
                expected_join_mode=(
                    "direct" if basis == "subscriber" else "approval_required"
                ),
                observed_join_mode=(
                    "direct" if basis == "subscriber" else "approval_required"
                ),
                mode_verified_at=START,
                mode_mismatch=False,
            )
            s.add(link)
            links.append(link)
        s.flush()
        return int(offer.id), [int(link.id) for link in links], [link.invite_link for link in links]


async def _check_durable_accept_retry() -> None:
    import app

    original = app._accept_membership_event
    attempts: list[dict[str, object]] = []

    def flaky(_factory, **payload):
        attempts.append(dict(payload))
        if len(attempts) == 1:
            raise OSError("temporary database outage")
        return {"event_id": 42, "duplicate": False}

    app._accept_membership_event = flaky
    try:
        result = await app._accept_membership_event_durably({
            "bot_id": 77,
            "update_id": 123,
            "channel_id": -1001,
            "affected_user_tg_id": 9,
            "event_at": START,
            "old_status": "left",
            "new_status": "member",
        })
    finally:
        app._accept_membership_event = original
    assert result["event_id"] == 42 and len(attempts) == 2
    assert attempts[0]["received_at"] == attempts[1]["received_at"]


def run() -> None:
    asyncio.run(_check_durable_accept_retry())
    with TemporaryDirectory() as tmp:
        engine = create_engine(f"sqlite:///{Path(tmp) / 'review.sqlite3'}")
        Base.metadata.create_all(engine)
        Session = sessionmaker(bind=engine, expire_on_commit=False)
        accepted = accept_membership_event(
            Session,
            event_key="quarantine-gap",
            bot_id=77,
            channel_id=-1001999,
            affected_user_tg_id=999,
            actor_tg_id=999,
            event_at=START,
            old_status="left",
            new_status="member",
        )
        for _ in range(8):
            _record_membership_projection_failure(
                Session, int(accepted["event_id"]), RuntimeError("projection failed")
            )
        with Session() as s:
            coverage = s.get(MembershipCoverage, -1001999)
            gap = s.scalar(select(MembershipCoverageGap).where(
                MembershipCoverageGap.channel_id == -1001999,
                MembershipCoverageGap.ended_at.is_(None),
            ))
            assert coverage is not None and coverage.status == "quarantine"
            assert gap is not None
            assert gap.reason == f"membership_event:{int(accepted['event_id'])} quarantined"

        with Session.begin() as s:
            a = Worker(tg_id=9001, username="a", display_name="A", is_approved=True)
            b = Worker(tg_id=9002, username="b", display_name="B", is_approved=True)
            s.add_all([a, b])
            s.flush()
            worker_a, worker_b = int(a.id), int(b.id)

        # #2: a pre-stop reconciliation to absent removes the provisional unit
        # and the stop slice never pays the still-open historical episode.
        offer_absent, _ids, links = _offer_and_links(
            Session, channel=-1002001, basis="subscriber", workers=[worker_a], suffix="abs"
        )
        _event(Session, key="abs-join", channel=-1002001, user=1, minute=1,
               old="left", new="member", link=links[0])
        queued = queue_known_membership_reconciliations(Session, channel_id=-1002001)
        assert queued["queued"] == 1
        job = claim_membership_reconcile_jobs(Session, limit=1)[0]
        reconciled = apply_membership_reconcile_result(
            Session,
            job_id=job["job_id"],
            observed_status="left",
            observed_at=START + timedelta(minutes=2),
        )
        assert reconciled["affected_offer_ids"] == [offer_absent]
        with Session.begin() as s:
            participation = s.scalar(select(SubscriberParticipation).where(
                SubscriberParticipation.offer_id == offer_absent
            ))
            assert participation is not None and not participation.is_billable
            offer = s.get(Offer, offer_absent)
            offer.is_open = False
            offer.stop_at = START + timedelta(minutes=3)
            offer.finalization_status = "finalizing"
            final = finalize_subscriber_offer_tx(s, offer)
            assert final["status"] == "ready" and final["quantity"] == 0, final
        with Session() as s:
            assert s.scalar(select(MembershipState).where(
                MembershipState.channel_id == -1002001,
                MembershipState.user_tg_id == 1,
            )).is_present is False

        # #3: restoring current rights closes, but never erases, the gap.
        offer_gap, _ids, links = _offer_and_links(
            Session, channel=-1002002, basis="subscriber", workers=[worker_a], suffix="gap"
        )
        _event(Session, key="gap-join", channel=-1002002, user=2, minute=1,
               old="left", new="member", link=links[0])
        set_membership_coverage(
            Session, channel_id=-1002002, status="no_rights",
            reason="bot_status:left", observed_at=START + timedelta(minutes=2),
        )
        with Session.begin() as s:
            offer = s.get(Offer, offer_gap)
            offer.is_open = False
            offer.stop_at = START + timedelta(minutes=3)
            offer.finalization_status = "finalizing"
            assert finalize_subscriber_offer_tx(s, offer)["status"] == "review_required"
        set_membership_coverage(
            Session, channel_id=-1002002, status="healthy",
            observed_at=START + timedelta(minutes=4),
        )
        with Session.begin() as s:
            still_blocked = finalize_subscriber_offer_tx(s, s.get(Offer, offer_gap))
            assert still_blocked["status"] == "review_required", still_blocked
            accepted_risk = finalize_subscriber_offer_tx(
                s, s.get(Offer, offer_gap), force_exclude_unresolved=True
            )
            assert accepted_risk["status"] == "ready"
            assert accepted_risk["membership_quality"] == "manual_coverage_decision"

        # #4/#5: subscriber money is separate from leads, is visible in worker
        # and global statistics, and obeys the audited final rate override.
        offer_money, _ids, links = _offer_and_links(
            Session, channel=-1002003, basis="subscriber", workers=[worker_a], suffix="money"
        )
        for user in (10, 11, 12):
            _event(Session, key=f"money-{user}", channel=-1002003, user=user,
                   minute=user - 9, old="left", new="member", link=links[0])
        with Session.begin() as s:
            offer = s.get(Offer, offer_money)
            offer.is_open = False
            offer.stop_at = START + timedelta(minutes=5)
            offer.finalization_status = "finalizing"
            assert finalize_subscriber_offer_tx(s, offer)["gross_cents"] == 3000
            s.add(OfferWorkerRateOverride(
                offer_id=offer_money, worker_id=worker_a, rate_uah=2000
            ))
        with Session() as s:
            pricing = get_billable_summary(s, worker_a, offer_money)
            assert (pricing["quantity"], pricing["amount_cents"]) == (3, 6000)
            assert pricing["rate_basis"] == "offer_worker_rate_override"
            worker_stats = build_worker_total_snapshot(s, worker_a)
            assert worker_stats["lead_count"] == 0
            assert worker_stats["subscriber_count"] >= 3
            assert worker_stats["subscriber_earned_cents"] >= 6000
            assert worker_stats["total_earned_cents"] >= 6000
            global_stats = build_admin_global_snapshot(s)
            assert global_stats["subscriber_join_events"] >= 3
            assert global_stats["subscriber_final_quantity"] >= 3
            assert global_stats["subscriber_final_cents"] >= 6000

        # #6: membership cohort/retention exists for join-request billing too.
        offer_lead, _ids, links = _offer_and_links(
            Session, channel=-1002004, basis="join_request", workers=[worker_a], suffix="lead"
        )
        _event(Session, key="lead-join", channel=-1002004, user=20, minute=1,
               old="left", new="member", link=links[0])
        _event(Session, key="lead-left", channel=-1002004, user=20, minute=2,
               old="member", new="left")
        with Session() as s:
            stats = get_project_subscriber_stats(s, offer_lead)
            assert stats["retention"]["cohort"] == 1, stats
            assert stats["retention"]["voluntary_absent"] == 1, stats

        # #7: intersections use the effective manual resolution, not raw event fields.
        offer_cross, link_ids, links = _offer_and_links(
            Session, channel=-1002005, basis="subscriber",
            workers=[worker_a, worker_b], suffix="cross"
        )
        _event(Session, key="cross-unknown", channel=-1002005, user=30, minute=1,
               old="left", new="member")
        with Session() as s:
            episode_id = int(s.scalar(select(MembershipEpisode).where(
                MembershipEpisode.offer_id == offer_cross,
                MembershipEpisode.user_tg_id == 30,
            )).id)

        def deny_revoked_access(_session, _offer_id, _worker_id):
            raise ValueError("Permission revoked during confirmation")

        try:
            confirm_subscriber_source(
                Session, offer_id=offer_cross, user_tg_id=30,
                membership_episode_id=episode_id,
                worker_offer_link_id=link_ids[0], decided_by_tg_id=99,
                comment="checked source A", authorization_check=deny_revoked_access,
            )
        except ValueError as exc:
            assert "Permission revoked" in str(exc)
        else:
            raise AssertionError("Source confirmation bypassed the transaction authorization")
        with Session() as s:
            assert s.scalar(select(SubscriberAttributionResolution.id).where(
                SubscriberAttributionResolution.offer_id == offer_cross,
                SubscriberAttributionResolution.user_tg_id == 30,
            )) is None
        confirm_subscriber_source(
            Session,
            offer_id=offer_cross,
            user_tg_id=30,
            membership_episode_id=episode_id,
            worker_offer_link_id=link_ids[0],
            decided_by_tg_id=99,
            comment="checked source A",
        )
        _event(Session, key="cross-left", channel=-1002005, user=30, minute=2,
               old="member", new="left")
        _event(Session, key="cross-b", channel=-1002005, user=30, minute=3,
               old="left", new="member", link=links[1])
        with Session() as s:
            stats = get_project_subscriber_stats(s, offer_cross)
            assert stats["link_intersection_users"] == 1, stats
            assert stats["worker_intersection_users"] == 1, stats

        # #8: allocations issue a bounded number of SQL statements for 1000 rows.
        offer_perf, _ids, _links = _offer_and_links(
            Session, channel=-1002006, basis="subscriber", workers=[worker_a], suffix="perf"
        )
        with Session.begin() as s:
            s.add_all([
                SubscriberParticipation(
                    offer_id=offer_perf,
                    channel_id=-1002006,
                    user_tg_id=10000 + index,
                    first_episode_id=10000 + index,
                    current_episode_id=10000 + index,
                    first_worker_id=worker_a,
                    first_worker_offer_link_id=None,
                    current_worker_id=worker_a,
                    current_worker_offer_link_id=None,
                    current_joined_at=START + timedelta(seconds=index),
                    source_confidence="telegram_link_exact",
                    is_present=True,
                    is_eligible=True,
                    is_billable=False,
                    exclusion_reason="",
                    rate_cents=1000,
                    rate_version=1,
                    latest_event_id=10000 + index,
                )
                for index in range(1000)
            ])
        statements = 0

        def count_sql(*_args, **_kwargs):
            nonlocal statements
            statements += 1

        event.listen(engine, "before_cursor_execute", count_sql)
        try:
            with Session.begin() as s:
                result = recalculate_offer_allocations_tx(s, offer_perf)
                assert result["quantity"] == 1000
        finally:
            event.remove(engine, "before_cursor_execute", count_sql)
        assert statements < 30, statements

        # #9: generated copy uses domain labels and subscriber units.
        import app
        original_session = app.session
        app.session = Session
        try:
            rate_panel = app._build_offer_rate_override_panel(offer_money)
            assert rate_panel is not None
            rate_text = rate_panel[0]
            assert "руб. / подписчика" in rate_text
            assert "руб. / заявку" not in rate_text
            detail = app._build_admin_offer_detail_view(offer_money)
            assert detail is not None
            detail_text = detail[0]
            assert "готов к выплате" in detail_text
            assert "полная история событий" in detail_text
            assert "`ready`" not in detail_text and "`complete_events`" not in detail_text
        finally:
            app.session = original_session

        engine.dispose()

    print(
        "subscriber review findings regression: OK "
        f"(1000-row allocation: {statements} SQL statements)"
    )


if __name__ == "__main__":
    run()
