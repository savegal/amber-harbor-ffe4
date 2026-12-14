"""Deterministic formula checks for worker day/week/month Rich statistics."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from db import (
    Base,
    FinancialAdjustment,
    Lead,
    Offer,
    OfferWorkerFinal,
    OfferWorkerFinalLead,
    OfferWorkerRateOverride,
    SubscriberParticipation,
    SubscriberProjectFinal,
    SubscriberProjectFinalLine,
    Worker,
)
from stats_service import (
    build_worker_my_stats_snapshot,
    build_worker_period_snapshots,
    build_worker_total_snapshot,
    calendar_week_window_utc,
    get_worker_stats_oldest_timestamp,
)
from utils import get_ukraine_tz


def _utc(year: int, month: int, day: int, hour: int = 10) -> datetime:
    return datetime(year, month, day, hour, tzinfo=timezone.utc)


def main() -> int:
    now_utc = _utc(2026, 8, 30, 12)
    analytics_tz = get_ukraine_tz()
    with TemporaryDirectory(prefix="worker_stats_periods_") as temp_dir:
        engine = create_engine(
            f"sqlite:///{Path(temp_dir) / 'worker_stats.sqlite3'}",
            future=True,
        )
        Session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
        Base.metadata.create_all(engine)

        with Session.begin() as s:
            worker = Worker(tg_id=88001, display_name="Period Worker", is_approved=True)
            open_offer = Offer(
                title="Open",
                channel_id=-10088001,
                price_uah=1_000,
                description="",
                is_open=True,
                start_at=_utc(2026, 6, 1),
            )
            closed_offer = Offer(
                title="Closed",
                channel_id=-10088002,
                price_uah=500,
                description="",
                is_open=False,
                start_at=_utc(2026, 7, 1),
                stop_at=_utc(2026, 8, 30, 11),
            )
            s.add_all([worker, open_offer, closed_offer])
            s.flush()

            live_dates = (
                _utc(2026, 8, 30, 8),   # today
                _utc(2026, 8, 24),      # current Monday-to-Sunday week
                _utc(2026, 8, 23),      # previous week
                _utc(2026, 8, 1),       # current month, earlier week
                _utc(2026, 7, 15),      # previous month
                _utc(2026, 6, 10),      # older lifetime history
            )
            for index, created_at in enumerate(live_dates, start=1):
                s.add(Lead(
                    worker_id=worker.id,
                    offer_id=open_offer.id,
                    user_tg_id=90000 + index,
                    source_channel_id=open_offer.channel_id,
                    invited_by_link=f"https://t.me/+live{index}",
                    worker_price_uah=1_000,
                    created_at=created_at,
                ))

            s.add(OfferWorkerFinal(
                offer_id=closed_offer.id,
                worker_id=worker.id,
                raw_leads=2,
                final_earned_cents=1_000,
                snapshot_complete=True,
                created_at=closed_offer.stop_at,
            ))
            s.add_all([
                OfferWorkerFinalLead(
                    offer_id=closed_offer.id,
                    worker_id=worker.id,
                    source_lead_id=70001,
                    user_tg_id=97001,
                    invited_by_link="https://t.me/+frozen1",
                    worker_price_uah=500,
                    created_at=_utc(2026, 8, 29),
                ),
                OfferWorkerFinalLead(
                    offer_id=closed_offer.id,
                    worker_id=worker.id,
                    source_lead_id=70002,
                    user_tg_id=97002,
                    invited_by_link="https://t.me/+frozen2",
                    worker_price_uah=500,
                    created_at=_utc(2026, 7, 20),
                ),
                # A deliberate post-stop personal rate must affect every
                # worker statistics period containing a frozen application.
                OfferWorkerRateOverride(
                    offer_id=closed_offer.id,
                    worker_id=worker.id,
                    rate_uah=1_500,
                    updated_by_admin_id=999,
                ),
                FinancialAdjustment(
                    worker_id=worker.id,
                    offer_id=open_offer.id,
                    kind="accounting_correction",
                    amount_uah=250,
                    created_at=_utc(2026, 8, 30, 9),
                ),
                FinancialAdjustment(
                    worker_id=worker.id,
                    offer_id=open_offer.id,
                    kind="admin_deduction",
                    amount_uah=-100,
                    created_at=_utc(2026, 7, 16),
                ),
                # Technical settlement rows must never be counted twice in
                # the worker's visible earnings.
                FinancialAdjustment(
                    worker_id=worker.id,
                    offer_id=open_offer.id,
                    kind="admin_deduction_offset",
                    amount_uah=-500,
                    created_at=_utc(2026, 8, 30, 9),
                ),
            ])

        with Session() as s:
            snapshot = build_worker_my_stats_snapshot(
                s, worker.id, now_utc, analytics_tz
            )
            assert snapshot["today"]["lead_count"] == 1
            assert snapshot["today"]["lead_earned_cents"] == 1_000
            assert snapshot["today"]["adjustment_cents"] == 250
            assert snapshot["today"]["total_earned_cents"] == 1_250

            assert snapshot["current_week"]["lead_count"] == 3
            assert snapshot["current_week"]["lead_earned_cents"] == 3_500
            assert snapshot["current_week"]["total_earned_cents"] == 3_750
            assert snapshot["prev_week"]["lead_count"] == 1
            assert snapshot["prev_week"]["total_earned_cents"] == 1_000

            assert snapshot["current_month"]["lead_count"] == 5
            assert snapshot["current_month"]["lead_earned_cents"] == 5_500
            assert snapshot["current_month"]["total_earned_cents"] == 5_750
            assert snapshot["prev_month"]["lead_count"] == 2
            assert snapshot["prev_month"]["lead_earned_cents"] == 2_500
            assert snapshot["prev_month"]["adjustment_cents"] == -100
            assert snapshot["prev_month"]["total_earned_cents"] == 2_400

            total = build_worker_total_snapshot(s, worker.id)
            assert total["lead_count"] == 8
            assert total["lead_earned_cents"] == 9_000
            assert total["adjustment_cents"] == 150
            assert total["total_earned_cents"] == 9_150
            assert snapshot["total"] == total

            oldest = get_worker_stats_oldest_timestamp(s, worker.id)
            assert oldest == _utc(2026, 6, 10)

            current_week_start, current_week_end = calendar_week_window_utc(
                now_utc, analytics_tz
            )
            previous_week_start, previous_week_end = calendar_week_window_utc(
                now_utc, analytics_tz, offset_weeks=-1
            )
            arbitrary = build_worker_period_snapshots(s, worker.id, {
                "current_week_to_now": (current_week_start, now_utc),
                "previous_week": (previous_week_start, previous_week_end),
            })
            assert arbitrary["current_week_to_now"] == snapshot["current_week"]
            assert arbitrary["previous_week"] == snapshot["prev_week"]
            assert current_week_end > now_utc

        # An incomplete legacy request final must not hide an older paid
        # subscriber settlement from the day/week/month navigation.
        with Session.begin() as s:
            legacy_worker = Worker(tg_id=88002, is_approved=True)
            legacy_offer = Offer(
                title="Legacy request", channel_id=-10088003,
                price_uah=100, description="", is_open=False,
                start_at=_utc(2026, 6, 1),
            )
            subscriber_offer = Offer(
                title="Old subscribers", channel_id=-10088004,
                price_uah=200, description="", billing_basis="subscriber",
                join_mode="direct",
                is_open=False, start_at=_utc(2026, 5, 1),
            )
            s.add_all([legacy_worker, legacy_offer, subscriber_offer])
            s.flush()
            s.add(Lead(
                worker_id=legacy_worker.id, offer_id=legacy_offer.id,
                user_tg_id=98001, worker_price_uah=100,
                invited_by_link="https://t.me/+legacy", created_at=_utc(2026, 6, 10),
            ))
            s.add(OfferWorkerFinal(
                offer_id=legacy_offer.id, worker_id=legacy_worker.id,
                raw_leads=1, final_earned_cents=100,
                snapshot_complete=False, created_at=_utc(2026, 6, 11),
            ))
            subscriber_final = SubscriberProjectFinal(
                offer_id=subscriber_offer.id, status="ready",
                stop_at=_utc(2026, 5, 10), quantity=1, gross_cents=200,
            )
            s.add(subscriber_final)
            s.flush()
            s.add(SubscriberProjectFinalLine(
                final_id=subscriber_final.id, offer_id=subscriber_offer.id,
                channel_id=subscriber_offer.channel_id, user_tg_id=98002,
                worker_id=legacy_worker.id, membership_episode_id=1,
                rate_cents=200, amount_cents=200,
                source_confidence="exact", joined_at=_utc(2026, 5, 3),
                final_version=1,
            ))
            legacy_worker_id = int(legacy_worker.id)
        with Session() as s:
            assert get_worker_stats_oldest_timestamp(s, legacy_worker_id) == _utc(2026, 5, 10)
            may = build_worker_period_snapshots(s, legacy_worker_id, {
                "may_10": (_utc(2026, 5, 10, 0), _utc(2026, 5, 11, 0)),
            })["may_10"]
            assert may["subscriber_count"] == 1
            assert may["subscriber_earned_cents"] == 200

        with Session.begin() as s:
            current_subscriber_offer = Offer(
                title="Open subscribers", channel_id=-10088005,
                price_uah=300, description="", billing_basis="subscriber",
                join_mode="direct", is_open=True, start_at=_utc(2026, 8, 1),
            )
            s.add(current_subscriber_offer)
            s.flush()
            s.add(SubscriberParticipation(
                offer_id=current_subscriber_offer.id,
                channel_id=current_subscriber_offer.channel_id,
                user_tg_id=98003, first_episode_id=3, current_episode_id=3,
                first_worker_id=legacy_worker_id,
                current_worker_id=legacy_worker_id,
                current_joined_at=_utc(2026, 8, 29),
                source_confidence="exact", is_present=True,
                is_eligible=True, is_billable=True,
                rate_cents=300, latest_event_id=3,
            ))
        with Session() as s:
            totals = build_worker_total_snapshot(s, legacy_worker_id)
            assert totals["subscriber_count"] == 1
            assert totals["provisional_subscriber_count"] == 1
            assert totals["subscriber_earned_cents"] == 200

        engine.dispose()

    print("OK: worker day/week/month formulas and personal-rate history passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
