"""Deterministic audit of every formula used by global administrator stats."""

from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app
from db import (
    Base,
    Lead,
    Offer,
    OfferWorkerFinal,
    OfferWorkerFinalLead,
    OfferWorkerLinkLeadOverride,
    Payment,
    SubscriberParticipation,
    Worker,
)
from stats_service import (
    build_admin_global_snapshot,
    calendar_week_window_utc,
    get_admin_global_oldest_timestamp,
)
from traffic_quality import get_global_language_quality
from utils import get_ukraine_tz


def _assert_snapshot(snapshot: dict[str, object], expected: dict[str, int]) -> None:
    for key, value in expected.items():
        assert int(snapshot[key]) == int(value), (key, snapshot[key], value, snapshot)


def main() -> int:
    tz = get_ukraine_tz()
    now = datetime(2026, 3, 30, 12, tzinfo=timezone.utc)
    current_start, current_end = calendar_week_window_utc(now, tz)
    previous_start, previous_end = calendar_week_window_utc(now, tz, offset_weeks=-1)

    assert current_start == datetime(2026, 3, 29, 21, tzinfo=timezone.utc)
    assert current_end == datetime(2026, 4, 5, 21, tzinfo=timezone.utc)
    assert previous_start == datetime(2026, 3, 22, 22, tzinfo=timezone.utc)
    assert previous_end == current_start
    assert current_end - current_start == timedelta(days=7)
    assert previous_end - previous_start == timedelta(days=6, hours=23)
    assert app._global_stats_query_end(now, "week", 0, current_end) == now
    comparison_start, comparison_end = app._global_stats_previous_comparison_bounds(
        now,
        tz,
        "week",
        0,
        current_start,
        current_end,
    )
    assert comparison_start == previous_start
    assert comparison_end - comparison_start == now - current_start
    full_comparison_start, full_comparison_end = app._global_stats_previous_comparison_bounds(
        now,
        tz,
        "week",
        -1,
        previous_start,
        previous_end,
    )
    assert full_comparison_start == calendar_week_window_utc(now, tz, offset_weeks=-2)[0]
    assert full_comparison_end == previous_start

    march_start, march_end = app._calendar_month_window_utc(now, tz)
    assert march_start == datetime(2026, 2, 28, 22, tzinfo=timezone.utc)
    assert march_end == datetime(2026, 3, 31, 21, tzinfo=timezone.utc)
    leap_reference = datetime(2028, 2, 15, 12, tzinfo=timezone.utc)
    leap_start, leap_end = app._calendar_month_window_utc(leap_reference, tz)
    assert leap_start.astimezone(tz).date().isoformat() == "2028-02-01"
    assert leap_end.astimezone(tz).date().isoformat() == "2028-03-01"

    with TemporaryDirectory(ignore_cleanup_errors=True) as tmp_dir:
        db_path = Path(tmp_dir) / "global_stats_formulas.sqlite3"
        engine = create_engine(f"sqlite:///{db_path}", future=True)
        Session = sessionmaker(
            bind=engine,
            autoflush=False,
            autocommit=False,
            expire_on_commit=False,
        )
        Base.metadata.create_all(engine)

        with Session() as s:
            worker_one = Worker(
                tg_id=101,
                display_name="Current",
                is_approved=True,
                created_at=current_start,
                approved_at=current_end - timedelta(microseconds=1),
            )
            worker_two = Worker(
                tg_id=102,
                display_name="Previous",
                is_approved=True,
                created_at=previous_start,
                # An exclusive end boundary must not enter the current week.
                approved_at=current_end,
            )
            admin = Worker(
                tg_id=999,
                display_name="Administrator",
                is_approved=True,
                created_at=now - timedelta(days=500),
                approved_at=current_start,
            )
            s.add_all([worker_one, worker_two, admin])
            s.flush()

            active = Offer(
                title="Active",
                channel_id=-1001,
                price_uah=100,
                description="",
                is_open=True,
                start_at=current_start,
            )
            closed = Offer(
                title="Closed",
                channel_id=-1002,
                price_uah=100,
                description="",
                is_open=False,
                start_at=previous_start,
                stop_at=current_start,
            )
            end_boundary = Offer(
                title="End boundary",
                channel_id=-1003,
                price_uah=100,
                description="",
                is_open=False,
                start_at=current_end,
                stop_at=current_end,
            )
            s.add_all([active, closed, end_boundary])
            s.flush()

            s.add_all([
                Lead(worker_id=worker_one.id, offer_id=active.id, user_tg_id=1, source_channel_id=-1001, invited_by_link="a", language_code="ru", created_at=current_start),
                Lead(worker_id=worker_one.id, offer_id=active.id, user_tg_id=2, source_channel_id=-1001, invited_by_link="a", language_code="de", created_at=current_end - timedelta(microseconds=1)),
                Lead(worker_id=worker_one.id, offer_id=active.id, user_tg_id=3, source_channel_id=-1001, invited_by_link="a", language_code="ru", created_at=current_end),
                Lead(worker_id=worker_two.id, offer_id=active.id, user_tg_id=4, source_channel_id=-1001, invited_by_link="b", language_code="uk", created_at=previous_start),
                Lead(worker_id=worker_two.id, offer_id=active.id, user_tg_id=5, source_channel_id=-1001, invited_by_link="b", language_code="uk", created_at=previous_end - timedelta(microseconds=1)),
                Lead(worker_id=admin.id, offer_id=active.id, user_tg_id=6, source_channel_id=-1001, invited_by_link="admin", language_code="ar", created_at=current_start),
            ])

            final = OfferWorkerFinal(
                offer_id=closed.id,
                worker_id=worker_one.id,
                raw_leads=2,
                final_earned_cents=200,
                snapshot_complete=True,
                created_at=current_start,
            )
            s.add(final)
            s.flush()
            s.add_all([
                OfferWorkerFinalLead(offer_id=closed.id, worker_id=worker_one.id, source_lead_id=1001, user_tg_id=1001, invited_by_link="closed", language_code="ru", worker_price_uah=100, created_at=previous_start),
                OfferWorkerFinalLead(offer_id=closed.id, worker_id=worker_one.id, source_lead_id=1002, user_tg_id=1002, invited_by_link="closed", language_code="de", worker_price_uah=100, created_at=current_start),
            ])

            s.add_all([
                Payment(worker_id=worker_one.id, usdt_trc20="one", amount_uah=1000, status="paid", created_at=current_start, processed_at=current_start),
                Payment(worker_id=worker_two.id, usdt_trc20="two", amount_uah=2000, status="paid", created_at=previous_start, processed_at=current_start),
                Payment(worker_id=worker_one.id, usdt_trc20="pending", amount_uah=500, status="pending", created_at=previous_start),
                Payment(worker_id=worker_two.id, usdt_trc20="rejected", amount_uah=300, status="rejected", created_at=previous_start, processed_at=current_start),
                Payment(worker_id=worker_two.id, usdt_trc20="end", amount_uah=400, status="declined", created_at=previous_start, processed_at=current_end),
                Payment(worker_id=admin.id, usdt_trc20="admin", amount_uah=9000, status="paid", created_at=current_start, processed_at=current_start),
            ])
            s.commit()

        excluded_admins = [999]
        with Session() as s:
            current = build_admin_global_snapshot(
                s,
                start_utc=current_start,
                end_utc=current_end,
                exclude_worker_tg_ids=excluded_admins,
            )
            _assert_snapshot(current, {
                "raw_leads": 2,
                "calculated_leads": 3,
                "active_workers": 1,
                "projects_with_leads": 2,
                "workers_created": 1,
                "workers_approved": 1,
                "offers_started": 1,
                "offers_stopped": 1,
                "workers_total": 2,
                "workers_approved_total": 2,
                "offers_total": 3,
                "offers_active_total": 1,
                "payment_created_count": 1,
                "payment_created_cents": 1000,
                "paid_count": 2,
                "paid_cents": 3000,
                "rejected_count": 1,
                "rejected_cents": 300,
                "pending_now_count": 1,
                "pending_now_cents": 500,
            })
            assert current["calculated_leads_exact"] is True
            assert [row["offer_title"] for row in current["project_rows"]] == [
                "Active", "Closed", "End boundary"
            ]
            assert [row["calculated_leads"] for row in current["project_rows"]] == [2, 1, 0]
            assert [row["price_cents"] for row in current["project_rows"]] == [100, 100, 100]
            assert [row["owed_cents"] for row in current["project_rows"]] == [200, 100, 0]
            assert [row["worker_id"] for row in current["worker_rows"]] == [worker_one.id]

            previous = build_admin_global_snapshot(
                s,
                start_utc=previous_start,
                end_utc=previous_end,
                exclude_worker_tg_ids=excluded_admins,
            )
            _assert_snapshot(previous, {
                "raw_leads": 2,
                "calculated_leads": 3,
                "active_workers": 2,
                "projects_with_leads": 2,
                "workers_created": 1,
                "workers_approved": 0,
                "offers_started": 1,
                "offers_stopped": 0,
                "payment_created_count": 4,
                "payment_created_cents": 3200,
                "paid_count": 0,
                "paid_cents": 0,
                "rejected_count": 0,
                "rejected_cents": 0,
                "pending_now_count": 1,
                "pending_now_cents": 500,
            })
            assert [row["calculated_leads"] for row in previous["worker_rows"]] == [2, 1]
            comparison = app._global_stats_comparison_line(current, previous)
            assert "Заявки: 0" in comparison
            assert "Трафферы с заявками: −1" in comparison
            assert "Проекты: 0" in comparison
            assert app._global_stats_money(123_456_789) == "1\u00a0234\u00a0567,89 руб."
            assert app._global_stats_percent_from_bp(1245) == "12.5"
            assert app._global_stats_percent_from_bp(1244) == "12.4"
            _rich, payments_plain = app._global_stats_payments_content(
                current, "Проверяемая неделя", "Обновлено"
            )
            assert "Оплачено" in payments_plain and "30 руб." in payments_plain
            assert "Ожидают оплаты" in payments_plain and "5 руб." in payments_plain

            next_start, next_end = calendar_week_window_utc(now, tz, offset_weeks=1)
            following = build_admin_global_snapshot(
                s,
                start_utc=next_start,
                end_utc=next_end,
                exclude_worker_tg_ids=excluded_admins,
            )
            assert following["calculated_leads"] == 1
            assert following["raw_leads"] == 1

            all_time = build_admin_global_snapshot(
                s,
                exclude_worker_tg_ids=excluded_admins,
            )
            _assert_snapshot(all_time, {
                "raw_leads": 5,
                "calculated_leads": 7,
                "active_workers": 2,
                "projects_with_leads": 2,
                "workers_created": 2,
                "workers_approved": 2,
                "offers_started": 3,
                "offers_stopped": 2,
                "payment_created_count": 5,
                "payment_created_cents": 4200,
                "paid_count": 2,
                "paid_cents": 3000,
                "rejected_count": 2,
                "rejected_cents": 700,
                "pending_now_count": 1,
                "pending_now_cents": 500,
            })
            assert all_time["calculated_leads_exact"] is True
            assert (
                int(previous["calculated_leads"])
                + int(current["calculated_leads"])
                + int(following["calculated_leads"])
                == int(all_time["calculated_leads"])
            )

            april_start, april_end = app._calendar_month_window_utc(
                now, tz, offset_months=1
            )
            march = build_admin_global_snapshot(
                s,
                start_utc=march_start,
                end_utc=march_end,
                exclude_worker_tg_ids=excluded_admins,
            )
            april = build_admin_global_snapshot(
                s,
                start_utc=april_start,
                end_utc=april_end,
                exclude_worker_tg_ids=excluded_admins,
            )
            _assert_snapshot(march, {
                "raw_leads": 3,
                "calculated_leads": 5,
                "workers_created": 2,
                "workers_approved": 0,
                "offers_started": 2,
                "offers_stopped": 1,
                "payment_created_count": 5,
                "payment_created_cents": 4200,
                "paid_count": 2,
                "paid_cents": 3000,
                "rejected_count": 1,
                "rejected_cents": 300,
            })
            _assert_snapshot(april, {
                "raw_leads": 2,
                "calculated_leads": 2,
                "workers_created": 0,
                "workers_approved": 2,
                "offers_started": 1,
                "offers_stopped": 1,
                "payment_created_count": 0,
                "payment_created_cents": 0,
                "paid_count": 0,
                "paid_cents": 0,
                "rejected_count": 1,
                "rejected_cents": 400,
            })
            assert int(march["calculated_leads"]) + int(april["calculated_leads"]) == int(all_time["calculated_leads"])
            assert int(march["payment_created_cents"]) + int(april["payment_created_cents"]) == int(all_time["payment_created_cents"])
            assert int(march["paid_cents"]) + int(april["paid_cents"]) == int(all_time["paid_cents"])
            assert int(march["rejected_cents"]) + int(april["rejected_cents"]) == int(all_time["rejected_cents"])

            unfiltered = build_admin_global_snapshot(
                s, start_utc=current_start, end_utc=current_end
            )
            assert unfiltered["calculated_leads"] == 4
            assert unfiltered["workers_created"] == 1
            assert unfiltered["workers_approved"] == 2
            assert unfiltered["workers_approved_total"] == 3
            assert unfiltered["paid_cents"] == 12000

            oldest = get_admin_global_oldest_timestamp(
                s, exclude_worker_tg_ids=excluded_admins
            )
            assert oldest is not None and oldest >= previous_start

            quality = get_global_language_quality(
                s, exclude_worker_tg_ids=excluded_admins
            )
            assert int(quality["totals"]["total"]) == 7
            assert int(quality["totals"]["nonstandard"]) == 2
            assert {int(row["worker_id"]) for row in quality["rows"]} == {
                int(worker_one.id), int(worker_two.id)
            }

            # A manually blocked account retains its historical approval flag,
            # but it is not in the bot's current approved/access-enabled list.
            blocked = Worker(
                tg_id=103,
                display_name="Blocked",
                is_approved=True,
                is_blocked=True,
                created_at=now,
                approved_at=now,
            )
            s.add(blocked)
            s.commit()
            status_snapshot = build_admin_global_snapshot(
                s, exclude_worker_tg_ids=excluded_admins
            )
            assert status_snapshot["workers_total"] == 3
            assert status_snapshot["workers_approved_total"] == 2

            # Legacy final rows may know the exact total without immutable
            # dates for every lead. All-time remains exact; only the period
            # receiving the synthetic missing tail is explicitly approximate.
            legacy_offer = Offer(
                title="Legacy incomplete",
                channel_id=-1004,
                price_uah=100,
                description="",
                is_open=False,
                start_at=previous_start,
                stop_at=current_start,
            )
            s.add(legacy_offer)
            s.flush()
            s.add(Lead(
                worker_id=worker_one.id,
                offer_id=legacy_offer.id,
                user_tg_id=2001,
                source_channel_id=-1004,
                invited_by_link="legacy",
                language_code="ru",
                created_at=previous_start,
            ))
            s.add(OfferWorkerFinal(
                offer_id=legacy_offer.id,
                worker_id=worker_one.id,
                raw_leads=3,
                final_earned_cents=300,
                snapshot_complete=False,
                created_at=current_start,
            ))
            s.commit()
            legacy_previous = build_admin_global_snapshot(
                s,
                start_utc=previous_start,
                end_utc=previous_end,
                exclude_worker_tg_ids=excluded_admins,
            )
            legacy_current = build_admin_global_snapshot(
                s,
                start_utc=current_start,
                end_utc=current_end,
                exclude_worker_tg_ids=excluded_admins,
            )
            legacy_all = build_admin_global_snapshot(
                s, exclude_worker_tg_ids=excluded_admins
            )
            assert legacy_previous["calculated_leads"] == 4
            assert legacy_previous["calculated_leads_exact"] is True
            assert legacy_current["calculated_leads"] == 5
            assert legacy_current["calculated_leads_exact"] is False
            assert legacy_all["calculated_leads"] == 10
            assert legacy_all["calculated_leads_exact"] is True

            # Queued projects have not started and must remain outside every
            # total even if an old/corrupted database contains a lead row for
            # one. Activation makes the project eligible automatically.
            queued_offer = Offer(
                title="Queued should stay hidden",
                channel_id=-1005,
                price_uah=999,
                description="",
                # Deliberately inconsistent flags/date fields emulate an old
                # or manually damaged row; queued status must still win.
                is_open=True,
                auto_start_queued=True,
                start_at=previous_start - timedelta(days=365),
                stop_at=previous_start - timedelta(days=364),
            )
            s.add(queued_offer)
            s.flush()
            s.add(Lead(
                worker_id=worker_one.id,
                offer_id=queued_offer.id,
                user_tg_id=3001,
                source_channel_id=-1005,
                invited_by_link="queued-corruption",
                worker_price_uah=999,
                created_at=previous_start - timedelta(days=365),
            ))
            s.commit()
            queued_hidden = build_admin_global_snapshot(
                s, exclude_worker_tg_ids=excluded_admins
            )
            assert queued_hidden["raw_leads"] == legacy_all["raw_leads"]
            assert queued_hidden["calculated_leads"] == legacy_all["calculated_leads"]
            assert queued_hidden["offers_active_total"] == legacy_all["offers_active_total"]
            assert all(
                row["offer_title"] != "Queued should stay hidden"
                for row in queued_hidden["project_rows"]
            )
            assert get_admin_global_oldest_timestamp(
                s, exclude_worker_tg_ids=excluded_admins
            ) == oldest

            # The quality tab must use the same worker/offer scope as the
            # global lead totals, including the administrator and queued
            # offer exclusions.
            admin_final = OfferWorkerFinal(
                offer_id=closed.id,
                worker_id=admin.id,
                raw_leads=1,
                final_earned_cents=100,
                snapshot_complete=True,
                created_at=current_start,
            )
            s.add(admin_final)
            s.flush()
            s.add(OfferWorkerFinalLead(
                offer_id=closed.id,
                worker_id=admin.id,
                source_lead_id=6001,
                user_tg_id=6001,
                invited_by_link="admin-closed",
                language_code="ar",
                worker_price_uah=100,
                created_at=previous_start,
            ))
            s.add_all([
                OfferWorkerLinkLeadOverride(
                    offer_id=closed.id,
                    worker_id=worker_one.id,
                    link_key="closed",
                    source_snapshot_hash="a" * 64,
                    final_snapshot_id=final.id,
                    final_snapshot_created_at=current_start,
                    baseline_count=2,
                    baseline_amount_cents=200,
                    intrinsic_rate_cents=100,
                    accepted_count=1,
                    updated_by_admin_id=999,
                ),
                OfferWorkerLinkLeadOverride(
                    offer_id=closed.id,
                    worker_id=admin.id,
                    link_key="admin-closed",
                    source_snapshot_hash="b" * 64,
                    final_snapshot_id=admin_final.id,
                    final_snapshot_created_at=current_start,
                    baseline_count=1,
                    baseline_amount_cents=100,
                    intrinsic_rate_cents=100,
                    accepted_count=0,
                    updated_by_admin_id=999,
                ),
            ])
            s.flush()
            previous_admin_ids = app.CFG.ADMIN_IDS
            try:
                app.CFG.ADMIN_IDS = excluded_admins
                quality_page = app._get_cached_global_traffic_quality(
                    s, force_refresh=True
                )
                assert quality_page["totals"]["total"] == queued_hidden["calculated_leads"]
                assert quality_page["manual_review_excluded"] == 1
                assert all(
                    int(row["worker_id"]) != int(admin.id)
                    for row in quality_page["rows"]
                )
            finally:
                app.CFG.ADMIN_IDS = previous_admin_ids
                app._invalidate_global_traffic_quality_cache()

            # A provisional subscriber belongs in the current balance, but
            # cannot mark an older period as active with no events there.
            subscriber_offer = Offer(
                title="Subscriber current balance",
                channel_id=-1006,
                billing_basis="subscriber",
                join_mode="direct",
                price_uah=100,
                description="",
                is_open=True,
                start_at=current_start,
            )
            s.add(subscriber_offer)
            s.flush()
            s.add(SubscriberParticipation(
                offer_id=subscriber_offer.id,
                channel_id=-1006,
                user_tg_id=4001,
                first_episode_id=4001,
                current_episode_id=4001,
                current_worker_id=worker_one.id,
                current_joined_at=current_start,
                source_confidence="confirmed",
                is_billable=True,
                rate_cents=100,
                latest_event_id=4001,
            ))
            s.flush()
            historical_subscriber = build_admin_global_snapshot(
                s,
                start_utc=previous_start,
                end_utc=previous_end,
                exclude_worker_tg_ids=excluded_admins,
            )
            assert historical_subscriber["projects_with_subscribers"] == 0
            assert historical_subscriber["subscriber_provisional_quantity"] == 1
            all_time_subscriber = build_admin_global_snapshot(
                s, exclude_worker_tg_ids=excluded_admins
            )
            assert all_time_subscriber["projects_with_subscribers"] == 1
            subscriber_row = next(
                row for row in all_time_subscriber["project_rows"]
                if row["offer_id"] == subscriber_offer.id
            )
            assert subscriber_row["billing_basis"] == "subscriber"
            subscriber_projects_rich, _ = app._global_stats_projects_content(
                all_time_subscriber, "За всё время", "Обновлено"
            )
            assert "1 руб. / подп." in subscriber_projects_rich

        engine.dispose()

    print("OK: all global-statistics formulas and calendar boundaries passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
