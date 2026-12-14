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

from db import Base, FinancialAdjustment, Lead, Offer, OfferWorkerFinal, Worker, WorkerOfferLink
from stats_service import (
    _calendar_window_start_utc,
    admin_global_snapshot_from_ledger,
    build_admin_global_ledger,
    build_worker_my_stats_snapshot,
    build_worker_offer_stats_rows,
    get_effective_offer_total_leads,
    get_worker_profile_snapshot,
)
from utils import get_ukraine_tz


def main() -> int:
    analytics_tz = get_ukraine_tz()
    spring_now = datetime(2026, 3, 30, 12, 0, tzinfo=timezone.utc)
    spring_today = _calendar_window_start_utc(spring_now, analytics_tz, 1)
    spring_yesterday = _calendar_window_start_utc(spring_now, analytics_tz, 2)
    assert spring_today - spring_yesterday == timedelta(hours=23)
    autumn_now = datetime(2026, 10, 26, 12, 0, tzinfo=timezone.utc)
    autumn_today = _calendar_window_start_utc(autumn_now, analytics_tz, 1)
    autumn_yesterday = _calendar_window_start_utc(autumn_now, analytics_tz, 2)
    assert autumn_today - autumn_yesterday == timedelta(hours=25)

    with TemporaryDirectory() as tmp_dir:
        db_path = Path(tmp_dir) / "stats_check.sqlite3"
        engine = create_engine(f"sqlite:///{db_path}", future=True)
        Session = sessionmaker(bind=engine, autoflush=False, autocommit=False, expire_on_commit=False)
        Base.metadata.create_all(engine)

        now = datetime.now(timezone.utc).replace(microsecond=0)
        with Session() as s:
            w1 = Worker(tg_id=101, username="one", display_name="One", is_approved=True)
            w2 = Worker(tg_id=102, username="two", display_name="Two", is_approved=True)
            s.add_all([w1, w2])
            s.flush()

            offer_raw = Offer(
                title="Raw Offer",
                channel_id=-1001,
                price_uah=100,
                description="raw",
                is_open=True,
            )
            offer_final = Offer(
                title="Final Offer",
                channel_id=-1002,
                price_uah=100,
                description="final",
                is_open=False,
                payment_enabled=True,
                payment_enabled_at=now - timedelta(days=2),
            )
            offer_final_only = Offer(
                title="Final Only Offer",
                channel_id=-1003,
                price_uah=100,
                description="final-only",
                is_open=False,
                payment_enabled=True,
                payment_enabled_at=now - timedelta(days=2),
            )
            s.add_all([offer_raw, offer_final, offer_final_only])
            s.flush()

            s.add_all(
                [
                    Lead(worker_id=w1.id, offer_id=offer_raw.id, user_tg_id=1001, invited_by_link="", invited_by_code="", created_at=now - timedelta(hours=2)),
                    Lead(worker_id=w1.id, offer_id=offer_raw.id, user_tg_id=1002, invited_by_link="", invited_by_code="", created_at=now - timedelta(hours=1)),
                    Lead(worker_id=w1.id, offer_id=offer_final.id, user_tg_id=1003, invited_by_link="", invited_by_code="", created_at=now - timedelta(days=3)),
                    Lead(worker_id=w1.id, offer_id=offer_final.id, user_tg_id=1004, invited_by_link="", invited_by_code="", created_at=now - timedelta(days=3, minutes=1)),
                    Lead(worker_id=w1.id, offer_id=offer_final.id, user_tg_id=1005, invited_by_link="", invited_by_code="", created_at=now - timedelta(days=3, minutes=2)),
                    Lead(worker_id=w2.id, offer_id=offer_final.id, user_tg_id=1006, invited_by_link="", invited_by_code="", created_at=now - timedelta(days=3, minutes=3)),
                ]
            )
            s.add(
                OfferWorkerFinal(
                    offer_id=offer_final.id,
                    worker_id=w1.id,
                    raw_leads=3,
                    created_at=now - timedelta(days=1),
                )
            )
            s.add(
                OfferWorkerFinal(
                    offer_id=offer_final_only.id,
                    worker_id=w1.id,
                    raw_leads=0,
                    created_at=now - timedelta(days=2),
                )
            )
            s.add_all([
                FinancialAdjustment(
                    worker_id=w1.id,
                    kind="accounting_correction",
                    amount_uah=700,
                    created_at=now - timedelta(hours=3),
                ),
                FinancialAdjustment(
                    worker_id=w1.id,
                    offer_id=offer_raw.id,
                    kind="accounting_correction",
                    amount_uah=300,
                    created_at=now - timedelta(hours=2),
                ),
                WorkerOfferLink(
                    worker_id=w1.id,
                    offer_id=offer_final_only.id,
                    invite_link="https://t.me/+stats-zero",
                    invite_code="stats-zero",
                    link_name="Статистика без заявок",
                ),
            ])
            s.commit()

            assert get_effective_offer_total_leads(s, offer_raw.id) == 2, "offer without final should keep raw count"
            assert get_effective_offer_total_leads(s, offer_final.id) == 4, "closed offer should keep every recorded request"
            assert get_effective_offer_total_leads(s, offer_final_only.id) == 0, "offer without requests should not add leads"

            profile = get_worker_profile_snapshot(s, w1.id, balance_resolver=lambda _s, _wid: 0)
            worker_stats = build_worker_my_stats_snapshot(s, w1.id, now, get_ukraine_tz())
            total_stats = worker_stats["total"]

            assert profile["effective_total_leads"] == 5, "effective total leads mismatch"
            assert profile["raw_total_leads"] == 5, "raw total leads mismatch"
            assert profile["effective_total_leads"] == total_stats["lead_count"], "profile and my-stats lead totals diverged"
            assert total_stats["total_earned_cents"] == total_stats["lead_earned_cents"] + total_stats["adjustment_cents"], "worker money breakdown mismatch"

            offer_rows = build_worker_offer_stats_rows(s, w1.id)
            offer_rows_by_id = {int(row["offer_id"]): row for row in offer_rows}
            assert set(offer_rows_by_id) == {
                int(offer_raw.id), int(offer_final.id), int(offer_final_only.id)
            }, "worker offer table omitted a project"
            assert offer_rows_by_id[int(offer_raw.id)]["lead_count"] == 2
            assert offer_rows_by_id[int(offer_raw.id)]["adjustment_cents"] == 300
            assert offer_rows_by_id[int(offer_final_only.id)]["lead_count"] == 0
            assert sum(int(row["lead_count"]) for row in offer_rows) == total_stats["lead_count"]
            assert sum(int(row["total_earned_cents"]) for row in offer_rows) == (
                int(total_stats["lead_earned_cents"]) + 300
            ), "offer table must exclude only adjustments without an offer"

            admin_snapshot = admin_global_snapshot_from_ledger(build_admin_global_ledger(s))
            expected_admin_leads = profile["effective_total_leads"] + 1
            assert admin_snapshot["calculated_leads"] == expected_admin_leads, "admin effective leads do not match workers"

        engine.dispose()
        print("OK: stats consistency checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
