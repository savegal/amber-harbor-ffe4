"""Focused regression test for global administrator statistics calculations."""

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

from db import Base, Lead, Offer, OfferWorkerFinal, Payment, PaymentItem, Worker
from stats_service import (
    admin_global_snapshot_from_ledger,
    build_admin_global_snapshot,
    build_admin_global_ledger,
    calendar_week_window_utc,
)
from utils import get_ukraine_tz


def main() -> int:
    with TemporaryDirectory() as tmp_dir:
        db_path = Path(tmp_dir) / "global_stats_check.sqlite3"
        engine = create_engine(f"sqlite:///{db_path}", future=True)
        Session = sessionmaker(bind=engine, autoflush=False, autocommit=False, expire_on_commit=False)
        Base.metadata.create_all(engine)
        now = datetime(2026, 7, 22, 12, tzinfo=timezone.utc)

        with Session() as s:
            alice = Worker(tg_id=101, display_name="Alice", is_approved=True, created_at=now - timedelta(days=20), approved_at=now - timedelta(days=19))
            bob = Worker(tg_id=102, display_name="Bob", is_approved=True, created_at=now - timedelta(days=50), approved_at=now - timedelta(days=49))
            s.add_all([alice, bob])
            s.flush()
            active = Offer(title="Active", channel_id=-1001, price_uah=100, description="", is_open=True, start_at=now - timedelta(days=30))
            closed = Offer(title="Closed", channel_id=-1002, price_uah=120, description="", is_open=False, start_at=now - timedelta(days=60), stop_at=now - timedelta(days=2))
            s.add_all([active, closed])
            s.flush()
            s.add_all([
                Lead(worker_id=alice.id, offer_id=active.id, user_tg_id=1001, invited_by_link="a", worker_price_uah=80, created_at=now - timedelta(days=1)),
                Lead(worker_id=bob.id, offer_id=active.id, user_tg_id=1002, invited_by_link="b", worker_price_uah=110, created_at=now - timedelta(days=1, hours=1)),
                Lead(worker_id=alice.id, offer_id=closed.id, user_tg_id=1003, invited_by_link="c", worker_price_uah=125, created_at=now - timedelta(days=5)),
                Lead(worker_id=alice.id, offer_id=closed.id, user_tg_id=1004, invited_by_link="c", worker_price_uah=125, created_at=now - timedelta(days=5, minutes=1)),
                Lead(worker_id=bob.id, offer_id=closed.id, user_tg_id=1005, invited_by_link="d", worker_price_uah=150, created_at=now - timedelta(days=5, minutes=2)),
            ])
            s.add_all([
                OfferWorkerFinal(offer_id=closed.id, worker_id=alice.id, raw_leads=2, created_at=now - timedelta(days=2)),
                OfferWorkerFinal(offer_id=closed.id, worker_id=bob.id, raw_leads=1, created_at=now - timedelta(days=2)),
            ])
            paid = Payment(worker_id=alice.id, usdt_trc20="demo", amount_uah=300, status="paid", created_at=now - timedelta(days=3), processed_at=now - timedelta(days=2))
            pending = Payment(worker_id=bob.id, usdt_trc20="demo", amount_uah=220, status="pending", created_at=now - timedelta(days=1))
            rejected = Payment(worker_id=bob.id, usdt_trc20="demo", amount_uah=110, status="rejected", created_at=now - timedelta(days=4), processed_at=now - timedelta(days=3))
            s.add_all([paid, pending, rejected])
            s.flush()
            s.add_all([
                PaymentItem(payment_id=paid.id, offer_id=active.id, leads_count=3, price_uah=100, subtotal_uah=300),
                PaymentItem(payment_id=pending.id, offer_id=active.id, leads_count=2, price_uah=110, subtotal_uah=220),
                PaymentItem(payment_id=rejected.id, offer_id=closed.id, leads_count=1, price_uah=110, subtotal_uah=110),
            ])
            s.commit()

        with Session() as s:
            ledger = build_admin_global_ledger(s)
            snapshot = admin_global_snapshot_from_ledger(ledger)
            assert snapshot["raw_leads"] == 5
            assert snapshot["calculated_leads"] == 5, snapshot
            assert snapshot["active_workers"] == 2
            assert snapshot["projects_with_leads"] == 2
            assert snapshot["paid_count"] == 1 and snapshot["paid_cents"] == 300
            assert snapshot["pending_now_count"] == 1 and snapshot["pending_now_cents"] == 220
            assert snapshot["rejected_count"] == 1 and snapshot["rejected_cents"] == 110
            project_titles = {row["offer_title"] for row in snapshot["project_rows"]}
            assert project_titles == {"Active", "Closed"}
            projects_by_title = {
                str(row["offer_title"]): row for row in snapshot["project_rows"]
            }
            assert projects_by_title["Active"]["price_cents"] == 100
            assert projects_by_title["Active"]["owed_cents"] == 190
            assert projects_by_title["Closed"]["price_cents"] == 120
            assert projects_by_title["Closed"]["owed_cents"] == 400
            assert snapshot["worker_rows"][0]["raw_leads"] >= snapshot["worker_rows"][1]["raw_leads"]

            start_utc, end_utc = calendar_week_window_utc(now, get_ukraine_tz())
            weekly = admin_global_snapshot_from_ledger(ledger, start_utc=start_utc, end_utc=end_utc)
            assert weekly["raw_leads"] == 2
            assert weekly["paid_cents"] == 300

            # The production path uses bounded-memory SQL aggregation. It must
            # preserve every headline and per-period count from the legacy
            # diagnostic ledger, including incomplete legacy final snapshots.
            direct = build_admin_global_snapshot(s)
            direct_weekly = build_admin_global_snapshot(
                s, start_utc=start_utc, end_utc=end_utc
            )
            for key in (
                "raw_leads",
                "calculated_leads",
                "active_workers",
                "projects_with_leads",
                "paid_count",
                "paid_cents",
                "pending_now_count",
                "pending_now_cents",
                "rejected_count",
                "rejected_cents",
            ):
                assert direct[key] == snapshot[key], (key, direct[key], snapshot[key])
            assert direct_weekly["raw_leads"] == weekly["raw_leads"]
            assert direct_weekly["calculated_leads"] == weekly["calculated_leads"]
            assert direct_weekly["paid_cents"] == weekly["paid_cents"]
            assert {
                row["offer_title"]: row["owed_cents"]
                for row in direct["project_rows"]
            } == {
                row["offer_title"]: row["owed_cents"]
                for row in snapshot["project_rows"]
            }
            assert {
                row["offer_title"]: row["owed_cents"]
                for row in direct_weekly["project_rows"]
            } == {
                row["offer_title"]: row["owed_cents"]
                for row in weekly["project_rows"]
            }

        # SQLite keeps the file open on Windows until the engine is disposed.
        engine.dispose()

    print("Global statistics checks passed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
