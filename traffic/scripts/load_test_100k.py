"""Capacity and exactness test with 100,000 applications.

By default it uses a disposable SQLite file.  Pass a dedicated empty PostgreSQL
database to validate production types/plans; the script refuses a nonempty DB.
"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from sqlalchemy import create_engine, func, insert, select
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
    Payment,
    Worker,
    WorkerOfferLink,
)
from stats_service import (
    build_admin_global_snapshot,
    build_worker_period_snapshots,
    build_worker_total_snapshot,
    get_effective_pricing_by_pair,
)
from traffic_quality import get_offer_language_quality


def _normalize_url(value: str) -> str:
    if value.startswith("postgres://"):
        return "postgresql+psycopg://" + value[len("postgres://"):]
    if value.startswith("postgresql://"):
        return "postgresql+psycopg://" + value[len("postgresql://"):]
    return value


def _database_size(connection) -> int:
    if connection.dialect.name == "postgresql":
        return int(connection.scalar(select(func.pg_database_size(func.current_database()))) or 0)
    page_count = int(connection.exec_driver_sql("PRAGMA page_count").scalar() or 0)
    page_size = int(connection.exec_driver_sql("PRAGMA page_size").scalar() or 0)
    return page_count * page_size


def _human_bytes(value: int) -> str:
    amount = float(value)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if amount < 1024 or unit == "TiB":
            return f"{amount:.1f} {unit}"
        amount /= 1024
    return f"{amount:.1f} TiB"


def run(database_url: str, rows: int, batch_size: int) -> None:
    engine = create_engine(_normalize_url(database_url), future=True)
    Session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
    try:
        Base.metadata.create_all(engine)
        with Session() as s:
            nonempty = {
                table.name: int(
                    s.scalar(select(func.count()).select_from(table)) or 0
                )
                for table in Base.metadata.sorted_tables
            }
            if any(nonempty.values()):
                populated = {
                    table_name: count
                    for table_name, count in nonempty.items()
                    if count > 0
                }
                raise RuntimeError(f"Load-test database is not empty: {populated}")

        rate_cents = 50_000
        started_at = datetime.now(timezone.utc) - timedelta(hours=1)
        with Session.begin() as s:
            worker = Worker(
                tg_id=9_000_000_001,
                username="load_test",
                display_name="100k load test",
                is_approved=True,
                is_blocked=False,
            )
            offer = Offer(
                title="100k exactness",
                channel_id=-9_000_000_001,
                price_uah=rate_cents,
                description="",
                is_open=True,
                start_at=started_at,
            )
            s.add_all([worker, offer])
            s.flush()
            worker_id = int(worker.id)
            offer_id = int(offer.id)
            invite_link = "https://t.me/+LoadTest100k"
            s.add(WorkerOfferLink(
                worker_id=worker_id,
                offer_id=offer_id,
                invite_link=invite_link,
                invite_code="LoadTest100k",
                link_name="Load test",
            ))

        insert_started = perf_counter()
        next_user = 10_000_000_000
        expected_unknown = sum(1 for index in range(rows) if index % 20 == 1)
        expected_nonstandard = sum(1 for index in range(rows) if index % 20 == 0)
        with engine.begin() as connection:
            for offset in range(0, rows, batch_size):
                size = min(batch_size, rows - offset)
                connection.execute(insert(Lead), [
                    {
                        "offer_id": offer_id,
                        "worker_id": worker_id,
                        "user_tg_id": next_user + offset + index,
                        "source_channel_id": -9_000_000_001,
                        "invited_by_link": invite_link,
                        "invited_by_code": "LoadTest100k",
                        "language_code": (
                            "ar" if (offset + index) % 20 == 0
                            else None if (offset + index) % 20 == 1
                            else "uk" if (offset + index) % 20 in (2, 3)
                            else "ru"
                        ),
                        "worker_price_uah": rate_cents,
                        "created_at": started_at + timedelta(microseconds=offset + index),
                    }
                    for index in range(size)
                ])
        insert_seconds = perf_counter() - insert_started

        stats_started = perf_counter()
        with Session() as s:
            open_snapshot = build_admin_global_snapshot(s)
            pricing = get_effective_pricing_by_pair(s, offer_ids=[offer_id])
            assert int(open_snapshot["calculated_leads"]) == rows
            assert int(open_snapshot["raw_leads"]) == rows
            pair = pricing[(worker_id, offer_id)]
            assert int(pair["leads"]) == rows
            assert int(pair["amount_cents"]) == rows * rate_cents
            worker_total = build_worker_total_snapshot(s, worker_id)
            assert int(worker_total["lead_count"]) == rows
            assert int(worker_total["total_earned_cents"]) == rows * rate_cents
            quality = get_offer_language_quality(s, offer_id)
            assert int(quality["totals"]["total"]) == rows
            assert int(quality["totals"]["unknown"]) == expected_unknown
            assert int(quality["totals"]["nonstandard"]) == expected_nonstandard
        open_stats_seconds = perf_counter() - stats_started

        period_stats_started = perf_counter()
        with Session() as s:
            period_snapshot = build_admin_global_snapshot(
                s,
                start_utc=started_at,
                end_utc=started_at + timedelta(days=1),
            )
            assert int(period_snapshot["calculated_leads"]) == rows
            assert int(period_snapshot["raw_leads"]) == rows
            assert bool(period_snapshot["calculated_leads_exact"]) is True
            worker_period = build_worker_period_snapshots(s, worker_id, {
                "load_window": (
                    started_at,
                    started_at + timedelta(days=1),
                )
            })["load_window"]
            assert int(worker_period["lead_count"]) == rows
            assert int(worker_period["total_earned_cents"]) == rows * rate_cents
        period_stats_seconds = perf_counter() - period_stats_started

        freeze_started = perf_counter()
        with Session.begin() as s:
            offer = s.get(Offer, offer_id)
            offer.is_open = False
            offer.stop_at = datetime.now(timezone.utc)
            app._freeze_offer_worker_finals(s, offer_id)
        freeze_seconds = perf_counter() - freeze_started

        verify_started = perf_counter()
        with Session.begin() as s:
            final = s.scalar(select(OfferWorkerFinal).where(
                OfferWorkerFinal.offer_id == offer_id,
                OfferWorkerFinal.worker_id == worker_id,
            ))
            assert final is not None
            assert int(final.raw_leads) == rows
            assert int(final.final_earned_cents) == rows * rate_cents
            assert bool(final.snapshot_complete) is True
            frozen_count = int(s.scalar(select(func.count(OfferWorkerFinalLead.id))) or 0)
            assert frozen_count == rows
            closed_snapshot = build_admin_global_snapshot(s)
            assert int(closed_snapshot["calculated_leads"]) == rows
            assert bool(closed_snapshot["calculated_leads_exact"]) is True
            aggregate_pricing = get_effective_pricing_by_pair(s)
            assert int(aggregate_pricing[(worker_id, offer_id)]["amount_cents"]) == rows * rate_cents
            closed_worker_total = build_worker_total_snapshot(s, worker_id)
            assert int(closed_worker_total["lead_count"]) == rows
            assert int(closed_worker_total["total_earned_cents"]) == rows * rate_cents
            closed_quality = get_offer_language_quality(s, offer_id)
            assert int(closed_quality["totals"]["total"]) == rows
            assert int(closed_quality["totals"]["unknown"]) == expected_unknown
            assert int(closed_quality["totals"]["nonstandard"]) == expected_nonstandard
            s.add(Payment(
                worker_id=worker_id,
                usdt_trc20="TLoadTestOnly",
                amount_uah=rows * rate_cents,
                status="pending",
            ))
        verify_seconds = perf_counter() - verify_started

        with engine.connect() as connection:
            size_bytes = _database_size(connection)

        total_seconds = (
            insert_seconds
            + open_stats_seconds
            + period_stats_seconds
            + freeze_seconds
            + verify_seconds
        )
        print(f"rows={rows:,}".replace(",", " "))
        print(f"bulk_insert={insert_seconds:.3f}s ({rows / max(insert_seconds, 0.001):,.0f} rows/s)")
        print(f"open_all_time_stats={open_stats_seconds:.3f}s")
        print(f"open_bounded_period_stats={period_stats_seconds:.3f}s")
        print(f"transactional_freeze={freeze_seconds:.3f}s")
        print(f"closed_exactness_verify={verify_seconds:.3f}s")
        print(f"database_size={_human_bytes(size_bytes)}")
        print(f"measured_total={total_seconds:.3f}s")
        print("OK: 100k storage, 64-bit money, language quality, finalization and statistics are exact")
    finally:
        engine.dispose()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=100_000)
    parser.add_argument("--batch-size", type=int, default=5_000)
    parser.add_argument("--database-url", default="")
    parser.add_argument("--confirm-empty-database", default="")
    args = parser.parse_args()
    rows = max(int(args.rows), 1)
    batch_size = max(min(int(args.batch_size), 20_000), 100)

    if args.database_url:
        if args.confirm_empty_database != "LOAD_TEST_ONLY":
            raise SystemExit(
                "External database requires --confirm-empty-database LOAD_TEST_ONLY"
            )
        run(args.database_url, rows, batch_size)
    else:
        with TemporaryDirectory() as temp_dir:
            run(f"sqlite:///{Path(temp_dir) / 'load_test.sqlite3'}", rows, batch_size)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
