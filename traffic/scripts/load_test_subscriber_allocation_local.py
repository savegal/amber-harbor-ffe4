"""Measure subscriber allocation against a disposable SQLite database.

This is a local algorithm check, not a PostgreSQL/VPS capacity result.
"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from sqlalchemy import create_engine, insert, select
from sqlalchemy.orm import sessionmaker

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from db import Base, Offer, OfferWorkerUnitLimit, SubscriberParticipation, Worker
from membership_service import recalculate_offer_allocations_tx


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=50_000)
    parser.add_argument("--skip-limit", action="store_true")
    args = parser.parse_args()
    rows = int(args.rows)
    if rows < 2:
        raise SystemExit("--rows must be at least 2")
    with TemporaryDirectory(prefix="subscriber-allocation-") as temporary:
        engine = create_engine(f"sqlite:///{Path(temporary) / 'subscribers.sqlite3'}", future=True)
        Session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
        Base.metadata.create_all(engine)
        try:
            started_at = datetime.now(timezone.utc) - timedelta(days=2)
            with Session.begin() as s:
                worker = Worker(tg_id=77_001, display_name="allocation", is_approved=True)
                offer = Offer(title="allocation", description="", channel_id=-100_777_001,
                              price_uah=1_000, billing_basis="subscriber", join_mode="direct",
                              start_at=started_at, is_open=True)
                s.add_all((worker, offer))
                s.flush()
                worker_id, offer_id = int(worker.id), int(offer.id)
            with engine.begin() as connection:
                for offset in range(0, rows, 2_500):
                    connection.execute(insert(SubscriberParticipation), [dict(
                        offer_id=offer_id, channel_id=-100_777_001,
                        user_tg_id=100_000 + index,
                        first_episode_id=index + 1, current_episode_id=index + 1,
                        latest_event_id=index + 1, source_confidence="verified_link",
                        first_worker_id=worker_id, current_worker_id=worker_id,
                        current_joined_at=started_at + timedelta(seconds=index),
                        is_present=True, is_eligible=True, is_billable=True,
                        rate_cents=1_000,
                    ) for index in range(offset, min(offset + 2_500, rows))])
            scenarios = [("unchanged", rows), ("one_leave", rows - 1)]
            if not args.skip_limit:
                scenarios.append(("worker_limit", 10))
            for name, expected in scenarios:
                started = perf_counter()
                with Session.begin() as s:
                    if name == "one_leave":
                        first = s.scalar(select(SubscriberParticipation).where(
                            SubscriberParticipation.offer_id == offer_id,
                            SubscriberParticipation.user_tg_id == 100_000,
                        ))
                        first.is_present = False
                    elif name == "worker_limit":
                        s.add(OfferWorkerUnitLimit(worker_id=worker_id, offer_id=offer_id,
                                                   billing_basis="subscriber", max_units=10))
                    result = recalculate_offer_allocations_tx(
                        s, offer_id,
                        changed_user_tg_id=100_000 if name == "one_leave" else None,
                    )
                    assert result["quantity"] == expected, (name, result)
                    assert result["gross_cents"] == expected * 1_000, (name, result)
                print(f"{name}: {perf_counter() - started:.3f}s quantity={expected}", flush=True)
        finally:
            engine.dispose()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
