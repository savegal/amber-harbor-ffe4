"""Regression checks for per-worker rates and preserved closed-offer prices.

The test runs entirely against a disposable SQLite database. It proves that a
personal rate changes leave closed-offer balances, checks and summaries at
their exact historical sum. Open-offer repricing has a separate regression.
"""

from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app
from db import Base, Lead, Offer, OfferWorkerFinal, Worker
from stats_service import (
    get_effective_pricing_by_pair,
    get_worker_effective_pricing_by_offer,
    get_worker_profile_snapshot,
)


def main() -> int:
    with TemporaryDirectory() as tmp_dir:
        engine = create_engine(f"sqlite:///{Path(tmp_dir) / 'fixed_rate_check.sqlite3'}", future=True)
        try:
            Session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
            Base.metadata.create_all(engine)
            now = datetime.now(timezone.utc).replace(microsecond=0)

            with Session.begin() as s:
                worker = Worker(
                    tg_id=1001,
                    username="rate_worker",
                    display_name="Rate worker",
                    is_approved=True,
                    fixed_price_uah=1_500,
                )
                default_worker = Worker(
                    tg_id=1002,
                    username="default_worker",
                    display_name="Default worker",
                    is_approved=True,
                )
                offer = Offer(
                    title="Fixed-rate check",
                    channel_id=-10001,
                    price_uah=1_000,
                    description="",
                    is_open=False,
                    payment_enabled=True,
                    payment_enabled_at=now - timedelta(days=1),
                )
                s.add_all([worker, default_worker, offer])
                s.flush()

                # The first lead was earned at 15 грн.  The rate then changed
                # to 20 грн; the second lead saves the new price independently.
                s.add_all([
                    Lead(
                        worker_id=worker.id,
                        offer_id=offer.id,
                        user_tg_id=2001,
                        invited_by_link="",
                        invited_by_code="",
                        worker_price_uah=1_500,
                        created_at=now - timedelta(hours=2),
                    ),
                    Lead(
                        worker_id=worker.id,
                        offer_id=offer.id,
                        user_tg_id=2002,
                        invited_by_link="",
                        invited_by_code="",
                        worker_price_uah=2_000,
                        created_at=now - timedelta(hours=1),
                    ),
                    # Older rows without a snapshot safely retain the offer
                    # default price instead of reading a worker's later rate.
                    Lead(
                        worker_id=default_worker.id,
                        offer_id=offer.id,
                        user_tg_id=2003,
                        invited_by_link="",
                        invited_by_code="",
                        worker_price_uah=None,
                        created_at=now - timedelta(minutes=30),
                    ),
                ])
                s.add_all([
                    OfferWorkerFinal(
                        offer_id=offer.id,
                        worker_id=worker.id,
                        raw_leads=2,
                        created_at=now,
                    ),
                    OfferWorkerFinal(
                        offer_id=offer.id,
                        worker_id=default_worker.id,
                        raw_leads=1,
                        created_at=now,
                    ),
                ])

            with Session() as s:
                worker = s.query(Worker).filter_by(tg_id=1001).one()
                default_worker = s.query(Worker).filter_by(tg_id=1002).one()
                offer = s.query(Offer).filter_by(title="Fixed-rate check").one()

                # Closed projects preserve the two saved rates (15 + 20 rubles)
                # even when the personal rate is set through the real helper.
                change = app._set_worker_request_rate_tx(s, worker, 2_500)
                assert change["repriced_leads"] == 0 and change["offer_ids"] == []
                assert app._worker_offer_rate_cents(worker, offer) == 2_500
                assert app._worker_offer_rate_cents(default_worker, offer) == 1_000

                pricing = get_worker_effective_pricing_by_offer(s, worker.id, [offer.id])[offer.id]
                assert pricing["leads"] == 2
                assert pricing["amount_cents"] == 3_500
                assert pricing["single_rate_cents"] is None

                profile = get_worker_profile_snapshot(s, worker.id, balance_resolver=lambda _s, _wid: 0)
                assert profile["earned_by_leads_cents"] == 3_500
                assert app._calculate_worker_balance(s, worker.id) == 3_500
                payout_breakdown = app._calculate_pending_payout_breakdown_cents(
                    s, worker.id, {offer.id}
                )
                assert payout_breakdown["offers_total_cents"] == 3_500
                assert payout_breakdown["total_cents"] == 3_500

                snapshot, error = app._build_admin_worker_manual_paid_multi_snapshot(
                    s, worker.id, [offer.id]
                )
                assert not error and snapshot
                item = snapshot["items"][0]
                assert item["project_cents"] == 3_500
                assert item["single_rate_cents"] is None

                admin_pricing = get_effective_pricing_by_pair(s, [offer.id])
                assert sum(int(item["amount_cents"]) for item in admin_pricing.values()) == 4_500

                payload = app._build_closed_offer_summary_payload(
                    offer,
                    all_worker_ids=[worker.id],
                    lead_counts_by_worker={worker.id: 2},
                    worker_due_cents_by_worker={worker.id: 3_500},
                    worker_names_by_id={worker.id: "Rate worker"},
                )
                assert payload["total_worker_due"] == Decimal("35")
                assert payload["rows"][0]["worker_due"] == Decimal("35")

        finally:
            engine.dispose()

    print("OK: per-worker fixed-rate checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
