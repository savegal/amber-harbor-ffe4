"""Regression checks for frozen actual lead totals after an offer stops."""

from __future__ import annotations

import sys
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app
from db import Base, Lead, Offer, OfferWorkerFinal, Worker, WorkerOfferLink
from stats_service import get_effective_pricing_by_pair


def main() -> int:
    with TemporaryDirectory() as tmp_dir:
        engine = create_engine(f"sqlite:///{Path(tmp_dir) / 'offer_stop_check.sqlite3'}", future=True)
        Session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
        Base.metadata.create_all(engine)
        original_session = app.session
        app.session = Session
        try:
            with Session.begin() as s:
                worker_one = Worker(tg_id=101, username="one", display_name="One", is_approved=True)
                worker_two = Worker(tg_id=102, username="two", display_name="Two", is_approved=True)
                offer = Offer(
                    title="Stop check",
                    channel_id=-1001,
                    price_uah=100,
                    description="",
                    is_open=True,
                )
                s.add_all([worker_one, worker_two, offer])
                s.flush()
                s.add_all([
                    WorkerOfferLink(worker_id=worker_one.id, offer_id=offer.id, invite_link="low", link_name="low"),
                    WorkerOfferLink(worker_id=worker_one.id, offer_id=offer.id, invite_link="high", link_name="high"),
                ])
                now = datetime.now(timezone.utc)
                leads = []
                # Every recorded request remains payable after the offer stops.
                for index in range(199):
                    leads.append(Lead(worker_id=worker_one.id, offer_id=offer.id, user_tg_id=1_000 + index,
                                      invited_by_link="low", invited_by_code="", worker_price_uah=100, created_at=now))
                for index in range(200):
                    leads.append(Lead(worker_id=worker_one.id, offer_id=offer.id, user_tg_id=2_000 + index,
                                      invited_by_link="high", invited_by_code="", worker_price_uah=100, created_at=now))
                for index in range(200):
                    leads.append(Lead(worker_id=worker_two.id, offer_id=offer.id, user_tg_id=3_000 + index,
                                      invited_by_link="", invited_by_code="", worker_price_uah=100, created_at=now))
                s.add_all(leads)

            with Session.begin() as s:
                lead_counts = app._collect_offer_worker_leads(s, offer.id)
                assert lead_counts == {worker_one.id: 399, worker_two.id: 200}
                app._freeze_offer_worker_finals(
                    s,
                    offer.id,
                    lead_counts_by_worker=lead_counts,
                )

            with Session() as s:
                finals = {
                    int(row.worker_id): int(row.raw_leads)
                    for row in s.query(OfferWorkerFinal).filter_by(offer_id=offer.id).all()
                }
                assert finals == {worker_one.id: 399, worker_two.id: 200}
                assert app._get_effective_offer_worker_counts(s, offer.id) == {
                    worker_one.id: 399,
                    worker_two.id: 200,
                }
                pricing = get_effective_pricing_by_pair(s, [offer.id])
                assert pricing[(worker_one.id, offer.id)]["amount_cents"] == 39_900
                assert pricing[(worker_two.id, offer.id)]["amount_cents"] == 20_000
        finally:
            app.session = original_session
            engine.dispose()

    print("OK: frozen actual lead totals checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
