"""Regression check: a closed offer survives a later attribution move.

The live Lead table keeps one current owner per Telegram user/channel. This
check protects the immutable frozen snapshot used by payouts and historical
statistics after that live row moves to a new offer in the same channel.
"""

from __future__ import annotations

import sys
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app
import db
from db import Base, Lead, Offer, OfferWorkerFinalLead, Worker, WorkerOfferLink
from stats_service import (
    build_admin_effective_lead_ledger,
    get_effective_pricing_by_pair,
    get_effective_worker_leads,
)


def main() -> int:
    with TemporaryDirectory() as tmp_dir:
        engine = create_engine(f"sqlite:///{Path(tmp_dir) / 'frozen_history.sqlite3'}", future=True)
        Session = sessionmaker(bind=engine, autoflush=False, autocommit=False, expire_on_commit=False)
        Base.metadata.create_all(engine)
        original_session = app.session
        original_db_session = db.session
        app.session = Session
        db.session = Session
        first_event_at = datetime(2026, 8, 20, 12, tzinfo=timezone.utc)
        second_event_at = datetime(2026, 8, 25, 12, tzinfo=timezone.utc)
        try:
            with Session.begin() as s:
                worker_a = Worker(tg_id=101, username="a", display_name="A", is_approved=True, fixed_price_uah=500)
                worker_b = Worker(tg_id=102, username="b", display_name="B", is_approved=True)
                old_offer = Offer(title="Old", channel_id=-1001, price_uah=300, description="", is_open=True)
                s.add_all((worker_a, worker_b, old_offer))
                s.flush()
                old_link = WorkerOfferLink(
                    worker_id=worker_a.id,
                    offer_id=old_offer.id,
                    invite_link="old",
                    link_name="old",
                )
                s.add(old_link)
                old_lead = Lead(
                    worker_id=worker_a.id,
                    offer_id=old_offer.id,
                    user_tg_id=9001,
                    source_channel_id=-1001,
                    invited_by_link="old",
                    worker_price_uah=500,
                    created_at=first_event_at,
                )
                s.add(old_lead)
                s.flush()
                old_offer.is_open = False
                old_offer.stop_at = datetime(2026, 8, 21, tzinfo=timezone.utc)
                app._freeze_offer_worker_finals(s, old_offer.id)
                old_link.is_active = False
                old_link.revoked_at = old_offer.stop_at
                old_offer_id, worker_a_id, old_lead_id = old_offer.id, worker_a.id, old_lead.id

            with Session.begin() as s:
                worker_b = s.scalar(select(Worker).where(Worker.tg_id == 102))
                new_offer = Offer(title="New", channel_id=-1001, price_uah=700, description="", is_open=True)
                s.add(new_offer)
                s.flush()
                current_lead = s.get(Lead, old_lead_id)
                current_lead.offer_id = new_offer.id
                current_lead.worker_id = worker_b.id
                current_lead.invited_by_link = "new"
                current_lead.worker_price_uah = 700
                current_lead.created_at = second_event_at
                new_offer_id, worker_b_id = new_offer.id, worker_b.id

            with Session() as s:
                frozen = s.scalar(
                    select(OfferWorkerFinalLead).where(OfferWorkerFinalLead.offer_id == old_offer_id)
                )
                assert frozen is not None
                assert frozen.worker_price_uah == 500
                assert frozen.created_at.replace(tzinfo=timezone.utc) == first_event_at
                assert get_effective_worker_leads(s, old_offer_id, worker_a_id) == 1
                assert get_effective_worker_leads(s, new_offer_id, worker_b_id) == 1
                pricing = get_effective_pricing_by_pair(s, [old_offer_id, new_offer_id])
                assert pricing[(worker_a_id, old_offer_id)]["amount_cents"] == 500
                assert pricing[(worker_b_id, new_offer_id)]["amount_cents"] == 700
                events = build_admin_effective_lead_ledger(s)["lead_events"]
                assert sorted(item["ts"] for item in events) == [first_event_at, second_event_at]
                assert app._get_offer_links_count_by_worker(s, old_offer_id) == {}
                assert app._get_offer_links_count_by_worker(
                    s,
                    old_offer_id,
                    include_inactive=True,
                ) == {worker_a_id: 1}

            # A finished project's revoked Telegram links remain visible to
            # administrators as exact historical sources, including earnings.
            list_view = app._build_admin_offer_links_list_view(old_offer_id)
            assert list_view is not None and "1 ссылка" in list_view[0]
            admin_view = app._render_offer_links_admin(
                None,
                old_offer_id,
                worker_a_id,
            )
            assert admin_view is not None
            assert "`old`" in admin_view["text"]
            assert "Заявок: *1*" in admin_view["text"], admin_view["text"]
            assert "5 руб." in admin_view["text"]
            assert "отозвано" in admin_view["text"]
        finally:
            app.session = original_session
            db.session = original_db_session
            engine.dispose()

    print("OK: frozen attribution history checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
