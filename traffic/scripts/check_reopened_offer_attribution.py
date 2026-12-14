"""A reopened project on the same Telegram channel starts a new lead ledger."""

from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import sessionmaker

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import app
import db
from db import Base, Lead, Offer, Worker, WorkerOfferLink
from stats_service import build_admin_global_snapshot, get_effective_worker_leads


def main() -> int:
    with TemporaryDirectory() as temporary:
        engine = create_engine(f"sqlite:///{Path(temporary) / 'reopened.sqlite3'}", future=True)
        Session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
        Base.metadata.create_all(engine)
        original_session, original_db_session, original_engine = app.session, db.session, db.engine
        app.session = Session
        db.session = Session
        db.engine = engine
        try:
            channel_id = -100_000_707
            user_id = 8_000_707
            first_at = datetime.now(timezone.utc) - timedelta(days=2)
            second_at = datetime.now(timezone.utc)
            with Session.begin() as s:
                worker = Worker(tg_id=707, display_name="Traffic", is_approved=True)
                old = Offer(title="Old", description="", channel_id=channel_id,
                            price_uah=500, is_open=True, start_at=first_at)
                s.add_all((worker, old))
                s.flush()
                s.add(WorkerOfferLink(worker_id=worker.id, offer_id=old.id,
                                      invite_link="https://t.me/+Old707", link_name="old"))
                s.add(Lead(offer_id=old.id, worker_id=worker.id, user_tg_id=user_id,
                           source_channel_id=channel_id, invited_by_link="https://t.me/+Old707",
                           worker_price_uah=500, created_at=first_at,
                           attribution_observed_at=first_at))
                old_id, worker_id = old.id, worker.id

            # Reproduce the index on an older installation, then migrate twice.
            with engine.begin() as connection:
                connection.exec_driver_sql(
                    "CREATE UNIQUE INDEX idx_leads_user_source_channel_unique "
                    "ON leads(user_tg_id, source_channel_id)"
                )
            db._migrate_leads_offer_scoped_channel_index()
            db._migrate_leads_offer_scoped_channel_index()
            with engine.connect() as connection:
                index_names = {
                    str(row[1]) for row in connection.exec_driver_sql("PRAGMA index_list(leads)")
                }
                assert "idx_leads_user_source_channel_unique" not in index_names
                assert "idx_leads_user_source_channel" in index_names

            with Session.begin() as s:
                old = s.get(Offer, old_id)
                old.is_open = False
                old.stop_at = second_at - timedelta(minutes=1)
                app._freeze_offer_worker_finals(s, old_id)
                new = Offer(title="New", description="", channel_id=channel_id,
                            price_uah=700, is_open=True, start_at=second_at)
                s.add(new)
                s.flush()
                s.add(WorkerOfferLink(worker_id=worker_id, offer_id=new.id,
                                      invite_link="https://t.me/+New707", link_name="new"))
                new_id = new.id

            result = app._process_lead_sync(
                channel_id, "https://t.me/+New707", "New707", user_id, second_at
            )
            assert result[:2] == (new_id, worker_id), result
            assert app._process_lead_sync(
                channel_id, "https://t.me/+New707", "New707", user_id,
                second_at + timedelta(seconds=1),
            ) == (None, None)
            with Session() as s:
                rows = list(s.scalars(select(Lead).where(
                    Lead.user_tg_id == user_id, Lead.source_channel_id == channel_id,
                ).order_by(Lead.offer_id)))
                assert [row.offer_id for row in rows] == [old_id, new_id]
                assert [row.worker_price_uah for row in rows] == [500, 700]
                assert get_effective_worker_leads(s, old_id, worker_id) == 1
                assert get_effective_worker_leads(s, new_id, worker_id) == 1
                overview = build_admin_global_snapshot(s)
                assert overview["raw_leads"] == 2, overview
                assert overview["calculated_leads"] == 2, overview

            # An external link during the new offer removes only its current
            # attribution; the finished project's history remains intact.
            assert app._process_lead_sync(
                channel_id, "https://t.me/+External707", "External707",
                user_id, second_at + timedelta(minutes=1),
            )[:2] == (None, None)
            with Session() as s:
                assert int(s.scalar(select(func.count(Lead.id)).where(
                    Lead.offer_id == old_id, Lead.user_tg_id == user_id,
                )) or 0) == 1
                assert int(s.scalar(select(func.count(Lead.id)).where(
                    Lead.offer_id == new_id, Lead.user_tg_id == user_id,
                )) or 0) == 0
                assert get_effective_worker_leads(s, old_id, worker_id) == 1
                assert get_effective_worker_leads(s, new_id, worker_id) == 0
        finally:
            app.session, db.session, db.engine = original_session, original_db_session, original_engine
            engine.dispose()

    print("OK: same-channel reopened offer attribution and index migration")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
