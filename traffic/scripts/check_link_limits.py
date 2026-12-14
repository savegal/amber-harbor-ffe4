"""Regression checks for per-worker link limits.

The rule is deliberately split in two layers:
* a worker default is used for offers they start in the future;
* an offer receives a frozen copy of that default as soon as the worker has
  a link there, so a later default change cannot rewrite an existing offer.
"""

from __future__ import annotations

import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from sqlalchemy import create_engine
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import sessionmaker

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app
import db as db_module
from db import Base, LinkPermission, Offer, Worker, WorkerOfferLink


def main() -> int:
    with TemporaryDirectory() as temp_dir:
        engine = create_engine(
            f"sqlite:///{Path(temp_dir) / 'link_limits_check.sqlite3'}",
            future=True,
        )
        Session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
        Base.metadata.create_all(engine)

        with Session.begin() as s:
            worker = Worker(
                tg_id=61_001,
                username="limits_worker",
                display_name="Limits worker",
                is_approved=True,
                is_blocked=False,
            )
            started_offer = Offer(
                title="Started offer",
                channel_id=-100_061_001,
                price_uah=10_000,
                description="",
                is_open=True,
            )
            future_offer = Offer(
                title="Future offer",
                channel_id=-100_061_002,
                price_uah=10_000,
                description="",
                is_open=True,
            )
            s.add_all([worker, started_offer, future_offer])
            s.flush()
            worker_id = int(worker.id)
            started_offer_id = int(started_offer.id)
            future_offer_id = int(future_offer.id)

            # Default is one link until an administrator changes it.
            assert app._get_links_limit_for(s, worker_id, started_offer_id) == 1

            # A global value is the value for offers that are not started yet.
            assert app._set_global_links_limit(s, worker_id, 4) == 4
            assert app._get_links_limit_for(s, worker_id, future_offer_id) == 4

            # Once a link exists, the limit of that offer is frozen.
            s.add(WorkerOfferLink(
                worker_id=worker_id,
                offer_id=started_offer_id,
                invite_link="https://t.me/+started_offer",
                invite_code="started_offer",
                link_name="Limits worker 1",
                creation_request_key="callback:test-link-1",
            ))
            assert app._snapshot_worker_started_offer_limits(s, worker_id) == 1
            assert app._get_links_limit_for(s, worker_id, started_offer_id) == 4

            # Changing the default later affects only future offers.
            assert app._set_global_links_limit(s, worker_id, 2) == 2
            assert app._get_links_limit_for(s, worker_id, started_offer_id) == 4
            assert app._get_links_limit_for(s, worker_id, future_offer_id) == 2

            # An approved request may deliberately change the active offer,
            # and that same number becomes the new default.
            app._set_project_links_limit(s, worker_id, started_offer_id, 3)
            assert app._set_global_links_limit(s, worker_id, 3) == 3
            assert app._get_links_limit_for(s, worker_id, started_offer_id) == 3
            assert app._get_links_limit_for(s, worker_id, future_offer_id) == 3

            # Returning to default leaves every frozen offer intact.
            assert app._set_global_links_limit(s, worker_id, 1) == 1
            assert app._get_links_limit_for(s, worker_id, started_offer_id) == 3
            assert app._get_links_limit_for(s, worker_id, future_offer_id) == 1
            globals_left = s.query(LinkPermission).filter(
                LinkPermission.worker_id == worker_id,
                LinkPermission.offer_id.is_(None),
            ).count()
            assert globals_left == 0

        # SQLite permits several NULL values in a regular compound unique
        # constraint.  The production migration adds a partial unique index
        # for the worker default and also keeps the latest old record.
        with Session.begin() as s:
            s.add_all([
                LinkPermission(worker_id=worker_id, offer_id=None, max_links=2),
                LinkPermission(worker_id=worker_id, offer_id=None, max_links=5),
            ])

        production_engine = db_module.engine
        try:
            db_module.engine = engine
            db_module._migrate_link_permissions_global_unique()
        finally:
            db_module.engine = production_engine

        with Session() as s:
            global_limits = s.query(LinkPermission).filter(
                LinkPermission.worker_id == worker_id,
                LinkPermission.offer_id.is_(None),
            ).all()
            assert len(global_limits) == 1
            assert global_limits[0].max_links == 5

        try:
            with engine.begin() as connection:
                connection.exec_driver_sql(
                    "INSERT INTO link_permissions(worker_id, offer_id, max_links) VALUES (?, NULL, ?)",
                    (worker_id, 7),
                )
        except IntegrityError:
            pass
        else:
            raise AssertionError("the global worker limit must be unique")

        # A replayed Telegram callback must not be able to create a second
        # additional link with the same callback-query ID.
        try:
            with Session.begin() as s:
                s.add(WorkerOfferLink(
                    worker_id=worker_id,
                    offer_id=future_offer_id,
                    invite_link="https://t.me/+replayed",
                    invite_code="replayed",
                    link_name="Replay",
                    creation_request_key="callback:test-link-1",
                ))
        except IntegrityError:
            pass
        else:
            raise AssertionError("additional-link callback idempotency key must be unique")

        # A worker who opens an offer's empty links view must return to their
        # own offer card, never to the administrator-only card.
        original_db_session = db_module.session
        try:
            db_module.session = lambda: Session()
            with Session() as s:
                worker_for_view = s.get(Worker, worker_id)
                rendered = app._render_offer_links(
                    None,
                    worker_for_view,
                    future_offer_id,
                    force_refresh=True,
                )
            callbacks = {
                button.callback_data
                for row in rendered["kb"].inline_keyboard
                for button in row
            }
            assert any(
                str(callback or "").startswith(f"offer_open:{future_offer_id}")
                for callback in callbacks
            )
            assert f"adm_offer_detail:{future_offer_id}" not in callbacks
        finally:
            db_module.session = original_db_session

        # Configured owners can keep creating their own links even when
        # an old personal/project quota is already reached. Ordinary traffer
        # and delegated team-lead quotas above remain unchanged.
        original_is_owner = app.is_owner
        original_db_session = db_module.session
        try:
            app.is_owner = lambda tg_id: int(tg_id) == 61_001
            db_module.session = lambda: Session()
            with Session.begin() as s:
                app._set_project_links_limit(s, worker_id, started_offer_id, 1)
            with Session() as s:
                admin_worker = s.get(Worker, worker_id)
                assert app._worker_has_unlimited_link_creation(admin_worker) is True
                rendered = app._render_offer_links(
                    None,
                    admin_worker,
                    started_offer_id,
                    force_refresh=True,
                )
            buttons = {
                str(button.callback_data or "")
                for row in rendered["kb"].inline_keyboard
                for button in row
            }
            assert "∞ без лимита" in rendered["text"]
            assert any(callback.startswith("offer_newlink:") for callback in buttons)
        finally:
            app.is_owner = original_is_owner
            db_module.session = original_db_session

        engine.dispose()

    print("OK: worker link limits preserve active offers and update future offers")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
