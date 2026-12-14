"""Regression checks for remotely revoked Telegram invite-link lifecycle."""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path
from types import SimpleNamespace

from aiogram.exceptions import TelegramNetworkError, TelegramRetryAfter
from aiogram.methods import EditChatInviteLink
from sqlalchemy import create_engine, func, inspect, select
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app
import db
from db import (
    Base,
    InviteLinkAlertDelivery,
    Lead,
    Offer,
    Worker,
    WorkerNotification,
    WorkerOfferLink,
)


METHOD = EditChatInviteLink(
    chat_id=-100800,
    invite_link="https://t.me/+revoked",
)


class LinkBot:
    def __init__(self) -> None:
        self.sent: list[int] = []
        self.edit_calls: list[str] = []

    async def edit_chat_invite_link(self, **kwargs):
        self.edit_calls.append(str(kwargs.get("invite_link") or ""))
        return SimpleNamespace(is_revoked=True)

    async def send_message(self, chat_id: int, *_args, **_kwargs):
        self.sent.append(int(chat_id))
        return SimpleNamespace(message_id=len(self.sent))


def check_existing_database_migration() -> None:
    migration_engine = create_engine("sqlite+pysqlite:///:memory:", future=True)
    with migration_engine.begin() as con:
        con.exec_driver_sql(
            """
            CREATE TABLE worker_offer_links (
                id INTEGER PRIMARY KEY,
                worker_id INTEGER NOT NULL,
                offer_id INTEGER NOT NULL,
                invite_link TEXT NOT NULL,
                invite_code TEXT NOT NULL DEFAULT '',
                link_name VARCHAR(128) NOT NULL,
                creation_request_key VARCHAR(128),
                created_at DATETIME NOT NULL,
                UNIQUE(worker_id, offer_id)
            )
            """
        )
        con.exec_driver_sql(
            """
            INSERT INTO worker_offer_links(
                id, worker_id, offer_id, invite_link, invite_code, link_name, created_at
            ) VALUES (1, 1, 1, 'x', '', 'x', CURRENT_TIMESTAMP)
            """
        )

    original_engine = db.engine
    db.engine = migration_engine
    try:
        db._migrate_worker_offer_links_lifecycle()
        with migration_engine.begin() as con:
            con.exec_driver_sql(
                "UPDATE worker_offer_links SET is_active = 0, "
                "revoked_at = CURRENT_TIMESTAMP, last_check_error = 'revoked_in_telegram' "
                "WHERE id = 1"
            )
        db._migrate_worker_offer_links_remove_unique()
        db._migrate_worker_offer_links_lifecycle()
        columns = {
            column["name"]
            for column in inspect(migration_engine).get_columns("worker_offer_links")
        }
        assert {
            "is_active",
            "revoked_at",
            "last_checked_at",
            "last_check_error",
        }.issubset(columns)
        with migration_engine.connect() as con:
            row = con.exec_driver_sql(
                "SELECT is_active, last_check_error, revoked_at "
                "FROM worker_offer_links WHERE id = 1"
            ).one()
            assert bool(row[0]) is False
            assert row[1] == "revoked_in_telegram"
            assert row[2] is not None
    finally:
        db.engine = original_engine
        migration_engine.dispose()


async def main() -> int:
    check_existing_database_migration()
    wipe_order = list(app._WIPE_DATA_TABLES)
    assert wipe_order.index("invite_link_alert_deliveries") < wipe_order.index(
        "worker_offer_links"
    )

    engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        future=True,
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
    Base.metadata.create_all(engine)

    original_session = app.session
    original_db_session = db.session
    original_bot = app.bot
    original_admin_ids = list(app.CFG.ADMIN_IDS)
    fake_bot = LinkBot()
    app.session = Session
    db.session = Session
    app.bot = fake_bot
    app.CFG.ADMIN_IDS = [900]
    try:
        with Session.begin() as s:
            worker = Worker(
                tg_id=800,
                username="traffer",
                display_name="Traffer",
                is_approved=True,
            )
            offer = Offer(
                title="Revoked link",
                channel_id=-100800,
                price_uah=100,
                description="",
                is_open=True,
            )
            s.add_all([worker, offer])
            s.flush()
            link = WorkerOfferLink(
                worker_id=int(worker.id),
                offer_id=int(offer.id),
                invite_link="https://t.me/+revoked",
                invite_code="revoked",
                link_name="Traffer 1",
            )
            s.add(link)
            s.flush()
            s.add(Lead(
                worker_id=int(worker.id),
                offer_id=int(offer.id),
                user_tg_id=801,
                invited_by_link=link.invite_link,
                invited_by_code=link.invite_code,
                worker_price_uah=100,
                source_channel_id=int(offer.channel_id),
            ))
            offer_id = int(offer.id)
            worker_id = int(worker.id)
            link_id = int(link.id)

        result = await app._reconcile_worker_offer_links(
            offer_id=offer_id,
            worker_id=worker_id,
            force=True,
            limit=50,
        )
        assert result == {"checked": 1, "revoked": 1, "transient": 0}
        with Session() as s:
            link = s.get(WorkerOfferLink, link_id)
            assert link is not None and not bool(link.is_active)
            assert link.revoked_at is not None
            assert app._get_offer_total_links_count(s, offer_id) == 0
            assert app._get_worker_offer_links_count(s, worker_id, offer_id) == 0
            # Historical attribution and money remain untouched.
            assert int(s.scalar(select(func.count(Lead.id))) or 0) == 1
            assert app._get_effective_worker_leads(s, offer_id, worker_id) == 1
            notifications = s.scalars(select(WorkerNotification)).all()
            assert len(notifications) == 1
            assert notifications[0].category == f"invite_link_revoked:{link_id}"
            assert len(s.scalars(select(InviteLinkAlertDelivery)).all()) == 1

        with Session() as s:
            worker = s.get(Worker, worker_id)
        worker_view = app._render_offer_links(
            app.bot,
            worker,
            offer_id,
            force_refresh=True,
        )
        assert "https://t.me/+revoked" not in worker_view["text"]
        admin_view = app._render_offer_links_admin(app.bot, offer_id, worker_id)
        assert admin_view is not None
        assert "https://t.me/+revoked" in admin_view["text"]
        assert "отозвано" in admin_view["text"]

        # Reconciliation is idempotent: an inactive link is not probed again,
        # and neither worker nor administrator receives a duplicate message.
        sent_before = list(fake_bot.sent)
        result = await app._reconcile_worker_offer_links(
            offer_id=offer_id,
            worker_id=worker_id,
            force=True,
            limit=50,
        )
        assert result == {"checked": 0, "revoked": 0, "transient": 0}
        assert fake_bot.sent == sent_before
        with Session() as s:
            assert len(s.scalars(select(WorkerNotification)).all()) == 1
            assert len(s.scalars(select(InviteLinkAlertDelivery)).all()) == 1

        # Temporary Telegram failures never revoke a link.
        class TemporaryBot:
            def __init__(self, exc: Exception) -> None:
                self.exc = exc

            async def edit_chat_invite_link(self, **_kwargs):
                raise self.exc

        app.bot = TemporaryBot(TelegramRetryAfter(METHOD, "flood", 1))
        assert await app._probe_worker_offer_link_remote(
            -100800, "https://t.me/+active", "Active 1"
        ) == ("transient", "rate_limited")
        app.bot = TemporaryBot(TelegramNetworkError(METHOD, "network"))
        assert await app._probe_worker_offer_link_remote(
            -100800, "https://t.me/+active", "Active 1"
        ) == ("transient", "network_error")
    finally:
        app.session = original_session
        db.session = original_db_session
        app.bot = original_bot
        app.CFG.ADMIN_IDS = original_admin_ids
        engine.dispose()

    print("OK: revoked-link migration, deactivation, history and notifications passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
