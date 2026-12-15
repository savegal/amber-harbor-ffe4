"""Regression checks for optional one-shot offer application notifications."""

from __future__ import annotations

import asyncio
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from sqlalchemy import create_engine, inspect
from sqlalchemy.orm import sessionmaker

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app  # noqa: E402
import db as db_module  # noqa: E402
from db import Base, Lead, Offer, OfferLeadNotificationDelivery, Worker  # noqa: E402
from keyboards import (  # noqa: E402
    kb_offer_lead_notification,
    kb_offer_lead_notification_action,
)


class _FakeBot:
    def __init__(self) -> None:
        self.sent: list[tuple[int, str, object]] = []
        self.fail_once_for = {202}

    async def send_message(self, admin_id: int, text: str, parse_mode=None):
        if int(admin_id) in self.fail_once_for:
            self.fail_once_for.remove(int(admin_id))
            raise RuntimeError("temporary Telegram error")
        self.sent.append((int(admin_id), str(text), parse_mode))


def _lead(offer_id: int, worker_id: int, index: int) -> Lead:
    return Lead(
        offer_id=int(offer_id),
        worker_id=int(worker_id),
        user_tg_id=10_000 + int(index),
        source_channel_id=-100_000 - int(index),
        invited_by_link=f"https://t.me/+N{index}",
        invited_by_code=f"N{index}",
        language_code="uk",
        worker_price_uah=100,
        created_at=datetime.now(timezone.utc),
    )


def main() -> int:
    assert app._validated_lead_notification_threshold(None) is None
    assert app._validated_lead_notification_threshold("100000") == 100_000
    for invalid in (0, -1, True, app._LEAD_NOTIFICATION_THRESHOLD_MAX + 1):
        try:
            app._validated_lead_notification_threshold(invalid)
        except ValueError:
            pass
        else:
            raise AssertionError(f"invalid threshold was accepted: {invalid!r}")

    callbacks = {
        button.callback_data
        for row in kb_offer_lead_notification().inline_keyboard
        for button in row
    }
    assert callbacks == {"adm_offer_skip_lead_notification", "adm_offer_cancel"}
    action_callbacks = {
        button.callback_data
        for row in kb_offer_lead_notification_action().inline_keyboard
        for button in row
    }
    assert action_callbacks == {
        "adm_offer_lead_action:notify",
        "adm_offer_lead_action:stop",
        "adm_offer_cancel",
    }

    # Simulate an existing SQLite installation: create_all adds the new
    # delivery table but cannot add columns to the old offers table, so the
    # idempotent migration must add every milestone field without data loss.
    with TemporaryDirectory() as legacy_temp_dir:
        legacy_engine = create_engine(
            f"sqlite:///{Path(legacy_temp_dir) / 'legacy.sqlite3'}",
            future=True,
        )
        with legacy_engine.begin() as connection:
            connection.exec_driver_sql(
                "CREATE TABLE offers ("
                "id INTEGER PRIMARY KEY, title TEXT NOT NULL, channel_id BIGINT NOT NULL, "
                "price_uah INTEGER NOT NULL DEFAULT 0, description TEXT NOT NULL, "
                "is_open INTEGER NOT NULL DEFAULT 1)"
            )
            connection.exec_driver_sql(
                "INSERT INTO offers(id, title, channel_id, price_uah, description, is_open) "
                "VALUES (1, 'Legacy', -10001, 100, '', 1)"
            )
        Base.metadata.create_all(legacy_engine, checkfirst=True)
        original_db_engine = db_module.engine
        db_module.engine = legacy_engine
        try:
            db_module._migrate_offers_add_columns()
        finally:
            db_module.engine = original_db_engine
        legacy_inspector = inspect(legacy_engine)
        legacy_offer_columns = {
            column["name"] for column in legacy_inspector.get_columns("offers")
        }
        assert {
            "lead_notification_threshold",
            "lead_notification_reached_count",
            "lead_notification_reached_at",
            "lead_notification_completed_at",
            "lead_notification_action",
            "auto_start_queued",
            "auto_start_queued_at",
            "auto_start_due_at",
            "auto_start_trigger_offer_id",
            "auto_start_attempts",
            "auto_start_last_error",
        }.issubset(legacy_offer_columns)
        assert "offer_lead_notification_deliveries" in legacy_inspector.get_table_names()
        with legacy_engine.connect() as connection:
            assert connection.exec_driver_sql(
                "SELECT title, price_uah FROM offers WHERE id = 1"
            ).one() == ("Legacy", 100)
        legacy_engine.dispose()

    class _FakeState:
        def __init__(self) -> None:
            self.data = {
                "title": "Offer",
                "channel": -1001,
                "worker_price": "1.00",
                "description": "",
            }
            self.current_state = app.CreateOffer.lead_notification.state

        async def update_data(self, **kwargs):
            self.data.update(kwargs)

        async def set_state(self, value):
            self.current_state = value.state if hasattr(value, "state") else value

        async def get_data(self):
            return dict(self.data)

        async def get_state(self):
            return self.current_state

        async def clear(self):
            self.data.clear()

    class _FakeMessage:
        text = "100 000"
        from_user = type("User", (), {"id": 777})()
        chat = type("Chat", (), {"type": "private"})()

        async def answer(self, *_args, **_kwargs):
            return None

    fake_state = _FakeState()
    original_is_admin = app.is_admin
    original_preview = app._show_offer_preview

    async def _fake_preview(_message, _state, **_kwargs):
        return None

    try:
        app.is_admin = lambda _user_id: True
        app._show_offer_preview = _fake_preview
        asyncio.run(app.adm_set_offer_lead_notification(_FakeMessage(), fake_state))
    finally:
        app.is_admin = original_is_admin
        app._show_offer_preview = original_preview
    assert fake_state.data["lead_notification_threshold"] == 100_000
    assert fake_state.current_state == app.CreateOffer.lead_notification_action.state

    class _FakeCallback:
        from_user = type("User", (), {"id": 777})()
        message = _FakeMessage()
        data = "adm_offer_lead_action:notify"

        async def answer(self, *_args, **_kwargs):
            return None

    fake_state.current_state = app.CreateOffer.lead_notification_action.state
    fake_state.data["lead_notification_threshold"] = 100_000
    original_is_admin = app.is_admin
    original_preview = app._show_offer_preview
    try:
        app.is_admin = lambda _user_id: True
        app._show_offer_preview = _fake_preview
        asyncio.run(
            app.adm_offer_set_lead_notification_action(
                _FakeCallback(), fake_state
            )
        )
    finally:
        app.is_admin = original_is_admin
        app._show_offer_preview = original_preview
    assert fake_state.data["lead_notification_action"] == "notify"
    assert fake_state.current_state == app.CreateOffer.preview.state

    fake_state.current_state = app.CreateOffer.lead_notification.state
    fake_state.data["lead_notification_threshold"] = 100_000
    original_is_admin = app.is_admin
    original_preview = app._show_offer_preview
    try:
        app.is_admin = lambda _user_id: True
        app._show_offer_preview = _fake_preview
        asyncio.run(
            app.adm_offer_skip_lead_notification(_FakeCallback(), fake_state)
        )
    finally:
        app.is_admin = original_is_admin
        app._show_offer_preview = original_preview
    assert fake_state.data["lead_notification_threshold"] is None
    assert fake_state.data["lead_notification_action"] == "notify"
    assert fake_state.current_state == app.CreateOffer.preview.state

    with TemporaryDirectory() as temp_dir:
        engine = create_engine(
            f"sqlite:///{Path(temp_dir) / 'lead-notification.sqlite3'}",
            future=True,
        )
        Session = sessionmaker(bind=engine, expire_on_commit=False)
        Base.metadata.create_all(engine)
        offer_columns = {column["name"] for column in inspect(engine).get_columns("offers")}
        assert {
            "lead_notification_threshold",
            "lead_notification_reached_count",
            "lead_notification_reached_at",
            "lead_notification_completed_at",
            "lead_notification_action",
            "auto_start_queued",
            "auto_start_due_at",
        }.issubset(offer_columns)

        original_session = app.session
        original_bot = app.bot
        original_admin_ids = list(app.CFG.ADMIN_IDS)
        fake_bot = _FakeBot()
        app.session = Session
        app.bot = fake_bot
        app.CFG.ADMIN_IDS = [101, 202]
        try:
            with Session.begin() as s:
                worker = Worker(
                    tg_id=1,
                    display_name="Traffic source",
                    is_approved=True,
                )
                offer = Offer(
                    title="Тест 100% [без Markdown]",
                    channel_id=-1001,
                    price_uah=100,
                    description="",
                    is_open=True,
                    lead_notification_threshold=3,
                )
                s.add_all([worker, offer])
                s.flush()
                offer_id = int(offer.id)
                worker_id = int(worker.id)
                s.add_all([_lead(offer_id, worker_id, 1), _lead(offer_id, worker_id, 2)])

            assert app._build_offer_lead_notification_candidate_sync(offer_id) is None
            with Session() as s:
                stored = s.get(Offer, offer_id)
                assert stored.lead_notification_reached_count is None
                assert stored.lead_notification_completed_at is None

            with Session.begin() as s:
                s.add(_lead(offer_id, worker_id, 3))

            # First pass reaches the exact total. One administrator succeeds,
            # while the temporary failure remains durably retryable.
            logging.disable(logging.CRITICAL)
            try:
                assert asyncio.run(app._deliver_offer_lead_notification(offer_id)) is False
            finally:
                logging.disable(logging.NOTSET)
            assert [item[0] for item in fake_bot.sent] == [101]
            assert fake_bot.sent[0][1] == (
                "Офферы и статистика\n\n◇ В оффере «Тест 100% [без Markdown]» уже 3 заявки."
            )
            assert fake_bot.sent[0][2] is None
            with Session() as s:
                stored = s.get(Offer, offer_id)
                assert int(stored.lead_notification_reached_count) == 3
                assert stored.lead_notification_reached_at is not None
                assert stored.lead_notification_completed_at is None
                assert s.query(OfferLeadNotificationDelivery).count() == 1

            # Retry sends only to the missing administrator and completes the
            # milestone. Further scheduler scans cannot duplicate it.
            assert asyncio.run(app._deliver_offer_lead_notification(offer_id)) is True
            assert [item[0] for item in fake_bot.sent] == [101, 202]
            assert asyncio.run(app._deliver_offer_lead_notification(offer_id)) is False
            assert [item[0] for item in fake_bot.sent] == [101, 202]
            with Session() as s:
                stored = s.get(Offer, offer_id)
                assert stored.lead_notification_completed_at is not None
                assert s.query(OfferLeadNotificationDelivery).count() == 2

            # A skipped milestone is absent from recovery scans.
            with Session.begin() as s:
                skipped = Offer(
                    title="Skipped",
                    channel_id=-1002,
                    price_uah=100,
                    description="",
                    is_open=True,
                    lead_notification_threshold=None,
                )
                s.add(skipped)
            assert app._pending_offer_lead_notification_ids_sync() == []

            # A closed offer below its threshold is finalized silently and is
            # not recounted forever.
            with Session.begin() as s:
                closed = Offer(
                    title="Closed below threshold",
                    channel_id=-1003,
                    price_uah=100,
                    description="",
                    is_open=False,
                    lead_notification_threshold=10,
                )
                s.add(closed)
                s.flush()
                closed_id = int(closed.id)
            assert app._build_offer_lead_notification_candidate_sync(closed_id) is None
            with Session() as s:
                assert s.get(Offer, closed_id).lead_notification_completed_at is not None
        finally:
            app.session = original_session
            app.bot = original_bot
            app.CFG.ADMIN_IDS = original_admin_ids
            engine.dispose()

    print("OK: optional offer application notifications are durable and one-shot")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
