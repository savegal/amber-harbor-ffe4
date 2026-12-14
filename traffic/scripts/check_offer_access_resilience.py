"""Regression checks for resilient channel-access monitoring and warnings."""

from __future__ import annotations

import asyncio
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

from aiogram.exceptions import (
    TelegramNetworkError,
    TelegramRetryAfter,
    TelegramServerError,
)
from aiogram.methods import GetChat
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app
from db import (
    Base,
    Offer,
    OfferAccessAlertDelivery,
    OfferAccessWarning,
    OfferAccessWarningDelivery,
)


METHOD = GetChat(chat_id=-100700)


class ProbeBot:
    def __init__(
        self,
        *,
        chat_type: str = "channel",
        status: str = "administrator",
        can_invite_users: bool | None = True,
        error: Exception | None = None,
    ) -> None:
        self.chat_type = chat_type
        self.status = status
        self.can_invite_users = can_invite_users
        self.error = error

    async def get_chat(self, _chat_id: int):
        if self.error is not None:
            raise self.error
        return SimpleNamespace(type=self.chat_type)

    async def get_chat_member(self, _chat_id: int, _bot_id: int):
        return SimpleNamespace(
            status=self.status,
            can_invite_users=self.can_invite_users,
        )


class DeliveryBot:
    def __init__(self) -> None:
        self.sent: list[int] = []
        self.fail_once_for: set[int] = set()

    async def send_message(self, chat_id: int, *_args, **_kwargs):
        self.sent.append(int(chat_id))
        if int(chat_id) in self.fail_once_for:
            self.fail_once_for.remove(int(chat_id))
            raise TelegramNetworkError(METHOD, "temporary network failure")
        return SimpleNamespace(message_id=len(self.sent))


async def check_probe_classification() -> None:
    original_bot = app.bot
    original_get_bot_id = app._get_current_bot_id

    async def fake_bot_id() -> int:
        return 42

    app._get_current_bot_id = fake_bot_id
    try:
        cases = (
            (ProbeBot(status="left"), ("lost", "not_administrator")),
            (ProbeBot(can_invite_users=False), ("lost", "invite_permission_lost")),
            (ProbeBot(chat_type="group"), ("lost", "unsupported_chat_type")),
            (ProbeBot(chat_type="private"), ("lost", "unsupported_chat_type")),
            (
                ProbeBot(error=TelegramRetryAfter(METHOD, "flood", 1)),
                ("transient", "rate_limited"),
            ),
            (
                ProbeBot(error=TelegramNetworkError(METHOD, "network")),
                ("transient", "network_error"),
            ),
            (
                ProbeBot(error=TelegramServerError(METHOD, "server")),
                ("transient", "telegram_api_error"),
            ),
            (ProbeBot(error=TimeoutError()), ("transient", "timeout")),
        )
        for fake_bot, expected in cases:
            app.bot = fake_bot
            assert await app._probe_offer_channel_access(-100700) == expected
    finally:
        app.bot = original_bot
        app._get_current_bot_id = original_get_bot_id


async def main() -> int:
    await check_probe_classification()
    wipe_order = list(app._WIPE_DATA_TABLES)
    assert wipe_order.index("offer_access_warning_deliveries") < wipe_order.index(
        "offer_access_warnings"
    ) < wipe_order.index("offers")

    engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        future=True,
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
    Base.metadata.create_all(engine)

    original_session = app.session
    original_bot = app.bot
    original_admin_ids = list(app.CFG.ADMIN_IDS)
    original_drain = app._drain_lead_ingest_before_offer_change
    delivery_bot = DeliveryBot()
    app.session = Session
    app.bot = delivery_bot
    app.CFG.ADMIN_IDS = [100, 200]
    try:
        with Session.begin() as s:
            offer = Offer(
                title="Access resilience",
                channel_id=-100700,
                price_uah=100,
                description="",
                is_open=True,
            )
            s.add(offer)
            s.flush()
            offer_id = int(offer.id)

        # A continuous transient episode gets one durable warning per admin.
        state, _ = app._record_offer_access_probe(
            offer_id, "transient", "network_error"
        )
        assert state == "transient"
        with Session.begin() as s:
            warning = s.scalar(
                select(OfferAccessWarning).where(
                    OfferAccessWarning.offer_id == offer_id,
                    OfferAccessWarning.kind == "transient",
                )
            )
            assert warning is not None
            warning.started_at = datetime.now(timezone.utc) - timedelta(minutes=31)
            s.add(warning)
            transient_warning_id = int(warning.id)

        delivery_bot.fail_once_for.add(200)
        assert await app._send_offer_access_warning(transient_warning_id) is False
        assert await app._send_offer_access_warning(transient_warning_id) is True
        assert delivery_bot.sent.count(100) == 1
        assert delivery_bot.sent.count(200) == 2
        with Session() as s:
            assert len(s.scalars(
                select(OfferAccessWarningDelivery).where(
                    OfferAccessWarningDelivery.warning_id == transient_warning_id
                )
            ).all()) == 2

        # Recovery ends the episode, including its delivery markers.
        state, _ = app._record_offer_access_probe(offer_id, "healthy", "")
        assert state == "healthy"
        with Session() as s:
            assert s.scalar(select(OfferAccessWarning.id)) is None
            assert s.scalar(select(OfferAccessWarningDelivery.id)) is None

        # Confirmed loss plus an unfinished inbox warns admins immediately but
        # does not freeze inaccurate totals or send a final report yet.
        with Session.begin() as s:
            current = s.get(Offer, offer_id)
            current.channel_access_failure_count = app.OFFER_ACCESS_FAILURE_CONFIRMATIONS
            current.channel_access_failure_reason = "not_administrator"
            s.add(current)

        async def blocked_drain(_channel_id: int) -> tuple[bool, int]:
            return False, 3

        app._drain_lead_ingest_before_offer_change = blocked_drain
        sent_before_blocked = len(delivery_bot.sent)
        assert await app._auto_stop_offer_for_access_loss(
            offer_id, "not_administrator"
        ) is False
        with Session() as s:
            current = s.get(Offer, offer_id)
            assert current is not None and bool(current.is_open)
            warning = s.scalar(
                select(OfferAccessWarning).where(
                    OfferAccessWarning.offer_id == offer_id,
                    OfferAccessWarning.kind == "stop_blocked",
                )
            )
            assert warning is not None and warning.details == "3"
            assert s.scalar(select(OfferAccessAlertDelivery.id)) is None
        assert len(delivery_bot.sent) == sent_before_blocked + 2
        sent_after_first_blocked = len(delivery_bot.sent)
        assert await app._auto_stop_offer_for_access_loss(
            offer_id, "not_administrator"
        ) is False
        assert len(delivery_bot.sent) == sent_after_first_blocked

        # Once the inbox drains, normal atomic finalization resumes and clears
        # the preliminary warning before the exact final report is delivered.
        async def drained(_channel_id: int) -> tuple[bool, int]:
            return True, 0

        app._drain_lead_ingest_before_offer_change = drained
        assert await app._auto_stop_offer_for_access_loss(
            offer_id, "not_administrator"
        ) is True
        with Session() as s:
            current = s.get(Offer, offer_id)
            assert current is not None and not bool(current.is_open)
            assert current.stop_reason == "access_lost"
            assert s.scalar(select(OfferAccessWarning.id)) is None
            assert len(s.scalars(select(OfferAccessAlertDelivery)).all()) == 2
    finally:
        app.session = original_session
        app.bot = original_bot
        app.CFG.ADMIN_IDS = original_admin_ids
        app._drain_lead_ingest_before_offer_change = original_drain
        engine.dispose()

    print("OK: access type checks, transient warnings and blocked-stop recovery passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
