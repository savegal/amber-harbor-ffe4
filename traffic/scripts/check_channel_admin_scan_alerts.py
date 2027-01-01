"""Expected access loss on archived offers must not notify the owner."""
from __future__ import annotations

import asyncio
import logging
import os
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramNetworkError
from aiogram.methods import GetChatAdministrators
from sqlalchemy import select

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


def main():
    with TemporaryDirectory(prefix="channel_scan_alerts_") as folder:
        os.environ.update(
            PROXIMA_DISABLE_DOTENV="true",
            APP_ENV="development",
            DATABASE_URL="sqlite:///" + (Path(folder) / "test.db").as_posix(),
            BOT_TOKEN="123456:" + "A" * 35,
            ADMIN_IDS="42",
        )
        import channel_admin_service as svc
        import db
        import owner_alerts

        db.ensure_schema()
        closed, reused, queued, unknown, network, forbidden, historical, pending = range(-1009018, -1009010)

        def add_offer(s, channel, **flags):
            s.add(db.Offer(title="Test", channel_id=channel, description="", price_uah=0,
                           start_at=svc.utc(), **{"is_open": False, **flags}))

        with db.session() as s, s.begin():
            for channel in (closed, reused, queued, unknown, network, forbidden, pending):
                add_offer(s, channel)
            add_offer(s, reused, is_open=True)
            add_offer(s, queued, auto_start_queued=True)
            add_offer(s, pending, owner_approval_pending=True)
            s.add(db.ChannelAdminOfferChannel(channel_id=historical))

        channels = (closed, reused, queued, unknown, network, forbidden, historical, pending)
        for channel in channels:
            svc.scan_result(channel, [{"id": 101, "role": "creator"}])
            assert svc.request_scan(channel, force=True)

        class Bot:
            id = 123456

            async def get_chat_administrators(self, channel, **kwargs):
                method = GetChatAdministrators(chat_id=channel)
                if channel == unknown:
                    raise TelegramBadRequest(method, "unsupported argument")
                if channel == network:
                    raise TelegramNetworkError(method, "connection unavailable")
                if channel == forbidden:
                    raise TelegramForbiddenError(method, "bot was kicked from the channel")
                raise TelegramBadRequest(method, "chat not found")

        async def one_pass(bot):
            async def sleep(delay):
                if delay == 30:
                    raise asyncio.CancelledError

            with patch.object(svc.asyncio, "sleep", sleep):
                try:
                    await svc.scan_due_channels(bot)
                except asyncio.CancelledError:
                    pass

        reports = []
        root = logging.getLogger()
        previous_level = root.level
        root.setLevel(logging.INFO)
        try:
            with patch.object(owner_alerts, "deliver", lambda token, owners, text: reports.append(text)):
                owner_alerts.install("Hub", os.environ["BOT_TOKEN"], [42])
                try:
                    asyncio.run(one_pass(Bot()))
                finally:
                    owner_alerts.shutdown()
        finally:
            root.setLevel(previous_level)

        for channel in (closed, historical, forbidden):
            assert all(str(channel) not in report for report in reports), reports
        for channel in (reused, queued, pending, unknown, network):
            assert sum(str(channel) in report and f"Scan {channel} failed" in report
                       for report in reports) == 1, reports
        assert len(reports) == 5, reports
        for channel in channels:
            card = svc.channel_card(channel)
            assert card["error"] and card["roles_total"] == 1
        # Re-check after a real offer stops: historical errors remain recorded,
        # and regular polling can still detect restored access.
        with db.session() as s, s.begin():
            for offer in s.scalars(select(db.Offer).where(db.Offer.channel_id == reused)):
                offer.is_open = False
        assert not svc._channel_has_current_offer(reused)
        assert svc.request_scan(closed, force=True)
        assert svc.request_scan(reused, force=True)

        class RestoredBot(Bot):
            async def get_chat_administrators(self, channel, **kwargs):
                if channel == reused:
                    return await super().get_chat_administrators(channel, **kwargs)
                assert channel == closed
                return [
                    SimpleNamespace(user=SimpleNamespace(id=101, is_bot=False), status="creator"),
                    SimpleNamespace(user=SimpleNamespace(id=self.id, is_bot=True), status="administrator"),
                ]

        reports.clear()
        root.setLevel(logging.INFO)
        try:
            with patch.object(owner_alerts, "deliver", lambda token, owners, text: reports.append(text)):
                owner_alerts.install("Hub", os.environ["BOT_TOKEN"], [42])
                try:
                    asyncio.run(one_pass(RestoredBot()))
                finally:
                    owner_alerts.shutdown()
        finally:
            root.setLevel(previous_level)
        assert not reports, reports
        restored = svc.channel_card(closed)
        assert not restored["error"] and restored["observation_status"] == "collecting"
        assert restored["roles_total"] == 2
        assert svc.channel_card(reused)["error"]
    print("Archived channel access alerts OK")


if __name__ == "__main__":
    main()
