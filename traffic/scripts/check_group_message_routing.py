"""Group messages reach only /top; private /start stays available."""
from __future__ import annotations

import asyncio
import os
import sys
import tempfile
from pathlib import Path
from unittest.mock import AsyncMock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
scratch = tempfile.TemporaryDirectory(prefix="statbot_group_messages_")
os.environ["DATABASE_URL"] = "sqlite:///" + (Path(scratch.name) / "check.db").as_posix()
os.environ["APP_ENV"] = "development"
os.environ["BOT_TOKEN"] = "123456:TESTTOKEN"
os.environ["ADMIN_IDS"] = "123"

from aiogram.types import Update  # noqa: E402
import app  # noqa: E402
import db  # noqa: E402
import group_top  # noqa: E402


def message_update(update_id: int, chat_id: int, chat_type: str, text: str) -> Update:
    return Update.model_validate({
        "update_id": update_id,
        "message": {
            "message_id": update_id,
            "date": 1,
            "chat": {"id": chat_id, "type": chat_type},
            "from": {"id": 456, "is_bot": False, "first_name": "Тест"},
            "text": text,
        },
    })


async def checks() -> None:
    db.ensure_schema()
    start_handler = next(handler for handler in app.dp.message.handlers
                         if handler.callback.__name__ == "on_start")
    top_handler = group_top.router.message.handlers[0]
    start = AsyncMock()
    top = AsyncMock()
    create_worker = AsyncMock(side_effect=AssertionError("Group message created a worker"))

    with (patch.object(start_handler, "callback", start),
          patch.object(top_handler, "callback", top),
          patch.object(app, "async_get_or_create_worker", create_worker)):
        for number, text in enumerate(("/start", "старт", "/menu", "/help", "hello"), start=1):
            await app.dp.feed_update(app.bot, message_update(number, -100123, "supergroup", text))
        await app.dp.feed_update(app.bot, message_update(6, -123, "group", "/start"))
        await app.dp.feed_update(app.bot, Update.model_validate({
            "update_id": 7,
            "callback_query": {
                "id": "group-button",
                "from": {"id": 456, "is_bot": False, "first_name": "Тест"},
                "chat_instance": "group-instance",
                "data": "menu",
                "message": {
                    "message_id": 7,
                    "date": 1,
                    "chat": {"id": -100123, "type": "supergroup"},
                },
            },
        }))
        start.assert_not_awaited()
        top.assert_not_awaited()
        create_worker.assert_not_awaited()

        await app.dp.feed_update(app.bot, message_update(10, -100123, "supergroup", "/top"))
        top.assert_awaited_once()
        await app.dp.feed_update(app.bot, message_update(12, -123, "group", "/top"))
        assert top.await_count == 2
        create_worker.assert_not_awaited()

        await app.dp.feed_update(app.bot, message_update(11, 456, "private", "/start"))
        start.assert_awaited_once()


try:
    asyncio.run(checks())
    print("OK: group replies only to /top; private /start routes normally")
finally:
    db.engine.dispose()
    asyncio.run(db.async_engine.dispose())
    scratch.cleanup()
