"""Worker ID search on temporary SQLite or WORKER_SEARCH_TEST_DATABASE_URL."""
from __future__ import annotations

import asyncio
import os
from pathlib import Path
import re
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from aiogram.exceptions import TelegramBadRequest
from aiogram.methods import EditMessageText

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
ADMIN_TG_ID, INT32_MAX, INT64_MAX = 9_999_001, (1 << 31) - 1, (1 << 63) - 1


class Message:
    def __init__(self, value, user_id=ADMIN_TG_ID):
        self.text = value
        self.from_user = SimpleNamespace(id=user_id, username="search_owner", full_name="Search owner")
        self.chat = SimpleNamespace(id=user_id, type="private")
        self.answers, self.edits = [], []
        self.bot = self

    async def answer(self, text, **kwargs):
        self.answers.append(str(text))
        return self

    async def edit_message_text(self, **kwargs):
        self.edits.append(kwargs)
        return self


class Callback:
    def __init__(self, data):
        self.data, self.message, self.answers = data, Message(None), []
        self.from_user = self.message.from_user

    async def answer(self, text=None, **kwargs):
        self.answers.append(str(text or ""))


async def checks(app, db):
    from aiogram.fsm.context import FSMContext
    from aiogram.fsm.storage.base import StorageKey
    from aiogram.fsm.storage.memory import MemoryStorage
    from sqlalchemy import event, func, select
    from sqlalchemy.exc import DataError

    storage = MemoryStorage()
    state = FSMContext(storage, StorageKey(bot_id=123456789, chat_id=ADMIN_TG_ID, user_id=ADMIN_TG_ID))
    with db.session() as s, s.begin():
        s.add_all([
            db.Worker(id=11, tg_id=ADMIN_TG_ID, username="search_owner", display_name="Search owner", is_approved=True),
            db.Worker(id=101, tg_id=5_829_183_921, username="large_traffer", display_name="Large Telegram ID", is_approved=True),
            db.Worker(id=102, tg_id=101, username="collision", display_name="Telegram ID wins", is_approved=True),
            db.Worker(id=103, tg_id=912_407_669, username="small_traffer", display_name="Small Telegram ID", is_approved=True),
            db.Worker(id=INT32_MAX, tg_id=INT64_MAX, username="boundaries", display_name="Integer boundaries", is_approved=True),
        ])
    sql, routes = [], []

    def capture(_conn, _cursor, statement, parameters, _context, _many):
        sql.append((statement, parameters))

    async def card(callback, *, send_card):
        routes.append(callback.data)
        await send_card("Found worker", None)

    async def search(value, found=None, *, query_count=None, internal=False, panel=True):
        await state.set_state(app.AdminWorkerSearchFlow.waiting_id)
        context = {"worker_find_page": 7}
        if panel:
            context.update(worker_find_panel_chat_id=ADMIN_TG_ID, worker_find_panel_message_id=123)
        await state.set_data(context)
        message, before = Message(value), len(routes)
        sql.clear()
        await app.adm_worker_find_input(message, state)
        queries = [q for q, _ in sql if re.search(r"\bFROM workers\b", q)]
        if query_count is not None:
            assert len(queries) == query_count, (value, queries)
            assert any(re.search(r"WHERE\s+workers\.id\s*=", q) for q in queries) == internal, (value, queries)
        if found is None:
            assert len(routes) == before and len(message.answers) == 1, (value, message.answers)
            assert "не найден" in message.answers[0] or "Введи числовой ID" in message.answers[0], message.answers
            assert await state.get_state() == app.AdminWorkerSearchFlow.waiting_id.state
            assert (await state.get_data())["worker_find_page"] == 7
        else:
            assert routes[-1] == app._worker_card_callback(found, 7), (value, routes)
            assert await state.get_state() is None and await state.get_data() == {}
            if panel:
                assert message.edits[-1]["message_id"] == 123 and message.edits[-1]["chat_id"] == ADMIN_TG_ID
            else:
                assert message.answers == ["Found worker"]

    event.listen(db.engine, "before_cursor_execute", capture)
    try:
        with patch.object(app, "adm_worker_card", card):
            for value in ("7855546881", str(INT32_MAX + 1), str(INT64_MAX - 1)):
                await search(value, query_count=1)
            await search("100000", query_count=2, internal=True)
            for value in ("0", "-12345", str(INT64_MAX + 1), "9" * 100, "9" * 5000, "abc", "", None):
                await search(value, query_count=0)
            await search("5829183921", 101, query_count=1)
            await search(" 0005829183921 ", 101, query_count=1)
            await search("912407669", 103, query_count=1)
            await search("103", 103, query_count=2, internal=True)
            await search("101", 102, query_count=1)  # Telegram ID wins a collision.
            await search(str(INT32_MAX), INT32_MAX, query_count=2, internal=True)
            await search(str(INT64_MAX), INT32_MAX, query_count=1, panel=False)
            print("PASS SQL bounds, no unsafe primary-key query, Telegram priority, pagination and FSM", flush=True)

            error = DataError("SELECT workers", {}, ValueError("unexpected database data error"))
            message = Message("7855546881")
            with patch.object(app, "session", side_effect=error):
                try:
                    await app.adm_worker_find_input(message, state)
                except DataError as actual:
                    assert actual is error
                else:
                    raise AssertionError("Unrelated DataError was hidden as worker-not-found")
            assert not message.answers

        # Also open a real card, rather than checking only that FSM cleared.
        await state.set_state(app.AdminWorkerSearchFlow.waiting_id)
        await state.set_data({"worker_find_page": 7})
        real_message = Message("5829183921")
        await app.adm_worker_find_input(real_message, state)
        assert await state.get_state() is None
        assert any("Large Telegram ID" in text for text in real_message.answers), real_message.answers

        for gone in (False, True):
            await state.set_state(app.AdminWorkerSearchFlow.waiting_id)
            await state.set_data(dict(worker_find_page=7, worker_find_panel_chat_id=ADMIN_TG_ID,
                                      worker_find_panel_message_id=123))
            existing_panel = Message("5829183921")
            if gone:
                async def edit_missing_panel(**_kwargs):
                    method = EditMessageText(text="Card", chat_id=ADMIN_TG_ID, message_id=123)
                    raise TelegramBadRequest(method, "message to edit not found")

                existing_panel.edit_message_text = edit_missing_panel
            await app.adm_worker_find_input(existing_panel, state)
            assert await state.get_state() is None
            if gone:
                assert any("Large Telegram ID" in text for text in existing_panel.answers)
            else:
                assert not existing_panel.answers
                edit = existing_panel.edits[-1]
                assert edit["chat_id"] == ADMIN_TG_ID and edit["message_id"] == 123
                assert "Large Telegram ID" in edit["text"]

        for prefix, handler, needs_state in (
            ("adm_w", app.adm_worker_card, False),
            ("adm_worker_profile", app.adm_worker_profile, False),
            ("adm_worker_deduct", app.adm_worker_deduct, True),
            ("adm_block", app.adm_block, False),
            ("adm_block_confirm", app.adm_block_confirm, False),
            ("adm_unblock", app.adm_unblock, False),
            ("adm_unblock_confirm", app.adm_unblock_confirm, False),
        ):
            sql.clear()
            callback = Callback(f"{prefix}:{INT32_MAX + 1}:pg:7")
            if needs_state:
                await handler(callback, state)
            else:
                await handler(callback)
            assert any("не найден" in text for text in callback.answers), (prefix, callback.answers)
            assert not any(re.search(r"WHERE\s+workers\.id\s*=", q) for q, _ in sql), (prefix, sql)
        for value in ("0", str(INT64_MAX + 1)):
            callback = Callback(f"adm_worker_profile_by_tg:{value}")
            sql.clear()
            await app.adm_worker_profile_by_tg(callback)
            assert any("не найден" in text for text in callback.answers) and not sql
        assert app._parse_worker_section_callback("adm_worker_offers:101:page:3:pg:7", "adm_worker_offers") == (101, 3, 7)
        assert app._parse_worker_section_callback("adm_worker_offers:page:101:3:pg:7", "adm_worker_offers") == (101, 3, 7)
        for value in (f"adm_worker_offers:{INT32_MAX + 1}:page:0", f"adm_worker_offers:page:{INT32_MAX + 1}:0"):
            assert app._parse_worker_section_callback(value, "adm_worker_offers")[0] is None
        await state.set_state(app.AdminWorkerSearchFlow.waiting_id)
        denied = Message("5829183921", user_id=800001)
        await app.adm_worker_find_input(denied, state)
        assert denied.answers == ["× Нет доступа"] and await state.get_state() is None
        with db.session() as s:
            assert s.scalar(select(func.count()).select_from(db.Worker)) == 5
        print(f"WORKER_SEARCH_ID_RANGE_OK: {db.engine.dialect.name}; real card, callbacks, access; no Telegram calls")
    finally:
        event.remove(db.engine, "before_cursor_execute", capture)
        await storage.close()


def main():
    with TemporaryDirectory(prefix="worker-search-range-", ignore_cleanup_errors=True) as tmp:
        os.environ.update(
            DATABASE_URL=(os.environ.get("WORKER_SEARCH_TEST_DATABASE_URL") or
                          "sqlite:///" + (Path(tmp) / "check.db").as_posix()),
            APP_ENV="development", BOT_TOKEN="123456789:" + "A" * 35,
            BOT_USERNAME="search_test_bot", TELEGRAM_BOT_TOKEN="",
            NOTIFIER_BOT_TOKEN="", LEAD_NOTIFIER_BOT_TOKEN="", ADMIN_IDS=str(ADMIN_TG_ID),
        )
        from aiogram.client.session.aiohttp import AiohttpSession

        async def no_network(*_args, **_kwargs):
            raise AssertionError("UNEXPECTED_LIVE_TELEGRAM_REQUEST")

        AiohttpSession.make_request = no_network
        import db
        db.ensure_schema()
        import app
        try:
            asyncio.run(checks(app, db))
        finally:
            db.engine.dispose()
            asyncio.run(db.async_engine.dispose())


if __name__ == "__main__":
    main()
