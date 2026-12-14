"""Real navigation plus readable, bounded HTML for account automation screens."""

# ruff: noqa: E402 -- configure disposable storage before importing the app.
from __future__ import annotations

import asyncio
from itertools import product
from html.parser import HTMLParser
import os
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import check_autoresponder_regressions as fixture
from aiogram import Bot
from aiogram.methods import EditMessageText, SendMessage
from autoresponder_admin import ADMIN_ENGINE
from autoresponder_service import AUTOMATION
from autoresponder_ui import dashboard, dashboard_keyboard, helper_text, keyboard, settings_panel
from autoresponder_request_ui import panel as request_panel
from autoresponder_requests import MODES, REQUEST_STORE

db = fixture.db


class CheckedHTML(HTMLParser):
    def __init__(self):
        super().__init__()
        self.stack = []

    def handle_starttag(self, tag, attrs):
        assert tag in {"b", "i", "a", "code", "blockquote"}, tag
        self.stack.append(tag)

    def handle_endtag(self, tag):
        assert self.stack and self.stack.pop() == tag, tag


def check_panel(text, markup):
    assert len(text.encode("utf-16-le")) // 2 < 4096
    parser = CheckedHTML()
    parser.feed(text)
    assert not parser.stack, parser.stack
    assert markup and markup.inline_keyboard
    for row in markup.inline_keyboard:
        assert 1 <= len(row) <= 3
        for button in row:
            assert len(button.text.encode("utf-16-le")) // 2 <= 64
            assert not button.callback_data or len(button.callback_data.encode()) <= 64


async def checks():
    api = fixture.fixture.API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    AUTOMATION.pacer.wait = fixture.no_wait
    with db.session() as s, s.begin():
        s.add(db.Worker(tg_id=999, display_name="Owner", is_approved=True))
    fixture.bind(api, 51001, 52001, "ui-cosmetics")
    profile = AUTOMATION.repo.snapshot(51001)
    config = REQUEST_STORE.snapshot(999)
    first_visit = {**profile, "active_account_id": None, "is_owner": False}
    text, markup = dashboard(first_visit), dashboard_keyboard(first_visit)
    check_panel(text, markup)
    assert "Первый запуск · 3 шага" in text and "от имени этого аккаунта" in text
    assert markup.inline_keyboard[0][0].callback_data == "ar:connect"
    check_panel(helper_text(), keyboard([[("← Автоответчик", "ar:home")]]))
    assert "Подключить аккаунт" in helper_text() and "Обычный запуск бота без этой ссылки" in helper_text()
    assert "После привязки он остаётся на паузе" in helper_text()
    for use_button in (False, True):
        text, markup = settings_panel({**profile, "use_button": use_button})
        check_panel(text, markup)
        callbacks = {b.callback_data for row in markup.inline_keyboard for b in row}
        assert "ar:format" in callbacks and "ar:edit:delay_seconds" in callbacks
        assert ("ar:edit:button_text" in callbacks) == use_button
    broken = dashboard_keyboard({**profile, "enabled": True, "can_reply": False})
    assert broken.inline_keyboard[0][0].callback_data.startswith("ar:run:0:"), "A broken connection must still be pausable"
    for enabled, condition in product((False, True), MODES):
        text = request_panel(
            {
                **config,
                "enabled": enabled,
                "condition": condition,
                "content": [
                    {
                        "kind": "photo",
                        "kwargs": {"photo": "file", "caption": "<&>" * 1400},
                    }
                ],
                "counts": {
                    "sent": 1000000,
                    "pending": 10,
                    "sending": 2,
                    "cancelled": 5,
                    "unknown": 3,
                    "failed": 1,
                },
            }
        )
        check_panel(text, dashboard_keyboard(profile))
        assert "&lt;" in text and "Выполняются" in text and "Отменено" in text
    for enabled, connected, reply in (
        (True, True, True),
        (False, True, True),
        (False, False, False),
    ):
        data = {
            **profile,
            "enabled": enabled,
            "connection_enabled": connected,
            "can_reply": reply,
            "reply_text": "<&>" * 1300,
            "account_name": "<&>" * 80,
            "button_url": "https://example.test/" + "&" * 2000,
            "unknown": 1000000,
        }
        text, markup = dashboard(data), dashboard_keyboard(data)
        check_panel(text, markup)
        assert "<script>" not in text
        assert "&lt;" in text and "1 000 000" in text
        assert not any(
            (b.callback_data or "").startswith(("ara:", "arc:", "arq:"))
            for row in markup.inline_keyboard
            for b in row
        )
    errors = []

    async def failed(event):
        errors.append(event.exception)
        return True

    fixture.fixture.app.dp.errors.register(failed)
    for actor, routes in (
        (51001, ("ar:home", "ar:account", "ar:help", "ar:guide", "ar:rules", "ar:settings",
                 "ar:format", "ar:setmode:0", "ar:setmode:0", "ar:setmode:1", "ar:home")),
        (
            999,
            (
                "ar:home",
                "ara:home",
                "ara:users:all:0",
                "arc:home",
                "arh:home",
                "arq:home",
                "arq:conditions",
                "arh:list:request:0:0:all",
            ),
        ),
    ):
        for route in routes:
            await fixture.feed(bot, actor, route)
            panels = [
                m
                for m in api.calls
                if isinstance(m, (SendMessage, EditMessageText)) and m.reply_markup
            ]
            check_panel(panels[-1].text, panels[-1].reply_markup)
            if route.startswith("ar:setmode:"):
                assert AUTOMATION.repo.snapshot(actor)["use_button"] == (route.endswith(":1")), (
                    "Repeated presses must select the requested format, not toggle it")
    assert not errors, errors
    assert any(
        "Центр управления" in str(getattr(m, "reply_markup", "")) for m in api.calls
    )
    await ADMIN_ENGINE.close()
    await bot.session.close()
    print(
        "AUTORESPONDER_UI_COSMETICS_OK: bounded HTML, safe names, owner controls and real navigation",
        flush=True,
    )


if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

    async def run():
        try:
            await checks()
        finally:
            await db.async_engine.dispose()

    try:
        db.ensure_schema()
        asyncio.run(run())
    finally:
        db.engine.dispose()
        fixture.fixture.scratch.cleanup()
