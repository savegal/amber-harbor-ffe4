"""Check the one-button reply keyboard and the /start command menu."""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
os.environ["DATABASE_URL"] = "sqlite:///:memory:"
os.environ["APP_ENV"] = "development"
os.environ.setdefault("BOT_TOKEN", "123456:TESTTOKEN")

import app  # noqa: E402
from keyboards import kb_bottom_main_menu  # noqa: E402
from texts import BTN_HUB_OFFERS  # noqa: E402


def main() -> int:
    keyboard = kb_bottom_main_menu()
    assert [[button.text for button in row] for row in keyboard.keyboard] == [["🏠 Меню", BTN_HUB_OFFERS]]
    assert keyboard.is_persistent is True
    assert keyboard.input_field_placeholder == "Выбери раздел или отправь сообщение"

    class FakeBot:
        def __init__(self):
            self.command_calls = []
            self.menu_buttons = []

        async def set_my_commands(self, commands, *, scope):
            self.command_calls.append((commands, scope.type))

        async def set_chat_menu_button(self, *, menu_button):
            self.menu_buttons.append(menu_button.type)

    fake_bot = FakeBot()
    asyncio.run(app._configure_main_bot_commands(fake_bot))
    assert {scope for _, scope in fake_bot.command_calls} == {
        "default", "all_private_chats",
    }
    assert all(
        [command.command for command in commands]
        == ["start", "menu", "offers", "cancel", "help"]
        for commands, _ in fake_bot.command_calls
    )
    assert fake_bot.menu_buttons == ["commands"]

    class FakeMessage:
        def __init__(self):
            self.from_user = SimpleNamespace(id=123, username="worker", full_name="Worker")
            self.answers = []

        async def answer(self, text, **kwargs):
            self.answers.append((text, kwargs))
            return SimpleNamespace()

    worker = SimpleNamespace(id=1, tg_id=123, is_approved=True, is_blocked=False)
    message = FakeMessage()
    with patch.object(app, "_main_menu_view", return_value=("Меню", "inline-menu")), \
            patch.object(app, "_main_menu_photo_file_id", return_value=None):
        asyncio.run(app._answer_main_menu(message, worker, install_bottom_keyboard=True))
    assert len(message.answers) == 2
    assert message.answers[0][0] == "⌂ Кнопка «Главное меню» доступна под полем ввода."
    assert message.answers[0][1]["reply_markup"].keyboard[0][0].text == "🏠 Меню"
    assert message.answers[1][0] == "Меню"
    assert message.answers[1][1]["reply_markup"] == "inline-menu"

    async def check_route(handler, *, new_message):
        state = object()
        target = FakeMessage()
        with patch.object(app, "get_or_create_worker", return_value=worker), \
                patch.object(app, "_open_hub_main_menu", new_callable=AsyncMock) as show_menu:
            await handler(target, state)
        show_menu.assert_awaited_once_with(target, worker, state, new_message=new_message)

    asyncio.run(check_route(app.cmd_menu, new_message=False))
    asyncio.run(check_route(app.bottom_main_menu, new_message=True))
    print("Main menu access: OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
