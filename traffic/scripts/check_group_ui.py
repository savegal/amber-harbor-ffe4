"""Disposable checks for connecting a team group from the owner panel."""
from __future__ import annotations

import asyncio
import os
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
scratch = tempfile.TemporaryDirectory(prefix="statbot_group_ui_")
os.environ["DATABASE_URL"] = "sqlite:///" + (Path(scratch.name) / "check.db").as_posix()
os.environ["APP_ENV"] = "development"
os.environ.setdefault("BOT_TOKEN", "123456:TESTTOKEN")
os.environ["ADMIN_IDS"] = "123"

import db  # noqa: E402
import group_guard  # noqa: E402
import group_ui  # noqa: E402


class FakeState:
    def __init__(self):
        self.data = {"team_group_request_id": 9}
        self.cleared = False

    async def get_data(self):
        return self.data

    async def clear(self):
        self.cleared = True
        self.data = {}

    async def update_data(self, **kwargs):
        self.data.update(kwargs)


class FakeMessage:
    def __init__(self, bot, *, text=None, shared=None):
        self.bot = bot
        self.from_user = SimpleNamespace(id=123)
        self.chat = SimpleNamespace(type="private")
        self.text = text
        self.chat_shared = shared
        self.sent = []

    async def answer(self, text, **kwargs):
        self.sent.append((text, kwargs))

    async def edit_text(self, text, **kwargs):
        self.sent.append((text, kwargs))


class FakeBot:
    def __init__(self):
        self.banned = []
        self.member_statuses = {}

    async def get_chat(self, chat_id):
        return SimpleNamespace(id=chat_id, type="supergroup", title="Моя команда")

    async def get_me(self):
        return SimpleNamespace(id=777)

    async def get_chat_member(self, chat_id, user_id):
        return SimpleNamespace(status=self.member_statuses.get(user_id, "administrator"),
                               can_restrict_members=True,
                               can_invite_users=True)

    async def ban_chat_member(self, chat_id, user_id, **kwargs):
        self.banned.append((chat_id, user_id))


async def checks():
    db.ensure_schema()
    assert "Группа пока не подключена" in group_ui._screen(None)
    assert "вступление только по заявке" in group_ui._screen(None)
    assert any(button.callback_data == "tg:choose" for row in
               group_ui._menu_markup(False).inline_keyboard for button in row)
    assert group_ui._request_markup(9).keyboard[0][0].request_chat.request_id == 9

    bot = FakeBot()
    # Both the new symbol button and messages sent by an old reply keyboard
    # must cancel the group picker instead of being parsed as a numeric ID.
    for cancel_text in ("× Отменить", "Отмена", "/cancel"):
        cancel_state = FakeState()
        cancellation = FakeMessage(bot, text=cancel_text)
        await group_ui.choose_group(cancellation, cancel_state)
        assert cancel_state.cleared and not cancel_state.data
        assert "Выбор группы отменён" in cancellation.sent[0][0]
        assert cancellation.sent[0][1]["reply_markup"].keyboard[0][0].text == "⌂ Главное меню"
    state = FakeState()
    wrong = FakeMessage(bot, shared=SimpleNamespace(request_id=8, chat_id=-100123))
    await group_ui.choose_group(wrong, state)
    assert group_guard.get_config() is None and not state.cleared

    chosen = FakeMessage(bot, shared=SimpleNamespace(request_id=9, chat_id=-100123))
    await group_ui.choose_group(chosen, state)
    assert state.cleared
    config = group_guard.get_config()
    assert config and config["chat_id"] == -100123 and config["enabled"]
    assert "Моя команда" in chosen.sent[-1][0]
    assert any(button.callback_data == "tg:disable:confirm" for row in
               group_ui._menu_markup(True).inline_keyboard for button in row)
    now = datetime.now(timezone.utc)
    with db.session() as s, s.begin():
        for index in range(10):
            s.add(db.Worker(tg_id=8000 + index, display_name=f"Траффер {index}",
                            is_approved=True, is_blocked=False,
                            created_at=now - timedelta(days=40),
                            approved_at=now - timedelta(days=35)))
        s.add(db.Worker(tg_id=123, display_name="Владелец",
                        is_approved=True, is_blocked=False,
                        created_at=now - timedelta(days=40)))
        s.add(db.TeamGroupGuardEvent(event_key="member:ui-test", group_id=-100123,
            user_tg_id=456, matched_by="id", matched_value="456",
            source_kind="member", status="removed", created_at=now))
        s.add(db.TeamGroupLeave(group_id=-100123, user_tg_id=789,
            left_at=now, reason="too_difficult", notification_status="sent"))
        s.add(db.TeamGroupLeave(group_id=-100123, user_tg_id=790,
            left_at=now, notification_status="unavailable"))
    await group_ui.show(chosen)
    assert "Совпадений с чёрным списком: <b>1</b>" in chosen.sent[-1][0]
    assert "Сложно — 1" in chosen.sent[-1][0]
    assert "Не удалось спросить причину: <b>1</b>" in chosen.sent[-1][0]
    bot.member_statuses[8000] = "left"
    roster_first, roster_markup = await group_ui._roster_page(bot, config, 0)
    assert "Всего: <b>10</b>" in roster_first and "Страница 1/2" in roster_first
    assert any(button.text == "»" for row in roster_markup.inline_keyboard for button in row)
    roster_last, roster_last_markup = await group_ui._roster_page(bot, config, 99)
    assert "Страница 2/2" in roster_last and "Группа: не состоит" in roster_last
    assert "Владелец" not in roster_first + roster_last
    assert any(button.callback_data.startswith("adm_w:") for row in roster_last_markup.inline_keyboard
               for button in row if button.callback_data)

    assert group_guard.disable_group(123)
    assert "контроль выключен" in group_ui._screen(group_guard.get_config())
    assert any(button.callback_data == "tg:enable" for row in
               group_ui._menu_markup(True, False).inline_keyboard for button in row)
    callback = SimpleNamespace(
        data="tg:enable", from_user=SimpleNamespace(id=123), message=chosen, bot=bot,
        answer=AsyncMock(),
    )
    await group_ui.callback(callback, state)
    assert group_guard.get_config()["enabled"]
    assert "Контроль группы включён" in callback.answer.await_args.args[0]
    callback.data = "tg:roster:0"
    await group_ui.callback(callback, state)
    assert "Состав команды" in chosen.sent[-1][0]
    await group_ui.show(chosen)
    assert "Статус: включено" in chosen.sent[-1][0]
    first_page, first_markup = group_ui._history_page(-100123, "incidents", 0)
    assert "Случаи блокировки" in first_page and "Страница" not in first_page
    assert not any(button.text == "»" for row in first_markup.inline_keyboard for button in row)
    with db.session() as s, s.begin():
        for index in range(9):
            s.add(db.TeamGroupGuardEvent(event_key=f"member:page-{index}", group_id=-100123,
                user_tg_id=900 + index, matched_by="id", matched_value=str(900 + index),
                source_kind="member", status="removed", created_at=now))
        s.add(db.TeamGroupMemberOverride(group_id=-100123, user_tg_id=456,
                                         allowed_at=now, allowed_by=123))
        s.add(db.TeamGroupGuardEvent(event_key="member:failed-ui", group_id=-100123,
            user_tg_id=999, matched_by="id", matched_value="999",
            source_kind="member", status="failed", created_at=now))
    page_text, page_markup = group_ui._history_page(-100123, "incidents", 0)
    assert "Страница 1/2" in page_text
    assert any(button.text == "»" for row in page_markup.inline_keyboard for button in row)
    last_text, last_markup = group_ui._history_page(-100123, "incidents", 999)
    assert "Страница 2/2" in last_text
    assert any(button.text == "«" for row in last_markup.inline_keyboard for button in row)
    assert "Сложно" in group_ui._history_page(-100123, "departures", 0)[0]
    assert "личное сообщение недоступно" in group_ui._history_page(-100123, "departures", 0)[0]

    callback.data = "tg:list:incidents:0"
    await group_ui.callback(callback, state)
    assert "Случаи блокировки" in chosen.sent[-1][0]
    callback.data = "tg:exception:-100123:456:0"
    await group_ui.callback(callback, state)
    assert "Исключение для группы" in chosen.sent[-1][0]
    callback.data = "tg:revoke:-100123:456:0"
    await group_ui.callback(callback, state)
    assert "Отменить разрешение" in chosen.sent[-1][0]
    callback.data = "tg:revoke_apply:-100123:456:0"
    await group_ui.callback(callback, state)
    assert bot.banned == [(-100123, 456)]
    with db.session() as s:
        assert s.get(db.TeamGroupMemberOverride, (-100123, 456)) is None

    with db.session() as s:
        failed_id = int(s.query(db.TeamGroupGuardEvent.id)
            .filter_by(event_key="member:failed-ui").scalar())
    guard_callback = SimpleNamespace(
        data=f"team_guard:retry:{failed_id}:1", from_user=SimpleNamespace(id=123),
        bot=bot, message=chosen, answer=AsyncMock(),
    )
    await group_guard.guard_action(guard_callback)
    assert "заблокирован" in chosen.sent[-1][0]
    assert any(button.callback_data == "tg:list:incidents:1"
               for row in chosen.sent[-1][1]["reply_markup"].inline_keyboard for button in row)

    state.data = {"team_group_request_id": 9}
    replacement = FakeMessage(bot, shared=SimpleNamespace(request_id=9, chat_id=-100456))
    await group_ui.choose_group(replacement, state)
    assert group_guard.get_config()["chat_id"] == -100123, "Rebind needs explicit confirmation"
    assert "Заменить группу" in replacement.sent[-1][0]
    callback.data = "tg:replace_apply:-100999"
    await group_ui.callback(callback, state)
    assert group_guard.get_config()["chat_id"] == -100123, "Stale confirmation changed the group"
    callback.data = "tg:replace_apply:-100456"
    await group_ui.callback(callback, state)
    assert group_guard.get_config()["chat_id"] == -100456
    assert group_guard.is_known_team_group(-100123), "Old group remains outside offer statistics"
    with db.session() as s, s.begin():
        s.add(db.TeamGroupMemberOverride(group_id=-100456, user_tg_id=456,
                                         allowed_at=now, allowed_by=123))
    previous_bans = len(bot.banned)
    callback.data = "tg:revoke_apply:-100123:456:0"
    await group_ui.callback(callback, state)
    with db.session() as s:
        assert s.get(db.TeamGroupMemberOverride, (-100456, 456)) is not None
    assert len(bot.banned) == previous_bans, "Old group's button affected the new group"

    async def no_restrict(chat_id, user_id):
        return SimpleNamespace(status="administrator", can_restrict_members=False,
                               can_invite_users=True)
    bot.get_chat_member = no_restrict
    await group_ui.show(chosen)
    assert "недостаточно прав" in chosen.sent[-1][0]


try:
    asyncio.run(checks())
    print("OK: team group owner setup UI")
finally:
    db.engine.dispose()
    asyncio.run(db.async_engine.dispose())
    scratch.cleanup()
