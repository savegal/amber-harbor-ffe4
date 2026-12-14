"""Offline acceptance checks for team-group protection."""
from __future__ import annotations

import asyncio
import logging
import os
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
scratch = tempfile.TemporaryDirectory(prefix="statbot_group_guard_")
os.environ["DATABASE_URL"] = "sqlite:///" + (Path(scratch.name) / "check.db").as_posix()
os.environ["APP_ENV"] = "development"
os.environ["ADMIN_IDS"] = "1234"
os.environ.setdefault("BOT_TOKEN", "123456:TESTTOKEN")

import db  # noqa: E402
import group_guard as guard  # noqa: E402


def user(user_id: int, name: str = "Worker"):
    return SimpleNamespace(id=user_id, username=name, full_name="Тестовый участник")


class FakeBot:
    def __init__(self):
        self.banned = []
        self.ban_options = {}
        self.request_pending_at_ban = {}
        self.unbanned = []
        self.declined = []
        self.messages = []
        self.fail_ban_ids = set()
        self.fail_send_admin_ids = set()
        self.fail_unban_on_attempt = set()
        self.unban_attempts = {}

    async def get_chat(self, chat_id):
        return SimpleNamespace(id=chat_id, type="supergroup", title="Команда")

    async def get_me(self):
        return SimpleNamespace(id=444)

    async def get_chat_member(self, chat_id, user_id):
        return SimpleNamespace(status="administrator", can_restrict_members=True,
                               can_invite_users=True)

    async def ban_chat_member(self, chat_id, user_id, **kwargs):
        if user_id in self.fail_ban_ids:
            raise RuntimeError("mock Telegram permission failure")
        self.ban_options[user_id] = kwargs
        self.request_pending_at_ban[user_id] = guard.membership_state_sync(user_id)[
            "observed_request_pending"
        ]
        self.banned.append((chat_id, user_id))

    async def unban_chat_member(self, chat_id, user_id, **kwargs):
        attempt = self.unban_attempts.get(user_id, 0) + 1
        self.unban_attempts[user_id] = attempt
        if (user_id, attempt) in self.fail_unban_on_attempt:
            raise RuntimeError("mock Telegram unban failure")
        self.unbanned.append((chat_id, user_id))

    async def decline_chat_join_request(self, chat_id, user_id):
        self.declined.append((chat_id, user_id))

    async def send_message(self, chat_id, text, **kwargs):
        if chat_id in self.fail_send_admin_ids:
            raise RuntimeError("mock Telegram delivery failure")
        self.messages.append((chat_id, text, kwargs))


async def main():
    db.ensure_schema()
    bot = FakeBot()
    config = await guard.set_group(bot, -100500, 1234)
    assert config["chat_id"] == -100500 and config["enabled"]
    try:
        await guard.set_group(bot, -100600, 9999)
    except PermissionError:
        pass
    else:
        raise AssertionError("Unauthorized group configuration")

    with db.session() as s, s.begin():
        s.add(db.GreetingBlacklistId(user_tg_id=888, username="badid"))
        s.add(db.GreetingBlacklistUsername(username="badname"))

    request = SimpleNamespace(chat=SimpleNamespace(id=-100500, title="Команда"),
                              from_user=user(888, "badid"))
    assert await guard.handle_join_request(bot, request, 1)
    await guard.drain_alerts()
    assert bot.banned == [(-100500, 888)] and bot.declined == [(-100500, 888)]
    assert bot.ban_options[888]["revoke_messages"] is True
    assert len(bot.messages) == 1 and bot.messages[0][0] == 1234
    assert "<code>888</code>" in bot.messages[0][1]
    with db.session() as s:
        assert s.query(db.AdminNotification).filter_by(tg_id=1234).one().status == "sent"
    assert await guard.handle_join_request(bot, request, 1)
    assert len(bot.messages) == 1, "Replay must not alert or ban twice"

    benign = SimpleNamespace(chat=SimpleNamespace(id=-100500, title="Команда"),
                             from_user=user(777, "good"))
    assert await guard.handle_join_request(bot, benign, 2)
    assert guard.membership_state_sync(777)["observed_request_pending"]

    def member_event(member_user, before="left", after="member"):
        return SimpleNamespace(
            chat=SimpleNamespace(id=-100500, title="Команда"),
            from_user=user(9999, "admin_actor"),
            old_chat_member=SimpleNamespace(status=before, user=member_user),
            new_chat_member=SimpleNamespace(status=after, user=member_user),
        )

    assert await guard.handle_member_join(bot, member_event(user(777, "good")), 3)
    assert not guard.membership_state_sync(777)["observed_request_pending"]
    assert bot.banned == [(-100500, 888)]

    guard._set_request_state(-100500, 889, "pending")
    assert await guard.handle_member_join(bot, member_event(user(889, "BaDnAmE")), 4)
    await guard.drain_alerts()
    assert bot.banned[-1] == (-100500, 889), "Username match must be case insensitive"
    assert bot.ban_options[889]["revoke_messages"] is True
    assert bot.request_pending_at_ban[889], "Ban must precede the request-state write"
    assert "Тестовый участник" in bot.messages[-1][1]
    assert "@BaDnAmE" in bot.messages[-1][1]
    with db.session() as s:
        assert s.get(db.GreetingBlacklistId, 889).source == "username_match"
    bot.fail_ban_ids.add(890)
    previous_log_level = logging.root.manager.disable
    logging.disable(logging.CRITICAL)
    try:
        assert await guard.handle_member_join(bot, member_event(user(890, "badname")), 44)
        await guard.drain_alerts()
    finally:
        logging.disable(previous_log_level)
    with db.session() as s:
        failed = s.query(db.TeamGroupGuardEvent).filter_by(user_tg_id=890).one()
        assert failed.status == "failed"
    assert "Не удалось заблокировать" in bot.messages[-1][1]
    buttons = bot.messages[-1][2]["reply_markup"].inline_keyboard
    assert any(button.callback_data and "retry" in button.callback_data
               for row in buttons for button in row)
    with db.session() as s:
        failed_id = int(s.query(db.TeamGroupGuardEvent.id).filter_by(user_tg_id=890).scalar())
    bot.fail_ban_ids.remove(890)
    retry_callback = SimpleNamespace(
        data=f"team_guard:retry:{failed_id}", from_user=SimpleNamespace(id=1234),
        bot=bot, answer=AsyncMock(),
        message=SimpleNamespace(edit_reply_markup=AsyncMock()),
    )
    await guard.guard_action(retry_callback)
    assert bot.ban_options[890]["revoke_messages"] is True
    callback = SimpleNamespace(
        data=f"team_guard:allow:{failed_id}", from_user=SimpleNamespace(id=1234),
        bot=bot, answer=AsyncMock(),
        message=SimpleNamespace(edit_reply_markup=AsyncMock()),
    )
    await guard.guard_action(callback)
    with db.session() as s:
        assert s.get(db.TeamGroupMemberOverride, (-100500, 890)) is None, \
            "First click must request confirmation, not unban"
    assert callback.message.edit_reply_markup.await_count == 1
    callback.data = f"team_guard:allow_confirm:{failed_id}"
    bot.fail_unban_on_attempt.add((890, 1))
    previous_log_level = logging.root.manager.disable
    logging.disable(logging.CRITICAL)
    try:
        await guard.guard_action(callback)
    finally:
        logging.disable(previous_log_level)
    with db.session() as s:
        assert s.get(db.TeamGroupMemberOverride, (-100500, 890)) is None, \
            "A failed Telegram unban must not create a blacklist exception"
        assert s.get(db.TeamGroupGuardEvent, failed_id).status == "removed"
    await guard.guard_action(callback)
    with db.session() as s:
        assert s.get(db.TeamGroupGuardEvent, failed_id).status == "allowed"
        assert s.get(db.TeamGroupMemberOverride, (-100500, 890)) is not None
    before_retry = len(bot.banned)
    callback.data = f"team_guard:retry:{failed_id}"
    await guard.guard_action(callback)
    assert len(bot.banned) == before_retry, "Stale retry must not ban an allowed person"
    with db.session() as s:
        event_id = int(s.query(db.TeamGroupGuardEvent.id).filter_by(user_tg_id=889).scalar())
    assert await guard.allow_member(bot, event_id, 1234)
    assert bot.unbanned[-1] == (-100500, 889)

    assert await guard.handle_member_join(bot, member_event(user(892, "badname")), 45)
    await guard.drain_alerts()
    with db.session() as s:
        second_failure_id = int(s.query(db.TeamGroupGuardEvent.id).filter_by(user_tg_id=892).scalar())
    bot.fail_unban_on_attempt.add((892, 2))
    try:
        await guard.allow_member(bot, second_failure_id, 1234)
    except RuntimeError:
        pass
    else:
        raise AssertionError("The second Telegram unban failure was not reported")
    with db.session() as s:
        assert s.get(db.TeamGroupMemberOverride, (-100500, 892)) is None, \
            "A failed final unban must remove the just-created exception"
    assert await guard.handle_member_join(bot, member_event(user(889, "BaDnAmE")), 5)
    assert bot.banned.count((-100500, 889)) == 1, "Allowed member must stay in the group"
    with db.session() as s:
        assert s.get(db.GreetingBlacklistUsername, "badname") is not None, \
            "Group exception must not remove the shared greeting blacklist"

    rights_change = SimpleNamespace(
        chat=SimpleNamespace(id=-100500, title="Команда"),
        old_chat_member=SimpleNamespace(status="administrator", can_restrict_members=True,
                                        can_invite_users=True),
        new_chat_member=SimpleNamespace(status="administrator", can_restrict_members=False,
                                        can_invite_users=True),
    )
    previous_messages = len(bot.messages)
    await guard.warn_if_permissions_lost(bot, rights_change)
    assert len(bot.messages) == previous_messages + 1
    assert "потерял права" in bot.messages[-1][1]
    rights_change.old_chat_member.can_restrict_members = False
    await guard.warn_if_permissions_lost(bot, rights_change)
    assert len(bot.messages) == previous_messages + 1, "Already broken rights should not alert again"
    bans_before_disable = len(bot.banned)
    assert guard.disable_group(1234)
    assert guard.is_known_team_group(-100500) and not guard.is_team_group(-100500)
    assert await guard.handle_join_request(bot, request, 6)
    assert len(bot.banned) == bans_before_disable
    assert await guard.handle_member_join(bot, member_event(user(888, "badid")), 7)
    assert len(bot.banned) == bans_before_disable
    with db.session() as s:
        old_alert_id = int(s.query(db.TeamGroupGuardEvent.id).filter_by(user_tg_id=888).scalar())
    assert await guard.allow_member(bot, old_alert_id, 1234), \
        "An existing notification must still unban after guard is disabled"

    assert (await guard.set_group(bot, -100600, 1234))["chat_id"] == -100600
    assert guard.is_known_team_group(-100500) and guard.is_known_team_group(-100600)
    ban_count = len(bot.banned)
    assert await guard.handle_join_request(bot, request, 8), \
        "A past team group's request must not enter offer accounting"
    assert await guard.handle_member_join(bot, member_event(user(888, "badid")), 9)
    assert len(bot.banned) == ban_count, "Old group must not remain under active guard"
    message_count = len(bot.messages)
    rights_change.old_chat_member.can_restrict_members = True
    await guard.warn_if_permissions_lost(bot, rights_change)
    assert len(bot.messages) == message_count, "Old group's rights must not alert the owner"

    bot.fail_send_admin_ids.add(1234)
    pending_request = SimpleNamespace(chat=SimpleNamespace(id=-100600, title="Новая команда"),
                                      from_user=user(891, "badname"))
    previous_log_level = logging.root.manager.disable
    logging.disable(logging.CRITICAL)
    try:
        assert await guard.handle_join_request(bot, pending_request, 10)
        await guard.drain_alerts()
    finally:
        logging.disable(previous_log_level)
    with db.session() as s:
        pending_event = s.query(db.TeamGroupGuardEvent).filter_by(user_tg_id=891).one()
        notice = s.query(db.AdminNotification).filter_by(
            tg_id=1234, category=f"team_group_guard:{pending_event.id}").one()
        assert notice.status == "pending" and "Новая команда" in notice.text, \
            "Failed direct alert must remain in the durable admin retry queue"


try:
    asyncio.run(main())
    print("group guard checks: OK")
finally:
    db.engine.dispose()
    asyncio.run(db.async_engine.dispose())
    scratch.cleanup()
