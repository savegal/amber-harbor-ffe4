"""Offline audit of members who were in a team group before the bot joined."""
from __future__ import annotations

import asyncio
import os
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from aiogram.exceptions import TelegramBadRequest
from aiogram.methods import GetChatMember

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
scratch = tempfile.TemporaryDirectory(prefix="statbot_group_existing_")
os.environ["DATABASE_URL"] = "sqlite:///" + (Path(scratch.name) / "check.db").as_posix()
os.environ["APP_ENV"] = "development"
os.environ["ADMIN_IDS"] = "123"
os.environ.setdefault("BOT_TOKEN", "123456:TESTTOKEN")

import db  # noqa: E402
import group_existing  # noqa: E402
import group_guard  # noqa: E402


class FakeBot:
    def __init__(self):
        self.members = {
            501: "member", 502: "left", 503: "member",
            504: "member", 505: "member", 123: "member",
        }
        self.names = {504: "badname"}
        self.lookup_errors = {506}
        self.banned = []
        self.messages = []

    async def get_chat(self, chat_id):
        return SimpleNamespace(id=chat_id, type="supergroup", title="Старая команда")

    async def get_me(self):
        return SimpleNamespace(id=777)

    async def get_chat_member(self, chat_id, user_id):
        if user_id == 777:
            return SimpleNamespace(status="administrator", can_restrict_members=True,
                                   can_invite_users=True)
        if user_id in self.lookup_errors:
            raise RuntimeError("temporary Telegram lookup failure")
        if user_id == 507:
            raise TelegramBadRequest(
                method=GetChatMember(chat_id=chat_id, user_id=user_id),
                message="Bad Request: user not found",
            )
        if user_id == 508:
            raise TelegramBadRequest(
                method=GetChatMember(chat_id=chat_id, user_id=user_id),
                message="Bad Request: PARTICIPANT_ID_INVALID",
            )
        if user_id == 509:
            raise TelegramBadRequest(
                method=GetChatMember(chat_id=chat_id, user_id=user_id),
                message="Bad Request: member not found",
            )
        return SimpleNamespace(status=self.members.get(user_id, "left"),
                               user=SimpleNamespace(id=user_id,
                                   username=self.names.get(user_id),
                                   full_name=f"Участник {user_id}", is_bot=False))

    async def ban_chat_member(self, chat_id, user_id, **kwargs):
        self.banned.append((chat_id, user_id))
        self.members[user_id] = "kicked"

    async def send_message(self, chat_id, text, **kwargs):
        self.messages.append((chat_id, text, kwargs))


async def checks():
    db.ensure_schema()
    bot = FakeBot()
    await group_guard.set_group(bot, -100321, 123)
    with db.session() as s, s.begin():
        for user_id in (501, 502, 505, 506, 507, 508, 123):
            s.add(db.GreetingBlacklistId(user_tg_id=user_id))
        s.add(db.GreetingBlacklistUsername(username="badname"))
        s.add(db.Worker(tg_id=503, username="good", display_name="Активный",
                        is_approved=True, is_blocked=False))
        s.add(db.Worker(tg_id=504, username="badname", display_name="По имени",
                        is_approved=False, is_blocked=False))
        s.add(db.TeamGroupMemberOverride(group_id=-100321, user_tg_id=505,
                    allowed_at=group_guard._now(), allowed_by=123))

    with patch.object(group_existing.logging, "warning") as warning:
        for user_id in (507, 508, 509):
            missing = await group_existing._member_or_error(bot, -100321, user_id)
            assert missing.status == "left"
        warning.assert_not_called()

    result = await group_existing.scan_once(bot, spacing_seconds=0)
    await group_guard.drain_alerts()
    assert result == {"status": "partial", "total": 8, "checked": 8,
                      "present": 4, "removed": 2, "errors": 1}, result
    assert bot.banned == [(-100321, 501), (-100321, 504)]
    assert any("проверка прежних участников" in text for _, text, _ in bot.messages)
    with db.session() as s:
        rows = s.query(db.TeamGroupGuardEvent).all()
        assert len(rows) == 2 and {row.source_kind for row in rows} == {"existing"}
        assert s.get(db.GreetingBlacklistId, 504).source == "username_match"
    assert group_existing.scan_status(-100321)["status"] == "partial"

    bot.lookup_errors.clear()
    result = await group_existing.scan_once(bot, spacing_seconds=0)
    await group_guard.drain_alerts()
    assert result["status"] == "complete" and result["removed"] == 0
    assert bot.banned == [(-100321, 501), (-100321, 504)], "No repeat bans after re-scan"
    assert group_existing.scan_status(-100321)["checked"] == 8

    group_guard.disable_group(123)
    assert await group_existing.scan_once(bot, spacing_seconds=0) is None


try:
    asyncio.run(checks())
    print("OK: existing team members audited without touching offer statistics")
finally:
    db.engine.dispose()
    asyncio.run(db.async_engine.dispose())
    scratch.cleanup()
