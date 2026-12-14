"""Offline moderation scenarios, durable retries and real dispatcher/FSM checks."""
from __future__ import annotations

import asyncio
import logging
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
scratch = tempfile.TemporaryDirectory(prefix="team_stopwords_")
os.environ["DATABASE_URL"] = os.getenv("GROUP_STOPWORDS_TEST_DATABASE_URL") or (
    "sqlite:///" + (Path(scratch.name) / "check.db").as_posix())
os.environ["APP_ENV"] = "development"
os.environ["BOT_TOKEN"] = "123456:TESTTOKEN"
os.environ["ADMIN_IDS"] = "123"
if os.name == "nt" and os.environ["DATABASE_URL"].startswith("postgresql"):
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

from aiogram.exceptions import TelegramBadRequest, TelegramRetryAfter  # noqa: E402
from aiogram.fsm.storage.memory import MemoryStorage  # noqa: E402
from aiogram.fsm.storage.base import StorageKey  # noqa: E402
from aiogram.fsm.context import FSMContext  # noqa: E402
from aiogram.methods import DeleteMessage  # noqa: E402
from aiogram.types import Update  # noqa: E402
from sqlalchemy import select, func  # noqa: E402
import db  # noqa: E402
import group_guard  # noqa: E402
import group_stopwords as sw  # noqa: E402
import group_ui  # noqa: E402

GROUP = -100123
OWNER = 123
FIELDS = sw._FIELDS
storage = MemoryStorage()


def state_for(user: int) -> FSMContext:
    return FSMContext(storage, StorageKey(bot_id=123456, chat_id=user, user_id=user))


def person(user=456):
    return SimpleNamespace(id=user, is_bot=False, full_name="Тест <имя>", username="test_user")


def message(number=1, text="спам", user=456, chat=GROUP, **kwargs):
    return SimpleNamespace(message_id=number, text=text, caption=None, from_user=person(user),
        chat=SimpleNamespace(id=chat, title="Команда <чат>", type="supergroup"), sender_chat=None, **kwargs)


def callback(data: str, user=OWNER, bot=None, chat_type="private"):
    return SimpleNamespace(data=data, from_user=person(user), bot=bot,
        answer=AsyncMock(), message=SimpleNamespace(chat=SimpleNamespace(type=chat_type),
                                                   edit_text=AsyncMock(), answer=AsyncMock()))


class FakeBot:
    id = 123456

    def __init__(self):
        self.members = {}
        self.deleted = []
        self.restricted = []
        self.banned = []
        self.notices = []
        self.fail_delete = self.fail_mute = self.fail_notice = False

    async def get_chat(self, chat_id):
        return SimpleNamespace(id=chat_id, type="supergroup", title="Команда")

    async def get_chat_member(self, chat_id, user_id):
        if user_id == self.id:
            return SimpleNamespace(status="administrator", can_delete_messages=True, can_restrict_members=True)
        return self.members.get(user_id, SimpleNamespace(status="member"))

    async def delete_message(self, chat_id, message_id):
        if self.fail_delete:
            raise RuntimeError("temporary deletion failure")
        self.deleted.append((chat_id, message_id))
        return True

    async def restrict_chat_member(self, chat_id, user_id, **kwargs):
        if self.fail_mute:
            raise RuntimeError("temporary mute failure")
        permissions = kwargs["permissions"].model_dump()
        until = kwargs["until_date"]
        self.restricted.append((chat_id, user_id, permissions, until))
        self.members[user_id] = SimpleNamespace(
            status="member" if all(permissions.values()) else "restricted", is_member=True,
            until_date=until if until else datetime.fromtimestamp(0, timezone.utc), **permissions)
        assert kwargs["use_independent_chat_permissions"] is True
        return True

    async def ban_chat_member(self, chat_id, user_id, **kwargs):
        self.banned.append((chat_id, user_id))
        self.members[user_id] = SimpleNamespace(status="kicked")
        return True

    async def send_message(self, owner, text, **kwargs):
        if self.fail_notice:
            raise RuntimeError("temporary owner delivery failure")
        self.notices.append((owner, text, kwargs))
        return True


def newest(user: int) -> dict:
    with db.session() as s:
        case_id = s.scalar(select(db.TeamGroupMessageCase.id).where(
            db.TeamGroupMessageCase.user_tg_id == user).order_by(db.TeamGroupMessageCase.id.desc()).limit(1))
    return sw.case_by_id(case_id)


def due(case_id):
    sw._patch(case_id, next_attempt_at=sw._now() - timedelta(seconds=1))


async def checks():
    db.ensure_schema()
    with db.session() as s, s.begin():
        s.add(db.TeamGroupConfig(id=1, chat_id=GROUP, title="Команда", enabled=True,
                                updated_at=sw._now(), updated_by=OWNER))
        s.add(db.Worker(tg_id=456, is_approved=True, is_blocked=False))
    group_guard._invalidate_config_cache()
    assert sw.add_words(GROUP, "спам\nСПАМ\nпродам аккаунт\nбот\n[a+b]\n@badname\n/top", OWNER) == (6, 1)
    matcher = sw._matcher(GROUP)
    for body in ("СПАМ!", "Это спам.", "Продам\nАККАУНТ", "с\u200bпам", "[a+b]", "@badname", "/top"):
        assert matcher.match(body), body
    for body in ("работа", "ботик", "антиспам", "спамить", "aab", "@badname_extra", "продам аккаунты"):
        assert matcher.match(body) is None, body
    assert sw.add_words(GROUP - 1, "работа", OWNER) == (1, 0)
    assert sw._matcher(GROUP).match("работа") is None
    try:
        sw.add_words(GROUP, "hacked", 999)
        raise AssertionError("Non-owner modified rules")
    except PermissionError:
        pass
    # Long phrases must not overflow PostgreSQL's B-tree key size.
    assert sw.add_words(GROUP, "я" * 3500, OWNER) == (1, 0)
    bot = FakeBot()
    assert await sw.handle_message(bot, message(1))
    await sw.drain_alerts()
    first = newest(456)
    assert first["status"] == "review" and first["deleted"] and first["action_done"]
    assert bot.deleted == [(GROUP, 1)] and len(bot.restricted) == 1
    assert bot.restricted[0][3] == 0 and not any(bot.restricted[0][2].values())
    assert len(bot.notices) == 1 and bot.notices[0][0] == OWNER
    assert "&lt;имя&gt;" in bot.notices[0][1] and "&lt;чат&gt;" in bot.notices[0][1]
    buttons = [b.callback_data for row in bot.notices[0][2]["reply_markup"].inline_keyboard for b in row]
    assert {f"gsw:{action}:{first['id']}" for action in ("ban", "day", "false_positive")} <= set(buttons)
    # Replayed Telegram updates must not create another incident or remute.
    await sw.handle_message(bot, message(1))
    await sw.drain_alerts()
    assert len(bot.notices) == 1 and len(bot.restricted) == 1
    accepted, _ = await sw.decide(bot, first["id"], "false_positive", OWNER)
    assert accepted and bot.members[456].status == "member"
    assert all(bot.restricted[-1][2].values())
    after = len(bot.restricted)
    await sw.handle_message(bot, message(1))
    assert len(bot.restricted) == after, "Old replay must not release a later restriction"
    assert not (await sw.decide(bot, first["id"], "ban", OWNER))[0]

    # Newer messages invalidate earlier buttons and inherit the original snapshot.
    await sw.handle_message(bot, message(2))
    second = newest(456)
    await sw.handle_message(bot, message(3))
    third = newest(456)
    assert sw.case_by_id(second["id"])["status"] == "superseded"
    assert not (await sw.decide(bot, second["id"], "false_positive", OWNER))[0]
    assert not (await sw.decide(bot, third["id"], "false_positive", 999))[0]
    assert (await sw.decide(bot, third["id"], "day", OWNER))[0]
    third = newest(456)
    seconds = (sw._utc(third["mute_until"]) - sw._now()).total_seconds()
    assert 86390 < seconds <= 86400 and third["action_done"]
    assert bot.restricted[-1][3] == sw._utc(third["mute_until"])

    await sw.handle_message(bot, message(4, user=457))
    banned = newest(457)
    assert (await sw.decide(bot, banned["id"], "ban", OWNER))[0]
    assert bot.banned == [(GROUP, 457)]
    with db.session() as s:
        worker = s.scalar(select(db.Worker).where(db.Worker.tg_id == 456))
        assert worker.is_approved and not worker.is_blocked, "Group moderation must not change financial/work access"
        assert (s.scalar(select(func.count()).select_from(db.Lead)) or 0) == 0

    # Preserve a pre-existing, partial indefinite restriction on release.
    previous = dict.fromkeys(FIELDS, True)
    previous["can_send_photos"] = False
    bot.members[458] = SimpleNamespace(status="restricted", is_member=True,
        until_date=datetime.fromtimestamp(0, timezone.utc), **previous)
    await sw.handle_message(bot, message(5, user=458))
    prior = newest(458)
    await sw.decide(bot, prior["id"], "false_positive", OWNER)
    assert bot.restricted[-1][2] == previous and bot.restricted[-1][3] == 0
    await sw.handle_message(bot, message(6, user=458))
    overlay = newest(458)
    await sw.decide(bot, overlay["id"], "day", OWNER)
    overlay = newest(458)
    assert overlay["restore_at"] is not None and bot.restricted[-1][3] == 0
    sw._patch(overlay["id"], mute_until=sw._now() - timedelta(seconds=1), restore_at=sw._now() - timedelta(seconds=1))
    await sw.retry_pending(bot)
    assert bot.restricted[-1][2] == previous and newest(458)["restore_at"] is None

    # An older scheduled release cannot lift a newer review mute. A false alarm
    # resumes the earlier punishment and its original permission restoration.
    bot.members[469] = SimpleNamespace(status="restricted", is_member=True,
        until_date=datetime.fromtimestamp(0, timezone.utc), **previous)
    await sw.handle_message(bot, message(60, user=469))
    old_day = newest(469)
    await sw.decide(bot, old_day["id"], "day", OWNER)
    await sw.handle_message(bot, message(61, user=469))
    new_review = newest(469)
    assert new_review["previous_case_id"] == old_day["id"]
    assert sw.case_by_id(old_day["id"])["status"] == "superseded"
    assert sw.case_by_id(old_day["id"])["restore_at"] is None
    assert (await sw.decide(bot, new_review["id"], "false_positive", OWNER))[0]
    resumed = sw.case_by_id(old_day["id"])
    assert resumed["status"] == "day" and resumed["restore_at"] is not None
    sw._patch(old_day["id"], mute_until=sw._now() - timedelta(seconds=1), restore_at=sw._now() - timedelta(seconds=1))
    await sw.retry_pending(bot)
    assert bot.restricted[-1][2] == previous

    # Restoring an admin restriction with <30 seconds left must not turn it
    # into an indefinite restriction (Telegram's short-expiry semantics).
    short_until = sw._now().replace(microsecond=0) + timedelta(seconds=20)
    bot.members[470] = SimpleNamespace(status="restricted", is_member=True, until_date=short_until, **previous)
    await sw.handle_message(bot, message(62, user=470))
    short_case = newest(470)
    await sw.decide(bot, short_case["id"], "false_positive", OWNER)
    assert bot.restricted[-1][2] == previous and newest(470)["restore_at"] is not None
    sw._patch(short_case["id"], previous_until=sw._now() - timedelta(seconds=1), restore_at=sw._now() - timedelta(seconds=1))
    await sw.retry_pending(bot)
    assert bot.members[470].status == "member" and newest(470)["restore_at"] is None

    # Do not undo a subsequent external admin restriction or ban.
    await sw.handle_message(bot, message(7, user=459))
    external = newest(459)
    bot.members[459] = SimpleNamespace(status="restricted", is_member=True,
        until_date=datetime.fromtimestamp(0, timezone.utc), **previous)
    before = len(bot.restricted)
    await sw.decide(bot, external["id"], "false_positive", OWNER)
    assert len(bot.restricted) == before and "изменены" in newest(459)["action_error"]
    await sw.handle_message(bot, message(8, user=460))
    extban = newest(460)
    bot.members[460] = SimpleNamespace(status="kicked")
    before = len(bot.restricted)
    await sw.decide(bot, extban["id"], "false_positive", OWNER)
    assert len(bot.restricted) == before and bot.members[460].status == "kicked"

    # Independent failures must not prevent either protection action or notification.
    bot.fail_delete = bot.fail_mute = bot.fail_notice = True
    await sw.handle_message(bot, message(9, user=461))
    await sw.drain_alerts()
    failed = newest(461)
    assert not failed["deleted"] and not failed["action_done"]
    assert failed["delete_error"] and failed["action_error"]
    with db.session() as s:
        notice = s.scalar(select(db.AdminNotification).where(db.AdminNotification.category == sw._PREFIX + str(failed["id"])))
        assert notice.status == "retry" and notice.last_error
    bot.fail_delete = bot.fail_mute = bot.fail_notice = False
    sw._invalidate()  # Simulate cold caches after a restart.
    due(failed["id"])
    await sw.retry_pending(bot)
    recovered = newest(461)
    assert recovered["deleted"] and recovered["action_done"] and not recovered["action_error"]
    # A failed day decision must release the old review mute once its day ends.
    bot.fail_mute = True
    await sw.decide(bot, recovered["id"], "day", OWNER)
    delayed = newest(461)
    assert not delayed["action_done"] and bot.members[461].until_date.timestamp() == 0
    sw._patch(delayed["id"], mute_until=sw._now() - timedelta(seconds=1))
    due(delayed["id"])
    bot.fail_mute = False
    await sw.retry_pending(bot)
    assert bot.members[461].status == "member" and newest(461)["action_done"]
    # Less than 30 seconds is 'forever' in Telegram, so a late retry needs a scheduled release.
    await sw.handle_message(bot, message(10, user=462))
    near = newest(462)
    bot.fail_mute = True
    await sw.decide(bot, near["id"], "day", OWNER)
    sw._patch(near["id"], mute_until=sw._now().replace(microsecond=0) + timedelta(seconds=20))
    due(near["id"])
    bot.fail_mute = False
    await sw.retry_pending(bot)
    assert newest(462)["restore_at"] is not None and bot.restricted[-1][3] == 0

    # Caption, edit, admin/anonymous and a deleted-by-someone-else message.
    caption = message(11, text=None, user=463)
    caption.caption = "СПАМ"
    assert await sw.handle_message(bot, caption)
    assert not await sw.handle_message(bot, message(12, "обычный текст", 464))
    assert await sw.handle_message(bot, message(12, "спам", 464))
    bot.members[465] = SimpleNamespace(status="administrator")
    assert await sw.handle_message(bot, message(13, user=465))
    assert "администратора" in newest(465)["action_error"] and newest(465)["deleted"]
    anonymous = message(14)
    anonymous.sender_chat = SimpleNamespace(id=GROUP, title="Анонимный администратор")
    assert await sw.handle_message(bot, anonymous)
    assert "Анонимного" in newest(0)["action_error"]
    assert (await sw.decide(bot, newest(0)["id"], "false_positive", OWNER))[0]
    with patch.object(bot, "delete_message", new=AsyncMock(side_effect=TelegramBadRequest(
        method=DeleteMessage(chat_id=GROUP, message_id=15), message="Bad Request: message to delete not found"))):
        await sw.handle_message(bot, message(15, user=466))
    assert newest(466)["deleted"]
    for non_group in (123, GROUP - 1):
        assert not await sw.handle_message(bot, message(16, chat=non_group))
    with db.session() as s, s.begin():
        s.get(db.TeamGroupConfig, 1).enabled = False
    group_guard._invalidate_config_cache()
    assert not await sw.handle_message(bot, message(17, user=467))
    with db.session() as s, s.begin():
        s.get(db.TeamGroupConfig, 1).enabled = True
    group_guard._invalidate_config_cache()

    # Mobile rules/history screens, ownership and stale rule deletion.
    assert any(b.callback_data == "gsw:menu:0" for row in group_ui._menu_markup(True).inline_keyboard for b in row)
    rights = group_ui._request_markup(1).keyboard[0][0].request_chat.bot_administrator_rights
    assert rights.can_delete_messages and rights.can_restrict_members
    for section in (False, True):
        text, markup = sw._page(GROUP, 0, cases=section)
        assert len(text) < 4096 and all(len(row) <= 2 for row in markup.inline_keyboard)
    denied = callback("gsw:menu:0", 999, bot)
    await sw.callback(denied, state_for(999))
    denied.message.edit_text.assert_not_awaited()
    denied = callback("gsw:menu:0", OWNER, bot, "supergroup")
    await sw.callback(denied, state_for(OWNER))
    denied.message.edit_text.assert_not_awaited()
    menu = callback("gsw:menu:0", bot=bot)
    await sw.callback(menu, state_for(OWNER))
    assert "Стоп-слова" in menu.message.edit_text.await_args.args[0]
    long_body = "Очень длинный текст <b>пример</b>. " * 65 + "спам"
    await sw.handle_message(bot, message(63, long_body, 471))
    long_case = newest(471)
    assert any(b.callback_data == f"gsw:text:{long_case['id']}" for row in
               sw._case_keyboard(long_case).inline_keyboard for b in row)
    evidence = callback(f"gsw:text:{long_case['id']}", bot=bot)
    await sw.callback(evidence, state_for(OWNER))
    assert "".join(call.args[0] for call in evidence.message.answer.await_args_list) == long_body
    assert all(call.kwargs["parse_mode"] is None for call in evidence.message.answer.await_args_list)
    with db.session() as s:
        rule_id = s.scalar(select(db.TeamGroupStopWord.id).where(db.TeamGroupStopWord.normalized == "бот"))
    assert not sw.remove_word(GROUP - 1, rule_id, OWNER)
    assert sw.remove_word(GROUP, rule_id, OWNER)
    assert sw._matcher(GROUP).match("бот") is None

    # Real dispatcher: private CRUD/FSM, edited messages, ordinary chat gate,
    # preserved /top routing, and outbox recovery with the action keyboard.
    import app
    assert "edited_message" in app._required_polling_update_types(app.dp)
    dispatch_state = app.dp.fsm.get_context(bot=app.bot, chat_id=OWNER, user_id=OWNER)
    add = Update.model_validate({"update_id": 100, "callback_query": {
        "id": "add-words", "from": {"id": OWNER, "is_bot": False, "first_name": "Владелец"},
        "chat_instance": "private", "data": "gsw:add",
        "message": {"message_id": 100, "date": 1, "chat": {"id": OWNER, "type": "private"}, "text": "Стоп-слова"}}})
    typed = Update.model_validate({"update_id": 101, "message": {"message_id": 101, "date": 1,
        "chat": {"id": OWNER, "type": "private"}, "from": {"id": OWNER, "is_bot": False, "first_name": "Владелец"},
        "text": "новая фраза\n/evil"}})
    with patch.object(app.bot.session, "make_request", new=AsyncMock(return_value=True)):
        await app.dp.feed_update(app.bot, add)
        assert await dispatch_state.get_state() == sw.StopWordInput.words.state
        await app.dp.feed_update(app.bot, typed)
    assert sw._matcher(GROUP).match("НОВАЯ ФРАЗА") and sw._matcher(GROUP).match("/evil")
    assert await dispatch_state.get_state() is None

    group_update = Update.model_validate({"update_id": 102, "edited_message": {
        "message_id": 102, "date": 1, "edit_date": 2, "chat": {"id": GROUP, "type": "supergroup"},
        "from": {"id": 468, "is_bot": False, "first_name": "Участник"}, "text": "спам"}})
    with (patch.object(app.bot, "delete_message", new=bot.delete_message),
          patch.object(app.bot, "get_chat_member", new=bot.get_chat_member),
          patch.object(app.bot, "restrict_chat_member", new=bot.restrict_chat_member),
          patch.object(app.bot, "send_message", new=bot.send_message),
          patch.object(app, "async_get_or_create_worker", new=AsyncMock(side_effect=AssertionError("Group registered a worker")))):
        await app.dp.feed_update(app.bot, group_update)
        await sw.drain_alerts()
        old_edit = newest(468)
        await sw.decide(bot, old_edit["id"], "false_positive", OWNER)
        # Identical text in a new edit is a new event, not a replay of an old
        # false positive (relevant when deleting a message initially failed).
        next_edit = group_update.model_copy(update={"update_id": 103})
        await app.dp.feed_update(app.bot, next_edit)
        await sw.drain_alerts()
        assert newest(468)["id"] != old_edit["id"] and newest(468)["status"] == "review"
    assert newest(468)["deleted"] and newest(468)["action_done"]
    with db.session() as s, s.begin():
        notice = s.scalar(select(db.AdminNotification).where(db.AdminNotification.category == sw._PREFIX + str(failed["id"])))
        notice.status, notice.next_attempt_at = "retry", sw._now() - timedelta(seconds=1)
        notice_id = notice.id
    with patch.object(app, "bot", bot):
        await app._deliver_admin_notification(notice_id)
    outbox = bot.notices[-1]
    assert outbox[2]["reply_markup"] is not None and "Стоп-слово" in outbox[1]
    with db.session() as s:
        assert s.get(db.AdminNotification, notice_id).status == "sent"
    await sw.drain_alerts()
    await quality_edge_checks(bot)
    await additional_quality_checks(bot)


async def additional_quality_checks(bot):
    # A combining accent belongs to a word; it is not a word boundary.
    assert sw.Matcher([("x", "x")]).match("x\u0301yz") is None

    # Owner alert delivery must also preserve Telegram's flood-wait deadline.
    bot.fail_notice = True
    await sw.handle_message(bot, message(208, user=605))
    await sw.drain_alerts()
    bot.fail_notice = False
    notice_case = newest(605)
    with patch.object(bot, "send_message", new=AsyncMock(side_effect=TelegramRetryAfter(
        method=DeleteMessage(chat_id=GROUP, message_id=208), message="Too Many Requests", retry_after=900))):
        before = sw._now()
        await sw._notify(bot, notice_case["id"])
    with db.session() as s:
        notice = s.scalar(select(db.AdminNotification).where(db.AdminNotification.category == sw._PREFIX + str(notice_case["id"])))
        assert notice.status == "retry" and sw._utc(notice.next_attempt_at) >= before + timedelta(seconds=900)

    # A slow lookup for one user cannot stall restoring another user.
    bot.fail_mute = True
    await sw.handle_message(bot, message(209, user=606))
    slow = newest(606)
    await sw.handle_message(bot, message(210, user=607))
    fast = newest(607)
    bot.fail_mute = False
    due(slow["id"])
    due(fast["id"])
    release_slow, fast_finished = asyncio.Event(), asyncio.Event()
    get_member, restrict_member = bot.get_chat_member, bot.restrict_chat_member
    async def lookup(chat_id, user_id):
        if user_id == 606:
            await release_slow.wait()
        return await get_member(chat_id, user_id)
    async def restrict(chat_id, user_id, **kwargs):
        result = await restrict_member(chat_id, user_id, **kwargs)
        if user_id == 607:
            fast_finished.set()
        return result
    with (patch.object(bot, "get_chat_member", new=lookup), patch.object(bot, "restrict_chat_member", new=restrict)):
        retry = asyncio.create_task(sw.retry_pending(bot))
        try:
            await asyncio.wait_for(fast_finished.wait(), timeout=5)
        finally:
            release_slow.set()
            await retry
    assert newest(606)["action_done"] and newest(607)["action_done"]


async def quality_edge_checks(bot):
    # A failed release must be cancelled by a newer review. Otherwise the
    # retry of the old false alarm would lift the new violation's mute.
    await sw.handle_message(bot, message(200, user=600))
    old = newest(600)
    bot.fail_mute = True
    await sw.decide(bot, old["id"], "false_positive", OWNER)
    assert not newest(600)["action_done"]
    bot.fail_mute = False
    await sw.handle_message(bot, message(201, user=600))
    fresh = newest(600)
    due(old["id"])
    await sw.retry_pending(bot)
    assert bot.members[600].status == "restricted", "An old failed release lifted a newer review mute"
    assert sw.case_by_id(old["id"])["status"] == "superseded"
    assert (await sw.decide(bot, fresh["id"], "false_positive", OWNER))[0]
    assert bot.members[600].status == "member", "Snapshot inheritance must not preserve our own mute forever"

    # A failed resume can leave both a parent day case and a child false
    # alarm pending. A newer violation must suspend both jobs.
    previous = dict.fromkeys(FIELDS, True)
    previous["can_send_photos"] = False
    bot.members[601] = SimpleNamespace(status="restricted", is_member=True,
        until_date=datetime.fromtimestamp(0, timezone.utc), **previous)
    await sw.handle_message(bot, message(202, user=601))
    parent = newest(601)
    await sw.decide(bot, parent["id"], "day", OWNER)
    await sw.handle_message(bot, message(203, user=601))
    child = newest(601)
    bot.fail_mute = True
    await sw.decide(bot, child["id"], "false_positive", OWNER)
    bot.fail_mute = False
    await sw.handle_message(bot, message(204, user=601))
    latest = newest(601)
    sw._patch(parent["id"], mute_until=sw._now() - timedelta(seconds=1),
              restore_at=sw._now() - timedelta(seconds=1))
    due(child["id"])
    await sw.retry_pending(bot)
    assert not bot.members[601].can_send_messages, "A parent restoration lifted a newer review"
    assert sw.case_by_id(parent["id"])["status"] == "superseded"
    assert sw.case_by_id(child["id"])["status"] == "superseded"
    await sw.decide(bot, latest["id"], "false_positive", OWNER)
    assert bot.restricted[-1][2] == previous

    # Honour the largest Telegram retry_after across independent operations.
    with (patch.object(bot, "delete_message", new=AsyncMock(side_effect=TelegramRetryAfter(
            method=DeleteMessage(chat_id=GROUP, message_id=205), message="Too Many Requests", retry_after=20))),
          patch.object(bot, "get_chat_member", new=AsyncMock(side_effect=TelegramRetryAfter(
            method=DeleteMessage(chat_id=GROUP, message_id=205), message="Too Many Requests", retry_after=900)))):
        before = sw._now()
        await sw.handle_message(bot, message(205, user=602))
    limited = newest(602)
    assert sw._utc(limited["next_attempt_at"]) >= before + timedelta(seconds=900), "Telegram's retry_after was ignored"

    # Two owner decisions on the same case may complete only one action.
    await sw.handle_message(bot, message(206, user=603))
    target = newest(603)
    outcomes = await asyncio.gather(sw.decide(bot, target["id"], "false_positive", OWNER),
                                    sw.decide(bot, target["id"], "ban", OWNER))
    assert sum(accepted for accepted, _note in outcomes) == 1

    # A successful Telegram restore followed by a DB failure must recover as
    # our completed action, not report a fictitious external admin change.
    bot.members[604] = SimpleNamespace(status="restricted", is_member=True,
        until_date=datetime.fromtimestamp(0, timezone.utc), **previous)
    await sw.handle_message(bot, message(207, user=604))
    restoring = newest(604)
    original_patch = sw._patch
    failed_once = False
    def fail_commit(case_id, **values):
        nonlocal failed_once
        if case_id == restoring["id"] and values.get("action_done") is True and not failed_once:
            failed_once = True
            raise RuntimeError("DB temporarily unavailable after Telegram success")
        return original_patch(case_id, **values)
    with patch.object(sw, "_patch", side_effect=fail_commit):
        await sw.decide(bot, restoring["id"], "false_positive", OWNER)
    assert bot.restricted[-1][2] == previous
    due(restoring["id"])
    await sw.retry_pending(bot)
    assert sw.case_by_id(restoring["id"])["action_done"] and not sw.case_by_id(restoring["id"])["action_error"]
    await sw.drain_alerts()


try:
    logging.disable(logging.WARNING)
    asyncio.run(checks())
    print("OK: literal rules, boundaries, captions/edits, mute/delete, owner decisions, previous restrictions, stale buttons, durable retries, mobile UI and real routing")
finally:
    asyncio.run(sw.drain_alerts())
    asyncio.run(storage.close())
    asyncio.run(db.async_engine.dispose())
    db.engine.dispose()
    scratch.cleanup()
