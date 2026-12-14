"""Exercise approval through Telegram updates, confirmed replies and group requests."""

# ruff: noqa: E402 -- fixture configures the disposable database before app imports.
from __future__ import annotations

import asyncio
from datetime import timedelta
import os
from pathlib import Path
import sys
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import check_profile_autoresponder as fixture
from scripts.check_owner_recruitment import OWNER, OTHER_ADMIN, chat, seed_reply
from scripts.check_autoresponder_regressions import feed as callback
from aiogram import Bot
from aiogram.exceptions import TelegramBadRequest, TelegramNetworkError
from aiogram.methods import ApproveChatJoinRequest, GetChatMember
from aiogram.types import ChatMemberLeft, Update
from sqlalchemy import select

from autoresponder_models import ReplyAccount, ReplyProfile
import group_guard
import recruitment_approval as approval
from recruitment_answers import LEGACY_NO, LEGACY_YES, experience_answer
from recruitment_models import RecruitmentConnection, RecruitmentSettings
import recruitment_service as service


db, app = fixture.db, fixture.app
GROUP = -1008247901001
ACCOUNT = 800500


class API(fixture.API):
    def __init__(self):
        super().__init__()
        self.live_names = {}
        self.failures = {}

    async def make_request(self, bot, method, timeout=None):
        if isinstance(method, GetChatMember):
            self.calls.append(method)
            return ChatMemberLeft.model_validate({
                "status": "left",
                "user": {"id": method.user_id, "is_bot": False, "first_name": "Candidate",
                         "username": self.live_names.get(method.user_id)},
            })
        if isinstance(method, ApproveChatJoinRequest):
            self.calls.append(method)
            if failure := self.failures.pop(method.user_id, None):
                raise failure(method)
            return True
        return await super().make_request(bot, method, timeout)


def status(peer):
    with db.session() as s:
        row = s.get(db.TeamGroupJoinRequest, (GROUP, peer))
        return row.status, row.auto_state


async def checks():
    api = API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    repo = service.RECRUITMENT.repo
    stamp = fixture.now().replace(microsecond=0)
    serial = 0
    with db.session() as s, s.begin():
        worker = db.Worker(tg_id=OTHER_ADMIN, display_name="Администратор и траффер", is_approved=True)
        s.add(worker)
        s.flush()
        worker_id = worker.id
        s.add(ReplyAccount(tg_id=ACCOUNT, worker_id=worker_id))
        s.flush()
        s.add(ReplyProfile(worker_id=worker_id, active_account_id=ACCOUNT))
        s.add(db.TeamGroupConfig(id=1, chat_id=GROUP, enabled=True, title="Команда", updated_at=stamp))
        s.add(RecruitmentSettings(owner_id=OWNER, connection_id="personal", enabled=True, delay_seconds=0,
                                  confirmed_at=stamp - timedelta(days=1), yes_keys=LEGACY_YES, no_keys=LEGACY_NO))
        s.add(RecruitmentConnection(id="personal", owner_id=OWNER, owner_chat_id=OWNER, enabled=True,
                                    can_reply=True, created_at=stamp - timedelta(days=2)))
    group_guard._invalidate_config_cache()

    def tick(seconds=1):
        nonlocal stamp
        stamp += timedelta(seconds=seconds)

    def user(peer):
        return {"id": peer, "is_bot": False, "first_name": "Кандидат", "username": f"candidate_{peer}"}

    async def feed(**payload):
        nonlocal serial
        serial += 1
        await app.dp.feed_update(bot, Update.model_validate({"update_id": serial, **payload}, context={"bot": bot}))

    async def join(peer):
        await feed(chat_join_request={
            "chat": {"id": GROUP, "type": "supergroup", "title": "Команда"},
            "from": user(peer), "user_chat_id": peer, "date": stamp,
        })

    async def member(peer):
        await feed(chat_member={
            "chat": {"id": GROUP, "type": "supergroup", "title": "Команда"},
            "from": user(OWNER), "date": stamp,
            "old_chat_member": {"status": "left", "user": user(peer)},
            "new_chat_member": {"status": "member", "user": user(peer)},
        })

    async def incoming(peer, body, msg_id, *, edited=False, process=True, forwarded=False, quote_from=None):
        payload = {"message_id": msg_id, "date": stamp, "text": body, "from": user(peer),
                   "chat": {"id": peer, "type": "private"}, "business_connection_id": "personal"}
        if forwarded:
            payload["forward_origin"] = {"type": "user", "date": stamp, "sender_user": user(802100)}
        if quote_from is not None:
            payload["entities"] = [{"type": "blockquote", "offset": len(body[:quote_from].encode("utf-16-le")) // 2,
                                    "length": len(body[quote_from:].encode("utf-16-le")) // 2}]
        await feed(**{("edited_business_message" if edited else "business_message"): payload})
        if process:
            await drain()

    async def deleted(peer, *message_ids, process=True):
        await feed(deleted_business_messages={
            "business_connection_id": "personal", "chat": {"id": peer, "type": "private"},
            "message_ids": message_ids,
        })
        if process:
            await drain()

    async def drain():
        while event_id := repo.claim_inbox(OWNER):
            await service.RECRUITMENT._process_inbox(bot, OWNER, event_id)

    async def send(peer):
        request = repo.begin_send(OWNER)
        assert request and request["peer"] == peer, request
        await service.RECRUITMENT._send(bot, request)

    async def first_reply(peer):
        seed_reply(worker_id, ACCOUNT, peer, stamp - timedelta(hours=1))
        await incoming(peer, "+", 1)
        await send(peer)
        tick()

    async def answer(peer, text):
        await incoming(peer, text, chat(peer).first_message_id + 1)
        await send(peer)

    async def accept(peer):
        job = approval._claim(OWNER)
        assert job and job[1] == peer, job
        await approval._approve(bot, OWNER, job, service.Pacer())
        return job

    for body, expected in (
        ("У меня нет опыта.", ("no", True)), ("Ні, я ще не маю досвіду", ("no", True)),
        ("Досвіду — ще немає", ("no", True)), ("—", ("no", True)),
        ("Так, маю досвід", ("yes", False)), ("Є невеликий досвід", ("yes", False)),
        ("так як", (None, False)), ("нет проблем", (None, False)), ("Немає досвіду?", (None, False)),
        ("Немає досвіду, але досвід був", (None, False)), ("«нет»", (None, False)),
        (">нет", (None, False)),
        ("Привет, «нет»", (None, False)), ("Привіт\n> немає досвіду", (None, False)),
        ("Нет «только в этом году»", ("no", False)),
        ("Так, лив для «Команди»", ("yes", False)),
        ("Опыта нет.\n> Работал год", ("no", True)),
        ("Нет, но да", (None, False)), ("нет, но работал у другого тимлида", (None, False)),
        ("Ніколи не працювала", ("no", True)),
        ("Привіт, досвіду не маю, але хочу навчитися.", ("no", True)),
        ("Привет опита нет хочу начать заробативатт", ("no", True)),
        ("Привіт, досвіду немає, хочу почати заробляти", ("no", True)),
        ("Привет опита нет но работал у другого тимлида", (None, False)),
        ("Я новачок", ("no", False)), ("Только начинаю", ("no", False)),
        ("В трафике впервые", ("no", True)), ("З трафіком ще не працювала", ("no", True)),
        ("Я вообще без опыта в арбитраже", ("no", True)), ("нi, у мене немає досвiду", ("no", True)),
        ("Нееет. Як почати?", ("no", True)), ("Опыта нет, а как начать?", ("no", True)),
        ("Опыта нет\nКак начать?", ("no", True)), ("Досвіду немає\nА коли починаємо?", ("no", True)),
        ("Досвід є\nКуди писати?", ("yes", False)),
        ("Досвіду не було, але готова навчатися", ("no", True)),
        ("Привіт, трафік ще не лив. Дякую.", ("no", True)),
        ("Ніколи не пробувала лити", ("no", True)), ("Нет и не было", ("no", True)),
        ("Привет, 0 опыта, хочу научиться. Спасибо!", ("no", True)),
        ("0", ("no", False)),
        ("Никакого опыта нет, но работала с трафиком", (None, False)),
        ("Немного", ("yes", False)), ("Є трішки", ("yes", False)),
        ("З досвідом", ("yes", False)), ("Пробувала лити через ТікТок", ("yes", False)),
        ("Опыт уже был", ("yes", False)), ("Лив трафік через ТікТок", ("yes", False)),
        ("Опыт есть. Не знаю, куда писать.", ("yes", False)),
        ("Почти нет", (None, False)), ("Майже немає досвіду", (None, False)),
        ("Не то чтобы опыта нет", (None, False)),
        ("Нет, не знаю, считать ли это опытом", (None, False)),
        ("Нет. А то, что я лил в ТикТоке, считается?", (None, False)),
        ("Ні. Так.", (None, False)),
        ("Добрый вечер! Опыта пока что не было, хочу начать работать", ("no", True)),
        ("Нет никакого опыта в этой сфере", ("no", True)),
        ("Вітаю, досвіду ще не маю, але хочу навчитися", ("no", True)),
        ("Ніколи не мала досвіду в цій сфері", ("no", True)),
        ("Раніше мав досвід", ("yes", False)),
        ("Да — раньше имела опыт", ("yes", False)),
        ("Досвіду ще не маю, але раніше мав досвід", (None, False)),
        ("Раніше не мав досвіду", ("no", False)),
        ("Вже пів року в арбітражі", ("yes", False)),
        ("Опыт: 2 месяца", ("yes", False)),
        ("Опыт: 01 месяц", ("yes", False)),
        ("Опыт: 0 месяцев", ("no", True)),
        ("Досвід: 0 місяців", ("no", True)),
        ("В трафике 0 дней", ("no", True)),
        ("Опыт: 0.5 года", (None, False)),
        ("Хочу проработать полгода в трафике", (None, False)),
        ("Ні. Досвід: 2 місяці", (None, False)),
    ):
        assert experience_answer(LEGACY_YES, LEGACY_NO, body)[:2] == expected, body
    assert experience_answer("работал", "новичок", "новичок")[:2] == ("no", False)
    assert experience_answer(LEGACY_YES, LEGACY_NO, "У меня есть опыт. А когда начнём?") == ("yes", False, True)
    assert experience_answer(LEGACY_YES, LEGACY_NO, "А коли починаємо?") == (None, False, False)
    assert experience_answer(LEGACY_YES, LEGACY_NO, "Не знаю, где ссылка") == (None, False, False)
    assert experience_answer("работал", LEGACY_NO, "Лил трафик") == (None, False, True)

    with (patch.object(service.CFG, "ADMIN_IDS", [OWNER, OTHER_ADMIN]),
          patch.object(service.CFG, "RECRUITMENT_OWNER_ID", OWNER),
          patch.object(service, "now", side_effect=lambda: stamp),
          patch.object(approval, "now", side_effect=lambda: stamp),
          patch.object(fixture, "now", side_effect=lambda: stamp),
          patch.object(app, "bot", bot)):
        previous, good, experienced, conflict, veto, banned, gone, uncertain, manual, live_ban = range(801100, 801110)
        await join(previous)
        assert status(previous) == ("pending", None)
        await callback(bot, OTHER_ADMIN, "recruit:approve_on:1")
        assert api.calls[-1].show_alert and not approval.approval_panel(OWNER)["active"]
        await callback(bot, OWNER, "recruit:approval")
        assert "Автоприём заявок" in api.calls[-2].text
        await callback(bot, OWNER, "recruit:approve_on:1")
        assert approval.approval_panel(OWNER)["active"]
        approval.change_approval(OWNER, "delay", 2)
        await first_reply(previous)
        await answer(previous, "нету")
        assert status(previous) == ("pending", None)

        await first_reply(good)
        await join(good)
        trigger = chat(good).first_message_id + 1
        await incoming(good, "Привет опита нет хочу начать заробативатт", trigger)
        tick(119)
        assert approval._claim(OWNER) is None
        await send(good)
        assert chat(good).second_result == "no"
        assert approval._claim(OWNER) is None
        tick()
        await accept(good)
        assert status(good) == ("approved", "accepted")
        await member(good)
        assert status(good) == ("joined", "accepted")
        await callback(bot, OWNER, "recruit:approval")
        assert "Последние результаты" in api.calls[-2].text and str(good) in api.calls[-2].text

        approval.change_approval(OWNER, "delay", 0)
        for peer, text in ((experienced, "Лив трафік через ТікТок. Що далі?"), (veto, "нет опыта"), (banned, "Ні"),
                           (gone, "нет"), (uncertain, "нет"), (manual, "Нет"), (live_ban, "нет")):
            await first_reply(peer)
            await answer(peer, text)
            await join(peer)
        assert chat(experienced).second_result == "yes"
        await first_reply(conflict)
        await incoming(conflict, "Нет, но у меня есть опыт", chat(conflict).first_message_id + 1)
        assert repo.begin_send(OWNER) is None
        await join(conflict)
        assert chat(conflict).approval_veto
        await incoming(conflict, "нет", chat(conflict).first_message_id + 2)
        await send(conflict)
        assert chat(conflict).second_result == "no" and chat(conflict).approval_veto
        trigger = chat(veto).second_trigger_id
        await incoming(veto, "Є досвід", trigger, edited=True)
        assert chat(veto).approval_veto
        await member(manual)
        assert status(manual) == ("joined", "closed")
        with db.session() as s, s.begin():
            s.add(db.GreetingBlacklistId(user_tg_id=banned))
            s.add(db.GreetingBlacklistUsername(username="blocked_profile"))
        api.live_names[live_ban] = "blocked_profile"
        await accept(banned)
        assert status(banned) == ("pending", "blocked")
        api.failures[gone] = lambda method: TelegramBadRequest(method, "Bad Request: HIDE_REQUESTER_MISSING")
        await accept(gone)
        assert status(gone) == ("closed", "closed")
        api.failures[uncertain] = lambda method: TelegramNetworkError(method, "Unknown approval result")
        await accept(uncertain)
        assert status(uncertain) == ("pending", "unknown")
        await accept(live_ban)
        assert status(live_ban) == ("pending", "blocked")
        correction, paused, clarification = 801110, 801111, 801112
        for peer in (correction, paused, clarification):
            await first_reply(peer)
            await answer(peer, "Ні, немає досвіду")
            await join(peer)
        await incoming(correction, "У мене мало досвіду", chat(correction).second_message_id + 1, process=False)
        await accept(correction)
        assert status(correction) == ("pending", "queued")
        await drain()
        assert chat(correction).approval_veto
        await incoming(clarification, "Так, маю досвід. Що далі?", chat(clarification).second_message_id + 1)
        assert chat(clarification).approval_veto
        paused_job = approval._claim(OWNER)
        assert paused_job and paused_job[1] == paused
        await callback(bot, OWNER, "recruit:approve_on:0")
        assert status(paused) == ("pending", "off")
        assert not approval._authorize(OWNER, paused_job, None)
        await callback(bot, OWNER, "recruit:approve_on:1")
        approval._recover()
        assert approval._claim(OWNER) is None

        withdrawn, edited_first, forwarded, kept, disconnected = range(801120, 801125)
        for peer in (withdrawn, edited_first, forwarded, kept, disconnected):
            await first_reply(peer)
            await join(peer)
        assert "deleted_business_messages" in app._required_polling_update_types(app.dp)
        await incoming(forwarded, "нет", chat(forwarded).first_message_id + 1, forwarded=True)
        await incoming(forwarded, "нет 🙂", chat(forwarded).first_message_id + 2, quote_from=0)
        await incoming(forwarded, "Привіт 🙂\nнет", chat(forwarded).first_message_id + 3, quote_from=len("Привіт 🙂\n"))
        assert repo.begin_send(OWNER) is None and chat(forwarded).second_message_id is None
        edited_id = chat(edited_first).first_message_id + 1
        await incoming(edited_first, "нет", edited_id)
        await incoming(edited_first, "Так, є досвід", edited_id, edited=True)
        await send(edited_first)
        assert chat(edited_first).second_result == "yes" and api.calls[-1].text == repo.panel(OWNER)["yes_text"]

        await answer(withdrawn, "Нет, опыта нет")
        await deleted(withdrawn, chat(withdrawn).second_trigger_id, process=False)
        await accept(withdrawn)
        assert status(withdrawn) == ("pending", "queued")
        await drain()
        assert chat(withdrawn).approval_veto and approval._claim(OWNER) is None

        await answer(kept, "Ні")
        await deleted(kept, chat(kept).second_message_id + 10)
        await answer(disconnected, "Ні")
        repo.change(OWNER, "enabled", False)
        await accept(kept)
        assert status(kept) == ("approved", "accepted")
        repo.change(OWNER, "enabled", True)
        checking = approval._claim(OWNER)
        assert checking and checking[1] == disconnected
        with db.session() as s:
            revision = s.get(RecruitmentConnection, "personal").revision
        repo.report_connection_loss(OWNER, "personal", revision)
        assert not approval._authorize(OWNER, checking, None)
        assert not approval.approval_panel(OWNER)["observing"] and approval._claim(OWNER) is None
        tick()
        await feed(business_connection={
            "id": "personal", "user": user(OWNER), "user_chat_id": OWNER,
            "date": stamp - timedelta(days=2), "rights": {"can_reply": True}, "is_enabled": True,
        })
        repo.change(OWNER, "confirm", repo.panel(OWNER)["scope_token"])
        assert approval.approval_panel(OWNER)["observing"] and approval._claim(OWNER) is None
        repo.change(OWNER, "enabled", True)
        withdrawn_early = 801125
        tick()
        await first_reply(withdrawn_early)
        trigger = chat(withdrawn_early).first_message_id + 1
        await incoming(withdrawn_early, "Ні", trigger)
        await deleted(withdrawn_early, trigger)
        assert repo.begin_send(OWNER) is None and chat(withdrawn_early).status == "wait_second"
        beginner = 801126
        await first_reply(beginner)
        await join(beginner)
        await answer(beginner, "Я новачок")
        assert chat(beginner).second_result == "unclear" and approval._claim(OWNER) is None
        assert [call.user_id for call in api.calls if isinstance(call, ApproveChatJoinRequest)] == [
            good, gone, uncertain, kept,
        ]
        await asyncio.gather(*tuple(app._ADMIN_NOTIFICATION_BACKGROUND_TASKS))
        with db.session() as s:
            notice = s.scalar(select(db.AdminNotification).where(
                db.AdminNotification.category.like(f"team_group_request:{good}:%"),
            ))
            assert notice is not None and notice.status == "superseded"
    await bot.session.close()
    print("RECRUITMENT_APPROVAL_OK: bilingual replies, request delay, blacklist, corrections, manual reviews and recovery")


if __name__ == "__main__":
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
        fixture.scratch.cleanup()
