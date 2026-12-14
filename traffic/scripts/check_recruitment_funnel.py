"""Owner-only funnel and membership-checked reminders with a fake Telegram API."""

# ruff: noqa: E402 -- configure disposable fixtures before app imports.
from __future__ import annotations

import asyncio
from datetime import timedelta
import os
from pathlib import Path
import sys
from unittest.mock import AsyncMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import check_profile_autoresponder as fixture
from scripts.check_autoresponder_regressions import feed as callback
from scripts.check_rich_interface import CheckedRich, callbacks

from aiogram import Bot
from aiogram.exceptions import TelegramBadRequest, TelegramNotFound
from aiogram.methods import EditMessageText, GetChatMember, SendMessage
from aiogram.types import ChatMemberLeft, ChatMemberMember, Message, ReplyKeyboardMarkup, Update
from sqlalchemy import select

from autoresponder_models import ReplyAccount, ReplyConnection, ReplyProfile
from autoresponder_service import AUTOMATION
import group_guard
import recruitment_funnel as funnel
import recruitment_service as service
from recruitment_models import (
    RecruitmentChat, RecruitmentConnection, RecruitmentFollowupRule, RecruitmentMember, RecruitmentProgress,
    RecruitmentSettings, RecruitmentSource,
)


db, app = fixture.db, fixture.app
OWNER, OTHER = 999, 998
GROUP = -1007654321290
A, B, C, D, E, F, G, OUTSIDE = range(701001, 701009)


def user(uid):
    return {"id": uid, "is_bot": False, "first_name": f"Кандидат {uid}"}


class API(fixture.API):
    rich_mode = None

    async def make_request(self, bot, method, timeout=None):
        if self.rich_mode and getattr(method, "rich_message", None):
            self.calls.append(method)
            if self.rich_mode == "old":
                if method.__api_method__ == "sendRichMessage":
                    raise TelegramNotFound(method=method, message="Not Found")
                raise TelegramBadRequest(method=method, message="Message is not a rich message")
            return Message.model_validate({
                "message_id": getattr(method, "message_id", len(self.calls)), "date": fixture.now(),
                "chat": {"id": method.chat_id, "type": "private"}, "rich_message": {"blocks": []},
                "reply_markup": method.reply_markup,
            }, context={"bot": bot})
        if isinstance(method, GetChatMember):
            self.calls.append(method)
            return ChatMemberMember.model_validate({"status": "member", "user": user(method.user_id)})
        if isinstance(method, SendMessage) and isinstance(method.reply_markup, ReplyKeyboardMarkup):
            self.calls.append(method)
            return Message.model_validate({
                "message_id": len(self.calls), "date": fixture.now(), "text": method.text,
                "chat": {"id": method.chat_id, "type": "private"},
            }, context={"bot": bot})
        return await super().make_request(bot, method, timeout)


class RecruitmentRich(CheckedRich):
    tags = CheckedRich.tags | {"table", "tr", "th", "td"}

    def handle_starttag(self, tag, attrs):
        if tag in {"blockquote", "details", "table", "h2", "h3", "tg-button-row"}:
            assert "p" not in self.stack, (tag, self.stack)
        super().handle_starttag(tag, attrs)


async def check_presentation(bot, api, source_id):
    service.RECRUITMENT.repo.add_words(OWNER, "проверочная стоп-фраза")
    views = {
        "recruit:home": "<table compact",
        "recruit:connection": "<table compact",
        "recruit:replies": "<blockquote>",
        "recruit:preview:first_text:0": "<blockquote>",
        "recruit:edit:first_text": "<h2>",
        "recruit:sources:0:connected": "<table compact",
        "recruit:sources:0:all": "<table compact",
        "recruit:words:0": "<table compact",
        "recruit:history:0": "<tg-time",
        "recruit:funnel:30:all": "<table compact",
        f"recruit:funnel:30:{source_id}": "<tg-time",
        "recruit:funnel_sources:30:0": "<table compact",
        "recruit:funnel_help:30:all": "<h3>",
        "recruit:follow": "<table compact",
        "recruit:follow_senders": "<h3>",
        "recruit:preview:follow_text:0": "<blockquote>",
        "recruit:follow_history:0": "<tg-time",
    }
    for route, marker in views.items():
        await callback(bot, OWNER, route)
        plain = api.calls[-2]
        assert isinstance(plain, EditMessageText), route
        assert len(plain.text.encode("utf-16-le")) // 2 <= 4096
        assert all(len(row) <= 4 for row in plain.reply_markup.inline_keyboard), route
        api.rich_mode = "native"
        await callback(bot, OWNER, route)
        rich = api.calls[-2]
        rendered = rich.rich_message["html"]
        parsed = RecruitmentRich(rendered)
        assert marker in rendered, route
        assert "<tg-button" not in rendered and "<details>" not in rendered, route
        assert not parsed.callbacks, route
        rich_callbacks = list(callbacks(rich.reply_markup))
        assert len(rich_callbacks) == len(set(rich_callbacks)), route
        assert set(rich_callbacks) == callbacks(plain.reply_markup), route
        if route in ("recruit:history:0", "recruit:follow_history:0"):
            assert "Юзернейм:" in rendered and "Траффер:" in rendered, route
            assert not any(
                btn.copy_text is not None
                for row in rich.reply_markup.inline_keyboard
                for btn in row
            ), route
        api.rich_mode = None
    api.rich_mode = "old"
    await callback(bot, OWNER, "recruit:funnel:30:all")
    assert isinstance(api.calls[-2], EditMessageText) and "Воронка набора" in api.calls[-2].text
    api.rich_mode = None


def member(uid):
    with db.session() as s:
        return s.get(RecruitmentMember, (OWNER, GROUP, uid))


async def checks():
    api = API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    start = fixture.now().replace(microsecond=0)
    clock = [start]
    updates = 25

    async def feed(**payload):
        nonlocal updates
        updates += 1
        await app.dp.feed_update(bot, Update.model_validate(
            {"update_id": updates, **payload}, context={"bot": bot},
        ))

    async def group_update(uid, before, after):
        await feed(chat_member={
            "chat": {"id": GROUP, "type": "supergroup", "title": "Команда <тест>"},
            "from": user(OWNER), "date": clock[0],
            "old_chat_member": {"status": before, "user": user(uid)},
            "new_chat_member": {"status": after, "user": user(uid)},
        })

    with db.session() as s, s.begin():
        source = db.Worker(tg_id=710001, display_name="Вася & Ко", is_approved=True)
        people = {uid: db.Worker(tg_id=uid, display_name=f"Кандидат {uid}", is_approved=True)
                  for uid in (A, B, C, D, E, F, G)}
        s.add_all([db.Worker(tg_id=OWNER, display_name="Owner", is_approved=True), source, *people.values()])
        s.flush()
        source_id = source.id
        s.add(db.TeamGroupConfig(id=1, chat_id=GROUP, title="Команда <тест>", enabled=True, updated_at=start))
        s.add(RecruitmentSettings(owner_id=OWNER, connection_id="owner",
                                  confirmed_at=start - timedelta(days=60)))
        s.add(RecruitmentConnection(id="owner", owner_id=OWNER, owner_chat_id=OWNER,
                                    enabled=True, can_reply=True, manual_seen=True,
                                    created_at=start - timedelta(days=60)))
        offer = db.Offer(title="Test", description="Test", channel_id=-1008654321270, is_open=True)
        s.add(offer)
        s.flush()
        for uid, age in ((A, .05), (B, .1), (C, .2), (D, 3), (E, 45), (F, 3), (G, .3)):
            contacted = start - timedelta(days=age)
            s.add(RecruitmentChat(
                owner_id=OWNER, peer_id=uid, connection_id="owner", name=f"Кандидат {uid}",
                first_incoming_at=contacted, last_incoming_at=contacted, changed_at=contacted,
                source_worker_id=None if uid == G else source_id,
                source_worker=None if uid == G else source.display_name,
            ))
        s.add(db.Lead(offer_id=offer.id, worker_id=people[A].id, user_tg_id=855001,
                      invited_by_link="https://t.me/+active", created_at=start - timedelta(minutes=1)))
        s.add(db.OfferWorkerFinalLead(
            offer_id=offer.id, worker_id=people[E].id, source_lead_id=9901, user_tg_id=855002,
            created_at=start - timedelta(days=40), invited_by_link="https://t.me/+old",
        ))
        s.add(ReplyAccount(tg_id=889001, worker_id=people[A].id, active_connection_id="traffic_A"))
        s.add(ReplyConnection(id="traffic_A", account_id=889001, enabled=True, can_reply=True,
                              created_at=start - timedelta(minutes=1)))
        s.flush()
        s.add(ReplyProfile(worker_id=people[A].id, active_account_id=889001, button_url="https://t.me/+test"))
        s.flush()
        for uid, stamp in ((A, start), (E, start - timedelta(days=42))):
            funnel.remember_progress_tx(s, OWNER, uid, "started_at", stamp, bot_id=bot.id)
        funnel.remember_progress_tx(s, OWNER, A, "bridge_at", start)
        funnel.remember_progress_tx(s, OWNER, E, "bridge_at", start - timedelta(days=42))
    group_guard._invalidate_config_cache()

    with (patch.object(service.CFG, "ADMIN_IDS", [OWNER, OTHER]),
          patch.object(service.CFG, "RECRUITMENT_OWNER_ID", OWNER),
          patch.object(funnel, "now", side_effect=lambda: clock[0]),
          patch.object(service, "now", side_effect=lambda: clock[0]),
          patch.object(app, "bot", bot),
          patch("group_leave.handle_leave_event", new=AsyncMock(return_value=True))):
        settings = funnel.followup_panel(OWNER)
        assert not settings["enabled"] and settings["delay_minutes"] == 600 and settings["text"] == "Как успехи?"
        funnel.record_membership(OWNER, GROUP, E, start - timedelta(days=44), 1, True)
        assert member(E).status is None
        AUTOMATION.repo.change(A, "enabled", True)
        AUTOMATION.repo.change(A, "enabled", False)
        await feed(message={
            "chat": {"id": D, "type": "private"}, "from": user(D),
            "message_id": 301, "date": clock[0] - timedelta(minutes=1), "text": "/start",
        })
        funnel.change_followup(OWNER, "enabled", True)
        for uid in (A, B, C, D, F, OUTSIDE):
            await group_update(uid, "left", "member")
        await group_update(C, "member", "left")
        await feed(message={
            "chat": {"id": GROUP, "type": "supergroup", "title": "Команда <тест>"},
            "from": user(A), "message_id": 51, "date": clock[0], "text": "Пишу только в группе",
        })
        await feed(business_message={
            "chat": {"id": B, "type": "private"},
            "from": user(B), "message_id": 52, "date": clock[0], "text": "Написал тебе в личку",
            "business_connection_id": "owner",
        })
        assert funnel.claim_followup(OWNER) is None
        clock[0] += timedelta(hours=10)

        stats = funnel.funnel(OWNER, 0)
        assert {key: stats[key] for key in (
            "written", "joined", "present", "left", "started", "first_lead", "active", "auto", "bridge", "both",
        )} == {"written": 7, "joined": 6, "present": 5, "left": 1, "started": 3,
               "first_lead": 2, "active": 1, "auto": 1, "bridge": 2, "both": 1}, stats
        assert funnel.funnel(OWNER, 30)["written"] == 6
        assert funnel.funnel(OWNER, 0, source_id)["written"] == 6
        assert funnel.funnel(OWNER, 0, 0)["written"] == 1
        assert stats["joined_started"] == 2 and stats["started_lead"] == 1, stats
        await feed(message={
            "chat": {"id": D, "type": "private"}, "from": user(D),
            "message_id": 302, "date": clock[0], "text": "/start",
        })
        assert funnel.funnel(OWNER, 0)["joined_started"] == 3, "A later /start after joining must count"
        ranked = {row["source"]: row for row in funnel.funnel(OWNER, 0, by_source=True)}
        assert ranked[source_id]["active"] == 1 and ranked[0]["written"] == 1

        for route in ("recruit:funnel:30:all", "recruit:funnel_sources:30:0", "recruit:follow"):
            await callback(bot, OTHER, route)
            assert api.calls[-1].show_alert
            await callback(bot, OWNER, route)
            panel = api.calls[-2]
            assert isinstance(panel, EditMessageText) and len(panel.text) < 4096
            assert all(len(button.callback_data.encode()) <= 64 and len(button.text) <= 60
                       for row in panel.reply_markup.inline_keyboard for button in row)

        while job := funnel.claim_followup(OWNER):
            await funnel._send_followup(bot, OWNER, job, "main_stats_bot", service.Pacer())
        sent = [call for call in api.calls if isinstance(call, SendMessage) and call.text == "Как успехи?"]
        assert [(call.chat_id, call.business_connection_id) for call in sent] == [(A, "owner"), (D, None)]
        assert not any(isinstance(call, GetChatMember) and call.user_id == OUTSIDE for call in api.calls)
        assert member(B).outcome == "messaged" and member(C).outcome == "left"
        assert member(F).outcome == "unreachable" and member(OUTSIDE).outcome == "outside"
        assert member(E).status is None

        # A stale membership event and a rejoin cannot revive a successful send.
        await group_update(A, "member", "left")
        await group_update(A, "left", "member")
        funnel.record_membership(OWNER, GROUP, A, start, 1, False)
        assert member(A).present and member(A).status == "sent"
        assert funnel.funnel(OWNER, 0)["left"] == 2

        # Recheck membership and owner activity after a job was claimed.
        await group_update(G, "left", "member")
        clock[0] += timedelta(hours=10)
        job = funnel.claim_followup(OWNER)
        assert job and job[1] == G
        await group_update(G, "member", "left")
        assert funnel.authorize_followup(OWNER, job, bot.id, "main_stats_bot", send=True) is None
        assert member(G).outcome == "left"

        funnel.change_followup(OWNER, "delay_minutes", 1)
        with db.session() as s, s.begin():
            s.get(RecruitmentChat, (OWNER, G)).last_incoming_at = clock[0] - timedelta(minutes=1)
            funnel.remember_progress_tx(s, OWNER, G, "started_at", clock[0], bot_id=bot.id)
        await group_update(G, "left", "member")
        clock[0] += timedelta(minutes=1)
        job = funnel.claim_followup(OWNER)
        assert job and job[1] == G
        original_send = bot.send_message

        async def reject_personal(*args, **kwargs):
            if kwargs.get("business_connection_id"):
                raise TelegramNotFound(SendMessage(chat_id=G, text="test"), "Not Found: ACCESS_DENIED")
            return await original_send(*args, **kwargs)

        with patch.object(bot, "send_message", side_effect=reject_personal):
            await funnel._send_followup(bot, OWNER, job, "main_stats_bot", service.Pacer())
        assert member(G).status == "sent" and member(G).outcome == "bot"
        assert not service.RECRUITMENT.repo.panel(OWNER)["can_reply"]

        # Restarts and rule changes never turn a prepared send into a duplicate.
        await group_update(B, "member", "left")
        await group_update(B, "left", "member")
        clock[0] += timedelta(minutes=1)
        job = funnel.claim_followup(OWNER)
        assert job and job[1] == B
        funnel.recover_followups(OWNER)
        recovered = funnel.claim_followup(OWNER)
        assert recovered and recovered[1] == B and recovered != job
        funnel.change_followup(OWNER, "enabled", False)
        funnel.change_followup(OWNER, "enabled", True)
        assert funnel.claim_followup(OWNER) is None and member(B).outcome == "off"

        with db.session() as s, s.begin():
            funnel.remember_progress_tx(s, OWNER, B, "started_at", clock[0], bot_id=bot.id)
        await group_update(B, "member", "left")
        await group_update(B, "left", "member")
        clock[0] += timedelta(minutes=1)
        started_check = asyncio.Event()

        async def checking_member(chat_id, peer, **kwargs):
            assert chat_id == GROUP and peer == B
            started_check.set()
            await feed(business_message={
                "chat": {"id": B, "type": "private"}, "from": user(B),
                "message_id": 53, "date": clock[0], "text": "Написал при проверке группы",
                "business_connection_id": "owner",
            })
            return ChatMemberMember.model_validate({"status": "member", "user": user(B)})

        with patch.object(bot, "get_chat_member", side_effect=checking_member):
            worker = asyncio.create_task(funnel.run_followups(bot, OWNER))
            try:
                await asyncio.wait_for(started_check.wait(), timeout=8)
                async with asyncio.timeout(8):
                    while member(B).outcome != "messaged":
                        await asyncio.sleep(0.05)
            finally:
                worker.cancel()
                await asyncio.gather(worker, return_exceptions=True)
        assert not any(isinstance(call, SendMessage) and call.chat_id == B for call in api.calls)

        # A delayed update from before the rule was enabled counts as a
        # membership fact but must not schedule an unsolicited message.
        old_join = clock[0] - timedelta(days=1)
        funnel.record_membership(OWNER, GROUP, 801002, old_join, 504, True)
        assert member(801002).present and member(801002).status is None

        # A new join for someone we still considered present advances the
        # watermark. A late leave from the previous stay preserves that join.
        with db.session() as s, s.begin():
            funnel.remember_progress_tx(s, OWNER, F, "started_at", clock[0], bot_id=bot.id)
        await group_update(F, "left", "member")
        new_due = service.utc(member(F).due_at)
        funnel.record_membership(OWNER, GROUP, F, clock[0] - timedelta(seconds=2), 503, False)
        assert member(F).present and service.utc(member(F).due_at) == new_due
        clock[0] += timedelta(minutes=1)
        previously_present = funnel.funnel(OWNER, 0)["present"]
        with db.session() as s, s.begin():
            s.add(db.TeamGroupLeave(group_id=GROUP, user_tg_id=F, left_at=clock[0] - timedelta(seconds=1)))
        assert funnel.funnel(OWNER, 0)["present"] == previously_present - 1
        job = funnel.claim_followup(OWNER)
        assert job and job[1] == F
        assert funnel.authorize_followup(OWNER, job, bot.id, "main_stats_bot") is None
        assert member(F).outcome == "left"
        await group_update(F, "left", "member")
        clock[0] += timedelta(minutes=1)
        job = funnel.claim_followup(OWNER)
        assert job and job[1] == F
        with patch.object(bot, "get_chat_member", new=AsyncMock(return_value=ChatMemberLeft.model_validate(
            {"status": "left", "user": user(F)},
        ))):
            await funnel._send_followup(bot, OWNER, job, "main_stats_bot", service.Pacer())
        assert member(F).outcome == "left" and not member(F).present

        # A rate-limit response to an in-flight send after a leave/rejoin
        # must respect the full delay for the new stay.
        with db.session() as s, s.begin():
            funnel.remember_progress_tx(s, OWNER, C, "started_at", clock[0], bot_id=bot.id)
        await group_update(C, "left", "member")
        clock[0] += timedelta(minutes=1)
        job = funnel.claim_followup(OWNER)
        assert job and job[1] == C
        assert funnel.authorize_followup(OWNER, job, bot.id, "main_stats_bot", send=True)
        await group_update(C, "member", "left")
        await group_update(C, "left", "member")
        funnel.finish_followup(OWNER, job, "queued", "rate", wait=1)
        clock[0] += timedelta(seconds=1)
        assert funnel.claim_followup(OWNER) is None
        clock[0] += timedelta(seconds=59)
        job = funnel.claim_followup(OWNER)
        assert job and job[1] == C
        with db.session() as s, s.begin():
            s.get(RecruitmentConnection, "owner").enabled = False
        assert funnel.authorize_followup(OWNER, job, bot.id, "main_stats_bot", send=True) is None
        assert member(C).outcome == "unknown_silence"

        # Membership facts before the first join, or in the same second with
        # an earlier update, are not exits from the current stay.
        early = 801003
        joined = clock[0] - timedelta(minutes=5)
        with db.session() as s, s.begin():
            s.add(RecruitmentChat(owner_id=OWNER, peer_id=early, connection_id="owner", name="Ранний",
                                  first_incoming_at=joined - timedelta(hours=2),
                                  last_incoming_at=joined - timedelta(hours=2), changed_at=joined))
        before = funnel.funnel(OWNER, 0)
        funnel.record_membership(OWNER, GROUP, early, joined, 9950, True)
        funnel.record_membership(OWNER, GROUP, early, joined - timedelta(minutes=30), 9940, False)
        with db.session() as s, s.begin():
            s.add(db.TeamGroupLeave(group_id=GROUP, user_tg_id=early, left_at=joined - timedelta(hours=1),
                                    left_update_id=9900))
            s.add(db.TeamGroupLeave(group_id=GROUP, user_tg_id=early, left_at=joined, left_update_id=9949))
        after = funnel.funnel(OWNER, 0)
        assert (after["written"], after["joined"], after["present"], after["left"]) == (
            before["written"], before["joined"] + 1, before["present"] + 1, before["left"]), (before, after)
        with db.session() as s, s.begin():
            s.add(db.TeamGroupLeave(group_id=GROUP, user_tg_id=early, left_at=joined, left_update_id=9951))
        after = funnel.funnel(OWNER, 0)
        assert after["present"] == before["present"] and after["left"] == before["left"] + 1, (before, after)

        # BUSINESS_CONNECTION_INVALID disables the connection; a stale
        # revision cannot change a newer connection state.
        with db.session() as s, s.begin():
            connection = s.get(RecruitmentConnection, "owner")
            connection.enabled, connection.can_reply = True, True
            revision = connection.revision
        service.RECRUITMENT.repo.report_connection_loss(OWNER, "owner", revision - 1, invalid=True)
        with db.session() as s:
            assert s.get(RecruitmentConnection, "owner").enabled
        service.RECRUITMENT.repo.report_connection_loss(OWNER, "owner", revision, invalid=True)
        with db.session() as s:
            connection = s.get(RecruitmentConnection, "owner")
            assert not connection.enabled and not connection.can_reply and connection.revision == revision + 1
        panel = service.RECRUITMENT.repo.panel(OWNER)
        assert not panel["enabled"] and not panel["connected"] and panel["activation_issue"]

        await callback(bot, OWNER, "recruit:follow_history:0")
        assert any(isinstance(call, EditMessageText) and "История напоминаний" in call.text for call in api.calls)
        with db.session() as s:
            assert not s.scalar(select(db.MembershipEvent.id).where(db.MembershipEvent.channel_id == GROUP))

        before = funnel.funnel(OWNER, 0)
        same_second = 801104
        joined_at = clock[0]
        with db.session() as s, s.begin():
            s.get(RecruitmentConnection, "owner").enabled = True
        await group_update(same_second, "left", "member")
        await feed(business_message={
            "chat": {"id": same_second, "type": "private"}, "from": user(same_second),
            "message_id": 1, "date": joined_at, "text": "Привет", "business_connection_id": "owner",
        })
        inbox = service.RECRUITMENT.repo
        while event_id := inbox.claim_inbox(OWNER):
            await service.RECRUITMENT._process_inbox(bot, OWNER, event_id)
        await feed(message={
            "chat": {"id": same_second, "type": "private"}, "from": user(same_second),
            "message_id": 2, "date": joined_at, "text": "/start@anotherbot",
        })
        clock[0] += timedelta(minutes=1)
        while job := funnel.claim_followup(OWNER):
            assert funnel.authorize_followup(OWNER, job, bot.id, "main_stats_bot") is None
        assert member(same_second).outcome == "messaged"
        assert funnel.funnel(OWNER, 0)["started"] == before["started"]

        renamed = 801105
        with db.session() as s, s.begin():
            s.add(RecruitmentChat(owner_id=OWNER, peer_id=renamed, connection_id="owner", username="old_name",
                                  first_incoming_at=clock[0], last_incoming_at=clock[0], changed_at=clock[0]))
            s.add(db.GreetingBlacklistUsername(username="blocked_renamed"))
            s.get(RecruitmentConnection, "owner").can_reply = True
        await group_update(renamed, "left", "member")
        clock[0] += timedelta(minutes=1)
        job = funnel.claim_followup(OWNER)
        assert job and job[1] == renamed
        start = len(api.calls)
        with patch.object(bot, "get_chat_member", new=AsyncMock(return_value=ChatMemberMember.model_validate(
            {"status": "member", "user": {**user(renamed), "username": "blocked_renamed"}},
        ))):
            await funnel._send_followup(bot, OWNER, job, "main_stats_bot", service.Pacer())
        outcome = member(renamed)
        assert (outcome.status, outcome.outcome) == ("skipped", "blacklist")
        assert not any(isinstance(call, SendMessage) and call.chat_id == renamed for call in api.calls[start:])
        await check_presentation(bot, api, source_id)
    await bot.session.close()
    print("RECRUITMENT_FUNNEL_OK: cohorts, source, live and archived leads, mobile UI, owner silence, delivery")


def check_migration():
    stamp = fixture.now()
    with db.session() as s, s.begin():
        worker = db.Worker(tg_id=556, is_approved=True)
        s.add(worker)
        s.flush()
        worker_id = worker.id
        s.add(RecruitmentSource(owner_id=444, worker_id=worker_id))
        s.add(RecruitmentProgress(owner_id=444, peer_id=555, started_at=stamp))
        s.add(RecruitmentFollowupRule(owner_id=444, enabled=True))
        s.add(RecruitmentMember(owner_id=444, group_id=GROUP, peer_id=555, event_at=stamp,
                                present=True, status="queued", due_at=stamp, joined_at=stamp))
        s.add(RecruitmentChat(owner_id=444, peer_id=555, connection_id="old", changed_at=stamp,
                              second_message_id=123, status="done"))
        s.add(db.TeamGroupJoinRequest(group_id=GROUP, user_tg_id=555, status="pending",
                                      requested_at=stamp, changed_at=stamp))
    with db.engine.begin() as connection:
        connection.exec_driver_sql("ALTER TABLE recruitment_progress DROP COLUMN latest_started_at")
        connection.exec_driver_sql("ALTER TABLE recruitment_followup_rules DROP COLUMN enabled_at")
        connection.exec_driver_sql("ALTER TABLE recruitment_members DROP COLUMN followup_updated_at")
        connection.exec_driver_sql("ALTER TABLE recruitment_sources DROP COLUMN excluded")
        connection.exec_driver_sql("DROP INDEX idx_team_group_requests_auto")
        for column in ("last_incoming_message_id", "second_trigger_id", "second_result", "approval_veto"):
            connection.exec_driver_sql(f"ALTER TABLE recruitment_chats DROP COLUMN {column}")
        for column in ("request_username", "auto_state", "auto_retry_at", "auto_attempts"):
            connection.exec_driver_sql(f"ALTER TABLE team_group_join_requests DROP COLUMN {column}")
    db._migrate_recruitment_funnel_columns()
    db._migrate_recruitment_funnel_columns()
    with db.session() as s:
        progress = s.get(RecruitmentProgress, (444, 555))
        assert progress.latest_started_at == progress.started_at
        assert s.get(RecruitmentFollowupRule, 444).enabled_at is not None
        assert s.get(RecruitmentMember, (444, GROUP, 555)).status == "queued"
        assert not s.get(RecruitmentSource, (444, worker_id)).excluded
        old_chat = s.get(RecruitmentChat, (444, 555))
        assert old_chat.second_message_id == 123 and old_chat.second_result is None and not old_chat.approval_veto
        assert old_chat.last_incoming_message_id is None
        old_request = s.get(db.TeamGroupJoinRequest, (GROUP, 555))
        assert old_request.status == "pending" and old_request.auto_state is None and old_request.auto_attempts == 0


if __name__ == "__main__":
    async def run():
        try:
            await checks()
        finally:
            await db.async_engine.dispose()

    try:
        db.ensure_schema()
        check_migration()
        with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop if sys.platform == "win32" else None) as runner:
            runner.run(run())
    finally:
        db.engine.dispose()
        fixture.scratch.cleanup()
