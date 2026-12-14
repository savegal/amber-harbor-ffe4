"""Recruitment on a disposable database with a fake Telegram API."""

# ruff: noqa: E402 -- fixture configuration precedes app imports.
from __future__ import annotations

import asyncio
from datetime import timedelta
import os
from pathlib import Path
import sys
from unittest.mock import patch
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import check_profile_autoresponder as fixture
from scripts.check_autoresponder_regressions import feed as callback
from aiogram import Bot
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramNetworkError, TelegramNotFound
from aiogram.methods import (
    AnswerCallbackQuery, EditMessageText, GetBusinessConnection, ReadBusinessMessage, SendChatAction, SendMessage,
)
from aiogram.types import BusinessConnection, Update
from sqlalchemy import func, select

from autoresponder_models import ReplyAccount, ReplyConnection, ReplyContact, ReplyDelivery, ReplyInbox, ReplyJob, ReplyProfile
from autoresponder_service import AUTOMATION
from recruitment_models import RecruitmentChat, RecruitmentConnection, RecruitmentInbox, RecruitmentNotice
import recruitment_service as service


OWNER, OTHER_ADMIN = 999, 998
WORKERS, ACCOUNTS = (892001, 892002), (893001, 893002)
db, app = fixture.db, fixture.app
engine = service.RECRUITMENT
repo = engine.repo


def seed_reply(worker_id, account_id, peer, stamp, *, complete=True):
    job_id = uuid4().hex
    with db.session() as s, s.begin():
        s.add(ReplyJob(
            id=job_id, worker_id=worker_id, account_id=account_id,
            connection_id="source", peer_id=peer, incoming_id=1,
            revision=0, settings="{}", status="sent" if complete else "failed",
            reply_step=1, due_at=stamp, available_at=stamp, created_at=stamp,
        ))
        s.flush()
        s.add(ReplyDelivery(
            id=uuid4().hex, job_id=job_id, worker_id=worker_id, status="sent",
            part="url" if complete else "text", created_at=stamp, message_id=42,
        ))


def chat(peer):
    with db.session() as s:
        return s.get(RecruitmentChat, (OWNER, peer))


def notices():
    with db.session() as s:
        return list(s.scalars(select(RecruitmentNotice.text)))


async def checks():
    api = fixture.API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    clock = [fixture.now().replace(microsecond=0)]
    serial = 0

    def tick(seconds=1):
        clock[0] += timedelta(seconds=seconds)

    def remote(account, connection_id, *, reply=True):
        return BusinessConnection.model_validate({
            "id": connection_id, "user": dict(id=account, is_bot=False, first_name="Account"),
            "user_chat_id": account, "date": clock[0], "is_enabled": True, "rights": {"can_reply": reply},
        })

    async def deliver(**event):
        nonlocal serial
        serial += 1
        await app.dp.feed_update(bot, Update.model_validate(dict(update_id=serial, **event), context={"bot": bot}))

    async def drain():
        for _ in range(25):
            event_id = repo.claim_inbox(OWNER)
            if event_id is None:
                return
            await engine._process_inbox(bot, OWNER, event_id)
        raise AssertionError("Recruitment inbox did not drain")

    async def incoming(peer, body, message_id=1, *, sender=None, edited=False, conn="owner", outbound_bot=False,
                       reply_to=None, process=True, preview=None):
        message = dict(
            message_id=message_id, text=body, date=clock[0], business_connection_id=conn,
            chat=dict(id=peer, type="private"),
            from_user=dict(id=sender or peer, is_bot=False, first_name="<Имя>", username="candidate"),
        )
        if outbound_bot:
            message["sender_business_bot"] = dict(id=bot.id, is_bot=True, first_name="Bot")
        if preview is not None:
            message["link_preview_options"] = preview
        if reply_to is not None:
            message["reply_to_message"] = dict(
                message_id=reply_to, date=clock[0], chat=message["chat"],
                from_user=dict(id=OWNER, is_bot=False, first_name="Owner"),
            )
        await deliver(**{("edited_business_message" if edited else "business_message"): message})
        if process:
            await drain()

    def begin(peer):
        request = repo.begin_send(OWNER)
        assert request and request["peer"] == peer, request
        return request

    def sent(request, message_id=20):
        repo.finish_send(request, "sent", sent=fixture.Message.model_validate(
            dict(message_id=message_id, date=clock[0], chat=dict(id=request["peer"], type="private"))
        ))

    with db.session() as s, s.begin():
        owners = [db.Worker(tg_id=uid, display_name="Owner", is_approved=True) for uid in (OWNER, OTHER_ADMIN)]
        traffers = [db.Worker(tg_id=uid, display_name=f"Traffer {i}", is_approved=True)
                    for i, uid in enumerate(WORKERS)]
        traffers[0].display_name = "Вася Траффер"
        s.add_all(owners + traffers)
        s.flush()
        s.add(db.TeamLeadRole(worker_id=traffers[1].id, is_active=True,
                             appointed_by_tg_id=OWNER, updated_by_tg_id=OWNER))
        workers = [worker.id for worker in traffers]
        for worker_id, account_id in zip(workers, ACCOUNTS):
            s.add(ReplyAccount(tg_id=account_id, worker_id=worker_id, username=f"work_{account_id}",
                               active_connection_id="bound-source" if worker_id == workers[0] else None))
        s.flush()
        s.add(ReplyConnection(id="bound-source", account_id=ACCOUNTS[0], enabled=True, can_reply=True,
                              created_at=clock[0]))
        s.add(ReplyProfile(worker_id=workers[0], active_account_id=ACCOUNTS[0], enabled=False))
        s.add(ReplyAccount(tg_id=OTHER_ADMIN, active_connection_id="saved-owner"))
        s.flush()
        s.add(ReplyConnection(id="saved-owner", account_id=OTHER_ADMIN, enabled=True, created_at=clock[0]))

    with (patch.object(service, "now", side_effect=lambda: clock[0]),
          patch.object(service.CFG, "ADMIN_IDS", [OWNER, OTHER_ADMIN]),
          patch.object(service.CFG, "RECRUITMENT_OWNER_ID", OWNER)):
        for uid in (OWNER, OTHER_ADMIN, WORKERS[1]):
            with db.session() as s:
                worker = s.scalar(select(db.Worker).where(db.Worker.tg_id == uid))
                _, markup = app._main_menu_view(worker)
            shown = any(btn.callback_data == "recruit:home" for row in markup.inline_keyboard for btn in row)
            assert shown == (uid == OWNER)
            await callback(bot, uid, "recruit:home")
            assert isinstance(api.calls[-1], AnswerCallbackQuery)
            assert bool(api.calls[-1].show_alert) == (uid != OWNER)
        assert repo.panel(OWNER)["delay"] == 60
        assert "nqjgwn68Jj4zYjJi" in repo.panel(OWNER)["first_text"]
        assert not repo.panel(OWNER)["enabled"]
        rows, _, total = repo.sources(OWNER, 0)
        assert total == 1 and rows[0]["id"] == workers[0] and rows[0]["enabled"]
        rows, _, total = repo.sources(OWNER, 0, connected_only=False)
        assert total == 2 and all(row["enabled"] for row in rows)
        second_source = f"recruit:source:{workers[1]}:"
        await callback(bot, OWNER, "recruit:sources:0:connected")
        assert not any(b.callback_data and b.callback_data.startswith(second_source)
                       for row in api.calls[-2].reply_markup.inline_keyboard for b in row)
        await callback(bot, OWNER, "recruit:sources:0:all")
        assert any(b.callback_data and b.callback_data.startswith(second_source)
                   for row in api.calls[-2].reply_markup.inline_keyboard for b in row)
        await callback(bot, OWNER, f"recruit:source:{workers[1]}:0:0")
        rows, _, _ = repo.sources(OWNER, 0, connected_only=False)
        assert not next(row for row in rows if row["id"] == workers[1])["enabled"]
        for query in ("вАСЯ", str(WORKERS[0])):
            rows, page, total = repo.sources(OWNER, 0, query)
            assert (page, total) == (0, 1) and rows[0]["id"] == workers[0]

        await callback(bot, OWNER, "recruit:edit:words")
        await deliver(message={
            "message_id": 101, "text": "тестовая фраза", "date": clock[0],
            "chat": {"id": OWNER, "type": "private"},
            "from": {"id": OWNER, "is_bot": False, "first_name": "Owner"},
        })
        await callback(bot, OWNER, "recruit:words:0")
        assert any(isinstance(call, EditMessageText) and "⊘ <b>Стоп-слова" in call.text for call in api.calls)
        seeded_count = len(service.STOP_WORDS)
        assert repo.words(OWNER, 0)[2] == seeded_count + 1
        await callback(bot, OWNER, f"recruit:remove:{service.word_ref('тестовая фраза')}:0")
        assert repo.words(OWNER, 0)[2] == seeded_count
        long_rule = "абв " * 10 + "уникальный конец"
        repo.add_words(OWNER, long_rule)
        await callback(bot, OWNER, "recruit:words:0")
        assert isinstance(api.calls[-2], EditMessageText) and long_rule in api.calls[-2].text
        repo.remove_word(OWNER, service.word_ref(long_rule))

        with patch.object(service.CFG, "RECRUITMENT_OWNER_ID", OTHER_ADMIN):
            api.connections["saved-owner"] = remote(OTHER_ADMIN, "saved-owner")
            start = len(api.calls)
            await callback(bot, OTHER_ADMIN, "recruit:connection:refresh")
            assert any(isinstance(call, GetBusinessConnection) for call in api.calls[start:])
            recovered = repo.panel(OTHER_ADMIN)
            assert recovered["connected"] and recovered["can_reply"] and not recovered["confirmed"]

        await callback(bot, OWNER, "recruit:enabled:1")
        assert "Настройки → Автоматизация чатов" in api.calls[-2].text
        api.connections["owner"] = remote(OWNER, "owner", reply=False)
        await incoming(800000, "+")
        assert repo.panel(OWNER)["connected"] and not repo.panel(OWNER)["can_reply"]
        await callback(bot, OWNER, "recruit:enabled:1")
        assert "Разреши боту отвечать" in api.calls[-2].text and not repo.panel(OWNER)["enabled"]

        tick()
        api.connections["owner"] = remote(OWNER, "owner")
        await deliver(business_connection=api.connections["owner"])
        await callback(bot, OWNER, "recruit:enabled:1")
        assert "подтверди выбор здесь" in api.calls[-2].text
        original_scope = repo.panel(OWNER)["scope_token"]
        await callback(bot, OWNER, f"recruit:confirm:{original_scope}")
        await callback(bot, OWNER, "recruit:enabled:1")
        assert repo.panel(OWNER)["enabled"] and not repo.panel(OWNER)["manual_seen"]
        tick()
        await incoming(800000, "Проверка", 10, sender=OWNER)
        assert repo.panel(OWNER)["manual_seen"]
        start = len(api.calls)
        await callback(bot, OWNER, "recruit:connection:refresh")
        assert any(isinstance(call, GetBusinessConnection) for call in api.calls[start:])
        assert repo.panel(OWNER)["enabled"] and repo.panel(OWNER)["manual_seen"]
        assert repo.panel(OWNER)["scope_token"] == original_scope
        method = GetBusinessConnection(business_connection_id="owner")
        with patch.object(bot, "get_business_connection", side_effect=TelegramNetworkError(method, "Offline")):
            await callback(bot, OWNER, "recruit:connection:refresh")
        assert "Не удалось проверить" in api.calls[-2].text
        assert repo.panel(OWNER)["enabled"]
        await callback(bot, OWNER, f"recruit:source:{workers[0]}:1:0")
        assert repo.panel(OWNER)["enabled"]
        await callback(bot, OWNER, "recruit:replies")
        assert any((getattr(call, "text", None) or "").startswith("◷ <b>Ответы") for call in api.calls)

        for peer in (800001, 800002, 800003, 800004, 800005, 800006, 800007, 800008, 800009, 800010):
            seed_reply(workers[0], ACCOUNTS[0], peer, clock[0] - timedelta(hours=1))
        seed_reply(workers[1], ACCOUNTS[1], 800001, clock[0] - timedelta(minutes=10))
        seed_reply(workers[1], ACCOUNTS[1], 800011, clock[0] - timedelta(minutes=2))
        seed_reply(workers[0], ACCOUNTS[0], 800012, clock[0] - timedelta(minutes=2), complete=False)
        seed_reply(workers[0], ACCOUNTS[0], 800015, clock[0] - timedelta(minutes=3))
        seed_reply(workers[1], ACCOUNTS[1], 800015, clock[0] - timedelta(minutes=1))
        late_source, switched_source = 800023, 800024
        seed_reply(workers[0], ACCOUNTS[0], switched_source, clock[0] - timedelta(seconds=1))
        repo.set_source(OWNER, workers[1], True)
        await incoming(late_source, "+")
        await incoming(switched_source, "+")
        tick()
        for candidate in (late_source, switched_source):
            seed_reply(workers[1], ACCOUNTS[1], candidate, clock[0])
        tick()
        await incoming(late_source, "Есть новости?", 2)
        await incoming(switched_source, "Есть новости?", 2)
        assert chat(late_source).status == "silent" and chat(late_source).source_worker_id is None
        tick(58)
        request = begin(switched_source)
        assert chat(switched_source).source_worker_id == workers[0]
        sent(request)
        repo.set_source(OWNER, workers[1], False)

        probe = 800022
        seed_reply(workers[1], ACCOUNTS[1], probe, clock[0] - timedelta(minutes=1))
        repo.set_source(OWNER, workers[1], True)
        await incoming(probe, "+")
        assert chat(probe).status == "first_pending" and chat(probe).source_worker_id == workers[1]
        await incoming(probe, "Подхватил вручную", 2, sender=OWNER)
        repo.set_source(OWNER, workers[1], False)

        await incoming(800001, "+")
        await incoming(800001, "+")
        assert chat(800001).source_worker_id == workers[0]
        tick(59)
        assert repo.begin_send(OWNER) is None
        await incoming(800001, "Есть опыт", 2)  # Before the first reply, never a second-stage match.
        tick()
        request = begin(800001)
        assert request["text"] == repo.panel(OWNER)["first_text"]
        sent(request)
        await incoming(800001, request["text"], 20, sender=OWNER, outbound_bot=True)
        assert chat(800001).status == "wait_second"
        tick(4 * 86400)
        await incoming(800001, "Нет, но да", 22)
        await incoming(800001, "Привет", 23)
        assert repo.begin_send(OWNER) is None
        repo.set_source(OWNER, workers[1], True)
        await incoming(800001, "Да, есть опыт", 24, reply_to=20)
        request = begin(800001)
        assert chat(800001).source_worker_id == workers[0], "Second stage must keep the original source"
        assert not request["first"] and request["text"] == repo.panel(OWNER)["yes_text"]
        sent(request, 25)
        repo.set_source(OWNER, workers[1], False)
        await incoming(800001, "нет", 26)
        assert repo.begin_send(OWNER) is None
        assert any(str(probe) in notice for notice in notices())
        assert all(str(probe) in notice or str(late_source) in notice for notice in notices())

        stopped_while_off = 800025
        seed_reply(workers[0], ACCOUNTS[0], stopped_while_off, clock[0] - timedelta(seconds=1))
        repo.change(OWNER, "enabled", False)
        await incoming(stopped_while_off, "+")
        assert chat(stopped_while_off).reason == service.CASES["off"]
        await incoming(stopped_while_off, "я тебя задокшу", 2)
        repo.change(OWNER, "enabled", True)
        await incoming(stopped_while_off, "Привет", 3)
        assert chat(stopped_while_off).status == "silent"
        assert "Стоп-слово" in chat(stopped_while_off).reason

        repo.set_source(OWNER, workers[1], True)
        await incoming(800015, "+")
        assert chat(800015).source_worker_id == workers[1]
        assert chat(800015).source_account_id == ACCOUNTS[1]
        await incoming(800015, "Беру вручную", 2, sender=OWNER)
        repo.set_source(OWNER, workers[1], False)

        await incoming(800002, "привет")
        await incoming(800002, "я тебя задокшу", 2, edited=True)
        await incoming(800002, "Отвечу сам", 3, sender=OWNER)
        await incoming(800003, "привет")
        tick(60)
        await incoming(800003, "Отвечаю сам", 3, sender=OWNER, process=False)
        assert repo.begin_send(OWNER) is None, "A persisted manual message lost the race to sending"
        await drain()
        assert "Стоп-слово" in chat(800002).reason and chat(800003).manual

        repo.change(OWNER, "delay_seconds", 0)
        await incoming(800004, "+")
        sent(begin(800004))
        await incoming(800004, "да", 22, reply_to=21)
        assert repo.begin_send(OWNER) is None and chat(800004).manual
        await incoming(800005, "+")
        sent(begin(800005))
        await incoming(800005, "—", 21)
        request = begin(800005)
        assert request["text"] == repo.panel(OWNER)["no_text"]
        sent(request, 22)

        with db.session() as s, s.begin():
            s.add(db.GreetingBlacklistId(user_tg_id=800013, source="test"))
        for peer in (800011, 800012, 800013, 800014):
            await incoming(peer, "+")
        alerts = "\n".join(notices())
        assert "подходящий траффер" in alerts and f"<code>{ACCOUNTS[1]}</code>" in alerts
        assert service.CASES["no_reply"] in alerts and "В ЧЁРНОМ СПИСКЕ" in alerts
        assert "&lt;Имя&gt;" in alerts and service.CASES["no_history"] in alerts
        assert repo.begin_send(OWNER) is None
        with db.session() as s:
            assert not s.scalar(select(func.count()).select_from(ReplyContact))
            assert not s.scalar(select(func.count()).select_from(ReplyInbox))

        await incoming(800006, "+")
        repo.set_source(OWNER, workers[0], False)
        assert repo.begin_send(OWNER) == {}
        repo.set_source(OWNER, workers[0], True)
        await incoming(800007, "+")
        for peer in (800016, 800017, 800018, 800019, 800020, 800021):
            seed_reply(workers[0], ACCOUNTS[0], peer, clock[0] - timedelta(hours=1))
        await incoming(800016, "+", process=False)
        repo.change(OWNER, "enabled", False)
        await incoming(800017, "+", process=False)
        repo.change(OWNER, "enabled", True)
        await drain()
        assert repo.begin_send(OWNER) == {}, "Master toggle revived an old job"
        for peer in (800007, 800016, 800017):
            assert chat(peer).status == "silent" and chat(peer).reason == service.CASES["access"]

        await incoming(800018, "+")
        prepared = begin(800018)
        await incoming(800018, "Беру вручную", 2, sender=OWNER, process=False)
        before = len(api.calls)
        await engine._send(bot, prepared)
        assert len(api.calls) == before
        await drain()
        assert chat(800018).status == "silent" and chat(800018).manual

        repo.change(OWNER, "delay_seconds", 30)
        await incoming(800019, "Привет, тайная фраза")
        with db.session() as s:
            held = s.get(RecruitmentInbox, "owner:800019:1")
            assert held.status == "screened" and held.payload == "привет, тайная фраза"
        repo.add_words(OWNER, "тайная фраза")
        tick(30)
        assert repo.begin_send(OWNER) == {} and "тайная фраза" in chat(800019).reason
        with db.session() as s:
            held = s.get(RecruitmentInbox, "owner:800019:1")
            assert held.status == "done" and not held.payload
        repo.change(OWNER, "delay_seconds", 0)

        await incoming(800020, "+")
        prepared = begin(800020)
        # Incoming messages may arrive while the first send result is still in flight.
        await incoming(800020, "нет", 21)
        await incoming(800020, "да", 22)
        sent(prepared)
        await drain()
        assert chat(800020).second_input == "нет"
        repo.change(OWNER, "second_enabled", False)
        repo.change(OWNER, "second_enabled", True)
        assert repo.begin_send(OWNER) is None and chat(800020).status == "wait_second"

        await incoming(800021, "+")
        sent(begin(800021))
        await incoming(800021, "да", 21)
        prepared = begin(800021)
        await incoming(800021, "Стоп, отвечу сам", 22, sender=OWNER)
        before = len(api.calls)
        await engine._send(bot, prepared)
        assert len(api.calls) == before and chat(800021).status == "done" and chat(800021).manual

        await incoming(800008, "+")
        begin(800008)
        repo.recover(OWNER)
        assert repo.begin_send(OWNER) is None and chat(800008).reason == service.CASES["unknown"]

        before_notices = set(notices())
        for peer, error_type, error in (
            (800030, TelegramBadRequest, "Bad Request: BUSINESS_PEER_USAGE_MISSING"),
            (800031, TelegramForbiddenError, "Forbidden: bot was blocked by the user"),
            (800032, TelegramNotFound, "Not Found: PEER_ID_INVALID"),
        ):
            seed_reply(workers[0], ACCOUNTS[0], peer, clock[0] - timedelta(hours=1))
            await incoming(peer, "+")
            with patch.object(bot, "send_message", side_effect=error_type(SendMessage(chat_id=peer, text="test"), error)):
                await engine._send(bot, begin(peer))
            assert (chat(peer).status, chat(peer).reason) == ("silent", service.CASES["unreachable"])
            assert chat(peer).source_account_id == ACCOUNTS[0]
        assert set(notices()) == before_notices
        assert repo.panel(OWNER)["enabled"]

        peer = 800033
        seed_reply(workers[0], ACCOUNTS[0], peer, clock[0] - timedelta(hours=1))
        await incoming(peer, "+")
        with patch.object(bot, "send_message", side_effect=TelegramBadRequest(
            SendMessage(chat_id=peer, text="test"), "Bad Request: message is too long",
        )):
            await engine._send(bot, begin(peer))
        assert chat(peer).reason == service.CASES["failed"]
        assert any(str(peer) in notice for notice in set(notices()) - before_notices)

        peer = 800035
        seed_reply(workers[0], ACCOUNTS[0], peer, clock[0] - timedelta(hours=1))
        await incoming(peer, "+", 3)
        await incoming(peer, "Привет", 2)  # Older message from the same second arrives late.
        prepared = begin(peer)

        async def manual_during_typing(**kwargs):
            assert kwargs["business_connection_id"] == "owner"
            await incoming(peer, "Отвечу сам", 4, sender=OWNER)
            return True

        before = len(api.calls)
        with patch.object(bot, "send_chat_action", side_effect=manual_during_typing):
            await engine._send(bot, prepared)
        read, = api.calls[before:]
        assert isinstance(read, ReadBusinessMessage) and read.message_id == 3
        assert chat(peer).manual and not chat(peer).first_message_id

        for peer, cold in ((800036, False), (800038, True)):
            with db.session() as s, s.begin():
                s.add(db.GreetingBlacklistId(user_tg_id=peer, source="test"))
            if cold:
                with patch.dict(engine._routes, clear=True), patch.object(repo, "route", return_value=None):
                    await incoming(peer, "+", process=False)
            else:
                await incoming(peer, "+", process=False)
            event_id = repo.claim_inbox(OWNER)
            with db.session() as s, s.begin():
                inbox = s.get(RecruitmentInbox, event_id)
                assert inbox.resolved is not cold
                inbox.attempts = 8
            repo.complete_inbox(event_id, retry=True)
            failed_notice, = [text for text in notices() if str(peer) in text]
            assert service.CASES["inbox_failed"] in failed_notice and "В ЧЁРНОМ СПИСКЕ" in failed_notice

        peer = 800039
        seed_reply(workers[0], ACCOUNTS[0], peer, clock[0] - timedelta(hours=1))
        await incoming(peer, "+", 3, process=False)
        await deliver(deleted_business_messages={
            "business_connection_id": "owner", "chat": {"id": peer, "type": "private"}, "message_ids": [3],
        })
        await drain()
        request = begin(peer)
        assert request["read_message_id"] is None
        before = len(api.calls)
        await engine._send(bot, request)
        typing, reply = api.calls[before:]
        assert isinstance(typing, SendChatAction) and isinstance(reply, SendMessage)

        peer = 800040
        seed_reply(workers[0], ACCOUNTS[0], peer, clock[0] - timedelta(hours=1))
        await incoming(peer, "+")
        request = begin(peer)
        authorize_started = asyncio.Event()
        run_db = service.run_db

        async def pause_authorize(function, *args, **kwargs):
            if function == repo.authorize_send:
                authorize_started.set()
                await asyncio.Event().wait()
            return await run_db(function, *args, **kwargs)

        with patch.object(service, "run_db", side_effect=pause_authorize):
            task = asyncio.create_task(engine._send(bot, request))
            await asyncio.wait_for(authorize_started.wait(), timeout=5)
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        assert chat(peer).status == "first_pending"
        await incoming(peer, "Обработаю сам", 2, sender=OWNER)

        await incoming(800009, "+")
        with patch.object(bot, "send_message", side_effect=TelegramForbiddenError(
            SendMessage(chat_id=800009, text="test"), "Forbidden: ACCESS_DENIED"
        )):
            await engine._send(bot, begin(800009))
        assert not repo.panel(OWNER)["enabled"]
        assert any("ответы остановлены" in notice for notice in notices())
        await callback(bot, OWNER, "recruit:enabled:1")
        assert "Разреши боту отвечать" in api.calls[-2].text and not repo.panel(OWNER)["enabled"]
        await callback(bot, OTHER_ADMIN, "recruit:enabled:1")
        assert api.calls[-1].show_alert

        tick()
        restored = remote(OWNER, "owner")
        await incoming(800000, "Сообщение со старым подключением", 2, sender=OWNER, process=False)
        await deliver(business_connection=restored)
        await drain()
        assert not repo.panel(OWNER)["confirmed"]
        tick()
        await callback(bot, OWNER, f"recruit:confirm:{original_scope}")
        assert api.calls[-1].show_alert and not repo.panel(OWNER)["confirmed"]
        await callback(bot, OWNER, f"recruit:confirm:{repo.panel(OWNER)['scope_token']}")
        await callback(bot, OWNER, "recruit:enabled:1")
        assert repo.panel(OWNER)["enabled"] and not repo.panel(OWNER)["manual_seen"]
        await incoming(800000, "Проверка после обновления", 3, sender=OWNER)
        await incoming(800010, "+")
        request = begin(800010)
        before = len(api.calls)
        await engine._send(bot, request)
        read, typing, call = api.calls[before:]
        assert isinstance(read, ReadBusinessMessage) and read.message_id == 1
        assert isinstance(typing, SendChatAction) and typing.action == "typing"
        assert all(method.business_connection_id == "owner" for method in (read, typing, call))
        assert call.reply_markup is None and call.parse_mode is None

        trigger_id = chat(800010).first_message_id + 1
        await incoming(800010, "Раніше мав досвід", trigger_id)
        request = begin(800010)
        assert request["experience"] == "yes" and request["read_message_id"] == trigger_id
        with patch.object(bot, "read_business_message", side_effect=TelegramForbiddenError(
            ReadBusinessMessage(business_connection_id="owner", chat_id=800010, message_id=1),
            "Forbidden: ACCESS_DENIED",
        )), patch.object(bot, "send_message", side_effect=TelegramNetworkError(
            SendMessage(chat_id=800010, text="test"), "Unknown outcome",
        )):
            await engine._send(bot, request)
        assert repo.panel(OWNER)["enabled"] and chat(800010).reason == service.CASES["unknown"]
        assert any("сбой второго ответа" in text and "800010" in text for text in notices())

        _, stale_revision = repo.connection_for_refresh(OWNER)
        api.connections["owner"] = remote(OWNER, "owner", reply=False)
        await callback(bot, OWNER, "recruit:connection:refresh")
        assert repo.panel(OWNER)["connected"] and not repo.panel(OWNER)["can_reply"]
        assert not repo.panel(OWNER)["enabled"]
        repo.reconcile_connection(OWNER, "owner", stale_revision, enabled=True, can_reply=True)
        assert not repo.panel(OWNER)["can_reply"]
        with patch.object(bot, "get_business_connection", side_effect=TelegramNotFound(
            GetBusinessConnection(business_connection_id="owner"), "Not Found: business connection not found",
        )):
            await callback(bot, OWNER, "recruit:connection:refresh")
        assert not repo.panel(OWNER)["connected"]
        api.connections["owner"] = remote(OWNER, "owner")
        await callback(bot, OWNER, "recruit:connection:refresh")
        assert repo.panel(OWNER)["can_reply"] and not repo.panel(OWNER)["confirmed"]
        assert not repo.panel(OWNER)["enabled"]
        await callback(bot, OWNER, f"recruit:confirm:{repo.panel(OWNER)['scope_token']}")
        await callback(bot, OWNER, "recruit:enabled:1")
        tick()

        peer = 800034
        seed_reply(workers[0], ACCOUNTS[0], peer, clock[0] - timedelta(hours=1))
        await incoming(peer, "+")
        with patch.object(bot, "send_message", side_effect=TelegramBadRequest(
            SendMessage(chat_id=peer, text="test"), "Bad Request: BUSINESS_CONNECTION_INVALID",
        )):
            await engine._send(bot, begin(peer))
        assert not repo.panel(OWNER)["connected"] and not repo.panel(OWNER)["enabled"]
        await incoming(800037, "Привет")
        assert any("800037" in text and service.CASES["access"] in text for text in notices())

        # Cold connections resolve from Telegram, and regular work-account
        # events still reach the original inbox.
        api.connections["fresh-owner"] = remote(OWNER, "fresh-owner")
        await incoming(801001, "+", conn="fresh-owner", preview={"url": "https://example.com"})
        with db.session() as s:
            assert s.get(RecruitmentConnection, "fresh-owner").owner_id == OWNER
        assert not repo.panel(OWNER)["confirmed"]
        api.connections["fresh-traffic"] = remote(ACCOUNTS[0], "fresh-traffic")
        await incoming(801002, "+", conn="fresh-traffic")
        with db.session() as s:
            assert s.get(ReplyInbox, "fresh-traffic:801002:1")
            assert not s.get(ReplyAccount, OWNER)
            assert not s.scalar(select(func.count()).select_from(RecruitmentInbox)
                                .where(RecruitmentInbox.status == "done", RecruitmentInbox.payload != ""))
        row = AUTOMATION.repo.claim(ReplyInbox)
        AUTOMATION.repo.apply_inbox(row["id"])
        with db.session() as s:
            assert s.get(ReplyContact, (ACCOUNTS[0], 801002))

        lookup_started, resume_lookup = asyncio.Event(), asyncio.Event()

        async def slow_connection(conn, **kwargs):
            assert conn == "slow-owner"
            lookup_started.set()
            await resume_lookup.wait()
            return remote(OWNER, conn)

        tick()
        await incoming(801003, "+", conn="slow-owner", process=False)
        with patch.object(bot, "get_business_connection", side_effect=slow_connection):
            job = asyncio.create_task(engine._process_inbox(bot, OWNER, repo.claim_inbox(OWNER)))
            try:
                await asyncio.wait_for(lookup_started.wait(), timeout=5)
                await asyncio.wait_for(incoming(801004, "+", conn="fresh-traffic", process=False), timeout=5)
                with db.session() as s:
                    assert s.get(ReplyInbox, "fresh-traffic:801004:1")
            finally:
                resume_lookup.set()
                await job

        await callback(bot, OWNER, f"recruit:confirm:{repo.panel(OWNER)['scope_token']}")
        await incoming(801005, "ручная проверка", sender=OWNER, conn="slow-owner")
        repo.change(OWNER, "enabled", True)
        seed_reply(workers[0], ACCOUNTS[0], 801006, clock[0] - timedelta(hours=1))
        start = len(api.calls)
        supervisor = asyncio.create_task(engine.run_isolated(bot))
        traffic_lookup, release_traffic_lookup = asyncio.Event(), asyncio.Event()

        async def stale_traffic_connection(conn, **kwargs):
            assert conn == "race-traffic"
            traffic_lookup.set()
            await release_traffic_lookup.wait()
            return remote(ACCOUNTS[1], conn)

        async def wait_for_delivery():
            while chat(801006) is None or chat(801006).status != "wait_second" or not any(
                isinstance(call, SendMessage) and call.chat_id == OWNER and call.business_connection_id is None
                and "ответы остановлены" in call.text for call in api.calls[start:]
            ):
                await asyncio.sleep(0.05)

        try:
            with patch.object(bot, "get_business_connection", side_effect=stale_traffic_connection):
                await incoming(801007, "+", conn="race-traffic", process=False)
                await asyncio.wait_for(traffic_lookup.wait(), timeout=5)
                await deliver(business_connection=remote(ACCOUNTS[1], "race-traffic").model_copy(
                    update={"is_enabled": False}
                ))
                await incoming(801006, "+", conn="slow-owner", process=False)
                await asyncio.wait_for(wait_for_delivery(), timeout=8)
                release_traffic_lookup.set()
                async with asyncio.timeout(8):
                    while True:
                        with db.session() as s:
                            if s.get(ReplyInbox, "race-traffic:801007:1"):
                                assert not s.get(ReplyConnection, "race-traffic").enabled
                                break
                        await asyncio.sleep(0.05)
            assert any(isinstance(call, SendMessage) and call.chat_id == 801006
                       and call.business_connection_id == "slow-owner" for call in api.calls[start:])
        finally:
            supervisor.cancel()
            await asyncio.gather(supervisor, return_exceptions=True)

        # Before setup an unknown owner connection can enter the original inbox.
        # Its payload must be erased as soon as the original queue identifies it.
        AUTOMATION.repo.observe_connection(remote(OWNER, "old-owner"))
        legacy = fixture.Message.model_validate({
            "message_id": 1, "date": clock[0], "text": "Личное сообщение",
            "business_connection_id": "old-owner", "chat": {"id": 801008, "type": "private"},
            "from": {"id": 801008, "is_bot": False, "first_name": "Private"},
        })
        AUTOMATION.repo.capture(legacy, serial + 1)
        legacy_key = "old-owner:801008:1"
        with db.session() as s, s.begin():
            s.get(ReplyInbox, legacy_key).status = "processing"
        AUTOMATION.repo.apply_inbox(legacy_key)
        with db.session() as s:
            assert s.get(ReplyInbox, legacy_key).payload == ""
            assert not s.get(ReplyContact, (OWNER, 801008))
    await bot.session.close()
    print("OWNER_RECRUITMENT_OK: access, attribution, timing, manual and stop guards, alerts, isolation")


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
