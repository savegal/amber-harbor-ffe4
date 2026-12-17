"""Personal bans through the real dispatcher, durable queues and a fake Telegram API."""

# ruff: noqa: E402 -- isolated fixture configuration precedes app imports.
from __future__ import annotations

import asyncio
import os
from pathlib import Path
import sys
from unittest.mock import AsyncMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import check_autoresponder_regressions as fixture
from aiogram import Bot
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramNotFound
from aiogram.methods import AnswerCallbackQuery, EditMessageText, SendChatAction, SendMessage
from aiogram.types import User
from sqlalchemy import select
from autoresponder_models import ReplyJob, ReplyNotice, ReplyPairing, ReplyProfile, ReplyWorkerAccess
from autoresponder_service import ACCESS_DENIED_TEXT, Automation, ReplyError, Repository, _notice

db, repo = fixture.db, fixture.repo


def denied(call):
    try:
        call()
    except ReplyError:
        return
    raise AssertionError("Forbidden action succeeded")


def card(api):
    return next(call for call in reversed(api.calls) if isinstance(call, EditMessageText))


def access_button(panel):
    return next(
        button for row in panel.reply_markup.inline_keyboard for button in row
        if (button.callback_data or "").startswith("adm_war:")
    )


async def early_loss_and_urgent_dispatch(bot, api, engine):
    while notice := repo.claim(ReplyNotice):
        repo.notice_result(notice["id"], "sent")
    event = fixture.bind(api, 11805, 21805, "typing-access-lost")
    while notice := repo.claim(ReplyNotice):
        repo.notice_result(notice["id"], "sent")
    repo.change(11805, "delay_seconds", 60)
    action = SendChatAction(chat_id=31806, action="typing")
    for peer, error in ((31806, "ACCESS_DENIED"), (31807, "BUSINESS_CONNECTION_INVALID")):
        fixture.capture(event.id, peer)
        await fixture.apply_all(bot, engine)
        job = repo.claim(ReplyJob)
        assert job and job["peer_id"] == peer
        with patch.object(bot, "send_chat_action", AsyncMock(side_effect=TelegramBadRequest(
            method=action, message=f"Bad Request: {error}",
        ))):
            await engine.process_job(bot, job)
        assert repo.snapshot(11805)["enabled"] == (peer == 31806)

    notices = [repo.claim(ReplyNotice, urgent=True), repo.claim(ReplyNotice, urgent=True)]
    assert {notice["chat_id"] for notice in notices} == {999, 11805}
    assert all("Telegram больше не распознаёт подключение" in notice["text"] for notice in notices)
    for notice in notices:
        repo.notice_result(notice["id"], "sent")
    repo.observe_connection(event, 90)
    repo.change(11805, "enabled", True)
    with db.session() as s, s.begin():
        for worker in (11801, 11802):
            _notice(s, worker, "Обычное уведомление")

    normal_started, release_normal, alerts_sent = asyncio.Event(), asyncio.Event(), asyncio.Event()
    recipients = set()

    async def send_message(**kwargs):
        if kwargs["text"] == "Обычное уведомление":
            normal_started.set()
            await release_normal.wait()
        if "Telegram снял право отвечать" in kwargs["text"]:
            recipients.add(kwargs["chat_id"])
            if recipients == {999, 11805}:
                alerts_sent.set()

    with patch.object(bot, "send_message", send_message):
        task = asyncio.create_task(engine.run(bot))
        try:
            await asyncio.wait_for(normal_started.wait(), 5)
            await asyncio.sleep(0.2)
            loss = event.model_copy(update={"rights": event.rights.model_copy(update={"can_reply": False})})
            repo.observe_connection(loss, 91)
            await asyncio.wait_for(alerts_sent.wait(), 5)
        finally:
            release_normal.set()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
    print("PASS invalid connection during typing and urgent dispatch while ordinary notices are blocked")


async def checks():
    api = fixture.fixture.API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    with patch.object(fixture.fixture.app, "bot", bot):
        await check_session(bot, api)


async def check_session(bot, api):
    engine = Automation(repo)
    engine.pacer.wait = fixture.no_wait
    fixture.bind(api, 11801, 21801, "access-ban")
    fixture.bind(api, 11802, 21802, "access-other")
    wid = repo.snapshot(11801)["worker_id"]
    with db.session() as s:
        access = s.get(ReplyWorkerAccess, wid)
        assert access.pairing_allowed and not access.denied
    fixture.capture("access-ban", 31801)
    await fixture.apply_all(bot, engine)
    job = repo.claim(ReplyJob)
    assert job and repo.job_state(job["id"])
    # Leave an older incoming update unprocessed until after the ban is lifted.
    fixture.capture("access-ban", 31802, 2)
    token = repo.new_pairing(11801)
    await fixture.feed(bot, 999, f"adm_w:{wid}:pg:2")
    rights, = (
        button.callback_data for row in card(api).reply_markup.inline_keyboard for button in row
        if (button.callback_data or "").startswith("adm_wr:")
    )
    assert rights == f"adm_wr:{wid}:pg:2"
    await fixture.feed(bot, 999, rights)
    ban = access_button(card(api))
    assert ban.text == "⊘ Запретить автоответчик"
    assert "Автоответчик · разрешён" in card(api).text
    assert ban.callback_data.endswith(":pg:2")
    # Both the UI handler and the repository must reject unauthorized callers.
    await fixture.feed(bot, 11802, ban.callback_data)
    denied(lambda: repo.set_worker_access(11802, wid, True, 0))
    assert repo.snapshot(11801)["enabled"]
    await fixture.feed(bot, 999, ban.callback_data)
    confirm = access_button(card(api))
    assert confirm.callback_data == ban.callback_data + ":confirm"
    assert repo.snapshot(11801)["enabled"]
    await fixture.feed(bot, 999, confirm.callback_data)
    allow = access_button(card(api))
    assert allow.text == "✓ Разрешить автоответчик"
    assert "Автоответчик · запрещён" in card(api).text
    assert allow.callback_data.endswith(":pg:2")
    with db.session() as s:
        assert s.get(ReplyWorkerAccess, wid).denied
        assert not s.get(ReplyProfile, wid).enabled
        assert s.get(ReplyJob, job["id"]).status == "cancelled"
        pairings = s.scalars(select(ReplyPairing).where(ReplyPairing.worker_id == wid)).all()
        assert any(p.status == "cancelled" for p in pairings)
        assert not any(p.status in {"waiting", "claimed", "ready"} for p in pairings)
    assert repo.job_state(job["id"]) is None
    assert repo.begin_send(job["id"], "text") is None
    denied(lambda: Repository().snapshot(11801))  # No in-memory permission cache.
    denied(lambda: repo.change(11801, "enabled", True))
    denied(lambda: repo.new_pairing(11801))
    denied(lambda: repo.claim_pairing(token, User(id=21803, is_bot=False, first_name="Work")))
    assert repo.snapshot(11802)["enabled"], "Another worker was affected"
    for callback in ("ar:home", "ar:toggle", "ar:refresh"):
        await fixture.feed(bot, 11801, callback)
        assert isinstance(api.calls[-1], AnswerCallbackQuery)
        assert api.calls[-1].text == ACCESS_DENIED_TEXT
    # Deliver the durable restriction notification via the real sender.
    while notice := repo.claim(ReplyNotice):
        await engine.process_notice(bot, notice)
    assert any(
        isinstance(call, SendMessage) and call.chat_id == 11801
        and "Если автоответ был включён, сейчас он остановлен" in call.text
        for call in api.calls
    )
    assert any(
        isinstance(call, SendMessage) and call.chat_id == 999
        and "access_denied" in call.text and "11801" in call.text
        for call in api.calls
    )
    with db.session() as s:
        assert s.scalar(select(db.AdminAuditLog).where(
            db.AdminAuditLog.action_key == "worker_autoresponder_denied"
        ))
    await fixture.feed(bot, 999, allow.callback_data)
    assert not repo.snapshot(11801)["enabled"], "Lifting a ban must not start replies"
    assert repo.snapshot(11801)["button_url"] == "https://t.me/test"
    # Repeated stale clicks cannot reverse a newer administrator decision.
    await fixture.feed(bot, 999, confirm.callback_data)
    assert "уже изменён" in api.calls[-1].text
    repo.change(11801, "enabled", True)
    await fixture.apply_all(bot, engine)
    assert repo.snapshot(11801)["queued"] == 0, "Old inbox revived after unban"
    fixture.capture("access-ban", 31803, 3)
    await fixture.apply_all(bot, engine)
    assert repo.snapshot(11801)["queued"] == 1, "Fresh messages must work after permission is restored"
    print("PASS dispatcher, notification, queue stop, stale controls, isolation and unban")

    # Restrict a worker who has never opened or configured the autoresponder.
    with db.session() as s, s.begin():
        w = db.Worker(tg_id=11803, display_name="No setup", is_approved=True)
        s.add(w)
        s.flush()
        empty_id = w.id
    assert repo.set_worker_access(999, empty_id, True, 0)
    denied(lambda: repo.snapshot(11803))
    with db.session() as s:
        assert s.get(ReplyProfile, empty_id) is None
    assert not repo.set_worker_access(999, empty_id, True, 1)
    assert repo.set_worker_access(999, empty_id, False, 1)
    assert not repo.snapshot(11803)["enabled"]
    denied(lambda: repo.set_worker_access(999, 2147483647, True, 0))
    print("PASS default access and restriction before first setup")

    # A peer rejection stays local. An explicit access error stops replies
    # immediately, even if getBusinessConnection still reports enabled.
    while notice := repo.claim(ReplyNotice):
        repo.notice_result(notice["id"], "sent")
    fixture.bind(api, 11804, 21804, "access-lost")
    while notice := repo.claim(ReplyNotice):
        repo.notice_result(notice["id"], "sent")
    fixture.capture("access-lost", 31804)
    await fixture.apply_all(bot, engine)
    pending = repo.claim(ReplyJob)
    while pending and pending["connection_id"] != "access-lost":
        await engine.process_job(bot, pending)
        pending = repo.claim(ReplyJob)
    assert pending
    with patch.object(bot, "send_message", AsyncMock(side_effect=TelegramForbiddenError(
        method=SendMessage(chat_id=31804, text="test"), message="Forbidden: bot was blocked by the user",
    ))):
        await engine.process_job(bot, pending)
    assert repo.snapshot(11804)["enabled"]

    fixture.capture("access-lost", 31805, 2)
    await fixture.apply_all(bot, engine)
    pending = repo.claim(ReplyJob)
    assert pending and pending["connection_id"] == "access-lost"
    with (
        patch.object(bot, "send_message", AsyncMock(side_effect=TelegramForbiddenError(
            method=SendMessage(chat_id=31805, text="test"), message="Forbidden: ACCESS_DENIED",
        ))),
        patch.object(bot, "get_business_connection", AsyncMock()) as recheck,
    ):
        await engine.process_job(bot, pending)
        recheck.assert_not_called()
    assert not repo.snapshot(11804)["enabled"]
    loss = fixture.connection(21804, "access-lost", enabled=False, reply=False)
    repo.observe_connection(loss, 99)
    notices = [repo.claim(ReplyNotice), repo.claim(ReplyNotice)]
    assert {notice["chat_id"] for notice in notices} == {999, 11804}
    assert all("access_denied" in notice["text"] for notice in notices)
    with db.session() as s:
        assert len(s.scalars(select(ReplyNotice).where(
            ReplyNotice.text.contains("Telegram отозвал доступ"),
        )).all()) == 2
    engine.notice_pacer.wait = fixture.no_wait
    for notice in notices:
        await engine.process_notice(bot, notice)
    assert any(
        isinstance(call, SendMessage) and call.chat_id == 11804
        and "Приостановите трафик" in call.text
        for call in api.calls
    )
    stale = repo.connection_state("access-lost")
    repo.observe_connection(api.connections["access-lost"], 100)
    repo.change(11804, "enabled", True)
    repo.reject_connection("access-lost", stale)
    assert repo.snapshot(11804)["enabled"]
    # A Telegram rights update reaches both recipients before any lead arrives.
    loss = fixture.connection(21804, "access-lost", reply=False)
    repo.observe_connection(loss, 101)
    assert not repo.snapshot(11804)["enabled"]
    notices = [repo.claim(ReplyNotice), repo.claim(ReplyNotice)]
    assert {notice["chat_id"] for notice in notices} == {999, 11804}
    assert all("снял право отвечать" in notice["text"] for notice in notices)
    for notice in notices:
        repo.notice_result(notice["id"], "sent")
    repo.observe_connection(api.connections["access-lost"], 102)
    repo.change(11804, "enabled", True)
    fixture.capture("access-lost", 31808, 3)
    await fixture.apply_all(bot, engine)
    pending = repo.claim(ReplyJob)
    assert pending and pending["peer_id"] == 31808
    with (
        patch.object(bot, "send_message", AsyncMock(side_effect=TelegramNotFound(
            method=SendMessage(chat_id=31808, text="test"), message="Not Found: business connection not found",
        ))),
        patch.object(bot, "get_business_connection", AsyncMock()) as recheck,
    ):
        await engine.process_job(bot, pending)
        recheck.assert_not_called()
    assert not repo.snapshot(11804)["enabled"]
    notices = [repo.claim(ReplyNotice, urgent=True), repo.claim(ReplyNotice, urgent=True)]
    assert {notice["chat_id"] for notice in notices} == {999, 11804}
    assert all("Telegram больше не распознаёт подключение" in notice["text"] for notice in notices)
    for notice in notices:
        repo.notice_result(notice["id"], "sent")
    print("PASS immediate connection-loss alerts, priority, duplicate suppression and stale rejection")
    await early_loss_and_urgent_dispatch(bot, api, engine)
    await bot.session.close()
    print("AUTORESPONDER_WORKER_ACCESS_OK")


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
