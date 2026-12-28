"""Reproduce /start -> rejected access -> account pairing without Telegram."""

# ruff: noqa: E402 -- reuse the isolated application configuration and fake API.
from __future__ import annotations

import asyncio
from datetime import timedelta
from pathlib import Path
import os
import sys
from unittest.mock import AsyncMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import check_profile_autoresponder as fixture
from scripts.check_autoresponder_regressions import capture, connection, no_wait
from aiogram import Bot
from aiogram.methods import SendMessage
from aiogram.types import Update, User
from sqlalchemy import func, select

import autoresponder_service as service
from autoresponder_models import ReplyAccount, ReplyInbox, ReplyJob, ReplyPairing

app, db = fixture.app, fixture.db
OWNER, PRIMARY, OTHER, WORK_ACCOUNT, PEER = 999, 871001, 871002, 8_925_268_999, 871003


def denied(function, *args):
    try:
        function(*args)
    except service.ReplyError:
        return
    raise AssertionError(f"Operation unexpectedly allowed: {function.__name__}")


async def checks():
    api = fixture.API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    repo = service.AUTOMATION.repo
    serial = 60000

    async def feed(actor, text=None, *, callback=None, business_connection=None):
        nonlocal serial
        serial += 1
        sender = dict(id=actor, is_bot=False, first_name="Test account")
        payload = dict(update_id=serial)
        message = dict(message_id=serial, date=int(service.now().timestamp()),
                       chat=dict(id=actor, type="private"), from_user=sender, text=text or "Panel")
        if business_connection is not None:
            payload["business_connection"] = business_connection.model_dump(mode="json")
        elif callback:
            payload["callback_query"] = dict(id=str(serial), from_user=sender,
                chat_instance="test", data=callback, message=message)
        else:
            payload["message"] = message
        await app.dp.feed_update(bot, Update.model_validate(payload, context={"bot": bot}))

    with db.session() as s, s.begin():
        s.add_all([
            db.Worker(tg_id=OWNER, is_approved=True, approved_at=service.now()),
            db.Worker(tg_id=PRIMARY, is_approved=True, approved_at=service.now()),
            db.Worker(tg_id=OTHER, is_approved=True, approved_at=service.now()),
            db.Worker(tg_id=871004, is_approved=False, is_blocked=True),
            db.Worker(tg_id=871005, is_approved=False, is_blocked=True,
                      approved_at=service.now() - timedelta(days=1), rejected_at=service.now()),
        ])

    try:
        with (patch.object(app, "notify_admins", AsyncMock(return_value=1)),
              patch.object(app, "_deliver_worker_notification", AsyncMock(return_value=True)),
              patch.object(app, "_refresh_admin_approvals_after_action", AsyncMock(return_value=True)),
              patch.object(service.AUTOMATION.pacer, "wait", no_wait)):
            for worker_id in (PRIMARY, OTHER):
                fixture.approve_pairing(repo, OWNER, worker_id)
            # Use real registration and moderation, rather than constructing
            # the rejected flags differently from production.
            await feed(WORK_ACCOUNT, "/start")
            with db.session() as s:
                work = s.scalar(select(db.Worker).where(db.Worker.tg_id == WORK_ACCOUNT))
                assert work and not work.is_approved and work.approved_at is None
            await feed(OWNER, callback=f"deny:{WORK_ACCOUNT}:e:p")
            with db.session() as s:
                work = s.scalar(select(db.Worker).where(db.Worker.tg_id == WORK_ACCOUNT))
                assert work.is_blocked and work.rejected_at and work.approved_at is None

            raw = repo.new_pairing(PRIMARY)
            start_at = len(api.calls)
            await feed(WORK_ACCOUNT, "/start ar_" + raw)
            selected = [call for call in api.calls[start_at:] if isinstance(call, SendMessage)]
            assert any("Рабочий аккаунт выбран" in call.text for call in selected), (
                "An unapproved, rejected /start visitor was misclassified as a primary account",
                [call.text for call in selected],
            )
            with db.session() as s:
                ticket = s.scalar(select(ReplyPairing).where(ReplyPairing.account_id == WORK_ACCOUNT))
                assert ticket and ticket.status == "claimed"
                ticket_id = ticket.id
                assert not service._primary(s, WORK_ACCOUNT)
            event = connection(WORK_ACCOUNT, "rejected-account")
            api.connections[event.id] = event
            await feed(WORK_ACCOUNT, business_connection=event)
            await feed(PRIMARY, callback="ar:confirm:" + ticket_id)
            assert repo.snapshot(PRIMARY)["active_account_id"] == WORK_ACCOUNT

            # Helper /start does not re-register the rejected account or grant
            # it access to the main bot and the primary account's statistics.
            await feed(WORK_ACCOUNT, "/start")
            with db.session() as s:
                assert s.scalar(select(func.count(db.Worker.id)).where(db.Worker.tg_id == WORK_ACCOUNT)) == 1
                work = s.scalar(select(db.Worker).where(db.Worker.tg_id == WORK_ACCOUNT))
                assert not work.is_approved and work.is_blocked and work.rejected_at
                assert s.get(ReplyAccount, WORK_ACCOUNT).worker_id == repo.snapshot(PRIMARY)["worker_id"]
            denied(repo.new_pairing, WORK_ACCOUNT)

            from traffic_link_policy import store_subscriptions
            store_subscriptions({str(PRIMARY): int(service.now().timestamp()) + 3600})
            repo.change(PRIMARY, "button_url", "https://t.me/+RejectedAccount")
            repo.change(PRIMARY, "delay_seconds", 0)
            repo.change(PRIMARY, "use_button", True)
            repo.change(PRIMARY, "enabled", True)
            capture(event.id, PEER)
            inbox = repo.claim(ReplyInbox)
            assert inbox is not None
            await service.AUTOMATION.process_inbox(bot, inbox)
            job = repo.claim(ReplyJob)
            assert job is not None, "The rejected helper account could pair but not queue a reply"
            await service.AUTOMATION.process_job(bot, job)
            with db.session() as s:
                assert s.get(ReplyJob, job["id"]).status == "sent"
            assert any(isinstance(call, SendMessage) and call.business_connection_id == event.id
                       and call.chat_id == PEER for call in api.calls)

            # Actual profiles remain protected, including former approved
            # profiles and explicit blocks without a rejected registration.
            raw = repo.new_pairing(PRIMARY)
            for account_id in (OWNER, PRIMARY, OTHER, 871004, 871005):
                denied(repo.claim_pairing, raw, User(id=account_id, is_bot=False, first_name="Primary"))
            denied(repo.claim_pairing, repo.new_pairing(OTHER), event.user)

            # A later approval immediately disables a bound helper's sends.
            capture(event.id, PEER + 1, msg_id=2)
            await service.AUTOMATION.process_inbox(bot, repo.claim(ReplyInbox))
            with db.session() as s, s.begin():
                work = s.scalar(select(db.Worker).where(db.Worker.tg_id == WORK_ACCOUNT))
                work.is_blocked, work.is_approved = False, True
                work.approved_at = service.now()
            assert not repo.snapshot(PRIMARY)["enabled"]
            assert repo.claim(ReplyJob) is None
            denied(repo.change, PRIMARY, "enabled", True)
            with db.session() as s:
                assert service._primary(s, WORK_ACCOUNT)
    finally:
        await bot.session.close()
    print("OK: real /start rejection, pairing, helper routing, replies, main-account protection and later approval; no Telegram calls")


if __name__ == "__main__":
    async def run():
        try:
            await checks()
        finally:
            await db.async_engine.dispose()
    try:
        db.ensure_schema()
        if sys.platform == "win32":
            asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
        asyncio.run(run())
    finally:
        db.engine.dispose()
        fixture.scratch.cleanup()
