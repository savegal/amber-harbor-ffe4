"""Real notifier routing and personal mode changes on an isolated DB/API.

Telegram methods are captured by a fake session; no network requests are made.
NOTIFIER_SELF_SERVICE_TEST_DATABASE_URL may select a disposable PostgreSQL DB.
"""
from __future__ import annotations

import asyncio
import os
from datetime import datetime, timezone
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
scratch = TemporaryDirectory(prefix="notifier_personal_")
os.environ.update(
    DATABASE_URL=os.environ.get("NOTIFIER_SELF_SERVICE_TEST_DATABASE_URL") or
                 "sqlite:///" + (Path(scratch.name) / "check.db").as_posix(),
    APP_ENV="development", BOT_TOKEN="111111111:" + "A" * 35, ADMIN_IDS="999",
    NOTIFIER_BOT_TOKEN="", LEAD_NOTIFIER_BOT_TOKEN="",
)

from aiogram import Bot
from aiogram.client.session.base import BaseSession
from aiogram.methods import AnswerCallbackQuery, EditMessageText, SendMessage
from aiogram.types import Message, Update
from sqlalchemy import func, select

import app
import db
from notifier_control import encrypt_token, write_control_tx

TOKEN = "222222222:" + "B" * 35
A, B, BLOCKED, PENDING, UNCONNECTED = 910001, 910002, 910003, 910004, 910005


class Telegram(BaseSession):
    def __init__(self):
        super().__init__()
        self.calls = []

    async def close(self):
        pass

    async def stream_content(self, *args, **kwargs):
        if False:
            yield b""

    async def make_request(self, bot, method, timeout=None):
        self.calls.append(method)
        if isinstance(method, AnswerCallbackQuery):
            return True
        if isinstance(method, (SendMessage, EditMessageText)):
            return Message.model_validate({
                "message_id": len(self.calls), "date": 1,
                "chat": {"id": method.chat_id, "type": "private"},
                "text": method.text,
            }, context={"bot": bot})
        raise AssertionError(f"Unexpected Telegram method: {type(method).__name__}")


async def checks():
    api = Telegram()
    bot = Bot(TOKEN, session=api)
    serial = 0
    errors = []
    now = datetime.now(timezone.utc)
    with db.session() as s, s.begin():
        workers = {}
        for tg_id in (A, B, BLOCKED, PENDING, UNCONNECTED):
            worker = db.Worker(tg_id=tg_id, display_name=f"Worker <{tg_id}>",
                               is_approved=tg_id != PENDING, is_blocked=tg_id == BLOCKED)
            s.add(worker)
            s.flush()
            workers[tg_id] = int(worker.id)
        offer = db.Offer(title="Self service", description="", channel_id=-100910001,
                         is_open=True, price_uah=100)
        s.add(offer)
        s.flush()
        offer_id = int(offer.id)
        s.add_all([db.WorkerOfferLink(offer_id=offer_id, worker_id=workers[tg_id],
                   invite_link=f"https://t.me/+Personal{tg_id}", invite_code=f"Personal{tg_id}",
                   link_name="Personal") for tg_id in (A, B)])
        s.add(db.TrafferNotifierSubscription(worker_id=workers[B], mode="every", notifier_chat_id=B))
        control = dict(revision=1, epoch=1, enabled=True, bot_id=bot.id,
                       username="personal_notifier_bot", title="Notifier",
                       token=encrypt_token(TOKEN, app.CFG.BOT_TOKEN))
        write_control_tx(s, control)

    async def username():
        return "main_stats_bot"

    async def record_error(text, **kwargs):
        errors.append(text)

    async def feed(text=None, *, data=None, user=A, chat_id=None, chat_type="private"):
        nonlocal serial
        serial += 1
        chat_id = user if chat_id is None else chat_id
        actor = {"id": user, "first_name": "Worker", "is_bot": False}
        payload = {"update_id": serial}
        if data is None:
            payload["message"] = {"message_id": serial, "date": 1, "chat": {
                "id": chat_id, "type": chat_type}, "from": actor, "text": text}
        else:
            payload["callback_query"] = {"id": str(serial), "from": actor,
                "chat_instance": "self-service", "data": data, "message": {
                    "message_id": 1, "date": 1, "chat": {"id": chat_id, "type": chat_type},
                    "from": {"id": bot.id, "first_name": "Notifier", "is_bot": True},
                    "text": "Mode panel"}}
        update = Update.model_validate(payload, context={"bot": bot})
        before = len(api.calls)
        await app.notifier_dp.feed_update(bot, update)
        assert not errors, errors
        return api.calls[before:]

    def subscription(tg_id=A):
        with db.session() as s:
            return s.get(db.TrafferNotifierSubscription, workers[tg_id])

    def enqueue(tg_id=A):
        nonlocal serial
        serial += 1
        event_id, created = app._enqueue_lead_ingest_once_sync(
            -100910001, f"https://t.me/+Personal{tg_id}", f"Personal{tg_id}",
            810001, now, telegram_update_id=10000 + serial)
        assert created
        with db.session() as s:
            return s.scalar(select(db.TrafferLeadNotification.id).where(
                db.TrafferLeadNotification.ingest_event_id == event_id))

    with (patch.object(app, "notifier_bot", bot), patch.object(app, "_NOTIFIER_SWITCHING", False),
          patch.object(app, "_NOTIFIER_CONTROL_CACHE", app._public_notifier_control(control)),
          patch.object(app, "_TRAFFER_NOTIFIER_RUNTIME", None),
          patch.object(app, "notify_admins", record_error),
          patch.object(app, "_get_bot_username", username)):
        try:
            calls = await feed("/start")
            assert len(calls) == 2 and all(isinstance(call, SendMessage) for call in calls)
            assert calls[0].reply_markup.is_persistent
            assert calls[0].reply_markup.keyboard[0][0].text == app._BTN_NOTIFIER_MODE
            assert "Режим задаёт администратор" not in calls[0].text
            assert {button.callback_data for row in calls[1].reply_markup.inline_keyboard for button in row} == {
                "notifier:mode:every", "notifier:mode:first", "notifier:mode:off", "notifier:mode"}
            assert subscription().mode == "off" and subscription().notifier_chat_id == A
            assert isinstance((await feed(app._BTN_NOTIFIER_MODE))[0], SendMessage)
            assert isinstance((await feed("/mode"))[0], SendMessage)
            assert isinstance((await feed(data="notifier:mode"))[-1], EditMessageText)
            calls = await feed(data="notifier:mode:every")
            assert isinstance(calls[0], AnswerCallbackQuery) and isinstance(calls[-1], EditMessageText)
            assert subscription().mode == "every"
            print("OK real /start, persistent Mode button, command and callback routing", flush=True)

            raw = [enqueue(), enqueue()]
            assert all(raw)
            assert await app._deliver_traffer_lead_notification(raw[0])
            assert "+2 заявок" in api.calls[-1].text
            old = [enqueue(), enqueue(), enqueue()]
            other = enqueue(B)
            batch = app._prepare_traffer_notification_batch_sync(old[0])
            with db.session() as s, s.begin():
                s.get(db.TrafferLeadNotification, old[1]).status = "retry"
                s.get(db.TrafferLeadNotification, old[2]).status = "waiting_start"
            await feed(data="notifier:mode:first")
            app._finish_traffer_notification_batch_sync(batch, failure_kind="waiting_start", error_text="late 403")
            assert subscription().mode == "first" and subscription().notifier_chat_id == A
            with db.session() as s:
                assert [s.get(db.TrafferLeadNotification, row_id).status for row_id in old] == ["superseded"] * 3
                assert s.get(db.TrafferLeadNotification, other).status == "pending"
            first = enqueue()
            assert first is not None and enqueue() is None
            await feed(data="notifier:mode:first")
            with db.session() as s:
                assert s.get(db.TrafferLeadNotification, first).status == "pending"
            assert await app._deliver_traffer_lead_notification(first)
            await feed(data="notifier:mode:off")
            assert enqueue() is None
            await feed(data="notifier:mode:first")
            assert enqueue() is None  # Existing first-in-offer marker is preserved.
            print("OK every/raw events, first-per-offer, unchanged choice and queue cancellation", flush=True)

            # Switching off while delivery is rate-limited cancels the pending send.
            await feed(data="notifier:mode:every")
            notice = enqueue()
            runtime = app._get_traffer_notifier_runtime()
            runtime.pause(1)
            ready = asyncio.Event()
            original = app._prepare_traffer_notification_batch_sync
            loop = asyncio.get_running_loop()

            def prepared(row_id):
                result = original(row_id)
                loop.call_soon_threadsafe(ready.set)
                return result

            with patch.object(app, "_prepare_traffer_notification_batch_sync", prepared):
                sending = asyncio.create_task(app._deliver_traffer_lead_notification(notice))
                await asyncio.wait_for(ready.wait(), timeout=5)
                await feed(data="notifier:mode:off")
                assert not await sending
            print("OK personal disable cancels a rate-waiting delivery", flush=True)

            mode_before = subscription().mode
            for user in (BLOCKED, PENDING, UNCONNECTED, 919999):
                calls = await feed(data="notifier:mode:every", user=user)
                assert len(calls) == 1 and isinstance(calls[0], AnswerCallbackQuery) and calls[0].show_alert
            for data, user, chat_id in (("notifier:mode:every", B, A),
                                        (f"notifier:mode:{workers[B]}:every", A, A),
                                        ("notifier:mode:invalid", A, A)):
                calls = await feed(data=data, user=user, chat_id=chat_id)
                assert len(calls) == 1 and calls[0].show_alert
            assert subscription().mode == mode_before and subscription(B).mode == "every"
            assert await feed("/start", chat_id=-10077, chat_type="supergroup") == []
            assert await feed(app._BTN_NOTIFIER_MODE, chat_id=-10077, chat_type="supergroup") == []
            assert len(await feed(data="notifier:mode:every", chat_id=-10077, chat_type="supergroup")) == 1
            print("OK only active/connected workers can change their own settings; groups rejected", flush=True)

            control = app._set_notifier_global_enabled_sync(False, control["revision"])
            app._publish_notifier_control(control)
            calls = await feed(data="notifier:mode:every")
            assert calls[0].show_alert and subscription().mode == "off"
            assert {button.callback_data for row in calls[-1].reply_markup.inline_keyboard for button in row} == {
                "notifier:mode:off", "notifier:mode"}
            assert "отключены администратором" in calls[-1].text
            await feed(data="notifier:mode:off")
            control = app._set_notifier_global_enabled_sync(True, control["revision"])
            app._publish_notifier_control(control)
            assert subscription().mode == "off" and enqueue() is None
            with db.session() as s, s.begin():
                replacement = dict(control, bot_id=333333333, revision=control["revision"] + 1)
                write_control_tx(s, replacement)
            calls = await feed(data="notifier:mode:every")
            assert len(calls) == 1 and "обновлён" in calls[0].text
            assert subscription().mode == "off"
            with db.session() as s:
                assert s.scalar(select(func.count(db.Lead.id))) == 0
                assert s.scalar(select(func.count(db.WorkerNotification.id))) == 0
            print("OK global ban, replacement bot protection and financial records unchanged", flush=True)
        finally:
            if app._TRAFFER_NOTIFIER_RUNTIME:
                app._TRAFFER_NOTIFIER_RUNTIME.close(wait=True)
            await bot.session.close()


def main():
    try:
        db.ensure_schema()
        asyncio.run(checks())
    finally:
        db.engine.dispose()
        scratch.cleanup()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
