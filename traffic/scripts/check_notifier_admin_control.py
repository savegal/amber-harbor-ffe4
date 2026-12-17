"""Admin token setup, global policy and hot-reload checks; no real Telegram/DB."""

# ruff: noqa: E402
from __future__ import annotations

import asyncio
import json
from datetime import datetime, timezone
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from aiogram.exceptions import TelegramUnauthorizedError
from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.base import StorageKey
from aiogram.fsm.storage.memory import MemoryStorage
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import sessionmaker

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import app
import db
import features_ext
from db import Base, Lead, LeadIngestEvent, NotifierControlNotice, Offer, Setting
from db import (
    TrafferLeadNotification as Notice,
    TrafferNotifierSubscription as Subscription,
)
from db import Worker, WorkerNotification, WorkerOfferLink
from notifier_control import (
    SETTING_KEY,
    decrypt_token,
    encrypt_token,
    redact_token_text,
    read_control_tx,
    write_control_tx,
)

MAIN = "111111111:" + "A" * 35
TOKEN = "222222222:" + "B" * 35
ROTATED = "222222222:" + "C" * 35
OTHER = "333333333:" + "D" * 35
ADMIN = 91_001


class FakeBot:
    instances = []
    webhook = ""
    invalid = False
    probe_gate = None

    def __init__(self, token, **kwargs):
        self.token = token
        self.id = int(token.split(":")[0])
        self.username = f"notifier_{self.id}_bot"
        self.sent = []
        self.closed = False
        self.session = SimpleNamespace(close=self.close)
        self.instances.append(self)

    async def get_me(self, **kwargs):
        if self.probe_gate is not None:
            await self.probe_gate.wait()
        if self.invalid:
            raise TelegramUnauthorizedError(
                method=SimpleNamespace(), message="test invalid token"
            )
        return SimpleNamespace(
            id=self.id, username=self.username, first_name="Test <Bot>", is_bot=True
        )

    async def get_webhook_info(self, **kwargs):
        return SimpleNamespace(url=self.webhook)

    async def send_message(self, chat_id, text, **kwargs):
        self.sent.append((chat_id, text))

    async def close(self):
        self.closed = True


class Panel:
    def __init__(self, text="", user_id=ADMIN):
        self.text = text
        self.chat = SimpleNamespace(id=user_id, type="private")
        self.from_user = SimpleNamespace(
            id=user_id, username="admin", full_name="Admin"
        )
        self.history = []
        self.deleted = False

    async def delete(self):
        self.deleted = True

    async def answer(self, text, **kwargs):
        self.history.append((text, kwargs))
        return self

    async def edit_text(self, text, **kwargs):
        self.history.append((text, kwargs))
        return self


class Callback:
    def __init__(self, data, message=None, user_id=ADMIN):
        self.data, self.message = data, message or Panel(user_id=user_id)
        self.from_user = self.message.from_user
        self.answers = []

    async def answer(self, *args, **kwargs):
        self.answers.append((args, kwargs))


class FakeDispatcher:
    def __init__(self):
        self.running = 0
        self.max_running = 0
        self.started = []
        self.stop = asyncio.Event()

    async def start_polling(self, bot, **kwargs):
        self.stop.clear()
        self.started.append(bot.token)
        self.running += 1
        self.max_running = max(self.max_running, self.running)
        try:
            await self.stop.wait()
        finally:
            self.running -= 1

    async def stop_polling(self):
        self.stop.set()


async def wait_until(predicate, timeout=5):
    async with asyncio.timeout(timeout):
        while not predicate():
            await asyncio.sleep(0.02)


async def jobs_done():
    while app._NOTIFIER_ADMIN_TASKS:
        await asyncio.gather(*list(app._NOTIFIER_ADMIN_TASKS))


async def checks(Session, engine):
    initial = app._initialize_notifier_control_sync()
    assert initial["enabled"] is False and initial["token"] == ""
    app._publish_notifier_control(initial)
    cipher = encrypt_token(TOKEN, MAIN)
    assert TOKEN not in cipher and decrypt_token(cipher, MAIN) == TOKEN
    assert TOKEN not in redact_token_text(
        f"HTTP failed at https://api.telegram.org/bot{TOKEN}/sendMessage"
    )
    try:
        decrypt_token(cipher, OTHER)
        raise AssertionError("wrong key accepted")
    except ValueError:
        pass
    state = FSMContext(
        storage=MemoryStorage(),
        key=StorageKey(bot_id=111111111, chat_id=ADMIN, user_id=ADMIN),
    )
    await state.set_state(app.AdminNotifierTokenFlow.token)
    denied = Panel(TOKEN, user_id=99_999)
    await app.adm_notifier_token_received(denied, state)
    assert not denied.deleted and not denied.history
    invalid = Panel("not a token")
    await app.adm_notifier_token_received(invalid, state)
    assert invalid.deleted and not app._read_notifier_control_sync()["token"]

    # Cancel while the Telegram identity probe is in progress.
    FakeBot.probe_gate = asyncio.Event()
    message = Panel(TOKEN)
    await app.adm_notifier_token_received(message, state)
    assert message.deleted and app._NOTIFIER_ADMIN_TASKS
    await state.clear()
    FakeBot.probe_gate.set()
    await jobs_done()
    FakeBot.probe_gate = None
    assert not app._read_notifier_control_sync()["token"]

    await state.set_state(app.AdminNotifierTokenFlow.token)
    message = Panel(TOKEN)
    await app.adm_notifier_token_received(message, state)
    await jobs_done()
    data = await state.get_data()
    assert await state.get_state() == app.AdminNotifierTokenFlow.confirm.state
    assert TOKEN not in json.dumps(data) and TOKEN not in str(message.history)
    request_id = data["notifier_request_id"]
    await app.adm_notifier_save(
        Callback(f"adm_notifier_save:{request_id}", message), state
    )
    await jobs_done()
    control = app._read_notifier_control_sync()
    assert control["bot_id"] == 222222222 and not control["enabled"]
    with Session() as s:
        assert TOKEN not in s.scalar(
            select(Setting.value).where(Setting.key == SETTING_KEY)
        )
    assert (
        features_ext._worker_notifier_snapshot(1)[2]
        == "https://t.me/notifier_222222222_bot?start=notify"
    )
    text, markup = app._admin_notifier_view_sync()
    assert TOKEN not in text and "@notifier_222222222_bot" in text
    assert any(
        b.callback_data == "adm_notifier_token"
        for row in markup.inline_keyboard
        for b in row
    )
    print(
        "OK: private admin flow, cancellation, encrypted FSM/SQL and automatic profile link",
        flush=True,
    )

    # A SQLite writer must reserve before SELECT, just like PG FOR UPDATE.
    # Otherwise a concurrent identity refresh can write an obsolete token back.
    with Session() as locked_session:
        locked_control = read_control_tx(locked_session, for_update=True)
        concurrent = asyncio.create_task(
            asyncio.to_thread(
                app._set_notifier_global_enabled_sync, True, control["revision"]
            )
        )
        await asyncio.sleep(0.1)
        assert not concurrent.done(), (
            "concurrent configuration writer bypassed the lock"
        )
        locked_control["revision"] += 1
        write_control_tx(locked_session, locked_control)
        locked_session.commit()
    try:
        await concurrent
        raise AssertionError("stale configuration revision was accepted")
    except ValueError:
        pass
    control = app._read_notifier_control_sync()
    app._publish_notifier_control(control)
    print(
        "OK: concurrent SQLite configuration writers preserve revision checks",
        flush=True,
    )

    for bad_token, webhook, invalid_token in [
        (MAIN, "", False),
        (TOKEN, "https://example.invalid/hook", False),
        (TOKEN, "", True),
    ]:
        FakeBot.webhook, FakeBot.invalid = webhook, invalid_token
        try:
            await app._probe_notifier_token(encrypt_token(bad_token, MAIN))
            raise AssertionError("unsafe candidate accepted")
        except ValueError as exc:
            assert TOKEN not in str(exc)
        assert app._read_notifier_control_sync() == control
    FakeBot.webhook, FakeBot.invalid = "", False
    print(
        "OK: invalid/main-bot/webhook tokens leave the working configuration untouched",
        flush=True,
    )

    bot = FakeBot(TOKEN)
    app.notifier_bot = bot
    app._NOTIFIER_SWITCHING = False
    control = app._set_notifier_global_enabled_sync(True, control["revision"])
    app._publish_notifier_control(control)
    now = datetime.now(timezone.utc)
    serial = 0

    def enqueue():
        nonlocal serial
        serial += 1
        event_id, _ = app._enqueue_lead_ingest_once_sync(
            -100_910_001,
            "https://t.me/+scope",
            "scope",
            77_001,
            now,
            "uk",
            10_000 + serial,
        )
        with Session() as s:
            return s.scalar(select(Notice.id).where(Notice.ingest_event_id == event_id))

    first = enqueue()
    assert first is not None
    stale_revision = control["revision"]
    control = app._set_notifier_global_enabled_sync(False, stale_revision)
    app._publish_notifier_control(control)
    assert enqueue() is None
    try:
        app._set_notifier_global_enabled_sync(False, stale_revision)
        raise AssertionError("stale callback accepted")
    except ValueError:
        pass
    with Session() as s:
        notices = s.scalars(select(NotifierControlNotice)).all()
        assert len(notices) == 2  # connected, active workers only
        assert all(row.mode == "every" for row in s.scalars(select(Subscription)))
    assert not await app._deliver_traffer_lead_notification(first)
    await asyncio.gather(
        *[app._deliver_traffer_lead_notification(-row.id) for row in notices]
    )
    assert len(bot.sent) == 2 and all(
        "отключены администратором" in text for _, text in bot.sent
    )
    worker, subscription, status = app._connect_traffer_notifier_sync(91_003, 91_003)
    assert status == "ok" and "Самостоятельно включить" in app._notifier_status_text(
        worker, subscription
    )
    assert not app._notifier_batch_allowed_now({"policy_epoch": control["epoch"]}, bot)
    control = app._set_notifier_global_enabled_sync(True, control["revision"])
    app._publish_notifier_control(control)
    assert not await app._deliver_traffer_lead_notification(first)
    fresh = enqueue()
    assert await app._deliver_traffer_lead_notification(fresh)
    with Session() as s:
        assert s.scalar(select(func.count()).select_from(Lead)) == 0
        assert s.scalar(select(func.count()).select_from(LeadIngestEvent)) == 3
    print(
        "OK: global disable notice, no disabled-period events, no backlog after re-enable",
        flush=True,
    )

    # Cancellation of an already rate-waiting batch, then obsolete service notice.
    fresh = enqueue()
    app._get_traffer_notifier_runtime().pause(1)
    send = asyncio.create_task(app._deliver_traffer_lead_notification(fresh))
    await asyncio.sleep(0.1)
    control = app._set_notifier_global_enabled_sync(False, control["revision"])
    app._publish_notifier_control(control)
    assert not await send
    with Session() as s:
        unsent = s.scalar(
            select(NotifierControlNotice.id).where(
                NotifierControlNotice.policy_epoch == control["epoch"]
            )
        )
    control = app._set_notifier_global_enabled_sync(True, control["revision"])
    app._publish_notifier_control(control)
    assert not await app._deliver_traffer_lead_notification(-unsent)

    fresh = enqueue()
    old_epoch = control["epoch"]
    rotated = await app._probe_notifier_token(encrypt_token(ROTATED, MAIN))
    control = app._save_notifier_token_sync(rotated, control["revision"])
    app._publish_notifier_control(control)
    assert control["epoch"] == old_epoch
    with Session() as s:
        assert s.get(Subscription, 1).notifier_chat_id == 91_001
        assert s.get(Notice, fresh).status == "pending"
    other = await app._probe_notifier_token(encrypt_token(OTHER, MAIN))
    control = app._save_notifier_token_sync(other, control["revision"])
    app._publish_notifier_control(control)
    with Session() as s:
        assert all(
            row.notifier_chat_id is None for row in s.scalars(select(Subscription))
        )
        assert s.scalar(select(func.count()).select_from(WorkerNotification)) == 3
    assert control["epoch"] > old_epoch
    assert app._connect_traffer_notifier_sync(91_001, 91_001, bot.id)[2] == "changed"
    with Session() as s:
        assert s.get(Subscription, 1).notifier_chat_id is None
    assert not await app._deliver_traffer_lead_notification(fresh)
    with patch.object(app.CFG, "NOTIFIER_BOT_TOKEN", TOKEN):
        assert app._initialize_notifier_control_sync()["token"] == control["token"]
    print(
        "OK: rotation preserves binding; different bot resets binding and invites workers",
        flush=True,
    )

    # The supervisor must stop the retry wrapper as well as aiogram polling.
    # Otherwise hot replacement would hang and never switch to the new token.
    dispatcher = FakeDispatcher()
    shutdown = asyncio.Event()
    with patch.object(app, "notifier_dp", dispatcher):
        supervisor = asyncio.create_task(app._notifier_supervisor(shutdown))
        try:
            await wait_until(lambda: OTHER in dispatcher.started)
            assert not supervisor.done()
            replacement = await app._probe_notifier_token(encrypt_token(TOKEN, MAIN))
            control = app._save_notifier_token_sync(replacement, control["revision"])
            app._publish_notifier_control(control)
            await wait_until(lambda: TOKEN in dispatcher.started)
            assert dispatcher.max_running == 1
            assert not supervisor.done() and app.notifier_bot.id == 222222222
        finally:
            shutdown.set()
            if app._NOTIFIER_CONTROL_WAKE:
                app._NOTIFIER_CONTROL_WAKE.set()
            await asyncio.wait_for(supervisor, 5)
    assert dispatcher.running == 0 and app.notifier_bot is None
    print(
        "OK: live bot replacement and graceful shutdown without restarting main polling",
        flush=True,
    )

    # Existing database migration adds the epoch column without discarding rows.
    with engine.begin() as con:
        con.exec_driver_sql("DROP INDEX idx_traffer_notifications_epoch_worker")
        con.exec_driver_sql(
            "ALTER TABLE traffer_lead_notifications DROP COLUMN policy_epoch"
        )
    with patch.object(db, "engine", engine):
        db._migrate_notifier_control_columns()
        db._ensure_model_indexes()
    with Session() as s:
        assert s.scalar(select(func.count()).select_from(Notice)) > 0
        assert all(row.policy_epoch == 0 for row in s.scalars(select(Notice)))
    print("OK: non-destructive migration from pre-control schema", flush=True)


def main():
    with TemporaryDirectory(prefix="notifier_admin_") as temp:
        engine = create_engine(f"sqlite:///{Path(temp) / 'test.sqlite3'}")
        Session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
        Base.metadata.create_all(engine)
        with Session.begin() as s:
            s.add_all(
                [
                    Worker(
                        id=i,
                        tg_id=91_000 + i,
                        display_name=f"Worker {i}",
                        is_approved=True,
                        is_blocked=i == 4,
                    )
                    for i in range(1, 5)
                ]
            )
            s.add(
                Offer(
                    id=1,
                    channel_id=-100_910_001,
                    title="Offer",
                    price_uah=100,
                    description="",
                    is_open=True,
                )
            )
            s.flush()
            s.add_all(
                [
                    Subscription(
                        worker_id=i,
                        mode="every",
                        notifier_chat_id=91_000 + i if i != 3 else None,
                    )
                    for i in range(1, 5)
                ]
            )
            s.add(
                WorkerOfferLink(
                    worker_id=1,
                    offer_id=1,
                    invite_link="https://t.me/+scope",
                    invite_code="scope",
                    link_name="scope",
                )
            )

        async def show_panel(c):
            text, markup = app._admin_notifier_view_sync()
            await c.message.edit_text(text, reply_markup=markup)

        with (
            patch.object(app, "session", Session),
            patch.object(db, "SessionLocal", Session),
            patch.object(features_ext, "session", Session),
            patch.object(app.CFG, "BOT_TOKEN", MAIN),
            patch.object(app.CFG, "NOTIFIER_BOT_TOKEN", ""),
            patch.object(app, "Bot", FakeBot),
            patch.object(app, "_create_telegram_bot", FakeBot),
            patch.object(app, "is_admin", lambda user_id: user_id == ADMIN),
            patch.object(app, "is_owner", lambda user_id: user_id == ADMIN),
            patch.object(app, "_show_admin_notifier_panel", show_panel),
            patch.object(app, "notifier_bot", None),
            patch.object(app, "_NOTIFIER_CONTROL_CACHE", None),
            patch.object(app, "_NOTIFIER_SWITCHING", False),
            patch.object(app, "_NOTIFIER_RUNTIME_ERROR", ""),
            patch.object(app, "_TRAFFER_NOTIFIER_RUNTIME", None),
        ):
            try:
                asyncio.run(checks(Session, engine))
            finally:
                if app._TRAFFER_NOTIFIER_RUNTIME:
                    app._TRAFFER_NOTIFIER_RUNTIME.close()
        engine.dispose()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
