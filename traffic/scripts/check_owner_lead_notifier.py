"""Owner team feed: legacy DB upgrade, real routing and delivery, fake Telegram.

OWNER_NOTIFIER_TEST_DATABASE_URL must point to a disposable PostgreSQL database.
Default: a fresh temporary SQLite database; no production data/API is used.
"""
# ruff: noqa: E402
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
scratch = TemporaryDirectory(prefix="owner_notifier_")
os.environ.update(
    DATABASE_URL=os.environ.get("OWNER_NOTIFIER_TEST_DATABASE_URL") or
                 "sqlite:///" + (Path(scratch.name) / "check.db").as_posix(),
    APP_ENV="development", BOT_TOKEN="111111111:" + "A" * 35, ADMIN_IDS="999,998",
    NOTIFIER_BOT_TOKEN="", LEAD_NOTIFIER_BOT_TOKEN="",
)

from aiogram import Bot
from aiogram.client.session.base import BaseSession
from aiogram.exceptions import TelegramForbiddenError, TelegramRetryAfter
from aiogram.methods import AnswerCallbackQuery, EditMessageText, SendMessage
from aiogram.types import Message, Update
from sqlalchemy import MetaData, Table, func, inspect, select, update
from sqlalchemy.schema import CreateTable

import app
import db
from notifier_control import encrypt_token, write_control_tx

OWNER, OTHER_OWNER, A, B, BLOCKED = 999, 998, 910001, 910002, 910003
TOKEN = "222222222:" + "B" * 35
CHANNEL = -100910001
Notice = db.TrafferLeadNotification
Subscription = db.TrafferNotifierSubscription
NOW = datetime.now(timezone.utc)


class Telegram(BaseSession):
    def __init__(self):
        super().__init__()
        self.calls = []
        self.error = None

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
            if self.error and isinstance(method, SendMessage):
                error, self.error = self.error, None
                raise error
            return Message.model_validate({
                "message_id": len(self.calls), "date": 1,
                "chat": {"id": method.chat_id, "type": "private"}, "text": method.text,
            }, context={"bot": bot})
        raise AssertionError(type(method).__name__)


def legacy_database(*, previous_owner_feed=False):
    """Build the previous production schema and retain an old first-mode latch."""
    db.Base.metadata.create_all(db.engine)
    with db.engine.begin() as con:
        for table in (Notice.__table__, Subscription.__table__):
            ddl = str(CreateTable(table).compile(dialect=con.dialect))
            ddl = ddl.replace(", 'offer'", "")
            if not previous_owner_feed:
                ddl = ddl.replace(", 'all'", "")
            if table.name == Notice.__tablename__:
                ddl = "\n".join(line for line in ddl.splitlines()
                                if "source_kind" not in line and (
                                    previous_owner_feed or not any(name in line for name in (
                                        "source_worker_id", "source_tg_id", "source_label"))))
                if not previous_owner_feed:
                    ddl = ddl.replace(
                        "uq_traffer_lead_notifications_event_recipient UNIQUE (ingest_event_id, worker_id)",
                        "uq_traffer_lead_notifications_ingest_event UNIQUE (ingest_event_id)")
            con.exec_driver_sql(f"DROP TABLE {table.name}")
            con.exec_driver_sql(ddl)
            if table.name == Notice.__tablename__ and previous_owner_feed:
                con.exec_driver_sql(
                    "CREATE INDEX idx_traffer_notifications_source_batch ON traffer_lead_notifications "
                    "(worker_id, offer_id, delivery_mode, source_worker_id, id) "
                    "WHERE status IN ('pending', 'retry') AND delivery_mode = 'all'"
                )
    with db.session() as s, s.begin():
        # The fixture's prices are already cents, matching existing production DBs.
        s.add(db.Setting(key="prices_in_cents", value="1"))
        workers = {}
        for tg_id in (OWNER, OTHER_OWNER, A, B, BLOCKED):
            worker = db.Worker(tg_id=tg_id, display_name=f"Worker <{tg_id}>",
                               username=f"user_{tg_id}", is_approved=True,
                               is_blocked=tg_id == BLOCKED)
            s.add(worker)
            s.flush()
            workers[tg_id] = int(worker.id)
        offer = db.Offer(title="Owner <feed>", description="", channel_id=CHANNEL,
                         is_open=True, price_uah=100)
        s.add(offer)
        s.flush()
        offer_id = int(offer.id)
        for tg_id in workers:
            s.add(db.WorkerOfferLink(offer_id=offer_id, worker_id=workers[tg_id],
                                    invite_link=f"https://t.me/+Owner{tg_id}",
                                    invite_code=f"Owner{tg_id}", link_name="Owner"))
    with db.engine.begin() as con:
        old_subscription = Table(Subscription.__tablename__, MetaData(), autoload_with=con)
        old_notice = Table(Notice.__tablename__, MetaData(), autoload_with=con)
        con.execute(old_subscription.insert().values(worker_id=workers[A], mode="first",
                    notifier_chat_id=A, updated_at=NOW))
        con.execute(old_notice.insert().values(ingest_event_id=500000,
                    worker_id=workers[A], offer_id=offer_id, recipient_tg_id=A,
                    delivery_mode="first", first_scope_key=f"worker:{workers[A]}:offer:{offer_id}",
                    offer_title="Old first", event_at=NOW, status="sent", attempts=0,
                    last_error="", policy_epoch=1))
        con.execute(old_notice.insert().values(ingest_event_id=500001,
                    worker_id=workers[A], offer_id=offer_id, recipient_tg_id=A,
                    delivery_mode="every", offer_title="Old pending", event_at=NOW,
                    status="retry", attempts=2, next_attempt_at=NOW,
                    last_error="temporary failure", policy_epoch=1))
        if previous_owner_feed:
            con.execute(old_subscription.insert().values(worker_id=workers[OWNER], mode="all",
                        notifier_chat_id=OWNER, updated_at=NOW))
            con.execute(old_notice.insert().values(ingest_event_id=500003,
                        worker_id=workers[OWNER], offer_id=offer_id, recipient_tg_id=OWNER,
                        delivery_mode="all", source_worker_id=workers[A], source_tg_id=A,
                        source_label="Old worker", offer_title="Old owner feed", event_at=NOW,
                        status="sent", attempts=0, last_error="", policy_epoch=1))
    db.ensure_schema()
    db._migrate_notifier_owner_feed()  # An already upgraded DB remains unchanged.
    with db.session() as s:
        old = s.scalar(select(Notice).where(Notice.ingest_event_id == 500000))
        assert old.status == "sent" and old.first_scope_key and old.source_label == ""
        assert s.get(Subscription, workers[A]).mode == "first"
        pending = s.scalar(select(Notice).where(Notice.ingest_event_id == 500001))
        assert pending.status == "retry" and pending.attempts == 2 and pending.last_error == "temporary failure"
        if previous_owner_feed:
            assert s.get(Subscription, workers[OWNER]).mode == "all"
            previous = s.scalar(select(Notice).where(Notice.ingest_event_id == 500003))
            assert previous.source_label == "Old worker" and previous.source_kind == ""
    assert any(set(item["column_names"]) == {"ingest_event_id", "worker_id"}
               for item in inspect(db.engine).get_unique_constraints(Notice.__tablename__))
    print("OK existing DB upgrade preserves personal settings, queue and first-mode latch", flush=True)
    return workers, offer_id


async def checks(workers, offer_id):
    api = Telegram()
    bot = Bot(TOKEN, session=api)
    serial = 0
    errors = []
    with db.session() as s, s.begin():
        control = dict(revision=1, epoch=1, enabled=True, bot_id=bot.id,
                       username="owner_notifier_bot", title="Notifier",
                       token=encrypt_token(TOKEN, app.CFG.BOT_TOKEN))
        write_control_tx(s, control)

    async def record_error(text, **kwargs):
        errors.append(text)

    async def no_wait(*args, **kwargs):
        pass

    async def feed(text=None, *, data=None, user=OWNER):
        nonlocal serial
        serial += 1
        actor = {"id": user, "first_name": "Worker", "is_bot": False}
        message = {"message_id": serial, "date": 1,
                   "chat": {"id": user, "type": "private"}, "from": actor, "text": text or "Mode"}
        if data is None:
            payload = {"update_id": serial, "message": message}
        else:
            message["from"] = {"id": bot.id, "first_name": "Notifier", "is_bot": True}
            payload = {"update_id": serial, "callback_query": {"id": str(serial), "from": actor,
                       "chat_instance": "owner-feed", "data": data, "message": message}}
        before = len(api.calls)
        await app.notifier_dp.feed_update(bot, Update.model_validate(payload, context={"bot": bot}))
        assert not errors, errors
        return api.calls[before:]

    def subscription(tg_id):
        with db.session() as s:
            return s.get(Subscription, workers[tg_id])

    def enqueue(tg_id=A, *, update_id=None):
        nonlocal serial
        serial += 1
        event_id, created = app._enqueue_lead_ingest_once_sync(
            CHANNEL, f"https://t.me/+Owner{tg_id}", f"Owner{tg_id}", 810001, NOW,
            telegram_update_id=update_id or 10000 + serial)
        with db.session() as s:
            rows = s.scalars(select(Notice).where(Notice.ingest_event_id == event_id)).all()
        return event_id, created, {int(row.recipient_tg_id): int(row.id) for row in rows}

    def status(row_id):
        with db.session() as s:
            return s.get(Notice, row_id).status

    with (patch.object(app, "notifier_bot", bot), patch.object(app, "_NOTIFIER_SWITCHING", False),
          patch.object(app, "_NOTIFIER_CONTROL_CACHE", app._public_notifier_control(control)),
          patch.object(app, "_TRAFFER_NOTIFIER_RUNTIME", None),
          patch.object(app, "notify_admins", record_error)):
        runtime = app._get_traffer_notifier_runtime()
        try:
            with patch.object(runtime, "wait_slot", no_wait):
                for user in (OWNER, OTHER_OWNER):
                    calls = await feed("/start", user=user)
                    assert any(button.callback_data == "notifier:mode:all"
                               for row in calls[-1].reply_markup.inline_keyboard for button in row)
                    await feed(data="notifier:mode:all", user=user)
                    assert subscription(user).mode == "all"
                calls = await feed("/start", user=A)
                assert not any(button.callback_data == "notifier:mode:all"
                               for row in calls[-1].reply_markup.inline_keyboard for button in row)
                calls = await feed(data="notifier:mode:all", user=A)
                assert len(calls) == 1 and calls[0].show_alert and "владельцу" in calls[0].text
                await feed(data="notifier:mode:every", user=A)
                print("OK owner-only mode visibility and forged callback rejection", flush=True)

                assert subscription(B) is None
                unconnected = enqueue(B)[2]
                assert set(unconnected) == {OWNER, OTHER_OWNER}  # No personal subscription.
                assert await app._deliver_traffer_lead_notification(unconnected[OWNER])
                await feed("/start", user=B)  # Remains off.
                event, _, first = enqueue(update_id=600000)
                _, created, duplicate = enqueue(update_id=600000)
                assert not created and duplicate == first
                _, _, second = enqueue()
                _, _, other = enqueue(B)
                _, _, own = enqueue(OWNER)
                assert set(first) == {A, OWNER, OTHER_OWNER}
                assert set(other) == {OWNER, OTHER_OWNER}  # Worker B's mode is off.
                assert set(own) == {OWNER, OTHER_OWNER}  # No duplicate personal copy.
                assert enqueue(BLOCKED)[2] == {} and enqueue(123456)[2] == {}
                with db.session() as s, s.begin():
                    stored = s.get(db.LeadIngestEvent, event)
                    app._queue_traffer_lead_notification_tx(s, stored)
                    assert s.scalar(select(func.count(Notice.id)).where(Notice.ingest_event_id == event)) == 3
                batch = app._prepare_traffer_notification_batch_sync(first[OWNER])
                assert set(batch["ids"]) == {first[OWNER], second[OWNER]}
                assert "+2 заявок" in batch["text"] and f"Worker &lt;{A}&gt; · @user_{A}" in batch["text"]
                assert f"user_{B}" not in batch["text"] and "Owner &lt;feed&gt;" in batch["text"]
                assert await app._deliver_traffer_lead_notification(first[OWNER])
                assert status(second[OWNER]) == "sent" and status(other[OWNER]) == "pending"
                assert await app._deliver_traffer_lead_notification(first[A])
                assert "Траффер:" not in api.calls[-1].text
                assert await app._deliver_traffer_lead_notification(own[OWNER])
                assert "Твоя заявка:" in api.calls[-1].text
                print("OK all sources including personal-off workers, exact recipients and per-author batches", flush=True)

                # Renaming a source does not rewrite older evidence or mix labels.
                with db.session() as s, s.begin():
                    s.get(db.Worker, workers[B]).display_name = "Renamed"
                renamed = enqueue(B)[2]
                batch = app._prepare_traffer_notification_batch_sync(other[OWNER])
                assert batch["ids"] == [other[OWNER]] and "Renamed" not in batch["text"]
                assert "Renamed" in app._prepare_traffer_notification_batch_sync(renamed[OWNER])["text"]
                api.error = TelegramRetryAfter(method=SendMessage(chat_id=OWNER, text="retry"),
                                               message="retry", retry_after=2)
                assert not await app._deliver_traffer_lead_notification(other[OWNER])
                assert status(other[OWNER]) == "retry"
                with db.session() as s, s.begin():
                    s.get(Notice, other[OWNER]).next_attempt_at = NOW - timedelta(seconds=1)
                assert await app._deliver_traffer_lead_notification(other[OWNER])
                api.error = TelegramForbiddenError(method=SendMessage(chat_id=OWNER, text="blocked"),
                                                   message="bot was blocked")
                assert not await app._deliver_traffer_lead_notification(renamed[OWNER])
                assert subscription(OWNER).notifier_chat_id is None
                assert subscription(A).notifier_chat_id == A
                assert subscription(OTHER_OWNER).notifier_chat_id == OTHER_OWNER
                await feed("/start")
                assert subscription(OWNER).mode == "all" and status(renamed[OWNER]) == "pending"
                print("OK author snapshots, rate-limit retry and independent reconnect", flush=True)

                # Losing ownership immediately blocks a stored all-mode feed.
                with patch.object(app.CFG, "ADMIN_IDS", [OTHER_OWNER]):
                    assert not app._prepare_traffer_notification_batch_sync(renamed[OWNER])
                    assert status(renamed[OWNER]) == "superseded"
                    assert OWNER not in enqueue(A)[2]
                    calls = await feed(data="notifier:mode:all")
                    assert calls[0].show_alert
                # A forged persisted mode cannot expose other workers to a traffer.
                with db.session() as s, s.begin():
                    s.get(Subscription, workers[B]).mode = "all"
                assert B not in enqueue(B)[2]
                print("OK ownership revocation and invalid persisted mode are fail-closed", flush=True)

            # Switching away while waiting for a slot cancels the old owner feed.
            pending = enqueue(A)[2]
            ready, proceed = asyncio.Event(), asyncio.Event()

            async def gated_slot(*args, reserve=True, **kwargs):
                if not reserve:
                    ready.set()
                    await proceed.wait()

            with patch.object(runtime, "wait_slot", gated_slot):
                sending = asyncio.create_task(app._deliver_traffer_lead_notification(pending[OWNER]))
                await asyncio.wait_for(ready.wait(), timeout=5)
                await feed(data="notifier:mode:every")
                proceed.set()
                assert not await sending
            assert status(pending[OWNER]) == "superseded" and status(pending[A]) == "pending"
            assert set(enqueue(A)[2]) == {A, OTHER_OWNER}
            assert set(enqueue(OWNER)[2]) == {OWNER, OTHER_OWNER}
            with patch.object(runtime, "wait_slot", no_wait):
                await feed(data="notifier:mode:off")
                assert OWNER not in enqueue(OWNER)[2]
                await feed(data="notifier:mode:all")
                resumed = enqueue(A)[2]
                assert OWNER in resumed
                disabled = app._set_notifier_global_enabled_sync(False, control["revision"])
                app._publish_notifier_control(disabled)
                assert enqueue(A)[2] == {}
                calls = await feed(data="notifier:mode:all")
                assert calls[0].show_alert
                assert not any(button.callback_data == "notifier:mode:all"
                               for row in calls[-1].reply_markup.inline_keyboard for button in row)
            print("OK personal mode switch cancels queued feed, global ban applies to owners", flush=True)

            with db.session() as s, s.begin():
                s.execute(update(Notice).where(Notice.delivery_mode == "all", Notice.status == "sent")
                          .values(created_at=NOW - timedelta(days=100)))
            app._cleanup_traffer_lead_notifications_sync()
            with db.session() as s:
                assert s.scalar(select(func.count(Notice.id)).where(Notice.delivery_mode == "all",
                                                                  Notice.status == "sent")) == 0
                assert s.scalar(select(Notice.id).where(Notice.first_scope_key.is_not(None))) is not None
                assert s.scalar(select(func.count(db.Lead.id))) == 0
                assert s.scalar(select(func.count(db.WorkerNotification.id))) == 0
            print("OK owner-feed retention, old first-mode latch and financial/statistical independence", flush=True)
        finally:
            runtime.close(wait=True)
            await bot.session.close()


def main():
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    try:
        workers, offer_id = legacy_database()
        asyncio.run(checks(workers, offer_id))
        return 0
    finally:
        db.engine.dispose()
        scratch.cleanup()


if __name__ == "__main__":
    raise SystemExit(main())
