"""Fault injection and real main-bot routes alongside account automation.

Only disposable databases and a fake Telegram API. Never starts polling.
"""

# ruff: noqa: E402 -- configure the isolated fixture before importing the app.
from __future__ import annotations

import asyncio
from datetime import timedelta
import os
from pathlib import Path
import sys
import threading
from unittest.mock import AsyncMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import check_profile_autoresponder as fixture
from scripts.check_autoresponder_regressions import bind, capture, repo
from aiogram import Bot
from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.base import StorageKey
from aiogram.methods import SendMessage
from aiogram.types import Message, Update
from sqlalchemy import event, func, select
from autoresponder_models import (
    ReplyAlias,
    ReplyCampaign,
    ReplyInbox,
    ReplyJob,
    ReplyNotice,
)
from autoresponder_service import AUTOMATION, Automation, now
from autoresponder_ui import AutomationIngressMiddleware, ReplyInput
from queue_polling import due, signal_due_queues, wait_for_work

db, app = fixture.db, fixture.app


def message_update(bot, user=51001, text="/start", callback=None, serial=1):
    sender = dict(id=user, is_bot=False, first_name="Isolation")
    msg = dict(
        message_id=serial,
        date=int(now().timestamp()),
        chat=dict(id=user, type="private"),
        from_user=sender,
        text=text,
    )
    content = dict(message=msg)
    if callback:
        msg["from_user"] = dict(id=bot.id, is_bot=True, first_name="Bot")
        content = dict(
            callback_query=dict(
                id=str(serial),
                from_user=sender,
                chat_instance="test",
                data=callback,
                message=msg,
            )
        )
    return Update.model_validate(
        dict(update_id=serial, **content), context={"bot": bot}
    )


async def failed_helper_lookup():
    api = fixture.API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    for update in (message_update(bot), message_update(bot, callback="menu")):
        handler = AsyncMock(return_value="main handled")
        with patch.object(
            AUTOMATION.repo,
            "helper_account",
            side_effect=RuntimeError("AR lookup failed"),
        ):
            result = await AutomationIngressMiddleware()(handler, update, {})
        assert result == "main handled"
        handler.assert_awaited_once()


async def failed_access_hook():
    api = fixture.API()
    bind(api, 51002, 52002, "access-hook")

    def fail(_conn, _cursor, statement, _params, _context, _many):
        if statement.startswith("UPDATE ar_jobs"):
            if _conn.dialect.name == "postgresql":
                _conn.exec_driver_sql(
                    "SELECT * FROM ar_deliberately_missing_isolation_table"
                )
            raise RuntimeError("AR access table unavailable")

    event.listen(db.engine, "before_cursor_execute", fail)
    try:
        with db.session() as s, s.begin():
            s.scalar(
                select(db.Worker).where(db.Worker.tg_id == 51002)
            ).is_blocked = True
    finally:
        event.remove(db.engine, "before_cursor_execute", fail)
    with db.session() as s:
        assert s.scalar(select(db.Worker).where(db.Worker.tg_id == 51002)).is_blocked


async def failed_runtime_start():
    engine = Automation()
    fake_bot = object()
    loop = asyncio.get_running_loop()
    retried = asyncio.Event()
    attempts = 0

    def fail_recovery():
        nonlocal attempts
        attempts += 1
        if attempts == 2:
            loop.call_soon_threadsafe(retried.set)
        raise RuntimeError("AR recovery failed")

    with patch.object(engine.repo, "recover", side_effect=fail_recovery):
        # The old entry point exits on the first exception; the isolated one must stay alive.
        entry = getattr(engine, "run_isolated", engine.run)
        task = asyncio.create_task(
            entry(fake_bot, retry_delay=0.02)
            if hasattr(engine, "run_isolated")
            else entry(fake_bot)
        )
        try:
            await asyncio.wait_for(retried.wait(), timeout=5)
            assert not task.done(), (
                "Automation failure escaped into the main runtime supervisor"
            )
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
    source = Path(app.__file__).read_text(encoding="utf-8")
    assert "_autoresponder.AUTOMATION.run_isolated(bot)" in source


async def independent_main_routes():
    class API(fixture.API):
        def __init__(self):
            super().__init__()
            self.entered, self.release = asyncio.Event(), asyncio.Event()

        async def make_request(self, bot, method, timeout=None):
            if isinstance(method, (app._SendRichMessage, app._EditRichMessageText)):
                self.calls.append(method)
                return Message.model_validate(
                    dict(
                        message_id=len(self.calls),
                        date=int(now().timestamp()),
                        chat=dict(id=method.chat_id, type="private"),
                        text="Native statistics table",
                    ),
                    context={"bot": bot},
                )
            if isinstance(method, SendMessage) and method.business_connection_id:
                self.entered.set()
                await self.release.wait()
            return await super().make_request(bot, method, timeout)

    api = API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)

    async def no_wait():
        pass

    AUTOMATION.pacer.wait = no_wait
    bind(api, 51001, 52001, "main-isolation")
    with db.session() as s, s.begin():
        s.add(
            db.Offer(
                title="Isolation offer",
                description="Test",
                channel_id=-10051001,
                price_uah=100,
                is_open=True,
            )
        )
    capture("main-isolation", 53001)
    await AUTOMATION.process_inbox(bot, repo.claim(ReplyInbox))
    task = asyncio.create_task(AUTOMATION.process_job(bot, repo.claim(ReplyJob)))
    errors = []

    async def capture_error(error):
        errors.append(error.exception)
        return True

    app.dp.errors.register(capture_error)
    original_bot = app.bot
    app.bot = bot
    try:
        await asyncio.wait_for(api.entered.wait(), 2)
        state = FSMContext(
            app.dp.storage, StorageKey(bot_id=bot.id, chat_id=51001, user_id=51001)
        )
        await state.set_state(ReplyInput.value)
        await state.update_data(ar_field="reply_text")
        before_text = repo.snapshot(51001)["reply_text"]
        for serial, callback in enumerate(
            ("menu", "offers", "my_stats", "history", "profile"), 100
        ):
            await asyncio.wait_for(
                app.dp.feed_update(
                    bot, message_update(bot, callback=callback, serial=serial)
                ),
                3,
            )
        assert not errors, errors
        assert repo.snapshot(51001)["reply_text"] == before_text, (
            "Main navigation was saved as an auto-reply"
        )
        assert not await state.get_state(), "Automation editor trapped main navigation"
        # Channel join events go directly to the durable MAIN request queue.
        update = Update.model_validate(
            dict(
                update_id=200,
                chat_join_request=dict(
                    chat=dict(id=-10051001, type="channel", title="Main channel"),
                    date=int(now().timestamp()),
                    from_user=dict(id=53010, is_bot=False, first_name="Real applicant"),
                    user_chat_id=53010,
                ),
            ),
            context={"bot": bot},
        )
        await asyncio.wait_for(app.dp.feed_update(bot, update), 3)
        with db.session() as s:
            assert (
                s.scalar(
                    select(func.count())
                    .select_from(db.LeadIngestEvent)
                    .where(db.LeadIngestEvent.user_tg_id == 53010)
                )
                == 1
            )
            assert s.scalar(select(func.count()).select_from(db.Lead)) == 0
        assert not errors, errors
    finally:
        api.release.set()
        await asyncio.gather(task, return_exceptions=True)
        app.bot = original_bot


async def cancelled_sql_finishes_before_reset():
    engine = Automation()
    entered, release = threading.Event(), threading.Event()

    def slow_sql(_id):
        entered.set()
        assert release.wait(5)
        return None

    with patch.object(engine.repo, "apply_inbox", side_effect=slow_sql):
        task = asyncio.create_task(engine.process_inbox(None, {"id": "slow"}))
        try:
            assert await asyncio.to_thread(entered.wait, 2)
            task.cancel()
            await asyncio.sleep(0.03)
            assert not task.done(), (
                "Reset could proceed while automation SQL was still running"
            )
        finally:
            release.set()
            await asyncio.gather(task, return_exceptions=True)


async def wipe_includes_automation():
    # No invite URLs: this invokes only local cleanup, never Telegram.
    with db.session() as s, s.begin():
        s.add(ReplyAlias(username="old_alias", peer_id=53001))
        s.add(ReplyCampaign(id="aaaaaaaaaaaa", owner_id=999, created_at=now()))
        s.add(
            ReplyNotice(
                id="a" * 32, chat_id=51001, text="Old notice", available_at=now()
            )
        )

    class API(fixture.API):
        def __init__(self):
            super().__init__()
            self.entered = asyncio.Event()

        async def make_request(self, bot, method, timeout=None):
            if isinstance(method, SendMessage) and method.business_connection_id:
                self.entered.set()
                await asyncio.Event().wait()
            return await super().make_request(bot, method, timeout)

    api = API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    capture("main-isolation", 53030, 3)
    engine = asyncio.create_task(AUTOMATION.run_isolated(bot))
    try:
        await asyncio.wait_for(api.entered.wait(), 5)
        assert await asyncio.wait_for(app._wipe_all_data(), 5), (
            "Automation prevented the main data wipe"
        )
        assert not engine.done(), "Data reset killed the optional runtime supervisor"
        await asyncio.sleep(0.05)
        with db.session() as s:
            for table in db.Base.metadata.sorted_tables:
                if table.name.startswith("ar_"):
                    assert not s.scalar(select(func.count()).select_from(table)), (
                        f"Data wipe left {table.name} behind"
                    )
    finally:
        engine.cancel()
        await asyncio.gather(engine, return_exceptions=True)


async def idle_queue_wakeup():
    # An urgent message must wake both idle consumers, but never wake the
    # normal lane or be claimed by the read-only poll itself.
    stamp = now()
    key = "polling-test"
    with db.session() as s, s.begin():
        s.add(ReplyNotice(id=key, chat_id=101, text="test", status="queued_urgent",
                          available_at=stamp + timedelta(seconds=1)))
    urgent, normal = asyncio.Event(), asyncio.Event()
    checks = {
        urgent: due(ReplyNotice, ReplyNotice.id == key, ReplyNotice.status == "queued_urgent"),
        normal: due(ReplyNotice, ReplyNotice.id == key, ReplyNotice.status == "queued"),
    }
    first_poll = asyncio.Event()

    async def read(query):
        result = query()
        first_poll.set()
        return result

    poller = asyncio.create_task(signal_due_queues(read, checks, clock=lambda: stamp, interval=0.01))
    workers = [asyncio.create_task(wait_for_work(urgent)) for _ in range(2)]
    try:
        await asyncio.wait_for(first_poll.wait(), 2)
        assert not any(task.done() for task in workers)
        stamp += timedelta(seconds=2)
        await asyncio.wait_for(asyncio.gather(*workers), 2)
        assert not normal.is_set()
        with db.session() as s:
            assert s.get(ReplyNotice, key).status == "queued_urgent"
    finally:
        for task in [poller, *workers]:
            task.cancel()
        await asyncio.gather(poller, *workers, return_exceptions=True)
        with db.session() as s, s.begin():
            s.delete(s.get(ReplyNotice, key))


async def run():
    failures = []
    for check in (
        idle_queue_wakeup,
        failed_helper_lookup,
        failed_access_hook,
        failed_runtime_start,
        independent_main_routes,
        cancelled_sql_finishes_before_reset,
        wipe_includes_automation,
    ):
        try:
            await check()
            print("PASS", check.__name__, flush=True)
        except Exception as exc:
            failures.append(check.__name__)
            print("FAIL", check.__name__, type(exc).__name__, str(exc), flush=True)
    assert not failures, failures
    print("AUTORESPONDER_MAIN_ISOLATION_OK", flush=True)


if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

    async def main():
        try:
            await run()
        finally:
            await db.async_engine.dispose()

    try:
        db.ensure_schema()
        asyncio.run(main())
    finally:
        db.engine.dispose()
        fixture.scratch.cleanup()
