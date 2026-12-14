"""Conditional delivery races, safe journal retries and primary lead priority."""
# ruff: noqa: E402 -- replace production credentials before application imports.
from __future__ import annotations

import argparse
import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
import os
from pathlib import Path
import sys
import threading
import time
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import check_autoresponder_request_messages as fixture
from aiogram import Bot
from aiogram.exceptions import TelegramNetworkError, TelegramRetryAfter
from aiogram.methods import SendMessage
from aiogram.types import Message
from sqlalchemy import event, select, text
from sqlalchemy.exc import DBAPIError, SQLAlchemyError

import autoresponder_requests as requests
import autoresponder_service as service
from autoresponder_admin import AdminEngine
from autoresponder_models import ReplyInbox, ReplyJob, ReplyOutgoing, ReplyRequestMessageConfig

db, repo, STORE = fixture.db, fixture.repo, requests.REQUEST_STORE
OWNER, WORKER, ACCOUNT, CHANNEL = 999, 981001, 982001, -100983001


async def checks(legacy):
    clock = [service.now().replace(microsecond=0)]
    serial = [100000]

    class API(fixture.API):
        def __init__(self):
            super().__init__()
            self.gate = None
            self.started, self.release = asyncio.Event(), asyncio.Event()
            self.server_lag = 0
            self.uncertain = False
            self.last_result = None

        async def make_request(self, bot, method, timeout=None):
            if isinstance(method, SendMessage) and method.business_connection_id:
                self.calls.append(method)
                sent = clock[0]
                if method.chat_id == self.gate:
                    self.gate = None
                    self.started.set()
                    await self.release.wait()
                    sent += timedelta(seconds=self.server_lag)
                    if self.uncertain:
                        raise TelegramNetworkError(method=method, message="No acknowledgement")
                if self.fail_next:
                    failure, self.fail_next = self.fail_next, None
                    if failure == "rate":
                        raise TelegramRetryAfter(method=method, message="Rate limit", retry_after=1)
                    raise TelegramNetworkError(method=method, message="Unknown outcome")
                self.last_result = Message(message_id=len(self.calls), date=sent.replace(microsecond=0),
                    chat={"id": method.chat_id, "type": "private"}, text=method.text)
                return self.last_result
            return await super().make_request(bot, method, timeout)

    api = API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    service.AUTOMATION.pacer.wait = fixture.fixture.no_wait
    engine = AdminEngine(STORE)
    with db.session() as s, s.begin():
        s.add(db.Worker(tg_id=OWNER, display_name="Owner", is_approved=True))
        offer = db.Offer(title="Reliability", description="", channel_id=CHANNEL,
                         is_open=True, price_uah=100)
        s.add(offer)
        s.flush()
        offer_id = offer.id
    fixture.fixture.bind(api, WORKER, ACCOUNT, "reliability")
    with db.session() as s, s.begin():
        wid = s.scalar(select(db.Worker.id).where(db.Worker.tg_id == WORKER))
        s.add(db.WorkerOfferLink(worker_id=wid, offer_id=offer_id,
            invite_link="https://t.me/+Reliability", invite_code="Reliability", link_name="Test"))
    repo.change(WORKER, "button_url", "https://t.me/+Reliability")

    async def incoming(peer, photo=False):
        serial[0] += 1
        fields = dict(message_id=serial[0], date=clock[0].replace(microsecond=0),
            chat={"id": peer, "type": "private"},
            from_user={"id": peer, "is_bot": False, "first_name": "Lead"},
            business_connection_id="reliability")
        if photo:
            fields["photo"] = [{"file_id": "image", "file_unique_id": "image", "width": 10, "height": 10}]
        else:
            fields["text"] = "Hello"
        assert repo.capture(Message.model_validate(fields), serial[0])
        await service.AUTOMATION.process_inbox(bot, repo.claim(ReplyInbox))

    def rows(peer):
        with db.session() as s:
            return list(s.scalars(select(ReplyOutgoing).where(
                ReplyOutgoing.source == "request", ReplyOutgoing.peer_id == peer)))

    async def normal_ready(peer):
        clock[0] += timedelta(seconds=1)
        await incoming(peer)
        await service.AUTOMATION.process_job(bot, repo.claim(ReplyJob))
        clock[0] += timedelta(seconds=11)
        await incoming(peer, True)
        STORE.enqueue()
        assert len(rows(peer)) == 1
        return rows(peer)[0].id

    with patch("autoresponder_service.now", side_effect=lambda: clock[0]), \
         patch("autoresponder_requests.now", side_effect=lambda: clock[0]), \
         patch("autoresponder_admin_store.now", side_effect=lambda: clock[0]), \
         patch("autoresponder_policy.now", side_effect=lambda: clock[0]):
        STORE.save(OWNER, [{"kind": "message", "kwargs": {"text": "Conditional post"}}], 0)
        STORE.set_condition(OWNER, "photo", STORE.snapshot(OWNER)["revision"])
        STORE.set_enabled(OWNER, True, STORE.snapshot(OWNER)["revision"])
        for peer, age, lag, uncertain in [(984001, 11, 0, False), (984002, 8, 0, False),
                                         (984003, 11, 7, False), (984004, 11, 0, True),
                                         (984005, 10, 0, False)]:
            clock[0] += timedelta(seconds=1)
            if peer == 984005:
                clock[0] = clock[0].replace(microsecond=500000)
            await incoming(peer)
            api.gate, api.server_lag, api.uncertain = peer, lag, uncertain
            api.started, api.release = asyncio.Event(), asyncio.Event()
            job = repo.claim(ReplyJob)
            task = asyncio.create_task(service.AUTOMATION.process_job(bot, job))
            await asyncio.wait_for(api.started.wait(), 3)
            clock[0] += timedelta(seconds=age)
            await incoming(peer, True)
            api.release.set()
            await task
            STORE.enqueue()
            should_send = age - lag >= 10 and not uncertain
            assert bool(rows(peer)) == (should_send and not legacy), (peer, rows(peer))
            if rows(peer):
                await engine.process(bot, rows(peer)[0].id)
                assert rows(peer)[0].status == "sent"
            if not should_send:
                clock[0] += timedelta(seconds=30)
                STORE.enqueue()
                assert not rows(peer), "An early or uncertain image became a delayed trigger"
            print(f"PASS delayed acknowledgement peer={peer} qualifying={should_send} legacy={legacy}", flush=True)

        api.uncertain, api.server_lag = False, 0
        for peer, outcome in [(984011, "rate"), (984012, "sent"), (984013, "network")]:
            key = await normal_ready(peer)
            original = STORE.finish
            attempts = []
            failure_count = 4 if outcome == "sent" else 1

            def flaky(*args, **kwargs):
                attempts.append(1)
                if len(attempts) <= failure_count:
                    raise SQLAlchemyError("Temporary finalization failure")
                return original(*args, **kwargs)

            api.fail_next = outcome if outcome != "sent" else None
            before = len(api.calls)
            with patch.object(STORE, "finish", side_effect=flaky):
                try:
                    await engine.process(bot, key)
                except SQLAlchemyError:
                    assert legacy
            actual = rows(peer)[0].status
            expected = {"rate": "pending", "sent": "sent", "network": "unknown"}[outcome]
            assert actual == ("sending" if legacy else expected), (outcome, actual)
            assert len(api.calls) - before == 1, "Replayed a Telegram request while retrying its journal"
            assert len(attempts) == (1 if legacy else failure_count + 1)
            if legacy:
                original(key, expected, messages=[api.last_result] if outcome == "sent" else None, retry_after=1)
            if outcome == "rate":
                clock[0] += timedelta(seconds=2)
                await engine.process(bot, key)
                assert rows(peer)[0].status == "sent"
            print(f"PASS journal failure outcome={outcome} recovered={not legacy}", flush=True)

        if not legacy:
            key = await normal_ready(984014)
            api.gate, api.started, api.release = 984014, asyncio.Event(), asyncio.Event()
            with patch.object(STORE, "finish", side_effect=SQLAlchemyError("DB unavailable at shutdown")):
                task = asyncio.create_task(engine.process(bot, key))
                await asyncio.wait_for(api.started.wait(), 3)
                task.cancel()
                try:
                    await asyncio.wait_for(task, 2)
                except asyncio.CancelledError:
                    pass
                else:
                    raise AssertionError("Lost cancellation")
            repo.recover()
            assert rows(984014)[0].status == "unknown"
            print("PASS shutdown with unavailable outcome journal remains recoverable/unknown", flush=True)

            key = await normal_ready(984015)
            original = STORE.finish
            calls = []

            def stop_during_retry(*args, **kwargs):
                calls.append(1)
                if len(calls) == 1:
                    STORE.set_enabled(OWNER, False, STORE.snapshot(OWNER)["revision"])
                    raise SQLAlchemyError("Finalization deferred while owner disables the feature")
                return original(*args, **kwargs)

            api.fail_next = "rate"
            with patch.object(STORE, "finish", side_effect=stop_during_retry):
                await engine.process(bot, key)
            assert rows(984015)[0].status == "cancelled"
            STORE.set_enabled(OWNER, True, STORE.snapshot(OWNER)["revision"])
            assert STORE.enqueue() == 0, "A bookkeeping retry revived the disabled generation"
            print("PASS journal retry honors owner disable and never revives an old generation", flush=True)

        if db.engine.dialect.name == "postgresql":
            with db.engine.connect() as connection:
                initial_timeouts = connection.execute(text("SELECT current_setting('lock_timeout'), current_setting('statement_timeout')")).one()
            key = await normal_ready(984021)
            locked, release = threading.Event(), threading.Event()

            def pause_after_lock(_conn, _cursor, statement, *_args):
                if "FROM workers" in statement and "FOR " in statement and not locked.is_set():
                    locked.set()
                    assert release.wait(5)

            event.listen(db.engine, "after_cursor_execute", pause_after_lock)
            try:
                with ThreadPoolExecutor(max_workers=1) as pool:
                    future = pool.submit(STORE.begin, key)
                    for _ in range(300):
                        if locked.is_set():
                            break
                        await asyncio.sleep(.01)
                    assert locked.is_set()
                    blocked = False
                    try:
                        with db.session() as s, s.begin():
                            s.execute(text("SET LOCAL lock_timeout = '300ms'"))
                            s.add(db.Lead(offer_id=offer_id, worker_id=wid, user_tg_id=984099,
                                source_channel_id=CHANNEL, invited_by_link="https://t.me/+Reliability"))
                            s.flush()
                    except DBAPIError as exc:
                        assert getattr(exc.orig, "sqlstate", None) == "55P03"
                        blocked = True
                    finally:
                        release.set()
                    assert future.result(timeout=3)
                    assert blocked == legacy, ("main lead blocked by optional guard", blocked)
            finally:
                release.set()
                event.remove(db.engine, "after_cursor_execute", pause_after_lock)
            STORE.finish(key, "failed", "Test completed")
            print("PASS primary lead FK priority blocked=" + str(blocked), flush=True)
            if not legacy:
                with db.session() as holder, holder.begin():
                    holder.scalar(select(ReplyRequestMessageConfig).where(ReplyRequestMessageConfig.id == 1).with_for_update())
                    try:
                        await asyncio.wait_for(asyncio.to_thread(STORE.enqueue), 2)
                    except DBAPIError as exc:
                        assert getattr(exc.orig, "sqlstate", None) == "55P03"
                    else:
                        raise AssertionError("Optional scanner ignored its lock budget")
                with db.engine.connect() as connection:
                    assert connection.execute(text("SELECT current_setting('lock_timeout'), current_setting('statement_timeout')")).one() == initial_timeouts
                print("PASS bounded optional lock waits without leaking settings into core connections", flush=True)
        if not legacy:
            started = time.monotonic()
            STORE._scan_at = 0
            with patch.object(STORE, "enqueue", side_effect=SQLAlchemyError("Optional matching timeout")):
                STORE.next_id()
            assert STORE._scan_at >= started + 5
            print("PASS optional scan failure backs off without dropping the durable queue", flush=True)
    await engine.close()
    await bot.session.close()
    print("CONDITION_RELIABILITY_OK " + ("legacy defects reproduced" if legacy else "all guards passed"), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--expect-legacy", action="store_true")
    args = parser.parse_args()

    async def run():
        try:
            await checks(args.expect_legacy)
        finally:
            await db.async_engine.dispose()

    try:
        db.ensure_schema()
        asyncio.run(run())
    finally:
        db.engine.dispose()
        fixture.fixture.fixture.scratch.cleanup()
