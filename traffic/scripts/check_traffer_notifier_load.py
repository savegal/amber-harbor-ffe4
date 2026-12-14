"""Isolated notifier regression/load test: temporary SQLite + fake Telegram only.

No real messages or production database writes. The 100k case tests the durable
outbox/delivery layer, NOT end-to-end PostgreSQL attribution capacity.
"""

# Local scripts bootstrap the repository path before importing the application.
# ruff: noqa: E402

from __future__ import annotations

import asyncio
from collections import Counter
from contextlib import suppress
from datetime import datetime, timedelta, timezone
from pathlib import Path
import re
import sys
from tempfile import TemporaryDirectory
from time import monotonic
from types import SimpleNamespace
from unittest.mock import patch

from aiogram.exceptions import (
    TelegramForbiddenError,
    TelegramNetworkError,
    TelegramRetryAfter,
)
from sqlalchemy import create_engine, delete, func, insert, select, update
from sqlalchemy.orm import sessionmaker

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import app
import db
from db import Base, Lead, LeadIngestEvent, Offer, TrafferLeadNotification as Notice
from db import TrafferNotifierSubscription as Subscription, Worker, WorkerOfferLink


class FakeTelegram:
    def __init__(self, effect=None, latency=0.02):
        self.calls = []
        self.accepted = []
        self.effect = effect
        self.latency = latency
        self.active = 0
        self.max_active = 0

    async def send_message(self, chat_id, text, **kwargs):
        call = (int(chat_id), text, monotonic())
        self.calls.append(call)
        self.active += 1
        self.max_active = max(self.max_active, self.active)
        try:
            if self.effect:
                await self.effect(call)
            await asyncio.sleep(self.latency)
            self.accepted.append(call)
        finally:
            self.active -= 1


def count_in_text(text):
    match = re.search(r"<b>\+([\d\s\xa0]+) заявок</b>", text)
    return int(re.sub(r"\s", "", match[1])) if match else 1


class Fixture:
    def __init__(self, Session):
        self.Session = Session
        self.serial = 10_000_000
        self.now = datetime.now(timezone.utc)
        with Session.begin() as s:
            s.add_all(
                [
                    Worker(
                        id=i,
                        tg_id=80_000 + i,
                        display_name=f"Worker {i}",
                        is_approved=True,
                        is_blocked=False,
                    )
                    for i in range(1, 101)
                ]
            )
            s.add_all(
                [
                    Offer(
                        id=i,
                        channel_id=-100_800_001,
                        title=f"Offer <{i}>",
                        price_uah=100,
                        description="",
                        is_open=True,
                        start_at=self.now - timedelta(hours=1),
                    )
                    for i in (1, 2)
                ]
            )
            s.flush()
            s.add_all(
                [
                    Subscription(worker_id=i, mode="every", notifier_chat_id=80_000 + i)
                    for i in range(1, 101)
                ]
            )
            s.add_all(
                [
                    WorkerOfferLink(
                        worker_id=w,
                        offer_id=1,
                        invite_link=f"https://t.me/+{code}",
                        invite_code=code,
                        link_name=code,
                    )
                    for w, code in ((1, "worker1a"), (1, "worker1b"), (2, "worker2a"))
                ]
            )

    def enqueue(self, worker, offer, count=1, *, first=False):
        start = self.serial
        self.serial += count
        with self.Session.begin() as s:
            s.execute(
                insert(Notice),
                [
                    dict(
                        id=start + index,
                        ingest_event_id=start + index,
                        worker_id=worker,
                        offer_id=offer,
                        recipient_tg_id=80_000 + worker,
                        delivery_mode="first" if first else "every",
                        first_scope_key=f"worker:{worker}:offer:{offer}"
                        if first
                        else None,
                        offer_title=f"Offer <{offer}>",
                        event_at=self.now + timedelta(seconds=index),
                        status="pending",
                        attempts=0,
                    )
                    for index in range(count)
                ],
            )
        return start

    def statuses(self):
        with self.Session() as s:
            return dict(
                s.execute(
                    select(Notice.status, func.count()).group_by(Notice.status)
                ).all()
            )

    def reset(self):
        if app._TRAFFER_NOTIFIER_RUNTIME is not None:
            app._TRAFFER_NOTIFIER_RUNTIME.close(wait=True)
        app._TRAFFER_NOTIFIER_RUNTIME = None
        with self.Session.begin() as s:
            s.execute(delete(Notice))
            s.execute(
                update(Subscription).values(
                    mode="every", notifier_chat_id=80_000 + Subscription.worker_id
                )
            )


async def run_checks(f):
    # Every batch is scoped to one worker AND offer; concurrent retries do not
    # send the same batch twice. First mode remains a single message.
    a, b, c = f.enqueue(1, 1, 5), f.enqueue(1, 2, 3), f.enqueue(2, 1, 2)
    with f.Session.begin() as s:
        s.get(Subscription, 3).mode = "first"
    d = f.enqueue(3, 1, first=True)
    bot = FakeTelegram(latency=0.15)
    app.notifier_bot = bot
    await asyncio.gather(
        *[app._deliver_traffer_lead_notification(i) for i in (a, a, c, d)]
    )
    await app._deliver_traffer_lead_notification(b)
    assert len(bot.accepted) == 4 and f.statuses() == {"sent": 11}
    assert sum(count_in_text(text) for _, text, _ in bot.accepted) == 11
    assert bot.max_active > 1
    assert all(
        "https://" not in text and "Offer &lt;" in text for _, text, _ in bot.accepted
    )
    assert [
        count_in_text(text) for chat, text, _ in bot.accepted if chat == 80_003
    ] == [1]
    with f.Session() as s:
        assert s.scalar(select(func.count()).select_from(Lead)) == 0
    print(
        "OK: exact batching, scope isolation, first mode and concurrent replay",
        flush=True,
    )

    # Status replies and raw notifications use the same global/private-chat
    # pacing, with no burst of pre-reserved slots after a scheduler delay.
    f.reset()
    bot = FakeTelegram()
    app.notifier_bot = bot
    await asyncio.gather(
        *[app._send_notifier_message(90_000 + i, "status") for i in range(35)]
    )
    times = sorted(t for _, _, t in bot.calls)
    assert min(b - a for a, b in zip(times, times[1:])) >= 0.035
    same = 95_001
    await asyncio.gather(
        *[app._send_notifier_message(same, "status") for _ in range(3)]
    )
    times = [t for chat, _, t in bot.calls if chat == same]
    assert min(b - a for a, b in zip(times, times[1:])) >= 1.05
    print("OK: 25/s global pacing and 1.1s per chat", flush=True)

    f.reset()
    a, b = f.enqueue(1, 1, 5), f.enqueue(2, 1)
    failed = False

    async def rate_limit_once(call):
        nonlocal failed
        if not failed:
            failed = True
            raise TelegramRetryAfter(
                method=SimpleNamespace(), message="test flood", retry_after=1
            )

    bot = FakeTelegram(rate_limit_once)
    app.notifier_bot = bot
    assert not await app._deliver_traffer_lead_notification(a)
    assert f.statuses() == {"pending": 1, "retry": 5}
    await app._deliver_traffer_lead_notification(b)
    assert bot.calls[1][2] - bot.calls[0][2] >= 1.05
    await app._deliver_traffer_lead_notification(a)
    assert f.statuses() == {"sent": 6}
    assert sum(count_in_text(text) for _, text, _ in bot.accepted) == 6
    print("OK: 429 pauses the shared notifier and retries all batch rows", flush=True)

    # A known temporary failure persists retry state across runtime recreation.
    f.reset()
    a = f.enqueue(1, 1, 4)

    async def network_failure(call):
        raise TelegramNetworkError(method=SimpleNamespace(), message="test outage")

    app.notifier_bot = FakeTelegram(network_failure)
    assert not await app._deliver_traffer_lead_notification(a)
    app._TRAFFER_NOTIFIER_RUNTIME.close(wait=True)
    app._TRAFFER_NOTIFIER_RUNTIME = None
    bot = FakeTelegram()
    app.notifier_bot = bot
    assert not await app._deliver_traffer_lead_notification(a)
    assert not bot.calls
    with f.Session.begin() as s:
        s.execute(update(Notice).values(next_attempt_at=f.now - timedelta(seconds=1)))
    assert await app._deliver_traffer_lead_notification(a)
    assert f.statuses() == {"sent": 4}

    # Disabling during rate-limit waiting must stop a queued batch.
    f.reset()
    a = f.enqueue(1, 1, 3)
    bot = FakeTelegram()
    app.notifier_bot = bot
    app._get_traffer_notifier_runtime().pause(1)
    task = asyncio.create_task(app._deliver_traffer_lead_notification(a))
    await asyncio.sleep(0.1)
    with f.Session.begin() as s:
        s.get(Subscription, 1).mode = "off"
    assert not await task
    assert not bot.calls and f.statuses() == {"superseded": 3}

    # New arrivals during a send must not be marked sent with an older batch.
    f.reset()
    a = f.enqueue(1, 1, 2)

    async def arrival_during_send(call):
        await app._get_traffer_notifier_runtime().db(f.enqueue, 1, 1)

    bot = FakeTelegram(arrival_during_send)
    app.notifier_bot = bot
    await app._deliver_traffer_lead_notification(a)
    assert f.statuses() == {"sent": 2, "pending": 1}

    # A block pauses/caps the whole worker queue; it does not retry 140 failures.
    f.reset()
    a = f.enqueue(1, 1, 140)

    async def forbidden(call):
        raise TelegramForbiddenError(
            method=SimpleNamespace(), message="bot was blocked"
        )

    app.notifier_bot = FakeTelegram(forbidden)
    await app._deliver_traffer_lead_notification(a)
    assert f.statuses() == {"waiting_start": 100, "superseded": 40}
    with f.Session() as s:
        assert s.get(Subscription, 1).notifier_chat_id is None
    print(
        "OK: persisted retries, mode changes, new arrivals and blocked users",
        flush=True,
    )

    # A database acknowledgement failure must retry SQL, not send twice.
    f.reset()
    a = f.enqueue(1, 1, 3)
    bot = FakeTelegram()
    app.notifier_bot = bot
    original_finish = app._finish_traffer_notification_batch_sync
    commits = 0

    def flaky_commit(*args, **kwargs):
        nonlocal commits
        commits += 1
        if commits == 1:
            raise RuntimeError("simulated transient SQL acknowledgement failure")
        return original_finish(*args, **kwargs)

    with patch.object(app, "_finish_traffer_notification_batch_sync", flaky_commit):
        assert await app._deliver_traffer_lead_notification(a)
    assert commits == 2 and len(bot.accepted) == 1 and f.statuses() == {"sent": 3}

    # Retention is bounded and must preserve undelivered events / first latches.
    f.reset()
    f.enqueue(1, 1, 2500)
    with f.Session.begin() as s:
        s.execute(
            update(Notice).values(status="sent", created_at=f.now - timedelta(days=400))
        )
    pending_id = f.enqueue(2, 1)
    first_id = f.enqueue(3, 1, first=True)
    with f.Session.begin() as s:
        s.get(Notice, pending_id).created_at = f.now - timedelta(days=400)
        row = s.get(Notice, first_id)
        row.status = "sent"
        row.created_at = f.now - timedelta(days=400)
    assert app._cleanup_traffer_lead_notifications_sync() == 1000
    assert app._cleanup_traffer_lead_notifications_sync() == 1000
    assert app._cleanup_traffer_lead_notifications_sync() == 500
    assert f.statuses() == {"pending": 1, "sent": 1}
    print("OK: SQL acknowledgement retries and bounded retention", flush=True)

    # Hold an HTTP call open while real inbox attribution processes the same
    # person through two links inside worker 1, then transfers to worker 2.
    f.reset()
    entered, release = asyncio.Event(), asyncio.Event()

    async def stalled(call):
        entered.set()
        await release.wait()

    async def no_side_effect(*args, **kwargs):
        pass

    app.notifier_bot = FakeTelegram(stalled)
    ids = []
    for index, code in enumerate(("worker1a", "worker1b", "worker2a")):
        event_id, _ = app._enqueue_lead_ingest_once_sync(
            -100_800_001,
            f"https://t.me/+{code}",
            code,
            99_001,
            f.now + timedelta(seconds=index),
            "uk",
            8_000_001 + index,
        )
        ids.append(event_id)
    with f.Session() as s:
        notification_id = s.scalar(
            select(Notice.id).where(Notice.ingest_event_id == ids[0])
        )
    delivery = asyncio.create_task(
        app._deliver_traffer_lead_notification(notification_id)
    )
    await asyncio.wait_for(entered.wait(), 3)
    try:
        with (
            patch.object(app, "_background_updates", no_side_effect),
            patch.object(app, "_evaluate_offer_lead_milestone", no_side_effect),
            patch.object(app, "_schedule_traffic_quality_check", lambda *args: None),
        ):
            for _ in ids:
                payloads = await asyncio.to_thread(
                    app._claim_lead_ingest_batch_sync, 10
                )
                assert len(payloads) == 1
                await asyncio.wait_for(app._apply_lead_ingest_event(payloads[0]), 3)
        assert not delivery.done(), "notification is still stuck in Telegram"
        with f.Session() as s:
            assert s.scalar(select(func.count()).select_from(Lead)) == 1
            assert s.scalar(select(Lead.worker_id)) == 2
            assert (
                s.scalar(
                    select(func.count())
                    .select_from(LeadIngestEvent)
                    .where(LeadIngestEvent.status == "done")
                )
                == 3
            )
    finally:
        release.set()
        await delivery
    print(
        "OK: stalled notifier does not block real attribution or link intersections",
        flush=True,
    )

    # Cancellation leaves durable events recoverable on the next runtime.
    f.reset()
    a = f.enqueue(1, 1, 7)
    entered, release = asyncio.Event(), asyncio.Event()
    app.notifier_bot = FakeTelegram(stalled)
    task = asyncio.create_task(app._deliver_traffer_lead_notification(a))
    await asyncio.wait_for(entered.wait(), 3)
    task.cancel()
    with suppress(asyncio.CancelledError):
        await task
    assert f.statuses() == {"pending": 7}
    app._TRAFFER_NOTIFIER_RUNTIME.close(wait=True)
    app._TRAFFER_NOTIFIER_RUNTIME = None
    app.notifier_bot = FakeTelegram()
    assert await app._deliver_traffer_lead_notification(a)
    assert f.statuses() == {"sent": 7}

    # Scheduler fairness: a slow worker cannot hold up unrelated workers.
    f.reset()
    f.enqueue(1, 1, 1000)
    f.enqueue(2, 1)
    f.enqueue(3, 2)
    entered, release = asyncio.Event(), asyncio.Event()

    async def one_slow_chat(call):
        if call[0] == 80_001:
            entered.set()
            await release.wait()

    bot = FakeTelegram(one_slow_chat)
    app.notifier_bot = bot
    dispatcher = asyncio.create_task(app._traffer_lead_notification_dispatcher())
    try:
        await asyncio.wait_for(entered.wait(), 3)
        deadline = monotonic() + 3
        while {chat for chat, _, _ in bot.accepted} != {80_002, 80_003}:
            assert monotonic() < deadline, "slow worker blocked unrelated workers"
            await asyncio.sleep(0.02)
    finally:
        dispatcher.cancel()
        release.set()
        with suppress(asyncio.CancelledError):
            await dispatcher
    print(
        "OK: cancellation recovery and fairness under a stalled recipient", flush=True
    )

    # 100k durable raw events, two offers per worker. All limits remain enabled;
    # only the HTTP endpoint is fake. CPU/RAM stay bounded by batch/worker caps.
    f.reset()
    for worker in range(1, 101):
        for offer in (1, 2):
            f.enqueue(worker, offer, 500)
    bot = FakeTelegram(latency=0.1)
    app.notifier_bot = bot
    runtime = app._get_traffer_notifier_runtime()
    started = monotonic()
    dispatcher = asyncio.create_task(app._traffer_lead_notification_dispatcher())
    try:
        while True:
            statuses = await runtime.db(f.statuses)
            if statuses == {"sent": 100_000}:
                break
            assert monotonic() - started < 120, statuses
            if dispatcher.done():
                await dispatcher
            await asyncio.sleep(0.1)
    finally:
        dispatcher.cancel()
        with suppress(asyncio.CancelledError):
            await dispatcher
    elapsed = monotonic() - started
    totals = Counter()
    for chat, text, _ in bot.accepted:
        offer = int(re.search(r"Offer &lt;(\d+)&gt;", text)[1])
        totals[(chat, offer)] += count_in_text(text)
    assert len(bot.accepted) == 200 and len(totals) == 200
    assert all(count == 500 for count in totals.values())
    assert bot.max_active <= app.CFG.LEAD_NOTIFIER_SEND_WORKERS
    for chat in {chat for chat, _, _ in bot.calls}:
        times = [t for c, _, t in bot.calls if c == chat]
        assert min(b - a for a, b in zip(times, times[1:])) >= 1.05
    times = sorted(t for _, _, t in bot.calls)
    assert min(b - a for a, b in zip(times, times[1:])) >= 0.035
    print(
        f"OK: 100000 durable events -> 200 exact batches in {elapsed:.2f}s; "
        f"max concurrent HTTP={bot.max_active}. FAKE TELEGRAM, not a production benchmark.",
        flush=True,
    )


def main():
    with TemporaryDirectory(prefix="notifier_load_") as temp:
        engine = create_engine(
            f"sqlite:///{Path(temp) / 'test.sqlite3'}", connect_args={"timeout": 30}
        )
        with engine.begin() as c:
            c.exec_driver_sql("PRAGMA journal_mode=WAL")
        Session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
        Base.metadata.create_all(engine)
        old_runtime = app._TRAFFER_NOTIFIER_RUNTIME
        try:
            with (
                patch.object(app, "session", Session),
                patch.object(db, "SessionLocal", Session),
                patch.object(app, "notifier_bot", None),
                patch.object(app, "_TRAFFER_NOTIFIER_RUNTIME", None),
            ):
                try:
                    asyncio.run(run_checks(Fixture(Session)))
                finally:
                    if app._TRAFFER_NOTIFIER_RUNTIME is not None:
                        app._TRAFFER_NOTIFIER_RUNTIME.close(wait=True)
        finally:
            app._TRAFFER_NOTIFIER_RUNTIME = old_runtime
            engine.dispose()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
