"""Durable campaign pacing across accounts; fake Telegram and disposable SQL."""

# ruff: noqa: E402 -- configure isolated storage before application imports.
from __future__ import annotations

import asyncio
from datetime import timedelta
import os
from pathlib import Path
import sys
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import check_autoresponder_regressions as fixture
from aiogram import Bot
from aiogram.methods import SendMessage
from aiogram.types import Message
from sqlalchemy import select

from autoresponder_admin import AdminEngine
from autoresponder_admin_store import (
    BROADCAST_DELAY_MIN_SECONDS,
    BROADCAST_DELAY_MAX_SECONDS,
    STORE,
    AdminStore,
    _broadcast_delay,
)
from autoresponder_content import make_piece
from autoresponder_models import ReplyInbox, ReplyJob, ReplyOutgoing
from autoresponder_service import AUTOMATION, now

db, repo = fixture.db, fixture.repo
OWNER, A, B, ACCOUNT_A, ACCOUNT_B = 999, 91001, 91002, 92001, 92002


async def checks():
    api = fixture.fixture.API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    AUTOMATION.pacer.wait = fixture.no_wait
    engine = AdminEngine()
    with db.session() as s, s.begin():
        s.add(db.Worker(tg_id=OWNER, display_name="Owner", is_approved=True))
    fixture.bind(api, A, ACCOUNT_A, "delay-a")
    fixture.bind(api, B, ACCOUNT_B, "delay-b")

    async def reply(cid, peer):
        fixture.capture(cid, peer)
        await AUTOMATION.process_inbox(bot, repo.claim(ReplyInbox))
        await AUTOMATION.process_job(bot, repo.claim(ReplyJob))

    for cid, peer in (("delay-a", 93001), ("delay-a", 93002), ("delay-b", 94001)):
        await reply(cid, peer)
    c = STORE.create(OWNER)
    key = c["id"]
    STORE.configure(OWNER, key, "senders", [ACCOUNT_A, ACCOUNT_B])
    post = Message.model_validate(
        dict(
            message_id=1,
            date=int(now().timestamp()),
            chat=dict(id=OWNER, type="private"),
            text="Campaign post",
        )
    )
    STORE.add_content(OWNER, key, make_piece(post))
    STORE.start(OWNER, key, STORE.get(OWNER, key)["revision"])
    with db.session() as s:
        keys = dict(
            s.execute(
                select(ReplyOutgoing.peer_id, ReplyOutgoing.id).where(
                    ReplyOutgoing.campaign_id == key
                )
            ).all()
        )

    def sends():
        return [
            m
            for m in api.calls
            if isinstance(m, SendMessage) and m.business_connection_id
        ]

    assert (BROADCAST_DELAY_MIN_SECONDS, BROADCAST_DELAY_MAX_SECONDS) == (5, 20)
    seeds = [f"{i:032x}" for i in range(256)]
    delays = [_broadcast_delay(seed, 1) for seed in seeds]
    assert set(delays) == set(range(5, 21)), "Random gaps did not cover 5–20 seconds"
    assert delays == [_broadcast_delay(seed, 1) for seed in seeds]
    assert any(
        _broadcast_delay(seed, 1) != _broadcast_delay(seed, 2) for seed in seeds
    ), "A retry reused the same random seed"
    gap = _broadcast_delay(keys[93001], 1)
    clock = [now()]
    with patch("autoresponder_admin_store.now", side_effect=lambda: clock[0]):
        await engine.process(bot, keys[93001])
        assert STORE.entry(OWNER, keys[93001])["status"] == "sent"
        before = len(sends())
        assert STORE.next_id() is None
        await engine.process(bot, keys[94001])
        assert len(sends()) == before
        assert STORE.entry(OWNER, keys[94001])["status"] == "pending"

        # A new engine/store and a pause/resume cannot bypass a durable gap.
        STORE.status(OWNER, key, "paused")
        assert STORE.next_id() is None
        STORE.status(OWNER, key, "running")
        engine = AdminEngine()
        assert AdminStore().next_id() is None
        clock[0] += timedelta(seconds=gap) - timedelta(milliseconds=1)
        assert STORE.next_id() is None
        clock[0] += timedelta(milliseconds=1)
        assert STORE.next_id() in (keys[93002], keys[94001])

        # No second attempt is admitted while an API request is in flight,
        # even if the maximum random gap has elapsed.
        assert STORE.begin(keys[94001])
        clock[0] += timedelta(seconds=20)
        assert STORE.next_id() is None
        assert STORE.begin(keys[93002]) is None
        STORE.finish(keys[94001], "failed", "Telegram rejected the attempt")
        assert STORE.next_id() is None
        print(
            "PASS random 5–20 second gaps, fixed per attempt, across accounts, restart, pause and in-flight requests",
            flush=True,
        )

        # Replies remain independent while the campaign waits for its timer.
        await reply("delay-a", 93003)
        assert len(sends()) == before + 1
        assert STORE.next_id() is None
        print(
            "PASS ordinary auto replies do not wait for the campaign timer", flush=True
        )

        clock[0] += timedelta(seconds=BROADCAST_DELAY_MAX_SECONDS)
        # A scheduled retry retains its own, possibly longer, Telegram delay.
        with db.session() as s, s.begin():
            s.get(ReplyOutgoing, keys[93002]).available_at = clock[0] + timedelta(
                seconds=30
            )
        assert STORE.next_id() is None
        assert STORE.begin(keys[93002]) is None
        clock[0] += timedelta(seconds=30)
        assert STORE.begin(keys[93002])
        repo.recover()
        assert STORE.get(OWNER, key)["status"] == "paused"
        assert STORE.entry(OWNER, keys[93002])["status"] == "unknown"
        STORE.status(OWNER, key, "running")
        assert STORE.next_id() is None  # Unknown attempts must not be repeated.
        STORE.complete()
        assert STORE.get(OWNER, key)["status"] == "completed"
        assert STORE.report(OWNER, key) == {"sent": 1, "failed": 1, "unknown": 1}
        print(
            "PASS retry deadlines and uncertain deliveries remain protected", flush=True
        )

    await engine.close()
    await bot.session.close()
    print("AUTORESPONDER_BROADCAST_DELAY_OK", flush=True)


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
