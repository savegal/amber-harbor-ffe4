"""Three-day ordinary auto-reply frequency: durable history and a controlled clock."""

# ruff: noqa: E402 -- configure isolated SQL before importing the application.
from __future__ import annotations

import asyncio
from datetime import timedelta
import json
import os
from pathlib import Path
import sys
from unittest.mock import patch
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import check_autoresponder_regressions as fixture
from aiogram import Bot
from aiogram.methods import SendMessage
from aiogram.types import Message
from sqlalchemy import select

import autoresponder_admin_store as admin_store
import autoresponder_policy as policy
import autoresponder_service as service
from autoresponder_models import ReplyDialog, ReplyJob, ReplyOutgoing, ReplyProfile

db, repo = fixture.db, fixture.repo
OWNER, A, B, AA, AB = 999, 51001, 51002, 61001, 61002


async def checks():
    api = fixture.fixture.API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    engine = service.Automation(repo)
    engine.pacer.wait = fixture.no_wait
    clock = [service.now().replace(microsecond=0)]
    serial = [80000]
    connections = {A: "repeat-a", B: "repeat-b"}

    def rows(peer, actor=A):
        with db.session() as s:
            return list(
                s.scalars(
                    select(ReplyJob)
                    .where(
                        ReplyJob.account_id == (AA if actor == A else AB),
                        ReplyJob.peer_id == peer,
                    )
                    .order_by(ReplyJob.created_at, ReplyJob.id)
                )
            )

    def last_sent(peer, actor=A):
        with db.session() as s:
            return policy.auto_reply_activity(s, AA if actor == A else AB, peer)[0]

    def calls(peer):
        return [
            c
            for c in api.calls
            if isinstance(c, SendMessage)
            and c.business_connection_id
            and c.chat_id == peer
        ]

    async def incoming(
        peer,
        actor=A,
        *,
        edited=False,
        outgoing=False,
        capture_only=False,
        at=None,
        username="lead",
    ):
        serial[0] += 1
        message = Message.model_validate(
            dict(
                message_id=serial[0],
                date=(at or clock[0]).timestamp(),
                chat=dict(id=peer, type="private"),
                text="Hello again",
                from_user=dict(
                    id=(AA if actor == A else AB) if outgoing else peer,
                    is_bot=False,
                    first_name="Lead",
                    username=username,
                ),
                business_connection_id=connections[actor],
            )
        )
        assert repo.capture(message, serial[0], edited=edited)
        if not capture_only:
            await fixture.apply_all(bot, engine)

    async def send_one():
        job = repo.claim(ReplyJob)
        if not job:
            return False
        await engine.process_job(bot, job)
        return True

    async def drain():
        for _ in range(30):
            if not await send_one():
                return
        raise AssertionError("Reply queue did not drain")

    def journal(peer, source, *, status="sent", stamp=None):
        with db.session() as s, s.begin():
            worker = s.scalar(select(db.Worker).where(db.Worker.tg_id == A))
            at = stamp or clock[0]
            key = uuid4().hex
            s.add(
                ReplyOutgoing(
                    id=key,
                    worker_id=worker.id,
                    account_id=AA,
                    peer_id=peer,
                    connection_id=connections[A],
                    source=source,
                    status=status,
                    content="[]",
                    created_at=at,
                    attempted_at=at,
                    available_at=at,
                    telegram_date=at if status == "sent" else None,
                )
            )
            return key

    def forged_job(peer, status):
        with db.session() as s, s.begin():
            worker = s.scalar(select(db.Worker).where(db.Worker.tg_id == A))
            p = s.get(ReplyProfile, worker.id)
            key = uuid4().hex
            settings = {
                k: getattr(p, k)
                for k in (
                    "reply_text",
                    "button_url",
                    "button_text",
                    "use_button",
                    "delay_seconds",
                )
            }
            s.add(
                ReplyJob(
                    id=key,
                    worker_id=worker.id,
                    account_id=AA,
                    peer_id=peer,
                    connection_id=connections[A],
                    incoming_id=999999,
                    revision=p.revision,
                    settings=json.dumps(settings),
                    status=status,
                    reply_step=0,
                    due_at=clock[0],
                    available_at=clock[0],
                    created_at=clock[0],
                )
            )
            return key

    with (
        patch.object(service, "now", side_effect=lambda: clock[0]),
        patch.object(fixture, "now", side_effect=lambda: clock[0]),
        patch.object(fixture.fixture, "now", side_effect=lambda: clock[0]),
        patch.object(policy, "now", side_effect=lambda: clock[0]),
        patch.object(admin_store, "now", side_effect=lambda: clock[0]),
    ):
        with db.session() as s, s.begin():
            s.add(db.Worker(tg_id=OWNER, display_name="Owner", is_approved=True))
        fixture.bind(api, A, AA, connections[A])
        fixture.bind(api, B, AB, connections[B])
        await incoming(91000)
        await drain()
        first = last_sent(91000)
        assert len(calls(91000)) == 1
        clock[0] = first + timedelta(days=3, seconds=-1)
        await incoming(91000, username="renamed")
        await drain()
        clock[0] = first + timedelta(days=3)
        await incoming(91000)
        await drain()
        assert len(calls(91000)) == 1 and len(rows(91000)) == 1
        clock[0] += timedelta(seconds=1)
        await incoming(91000)
        assert len(rows(91000)) == 2 and rows(91000)[-1].reply_step == 0
        with db.session() as s:
            wid = s.scalar(select(db.Worker.id).where(db.Worker.tg_id == A))
        assert repo.snapshot(A)["answered"] == 1
        assert admin_store.STORE.card(OWNER, wid)["answered"] == 1
        api.fail_next = "bad"
        await drain()
        assert rows(91000)[-1].status == "failed" and repo.snapshot(A)["answered"] == 1
        clock[0] += timedelta(seconds=1)
        await incoming(91000)
        await drain()
        assert rows(91000)[-1].status == "sent"
        assert len([r for r in rows(91000) if r.status == "sent"]) == 2
        print(
            "PASS strict 72h boundary, new inbound required, username changes, failed sends and historical statistics",
            flush=True,
        )

        second = last_sent(91000)
        clock[0] = second + timedelta(days=1)
        with db.session() as s, s.begin():
            s.delete(s.get(ReplyDialog, (AA, 91000)))
        await incoming(91000)
        await drain()
        assert len(rows(91000)) == 3 and repo.snapshot(A)["answered"] == 1
        newer = fixture.connection(AA, "repeat-a-reconnected")
        api.connections[newer.id] = newer
        repo.observe_connection(newer, 1000000)
        repo.change(A, "enabled", True)
        connections[A] = newer.id
        repo.recover()
        await incoming(91000)
        await drain()
        assert len(rows(91000)) == 3
        clock[0] = second + timedelta(days=3, seconds=1)
        repo.recover()
        assert not await send_one(), (
            "Elapsed time alone must never launch an auto-reply"
        )
        await incoming(91000, edited=True)
        await incoming(91000, outgoing=True)
        assert not await send_one()
        await incoming(91000)
        await drain()
        assert (
            rows(91000)[-1].status == "sent"
            and calls(91000)[-1].business_connection_id == newer.id
        )
        await incoming(91000, B)
        await drain()
        assert len(rows(91000, B)) == 1 and rows(91000, B)[0].status == "sent"
        print(
            "PASS clearing dialog state, restart and reconnection preserve cooldown; accounts are independent",
            flush=True,
        )

        await incoming(91001)
        await drain()
        first = last_sent(91001)
        clock[0] = first + timedelta(days=3, seconds=-10)
        await incoming(91001, capture_only=True)
        clock[0] = first + timedelta(days=3, seconds=5)
        await fixture.apply_all(bot, engine)
        await drain()
        assert len(rows(91001)) == 1
        await incoming(91001)
        await drain()
        assert len(rows(91001)) == 2
        print(
            "PASS delayed processing cannot make an early incoming eligible", flush=True
        )

        repo.change(A, "use_button", False)
        await incoming(91002)
        assert await send_one()
        api.fail_next = "rate"
        assert await send_one()
        clock[0] += timedelta(seconds=2)
        await drain()
        assert (
            rows(91002)[0].status == "sent"
            and sum(c.text == repo.snapshot(A)["reply_text"] for c in calls(91002)) == 1
        )
        first = last_sent(91002)
        clock[0] = first + timedelta(days=3)
        await incoming(91002)
        await drain()
        assert len(rows(91002)) == 1
        clock[0] += timedelta(seconds=1)
        await incoming(91002)
        assert rows(91002)[-1].reply_step == 0
        await drain()
        assert (
            rows(91002)[-1].status == "sent"
            and sum(c.text == repo.snapshot(A)["reply_text"] for c in calls(91002)) == 2
        )
        print(
            "PASS text and URL form one reply; FloodWait retry and complete repeated response",
            flush=True,
        )

        await incoming(91003)
        assert await send_one()
        api.fail_next = "bad"
        assert await send_one()
        assert rows(91003)[-1].reply_step == 1 and rows(91003)[-1].status == "failed"
        clock[0] += timedelta(minutes=1)
        await incoming(91003)
        await drain()
        assert rows(91003)[-1].status == "sent"
        assert sum(c.text == repo.snapshot(A)["reply_text"] for c in calls(91003)) == 1
        print(
            "PASS a partial text/URL response continues without duplicating its text",
            flush=True,
        )

        repo.change(A, "use_button", True)
        api.fail_next = "network"
        await incoming(91004)
        await drain()
        unknown = rows(91004)[0]
        assert unknown.status == "unknown"
        attempt = last_sent(91004)
        clock[0] = attempt + timedelta(days=2)
        repo.recover()
        await incoming(91004)
        await drain()
        assert len(rows(91004)) == 1
        clock[0] = attempt + timedelta(days=3, seconds=1)
        await incoming(91004)
        await drain()
        assert rows(91004)[-1].status == "sent" and rows(91004)[0].status == "unknown"
        print(
            "PASS unknown old request is never retried; a fresh inbound may start a new cycle after 72h",
            flush=True,
        )

        journal(91005, "broadcast")
        journal(91005, "request")
        await incoming(91005)
        await drain()
        assert rows(91005)[0].status == "sent"
        count = len(calls(91005))
        clock[0] += timedelta(seconds=1)
        guarded = forged_job(91005, "queued")
        await drain()
        assert (
            len(calls(91005)) == count
            and next(r for r in rows(91005) if r.id == guarded).status == "cancelled"
        )
        forged = forged_job(91005, "processing")
        assert repo.begin_send(forged, "button") is None
        assert len(calls(91005)) == count
        clock[0] = last_sent(91005) + timedelta(days=3, seconds=1)
        journal(91005, "broadcast")
        journal(91005, "request")
        await incoming(91005)
        await drain()
        assert rows(91005)[-1].status == "sent"
        print(
            "PASS cooldown rechecked before RPC; broadcasts and conditional posts do not start this timer",
            flush=True,
        )

        attempted = clock[0]
        hanging = journal(91006, "auto", status="sending", stamp=attempted)
        clock[0] += timedelta(days=4)
        await incoming(91006)
        assert not rows(91006), "An in-flight request must remain fenced even after 72h"
        repo.recover()
        assert last_sent(91006) == attempted
        await incoming(91006)
        await drain()
        assert rows(91006)[-1].status == "sent"
        with db.session() as s:
            assert s.get(ReplyOutgoing, hanging).status == "unknown"
        print(
            "PASS active RPC fencing and recovery preserve the original attempt time",
            flush=True,
        )
    await bot.session.close()
    print("AUTORESPONDER_REPLY_FREQUENCY_OK", flush=True)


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
