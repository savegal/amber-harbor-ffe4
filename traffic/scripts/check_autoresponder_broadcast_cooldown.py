"""Shared broadcast cooldown: isolated SQL, controlled time and fake Telegram."""

# ruff: noqa: E402 -- fixture supplies isolated credentials before app imports.
from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
import os
from pathlib import Path
import sys
from threading import Barrier
from unittest.mock import patch
from types import SimpleNamespace
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import check_autoresponder_regressions as fixture
from aiogram import Bot
from aiogram.methods import SendMessage
from sqlalchemy import select

import autoresponder_admin_store as store_module
import autoresponder_policy as policy
import autoresponder_service as service
from autoresponder_admin import AdminEngine
from autoresponder_admin_store import STORE
from autoresponder_models import ReplyContact, ReplyInbox, ReplyJob, ReplyOutgoing

db, repo = fixture.db, fixture.repo
OWNER, WORKER, SECOND_WORKER, ACCOUNT, SECOND_ACCOUNT = 999, 87001, 87002, 88001, 88002


async def checks():
    clock = [service.now().replace(microsecond=0)]
    api = fixture.fixture.API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    automation = service.Automation(repo)
    automation.pacer.wait = fixture.no_wait
    engine = AdminEngine()
    with db.session() as s, s.begin():
        s.add(db.Worker(tg_id=OWNER, display_name="Owner", is_approved=True))
    fixture.bind(api, WORKER, ACCOUNT, "cooldown-a")
    fixture.bind(api, SECOND_WORKER, SECOND_ACCOUNT, "cooldown-b")
    worker_id = repo.snapshot(WORKER)["worker_id"]

    def journal(peer, *, source="broadcast", status="sent", stamp=None, **kwargs):
        at = stamp or clock[0]
        fields = dict(id=uuid4().hex, worker_id=worker_id, account_id=ACCOUNT,
            peer_id=peer, connection_id="cooldown-a", source=source, status=status,
            content="[]", created_at=at, attempted_at=at, available_at=at,
            finished_at=at if status in {"sent", "unknown", "failed"} else None,
            telegram_date=at if status == "sent" else None,
            message_ids="[123]" if status == "sent" else "[]")
        fields.update(kwargs)
        with db.session() as s, s.begin():
            s.add(ReplyOutgoing(**fields))
        return fields["id"]

    def blocked(peer, account=ACCOUNT, *, exclude=None):
        with db.session() as s:
            return bool(s.scalar(select(policy.broadcast_blocked_expression(
                account, peer, clock[0], exclude_outgoing=exclude))))

    def next_allowed(peer, *, exclude=None):
        with db.session() as s:
            return policy.broadcast_next_allowed(
                s, ACCOUNT, peer, at=clock[0], exclude_outgoing=exclude)

    def campaign(automatic=False):
        item = STORE.create(OWNER, automatic)
        STORE.configure(OWNER, item["id"], "senders", [ACCOUNT])
        STORE.replace_content(OWNER, item["id"], [dict(
            kind="message", kwargs={"text": "Owner campaign"}, message_id=1,
        )], STORE.get(OWNER, item["id"])["revision"])
        if automatic:
            STORE.configure(OWNER, item["id"], "auto_delay_seconds", 60)
        STORE.start(OWNER, item["id"], STORE.get(OWNER, item["id"])["revision"])
        return item["id"]

    def outgoing(key):
        with db.session() as s:
            return list(s.scalars(select(ReplyOutgoing).where(
                ReplyOutgoing.campaign_id == key)))

    with (
        patch.object(service, "now", side_effect=lambda: clock[0]),
        patch.object(fixture, "now", side_effect=lambda: clock[0]),
        patch.object(fixture.fixture, "now", side_effect=lambda: clock[0]),
        patch.object(policy, "now", side_effect=lambda: clock[0]),
        patch.object(store_module, "now", side_effect=lambda: clock[0]),
    ):
        # Ordinary replies and condition posts have independent frequencies.
        for source in ("auto", "request"):
            journal(89000, source=source)
        for status in ("failed", "pending", "cancelled", "skipped"):
            journal(89000, status=status)
        assert not blocked(89000) and next_allowed(89000) is None

        sent_at = clock[0]
        journal(89001, stamp=sent_at)
        assert blocked(89001) and not blocked(89001, SECOND_ACCOUNT)
        assert next_allowed(89001) == sent_at + timedelta(days=3)
        with db.session() as s:
            assert policy.auto_reply_activity(s, ACCOUNT, 89001) == (None, False)
        clock[0] = sent_at + timedelta(days=3, seconds=-1)
        assert blocked(89001)
        clock[0] += timedelta(seconds=1)
        assert not blocked(89001) and next_allowed(89001) is None
        print("PASS shared 72-hour boundary, account isolation and independent auto/request policies", flush=True)

        # The actual Telegram date is authoritative. Recovery's finish time
        # never extends an unknown attempt's reservation.
        journal(89002, stamp=clock[0] - timedelta(days=5), telegram_date=clock[0])
        assert blocked(89002)
        old_attempt = clock[0] - timedelta(days=3)
        journal(89003, status="unknown", stamp=old_attempt, finished_at=clock[0])
        assert not blocked(89003)
        unknown_at = clock[0] - timedelta(hours=1)
        journal(89004, status="unknown", stamp=unknown_at, finished_at=clock[0])
        assert blocked(89004) and next_allowed(89004) == unknown_at + timedelta(days=3)
        sending = journal(89005, status="sending", stamp=clock[0] - timedelta(days=10))
        assert blocked(89005) and next_allowed(89005) == clock[0] + timedelta(seconds=2)
        assert not blocked(89005, exclude=sending) and next_allowed(89005, exclude=sending) is None
        print("PASS unknown reservation uses original attempt; active RPC guard and own-row exclusion", flush=True)

        # Correlated SQL must retain each contact's actual account and person.
        with db.session() as s, s.begin():
            s.add_all([ReplyContact(account_id=ACCOUNT, peer_id=89002),
                       ReplyContact(account_id=ACCOUNT, peer_id=89003)])
        with db.session() as s:
            found = set(s.scalars(select(ReplyContact.peer_id).where(
                policy.broadcast_blocked_expression(
                    ReplyContact.account_id, ReplyContact.peer_id, clock[0]))))
        assert found == {89002}
        print("PASS correlated SQL recipients stay independent", flush=True)

        # Both kinds can queue the same eligible person before either sends.
        # The final guard, rather than preview alone, must prevent two RPCs.
        peer = 89100
        fixture.capture("cooldown-a", peer)
        await automation.process_inbox(bot, repo.claim(ReplyInbox))
        await automation.process_job(bot, repo.claim(ReplyJob))
        with db.session() as s, s.begin():
            s.get(ReplyContact, (ACCOUNT, peer)).incoming_at = clock[0] - timedelta(minutes=2)
        manual = campaign()
        automatic = campaign(True)
        STORE.enqueue_automatic()
        first = next(r for r in outgoing(manual) if r.peer_id == peer)
        second = next(r for r in outgoing(automatic) if r.peer_id == peer)
        assert STORE.begin(first.id)
        assert STORE.begin(second.id) is None
        assert STORE.entry(OWNER, second.id)["status"] == "pending"
        STORE.finish(first.id, "sent", messages=[SimpleNamespace(message_id=123, date=clock[0])])
        first_sent_at = clock[0]
        clock[0] += timedelta(seconds=3)
        assert STORE.begin(second.id) is None
        second_state = STORE.entry(OWNER, second.id)
        assert second_state["status"] == "pending"
        assert service.utc(second_state["available_at"]) == first_sent_at + timedelta(days=3)
        STORE.complete()
        STORE.delete(OWNER, manual, STORE.get(OWNER, manual)["revision"])
        STORE.status(OWNER, automatic, "paused")
        STORE.replace_content(OWNER, automatic, [dict(kind="message", kwargs={"text": "Edited"}, message_id=2)],
                              STORE.get(OWNER, automatic)["revision"])
        STORE.status(OWNER, automatic, "running", expected_revision=STORE.get(OWNER, automatic)["revision"])
        assert STORE.begin(second.id) is None
        draft = STORE.create(OWNER)
        STORE.configure(OWNER, draft["id"], "senders", [ACCOUNT])
        assert STORE.audience(OWNER, draft["id"])["fresh_count"] == 0
        print("PASS manual/automatic final-send race, deferred pending row, pause/edit/resume and deleted history", flush=True)

        # 72 hours do not themselves restore Telegram's separate 24h window.
        clock[0] = first_sent_at + timedelta(days=3, seconds=-1)
        with db.session() as s, s.begin():
            s.get(ReplyContact, (ACCOUNT, peer)).incoming_at = clock[0] - timedelta(minutes=2)
        assert STORE.begin(second.id) is None
        clock[0] += timedelta(seconds=1)
        assert STORE.begin(second.id)
        STORE.finish(second.id, "sent", messages=[SimpleNamespace(message_id=124, date=clock[0])])
        assert STORE.entry(OWNER, second.id)["status"] == "sent"
        assert STORE.audience(OWNER, draft["id"])["fresh_count"] == 0
        STORE.status(OWNER, automatic, "paused")
        STORE.status(OWNER, automatic, "running", expected_revision=STORE.get(OWNER, automatic)["revision"])
        STORE.enqueue_automatic()
        assert len([r for r in outgoing(automatic) if r.peer_id == peer]) == 1
        assert not [call for call in api.calls if isinstance(call, SendMessage)
                    and call.business_connection_id and call.text == "Owner campaign"]
        print("PASS exact 72h permits pending delivery, fresh incoming stays required, sent row never replays", flush=True)

        # Automatic campaigns must discover people again later rather than
        # consume them permanently just because another campaign sent recently.
        next_key = STORE.create(OWNER, True)["id"]
        STORE.configure(OWNER, next_key, "senders", [ACCOUNT])
        STORE.configure(OWNER, next_key, "auto_delay_seconds", 60)
        STORE.replace_content(OWNER, next_key, [dict(kind="message", kwargs={"text": "Next"}, message_id=3)],
                              STORE.get(OWNER, next_key)["revision"])
        STORE.status(OWNER, automatic, "paused")
        STORE.start(OWNER, next_key, STORE.get(OWNER, next_key)["revision"])
        STORE.enqueue_automatic()
        assert outgoing(next_key) == []
        clock[0] += timedelta(days=3)
        with db.session() as s, s.begin():
            s.get(ReplyContact, (ACCOUNT, peer)).incoming_at = clock[0] - timedelta(minutes=2)
        STORE.enqueue_automatic()
        assert len([r for r in outgoing(next_key) if r.peer_id == peer]) == 1
        print("PASS new automatic rule waits through shared cooldown and can discover later eligible contact", flush=True)

        if db.engine.dialect.name == "postgresql":
            # A campaign lock alone cannot serialize two different campaigns.
            # Their shared worker/account lock must fence the final send guard.
            parallel_manual = campaign()
            claims = [next(r for r in outgoing(key) if r.peer_id == peer)
                      for key in (parallel_manual, next_key)]
            barrier = Barrier(2)

            def claim(key):
                barrier.wait(timeout=10)
                return STORE.begin(key)

            with ThreadPoolExecutor(max_workers=2) as pool:
                results = list(pool.map(claim, [row.id for row in claims]))
            assert sum(item is not None for item in results) == 1
            winner = next(row for row, result in zip(claims, results) if result is not None)
            loser = next(row for row, result in zip(claims, results) if result is None)
            STORE.finish(winner.id, "unknown", "Lost Telegram acknowledgment")
            clock[0] += timedelta(seconds=3)
            assert STORE.begin(loser.id) is None
            assert STORE.entry(OWNER, loser.id)["status"] == "pending"
            print("PASS PostgreSQL concurrent manual/automatic claims permit only one RPC; unknown result reserves interval", flush=True)

    await engine.close()
    await bot.session.close()
    print("AUTORESPONDER_BROADCAST_COOLDOWN_OK", flush=True)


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
