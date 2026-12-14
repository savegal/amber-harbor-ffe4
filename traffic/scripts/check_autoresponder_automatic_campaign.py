"""Delayed account campaigns: disposable SQL, fake Telegram and a controlled clock."""

# ruff: noqa: E402 -- fixture sets isolated credentials before application imports.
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
from aiogram.types import Message, Update
from sqlalchemy import inspect, select

from autoresponder_admin import AdminEngine, parse_auto_hours
from autoresponder_admin_store import AdminStore, STORE
from autoresponder_content import make_piece
from autoresponder_models import (
    ReplyCampaign,
    ReplyCampaignAutomation,
    ReplyContact,
    ReplyDelivery,
    ReplyInbox,
    ReplyJob,
    ReplyOutgoing,
    ReplyProfile,
)
from autoresponder_service import AUTOMATION, ReplyError, now

db, repo = fixture.db, fixture.repo
OWNER, A, B, ACCOUNT_A, ACCOUNT_B = 999, 91001, 91002, 92001, 92002


async def checks():
    api = fixture.fixture.API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    AUTOMATION.pacer.wait = fixture.no_wait
    engine = AdminEngine()
    with db.session() as s, s.begin():
        s.add(db.Worker(tg_id=OWNER, display_name="Owner", is_approved=True))
    fixture.bind(api, A, ACCOUNT_A, "scheduled-a")
    fixture.bind(api, B, ACCOUNT_B, "scheduled-b")
    clock = [now()]

    async def reply(peer, account=ACCOUNT_A):
        fixture.capture("scheduled-a" if account == ACCOUNT_A else "scheduled-b", peer)
        await AUTOMATION.process_inbox(bot, repo.claim(ReplyInbox))
        await AUTOMATION.process_job(bot, repo.claim(ReplyJob))

    def incoming(peer, hours, account=ACCOUNT_A):
        with db.session() as s, s.begin():
            s.get(ReplyContact, (account, peer)).incoming_at = clock[0] - timedelta(
                hours=hours
            )

    def create(accounts=(ACCOUNT_A,), delay=3600, automatic=True):
        c = STORE.create(OWNER, automatic)
        STORE.configure(OWNER, c["id"], "senders", list(accounts))
        if automatic:
            STORE.configure(OWNER, c["id"], "auto_delay_seconds", delay)
        post = Message.model_validate(
            dict(
                message_id=1,
                date=int(now().timestamp()),
                chat=dict(id=OWNER, type="private"),
                text="Delayed post: {literal} <text>",
            )
        )
        STORE.add_content(OWNER, c["id"], make_piece(post))
        STORE.start(OWNER, c["id"], STORE.get(OWNER, c["id"])["revision"])
        return c["id"]

    def entries(key):
        with db.session() as s:
            return list(
                s.scalars(select(ReplyOutgoing).where(ReplyOutgoing.campaign_id == key))
            )

    def outgoing_calls():
        return [
            m
            for m in api.calls
            if isinstance(m, SendMessage) and m.business_connection_id
        ]

    async def send(key):
        before = len(outgoing_calls())
        await engine.process(bot, key)
        return len(outgoing_calls()) - before

    with (
        patch("autoresponder_admin_store.now", side_effect=lambda: clock[0]),
        patch("autoresponder_policy.now", side_effect=lambda: clock[0]),
    ):
        # An empty audience is valid: the automatic rule waits for future people.
        key = create((ACCOUNT_A, ACCOUNT_B))
        STORE.enqueue_automatic()
        assert entries(key) == []
        assert STORE.get(OWNER, key)["status"] == "automatic"
        assert parse_auto_hours("1,5") == 5400
        assert parse_auto_hours("23.9") == 86040
        for invalid in ("24", "0", "-1", "nan", "1e2", "999", "0.001"):
            try:
                parse_auto_hours(invalid)
                raise AssertionError(f"Accepted invalid hours: {invalid}")
            except ReplyError:
                pass
        for invalid in (0, True, 86400, -60):
            draft = STORE.create(OWNER, True)
            try:
                STORE.configure(OWNER, draft["id"], "auto_delay_seconds", invalid)
                raise AssertionError("Accepted invalid stored delay")
            except ReplyError:
                pass

        await reply(93001)
        STORE.enqueue_automatic()
        assert entries(key) == [], "Sent before the selected delay"
        incoming(93001, 2)
        STORE.enqueue_automatic()
        row = entries(key)[0]
        assert await send(row.id) == 1
        assert STORE.entry(OWNER, row.id)["status"] == "sent"
        assert outgoing_calls()[-1].business_connection_id == "scheduled-a"
        assert outgoing_calls()[-1].text == "Delayed post: {literal} <text>"
        assert outgoing_calls()[-1].parse_mode is None
        STORE.enqueue_automatic()
        STORE.complete()
        assert len(entries(key)) == 1
        assert STORE.get(OWNER, key)["status"] == "automatic", "Closed a permanent rule"

        # New people join the active campaign, without another launch.
        await reply(93002)
        incoming(93002, 2)
        STORE.enqueue_automatic()
        second = next(r for r in entries(key) if r.peer_id == 93002)
        # A newer incoming message restarts the wait, even after queueing.
        incoming(93002, 0)
        clock[0] += timedelta(seconds=21)
        assert await send(second.id) == 0
        assert STORE.entry(OWNER, second.id)["status"] == "pending"
        clock[0] += timedelta(hours=1)
        assert await send(second.id) == 1
        assert len(entries(key)) == 2
        assert STORE.next_id() is None  # Random per-attempt campaign pause.

        # Same person, another selected account: an independent delivery.
        await reply(93001, ACCOUNT_B)
        incoming(93001, 2, ACCOUNT_B)
        STORE.enqueue_automatic()
        other = next(r for r in entries(key) if r.account_id == ACCOUNT_B)
        clock[0] += timedelta(seconds=21)
        assert await send(other.id) == 1
        assert outgoing_calls()[-1].business_connection_id == "scheduled-b"

        await reply(93003)
        incoming(93003, 24)
        STORE.enqueue_automatic()
        assert not any(r.peer_id == 93003 for r in entries(key)), (
            "Queued at the 24-hour boundary"
        )
        incoming(93003, 2)
        STORE.enqueue_automatic()
        expired = next(r for r in entries(key) if r.peer_id == 93003)
        incoming(93003, 24)
        clock[0] += timedelta(seconds=21)
        assert await send(expired.id) == 0
        assert STORE.entry(OWNER, expired.id)["status"] == "skipped"

        # Final blacklist guard and owner-only access still apply.
        await reply(93004)
        incoming(93004, 2)
        STORE.enqueue_automatic()
        blocked = next(r for r in entries(key) if r.peer_id == 93004)
        with db.session() as s, s.begin():
            s.add(db.GreetingBlacklistId(user_tg_id=93004, added_by=OWNER))
        assert await send(blocked.id) == 0
        assert STORE.entry(OWNER, blocked.id)["status"] == "skipped"
        try:
            STORE.create(A, True)
            raise AssertionError("A worker created an owner's campaign")
        except ReplyError:
            pass
        print(
            "PASS delay, new contacts, latest incoming, accounts, 24h window and blacklist",
            flush=True,
        )

        await reply(93005)
        incoming(93005, 2)
        STORE.enqueue_automatic()
        retry = next(r for r in entries(key) if r.peer_id == 93005)
        STORE.status(OWNER, key, "paused")
        assert await send(retry.id) == 0
        STORE.status(OWNER, key, "running")
        api.fail_next = "rate"
        assert await send(retry.id) == 1
        assert STORE.entry(OWNER, retry.id)["status"] == "pending"
        assert await send(retry.id) == 0
        clock[0] += timedelta(seconds=21)
        assert await send(retry.id) == 1
        assert STORE.entry(OWNER, retry.id)["attempts"] == 2

        await reply(93006)
        incoming(93006, 2)
        STORE.enqueue_automatic()
        uncertain = next(r for r in entries(key) if r.peer_id == 93006)
        clock[0] += timedelta(seconds=21)
        api.fail_next = "network"
        assert await send(uncertain.id) == 1
        assert STORE.entry(OWNER, uncertain.id)["status"] == "unknown"
        repo.recover()
        AdminStore().enqueue_automatic()
        clock[0] += timedelta(seconds=21)
        assert await send(uncertain.id) == 0
        assert STORE.get(OWNER, key)["status"] == "automatic"
        print(
            "PASS pause/resume, rate limits, restart and no retries of unknown results",
            flush=True,
        )

        # Manual and automatic campaigns can coexist, without breaking pacing.
        # Existing people already received this automatic campaign (or have
        # an uncertain result), so the shared 72-hour rule excludes them.
        await reply(93020)
        incoming(93020, 2)
        manual = create(automatic=False)
        assert STORE.get(OWNER, manual)["status"] == "running"
        STORE.status(OWNER, manual, "cancelled")
        STORE.status(OWNER, key, "paused")
        empty_rule = create((ACCOUNT_B,))
        try:
            STORE.status(OWNER, key, "running")
            raise AssertionError("Enabled two automatic campaigns")
        except ReplyError:
            pass
        STORE.status(OWNER, empty_rule, "cancelled")
        STORE.status(OWNER, key, "running")

        # A changed binding cannot enqueue new recipients or send cached ones.
        await reply(93007)
        incoming(93007, 2)
        STORE.enqueue_automatic()
        replaced = next(r for r in entries(key) if r.peer_id == 93007)
        with db.session() as s, s.begin():
            p = s.scalar(
                select(ReplyProfile).where(ReplyProfile.active_account_id == ACCOUNT_A)
            )
            p.binding_revision += 1
        clock[0] += timedelta(seconds=21)
        assert await send(replaced.id) == 0
        STORE.enqueue_automatic()
        assert STORE.entry(OWNER, replaced.id)["status"] == "skipped"
        print(
            "PASS single automatic rule, ordinary broadcasts and changed bindings",
            flush=True,
        )

        # UI uses the real dispatcher: owner settings, decimal hours, access denial.
        await fixture.feed(bot, OWNER, "arc:home")
        assert any(
            "Создать авторассылку" in str(getattr(m, "reply_markup", ""))
            for m in api.calls
        )
        before = len(STORE.recent(OWNER))
        await fixture.feed(bot, A, "arc:auto_new")
        assert len(STORE.recent(OWNER)) == before
        await fixture.feed(bot, OWNER, "arc:auto_new")
        with db.session() as s:
            ui_key = s.scalar(
                select(ReplyCampaign.id)
                .join(ReplyCampaignAutomation)
                .where(ReplyCampaign.status == "draft")
                .order_by(ReplyCampaign.created_at.desc())
                .limit(1)
            )
        await fixture.feed(bot, OWNER, f"arc:hours:{ui_key}")
        update = Update.model_validate(
            dict(
                update_id=990001,
                message=dict(
                    message_id=990001,
                    date=int(now().timestamp()),
                    chat=dict(id=OWNER, type="private"),
                    from_user=dict(id=OWNER, is_bot=False, first_name="Owner"),
                    text="1,5",
                ),
            ),
            context={"bot": bot},
        )
        await fixture.fixture.app.dp.feed_update(bot, update)
        assert STORE.get(OWNER, ui_key)["auto_delay_seconds"] == 5400
        assert "ix_ar_campaign_single_automatic" in {
            row["name"] for row in inspect(db.engine).get_indexes("ar_campaigns")
        }
        print(
            "PASS real Profile UI, decimal hours, permissions and additive schema",
            flush=True,
        )

        # Reuse a real confirmed reply as evidence for 101 independent peers.
        # The scheduler's batch size must never become a total audience limit.
        with db.session() as s, s.begin():
            template_job = s.scalar(
                select(ReplyJob).where(
                    ReplyJob.account_id == ACCOUNT_B, ReplyJob.peer_id == 93001
                )
            )
            template_delivery = s.scalar(
                select(ReplyDelivery).where(ReplyDelivery.job_id == template_job.id)
            )
            template_outgoing = s.get(ReplyOutgoing, template_delivery.id)

            def clone(row, **changes):
                return type(row)(
                    **{
                        **{c.name: getattr(row, c.name) for c in row.__table__.columns},
                        **changes,
                    }
                )

            deliveries = []
            for peer in range(95000, 95101):
                job_id, delivery_id = uuid4().hex, uuid4().hex
                s.add(
                    ReplyContact(
                        account_id=ACCOUNT_B,
                        peer_id=peer,
                        incoming_at=clock[0] - timedelta(hours=2),
                        name="Batch",
                    )
                )
                s.add(clone(template_job, id=job_id, peer_id=peer))
                deliveries.extend(
                    [
                        clone(template_delivery, id=delivery_id, job_id=job_id),
                        clone(template_outgoing, id=delivery_id, peer_id=peer),
                    ]
                )
            s.flush()
            s.add_all(deliveries)
        STORE.enqueue_automatic()
        assert len([r for r in entries(key) if 95000 <= r.peer_id <= 95100]) == 100
        AdminStore().enqueue_automatic()
        assert len([r for r in entries(key) if 95000 <= r.peer_id <= 95100]) == 101
        STORE.enqueue_automatic()
        assert len([r for r in entries(key) if 95000 <= r.peer_id <= 95100]) == 101
        for _ in range(12):
            STORE.create(OWNER)
        assert any(c["id"] == key for c in STORE.recent(OWNER)), (
            "Lost the permanent rule behind old drafts"
        )
        print(
            "PASS more than 100 recipients, idempotent batching and visible active controls",
            flush=True,
        )

        # Edit a live campaign through pause without changing sent/unknown
        # evidence or resetting a Telegram retry deadline.
        await reply(96000, ACCOUNT_B)
        incoming(96000, 2, ACCOUNT_B)
        STORE.enqueue_automatic()
        retry_row = next(r for r in entries(key) if r.peer_id == 96000)
        clock[0] += timedelta(seconds=21)
        assert STORE.begin(retry_row.id)
        STORE.status(OWNER, key, "paused")
        try:
            STORE.configure(OWNER, key, "premium_only", True)
        except ReplyError:
            pass
        else:
            raise AssertionError("Edited while a Telegram request was in flight")
        STORE.finish(retry_row.id, "pending", "Flood", retry_after=120)
        retry_deadline = STORE.entry(OWNER, retry_row.id)["available_at"]
        protected = {r.id: (r.status, r.content, r.message_ids, r.attempts)
                     for r in entries(key) if r.status in {"sent", "unknown", "failed"}}
        old_revision = STORE.get(OWNER, key)["revision"]
        replacement = [dict(kind="message", kwargs={"text": "Updated paused campaign"}, message_id=123)]
        STORE.replace_content(OWNER, key, replacement, old_revision)
        STORE.configure(OWNER, key, "auto_delay_seconds", 60)
        STORE.configure(OWNER, key, "premium_only", True)
        STORE.configure(OWNER, key, "premium_only", False)
        STORE.configure(OWNER, key, "senders", [ACCOUNT_B])
        STORE.toggle_sender(OWNER, key, ACCOUNT_A)  # Explicitly accept its changed binding.
        try:
            STORE.delete(OWNER, key, old_revision)
        except ReplyError:
            pass
        else:
            raise AssertionError("A stale confirmation deleted an edited campaign")
        current = STORE.get(OWNER, key)
        STORE.status(OWNER, key, "running", expected_revision=current["revision"])
        assert STORE.get(OWNER, key)["status"] == "automatic"
        assert STORE.entry(OWNER, retry_row.id)["available_at"] == retry_deadline
        for row in entries(key):
            if row.id in protected:
                assert (row.status, row.content, row.message_ids, row.attempts) == protected[row.id]
            elif row.status == "pending":
                assert json.loads(row.content) == replacement
        STORE.enqueue_automatic()
        assert all(len([r for r in entries(key) if r.account_id == aid and r.peer_id == peer]) == 1
                   for aid, peer in {(r.account_id, r.peer_id) for r in entries(key)})
        print("PASS paused post/accounts/timer/filter edits, explicit binding confirmation, dedup and retry deadline", flush=True)

        clock[0] += timedelta(seconds=21)
        in_flight = next(r for r in entries(key) if r.status == "pending" and r.id != retry_row.id
                         and r.account_id == ACCOUNT_B)
        assert STORE.begin(in_flight.id)
        sent_before = sum(r.status == "sent" for r in entries(key))
        STORE.delete(OWNER, key, STORE.get(OWNER, key)["revision"])
        STORE.finish(in_flight.id, "pending", "Late FloodWait", retry_after=1)
        assert STORE.entry(OWNER, in_flight.id)["status"] == "cancelled"
        assert STORE.get(OWNER, key)["status"] == "deleted"
        assert all(r.status != "pending" for r in entries(key))
        assert sum(r.status == "sent" for r in entries(key)) == sent_before
        assert key not in {r["id"] for r in STORE.recent(OWNER)}
        _, _, total = STORE.campaigns(OWNER)
        assert key not in {r["id"] for page in range((total + 4) // 5)
                           for r in STORE.campaigns(OWNER, page)[0]}
        from autoresponder_policy import automatic_broadcast_expression
        sent_row = next(r for r in entries(key) if r.status == "sent")
        with db.session() as s:
            assert s.scalar(select(automatic_broadcast_expression(sent_row.account_id, sent_row.peer_id)))
        STORE.delete(OWNER, key, STORE.get(OWNER, key)["revision"])
        print("PASS deletion hides campaigns, keeps delivery proof and defeats late retry resurrection", flush=True)

    await engine.close()
    await bot.session.close()
    print("AUTORESPONDER_AUTOMATIC_CAMPAIGN_OK", flush=True)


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
