"""Shared blacklist, owner alerts and strictly opt-in 24-hour campaign proof."""

# ruff: noqa: E402 -- fixture configures an isolated SQL database before imports.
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
from sqlalchemy import delete, select, update

import autoresponder_policy as policy
from autoresponder_admin import ADMIN_ENGINE
from autoresponder_admin_store import STORE
from autoresponder_content import make_piece
from autoresponder_models import (
    ReplyContact,
    ReplyDelivery,
    ReplyJob,
    ReplyNotice,
    ReplyOutgoing,
    ReplyCampaign,
)
from autoresponder_service import Automation, ReplyError, now

db, repo = fixture.db, fixture.repo
OWNER, A, B, ACCOUNT, SECOND = 999, 71001, 71002, 72001, 72002
serial = 100


def blocked(peer=None, username=None):
    with db.session() as s, s.begin():
        if peer is not None:
            s.add(db.GreetingBlacklistId(user_tg_id=peer))
        if username is not None:
            s.add(db.GreetingBlacklistUsername(username=username))


def denied(fn, *args):
    try:
        fn(*args)
    except ReplyError:
        return
    raise AssertionError("Ineligible campaign operation succeeded")


async def checks():
    global serial
    api = fixture.fixture.API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    engine = Automation(repo)
    engine.pacer.wait = fixture.no_wait
    with db.session() as s, s.begin():
        s.add(db.Worker(tg_id=OWNER, display_name="Owner", is_approved=True))
    fixture.bind(api, A, ACCOUNT, "policy-a")
    fixture.bind(api, B, SECOND, "policy-b")

    def sends():
        return [
            m
            for m in api.calls
            if isinstance(m, SendMessage) and m.business_connection_id
        ]

    async def incoming(peer, username=None, cid="policy-a", when=None):
        global serial
        serial += 1
        message = Message.model_validate(
            dict(
                message_id=serial,
                date=int((when or now()).timestamp()),
                chat=dict(id=peer, type="private"),
                from_user=dict(
                    id=peer,
                    is_bot=False,
                    first_name="<Blocked & Person>",
                    username=username,
                ),
                text="Hello",
                business_connection_id=cid,
            )
        )
        assert repo.capture(message, serial)
        assert not repo.capture(message, serial), (
            "Duplicate update was not deduplicated"
        )
        await fixture.apply_all(bot, engine)
        return serial

    async def reply(peer, username=None, cid="policy-a", *, parts=1):
        await incoming(peer, username, cid)
        row = repo.claim(ReplyJob)
        assert row and row["peer_id"] == peer
        await engine.process_job(bot, row)
        for _ in range(parts - 1):
            row = repo.claim(ReplyJob)
            assert row and row["peer_id"] == peer
            await engine.process_job(bot, row)
        return row

    blocked(peer=81001)
    blocked(username="banned_name")
    await incoming(81001, "blocked_id")
    await incoming(81002, "BANNED_NAME")
    await incoming(81002, "changed_name")
    repo.change(A, "enabled", False)
    await incoming(81001, "blocked_id")
    repo.change(A, "enabled", True)
    assert not sends() and repo.claim(ReplyJob) is None
    with db.session() as s:
        assert s.get(db.GreetingBlacklistId, 81002).source == "username_match"
        alerts = s.scalars(
            select(ReplyNotice).where(ReplyNotice.text.contains("чёрного списка"))
        ).all()
        assert len(alerts) == 4 and all(r.chat_id == OWNER for r in alerts)
        assert all(
            "Рабочий аккаунт" in r.text and "&lt;Blocked &amp; Person&gt;" in r.text
            for r in alerts
        )
    while row := repo.claim(ReplyNotice):
        await engine.process_notice(bot, row)
    alerts = [
        m
        for m in api.calls
        if isinstance(m, SendMessage) and "чёрного списка" in m.text
    ]
    assert len(alerts) == 4 and all(
        m.chat_id == OWNER and not m.business_connection_id for m in alerts
    )
    print(
        "PASS ID/username blacklist; rename pinning; duplicate events; owner-only notices even when auto reply is off",
        flush=True,
    )

    # The last guard runs after pacing, not just during inbox ingestion.
    await incoming(81003, "late_block")
    row = repo.claim(ReplyJob)

    async def add_during_pacing():
        blocked(peer=81003)

    engine.pacer.wait = add_during_pacing
    before = len(sends())
    await engine.process_job(bot, row)
    engine.pacer.wait = fixture.no_wait
    assert len(sends()) == before
    with db.session() as s:
        assert s.get(ReplyJob, row["id"]).status == "cancelled"
        assert (
            s.scalar(select(ReplyDelivery.id).where(ReplyDelivery.job_id == row["id"]))
            is None
        )
    print(
        "PASS new blacklist entry during reply pacing prevents the Telegram call",
        flush=True,
    )

    repo.change(A, "use_button", False)
    await reply(81004, "partial")  # Text only, no separate URL yet.
    blocked(peer=81004)
    row = repo.claim(ReplyJob)
    before = len(sends())
    await engine.process_job(bot, row)
    assert len(sends()) == before
    repo.change(A, "use_button", True)
    print(
        "PASS blacklist between text and URL suppresses the remaining part", flush=True
    )

    blocked(username="stale_name")
    await incoming(81005, "current_safe")
    await incoming(81005, "stale_name", when=now() - timedelta(hours=1))
    with db.session() as s, s.begin():
        assert s.get(db.GreetingBlacklistId, 81005) is None
        assert s.get(ReplyContact, (ACCOUNT, 81005)).username == "current_safe"
        s.execute(
            update(ReplyJob).where(ReplyJob.peer_id == 81005).values(status="cancelled")
        )
    print(
        "PASS a delayed old username does not falsely blacklist the current account ID",
        flush=True,
    )

    await reply(82001, "complete_button")
    repo.change(A, "use_button", False)
    await reply(82002, "complete_text_url", parts=2)
    repo.change(A, "use_button", True)
    api.fail_next = "network"
    await reply(82003, "unknown")
    api.fail_next = "bad_request"
    await reply(82004, "failed")
    await reply(82005, "other_account", cid="policy-b")
    repo.change(A, "enabled", False)
    await incoming(82005, "other_account")
    await incoming(82006, "no_reply")
    repo.change(A, "enabled", True)
    await reply(82007, "expired")
    await reply(82008, "missing_date")
    with db.session() as s, s.begin():
        s.get(ReplyContact, (ACCOUNT, 82007)).incoming_at = now() - timedelta(hours=25)
        s.get(ReplyContact, (ACCOUNT, 82008)).incoming_at = None
        s.add(
            ReplyContact(
                account_id=ACCOUNT,
                peer_id=82009,
                name="Personal chat",
                incoming_at=now(),
                premium=True,
            )
        )
    await incoming(82010, "queued")  # A queued auto reply also is not a success.
    piece = make_piece(
        Message.model_validate(
            dict(
                message_id=1,
                date=int(now().timestamp()),
                chat=dict(id=OWNER, type="private"),
                text="Campaign",
            )
        )
    )

    def campaign():
        c = STORE.create(OWNER)
        STORE.configure(OWNER, c["id"], "senders", [ACCOUNT])
        STORE.add_content(OWNER, c["id"], piece)
        return STORE.get(OWNER, c["id"])

    c = campaign()
    # Old stored opt-out flags cannot revive unverified contacts.
    with db.session() as s, s.begin():
        s.get(ReplyCampaign, c["id"]).include_unknown = True
    a = STORE.audience(OWNER, c["id"])
    assert set(a["fresh"]) == {(ACCOUNT, 82001), (ACCOUNT, 82002)}, a
    assert a["fresh_count"] == 2 and a["unknown"] == [] and a["unanswered"] >= 5
    assert a["expired"] == 1 and a["unknown_date"] == 1
    denied(STORE.configure, OWNER, c["id"], "include_unknown", True)
    print(
        "PASS campaigns require full auto reply from that exact account; no personal, failed, unknown, partial or queued chats",
        flush=True,
    )

    STORE.start(OWNER, c["id"], c["revision"])
    with db.session() as s:
        rows = s.scalars(
            select(ReplyOutgoing).where(ReplyOutgoing.campaign_id == c["id"])
        ).all()
        assert {r.peer_id for r in rows} == {82001, 82002}
        keys = {r.peer_id: r.id for r in rows}
    blocked(peer=82001)
    blocked(username="complete_text_url")
    before = len(sends())
    for key in keys.values():
        await ADMIN_ENGINE.process(bot, key)
    assert len(sends()) == before
    assert STORE.report(OWNER, c["id"]) == {"skipped": 2}
    STORE.complete()
    print(
        "PASS queued campaigns recheck shared ID and username blacklist immediately before sending",
        flush=True,
    )

    # Clear only test bans for the next race; no production lists are touched.
    with db.session() as s, s.begin():
        s.execute(
            delete(db.GreetingBlacklistId).where(
                db.GreetingBlacklistId.user_tg_id.in_([82001, 82002])
            )
        )
        s.execute(
            delete(db.GreetingBlacklistUsername).where(
                db.GreetingBlacklistUsername.username == "complete_text_url"
            )
        )
    # Lose eligibility AFTER audience sampling but BEFORE transaction enqueue.
    c2 = campaign()
    real_audience = STORE.audience

    def changed_audience(*args):
        sampled = real_audience(*args)
        blocked(peer=82001)
        blocked(peer=82002)
        return sampled

    with patch.object(STORE, "audience", changed_audience):
        denied(STORE.start, OWNER, c2["id"], c2["revision"])
    with db.session() as s:
        assert (
            s.scalar(
                select(ReplyOutgoing.id).where(ReplyOutgoing.campaign_id == c2["id"])
            )
            is None
        )
    print("PASS enqueue rechecks a blacklist change after preview/sampling", flush=True)

    # A manually created legacy pending row is also checked. The old
    # include_unknown flag cannot bypass the confirmed-reply requirement.
    with db.session() as s, s.begin():
        source = s.get(ReplyCampaign, c2["id"])
        source.status, source.include_unknown = "running", True
        template = s.get(ReplyOutgoing, keys[82001])
        legacy = ReplyOutgoing(
            id="legacy-unconfirmed",
            campaign_id=source.id,
            worker_id=template.worker_id,
            account_id=ACCOUNT,
            peer_id=82009,
            connection_id="policy-a",
            binding_revision=template.binding_revision,
            source="broadcast",
            status="pending",
            content=source.content,
            created_at=now(),
            available_at=now(),
        )
        s.add(legacy)
    before = len(sends())
    await ADMIN_ENGINE.process(bot, "legacy-unconfirmed")
    assert (
        len(sends()) == before
        and STORE.entry(OWNER, "legacy-unconfirmed")["status"] == "skipped"
    )
    print(
        "PASS legacy queued campaigns cannot reach personal/unverified contacts",
        flush=True,
    )

    # Policy lookup errors fail closed; they must never reach send_message.
    row = repo.claim(ReplyJob)  # the deliberately pending 82010 reply
    before = len(sends())
    with patch.object(
        policy, "blacklisted", side_effect=RuntimeError("policy unavailable")
    ):
        try:
            await engine.process_job(bot, row)
        except RuntimeError:
            pass
        else:
            raise AssertionError("Expected closed recipient policy failure")
    assert len(sends()) == before
    print("PASS blacklist lookup failures fail closed", flush=True)
    db.ensure_schema()
    await ADMIN_ENGINE.close()
    await bot.session.close()
    print("AUTORESPONDER_RECIPIENT_POLICY_OK", flush=True)


if __name__ == "__main__":

    async def run():
        try:
            await checks()
        finally:
            await ADMIN_ENGINE.close()
            await db.async_engine.dispose()

    try:
        db.ensure_schema()
        if sys.platform == "win32":
            asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
        asyncio.run(run())
    finally:
        db.engine.dispose()
        fixture.fixture.scratch.cleanup()
