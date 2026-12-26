"""Offer link replacement against disposable SQL and a strictly fake Telegram API."""

# ruff: noqa: E402 -- fixture sets isolated environment before app imports.
from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
import os
from pathlib import Path
import sys
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts import check_autoresponder_regressions as fixture
from aiogram import Bot
from aiogram.exceptions import TelegramNetworkError, TelegramRetryAfter
from aiogram.methods import CreateChatInviteLink, RevokeChatInviteLink, SendMessage
from aiogram.types import ChatInviteLink, User
from sqlalchemy import func, select, update

import autoresponder_links as links
from autoresponder_models import (
    ReplyJob,
    ReplyLinkAutomation as Auto,
    ReplyLinkJob as Job,
    ReplyOutgoing,
    ReplyProfile,
)
from autoresponder_service import Automation, ReplyError, now
from telegram_mutations import TelegramMutationGate

db, repo = fixture.db, fixture.repo
counter = 40000


class API(fixture.fixture.API):
    def __init__(self):
        super().__init__()
        self.created = []
        self.create_failure = None
        self.during_create = None
        self.wrong_mode = False

    async def make_request(self, bot, method, timeout=None):
        if isinstance(method, CreateChatInviteLink):
            self.calls.append(method)
            self.created.append(method)
            if self.during_create:
                await self.during_create()
            if self.create_failure == "network":
                raise TelegramNetworkError(method=method, message="Unknown RPC")
            if self.create_failure == "rate":
                self.create_failure = None
                raise TelegramRetryAfter(method=method, message="Rate", retry_after=1)
            return ChatInviteLink(
                invite_link=f"https://t.me/+Created{len(self.created)}-{method.chat_id}",
                creator=User(id=bot.id, is_bot=True, first_name="Bot"),
                creates_join_request=bool(method.creates_join_request)
                != self.wrong_mode,
                is_primary=False,
                is_revoked=False,
            )
        if isinstance(method, RevokeChatInviteLink):
            self.calls.append(method)
            return ChatInviteLink(
                invite_link=method.invite_link,
                creator=User(id=bot.id, is_bot=True, first_name="Bot"),
                creates_join_request=True,
                is_primary=False,
                is_revoked=True,
            )
        return await super().make_request(bot, method, timeout)


def offer(*, opened=True, subscriber=False, close_others=True):
    global counter
    counter += 1
    with db.session() as s, s.begin():
        if close_others:
            s.execute(update(db.Offer).values(is_open=False))
        row = db.Offer(
            title=f"Offer {counter}",
            description="Test",
            channel_id=-1000000 - counter,
            is_open=opened,
            billing_basis="subscriber" if subscriber else "join_request",
            join_mode="direct" if subscriber else "approval_required",
        )
        s.add(row)
        s.flush()
        return row.id


def personal(wid, oid, url, *, mode="approval_required"):
    with db.session() as s, s.begin():
        row = db.WorkerOfferLink(
            worker_id=wid,
            offer_id=oid,
            invite_link=url,
            invite_code=url.rsplit("+", 1)[-1],
            link_name="Own",
            expected_join_mode=mode,
        )
        s.add(row)
        s.flush()
        return row.id


def setup(api):
    global counter
    counter += 1
    tg, acct, cid = counter, counter + 100000, f"link-{counter}"
    # Each case retains its historical data while isolating eligible jobs.
    with db.session() as s, s.begin():
        s.execute(update(Auto).values(enabled=False))
        s.execute(
            update(Job)
            .where(Job.status.in_(["queued", "processing", "retry"]))
            .values(status="cancelled")
        )
    fixture.bind(api, tg, acct, cid)
    snap = repo.snapshot(tg)
    with db.session() as s:
        wid = s.scalar(select(db.Worker.id).where(db.Worker.tg_id == tg))
    old_offer = offer(opened=False)
    old = f"https://t.me/+Old{tg}"
    personal(wid, old_offer, old)
    with db.session() as s, s.begin():
        s.get(ReplyProfile, wid).button_url = old  # Settings saved before this offer closed.
    repo.change(
        tg,
        "reply_text",
        f"Начало {old}\nПовтор: ({old}). Другой: https://example.org/\n{old}Extra",
    )
    repo.change(tg, "use_button", True)
    assert not snap["auto_link_enabled"]
    return dict(tg=tg, wid=wid, cid=cid, old=old, old_offer=old_offer)


def enable(c, value=True):
    links.set_enabled(c["tg"], value, repo.snapshot(c["tg"])["auto_link_version"])


def activation(oid):
    with db.session() as s, s.begin():
        fixture.fixture.app._prepare_offer_activation_tx(s, s.get(db.Offer, oid), None)


def state(key):
    with db.session() as s:
        row = s.get(Job, key)
        return {col.name: getattr(row, col.name) for col in row.__table__.columns}


async def run_link(bot, engine):
    key = engine.store.claim()
    assert key, "Expected a durable queued replacement"
    await engine.process(bot, key)
    return key


def rejected(fn):
    try:
        fn()
    except ReplyError:
        return
    raise AssertionError("Expected a validation rejection")


async def checks():
    api = API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    engine = links.LinkEngine()
    replies = Automation(repo)
    replies.pacer.wait = fixture.no_wait
    links.telegram_mutation_gate = TelegramMutationGate(0)

    c = setup(api)
    repo.change(c["tg"], "reply_text", repo.snapshot(c["tg"])["reply_text"] + f"\n{c['old']}?different=1")
    rejected(lambda: links.set_enabled(c["tg"], True, 99))
    enable(c)
    assert engine.store.claim() is None  # No open offer; preserve the source.
    assert repo.snapshot(c["tg"])["button_url"] == c["old"]
    oid = offer()
    new = "https://t.me/+ExistingPersonal"
    personal(c["wid"], oid, new)
    activation(oid)
    activation(oid)  # Replay must not create duplicate jobs/invites.
    before = repo.snapshot(c["tg"])
    key = await run_link(bot, engine)
    after = repo.snapshot(c["tg"])
    expected = (
        before["reply_text"]
        .replace(c["old"] + "\n", new + "\n")
        .replace("(" + c["old"] + ")", "(" + new + ")")
    )
    assert after["button_url"] == new and after["reply_text"] == expected, after
    assert after["auto_link_status"] == "ready" and not api.created
    assert (
        after["use_button"] == before["use_button"]
        and after["delay_seconds"] == before["delay_seconds"]
    )
    assert state(key)["status"] == "done" and engine.store.claim() is None
    print(
        "PASS existing personal link; exact copies only; activation replay", flush=True
    )

    # Capture before replacement and wait safely for the new target.
    c = setup(api)
    enable(c)
    fixture.capture(c["cid"], 700001)
    await fixture.apply_all(bot, replies)
    oid = offer()
    activation(oid)
    row = repo.claim(ReplyJob)
    assert row
    await replies.process_job(bot, row)
    with db.session() as s:
        assert s.get(ReplyJob, row["id"]).status == "queued"
    key = await run_link(bot, engine)
    snap = repo.snapshot(c["tg"])
    assert snap["button_url"] != c["old"] and state(key)["remote_state"] == "persisted"
    assert (
        api.created[-1].creates_join_request is True and len(api.created[-1].name) <= 32
    )
    with db.session() as s, s.begin():
        s.get(ReplyJob, row["id"]).available_at = now() - timedelta(seconds=1)
        assert (
            s.scalar(
                select(func.count())
                .select_from(db.WorkerOfferLink)
                .where(
                    db.WorkerOfferLink.worker_id == c["wid"],
                    db.WorkerOfferLink.offer_id == oid,
                )
            )
            == 1
        )
        assert (
            s.scalar(
                select(db.LinkPermission).where(
                    db.LinkPermission.worker_id == c["wid"],
                    db.LinkPermission.offer_id == oid,
                )
            ).max_links
            >= 1
        )
    await replies.process_job(bot, repo.claim(ReplyJob))
    sent = [
        m
        for m in api.calls
        if isinstance(m, SendMessage) and m.business_connection_id == c["cid"]
    ]
    assert (
        len(sent) == 1
        and sent[0].reply_markup.inline_keyboard[0][0].url == snap["button_url"]
    )
    assert snap["button_url"] in sent[0].text
    with db.session() as s:
        journal = s.scalar(
            select(ReplyOutgoing).where(ReplyOutgoing.worker_id == c["wid"])
        )
        assert snap["button_url"] in journal.content
    count = len(api.created)
    engine.store.reconcile(True)
    assert engine.store.claim() is None and len(api.created) == count
    print(
        "PASS new personal invite; delayed replies and journal use the new URL",
        flush=True,
    )

    # Known internal links are checked even under paid or grace access.
    for offset, case in enumerate(("closed", "revoked", "grace", "wrong_mode", "foreign")):
        c = setup(api)
        oid = offer()
        target = f"https://t.me/+Stale-{offset}"
        link_id = personal(c["wid"], oid, target)
        repo.change(c["tg"], "button_url", target + "?source=old")
        repo.change(c["tg"], "reply_text", "Ваша ссылка ниже.")
        if case == "grace":
            fixture.store_subscriptions({str(c["tg"]): int(now().timestamp()) - 5})
        with db.session() as s, s.begin():
            link = s.get(db.WorkerOfferLink, link_id)
            if case == "closed":
                s.get(db.Offer, oid).is_open = False
            elif case in {"revoked", "grace"}:
                link.revoked_at, link.is_active = now(), False
            elif case == "wrong_mode":
                link.observed_join_mode = "direct"
            else:
                other = db.Worker(tg_id=800303, is_approved=True)
                s.add(other)
                s.flush()
                link.worker_id = other.id
        peer = 700020 + offset
        fixture.capture(c["cid"], peer)
        await fixture.apply_all(bot, replies)
        job = repo.claim(ReplyJob)
        await replies.process_job(bot, job)
        with db.session() as s:
            assert s.get(ReplyJob, job["id"]).status == "cancelled"
            assert not s.scalar(select(ReplyOutgoing.id).where(ReplyOutgoing.worker_id == c["wid"]))
        fresh_oid = offer()
        fresh = f"https://t.me/+New-{offset}"
        personal(c["wid"], fresh_oid, fresh)
        repo.change(c["tg"], "button_url", fresh)
        fixture.capture(c["cid"], peer, 2)
        await fixture.apply_all(bot, replies)
        await replies.process_job(bot, repo.claim(ReplyJob))
        with db.session() as s:
            assert s.scalar(select(ReplyOutgoing.status).where(ReplyOutgoing.worker_id == c["wid"])) == "sent"
    print("PASS invalid internal URLs do not consume the 72-hour window", flush=True)

    # Swap in the pacing gap after job_state, just before begin_send.
    c = setup(api)
    enable(c)
    oid = offer()
    activation(oid)
    await run_link(bot, engine)
    fixture.capture(c["cid"], 700002)
    await fixture.apply_all(bot, replies)
    row = repo.claim(ReplyJob)
    next_id = offer()
    next_url = "https://t.me/+PacingRace"
    personal(c["wid"], next_id, next_url)
    activation(next_id)
    # First mark this new generation ready, then simulate another offer at wait.
    await run_link(bot, engine)
    final_id = None

    async def swap_during_wait():
        nonlocal final_id
        final_id = offer()
        personal(c["wid"], final_id, "https://t.me/+Authoritative")
        activation(final_id)
        await run_link(bot, engine)

    replies.pacer.wait = swap_during_wait
    await replies.process_job(bot, row)
    replies.pacer.wait = fixture.no_wait
    sent = [
        m
        for m in api.calls
        if isinstance(m, SendMessage) and m.business_connection_id == c["cid"]
    ]
    assert (
        len(sent) == 1
        and sent[0].reply_markup.inline_keyboard[0][0].url
        == "https://t.me/+Authoritative"
    )
    assert "https://t.me/+Authoritative" in sent[0].text and final_id
    print("PASS offer changes between reply preparation and actual send", flush=True)

    # Once the text is sent, only the separate URL remains to send. A longer
    # replacement must not validate/edit the already-delivered 4096-char text.
    c = setup(api)
    enable(c)
    oid = offer()
    personal(c["wid"], oid, c["old"])
    activation(oid)
    assert engine.store.claim() is None
    original_text = "a" * (4096 - len(c["old"]) - 1) + " " + c["old"]
    repo.change(c["tg"], "reply_text", original_text)
    repo.change(c["tg"], "use_button", False)
    fixture.capture(c["cid"], 700003)
    await fixture.apply_all(bot, replies)
    await replies.process_job(bot, repo.claim(ReplyJob))
    repo.change(c["tg"], "reply_text", "Новый текст " + c["old"])
    oid = offer()
    target = "https://t.me/+LongerReplacementForTheSeparateMessage"
    personal(c["wid"], oid, target)
    activation(oid)
    await run_link(bot, engine)
    await replies.process_job(bot, repo.claim(ReplyJob))
    sent = [
        m
        for m in api.calls
        if isinstance(m, SendMessage) and m.business_connection_id == c["cid"]
    ]
    assert (
        len(sent) == 2 and sent[0].text == original_text and sent[1].text == target
    ), "Already sent long text must not prevent the remaining URL from sending"
    print(
        "PASS separate URL still sends after a long text and offer replacement",
        flush=True,
    )

    c = setup(api)
    enable(c)
    activation(offer())
    key = engine.store.claim()
    repo.disconnect(c["tg"], repo.snapshot(c["tg"])["binding_revision"])
    await engine.process(bot, key)
    assert state(key)["status"] == "cancelled"
    event = fixture.connection(c["tg"] + 200000, c["cid"] + "-replacement")
    api.connections[event.id] = event
    token = repo.new_pairing(c["tg"])
    ticket = repo.claim_pairing(token, event.user)
    repo.observe_connection(event, 20)
    repo.confirm(c["tg"], ticket, event.id)
    engine.store.reconcile()
    key = await run_link(bot, engine)
    assert (
        state(key)["status"] == "done"
        and repo.snapshot(c["tg"])["auto_link_status"] == "ready"
    )
    print("PASS reconnect recovers a cancelled link replacement", flush=True)

    c = setup(api)
    enable(c)
    oid = offer(subscriber=True)
    activation(oid)
    await run_link(bot, engine)
    assert api.created[-1].creates_join_request is False
    with db.session() as s:
        assert (
            s.scalar(
                select(db.WorkerOfferLink).where(
                    db.WorkerOfferLink.worker_id == c["wid"],
                    db.WorkerOfferLink.offer_id == oid,
                )
            ).expected_join_mode
            == "direct"
        )
    version = repo.snapshot(c["tg"])["auto_link_version"]
    extra = offer(close_others=False)
    activation(extra)
    original = repo.snapshot(c["tg"])["button_url"]
    assert repo.snapshot(c["tg"])["auto_link_enabled"]
    assert engine.store.claim() is None
    assert repo.snapshot(c["tg"])["button_url"] == original
    with db.session() as s, s.begin():
        s.get(db.Offer, extra).is_open = False
    engine.store.reconcile()
    assert repo.snapshot(c["tg"])["auto_link_enabled"]
    links.set_enabled(c["tg"], False, version)
    engine.store.reconcile()
    assert not repo.snapshot(c["tg"])["auto_link_enabled"]
    print(
        "PASS subscriber mode; parallel offers preserve current and manual-off settings",
        flush=True,
    )

    # Unknown Telegram outcomes must never create a second invite automatically.
    c = setup(api)
    enable(c)
    oid = offer()
    activation(oid)
    api.create_failure = "network"
    key = await run_link(bot, engine)
    assert state(key)["status"] == "unknown"
    count = len(api.created)
    engine.store.reconcile(True)
    assert engine.store.claim() is None and len(api.created) == count
    assert repo.snapshot(c["tg"])["auto_link_status"] == "error"
    api.create_failure = None
    personal(c["wid"], oid, "https://t.me/+ManuallyRecovered")
    enable(c)
    await run_link(bot, engine)
    assert repo.snapshot(c["tg"])["button_url"] == "https://t.me/+ManuallyRecovered"
    c = setup(api)
    enable(c)
    activation(offer())
    api.create_failure = "rate"
    key = await run_link(bot, engine)
    assert state(key)["status"] == "retry" and state(key)["remote_state"] == ""
    with db.session() as s, s.begin():
        s.get(Job, key).available_at = now() - timedelta(seconds=1)
    assert await run_link(bot, engine) == key and state(key)["status"] == "done"
    print("PASS unknown RPC is not repeated; rate limit is retried safely", flush=True)

    # Revalidate against changes while Telegram RPC is running.
    for race in ("disable", "two", "stop", "manual", "block", "edit"):
        c = setup(api)
        enable(c)
        oid = offer()
        activation(oid)
        original = repo.snapshot(c["tg"])["reply_text"]

        async def during_create():
            if race == "disable":
                enable(c, False)
            elif race == "two":
                activation(offer(close_others=False))
            elif race == "stop":
                with db.session() as s, s.begin():
                    s.get(db.Offer, oid).is_open = False
            elif race == "manual":
                repo.change(c["tg"], "button_url", "https://example.net/manual")
            elif race == "block":
                with db.session() as s, s.begin():
                    s.get(db.Worker, c["wid"]).is_blocked = True
            else:
                repo.change(c["tg"], "reply_text", "Новая формулировка " + c["old"])

        api.during_create = during_create
        key = await run_link(bot, engine)
        api.during_create = None
        result = state(key)
        with db.session() as s:
            if race == "edit":
                assert result["status"] == "done"
                assert (
                    s.get(links.ReplyProfile, c["wid"]).reply_text
                    == "Новая формулировка " + result["remote_url"]
                )
            else:
                assert result["status"] == "cancelled", (race, result)
                assert s.scalar(
                    select(db.InviteLinkRevocation.id).where(
                        db.InviteLinkRevocation.invite_link == result["remote_url"]
                    )
                )
                saved_text = s.get(ReplyProfile, c["wid"]).reply_text
                if race == "manual":
                    assert saved_text.count("https://example.net/manual") == 2 and c["old"] + "Extra" in saved_text
                else:
                    assert saved_text == original
                assert not s.scalar(
                    select(db.WorkerOfferLink.id).where(
                        db.WorkerOfferLink.worker_id == c["wid"],
                        db.WorkerOfferLink.offer_id == oid,
                    )
                )
        print("PASS change during invite RPC: " + race, flush=True)

    # Restart with a known created URL reuses it; unknown plans never retry.
    for remote in ("planned", "created"):
        c = setup(api)
        enable(c)
        activation(offer())
        key = engine.store.claim()
        engine.store.context(key, True)
        if remote == "created":
            engine.store.checkpoint(key, "https://t.me/+Checkpoint")
        count = len(api.created)
        engine.store.reconcile(True)
        if remote == "created":
            assert await run_link(bot, engine) == key
            assert repo.snapshot(c["tg"])["button_url"] == "https://t.me/+Checkpoint"
        else:
            assert engine.store.claim() is None and state(key)["status"] == "unknown"
        assert len(api.created) == count
    print(
        "PASS restart resumes known checkpoint without another Telegram creation",
        flush=True,
    )

    # No partial template/link commits on overflow or a wrong Telegram mode.
    for failure in ("overflow", "mode", "checkpoint"):
        c = setup(api)
        if failure == "overflow":
            repo.change(
                c["tg"], "reply_text", "a" * (4096 - len(c["old"]) - 1) + " " + c["old"]
            )
        original = repo.snapshot(c["tg"])["reply_text"]
        enable(c)
        oid = offer()
        activation(oid)
        api.wrong_mode = failure == "mode"
        if failure == "checkpoint":
            with patch.object(
                engine.store,
                "checkpoint",
                side_effect=RuntimeError("test checkpoint failure"),
            ):
                key = await run_link(bot, engine)
        else:
            key = await run_link(bot, engine)
        api.wrong_mode = False
        assert state(key)["status"] == "failed", (failure, state(key))
        with db.session() as s:
            p = s.get(links.ReplyProfile, c["wid"])
            assert p.reply_text == original and p.button_url == c["old"]
            assert not s.scalar(
                select(db.WorkerOfferLink.id).where(
                    db.WorkerOfferLink.worker_id == c["wid"],
                    db.WorkerOfferLink.offer_id == oid,
                )
            )
            assert s.scalar(
                select(db.InviteLinkRevocation.id).where(
                    db.InviteLinkRevocation.chat_id == s.get(db.Offer, oid).channel_id
                )
            )
        print("PASS atomic rollback and orphan cleanup: " + failure, flush=True)

    # Explicit permissions and actual dispatcher settings screen.
    c = setup(api)
    enable(c)
    oid = offer()
    activation(oid)
    for i in range(links.OFFER_TOTAL_LINKS_LIMIT):
        personal(c["wid"], oid, f"https://t.me/+Quota{i}")
    # Reuse an existing personal link even when the project is full.
    count = len(api.created)
    await run_link(bot, engine)
    assert len(api.created) == count
    c = setup(api)
    enable(c)
    oid = offer()
    activation(oid)
    with db.session() as s, s.begin():
        other = db.Worker(tg_id=800001, display_name="Other", is_approved=True)
        s.add(other)
        s.flush()
        other_id = other.id
    for i in range(links.OFFER_TOTAL_LINKS_LIMIT):
        personal(other_id, oid, f"https://t.me/+OtherQuota{i}")
    key = await run_link(bot, engine)
    assert state(key)["status"] == "failed" and len(api.created) == count
    print(
        "PASS full project reuses own link; quota prevents extra creation", flush=True
    )

    if db.engine.dialect.name == "postgresql":
        c = setup(api)
        enable(c)
        oid = offer()
        activation(oid)

        with ThreadPoolExecutor(max_workers=1) as pool:
            with db.session() as s, s.begin():
                worker = s.scalar(
                    select(db.Worker).where(db.Worker.id == c["wid"]).with_for_update()
                )
                s.scalars(
                    select(Job).where(Job.worker_id == c["wid"]).with_for_update()
                ).all()
                future = pool.submit(engine.store.reconcile)
                await asyncio.sleep(0.2)
                worker.is_blocked = True
                s.flush()
            future.result(timeout=10)
        with db.session() as s:
            assert not s.get(Auto, c["wid"]).enabled
        print(
            "PASS concurrent blacklist and link recovery have consistent SQL lock order",
            flush=True,
        )

    c = setup(api)
    repo.change(c["tg"], "button_url", "https://t.me/+OtherWorkersLink")
    rejected(lambda: enable(c))
    with db.session() as s, s.begin():
        s.get(db.Offer, c["old_offer"]).is_open = True
    repo.change(c["tg"], "button_url", c["old"])
    await fixture.feed(bot, c["tg"], "ar:autolink")
    assert any(
        isinstance(m, SendMessage) and "Автозамена личной ссылки" in m.text
        for m in api.calls
    ) or any(
        "Автозамена личной ссылки" in (getattr(m, "text", "") or "") for m in api.calls
    )
    version = repo.snapshot(c["tg"])["auto_link_version"]
    await fixture.feed(bot, c["tg"], f"ar:autolink_set:1:{version}")
    assert repo.snapshot(c["tg"])["auto_link_enabled"]
    with db.session() as s, s.begin():
        s.get(db.Worker, c["wid"]).is_blocked = True
    with db.session() as s:
        assert not s.get(Auto, c["wid"]).enabled
    rejected(lambda: enable(c))

    c = setup(api)
    assert repo.snapshot(c["tg"])["reply_links_invalid"]
    target = "https://t.me/+ManualRepair"
    target_id = personal(c["wid"], offer(), target)
    enable(c)
    engine.store.reconcile()
    assert repo.set_worker_access(999, c["wid"], True, 0)
    engine.store.reconcile()
    assert engine.store.claim() is None
    from offer_tool_links import active_slots, REPLY
    with db.session() as s:
        assert REPLY not in active_slots(s, c["wid"])[0]
        assert s.get(ReplyProfile, c["wid"]).button_url == c["old"]
    assert repo.set_worker_access(999, c["wid"], False, 1)
    restored = repo.snapshot(c["tg"])
    assert not restored["enabled"] and restored["auto_link_status"] == "access_paused"
    enable(c, False)
    enable(c, True)
    engine.store.reconcile()
    assert engine.store.claim() is None
    with db.session() as s:
        assert REPLY not in active_slots(s, c["wid"])[0]
        assert s.get(ReplyProfile, c["wid"]).button_url == c["old"]
    await fixture.feed(bot, c["tg"], f"ar:link:{target_id}")
    repaired = repo.snapshot(c["tg"])
    assert repaired["button_url"] == target
    assert repaired["auto_link_status"] == "access_paused"
    assert repaired["reply_text"].count(target) == 2 and c["old"] + "Extra" in repaired["reply_text"]
    assert "https://example.org/" in repaired["reply_text"] and not repaired["reply_links_invalid"]
    repo.change(c["tg"], "enabled", True, expected_revision=repaired["revision"])
    started = repo.snapshot(c["tg"])
    assert started["enabled"] and started["auto_link_status"] == "ready"
    repo.change(c["tg"], "enabled", False, expected_revision=started["revision"])
    next_offer = offer()
    next_url = "https://t.me/+AfterVoluntaryPause"
    personal(c["wid"], next_offer, next_url)
    engine.store.reconcile()
    assert await run_link(bot, engine)
    after_pause = repo.snapshot(c["tg"])
    assert after_pause["button_url"] == next_url and not after_pause["enabled"]
    db.ensure_schema()  # No destructive migration and preserves existing data.
    print(
        "PASS own-link validation; real UI; blacklist invalidation; schema replay",
        flush=True,
    )
    await bot.session.close()
    print("AUTORESPONDER_LINK_REPLACEMENT_OK", flush=True)


if __name__ == "__main__":

    async def run():
        try:
            await checks()
        finally:
            await db.async_engine.dispose()

    try:
        db.ensure_schema()
        if sys.platform == "win32":
            asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
        asyncio.run(run())
    finally:
        db.engine.dispose()
        fixture.fixture.scratch.cleanup()
