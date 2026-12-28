"""24-hour URL conversion, immutable posts, privacy and dispatcher isolation."""

# ruff: noqa: E402 -- fixture creates a disposable environment before imports.
from __future__ import annotations

import asyncio
from datetime import timedelta
import os
from pathlib import Path
import sys
import threading
from time import perf_counter
from unittest.mock import patch
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import check_autoresponder_regressions as fixture
from aiogram import Bot
from sqlalchemy import delete, func, select

import autoresponder_analytics as analytics
import autoresponder_stats_ui as ui
from autoresponder_admin import ADMIN_ENGINE
from autoresponder_models import (
    ReplyJob,
    ReplyPost,
    ReplyExposure,
    ReplyDelivery,
)
from autoresponder_service import Automation, ReplyError, now, utc
from request_history import archive_request_events_tx

db, repo = fixture.db, fixture.repo
OWNER, A, B = 999, 51001, 51002


def reject(fn):
    try:
        fn()
    except ReplyError:
        return
    raise AssertionError("Unauthorized statistics request succeeded")


def request(peer, code, at, channel=-10050001):
    with db.session() as s, s.begin():
        row = db.LeadIngestEvent(
            ingest_key=uuid4().hex,
            source_channel_id=channel,
            user_tg_id=peer,
            invite_link="https://t.me/+" + code,
            invite_code=code,
            event_at=at,
            status="processed",
        )
        s.add(row)
        s.flush()
        return row.id


def stat(kind="all", value=0, *, actor=OWNER, at=None):
    with patch.object(analytics, "now", return_value=at or now()):
        return analytics.snapshot(actor, kind, value)


async def checks():
    api = fixture.fixture.API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    engine = Automation(repo)
    engine.pacer.wait = fixture.no_wait
    with db.session() as s, s.begin():
        s.add(db.Worker(tg_id=OWNER, display_name="Owner", is_approved=True))
        offer = db.Offer(
            title="Conversion project",
            description="Test",
            channel_id=-10050001,
            is_open=True,
        )
        s.add(offer)
        s.flush()
        oid = offer.id
    fixture.bind(api, A, 61001, "conversion-a")
    fixture.bind(api, B, 61002, "conversion-b")
    with db.session() as s, s.begin():
        wa = s.scalar(select(db.Worker).where(db.Worker.tg_id == A))
        wb = s.scalar(select(db.Worker).where(db.Worker.tg_id == B))
        aid, bid = wa.id, wb.id
        for wid, code in ((aid, "ConvertA"), (bid, "ConvertB")):
            s.add(
                db.WorkerOfferLink(
                    worker_id=wid,
                    offer_id=oid,
                    invite_link="https://t.me/+" + code,
                    invite_code=code,
                    link_name="Test",
                )
            )
    repo.change(A, "button_url", "https://t.me/+ConvertA")
    repo.change(B, "button_url", "https://t.me/+ConvertB")
    repo.change(A, "use_button", True)
    repo.change(B, "use_button", True)

    async def send(actor, peer):
        cid = "conversion-a" if actor == A else "conversion-b"
        fixture.capture(cid, peer)
        await fixture.apply_all(bot, engine)
        row = repo.claim(ReplyJob)
        assert row
        await engine.process_job(bot, row)
        with db.session() as s:
            e = s.scalar(
                select(ReplyExposure)
                .join(ReplyDelivery)
                .where(ReplyDelivery.job_id == row["id"])
            )
            assert e, "Confirmed send must record its actual target"
            return dict(
                id=e.delivery_id,
                post=e.post_id,
                at=utc(e.sent_at) if e.sent_at else None,
                reason=e.reason,
                job=row["id"],
            )

    # A fact seen before the send, including the same Telegram second, is not
    # conversion. Different people, links and channels are not conversion.
    t = now().replace(microsecond=0)
    request(71001, "ConvertA", t)
    e = await send(A, 71001)
    assert e["at"] and not e["reason"]
    request(71001, "ConvertA", e["at"] - timedelta(seconds=1))
    request(71001, "ConvertB", e["at"] + timedelta(seconds=1))
    request(71001, "ConvertA", e["at"] + timedelta(seconds=1), -10050002)
    request(71999, "ConvertA", e["at"] + timedelta(seconds=1))
    m = stat(at=e["at"] + timedelta(seconds=2))["metrics"]
    assert m == dict(people=1, converted=0, waiting=1, expired=0, percent=0.0), m
    valid = request(71001, "ConvertA", e["at"] + timedelta(hours=1))
    request(71001, "ConvertA", e["at"] + timedelta(hours=2))
    m = stat(at=e["at"] + timedelta(hours=3))["metrics"]
    assert m["converted"] == 1 and m["people"] == 1 and m["percent"] == 100.0, m
    with db.session() as s, s.begin():
        archive_request_events_tx(s, [valid])
    assert stat()["metrics"]["converted"] == 1
    with db.session() as s, s.begin():
        s.execute(
            delete(db.LeadIngestEvent).where(
                db.LeadIngestEvent.user_tg_id == 71001,
                db.LeadIngestEvent.invite_code == "ConvertA",
                db.LeadIngestEvent.event_at > e["at"],
            )
        )
    assert stat()["metrics"]["converted"] == 1, "Archiving must preserve conversion"
    print(
        "PASS exact person/channel/link/order; repeats; live and archived evidence",
        flush=True,
    )

    e2 = await send(A, 71002)
    e3 = await send(A, 71003)
    request(71002, "ConvertA", e2["at"] + timedelta(hours=24))
    request(71003, "ConvertA", e3["at"] + timedelta(hours=24, seconds=1))
    m = stat(at=e3["at"] + timedelta(hours=25))["metrics"]
    assert (
        m["people"] == 3
        and m["converted"] == 2
        and m["expired"] == 1
        and m["waiting"] == 0
    ), m
    assert e2["post"] == e3["post"] == e["post"]
    print(
        "PASS exact 24-hour boundary; expired/ongoing split; one immutable post",
        flush=True,
    )

    # Different wording creates a new immutable post; editing delay does not.
    repo.change(A, "reply_text", "Совсем новый пост")
    e4 = await send(A, 71004)
    assert e4["post"] != e["post"]
    repo.change(A, "delay_seconds", 0)
    e5 = await send(A, 71005)
    assert e4["post"] == e5["post"]
    request(71004, "ConvertA", e4["at"] + timedelta(seconds=10))
    old = stat("post", e["post"], actor=A)
    new = stat("post", e4["post"], actor=A)
    assert old["metrics"]["people"] == 3 and new["metrics"]["people"] == 2
    assert old["post"]["reply_text"] != new["post"]["reply_text"]
    assert stat("worker", aid)["metrics"]["people"] == 5
    assert len(stat("posts", aid)["rows"]) == 2
    assert len(stat("posts", 0, actor=A)["rows"]) == 2
    reject(lambda: stat("all", actor=A))
    reject(lambda: stat("worker", aid, actor=B))
    reject(lambda: stat("post", e4["post"], actor=B))
    reject(lambda: stat("posts", aid, actor=B))
    print(
        "PASS per-worker and per-post history; immutable versions; private access",
        flush=True,
    )

    # One human can write to multiple work accounts: global people must remain
    # unique, even though per-worker slices can overlap.
    eb = await send(B, 71001)
    assert stat()["metrics"]["people"] == 5
    assert stat("worker", bid)["metrics"]["people"] == 1
    reject(lambda: stat("post", eb["post"], actor=A))
    before = stat("post", e["post"])["metrics"]
    with db.session() as s, s.begin():
        s.get(db.Offer, oid).is_open = False
    assert stat("post", e["post"])["metrics"] == before
    print("PASS global unique audience; stopped offers retain conversion", flush=True)

    # Closed offers cannot be sent. Restore the active source for delivery tests.
    with db.session() as s, s.begin():
        s.get(db.Offer, oid).is_open = True

    # Network-unknown and untracked public URLs must not inflate denominator.
    api.fail_next = "network"
    unknown = await send(A, 71006)
    assert unknown["at"] is None
    repo.change(A, "button_url", "https://t.me/public_channel")
    public = await send(A, 71007)
    assert public["reason"] and public["at"]
    assert stat("my", actor=A)["metrics"]["people"] == 5
    assert stat("my", actor=A)["untracked"] == 1
    repo.change(A, "button_url", "https://t.me/+ConvertA")
    print(
        "PASS unknown delivery and untrackable links excluded transparently", flush=True
    )

    # Restore historical sends once, without inventing missing send timestamps.
    with db.session() as s, s.begin():
        s.execute(delete(ReplyExposure).where(ReplyExposure.delivery_id == e4["id"]))
    assert analytics.backfill() >= 1
    assert analytics.backfill() == 0
    with db.session() as s:
        assert s.get(ReplyExposure, e4["id"]).post_id == e4["post"]
    print("PASS bounded/idempotent history recovery", flush=True)

    # Text and separate URL are one post and one recipient, while both
    # confirmed messages remain visible in that post's delivery statistics.
    repo.change(A, "use_button", False)
    fixture.capture("conversion-a", 71008)
    await fixture.apply_all(bot, engine)
    row = repo.claim(ReplyJob)
    await engine.process_job(bot, row)
    with db.session() as s:
        part = s.scalar(
            select(ReplyExposure)
            .join(ReplyDelivery)
            .where(ReplyDelivery.job_id == row["id"])
        )
        separate_post = part.post_id
        assert not part.contains_link
    await engine.process_job(bot, repo.claim(ReplyJob))
    separate = stat("post", separate_post, actor=A)
    assert (
        separate["metrics"]["people"] == 1
        and separate["counts"]["sent"] == 2
        and separate["untracked"] == 0
    ), separate
    repo.change(A, "use_button", True)
    print(
        "PASS separate text/URL: one post and one recipient, two deliveries", flush=True
    )

    from aiogram.types import User
    from autoresponder_models import ReplyPairing

    with db.session() as s:
        tokens = s.scalar(select(func.count()).select_from(ReplyPairing))
    with patch.object(
        bot,
        "get_me",
        return_value=User(
            id=bot.id,
            is_bot=True,
            first_name="Bot",
            username="stats_bot",
            can_connect_to_business=False,
        ),
    ):
        await fixture.feed(bot, A, "ar:connect")
    with db.session() as s:
        assert s.scalar(select(func.count()).select_from(ReplyPairing)) == tokens
    print(
        "PASS disabled Secretary Mode does not issue a useless pairing link", flush=True
    )

    # Actual dispatcher screens, callback sizes, and owner/traffer separation.
    async def screen(actor, data):
        await fixture.feed(bot, actor, data)
        tasks = [v for k, v in ADMIN_ENGINE.tasks.items() if k.startswith("stats:")]
        if tasks:
            await asyncio.wait_for(asyncio.gather(*tasks), 10)

    await screen(OWNER, "ars:all:0:0")
    await screen(OWNER, f"ars:worker:{aid}:0")
    await screen(OWNER, f"ars:posts:{aid}:0")
    await screen(A, f"ars:post:{e['post']}:0")
    await screen(A, "ars:my:0:0")
    texts = [getattr(m, "text", "") or "" for m in api.calls]
    assert any("Подали заявку" in t and "24 часов" in t for t in texts)
    assert any("Пост #" in t for t in texts)
    for method in api.calls:
        markup = getattr(method, "reply_markup", None)
        if markup and getattr(markup, "inline_keyboard", None):
            for row in markup.inline_keyboard:
                for button in row:
                    assert (
                        not button.callback_data
                        or len(button.callback_data.encode()) <= 64
                    )
    print("PASS real phone screens and callback access", flush=True)

    entered, release = threading.Event(), threading.Event()
    real_snapshot = ui.snapshot

    def slow(*args, **kwargs):
        entered.set()
        assert release.wait(5)
        return real_snapshot(*args, **kwargs)

    with patch.object(ui, "snapshot", slow):
        started = perf_counter()
        await fixture.feed(bot, OWNER, "ars:all:0:0")
        assert perf_counter() - started < 2, (
            "Statistics callback blocked polling on SQL"
        )
        await asyncio.wait_for(asyncio.to_thread(entered.wait, 2), 3)
        await fixture.feed(bot, OWNER, "ar:home")
        release.set()
        tasks = [v for k, v in ADMIN_ENGINE.tasks.items() if k.startswith("stats:")]
        await asyncio.wait_for(asyncio.gather(*tasks), 10)
    print(
        "PASS slow analytics does not block main callbacks or overwrite navigation",
        flush=True,
    )

    # Optional analytics failures must not cancel a legitimate reply.
    for hook in ("begin", "finish"):
        peer = 71100 if hook == "begin" else 71101
        with patch.object(
            analytics, hook, side_effect=RuntimeError("Injected analytics failure")
        ):
            fixture.capture("conversion-a", peer)
            await fixture.apply_all(bot, engine)
            row = repo.claim(ReplyJob)
            await engine.process_job(bot, row)
        with db.session() as s:
            assert s.get(ReplyJob, row["id"]).status == "sent"
    print("PASS conversion SQL failure preserves actual auto replies", flush=True)
    preserved = stat("post", e["post"])["metrics"]
    replacement = fixture.connection(61003, "conversion-a-replacement")
    api.connections[replacement.id] = replacement
    token = repo.new_pairing(A)
    ticket = repo.claim_pairing(token, replacement.user)
    repo.observe_connection(replacement, 100)
    repo.confirm(A, ticket, replacement.id)
    assert stat("post", e["post"])["metrics"] == preserved
    with db.session() as s, s.begin():
        s.execute(delete(db.WorkerOfferLink).where(db.WorkerOfferLink.offer_id == oid))
        s.delete(s.get(db.Offer, oid))
    assert stat("post", e["post"])["metrics"] == preserved
    with db.session() as s, s.begin():
        s.get(db.Worker, aid).is_blocked = True
    reject(lambda: stat("my", actor=A))
    assert stat("post", e["post"])["metrics"] == preserved
    print(
        "PASS account replacement, offer deletion and worker blocking retain the owner's post history",
        flush=True,
    )
    db.ensure_schema()
    with db.session() as s:
        assert s.scalar(select(func.count()).select_from(ReplyPost)) >= 3
    await ADMIN_ENGINE.close()
    await bot.session.close()
    print("AUTORESPONDER_CONVERSION_OK", flush=True)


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
