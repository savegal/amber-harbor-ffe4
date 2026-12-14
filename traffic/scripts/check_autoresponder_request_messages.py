"""Proven join-request messages: isolated SQL, controlled time and fake Telegram."""

# ruff: noqa: E402 -- the fixture replaces live configuration before app imports.
from __future__ import annotations

import asyncio
from datetime import timedelta
import os
from pathlib import Path
import sys
import threading
from unittest.mock import patch
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import check_autoresponder_regressions as fixture
from aiogram import Bot
from aiogram.exceptions import TelegramNetworkError, TelegramRetryAfter
from aiogram.methods import AnswerCallbackQuery, SendMessage, SendPhoto, SendVideo
from aiogram.types import Message, Update
from sqlalchemy import func, select, text

import autoresponder_requests as requests
from autoresponder_admin import AdminEngine
from autoresponder_content import make_piece
from autoresponder_models import (
    ReplyConnection,
    ReplyContact,
    ReplyDelivery,
    ReplyExposure,
    ReplyJob,
    ReplyOutgoing,
    ReplyProfile,
    ReplyRequestMessage,
)
from autoresponder_request_ui import RequestMessageInput
from autoresponder_service import AUTOMATION, ReplyError, now, utc
from scripts.check_autoresponder_ui_cosmetics import check_panel

db, repo = fixture.db, fixture.repo
OWNER, A, B, AA, AB = 999, 51001, 51002, 61001, 61002
CHANNEL = -10050001
STORE = requests.REQUEST_STORE


class API(fixture.fixture.API):
    async def make_request(self, bot, method, timeout=None):
        if isinstance(method, (SendPhoto, SendVideo)):
            self.calls.append(method)
            if method.business_connection_id and self.fail_next:
                kind, self.fail_next = self.fail_next, None
                if kind == "rate":
                    raise TelegramRetryAfter(
                        method=method, message="Flood", retry_after=1
                    )
                raise TelegramNetworkError(method=method, message="No acknowledgement")
            return Message.model_validate(
                dict(
                    message_id=len(self.calls),
                    date=int(now().timestamp()),
                    chat=dict(id=method.chat_id, type="private"),
                    caption=method.caption,
                ),
                context={"bot": bot},
            )
        return await super().make_request(bot, method, timeout)


def reject(fn):
    try:
        fn()
    except (ReplyError, ValueError):
        return
    raise AssertionError("Invalid or unauthorized operation succeeded")


async def checks():
    api = API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    AUTOMATION.pacer.wait = fixture.no_wait
    engine = AdminEngine(STORE)
    clock = [now()]
    with db.session() as s, s.begin():
        s.add(db.Worker(tg_id=OWNER, display_name="Owner", is_approved=True))
        offer = db.Offer(
            title="Request project",
            description="Test",
            channel_id=CHANNEL,
            is_open=True,
        )
        s.add(offer)
        s.flush()
        oid = offer.id
    fixture.bind(api, A, AA, "request-a")
    fixture.bind(api, B, AB, "request-b")
    with db.session() as s, s.begin():
        for actor in (A, B):
            worker = s.scalar(select(db.Worker).where(db.Worker.tg_id == actor))
            code = "RequestA" if actor == A else "RequestB"
            s.add(
                db.WorkerOfferLink(
                    worker_id=worker.id,
                    offer_id=oid,
                    invite_link="https://t.me/+" + code,
                    invite_code=code,
                    link_name="Test",
                )
            )
        # Even an active delegated administrator cannot manage this feature.
        s.add(
            db.TeamLeadRole(
                worker_id=worker.id,
                is_active=True,
                appointed_by_tg_id=OWNER,
                updated_by_tg_id=OWNER,
            )
        )
    for actor in (A, B):
        repo.change(
            actor,
            "button_url",
            "https://t.me/+" + ("RequestA" if actor == A else "RequestB"),
        )

    def request(peer, at=None, *, code="RequestA", channel=CHANNEL):
        with db.session() as s, s.begin():
            row = db.LeadIngestEvent(
                ingest_key=uuid4().hex,
                source_channel_id=channel,
                user_tg_id=peer,
                invite_code=code,
                invite_link="https://t.me/+" + code,
                event_at=at or clock[0],
                status="pending",
            )
            s.add(row)
            s.flush()
            return row.id

    async def reply(peer, actor=A, *, execute=True):
        fixture.capture("request-a" if actor == A else "request-b", peer)
        await fixture.apply_all(bot, AUTOMATION)
        job = repo.claim(ReplyJob)
        assert job
        if execute:
            await AUTOMATION.process_job(bot, job)
            with db.session() as s:
                e = s.scalar(
                    select(ReplyExposure)
                    .join(ReplyDelivery)
                    .where(ReplyDelivery.job_id == job["id"])
                )
                assert e
                if e.sent_at:
                    clock[0] = max(clock[0], utc(e.sent_at) + timedelta(seconds=2))
                return e.delivery_id
        return job

    def keys(peer=None):
        with db.session() as s:
            q = select(ReplyOutgoing.id).where(ReplyOutgoing.source == "request")
            if peer:
                q = q.where(ReplyOutgoing.peer_id == peer)
            return list(s.scalars(q))

    def outgoing(key):
        with db.session() as s:
            return requests.data(s.get(ReplyOutgoing, key))

    def save(content):
        STORE.save(OWNER, content, STORE.snapshot(OWNER)["revision"])

    def toggle(enabled):
        STORE.set_enabled(OWNER, enabled, STORE.snapshot(OWNER)["revision"])

    def post(kind="message", caption=None):
        kwargs = (
            {"text": "Спасибо за заявку <&>"}
            if kind == "message"
            else {kind: "test-file-id"}
        )
        if caption is not None:
            kwargs.update(
                caption=caption,
                caption_entities=[dict(type="bold", offset=0, length=3)],
            )
        return [dict(kind=kind, kwargs=kwargs, group=None)]

    with patch.object(requests, "now", side_effect=lambda: clock[0]):
        assert not STORE.snapshot(OWNER)["enabled"]
        reject(lambda: STORE.snapshot(A))
        reject(lambda: STORE.snapshot(B))
        reject(lambda: STORE.save(B, post(), 0))
        reject(lambda: STORE.set_enabled(B, True, 0))
        reject(lambda: STORE.set_enabled(OWNER, True, 0))
        for invalid in (
            [],
            [None],
            post("document"),
            [dict(kind="message", kwargs={})],
            [dict(kind="photo", kwargs={"photo": "x"}, group="album")],
        ):
            reject(lambda: requests.validate_post(invalid))
        save(post())
        # Already recorded requests cannot become an activation backlog.
        await reply(71000)
        request(71000)
        assert STORE.enqueue() == 0
        clock[0] = now().replace(microsecond=0)
        toggle(True)
        assert STORE.enqueue() == 0
        print(
            "PASS default off, owner-only, active teamlead denied, no historical burst",
            flush=True,
        )

        # Reject all mismatches and preserve same-second ordering evidence.
        request(
            71001, now().replace(microsecond=0)
        )  # pre-send in the same Telegram second
        e = await reply(71001)
        with db.session() as s:
            sent = utc(s.get(ReplyExposure, e).sent_at)
        request(71001, sent - timedelta(seconds=1))
        request(71001, code="RequestB")
        request(71001, channel=CHANNEL - 1)
        request(71999)
        assert STORE.enqueue() == 0
        event_id = request(71001, sent)
        assert STORE.enqueue() == 1
        key = keys(71001)[0]
        assert STORE.enqueue() == 0
        with db.session() as s:
            assert s.get(ReplyRequestMessage, key).request_event_id == event_id
        await engine.process(bot, key)
        assert outgoing(key)["status"] == "sent"
        rpc = [
            c
            for c in api.calls
            if isinstance(c, SendMessage) and c.business_connection_id
        ][-1]
        assert rpc.chat_id == 71001 and rpc.business_connection_id == "request-a"
        assert rpc.text == post()[0]["kwargs"]["text"] and rpc.parse_mode is None
        request(71001)
        assert STORE.enqueue() == 0 and len(keys(71001)) == 1
        print(
            "PASS exact person/channel/link/order, same-second evidence, same account, deduplication",
            flush=True,
        )

        # All requested post formats retain caption entities and route by business connection.
        for peer, (kind, caption) in enumerate(
            (
                ("message", None),
                ("photo", "Три слова"),
                ("video", "Три слова"),
                ("photo", None),
                ("video", None),
            ),
            start=71100,
        ):
            save(post(kind, caption))
            await reply(peer)
            request(peer)
            assert STORE.enqueue() == 1
            key = keys(peer)[0]
            await engine.process(bot, key)
            assert outgoing(key)["status"] == "sent"
            rpc = [c for c in api.calls if getattr(c, "business_connection_id", None)][
                -1
            ]
            assert rpc.chat_id == peer and rpc.business_connection_id == "request-a"
            if kind != "message":
                assert isinstance(rpc, SendPhoto if kind == "photo" else SendVideo)
                assert rpc.caption == caption
                assert not caption or rpc.caption_entities[0].type == "bold"
        print(
            "PASS text, photo/video with caption and media only; formatting preserved",
            flush=True,
        )

        # A request during the original send's RPC is picked after confirmation.
        job = await reply(71200, execute=False)
        captured = []
        original_rpc = api.make_request

        async def during_send(bot, method, timeout=None):
            if (
                isinstance(method, SendMessage)
                and method.business_connection_id
                and method.chat_id == 71200
            ):
                captured.append(request(71200))
                assert STORE.enqueue() == 0
            return await original_rpc(bot, method, timeout)

        with patch.object(api, "make_request", side_effect=during_send):
            await AUTOMATION.process_job(bot, job)
        assert captured and STORE.enqueue() == 1
        await engine.process(bot, keys(71200)[0])
        assert outgoing(keys(71200)[0])["status"] == "sent"
        # Unknown original sends have no proof and never produce follow-ups.
        api.fail_next = "network"
        await reply(71201)
        request(71201)
        assert STORE.enqueue() == 0 and not keys(71201)
        print(
            "PASS request/send race recovered, unconfirmed original send excluded",
            flush=True,
        )

        # One actual request must not trigger messages from two accounts.
        await reply(71202, A)
        await reply(71202, B)
        with db.session() as s, s.begin():
            latest = s.scalar(
                select(ReplyExposure).where(
                    ReplyExposure.peer_id == 71202, ReplyExposure.account_id == AB
                )
            )
            latest.sent_at = clock[0] - timedelta(seconds=1)
        request(71202, code="RequestB")
        assert STORE.enqueue() == 1 and len(keys(71202)) == 1
        key = keys(71202)[0]
        assert outgoing(key)["connection_id"] == "request-b"
        await engine.process(bot, key)

        # Queue guards recheck current policy immediately before the RPC.
        for peer, guard in (
            (71300, "window"),
            (71301, "blacklist"),
            (71302, "binding"),
            (71303, "rights"),
        ):
            await reply(peer)
            request(peer)
            assert STORE.enqueue() == 1
            key = keys(peer)[0]
            with db.session() as s, s.begin():
                if guard == "window":
                    s.get(ReplyContact, (AA, peer)).incoming_at = clock[0] - timedelta(
                        hours=24
                    )
                elif guard == "blacklist":
                    s.add(
                        db.GreetingBlacklistId(
                            user_tg_id=peer, added_by=OWNER, source="manual"
                        )
                    )
                elif guard == "binding":
                    s.get(
                        ReplyProfile, outgoing(key)["worker_id"]
                    ).binding_revision += 1
                else:
                    s.get(ReplyConnection, "request-a").can_reply = False
            calls = len(api.calls)
            await engine.process(bot, key)
            assert len(api.calls) == calls and outgoing(key)["status"] == "skipped", (
                guard
            )
            if guard == "rights":
                with db.session() as s, s.begin():
                    s.get(ReplyConnection, "request-a").can_reply = True
        # Scanning also excludes recipients at exactly 24h; 23:59:59 is allowed.
        await reply(71304)
        request(71304)
        with db.session() as s, s.begin():
            s.get(ReplyContact, (AA, 71304)).incoming_at = clock[0] - timedelta(
                hours=24
            )
        assert STORE.enqueue() == 0
        with db.session() as s, s.begin():
            s.get(ReplyContact, (AA, 71304)).incoming_at += timedelta(seconds=1)
        assert STORE.enqueue() == 1
        await engine.process(bot, keys(71304)[0])
        print(
            "PASS latest account selection; 24h, blacklist, binding and permission guards",
            flush=True,
        )

        await reply(71400)
        request(71400)
        assert STORE.enqueue() == 1
        cancelled = keys(71400)[0]
        generation = STORE.snapshot(OWNER)["generation"]
        toggle(True)
        assert STORE.snapshot(OWNER)["generation"] == generation
        assert outgoing(cancelled)["status"] == "pending"
        stale = STORE.snapshot(OWNER)["revision"]
        toggle(False)
        assert (
            outgoing(cancelled)["status"] == "cancelled"
            and STORE.begin(cancelled) is None
        )
        toggle(True)
        reject(lambda: STORE.save(OWNER, post(), stale))
        request(71400)
        assert STORE.enqueue() == 0
        assert len(keys(71400)) == 1
        print(
            "PASS disabling cancels queue, re-enabling cannot revive it, stale edits rejected",
            flush=True,
        )

        await reply(71401)
        request(71401)
        assert STORE.enqueue() == 1
        key = keys(71401)[0]
        api.fail_next = "rate"
        await engine.process(bot, key)
        assert outgoing(key)["status"] == "pending"
        clock[0] += timedelta(seconds=5)
        await engine.process(bot, key)
        assert outgoing(key)["status"] == "sent" and outgoing(key)["attempts"] == 2
        await reply(71402)
        request(71402)
        assert STORE.enqueue() == 1
        key = keys(71402)[0]
        api.fail_next = "network"
        await engine.process(bot, key)
        assert outgoing(key)["status"] == "unknown"
        repo.recover()
        assert STORE.begin(key) is None and STORE.enqueue() == 0
        request(71402)
        assert STORE.enqueue() == 0
        await reply(71403)
        request(71403)
        assert STORE.enqueue() == 1
        key = keys(71403)[0]
        assert STORE.begin(key)
        repo.recover()
        assert outgoing(key)["status"] == "unknown" and STORE.begin(key) is None
        print(
            "PASS safe 429 retry; network ambiguity and restart never duplicate a send",
            flush=True,
        )

        # Real dispatcher controls: owner sees it, worker and teamlead cannot open it.
        errors = []

        async def failed(event):
            errors.append(event.exception)
            return True

        fixture.fixture.app.dp.errors.register(failed)
        for actor in (A, B):
            await fixture.feed(bot, actor, "arq:home")
            answer = [m for m in api.calls if isinstance(m, AnswerCallbackQuery)][-1]
            assert answer.show_alert and "только владельцу" in answer.text
        await fixture.feed(bot, OWNER, "arq:home")
        panel = [m for m in api.calls if isinstance(m, SendMessage) and m.reply_markup][
            -1
        ]
        check_panel(panel.text, panel.reply_markup)
        await fixture.feed(bot, OWNER, "arq:edit")
        ctx = fixture.fixture.app.dp.fsm.get_context(
            bot=bot, chat_id=OWNER, user_id=OWNER
        )
        assert await ctx.get_state() == RequestMessageInput.post.state
        piece_message = Message.model_validate(
            dict(
                message_id=900,
                date=int(now().timestamp()),
                chat=dict(id=OWNER, type="private"),
                from_user=dict(id=OWNER, is_bot=False, first_name="Owner"),
                photo=[
                    dict(file_id="ui-photo", file_unique_id="u1", width=20, height=20)
                ],
                caption="Фото <&>",
            ),
            context={"bot": bot},
        )
        await fixture.fixture.app.dp.feed_update(
            bot, Update(update_id=99991, message=piece_message)
        )
        draft = await ctx.get_data()
        assert await ctx.get_state() == RequestMessageInput.confirm.state
        assert draft["arq_post"] == [make_piece(piece_message)]
        await fixture.feed(bot, OWNER, "arq:save:" + draft["arq_token"])
        assert STORE.snapshot(OWNER)["content"][0]["kwargs"]["photo"] == "ui-photo"
        assert await ctx.get_state() is None and not errors, errors
        # No optional follow-up creates paid leads or changes request inbox status.
        with db.session() as s:
            assert not s.scalar(select(func.count()).select_from(db.Lead))
            assert set(s.scalars(select(db.LeadIngestEvent.status))) == {"pending"}
            if db.engine.dialect.name == "sqlite":
                assert not s.execute(text("PRAGMA foreign_key_check")).all()
        assert "ar_request_messages" in fixture.fixture.app._WIPE_DATA_TABLES
        assert fixture.fixture.app._WIPE_DATA_TABLES.index(
            "ar_request_messages"
        ) < fixture.fixture.app._WIPE_DATA_TABLES.index("ar_outgoing")
        print(
            "PASS real owner UI/media/save; delegated access blocked; core accounting untouched",
            flush=True,
        )

        # A stuck optional request RPC and repeated matching failures must leave
        # ordinary navigation and durable MAIN join-request ingestion available.
        await reply(71500)
        request(71500)
        assert STORE.enqueue() == 1
        key = keys(71500)[0]
        entered, release = asyncio.Event(), asyncio.Event()
        original_rpc = api.make_request

        async def stalled(bot, method, timeout=None):
            if (
                isinstance(method, SendPhoto)
                and method.business_connection_id
                and method.chat_id == 71500
            ):
                entered.set()
                await release.wait()
            return await original_rpc(bot, method, timeout)

        async def main_navigation():
            with patch.object(fixture.fixture.app, "bot", bot):
                for route in ("menu", "profile"):
                    await asyncio.wait_for(fixture.feed(bot, A, route), 3)

        with patch.object(api, "make_request", side_effect=stalled):
            task = asyncio.create_task(engine.process(bot, key))
            try:
                await asyncio.wait_for(entered.wait(), 3)
                await main_navigation()
                join = Update.model_validate(
                    dict(
                        update_id=99995,
                        chat_join_request=dict(
                            chat=dict(
                                id=CHANNEL, type="channel", title="Request project"
                            ),
                            from_user=dict(
                                id=71501, is_bot=False, first_name="Applicant"
                            ),
                            user_chat_id=71501,
                            date=int(now().timestamp()),
                        ),
                    ),
                    context={"bot": bot},
                )
                await asyncio.wait_for(fixture.fixture.app.dp.feed_update(bot, join), 3)
                with db.session() as s:
                    assert (
                        s.scalar(
                            select(func.count())
                            .select_from(db.LeadIngestEvent)
                            .where(db.LeadIngestEvent.user_tg_id == 71501)
                        )
                        == 1
                    )
                    assert not s.scalar(select(func.count()).select_from(db.Lead))
            finally:
                release.set()
                await asyncio.gather(task)
        scanned = threading.Event()

        def broken_scan():
            scanned.set()
            raise RuntimeError("Injected optional join-request scan failure")

        with patch.object(STORE, "enqueue", side_effect=broken_scan):
            STORE._scan_at = 0
            task = asyncio.create_task(engine.run(bot))
            try:
                assert await asyncio.to_thread(scanned.wait, 3)
                await main_navigation()
                assert not task.done() and not errors, errors
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        print(
            "PASS stuck request RPC and failed scanner preserve main navigation and request ingestion",
            flush=True,
        )
    await engine.close()
    await bot.session.close()
    print("AUTORESPONDER_REQUEST_MESSAGES_OK", flush=True)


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
