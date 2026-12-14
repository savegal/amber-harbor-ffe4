"""Audit regressions for request-message cancellation, queue progress and owner UI."""

# ruff: noqa: E402 -- initialize disposable SQL and fake bot credentials first.
from __future__ import annotations

import asyncio
import csv
from datetime import timedelta
import io
import os
from pathlib import Path
import sys
from time import perf_counter
from unittest.mock import patch
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import check_autoresponder_request_messages as fixture
from aiogram import Bot
from aiogram.methods import (
    AnswerCallbackQuery,
    EditMessageText,
    SendDocument,
    SendMessage,
)
from aiogram.types import Message
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError

import autoresponder_requests as requests
from autoresponder_models import ReplyDelivery, ReplyExposure, ReplyJob, ReplyOutgoing
from autoresponder_service import AUTOMATION, now, utc
from autoresponder_admin_store import STORE as ADMIN_STORE
from autoresponder_models import ReplyRequestMessage

db, repo, STORE = fixture.db, fixture.repo, requests.REQUEST_STORE
OWNER, A, B, AA, AB, CHANNEL = (
    fixture.OWNER,
    fixture.A,
    fixture.B,
    fixture.AA,
    fixture.AB,
    fixture.CHANNEL,
)


async def checks():
    class API(fixture.API):
        async def make_request(self, bot, method, timeout=None):
            if isinstance(method, SendDocument):
                self.calls.append(method)
                return Message.model_validate(
                    dict(
                        message_id=len(self.calls),
                        date=int(now().timestamp()),
                        chat=dict(id=method.chat_id, type="private"),
                    ),
                    context={"bot": bot},
                )
            return await super().make_request(bot, method, timeout)

    api = API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    AUTOMATION.pacer.wait = fixture.fixture.no_wait
    clock = [now().replace(microsecond=0)]
    failures = []
    with db.session() as s, s.begin():
        s.add(db.Worker(tg_id=OWNER, display_name="Owner", is_approved=True))
        offer = db.Offer(
            title="Audit", description="Test", channel_id=CHANNEL, is_open=True
        )
        s.add(offer)
        s.flush()
        oid = offer.id
    fixture.fixture.bind(api, A, AA, "request-a")
    fixture.fixture.bind(api, B, AB, "request-b")
    with db.session() as s, s.begin():
        for actor, code in ((A, "RequestA"), (B, "RequestB")):
            worker = s.scalar(select(db.Worker).where(db.Worker.tg_id == actor))
            s.add(
                db.WorkerOfferLink(
                    worker_id=worker.id,
                    offer_id=oid,
                    invite_link="https://t.me/+" + code,
                    invite_code=code,
                    link_name="Audit",
                )
            )
    for actor, code in ((A, "RequestA"), (B, "RequestB")):
        repo.change(actor, "button_url", "https://t.me/+" + code)
    content = [dict(kind="message", kwargs={"text": "Audit post"})]
    STORE.save(OWNER, content, STORE.snapshot(OWNER)["revision"])

    def toggle(enabled):
        STORE.set_enabled(OWNER, enabled, STORE.snapshot(OWNER)["revision"])

    async def reply(peer, actor=A):
        fixture.fixture.capture("request-a" if actor == A else "request-b", peer)
        await fixture.fixture.apply_all(bot, AUTOMATION)
        job = repo.claim(ReplyJob)
        await AUTOMATION.process_job(bot, job)
        with db.session() as s:
            exposure = s.scalar(
                select(ReplyExposure)
                .join(ReplyDelivery)
                .where(ReplyDelivery.job_id == job["id"])
            )
            assert exposure and exposure.sent_at and not exposure.reason
            clock[0] = max(clock[0], utc(exposure.sent_at) + timedelta(seconds=1))

    def request(peer, actor=A):
        code = "RequestA" if actor == A else "RequestB"
        with db.session() as s, s.begin():
            s.add(
                db.LeadIngestEvent(
                    ingest_key=uuid4().hex,
                    user_tg_id=peer,
                    source_channel_id=CHANNEL,
                    invite_code=code,
                    invite_link="https://t.me/+" + code,
                    event_at=clock[0],
                    status="pending",
                )
            )

    def row(peer):
        with db.session() as s:
            result = s.scalar(
                select(ReplyOutgoing).where(
                    ReplyOutgoing.source == "request", ReplyOutgoing.peer_id == peer
                )
            )
            return requests.data(result)

    def record(name, passed, detail=""):
        print(
            ("PASS " if passed else "FAIL ") + name + (": " + detail if detail else ""),
            flush=True,
        )
        if not passed:
            failures.append(name)

    with patch.object(requests, "now", side_effect=lambda: clock[0]):
        toggle(True)
        await reply(72100)
        request(72100)
        assert STORE.enqueue() == 1
        key = row(72100)["id"]
        assert STORE.begin(key)
        toggle(False)
        STORE.finish(key, "pending", "Flood control", retry_after=1)
        record(
            "late 429 after disable stays cancelled",
            row(72100)["status"] == "cancelled",
            row(72100)["status"],
        )
        # Do not let the known defective state contaminate later cases.
        with db.session() as s, s.begin():
            s.get(ReplyOutgoing, key).status = "cancelled"
        toggle(True)

        await reply(72105)
        request(72105)
        assert STORE.enqueue() == 1
        key = row(72105)["id"]
        assert STORE.begin(key)
        toggle(False)
        toggle(True)
        STORE.finish(key, "pending", "Flood control", retry_after=1)
        record(
            "late 429 cannot enter a newer activation",
            row(72105)["status"] == "cancelled",
        )

        # Heal orphaned pending rows left by a previous runtime version.
        await reply(72106)
        request(72106)
        assert STORE.enqueue() == 1
        key = row(72106)["id"]
        with db.session() as s, s.begin():
            s.get(ReplyRequestMessage, key).generation -= 1
        STORE.enqueue()
        record(
            "old-generation pending rows are normalized",
            row(72106)["status"] == "cancelled",
        )

        await reply(72101)
        request(72101)
        assert STORE.enqueue() == 1
        with db.session() as s, s.begin():
            s.scalar(
                select(db.Worker).where(db.Worker.tg_id == OWNER)
            ).is_blocked = True
        assert STORE.enqueue() == 0
        record(
            "revoked owner cancels pending queue",
            row(72101)["status"] == "cancelled",
            row(72101)["status"],
        )
        with db.session() as s, s.begin():
            s.scalar(
                select(db.Worker).where(db.Worker.tg_id == OWNER)
            ).is_blocked = False
            s.get(ReplyOutgoing, row(72101)["id"]).status = "cancelled"
        toggle(True)

        await reply(72102)
        request(72102)
        assert STORE.enqueue() == 1
        key = row(72102)["id"]
        STORE._scan_at = 0
        with patch.object(
            STORE, "enqueue", side_effect=RuntimeError("Injected scan failure")
        ):
            try:
                result = STORE.next_id()
            except RuntimeError:
                result = None
        record("failed scan does not starve existing queue", result == key)
        toggle(False)
        toggle(True)

        # A work account can later become a registered main identity. Its
        # ineligible requests must not occupy the entire first SQL batch.
        await reply(72103)
        for _ in range(100):
            request(72103)
        await reply(72104, B)
        request(72104, B)
        with db.session() as s, s.begin():
            s.add(
                db.Worker(tg_id=AA, display_name="New main identity", is_approved=True)
            )
        count = STORE.enqueue()
        record(
            "invalid identities cannot starve next account",
            count == 1 and row(72104) is not None,
            str(count),
        )
        with db.session() as s, s.begin():
            s.delete(s.scalar(select(db.Worker).where(db.Worker.tg_id == AA)))
        toggle(False)
        toggle(True)

        # A slow preview must have acknowledged the callback before its RPC.
        before = len(api.calls)
        observed = []
        original_rpc = api.make_request

        async def preview(bot, method, timeout=None):
            if (
                isinstance(method, SendMessage)
                and method.text == "Audit post"
                and method.chat_id == OWNER
            ):
                observed.append(
                    any(isinstance(c, AnswerCallbackQuery) for c in api.calls[before:])
                )
            return await original_rpc(bot, method, timeout)

        with patch.object(api, "make_request", side_effect=preview):
            await fixture.fixture.feed(bot, OWNER, "arq:preview")
        record(
            "callback acknowledged before preview", observed == [True], str(observed)
        )

        # Owner pages recover from optional SQL failures without losing a draft
        # or surfacing an uncaught dispatcher exception.
        with patch.object(
            STORE,
            "snapshot",
            side_effect=SQLAlchemyError("Injected owner-page failure"),
        ):
            await fixture.fixture.feed(bot, OWNER, "arq:home")
        record(
            "settings SQL failure has a retry screen",
            any(
                isinstance(c, SendMessage)
                and "Настройки временно недоступны" in (c.text or "")
                for c in api.calls
            ),
        )
        for content in (
            [dict(kind="message", kwargs=None)],
            [dict(kind="message", kwargs={"text": 123})],
            [dict(kind="message", kwargs={"text": "   "})],
            [dict(kind="photo", kwargs={"photo": "file", "caption": ["bad"]})],
        ):
            try:
                requests.validate_post(content)
            except fixture.ReplyError:
                continue
            raise AssertionError("Malformed post was not rejected")
        record("malformed posts produce readable validation errors", True)

        # Unrelated traffic shares the MAIN durable inbox. Matching must skip
        # it without consuming or altering those events.
        with db.session() as s, s.begin():
            s.bulk_insert_mappings(
                db.LeadIngestEvent,
                [
                    dict(
                        ingest_key=uuid4().hex,
                        user_tg_id=800000 + i,
                        source_channel_id=CHANNEL,
                        invite_code="Unrelated",
                        invite_link="https://t.me/+Unrelated",
                        event_at=clock[0],
                        status="pending",
                    )
                    for i in range(10000)
                ],
            )
        started = perf_counter()
        count = STORE.enqueue()
        record(
            "matching skips 10000 unrelated requests",
            count == 0,
            f"{perf_counter() - started:.3f}s",
        )

        # A SQL batch size is not an overall recipient cap.
        for peer in range(73000, 73101):
            await reply(peer)
            request(peer)
        first, second, third = STORE.enqueue(), STORE.enqueue(), STORE.enqueue()
        record(
            "queue progresses beyond 100 recipients",
            (first, second, third) == (100, 1, 0),
            str((first, second, third)),
        )

        # UI and CSV must retain the request-only filter, including pagination.
        await fixture.fixture.feed(bot, OWNER, "arh:list:request:0:0:all")
        page = [
            c
            for c in api.calls
            if isinstance(c, (SendMessage, EditMessageText)) and c.reply_markup
        ][-1]
        callbacks = [
            b.callback_data for r in page.reply_markup.inline_keyboard for b in r
        ]
        record(
            "request history keeps its filter and return path",
            "История постов по условию" in page.text
            and "arq:home" in callbacks
            and "arh:list:request:0:1:all" in callbacks,
        )
        rows, _, total = ADMIN_STORE.history(OWNER, source="request", export=True)
        record(
            "history contains only request messages",
            total == len(rows)
            and total > 100
            and all(r["source"] == "request" for r in rows),
        )
        await fixture.fixture.feed(bot, OWNER, "arh:csv:request:0:all")
        document = [c for c in api.calls if isinstance(c, SendDocument)][-1]
        export = list(
            csv.DictReader(
                io.StringIO(document.document.data.decode("utf-8-sig")), delimiter=";"
            )
        )
        record(
            "CSV preserves the selected source filter",
            len(export) == total and all(r["Источник"] == "request" for r in export),
        )
        await fixture.fixture.feed(bot, OWNER, "arh:entry:" + row(73000)["id"])
        entry = [
            c
            for c in api.calls
            if isinstance(c, (SendMessage, EditMessageText)) and c.reply_markup
        ][-1]
        record(
            "request card explains the trigger and returns to filtered history",
            "Канал заявки" in entry.text
            and str(CHANNEL) in entry.text
            and "Рассылка:" not in entry.text
            and any(
                b.callback_data == "arh:list:request:0:0:all"
                for r in entry.reply_markup.inline_keyboard
                for b in r
            ),
        )
    await bot.session.close()
    assert not failures, failures
    print("AUTORESPONDER_REQUEST_AUDIT_OK", flush=True)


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
        fixture.fixture.fixture.scratch.cleanup()
