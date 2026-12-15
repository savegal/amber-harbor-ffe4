"""Durable request/photo conditions through real Business inbox and owner UI."""

# ruff: noqa: E402 -- replace production configuration before importing app.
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
from scripts import check_autoresponder_request_messages as fixture
from aiogram import Bot
from aiogram.methods import AnswerCallbackQuery, SendMessage, EditMessageText
from aiogram.types import Message
from sqlalchemy import func, inspect, select, text

import autoresponder_admin_store as admin_store
import autoresponder_requests as requests
import autoresponder_policy as policy
import autoresponder_service as service
from autoresponder_admin import AdminEngine
from autoresponder_models import (
    ReplyIncomingImage,
    ReplyImageMessage,
    ReplyAccount,
    ReplyCampaign,
    ReplyCampaignAutomation,
    ReplyDelivery,
    ReplyJob,
    ReplyOutgoing,
    ReplyProfile,
)
from scripts.check_autoresponder_ui_cosmetics import check_panel
from request_history import archive_request_events_tx

db, repo = fixture.db, fixture.repo
OWNER, A, B, AA, AB, CHANNEL = (
    fixture.OWNER,
    fixture.A,
    fixture.B,
    fixture.AA,
    fixture.AB,
    fixture.CHANNEL,
)
STORE = requests.REQUEST_STORE


async def checks():
    api = fixture.API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    service.AUTOMATION.pacer.wait = fixture.fixture.no_wait
    engine = AdminEngine(STORE)
    clock = [service.now().replace(microsecond=0)]
    serial = [50000]

    with db.session() as s, s.begin():
        s.add(db.Worker(tg_id=OWNER, display_name="Owner", is_approved=True))
        # Rejected /start visitors are valid helper accounts in every mode.
        # Both the SQL matcher and the final sender must use the pairing policy.
        s.add_all(db.Worker(
            tg_id=account, is_approved=False, is_blocked=True, rejected_at=clock[0],
        ) for account in (AA, AB))
        offer = db.Offer(
            title="Conditions", description="Test", channel_id=CHANNEL, is_open=True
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
                    link_name="Test",
                )
            )
        s.add(
            db.TeamLeadRole(
                worker_id=worker.id,
                is_active=True,
                appointed_by_tg_id=OWNER,
                updated_by_tg_id=OWNER,
            )
        )
    for actor, code in ((A, "RequestA"), (B, "RequestB")):
        repo.change(actor, "button_url", "https://t.me/+" + code)

    async def jobs():
        for _ in range(30):
            job = repo.claim(ReplyJob)
            if job is None:
                return
            await service.AUTOMATION.process_job(bot, job)
        raise AssertionError("Ordinary auto-reply jobs did not drain")

    async def incoming(
        peer,
        kind="text",
        actor=A,
        *,
        edited=False,
        outgoing=False,
        business_bot=False,
        capture_only=False,
        date=None,
    ):
        serial[0] += 1
        clock[0] += timedelta(seconds=1)
        account, connection = (AA, "request-a") if actor == A else (AB, "request-b")
        payload = dict(
            message_id=serial[0],
            date=(date or clock[0]).timestamp(),
            chat=dict(id=peer, type="private"),
            from_user=dict(
                id=account if outgoing else peer, is_bot=False, first_name="Lead"
            ),
            business_connection_id=connection,
        )
        if kind == "photo":
            payload["photo"] = [
                dict(
                    file_id="photo", file_unique_id="unique-photo", width=10, height=10
                )
            ]
        elif kind in {"image_file", "file"}:
            payload["document"] = dict(
                file_id="doc",
                file_unique_id="unique-doc",
                mime_type="image/png" if kind == "image_file" else "application/pdf",
                file_name="test.bin",
            )
        elif kind == "video":
            payload["video"] = dict(
                file_id="video",
                file_unique_id="unique-video",
                duration=1,
                width=10,
                height=10,
            )
        elif kind == "sticker":
            payload["sticker"] = dict(
                file_id="sticker",
                file_unique_id="unique-sticker",
                type="regular",
                width=10,
                height=10,
                is_animated=False,
                is_video=False,
            )
        else:
            payload["text"] = "Hello"
        if business_bot:
            payload["sender_business_bot"] = dict(
                id=bot.id, is_bot=True, first_name="Bot"
            )
        message = Message.model_validate(payload)
        captured = repo.capture(message, serial[0], edited=edited)
        if not capture_only:
            await fixture.fixture.apply_all(bot, service.AUTOMATION)
        return message, captured

    async def reply(peer, actor=A, *, age=10):
        await incoming(peer, actor=actor)
        await jobs()
        clock[0] += timedelta(seconds=age)

    def broadcast(peer, *, account=AA, automatic=True, status="pending", proof=True):
        campaign_id = "guard_auto" if automatic else "guard_manual"
        content = json.dumps([dict(kind="message", kwargs={"text": "Admin follow-up"})])
        with db.session() as s, s.begin():
            campaign = s.get(ReplyCampaign, campaign_id)
            if not campaign:
                s.add(ReplyCampaign(id=campaign_id, owner_id=OWNER, created_at=clock[0],
                    status="automatic" if automatic else "running", content=content))
                s.flush()
                if automatic:
                    rule = ReplyCampaignAutomation(campaign_id=campaign_id, delay_seconds=60, bindings="{}")
                    s.add(rule)
                else:
                    rule = None
            else:
                rule = s.get(ReplyCampaignAutomation, campaign_id) if automatic else None
            sender = s.get(ReplyAccount, account)
            profile = s.get(ReplyProfile, sender.worker_id)
            if rule is not None:
                saved = json.loads(rule.bindings)
                saved[str(account)] = {
                    "worker_id": sender.worker_id, "account_id": account,
                    "connection_id": sender.active_connection_id, "binding_revision": profile.binding_revision,
                }
                rule.bindings = json.dumps(saved)
            key = uuid4().hex
            s.add(ReplyOutgoing(id=key, campaign_id=campaign_id, worker_id=sender.worker_id,
                account_id=account, peer_id=peer, connection_id=sender.active_connection_id,
                binding_revision=profile.binding_revision, source="broadcast", status=status,
                content=content, created_at=clock[0], available_at=clock[0],
                telegram_date=clock[0] if status == "sent" and proof else None,
                message_ids="[70000]" if status == "sent" and proof else "[]"))
            return key

    def delivered_message(peer):
        return Message.model_validate(dict(message_id=70001, date=clock[0],
            chat=dict(id=peer, type="private")), context={"bot": bot})

    def images(peer):
        with db.session() as s:
            return list(s.scalars(select(ReplyIncomingImage).where(ReplyIncomingImage.peer_id == peer)))

    def request(peer, actor=A, *, code=None, channel=CHANNEL):
        clock[0] += timedelta(seconds=1)
        code = code or ("RequestA" if actor == A else "RequestB")
        with db.session() as s, s.begin():
            s.add(
                db.LeadIngestEvent(
                    ingest_key=uuid4().hex,
                    source_channel_id=channel,
                    user_tg_id=peer,
                    invite_code=code,
                    invite_link="https://t.me/+" + code,
                    event_at=clock[0],
                    status="pending",
                )
            )

    def mode(value):
        clock[0] += timedelta(seconds=1)
        STORE.set_condition(OWNER, value, STORE.snapshot(OWNER)["revision"])

    def toggle(enabled):
        clock[0] += timedelta(seconds=1)
        STORE.set_enabled(OWNER, enabled, STORE.snapshot(OWNER)["revision"])

    def rows(peer):
        with db.session() as s:
            return [
                requests.data(row)
                for row in s.scalars(
                    select(ReplyOutgoing).where(
                        ReplyOutgoing.source == "request", ReplyOutgoing.peer_id == peer
                    )
                )
            ]

    async def sent(peer):
        row = rows(peer)[0]
        await engine.process(bot, row["id"])
        assert rows(peer)[0]["status"] == "sent"
        rpc = [
            c
            for c in api.calls
            if isinstance(c, SendMessage)
            and c.chat_id == peer
            and c.text == "Your configured post"
        ][-1]
        assert rpc.business_connection_id == row["connection_id"]

    with (
        patch.object(requests, "now", side_effect=lambda: clock[0]),
        patch.object(service, "now", side_effect=lambda: clock[0]),
        patch.object(admin_store, "now", side_effect=lambda: clock[0]),
        patch.object(policy, "now", side_effect=lambda: clock[0]),
        patch.object(fixture.fixture.fixture, "now", side_effect=lambda: clock[0]),
    ):
        config = STORE.snapshot(OWNER)
        assert config["condition"] == "request" and not config["enabled"]
        STORE.save(
            OWNER,
            [dict(kind="message", kwargs={"text": "Your configured post"})],
            config["revision"],
        )
        for actor in (A, B):
            fixture.reject(
                lambda: STORE.set_condition(
                    actor, "photo", STORE.snapshot(OWNER)["revision"]
                )
            )
        fixture.reject(
            lambda: STORE.set_condition(
                OWNER, "invalid", STORE.snapshot(OWNER)["revision"]
            )
        )
        toggle(True)
        await reply(81000)
        request(81000)
        assert STORE.enqueue() == 1
        await sent(81000)
        print("PASS legacy request-only default and owner-only settings", flush=True)

        mode("photo")
        # A photo before the initial reply cannot become eligible by waiting.
        await incoming(81400, "photo")
        assert not images(81400) and STORE.enqueue() == 0
        await jobs()
        clock[0] += timedelta(seconds=20)
        repo.recover()
        assert STORE.enqueue() == 0
        await incoming(81400, "photo")
        assert STORE.enqueue() == 1
        await sent(81400)

        await reply(81401, age=0)
        clock[0] += timedelta(seconds=8)
        await incoming(81401, "photo")  # Nine seconds after the link.
        assert not images(81401) and STORE.enqueue() == 0
        clock[0] += timedelta(seconds=30)
        assert requests.RequestMessageStore().enqueue() == 0
        await incoming(81401, "photo")
        assert STORE.enqueue() == 1
        await sent(81401)
        for peer, button in ((81402, False), (81403, True)):
            repo.change(A, "use_button", button)
            await reply(peer, age=0)
            clock[0] += timedelta(seconds=9)
            await incoming(peer, "image_file")  # Exactly ten seconds.
            assert STORE.enqueue() == 1
            await sent(peer)
        repo.change(A, "use_button", False)

        await reply(81404, age=0)
        clock[0] += timedelta(days=3, seconds=1)
        await reply(81404, age=0)
        clock[0] += timedelta(seconds=8)
        await incoming(81404, "photo")
        assert not images(81404) and STORE.enqueue() == 0  # Old reply is no bypass.
        await incoming(81404, "photo")
        assert STORE.enqueue() == 1
        await sent(81404)
        print("PASS no link, early photo, restart, later new photo, exact ten seconds, URL/button and latest reply", flush=True)

        # Successfully delivered automatic campaigns suppress only the same
        # account/person. Manual, pending, failed and unconfirmed sends do not.
        await reply(81500)
        broadcast(81500, status="sent")
        await incoming(81500, "photo")
        assert not images(81500) and STORE.enqueue() == 0
        with db.session() as s, s.begin():
            s.get(ReplyCampaign, "guard_auto").status = "paused"
        repo.recover()
        await incoming(81500, "photo")
        assert STORE.enqueue() == 0
        with db.session() as s, s.begin():
            s.get(ReplyCampaign, "guard_auto").status = "automatic"
        await reply(81500, B)
        await incoming(81500, "photo", B)
        assert STORE.enqueue() == 1
        await sent(81500)
        for peer, automatic, status, proof in (
            (81501, False, "sent", True), (81502, True, "pending", True),
            (81503, True, "failed", True), (81504, True, "unknown", True),
            (81505, True, "sent", False),
        ):
            await reply(peer)
            broadcast(peer, automatic=automatic, status=status, proof=proof)
            await incoming(peer, "photo")
            assert STORE.enqueue() == 1, (peer, status)
            await sent(peer)
        await reply(81506)
        await incoming(81506, "photo")
        assert STORE.enqueue() == 1
        key = rows(81506)[0]["id"]
        broadcast(81506, status="sent")
        before = len(api.calls)
        await engine.process(bot, key)
        assert rows(81506)[0]["status"] == "skipped" and len(api.calls) == before
        print("PASS confirmed automatic broadcast only, account isolation, pause/restart and final-send recheck", flush=True)

        await reply(81507)
        await incoming(81507, "photo")
        assert STORE.enqueue() == 1
        key = rows(81507)[0]["id"]
        auto_key = broadcast(81507)
        clock[0] += timedelta(seconds=61)
        automatic_claim = admin_store.STORE.begin(auto_key)
        if not automatic_claim:
            with db.session() as s:
                raise AssertionError((requests.data(s.get(ReplyOutgoing, auto_key)),
                    requests.data(s.get(ReplyCampaign, "guard_auto"))))
        assert STORE.begin(key) is None and rows(81507)[0]["status"] == "pending"
        admin_store.STORE.finish(auto_key, "sent", messages=[delivered_message(81507)])
        clock[0] += timedelta(seconds=3)
        assert STORE.begin(key) is None and rows(81507)[0]["status"] == "skipped"

        await reply(81508)
        await incoming(81508, "photo")
        assert STORE.enqueue() == 1
        key = rows(81508)[0]["id"]
        auto_key = broadcast(81508)
        clock[0] += timedelta(seconds=61)
        assert STORE.begin(key)
        assert admin_store.STORE.begin(auto_key) is None
        STORE.finish(key, "sent", messages=[delivered_message(81508)])
        clock[0] += timedelta(seconds=3)
        assert admin_store.STORE.begin(auto_key)
        admin_store.STORE.finish(auto_key, "failed", "Test rejected request")
        print("PASS mutual in-flight serialization in both send orders", flush=True)

        if db.engine.dialect.name == "postgresql":
            from concurrent.futures import ThreadPoolExecutor
            import threading

            await reply(81509)
            await incoming(81509, "photo")
            assert STORE.enqueue() == 1
            key = rows(81509)[0]["id"]
            auto_key = broadcast(81509)
            clock[0] += timedelta(seconds=61)
            barrier = threading.Barrier(2)

            def claim(store, outgoing_id):
                barrier.wait(timeout=10)
                return store.begin(outgoing_id)

            with ThreadPoolExecutor(max_workers=2) as pool:
                condition = pool.submit(claim, STORE, key)
                automatic = pool.submit(claim, admin_store.STORE, auto_key)
                condition_result, automatic_result = condition.result(timeout=15), automatic.result(timeout=15)
            assert sum(result is not None for result in (condition_result, automatic_result)) == 1
            if automatic_result:
                admin_store.STORE.finish(auto_key, "sent", messages=[delivered_message(81509)])
                clock[0] += timedelta(seconds=3)
                assert STORE.begin(key) is None and rows(81509)[0]["status"] == "skipped"
            else:
                STORE.finish(key, "sent", messages=[delivered_message(81509)])
                clock[0] += timedelta(seconds=3)
                assert admin_store.STORE.begin(auto_key)
                admin_store.STORE.finish(auto_key, "failed", "Test rejected request")
            print("PASS PostgreSQL concurrent sender claims serialize on the worker row", flush=True)

        # Pre-upgrade first images are rechecked rather than trusted. A new
        # qualifying image may repair an unattempted timing-only skipped post.
        await reply(81600, age=0)
        image_id, key = uuid4().hex, uuid4().hex
        legacy_config = STORE.snapshot(OWNER)
        with db.session() as s, s.begin():
            profile = s.scalar(select(ReplyProfile).where(ReplyProfile.active_account_id == AA))
            s.add(ReplyIncomingImage(id=image_id, worker_id=profile.worker_id,
                account_id=AA, peer_id=81600, connection_id="request-a",
                binding_revision=profile.binding_revision, generation=legacy_config["generation"],
                message_id=1, kind="photo", sent_at=clock[0], received_at=clock[0]))
            s.add(ReplyOutgoing(id=key, worker_id=profile.worker_id, account_id=AA,
                peer_id=81600, connection_id="request-a", binding_revision=profile.binding_revision,
                source="request", status="pending", content=json.dumps(legacy_config["content"]),
                created_at=clock[0], available_at=clock[0]))
            s.flush()
            s.add(ReplyImageMessage(outgoing_id=key, account_id=AA, peer_id=81600,
                image_id=image_id, generation=legacy_config["generation"], mode="photo"))
        clock[0] += timedelta(seconds=20)
        assert STORE.begin(key) is None and rows(81600)[0]["error"] == requests.IMAGE_REPLY_ERROR
        message, _ = await incoming(81600, "photo")
        assert images(81600)[0].message_id == message.message_id
        assert rows(81600)[0]["status"] == "pending"
        await sent(81600)
        print("PASS pre-upgrade early-image rejection and safe repair only after a new valid image", flush=True)

        mode("both")
        await reply(81601, age=0)
        request(81601)
        await incoming(81601, "photo")
        clock[0] += timedelta(seconds=20)
        assert STORE.enqueue() == 0 and not images(81601)
        await incoming(81601, "photo")
        assert STORE.enqueue() == 1
        await sent(81601)
        print("PASS request plus photo applies the same ten-second gate", flush=True)

        await reply(81602)
        original_image, _ = await incoming(81602, "photo")
        assert STORE.enqueue() == 0  # No channel request yet.
        clock[0] += timedelta(days=3, seconds=1)
        await reply(81602)
        request(81602)
        assert STORE.enqueue() == 0  # Old image precedes the latest link.
        replacement_image, _ = await incoming(81602, "photo")
        assert replacement_image.message_id != original_image.message_id
        assert images(81602)[0].message_id == replacement_image.message_id
        assert STORE.enqueue() == 1
        await sent(81602)
        clock[0] += timedelta(days=3, seconds=1)
        await reply(81602)
        await incoming(81602, "photo")
        assert images(81602)[0].message_id == replacement_image.message_id
        assert STORE.enqueue() == 0
        print("PASS newer link invalidates an unused old image; sent evidence remains immutable", flush=True)

        mode("request")
        await reply(81603)
        request(81603)
        broadcast(81603, status="sent")
        assert STORE.enqueue() == 1
        await sent(81603)
        print("PASS request-only mode retains its independent behavior", flush=True)

        mode("both")
        await reply(81001)
        request(81001)
        assert STORE.enqueue() == 0
        await incoming(81001, "photo")
        assert STORE.enqueue() == 1
        await sent(81001)
        await incoming(81001, "photo")
        request(81001)
        assert STORE.enqueue() == 0 and len(rows(81001)) == 1
        await reply(81002)
        await incoming(81002, "image_file")
        assert STORE.enqueue() == 0
        request(81002, code="OtherLink")
        request(81002, channel=CHANNEL - 1)
        assert STORE.enqueue() == 0
        # A fresh store and startup recovery retain the image already received.
        repo.recover()
        request(81002)
        assert requests.RequestMessageStore().enqueue() == 1
        await sent(81002)
        print(
            "PASS request then image, image then request, exact link/channel, restart and duplicates",
            flush=True,
        )

        await reply(81003)
        request(81003)
        await incoming(81003, "photo", B)
        await jobs()
        await incoming(81999, "photo")
        await jobs()
        assert STORE.enqueue() == 0 and not rows(81003)
        await incoming(81003, "photo")
        assert STORE.enqueue() == 1
        await sent(81003)
        print(
            "PASS photos from another person or another account never satisfy both conditions",
            flush=True,
        )

        await reply(81004)
        request(81004)
        assert STORE.enqueue() == 0
        # Retention prunes old events while newer rows remain. Keep a newer
        # row so SQLite's test rowids model PostgreSQL's monotonic sequence.
        request(899000, code="Unrelated")
        with db.session() as s, s.begin():
            event = s.scalar(
                select(db.LeadIngestEvent).where(db.LeadIngestEvent.user_tg_id == 81004)
            )
            archive_request_events_tx(s, [event.id])
            s.delete(event)
        clock[0] += timedelta(hours=25)
        await incoming(81004, "photo")
        assert STORE.enqueue() == 1
        await sent(81004)
        print(
            "PASS archived request plus next-day photo renews the reply window",
            flush=True,
        )

        mode("photo")
        # A prior completed link reply is required even in photo-only mode.
        # Turning ordinary replies off afterwards does not erase that evidence.
        for peer in (81100, 81101, 81102, 81200, 81300, 81301, 81302, 81303):
            await reply(peer)
        repo.change(A, "enabled", False)
        for peer, kind in ((81100, "photo"), (81101, "image_file")):
            await incoming(peer, kind)
            assert STORE.enqueue() == 1
            await sent(peer)
            await incoming(peer, kind)
            assert STORE.enqueue() == 0
        await incoming(81102, "text")
        await incoming(81102, "file")
        await incoming(81102, "video")
        await incoming(81102, "sticker")
        await incoming(81102, "photo", edited=True)
        await incoming(81102, "photo", outgoing=True)
        _, captured = await incoming(81102, "photo", business_bot=True)
        assert not captured and STORE.enqueue() == 0 and not rows(81102)
        await incoming(81102, "photo")
        assert STORE.enqueue() == 1
        await sent(81102)
        print(
            "PASS photo-only after confirmed link; images as files; other media and edits excluded",
            flush=True,
        )

        # Capture before a pause and process after re-enabling: original receive
        # time, rather than processing time, prevents an old photo triggering.
        toggle(False)
        await incoming(81200, "photo", capture_only=True)
        toggle(True)
        await fixture.fixture.apply_all(bot, service.AUTOMATION)
        assert STORE.enqueue() == 0 and not rows(81200)
        await incoming(81200, "photo")
        assert STORE.enqueue() == 1
        pending = rows(81200)[0]
        old_revision = STORE.snapshot(OWNER)["revision"]
        mode("both")
        assert (
            rows(81200)[0]["status"] == "cancelled"
            and STORE.begin(pending["id"]) is None
        )
        fixture.reject(lambda: STORE.set_condition(OWNER, "photo", old_revision))
        repo.change(A, "enabled", True)
        await reply(81201)
        request(81201)
        assert STORE.enqueue() == 0
        await incoming(81201, "photo")
        assert STORE.enqueue() == 1
        await sent(81201)
        print(
            "PASS mode changes cancel old work; old queued photos and stale callbacks cannot trigger",
            flush=True,
        )

        mode("photo")
        await incoming(81300, "photo")
        await jobs()
        assert STORE.enqueue() == 1
        key = rows(81300)[0]["id"]
        with db.session() as s, s.begin():
            s.add(
                db.GreetingBlacklistId(
                    user_tg_id=81300, source="manual", added_by=OWNER
                )
            )
        assert STORE.begin(key) is None and rows(81300)[0]["status"] == "skipped"
        await incoming(81301, "photo")
        await jobs()
        assert STORE.enqueue() == 1
        key = rows(81301)[0]["id"]
        clock[0] += timedelta(hours=24)
        assert STORE.begin(key) is None and rows(81301)[0]["status"] == "skipped"
        await incoming(81302, "photo")
        await jobs()
        assert STORE.enqueue() == 1
        queued = rows(81302)[0]
        with db.session() as s, s.begin():
            s.get(ReplyProfile, queued["worker_id"]).binding_revision += 1
        assert (
            STORE.begin(queued["id"]) is None and rows(81302)[0]["status"] == "skipped"
        )
        await incoming(81303, "photo")
        await jobs()
        assert STORE.enqueue() == 1
        key = rows(81303)[0]["id"]
        assert STORE.begin(key)
        toggle(False)
        toggle(True)
        STORE.finish(key, "pending", "Flood control", retry_after=1)
        assert rows(81303)[0]["status"] == "cancelled"
        print("PASS photo-only blacklist and strict 24-hour send guard", flush=True)

        for actor in (A, B):
            await fixture.fixture.feed(bot, actor, "arq:conditions")
            answer = [c for c in api.calls if isinstance(c, AnswerCallbackQuery)][-1]
            assert answer.show_alert and "только владельцу" in answer.text
        await fixture.fixture.feed(bot, OWNER, "arq:conditions")
        page = [
            c
            for c in api.calls
            if isinstance(c, (SendMessage, EditMessageText)) and c.reply_markup
        ][-1]
        check_panel(page.text, page.reply_markup)
        buttons = [
            b
            for r in page.reply_markup.inline_keyboard
            for b in r
            if (b.callback_data or "").startswith("arq:mode:")
        ]
        assert len(buttons) == 3 and sum(b.text.startswith("☑") for b in buttons) == 1
        choice = next(b for b in buttons if b.callback_data.endswith(":both"))
        await fixture.fixture.feed(bot, OWNER, choice.callback_data)
        assert STORE.snapshot(OWNER)["condition"] == "both"
        # The old radio buttons cannot overwrite the freshly selected mode.
        await fixture.fixture.feed(
            bot,
            OWNER,
            next(
                b for b in buttons if b.callback_data.endswith(":request")
            ).callback_data,
        )
        assert STORE.snapshot(OWNER)["condition"] == "both"
        page = [
            c
            for c in api.calls
            if isinstance(c, (SendMessage, EditMessageText)) and c.reply_markup
        ][-1]
        check_panel(page.text, page.reply_markup)
        print(
            "PASS real three-choice owner UI, checked selection, stale revision protection",
            flush=True,
        )

        with db.session() as s:
            assert s.scalar(select(func.count()).select_from(ReplyIncomingImage)) > 0
            assert s.scalar(select(func.count()).select_from(ReplyImageMessage)) > 0
            assert not s.scalar(select(func.count()).select_from(db.Lead))
            if db.engine.dialect.name == "sqlite":
                assert not s.execute(text("PRAGMA foreign_key_check")).all()
        tables = set(inspect(db.engine).get_table_names())
        wipe = fixture.fixture.fixture.app._WIPE_DATA_TABLES
        for child, parent in (
            ("ar_request_conditions", "ar_request_message_config"),
            ("ar_image_messages", "ar_outgoing"),
            ("ar_incoming_images", "ar_accounts"),
        ):
            assert child in tables and wipe.index(child) < wipe.index(parent)
        print(
            "PASS persistent schema, wipe order and unchanged main accounting",
            flush=True,
        )
    await engine.close()
    await bot.session.close()
    print("AUTORESPONDER_CONDITIONS_OK", flush=True)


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
