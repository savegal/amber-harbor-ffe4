"""Account pairing, isolation, real dispatcher UI and durable sending; no network."""

# ruff: noqa: E402 -- test environment must precede application/config imports.
from __future__ import annotations

import asyncio
import hashlib
from datetime import timedelta
import os
import logging
from pathlib import Path
import sys
import time
from tempfile import TemporaryDirectory
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
scratch = TemporaryDirectory(prefix="profile_autoresponder_")
os.environ.update(
    DATABASE_URL=os.environ.get("AUTORESPONDER_TEST_DATABASE_URL")
    or "sqlite:///" + (Path(scratch.name) / "check.db").as_posix(),
    APP_ENV="development",
    BOT_TOKEN="111111111:" + "A" * 35,
    ADMIN_IDS="999",
    NOTIFIER_BOT_TOKEN="",
    LEAD_NOTIFIER_BOT_TOKEN="",
)

from aiogram import Bot
from aiogram.client.session.base import BaseSession
from aiogram.exceptions import (
    TelegramBadRequest,
    TelegramNetworkError,
    TelegramRetryAfter,
)
from aiogram.methods import (
    AnswerCallbackQuery,
    DeleteMessage,
    EditMessageText,
    GetBusinessConnection,
    GetMe,
    ReadBusinessMessage,
    SendChatAction,
    SendMessage,
)
from aiogram.types import BusinessConnection, InlineKeyboardMarkup, Message, Update, User
from sqlalchemy import func, select

import app
import db
import autoresponder_ui as ui
from autoresponder_models import (
    ReplyAccount,
    ReplyContact,
    ReplyDelivery,
    ReplyInbox,
    ReplyJob,
    ReplyNotice,
    ReplyPairing,
)
from autoresponder_service import AUTOMATION, ReplyError, now
from config import CFG
from traffic_link_policy import store_subscriptions

A, B, BLOCKED, PENDING = 910001, 910002, 910003, 910004
ACCOUNT, SECOND, FOREIGN, PEER = 920001, 920002, 920003, 930001


def approve_pairing(repo, actor, worker):
    if repo.request_pairing(worker) == "allowed":
        return
    with db.session() as s:
        request_id = s.scalar(select(ReplyPairing.id).join(db.Worker, db.Worker.id == ReplyPairing.worker_id)
                              .where(db.Worker.tg_id == worker, ReplyPairing.status == "approval_pending"))
    repo.decide_pairing(actor, request_id, True)


class API(BaseSession):
    def __init__(self):
        super().__init__()
        self.calls = []
        self.connections = {}
        self.fail_next = None

    async def close(self):
        pass

    async def stream_content(self, *args, **kwargs):
        if False:
            yield b""

    async def make_request(self, bot, method, timeout=None):
        self.calls.append(method)
        if getattr(method, "rich_message", None) is not None:
            # Exercise the ordinary fallback; Rich-capable API coverage lives
            # in check_rich_interface.py with a separate protocol-aware fake.
            raise TelegramBadRequest(method=method, message="Rich messages are not supported")
        if isinstance(method, GetMe):
            return User(
                id=bot.id,
                is_bot=True,
                first_name="Stats",
                username="main_stats_bot",
                can_connect_to_business=True,
            )
        if isinstance(method, GetBusinessConnection):
            return self.connections[method.business_connection_id]
        if isinstance(
            method,
            (AnswerCallbackQuery, DeleteMessage, ReadBusinessMessage, SendChatAction),
        ):
            return True
        if isinstance(method, (SendMessage, EditMessageText)):
            if (
                isinstance(method, SendMessage)
                and method.business_connection_id
                and self.fail_next
            ):
                kind, self.fail_next = self.fail_next, None
                if kind == "rate":
                    raise TelegramRetryAfter(
                        method=method, message="Flood control", retry_after=1
                    )
                if kind == "network":
                    raise TelegramNetworkError(
                        method=method, message="Unknown send result"
                    )
                raise TelegramBadRequest(method=method, message="Forbidden peer")
            return Message.model_validate(
                dict(
                    message_id=len(self.calls),
                    date=int(now().timestamp()),
                    chat=dict(id=method.chat_id, type="private"),
                    text=method.text,
                    reply_markup=method.reply_markup if isinstance(method.reply_markup, InlineKeyboardMarkup) else None,
                ),
                context={"bot": bot},
            )
        raise AssertionError(f"Unexpected Telegram request: {type(method).__name__}")


async def checks():
    api = API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    repo = AUTOMATION.repo
    serial = 0
    errors = []
    log_errors = []

    class Errors(logging.Handler):
        def emit(self, record):
            if record.levelno >= logging.ERROR:
                log_errors.append(record.getMessage())

    error_capture = Errors()
    logging.getLogger().addHandler(error_capture)

    async def no_wait():
        pass

    AUTOMATION.pacer.wait = no_wait

    with db.session() as s, s.begin():
        workers = {}
        s.add(db.Worker(tg_id=CFG.ADMIN_IDS[0], display_name="Owner", is_approved=True))
        for tg_id in (A, B, BLOCKED, PENDING):
            w = db.Worker(
                tg_id=tg_id,
                display_name=f"Worker <{tg_id}>",
                is_approved=tg_id != PENDING,
                is_blocked=tg_id == BLOCKED,
            )
            s.add(w)
            s.flush()
            workers[tg_id] = w.id
        offer = db.Offer(
            title="Open offer",
            description="",
            channel_id=-100910001,
            is_open=True,
            price_uah=100,
        )
        s.add(offer)
        s.flush()
        offer_id = offer.id
        own = db.WorkerOfferLink(
            worker_id=workers[A],
            offer_id=offer.id,
            invite_link="https://t.me/+OwnLink",
            invite_code="OwnLink",
            link_name="Own",
        )
        other = db.WorkerOfferLink(
            worker_id=workers[B],
            offer_id=offer.id,
            invite_link="https://t.me/+OtherLink",
            invite_code="OtherLink",
            link_name="Other",
        )
        s.add_all([own, other])
        s.flush()
        own_id, other_id = own.id, other.id

    async def report_error(*args, **kwargs):
        errors.append(args)

    async def feed(
        text=None,
        *,
        callback=None,
        user=A,
        business=None,
        connection=None,
        edited=False,
    ):
        nonlocal serial
        serial += 1
        payload = dict(update_id=serial)
        sender = dict(
            id=user, is_bot=False, first_name="Worker <name>", username=f"user{user}"
        )
        if connection:
            payload["business_connection"] = connection.model_dump(mode="json")
        elif business:
            payload["edited_business_message" if edited else "business_message"] = (
                business
            )
        elif callback:
            payload["callback_query"] = dict(
                id=str(serial),
                from_user=sender,
                chat_instance="test",
                data=callback,
                message=dict(
                    message_id=20,
                    date=int(now().timestamp()),
                    chat=dict(id=user, type="private"),
                    text="Panel",
                ),
            )
        else:
            payload["message"] = dict(
                message_id=serial,
                date=int(now().timestamp()),
                chat=dict(id=user, type="private"),
                from_user=sender,
                text=text,
            )
        await app.dp.feed_update(
            bot, Update.model_validate(payload, context={"bot": bot})
        )

    def remote(account, key, *, enabled=True, reply=True, at=None):
        event = BusinessConnection(
            id=key,
            user=User(
                id=account,
                is_bot=False,
                first_name="Work account",
                username=f"work{account}",
            ),
            user_chat_id=account,
            date=at or now(),
            is_enabled=enabled,
            rights=dict(can_reply=reply, can_read_messages=True),
        )
        api.connections[key] = event
        return event

    def incoming(key="first", peer=PEER, msg_id=1, *, at=None, outgoing=False):
        data = dict(
            message_id=msg_id,
            date=int((at or now()).timestamp()),
            chat=dict(id=peer, type="private"),
            from_user=dict(id=peer, is_bot=False, first_name="Lead", username="lead"),
            business_connection_id=key,
            text="Hello",
        )
        if outgoing:
            data["sender_business_bot"] = dict(
                id=bot.id, is_bot=True, first_name="Stats"
            )
        return data

    async def drain_inbox():
        for _ in range(30):
            row = repo.claim(ReplyInbox)
            if not row:
                return
            await AUTOMATION.process_inbox(bot, row)
        raise AssertionError("Inbox did not drain")

    async def next_send():
        row = repo.claim(ReplyJob)
        if row:
            await AUTOMATION.process_job(bot, row)
        return row

    def sends():
        return [
            m
            for m in api.calls
            if isinstance(m, SendMessage) and m.business_connection_id
        ]

    def expect_error(fn, *args):
        try:
            fn(*args)
        except ReplyError:
            return
        raise AssertionError(f"Unauthorized operation succeeded: {fn.__name__}")

    with patch.object(app, "notify_admins", report_error):
        # The profile exposes the autoresponder alongside the other tools.
        await feed(callback="profile")
        panels = [
            m
            for m in api.calls
            if isinstance(m, (SendMessage, EditMessageText)) and m.reply_markup
        ]
        buttons = [b for row in panels[-1].reply_markup.inline_keyboard for b in row]
        autoresponder, = [button for button in buttons if button.callback_data == "ar:home"]
        assert autoresponder.text == "◎ Автоответчик"
        await feed(callback="ar:home")
        assert "Автоответчик" in api.calls[-1].text

        # Opening an invalid token must not register a purchased account.
        await feed("/start ar_bad", user=ACCOUNT)
        with db.session() as s:
            assert (
                s.scalar(
                    select(func.count())
                    .select_from(db.Worker)
                    .where(db.Worker.tg_id == ACCOUNT)
                )
                == 0
            )
        await feed(callback="ar:pair_status")
        assert "Нужно разрешение" in api.calls[-1].text
        with db.session() as s:
            assert not s.scalars(select(ReplyPairing)).first()
        await feed(callback="ar:connect")
        assert "Ждём разрешения" in api.calls[-1].text
        await feed(callback="ar:pair_status")
        assert "Ждём разрешения" in api.calls[-1].text
        expect_error(repo.new_pairing, A)
        with db.session() as s:
            request, = s.scalars(select(ReplyPairing)).all()
            assert request.status == "approval_pending" and not request.owner_approved
            assert len(s.scalars(select(ReplyNotice).where(
                ReplyNotice.callback == f"ara:pair:{request.id}")).all()) == 1
        reject = f"ara:pair_decide:{request.id}:0"
        await feed(callback=reject, user=B)
        expect_error(repo.new_pairing, A)
        await feed(callback=reject, user=CFG.ADMIN_IDS[0])
        expect_error(repo.new_pairing, A)
        await feed(callback="ar:connect")
        with db.session() as s:
            request_id = s.scalar(select(ReplyPairing.id).where(ReplyPairing.status == "approval_pending"))
        await feed(callback=f"ara:card:{workers[A]}", user=CFG.ADMIN_IDS[0])
        assert any(button.callback_data == f"ara:pair:{request_id}"
                   for row in api.calls[-1].reply_markup.inline_keyboard for button in row)
        await feed(callback=f"ara:pair:{request_id}", user=CFG.ADMIN_IDS[0])
        assert "следующих замен" in api.calls[-1].text
        await feed(callback=f"ara:pair_decide:{request_id}:1", user=CFG.ADMIN_IDS[0])
        expect_error(repo.decide_pairing, CFG.ADMIN_IDS[0], request_id, False)
        old_token = "L" * 32
        with db.session() as s, s.begin():
            s.add(ReplyPairing(id="legacy", token_hash=hashlib.sha256(old_token.encode()).hexdigest(),
                               worker_id=workers[A], revision=0, expires_at=now() + timedelta(minutes=5)))
        expect_error(repo.claim_pairing, old_token, User(id=ACCOUNT, is_bot=False, first_name="Account"))
        await feed(callback="ar:connect")
        connection_panel = api.calls[-1]
        assert not any(btn.copy_text for row in connection_panel.reply_markup.inline_keyboard for btn in row)
        raw = connection_panel.text.split("?start=ar_", 1)[1].split("</code>", 1)[0]
        pending_id = repo.pending_pairing(A)["id"]
        await feed(callback="ar:pair_status")
        assert api.calls[-1].reply_markup.inline_keyboard[0][0].callback_data == "ar:paircheck"
        assert repo.pending_pairing(A)["id"] == pending_id
        expect_error(
            repo.claim_pairing,
            raw,
            User(id=B, is_bot=False, first_name="Another worker"),
        )
        ticket = repo.claim_pairing(
            raw, User(id=ACCOUNT, is_bot=False, first_name="Account")
        )
        with db.session() as s:
            t = s.get(ReplyPairing, ticket)
            assert raw not in t.token_hash and len(t.token_hash) == 64
        expect_error(
            repo.claim_pairing,
            raw,
            User(id=SECOND, is_bot=False, first_name="Wrong account"),
        )
        await feed("/start", user=ACCOUNT)
        with db.session() as s:
            assert (
                s.scalar(
                    select(func.count())
                    .select_from(db.Worker)
                    .where(db.Worker.tg_id == ACCOUNT)
                )
                == 0
            )
        first = remote(ACCOUNT, "first")
        await feed(connection=first)
        assert repo.pending_pairing(A)["status"] == "ready"
        expect_error(repo.candidate, B, ticket)
        await feed(callback="ar:confirm:" + ticket)
        profile = repo.snapshot(A)
        assert profile["active_account_id"] == ACCOUNT and not profile["enabled"]
        assert profile["use_button"] is False
        expect_error(repo.confirm, A, ticket, "first")

        # An already-bound account can open a foreign link by mistake without
        # claiming the ticket or disrupting the current worker's binding.
        approve_pairing(repo, CFG.ADMIN_IDS[0], B)
        foreign_link = repo.new_pairing(B)
        await feed("/start ar_" + foreign_link, user=ACCOUNT)
        assert isinstance(api.calls[-1], SendMessage)
        assert "уже привязан к другому трафферу" in api.calls[-1].text
        assert "ту же ссылку" in api.calls[-1].text
        assert repo.pending_pairing(B)["status"] == "waiting"
        assert repo.pending_pairing(B)["account_id"] is None
        await feed("/start ar_" + foreign_link, user=FOREIGN)
        assert repo.pending_pairing(B)["account_id"] == FOREIGN
        assert repo.snapshot(A)["active_account_id"] == ACCOUNT

        # Real FSM validation, URL selection scoped to the current worker.
        await feed(callback="ar:edit:button_url")
        await feed("https://bad host/")
        assert repo.snapshot(A)["button_url"] == ""
        await feed("t.me/+ManualLink")
        assert repo.snapshot(A)["button_url"] == ""
        store_subscriptions({str(tg_id): int(time.time()) + 3600 for tg_id in (A, B)})
        await feed("t.me/+ManualLink")
        assert repo.snapshot(A)["button_url"] == "https://t.me/+ManualLink"
        await feed(callback="ar:edit:delay_seconds")
        await feed("61")
        assert repo.snapshot(A)["delay_seconds"] == 5
        await feed("0")
        assert repo.snapshot(A)["delay_seconds"] == 0
        await feed(callback="ar:link:" + str(other_id))
        assert repo.snapshot(A)["button_url"] == "https://t.me/+ManualLink"
        await feed(callback="ar:link:" + str(own_id))
        assert repo.snapshot(A)["button_url"] == "https://t.me/+OwnLink"
        await feed(callback="ar:home")
        assert any(button.callback_data == "ar:links:0" and "Сменить ссылку" in button.text
                   for row in api.calls[-1].reply_markup.inline_keyboard for button in row)
        await feed(callback="ar:links:0")
        choices = [button for row in api.calls[-1].reply_markup.inline_keyboard for button in row]
        assert any(button.callback_data == f"ar:link:{own_id}" and button.text.startswith("✓") for button in choices)
        assert not any(button.callback_data == f"ar:link:{other_id}" for button in choices)
        await feed(callback="ar:preview")
        assert len(sends()) == 0  # Preview is sent only to the worker.
        assert api.calls[-1].text == "https://t.me/+OwnLink"
        assert not api.calls[-1].reply_markup
        # Explicitly opt into a button for the single-message scenarios below.
        await feed(callback="ar:mode")
        assert repo.snapshot(A)["use_button"] is True
        await feed(callback="ar:toggle")
        assert repo.snapshot(A)["enabled"]

        # Durable ingestion: receiving an update makes no account API request.
        await feed(business=incoming())
        await feed(business=incoming())
        assert len(sends()) == 0
        await drain_inbox()
        assert repo.snapshot(A)["queued"] == 1
        await next_send()
        assert len(sends()) == 1 and sends()[-1].reply_markup
        assert any(
            isinstance(m, ReadBusinessMessage) and m.chat_id == PEER for m in api.calls
        )
        await feed(business=incoming(msg_id=2))
        await feed(business=incoming(msg_id=3, outgoing=True))
        await feed(business=incoming(msg_id=4), edited=True)
        await drain_inbox()
        assert not await next_send()
        assert repo.snapshot(A)["people"] == 1 and repo.snapshot(A)["answered"] == 1

        # Reconnecting the same account preserves per-person anti-duplicates.
        newer = remote(ACCOUNT, "reconnected", at=now() + timedelta(seconds=1))
        await feed(connection=newer)
        assert not repo.snapshot(A)["enabled"]
        repo.change(A, "enabled", True)
        await feed(business=incoming("reconnected", msg_id=5))
        await drain_inbox()
        assert not await next_send()
        assert len(sends()) == 1
        # Late old connection must not become active again.
        repo.observe_connection(first, 1)
        assert repo.snapshot(A)["connection_id"] == "reconnected"

        # Text + URL: a retry after FloodWait does not duplicate the text.
        repo.change(A, "use_button", False)
        await feed(business=incoming("reconnected", peer=PEER + 1, msg_id=6))
        await drain_inbox()
        await next_send()
        assert len(sends()) == 2 and not sends()[-1].reply_markup
        api.fail_next = "rate"
        await next_send()
        with db.session() as s, s.begin():
            job = s.scalar(select(ReplyJob).where(ReplyJob.peer_id == PEER + 1))
            assert job.reply_step == 1 and job.status == "queued"
            job.available_at = now() - timedelta(seconds=1)
        await next_send()
        assert sends()[-1].text == "https://t.me/+OwnLink"
        assert sum(m.text == repo.snapshot(A)["reply_text"] for m in sends()) == 2
        assert repo.snapshot(A)["answered"] == 2

        # A network error has an unknown result; repeated incoming cannot resend.
        await feed(business=incoming("reconnected", peer=PEER + 2, msg_id=7))
        await drain_inbox()
        api.fail_next = "network"
        await next_send()
        assert repo.snapshot(A)["unknown"] == 1
        count = len(sends())
        await feed(business=incoming("reconnected", peer=PEER + 2, msg_id=8))
        await drain_inbox()
        assert not await next_send() and len(sends()) == count

        # Replacement remains staged until confirmation; pending old replies stop.
        await feed(business=incoming("reconnected", peer=PEER + 3, msg_id=9))
        await drain_inbox()
        stale_peer = PEER + 35
        await feed(business=incoming("reconnected", peer=stale_peer, msg_id=39))
        raw2 = repo.new_pairing(A)
        await feed("/start ar_" + raw2, user=SECOND)
        t2 = repo.pending_pairing(A)["id"]
        assert (
            repo.snapshot(A)["active_account_id"] == ACCOUNT
            and repo.snapshot(A)["enabled"]
        )
        second = remote(SECOND, "second")
        await feed(connection=second)
        await feed(callback="ar:confirm:" + t2)
        assert (
            repo.snapshot(A)["active_account_id"] == SECOND
            and not repo.snapshot(A)["enabled"]
        )
        assert not await next_send() and len(sends()) == count
        assert repo.snapshot(A)["button_url"] == "https://t.me/+OwnLink"
        assert repo.snapshot(A)["answered"] == 2
        raw_b = repo.new_pairing(B)
        transferred = repo.claim_pairing(raw_b, User(id=ACCOUNT, is_bot=False, first_name="Previous account"))
        with db.session() as s:
            previous_connection = s.get(ReplyAccount, ACCOUNT).active_connection_id
        repo.confirm(B, transferred, previous_connection)
        assert repo.snapshot(A)["active_account_id"] == SECOND
        assert repo.snapshot(B)["active_account_id"] == ACCOUNT and not repo.snapshot(B)["enabled"]
        await drain_inbox()
        with db.session() as s:
            assert s.get(ReplyContact, (ACCOUNT, stale_peer)) is None

        # Connect-before-link also works, with missing permission preventing confirmation.
        third = remote(FOREIGN, "third", reply=False)
        await feed(connection=third)
        raw_b = repo.new_pairing(B)
        t_b = repo.claim_pairing(
            raw_b, User(id=FOREIGN, is_bot=False, first_name="Third")
        )
        expect_error(repo.candidate, B, t_b)
        third = remote(FOREIGN, "third", reply=True, at=third.date)
        await feed(connection=third)
        assert repo.candidate(B, t_b)["account_id"] == FOREIGN
        with db.session() as s, s.begin():
            s.get(ReplyPairing, t_b).expires_at = now() - timedelta(seconds=1)
        expect_error(repo.confirm, B, t_b, "third")

        # Permission loss stops replies and queues a notice to the primary identity.
        repo.change(A, "enabled", True)
        await feed(connection=remote(SECOND, "second", reply=False, at=second.date))
        assert not repo.snapshot(A)["enabled"]
        with db.session() as s:
            assert (
                s.scalar(
                    select(func.count())
                    .select_from(ReplyNotice)
                    .where(ReplyNotice.chat_id == A)
                )
                > 0
            )
        expect_error(repo.change, A, "enabled", True)
        expect_error(repo.snapshot, BLOCKED)
        expect_error(repo.new_pairing, PENDING)
        assert repo.snapshot(B)["answered"] == 0

        # Disconnect requires confirmation, and history remains readable afterward.
        await feed(callback="ar:disconnect")
        assert repo.snapshot(A)["active_account_id"] == SECOND
        await feed(callback=f"ar:disconnect_yes:{repo.snapshot(A)['binding_revision']}")
        assert repo.snapshot(A)["active_account_id"] is None
        await feed(callback="ar:history:0")
        assert "История автоответов" in api.calls[-1].text
        rows, _, total = repo.history(A)
        assert total >= 5 and any(r["status"] == "unknown" for r in rows)
        assert repo.history(B)[2] == 0
        with db.session() as s:
            assert s.scalar(select(func.count()).select_from(db.Lead)) == 0
            assert s.get(db.Offer, offer_id).is_open
            assert s.scalar(select(func.count()).select_from(db.Worker)) == 5
        assert not errors, errors

    # Interrupted send journal is restored as unknown; no automatic duplicate.
    raw3 = repo.new_pairing(A)
    t3 = repo.claim_pairing(raw3, User(id=SECOND, is_bot=False, first_name="Second"))
    repo.observe_connection(
        remote(SECOND, "second", reply=True, at=second.date), serial + 1
    )
    repo.confirm(A, t3, "second")
    repo.change(A, "enabled", True)
    await feed(business=incoming("second", peer=PEER + 10, msg_id=10))
    await drain_inbox()
    job = repo.claim(ReplyJob)
    delivery = repo.begin_send(job["id"], "text")
    assert delivery
    repo.recover()
    with db.session() as s:
        assert s.get(ReplyDelivery, delivery).status == "unknown"
        assert s.get(ReplyJob, job["id"]).status == "unknown"
    assert not await next_send()

    # Equal-second connection dates: refreshing an old enabled connection must
    # not roll back the more recently activated connection.
    at = (now() + timedelta(seconds=5)).replace(microsecond=0)
    old_tie = remote(FOREIGN, "tie-old", at=at)
    new_tie = remote(FOREIGN, "tie-new", at=at)
    repo.observe_connection(old_tie, serial + 10)
    repo.observe_connection(new_tie, serial + 11)
    repo.observe_connection(old_tie, serial + 12)
    with db.session() as s:
        assert s.get(ReplyAccount, FOREIGN).active_connection_id == "tie-new"

    # Template edits preserve already queued jobs instead of dropping leads.
    repo.change(A, "use_button", True)
    original_text = repo.snapshot(A)["reply_text"]
    await feed(business=incoming("second", peer=PEER + 12, msg_id=12))
    await drain_inbox()
    repo.change(A, "reply_text", "Updated answer")
    await next_send()
    assert sends()[-1].text == original_text

    # Jobs captured on a paid plan must use the official link if the
    # subscription and its grace period end before the actual send.
    repo.change(A, "reply_text", "Ссылка https://example.org/old @external")
    repo.change(A, "button_url", "https://example.org/old")
    await feed(business=incoming("second", peer=PEER + 90, msg_id=90))
    await drain_inbox()
    store_subscriptions({})
    await next_send()
    assert sends()[-1].chat_id == PEER + 90
    assert "example.org" not in sends()[-1].text and "@external" not in sends()[-1].text
    assert sends()[-1].reply_markup.inline_keyboard[0][0].url == "https://t.me/+OwnLink"
    store_subscriptions({str(tg_id): int(time.time()) + 3600 for tg_id in (A, B)})
    repo.change(A, "reply_text", "Updated answer")
    repo.change(A, "button_url", "https://t.me/+OwnLink")

    # Disable while waiting for an API slot: revalidation must prevent the send.
    repo.change(A, "use_button", True)
    await feed(business=incoming("second", peer=PEER + 11, msg_id=11))
    await drain_inbox()
    claimed = repo.claim(ReplyJob)
    entered, release = asyncio.Event(), asyncio.Event()

    async def wait_for_slot():
        entered.set()
        await release.wait()

    AUTOMATION.pacer.wait = wait_for_slot
    task = asyncio.create_task(AUTOMATION.process_job(bot, claimed))
    await entered.wait()
    count = len(sends())
    repo.change(A, "enabled", False)
    release.set()
    await task
    assert len(sends()) == count
    AUTOMATION.pacer.wait = no_wait

    if db.engine.dialect.name == "postgresql":
        # Four real workers with row locks and duplicate incoming messages.
        # The profile remains responsive while replies are dispatched.
        repo.change(A, "enabled", True)
        for i in range(24):
            await feed(business=incoming("second", peer=PEER + 100 + i, msg_id=100 + i))
        for i in range(6):
            await feed(business=incoming("second", peer=PEER + 100, msg_id=200 + i))
        before = repo.snapshot(A)["answered"]
        engine = asyncio.create_task(AUTOMATION.run(bot))
        try:
            await asyncio.wait_for(feed(callback="ar:home"), timeout=5)
            deadline = asyncio.get_running_loop().time() + 15
            while repo.snapshot(A)["answered"] < before + 24:
                assert asyncio.get_running_loop().time() < deadline, (
                    "Background workers did not drain"
                )
                await asyncio.sleep(0.05)
            assert sum(m.chat_id == PEER + 100 for m in sends()) == 1
            assert repo.snapshot(A)["queued"] == 0
        finally:
            engine.cancel()
            await asyncio.gather(engine, return_exceptions=True)

    # The other worker's link remains usable after an explicit UI disconnect.
    handoff_link = repo.new_pairing(B)
    await feed("/start ar_" + handoff_link, user=SECOND)
    assert repo.pending_pairing(B)["account_id"] is None
    await feed(callback=f"ar:disconnect_yes:{repo.snapshot(A)['binding_revision']}")
    await feed("/start ar_" + handoff_link, user=SECOND)
    handoff = repo.pending_pairing(B)
    assert handoff["account_id"] == SECOND and handoff["status"] == "ready"
    await feed(callback="ar:confirm:" + handoff["id"], user=B)
    assert repo.snapshot(B)["active_account_id"] == SECOND
    assert not repo.snapshot(B)["enabled"]
    assert repo.snapshot(A)["active_account_id"] is None

    # Account-level cooldown and original worker's delivery journal survive transfer.
    history_before = repo.history(A)[2]
    assert history_before >= 7 and repo.history(B)[2] == 0
    repo.change(B, "button_url", "https://t.me/+OtherWorker")
    repo.change(B, "delay_seconds", 0)
    repo.change(B, "use_button", True)
    repo.change(B, "enabled", True)
    await feed(business=incoming("second", peer=PEER + 12, msg_id=300))
    await drain_inbox()
    assert not await next_send()
    await feed(business=incoming("second", peer=PEER + 13, msg_id=301))
    await drain_inbox()
    assert await next_send()
    assert repo.history(A)[2] == history_before and repo.history(B)[2] == 1
    outstanding = repo.new_pairing(B)
    await feed(callback=f"ara:card:{workers[B]}", user=CFG.ADMIN_IDS[0])
    revoke = next(button.callback_data for row in api.calls[-1].reply_markup.inline_keyboard for button in row
                  if (button.callback_data or "").startswith("ara:pair_revoke:"))
    await feed(callback=revoke, user=CFG.ADMIN_IDS[0])
    expect_error(repo.claim_pairing, outstanding, User(id=FOREIGN, is_bot=False, first_name="Other account"))
    expect_error(repo.new_pairing, B)
    assert repo.snapshot(B)["active_account_id"] == SECOND and repo.snapshot(B)["enabled"]

    # Pacer must respect a FloodWait that arrives while another waiter sleeps.
    from autoresponder_service import Pacer

    pacer = Pacer()
    pacer.next_at = __import__("time").monotonic() + 0.02
    start = __import__("time").monotonic()
    waiting = asyncio.create_task(pacer.wait())
    await asyncio.sleep(0.005)
    pacer.postpone(0.06)
    await waiting
    assert __import__("time").monotonic() - start >= 0.06

    for invalid in (
        "javascript:alert(1)",
        "https://user:pass@example.com",
        "http://[",
        "https://host:0",
        "https://bad host",
    ):
        assert ui.normalize_url(invalid) is None
    assert ui.normalize_url("t.me/test") == "https://t.me/test"
    assert {
        "business_connection",
        "business_message",
        "edited_business_message",
        "chat_join_request",
        "chat_member",
        "my_chat_member",
    }.issubset(app._required_polling_update_types(app.dp))
    assert not log_errors, log_errors
    logging.getLogger().removeHandler(error_capture)
    await bot.session.close()
    print(
        "PROFILE_AUTORESPONDER_OK pairing, dispatcher, isolation, settings, replies, replacement, recovery"
    )


if __name__ == "__main__":

    async def run_checks():
        try:
            await checks()
        finally:
            await db.async_engine.dispose()

    try:
        db.ensure_schema()
        if sys.platform == "win32":
            asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
        asyncio.run(run_checks())
    finally:
        db.engine.dispose()
        scratch.cleanup()
