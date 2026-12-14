"""Owner panel, broadcasts, account isolation and history; no Telegram/network."""

# ruff: noqa: E402 -- isolated environment before application imports.
from __future__ import annotations

import asyncio
from datetime import timedelta
import os
from pathlib import Path
import sys
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import check_profile_autoresponder as fixture
from scripts.check_autoresponder_regressions import bind, capture, connection, repo
from aiogram import Bot
from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.base import StorageKey
from aiogram.methods import (
    GetBusinessConnection,
    SendDocument,
    SendMediaGroup,
    SendPhoto,
)
from aiogram.types import Message, Update, User
from sqlalchemy import select
from autoresponder_admin import ADMIN_ENGINE
from autoresponder_admin_store import BROADCAST_DELAY_MAX_SECONDS, STORE, history_csv
from autoresponder_content import build_request, make_piece
from autoresponder_models import (
    ReplyAccount,
    ReplyContact,
    ReplyInbox,
    ReplyJob,
    ReplyNotice,
    ReplyOutgoing,
)
from autoresponder_service import AUTOMATION, ReplyError, now

db = fixture.db
OWNER, A, B, ACCOUNT, ACCOUNT_B = 999, 41001, 41002, 42001, 42002


def denied(fn, *args):
    try:
        fn(*args)
    except ReplyError:
        return
    raise AssertionError(f"Unauthorized or invalid operation succeeded: {fn.__name__}")


class API(fixture.API):
    async def make_request(self, bot, method, timeout=None):
        if isinstance(method, GetBusinessConnection) and getattr(
            self, "connection_gate", None
        ):
            self.connection_entered.set()
            await self.connection_gate.wait()
        if isinstance(method, (SendDocument, SendPhoto, SendMediaGroup)):
            self.calls.append(method)
            msg = Message.model_validate(
                dict(
                    message_id=len(self.calls),
                    date=int(now().timestamp()),
                    chat=dict(id=method.chat_id, type="private"),
                ),
                context={"bot": bot},
            )
            return (
                [msg, msg.model_copy(update={"message_id": msg.message_id + 1})]
                if isinstance(method, SendMediaGroup)
                else msg
            )
        return await super().make_request(bot, method, timeout)


async def checks():
    api = API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)

    async def no_wait():
        pass

    AUTOMATION.pacer.wait = no_wait
    with db.session() as s, s.begin():
        s.add(db.Worker(tg_id=OWNER, display_name="Owner", is_approved=True))
        s.add(
            db.Worker(
                tg_id=41004,
                display_name="Previously approved, now rejected",
                is_approved=False,
                approved_at=now() - timedelta(days=1),
                rejected_at=now(),
            )
        )
        s.add(db.Worker(tg_id=41005, display_name="Pending", is_approved=False))
        s.add(
            db.Worker(
                tg_id=41006,
                display_name="Blocked primary",
                is_approved=False,
                is_blocked=True,
            )
        )
    bind(api, A, ACCOUNT, "admin-a")
    bind(api, B, ACCOUNT_B, "admin-b")

    # Main accounts, including the traffer's own, cannot be paired.
    token = repo.new_pairing(A)
    denied(repo.claim_pairing, token, User(id=A, is_bot=False, first_name="Primary"))
    denied(
        repo.claim_pairing, token, User(id=B, is_bot=False, first_name="Other primary")
    )
    denied(
        repo.claim_pairing,
        token,
        User(id=OWNER, is_bot=False, first_name="Owner primary"),
    )
    # Previously approved identities stay primary after their access is revoked.
    denied(
        repo.claim_pairing,
        token,
        User(id=41004, is_bot=False, first_name="Rejected primary"),
    )
    denied(
        repo.claim_pairing,
        token,
        User(id=41006, is_bot=False, first_name="Blocked primary"),
    )
    # Change of role between claim and confirmation is also rejected.
    token = repo.new_pairing(A)
    event = connection(42003, "became-primary")
    ticket = repo.claim_pairing(token, event.user)
    repo.observe_connection(event, 20)
    with db.session() as s, s.begin():
        s.add(
            db.Worker(tg_id=event.user.id, display_name="New primary", is_approved=True)
        )
    denied(repo.confirm, A, ticket, event.id)

    serial = 20000

    async def feed(actor, callback=None, text=None, **message_fields):
        nonlocal serial
        serial += 1
        user = dict(id=actor, is_bot=False, first_name="Test")
        msg = dict(
            message_id=serial,
            date=int(now().timestamp()),
            chat=dict(id=actor, type="private"),
            from_user=dict(id=bot.id, is_bot=True, first_name="Bot")
            if callback
            else user,
            text=text or ("Panel" if callback else None),
            **message_fields,
        )
        payload = (
            dict(
                callback_query=dict(
                    id=str(serial),
                    from_user=user,
                    chat_instance="test",
                    data=callback,
                    message=msg,
                )
            )
            if callback
            else dict(message=msg)
        )
        await fixture.app.dp.feed_update(
            bot,
            Update.model_validate(
                dict(update_id=serial, **payload), context={"bot": bot}
            ),
        )

    errors = []

    async def error_capture(event):
        errors.append(event.exception)
        return True

    fixture.app.dp.errors.register(error_capture)

    # Real router integration and explicit owner-only guard.
    await feed(OWNER, "ar:home")
    assert any(
        b.callback_data == "ara:home"
        for row in api.calls[-1].reply_markup.inline_keyboard
        for b in row
    )
    await feed(A, "ar:home")
    assert not any(
        b.callback_data == "ara:home"
        for row in api.calls[-1].reply_markup.inline_keyboard
        for b in row
    )
    for prefix in ("ara:home", "arc:home", "arh:home"):
        await feed(A, prefix)
        assert "владельцу" in api.calls[-1].text.lower()
    denied(STORE.summary, A)
    denied(STORE.create, A)
    denied(STORE.history, A)
    assert STORE.summary(OWNER)["pending"] == 1, (
        "Rejected request incorrectly appears pending"
    )
    assert STORE.summary(OWNER)["blocked"] == 2, (
        "Rejected request missing from denied/blocked users"
    )
    for callback in (
        "ara:home",
        "ara:users:all:0",
        "ara:users:pending:0",
        "ara:users:blocked:0",
        "arc:home",
        "arh:home",
    ):
        await feed(OWNER, callback)
    assert not errors, errors

    # Incoming facts collected with automation off; Premium and username changes.
    repo.change(A, "enabled", False)

    async def incoming(peer, username, premium=True, when=None, edited=False, mid=None):
        nonlocal serial
        serial += 1
        message = Message.model_validate(
            dict(
                message_id=mid or serial,
                date=int((when or now()).timestamp()),
                chat=dict(id=peer, type="private"),
                from_user=dict(
                    id=peer,
                    is_bot=False,
                    first_name="Peer",
                    username=username,
                    is_premium=premium,
                ),
                text="Hello",
                business_connection_id="admin-a",
            )
        )
        assert repo.capture(message, serial, edited)
        row = repo.claim(ReplyInbox)
        assert row
        await AUTOMATION.process_inbox(bot, row)

    await incoming(43001, "old_name")
    await incoming(43001, "new_name")
    await incoming(43002, "old_name", False)
    await incoming(43003, "expired", True, now() - timedelta(hours=25))
    assert repo.snapshot(A)["queued"] == 0
    assert set(STORE.find_peer(OWNER, "https://t.me/old_name")) == {43001, 43002}
    assert STORE.find_peer(OWNER, "@new_name") == [43001]
    with db.session() as s:
        contact = s.get(ReplyContact, (ACCOUNT, 43001))
        assert contact.username == "new_name" and contact.premium

    # Broadcast fixtures must have a real, fully confirmed auto reply. Plain
    # contacts collected while automation was off are intentionally ineligible.
    repo.change(A, "enabled", True)
    for peer, username, premium in (
        (43001, "new_name", True),
        (43002, "old_name", False),
    ):
        await incoming(peer, username, premium)
        await AUTOMATION.process_job(bot, repo.claim(ReplyJob))
    repo.change(A, "enabled", False)

    # Original media serializer: entities, captions, albums, unsupported buttons.
    msg = Message.model_validate(
        dict(
            message_id=1,
            date=int(now().timestamp()),
            chat=dict(id=OWNER, type="private"),
            text="Bold",
            entities=[dict(type="bold", offset=0, length=4)],
        )
    )
    piece = make_piece(msg)
    method, kwargs = build_request([piece])
    assert method == "send_message" and kwargs["entities"][0]["type"] == "bold"
    media = dict(
        message_id=2,
        date=int(now().timestamp()),
        chat=dict(id=OWNER, type="private"),
        photo=[dict(file_id="photo1", file_unique_id="unique1", width=10, height=10)],
        caption="Caption",
        media_group_id="album",
    )
    photo1 = make_piece(Message.model_validate(media))
    photo2 = make_piece(Message.model_validate({**media, "message_id": 3}))
    assert build_request([photo1, photo2])[0] == "send_media_group"
    try:
        make_piece(msg.model_copy(update={"has_protected_content": True}))
    except ValueError:
        pass
    else:
        raise AssertionError("Protected post was accepted")

    c = STORE.create(OWNER)
    cid = c["id"]
    # Pressing Done while an album is arriving must retain the upload state.
    await feed(OWNER, f"arc:content:{cid}")
    await feed(
        OWNER,
        **{
            "text": None,
            "photo": media["photo"],
            "caption": "Caption",
            "media_group_id": "album",
        },
    )
    context = FSMContext(
        storage=fixture.app.dp.storage,
        key=StorageKey(bot_id=bot.id, chat_id=OWNER, user_id=OWNER),
    )
    await feed(OWNER, f"arc:done:{cid}")
    assert await context.get_state(), (
        "Early Done discarded the state before remaining album pieces arrived"
    )
    await feed(
        OWNER,
        **{
            "text": None,
            "photo": media["photo"],
            "caption": "Part 2",
            "media_group_id": "album",
        },
    )
    assert len((await context.get_data())["ar_content"]) == 2
    assert STORE.get(OWNER, cid)["content"] == [], "Upload was saved before explicit confirmation"
    with patch("autoresponder_admin.now", return_value=now() + timedelta(seconds=3)):
        await feed(OWNER, f"arc:done:{cid}")
    assert len(STORE.get(OWNER, cid)["content"]) == 2
    await feed(OWNER, f"arc:view:{cid}")
    assert "5–20 сек., случайная" in api.calls[-1].text
    STORE.configure(OWNER, cid, "content", [])
    STORE.configure(OWNER, cid, "senders", [ACCOUNT])
    STORE.configure(OWNER, cid, "recipient_limit", 2)
    STORE.add_content(OWNER, cid, piece)
    STORE.add_content(OWNER, cid, piece)  # duplicate update idempotent
    c = STORE.get(OWNER, cid)
    assert len(c["content"]) == 1
    audience = STORE.audience(OWNER, cid)
    assert len(audience["fresh"]) == 2 and audience["unanswered"] == 1
    STORE.configure(OWNER, cid, "premium_only", True)
    assert STORE.audience(OWNER, cid)["fresh"] == [(ACCOUNT, 43001)]
    STORE.configure(OWNER, cid, "premium_only", False)
    denied(STORE.start, OWNER, cid, c["revision"])  # stale preview
    c = STORE.get(OWNER, cid)
    await feed(OWNER, f"arc:view:{cid}")
    await feed(OWNER, f"arc:senders:{cid}:0")
    await feed(OWNER, "ara:search")
    await feed(OWNER, text=str(A))
    wid = STORE.users(OWNER, query=str(A))[0][0]["id"]
    for action in ("card", "text", "link", "refresh"):
        await feed(OWNER, f"ara:{action}:{wid}")
    with patch("autoresponder_admin.now", return_value=now() + timedelta(seconds=3)):
        await feed(OWNER, f"arc:preview:{cid}")
    assert not errors, errors
    # Preflight runs outside main update handling; sends require explicit launch.
    before = sum(
        bool(getattr(call, "business_connection_id", None)) for call in api.calls
    )
    assert STORE.get(OWNER, cid)["status"] == "draft"
    api.connection_gate, api.connection_entered = asyncio.Event(), asyncio.Event()
    await asyncio.wait_for(feed(OWNER, f"arc:launch:{cid}:{c['revision']}"), 2)
    await asyncio.wait_for(api.connection_entered.wait(), 2)
    await asyncio.wait_for(feed(A, "ar:home"), 2)
    api.connection_gate.set()
    await asyncio.wait_for(ADMIN_ENGINE.tasks[cid], 3)
    api.connection_gate = None
    assert STORE.get(OWNER, cid)["status"] == "running"
    second = STORE.create(OWNER)
    STORE.configure(OWNER, second["id"], "senders", [ACCOUNT])
    STORE.add_content(OWNER, second["id"], piece)
    denied(STORE.start, OWNER, second["id"], STORE.get(OWNER, second["id"])["revision"])
    first = STORE.next_id()
    api.fail_next = "rate"
    await ADMIN_ENGINE.process(bot, first)
    with db.session() as s, s.begin():
        row = s.get(ReplyOutgoing, first)
        assert row.status == "pending" and row.attempts == 1
        row.available_at = now()
    # Explicit retry after Telegram rate limit; exactly one confirmed message.
    retry_at = now() + timedelta(seconds=BROADCAST_DELAY_MAX_SECONDS)
    with patch("autoresponder_admin_store.now", return_value=retry_at):
        await ADMIN_ENGINE.process(bot, first)
        assert STORE.next_id() is None, "Campaign ignored the recipient delay"
    with patch(
        "autoresponder_admin_store.now",
        return_value=retry_at + timedelta(seconds=BROADCAST_DELAY_MAX_SECONDS),
    ):
        second_key = STORE.next_id()
        api.fail_next = "network"
        await ADMIN_ENGINE.process(bot, second_key)
    assert STORE.entry(OWNER, second_key)["status"] == "unknown"
    assert STORE.next_id() is None
    STORE.complete()
    assert STORE.get(OWNER, cid)["status"] == "completed"
    assert STORE.report(OWNER, cid) == {"sent": 1, "unknown": 1}
    assert (
        sum(bool(getattr(call, "business_connection_id", None)) for call in api.calls)
        > before
    )
    for callback in (
        f"arc:view:{cid}",
        f"arh:list:{cid}:0:0:all",
        f"arh:entry:{first}",
        f"arh:post:{first}",
        f"arh:csv:{cid}:0",
    ):
        await feed(OWNER, callback)
    rows, _, total = STORE.history(OWNER, campaign=cid, export=True)
    assert total == 2 and history_csv(rows).startswith(b"\xef\xbb\xbf")
    await feed(OWNER, "arh:search")
    await feed(OWNER, text="@old_name")
    assert not errors, errors

    # Previous deliveries reserve 72 hours across campaigns. Use fresh contacts
    # to exercise recovery and rebinding without bypassing that safety rule.
    repo.change(A, "enabled", True)
    await incoming(43010, "recovery_first")
    await AUTOMATION.process_job(bot, repo.claim(ReplyJob))
    await incoming(43011, "recovery_second")
    await AUTOMATION.process_job(bot, repo.claim(ReplyJob))
    repo.change(A, "enabled", False)
    # Pause, restart uncertainty, replacement and blocked sender rechecks.
    cid2 = second["id"]
    STORE.start(OWNER, cid2, STORE.get(OWNER, cid2)["revision"])
    key = STORE.next_id()
    STORE.status(OWNER, cid2, "paused")
    assert STORE.begin(key) is None
    STORE.status(OWNER, cid2, "running")
    assert STORE.begin(key)
    repo.recover()
    assert STORE.get(OWNER, cid2)["status"] == "paused"
    assert STORE.entry(OWNER, key)["status"] == "unknown"
    STORE.status(OWNER, cid2, "running")
    bind(api, A, 42004, "replacement", create=False)
    with patch(
        "autoresponder_admin_store.now",
        return_value=now() + timedelta(seconds=BROADCAST_DELAY_MAX_SECONDS),
    ):
        key2 = STORE.next_id()
        assert STORE.begin(key2) is None
    assert STORE.entry(OWNER, key2)["status"] == "skipped"
    STORE.complete()
    # Automatic replies and broadcasts share global history and preserve original post.
    repo.change(A, "enabled", True)
    capture("replacement", 43020)
    await AUTOMATION.process_inbox(bot, repo.claim(ReplyInbox))
    await AUTOMATION.process_job(bot, repo.claim(ReplyJob))
    outgoing = STORE.history(OWNER, peer=43020)[0]
    assert (
        len(outgoing) == 1
        and outgoing[0]["source"] == "auto"
        and outgoing[0]["status"] == "sent"
    )
    assert outgoing[0]["telegram_date"] and outgoing[0]["message_ids"]
    assert STORE.summary(OWNER)["sent"] == 6
    # Access revocation immediately prevents queued sends and doesn't allow main account.
    capture("replacement", 43021)
    await AUTOMATION.process_inbox(bot, repo.claim(ReplyInbox))
    with db.session() as s, s.begin():
        s.scalar(select(db.Worker).where(db.Worker.tg_id == A)).is_blocked = True
    row = repo.claim(ReplyJob)
    assert row is None or repo.begin_send(row["id"], "button") is None
    assert STORE.history(OWNER, peer=43021)[2] == 0
    with db.session() as s, s.begin():
        s.scalar(select(db.Worker).where(db.Worker.tg_id == A)).is_blocked = False
    assert not repo.snapshot(A)["enabled"], "Unblocking silently resumed automation"

    replacement_id = 42004
    actor_binding = STORE.account_binding(OWNER, replacement_id)
    worker_id, revision = actor_binding["worker_id"], actor_binding["binding_revision"]
    with db.session() as s, s.begin():
        account = s.get(ReplyAccount, replacement_id)
        account.name, account.username = "Рабочий аккаунт", "Work_Handle"
        s.get(db.Worker, worker_id).username = "worker_primary"
    for query in (str(replacement_id), "https://t.me/WORK_handle", "@work_handle", "РАБОЧИЙ"):
        rows, page, total = STORE.find_bound_accounts(OWNER, query)
        assert (page, total, rows[0]["worker_id"]) == (0, 1, worker_id), query
    for query in (str(A), "@worker_primary", str(ACCOUNT)):
        assert STORE.find_bound_accounts(OWNER, query)[2] == 0, query
    denied(STORE.find_bound_accounts, A, str(replacement_id))
    denied(repo.disconnect_by_owner, A, worker_id, replacement_id, revision)
    denied(repo.disconnect_by_owner, OWNER, worker_id, replacement_id, revision - 1)

    def callbacks_since(start):
        return {button.callback_data for call in api.calls[start:] if getattr(call, "reply_markup", None)
                for row in call.reply_markup.inline_keyboard for button in row}

    await feed(OWNER, "ara:account_search")
    start = len(api.calls)
    await feed(OWNER, text="@work_handle")
    assert f"ara:account_card:{replacement_id}" in callbacks_since(start)
    start = len(api.calls)
    await feed(OWNER, f"ara:account_card:{replacement_id}")
    assert f"ara:detach:{worker_id}:{replacement_id}:{revision}" in callbacks_since(start)
    assert "ara:account_found:0" in callbacks_since(start)
    start = len(api.calls)
    await feed(OWNER, f"ara:detach:{worker_id}:{replacement_id}:{revision}")
    confirm_detach = f"ara:detach_ok:{worker_id}:{replacement_id}:{revision}"
    assert confirm_detach in callbacks_since(start)
    assert STORE.account_binding(OWNER, replacement_id)["worker_id"] == worker_id

    repo.change(A, "enabled", True)
    capture("replacement", 43022)
    await AUTOMATION.process_inbox(bot, repo.claim(ReplyInbox))
    stale_link = repo.new_pairing(A)
    with db.session() as s, s.begin():
        # The owner must be able to release a binding even if its worker is blocked.
        s.get(db.Worker, worker_id).is_blocked = True
    await feed(OWNER, confirm_detach)
    denied(STORE.account_binding, OWNER, replacement_id)
    assert STORE.find_bound_accounts(OWNER, str(replacement_id))[2] == 0
    with db.session() as s, s.begin():
        assert s.get(ReplyAccount, replacement_id).worker_id is None
        assert s.scalar(select(ReplyJob.status).where(ReplyJob.peer_id == 43022)) == "cancelled"
        assert s.scalar(select(ReplyNotice.id).where(ReplyNotice.chat_id == A,
            ReplyNotice.text.contains("отвязан владельцем"))) is not None
        assert s.scalar(select(db.AdminAuditLog.id).where(
            db.AdminAuditLog.action_key == "worker_autoresponder_detached")) is not None
        s.get(db.Worker, worker_id).is_blocked = False
    denied(repo.claim_pairing, stale_link, connection(replacement_id, "replacement").user)
    assert repo.snapshot(A)["button_url"] == "https://t.me/test"

    bind(api, B, replacement_id, "replacement", create=False)
    new_worker_id = STORE.account_binding(OWNER, replacement_id)["worker_id"]
    assert new_worker_id != worker_id
    denied(repo.disconnect_by_owner, OWNER, worker_id, replacement_id, revision)
    start = len(api.calls)
    await feed(OWNER, f"ara:account_card:{replacement_id}")
    assert f"ara:card:{new_worker_id}" in callbacks_since(start)
    assert not errors, errors
    print(
        "AUTORESPONDER_ADMIN_OK: owner guards, broadcasts, binding search, forced detach, transfer and history"
    )


if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

    async def run():
        try:
            await checks()
        finally:
            await ADMIN_ENGINE.close()
            await db.async_engine.dispose()

    try:
        db.ensure_schema()
        asyncio.run(run())
    finally:
        db.engine.dispose()
        fixture.scratch.cleanup()
