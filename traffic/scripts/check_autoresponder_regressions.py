"""Reproductions for the account automation audit; temporary DB and fake API."""

# ruff: noqa: E402 -- fixture config must be set before importing the app.
from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import sys
import threading
from concurrent.futures import ThreadPoolExecutor

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts import check_profile_autoresponder as fixture
from aiogram import Bot
from aiogram.methods import GetBusinessConnection
from aiogram.types import BusinessConnection, Message, Update, User
from sqlalchemy import event as sql_event, update
from autoresponder_models import ReplyInbox, ReplyJob, ReplyPairing
from autoresponder_service import Automation, Repository, now
from traffic_link_policy import SNAPSHOT_KEY, store_subscriptions

db = fixture.db
repo = Repository()
serial = 10000


async def no_wait():
    pass


def connection(account, key, *, enabled=True, reply=True):
    return BusinessConnection(
        id=key,
        user=User(id=account, is_bot=False, first_name="Work"),
        user_chat_id=account,
        date=now(),
        is_enabled=enabled,
        rights=dict(can_reply=reply, can_read_messages=False),
    )


def bind(api, worker, account, key, *, create=True):
    if create:
        with db.session() as s, s.begin():
            s.add(
                db.Worker(tg_id=worker, display_name="Audit worker", is_approved=True)
            )
    event = connection(account, key)
    api.connections[key] = event
    fixture.approve_pairing(repo, fixture.CFG.ADMIN_IDS[0], worker)
    token = repo.new_pairing(worker)
    ticket = repo.claim_pairing(token, event.user)
    repo.observe_connection(event, 10)
    repo.confirm(worker, ticket, key)
    data = json.loads(db.get_setting(SNAPSHOT_KEY) or "{}")
    expiry = int(now().timestamp()) + 3600
    store_subscriptions({**data.get("subscriptions", {}), str(worker): expiry})
    repo.change(worker, "button_url", "https://t.me/test")
    repo.change(worker, "delay_seconds", 0)
    # These regression scenarios exercise a single message with a URL button.
    # Keep that choice explicit instead of depending on the product default.
    repo.change(worker, "use_button", True)
    repo.change(worker, "enabled", True)
    return event


def capture(key, peer, msg_id=1):
    msg = Message.model_validate(
        dict(
            message_id=msg_id,
            date=int(now().timestamp()),
            chat=dict(id=peer, type="private"),
            from_user=dict(id=peer, is_bot=False, first_name="Lead"),
            text="Hello",
            business_connection_id=key,
        )
    )
    repo.capture(msg, 100 + msg_id)


async def apply_all(bot, engine):
    for _ in range(20):
        row = repo.claim(ReplyInbox)
        if row is None:
            return
        await engine.process_inbox(bot, row)
    raise AssertionError("Inbox did not drain")


async def feed(bot, worker, data):
    global serial
    serial += 1
    update_obj = Update.model_validate(
        dict(
            update_id=serial,
            callback_query=dict(
                id=str(serial),
                from_user=dict(id=worker, is_bot=False, first_name="Audit worker"),
                chat_instance="audit",
                data=data,
                message=dict(
                    message_id=100,
                    date=int(now().timestamp()),
                    chat=dict(id=worker, type="private"),
                    from_user=dict(id=bot.id, is_bot=True, first_name="Bot"),
                    text="Panel",
                ),
            ),
        ),
        context={"bot": bot},
    )
    await fixture.app.dp.feed_update(bot, update_obj)


async def inbox_off_on():
    api = fixture.API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    engine = Automation(repo)
    engine.pacer.wait = no_wait
    bind(api, 11001, 21001, "off-on")
    capture("off-on", 31001)
    repo.change(11001, "enabled", False)
    repo.change(11001, "enabled", True)
    await apply_all(bot, engine)
    result = repo.snapshot(11001)
    assert result["queued"] == 0, "Old inbox message revived after off/on"
    assert result["people"] == 1, "Cancelling a reply must preserve the incoming fact"


async def inbox_before_enable():
    api = fixture.API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    engine = Automation(repo)
    engine.pacer.wait = no_wait
    bind(api, 11002, 21002, "before-enable")
    repo.change(11002, "enabled", False)
    capture("before-enable", 31002)
    repo.change(11002, "enabled", True)
    await apply_all(bot, engine)
    assert repo.snapshot(11002)["queued"] == 0, (
        "Enabling sent an incoming message received while off"
    )


async def stale_disconnect():
    api = fixture.API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    bind(api, 11003, 21003, "disconnect-old")
    await feed(bot, 11003, "ar:disconnect")
    old_confirmation = api.calls[-1].reply_markup.inline_keyboard[0][0].callback_data
    bind(api, 11003, 21004, "disconnect-new", create=False)
    await feed(bot, 11003, old_confirmation)
    assert repo.snapshot(11003)["active_account_id"] == 21004, (
        "Old confirmation disconnected the new account"
    )


async def stale_refresh():
    class DelayedAPI(fixture.API):
        def __init__(self):
            super().__init__()
            self.entered, self.release = asyncio.Event(), asyncio.Event()

        async def make_request(self, bot, method, timeout=None):
            if isinstance(method, GetBusinessConnection):
                snapshot = self.connections[method.business_connection_id]
                self.entered.set()
                await self.release.wait()
                return snapshot
            return await super().make_request(bot, method, timeout)

    api = DelayedAPI()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    engine = Automation(repo)
    event = bind(api, 11004, 21005, "refresh-race")
    api.connections[event.id] = event.model_copy(update={"is_enabled": False})
    task = asyncio.create_task(engine.refresh(bot, event.id))
    await api.entered.wait()
    repo.observe_connection(event, 50)
    api.release.set()
    await task
    result = repo.snapshot(11004)
    assert result["connection_enabled"] and result["enabled"], (
        "Stale RPC overwrote a newer Telegram event"
    )


async def missing_rights_event():
    api = fixture.API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    engine = Automation(repo)
    engine.pacer.wait = no_wait
    event = bind(api, 11005, 21006, "missed-rights")
    capture(event.id, 31005)
    await apply_all(bot, engine)
    # Telegram rejects the send; its connection lookup already reports lost rights.
    # No business_connection update was delivered to the bot.
    api.connections[event.id] = event.model_copy(update={"is_enabled": False})
    api.fail_next = "bad_request"
    await engine.process_job(bot, repo.claim(ReplyJob))
    assert not repo.snapshot(11005)["enabled"], (
        "Rejected connection still appeared working after a send failure"
    )


async def pairing_claim_loses_to_another_worker():
    api = fixture.API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    try:
        with db.session() as s, s.begin():
            s.add_all([
                db.Worker(tg_id=11007, display_name="First worker", is_approved=True),
                db.Worker(tg_id=11008, display_name="Second worker", is_approved=True),
            ])
        shared = connection(21012, "same-candidate")
        intended = connection(21013, "intended-candidate")
        for event in (shared, intended):
            api.connections[event.id] = event
            repo.observe_connection(event)

        for worker in (11007, 11008):
            fixture.approve_pairing(repo, fixture.CFG.ADMIN_IDS[0], worker)
        first_link = repo.new_pairing(11007)
        second_link = repo.new_pairing(11008)
        old_confirmation = repo.claim_pairing(second_link, shared.user)
        first_ticket = repo.claim_pairing(first_link, shared.user)
        repo.confirm(11007, first_ticket, shared.id)
        try:
            repo.claim_pairing(second_link, shared.user)
        except fixture.ReplyError as exc:
            assert "уже привязан" in str(exc)
        else:
            raise AssertionError("A bound account was allowed to claim the other link")

        new_confirmation = repo.claim_pairing(second_link, intended.user)
        assert new_confirmation != old_confirmation
        await feed(bot, 11008, "ar:confirm:" + old_confirmation)
        assert repo.snapshot(11008)["active_account_id"] is None
        await feed(bot, 11008, "ar:confirm:" + new_confirmation)
        assert repo.snapshot(11008)["active_account_id"] == intended.user.id
        assert repo.snapshot(11007)["active_account_id"] == shared.user.id
    finally:
        await bot.session.close()


async def simultaneous_pairing():
    with db.session() as s, s.begin():
        s.add(db.Worker(tg_id=11006, display_name="Pairing race", is_approved=True))
    fixture.approve_pairing(repo, fixture.CFG.ADMIN_IDS[0], 11006)
    token = repo.new_pairing(11006)
    first_locked, second_read, release = (
        threading.Event(),
        threading.Event(),
        threading.Event(),
    )

    def before(_conn, _cursor, statement, _parameters, _context, _many):
        if (
            threading.current_thread().name.endswith("_1")
            and "FROM workers" in statement
            and "FOR UPDATE" in statement
        ):
            second_read.set()  # Its first ticket read has already been mapped.

    def after(_conn, _cursor, statement, _parameters, _context, _many):
        if (
            threading.current_thread().name.endswith("_0")
            and "FROM workers" in statement
            and "FOR UPDATE" in statement
        ):
            first_locked.set()
            assert release.wait(5), "Pairing race barrier timed out"

    sql_event.listen(db.engine, "before_cursor_execute", before)
    sql_event.listen(db.engine, "after_cursor_execute", after)
    results = []
    try:
        with ThreadPoolExecutor(max_workers=2, thread_name_prefix="pair_audit") as pool:
            first = pool.submit(
                repo.claim_pairing,
                token,
                User(id=21010, is_bot=False, first_name="One"),
            )
            assert first_locked.wait(5), "First claim did not acquire worker lock"
            second = pool.submit(
                repo.claim_pairing,
                token,
                User(id=21011, is_bot=False, first_name="Two"),
            )
            assert second_read.wait(5), "Second claim did not read the original ticket"
            release.set()
            for future in (first, second):
                try:
                    results.append(future.result(timeout=10))
                except fixture.ReplyError:
                    results.append(None)
    finally:
        release.set()
        sql_event.remove(db.engine, "before_cursor_execute", before)
        sql_event.remove(db.engine, "after_cursor_execute", after)
    assert sum(value is not None for value in results) == 1, (
        "Both accounts claimed the same one-use link"
    )
    with db.session() as s:
        ticket = s.get(ReplyPairing, next(value for value in results if value))
        assert ticket.account_id == 21010, "The second account replaced the first claim"


async def checks():
    failures = []
    tests = [
        inbox_off_on,
        inbox_before_enable,
        stale_disconnect,
        stale_refresh,
        missing_rights_event,
        pairing_claim_loses_to_another_worker,
    ]
    if db.engine.dialect.name == "postgresql":
        tests.append(simultaneous_pairing)
    for test in tests:
        try:
            await test()
            print("PASS", test.__name__)
        except Exception as exc:
            failures.append(test.__name__)
            print("FAIL", test.__name__, type(exc).__name__, str(exc))
        finally:
            with db.session() as s, s.begin():
                s.execute(
                    update(ReplyJob)
                    .where(ReplyJob.status.in_(["queued", "processing"]))
                    .values(status="cancelled")
                )
                s.execute(
                    update(ReplyInbox)
                    .where(ReplyInbox.status.in_(["queued", "processing"]))
                    .values(status="done")
                )
    assert not failures, failures
    print("AUTORESPONDER_AUDIT_REGRESSIONS_OK")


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
        fixture.scratch.cleanup()
