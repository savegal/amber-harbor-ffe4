"""Read-only screens, routing under SQL pressure and PostgreSQL FK lock cycles."""
# ruff: noqa: E402 -- fixture installs isolated credentials before app imports.
from __future__ import annotations

import argparse
import asyncio
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import sys
import threading
import time
from unittest.mock import patch
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import check_autoresponder_regressions as fixture
from aiogram import Bot
from aiogram.types import Message, Update
from sqlalchemy import event, func, select, text
from sqlalchemy.exc import DBAPIError

import autoresponder_request_ui as request_ui
import autoresponder_ui as ui
from autoresponder_admin import authorize
from autoresponder_models import ReplyAccount, ReplyOutgoing, ReplyRequestMessageConfig
from autoresponder_requests import REQUEST_STORE as STORE
from autoresponder_service import AUTOMATION, ReplyError, now, run_db

db = fixture.db
OWNER, OTHER, ACCOUNT = 999, 991301, 991302


def row(worker, peer):
    return ReplyOutgoing(id=uuid4().hex, worker_id=worker, account_id=ACCOUNT,
        peer_id=peer, connection_id="locks", source="request", status="pending",
        content='[{"kind":"message","kwargs":{"text":"Post"}}]',
        created_at=now(), available_at=now(), binding_revision=0)


def wait_for(predicate, timeout=3):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(.01)
    raise AssertionError("Synchronization barrier timed out")


async def checks(legacy):
    with db.session() as s, s.begin():
        s.add_all([db.Worker(tg_id=OWNER, display_name="Owner", is_approved=True),
                   db.Worker(tg_id=OTHER, display_name="Worker", is_approved=True)])
        s.flush()
        worker_id = s.scalar(select(db.Worker.id).where(db.Worker.tg_id == OTHER))
        owner_id = s.scalar(select(db.Worker.id).where(db.Worker.tg_id == OWNER))
        s.add(ReplyAccount(tg_id=ACCOUNT, worker_id=worker_id, name="Test"))
    statements = []

    def capture(_conn, _cursor, statement, *_args):
        statements.append(statement.upper())

    event.listen(db.engine, "before_cursor_execute", capture)
    try:
        first = STORE.snapshot(OWNER)
    finally:
        event.remove(db.engine, "before_cursor_execute", capture)
    assert not first["enabled"] and first["revision"] == first["generation"] == 0
    assert first["content"] == [] and first["condition"] == "request" and first["counts"] == {}
    if not legacy:
        assert all("FOR UPDATE" not in sql and not sql.lstrip().startswith(("INSERT", "UPDATE")) for sql in statements)
        with db.session() as s:
            assert s.get(ReplyRequestMessageConfig, 1) is None, "Opening a screen created settings"
    try:
        STORE.snapshot(OTHER)
    except ReplyError:
        pass
    else:
        raise AssertionError("A delegated user read owner settings")

    # The first actual mutation creates defaults, preserving revision/CAS.
    post = [{"kind": "message", "kwargs": {"text": "Configured post"}}]
    STORE.save(OWNER, post, first["revision"])
    assert STORE.snapshot(OWNER)["content"] == post

    api = fixture.fixture.API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    message = Message(message_id=1, date=now(), chat={"id": OWNER, "type": "private"},
                      from_user={"id": OWNER, "is_bot": False, "first_name": "Owner"}).as_(bot)
    update = Update(update_id=700001, message=message)
    drawn = []

    async def draw(_bot, worker, body, markup, **kwargs):
        drawn.append((worker.tg_id, body))

    with patch.object(AUTOMATION.repo, "snapshot", side_effect=AssertionError("EXTRA_PROFILE_SNAPSHOT")), \
         patch.object(ui, "edit_panel", side_effect=draw):
        try:
            await ui.show(message, OWNER, "Prepared screen", ui.keyboard([[("Back", "ar:home")]]))
        except AssertionError as exc:
            assert legacy and str(exc) == "EXTRA_PROFILE_SNAPSHOT"
        else:
            assert not legacy and drawn == [(OWNER, "Prepared screen")]

    if db.engine.dialect.name == "postgresql":
        with ThreadPoolExecutor(max_workers=2) as pool:
            # A writer holds config and owner rows. A display must still read
            # the committed version without locking either row.
            with db.session() as holder, holder.begin():
                holder.scalar(select(ReplyRequestMessageConfig).where(ReplyRequestMessageConfig.id == 1).with_for_update())
                holder.scalar(select(db.Worker).where(db.Worker.id == owner_id).with_for_update())
                future = pool.submit(STORE.snapshot, OWNER)
                await asyncio.wait([asyncio.wrap_future(future)], timeout=2)
                was_blocked = not future.done()
                assert was_blocked == legacy, ("snapshot waits for writer", was_blocked)
            assert future.result(timeout=3)["content"] == post
            print(f"PASS snapshot_writer_blocked={was_blocked}", flush=True)

        # Saturate the exact four optional SQL workers with a config wait.
        entered = [threading.Event() for _ in range(4)]

        def background(index):
            with db.session() as s, s.begin():
                entered[index].set()
                s.scalar(select(ReplyRequestMessageConfig).where(ReplyRequestMessageConfig.id == 1).with_for_update())

        async def handler(_event, _data):
            return "MAIN_REACHED"

        with db.session() as holder, holder.begin():
            holder.scalar(select(ReplyRequestMessageConfig).where(ReplyRequestMessageConfig.id == 1).with_for_update())
            pending = [asyncio.create_task(run_db(background, i)) for i in range(4)]
            for _ in range(300):
                if all(e.is_set() for e in entered):
                    break
                await asyncio.sleep(.01)
            assert all(e.is_set() for e in entered)
            routing = asyncio.create_task(ui.AutomationIngressMiddleware()(handler, update, {}))
            auth = asyncio.create_task(authorize(OWNER))
            screen = asyncio.create_task(request_ui.home(message, OWNER))
            with patch.object(ui, "edit_panel", side_effect=draw):
                if legacy:
                    await asyncio.sleep(.2)
                else:
                    # This is a lock-independence check, not a machine-speed
                    # benchmark. Allow cold Windows connections under a suite.
                    await asyncio.wait([routing, auth, screen], timeout=2)
                assert routing.done() != legacy, "Main command routing shares blocked background SQL"
                if not legacy:
                    assert auth.done() and screen.done(), "Owner UI still shares blocked background SQL"
                    assert await routing == "MAIN_REACHED"
                    await auth
                    await screen
            # Leave the transaction before waiting on the blocked background.
        await asyncio.gather(*pending)
        await routing
        await auth
        await screen
        print("PASS main routing and prepared owner screen under four blocked SQL workers", flush=True)

        # FK insertion also takes a key-share lock on Worker. With old ordering
        # begin() holds Worker and waits for config while enqueue holds config
        # and inserts a child of that Worker: a real PostgreSQL deadlock.
        with db.session() as s, s.begin():
            outgoing = row(worker_id, 991401)
            s.add(outgoing)
            outgoing_id = outgoing.id
        with ThreadPoolExecutor(max_workers=1) as pool:
            errors = []
            try:
                with db.session() as holder, holder.begin():
                    holder.execute(text("SET LOCAL deadlock_timeout = '100ms'"))
                    holder.execute(text("SET LOCAL statement_timeout = '3000ms'"))
                    holder.scalar(select(ReplyRequestMessageConfig).where(ReplyRequestMessageConfig.id == 1).with_for_update())
                    pid = holder.scalar(select(func.pg_backend_pid()))
                    future = pool.submit(STORE.begin, outgoing_id)

                    def waiting():
                        with db.engine.connect() as connection:
                            return bool(connection.scalar(text("SELECT count(*) FROM pg_stat_activity "
                                "WHERE pid <> :pid AND datname = current_database() "
                                "AND wait_event_type = 'Lock' AND query LIKE '%ar_request_message_config%'"), {"pid": pid}))

                    await asyncio.to_thread(wait_for, waiting)
                    holder.add(row(worker_id, 991402))
                    holder.flush()
            except DBAPIError as exc:
                errors.append(getattr(exc.orig, "sqlstate", None))
            try:
                future.result(timeout=4)
            except DBAPIError as exc:
                errors.append(getattr(exc.orig, "sqlstate", None))
            assert ("40P01" in errors) == legacy, errors
            assert legacy or all(code == "55P03" for code in errors), errors
            if errors and not legacy:
                with db.session() as s:
                    queued = s.get(ReplyOutgoing, outgoing_id)
                    assert queued.status == "pending" and not queued.attempts
            print(f"PASS PostgreSQL foreign-key cycle SQLSTATE={errors or 'none'}", flush=True)

        if not legacy:
            # Revocation committed while save() waits for config must win over
            # the earlier read of the same Worker in SQLAlchemy's identity map.
            revision = STORE.snapshot(OWNER)["revision"]
            with ThreadPoolExecutor(max_workers=1) as pool:
                with db.session() as holder, holder.begin():
                    holder.scalar(select(ReplyRequestMessageConfig).where(ReplyRequestMessageConfig.id == 1).with_for_update())
                    pid = holder.scalar(select(func.pg_backend_pid()))
                    future = pool.submit(STORE.save, OWNER,
                        [{"kind": "message", "kwargs": {"text": "Must not save"}}], revision)

                    def mutation_waiting():
                        with db.engine.connect() as connection:
                            return bool(connection.scalar(text("SELECT count(*) FROM pg_stat_activity "
                                "WHERE pid <> :pid AND datname = current_database() "
                                "AND wait_event_type = 'Lock' AND query LIKE '%ar_request_message_config%'"), {"pid": pid}))

                    await asyncio.to_thread(wait_for, mutation_waiting)
                    holder.get(db.Worker, owner_id).is_blocked = True
                try:
                    future.result(timeout=3)
                except ReplyError:
                    pass
                else:
                    raise AssertionError("A queued mutation reused stale owner permissions")
            with db.session() as s, s.begin():
                config = s.get(ReplyRequestMessageConfig, 1)
                assert config.revision == revision and config.content.find("Must not save") == -1
                s.get(db.Worker, owner_id).is_blocked = False
            print("PASS access revoked while config lock was pending", flush=True)
    else:
        print("SKIP PostgreSQL-specific row lock and FK concurrency cases", flush=True)

    if not legacy:
        # Prepared text must never bypass a freshly revoked access decision.
        with db.session() as s, s.begin():
            s.get(db.Worker, owner_id).is_blocked = True
        with patch.object(ui, "edit_panel", side_effect=AssertionError("EXPOSED_PANEL")):
            try:
                await ui.show(message, OWNER, "Private", ui.keyboard([[("Back", "ar:home")]]))
            except ReplyError:
                pass
            else:
                raise AssertionError("Revoked owner saw a prepared screen")
    await bot.session.close()
    print("REQUEST_LOCKS_OK " + ("legacy failures reproduced" if legacy else "read-only views, routing, lock order and permissions"), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--expect-legacy", action="store_true")
    args = parser.parse_args()

    async def run():
        try:
            await checks(args.expect_legacy)
        finally:
            await db.async_engine.dispose()

    try:
        db.ensure_schema()
        asyncio.run(run())
    finally:
        db.engine.dispose()
        fixture.fixture.scratch.cleanup()
