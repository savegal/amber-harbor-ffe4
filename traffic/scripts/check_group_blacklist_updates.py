"""Offline checks: committed blacklist additions immediately check team members."""
from __future__ import annotations

import asyncio
import os
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
scratch = tempfile.TemporaryDirectory(prefix="statbot_group_blacklist_updates_")
os.environ.update(
    DATABASE_URL=os.environ.get("GROUP_BLACKLIST_TEST_DATABASE_URL")
        or "sqlite:///" + (Path(scratch.name) / "check.db").as_posix(),
    APP_ENV="development", ADMIN_IDS="123", BOT_TOKEN="123456:TESTTOKEN",
)

import db  # noqa: E402
import group_existing as existing  # noqa: E402
import group_guard as guard  # noqa: E402
import greeting_service as greetings  # noqa: E402
import channel_admin_service as admins  # noqa: E402

GROUP = -100321


class FakeBot:
    def __init__(self):
        self.lookups = []
        self.banned = []
        self.members = {}
        self.username = {}
        self.lookup_started = asyncio.Event()
        self.lookup_release = None

    async def get_chat(self, chat_id):
        return SimpleNamespace(id=chat_id, type="supergroup", title="Команда")

    async def get_me(self):
        return SimpleNamespace(id=777)

    async def get_chat_member(self, chat_id, user_id):
        if user_id == 777:
            return SimpleNamespace(status="administrator", can_restrict_members=True,
                                   can_invite_users=True)
        self.lookups.append((chat_id, user_id))
        self.lookup_started.set()
        if self.lookup_release is not None:
            await self.lookup_release.wait()
        return SimpleNamespace(status=self.members.get(user_id, "member"),
                               user=SimpleNamespace(id=user_id, is_bot=False,
                                    username=self.username.get(user_id), full_name=f"User {user_id}"))

    async def ban_chat_member(self, chat_id, user_id, **kwargs):
        assert kwargs.get("revoke_messages") is True
        self.banned.append((chat_id, user_id))
        self.members[user_id] = "kicked"

    async def send_message(self, *_args, **_kwargs):
        pass


async def eventually(predicate):
    async def wait():
        while not predicate():
            await asyncio.sleep(0.01)
    await asyncio.wait_for(wait(), timeout=3.0)


async def settled():
    # Each test waits for the operation itself; this is only a short quiet
    # window for assertions that an operation must not occur.
    await asyncio.sleep(0.12)


async def checks():
    db.ensure_schema()
    bot = FakeBot()
    await guard.set_group(bot, GROUP, 123)
    existing._take_blacklist_checks()
    existing._BLACKLIST_WAKE.clear()
    finished = {}
    check_member = existing._check_blacklisted_member

    async def observed_check(bot, user_id):
        await check_member(bot, user_id)
        finished[user_id] = finished.get(user_id, 0) + 1

    with patch.object(existing, "_LOOKUP_SPACING_SECONDS", 0), \
            patch.object(existing, "_check_blacklisted_member", observed_check):
        worker = asyncio.create_task(existing._run_blacklist_checks(bot))
        try:
            await asyncio.sleep(0)
            # A thread committing a manual addition wakes the loop immediately.
            # Even a full scan's lock cannot hold up the targeted check.
            async with existing._SCAN_LOCK:
                assert await asyncio.to_thread(greetings.add_blacklist, [501], [], 123) == (1, 0)
                await eventually(lambda: finished.get(501) == 1)
                assert (GROUP, 501) in bot.banned
            assert bot.lookups == [(GROUP, 501)], "Only changed IDs must be checked"
            await guard.drain_alerts()
            with db.session() as s:
                row = s.query(db.TeamGroupGuardEvent).filter_by(user_tg_id=501).one()
                assert row.status == "removed" and row.source_kind == "existing"
                assert s.query(db.Lead).count() == 0

            # Re-adding an existing rule is not a new membership check.
            previous = len(bot.lookups)
            assert await asyncio.to_thread(greetings.add_blacklist, [501], [], 123) == (0, 0)
            await settled()
            assert len(bot.lookups) == previous

            # Automatic admin discovery uses the same commit hook.
            def discover_admin():
                with db.session() as s, s.begin():
                    admins.confirm_admin_tx(s, 502, name="New admin")
            await asyncio.to_thread(discover_admin)
            await eventually(lambda: finished.get(502) == 1)
            assert (GROUP, 502) in bot.banned

            # Known usernames resolve to IDs without a full group scan.
            with db.session() as s, s.begin():
                s.add(db.Worker(tg_id=503, username="@MiXeDnAmE", is_approved=False))
            bot.username[503] = "MixedName"
            await asyncio.to_thread(greetings.add_blacklist, [], ["MiXeDnAmE"], 123)
            await eventually(lambda: finished.get(503, 0) >= 2)
            assert (GROUP, 503) in bot.banned
            with db.session() as s:
                assert s.get(db.GreetingBlacklistId, 503).source == "username_match"

            # Flushing never acts before commit; rollback never publishes.
            previous = len(bot.lookups)
            with db.session() as s:
                s.add(db.GreetingBlacklistId(user_tg_id=504))
                s.flush()
                await settled()
                assert len(bot.lookups) == previous
                s.rollback()
                s.commit()
            await settled()
            assert len(bot.lookups) == previous

            # A rolled-back savepoint must not remove an outer transaction's
            # committed addition, or act on the savepoint's discarded row.
            with db.session() as s, s.begin():
                s.add(db.GreetingBlacklistId(user_tg_id=505))
                s.flush()
                nested = s.begin_nested()
                s.add(db.GreetingBlacklistId(user_tg_id=506))
                s.flush()
                nested.rollback()
            await eventually(lambda: finished.get(505) == 1)
            assert (GROUP, 505) in bot.banned
            await settled()
            assert (GROUP, 506) not in bot.lookups

            # Savepoint commit alone is insufficient: wait for outer commit.
            previous = len(bot.lookups)
            with db.session() as s, s.begin():
                with s.begin_nested():
                    s.add(db.GreetingBlacklistId(user_tg_id=507))
                await settled()
                assert len(bot.lookups) == previous
            await eventually(lambda: finished.get(507) == 1)
            assert (GROUP, 507) in bot.banned

            # Async database sessions publish after the actual outer commit too.
            async with db.async_session() as s:
                s.add(db.GreetingBlacklistId(user_tg_id=508))
            await eventually(lambda: finished.get(508) == 1)
            assert (GROUP, 508) in bot.banned

            # Absent people, owners and explicit group exceptions are safe.
            bot.members[509] = "left"
            with db.session() as s, s.begin():
                s.add(db.TeamGroupMemberOverride(group_id=GROUP, user_tg_id=510,
                    allowed_at=guard._now(), allowed_by=123))
            await asyncio.to_thread(greetings.add_blacklist, [509, 510, 123], [], 123)
            await eventually(lambda: finished.get(510) == 1)
            assert not any(user_id in {509, 510, 123} for _, user_id in bot.banned)
            assert (GROUP, 123) not in bot.lookups

            # Rule removal while Telegram is responding cancels the block.
            bot.lookup_started.clear()
            bot.lookup_release = asyncio.Event()
            await asyncio.to_thread(greetings.add_blacklist, [511], [], 123)
            await asyncio.wait_for(bot.lookup_started.wait(), timeout=3)
            assert await asyncio.to_thread(greetings.remove_blacklist, "id", "511")
            bot.lookup_release.set()
            await eventually(lambda: finished.get(511) == 1)
            assert (GROUP, 511) not in bot.banned
            bot.lookup_release = None

            # A fresh rule bypasses the tail of an older bulk addition.
            bot.lookup_started.clear()
            bot.lookup_release = asyncio.Event()
            await asyncio.to_thread(greetings.add_blacklist, [520, 521, 522], [], 123)
            await asyncio.wait_for(bot.lookup_started.wait(), timeout=3)
            await asyncio.to_thread(greetings.add_blacklist, [599], [], 123)
            bot.lookup_release.set()
            await eventually(lambda: finished.get(522) == 1)
            assert [user_id for _, user_id in bot.lookups if user_id in {520, 521, 522, 599}] \
                == [520, 599, 521, 522]
            bot.lookup_release = None

            # Disabling group control suppresses checks and bans.
            guard.disable_group(123)
            previous = len(bot.lookups)
            await asyncio.to_thread(greetings.add_blacklist, [512], [], 123)
            await settled()
            assert len(bot.lookups) == previous
            assert (GROUP, 512) not in bot.banned
        finally:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)
            await guard.drain_alerts()

        # Production integration starts targeted checks before its eight-second
        # startup delay and cancels their worker on shutdown.
        await guard.set_group(bot, GROUP, 123)
        existing._take_blacklist_checks()
        scanner = asyncio.create_task(existing.run_scanner(bot))
        try:
            await asyncio.to_thread(greetings.add_blacklist, [513], [], 123)
            await eventually(lambda: finished.get(513) == 1)
            assert (GROUP, 513) in bot.banned
        finally:
            scanner.cancel()
            await asyncio.gather(scanner, return_exceptions=True)
            await guard.drain_alerts()
        assert existing._BLACKLIST_LOOP is None


try:
    asyncio.run(checks())
    print("OK: targeted team-group checks after manual/admin/username blacklist commits")
finally:
    db.engine.dispose()
    asyncio.run(db.async_engine.dispose())
    scratch.cleanup()
