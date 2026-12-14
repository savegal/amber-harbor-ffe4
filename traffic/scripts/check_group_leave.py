"""Disposable SQLite checks for voluntary team-group departures."""

from __future__ import annotations

import asyncio
import logging
import os
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from aiogram.exceptions import TelegramForbiddenError
from sqlalchemy import func, select

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
scratch = tempfile.TemporaryDirectory(prefix="statbot_team_leave_")
os.environ["DATABASE_URL"] = "sqlite:///" + (Path(scratch.name) / "test.db").as_posix()
os.environ["APP_ENV"] = "development"
os.environ["ADMIN_IDS"] = "123"
os.environ.setdefault("BOT_TOKEN", "123456:TESTTOKEN")

import db  # noqa: E402
import group_leave  # noqa: E402
import group_guard  # noqa: E402


def event(*, group_id=-100123, user_id=412, old="member", new="left", actor_id=None):
    user = SimpleNamespace(id=user_id, is_bot=False)
    return SimpleNamespace(
        chat=SimpleNamespace(id=group_id),
        old_chat_member=SimpleNamespace(status=old, user=user),
        new_chat_member=SimpleNamespace(status=new, user=user),
        from_user=SimpleNamespace(id=user_id if actor_id is None else actor_id),
        date=datetime.now(timezone.utc),
    )


async def checks() -> None:
    db.ensure_schema()
    with db.session() as s, s.begin():
        s.add(db.TeamGroupConfig(
            id=1, chat_id=-100123, title="Команда", enabled=True,
            updated_at=datetime.now(timezone.utc), updated_by=1,
        ))
    sender = SimpleNamespace(send_message=AsyncMock())
    e = event()
    assert await group_leave.handle_leave_event(e, SimpleNamespace(update_id=900), bot=sender)
    assert sender.send_message.await_count == 1
    assert await group_leave.handle_leave_event(e, SimpleNamespace(update_id=900), bot=sender)
    assert sender.send_message.await_count == 1, "replay sent a duplicate private message"
    with db.session() as s:
        leaves = list(s.scalars(select(db.TeamGroupLeave)))
        assert len(leaves) == 1 and leaves[0].notification_status == "sent"
        leave_id = leaves[0].id

    cb = SimpleNamespace(
        data=f"tgl:{leave_id}:too_difficult",
        from_user=SimpleNamespace(id=412),
        bot=SimpleNamespace(send_message=AsyncMock()),
        answer=AsyncMock(),
        message=SimpleNamespace(edit_text=AsyncMock()),
    )
    await group_leave.choose_leave_reason(cb)
    await group_leave.choose_leave_reason(cb)
    assert cb.message.edit_text.await_count == 1
    assert cb.bot.send_message.await_count == 1, "Owner should receive one reason notification"
    with db.session() as s:
        row = s.get(db.TeamGroupLeave, leave_id)
        assert row.reason == "too_difficult" and row.answered_at is not None

    other = SimpleNamespace(
        data=f"tgl:{leave_id}:other",
        from_user=SimpleNamespace(id=999),
        answer=AsyncMock(), message=None,
    )
    await group_leave.choose_leave_reason(other)
    with db.session() as s:
        assert s.get(db.TeamGroupLeave, leave_id).reason == "too_difficult"

    assert await group_leave.handle_leave_event(
        event(user_id=417), SimpleNamespace(update_id=906), bot=sender
    )
    with db.session() as s:
        skip_id = int(s.scalar(select(db.TeamGroupLeave.id).where(
            db.TeamGroupLeave.user_tg_id == 417)))
    skip = SimpleNamespace(data=f"tgl:{skip_id}:skip", from_user=SimpleNamespace(id=417),
                           bot=SimpleNamespace(send_message=AsyncMock()),
                           answer=AsyncMock(), message=SimpleNamespace(edit_text=AsyncMock()))
    await group_leave.choose_leave_reason(skip)
    assert skip.bot.send_message.await_count == 0, "Declining to answer should stay private"

    assert not await group_leave.handle_leave_event(
        event(group_id=-100999), SimpleNamespace(update_id=901), bot=sender
    )
    assert await group_leave.handle_leave_event(
        event(user_id=413, actor_id=1), SimpleNamespace(update_id=902), bot=sender
    )
    assert sender.send_message.await_count == 2, "admin removal triggered a departure DM"

    with db.session() as s, s.begin():
        s.get(db.TeamGroupConfig, 1).enabled = False
    group_guard._invalidate_config_cache()
    assert await group_leave.handle_leave_event(
        event(user_id=415), SimpleNamespace(update_id=904), bot=sender
    ), "disabled team group must still be excluded from channel statistics"
    assert sender.send_message.await_count == 2
    with db.session() as s, s.begin():
        s.get(db.TeamGroupConfig, 1).enabled = True
    group_guard._invalidate_config_cache()

    unavailable = SimpleNamespace(send_message=AsyncMock(
        side_effect=TelegramForbiddenError(method=None, message="bot was blocked")
    ))
    assert await group_leave.handle_leave_event(
        event(user_id=414), SimpleNamespace(update_id=903), bot=unavailable
    )
    with db.session() as s:
        assert s.scalar(select(func.count()).select_from(db.TeamGroupLeave)) == 3
        assert s.scalar(select(db.TeamGroupLeave.notification_status).where(
            db.TeamGroupLeave.user_tg_id == 414
        )) == "unavailable"

    with patch.object(group_leave, "_record_exit", new=AsyncMock(
        side_effect=RuntimeError("temporary database outage")
    )):
        previous_log_level = logging.root.manager.disable
        logging.disable(logging.CRITICAL)
        try:
            try:
                await group_leave.handle_leave_event(
                    event(user_id=416), SimpleNamespace(update_id=905), bot=sender
                )
            except RuntimeError:
                pass
            else:
                raise AssertionError("A failed departure write was silently acknowledged")
        finally:
            logging.disable(previous_log_level)


try:
    asyncio.run(checks())
    print("OK: team group voluntary leave, reason, replay, admin removal and blocked DM")
finally:
    asyncio.run(db.async_engine.dispose())
    db.engine.dispose()
    scratch.cleanup()
