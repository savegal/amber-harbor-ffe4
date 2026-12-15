"""Isolated checks for departure explanations, team-lead advice and reason statistics."""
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

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
scratch = tempfile.TemporaryDirectory(prefix="team_leave_feedback_")
os.environ["DATABASE_URL"] = os.getenv("GROUP_LEAVE_TEST_DATABASE_URL") or (
    "sqlite:///" + (Path(scratch.name) / "check.db").as_posix())
os.environ["APP_ENV"] = "development"
os.environ["BOT_TOKEN"] = "123456:TESTTOKEN"
os.environ["ADMIN_IDS"] = "123"
if os.name == "nt" and os.environ["DATABASE_URL"].startswith("postgresql"):
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

from aiogram.fsm.context import FSMContext  # noqa: E402
from aiogram.fsm.storage.base import StorageKey  # noqa: E402
from aiogram.fsm.storage.memory import MemoryStorage  # noqa: E402
from aiogram.types import Update  # noqa: E402
from sqlalchemy import event, select  # noqa: E402
import db  # noqa: E402
import group_guard  # noqa: E402
import group_leave  # noqa: E402
import group_ui  # noqa: E402
from hub_features import HUB_FEATURES  # noqa: E402

NOW = datetime.now(timezone.utc)
storage = MemoryStorage()


def state_for(user_id: int) -> FSMContext:
    return FSMContext(storage, StorageKey(bot_id=123456, chat_id=user_id, user_id=user_id))


def callback(leave_id: int, reason: str, user_id: int):
    return SimpleNamespace(
        data=f"tgl:{leave_id}:{reason}",
        from_user=SimpleNamespace(id=user_id, full_name="Тест <имя>", username="test_user"),
        bot=SimpleNamespace(send_message=AsyncMock()), answer=AsyncMock(),
        message=SimpleNamespace(chat=SimpleNamespace(type="private"),
                                edit_text=AsyncMock(), answer=AsyncMock()),
    )


def message(user_id: int, text, bot=None):
    return SimpleNamespace(from_user=SimpleNamespace(id=user_id, full_name="Тест", username="test_user"),
                           chat=SimpleNamespace(type="private"), text=text,
                           answer=AsyncMock(), bot=bot or SimpleNamespace(send_message=AsyncMock()))


def add_exit(user_id: int, **values) -> int:
    with db.session() as s, s.begin():
        row = db.TeamGroupLeave(group_id=-100123, user_tg_id=user_id, left_at=NOW,
                                notification_status="sent", **values)
        s.add(row)
        s.flush()
        return int(row.id)


def exit_row(leave_id: int):
    with db.session() as s:
        return s.get(db.TeamGroupLeave, leave_id)


async def checks():
    # Emulate the pre-feature schema on a disposable database, including a
    # completed old 'other' answer which must never become a pending form.
    db.Base.metadata.create_all(db.engine)
    with db.engine.begin() as connection:
        connection.exec_driver_sql("ALTER TABLE team_group_leaves DROP COLUMN reason_text")
        connection.execute(db.TeamGroupLeave.__table__.insert().values(
            id=1000, group_id=-100999, user_tg_id=999, left_at=NOW,
            reason="other", answered_at=NOW, notification_status="sent"))
    db.ensure_schema()
    db._migrate_team_group_leave_reason_text()
    legacy = exit_row(1000)
    assert legacy.reason == "other" and legacy.reason_text == "" and legacy.user_tg_id == 999
    with db.session() as s, s.begin():
        s.add(db.TeamGroupConfig(id=1, chat_id=-100123, title="Команда", enabled=True,
                                updated_at=NOW, updated_by=123))

    difficult_id = add_exit(500)
    difficult = callback(difficult_id, "too_difficult", 500)
    await group_leave.choose_leave_reason(difficult, state_for(500))
    text = difficult.message.edit_text.await_args.args[0]
    expected_contact = "тимлиду команды" if HUB_FEATURES.teamleads else "администратору команды"
    assert expected_contact in text and "лить больше" in text and "В его интересах" in text
    await group_leave.choose_leave_reason(difficult, state_for(500))
    assert difficult.bot.send_message.await_count == 1
    assert exit_row(difficult_id).reason == "too_difficult"

    other_id = add_exit(501)
    other = callback(other_id, "other", 501)
    state = state_for(501)
    await group_leave.choose_leave_reason(other, state)
    chosen_at = exit_row(other_id).answered_at
    assert await state.get_state() == group_leave.LeaveReasonInput.text.state
    assert exit_row(other_id).reason == "other" and exit_row(other_id).reason_text is None
    assert "следующим сообщением" in other.message.edit_text.await_args.args[0]
    assert other.bot.send_message.await_count == 0, "Text should accompany the owner's notification"
    # Reopening the same pending form must not add another selected answer.
    await state.clear()  # Simulate lost volatile FSM state after a restart.
    await group_leave.choose_leave_reason(other, state)
    assert exit_row(other_id).answered_at == chosen_at
    assert await state.get_state() == group_leave.LeaveReasonInput.text.state
    intruder = callback(other_id, "other", 999)
    await group_leave.choose_leave_reason(intruder, state_for(999))
    assert await state_for(999).get_state() is None
    for invalid in (None, "   ", "x" * (group_leave.MAX_REASON_TEXT_LENGTH + 1), "/unknown"):
        await group_leave.enter_leave_reason(message(501, invalid), state)
        assert exit_row(other_id).reason_text is None
        assert await state.get_state() == group_leave.LeaveReasonInput.text.state
    body = "Слишком сложно <b>настроить ссылки</b> & нет примера"
    explanation = message(501, body, other.bot)
    await group_leave.enter_leave_reason(explanation, state)
    assert exit_row(other_id).reason_text == body
    assert await state.get_state() is None
    assert other.bot.send_message.await_count == 1
    notice = other.bot.send_message.await_args.args[1]
    assert "&lt;b&gt;настроить ссылки&lt;/b&gt; &amp;" in notice
    await group_leave.choose_leave_reason(other, state)
    await group_leave.enter_leave_reason(explanation, state)
    assert other.bot.send_message.await_count == 1 and exit_row(other_id).reason_text == body
    with db.session() as s:
        metrics = group_ui._departure_metrics_tx(s, -100123)
    assert metrics["reasons"] == {"too_difficult": 1, "other": 1}

    skip_id = add_exit(502)
    skip = callback(skip_id, "other", 502)
    skip_state = state_for(502)
    await group_leave.choose_leave_reason(skip, skip_state)
    wrong_skip = callback(skip_id, "skip_text", 999)
    await group_leave.choose_leave_reason(wrong_skip, state_for(999))
    assert exit_row(skip_id).reason_text is None
    skip.data = f"tgl:{skip_id}:skip_text"
    await group_leave.choose_leave_reason(skip, skip_state)
    await group_leave.choose_leave_reason(skip, skip_state)
    assert exit_row(skip_id).reason_text == "" and exit_row(skip_id).reason == "other"
    assert await skip_state.get_state() is None and skip.bot.send_message.await_count == 1

    retry_id = add_exit(503)
    retry = callback(retry_id, "other", 503)
    retry_state = state_for(503)
    await group_leave.choose_leave_reason(retry, retry_state)
    reply = message(503, "Своя причина", retry.bot)
    previous_level = logging.root.manager.disable
    logging.disable(logging.CRITICAL)
    try:
        with patch.object(group_leave, "_save_other_text", new=AsyncMock(side_effect=RuntimeError("DB outage"))):
            await group_leave.enter_leave_reason(reply, retry_state)
    finally:
        logging.disable(previous_level)
    assert await retry_state.get_state() == group_leave.LeaveReasonInput.text.state
    assert exit_row(retry_id).reason_text is None
    await group_leave.enter_leave_reason(message(503, "/cancel", retry.bot), retry_state)
    assert exit_row(retry_id).reason_text == "" and retry.bot.send_message.await_count == 1

    # A forged FSM pointer cannot save another member's explanation.
    forged = state_for(999)
    forged_id = add_exit(504, reason="other")
    await forged.set_state(group_leave.LeaveReasonInput.text)
    await forged.update_data(team_group_leave_id=forged_id)
    await group_leave.enter_leave_reason(message(999, "Подмена"), forged)
    assert exit_row(forged_id).reason_text is None

    # Fixed data makes denominator, repeated departures and group isolation explicit.
    stats_group = -100321
    fixture = [(10, "too_difficult", None), (11, "too_difficult", None),
               (10, "too_difficult", None), (12, "too_difficult", None),
               (13, "not_enough_time", None), (14, "not_enough_time", None),
               (15, "other", "<Своя причина>"), (16, "other", ""),
               (17, "skip", None), (18, None, None)]
    with db.session() as s, s.begin():
        for user_id, reason, comment in fixture:
            s.add(db.TeamGroupLeave(group_id=stats_group, user_tg_id=user_id, left_at=NOW,
                                   reason=reason, reason_text=comment, notification_status="sent"))
        s.add(db.TeamGroupLeave(group_id=-100322, user_tg_id=1, left_at=NOW,
                               reason="too_difficult", notification_status="sent"))
        s.add(db.TeamGroupLeave(group_id=-100322, user_tg_id=2, left_at=NOW,
                               reason="not_enough_time", notification_status="sent"))
    queries = []
    def counted(_conn, _cursor, statement, _params, _context, _many):
        queries.append(statement)
    event.listen(db.engine, "before_cursor_execute", counted)
    try:
        with db.session() as s:
            counts = group_ui._departure_metrics_tx(s, stats_group)
    finally:
        event.remove(db.engine, "before_cursor_execute", counted)
    assert len(queries) == 1, "All departure counters must use one SQL snapshot"
    assert counts["departures"] == 10 and counts["participants"] == 9
    assert counts["answered"] == 8 and counts["skipped"] == 1 and counts["unanswered"] == 1
    stats_text, markup = group_ui._departure_statistics(stats_group)
    assert "Сложно — <b>4</b> · 50%" in stats_text
    assert "Нет времени — <b>2</b> · 25%" in stats_text
    assert "Другую причину описали: <b>1/2</b>" in stats_text
    assert stats_text.index("1. Сложно") < stats_text.index("2. Нет времени")
    assert "поровну" in group_ui._departure_statistics(-100322)[0]
    assert "Причины пока не указаны" in group_ui._departure_statistics(-100323)[0]
    assert all(len(row) == 1 for row in markup.inline_keyboard)
    history, history_markup = group_ui._history_page(stats_group, "departures", 0)
    assert "&lt;Своя причина&gt;" in history
    detail_button = next(button for row in history_markup.inline_keyboard for button in row
                         if str(button.callback_data).startswith("tg:departure:"))
    detail_id = int(detail_button.callback_data.split(":")[2])
    assert "&lt;Своя причина&gt;" in group_ui._departure_detail(stats_group, detail_id, 0)[0]
    assert group_ui._departure_detail(-100322, detail_id, 0) is None

    with db.session() as s, s.begin():
        s.get(db.TeamGroupConfig, 1).chat_id = stats_group
    group_guard._invalidate_config_cache()
    owner_callback = callback(0, "skip", 123)
    owner_callback.data = "tg:departure_stats"
    await group_ui.callback(owner_callback, state_for(123))
    assert "Всего выходов: <b>10</b>" in owner_callback.message.edit_text.await_args.args[0]
    non_owner = callback(0, "skip", 501)
    non_owner.data = "tg:departure_stats"
    await group_ui.callback(non_owner, state_for(501))
    non_owner.message.edit_text.assert_not_awaited()

    # Verify the actual dispatcher, middleware and FSM route the typed reply.
    import app
    with db.session() as s, s.begin():
        s.add(db.Worker(tg_id=505, is_approved=True, is_blocked=False))
    dispatch_id = add_exit(505)
    dispatch_state = app.dp.fsm.get_context(bot=app.bot, chat_id=505, user_id=505)
    cb_update = Update.model_validate({"update_id": 700, "callback_query": {
        "id": "leave-feedback", "from": {"id": 505, "is_bot": False, "first_name": "Траффер"},
        "chat_instance": "private", "data": f"tgl:{dispatch_id}:other",
        "message": {"message_id": 700, "date": 1, "chat": {"id": 505, "type": "private"},
                    "text": "Причина выхода"}}})
    text_update = Update.model_validate({"update_id": 701, "message": {
        "message_id": 701, "date": 1, "chat": {"id": 505, "type": "private"},
        "from": {"id": 505, "is_bot": False, "first_name": "Траффер"},
        "text": "Ответ через настоящий диспетчер"}})
    with patch.object(app.bot.session, "make_request", new=AsyncMock(return_value=True)):
        await app.dp.feed_update(app.bot, cb_update)
        assert await dispatch_state.get_state() == group_leave.LeaveReasonInput.text.state
        await app.dp.feed_update(app.bot, text_update)
    assert exit_row(dispatch_id).reason_text == "Ответ через настоящий диспетчер"
    assert await dispatch_state.get_state() is None


try:
    asyncio.run(checks())
    print("OK: legacy migration, team-lead advice, custom reason, ownership, retries, statistics and real FSM routing")
finally:
    asyncio.run(storage.close())
    asyncio.run(db.async_engine.dispose())
    db.engine.dispose()
    scratch.cleanup()
