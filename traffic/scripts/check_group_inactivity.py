"""Exercise inactivity detection, deduplication and the two-part owner action."""
from __future__ import annotations

import asyncio
import os
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from aiogram.exceptions import TelegramBadRequest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
scratch = tempfile.TemporaryDirectory(prefix="statbot_group_inactivity_")
os.environ["DATABASE_URL"] = "sqlite:///" + (Path(scratch.name) / "check.db").as_posix()
os.environ["APP_ENV"] = "development"
os.environ["BOT_TOKEN"] = "123456:TESTTOKEN"
os.environ["ADMIN_IDS"] = "123"

import app  # noqa: E402
import db  # noqa: E402
import group_guard  # noqa: E402
import group_inactivity as inactive  # noqa: E402


class Bot:
    def __init__(self):
        self.sent = []
        self.banned = []
        self.fail_user_once = None
        self.fail_send_once = False
        self.edit_message_text = AsyncMock()

    async def __call__(self, method):
        raise TelegramBadRequest(method, "Rich messages are not supported")

    async def get_chat_member(self, group_id, user_id):
        assert group_id == -100123
        return SimpleNamespace(status="member" if user_id != 999 else "left")

    async def send_message(self, chat_id, text, **kwargs):
        if self.fail_send_once:
            self.fail_send_once = False
            raise RuntimeError("temporary delivery failure")
        self.sent.append((chat_id, text, kwargs))

    async def ban_chat_member(self, group_id, user_id, **kwargs):
        if self.fail_user_once == user_id:
            self.fail_user_once = None
            raise RuntimeError("temporary Telegram failure")
        self.banned.append((group_id, user_id))


class Callback:
    def __init__(self, bot, data, owner_id=123):
        self.bot = bot
        self.data = data
        self.from_user = SimpleNamespace(id=owner_id, username="owner", full_name="Владелец")
        self.answers = []
        self.message = SimpleNamespace(
            chat=SimpleNamespace(type="private", id=owner_id), message_id=1, bot=bot
        )
        self.message.edit_reply_markup = AsyncMock()
        self.message.edit_text = AsyncMock()
        self.message.answer = AsyncMock()

    async def answer(self, text="", **kwargs):
        self.answers.append(text)


async def checks():
    db.ensure_schema()
    now = datetime.now(timezone.utc)
    old = now - timedelta(days=31)
    with db.session() as s, s.begin():
        s.add(db.TeamGroupConfig(id=1, chat_id=-100123, title="Команда", enabled=True,
                                 updated_at=now, updated_by=123))
        s.add_all([
            db.Worker(id=123, tg_id=123, display_name="Владелец", is_approved=True),
            db.Worker(id=1, tg_id=456, display_name="Без трафика", is_approved=True,
                      is_blocked=False, created_at=old, approved_at=old),
            db.Worker(id=2, tg_id=789, display_name="Работает", is_approved=True,
                      is_blocked=False, created_at=old, approved_at=old),
            db.Worker(id=3, tg_id=999, display_name="Вне группы", is_approved=True,
                      is_blocked=False, created_at=old, approved_at=old),
            db.Worker(id=4, tg_id=555, display_name="Недавно одобрен", is_approved=True,
                      is_blocked=False, created_at=old, approved_at=now - timedelta(days=5)),
            db.Worker(id=5, tg_id=666, display_name="Есть подписчик", is_approved=True,
                      is_blocked=False, created_at=old, approved_at=old),
            db.Worker(id=8, tg_id=1008, display_name="Уточнённый подписчик", is_approved=True,
                      is_blocked=False, created_at=old, approved_at=old),
            db.Offer(id=1, title="Тест", description="Тест", channel_id=-100999,
                     price_uah=100, is_open=False),
        ])
        s.flush()
        s.add(db.OfferWorkerFinalLead(offer_id=1, worker_id=2, source_lead_id=1,
                                      user_tg_id=9876, invited_by_link="test",
                                      worker_price_uah=100, created_at=now - timedelta(days=2)))
        s.add(db.MembershipEvent(
            event_key="sub-1", bot_id=1, channel_id=-100999,
            affected_user_tg_id=5678, worker_id=5, event_at=now - timedelta(days=1),
            transition_kind="join", processed_at=now,
        ))
        s.add(db.LeadIngestEvent(
            ingest_key="pending-1", source_channel_id=-100999, user_tg_id=12345,
            event_at=now, status="pending",
        ))
        corrected_join = db.MembershipEvent(
            event_key="sub-2", bot_id=1, channel_id=-100999,
            affected_user_tg_id=5679, worker_id=None, event_at=now - timedelta(days=1),
            transition_kind="join", processed_at=now,
        )
        s.add(corrected_join)
        s.flush()
        s.add(db.MembershipEpisode(
            channel_id=-100999, user_tg_id=5679, opening_event_id=corrected_join.id,
            joined_at=corrected_join.event_at, worker_id=8,
        ))
    group_guard._invalidate_config_cache()
    bot = Bot()
    card = Callback(bot, "adm_w:1")
    await app.adm_worker_card(card)
    card_text = bot.edit_message_text.await_args.kwargs["text"]
    assert "Команда: *состоит*" in card_text
    assert "Без заявок: *31 день · заявок ещё не было*" in card_text
    assert "Последняя заявка: —" in card_text
    roster_card = Callback(bot, "adm_w:1:team:2")
    await app.adm_worker_card(roster_card)
    card_buttons = [button.callback_data for row in
                    bot.edit_message_text.await_args.kwargs["reply_markup"].inline_keyboard
                    for button in row]
    assert "tg:roster:2" in card_buttons
    assert "adm_w:1:team:2" in card_buttons
    absent_card = Callback(bot, "adm_w:3")
    await app.adm_worker_card(absent_card)
    assert "Команда: *не состоит*" in bot.edit_message_text.await_args.kwargs["text"]
    with patch.object(group_guard, "get_config", return_value=None):
        assert await app._worker_team_membership_label(bot, 456) == "группа не подключена"
    with patch.object(bot, "get_chat_member", new=AsyncMock(side_effect=RuntimeError("Telegram unavailable"))):
        assert await app._worker_team_membership_label(bot, 456) == "не удалось проверить"
    assert app._days_without_leads_label(now, old, old, now) == "0 дней"
    assert app._days_without_leads_label(now - timedelta(days=21), old, old, now) == "21 день"
    assert await inactive.scan_once(bot) == 0  # The lead inbox may still contain this worker's traffic.
    with db.session() as s, s.begin():
        s.query(db.LeadIngestEvent).filter_by(ingest_key="pending-1").one().status = "processed"
    assert await inactive.scan_once(bot) == 1
    assert len(bot.sent) == 1 and bot.sent[0][0] == 123
    assert await inactive.scan_once(bot) == 0
    with db.session() as s:
        alert = s.query(db.TeamGroupInactivityAlert).one()
        alert_id = alert.id

    ask = Callback(bot, f"team_inactive:ask:{alert_id}")
    await app.team_inactive_action(ask)
    assert ask.message.edit_reply_markup.await_count == 1
    confirm = Callback(bot, f"team_inactive:confirm:{alert_id}")
    with (patch.object(app, "_deliver_worker_notification", new=AsyncMock()),
          patch.object(app, "_retry_invite_link_revocations", new=AsyncMock())):
        await app.team_inactive_action(confirm)
    assert bot.banned == [(-100123, 456)]
    assert confirm.message.edit_text.await_count == 1
    with db.session() as s:
        assert s.get(db.Worker, 1).is_blocked
        alert = s.get(db.TeamGroupInactivityAlert, alert_id)
        assert alert.bot_blocked_at and alert.group_banned_at
    assert await inactive.scan_once(bot) == 0

    # A fresh lead invalidates a previously sent warning and its old button.
    with db.session() as s, s.begin():
        s.add(db.Worker(id=6, tg_id=777, display_name="Возобновил работу", is_approved=True,
                        is_blocked=False, created_at=old, approved_at=old))
    assert await inactive.scan_once(bot) == 1
    with db.session() as s:
        old_alert = s.query(db.TeamGroupInactivityAlert).filter_by(worker_id=6).one()
        old_alert_id = old_alert.id
    with db.session() as s, s.begin():
        s.add(db.Lead(offer_id=1, worker_id=6, user_tg_id=22222,
                      invited_by_link="new", created_at=now))
    stale = Callback(bot, f"team_inactive:confirm:{old_alert_id}")
    await app.team_inactive_action(stale)
    assert not stale.message.edit_text.await_count
    assert "активен" in stale.answers[-1].lower() or "новые" in stale.answers[-1].lower()

    # Telegram ban failure leaves the bot block visible and retryable.
    with db.session() as s, s.begin():
        s.add(db.Worker(id=7, tg_id=888, display_name="Ошибка Telegram", is_approved=True,
                        is_blocked=False, created_at=old, approved_at=old))
    assert await inactive.scan_once(bot) == 1
    with db.session() as s:
        retry_alert_id = s.query(db.TeamGroupInactivityAlert).filter_by(worker_id=7).one().id
    bot.fail_user_once = 888
    with (patch.object(app, "_deliver_worker_notification", new=AsyncMock()),
          patch.object(app, "_retry_invite_link_revocations", new=AsyncMock())):
        first = Callback(bot, f"team_inactive:confirm:{retry_alert_id}")
        await app.team_inactive_action(first)
        assert first.message.answer.await_count == 1
        with db.session() as s:
            row = s.get(db.TeamGroupInactivityAlert, retry_alert_id)
            assert row.bot_blocked_at and not row.group_banned_at
        second = Callback(bot, f"team_inactive:confirm:{retry_alert_id}")
        await app.team_inactive_action(second)
        assert second.message.edit_text.await_count == 1
    assert bot.banned[-1] == (-100123, 888)

    # Either owner can finish the group ban after the other blocked bot access.
    with db.session() as s, s.begin():
        s.add(db.Worker(id=10, tg_id=1010, display_name="Два владельца", is_approved=True,
                        is_blocked=False, created_at=old, approved_at=old))
    with patch.object(inactive.CFG, "ADMIN_IDS", [123, 124]):
        await inactive.scan_once(bot)
        with db.session() as s:
            alerts = {row.owner_tg_id: row.id for row in s.query(db.TeamGroupInactivityAlert)
                      .filter_by(worker_id=10).all()}
        assert set(alerts) == {123, 124}
        bot.fail_user_once = 1010
        with (patch.object(app, "_deliver_worker_notification", new=AsyncMock()) as deliver,
              patch.object(app, "_retry_invite_link_revocations", new=AsyncMock())):
            first_owner = Callback(bot, f"team_inactive:confirm:{alerts[123]}", owner_id=123)
            await app.team_inactive_action(first_owner)
            assert first_owner.message.answer.await_count == 1
            second_owner = Callback(bot, f"team_inactive:confirm:{alerts[124]}", owner_id=124)
            await app.team_inactive_action(second_owner)
            assert second_owner.message.edit_text.await_count == 1
            assert deliver.await_count == 1
        assert bot.banned[-1] == (-100123, 1010)
        assert inactive.alert_by_id(alerts[123])["group_banned"]
        assert inactive.alert_by_id(alerts[124])["bot_blocked"]

    # A failed owner DM remains unsent in the database and is retried.
    with db.session() as s, s.begin():
        s.add(db.Worker(id=9, tg_id=1009, display_name="Повтор доставки", is_approved=True,
                        is_blocked=False, created_at=old, approved_at=old))
    bot.fail_send_once = True
    assert await inactive.scan_once(bot) == 0
    with db.session() as s:
        failed_alert = s.query(db.TeamGroupInactivityAlert).filter_by(worker_id=9).one()
        assert failed_alert.notified_at is None
    assert await inactive.scan_once(bot) == 1


if __name__ == "__main__":
    try:
        asyncio.run(checks())
        print("group inactivity checks: OK")
    finally:
        import db
        db.engine.dispose()
        db.async_engine.sync_engine.dispose(close=False)
        scratch.cleanup()
