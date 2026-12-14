"""Regression checks for the separate raw join-request notification bot."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace

from aiogram.exceptions import TelegramNetworkError
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import sessionmaker


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app
import db
from db import (
    Base,
    Lead,
    LeadIngestEvent,
    Offer,
    TrafferLeadNotification,
    TrafferNotifierSubscription,
    Worker,
    WorkerOfferLink,
)


class _FakeNotifierBot:
    def __init__(self, username: str = "raw_notify_bot") -> None:
        self.calls: list[tuple[int, str, str | None]] = []
        self.username = username

    async def get_me(self):
        return SimpleNamespace(username=self.username)

    async def send_message(self, chat_id: int, text: str, parse_mode: str | None = None, **_kwargs):
        self.calls.append((int(chat_id), str(text), parse_mode))


class _TransientNotifierDispatcher:
    def __init__(self) -> None:
        self.calls = 0
        self.shutdown_event: asyncio.Event | None = None

    async def start_polling(self, _bot, **_kwargs):
        self.calls += 1
        if self.calls == 1:
            raise TelegramNetworkError(
                method=SimpleNamespace(), message="simulated temporary outage"
            )
        assert self.shutdown_event is not None
        self.shutdown_event.set()


def _event(
    *,
    key: str,
    channel_id: int,
    user_id: int,
    link: str,
    moment: datetime,
) -> LeadIngestEvent:
    return LeadIngestEvent(
        ingest_key=key,
        source_channel_id=channel_id,
        user_tg_id=user_id,
        invite_link=link,
        invite_code=link.rsplit("+", 1)[-1],
        event_at=moment,
        status="processing",
        attempts=0,
    )


def main() -> int:
    with TemporaryDirectory(prefix="traffer_notifier_") as temp_dir:
        engine = create_engine(
            f"sqlite:///{Path(temp_dir) / 'notifier.sqlite3'}", future=True
        )
        Session = sessionmaker(
            bind=engine,
            autoflush=False,
            autocommit=False,
            expire_on_commit=False,
        )
        Base.metadata.create_all(engine)
        old_app_session = app.session
        old_db_session = db.SessionLocal
        old_waiting_max = app.CFG.LEAD_NOTIFIER_WAITING_MAX_PER_WORKER
        old_waiting_hours = app.CFG.LEAD_NOTIFIER_WAITING_RETENTION_HOURS
        app.session = Session
        db.SessionLocal = Session
        try:
            now = datetime.now(timezone.utc)
            with Session.begin() as s:
                worker = Worker(
                    tg_id=71_001,
                    username="raw_events",
                    display_name="Raw Events",
                    is_approved=True,
                    is_blocked=False,
                )
                exact_owner = Worker(
                    tg_id=71_002,
                    username="exact_owner",
                    display_name="Exact Owner",
                    is_approved=True,
                    is_blocked=False,
                )
                offer_every = Offer(
                    title="Every <event>",
                    channel_id=-100_071_001,
                    price_uah=100,
                    description="",
                    is_open=True,
                )
                offer_first = Offer(
                    title="First event",
                    channel_id=-100_071_002,
                    price_uah=100,
                    description="",
                    is_open=True,
                )
                offer_off = Offer(
                    title="Off event",
                    channel_id=-100_071_003,
                    price_uah=100,
                    description="",
                    is_open=True,
                )
                closed_exact_offer = Offer(
                    title="Closed exact owner",
                    channel_id=-100_071_001,
                    price_uah=100,
                    description="",
                    is_open=False,
                    stop_at=now - timedelta(minutes=1),
                )
                s.add_all([
                    worker,
                    exact_owner,
                    offer_every,
                    offer_first,
                    offer_off,
                    closed_exact_offer,
                ])
                s.flush()
                worker_id = int(worker.id)
                exact_owner_id = int(exact_owner.id)
                every_offer_id = int(offer_every.id)
                first_offer_id = int(offer_first.id)
                off_offer_id = int(offer_off.id)
                s.add(TrafferNotifierSubscription(
                    worker_id=worker_id,
                    mode="every",
                    notifier_chat_id=int(worker.tg_id),
                ))
                links = [
                    (offer_every, "https://t.me/+every_a"),
                    (offer_every, "https://t.me/+every_b"),
                    (offer_first, "https://t.me/+first"),
                    (offer_off, "https://t.me/+off"),
                ]
                for index, (offer, link) in enumerate(links, start=1):
                    s.add(WorkerOfferLink(
                        worker_id=worker_id,
                        offer_id=int(offer.id),
                        invite_link=link,
                        invite_code=link.rsplit("+", 1)[-1],
                        link_name=f"link-{index}",
                    ))
                # Deliberately inconsistent legacy data: the full URL belongs
                # to the closed offer/second worker, while its supplied code
                # collides with an open-offer link. Full URL must win.
                s.add(WorkerOfferLink(
                    worker_id=exact_owner_id,
                    offer_id=int(closed_exact_offer.id),
                    invite_link="https://t.me/+closed_exact",
                    invite_code="every_a",
                    link_name="closed-exact",
                ))

            with Session() as s:
                # _event derives closed_exact as the code; overwrite it to
                # reproduce the conflicting fallback supplied by Telegram.
                conflicting_event = _event(
                    key="owner-priority-conflict",
                    channel_id=-100_071_001,
                    user_id=70_999,
                    link="https://t.me/+closed_exact",
                    moment=now,
                )
                conflicting_event.invite_code = "every_a"
                exact_match = app._resolve_raw_ingest_owner_tx(s, conflicting_event)
                assert exact_match is not None
                assert int(exact_match[2].id) == exact_owner_id

            received_event_id, created = app._enqueue_lead_ingest_once_sync(
                -100_071_001,
                "https://t.me/+every_a",
                "every_a",
                72_000,
                now - timedelta(seconds=1),
                "uk",
                4_999,
            )
            assert created is True
            replayed_event_id, replay_created = app._enqueue_lead_ingest_once_sync(
                -100_071_001,
                "https://t.me/+every_a",
                "every_a",
                72_000,
                now - timedelta(seconds=1),
                "uk",
                4_999,
            )
            assert replay_created is False and replayed_event_id == received_event_id
            with Session() as s:
                # The notification is queued at receipt time, before attribution has
                # created or changed any statistical Lead row.
                assert int(s.scalar(select(func.count()).select_from(
                    TrafferLeadNotification
                )) or 0) == 1
                assert int(s.scalar(select(func.count()).select_from(Lead)) or 0) == 0

            # The same person used two different links. These are two raw
            # events even though production attribution would keep one lead.
            event_a_id, event_a_created = app._enqueue_lead_ingest_once_sync(
                -100_071_001,
                "https://t.me/+every_a",
                "every_a",
                72_001,
                now,
                "uk",
                5_001,
            )
            event_b_id, event_b_created = app._enqueue_lead_ingest_once_sync(
                -100_071_001,
                "https://t.me/+every_b",
                "every_b",
                72_001,
                now + timedelta(seconds=1),
                "uk",
                5_002,
            )
            assert event_a_created and event_b_created
            with Session.begin() as s:
                s.get(LeadIngestEvent, event_a_id).status = "processing"
                s.get(LeadIngestEvent, event_b_id).status = "processing"

            first_id = app._complete_lead_ingest_sync(event_a_id)
            second_id = app._complete_lead_ingest_sync(event_b_id)
            assert first_id is not None and second_id is not None and first_id != second_id

            with Session() as s:
                every_rows = s.scalars(
                    select(TrafferLeadNotification)
                    .where(TrafferLeadNotification.offer_id == every_offer_id)
                    .order_by(TrafferLeadNotification.id)
                ).all()
                assert len(every_rows) == 3
                assert int(s.scalar(select(func.count()).select_from(Lead)) or 0) == 0
                rendered = app._traffer_lead_notification_text(every_rows[0])
                assert "Every &lt;event&gt;" in rendered
                assert "every_a" not in rendered
                assert "72001" not in rendered

            # Events received before the traffer presses /start wait durably;
            # one automatic Telegram-ID binding releases them for delivery.
            with Session.begin() as s:
                subscription = s.get(TrafferNotifierSubscription, worker_id)
                subscription.notifier_chat_id = None
            waiting_event_id, waiting_created = app._enqueue_lead_ingest_once_sync(
                -100_071_001,
                "https://t.me/+every_a",
                "every_a",
                72_002,
                now + timedelta(seconds=2),
                "uk",
                5_003,
            )
            assert waiting_created
            with Session.begin() as s:
                s.get(LeadIngestEvent, waiting_event_id).status = "processing"
            waiting_notification_id = app._complete_lead_ingest_sync(waiting_event_id)
            assert waiting_notification_id is not None
            with Session() as s:
                waiting_row = s.get(
                    TrafferLeadNotification, int(waiting_notification_id)
                )
                assert waiting_row.status == "waiting_start"
            connected_worker, connected_subscription, state = (
                app._connect_traffer_notifier_sync(71_001, 71_001)
            )
            assert state == "ok"
            assert connected_worker is not None and connected_subscription is not None
            with Session() as s:
                waiting_row = s.get(
                    TrafferLeadNotification, int(waiting_notification_id)
                )
                assert waiting_row.status == "pending"
            old_notifier_bot = app.notifier_bot
            fake_notifier_bot = _FakeNotifierBot()
            app.notifier_bot = fake_notifier_bot
            try:
                assert asyncio.run(app._deliver_traffer_lead_notification(
                    int(waiting_notification_id)
                )) is True
            finally:
                app.notifier_bot = old_notifier_bot
            assert len(fake_notifier_bot.calls) == 1
            delivered_chat_id, delivered_text, delivered_parse_mode = fake_notifier_bot.calls[0]
            assert delivered_chat_id == 71_001
            assert delivered_parse_mode == "HTML"
            assert "every_a" not in delivered_text and "72002" not in delivered_text
            with Session() as s:
                assert s.get(
                    TrafferLeadNotification, int(waiting_notification_id)
                ).status == "sent"

            with Session.begin() as s:
                subscription = s.get(TrafferNotifierSubscription, worker_id)
                subscription.mode = "first"
            first_event_ids = []
            for index in (1, 2):
                event_id, created = app._enqueue_lead_ingest_once_sync(
                    -100_071_002,
                    "https://t.me/+first",
                    "first",
                    73_000 + index,
                    now + timedelta(minutes=index),
                    "uk",
                    5_100 + index,
                )
                assert created
                first_event_ids.append(int(event_id))
            with Session.begin() as s:
                for event_id in first_event_ids:
                    s.get(LeadIngestEvent, int(event_id)).status = "processing"

            first_scope_notification = app._complete_lead_ingest_sync(first_event_ids[0])
            duplicate_first = app._complete_lead_ingest_sync(first_event_ids[1])
            assert first_scope_notification is not None
            assert duplicate_first is None
            with Session() as s:
                assert int(s.scalar(
                    select(func.count(TrafferLeadNotification.id)).where(
                        TrafferLeadNotification.offer_id == first_offer_id
                    )
                ) or 0) == 1

            with Session.begin() as s:
                subscription = s.get(TrafferNotifierSubscription, worker_id)
                subscription.mode = "off"
            off_event_id, off_created = app._enqueue_lead_ingest_once_sync(
                -100_071_003,
                "https://t.me/+off",
                "off",
                74_001,
                now + timedelta(hours=1),
                "uk",
                5_200,
            )
            assert off_created
            # Enabling notifications after receipt must not retroactively turn
            # an event accepted under "off" into a notification.
            with Session.begin() as s:
                subscription = s.get(TrafferNotifierSubscription, worker_id)
                subscription.mode = "every"
                s.get(LeadIngestEvent, int(off_event_id)).status = "processing"
            assert app._complete_lead_ingest_sync(off_event_id) is None
            with Session() as s:
                assert int(s.scalar(
                    select(func.count(TrafferLeadNotification.id)).where(
                        TrafferLeadNotification.offer_id == off_offer_id
                    )
                ) or 0) == 0

            # A worker who has not opened the second bot gets a bounded, recent
            # backlog rather than an unlimited historical flood on /start.
            app.CFG.LEAD_NOTIFIER_WAITING_MAX_PER_WORKER = 2
            app.CFG.LEAD_NOTIFIER_WAITING_RETENTION_HOURS = 24
            with Session.begin() as s:
                subscription = s.get(TrafferNotifierSubscription, worker_id)
                subscription.mode = "every"
                subscription.notifier_chat_id = None
            capped_event_ids = []
            for index in range(3):
                event_id, created = app._enqueue_lead_ingest_once_sync(
                    -100_071_001,
                    "https://t.me/+every_a",
                    "every_a",
                    75_000 + index,
                    now + timedelta(hours=2, seconds=index),
                    "uk",
                    5_300 + index,
                )
                assert created
                capped_event_ids.append(int(event_id))
            with Session.begin() as s:
                capped_rows = s.scalars(
                    select(TrafferLeadNotification)
                    .where(TrafferLeadNotification.ingest_event_id.in_(capped_event_ids))
                    .order_by(TrafferLeadNotification.id.asc())
                ).all()
                assert [row.status for row in capped_rows] == [
                    "superseded", "waiting_start", "waiting_start"
                ]
                expiring_id = int(capped_rows[1].id)
                surviving_id = int(capped_rows[2].id)
                capped_rows[1].created_at = now - timedelta(hours=25)

            connected_worker, connected_subscription, state = (
                app._connect_traffer_notifier_sync(71_001, 71_001)
            )
            assert state == "ok"
            assert connected_worker is not None and connected_subscription is not None
            with Session() as s:
                assert s.get(TrafferLeadNotification, expiring_id).status == "superseded"
                assert s.get(TrafferLeadNotification, surviving_id).status == "pending"

            # Telegram update_id is the technical identity. Two actual updates
            # in the same second remain distinct; a replay of one update does not.
            key_1 = app._lead_ingest_key(
                -100, 99, "https://t.me/+same", "same", now, "uk", 5001
            )
            key_2 = app._lead_ingest_key(
                -100, 99, "https://t.me/+same", "same", now, "uk", 5002
            )
            key_1_replay = app._lead_ingest_key(
                -100, 99, "https://t.me/+same", "same", now, "uk", 5001
            )
            assert key_1 != key_2
            assert key_1 == key_1_replay

            old_notifier_bot = app.notifier_bot
            old_username_cache = app._NOTIFIER_BOT_USERNAME_CACHE
            app.notifier_bot = object()
            app._NOTIFIER_BOT_USERNAME_CACHE = "raw_notify_bot"
            try:
                settings_text, settings_markup = app._build_admin_worker_notifier_view(
                    worker_id, source_page=3
                )
            finally:
                app.notifier_bot = old_notifier_bot
                app._NOTIFIER_BOT_USERNAME_CACHE = old_username_cache
            callbacks = {
                button.callback_data
                for row in settings_markup.inline_keyboard
                for button in row
                if button.callback_data
            }
            assert {
                f"adm_wln_m:{worker_id}:every:pg:3",
                f"adm_wln_m:{worker_id}:first:pg:3",
                f"adm_wln_m:{worker_id}:off:pg:3",
            }.issubset(callbacks)
            assert "Пересечения, лимиты и итоговая статистика" in settings_text
            assert app._cleanup_traffer_lead_notifications_sync() == 0

            # Only a token is configured in production. Telegram getMe supplies
            # the username that is persisted and shown in every traffer profile.
            old_notifier_bot = app.notifier_bot
            old_username_cache = app._NOTIFIER_BOT_USERNAME_CACHE
            old_set_setting = app.set_setting
            persisted: dict[str, str] = {}
            app.notifier_bot = _FakeNotifierBot("auto_detected_notify_bot")
            app._NOTIFIER_BOT_USERNAME_CACHE = None
            app.set_setting = lambda key, value: persisted.__setitem__(key, value)
            try:
                resolved_username = asyncio.run(app._get_notifier_bot_username())
            finally:
                app.notifier_bot = old_notifier_bot
                app._NOTIFIER_BOT_USERNAME_CACHE = old_username_cache
                app.set_setting = old_set_setting
            assert resolved_username == "auto_detected_notify_bot"
            assert persisted == {
                "lead_notifier_bot_username": "auto_detected_notify_bot"
            }

            # A temporary outage of the optional second polling contour retries
            # locally instead of terminating the primary bot process.
            old_notifier_bot = app.notifier_bot
            old_notifier_dp = app.notifier_dp
            old_username_cache = app._NOTIFIER_BOT_USERNAME_CACHE
            transient_dispatcher = _TransientNotifierDispatcher()
            shutdown_event = asyncio.Event()
            transient_dispatcher.shutdown_event = shutdown_event
            app.notifier_bot = object()
            app.notifier_dp = transient_dispatcher
            app._NOTIFIER_BOT_USERNAME_CACHE = "raw_notify_bot"
            try:
                asyncio.run(asyncio.wait_for(
                    app._run_notifier_polling_resilient(shutdown_event),
                    timeout=3.0,
                ))
            finally:
                app.notifier_bot = old_notifier_bot
                app.notifier_dp = old_notifier_dp
                app._NOTIFIER_BOT_USERNAME_CACHE = old_username_cache
            assert transient_dispatcher.calls == 2
        finally:
            app.CFG.LEAD_NOTIFIER_WAITING_MAX_PER_WORKER = old_waiting_max
            app.CFG.LEAD_NOTIFIER_WAITING_RETENTION_HOURS = old_waiting_hours
            app.session = old_app_session
            db.SessionLocal = old_db_session
            engine.dispose()

    print("OK: separate traffer lead notifier preserves raw-event semantics and dedupes retries")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
