"""Regression checks for typed subscriber rate/limit controls in a worker card."""

from __future__ import annotations

import asyncio
import sys
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import app
import db
from db import (
    Base,
    Offer,
    SubscriberProjectFinal,
    SubscriberProjectFinalLine,
    Worker,
    WorkerUnitLimit,
    WorkerUnitRate,
    WorkerUnitRateHistory,
)
from membership_service import ingest_membership_event


class FakeUser:
    id = 500
    username = "admin"
    full_name = "Admin"


class FakeMessage:
    def __init__(self, text: str = "") -> None:
        self.text = text
        self.caption = None
        self.reply_markup = None
        self.answers: list[str] = []
        self.documents: list[tuple[object, str]] = []
        self.from_user = FakeUser()

    async def edit_text(self, text: str, **kwargs):
        self.text = text
        self.reply_markup = kwargs.get("reply_markup")

    async def answer(self, text: str, **kwargs):
        self.answers.append(text)
        self.reply_markup = kwargs.get("reply_markup")

    async def answer_document(self, document, **kwargs):
        self.documents.append((document, str(kwargs.get("caption") or "")))


class FakeCallback:
    def __init__(self, data: str) -> None:
        self.data = data
        self.from_user = FakeUser()
        self.message = FakeMessage()
        self.answers: list[str] = []

    async def answer(self, text: str = "", **_kwargs):
        self.answers.append(text)


class FakeState:
    def __init__(self, data: dict[str, object]) -> None:
        self.data = dict(data)
        self.cleared = False

    async def get_data(self):
        return dict(self.data)

    async def update_data(self, **values):
        self.data.update(values)

    async def set_state(self, _state):
        return None

    async def clear(self):
        self.cleared = True
        self.data.clear()


def _callbacks(message: FakeMessage) -> set[str]:
    return {
        str(button.callback_data or "")
        for row in getattr(message.reply_markup, "inline_keyboard", [])
        for button in row
    }


def run() -> None:
    with TemporaryDirectory() as tmp:
        engine = create_engine(f"sqlite:///{Path(tmp) / 'subscriber_admin.sqlite3'}")
        Base.metadata.create_all(engine)
        Session = sessionmaker(bind=engine, expire_on_commit=False)
        with Session.begin() as s:
            worker = Worker(
                tg_id=1001,
                username="subscriber_worker",
                display_name="Subscriber Worker",
                is_approved=True,
            )
            s.add(worker)
            s.flush()
            worker_id = int(worker.id)
            s.add_all([
                WorkerUnitRate(
                    worker_id=worker_id,
                    billing_basis="subscriber",
                    rate_cents=1200,
                    revision=1,
                ),
                WorkerUnitLimit(
                    worker_id=worker_id,
                    billing_basis="subscriber",
                    max_units=10,
                ),
            ])
            stopped_at = datetime.now(timezone.utc)
            review_offer = Offer(
                title="Review locked",
                channel_id=-100200301,
                price_uah=1000,
                billing_basis="subscriber",
                join_mode="direct",
                finalization_status="review_required",
                description="",
                is_open=False,
                stop_at=stopped_at,
                payment_enabled=False,
            )
            s.add(review_offer)
            s.flush()
            review_offer_id = int(review_offer.id)
            review_final = SubscriberProjectFinal(
                offer_id=review_offer_id,
                status="review_required",
                stop_at=stopped_at,
                quantity=0,
                gross_cents=0,
                blocking_reason="unresolved_sources:1",
            )
            s.add(review_final)
            s.flush()
            review_final.quantity = 1
            review_final.gross_cents = 1000
            s.add(SubscriberProjectFinalLine(
                final_id=int(review_final.id),
                offer_id=review_offer_id,
                channel_id=int(review_offer.channel_id),
                user_tg_id=7002,
                worker_id=worker_id,
                worker_offer_link_id=None,
                membership_episode_id=123,
                rate_cents=1000,
                amount_cents=1000,
                source_confidence="manual_confirmed",
                joined_at=stopped_at,
                final_version=1,
            ))
        ingest_membership_event(
            Session,
            event_key="external-link-join",
            bot_id=999,
            channel_id=-100200300,
            affected_user_tg_id=7001,
            actor_tg_id=7001,
            old_status="left",
            new_status="member",
            invite_link="https://t.me/+externalObserved",
            invite_creator_tg_id=8080,
            invite_creates_join_request=False,
        )

        original_session = app.session
        original_session_factory = db.SessionLocal
        original_is_admin = app.is_admin
        original_has_permission = app.has_permission
        original_permissions = app.admin_permissions_for
        original_edit_panel = app.edit_panel

        async def capture_panel(_bot, _worker, text, reply_markup=None, parse_mode="Markdown", message=None, **_kwargs):
            # Keep this fixture's fake messages local; native Rich rendering
            # and the disabled subscriber-finance state have separate coverage.
            if message is not None:
                await message.edit_text(str(text), reply_markup=reply_markup, parse_mode=parse_mode)

        try:
            app.session = lambda: Session()
            db.SessionLocal = Session
            app.edit_panel = capture_panel
            app.is_admin = lambda _tg_id: True
            app.has_permission = lambda _tg_id, permission: permission in {
                "workers.rates",
                "workers.limits",
                "offers.view",
            }
            app.admin_permissions_for = lambda _tg_id: {
                "workers.view",
                "workers.rates",
                "workers.limits",
                "offers.view",
            }

            rate_message = FakeMessage("15.50")
            rate_state = FakeState({
                "worker_rate_wid": worker_id,
                "worker_rate_basis": "subscriber",
                "worker_rate_source_page": 2,
            })
            asyncio.run(app.adm_worker_rate_save(rate_message, rate_state))
            assert rate_state.cleared
            assert "за нового подписчика" in rate_message.answers[-1]

            limit_message = FakeMessage("7")
            limit_state = FakeState({
                "worker_lead_limit_wid": worker_id,
                "worker_subscriber_limit_source_page": 2,
            })
            asyncio.run(app.adm_worker_subscriber_limit_save(limit_message, limit_state))
            assert limit_state.cleared
            assert "7* подписчиков" in limit_message.answers[-1]

            with Session() as s:
                rate = s.scalar(select(WorkerUnitRate).where(
                    WorkerUnitRate.worker_id == worker_id,
                    WorkerUnitRate.billing_basis == "subscriber",
                ))
                limit = s.scalar(select(WorkerUnitLimit).where(
                    WorkerUnitLimit.worker_id == worker_id,
                    WorkerUnitLimit.billing_basis == "subscriber",
                ))
                assert rate is not None and rate.rate_cents == 1550 and rate.revision == 2
                assert limit is not None and limit.max_units == 7

            card = FakeCallback(f"adm_w:{worker_id}:pg:2")
            asyncio.run(app.adm_worker_card(card))
            assert "Подписчик: *15.5* руб. за подписчика" in card.message.text
            assert "Подписчики: *7* на каждый проект" in card.message.text
            callbacks = _callbacks(card.message)
            assert f"adm_worker_sub_rate:{worker_id}:pg:2" in callbacks
            assert f"adm_worker_sub_rate_reset:{worker_id}:pg:2" in callbacks
            rights_callback = f"adm_wr:{worker_id}:pg:2"
            assert rights_callback in callbacks
            rights = FakeCallback(rights_callback)
            asyncio.run(app.adm_worker_access(rights))
            rights_callbacks = _callbacks(rights.message)
            assert f"adm_worker_sub_limit:{worker_id}:ar:pg:2" in rights_callbacks
            limit_reset_callback = f"adm_worker_sub_limit_reset:{worker_id}:ar:pg:2"
            assert limit_reset_callback in rights_callbacks

            lookup = app._build_admin_link_lookup_results_view(
                "https://t.me/+externalObserved",
                viewer_tg_id=FakeUser.id,
            )
            assert lookup is not None
            assert "Ссылка, замеченная ботом" in lookup[0]
            assert "Наблюдались вступления: *1* · людей: *1*" in lookup[0]
            assert "ID `8080`" in lookup[0]

            unsafe_payment = FakeCallback(
                f"adm_offer_set_payment:{review_offer_id}:enabled:sp:0"
            )
            asyncio.run(app.adm_offer_toggle_payment(unsafe_payment))
            assert any("финальный срез не готов" in text for text in unsafe_payment.answers)
            with Session() as s:
                assert not s.get(Offer, review_offer_id).payment_enabled
                assert app._calculate_worker_balance(s, worker_id) == 0

            export_callback = FakeCallback(f"asuex:{review_offer_id}")
            asyncio.run(app.subscriber_project_export(export_callback))
            assert len(export_callback.message.documents) == 1, (
                export_callback.answers,
                export_callback.message.answers,
            )
            exported_document, exported_caption = export_callback.message.documents[0]
            assert str(exported_document.filename).endswith("_subscribers.csv")
            assert "Состояние на момент остановки" in exported_caption

            rate_reset = FakeCallback(f"adm_worker_sub_rate_reset:{worker_id}:pg:2")
            asyncio.run(app.adm_worker_rate_reset(rate_reset))
            limit_reset = FakeCallback(limit_reset_callback)
            asyncio.run(app.adm_worker_subscriber_limit_reset(limit_reset, FakeState({})))
            with Session() as s:
                assert s.scalar(select(WorkerUnitRate).where(
                    WorkerUnitRate.worker_id == worker_id,
                    WorkerUnitRate.billing_basis == "subscriber",
                )) is None
                rate_history = list(s.scalars(
                    select(WorkerUnitRateHistory.rate_cents)
                    .where(WorkerUnitRateHistory.worker_id == worker_id)
                    .where(WorkerUnitRateHistory.billing_basis == "subscriber")
                    .order_by(WorkerUnitRateHistory.revision)
                ).all())
                assert rate_history == [1200, 1550, None], rate_history
                assert s.scalar(select(WorkerUnitLimit).where(
                    WorkerUnitLimit.worker_id == worker_id,
                    WorkerUnitLimit.billing_basis == "subscriber",
                )) is None
        finally:
            app.session = original_session
            db.SessionLocal = original_session_factory
            app.is_admin = original_is_admin
            app.has_permission = original_has_permission
            app.admin_permissions_for = original_permissions
            app.edit_panel = original_edit_panel
            engine.dispose()

    print("subscriber admin rate/limit controls: OK")


if __name__ == "__main__":
    run()
