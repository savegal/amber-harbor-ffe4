"""Regression checks for the administrator's worker Projects section."""

from __future__ import annotations

import asyncio
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

from aiogram.exceptions import TelegramBadRequest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app
import db
from db import Base, FinancialAdjustment, Lead, Offer, OfferWorkerFinal, Payment, PaymentItem, PaymentProjectClaim, Worker


class FakeMessage:
    def __init__(self) -> None:
        self.text = ""
        self.reply_markup = None
        self.chat = SimpleNamespace(id=1, type="private")
        self.message_id = 1
        self.bot = self

    async def __call__(self, method):
        raise TelegramBadRequest(method, "Rich messages are not supported")

    async def edit_message_text(self, *, text, **kwargs):
        await self.edit_text(text, **kwargs)

    async def edit_text(self, text: str, **kwargs):
        self.text = text
        self.reply_markup = kwargs.get("reply_markup")


class FakeUser:
    id = 1
    username = "admin"
    full_name = "Admin"


class FakeCallback:
    def __init__(self, data: str) -> None:
        self.data = data
        self.from_user = FakeUser()
        self.message = FakeMessage()

    async def answer(self, *_args, **_kwargs):
        return None


def main() -> int:
    with TemporaryDirectory() as temp_dir:
        engine = create_engine(f"sqlite:///{Path(temp_dir) / 'worker_projects.sqlite3'}", future=True)
        Session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
        Base.metadata.create_all(engine)
        now = datetime.now(timezone.utc).replace(microsecond=0)

        with Session.begin() as s:
            worker = Worker(tg_id=101, username="worker", display_name="Worker", is_approved=True)
            paid_offer = Offer(
                title="Frozen paid project", channel_id=-1001, price_uah=10_000,
                description="", is_open=False,
                payment_enabled=True, payment_enabled_at=now - timedelta(days=1),
            )
            active_offer = Offer(
                title="Active project", channel_id=-1002, price_uah=12_000,
                description="", is_open=True,
            )
            delayed_offer = Offer(
                title="Delayed project", channel_id=-1003, price_uah=8_000,
                description="", is_open=False,
                payment_enabled=False, payment_delayed=True,
            )
            s.add_all([worker, paid_offer, active_offer, delayed_offer])
            s.flush()
            # No current Lead remains for this stopped offer: the view must
            # still use the frozen exact total.
            s.add(OfferWorkerFinal(
                worker_id=worker.id, offer_id=paid_offer.id, raw_leads=3,
            ))
            s.add(Lead(
                worker_id=worker.id, offer_id=active_offer.id, user_tg_id=5001,
                source_channel_id=active_offer.channel_id, invited_by_link="active", invited_by_code="",
                worker_price_uah=12_000,
            ))
            s.add(FinancialAdjustment(
                worker_id=worker.id, offer_id=delayed_offer.id, kind="accounting_correction", amount_uah=500,
            ))
            payment = Payment(
                worker_id=worker.id, usdt_trc20="TWorkerWallet", amount_uah=30_000,
                status="paid", processed_at=now,
            )
            s.add(payment)
            s.flush()
            s.add_all([
                PaymentItem(
                    payment_id=payment.id, offer_id=paid_offer.id, leads_count=3,
                    price_uah=10_000, subtotal_uah=30_000,
                ),
                PaymentProjectClaim(
                    payment_id=payment.id, worker_id=worker.id, offer_id=paid_offer.id,
                ),
            ])

        original_session = app.session
        original_session_factory = db.SessionLocal
        original_is_admin = app.is_admin
        original_has_permission = app.has_permission
        try:
            app.session = lambda: Session()
            db.SessionLocal = Session
            app.is_admin = lambda _tg_id: True
            app.has_permission = lambda _tg_id, _permission: True

            card_callback = FakeCallback(f"adm_w:{worker.id}:pg:3")
            asyncio.run(app.adm_worker_card(card_callback))
            assert "├ Всего заявок: *4*" in card_callback.message.text
            assert "├ Проектов с заявками: *2*" in card_callback.message.text

            projects_callback = FakeCallback(f"adm_worker_offers:{worker.id}:page:0:pg:3")
            asyncio.run(app.adm_worker_offers(projects_callback))
            text = projects_callback.message.text
            assert "▤ Учтено: *4 заявки* · открыто: *1* · закрыто: *2*" in text
            assert "Frozen paid project" in text and "Заявок: *3*" in text
            assert "Оплата: ✓ Оплачено" in text
            assert "Active project" in text and "Откроется после завершения проекта" in text
            assert "Delayed project" in text and "◌ Оплата задержана" in text
            assert "Незакрытые начисления/списание: *+5* руб." in text
            callbacks = [button.callback_data for row in projects_callback.message.reply_markup.inline_keyboard for button in row]
            assert f"adm_w:{worker.id}:pg:3" in callbacks
        finally:
            app.session = original_session
            db.SessionLocal = original_session_factory
            app.is_admin = original_is_admin
            app.has_permission = original_has_permission
            engine.dispose()

    print("OK: worker projects checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
