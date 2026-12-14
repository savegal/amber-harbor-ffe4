"""Regression checks for post-stop individual worker rate corrections."""

from __future__ import annotations

import asyncio
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app
from db import (
    Base,
    Lead,
    Offer,
    OfferWorkerFinal,
    OfferWorkerRateOverride,
    Payment,
    PaymentProjectClaim,
    Worker,
    WorkerNotification,
)
from stats_service import get_effective_pricing_by_pair, get_worker_effective_pricing_by_offer


class FakeState:
    def __init__(self, data: dict):
        self.data = dict(data)
        self.cleared = False

    async def get_data(self):
        return dict(self.data)

    async def clear(self):
        self.data.clear()
        self.cleared = True


class FakeCallback:
    def __init__(self, offer_id: int):
        self.data = f"adm_offer_rate_apply:{offer_id}"
        self.from_user = type(
            "FakeUser",
            (),
            {"id": 999, "username": "admin", "full_name": "Admin"},
        )()
        self.message = object()
        self.answers: list[tuple[tuple, dict]] = []

    async def answer(self, *args, **kwargs):
        self.answers.append((args, kwargs))


def main() -> int:
    with TemporaryDirectory() as temp_dir:
        engine = create_engine(f"sqlite:///{Path(temp_dir) / 'rate_override_check.sqlite3'}", future=True)
        Session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
        Base.metadata.create_all(engine)
        now = datetime.now(timezone.utc).replace(microsecond=0)

        with Session.begin() as s:
            worker = Worker(tg_id=1001, display_name="Worker", is_approved=True)
            offer = Offer(
                title="Closed offer",
                channel_id=-1001,
                price_uah=100,
                description="",
                is_open=False,
                start_at=now - timedelta(days=2),
                stop_at=now - timedelta(days=1),
            )
            s.add_all([worker, offer])
            s.flush()
            # Two source rows and one synthetic final lead prove that the
            # correction covers the frozen total, not just stored Lead rows.
            s.add_all([
                Lead(
                    worker_id=worker.id,
                    offer_id=offer.id,
                    user_tg_id=2001,
                    invited_by_link="one",
                    worker_price_uah=100,
                    created_at=now - timedelta(days=2),
                ),
                Lead(
                    worker_id=worker.id,
                    offer_id=offer.id,
                    user_tg_id=2002,
                    invited_by_link="two",
                    worker_price_uah=150,
                    created_at=now - timedelta(days=2, minutes=1),
                ),
                OfferWorkerFinal(
                    offer_id=offer.id,
                    worker_id=worker.id,
                    raw_leads=3,
                    created_at=now - timedelta(days=1),
                ),
                OfferWorkerRateOverride(
                    offer_id=offer.id,
                    worker_id=worker.id,
                    rate_uah=250,
                    updated_by_admin_id=999,
                ),
            ])

        with Session() as s:
            worker_pricing = get_worker_effective_pricing_by_offer(s, 1)
            assert worker_pricing[1]["leads"] == 3
            assert worker_pricing[1]["amount_cents"] == 750
            assert worker_pricing[1]["single_rate_cents"] == 250

            team_pricing = get_effective_pricing_by_pair(s, [1])
            assert team_pricing[(1, 1)]["leads"] == 3
            assert team_pricing[(1, 1)]["amount_cents"] == 750
            assert team_pricing[(1, 1)]["single_rate_cents"] == 250

        # The actual administrator entry point must render too.  This catches
        # presentation-only failures that pure accounting checks cannot see.
        original_session = app.session
        original_is_admin = app.is_admin
        original_get_or_create_worker = app.get_or_create_worker
        original_edit_panel = app.edit_panel
        original_deliver = app._deliver_worker_notification_ids
        try:
            app.session = lambda: Session()
            panel = app._build_offer_rate_override_panel(1)
            assert panel is not None
            panel_text, panel_keyboard = panel
            assert "Ставки трафферов после остановки" in panel_text
            assert "3 заявки" in panel_text
            assert panel_keyboard is not None

            rendered: list[str] = []

            async def fake_edit_panel(_bot, _worker, text, *_args, **_kwargs):
                rendered.append(str(text))

            async def fake_deliver(_notification_ids):
                return None

            app.is_admin = lambda _tg_id: True
            app.get_or_create_worker = lambda *_args, **_kwargs: worker
            app.edit_panel = fake_edit_panel
            app._deliver_worker_notification_ids = fake_deliver

            # Apply the real callback, not just the accounting helper.  The
            # frozen three-lead total must change atomically and enqueue the
            # durable worker notification once.
            with Session() as s:
                current_offer, current_rows = app._get_offer_rate_override_rows(s, 1)
                expected = app._offer_rate_confirmation_snapshot(current_offer, current_rows, {1})
            apply_state = FakeState({
                "offer_rate_offer_id": 1,
                "offer_rate_target_ids": [1],
                "offer_rate_cents": 300,
                "offer_rate_expected": expected,
                "offer_rate_page": 0,
                "offer_rate_source_page": 0,
            })
            apply_callback = FakeCallback(1)
            asyncio.run(app.adm_offer_rate_apply(apply_callback, apply_state))
            assert apply_state.cleared
            assert rendered and "сохранена" in rendered[-1]
            with Session() as s:
                override = s.query(OfferWorkerRateOverride).one()
                assert override.rate_uah == 300
                assert get_worker_effective_pricing_by_offer(s, 1)[1]["amount_cents"] == 900
                notifications = s.query(WorkerNotification).all()
                assert len(notifications) == 1
                assert notifications[0].category == "offer_rate_recalculated:1:1:300"

            # Once a payout claim exists, replaying the old confirmation must
            # be rejected and must not mutate the already frozen payment.
            with Session.begin() as s:
                payment = Payment(
                    worker_id=1,
                    usdt_trc20="T" + "A" * 33,
                    amount_uah=900,
                    status="pending",
                )
                s.add(payment)
                s.flush()
                s.add(PaymentProjectClaim(
                    payment_id=payment.id,
                    worker_id=1,
                    offer_id=1,
                ))

            locked_state = FakeState({
                "offer_rate_offer_id": 1,
                "offer_rate_target_ids": [1],
                "offer_rate_cents": 400,
                "offer_rate_page": 0,
                "offer_rate_source_page": 0,
            })
            locked_callback = FakeCallback(1)
            asyncio.run(app.adm_offer_rate_apply(locked_callback, locked_state))
            assert locked_state.cleared
            assert locked_callback.answers[-1][1].get("show_alert") is True
            assert "чек" in locked_callback.answers[-1][0][0].lower()
            with Session() as s:
                assert s.query(OfferWorkerRateOverride).one().rate_uah == 300
        finally:
            app.session = original_session
            app.is_admin = original_is_admin
            app.get_or_create_worker = original_get_or_create_worker
            app.edit_panel = original_edit_panel
            app._deliver_worker_notification_ids = original_deliver

        engine.dispose()

    print("Offer rate override checks passed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
