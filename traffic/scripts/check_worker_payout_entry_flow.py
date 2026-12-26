"""Regression checks for worker payout entry points and correction-only checks."""

from __future__ import annotations

import asyncio
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import sessionmaker

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app
from db import (
    Base,
    FinancialAdjustment,
    Lead,
    Offer,
    Payment,
    PaymentItem,
    PaymentProjectClaim,
    Worker,
)


WALLET = "T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb"
BEP20_WALLET = "0x0000000000000000000000000000000000000001"
TON_WALLET = "EQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAM9c"


class FakeState:
    def __init__(self, initial: dict | None = None):
        self.data = dict(initial or {})
        self.current_state = None

    async def clear(self):
        self.data.clear()
        self.current_state = None

    async def get_state(self):
        return getattr(self.current_state, "state", self.current_state)

    async def get_data(self):
        return dict(self.data)

    async def update_data(self, **values):
        self.data.update(values)

    async def set_state(self, value):
        self.current_state = value


class FakeCallback:
    def __init__(self, worker: Worker, data: str):
        self.data = data
        self.message = object()
        self.bot = object()
        self.from_user = type(
            "FakeUser",
            (),
            {
                "id": int(worker.tg_id),
                "username": worker.username,
                "full_name": worker.display_name,
            },
        )()
        self.answers: list[tuple[tuple, dict]] = []

    async def answer(self, *args, **kwargs):
        self.answers.append((args, kwargs))


def _callbacks(markup) -> list[str]:
    return [
        str(button.callback_data or "")
        for row in getattr(markup, "inline_keyboard", [])
        for button in row
    ]


def _buttons(markup) -> list[str]:
    return [
        str(button.text or "")
        for row in getattr(markup, "inline_keyboard", [])
        for button in row
    ]


def _lead(worker_id: int, offer_id: int, user_tg_id: int) -> Lead:
    return Lead(
        worker_id=int(worker_id),
        offer_id=int(offer_id),
        user_tg_id=int(user_tg_id),
        invited_by_link="",
        invited_by_code="",
    )


def main() -> int:
    with TemporaryDirectory(prefix="payout_entry_check_") as temp_dir:
        engine = create_engine(
            f"sqlite:///{Path(temp_dir) / 'payout_entry.sqlite3'}",
            future=True,
        )
        Session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
        Base.metadata.create_all(engine)
        now = datetime.now(timezone.utc).replace(microsecond=0)

        with Session.begin() as s:
            entry_worker = Worker(
                tg_id=71001,
                username="entry",
                display_name="Entry Traffer",
                is_approved=True,
                payout_method=WALLET,
            )
            partial_worker = Worker(
                tg_id=71002,
                username="partial_entry",
                display_name="Partial Traffer",
                is_approved=True,
                payout_method=WALLET,
            )
            correction_worker = Worker(
                tg_id=71003,
                username="correction_entry",
                display_name="Correction Traffer",
                is_approved=True,
                payout_method=WALLET,
            )
            s.add_all([entry_worker, partial_worker, correction_worker])
            s.flush()

            entry_offer = Offer(
                title="Історія — доступний проєкт",
                channel_id=-71001,
                price_uah=10_000,
                description="",
                is_open=False,
                payment_enabled=True,
                stop_at=now,
            )
            delayed_offer = Offer(
                title="Історія — затримка",
                channel_id=-71002,
                price_uah=10_000,
                description="",
                is_open=False,
                payment_enabled=True,
                payment_delayed=True,
                stop_at=now - timedelta(minutes=1),
            )
            partial_offer = Offer(
                title="Проєкт с частичной виплатой",
                channel_id=-71003,
                price_uah=10_000,
                description="",
                is_open=False,
                payment_enabled=True,
                stop_at=now - timedelta(minutes=2),
            )
            correction_offer = Offer(
                title="Оплачений проєкт с доплатой",
                channel_id=-71004,
                price_uah=10_000,
                description="",
                is_open=False,
                payment_enabled=True,
                stop_at=now - timedelta(minutes=3),
            )
            s.add_all([entry_offer, delayed_offer, partial_offer, correction_offer])
            s.flush()

            s.add_all([
                _lead(entry_worker.id, entry_offer.id, 72001),
                _lead(entry_worker.id, delayed_offer.id, 72002),
                _lead(partial_worker.id, partial_offer.id, 72003),
                _lead(partial_worker.id, partial_offer.id, 72004),
                _lead(partial_worker.id, partial_offer.id, 72005),
                _lead(correction_worker.id, correction_offer.id, 72006),
                _lead(correction_worker.id, correction_offer.id, 72007),
            ])
            partial_payment = Payment(
                worker_id=partial_worker.id,
                usdt_trc20=WALLET,
                amount_uah=10_000,
                status="paid",
                processed_at=now,
            )
            paid_project_payment = Payment(
                worker_id=correction_worker.id,
                usdt_trc20=WALLET,
                amount_uah=20_000,
                status="paid",
                processed_at=now,
            )
            s.add_all([partial_payment, paid_project_payment])
            s.flush()
            s.add_all([
                PaymentItem(
                    payment_id=partial_payment.id,
                    offer_id=partial_offer.id,
                    leads_count=1,
                    price_uah=10_000,
                    subtotal_uah=10_000,
                ),
                PaymentProjectClaim(
                    payment_id=paid_project_payment.id,
                    worker_id=correction_worker.id,
                    offer_id=correction_offer.id,
                ),
            ])
            correction = FinancialAdjustment(
                worker_id=correction_worker.id,
                offer_id=correction_offer.id,
                kind="accounting_correction",
                note="Доплата після сверки",
                amount_uah=2_500,
            )
            s.add(correction)
            s.flush()

            ids = {
                "entry_offer": int(entry_offer.id),
                "delayed_offer": int(delayed_offer.id),
                "partial_offer": int(partial_offer.id),
                "correction_offer": int(correction_offer.id),
                "correction": int(correction.id),
                "paid_project_payment": int(paid_project_payment.id),
            }
            workers = {
                int(entry_worker.tg_id): entry_worker,
                int(partial_worker.tg_id): partial_worker,
                int(correction_worker.tg_id): correction_worker,
            }

        rendered: list[dict] = []

        async def capture_edit(_bot, _worker, text, reply_markup=None, **kwargs):
            rendered.append({
                "text": str(text),
                "markup": reply_markup,
                "kwargs": kwargs,
            })

        async def notify_one(*_args, **_kwargs):
            return 1

        original_session = app.session
        original_get_worker = app.get_or_create_worker
        original_edit_panel = app.edit_panel
        original_deliver_admin_notifications = app._deliver_admin_notification_ids
        original_is_admin = app.is_admin
        original_deliver_notification = app._deliver_worker_notification
        try:
            app.session = lambda: Session()
            app.get_or_create_worker = lambda tg_id, *_args, **_kwargs: workers[int(tg_id)]
            app.edit_panel = capture_edit
            app._deliver_admin_notification_ids = notify_one

            # A single eligible project is preselected, and funds stays the return target.
            main_state = FakeState({"stale": True})
            asyncio.run(app.cb_payout(FakeCallback(workers[71001], "payout:funds"), main_state))
            assert main_state.data["sel"] == [ids["entry_offer"]]
            assert main_state.data["payout_return_callback"] == "hub:funds"
            assert "✓ *Выбрано:* 1" in rendered[-1]["text"]
            assert "hub:funds" in _callbacks(rendered[-1]["markup"])

            # The history card exposes a contextual button for its own offer.
            history_state = FakeState({"stale": True})
            history_callback = app._history_offer_callback(ids["entry_offer"], history_page=3, detail_page=0)
            asyncio.run(app.cb_hist_offer(FakeCallback(workers[71001], history_callback), history_state))
            assert history_state.data == {}
            payout_callbacks = [
                value for value in _callbacks(rendered[-1]["markup"])
                if value.startswith("payout:offer:")
            ]
            assert payout_callbacks == [
                app._history_payout_entry_callback(ids["entry_offer"], history_page=3, detail_page=0)
            ]

            # Entering from history preselects only that project and preserves
            # the exact card as the return/cancel target.
            contextual_callback = payout_callbacks[0]
            history_payout_state = FakeState()
            asyncio.run(
                app.cb_payout(
                    FakeCallback(workers[71001], contextual_callback),
                    history_payout_state,
                )
            )
            expected_return = app._history_offer_callback(ids["entry_offer"], history_page=3, detail_page=0)
            assert history_payout_state.data["sel"] == [ids["entry_offer"]]
            assert history_payout_state.data["payout_return_callback"] == expected_return
            assert "✓ *Выбрано:* 1" in rendered[-1]["text"]
            assert expected_return in _callbacks(rendered[-1]["markup"])

            # Wallet and preview screens can return to the same selection
            # without dropping either the project or its history origin.
            asyncio.run(
                app.payout_back_to_selection(
                    FakeCallback(workers[71001], "pyt_back_selection"),
                    history_payout_state,
                )
            )
            assert history_payout_state.data["sel"] == [ids["entry_offer"]]
            assert history_payout_state.data["payout_return_callback"] == expected_return
            assert expected_return in _callbacks(rendered[-1]["markup"])
            assert any(
                "К выбору проектов" in label
                for label in _buttons(app.kb_requisites_confirm(cancel_callback=expected_return))
            )
            assert expected_return in _callbacks(
                app.kb_preview_actions(cancel_callback=expected_return)
            )

            # A delayed project cannot be smuggled in by a contextual callback.
            delayed_state = FakeState()
            delayed_context = app._history_payout_entry_callback(ids["delayed_offer"], history_page=0, detail_page=0)
            asyncio.run(app.cb_payout(FakeCallback(workers[71001], delayed_context), delayed_state))
            assert delayed_state.data["sel"] == []
            assert "сейчас нельзя добавить" in rendered[-1]["text"]

            # Preview math must never display N × rate = a partial remainder.
            partial_preview, partial_total, partial_has_data = app._render_payout_preview(
                workers[71002],
                [ids["partial_offer"]],
                WALLET,
            )
            assert partial_has_data and app.price_to_cents(partial_total) == 20_000
            assert "Остаток после частичной выплаты: *200 руб.*" in partial_preview
            assert "3 заявки × 100 руб. = *200 руб.*" not in partial_preview

            # A paid project with a new correction remains selectable, and its
            # new check must not create a duplicate project claim or re-pay
            # leads. The fixture deliberately models a legacy paid claim with
            # no PaymentItem, which must still mean "fully paid".
            with Session() as s:
                correction_worker = s.scalar(select(Worker).where(Worker.tg_id == 71003))
                choices, blocked, delayed, pending = app._collect_payout_offer_choices(
                    s, correction_worker.id
                )
                assert not blocked and not delayed and not pending
                correction_choice = next(
                    item for item in choices
                    if int(item["offer_id"]) == ids["correction_offer"]
                )
                assert correction_choice["project_cents"] == 0
                assert correction_choice["adjustment_cents"] == 2_500

            correction_preview, correction_total, correction_has_data = app._render_payout_preview(
                workers[71003],
                [ids["correction_offer"]],
                WALLET,
            )
            assert correction_has_data and app.price_to_cents(correction_total) == 2_500
            assert "Оплачений проєкт с доплатой — Доплата після сверки: 25 руб." in correction_preview
            with Session() as s:
                signature = app._build_payout_preview_signature(
                    s,
                    workers[71003].id,
                    [ids["correction_offer"]],
                )
            correction_state = FakeState({
                "sel": [ids["correction_offer"]],
                "allow_adjustment_only": False,
                "usdt": WALLET,
                "wallets_snapshot": [
                    {"network": "trc20", "address": WALLET},
                    {"network": "bep20", "address": BEP20_WALLET},
                    {"network": "ton", "address": TON_WALLET},
                ],
                "total": correction_total,
                "preview_text": correction_preview,
                "preview_signature": signature,
                "payout_preview_id": "correction-check",
                "payout_return_callback": app._history_offer_callback(
                    ids["correction_offer"], history_page=1, detail_page=0
                ),
            })
            asyncio.run(
                app.payout_send(
                    FakeCallback(workers[71003], "pyt_send:correction-check"),
                    correction_state,
                )
            )

            with Session() as s:
                payment_ids = list(s.scalars(
                    select(Payment.id)
                    .where(Payment.worker_id == workers[71003].id)
                    .order_by(Payment.id.asc())
                ).all())
                assert len(payment_ids) == 2
                correction_payment_id = int(payment_ids[-1])
                correction_payment = s.get(Payment, correction_payment_id)
                assert correction_payment.status == "pending"
                assert correction_payment.amount_uah == 2_500
                assert correction_payment.usdt_trc20 == ""
                assert json.loads(correction_payment.wallets_snapshot) == [
                    {"network": "trc20", "address": WALLET},
                    {"network": "bep20", "address": BEP20_WALLET},
                    {"network": "ton", "address": TON_WALLET},
                ]
                correction_item = s.scalar(
                    select(PaymentItem).where(PaymentItem.payment_id == correction_payment_id)
                )
                assert correction_item
                assert correction_item.subtotal_uah == 0
                assert correction_item.leads_count == 0
                assert s.scalar(
                    select(func.count(PaymentProjectClaim.id)).where(
                        PaymentProjectClaim.worker_id == workers[71003].id,
                        PaymentProjectClaim.offer_id == ids["correction_offer"],
                    )
                ) == 1
                correction_row = s.get(FinancialAdjustment, ids["correction"])
                assert correction_row.taken == 1
                assert correction_row.payment_id == correction_payment_id
                choices, _blocked, _delayed, pending = app._collect_payout_offer_choices(
                    s, workers[71003].id
                )
                assert ids["correction_offer"] not in {
                    int(item["offer_id"]) for item in choices
                }
                assert ids["correction_offer"] in {
                    int(offer_id) for offer_id, _title in pending
                }
            assert f"Чек #{correction_payment_id} отправлен" in rendered[-1]["text"]

            # A submitted check keeps every wallet.  The administrator must
            # explicitly select one before it can be marked paid, and only
            # that selected immutable pair is saved to the final payment.
            app.is_admin = lambda _tg_id: True
            async def _deliver_noop(_notification_id):
                return True
            app._deliver_worker_notification = _deliver_noop
            asyncio.run(app.cb_pay_select_wallet(
                FakeCallback(workers[71003], f"pay_wallet:{correction_payment_id}:ton")
            ))
            confirm_callback = next(
                callback
                for callback in _callbacks(rendered[-1]["markup"])
                if callback.startswith(f"pcf:{correction_payment_id}:")
            )
            assert "USDT TON" in rendered[-1]["text"]
            asyncio.run(app.cb_pay_ok(FakeCallback(workers[71003], confirm_callback)))
            with Session() as s:
                finalized = s.get(Payment, correction_payment_id)
                assert finalized.status == "paid"
                assert finalized.payout_network == "ton"
                assert finalized.usdt_trc20 == TON_WALLET

        finally:
            app.session = original_session
            app.get_or_create_worker = original_get_worker
            app.edit_panel = original_edit_panel
            app._deliver_admin_notification_ids = original_deliver_admin_notifications
            app.is_admin = original_is_admin
            app._deliver_worker_notification = original_deliver_notification
            engine.dispose()

    print("OK: worker payout entry flow checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
