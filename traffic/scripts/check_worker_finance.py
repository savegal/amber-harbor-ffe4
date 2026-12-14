"""Regression checks for the financial sections of a worker card.

The test uses a disposable SQLite database and covers deductions, partial
settlement, manual-payment rollback, payment claims, delayed-project totals,
and the guarantee that enabled payouts never expire automatically.
"""

from __future__ import annotations

import asyncio
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from types import SimpleNamespace

from sqlalchemy import create_engine, event, select
from sqlalchemy.orm import sessionmaker

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app
from stats_service import build_worker_my_stats_snapshot
from db import (
    AdminDeductionApplication,
    Base,
    FinancialAdjustment,
    Lead,
    Offer,
    Payment,
    PaymentItem,
    PaymentProjectClaim,
    Worker,
    WorkerNotification,
)


def _lead(worker_id: int, offer_id: int, tg_id: int) -> Lead:
    return Lead(
        worker_id=worker_id,
        offer_id=offer_id,
        user_tg_id=tg_id,
        invited_by_link="",
        invited_by_code="",
    )


def main() -> int:
    worker_preview = "≡ *Чек на выплату*\n◎ Траффер: Старое имя\n◇ *USDT-кошелёк*\n₽ *Итог*"
    admin_notice = app._admin_payout_notice_from_preview(worker_preview, 73, "Новый\\_траффер")
    assert "≡ *Новый чек на выплату* #73" in admin_notice
    assert "◎ Траффер: Новый\\_траффер" in admin_notice
    assert "◇ *USDT-кошелёк*" in admin_notice and "▣ *Итог*" in admin_notice
    assert "#74" in app._admin_payout_notice_from_preview("≡ *Чек на выплату*", 74, "Имя")

    # Payment submission has exactly three closed-offer states. Explicit
    # callbacks must converge even when Telegram replays an older button.
    state = SimpleNamespace(
        is_open=False,
        auto_start_queued=False,
        payment_enabled=False,
        payment_delayed=False,
        payment_enabled_at=None,
    )
    app._set_offer_payment_delayed(state, True)
    assert app._offer_payment_state(state) == "delayed"
    app._set_offer_payment_enabled(state, False)
    assert app._offer_payment_state(state) == "blocked"
    assert state.payment_enabled is False and state.payment_delayed is False
    app._set_offer_payment_delayed(state, True)
    app._set_offer_payment_enabled(state, True)
    assert app._offer_payment_state(state) == "enabled"
    assert state.payment_enabled is True and state.payment_delayed is False

    with TemporaryDirectory() as temp_dir:
        engine = create_engine(f"sqlite:///{Path(temp_dir) / 'finance_check.sqlite3'}", future=True)
        Session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
        Base.metadata.create_all(engine)
        now = datetime.now(timezone.utc).replace(microsecond=0)

        with Session.begin() as s:
            partial_worker = Worker(
                tg_id=1001,
                username="partial",
                display_name="Partial",
                is_approved=True,
                payout_method="T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb",
            )
            summary_worker = Worker(
                tg_id=1002,
                username="summary",
                display_name="Summary",
                is_approved=True,
                payout_method="T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb",
            )
            adjustment_only_worker = Worker(
                tg_id=1003,
                username="adjustment_only",
                display_name="FinancialAdjustment only",
                is_approved=True,
            )
            no_expiry_worker = Worker(
                tg_id=1099,
                username="no_expiry",
                display_name="No expiry",
                is_approved=True,
            )
            s.add_all([partial_worker, summary_worker, adjustment_only_worker, no_expiry_worker])
            s.flush()

            partial_offer = Offer(
                title="Partial settlement",
                channel_id=-10001,
                price_uah=10_000,
                description="",
                is_open=False,
                payment_enabled=True,
                payment_enabled_at=now - timedelta(days=1),
            )
            normal_offer = Offer(
                title="Normal",
                channel_id=-10002,
                price_uah=10_000,
                description="",
                is_open=False,
                payment_enabled=True,
                payment_enabled_at=now - timedelta(days=1),
            )
            delayed_offer = Offer(
                title="Delayed",
                channel_id=-10003,
                price_uah=10_000,
                description="",
                is_open=False,
                payment_enabled=True,
                payment_delayed=True,
                payment_enabled_at=now - timedelta(days=1),
            )
            old_enabled_offer = Offer(
                title="Old enabled payout",
                channel_id=-10999,
                price_uah=10_000,
                description="",
                is_open=False,
                payment_enabled=True,
                payment_enabled_at=now - timedelta(days=365),
            )
            s.add_all([partial_offer, normal_offer, delayed_offer, old_enabled_offer])
            s.flush()

            s.add_all(
                [
                    _lead(partial_worker.id, partial_offer.id, 2001),
                    _lead(partial_worker.id, partial_offer.id, 2002),
                    _lead(partial_worker.id, partial_offer.id, 2003),
                    _lead(summary_worker.id, normal_offer.id, 3001),
                    _lead(summary_worker.id, delayed_offer.id, 3002),
                    _lead(no_expiry_worker.id, old_enabled_offer.id, 4001),
                ]
            )
            s.add_all(
                [
                    FinancialAdjustment(
                        worker_id=partial_worker.id,
                        offer_id=partial_offer.id,
                        kind="accounting_correction",
                        amount_uah=5_000,
                    ),
                    FinancialAdjustment(
                        worker_id=partial_worker.id,
                        offer_id=None,
                        kind="admin_deduction",
                        note="test deduction",
                        origin_unlinked=1,
                        amount_uah=-32_000,
                    ),
                    FinancialAdjustment(
                        worker_id=summary_worker.id,
                        offer_id=None,
                        kind="admin_deduction",
                        note="summary deduction",
                        origin_unlinked=1,
                        amount_uah=-15_000,
                    ),
                    FinancialAdjustment(
                        worker_id=adjustment_only_worker.id,
                        offer_id=None,
                        kind="accounting_correction",
                        amount_uah=1_250,
                    ),
                ]
            )

        with Session() as s:
            partial_worker = s.scalar(select(Worker).where(Worker.tg_id == 1001))
            summary_worker = s.scalar(select(Worker).where(Worker.tg_id == 1002))
            adjustment_only_worker = s.scalar(select(Worker).where(Worker.tg_id == 1003))
            no_expiry_worker = s.scalar(select(Worker).where(Worker.tg_id == 1099))
            assert partial_worker and summary_worker and adjustment_only_worker and no_expiry_worker

            # Once payout is enabled, age alone must never remove the project
            # from the worker's balance or payout selector. Manual delay remains
            # a separate, explicit state.
            old_enabled_offer = s.scalar(select(Offer).where(Offer.title == "Old enabled payout"))
            delayed_offer = s.scalar(select(Offer).where(Offer.title == "Delayed"))
            assert old_enabled_offer and delayed_offer
            assert app._offer_payment_state(old_enabled_offer) == "enabled"
            assert app._offer_payment_state(delayed_offer) == "delayed"
            old_items, old_blocked, old_delayed, old_pending = app._collect_payout_offer_choices(
                s, no_expiry_worker.id
            )
            assert [item["offer_id"] for item in old_items] == [old_enabled_offer.id]
            assert not old_blocked and not old_delayed and not old_pending
            assert app._calculate_worker_balance(s, no_expiry_worker.id) == 10_000
            old_breakdown = app._calculate_pending_payout_breakdown_cents(
                s, no_expiry_worker.id, {old_enabled_offer.id}
            )
            assert old_breakdown["total_cents"] == 10_000

            # 30,000 for leads + 5,000 adjustment - 32,000 deduction.
            assert app._calculate_worker_balance(s, partial_worker.id) == 3_000
            stats_before_settlement = build_worker_my_stats_snapshot(
                s, partial_worker.id, now, timezone.utc
            )
            assert stats_before_settlement["total"]["total_earned_cents"] == 3_000

            result = app._auto_close_admin_deduction_positions(
                s, partial_worker.id, admin_tg_id=999
            )
            assert result["applied_cents"] == 32_000
            partial_payment_id = int(result["payment_id"])
            partial_item = s.scalar(
                select(PaymentItem).where(PaymentItem.payment_id == partial_payment_id)
            )
            assert partial_item and partial_item.subtotal_uah == 32_000
            offset = s.scalar(
                select(FinancialAdjustment).where(
                    FinancialAdjustment.payment_id == partial_payment_id,
                    FinancialAdjustment.kind == "admin_deduction_offset",
                )
            )
            assert offset and offset.amount_uah == -2_000
            visible_adjustment_kinds = set(s.scalars(
                select(FinancialAdjustment.kind).where(
                    FinancialAdjustment.worker_id == partial_worker.id,
                    app._worker_history_visible_adjustment_clause(),
                )
            ).all())
            assert "accounting_correction" in visible_adjustment_kinds
            assert "admin_deduction" in visible_adjustment_kinds
            assert "admin_deduction_offset" not in visible_adjustment_kinds
            assert "admin_deduction_settled" not in visible_adjustment_kinds
            settled_adjustments_cents = sum(
                int(row.amount_uah or 0)
                for row in s.scalars(
                    select(FinancialAdjustment).where(
                        FinancialAdjustment.payment_id == partial_payment_id,
                        FinancialAdjustment.kind != "admin_deduction",
                        FinancialAdjustment.taken == 1,
                    )
                ).all()
            )
            applied_deduction_cents = sum(
                int(row.amount_uah or 0)
                for row in s.scalars(
                    select(AdminDeductionApplication).where(
                        AdminDeductionApplication.payment_id == partial_payment_id
                    )
                ).all()
            )
            assert (
                int(partial_item.subtotal_uah or 0)
                + settled_adjustments_cents
                - applied_deduction_cents
            ) == int(s.get(Payment, partial_payment_id).amount_uah or 0)
            assert offset.taken == 0  # open remainder, not content of the paid check
            assert app._calculate_worker_balance(s, partial_worker.id) == 3_000
            stats_after_settlement = build_worker_my_stats_snapshot(
                s, partial_worker.id, now, timezone.utc
            )
            assert stats_after_settlement["total"]["total_earned_cents"] == 3_000
            assert stats_after_settlement["total"]["adjustment_cents"] == -27_000

            # Removing the manual paid marker must restore the original state
            # without retaining the synthetic partial-settlement offset.
            app._revert_admin_manual_paid_payment_tx(s, partial_payment_id)
            assert app._calculate_worker_balance(s, partial_worker.id) == 3_000
            assert s.scalar(
                select(FinancialAdjustment.id).where(
                    FinancialAdjustment.kind == "admin_deduction_offset",
                    FinancialAdjustment.payment_id == partial_payment_id,
                )
            ) is None
            assert s.scalar(
                select(AdminDeductionApplication.id).where(
                    AdminDeductionApplication.payment_id == partial_payment_id
                )
            ) is None

            # A normal paid check then closes the entire project and applies
            # the same deduction exactly once.
            partial_offer_id = s.scalar(select(Offer.id).where(Offer.title == "Partial settlement"))
            snapshot, error = app._build_admin_worker_manual_paid_multi_snapshot(
                s, partial_worker.id, [partial_offer_id]
            )
            assert not error and snapshot
            assert snapshot["total_cents"] == 3_000
            full_payment_id, amount_cents, notification_id = app._apply_admin_manual_paid_payment_from_snapshot(
                s, snapshot, admin_tg_id=999
            )
            assert amount_cents == 3_000
            assert notification_id is not None
            assert s.get(WorkerNotification, notification_id).category == f"payment_paid:{full_payment_id}"
            assert app._calculate_worker_balance(s, partial_worker.id) == 0
            assert s.get(Payment, full_payment_id).status == "paid"
            assert app._get_active_project_claim_status_by_offer(
                s, partial_worker.id, [partial_offer_id]
            ) == {partial_offer_id: "paid"}

            # Rollback of a full manual mark restores the unpaid remainder and
            # keeps the original deduction available for a later operation.
            app._revert_admin_manual_paid_payment_tx(s, full_payment_id)
            assert app._calculate_worker_balance(s, partial_worker.id) == 3_000
            assert not app._get_active_project_claim_status_by_offer(
                s, partial_worker.id, [partial_offer_id]
            )

            # A check with only unlinked adjustments is a valid payout path.
            adjustment_only_breakdown = app._calculate_pending_payout_breakdown_cents(
                s, adjustment_only_worker.id, set(), adjustment_only=True
            )
            assert adjustment_only_breakdown["offers_total_cents"] == 0
            assert adjustment_only_breakdown["adjustments_total_cents"] == 1_250
            assert adjustment_only_breakdown["total_cents"] == 1_250

            # The callback must route the separate-adjustments button into the
            # payout flow with adjustment-only mode enabled, rather than treating it
            # as the saved-requisites button.
            class FakeState:
                def __init__(self):
                    self.data = {}

                async def get_data(self):
                    return dict(self.data)

                async def update_data(self, **values):
                    self.data.update(values)

                async def set_state(self, _value):
                    return None

            class FakeUser:
                id = adjustment_only_worker.tg_id
                username = adjustment_only_worker.username
                full_name = adjustment_only_worker.display_name

            class FakeCallback:
                from_user = FakeUser()
                message = object()

                async def answer(self, *_args, **_kwargs):
                    return None

            original_session = app.session
            original_get_worker = app.get_or_create_worker
            original_start_flow = app._start_payout_requisites_flow
            captured_start: dict[str, object] = {}
            try:
                app.session = lambda: Session()
                app.get_or_create_worker = lambda *_args, **_kwargs: adjustment_only_worker

                async def capture_start_flow(*_args, **kwargs):
                    captured_start.update(kwargs)

                app._start_payout_requisites_flow = capture_start_flow
                asyncio.run(app.payout_adjustment_only(FakeCallback(), FakeState()))
            finally:
                app.session = original_session
                app.get_or_create_worker = original_get_worker
                app._start_payout_requisites_flow = original_start_flow

            assert captured_start["selected_offer_ids"] == []
            assert captured_start["allow_adjustment_only"] is True

            # A 150 грн deduction against 100 грн ordinary + 100 грн delayed
            # must leave 50 грн in delayed, never 100 грн with a 50 грн total.
            snapshot = app._compute_admin_team_payables_snapshot(s)
            summary = next(
                item for item in snapshot["workers"]
                if item["worker_id"] == summary_worker.id
            )
            assert summary["total_cents"] == 5_000
            assert summary["normal_cents"] == 0
            assert summary["delayed_cents"] == 5_000
            assert summary["total_cents"] == summary["normal_cents"] + summary["delayed_cents"]

            # A correction created after the main project payment must retain
            # its offer context everywhere. In particular, a delayed project
            # stays in the delayed bucket and a manual correction-only payment
            # must not create a second claim for the lead base.
            correction_worker = Worker(
                tg_id=1005,
                username="post_paid_correction",
                display_name="Post-paid correction",
                is_approved=True,
                payout_method="T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb",
            )
            correction_offer = Offer(
                title="Paid then corrected",
                channel_id=-10005,
                price_uah=10_000,
                description="",
                is_open=False,
                payment_enabled=True,
                payment_delayed=True,
                payment_enabled_at=now - timedelta(days=1),
            )
            s.add_all([correction_worker, correction_offer])
            s.flush()
            s.add(_lead(correction_worker.id, correction_offer.id, 5001))
            original_paid = Payment(
                worker_id=correction_worker.id,
                usdt_trc20=correction_worker.payout_method,
                amount_uah=10_000,
                status="paid",
                origin="admin_manual_paid",
                processed_at=now,
            )
            s.add(original_paid)
            s.flush()
            s.add_all([
                PaymentItem(
                    payment_id=original_paid.id,
                    offer_id=correction_offer.id,
                    leads_count=1,
                    price_uah=10_000,
                    subtotal_uah=10_000,
                ),
                PaymentProjectClaim(
                    payment_id=original_paid.id,
                    worker_id=correction_worker.id,
                    offer_id=correction_offer.id,
                ),
            ])
            post_paid_adjustment = FinancialAdjustment(
                worker_id=correction_worker.id,
                offer_id=correction_offer.id,
                kind="accounting_correction",
                note="post-paid correction",
                amount_uah=2_500,
            )
            s.add(post_paid_adjustment)
            s.flush()

            payables = app._compute_admin_team_payables_snapshot(s)
            correction_row = next(
                item for item in payables["workers"]
                if item["worker_id"] == correction_worker.id
            )
            assert correction_row["normal_cents"] == 0
            assert correction_row["delayed_cents"] == 2_500
            assert correction_row["other_cents"] == 0
            assert correction_row["delayed_projects"][correction_offer.id]["cents"] == 2_500

            actionables = app._collect_admin_team_payables_actionables(s, correction_worker.id)
            assert not actionables["normal_projects"]
            assert len(actionables["delayed_projects"]) == 1
            assert actionables["delayed_projects"][0]["project_cents"] == 0
            assert actionables["delayed_projects"][0]["adjustment_cents"] == 2_500
            assert actionables["delayed_projects"][0]["claim_project"] is False
            assert not actionables["other"]["adjustments"]
            assert correction_offer.id in {
                int(offer.id) for offer in app._collect_payment_control_closed_offers(s)
            }

            correction_snapshot, correction_error = app._build_admin_worker_manual_paid_multi_snapshot(
                s, correction_worker.id, [correction_offer.id]
            )
            assert not correction_error and correction_snapshot
            assert correction_snapshot["project_cents"] == 0
            assert correction_snapshot["adjustment_cents"] == 2_500
            assert correction_snapshot["total_cents"] == 2_500
            correction_payment_id, correction_amount, _notification_id = (
                app._apply_admin_manual_paid_payment_from_snapshot(
                    s, correction_snapshot, admin_tg_id=999
                )
            )
            assert correction_amount == 2_500
            assert s.scalar(
                select(PaymentItem.leads_count)
                .where(PaymentItem.payment_id == correction_payment_id)
            ) == 0
            assert s.scalar(
                select(PaymentItem.subtotal_uah)
                .where(PaymentItem.payment_id == correction_payment_id)
            ) == 0
            assert len(s.scalars(
                select(PaymentProjectClaim)
                .where(
                    PaymentProjectClaim.worker_id == correction_worker.id,
                    PaymentProjectClaim.offer_id == correction_offer.id,
                )
            ).all()) == 1
            assert post_paid_adjustment.taken == 1
            assert post_paid_adjustment.payment_id == correction_payment_id
            assert app._calculate_worker_balance(s, correction_worker.id) == 0

            # Reverting only the correction payment restores the correction,
            # while the original project claim and paid lead base remain closed.
            app._revert_admin_manual_paid_payment_tx(s, correction_payment_id)
            s.flush()
            assert s.get(Payment, original_paid.id) is not None
            assert len(s.scalars(
                select(PaymentProjectClaim)
                .where(
                    PaymentProjectClaim.worker_id == correction_worker.id,
                    PaymentProjectClaim.offer_id == correction_offer.id,
                )
            ).all()) == 1
            assert post_paid_adjustment.taken == 0
            assert post_paid_adjustment.payment_id is None
            assert post_paid_adjustment.offer_id == correction_offer.id
            assert app._calculate_worker_balance(s, correction_worker.id) == 2_500

            correction_deduction = FinancialAdjustment(
                worker_id=correction_worker.id,
                offer_id=None,
                kind="admin_deduction",
                note="partial correction settlement",
                origin_unlinked=1,
                amount_uah=-1_000,
            )
            s.add(correction_deduction)
            s.flush()
            partial_correction_result = app._auto_close_admin_deduction_positions(
                s, correction_worker.id, admin_tg_id=999
            )
            assert partial_correction_result["applied_cents"] == 1_000
            partial_correction_payment_id = int(partial_correction_result["payment_id"])
            partial_correction_item = s.scalar(
                select(PaymentItem).where(
                    PaymentItem.payment_id == partial_correction_payment_id
                )
            )
            assert partial_correction_item is not None
            assert partial_correction_item.leads_count == 0
            assert partial_correction_item.price_uah == 0
            assert partial_correction_item.subtotal_uah == 1_000
            assert len(s.scalars(
                select(PaymentProjectClaim)
                .where(
                    PaymentProjectClaim.worker_id == correction_worker.id,
                    PaymentProjectClaim.offer_id == correction_offer.id,
                )
            ).all()) == 1
            assert app._calculate_worker_balance(s, correction_worker.id) == 1_500
            app._revert_admin_manual_paid_payment_tx(s, partial_correction_payment_id)
            s.flush()
            assert app._calculate_worker_balance(s, correction_worker.id) == 1_500

            # Declining a worker's pending check must restore only that check.
            # In particular, another unpaid adjustment with origin_unlinked=1
            # must not be detached from its project by mistake.
            decline_worker = Worker(
                tg_id=1004,
                username="decline",
                display_name="Decline",
                is_approved=True,
            )
            decline_offer = Offer(
                title="Decline flow",
                channel_id=-10004,
                price_uah=10_000,
                description="",
                is_open=False,
                payment_enabled=True,
                payment_enabled_at=now - timedelta(days=1),
            )
            s.add_all([decline_worker, decline_offer])
            s.flush()
            pending_payment = Payment(
                worker_id=decline_worker.id,
                usdt_trc20="TDeclineWallet",
                amount_uah=1_000,
                status="pending",
            )
            deduction = FinancialAdjustment(
                worker_id=decline_worker.id,
                offer_id=None,
                kind="admin_deduction",
                amount_uah=-2_000,
                taken=0,
            )
            checked_adjustment = FinancialAdjustment(
                worker_id=decline_worker.id,
                offer_id=decline_offer.id,
                kind="accounting_correction",
                origin_unlinked=1,
                amount_uah=1_000,
                taken=1,
            )
            unrelated_adjustment = FinancialAdjustment(
                worker_id=decline_worker.id,
                offer_id=decline_offer.id,
                kind="accounting_correction",
                origin_unlinked=1,
                amount_uah=777,
                taken=0,
            )
            s.add_all([pending_payment, deduction, checked_adjustment, unrelated_adjustment])
            s.flush()
            checked_adjustment.payment_id = pending_payment.id
            s.add_all([
                PaymentItem(
                    payment_id=pending_payment.id,
                    offer_id=decline_offer.id,
                    leads_count=1,
                    price_uah=1_000,
                    subtotal_uah=1_000,
                ),
                PaymentProjectClaim(
                    payment_id=pending_payment.id,
                    worker_id=decline_worker.id,
                    offer_id=decline_offer.id,
                ),
                AdminDeductionApplication(
                    payment_id=pending_payment.id,
                    adjustment_id=deduction.id,
                    amount_uah=1_000,
                ),
            ])
            s.flush()

            app._release_declined_payment_resources_tx(s, pending_payment.id)
            s.flush()
            assert s.scalar(
                select(PaymentProjectClaim.id).where(PaymentProjectClaim.payment_id == pending_payment.id)
            ) is None
            assert checked_adjustment.taken == 0 and checked_adjustment.payment_id is None and checked_adjustment.offer_id is None
            assert unrelated_adjustment.taken == 0 and unrelated_adjustment.payment_id is None
            assert unrelated_adjustment.offer_id == decline_offer.id
            assert s.scalar(
                select(AdminDeductionApplication.id).where(AdminDeductionApplication.payment_id == pending_payment.id)
            ) is None
            assert deduction.taken == 0 and deduction.payment_id is None

            s.rollback()

        # A worker balance must not materialize unrelated historical offers.
        # This protects the main menu from slowing down as the installation
        # accumulates thousands of projects belonging to other traffers.
        with Session.begin() as s:
            scale_worker = Worker(
                tg_id=1999,
                username="scale",
                display_name="Scale",
                is_approved=True,
            )
            related_offer = Offer(
                title="Scale related",
                channel_id=-19999,
                price_uah=12_345,
                description="",
                is_open=False,
                payment_enabled=True,
                payment_enabled_at=now - timedelta(days=1),
            )
            s.add_all([scale_worker, related_offer])
            s.flush()
            s.add(_lead(scale_worker.id, related_offer.id, 999_001))
            unrelated_offers = [
                Offer(
                    title=f"Unrelated {index}",
                    channel_id=-20000 - index,
                    price_uah=100,
                    description="",
                    is_open=False,
                    payment_enabled=True,
                    payment_enabled_at=now - timedelta(days=1),
                )
                for index in range(250)
            ]
            s.add_all(unrelated_offers)
            s.flush()
            scale_worker_id = int(scale_worker.id)
            related_offer_id = int(related_offer.id)
            unrelated_offer_ids = {int(offer.id) for offer in unrelated_offers}

        loaded_offer_ids: set[int] = set()

        def _remember_loaded_offer(target, _context) -> None:
            loaded_offer_ids.add(int(target.id))

        event.listen(Offer, "load", _remember_loaded_offer)
        try:
            with Session() as s:
                assert app._calculate_worker_balance(s, scale_worker_id) == 12_345
        finally:
            event.remove(Offer, "load", _remember_loaded_offer)
        assert related_offer_id in loaded_offer_ids
        assert loaded_offer_ids.isdisjoint(unrelated_offer_ids)

        # A database failure must not be converted into a plausible partial
        # balance. Financial mutations have to stop until an exact calculation
        # is available again.
        class BrokenBalanceSession:
            def scalar(self, _query):
                raise OSError("simulated database read failure")

        try:
            app._calculate_worker_balance(BrokenBalanceSession(), scale_worker_id)
        except RuntimeError as exc:
            assert "точно рассчитать баланс" in str(exc)
        else:
            raise AssertionError("database failure returned a partial worker balance")

        # System-generated deduction offsets are immutable accounting links.
        # Removing a positive row must also fail closed if it would expose an
        # uncovered negative tail instead of silently forgiving that debt.
        with Session.begin() as s:
            protected_worker = Worker(
                tg_id=2001,
                username="protected",
                display_name="Protected",
                is_approved=True,
            )
            protected_offer = Offer(
                title="Protected adjustment",
                channel_id=-30001,
                price_uah=10_000,
                description="",
                is_open=False,
                payment_enabled=True,
                payment_enabled_at=now - timedelta(days=1),
            )
            s.add_all([protected_worker, protected_offer])
            s.flush()
            protected_payment = Payment(
                worker_id=protected_worker.id,
                usdt_trc20="TProtectedWallet",
                amount_uah=5_000,
                status="pending",
            )
            s.add(protected_payment)
            s.flush()
            positive = FinancialAdjustment(
                worker_id=protected_worker.id,
                offer_id=protected_offer.id,
                kind="accounting_correction",
                amount_uah=10_000,
                taken=1,
                payment_id=protected_payment.id,
            )
            offset = FinancialAdjustment(
                worker_id=protected_worker.id,
                offer_id=protected_offer.id,
                kind="admin_deduction_offset",
                amount_uah=-15_000,
                taken=1,
                payment_id=protected_payment.id,
                source_payment_id=protected_payment.id,
            )
            s.add_all([
                PaymentItem(
                    payment_id=protected_payment.id,
                    offer_id=protected_offer.id,
                    leads_count=1,
                    price_uah=10_000,
                    subtotal_uah=10_000,
                ),
                positive,
                offset,
            ])
            s.flush()
            protected_payment_id = int(protected_payment.id)
            positive_id = int(positive.id)
            offset_id = int(offset.id)

        with Session() as s:
            assert app._is_admin_payment_adjustment_removable(s.get(FinancialAdjustment, positive_id))
            assert not app._is_admin_payment_adjustment_removable(s.get(FinancialAdjustment, offset_id))
            protected_breakdown = app._assert_payment_accounting_total(s, protected_payment_id)
            assert protected_breakdown["expected_amount_cents"] == 5_000
            protected_payment = s.get(Payment, protected_payment_id)
            protected_payment.amount_uah = 4_999
            s.flush()
            try:
                app._assert_payment_accounting_total(s, protected_payment_id)
            except ValueError as exc:
                assert "не совпадает" in str(exc)
            else:
                raise AssertionError("a corrupted stored payment total passed the invariant")
            protected_payment.amount_uah = 5_000
            s.flush()
            s.delete(s.get(FinancialAdjustment, positive_id))
            s.flush()
            try:
                app._recalculate_payments_after_offer_delete(s, [protected_payment_id])
            except ValueError as exc:
                assert "отрицательный остаток" in str(exc)
                s.rollback()
            else:
                raise AssertionError("negative payment tail was silently converted to zero")

        with Session() as s:
            assert s.get(FinancialAdjustment, positive_id) is not None
            assert s.get(FinancialAdjustment, offset_id) is not None
            assert s.get(Payment, protected_payment_id).amount_uah == 5_000

        # The automatic project picker must stay bounded on the powers-of-two
        # case that previously created 2**N states and blocked polling.
        scale_projects = [
            {
                "total_cents": 1 << index,
                "bucket": "normal",
                "title": f"Scale {index}",
                "offer_id": index + 1,
            }
            for index in range(25)
        ]
        scale_debt = sum(int(item["total_cents"]) for item in scale_projects)
        selection_started = perf_counter()
        selected_projects = app._choose_deduction_settlement_projects(scale_projects, scale_debt)
        selection_elapsed = perf_counter() - selection_started
        assert sum(int(item["total_cents"]) for item in selected_projects) == scale_debt
        assert selection_elapsed < 2.0, selection_elapsed

        # A newer check replaces a delayed rejection notice only for the same
        # project. A check for another project must never discard the notice.
        with Session.begin() as s:
            delivery_worker = Worker(
                tg_id=2999,
                username="payment_notice_delivery",
                display_name="Payment notice delivery",
                is_approved=True,
            )
            delivery_offer_a = Offer(
                title="Rejected notice A",
                channel_id=-39991,
                price_uah=1_000,
                description="",
                is_open=False,
                payment_enabled=True,
            )
            delivery_offer_b = Offer(
                title="Rejected notice B",
                channel_id=-39992,
                price_uah=1_000,
                description="",
                is_open=False,
                payment_enabled=True,
            )
            s.add_all([delivery_worker, delivery_offer_a, delivery_offer_b])
            s.flush()

            declined_a = Payment(
                worker_id=delivery_worker.id,
                usdt_trc20="TNoticeWallet",
                amount_uah=1_000,
                status="declined",
            )
            newer_b = Payment(
                worker_id=delivery_worker.id,
                usdt_trc20="TNoticeWallet",
                amount_uah=1_000,
                status="pending",
            )
            declined_b = Payment(
                worker_id=delivery_worker.id,
                usdt_trc20="TNoticeWallet",
                amount_uah=1_000,
                status="declined",
            )
            replacement_b = Payment(
                worker_id=delivery_worker.id,
                usdt_trc20="TNoticeWallet",
                amount_uah=1_000,
                status="pending",
            )
            s.add_all([declined_a, newer_b, declined_b, replacement_b])
            s.flush()
            s.add_all([
                PaymentItem(
                    payment_id=declined_a.id,
                    offer_id=delivery_offer_a.id,
                    leads_count=1,
                    price_uah=1_000,
                    subtotal_uah=1_000,
                ),
                PaymentItem(
                    payment_id=newer_b.id,
                    offer_id=delivery_offer_b.id,
                    leads_count=1,
                    price_uah=1_000,
                    subtotal_uah=1_000,
                ),
                PaymentItem(
                    payment_id=declined_b.id,
                    offer_id=delivery_offer_b.id,
                    leads_count=1,
                    price_uah=1_000,
                    subtotal_uah=1_000,
                ),
                PaymentItem(
                    payment_id=replacement_b.id,
                    offer_id=delivery_offer_b.id,
                    leads_count=1,
                    price_uah=1_000,
                    subtotal_uah=1_000,
                ),
            ])
            s.flush()
            declined_a_notice_id = app._queue_worker_payment_declined_tx(
                s, int(declined_a.id)
            )
            declined_b_notice_id = app._queue_worker_payment_declined_tx(
                s, int(declined_b.id)
            )
            assert declined_a_notice_id is not None
            assert declined_b_notice_id is not None

        class FakeWorkerBot:
            def __init__(self):
                self.sent: list[tuple[int, str]] = []

            async def send_message(self, tg_id, text, **_kwargs):
                self.sent.append((int(tg_id), str(text)))

        fake_worker_bot = FakeWorkerBot()
        original_app_session = app.session
        original_app_bot = app.bot
        try:
            app.session = lambda: Session()
            app.bot = fake_worker_bot

            async def _deliver_payment_notices() -> None:
                assert await app._deliver_worker_notification(declined_a_notice_id)
                assert not await app._deliver_worker_notification(declined_b_notice_id)

            asyncio.run(_deliver_payment_notices())
        finally:
            app.session = original_app_session
            app.bot = original_app_bot

        assert len(fake_worker_bot.sent) == 1
        assert "Rejected notice A" in fake_worker_bot.sent[0][1]
        with Session() as s:
            assert s.get(WorkerNotification, declined_a_notice_id).status == "sent"
            assert s.get(WorkerNotification, declined_b_notice_id).status == "superseded"

        engine.dispose()

    print("OK: worker finance checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
