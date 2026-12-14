"""Exercise correction previews, access, link identity and period boundaries."""
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


class State:
    def __init__(self):
        self.data = {}

    async def update_data(self, **values):
        self.data.update(values)

    async def set_state(self, value):
        self.value = value

    async def get_data(self):
        return dict(self.data)

    async def clear(self):
        self.data.clear()


class Target:
    def __init__(self):
        self.from_user = SimpleNamespace(id=999, username="owner", full_name="Owner")
        self.message = self
        self.text = ""
        self.markup = None

    async def edit_text(self, text, **kwargs):
        self.text = text
        self.markup = kwargs.get("reply_markup")

    async def answer(self, text=None, **kwargs):
        if text is not None:
            await self.edit_text(text, **kwargs)


def main():
    with TemporaryDirectory(prefix="lead-correction-regressions-", ignore_cleanup_errors=True) as tmp:
        os.environ.update(
            DATABASE_URL=(os.environ.get("LEAD_CORRECTION_TEST_DATABASE_URL") or
                          "sqlite:///" + (Path(tmp) / "test.sqlite3").as_posix()),
            BOT_TOKEN="123456:TEST_TOKEN_AUDIT", NOTIFIER_BOT_TOKEN="",
            LEAD_NOTIFIER_BOT_TOKEN="", APP_ENV="development",
        )
        import db
        db.ensure_schema()
        import app
        import stats_service as stats
        from lead_count_corrections import apply_correction_tx, build_preview, load_pair_snapshot
        from scripts.check_lead_count_corrections import _add_closed_pair

        app.CFG.ADMIN_IDS = [999]
        now = datetime(2026, 9, 10, 12, tzinfo=timezone.utc)
        with db.session() as s:
            worker = db.Worker(tg_id=899001, display_name="Preview", is_approved=True)
            s.add(worker)
            s.flush()
            offer, links = _add_closed_pair(
                s, worker=worker, title="Financial preview", channel_id=-100899001,
                groups=[("https://t.me/+FinancialPreview", "FinancialPreview", 3, 100, now)],
            )
            s.add(db.FinancialAdjustment(
                worker_id=worker.id, offer_id=offer.id, amount_uah=50,
                kind="accounting_correction", taken=0,
            ))
            deduction = db.FinancialAdjustment(
                worker_id=worker.id, amount_uah=-260, kind="admin_deduction", taken=0,
            )
            s.add(deduction)
            s.commit()
            wid, oid, deduction_id = worker.id, offer.id, deduction.id
            key = load_pair_snapshot(s, oid, wid).links[0].link_key

        # A closed-offer link report must render after a persisted correction,
        # using the accepted count while retaining the original frozen count.
        with db.session() as s:
            before_report = app._get_offer_link_overlap_rows(s, oid)
            assert before_report["current_total"] == 3
            apply_correction_tx(s, offer_id=oid, worker_id=wid, key_or_prefix=key,
                accepted_count=2, operation_key="overlap-render-regression",
                admin_tg_id=999, reason_code="bad_audience")
            s.commit()
            after_report = app._get_offer_link_overlap_rows(s, oid)
            assert after_report["current_total"] == 2
            assert after_report["baseline_total"] == 3
            assert after_report["has_manual_review"] is True
            assert after_report["breakdown_is_exact"] is True
            assert app._build_admin_offer_link_overlap_view(oid) is not None
            apply_correction_tx(s, offer_id=oid, worker_id=wid, key_or_prefix=key,
                accepted_count=3, operation_key="overlap-render-reset",
                admin_tg_id=999, reason_code="review_clarification")
            s.commit()

        # The proposed payout must equal the real calculator after applying,
        # including debt saturation and a project disabled for submission.
        for debt in (180, 260, 400):
            with db.session() as s:
                s.get(db.FinancialAdjustment, deduction_id).amount_uah = -debt
                s.commit()
                preview = build_preview(s, oid, wid, key, 2)
                payload = app._lead_count_preview_payload_tx(
                    s, preview, reason_code="bad_audience", comment="",
                )
                apply_correction_tx(
                    s, offer_id=oid, worker_id=wid, key_or_prefix=key,
                    accepted_count=2, operation_key=f"preview-{debt}",
                    admin_tg_id=999, reason_code="bad_audience",
                )
                actual = app._calculate_pending_payout_breakdown_cents(s, wid, {oid})
                assert payload["payout_after_cents"] == actual["total_cents"], (
                    debt, payload["payout_after_cents"], actual["total_cents"]
                )
                s.rollback()

        with db.session() as s:
            s.get(db.Offer, oid).payment_enabled = False
            s.commit()
            preview = build_preview(s, oid, wid, key, 2)
            payload = app._lead_count_preview_payload_tx(s, preview, reason_code="bad_audience", comment="")
            apply_correction_tx(
                s, offer_id=oid, worker_id=wid, key_or_prefix=key, accepted_count=2,
                operation_key="disabled-preview", admin_tg_id=999, reason_code="bad_audience",
            )
            actual = app._calculate_pending_payout_breakdown_cents(s, wid, {oid})
            assert payload["payout_after_cents"] == actual["total_cents"]
            s.rollback()

            text, _markup, _pair, _link = app._lead_count_card_view_tx(s, oid, wid, key)
            assert "https://t.me/+FinancialPreview" in text, "show the actual URL, not only its hash"

        # An empty day between two source days is exact in both calculation paths.
        # A source day allocated zero remains approximate.
        with db.session() as s:
            offer, _ = _add_closed_pair(
                s, worker=s.get(db.Worker, wid), title="Gap and zero groups", channel_id=-100899002,
                groups=[
                    ("https://t.me/+Gap", "Gap", 2, 100, now),
                    ("https://t.me/joinchat/Gap", "Gap", 1, 100, now + timedelta(days=2)),
                ],
            )
            # Two groups of one logical link use only one issued URL row.
            duplicates = s.scalars(db.select(db.WorkerOfferLink).where(
                db.WorkerOfferLink.offer_id == offer.id
            ).order_by(db.WorkerOfferLink.id)).all()
            for row in duplicates[1:]:
                s.delete(row)
            s.flush()
            gap_oid = offer.id
            gap_key = load_pair_snapshot(s, gap_oid, wid).links[0].link_key
            apply_correction_tx(
                s, offer_id=gap_oid, worker_id=wid, key_or_prefix=gap_key, accepted_count=1,
                operation_key="gap-count", admin_tg_id=999, reason_code="bad_audience",
            )
            s.commit()
            worker_ledger = stats.build_worker_analytics_ledger(s, wid)
            global_ledger = stats.build_admin_global_ledger(s)
            for label, start, end, expected_exact in (
                ("gap", now + timedelta(hours=1), now + timedelta(days=1), True),
                ("zero_group", now + timedelta(days=2), now + timedelta(days=3), False),
            ):
                sql = stats._worker_period_snapshots_sql(s, wid, {label: (start, end)})[label]
                py = stats.worker_snapshot_from_ledger(worker_ledger, start_utc=start, end_utc=end)
                assert sql["lead_count"] == py["lead_count"] == 0
                assert sql["period_exact"] == py["period_exact"] == expected_exact, (label, sql, py)
                gs = stats.build_admin_global_snapshot(s, start_utc=start, end_utc=end)
                gp = stats.admin_global_snapshot_from_ledger(global_ledger, start_utc=start, end_utc=end)
                assert gs["calculated_leads_exact"] == gp["calculated_leads_exact"] == expected_exact, (label, gs, gp)

        # The route to a final offer rate must depend on offers.rates, not the
        # unrelated global personal-rate permission workers.rates.
        with db.session() as s:
            offer, _ = _add_closed_pair(
                s, worker=s.get(db.Worker, wid), title="Mixed rates", channel_id=-100899003,
                groups=[
                    ("https://t.me/+MixedAccess", "MixedAccess", 1, 100, now),
                    ("https://t.me/joinchat/MixedAccess", "MixedAccess", 1, 200, now),
                ],
            )
            s.commit()
            mixed_oid = offer.id
            mixed_key = load_pair_snapshot(s, mixed_oid, wid).links[0].link_key
        original_permission = app._permission_granted_tx
        try:
            for can_edit in (True, False):
                granted = {"offers.leads_adjust", "offers.rates" if can_edit else "workers.rates"}
                app._permission_granted_tx = lambda _s, _actor, permission: permission in granted
                target = Target()
                asyncio.run(app._lead_count_show_preview(
                    target, State(), offer_id=mixed_oid, worker_id=wid, key_prefix=mixed_key,
                    new_count=1, reason_code="bad_audience", comment="", edit=True,
                ))
                buttons = [b for row in target.markup.inline_keyboard for b in row]
                assert any(str(b.callback_data).startswith("adm_offer_rates:") for b in buttons) == can_edit
        finally:
            app._permission_granted_tx = original_permission

        with db.session() as s:
            payment = db.Payment(worker_id=wid, amount_uah=0, usdt_trc20="", status="paid")
            s.add(payment)
            s.flush()
            s.add(db.PaymentItem(
                payment_id=payment.id, offer_id=oid, leads_count=3,
                price_uah=100, subtotal_uah=300,
            ))
            s.commit()
            pid = payment.id
        target = Target()
        asyncio.run(app._lead_count_show_preview(
            target, State(), offer_id=oid, worker_id=wid, key_prefix=key,
            new_count=2, reason_code="bad_audience", comment="", edit=True,
        ))
        buttons = [b for row in target.markup.inline_keyboard for b in row]
        assert any(b.callback_data == f"adm_payment_detail:{pid}" for b in buttons)
        assert not any(str(b.callback_data).startswith("lcap:") for b in buttons)
        with db.session() as s:
            assert load_pair_snapshot(s, oid, wid).accepted_count == 3

        # Persisted confirmation callbacks reach the fully validating handler
        # even after restarting the bot with an empty in-memory FSM.
        handler = next(h for h in app.dp.callback_query.handlers
                       if h.callback is app.lead_count_correction_apply)
        target.data = f"lcap:{oid}:{wid}:persisted-token"
        matched, _ = asyncio.run(handler.check(target, raw_state=None))
        assert matched, "a durable confirmation must not require an in-memory FSM"

        # Full, maximum-length comments remain accessible without exceeding
        # Telegram's message limit when the audit history has several entries.
        with db.session() as s:
            template = s.scalar(db.select(db.OfferWorkerLinkLeadCorrection).where(
                db.OfferWorkerLinkLeadCorrection.offer_id == gap_oid
            ))
            for index in range(7):
                values = {column.name: getattr(template, column.name)
                          for column in db.OfferWorkerLinkLeadCorrection.__table__.columns
                          if column.name != "id"}
                values.update(operation_key=f"long-comment-{index}", comment="≡" * 500)
                s.add(db.OfferWorkerLinkLeadCorrection(**values))
            s.commit()
        target.data = f"lch:{gap_oid}:{wid}:all:0"
        original_edit = app.edit_panel
        try:
            async def capture(_bot, _worker, text, markup, **kwargs):
                await target.edit_text(text, reply_markup=markup)
            app.edit_panel = capture
            asyncio.run(app.lead_count_correction_history(target, State()))
            assert "≡" * 500 in target.text
            assert len(target.text.encode("utf-16-le")) // 2 <= 4096
            assert any(":all:1" in str(button.callback_data)
                       for row in target.markup.inline_keyboard for button in row)
        finally:
            app.edit_panel = original_edit
        db.engine.dispose()
        print("OK: payout previews, period parity, real link identity and final-rate permissions")


if __name__ == "__main__":
    main()
