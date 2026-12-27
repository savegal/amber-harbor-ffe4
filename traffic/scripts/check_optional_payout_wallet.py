"""Real cash/no-wallet payout flows on disposable SQLite or PostgreSQL.

Polling and Telegram delivery are never started. Existing USDT snapshots,
permissions, confirmation tokens, negative totals and reservation rules remain
part of the financial acceptance checks.
"""
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import socket
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
WALLET = "T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb"
TON_WALLET = "EQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAM9c"


class State:
    def __init__(self, data=None):
        self.data = dict(data or {})
        self.current_state = None

    async def get_data(self):
        return dict(self.data)

    async def update_data(self, **values):
        self.data.update(values)

    async def set_state(self, value):
        self.current_state = value

    async def clear(self):
        self.data.clear()
        self.current_state = None


class Callback:
    def __init__(self, data, tg_id=999):
        self.data = data
        self.from_user = SimpleNamespace(id=tg_id, username=f"u{tg_id}", full_name=f"Actor {tg_id}")
        self.message = SimpleNamespace(chat=SimpleNamespace(id=tg_id, type="private"), message_id=1,
                                       text="", caption=None, photo=None, reply_markup=None)
        self.bot = object()
        self.answers = []

    async def answer(self, *args, **kwargs):
        self.answers.append((args, kwargs))


def _check(url):
    os.environ.update(DATABASE_URL=url, APP_ENV="development", ADMIN_IDS="999", BOT_TOKEN="123456:TESTTOKEN",
                      NOTIFIER_BOT_TOKEN="", LEAD_NOTIFIER_BOT_TOKEN="")
    import db
    db.ensure_schema()
    import app
    from sqlalchemy import func, select

    now = datetime.now(timezone.utc)
    with db.session() as s:
        workers = {tg: db.Worker(tg_id=tg, display_name=f"Worker {tg}", is_approved=True,
                                 payout_method="") for tg in (999, 701, 702, 703, 704, 705, 706, 707, 708, 709)}
        s.add_all(workers.values())
        s.flush()
        offers = {}
        specs = (("self", 701, 2, 100), ("manual", 702, 3, 100),
                 ("bundle_a", 703, 1, 100), ("bundle_b", 703, 2, 200),
                 ("zero", 705, 1, 100), ("saved", 706, 2, 50), ("legacy", 707, 1, 100),
                 ("saved_external", 708, 1, 100))
        for i, (name, tg, quantity, rate) in enumerate(specs):
            offer = db.Offer(title=name, description="", channel_id=-100000-i,
                             price_uah=rate, is_open=False, payment_enabled=True,
                             start_at=now-timedelta(days=2), stop_at=now)
            s.add(offer)
            s.flush()
            offers[name] = offer
            s.add(db.OfferWorkerFinal(worker_id=workers[tg].id, offer_id=offer.id,
                                     raw_leads=quantity, final_earned_cents=quantity*rate, snapshot_complete=False))
        s.add(db.FinancialAdjustment(worker_id=workers[704].id, amount_uah=150, taken=0,
                                    kind="accounting_correction", note="Agreed payment"))
        s.add(db.FinancialAdjustment(worker_id=workers[705].id, amount_uah=-100, taken=0,
                                    kind="admin_deduction", note="Offset"))
        legacy = db.Payment(worker_id=workers[707].id, amount_uah=100, usdt_trc20="", status="pending")
        s.add(legacy)
        s.flush()
        s.add(db.PaymentItem(payment_id=legacy.id, offer_id=offers["legacy"].id,
                             leads_count=1, price_uah=100, subtotal_uah=100))
        s.add(db.PaymentProjectClaim(payment_id=legacy.id, worker_id=workers[707].id,
                                     offer_id=offers["legacy"].id))
        review_offer = db.Offer(title="Subscriber review", description="", channel_id=-200000, price_uah=100,
                                is_open=False, billing_basis="subscriber", join_mode="direct",
                                finalization_status="review_required", start_at=now-timedelta(days=2), stop_at=now)
        s.add(review_offer)
        s.flush()
        review_payment = db.Payment(worker_id=workers[709].id, status="pending", amount_uah=100,
                                    usdt_trc20="", payout_network="external")
        s.add(review_payment)
        s.flush()
        s.add(db.PaymentItem(payment_id=review_payment.id, offer_id=review_offer.id, leads_count=0,
                             price_uah=100, subtotal_uah=100, billing_basis="subscriber", quantity=1,
                             unit_price_cents=100, subtotal_cents=100, final_version=1))
        s.commit()

    profiles = {706: {"usdt_trc20": WALLET, "usdt_ton": TON_WALLET,
                      "preferred_usdt_network": "trc20"}, 708: {"usdt_trc20": WALLET}}
    panels = []
    async def capture(_bot, _worker, text, markup, **_kwargs):
        for row in markup.inline_keyboard:
            for button in row:
                assert len(str(button.callback_data or "").encode()) <= 64
                assert button.model_dump(exclude_none=True).get("style") in {None, "primary", "success", "danger"}
        panels.append((text, markup))
        return 1

    def button(prefix):
        values = [str(b.callback_data or "") for row in panels[-1][1].inline_keyboard for b in row]
        matches = [value for value in values if value.startswith(prefix)]
        assert len(matches) == 1, (prefix, values)
        return matches[0]

    def paid(tg, expected):
        with db.session() as s:
            payments = s.scalars(select(db.Payment).where(db.Payment.worker_id == workers[tg].id)).all()
            assert len(payments) == 1
            payment = payments[0]
            assert (payment.status, payment.amount_uah, payment.payout_network, payment.usdt_trc20) == (
                "paid", expected, "external", ""), payment.status
            assert app._calculate_worker_balance(s, workers[tg].id) == 0
            assert app._get_payment_accounting_breakdown_cents(s, payment.id)["expected_amount_cents"] == expected
            return payment.id

    with patch.object(app, "edit_panel", capture), \
            patch.object(app, "get_or_create_worker", side_effect=lambda tg, *_args: workers[tg]), \
            patch.object(app, "get_profile", side_effect=lambda tg: profiles.get(tg, {})), \
            patch.object(app, "_deliver_admin_notification_ids", AsyncMock(return_value=1)), \
            patch.object(app, "_deliver_worker_notification", AsyncMock()), \
            patch.object(app, "adm_payment_detail", AsyncMock()):
        # Missing wallet goes straight to an accurate preview, then a real
        # pending payment with no fake address or imaginary USDT network.
        return_callback = app._history_offer_callback(offers["self"].id, history_page=0, detail_page=0)
        state = State({"sel": [offers["self"].id], "payout_return_callback": return_callback})
        asyncio.run(app._start_payout_requisites_flow(workers[701], state,
            selected_offer_ids=[offers["self"].id], allow_adjustment_only=False, message=None))
        assert state.current_state == app.PayForm.preview
        assert state.data["wallets_snapshot"] == [] and state.data["payout_network"] == "external"
        assert "Оплата в личке" in panels[-1][0] and "USDT TRC20: `—`" not in panels[-1][0]
        assert "pyt_cancel" in [b.callback_data for row in panels[-1][1].inline_keyboard for b in row]
        old_data = dict(state.data)
        asyncio.run(app.payout_send(Callback("pyt_send:" + state.data["payout_preview_id"], 701), state))
        with db.session() as s:
            payment = s.scalar(select(db.Payment).where(db.Payment.worker_id == workers[701].id))
            self_payment_id = payment.id
            assert (payment.status, payment.amount_uah, payment.payout_network) == ("pending", 200, "external")
            assert json.loads(payment.wallets_snapshot) == []
            assert app._calculate_worker_balance(s, workers[701].id) == 0
        # Approval remains privileged and requires a fresh second click.
        denied = Callback(f"pay_approve:{self_payment_id}", 701)
        asyncio.run(app.cb_pay_approve_confirmation(denied))
        assert denied.answers[-1][1]["show_alert"]
        asyncio.run(app.cb_pay_approve_confirmation(Callback(f"pay_approve:{self_payment_id}")))
        confirm = button(f"pcf:{self_payment_id}:")
        assert "Оплата другим способом" in panels[-1][0] and "2* руб." in panels[-1][0]
        with db.session() as s:
            assert s.get(db.Payment, self_payment_id).status == "pending"
        asyncio.run(app.cb_pay_ok(Callback(confirm)))
        paid(701, 200)
        asyncio.run(app.cb_pay_ok(Callback(confirm)))
        asyncio.run(app.payout_send(Callback("pyt_send:" + old_data["payout_preview_id"], 701), State(old_data)))
        paid(701, 200)
        with db.session() as s:
            notice = s.scalar(select(db.WorkerNotification).where(db.WorkerNotification.category == f"payment_paid:{self_payment_id}"))
            assert notice is not None and "другим способом" in notice.text and "TRC20" not in notice.text

        # Both administrator per-project entry points expose their real apply
        # button without a wallet; one of them creates the actual paid ledger.
        asyncio.run(app.adm_worker_mark_paid_pick(Callback(f"adm_worker_mark_paid_pick:{workers[702].id}:{offers['manual'].id}:page:0")))
        button("awpa:")
        assert "Оплата в личке" in panels[-1][0]
        asyncio.run(app._render_admin_team_payables_mark_project_confirm(Callback("admin"), workers[702].id, offers["manual"].id))
        manual_callback = button("tmpa:")
        asyncio.run(app.adm_team_payables_mark_pick_apply(Callback(manual_callback)))
        paid(702, 300)
        asyncio.run(app.adm_team_payables_mark_pick_apply(Callback(manual_callback)))
        paid(702, 300)

        asyncio.run(app._render_admin_team_payables_bundle_confirm(Callback("admin"), workers[703].id, "normal"))
        bundle_callback = button("tbpa:")
        asyncio.run(app.adm_team_payables_mark_bundle_apply(Callback(bundle_callback)))
        bundle_id = paid(703, 500)
        with db.session() as s:
            assert s.scalar(select(func.count(db.PaymentItem.id)).where(db.PaymentItem.payment_id == bundle_id)) == 2
        asyncio.run(app._render_admin_team_payables_other_confirm(Callback("admin"), workers[704].id))
        asyncio.run(app.adm_team_payables_mark_other_apply(Callback(button("topa:"))))
        paid(704, 150)

        # A real deduction-covered zero check also needs no address.
        zero_state = State()
        asyncio.run(app._start_payout_requisites_flow(workers[705], zero_state,
            selected_offer_ids=[offers["zero"].id], allow_adjustment_only=False, message=None))
        assert app.price_to_cents(zero_state.data["total"]) == 0
        asyncio.run(app.payout_send(Callback("pyt_send:" + zero_state.data["payout_preview_id"], 705), zero_state))
        with db.session() as s:
            zero = s.scalar(select(db.Payment).where(db.Payment.worker_id == workers[705].id))
            assert zero is not None and zero.amount_uah == 0
        asyncio.run(app.cb_pay_approve_confirmation(Callback(f"pay_approve:{zero.id}")))
        assert "Перевод не требуется" in panels[-1][0]
        asyncio.run(app.cb_pay_ok(Callback(button(f"pcf:{zero.id}:"))))
        paid(705, 0)

        # Saved wallets are still immutable options. Workers can explicitly
        # switch to a private payment and switch back to a saved USDT wallet.
        saved_state = State()
        asyncio.run(app._start_payout_requisites_flow(workers[706], saved_state,
            selected_offer_ids=[offers["saved"].id], allow_adjustment_only=False, message=None))
        assert len(saved_state.data["wallets_snapshot"]) == 2
        asyncio.run(app.payout_without_wallet(Callback("pyt_without_wallet", 706), saved_state))
        assert saved_state.data["wallets_snapshot"] == []
        assert saved_state.data["payout_network"] == "external"
        # Editing the selected projects must preserve the chosen private
        # payment method even when the worker already has saved USDT wallets.
        asyncio.run(app.payout_edit(Callback("pyt_edit", 706), saved_state))
        asyncio.run(app.payout_done(Callback("pyt_done:page:0", 706), saved_state))
        assert saved_state.data["wallets_snapshot"] == [], "Editing reset private payment to USDT"
        assert saved_state.data["payout_network"] == "external"
        asyncio.run(app.payout_choose_wallet(Callback("pyt_choose_wallet", 706), saved_state))
        asyncio.run(app.payout_select_wallet_network(Callback("pyt_wallet:trc20", 706), saved_state))
        assert saved_state.data["wallets_snapshot"] == []
        assert saved_state.data.get("payout_without_wallet") is False
        with patch.object(app, "set_requisites"):
            asyncio.run(app.payout_use_saved(Callback("pyt_use_saved", 706), saved_state))
        asyncio.run(app.payout_send(Callback("pyt_send:" + saved_state.data["payout_preview_id"], 706), saved_state))
        with db.session() as s:
            saved = s.scalar(select(db.Payment).where(db.Payment.worker_id == workers[706].id))
            assert json.loads(saved.wallets_snapshot) == [{"network": "trc20", "address": WALLET}]
        asyncio.run(app.cb_pay_approve_confirmation(Callback(f"pay_approve:{saved.id}")))
        button(f"pay_wallet:{saved.id}:external")
        asyncio.run(app.cb_pay_select_wallet(Callback(f"pay_wallet:{saved.id}:trc20")))
        asyncio.run(app.cb_pay_ok(Callback(button(f"pcf:{saved.id}:"))))
        with db.session() as s:
            saved_paid = s.get(db.Payment, saved.id)
            assert (saved_paid.status, saved_paid.payout_network, saved_paid.usdt_trc20) == ("paid", "trc20", WALLET)

        # An admin can pay a USDT request by another agreed method; its original
        # requested wallets remain in the immutable snapshot for audit.
        external_state = State()
        asyncio.run(app._start_payout_requisites_flow(workers[708], external_state,
            selected_offer_ids=[offers["saved_external"].id], allow_adjustment_only=False, message=None))
        asyncio.run(app.payout_send(Callback("pyt_send:" + external_state.data["payout_preview_id"], 708), external_state))
        with db.session() as s:
            external = s.scalar(select(db.Payment).where(db.Payment.worker_id == workers[708].id))
            requested_wallets = external.wallets_snapshot
            assert json.loads(requested_wallets)
        asyncio.run(app.cb_pay_select_wallet(Callback(f"pay_wallet:{external.id}:external")))
        asyncio.run(app.cb_pay_ok(Callback(button(f"pcf:{external.id}:"))))
        paid(708, 100)
        with db.session() as s:
            external = s.get(db.Payment, external.id)
            assert external.wallets_snapshot == requested_wallets
            assert app._payment_wallet_options(external) == []
            assert "другим способом" in " ".join(app._payment_wallet_lines(external))

        # A no-wallet confirmation still rejects a changed sum, then permits a
        # fresh confirmation of the legacy check without resubmission.
        asyncio.run(app.cb_pay_approve_confirmation(Callback(f"pay_approve:{legacy.id}")))
        stale_confirmation = button(f"pcf:{legacy.id}:")
        with db.session() as s:
            s.get(db.Payment, legacy.id).amount_uah = 101
            s.commit()
        stale = Callback(stale_confirmation)
        asyncio.run(app.cb_pay_ok(stale))
        assert stale.answers[-1][1]["show_alert"]
        with db.session() as s:
            assert s.get(db.Payment, legacy.id).status == "pending"
            s.get(db.Payment, legacy.id).amount_uah = 100
            s.commit()
        asyncio.run(app.cb_pay_approve_confirmation(Callback(f"pay_approve:{legacy.id}")))
        asyncio.run(app.cb_pay_ok(Callback(button(f"pcf:{legacy.id}:"))))
        paid(707, 100)

        review = Callback(f"pay_approve:{review_payment.id}")
        asyncio.run(app.cb_pay_approve_confirmation(review))
        assert review.answers[-1][1]["show_alert"]
        with db.session() as s:
            assert s.get(db.Payment, review_payment.id).status == "pending"

        # Wallet removal grants neither approval rights nor an accounting bypass.
        with db.session() as s:
            negative, error = app._build_admin_worker_manual_paid_multi_snapshot(s, workers[999].id, [], include_other_unlinked=True)
            assert negative is None and error
            try:
                app._apply_admin_manual_paid_payment_from_snapshot(s, {"total_cents": -1}, admin_tg_id=999)
            except ValueError:
                pass
            else:
                raise AssertionError("Negative payment accepted")
        workers[701].is_blocked = True
        blocked = Callback("pyt_without_wallet", 701)
        asyncio.run(app.payout_without_wallet(blocked, State()))
        assert blocked.answers[-1][1]["show_alert"]
    # Deployment restarts must preserve the method stored on already paid checks.
    with db.session() as s, s.begin():
        payment = db.Payment(worker_id=workers[701].id, status="paid", amount_uah=300, payout_network="link", usdt_trc20="")
        old_payment = db.Payment(worker_id=workers[701].id, status="pending", amount_uah=300,
                                 payout_network="legacy", usdt_trc20=WALLET)
        s.add_all([payment, old_payment])
        s.flush()
        link_payment_id, legacy_payment_id = payment.id, old_payment.id
        s.add(db.PaymentLinkDelivery(payment_id=link_payment_id, url_hash="a" * 64, admin_id=999,
                                     status="sent", message_id=17))
    db._SCHEMA_READY = False
    db.ensure_schema()
    with db.session() as s:
        payment = s.get(db.Payment, link_payment_id)
        delivery = s.get(db.PaymentLinkDelivery, link_payment_id)
        assert (payment.payout_network, payment.status) == ("link", "paid")
        assert (delivery.status, delivery.message_id) == ("sent", 17)
        assert s.get(db.Payment, self_payment_id).payout_network == "external"
        assert s.get(db.Payment, legacy_payment_id).payout_network == "trc20"
    print(f"OK: payout methods survive schema restart; no-wallet worker requests/admin approvals/manual project/bundle/other/zero/legacy/USDT/duplicates/permissions; {db.engine.dialect.name}; no Telegram")


def check(url):
    try:
        _check(url)
    finally:
        db = sys.modules.get("db")
        if db is not None:
            db.engine.dispose()
            asyncio.run(db.async_engine.dispose())


def main():
    with TemporaryDirectory(prefix="optional_wallet_") as tmp:
        if "--postgres" not in sys.argv:
            check("sqlite:///"+(Path(tmp)/"test.db").as_posix())
            return
        from benchmark_channel_admins import run_pg
        pg = Path("C:/Program Files/PostgreSQL/16/bin")
        data = Path(tmp)/"pgdata"
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        run_pg(pg/"initdb.exe", "-D", str(data), "-U", "bench", "-A", "trust", "--no-locale", "-E", "UTF8")
        run_pg(pg/"pg_ctl.exe", "-D", str(data), "-l", str(Path(tmp)/"pg.log"), "-o", f"-h 127.0.0.1 -p {port}", "-w", "start")
        try:
            check(f"postgresql+psycopg://bench@127.0.0.1:{port}/postgres")
        finally:
            run_pg(pg/"pg_ctl.exe", "-D", str(data), "-m", "fast", "-w", "stop")


if __name__ == "__main__":
    main()
