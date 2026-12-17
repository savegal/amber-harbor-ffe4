"""Owner customer pricing through real payout screens and payment writes.

Uses disposable SQLite/PostgreSQL only. Telegram calls and polling are blocked.
"""
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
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


class Callback:
    def __init__(self, data, tg_id=999):
        self.data = data
        self.from_user = SimpleNamespace(id=tg_id, username="ginter", full_name="Ginter")
        self.message = SimpleNamespace(chat=SimpleNamespace(id=tg_id, type="private"),
                                       message_id=1, text="", caption=None, photo=None, reply_markup=None)
        self.answers = []

    async def answer(self, *args, **kwargs):
        self.answers.append((args, kwargs))


class State:
    def __init__(self, data):
        self.data = data

    async def get_data(self):
        return dict(self.data)

    async def clear(self):
        self.data.clear()


def _check(url):
    os.environ.update(DATABASE_URL=url, APP_ENV="development", ADMIN_IDS="999",
                      BOT_TOKEN="123456:TESTTOKEN", NOTIFIER_BOT_TOKEN="", LEAD_NOTIFIER_BOT_TOKEN="")
    import db
    db.ensure_schema()
    import app
    from owner_economics import set_customer_rate_tx
    from sqlalchemy import select

    now = datetime.now(timezone.utc)
    with db.session() as s:
        owner = db.Worker(tg_id=999, is_approved=True, display_name="Ginter", fixed_price_uah=222,
                          payout_method=WALLET)
        worker = db.Worker(tg_id=101, is_approved=True, display_name="Worker", payout_method=WALLET)
        teamlead = db.Worker(tg_id=102, is_approved=True, display_name="Teamlead", payout_method=WALLET)
        s.add_all([owner, worker, teamlead])
        s.flush()
        s.add(db.TeamLeadRole(worker_id=teamlead.id, is_active=True,
                             appointed_by_tg_id=999, updated_by_tg_id=999))
        offers = {}
        # The screenshot's legacy result must be 6419 * 1.7, not 6419 * 1.
        specs = {"legacy": (6419, 170), "partial": (4, 130), "pending": (3, 150),
                 "paid": (2, 170), "correct": (2, 190), "delayed": (3, 250),
                 "missing": (2, None), "zero": (2, 0), "open": (2, 250)}
        for i, (name, (quantity, rate)) in enumerate(specs.items()):
            offer = db.Offer(title=name, description="", channel_id=-100000-i, price_uah=100,
                             customer_rate_cents=rate, is_open=name == "open", payment_enabled=True,
                             payment_delayed=name == "delayed", start_at=now-timedelta(days=2),
                             stop_at=None if name == "open" else now, stop_reason="manual")
            s.add(offer)
            s.flush()
            offers[name] = offer
            link_url = f"https://t.me/+{name}"
            s.add(db.WorkerOfferLink(worker_id=owner.id, offer_id=offer.id,
                                    invite_code=name, invite_link=link_url, link_name=name,
                                    is_active=name == "open"))
            if name == "open":
                for j in range(quantity):
                    s.add(db.Lead(worker_id=owner.id, offer_id=offer.id, user_tg_id=90000+j,
                                  source_channel_id=offer.channel_id, worker_price_uah=222,
                                  invited_by_link=link_url, created_at=now))
            else:
                s.add(db.OfferWorkerFinal(worker_id=owner.id, offer_id=offer.id, raw_leads=quantity,
                                         final_earned_cents=quantity*100, snapshot_complete=name != "legacy"))
                if name != "legacy":
                    for j in range(quantity):
                        uid = 10000+i*100+j
                        s.add(db.OfferWorkerFinalLead(worker_id=owner.id, offer_id=offer.id,
                                                     source_lead_id=uid, user_tg_id=uid,
                                                     invited_by_link=link_url, worker_price_uah=100,
                                                     created_at=now-timedelta(days=1)))
        for actor, quantity, rate in ((worker, 711, 100), (teamlead, 2, 80)):
            s.add(db.OfferWorkerFinal(worker_id=actor.id, offer_id=offers["legacy"].id,
                                     raw_leads=quantity, final_earned_cents=quantity*rate,
                                     snapshot_complete=False))
        for name, status, subtotal, claim in (("partial", "paid", 100, False),
                                               ("pending", "pending", 300, True),
                                               ("paid", "paid", 200, True)):
            pay = db.Payment(worker_id=owner.id, status=status, amount_uah=subtotal, usdt_trc20=WALLET)
            s.add(pay)
            s.flush()
            s.add(db.PaymentItem(payment_id=pay.id, offer_id=offers[name].id,
                                 leads_count=1, price_uah=100, subtotal_uah=subtotal))
            if claim:
                s.add(db.PaymentProjectClaim(payment_id=pay.id, worker_id=owner.id, offer_id=offers[name].id))
        subscriber = db.Offer(title="subscriber", description="", channel_id=-200000, price_uah=80,
                              customer_rate_cents=300, is_open=False, billing_basis="subscriber",
                              join_mode="direct", payment_enabled=True, finalization_status="ready",
                              start_at=now-timedelta(days=2), stop_at=now, stop_reason="manual")
        s.add(subscriber)
        s.flush()
        offers["subscriber"] = subscriber
        final = db.SubscriberProjectFinal(offer_id=subscriber.id, status="ready", stop_at=now,
                                          quantity=2, gross_cents=160)
        s.add(final)
        s.flush()
        subscriber_link = db.WorkerOfferLink(worker_id=owner.id, offer_id=subscriber.id,
                                             invite_link="https://t.me/+sub", invite_code="sub",
                                             link_name="Sub", is_active=False, expected_join_mode="direct")
        s.add(subscriber_link)
        s.flush()
        for j in range(2):
            s.add(db.SubscriberProjectFinalLine(final_id=final.id, offer_id=subscriber.id,
                                                channel_id=subscriber.channel_id, worker_id=owner.id,
                                                user_tg_id=70000+j, membership_episode_id=70000+j,
                                                worker_offer_link_id=subscriber_link.id,
                                                rate_cents=80, amount_cents=80, final_version=1,
                                                source_confidence="confirmed", joined_at=now-timedelta(days=1)))
        s.commit()

    owner_total = 6419*170 + (4*130-100) + 2*190 + 3*250 + 2*300
    with db.session() as s:
        single = app._get_worker_effective_pricing_by_offer(s, owner.id)
        pair = app._get_effective_pricing_by_pair(s)
        for name, (quantity, rate) in specs.items():
            row = single[offers[name].id]
            assert row["quantity"] == quantity
            assert row["amount_cents"] == quantity*int(rate or 0), (name, row)
            assert row["single_rate_cents"] == rate
            financial_keys = ("quantity", "amount_cents", "single_rate_cents", "is_final", "blocking_reasons")
            assert {key: row.get(key) for key in financial_keys} == {
                key: pair[(owner.id, offers[name].id)].get(key) for key in financial_keys}, name
        assert pair[(worker.id, offers["legacy"].id)]["amount_cents"] == 71100
        assert pair[(teamlead.id, offers["legacy"].id)]["amount_cents"] == 160
        assert single[subscriber.id]["amount_cents"] == 600
        snapshot = app._compute_admin_team_payables_snapshot(s)
        target = next(row for row in snapshot["workers"] if row["worker_id"] == owner.id)
        assert target["total_cents"] == owner_total, target
        assert snapshot["total_due_cents"] == owner_total+71100+160
        assert app._calculate_worker_balance(s, owner.id) == owner_total
        ids = {offers[name].id for name in ("legacy", "partial", "correct", "subscriber")}
        assert app._calculate_pending_payout_total_cents(s, owner.id, ids)[2] == owner_total-750
        choices, blocked, delayed, pending = app._collect_payout_offer_choices(s, owner.id)
        assert sum(row["total_cents"] for row in choices) == owner_total-750
        assert any(oid == offers["missing"].id for oid, _ in blocked)
        assert delayed == [(offers["delayed"].id, "delayed")]
        assert pending == [(offers["pending"].id, "pending")]
        assert offers["paid"].id not in {row["offer_id"] for row in choices}
        missing, error = app._build_admin_worker_manual_paid_snapshot(s, owner.id, offers["missing"].id)
        assert missing is None and "Цена заказчика" in error
        assert len(snapshot["unpriced_owner_projects"]) == 1
        assert app._calculate_pending_payout_total_cents(s, owner.id, {offers["pending"].id})[2] == 0

    text, total, has_lines = app._render_payout_preview(owner, [offers["partial"].id], WALLET)
    assert app.price_to_cents(total) == 420 and has_lines
    assert "ставка 1.3 руб." in text and "4.2 руб." in text
    text, total, _ = app._render_payout_preview(owner, [offers["legacy"].id], WALLET)
    assert app.price_to_cents(total) == 1091230
    assert "1.7 руб." in text and f"{app.fmt_price(total)} руб." in text
    _, reserved_total, reserved_lines = app._render_payout_preview(owner, [offers["pending"].id], WALLET)
    assert app.price_to_cents(reserved_total) == 0 and not reserved_lines

    panels = []
    async def capture(_bot, _worker, text, *args, **kwargs):
        panels.append(text)
        return 1
    with patch.object(app, "edit_panel", capture):
        asyncio.run(app.adm_team_payables(Callback("adm_team_payables:page:0:refresh")))
        assert app._fmt_money_cents(owner_total) in panels[-1]
        assert "Заявки владельца — по цене заказчика" in panels[-1]
        asyncio.run(app.adm_team_payables_worker(Callback(f"adm_team_payables_worker:{owner.id}:0:refresh")))
        assert app._fmt_money_cents(owner_total) in panels[-1]
        asyncio.run(app.cb_hist_offer(Callback(f"hist_offer:{offers['legacy'].id}")))
        expected_money = app.fmt_price(app.price_from_cents(1091230))
        assert f"Мой заработок по цене заказчика: *{expected_money}* руб." in panels[-1]
        assert f"К выплате: *{expected_money}* руб." in panels[-1]

    # Owner corrections change customer-priced payout previews, even though
    # the original worker event rate and correction service still retain 1 rub.
    with db.session() as s:
        pair_snapshot = app._lead_count_load_pair_snapshot(s, offers["correct"].id, owner.id)
        preview = app._lead_count_build_preview(s, offers["correct"].id, owner.id,
                                               pair_snapshot.links[0].link_key, 1)
        payload = app._lead_count_preview_payload_tx(s, preview, reason_code="review_clarification", comment="test")
        assert (payload["pair_amount_before"], payload["pair_amount_after"]) == (380, 190)
        correction_text = app._lead_count_list_view_tx(s, offers["correct"].id, owner.id)[0]
        assert "По заявкам: *3.8 руб.*" in correction_text
        correction_text = app._lead_count_card_view_tx(s, offers["correct"].id, owner.id,
                                                      pair_snapshot.links[0].link_key)[0]
        assert "Текущая ставка: *1.9 руб.*" in correction_text
        assert "Начислено: *3.8 руб.*" in correction_text
        projected = app._calculate_pending_payout_breakdown_cents(
            s, owner.id, {offers["correct"].id},
            pricing_overrides={offers["correct"].id: {"leads": 1, "amount_cents": 100}})
        assert projected["total_cents"] == 190
        app._lead_count_apply_correction_tx(s, offer_id=offers["correct"].id, worker_id=owner.id,
                                           key_or_prefix=pair_snapshot.links[0].link_key, accepted_count=1,
                                           operation_key="owner-payout-correction", admin_tg_id=999,
                                           reason_code="review_clarification", comment="test")
        s.commit()
    with db.session() as s:
        assert app._get_worker_effective_pricing_by_offer(s, owner.id, [offers["correct"].id])[
            offers["correct"].id]["amount_cents"] == 190
        snapshot, error = app._build_admin_worker_manual_paid_multi_snapshot(s, owner.id, [offers["correct"].id])
        assert error is None and snapshot["total_cents"] == 190
        pay_id, _, _ = app._apply_admin_manual_paid_payment_from_snapshot(s, snapshot, admin_tg_id=999)
        s.commit()
        item = s.scalar(select(db.PaymentItem).where(db.PaymentItem.payment_id == pay_id))
        assert (item.price_uah, item.subtotal_uah, item.leads_count) == (190, 190, 1)
        assert s.get(db.Payment, pay_id).amount_uah == 190
        assert app._build_admin_worker_manual_paid_snapshot(s, owner.id, offers["correct"].id)[0] is None

    # Customer rate updates invalidate already cached payables across processes.
    with db.session() as s:
        cached = app._get_cached_admin_payables_snapshot(s, force_refresh=True)
        offer = s.get(db.Offer, offers["legacy"].id)
        before_signature = app._build_payout_preview_signature(s, owner.id, [offer.id])
        set_customer_rate_tx(s, offer, actor_tg_id=999, rate_cents=180, expected_old_rate_cents=170)
        s.commit()
    with db.session() as s:
        updated = app._get_cached_admin_payables_snapshot(s)
        assert updated["total_due_cents"]-cached["total_due_cents"] == 6419*10
        assert app._build_payout_preview_signature(s, owner.id, [offers["legacy"].id]) != before_signature
        assert s.get(db.OfferWorkerFinal, pair_snapshot.final.id).final_earned_cents == 200
        # Already paid base-priced claims remain closed after customer repricing.
        assert app._calculate_pending_payout_total_cents(s, owner.id, {offers["paid"].id})[2] == 0
        assert app._calculate_pending_payout_total_cents(s, owner.id, {offers["pending"].id})[2] == 0

    # The real self-service handler rejects a stale base-priced preview, then
    # writes a customer-priced pending item and reserves the remaining project.
    with db.session() as s:
        before_ids = set(s.scalars(select(db.Payment.id)).all())
        signature = app._build_payout_preview_signature(s, owner.id, [offers["partial"].id])
    text, total, _ = app._render_payout_preview(owner, [offers["partial"].id], WALLET)
    state = State({"total": "3", "sel": [offers["partial"].id], "preview_text": text,
                   "preview_signature": signature, "payout_preview_id": "pricing-check", "wallets_snapshot": [{"network": "trc20", "address": WALLET}]})
    with patch.object(app, "edit_panel", capture), patch.object(app, "_deliver_admin_notification_ids", AsyncMock(return_value=1)):
        callback = Callback("pyt_send:pricing-check")
        asyncio.run(app.payout_send(callback, state))
        assert callback.answers[-1][1].get("show_alert")
        with db.session() as s:
            assert set(s.scalars(select(db.Payment.id)).all()) == before_ids
        state.data["total"] = str(total)
        asyncio.run(app.payout_send(Callback("pyt_send:pricing-check"), state))
    with db.session() as s:
        new_ids = set(s.scalars(select(db.Payment.id)).all()) - before_ids
        assert len(new_ids) == 1
        pay = s.get(db.Payment, new_ids.pop())
        item = s.scalar(select(db.PaymentItem).where(db.PaymentItem.payment_id == pay.id))
        assert (pay.status, pay.amount_uah, item.price_uah, item.subtotal_uah) == ("pending", 420, 130, 420)
        assert app._get_active_project_claim_status_by_offer(s, owner.id, [offers["partial"].id])[
            offers["partial"].id] == "pending"
        assert app._calculate_pending_payout_total_cents(s, owner.id, {offers["partial"].id})[2] == 0

    # Durable stop notices use the owner's subscriber customer price too.
    with patch.object(app, "_deliver_worker_notification", AsyncMock()):
        asyncio.run(app._queue_auto_stop_worker_notifications(subscriber.id))
    with db.session() as s:
        notice = s.scalar(select(db.WorkerNotification).where(db.WorkerNotification.worker_id == owner.id,
                          db.WorkerNotification.category == f"offer_stopped:{subscriber.id}"))
        assert notice is not None and "К выплате: *6* руб." in notice.text
        assert "по цене заказчика" in notice.text
        preview = app._preview_subscriber_count_correction(s, offer_id=subscriber.id, worker_id=owner.id,
                                                          worker_offer_link_id=subscriber_link.id, accepted_count=1)
        payload = app._subscriber_correction_snapshot_payload(s, preview, reason_code="review_clarification", comment="test")
        assert (payload["previous_amount_cents"], payload["accepted_amount_cents"]) == (600, 300)
        rows = app._subscriber_correction_link_rows_tx(s, subscriber.id, owner.id)[3]
        assert rows[0]["accepted_amount_cents"] == 600
    print(f"OK: owner payout lists/balance/history/previews/actual paid item/corrections/cache/pending claims; {db.engine.dialect.name}; no Telegram")


def check(url):
    try:
        _check(url)
    finally:
        db = sys.modules.get("db")
        if db is not None:
            db.engine.dispose()
            asyncio.run(db.async_engine.dispose())


def main():
    with TemporaryDirectory(prefix="owner_payout_") as tmp:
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
