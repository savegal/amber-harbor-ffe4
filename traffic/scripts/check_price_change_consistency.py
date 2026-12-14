"""Offer/customer/personal rate changes across ledgers and screens; fake I/O."""

# ruff: noqa: E402 -- choose disposable SQL before importing application config.
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
if os.environ.get("PRICE_CHANGE_TEST_DATABASE_URL"):
    os.environ["AUTORESPONDER_TEST_DATABASE_URL"] = os.environ[
        "PRICE_CHANGE_TEST_DATABASE_URL"
    ]
from scripts import check_profile_autoresponder as fixture
from aiogram.client.session.aiohttp import AiohttpSession
from sqlalchemy import select

from owner_economics import (
    build_owner_global_snapshot,
    economics_for_offer,
    set_customer_rate_tx,
)
from stats_service import build_worker_period_snapshots, build_worker_total_snapshot

app, db = fixture.app, fixture.db
ACTOR = SimpleNamespace(id=999, username="owner", full_name="Owner")
NOW = datetime.now(timezone.utc).replace(microsecond=0)


class State:
    def __init__(self, values=None):
        self.data = dict(values or {})
        self.current = None

    async def get_data(self):
        return dict(self.data)

    async def update_data(self, **values):
        self.data.update(values)

    async def set_state(self, state):
        self.current = getattr(state, "state", state)

    async def get_state(self):
        return self.current

    async def clear(self):
        self.data.clear()
        self.current = None


async def checks():
    with db.session() as s, s.begin():
        owner = db.Worker(tg_id=999, display_name="Owner", is_approved=True)
        worker = db.Worker(tg_id=1001, display_name="Worker", is_approved=True)
        s.add_all([owner, worker])
        opened = db.Offer(
            title="Open",
            description="",
            channel_id=-10082001,
            price_uah=100,
            customer_rate_cents=150,
            is_open=True,
            start_at=NOW - timedelta(days=60),
        )
        closed = db.Offer(
            title="Closed",
            description="",
            channel_id=-10082002,
            price_uah=100,
            customer_rate_cents=200,
            is_open=False,
            start_at=NOW - timedelta(days=60),
            stop_at=NOW - timedelta(days=30),
            payment_enabled=True,
        )
        s.add_all([opened, closed])
        s.flush()
        wid, own_id, opened_id, closed_id = worker.id, owner.id, opened.id, closed.id
        records = []
        for offer in (opened, closed):
            for ordinal, actor_id in enumerate((own_id, wid, wid)):
                stamp = (
                    NOW - timedelta(hours=2)
                    if offer.is_open
                    else NOW - timedelta(days=35)
                )
                url = f"https://t.me/+Price{offer.id}_{actor_id}_{ordinal}"
                s.add(
                    db.WorkerOfferLink(
                        offer_id=offer.id,
                        worker_id=actor_id,
                        invite_link=url,
                        invite_code=url.split("+")[-1],
                        link_name="Test",
                    )
                )
                s.add(
                    db.Lead(
                        offer_id=offer.id,
                        worker_id=actor_id,
                        source_channel_id=offer.channel_id,
                        user_tg_id=83000 + offer.id * 10 + ordinal,
                        invited_by_link=url,
                        worker_price_uah=100,
                        created_at=stamp,
                    )
                )
                records.append([offer.id, actor_id, stamp, 100])
        s.flush()
        app._freeze_offer_worker_finals(s, closed_id)
    rates = {opened_id: 150, closed_id: 200}

    def revision():
        with db.session() as s:
            return app._lead_count_get_calculation_revision(s)

    def compare(start=None, end=None):
        rows = [
            r
            for r in records
            if (start is None or r[2] >= start) and (end is None or r[2] < end)
        ]
        revenue = sum(rates[r[0]] for r in rows)
        cost = sum(r[3] for r in rows if r[1] != own_id)
        own_amount = sum(rates[r[0]] for r in rows if r[1] == own_id)
        windows = {"period": (start, end)}
        with db.session() as s:
            global_stats = build_owner_global_snapshot(
                s, owner_tg_ids=[999], start_utc=start, end_utc=end
            )
            totals = global_stats["owner_totals"]
            assert (
                totals["quantity"],
                totals["revenue_cents"],
                totals["worker_cost_cents"],
                totals["profit_cents"],
            ) == (len(rows), revenue, cost, revenue - cost)
            own = build_worker_period_snapshots(
                s, own_id, windows, customer_rates=True
            )["period"]
            ordinary = build_worker_period_snapshots(s, wid, windows)["period"]
            assert own["total_earned_cents"] == own_amount
            assert ordinary["lead_earned_cents"] == cost
            for oid in rates:
                economics = economics_for_offer(
                    s, s.get(db.Offer, oid), excluded_worker_tg_ids=[999]
                )
                offer_rows = [r for r in records if r[0] == oid]
                assert economics.revenue_cents == len(offer_rows) * rates[oid]
                assert economics.worker_cost_cents == sum(
                    r[3] for r in offer_rows if r[1] != own_id
                )

    failures = []

    screen_count = 0

    def check_economic_screens():
        nonlocal screen_count

        def verify(snapshot, start=None, end=None):
            selected = [
                r
                for r in records
                if (start is None or r[2] >= start) and (end is None or r[2] < end)
            ]
            revenue = sum(rates[r[0]] for r in selected)
            cost = sum(r[3] for r in selected if r[1] != own_id)
            totals = snapshot["owner_totals"]
            assert (
                totals["quantity"],
                totals["revenue_cents"],
                totals["worker_cost_cents"],
                totals["profit_cents"],
            ) == (len(selected), revenue, cost, revenue - cost)

        for page in ("overview", "economics", "projects"):
            for scope, offset in (("all", 0), ("month", -1)):
                view = app._build_global_statistics_view_sync(
                    page=page,
                    scope=scope,
                    offset=offset,
                    list_page=0,
                    force_quality_refresh=False,
                    owner_view=True,
                )
                screen_count += 1
                start, end, _ = app._global_stats_period_bounds(
                    NOW, app.get_ukraine_tz(), scope, offset
                )
                end = app._global_stats_query_end(NOW, scope, offset, end)
                verify(view["snapshot"], start, end)
                assert len(view["fallback_html"]) <= 4096
                if page == "economics":
                    totals = view["snapshot"]["owner_totals"]
                    for label, key in (
                        ("Выручка", "revenue_cents"),
                        ("Начислено трафферам", "worker_cost_cents"),
                        ("Прибыль", "profit_cents"),
                    ):
                        assert (
                            f"{label}: {app._global_stats_money(totals[key])}"
                            in view["fallback_html"]
                        )
        for page in ("weeks", "months"):
            view = app._build_global_statistics_view_sync(
                page=page,
                scope="all",
                offset=0,
                list_page=0,
                force_quality_refresh=False,
                owner_view=True,
            )
            screen_count += 1
            for offset, snapshot in view["period_snapshots"].items():
                if page == "weeks":
                    start, end = app._stats_calendar_week_window_utc(
                        NOW, app.get_ukraine_tz(), offset_weeks=offset
                    )
                    scope = "week"
                else:
                    start, end = app._calendar_month_window_utc(
                        NOW, app.get_ukraine_tz(), offset_months=offset
                    )
                    scope = "month"
                end = app._global_stats_query_end(NOW, scope, offset, end)
                verify(snapshot, start, end)
        with db.session() as s:
            for oid in rates:
                row = economics_for_offer(
                    s, s.get(db.Offer, oid), excluded_worker_tg_ids=[999]
                )
                section = app._owner_offer_economics_section(row)
                assert (
                    f"Прибыль: *{app._global_stats_money(row.profit_cents)}*" in section
                )

    async def case(name, function):
        try:
            await function()
            print("PASS", name, flush=True)
        except AssertionError as exc:
            failures.append(name)
            print("FAIL", name, str(exc), flush=True)

    async def customer_matrix():
        for oid in (opened_id, closed_id):
            for rate in (300, 50, 0, 175):
                before = revision()
                with db.session() as s, s.begin():
                    set_customer_rate_tx(
                        s,
                        s.get(db.Offer, oid),
                        actor_tg_id=999,
                        rate_cents=rate,
                        expected_old_rate_cents=rates[oid],
                    )
                rates[oid] = rate
                assert revision() == before + 1
                compare()
                compare(NOW - timedelta(days=7), NOW)
                compare(NOW - timedelta(days=40), NOW - timedelta(days=20))
                check_economic_screens()
                with db.session() as s, s.begin():
                    assert not set_customer_rate_tx(
                        s,
                        s.get(db.Offer, oid),
                        actor_tg_id=999,
                        rate_cents=rate,
                        expected_old_rate_cents=rate,
                    )
                assert revision() == before + 1
        with db.session() as s:
            total = build_worker_total_snapshot(s, own_id, customer_rates=True)
            assert total["total_earned_cents"] == sum(
                rates[r[0]] for r in records if r[1] == own_id
            )
        for page in ("overview", "days", "weeks", "months", "offers"):
            view = app._build_worker_my_stats_view_sync(
                own_id, page=page, list_page=0, old_total_leads=None, owner_view=True
            )
            assert view and "по цене заказчика" in view["fallback_html"]

    async def prepare(rate, offer_id=closed_id):
        state = State(dict(offer_rate_offer_id=offer_id, offer_rate_selected=[wid]))
        message = SimpleNamespace(
            from_user=ACTOR, text=str(rate / 100), answer=AsyncMock()
        )
        await app.adm_offer_rate_save(message, state)
        assert state.current == app.AdminOfferRateOverrideFlow.confirm.state
        return state

    async def customer_confirmation_safety():
        # A newly priced offer must never inherit its worker price as owner income.
        with db.session() as s, s.begin():
            s.get(db.Offer, opened_id).customer_rate_cents = None
            app._lead_count_bump_calculation_revision_tx(s)
        with db.session() as s:
            missing = economics_for_offer(
                s, s.get(db.Offer, opened_id), excluded_worker_tg_ids=[999]
            )
            assert missing.revenue_cents is None and missing.profit_cents is None
            assert missing.worker_cost_cents == 200
            assert build_worker_total_snapshot(s, own_id, customer_rates=True)[
                "owner_unpriced"
            ]

        async def preview(old_rate, new_rate):
            state = State(
                {"customer_offer_id": opened_id, "customer_old_rate_cents": old_rate}
            )
            state.current = app.EditOfferCustomerPrice.rate.state
            await app.adm_customer_price_input(
                SimpleNamespace(
                    from_user=ACTOR,
                    chat=SimpleNamespace(type="private"),
                    text=str(new_rate / 100),
                    answer=AsyncMock(),
                ),
                state,
            )
            assert state.current == app.EditOfferCustomerPrice.confirm.state
            return state

        async def confirm(state):
            callback = SimpleNamespace(
                from_user=ACTOR,
                data=f"adm_customer_confirm:{opened_id}",
                message=SimpleNamespace(
                    chat=SimpleNamespace(type="private"), edit_text=AsyncMock()
                ),
                answer=AsyncMock(),
            )
            with patch.object(app, "edit_panel", AsyncMock()):
                await app.adm_customer_price_confirm(callback, state)
            return callback

        before = revision()
        await confirm(await preview(None, 200))
        rates[opened_id] = 200
        assert revision() == before + 1
        compare()
        stale = await preview(200, 250)
        await confirm(await preview(200, 300))
        rates[opened_id] = 300
        before = revision()
        refused = await confirm(stale)
        assert refused.answer.call_args.kwargs.get("show_alert")
        assert revision() == before
        with db.session() as s:
            assert s.get(db.Offer, opened_id).customer_rate_cents == 300
        compare()
        check_economic_screens()
        # A rolled-back price and its cache revision disappear together.
        with db.session() as s:
            set_customer_rate_tx(
                s,
                s.get(db.Offer, opened_id),
                actor_tg_id=999,
                rate_cents=444,
                expected_old_rate_cents=300,
            )
            s.rollback()
        assert revision() == before
        compare()

    async def apply(state):
        offer_id = state.data["offer_rate_offer_id"]
        callback = SimpleNamespace(
            from_user=ACTOR,
            data=f"adm_offer_rate_apply:{offer_id}",
            message=SimpleNamespace(),
            answer=AsyncMock(),
        )
        with (
            patch.object(app, "edit_panel", AsyncMock()),
            patch.object(app, "_deliver_worker_notification_ids", AsyncMock()),
        ):
            await app.adm_offer_rate_apply(callback, state)
        return callback

    async def closed_revision():
        with db.session() as s:
            app._sync_lead_count_cache_revision(s)
        # Recreate a different process's already rendered link snapshot. It
        # can observe a price change only through the shared database epoch.
        app._offer_links_snapshot_cache[(wid, closed_id)] = {"stale_money": True}
        before = revision()
        await apply(await prepare(250))
        for r in records:
            if r[0] == closed_id and r[1] == wid:
                r[3] = 250
        with db.session() as s:
            app._sync_lead_count_cache_revision(s)
        assert revision() == before + 1, (
            "Closed price changed without publishing the money revision"
        )
        assert (wid, closed_id) not in app._offer_links_snapshot_cache, (
            "Worker kept old link earnings"
        )
        compare()
        check_economic_screens()
        before = revision()
        await apply(await prepare(250))
        assert revision() == before, (
            "Unchanged rate must not publish another money revision"
        )
        with db.session() as s:
            view_worker = s.get(db.Worker, wid)
        rendered = app._render_offer_links(None, view_worker, closed_id)["text"]
        assert f"Заработок: *{app._fmt_money_cents(500)} руб.*" in rendered
        assert rendered.count(f"Заработок: *{app._fmt_money_cents(250)} руб.*") == 2

    async def stale_confirmation():
        stale = await prepare(300)
        await apply(await prepare(200))
        callback = await apply(stale)
        with db.session() as s:
            actual = s.scalar(
                select(db.OfferWorkerRateOverride.rate_uah).where(
                    db.OfferWorkerRateOverride.offer_id == closed_id,
                    db.OfferWorkerRateOverride.worker_id == wid,
                )
            )
        for r in records:
            if r[0] == closed_id and r[1] == wid:
                r[3] = actual
        assert actual == 200, (
            "An old confirmation silently overwrote a newer offer price"
        )
        assert callback.answer.call_args.kwargs.get("show_alert")

    async def approval_reset():
        for mode in ("command", "button"):
            with db.session() as s, s.begin():
                worker = s.get(db.Worker, wid)
                app._save_worker_rate_tx(s, worker, "join_request", 180, ACTOR)
                worker.is_approved = False
                worker.is_blocked = False
                worker.approved_at = None
                worker.rejected_at = None
            with (
                patch.object(app, "_deliver_worker_notification", AsyncMock()),
                patch.object(app, "_reset_main_menu_panel", AsyncMock()),
            ):
                if mode == "command":
                    await app.cmd_approve(
                        SimpleNamespace(
                            from_user=ACTOR, text="/approve 1001", answer=AsyncMock()
                        )
                    )
                else:
                    # Build the current approval callback with its real state guard.
                    with db.session() as s:
                        worker = s.get(db.Worker, wid)
                        data = f"approve:{worker.tg_id}:e:{app._worker_approval_state(worker)}"
                    await app.cb_approve(
                        SimpleNamespace(
                            from_user=ACTOR,
                            data=data,
                            message=SimpleNamespace(text=None),
                            answer=AsyncMock(),
                        )
                    )
            with db.session() as s:
                worker = s.get(db.Worker, wid)
                assert worker.is_approved and worker.fixed_price_uah is None
                amounts = app._get_worker_effective_pricing_by_offer(s, wid)
                assert amounts[opened_id]["amount_cents"] == 200, (
                    f"{mode}: base price label with old personal accrual"
                )
            for r in records:
                if r[0] == opened_id and r[1] == wid:
                    r[3] = 100
            compare()
            check_economic_screens()

    async def notification_cycle():
        for rate in (150, 200):
            await apply(await prepare(rate))
        with db.session() as s:
            notifications = list(
                s.scalars(
                    select(db.WorkerNotification).where(
                        db.WorkerNotification.worker_id == wid,
                        db.WorkerNotification.category.like(
                            f"offer_rate_recalculated:{closed_id}:{wid}:200%"
                        ),
                    )
                )
            )
        assert len(notifications) == 2, (
            "Returning to an earlier price lost the new worker notice"
        )

    async def legacy_link_money():
        window = {"recent": (NOW - timedelta(days=2), NOW)}
        with db.session() as s:
            before_total = build_worker_total_snapshot(s, wid)["lead_earned_cents"]
            before_period = build_worker_period_snapshots(s, wid, window)["recent"][
                "lead_earned_cents"
            ]
        with db.session() as s, s.begin():
            offer = db.Offer(
                title="Legacy closed",
                channel_id=-10082003,
                description="",
                is_open=False,
                stop_at=NOW,
                price_uah=100,
                customer_rate_cents=200,
            )
            s.add(offer)
            s.flush()
            oid = offer.id
            for i in range(2):
                url = f"https://t.me/+LegacyPrice{i}"
                s.add(
                    db.WorkerOfferLink(
                        worker_id=wid, offer_id=oid, invite_link=url, link_name="Old"
                    )
                )
                s.add(
                    db.Lead(
                        worker_id=wid,
                        offer_id=oid,
                        user_tg_id=85000 + i,
                        source_channel_id=offer.channel_id,
                        invited_by_link=url,
                        worker_price_uah=100,
                        created_at=NOW - timedelta(days=1),
                    )
                )
            s.add(
                db.OfferWorkerRateOverride(
                    offer_id=oid, worker_id=wid, rate_uah=150, updated_by_admin_id=999
                )
            )
        with db.session() as s:
            links = list(
                s.scalars(
                    select(db.WorkerOfferLink).where(db.WorkerOfferLink.offer_id == oid)
                )
            )
            snapshot = app._build_offer_link_attribution_snapshot(
                s, offer_id=oid, worker_id=wid, links_all=links
            )
            assert snapshot["total_earnings_cents"] == 300
            assert sum(snapshot["earnings_by_link"].values()) == 300, (
                "Legacy link earnings still used pre-edit lead prices"
            )
        for rate in (150, 0, 275):
            await apply(await prepare(rate, oid))
            with db.session() as s:
                total = build_worker_total_snapshot(s, wid)["lead_earned_cents"]
                period = build_worker_period_snapshots(s, wid, window)["recent"][
                    "lead_earned_cents"
                ]
                direct = economics_for_offer(
                    s, s.get(db.Offer, oid), excluded_worker_tg_ids=[999]
                )
                overall = build_owner_global_snapshot(s, owner_tg_ids=[999])
                recent = build_owner_global_snapshot(
                    s,
                    owner_tg_ids=[999],
                    start_utc=window["recent"][0],
                    end_utc=window["recent"][1],
                )
                overall_row = next(
                    r for r in overall["economics_rows"] if r.offer_id == oid
                )
                recent_row = next(
                    r for r in recent["economics_rows"] if r.offer_id == oid
                )
                observed = (
                    total - before_total,
                    period - before_period,
                    direct.worker_cost_cents,
                    overall_row.worker_cost_cents,
                    recent_row.worker_cost_cents,
                )
                assert observed == (2 * rate,) * 5, (
                    "Legacy final rate disagrees across worker and owner screens",
                    rate,
                    observed,
                )

    async def subscriber_correction_revision():
        with db.session() as s, s.begin():
            offer = db.Offer(
                title="Subscriber correction cache",
                description="",
                channel_id=-10082005,
                billing_basis="subscriber",
                join_mode="direct",
                is_open=False,
                finalization_status="ready",
                price_uah=100,
                customer_rate_cents=200,
                stop_at=NOW - timedelta(hours=3),
            )
            s.add(offer)
            s.flush()
            oid = offer.id
            link = db.WorkerOfferLink(
                offer_id=oid,
                worker_id=wid,
                invite_link="https://t.me/+SubscriberPriceCache",
                link_name="Cache",
            )
            final = db.SubscriberProjectFinal(
                offer_id=oid,
                status="ready",
                stop_at=offer.stop_at,
                quantity=2,
                gross_cents=200,
            )
            s.add_all([link, final])
            s.flush()
            link_id = link.id
            for ordinal in range(2):
                s.add(
                    db.SubscriberProjectFinalLine(
                        final_id=final.id,
                        offer_id=oid,
                        worker_id=wid,
                        worker_offer_link_id=link_id,
                        channel_id=offer.channel_id,
                        user_tg_id=87000 + ordinal,
                        membership_episode_id=87000 + ordinal,
                        rate_cents=100,
                        amount_cents=100,
                        source_confidence="telegram_link_exact",
                        joined_at=offer.stop_at - timedelta(hours=1),
                        final_version=1,
                    )
                )
        with db.session() as s:
            cached = app._get_cached_admin_payables_snapshot(s, force_refresh=True)
        before = revision()
        kwargs = dict(
            operation_key="subscriber-price-cache",
            offer_id=oid,
            worker_id=wid,
            worker_offer_link_id=link_id,
            accepted_count=1,
            reason_code="bad_audience",
            comment="",
            admin_tg_id=999,
        )
        with db.session() as s, s.begin():
            app._apply_subscriber_count_correction_tx(s, **kwargs)
        assert revision() == before + 1, (
            "Subscriber correction committed money without publishing its cache revision"
        )
        with db.session() as s:
            assert app._get_cached_admin_payables_snapshot(s) is not cached
            assert (
                app._get_worker_effective_pricing_by_offer(s, wid, [oid])[oid][
                    "amount_cents"
                ]
                == 100
            )
        before = revision()
        with db.session() as s, s.begin():
            _row, _preview, repeated = app._apply_subscriber_count_correction_tx(
                s, **kwargs
            )
            assert repeated
        assert revision() == before
        with db.session() as s:
            app._apply_subscriber_count_correction_tx(
                s,
                **dict(
                    kwargs, operation_key="subscriber-price-rollback", accepted_count=0
                ),
            )
            s.rollback()
        assert revision() == before

    async def paid_price_guards():
        preview = await prepare(350)
        saved = dict(preview.data)
        with db.session() as s, s.begin():
            payment = db.Payment(
                worker_id=wid, amount_uah=400, usdt_trc20="", status="pending"
            )
            s.add(payment)
            s.flush()
            pid = payment.id
            s.add(
                db.PaymentProjectClaim(
                    payment_id=pid, worker_id=wid, offer_id=closed_id
                )
            )
            s.add(
                db.PaymentItem(
                    payment_id=pid,
                    offer_id=closed_id,
                    leads_count=2,
                    price_uah=200,
                    subtotal_uah=400,
                    quantity=2,
                    unit_price_cents=200,
                    subtotal_cents=400,
                )
            )
        for status in ("pending", "paid"):
            with db.session() as s, s.begin():
                s.get(db.Payment, pid).status = status
            before = revision()
            callback = await apply(State(saved))
            assert callback.answer.call_args.kwargs.get("show_alert")
            assert revision() == before
            with db.session() as s:
                assert (
                    s.scalar(
                        select(db.OfferWorkerRateOverride.rate_uah).where(
                            db.OfferWorkerRateOverride.offer_id == closed_id,
                            db.OfferWorkerRateOverride.worker_id == wid,
                        )
                    )
                    == 200
                )
                assert s.get(db.Payment, pid).amount_uah == 400
                assert (
                    s.scalar(
                        select(db.PaymentItem.subtotal_uah).where(
                            db.PaymentItem.payment_id == pid
                        )
                    )
                    == 400
                )
        # Customer repricing changes revenue, preserving recorded worker checks.
        with db.session() as s, s.begin():
            set_customer_rate_tx(
                s,
                s.get(db.Offer, closed_id),
                actor_tg_id=999,
                rate_cents=315,
                expected_old_rate_cents=rates[closed_id],
            )
        rates[closed_id] = 315
        compare()
        check_economic_screens()

    async def subscriber_prices():
        with db.session() as s, s.begin():
            offer = db.Offer(
                title="Subscribers",
                channel_id=-10082004,
                price_uah=100,
                customer_rate_cents=180,
                description="",
                is_open=False,
                billing_basis="subscriber",
                join_mode="direct",
                finalization_status="ready",
                stop_at=NOW - timedelta(days=1),
            )
            s.add(offer)
            s.flush()
            sid = offer.id
            final = db.SubscriberProjectFinal(
                offer_id=sid,
                status="ready",
                stop_at=offer.stop_at,
                quantity=3,
                gross_cents=300,
            )
            s.add(final)
            s.flush()
            for i, actor in enumerate((own_id, wid, wid)):
                s.add(
                    db.SubscriberProjectFinalLine(
                        final_id=final.id,
                        offer_id=sid,
                        channel_id=offer.channel_id,
                        user_tg_id=86000 + i,
                        worker_id=actor,
                        membership_episode_id=86000 + i,
                        rate_cents=100,
                        amount_cents=100,
                        source_confidence="telegram_link_exact",
                        joined_at=offer.stop_at - timedelta(hours=1),
                        final_version=1,
                    )
                )
        current_price = 180
        for worker_rate, customer_rate in ((250, 300), (0, 0), (150, 100)):
            await apply(await prepare(worker_rate, sid))
            with db.session() as s, s.begin():
                offer = s.get(db.Offer, sid)
                set_customer_rate_tx(
                    s,
                    offer,
                    actor_tg_id=999,
                    rate_cents=customer_rate,
                    expected_old_rate_cents=current_price,
                )
            current_price = customer_rate
            with db.session() as s:
                economics = economics_for_offer(
                    s, s.get(db.Offer, sid), excluded_worker_tg_ids=[999]
                )
                assert (
                    economics.quantity,
                    economics.revenue_cents,
                    economics.worker_cost_cents,
                    economics.profit_cents,
                ) == (
                    3,
                    3 * customer_rate,
                    2 * worker_rate,
                    3 * customer_rate - 2 * worker_rate,
                )
                snapshot = build_owner_global_snapshot(s, owner_tg_ids=[999])
                row = next(r for r in snapshot["economics_rows"] if r.offer_id == sid)
                assert row == economics

    await case(
        "customer price up/down/zero across open, closed and calendar screens",
        customer_matrix,
    )
    await case(
        "customer price initial setup, stale confirmation and rollback",
        customer_confirmation_safety,
    )
    await case(
        "closed offer price publishes revision and refreshes worker link money",
        closed_revision,
    )
    await case(
        "stale offer price confirmation cannot overwrite a newer rate",
        stale_confirmation,
    )
    await case(
        "ordinary approval resets open accruals to the displayed base rate",
        approval_reset,
    )
    await case("price cycles produce fresh worker notices", notification_cycle)
    await case("pending and paid checks keep their recorded prices", paid_price_guards)
    await case(
        "legacy closed links agree with repriced ledger totals", legacy_link_money
    )
    await case(
        "subscriber rates and customer prices agree with owner economics",
        subscriber_prices,
    )
    await case(
        "subscriber correction publishes one atomic money revision",
        subscriber_correction_revision,
    )
    assert not failures, failures
    print(f"PRICE_CHANGE_CONSISTENCY_OK {screen_count} economic screens", flush=True)


if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

    async def run():
        try:
            with patch.object(
                AiohttpSession,
                "make_request",
                AsyncMock(
                    side_effect=AssertionError("UNEXPECTED_LIVE_TELEGRAM_REQUEST")
                ),
            ):
                await checks()
        finally:
            await db.async_engine.dispose()

    try:
        db.ensure_schema()
        asyncio.run(run())
    finally:
        db.engine.dispose()
        fixture.scratch.cleanup()
