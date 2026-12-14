"""Owner profit after personal request rate changes, with no Telegram calls.

Uses a disposable SQLite database or OWNER_PROFIT_RATE_TEST_DATABASE_URL.
"""
from __future__ import annotations

import asyncio
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
scratch = TemporaryDirectory(prefix="owner_profit_rate_")
os.environ.update(
    DATABASE_URL=os.environ.get("OWNER_PROFIT_RATE_TEST_DATABASE_URL")
    or "sqlite:///" + (Path(scratch.name) / "check.db").as_posix(),
    APP_ENV="development", ADMIN_IDS="123", BOT_TOKEN="123456:TESTTOKEN",
)

import app  # noqa: E402
import db  # noqa: E402
from sqlalchemy import select  # noqa: E402
from owner_economics import build_owner_global_snapshot, economics_for_offer  # noqa: E402
from stats_service import build_worker_total_snapshot  # noqa: E402

NOW = datetime(2026, 10, 4, 12, tzinfo=timezone.utc)
ACTOR = SimpleNamespace(id=123, username="owner", full_name="Owner")


class ClockMeta(type):
    def __instancecheck__(cls, instance):
        return isinstance(instance, datetime)


class Clock(datetime, metaclass=ClockMeta):
    @classmethod
    def now(cls, tz=None):
        return NOW.astimezone(tz) if tz else NOW.replace(tzinfo=None)


async def checks():
    db.ensure_schema()
    with db.session() as s, s.begin():
        owner = db.Worker(tg_id=123, is_approved=True, fixed_price_uah=999)
        worker = db.Worker(tg_id=1001, is_approved=True)
        other = db.Worker(tg_id=1002, is_approved=True, fixed_price_uah=80)
        s.add_all([owner, worker, other])
        offers = [db.Offer(title=f"Profit project {i}", channel_id=-10077000-i,
                  price_uah=base, customer_rate_cents=customer, description="",
                  is_open=True, start_at=NOW-timedelta(days=90))
                  for i, (base, customer) in enumerate(((100, 130), (150, 200), (100, 250)))]
        s.add_all(offers)
        s.flush()
        own_id, wid, other_id = owner.id, worker.id, other.id
        ids = [offer.id for offer in offers]
        customer_rates = dict(zip(ids, (130, 200, 250)))
        records = [
            [own_id, ids[0], NOW-timedelta(hours=1), 999, 2001],
            [own_id, ids[0], NOW-timedelta(days=8), 999, 2002],
            [wid, ids[0], NOW-timedelta(hours=1), 100, 2003],
            [wid, ids[0], NOW-timedelta(days=1), 100, 2004],
            [wid, ids[0], NOW-timedelta(days=35), 100, 2005],
            [wid, ids[1], NOW-timedelta(hours=1), 150, 2006],
            [wid, ids[1], NOW-timedelta(days=8), 150, 2007],
            [other_id, ids[0], NOW-timedelta(hours=1), 80, 2008],
            [wid, ids[2], NOW-timedelta(days=35), 70, 2009],
            [own_id, ids[2], NOW-timedelta(days=35), 999, 2010],
        ]
        for actor, oid, stamp, rate, uid in records:
            s.add(db.Lead(worker_id=actor, offer_id=oid, source_channel_id=-10077000-ids.index(oid),
                          user_tg_id=uid, worker_price_uah=rate, created_at=stamp,
                          invited_by_link=f"https://t.me/+Profit{actor}_{oid}"))
        s.add(db.WorkerOfferLink(worker_id=wid, offer_id=ids[0],
              invite_link="https://t.me/+ProfitRate", invite_code="ProfitRate", link_name="Rate"))
        s.flush()
        offers[2].is_open = False
        offers[2].stop_at = NOW-timedelta(days=30)
        s.flush()
        app._freeze_offer_worker_finals(s, ids[2])

    def revision():
        with db.session() as s:
            return app._lead_count_get_calculation_revision(s)

    def expected(start=None, end=None, offer_id=None):
        rows = [r for r in records if (start is None or r[2] >= start)
                and (end is None or r[2] < end) and (offer_id is None or r[1] == offer_id)]
        revenue = sum(customer_rates[r[1]] for r in rows)
        cost = sum(r[3] for r in rows if r[0] != own_id)
        return len(rows), revenue, cost, revenue-cost

    def check_snapshot(snapshot, start=None, end=None):
        quantity, revenue, cost, profit = expected(start, end)
        totals = snapshot["owner_totals"]
        assert (totals["quantity"], totals["revenue_cents"], totals["worker_cost_cents"],
                totals["profit_cents"]) == (quantity, revenue, cost, profit), (totals, expected(start, end), start, end)
        assert snapshot["owner_leads"] == sum(r[0] == own_id for r in records
            if (start is None or r[2] >= start) and (end is None or r[2] < end))

    screens = 0

    def check_all():
        nonlocal screens
        with db.session() as s:
            check_snapshot(build_owner_global_snapshot(s, owner_tg_ids=[123]))
            check_snapshot(build_owner_global_snapshot(s, owner_tg_ids=[123],
                start_utc=NOW.replace(hour=0), end_utc=NOW), NOW.replace(hour=0), NOW)
            personal = build_worker_total_snapshot(s, own_id, customer_rates=True)
            assert (personal["lead_count"], personal["total_earned_cents"]) == (3, 510)
            for oid in ids:
                row = economics_for_offer(s, s.get(db.Offer, oid), excluded_worker_tg_ids=[123])
                assert (row.quantity, row.revenue_cents, row.worker_cost_cents, row.profit_cents) == expected(offer_id=oid)
                text = app._owner_offer_economics_section(row)
                assert f"Прибыль: *{app._global_stats_money(row.profit_cents)}*" in text
            assert s.scalar(select(db.Lead.worker_price_uah).where(db.Lead.user_tg_id == 2009)) == 70
            final = s.scalar(select(db.OfferWorkerFinal).where(
                db.OfferWorkerFinal.offer_id == ids[2], db.OfferWorkerFinal.worker_id == wid))
            assert final.final_earned_cents == 70
        for page in ("overview", "economics", "projects", "team"):
            for scope, offset in (("all", 0), ("week", 0), ("week", -1), ("month", 0), ("month", -1)):
                view = app._build_global_statistics_view_sync(page=page, scope=scope, offset=offset,
                    list_page=0, force_quality_refresh=False, owner_view=True)
                screens += 1
                start, end, _ = app._global_stats_period_bounds(NOW, app.get_ukraine_tz(), scope, offset)
                end = app._global_stats_query_end(NOW, scope, offset, end)
                check_snapshot(view["snapshot"], start, end)
                assert len(view["fallback_html"]) <= 4096
        for page in ("weeks", "months"):
            view = app._build_global_statistics_view_sync(page=page, scope="all", offset=0,
                list_page=0, force_quality_refresh=False, owner_view=True)
            screens += 1
            for offset, snapshot in view["period_snapshots"].items():
                window = app._calendar_month_window_utc if page == "months" else app._stats_calendar_week_window_utc
                kwargs = {"offset_months" if page == "months" else "offset_weeks": offset}
                start, end = window(NOW, app.get_ukraine_tz(), **kwargs)
                end = app._global_stats_query_end(NOW, "month" if page == "months" else "week", offset, end)
                check_snapshot(snapshot, start, end)

    with patch.object(app, "datetime", Clock):
        check_all()
        # Both increases and decreases reprice all existing open requests, including
        # those in earlier calendar periods. Owner traffic has no self-payment cost.
        for rate in (150, 50, 0, 500):
            before = revision()
            changed_count = sum(r[0] == wid and r[1] != ids[2] and r[3] != rate for r in records)
            with db.session() as s:
                app._sync_lead_count_cache_revision(s)
            marker = {"stale": True}
            app._ADMIN_PAYABLES_SNAPSHOT_CACHE.update(value=marker, ts=app.monotonic())
            with db.session() as s, s.begin():
                result = app._save_worker_rate_tx(s, s.get(db.Worker, wid), "join_request", rate, ACTOR)
            assert result["repriced_leads"] == changed_count
            assert revision() == before+1
            with db.session() as s:
                assert app._get_cached_admin_payables_snapshot(s) is not marker
            for r in records:
                if r[0] == wid and r[1] != ids[2]:
                    r[3] = rate
            check_all()

        before = revision()
        with db.session() as s:
            app._set_worker_request_rate_tx(s, s.get(db.Worker, wid), 777)
            s.rollback()
        assert revision() == before
        check_all()

        # Exercise the actual reset button, not just the shared transaction helper.
        app._offer_links_snapshot_cache[(wid, ids[0])] = {"stale": True}
        app._offer_stats_panel_cache[("test", ids[0])] = {"stale": True}
        callback = SimpleNamespace(from_user=ACTOR, data=f"adm_worker_rate_reset:{wid}",
                                   message=SimpleNamespace(), answer=AsyncMock())
        with patch.object(app, "adm_worker_card", AsyncMock()):
            await app.adm_worker_rate_reset(callback)
        assert "Пересчитано заявок в открытых проектах: 5" in callback.answer.call_args.args[0]
        assert (wid, ids[0]) not in app._offer_links_snapshot_cache
        assert ("test", ids[0]) not in app._offer_stats_panel_cache
        for r in records:
            if r[0] == wid and r[1] != ids[2]:
                r[3] = 100 if r[1] == ids[0] else 150
        with db.session() as s:
            assert s.get(db.Worker, wid).fixed_price_uah is None
            assert app._worker_offer_rate_cents(s.get(db.Worker, wid), s.get(db.Offer, ids[1])) == 150
        check_all()
        before = revision()
        with patch.object(app, "adm_worker_card", AsyncMock()):
            await app.adm_worker_rate_reset(callback)
        assert revision() == before, "Unchanged reset must be idempotent"
        # Repair an already-reset legacy setting whose existing lead kept its old rate.
        with db.session() as s, s.begin():
            s.scalar(select(db.Lead).where(db.Lead.user_tg_id == 2003)).worker_price_uah = 400
        with patch.object(app, "adm_worker_card", AsyncMock()):
            await app.adm_worker_rate_reset(callback)
        assert "Пересчитано заявок в открытых проектах: 1" in callback.answer.call_args.args[0]
        check_all()
        # The next request uses the restored project price; a duplicate never
        # creates another payment or changes the owner's profit.
        stamp = NOW-timedelta(minutes=10)
        assert app._process_lead_sync(-10077000, "https://t.me/+ProfitRate", "ProfitRate", 2011, stamp)[:2] == (ids[0], wid)
        records.append([wid, ids[0], stamp, 100, 2011])
        assert app._process_lead_sync(-10077000, "https://t.me/+ProfitRate", "ProfitRate", 2011, stamp)[:2] == (None, None)
        check_all()
        # The shared reset handler still treats subscriber rates prospectively;
        # resetting that separate rate must not touch request costs or profit.
        with db.session() as s, s.begin():
            app._save_worker_rate_tx(s, s.get(db.Worker, wid), "subscriber", 600, ACTOR)
        callback.data = f"adm_worker_sub_rate_reset:{wid}"
        with patch.object(app, "adm_worker_card", AsyncMock()):
            await app.adm_worker_rate_reset(callback)
        assert "Для новых подписчиков используется цена оффера" in callback.answer.call_args.args[0]
        with db.session() as s:
            assert s.scalar(select(db.WorkerUnitRate).where(db.WorkerUnitRate.worker_id == wid)) is None
            assert s.get(db.Worker, wid).fixed_price_uah is None
            check_snapshot(build_owner_global_snapshot(s, owner_tg_ids=[123]))

    print(f"OK: {screens} owner screens; increase/decrease/zero/loss/reset, periods, cache, rollback and closed prices; {db.engine.dialect.name}")


try:
    asyncio.run(checks())
finally:
    db.engine.dispose()
    asyncio.run(db.async_engine.dispose())
    scratch.cleanup()
