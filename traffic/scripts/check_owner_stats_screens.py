"""Owner earnings acceptance checks on disposable SQLite or PostgreSQL data.

Never starts polling or contacts Telegram. --postgres creates a local temporary
cluster and stops it after checking the same screens and financial fixtures.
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
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
NOW = datetime(2026, 10, 3, 12, tzinfo=timezone.utc)


class ClockMeta(type):
    def __instancecheck__(cls, instance):
        return isinstance(instance, datetime)


class Clock(datetime, metaclass=ClockMeta):
    @classmethod
    def now(cls, tz=None):
        return NOW.astimezone(tz) if tz else NOW.replace(tzinfo=None)


class Callback:
    def __init__(self,tg_id,data,chat_type="private"):
        self.from_user=SimpleNamespace(id=tg_id,username=f"u{tg_id}",full_name=f"Actor {tg_id}")
        self.message=SimpleNamespace(chat=SimpleNamespace(id=tg_id,type=chat_type),
            message_id=1,text="",caption=None,photo=None,reply_markup=None)
        self.data=data
        self.answers=[]

    async def answer(self,*args,**kwargs):
        self.answers.append((args,kwargs))


def check(url):
    if os.name == "nt":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    os.environ.update(DATABASE_URL=url, BOT_TOKEN="123456789:" + "A" * 35,
        ADMIN_IDS="999", APP_ENV="development", NOTIFIER_BOT_TOKEN="",
        LEAD_NOTIFIER_BOT_TOKEN="", PYTHONIOENCODING="utf-8")
    import db
    db.ensure_schema()
    import app
    from sqlalchemy import func, select
    from owner_economics import build_owner_global_snapshot, economics_for_offer
    from stats_service import (build_worker_total_snapshot, build_worker_period_snapshots,
                               build_worker_offer_stats_rows)
    from utils import get_ukraine_tz

    dates = [NOW-timedelta(hours=1), NOW-timedelta(hours=2), NOW-timedelta(days=1),
             datetime(2026, 9, 29, 12, tzinfo=timezone.utc),
             datetime(2026, 9, 15, 12, tzinfo=timezone.utc),
             datetime(2026, 8, 25, 12, tzinfo=timezone.utc)]
    frozen_at = datetime(2026, 9, 10, 12, tzinfo=timezone.utc)
    with db.session() as s:
        owner = db.Worker(tg_id=999, display_name="Владелец", is_approved=True, fixed_price_uah=222)
        worker = db.Worker(tg_id=101, display_name="Траффер", is_approved=True, fixed_price_uah=150)
        teamlead = db.Worker(tg_id=102, display_name="Тимлид", is_approved=True, fixed_price_uah=80)
        s.add_all([owner, worker, teamlead]); s.flush()
        s.add(db.TeamLeadRole(worker_id=teamlead.id,is_active=True,
              appointed_by_tg_id=999,updated_by_tg_id=999))
        s.flush()
        s.add(db.TeamLeadPermission(worker_id=teamlead.id,permission_key="stats.global"))
        active = db.Offer(title="Рабочий проект", description="", channel_id=-1001,
                          price_uah=100, customer_rate_cents=130, is_open=True,
                          start_at=dates[-1])
        closed = db.Offer(title="Закрытый проект", description="", channel_id=-1002,
                          price_uah=100, customer_rate_cents=200, is_open=False,
                          start_at=frozen_at, stop_at=frozen_at+timedelta(days=1))
        subscriber = db.Offer(title="Финальные подписчики", description="", channel_id=-1003,
                          price_uah=80, customer_rate_cents=300, is_open=False,
                          billing_basis="subscriber", join_mode="direct", finalization_status="ready",
                          start_at=frozen_at, stop_at=frozen_at+timedelta(days=1))
        provisional = db.Offer(title="Предварительные подписчики", description="", channel_id=-1004,
                          price_uah=80, customer_rate_cents=300, is_open=True,
                          billing_basis="subscriber", join_mode="direct", start_at=frozen_at)
        s.add_all([active, closed, subscriber, provisional]); s.flush()
        links = []
        for actor in (owner, worker, teamlead):
            for offer in (active, closed):
                link = db.WorkerOfferLink(worker_id=actor.id, offer_id=offer.id,
                        invite_code=f"l{actor.id}_{offer.id}", invite_link=f"https://t.me/+l{actor.id}_{offer.id}",
                        link_name=f"Link {actor.id}:{offer.id}")
                s.add(link); links.append(link)
        s.flush()
        records = []
        for i, stamp in enumerate(dates):
            records.append((owner.id, active.id, stamp, 222, 100+i))
        records += [(worker.id, active.id, dates[0], 150, 200+i) for i in range(3)]
        records += [(teamlead.id, active.id, dates[4], 80, 300+i) for i in range(2)]
        for wid, oid, stamp, rate, uid in records:
            s.add(db.Lead(worker_id=wid, offer_id=oid, user_tg_id=uid,
                source_channel_id=-1001, invited_by_link=f"https://t.me/+l{wid}_{oid}",
                worker_price_uah=rate, created_at=stamp, language_code="ar" if wid==owner.id else "ru"))
        for actor, count, rate in ((owner, 2, 100), (worker, 1, 150)):
            s.add(db.OfferWorkerFinal(worker_id=actor.id, offer_id=closed.id, raw_leads=count,
                final_earned_cents=count*rate, snapshot_complete=True, created_at=closed.stop_at))
            for i in range(count):
                uid=400+actor.id*10+i
                s.add(db.OfferWorkerFinalLead(worker_id=actor.id, offer_id=closed.id,
                    source_lead_id=uid, user_tg_id=uid, invited_by_link=f"https://t.me/+l{actor.id}_{closed.id}",
                    worker_price_uah=rate, created_at=frozen_at))
                # Live shadow rows must not double count a frozen project.
                s.add(db.Lead(worker_id=actor.id, offer_id=closed.id, user_tg_id=uid,
                    source_channel_id=-1002, invited_by_link=f"https://t.me/+l{actor.id}_{closed.id}",
                    worker_price_uah=rate, created_at=dates[0]))
        final = db.SubscriberProjectFinal(offer_id=subscriber.id, status="ready",
                    stop_at=subscriber.stop_at, quantity=4, gross_cents=320)
        s.add(final);s.flush()
        for actor, rate in ((owner,70),(worker,90)):
            for i in range(2):
                uid=500+actor.id*10+i
                s.add(db.SubscriberProjectFinalLine(final_id=final.id, offer_id=subscriber.id,
                    channel_id=subscriber.channel_id, worker_id=actor.id, user_tg_id=uid,
                    membership_episode_id=uid, rate_cents=rate, amount_cents=rate,
                    joined_at=frozen_at, source_confidence="telegram_link_exact", final_version=1))
            s.add(db.SubscriberCountCorrection(operation_key=f"correction:{actor.id}",
                offer_id=subscriber.id, worker_id=actor.id, baseline_count=2, previous_count=2,
                accepted_count=1, previous_amount_cents=rate*2, accepted_amount_cents=rate,
                correction_revision=1, reason_code="bad_audience", admin_tg_id=999))
            uid=600+actor.id
            s.add(db.SubscriberParticipation(offer_id=provisional.id, channel_id=provisional.channel_id,
                user_tg_id=uid, first_episode_id=uid, current_episode_id=uid,
                first_worker_id=actor.id, current_worker_id=actor.id, current_joined_at=dates[0],
                is_present=True, is_eligible=True, is_billable=True, rate_cents=80,
                latest_event_id=uid, source_confidence="telegram_link_exact"))
        s.add(db.FinancialAdjustment(worker_id=owner.id, offer_id=active.id, amount_uah=500,
                                    kind="accounting_correction", note="test", created_at=dates[0]))
        s.add(db.FinancialAdjustment(worker_id=worker.id, offer_id=active.id, amount_uah=-10,
                                    kind="accounting_correction", note="test", created_at=dates[0]))
        s.commit()
        own_id, work_id, lead_id = owner.id, worker.id, teamlead.id
        active_id, closed_id, sub_id, provisional_id = active.id, closed.id, subscriber.id, provisional.id

    assertions = screens = 0
    def equal(actual, expected):
        nonlocal assertions
        assertions += 1
        assert actual == expected, (actual, expected)

    expected_records = records + [(own_id, closed_id, frozen_at, 100, -1)]*2 + [(work_id,closed_id,frozen_at,150,-2)]
    rates={active_id:130, closed_id:200}
    def expected(start=None,end=None):
        selected=[r for r in expected_records if (start is None or r[2]>=start) and (end is None or r[2]<end)]
        own=sum(r[0]==own_id for r in selected)
        revenue=sum(rates[r[1]] for r in selected)
        cost=sum(r[3] for r in selected if r[0]!=own_id)
        final_inside=(start is None or subscriber.stop_at>=start) and (end is None or subscriber.stop_at<end)
        return len(selected),own,revenue+(600 if final_inside else 0),cost+(90 if final_inside else 0)

    def assert_global(snapshot,start=None,end=None):
        count,own,revenue,cost=expected(start,end)
        equal(snapshot["calculated_leads"],count)
        equal(snapshot["owner_leads"],own)
        equal(snapshot["team_leads"],count-own)
        totals=snapshot["owner_totals"]
        equal((totals["revenue_cents"],totals["worker_cost_cents"],totals["profit_cents"]),(revenue,cost,revenue-cost))

    tz=get_ukraine_tz()
    with patch.object(app,"datetime",Clock):
        with db.session() as s:
            baseline = build_owner_global_snapshot(s,owner_tg_ids=[999])
            assert_global(baseline)
            own_total=build_worker_total_snapshot(s,own_id,customer_rates=True)
            equal((own_total["lead_count"],own_total["subscriber_count"],own_total["total_earned_cents"]),(8,1,1480))
            equal(own_total["adjustment_cents"],0)
            equal(build_worker_total_snapshot(s,work_id)["total_earned_cents"],680)
            equal(build_worker_total_snapshot(s,lead_id)["total_earned_cents"],160)
            equal(app._worker_offer_display_rate_cents(owner,active),130)
            equal(app._worker_offer_rate_cents(owner,active),222)
            equal(app._worker_offer_display_rate_cents(teamlead,active),80)
            before = [(r.id,r.worker_price_uah) for r in s.scalars(select(db.Lead)).all()]
        for page in app._WORKER_STATS_PAGES:
            view=app._build_worker_my_stats_view_sync(own_id,page=page,list_page=0,
                    old_total_leads=None,owner_view=True)
            screens+=1
            equal(view["snapshot"]["total"]["lead_count"],8)
            equal(view["snapshot"]["total"]["total_earned_cents"],1480)
            assert "по цене заказчика" in view["fallback_html"]
            assert "Изменения баланса" not in view["fallback_html"]
            assert len(view["fallback_html"])<=4096
            if page in {"days","weeks","months"}:
                metadata,windows=app._worker_stats_history_windows(page,0,NOW,tz)
                for row,meta in zip(view["snapshot"]["periods"],metadata):
                    start,end=windows[str(meta["key"])]
                    own_records=[r for r in expected_records if r[0]==own_id and start<=r[2]<end]
                    final_inside=start<=subscriber.stop_at<end
                    equal(row["lead_count"],len(own_records))
                    equal(row["total_earned_cents"],sum(rates[r[1]] for r in own_records)+(300 if final_inside else 0))
        for page in ("overview","projects","team","payments","economics"):
            for scope,offset in (("all",0),("week",0),("week",-1),("month",0),("month",-1),("month",-2)):
                view=app._build_global_statistics_view_sync(page=page,scope=scope,offset=offset,
                    list_page=0,force_quality_refresh=False,owner_view=True)
                screens+=1
                start,end,_=app._global_stats_period_bounds(NOW,tz,scope,offset)
                end=app._global_stats_query_end(NOW,scope,offset,end)
                assert_global(view["snapshot"],start,end)
                assert len(view["fallback_html"])<=4096,(page,scope,len(view["fallback_html"]))
                assert "Цена заказчика" in view["fallback_html"] if page=="projects" else True
        for page in ("weeks","months"):
            view=app._build_global_statistics_view_sync(page=page,scope="all",offset=0,
                list_page=0,force_quality_refresh=False,owner_view=True)
            screens+=1
            for offset,snapshot in view["period_snapshots"].items():
                start,end=(app._calendar_month_window_utc(NOW,tz,offset_months=offset) if page=="months"
                    else app._stats_calendar_week_window_utc(NOW,tz,offset_weeks=offset))
                assert_global(snapshot,start,app._global_stats_query_end(NOW,"month" if page=="months" else "week",offset,end))
            assert "Мой доход" in view["rich_html"]
            assert len(view["fallback_html"])<=4096
        app._invalidate_global_traffic_quality_cache()
        for owner_view,total in ((False,6),(True,14),(False,6),(True,14)):
            quality=app._build_global_statistics_view_sync(page="quality",scope="all",offset=0,
                list_page=0,force_quality_refresh=False,owner_view=owner_view)
            screens+=1
            equal(quality["snapshot"]["quality_totals"]["total"],total)
        for actor,expected_money in ((worker,680),(teamlead,160)):
            for page in app._WORKER_STATS_PAGES:
                view=app._build_worker_my_stats_view_sync(actor.id,page=page,list_page=0,
                    old_total_leads=None,owner_view=False)
                screens+=1
                # Offer totals do not include adjustments without an offer, and our
                # fixture attaches every adjustment to the request project.
                equal(view["snapshot"]["total"]["total_earned_cents"],expected_money if page!="offers" or actor==teamlead else 760)
                assert "по цене заказчика" not in view["fallback_html"]
        captured=[]
        async def capture_panel(_bot,_worker,text,*args,**kwargs):
            captured.append((text,args[0] if args else kwargs.get("reply_markup")))
            return 1
        with patch.object(app,"edit_panel",capture_panel):
            for actor,customer in ((owner,True),(worker,False),(teamlead,False)):
                c=Callback(actor.tg_id,f"offer_open:{active_id}:page:0")
                asyncio.run(app.cb_offer_open(c))
                price=130 if customer else 150 if actor==worker else 80
                assert app._worker_offer_display_price(actor,active) in captured[-1][0]
                equal(app._worker_offer_display_rate_cents(actor,active),price)
                c.data=f"hist_offer:{closed_id}:page:0:detail:0"
                asyncio.run(app.cb_hist_offer(c))
                if customer:
                    assert "Мой заработок по цене заказчика: *4* руб." in captured[-1][0]
                    assert "Цена за заявку: 2 руб." in captured[-1][0]
                    assert "Расчёты по вашим чекам" in captured[-1][0]
                else:
                    assert "по цене заказчика" not in captured[-1][0]
                screens+=2
            c=Callback(999,"offers")
            asyncio.run(app.cb_offers(c))
            markup=captured[-1][1]
            assert any("1.3 руб." in b.text for row in markup.inline_keyboard for b in row)
            screens+=1
            c=Callback(999,f"hist_offer:{sub_id}:page:0:detail:0")
            asyncio.run(app.cb_hist_offer(c))
            assert "Мой заработок по цене заказчика: *3* руб." in captured[-1][0]
            screens+=1
        rendered=[]
        async def capture_statistics(_callback,_worker,rich,plain,markup):
            rendered.append(plain)
            return 1
        with patch.object(app,"_edit_worker_statistics_panel",capture_statistics), \
             patch.object(app,"_edit_global_statistics_panel",capture_statistics):
            for tg_id,chat_type,private_owner in ((999,"private",True),(999,"supergroup",False),(102,"private",False)):
                c=Callback(tg_id,"my_stats",chat_type)
                asyncio.run(app._render_worker_my_stats(c,None,page="overview"))
                equal("по цене заказчика" in rendered[-1],private_owner)
                c.data="adm_global:overview:all:0"
                asyncio.run(app._render_global_statistics(c,page="overview",scope="all",offset=0))
                equal("Ваш заработок · новый бот" in rendered[-1],private_owner)
                screens+=2
        app._offer_links_snapshot_cache.clear()
        owner_links=app._render_offer_links(app.bot,owner,active_id,force_refresh=True)
        equal(owner_links["total_leads"],6)
        assert f"{app._fmt_money_cents(780)} руб." in owner_links["text"], owner_links["text"]
        owner_admin_links=app._render_offer_links_admin(app.bot,active_id,own_id,
                                viewer_tg_id=999,allow_private_owner_data=True)
        assert f"{app._fmt_money_cents(780)} руб." in owner_admin_links["text"]
        group_links=app._render_offer_links_admin(app.bot,active_id,own_id,
                                viewer_tg_id=999,allow_private_owner_data=False)
        assert "по цене заказчика" not in group_links["text"]
        equal(app._worker_offer_display_rate_cents(owner,active,owner_view=False),222)
        # Refresh sees newly attributed traffic, then the same person transferred
        # to the worker changes only attribution and its worker expense.
        with db.session() as s:
            extra=db.Lead(worker_id=own_id,offer_id=active_id,user_tg_id=90000,
                source_channel_id=-1001,invited_by_link=f"https://t.me/+l{own_id}_{active_id}",
                worker_price_uah=222,created_at=NOW-timedelta(minutes=5))
            s.add(extra);s.commit();extra_id=extra.id
        refreshed=app._build_worker_my_stats_view_sync(own_id,page="overview",list_page=0,
                        old_total_leads=8,owner_view=True)
        equal(refreshed["snapshot"]["total"]["total_earned_cents"],1610)
        equal(refreshed["total_leads"],9)
        assert "(+1" in refreshed["fallback_html"]
        with db.session() as s:
            extra=s.get(db.Lead,extra_id);extra.worker_id=work_id;extra.worker_price_uah=150
            extra.invited_by_link=f"https://t.me/+l{work_id}_{active_id}";s.commit()
        with db.session() as s:
            snapshot=build_owner_global_snapshot(s,owner_tg_ids=[999])
            equal((snapshot["calculated_leads"],snapshot["owner_leads"]),(15,8))
            equal(snapshot["owner_totals"]["profit_cents"],1760)
            equal(build_worker_total_snapshot(s,own_id,customer_rates=True)["total_earned_cents"],1480)
            s.delete(s.get(db.Lead,extra_id));s.commit()
        refreshed=app._build_worker_my_stats_view_sync(own_id,page="overview",list_page=0,
                        old_total_leads=9,owner_view=True)
        equal(refreshed["total_leads"],8)
        assert "(−1" in refreshed["fallback_html"]
        # Every project is present exactly once across phone-sized pages.
        sample=baseline["project_rows"][0]
        large={**baseline,"project_rows":[{**sample,"offer_id":i,
                "offer_title":f"{i} Длинное название проекта & <проверка> "*5} for i in range(1,61)]}
        windows=app._global_stats_list_page_windows("projects",large,"За всё время","Обновлено")
        equal([i for start,end in windows for i in range(start,end)],list(range(60)))
        assert len(windows)>1
        for index,window in enumerate(windows):
            rich,plain=app._global_stats_projects_content(large,"За всё время","Обновлено",
                    list_page=index,total_pages=len(windows),row_window=window)
            assert app._global_stats_page_fits(rich,plain)
            assert len(plain)<=4096
            screens+=1
        with db.session() as s:
            offer=s.get(db.Offer,active_id);offer.customer_rate_cents=200;s.commit()
        # Price changes also apply when the link-count snapshot is cached.
        updated_links=app._render_offer_links(app.bot,owner,active_id,force_refresh=False)
        assert f"{app._fmt_money_cents(1200)} руб." in updated_links["text"], updated_links["text"]
        with db.session() as s:
            total=build_worker_total_snapshot(s,own_id,customer_rates=True)
            equal(total["total_earned_cents"],1900)
            updated=build_owner_global_snapshot(s,owner_tg_ids=[999])
            equal(updated["owner_totals"]["profit_cents"],2550)
            equal(economics_for_offer(s,s.get(db.Offer,active_id),excluded_worker_tg_ids=[999]).profit_cents,1590)
            late = db.MembershipEvent(event_key="test:late",channel_id=subscriber.channel_id,
                affected_user_tg_id=511,event_at=dates[0],transition_kind="leave",offer_id=sub_id)
            s.add(late);s.flush()
            s.add(db.SubscriberFinalDiscrepancy(offer_id=sub_id,membership_event_id=late.id,
                user_tg_id=511,kind="late_event",status="open"));s.commit()
        with db.session() as s:
            total=build_worker_total_snapshot(s,own_id,customer_rates=True)
            equal((total["subscriber_count"],total["subscriber_earned_cents"]),(0,0))
            offer_rows=build_worker_offer_stats_rows(s,own_id,customer_rates=True)
            equal(next(r for r in offer_rows if r["offer_id"]==sub_id)["total_earned_cents"],0)
            equal(sum(r["total_earned_cents"] for r in offer_rows),total["total_earned_cents"])
            s.get(db.Offer,closed_id).customer_rate_cents=None;s.commit()
        with db.session() as s:
            total=build_worker_total_snapshot(s,own_id,customer_rates=True)
            equal(total["owner_unpriced"],True)
            equal(total["lead_earned_cents"],1200)
            equal([(r.id,r.worker_price_uah) for r in s.scalars(select(db.Lead)).all()],before)
            equal(s.scalar(select(func.count()).select_from(db.Payment)),0)
        # Owner-only traffic must still create global history pages.
        with db.session() as s:
            for oid in (active_id,closed_id):
                s.query(db.Lead).filter(db.Lead.worker_id!=own_id).delete()
                s.query(db.OfferWorkerFinalLead).filter(db.OfferWorkerFinalLead.worker_id!=own_id).delete()
                s.query(db.OfferWorkerFinal).filter(db.OfferWorkerFinal.worker_id!=own_id).delete()
            s.commit()
        for page in ("overview","weeks","months","team","projects"):
            view=app._build_global_statistics_view_sync(page=page,scope="all",offset=0,
                list_page=0,force_quality_refresh=False,owner_view=True)
            screens+=1
            if page not in ("weeks","months"):
                equal(view["snapshot"]["calculated_leads"],8)
            else:
                assert any(r["owner_leads"] for r in view["period_snapshots"].values())
        # A real request-count correction must reprice accepted units only.
        from lead_count_corrections import apply_correction_tx,load_pair_snapshot
        with db.session() as s:
            s.get(db.Offer,closed_id).customer_rate_cents=125;s.commit()
            pair=load_pair_snapshot(s,closed_id,own_id)
            apply_correction_tx(s,offer_id=closed_id,worker_id=own_id,
                key_or_prefix=pair.links[0].link_key,accepted_count=1,
                operation_key="owner-request-correction",admin_tg_id=999,reason_code="bad_audience")
            s.commit()
        with db.session() as s:
            total=build_worker_total_snapshot(s,own_id,customer_rates=True)
            equal((total["lead_count"],total["lead_earned_cents"]),(7,1325))
            equal(sum(r["total_earned_cents"] for r in build_worker_offer_stats_rows(s,own_id,customer_rates=True)),1325)
            global_total=build_owner_global_snapshot(s,owner_tg_ids=[999])
            equal((global_total["calculated_leads"],global_total["owner_totals"]["profit_cents"]),(7,1325))
            inside=build_worker_period_snapshots(s,own_id,
                {"inside":(frozen_at-timedelta(seconds=1),frozen_at+timedelta(seconds=1))},customer_rates=True)["inside"]
            equal((inside["lead_count"],inside["lead_earned_cents"]),(1,125))
            legacy=db.Offer(title="Старый неполный финал",description="",channel_id=-1005,
                price_uah=100,customer_rate_cents=125,is_open=False,start_at=frozen_at,
                stop_at=frozen_at+timedelta(days=1))
            s.add(legacy);s.flush()
            s.add(db.OfferWorkerFinal(offer_id=legacy.id,worker_id=own_id,raw_leads=3,
                final_earned_cents=300,snapshot_complete=False,created_at=legacy.stop_at));s.commit()
        with db.session() as s:
            total=build_worker_total_snapshot(s,own_id,customer_rates=True)
            equal((total["lead_count"],total["total_earned_cents"]),(10,1700))
            inside=build_worker_period_snapshots(s,own_id,
                {"inside":(legacy.stop_at-timedelta(seconds=1),legacy.stop_at+timedelta(seconds=1))},customer_rates=True)["inside"]
            equal((inside["lead_count"],inside["lead_earned_cents"]),(3,375))
            equal(inside["period_exact"],False)
    db.engine.dispose()
    print(f"OK: {assertions} owner assertions, {screens} screen builds; {url.split(':',1)[0]}; no Telegram calls")


def main():
    with TemporaryDirectory(prefix="owner_stats_",ignore_cleanup_errors=True) as tmp:
        if "--postgres" not in sys.argv:
            check("sqlite:///"+(Path(tmp)/"test.db").as_posix())
            return
        from benchmark_channel_admins import run_pg
        pg=Path("C:/Program Files/PostgreSQL/16/bin")
        data=Path(tmp)/"pgdata"
        with socket.socket() as sock:
            sock.bind(("127.0.0.1",0));port=sock.getsockname()[1]
        run_pg(pg/"initdb.exe","-D",str(data),"-U","bench","-A","trust","--no-locale","-E","UTF8")
        run_pg(pg/"pg_ctl.exe","-D",str(data),"-l",str(Path(tmp)/"pg.log"),"-o",f"-h 127.0.0.1 -p {port}","-w","start")
        try:
            check(f"postgresql+psycopg://bench@127.0.0.1:{port}/postgres")
        finally:
            run_pg(pg/"pg_ctl.exe","-D",str(data),"-m","fast","-w","stop")


if __name__=="__main__":
    main()
