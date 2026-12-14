"""Personal request rates reprice open projects and preserve closed ledgers.

All Telegram methods are mocked. PostgreSQL checks use only the disposable
local cluster explicitly supplied in WORKER_OPEN_RATE_TEST_DATABASE_URL.
"""
from __future__ import annotations

import asyncio
import os
import sys
import tempfile
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
scratch = tempfile.TemporaryDirectory(prefix="worker_open_rate_")
os.environ.update(
    DATABASE_URL=os.environ.get("WORKER_OPEN_RATE_TEST_DATABASE_URL")
        or "sqlite:///" + (Path(scratch.name) / "check.db").as_posix(),
    APP_ENV="development", ADMIN_IDS="123", BOT_TOKEN="123456:TESTTOKEN",
)

import app  # noqa: E402
import db  # noqa: E402
from sqlalchemy import func, select  # noqa: E402
from stats_service import (  # noqa: E402
    get_worker_effective_pricing_by_offer, get_worker_profile_snapshot,
    get_effective_pricing_by_pair,
)

ACTOR = SimpleNamespace(id=123, username="owner", full_name="Owner")
NOW = datetime.now(timezone.utc).replace(microsecond=0)


def frozen_values(offer_id):
    with db.session() as s:
        final = s.scalar(select(db.OfferWorkerFinal).where(db.OfferWorkerFinal.offer_id == offer_id)
                         .order_by(db.OfferWorkerFinal.worker_id))
        return (int(final.raw_leads), int(final.final_earned_cents), [
            (int(row.user_tg_id), int(row.worker_price_uah), row.created_at, row.invited_by_link)
            for row in s.scalars(select(db.OfferWorkerFinalLead)
                .where(db.OfferWorkerFinalLead.offer_id == offer_id)
                .order_by(db.OfferWorkerFinalLead.user_tg_id))
        ])


def set_rate(worker_id, rate):
    with db.session() as s:
        result = app._save_worker_rate_tx(s, s.get(db.Worker, worker_id), "join_request", rate, ACTOR)
        s.commit()
        return result


def stop(offer_id):
    with db.session() as s, s.begin():
        offer = s.scalar(select(db.Offer).where(db.Offer.id == offer_id)
                         .execution_options(populate_existing=True).with_for_update())
        offer.is_open = False
        offer.stop_at = NOW
        offer.payment_enabled = True
        offer.payment_enabled_at = NOW
        s.flush()
        app._freeze_offer_worker_finals(s, offer_id)


def seed():
    db.ensure_schema()
    with db.session() as s, s.begin():
        worker = db.Worker(tg_id=1001, username="worker", is_approved=True, is_blocked=False)
        other = db.Worker(tg_id=1002, username="other", is_approved=True, is_blocked=False)
        rejected = db.Worker(tg_id=1003, username="rejected", is_approved=False, is_blocked=True,
                             rejected_at=NOW, created_at=NOW-timedelta(days=2))
        s.add_all([worker, other, rejected])
        offers = [db.Offer(title=f"Rate project {index}", channel_id=-10077000-index,
                    price_uah=100+index*10, customer_rate_cents=500, description="",
                    is_open=True, start_at=NOW-timedelta(days=1),
                    billing_basis="subscriber" if index == 3 else "join_request",
                    join_mode="direct" if index == 3 else "approval_required")
                  for index in range(5)]
        s.add_all(offers)
        s.flush()
        ids = [int(offer.id) for offer in offers]
        wid, other_id, rejected_id = int(worker.id), int(other.id), int(rejected.id)
        for index, oid in enumerate(ids):
            s.add(db.WorkerOfferLink(worker_id=wid, offer_id=oid,
                invite_link=f"https://t.me/+Rate{index}", invite_code=f"Rate{index}", link_name="Test"))
        s.add_all([
            db.Lead(worker_id=wid, offer_id=ids[0], source_channel_id=-10077000, user_tg_id=2001, worker_price_uah=100,
                created_at=NOW-timedelta(minutes=3), invited_by_link="https://t.me/+Rate0"),
            db.Lead(worker_id=wid, offer_id=ids[0], source_channel_id=-10077000, user_tg_id=2002, worker_price_uah=None,
                created_at=NOW-timedelta(minutes=2), invited_by_link="https://t.me/+Rate0"),
            db.Lead(worker_id=wid, offer_id=ids[1], source_channel_id=-10077001, user_tg_id=2003, worker_price_uah=150,
                created_at=NOW-timedelta(minutes=3), invited_by_link="https://t.me/+Rate1"),
            db.Lead(worker_id=wid, offer_id=ids[2], source_channel_id=-10077002, user_tg_id=2004, worker_price_uah=125,
                created_at=NOW-timedelta(minutes=3), invited_by_link="https://t.me/+Rate2"),
            db.Lead(worker_id=wid, offer_id=ids[3], source_channel_id=-10077003, user_tg_id=2005, worker_price_uah=0,
                created_at=NOW-timedelta(minutes=3), invited_by_link="https://t.me/+Rate3"),
            db.Lead(worker_id=other_id, offer_id=ids[0], source_channel_id=-10077000, user_tg_id=2006, worker_price_uah=175,
                created_at=NOW-timedelta(minutes=3), invited_by_link="https://t.me/+Other"),
            db.Lead(worker_id=rejected_id, offer_id=ids[0], source_channel_id=-10077000, user_tg_id=2007, worker_price_uah=100,
                created_at=NOW-timedelta(minutes=3), invited_by_link="https://t.me/+Rejected"),
        ])
    stop(ids[2])
    return wid, other_id, rejected_id, ids


async def checks():
    wid, other_id, rejected_id, ids = seed()
    closed_before = frozen_values(ids[2])
    with db.session() as s:
        lead_facts = [(row.id, row.user_tg_id, row.worker_id, row.offer_id, row.created_at, row.invited_by_link)
                      for row in s.scalars(select(db.Lead).order_by(db.Lead.id))]
    app._offer_links_snapshot_cache[(wid, ids[0])] = {"old": True}
    app._offer_stats_panel_cache[("test", ids[0])] = {"old": True}
    state = SimpleNamespace(get_data=AsyncMock(return_value={"worker_rate_wid": wid,
                            "worker_rate_basis": "join_request"}), clear=AsyncMock())
    message = SimpleNamespace(text="2.50", from_user=ACTOR, answer=AsyncMock())
    await app.adm_worker_rate_save(message, state)
    assert state.clear.await_count == 1
    assert "Пересчитано заявок" in message.answer.call_args.args[0]
    assert (wid, ids[0]) not in app._offer_links_snapshot_cache
    assert ("test", ids[0]) not in app._offer_stats_panel_cache
    with db.session() as s:
        prices = dict(s.execute(select(db.Lead.user_tg_id, db.Lead.worker_price_uah)).all())
        assert prices == {2001:250, 2002:250, 2003:250, 2004:125, 2005:0, 2006:175, 2007:100}, prices
        assert lead_facts == [(row.id, row.user_tg_id, row.worker_id, row.offer_id, row.created_at, row.invited_by_link)
                             for row in s.scalars(select(db.Lead).order_by(db.Lead.id))]
        pricing = get_worker_effective_pricing_by_offer(s, wid)
        assert pricing[ids[0]]["amount_cents"] == 500
        assert pricing[ids[1]]["amount_cents"] == 250
        assert pricing[ids[2]]["amount_cents"] == 125
        assert pricing[ids[0]]["single_rate_cents"] == 250
        assert get_worker_profile_snapshot(s, wid, balance_resolver=lambda *_: 0)["earned_by_leads_cents"] == 875
        totals = get_effective_pricing_by_pair(s)
        assert totals[(wid, ids[0])]["amount_cents"] == 500
        assert s.get(db.Worker, other_id).fixed_price_uah is None
        assert s.get(db.Worker, wid).fixed_price_uah == 250
    assert frozen_values(ids[2]) == closed_before
    assert app._process_lead_sync(-10077000, "https://t.me/+Rate0", "Rate0", 2001, NOW)[:2] == (None, None)
    assert app._process_lead_sync(-10077000, "https://t.me/+Rate0", "Rate0", 2010, NOW)[:2] == (ids[0], wid)

    # A project with no previous leads still uses the personal rate for its first lead.
    assert app._process_lead_sync(-10077004, "https://t.me/+Rate4", "Rate4", 2011, NOW)[:2] == (ids[4], wid)
    result = set_rate(wid, 300)
    assert result["repriced_leads"] == 5
    assert set_rate(wid, 300)["repriced_leads"] == 0, "Same-price save is idempotent"
    assert frozen_values(ids[2]) == closed_before

    # Rollback restores both the personal setting and every open lead price.
    with db.session() as s:
        app._set_worker_request_rate_tx(s, s.get(db.Worker, wid), 777)
        s.rollback()
    with db.session() as s:
        assert s.get(db.Worker, wid).fixed_price_uah == 300
        assert list(s.scalars(select(db.Lead.worker_price_uah).where(db.Lead.offer_id == ids[0], db.Lead.worker_id == wid))) == [300]*3

    # Zero is a legitimate personal rate; subscriber rate changes do not reprice requests.
    assert set_rate(wid, 0)["repriced_leads"] == 5
    with db.session() as s:
        assert get_worker_effective_pricing_by_offer(s, wid)[ids[0]]["amount_cents"] == 0
        app._save_worker_rate_tx(s, s.get(db.Worker, wid), "subscriber", 600, ACTOR)
        s.commit()
    with db.session() as s:
        assert s.get(db.Worker, wid).fixed_price_uah == 0
        assert s.scalar(select(db.Lead.worker_price_uah).where(db.Lead.user_tg_id == 2001)) == 0

    # Reapproval with a personal price follows exactly the same open-project rule.
    approval_state = SimpleNamespace(get_data=AsyncMock(return_value={"approval_rate_tg_id":1003,
        "approval_rate_expected_state":"rejected"}), clear=AsyncMock())
    with patch.object(app, "_deliver_worker_notification", AsyncMock()), \
         patch.object(app, "_reset_main_menu_panel", AsyncMock()):
        await app.approve_with_rate_save(SimpleNamespace(text="4", from_user=ACTOR, answer=AsyncMock()), approval_state)
    with db.session() as s:
        assert s.get(db.Worker, rejected_id).is_approved
        assert s.scalar(select(db.Lead.worker_price_uah).where(db.Lead.user_tg_id == 2007)) == 400

    set_rate(wid, 350)
    stop(ids[0])
    first_closed = frozen_values(ids[0])
    assert first_closed[:2] == (3, 1050), first_closed
    set_rate(wid, 500)
    assert frozen_values(ids[0]) == first_closed
    assert frozen_values(ids[2]) == closed_before
    with db.session() as s:
        assert s.scalar(select(db.Lead.worker_price_uah).where(db.Lead.user_tg_id == 2001)) == 350
        assert s.scalar(select(db.Lead.worker_price_uah).where(db.Lead.user_tg_id == 2003)) == 500
        assert app._calculate_worker_balance(s, wid) == 1175
        assert app._calculate_pending_payout_breakdown_cents(s, wid, {ids[0], ids[2]})["total_cents"] == 1175
        payment, error = app._build_admin_worker_manual_paid_multi_snapshot(s, wid, [ids[0], ids[2]])
        assert not error and payment
        assert sum(int(item["project_cents"]) for item in payment["items"]) == 1175

    # PostgreSQL: exercise the actual ordering between repricing and stop.
    if db.engine.dialect.name == "postgresql":
        concurrency(wid, ids[1], 650, stop_first=False)
        concurrency(wid, ids[4], 900, stop_first=True)
    print("OK: open-only personal rate repricing, worker isolation, totals, finalization, payout and rollback")


def concurrency(worker_id, offer_id, new_rate, *, stop_first):
    started, release = threading.Event(), threading.Event()
    errors = []
    with db.session() as s:
        old_price = s.scalar(select(db.Lead.worker_price_uah).where(db.Lead.offer_id==offer_id, db.Lead.worker_id==worker_id))

    def first():
        try:
            with db.session() as s, s.begin():
                if stop_first:
                    offer = s.scalar(select(db.Offer).where(db.Offer.id==offer_id).with_for_update())
                    offer.is_open = False; offer.stop_at = NOW
                    s.flush(); app._freeze_offer_worker_finals(s, offer_id)
                else:
                    app._set_worker_request_rate_tx(s, s.get(db.Worker, worker_id), new_rate)
                    s.flush()
                started.set()
                assert release.wait(5)
        except BaseException as exc:
            errors.append(exc); started.set()

    def second():
        try:
            if stop_first:
                set_rate(worker_id, new_rate)
            else:
                stop(offer_id)
        except BaseException as exc:
            errors.append(exc)

    leader = threading.Thread(target=first)
    follower = threading.Thread(target=second)
    leader.start()
    assert started.wait(5)
    follower.start()
    follower.join(0.15)
    assert follower.is_alive(), "The competing transaction must wait for the offer lock"
    release.set()
    leader.join(5); follower.join(5)
    assert not leader.is_alive() and not follower.is_alive() and not errors, errors
    with db.session() as s:
        prices = list(s.scalars(select(db.OfferWorkerFinalLead.worker_price_uah)
            .where(db.OfferWorkerFinalLead.offer_id==offer_id, db.OfferWorkerFinalLead.worker_id==worker_id)))
    assert prices and set(prices) == {old_price if stop_first else new_rate}, prices


try:
    asyncio.run(checks())
finally:
    db.engine.dispose()
    asyncio.run(db.async_engine.dispose())
    scratch.cleanup()
