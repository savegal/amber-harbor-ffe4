"""Offline checks for parallel traffic tools, legacy data and private payout links."""
import asyncio
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from aiogram.exceptions import TelegramForbiddenError
from sqlalchemy import create_engine, event, inspect, select
from sqlalchemy.schema import CreateTable

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
scratch = TemporaryDirectory(ignore_cleanup_errors=True)
os.environ.update(PROXIMA_DISABLE_DOTENV="true", DATABASE_URL=f"sqlite:///{scratch.name}/checks.db",
                  APP_ENV="development", ADMIN_IDS="999", BOT_TOKEN="123456:TESTTOKEN")

import app
import db
import transition_runtime as tr
from funnel_models import Funnel, FunnelBot, FunnelViewer, bot_funnel, worker_funnels
from funnel_service import save_identity, route, report, trusted_bot_urls
from funnel_hub_ui import worker_card, mutate_worker, owner_mutate
from funnel_runner import allocation_work, desired_bots
from offer_tool_links import assignment, assigned_link, TRANSITION


def check_upgrade():
    # Create the historical single-binding schema, with real dependent rows.
    legacy = create_engine(f"sqlite:///{scratch.name}/upgrade.db")
    with patch.object(db, "engine", legacy):
        with legacy.begin() as con:
            ddl = str(CreateTable(db.TransitionChannel.__table__).compile(con))
            ddl = ddl.replace("PRIMARY KEY AUTOINCREMENT", "PRIMARY KEY")
            ddl = ddl.replace("FOREIGN KEY(worker_id)", "CONSTRAINT uq_transition_channel_worker "
                              "UNIQUE (worker_id), FOREIGN KEY(worker_id)")
            con.exec_driver_sql(ddl)
        db.Base.metadata.create_all(legacy)
        from sqlalchemy.orm import Session
        with Session(legacy) as s, s.begin():
            s.add(db.Worker(id=1, tg_id=1, display_name="legacy"))
            s.flush()
            s.add(db.TransitionChannel(id=11, worker_id=1, channel_id=-1001, message_id=4))
            s.flush()
            s.add(db.TransitionPostCandidate(transition_id=11, message_id=9, snapshot_json="{}",
                                              content_fingerprint="old"))
        db._migrate_multiple_transitions()
        db._migrate_multiple_transitions()
        with legacy.connect() as con:
            assert con.exec_driver_sql("PRAGMA foreign_keys").scalar() == 1
            assert con.exec_driver_sql("PRAGMA foreign_key_check").first() is None
            assert con.exec_driver_sql("SELECT transition_id FROM transition_post_candidates").scalar() == 11
            assert any(i["column_names"] == ["worker_id", "channel_id"] for i in
                       inspect(con).get_indexes("transition_channels"))
    legacy.dispose()


def query_count(fn):
    calls = []

    def count(_conn, _cursor, sql, *_):
        if sql.lstrip().upper().startswith("SELECT"):
            calls.append(1)

    event.listen(db.engine, "before_cursor_execute", count)
    try:
        return fn(), len(calls)
    finally:
        event.remove(db.engine, "before_cursor_execute", count)


def check_funnel_analytics(wid, other, links):
    from funnel_models import FunnelExposure
    from funnel_dialog import admin_action
    from funnel_service import cohort_metrics, _today_kyiv
    from funnel_hub_ui import owner_view
    from hub_navigation import family, readable

    today = _today_kyiv().astimezone(timezone.utc)
    with db.session() as s, s.begin():
        identity = s.get(FunnelBot, 8002)
        identity.status = "online"
        generation = bot_funnel(s, identity).generation
        person = s.get(FunnelViewer, (8002, 321, False))
        person.entered_at = person.finished_at = person.started_at = today
        s.add_all([
            FunnelViewer(bot_id=8002, user_id=322, test=False, started_at=today),
            FunnelViewer(bot_id=8002, user_id=323, test=True, started_at=today, finished_at=today),
            FunnelViewer(bot_id=8002, user_id=324, test=False, started_at=today - timedelta(seconds=1)),
            FunnelExposure(bot_id=8002, user_id=321, link_id=links[1].id, shown_at=today, confirmed_at=today),
            FunnelExposure(bot_id=8002, user_id=321, link_id=links[3].id, shown_at=today),
        ])
        s.flush()
        metrics, calls = query_count(lambda: cohort_metrics(s, wid, [8001, 8002], 1))
        data = metrics[8002]
        assert calls == 1 and data.starts == 2 and data.entered == data.finished == data.shown == data.confirmed == 1
        assert data.share(data.confirmed) == "50,0%" and 8001 not in metrics
        assert not cohort_metrics(s, other, [8002], 7)
        totals, calls = query_count(lambda: report(s, wid, bot_id=8002))
        assert totals["Запустили"] == [2, 3, 3] and calls == 4, (calls, totals)
        print(f"Funnel report: {calls} SELECTs")
    _, card, markup = worker_card(7001, "home:b:8002")
    assert "<code>https://t.me/second_bot</code>" in card
    assert not any(b.copy_text for row in markup.inline_keyboard for b in row)
    assert "50,0%" in worker_card(7001, "conversion:1:b:8002")[1]
    assert "50,0%" in worker_card(7001, "compare:1:0")[1]
    assert "50,0%" in owner_view("analytics:1:0")[0]
    assert "50,0%" not in worker_card(7002, "conversion:1:b:8002")[1]
    assert "50,0%" in admin_action(8002, generation, 7001, ["stats", "1"]).text
    assert admin_action(8002, generation, 7002, ["stats", "1"]).alert
    for view in ("conversion:1", "days:30:2", "stats", "home"):
        for row in worker_card(7001, view + ":b:8002")[2].inline_keyboard:
            for button in row:
                assert len((button.callback_data or "").encode()) <= 64
    assert readable("fb:days:30:2:b:8002") and readable("transition:menu:id:12")
    assert not readable("fb:pause:1:b:8002") and not readable("transition:unlink:12")
    assert family("fb:days:7:b:8002") == family("fb:days:30:1:b:8002") != family("fb:days:7:b:8001")


def check_scale():
    from offer_tool_links import channel_routes, transition_offer, transition_selection_key
    from transition_posts import link_fingerprint

    with db.session() as s, s.begin():
        w = db.Worker(tg_id=7800, display_name="Load", is_approved=True)
        s.add(w)
        s.flush()
        offer = s.scalar(select(db.Offer).where(db.Offer.is_open.is_(True)).order_by(db.Offer.id))
        s.add(db.LinkPermission(worker_id=w.id, offer_id=offer.id, max_links=300))
        links, items = [], []
        for i in range(300):
            code = f"batch{i}"
            link = db.WorkerOfferLink(worker_id=w.id, offer_id=offer.id, invite_link=f"https://t.me/+{code}",
                                      invite_code=code, link_name=code, expected_join_mode="approval_required")
            ch = db.TransitionChannel(worker_id=w.id, channel_id=-30500-i, message_id=3,
                                      current_source_url=f"https://t.me/joinchat/{code}", current_offer_id=offer.id)
            links.append(link)
            items.append(ch)
            s.add_all([link, ch])
        s.flush()
        for ch, link in zip(items, links):
            ch.current_link_id = link.id
        s.add(db.Setting(key=transition_selection_key(items[0].id), value=f"1:{offer.id}:{links[0].id}"))
        s.flush()
        for n in (1, 100, 300):
            slots = {f"transition:{ch.id}": ch for ch in items[:n]}
            (assigned, _, _, _), calls = query_count(lambda: assignment(s, w.id, offer, slots))
            assert len(assigned) == n and all(assigned[key].id == ch.current_link_id for key, ch in slots.items())
            assert calls <= (6 if n <= 100 else 8), calls
            print(f"Assignment: {n} channels, {calls} SELECTs")
        s.add(db.TransitionLinkHistory(worker_id=s.scalar(select(db.Worker.id).where(db.Worker.tg_id == 7001)),
                                      invite_link=links[1].invite_link, link_fingerprint=link_fingerprint(links[1].invite_link)))
        s.flush()
        routes = channel_routes(s, items[:3])
        assert routes[items[1].id][0] is None and routes[items[1].id][2] == (True, None, None)
        for ch in items[:3]:
            assert routes[ch.id][0] == transition_offer(s, ch)


async def check_busy_queue():
    with patch.object(app, "_drain_spooled_transition_posts"), patch.object(app, "_recover_current_transition_jobs"), \
            patch.object(app, "_process_due_transition_jobs", AsyncMock(side_effect=[10, asyncio.CancelledError()])), \
            patch.object(app, "_due_transition_access_check_id", return_value=11), \
            patch.object(app, "_refresh_transition_access", AsyncMock(return_value=(True, True, ""))) as check, \
            patch.object(app, "monotonic", return_value=100000):
        try:
            await app._transition_job_dispatcher()
        except asyncio.CancelledError:
            pass
        check.assert_awaited_once()


def check_tools():
    now = datetime.now(timezone.utc)
    with db.session() as s, s.begin():
        w = db.Worker(tg_id=7001, display_name="One", is_approved=True)
        other = db.Worker(tg_id=7002, display_name="Two", is_approved=True)
        s.add_all([w, other, db.Worker(tg_id=999, display_name="Admin", is_approved=True)])
        s.flush()
        wid = w.id
        a, b = [db.Offer(title=title, description="", channel_id=cid, price_uah=120, is_open=True,
                         start_at=now) for title, cid in [("Alpha", -101), ("Beta", -102)]]
        s.add_all([a, b])
        s.flush()
        links = []
        for i, offer in enumerate([a, b, a, b]):
            link = db.WorkerOfferLink(worker_id=wid, offer_id=offer.id, invite_link=f"https://t.me/+demo{i}",
                                      invite_code=f"demo{i}", link_name=f"Link {i}", is_active=True,
                                      expected_join_mode="approval_required", observed_join_mode="approval_required")
            s.add(link)
            s.flush()
            links.append(link)
        channels = []
        for i in range(2):
            ch = tr.save_binding_tx(s, worker_id=wid, channel_id=-10030-i, channel_title=f"Channel {i}",
                                    channel_username=f"demo_{i}", message_id=8,
                                    snapshot={"kind": "text", "text": links[i].invite_link, "entities": []})
            ch.current_link_id, ch.current_offer_id = links[i].id, links[i].offer_id
            ch.current_source_url = links[i].invite_link
            channels.append(ch)
        assert channels[0].id != channels[1].id
    assert not save_identity(7001, 8001, "first_bot", "test", 0)
    assert not save_identity(7001, 8002, "second_bot", "test", 0, add=True)
    assert save_identity(7001, 8001, "first_bot", "test", 0, add=True)
    assert save_identity(7002, 8001, "first_bot", "test", 0, add=True)
    assert set(desired_bots()) == {8001, 8002}
    assert not mutate_worker(7002, "pause:1:b:8002")
    assert not mutate_worker(7001, "pause:1")
    for i in range(2):
        assert mutate_worker(7001, f"use:{links[i].id}:b:{8001+i}")
    with db.session() as s, s.begin():
        for i, f in enumerate(worker_funnels(s, wid)):
            assert f.bot_id == 8001+i and route(s, f)[1].id == links[i].id
            assert assigned_link(s, wid, s.get(db.Offer, links[i].offer_id), TRANSITION,
                                 transition_id=channels[i].id).id == links[i].id
        assert len(trusted_bot_urls(s, wid, ["https://t.me/first_bot", "https://t.me/second_bot"])) == 2
        s.add(FunnelViewer(bot_id=8002, user_id=321, test=False, started_at=now))
        s.flush()
        assert report(s, wid, bot_id=8001)["Запустили"][-1] == 0
        assert report(s, wid, bot_id=8002)["Запустили"][-1] == 1
    check_funnel_analytics(wid, other.id, links)
    assert mutate_worker(7001, "pause:1:b:8002")
    assert "Для трафика" not in worker_card(7001, "home:b:8002")[1]
    with db.session() as s:
        assert not bot_funnel(s, s.get(FunnelBot, 8001)).paused
    assert mutate_worker(7001, "pause:0:b:8002")
    menu = worker_card(7001, "home")[2].inline_keyboard
    assert {menu[i][0].callback_data for i in range(2)} == {"fb:home:b:8001", "fb:home:b:8002"}
    assert "Beta" in worker_card(7001, "home:b:8002")[1]
    assert len(app._transition_list(wid, 0, True, "profile")[1].inline_keyboard) == 4
    second = channels[1]
    assert not tr.choose_transition_destination(other.id, second.id, second.version, link_id=links[0].id)
    assert tr.choose_transition_destination(wid, second.id, second.version, link_id=links[0].id)
    assert not tr.choose_transition_destination(wid, second.id, second.version, link_id=links[1].id)
    assert tr.worker_transition_summary(wid, channels[0].id)["current_offer_title"] == "Alpha"
    with db.session() as s, s.begin():
        s.get(db.Offer, b.id).is_open = False
        s.flush()
        assigned = assignment(s, wid, s.get(db.Offer, a.id))[0]
        assert len(assigned) == 4 and {row.offer_id for row in assigned.values()} == {a.id}, assigned
        assert len({row.id for row in assigned.values()}) == 1
        s.add(db.LinkPermission(worker_id=wid, offer_id=a.id, max_links=2))
        s.flush()
        assert len({row.id for row in assignment(s, wid, s.get(db.Offer, a.id))[0].values()}) == 2
    assert tr.unlink_transition(wid, expected_transition_id=second.id, expected_version=second.version+1)
    assert tr.worker_transition_summary(wid)["id"] == channels[0].id
    owner_mutate(f"access:{wid}:0")
    assert not desired_bots()
    owner_mutate(f"access:{wid}:1")
    assert set(desired_bots()) == {8001, 8002}
    assert mutate_worker(7001, "detach:2:b:8002")
    assert set(desired_bots()) == {8001}
    assert "выбор ссылки" in worker_card(7001, "offers:b:8001")[1]
    return wid, a.id


def check_funnel_configuration(wid, previous_offer_id):
    from funnel_dialog import admin_action, viewer_action
    from funnel_service import check_worker_routes, default_config

    assert save_identity(7001, 8003, "template_bot", "test", 0, add=True) is None
    with db.session() as s, s.begin():
        offer = db.Offer(title="Новый оффер", description="", channel_id=-1051,
                         price_uah=150, is_open=True, start_at=datetime.now(timezone.utc))
        s.add(offer)
        s.flush()
        offer_id = offer.id
    target = f"target:{offer_id}:b:8003"
    assert not mutate_worker(7002, target)
    assert mutate_worker(7001, target)
    with db.session() as s:
        first, new = worker_funnels(s, wid)[0], bot_funnel(s, s.get(FunnelBot, 8003))
        assert route(s, first)[0].id == previous_offer_id
        assert route(s, new) == (s.get(db.Offer, offer_id), None)
        generation, version = new.generation, new.config_version
        first_generation, first_version = first.generation, first.config_version
    assert (wid, offer_id, True) in allocation_work()[0]
    assert "ждём ссылку" in worker_card(7001, "home:b:8003")[1]

    origin_text = "Сценарий первого бота"
    assert "Сохранено" in admin_action(8001, first_generation, 7001, ["intro"],
                                     expected=first_version, value=origin_text).text
    assert "Сохранено" in admin_action(8001, first_generation, 7001, ["offer_button"],
                                     expected=first_version + 1, value="Начать участие").text
    assert "Сохранено" in admin_action(8001, first_generation, 7001, ["verify_button"],
                                     expected=first_version + 2, value="Проверить заявку").text
    saved = admin_action(8001, first_generation, 7001, ["save_template"], expected=first_version + 3)
    assert "Шаблон сохранён" in saved.text
    confirm = admin_action(8003, generation, 7001, ["apply_template_confirm"])
    _, action, signature, _, raw_version = confirm.markup.inline_keyboard[0][0].callback_data.split(":")
    assert int(raw_version) == version
    assert "Шаблон изменился" in admin_action(8003, generation, 7001, [action, "stale"], expected=version).text
    assert "Шаблон применён" in admin_action(8003, generation, 7001, [action, signature], expected=version).text
    assert "изменились" in admin_action(8003, generation, 7001, [action, signature], expected=version).text

    with db.session() as s, s.begin():
        link = db.WorkerOfferLink(worker_id=wid, offer_id=offer_id, invite_link="https://t.me/+new_tool",
                                  invite_code="new_tool", link_name="New route", is_active=True,
                                  expected_join_mode="approval_required")
        s.add(link)
        s.flush()
        link_id = link.id
        first = s.get(Funnel, wid)
        assert first.config["intro"] == origin_text
        first.config = {**first.config, "intro": "Текущая версия первого бота"}
        new = bot_funnel(s, s.get(FunnelBot, 8003))
        assert new.config["intro"] == origin_text and route(s, new)[1].id == link_id
        new.config = {**new.config, "stages": []}
    screen = viewer_action(8003, generation, 7001, 1, "start", test=True)
    assert origin_text in screen.text
    assert [row[0].text for row in screen.markup.inline_keyboard] == ["Начать участие", "Проверить заявку"]
    assert "Сохранено" in admin_action(8003, generation, 7001, ["offer_button"],
                                     expected=version + 1, value="-").text
    assert save_identity(7001, 8004, "updated_primary", "test", first_generation, target_bot_id=8001) is None
    with db.session() as s, s.begin():
        assert s.get(Funnel, wid).config["intro"] == "Текущая версия первого бота"
        assert default_config()["offer_button"] == ""
        s.get(db.Offer, offer_id).is_open = False
    check_worker_routes(wid)
    with db.session() as s, s.begin():
        offer = s.get(db.Offer, offer_id)
        offer.is_open = True
        s.flush()
        new = bot_funnel(s, s.get(FunnelBot, 8003))
        assert route(s, new)[0].id == previous_offer_id
        offer.is_open = False


async def check_panels(wid, offer_id):
    from check_optional_payout_wallet import Callback
    from hub_workspace import tool_statuses
    with db.session() as s:
        worker = s.get(db.Worker, wid)
    assert tool_statuses(worker)
    with patch.object(app, "edit_panel", AsyncMock()) as edit, patch.object(
            app, "async_get_or_create_worker", AsyncMock(return_value=worker)):
        for count in (0, 1, 2, 9):
            with db.session() as s, s.begin():
                offers = list(s.scalars(select(db.Offer).order_by(db.Offer.id)))
                for index, offer in enumerate(offers):
                    offer.is_open = index < count
                for index in range(len(offers), count):
                    s.add(db.Offer(title=f"Long name {index} " + "X" * 75, channel_id=-5000-index, price_uah=50,
                                   start_at=datetime.now(timezone.utc), is_open=True, description=""))
            _, menu = app._main_menu_view(worker)
            routes = [button.callback_data for row in menu.inline_keyboard for button in row]
            assert routes[0] == (f"offer_open:{offer_id}:from:menu" if count == 1 else "offers"), routes
            assert "transition:menu:traffic" in routes and "hub:links" in routes
            assert "hub:funds" in routes
            await app.cb_offers(Callback("offers:page:99", 7001))
            text, markup = edit.call_args.args[2:4]
            buttons = [btn for row in markup.inline_keyboard for btn in row]
            assert all(len((btn.callback_data or "").encode()) <= 64 for btn in buttons)
            cards = [btn for btn in buttons if (btn.callback_data or "").startswith("offer_open:")]
            assert len(cards) == (3 if count == 9 else count)
            if count:
                assert any(btn.text.startswith("✓") for btn in cards), text
            if count == 9:
                assert "2 из 2" in text
    funds = Callback("hub:funds", 7001)
    with patch.object(app, "edit_panel", AsyncMock()) as edit, patch.object(
            app, "_load_hub_worker", return_value=worker), patch.object(app, "_pause_hub_form", AsyncMock()):
        from check_optional_payout_wallet import State
        await app.cb_hub_funds(funds, State())
        text, markup = edit.call_args.args[2:4]
        assert "На проверке" in text and "по всем доступным проектам" in text
        assert any(button.callback_data == "payout:funds" for row in markup.inline_keyboard for button in row)
    await db.async_engine.dispose()


async def check_payment(wid, offer_id):
    from check_optional_payout_wallet import Callback, State, WALLET
    for bad in ["https://", "ftp://example.org/pay", "https://user@test.com/a", "https://x.y/a b", "javascript:x"]:
        assert not app._payout_url(bad)
    assert app._payout_url("https://payment.example/?receipt=demo")
    for idx, case in enumerate(("ok", "saved", "failed", "stale", "unknown", "duplicate", "compare_after_send")):
        with db.session() as s, s.begin():
            pay = db.Payment(worker_id=wid, amount_uah=120, usdt_trc20=WALLET if case == "saved" else "",
                             payout_network="trc20" if case == "saved" else "external")
            s.add(pay)
            s.flush()
            pid = pay.id
            s.add(db.PaymentItem(payment_id=pid, offer_id=offer_id, leads_count=1, price_uah=120, subtotal_uah=120))
        cb, state = Callback(f"plk:{pid}"), State()
        cb.model_copy = lambda **kw: cb
        cb.bot = SimpleNamespace(send_message=AsyncMock(return_value=SimpleNamespace(message_id=23)))
        url = f"https://t.me/CryptoBot?start=mock_{0 if case == 'duplicate' else idx}"
        msg = SimpleNamespace(from_user=cb.from_user, text=url, delete=AsyncMock(), answer=AsyncMock())
        with patch.object(app, "edit_panel", AsyncMock()) as edit:
            await app.adm_payment_detail(Callback(f"adm_payment_detail:{pid}"))
            assert any((btn.callback_data or "").startswith(f"plk:{pid}") for row in
                       edit.call_args.args[3].inline_keyboard for btn in row)
        with patch.object(app, "edit_panel", AsyncMock()), patch.object(app, "adm_payment_detail", AsyncMock()):
            await app.payment_link_start(cb, state)
            assert state.current_state == app.PaymentLinkForm.waiting, cb.answers
            await app.payment_link_preview(msg, state)
            assert url in msg.answer.call_args.args[0] and not cb.bot.send_message.called
            cb.data = msg.answer.call_args.kwargs["reply_markup"].inline_keyboard[0][0].callback_data
            old = dict(state.data)
            if case == "stale":
                with db.session() as s, s.begin():
                    s.get(db.Payment, pid).amount_uah += 1
            if case == "failed":
                cb.bot.send_message.side_effect = TelegramForbiddenError(method=None, message="blocked")
            if case == "unknown":
                cb.bot.send_message.side_effect = TimeoutError()
            if case == "compare_after_send":
                async def change_amount(**kwargs):
                    with db.session() as s, s.begin():
                        s.get(db.Payment, pid).amount_uah += 1
                    return SimpleNamespace(message_id=24)

                cb.bot.send_message.side_effect = change_amount
            await app.payment_link_send(cb, state)
            await app.payment_link_send(cb, State(old))
            assert cb.bot.send_message.call_count == (0 if case in {"duplicate", "stale"} else 1), (case, cb.answers)
            with db.session() as s:
                paid = s.get(db.Payment, pid)
                if case in {"ok", "saved"}:
                    assert paid.status == "paid" and paid.payout_network == "link", cb.answers
                    sent = cb.bot.send_message.call_args.kwargs
                    assert sent["chat_id"] == 7001 and sent["reply_markup"].inline_keyboard[0][0].url == url
                    assert "по ссылке" in app._payment_wallet_lines(paid)[0]
                    assert s.get(db.PaymentLinkDelivery, pid).message_id == 23
                else:
                    assert paid.status == "pending"
                    if case == "failed":
                        assert s.get(db.PaymentLinkDelivery, pid) is None
                        assert state.current_state == app.PaymentLinkForm.waiting
                        assert not state.data.get("link_url") and not state.data.get("link_token")
                    if case == "unknown":
                        assert s.get(db.PaymentLinkDelivery, pid).status == "unknown"
                    if case == "compare_after_send":
                        attempt = s.get(db.PaymentLinkDelivery, pid)
                        assert (attempt.status, attempt.message_id) == ("sent", 24)
                assert all(url not in str(row.context_json) for row in s.scalars(select(db.AdminActionConfirmation)))
            if case == "failed":
                cb.bot.send_message.side_effect = None
                await app.payment_link_preview(msg, state)
                cb.data = msg.answer.call_args.kwargs["reply_markup"].inline_keyboard[0][0].callback_data
                await app.payment_link_send(cb, state)
                with db.session() as s:
                    assert s.get(db.Payment, pid).payout_network == "link"


async def check_payment_link_reconciliation(worker_id):
    from check_optional_payout_wallet import Callback, WALLET

    def new_payment():
        with db.session() as s, s.begin():
            offer = db.Offer(title="Delivery recovery", channel_id=-100918, description="", is_open=False)
            pay = db.Payment(worker_id=worker_id, amount_uah=140, usdt_trc20=WALLET, payout_network="trc20")
            s.add_all([offer, pay])
            s.flush()
            s.add_all([
                db.PaymentItem(payment_id=pay.id, offer_id=offer.id, leads_count=1, price_uah=120, subtotal_uah=120),
                db.FinancialAdjustment(worker_id=worker_id, offer_id=offer.id, amount_uah=20,
                                       kind="accounting_correction", taken=1, payment_id=pay.id),
                db.PaymentProjectClaim(worker_id=worker_id, offer_id=offer.id, payment_id=pay.id),
            ])
            return pay.id, offer.id

    def reserve(payment_id, status, fingerprint):
        with db.session() as s, s.begin():
            s.add(db.PaymentLinkDelivery(
                payment_id=payment_id, admin_id=999, status=status, url_hash=fingerprint * 64,
                message_id=42 if status == "sent" else None,
            ))

    def callbacks(markup):
        return [btn.callback_data for row in markup.inline_keyboard for btn in row if btn.callback_data]

    with (patch.object(app, "edit_panel", AsyncMock()) as edit,
          patch.object(app, "_deliver_worker_notification", AsyncMock())):
        pid, offer_id = new_payment()
        await app.cb_pay_select_wallet(Callback(f"pay_wallet:{pid}:trc20"))
        old_token = callbacks(edit.await_args.args[3])[0]
        assert old_token.startswith("pcf:")
        reserve(pid, "sent", "d")
        await app.adm_payment_detail(Callback(f"adm_payment_detail:{pid}"))
        buttons = callbacks(edit.await_args.args[3])
        assert any(route.startswith("pay_approve:") for route in buttons)
        assert not any(route.startswith(("plk:", "adm_payment_detail_reject:", "padc:")) for route in buttons)
        declined = Callback(f"pay_decline:{pid}:details")
        await app.cb_pay_decline(declined)
        assert declined.answers[-1][1]["show_alert"]
        await app.cb_pay_decline(Callback(f"pay_decline:{pid}:link_unusable"))
        with db.session() as s:
            aid = s.scalar(select(db.FinancialAdjustment.id).where(db.FinancialAdjustment.payment_id == pid))
        await app.adm_payment_adjustment_delete_apply(Callback(f"pada:{pid}:{aid}"))
        try:
            with db.session() as s, s.begin():
                app._delete_offer_fully_tx(s, offer_id)
        except ValueError as exc:
            assert f"#{pid}" in str(exc)
        else:
            raise AssertionError("Deleting the offer discarded evidence of payment link delivery")
        await app.cb_pay_ok(Callback(old_token))
        with db.session() as s:
            assert s.get(db.Payment, pid).status == "pending"
            assert s.get(db.PaymentLinkDelivery, pid).status == "sent"
            assert s.get(db.FinancialAdjustment, aid) is not None
            assert s.scalar(select(db.PaymentProjectClaim.id).where(db.PaymentProjectClaim.payment_id == pid))

        await app.cb_pay_approve_confirmation(Callback(f"pay_approve:{pid}"))
        assert "ранее отправленной ссылке" in edit.await_args.args[2]
        pay_route = callbacks(edit.await_args.args[3])[0]
        await app.cb_pay_ok(Callback(pay_route))
        with db.session() as s:
            payment = s.get(db.Payment, pid)
            assert (payment.status, payment.payout_network, payment.usdt_trc20) == ("paid", "link", "")
            assert s.get(db.PaymentLinkDelivery, pid).message_id == 42

        unknown, _ = new_payment()
        reserve(unknown, "unknown", "e")
        await app.cb_pay_decline(Callback(f"pay_decline:{unknown}"))
        with db.session() as s:
            assert s.get(db.Payment, unknown).status == "pending"
        await app.adm_payment_detail(Callback(f"adm_payment_detail_reject:{unknown}"))
        confirm = next(route for route in callbacks(edit.await_args.args[3]) if route.endswith(":link_unusable"))
        await app.cb_pay_decline(Callback(confirm))
        with db.session() as s:
            assert s.get(db.Payment, unknown).status == "declined"
            assert s.get(db.PaymentLinkDelivery, unknown).status == "cancelled"
            assert not s.scalar(select(db.PaymentProjectClaim.id).where(db.PaymentProjectClaim.payment_id == unknown))

        inflight, _ = new_payment()
        reserve(inflight, "sending", "f")
        await app.cb_pay_decline(Callback(f"pay_decline:{inflight}:link_unusable"))
        with db.session() as s:
            assert s.get(db.Payment, inflight).status == "pending"
            assert s.get(db.PaymentLinkDelivery, inflight).status == "sending"


if __name__ == "__main__":
    import atexit
    atexit.register(db.engine.dispose)
    db.ensure_schema()
    check_upgrade()
    args = check_tools()
    check_funnel_configuration(*args)
    asyncio.run(check_panels(*args))
    asyncio.run(check_payment(*args))
    asyncio.run(check_payment_link_reconciliation(args[0]))
    check_scale()
    asyncio.run(check_busy_queue())
    print("PASS: migration, multiple tools, offer selection, isolated reporting, payout delivery and races")
