"""Verify Proxima Hub navigation menus, offer shortcut, bottom keyboards, and Soft admin bridge."""
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import os
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.base import StorageKey
from aiogram.types import Chat, Update, User
from sqlalchemy import event, select

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _flat_cbs(markup) -> list[tuple[str, str]]:
    return [
        (btn.text, btn.callback_data)
        for row in markup.inline_keyboard
        for btn in row
    ]


def _check_home_snapshot_during_offer_close(app, db) -> None:
    class FixedDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            value = datetime(2026, 12, 18, 10, tzinfo=timezone.utc)
            return value.astimezone(tz) if tz is not None else value.replace(tzinfo=None)

    lead_time = FixedDateTime.now(timezone.utc) - timedelta(minutes=5)
    with db.session() as seed:
        worker = db.Worker(tg_id=10007, is_approved=True)
        offer = db.Offer(title="Закрытие во время сводки", channel_id=-10010007,
                         price_uah=100, description="", is_open=True)
        seed.add_all([worker, offer])
        seed.flush()
        lead = db.Lead(worker_id=worker.id, offer_id=offer.id, user_tg_id=10008,
                       created_at=lead_time, worker_price_uah=100, invited_by_link="")
        seed.add(lead)
        seed.flush()
        worker_id, offer_id, lead_id = worker.id, offer.id, lead.id
        seed.commit()

    closed = False
    with db.session() as reader:
        @event.listens_for(reader, "do_orm_execute", retval=True)
        def close_after_live_count(context):
            nonlocal closed
            statement = str(context.statement)
            if closed or "AS today_count" not in statement or "FROM leads JOIN offers" not in statement:
                return
            live_result = context.invoke_statement().freeze()
            with db.session() as writer:
                writer.get(db.Offer, offer_id).is_open = False
                writer.add(db.OfferWorkerFinal(offer_id=offer_id, worker_id=worker_id,
                                                raw_leads=1, final_earned_cents=100, snapshot_complete=True))
                writer.add(db.OfferWorkerFinalLead(offer_id=offer_id, worker_id=worker_id,
                                                    source_lead_id=lead_id, user_tg_id=10008,
                                                    worker_price_uah=100, created_at=lead_time))
                writer.commit()
            closed = True
            return live_result()

        with patch.object(app, "session", return_value=reader), patch.object(app, "datetime", FixedDateTime):
            balance, _, today = app._hub_home_snapshot(worker_id)

    assert closed
    assert (today["lead_count"], today["lead_earned_cents"], balance) == (1, 100, 0)
    with patch.object(app, "datetime", FixedDateTime):
        balance, _, refreshed = app._hub_home_snapshot(worker_id)
    assert (refreshed["lead_count"], refreshed["lead_earned_cents"], balance) == (1, 100, 100)


def main() -> int:
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:
        os.environ["PROXIMA_DISABLE_DOTENV"] = "true"
        os.environ["APP_ENV"] = "development"
        os.environ["DATABASE_URL"] = "sqlite:///" + (Path(tmpdir) / "hub_menus.db").as_posix()
        os.environ["BOT_TOKEN"] = "123456:TEST_TOKEN"
        os.environ["ADMIN_IDS"] = "9001"
        os.environ["PROXIMA_HUB_SOFT_URL"] = "http://127.0.0.1:1"
        os.environ["PROXIMA_HUB_INTERNAL_TOKEN"] = "test-internal-hub-token"

        import app
        import db
        import keyboards
        from texts import BTN_HUB_OFFERS, BTN_HUB_TIKTOK

        db.ensure_schema()

        try:
            with db.session() as s, s.begin():
                owner = db.Worker(tg_id=9001, username="owner", display_name="Owner", is_approved=True, is_blocked=False, soft_access=False, last_section="traffic")
                softy = db.Worker(tg_id=5001, username="softy", display_name="Softy", is_approved=True, is_blocked=False, soft_access=True, last_section="traffic")
                tronly = db.Worker(tg_id=5002, username="tronly", display_name="TrOnly", is_approved=True, is_blocked=False, soft_access=False, last_section="traffic")
                ofr = db.Offer(title="OfferHub", channel_id=-100999888, price_uah=100, description="", is_open=True)
                s.add_all([owner, softy, tronly, ofr])
                s.flush()
                offer_id = int(ofr.id)
                s.add_all([
                    db.WorkerOfferLink(offer_id=offer_id, worker_id=int(softy.id), invite_link="https://t.me/+softlink1", link_name="Softy #1", is_active=True),
                    db.WorkerOfferLink(offer_id=offer_id, worker_id=int(tronly.id), invite_link="https://t.me/+trlink1", link_name="TrOnly #1", is_active=True),
                ])

            with db.session() as s:
                owner = s.scalar(select(db.Worker).where(db.Worker.tg_id == 9001))
                softy = s.scalar(select(db.Worker).where(db.Worker.tg_id == 5001))
                tronly = s.scalar(select(db.Worker).where(db.Worker.tg_id == 5002))

                # 1. kb_main shows Soft entry only to owner & soft_access=True
                _, kb_s = app._main_menu_view(softy)
                _, kb_t = app._main_menu_view(tronly)
                _, kb_o = app._main_menu_view(owner)
                assert (BTN_HUB_TIKTOK, "hub:soft") in _flat_cbs(kb_s)
                assert (BTN_HUB_TIKTOK, "hub:soft") in _flat_cbs(kb_o)
                assert all(cb != "hub:soft" for _, cb in _flat_cbs(kb_t))

                # 2. kb_bottom_main_menu formats
                default_rows = [[b.text for b in row] for row in keyboards.kb_bottom_main_menu().keyboard]
                tr_soft_rows = [[b.text for b in row] for row in keyboards.kb_bottom_main_menu(show_soft=True, in_soft=False).keyboard]
                in_soft_rows = [[b.text for b in row] for row in keyboards.kb_bottom_main_menu(show_soft=True, in_soft=True).keyboard]
                assert default_rows == [["🏠 Меню", BTN_HUB_OFFERS]]
                assert tr_soft_rows == in_soft_rows == [["🏠 Меню"], [BTN_HUB_OFFERS, BTN_HUB_TIKTOK]]

                # 3. _admin_menu_view shows hub:soft_admin ONLY to owner
                _, adm_owner = app._admin_menu_view(9001)
                assert ("◈ Панель владельца Soft", "hub:soft_admin") in _flat_cbs(adm_owner)
                adm_tl = keyboards.kb_admin(permissions={"workers.view"}, show_soft_admin=True)
                assert all(cb != "hub:soft_admin" for _, cb in _flat_cbs(adm_tl))

                # 4. _render_offer_links shortcut visible only to soft_access=True / owner
                res_s = app._render_offer_links(app.bot, softy, offer_id, force_refresh=True)
                res_t = app._render_offer_links(app.bot, tronly, offer_id, force_refresh=True)
                assert ("◆ Открыть Proxima Soft", "hub:soft") in _flat_cbs(res_s["kb"])
                assert all(cb != "hub:soft" for _, cb in _flat_cbs(res_t["kb"]))
                for worker in (softy, owner):
                    links = app._render_offer_links(app.bot, worker, offer_id, offer_page=-1, force_refresh=True)
                    assert ("‹ К офферу", f"offer_open:{offer_id}:from:menu") in _flat_cbs(links["kb"])

            # 5. Soft batch image & wizard callbacks match Soft router filter (never lost as stale)
            assert app._is_soft_callback_data("images:batch:comments:abc") is True
            assert app._is_soft_callback_data("images:batch_done:tok123") is True
            assert app._is_soft_callback_data("mo:create") is True
            assert app._is_soft_callback_data("wt:toggle:1") is True

            # 6. An old Traffic admin button returns to Traffic even from Soft.
            async def run():
                owner_u = User(id=9001, is_bot=False, first_name="Owner", username="owner")
                c_msg = SimpleNamespace(chat=Chat(id=9001, type="private"), message_id=9, answer=AsyncMock(), edit_text=AsyncMock())
                with db.session() as s, s.begin():
                    w = s.scalar(db.select(db.Worker).where(db.Worker.tg_id == 9001))
                    w.last_section = "soft"
                cb_adm_soft = SimpleNamespace(id="cb_a1", data="admin", from_user=owner_u, message=c_msg, answer=AsyncMock())
                with (
                    patch.object(app, "_leave_hub_soft", new=AsyncMock()) as suspend,
                    patch.object(app, "edit_panel", new=AsyncMock()) as ep_mock,
                ):
                    await app.cb_admin(cb_adm_soft)
                    suspend.assert_awaited_once()
                    ep_mock.assert_awaited_once()
                    assert "Панель владельца" in ep_mock.await_args.args[2]
                    assert app._load_hub_worker(9001).last_section == "traffic"

                with db.session() as s, s.begin():
                    w = s.scalar(db.select(db.Worker).where(db.Worker.tg_id == 9001))
                    w.last_section = "traffic"
                cb_adm_tr = SimpleNamespace(id="cb_a2", data="admin", from_user=owner_u, message=c_msg, answer=AsyncMock())
                with (
                    patch.object(app, "_forward_hub_event_to_soft", new=AsyncMock()) as fwd_mock,
                    patch.object(app, "edit_panel", new=AsyncMock()) as ep_mock,
                ):
                    await app.cb_admin(cb_adm_tr)
                    assert fwd_mock.await_count == 0
                    assert ep_mock.await_count == 1

                message = SimpleNamespace(from_user=owner_u, chat=Chat(id=9001, type="private"), answer=AsyncMock())
                context = FSMContext(app.dp.storage, StorageKey(bot_id=app.bot.id, chat_id=9001, user_id=9001))
                with (
                    patch.object(app, "_open_hub_main_menu", AsyncMock()) as home_menu,
                    patch.object(app, "_hub_open_soft", AsyncMock(return_value=True)) as soft_menu,
                ):
                    await app.cmd_menu(message, context)
                    await app.bottom_main_menu(message, context)
                    assert home_menu.await_count == 2
                    app._set_worker_last_section_sync(9001, "soft")
                    await app.cmd_menu(message, context)
                    await app.bottom_main_menu(message, context)
                    assert home_menu.await_count == 4
                    soft_menu.assert_not_awaited()

                await context.set_state(app.PayForm.usdt)
                query = Update.model_validate({"update_id": 5000, "callback_query": {
                    "id": "soft-form", "from": owner_u.model_dump(), "chat_instance": "private", "data": "wc:test",
                    "message": {"message_id": 9, "date": 1700000000, "chat": {"id": 9001, "type": "private"}},
                }})
                text = Update.model_validate({"update_id": 5001, "message": {
                    "message_id": 10, "date": 1700000000, "chat": {"id": 9001, "type": "private"},
                    "from": owner_u.model_dump(), "text": "Новый ввод Soft",
                }})
                with (
                    patch.object(app, "_forward_update_to_soft", AsyncMock(return_value=(True, None))) as forward,
                    patch.object(app.bot.session, "make_request", AsyncMock(return_value=True)),
                ):
                    assert await app._route_hub_input(query.model_copy(update={
                        "callback_query": query.callback_query.as_(app.bot),
                    }), context)
                    assert await context.get_state() == app.PayForm.usdt.state
                    forward.assert_not_awaited()
                    await context.clear()
                    assert await app._route_hub_input(text, context)
                    assert forward.await_args.args[0]["message"]["text"] == "Новый ввод Soft"

                with patch.dict(os.environ, {"PROXIMA_HUB_TRAFFIC_ONLY": "1"}):
                    owner = app._load_hub_worker(9001)
                    assert not app._worker_can_enter(owner, "soft")
                    assert app._resolve_hub_worker_section(owner, owner_ids=[9001]) == "traffic"
                    for panel in (app._main_menu_view(owner), app._admin_menu_view(9001)):
                        assert all(not cb.startswith("hub:soft") for _, cb in _flat_cbs(panel[1]))

                # 7. Hub Menu ("🏠 Меню") renders data in Rich tables and keeps inline buttons untouched.
                owner = app._load_hub_worker(9001)
                with (
                    patch.object(app, "_fetch_soft_member_summary", AsyncMock(return_value={
                        "active_orders": 1, "queued_orders": 2,
                        "account_count": 140, "available_accounts": 102,
                        "subscription_label": "владелец <test>",
                        "is_active": True, "is_blocked": False,
                        "has_draft": False, "can_create_order": True,
                    })),
                    patch.object(app, "_hub_home_snapshot", return_value=(
                        15000, 1, {"lead_count": 3, "total_earned_cents": 45000, "pending_payout_cents": 5000, "period_exact": True},
                    )),
                    patch.object(app, "_main_menu_photo_file_id", return_value=None),
                    patch.object(app, "_read_hub_draft", return_value=None),
                    patch.object(app, "edit_panel", AsyncMock()) as menu_edit,
                ):
                    await app._open_hub_main_menu(message, owner, context)
                    panel_arg = menu_edit.await_args.args[2]
                    markup_arg = menu_edit.await_args.args[3]
                    assert hasattr(panel_arg, "rich_html")
                    assert "<h2>Proxima Hub</h2>" in panel_arg.rich_html
                    assert panel_arg.rich_html.count("<table bordered striped compact>") == 2
                    assert "<caption>🎬 Кабинет TikTok</caption>" in panel_arg.rich_html
                    assert "<caption>💼 Офферы и доход</caption>" in panel_arg.rich_html
                    assert "владелец &lt;test&gt;" in panel_arg.rich_html
                    assert "<b>102</b> из 140 активны" in panel_arg.rich_html
                    assert "Выплаты на проверке" in panel_arg.rich_html
                    assert "Начисления по цене заказчика." in panel_arg.rich_html
                    assert "Сегодня по Киеву" in str(panel_arg)
                    assert _flat_cbs(markup_arg) == [
                        ("＋ Новый заказ", "hub:soft:create"),
                        (BTN_HUB_TIKTOK, "hub:soft"),
                        (BTN_HUB_OFFERS, "hub:traffic"),
                        ("▤ Моя статистика", "my_stats:overview:pg:0:h"),
                        ("₽ Выплаты", "hub:funds"),
                        ("◈ Мой рабочий кабинет", "hub:workspace"),
                        ("◎ Профиль", "profile"),
                        ("◈ Панель владельца", "hub:owner"),
                    ]

                from hub_workspace import workspace_panel

                panel, actions = workspace_panel(
                    [("Автоответчик", "ready", "работает", "ar:home"),
                     ("Переходник", "error", "нужно обновить ссылку", "transition:menu")],
                    {"is_active": True, "account_count": 143, "available_accounts": 127,
                     "running_orders": 3, "paused_orders": 1,
                     "workspace_proxy": {"state": "warning", "text": "Flash · осталось 340 МБ"}},
                    {"lead_count": 384, "total_earned_cents": 115200}, has_soft=True,
                )
                assert panel.rich_html.count("<table ") == 2
                assert panel.rich_html.index("Переходник") < panel.rich_html.index("Автоответчик")
                assert "127 из 143 активны" in str(panel) and "340 МБ" in str(panel)
                assert "1 152" in str(panel).replace("\u202f", " ").replace("\u00a0", " ")
                assert _flat_cbs(actions)[:2] == [("🔴 Переходник", "transition:menu"), ("🟡 Прокси", "hub:soft:proxies")]

                # Traffic-only worker menu & unavailable summary fallbacks
                tr_panel = app._hub_main_menu_panel(
                    tronly, has_soft=False, summary=None,
                    offers_snapshot=(2500, 0, {"lead_count": 0, "total_earned_cents": 0, "period_exact": False}),
                )
                assert tr_panel.rich_html.count("<table bordered striped compact>") == 1
                assert "<caption>💼 Офферы и доход</caption>" in tr_panel.rich_html
                assert "Отметка ≈ — примерное значение." in tr_panel.rich_html
                assert "Начисления по цене заказчика" not in tr_panel.rich_html
                unavail_panel = app._hub_main_menu_panel(
                    softy, has_soft=True, summary=None, offers_snapshot=None,
                )
                assert "<h3>🎬 Кабинет TikTok</h3><p>Сводка временно недоступна.</p>" in unavail_panel.rich_html
                assert "<h3>💼 Офферы и доход</h3><p>Сводка временно недоступна.</p>" in unavail_panel.rich_html

                # Rich render recovers via SendRichMessage when EditRichMessage rejects media change
                import rich_ui as _rich_ui
                from aiogram.exceptions import TelegramBadRequest
                from aiogram.types import Message as _TgMsg

                sent_methods = []
                async def fake_bot(method):
                    sent_methods.append(method.__api_method__)
                    if method.__api_method__ == "editMessageText":
                        raise TelegramBadRequest(method=method, message="Bad Request: message has no media")
                    return _TgMsg.model_validate({
                        "message_id": 777, "date": 1700000000,
                        "chat": {"id": 9001, "type": "private"}, "text": "ok",
                    })
                fake_bot.delete_message = AsyncMock()
                assert await _rich_ui.render(
                    fake_bot, owner, tr_panel, None,
                    message=_TgMsg.model_validate({
                        "message_id": 700, "date": 1700000000,
                        "chat": {"id": 9001, "type": "private"}, "text": "prev",
                    }),
                    photo="photo_file_id_123",
                ) is True
                assert sent_methods == ["editMessageText", "sendRichMessage"]
                fake_bot.delete_message.assert_awaited_once_with(chat_id=9001, message_id=700)

                # /start always sends a fresh menu message rather than editing a scrolled-up ui_state panel.
                app._set_worker_last_section_sync(9001, "traffic")
                start_msg = SimpleNamespace(
                    from_user=owner_u, chat=Chat(id=9001, type="private"), text="/start", answer=AsyncMock(),
                )
                with (
                    patch.object(app, "_get_bot_username", AsyncMock(return_value="testbot")),
                    patch.object(app, "_install_hub_keyboard", AsyncMock()),
                    patch.object(app, "_open_hub_main_menu", AsyncMock()) as start_menu,
                ):
                    await app.on_start(start_msg, context)
                    start_menu.assert_awaited_once()
                    assert start_menu.await_args.kwargs.get("new_message") is True

            asyncio.run(run())
            _check_home_snapshot_during_offer_close(app, db)
        finally:
            db.engine.dispose()
            asyncio.run(db.async_engine.dispose())

    print("OK: Hub menus, offer shortcut, Soft callbacks, bottom keyboard, and owner admin switch verified")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
