"""Regression checks for unobtrusive feedback from visible refresh buttons."""

from __future__ import annotations

import ast
import asyncio
import inspect
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from aiogram.exceptions import TelegramBadRequest
from aiogram.methods import EditMessageText, SendMessage
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app
import db
from db import Worker, session


def _callback(data: str, buttons: list[tuple[str, str]]):
    markup = SimpleNamespace(
        inline_keyboard=[
            [SimpleNamespace(text=text, callback_data=callback_data)]
            for text, callback_data in buttons
        ]
    )
    return SimpleNamespace(
        data=data,
        message=SimpleNamespace(reply_markup=markup),
    )


async def check_worker_card_refresh():
    with session() as s, s.begin():
        worker = Worker(tg_id=880001, display_name="Refresh target", is_approved=True)
        s.add(worker)
        s.flush()
        callback_data = f"adm_w:{worker.id}"

    class Bot:
        async def __call__(self, method):
            raise TelegramBadRequest(method, "Rich messages are not supported")

    bot = Bot()
    bot.edit_message_text = AsyncMock(side_effect=TelegramBadRequest(
        EditMessageText(text="Same card"), "message is not modified"
    ))
    bot.send_message = AsyncMock()
    callback = _callback(callback_data, [("↻ Обновить", callback_data)])
    owner_id = app.CFG.ADMIN_IDS[0]
    callback.from_user = SimpleNamespace(id=owner_id, username="owner", full_name="Owner")
    callback.answer = AsyncMock()
    callback.bot = callback.message.bot = bot
    callback.message.chat = SimpleNamespace(id=owner_id, type="private")
    callback.message.message_id = 1

    await app.adm_worker_card(callback)
    callback.answer.assert_awaited_once_with("Данные обновлены")
    bot.send_message.assert_not_awaited()

    callback.answer.reset_mock()
    bot.edit_message_text.side_effect = TelegramBadRequest(EditMessageText(text="Card"), "Edit failed")
    bot.send_message.side_effect = TelegramBadRequest(SendMessage(chat_id=owner_id, text="Card"), "Send failed")
    await app.adm_worker_card(callback)
    answer = callback.answer.await_args.args[0]
    assert "Не удалось обновить" in answer, answer


def main() -> int:
    refresh = _callback(
        "same:panel:0",
        [
            ("Розділ", "same:panel:0"),
            ("↻ Оновити", "same:panel:0"),
        ],
    )
    navigation = _callback(
        "other:panel:1",
        [
            ("↻ Оновити", "same:panel:0"),
            ("Далі", "other:panel:1"),
        ],
    )
    assert app._callback_is_refresh_action(refresh)
    assert not app._callback_is_refresh_action(navigation)
    assert app._callback_is_refresh_action(
        SimpleNamespace(data="adm_offer_quality_refresh:7:page:0", message=None)
    )
    assert app._callback_is_refresh_action(
        SimpleNamespace(data="adm_team_payables:page:0:refresh", message=None)
    )
    assert app._callback_is_refresh_action(
        SimpleNamespace(
            data="adm_team_payables_worker:7:0:refresh:details:0",
            message=None,
        )
    )
    # This callback warms the cache while opening another section, but the
    # visible button is navigation rather than a refresh action.
    assert not app._callback_is_refresh_action(
        _callback(
            "adm_team_payables_worker:7:0:refresh",
            [("₽ Виплати та взаємозалік", "adm_team_payables_worker:7:0:refresh")],
        )
    )

    assert app._refresh_feedback_text(100, 115) == "+15 заявок"
    assert app._refresh_feedback_text(100, 101) == "+1 заявка"
    assert app._refresh_feedback_text(100, 102) == "+2 заявки"
    assert app._refresh_feedback_text(115, 115) == "Данные обновлены"
    assert app._refresh_feedback_text(115, 100) == "Данные обновлены"
    assert app._refresh_feedback_text(None, 100) == "Данные обновлены"
    assert app._extract_offer_links_total_from_text("Учтено заявок: *1 234*") == 1234
    assert app._extract_offer_links_total_from_text("Заявки: 12 345") == 12345
    assert (
        app._attach_refresh_delta_to_leads_text(
            "▤ Заявок: *115*\n₽ Начислено: *2300* грн",
            100,
            115,
        )
        == "▤ Заявок: *115* (+15 заявок)\n₽ Начислено: *2300* грн"
    )
    assert (
        app._attach_refresh_delta_to_leads_text("▤ Заявок: *115*", 115, 115)
        == "▤ Заявок: *115*"
    )

    delta_handlers = (
        app.adm_offer_stats,
        app.adm_offer_detail,
        app.adm_worker_card,
        app._render_global_statistics,
    )
    for handler in delta_handlers:
        assert "_refresh_feedback_text" in inspect.getsource(handler), handler.__name__

    worker_inline_delta_handlers = (
        app.cb_hist_offer,
        app.offer_links_refresh_noid,
        app.offer_links_refresh,
    )
    for handler in worker_inline_delta_handlers:
        source = inspect.getsource(handler)
        assert "_attach_refresh_delta_to_leads_text" in source, handler.__name__
        assert 'c.answer("Данные обновлены"' in source, handler.__name__
        assert "send_message" not in source, handler.__name__

    # RichMessage tables don't expose dependable plain message text. The
    # worker-statistics page keeps the previous exact total in its active-panel
    # payload and renders the delta into both Rich and HTML fallback content.
    worker_stats_source = inspect.getsource(app._render_worker_my_stats)
    worker_stats_builder_source = inspect.getsource(app._build_worker_my_stats_view_sync)
    assert "old_total_leads" in worker_stats_source
    assert "asyncio.to_thread" in worker_stats_source
    assert "refresh_delta" in worker_stats_builder_source
    assert 'c.answer("Данные обновлены"' in worker_stats_source
    assert "send_message" not in worker_stats_source
    assert "(+" in app._worker_stats_refresh_badge(15)

    # A stale my-stats registration must never reopen that screen after the
    # worker has navigated elsewhere. Database ingestion remains realtime; the
    # visible statistics panel is refreshed only by its explicit button.
    realtime_source = inspect.getsource(app._update_realtime_stats)
    scheduled_source = inspect.getsource(app._refresh_all_panels)
    assert 'panel_type == "my_stats"' not in realtime_source
    assert "_render_worker_my_stats" not in realtime_source
    assert "_render_worker_my_stats" not in scheduled_source

    generic_handlers = (
        app.cb_project_top_offer,
        app.cb_offers,
        app.cb_offer_open,
        app.cb_history_page,
        app.payout_page,
        app.adm_approvals,
        app.adm_link_requests,
        app.adm_link_permissions,
        app.adm_payments,
        app.adm_offer_quality,
        app.adm_offer_overlaps,
        app.adm_worker_mark_paid,
        app.adm_worker_payments,
        app.adm_payment_control,
        app.adm_team_payables,
        app.adm_team_payables_worker,
        app.adm_team_payables_mark_projects,
    )
    for handler in generic_handlers:
        source = inspect.getsource(handler)
        assert "_callback_is_refresh_action" in source, handler.__name__
        assert "Данные обновлены" in source, handler.__name__

    # A missing local initialization is syntactically valid Python, but fails
    # only when the callback reaches its refresh response at runtime. Guard all
    # handlers in this module against that exact regression.
    app_tree = ast.parse(Path(app.__file__).read_text(encoding="utf-8"))
    for node in app_tree.body:
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        refresh_loads = [
            child.lineno
            for child in ast.walk(node)
            if isinstance(child, ast.Name)
            and child.id == "refresh_requested"
            and isinstance(child.ctx, ast.Load)
        ]
        if not refresh_loads:
            continue
        refresh_stores = [
            child.lineno
            for child in ast.walk(node)
            if isinstance(child, ast.Name)
            and child.id == "refresh_requested"
            and isinstance(child.ctx, ast.Store)
        ]
        assert refresh_stores, f"{node.name}: refresh_requested is read but never initialized"
        assert min(refresh_stores) < min(refresh_loads), (
            f"{node.name}: refresh_requested is read before its first initialization"
        )

    feedback_after_render_handlers = (
        app.adm_approvals,
        app.adm_payments,
        app.adm_offer_quality,
        app.adm_offer_overlaps,
        app.adm_worker_mark_paid,
        app.adm_worker_payments,
        app.adm_payment_control,
        app.adm_team_payables,
        app.adm_team_payables_worker,
        app.adm_team_payables_mark_projects,
    )
    for handler in feedback_after_render_handlers:
        source = inspect.getsource(handler)
        feedback_pos = source.find('await c.answer("Данные обновлены"')
        render_positions = [
            position
            for marker in (
                "await edit_panel(",
                "await c.message.edit_text(",
                "await _render_",
            )
            if (position := source.find(marker)) >= 0
        ]
        assert feedback_pos > min(render_positions), handler.__name__

    assert "message is not modified" in inspect.getsource(app.adm_worker_payments)
    engine = create_engine("sqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False})
    try:
        db.Base.metadata.create_all(engine)
        with patch.object(db, "SessionLocal", sessionmaker(bind=engine, expire_on_commit=False)):
            asyncio.run(check_worker_card_refresh())
    finally:
        engine.dispose()

    links_source = inspect.getsource(app.offer_links_refresh)
    legacy_links_source = inspect.getsource(app.offer_links_refresh_noid)
    for source in (links_source, legacy_links_source):
        assert "_attach_refresh_delta_to_leads_text" in source
        assert "show_refresh_delta=True" in source
        assert "Данные обновлены" in source
        assert "Без изменений" not in source

    for open_handler in (app.offer_links_open, app.offer_links_open_noid):
        assert "show_refresh_delta=True" not in inspect.getsource(open_handler)

    admin_links_source = inspect.getsource(app.adm_offer_links_refresh)
    assert 'c.answer("Данные обновлены")' in admin_links_source

    print("OK: refresh feedback checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
