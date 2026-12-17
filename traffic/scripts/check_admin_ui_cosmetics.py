"""Regression checks for administrator-facing screens and navigation."""

from __future__ import annotations

import asyncio
import inspect
import sys
from contextlib import nullcontext
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app
import db
from db import (
    Base,
    FinancialAdjustment,
    Lead,
    LinkRequest,
    Offer,
    Payment,
    PaymentItem,
    PaymentProjectClaim,
    Worker,
    WorkerOfferLink,
)
from keyboards import kb_admin, kb_cancel_offer, kb_offer_card


def _buttons(markup) -> list[tuple[str, str]]:
    return [
        (str(button.text or ""), str(button.callback_data or ""))
        for row in getattr(markup, "inline_keyboard", [])
        for button in row
    ]


def main() -> int:
    admin_buttons = _buttons(kb_admin())
    callbacks = {callback for _text, callback in admin_buttons}
    assert {
        "adm_create_offer",
        "adm_offers",
        "adm_workers",
        "adm_approvals:page:0",
        "adm_link_requests:page:0",
        "adm_link_permissions:page:0",
        "adm_link_lookup",
        "adm_payments:page:0",
        "adm_team_payables",
        "adm_payment_control",
        "adm_global",
        "alog:all:0:a",
        "adm_images",
        "adm_settings",
        "adm_broadcast",
        "adm_memory",
    } <= callbacks
    assert ("✓ Модерация трафферов", "adm_approvals:page:0") in admin_buttons
    assert ("↻ Обновить", "admin:refresh") in admin_buttons
    assert ("⌂ Главное меню", "menu") in admin_buttons
    counted_admin_buttons = _buttons(kb_admin(
        active_offers_count=12,
        pending_approvals_count=3,
        pending_link_requests_count=2,
        pending_payments_count=4,
    ))
    assert ("▣ Офферы · 12", "adm_offers") in counted_admin_buttons
    assert ("✓ Модерация трафферов · 3", "adm_approvals:page:0") in counted_admin_buttons
    assert ("→ Запросы на ссылки · 2", "adm_link_requests:page:0") in counted_admin_buttons
    assert ("≡ Чеки на выплату · 4", "adm_payments:page:0") in counted_admin_buttons
    assert ("× Отменить", "adm_offer_cancel") in _buttons(kb_cancel_offer())
    assert (
        "» Пропустить описание",
        "adm_offer_skip_description",
    ) in _buttons(kb_cancel_offer(allow_skip_description=True))

    admin_root_source = inspect.getsource(app.cb_admin)
    assert "await state.clear()" in admin_root_source
    assert "Нет доступа" in admin_root_source
    assert 'c.data == "admin:refresh"' in admin_root_source

    original_admin_menu_counts = app._admin_menu_counts
    try:
        app._admin_menu_counts = lambda: {
            "active_offers": 2,
            "pending_approvals": 3,
            "pending_link_requests": 0,
            "pending_payments": 4,
        }
        admin_text, admin_markup = app._admin_menu_view()
    finally:
        app._admin_menu_counts = original_admin_menu_counts
    assert admin_text.startswith("◉ *Proxima Hub*\n\n")
    assert "▣ Открытые офферы: *2*" in admin_text
    assert "• Новые трафферы: *3*" in admin_text
    assert "Запросы на ссылки" not in admin_text
    assert "• Чеки на выплату: *4*" in admin_text
    assert ("▣ Офферы · 2", "adm_offers") in _buttons(admin_markup)

    original_is_owner = app.is_owner
    original_admin_permissions_for = app.admin_permissions_for
    try:
        app._admin_menu_counts = lambda: {
            "active_offers": 2,
            "pending_approvals": 3,
            "pending_link_requests": 0,
            "pending_payments": 4,
        }
        app.is_owner = lambda _tg_id: False
        app.admin_permissions_for = lambda _tg_id: {"offers.view", "finance.view"}
        team_text, team_markup = app._admin_menu_view(123456)
    finally:
        app._admin_menu_counts = original_admin_menu_counts
        app.is_owner = original_is_owner
        app.admin_permissions_for = original_admin_permissions_for
    assert "Панель тимлида" in team_text
    assert "доступные тебе разделы" in team_text
    team_callbacks = {callback for _text, callback in _buttons(team_markup)}
    assert {"adm_offers", "adm_payments:page:0"} <= team_callbacks
    assert "adm_create_offer" not in team_callbacks

    original_session_for_audit = app.session
    original_audit_loader = app.load_admin_audit_page
    try:
        app.session = lambda: nullcontext(object())
        for page_number in (0, 1):
            app.load_admin_audit_page = lambda *_args, page=page_number, **_kwargs: {
                "filter": "all", "page": page, "pages": 2, "page_size": 8,
                "rows": [], "total": 16, "recent_24h": 3,
            }
            audit_text, audit_markup = app._admin_audit_view(
                filter_key="all", page=page_number, viewer_tg_id=123456, mine_only=False,
            )
            audit_buttons = _buttons(audit_markup)
            assert f"Страница <b>{page_number + 1} из 2</b>" in audit_text
            assert (f"{page_number + 1} из 2", f"alog:all:{page_number}:a") in audit_buttons
            assert any(callback == f"alog:all:{1 - page_number}:a" for _text, callback in audit_buttons)
            if page_number == 0:
                assert not any(text == "← Назад" for text, _callback in audit_buttons)
            else:
                assert not any(text == "Далее →" for text, _callback in audit_buttons)
    finally:
        app.session = original_session_for_audit
        app.load_admin_audit_page = original_audit_loader

    requests_source = inspect.getsource(app.adm_link_requests)
    request_card_source = inspect.getsource(app._build_admin_link_request_view)
    approve_source = inspect.getsource(app.link_req_approve)
    reject_source = inspect.getsource(app.link_req_reject)
    reject_apply_source = inspect.getsource(app.link_req_reject_apply)
    limit_input_source = inspect.getsource(app.admin_link_limit_total)
    limit_apply_source = inspect.getsource(app.adm_link_limit_apply)
    assert "adm_link_request:{req.id}:page:{page}" in requests_source
    assert "link_req_approve:{int(request_id)}:page:" in request_card_source
    assert "link_req_reject:{int(request_id)}:page:" in request_card_source
    assert "link_req_reject_apply:{int(request_id)}:page:" in request_card_source
    assert "return_page=int(return_page)" in approve_source
    assert "_build_admin_link_request_view" in reject_source
    assert "update(LinkRequest)" not in reject_source
    assert "update(LinkRequest)" in reject_apply_source
    assert "await adm_link_requests(fake_callback)" in reject_apply_source
    assert "AdminLinkLimitFlow.confirm" in limit_input_source
    assert "update(LinkRequest)" not in limit_input_source
    assert "update(LinkRequest)" in limit_apply_source
    assert "with safe_begin(s)" in limit_apply_source

    payables_worker_source = inspect.getsource(app._render_admin_team_payables_worker_panel)
    payables_project_source = inspect.getsource(app._render_admin_team_payables_mark_project_confirm)
    payables_bundle_source = inspect.getsource(app._render_admin_team_payables_bundle_confirm)
    payables_other_source = inspect.getsource(app._render_admin_team_payables_other_confirm)
    payables_deduction_source = inspect.getsource(app._render_admin_team_payables_deduct_close_confirm)
    payables_deduction_apply_source = inspect.getsource(app.adm_team_payables_deduct_close_apply)
    payables_other_apply_source = inspect.getsource(app.adm_team_payables_mark_other_apply)
    payables_transfer_source = inspect.getsource(app._admin_payables_transfer_lines)
    worker_mark_paid_source = inspect.getsource(app._render_admin_worker_mark_paid_panel)
    worker_mark_paid_confirm_source = inspect.getsource(app.adm_worker_mark_paid_pick)
    assert "▣ Выбрать проект для выплаты" in payables_worker_source
    assert "₽ Всё доступное" in payables_worker_source
    assert "! Всё вместе с отложенным" in payables_worker_source
    assert "_admin_payables_confirm_button_text(total_cents)" in payables_project_source
    assert "_admin_payables_confirm_button_text(total_cents)" in payables_bundle_source
    assert "отложенные проекты" in payables_bundle_source
    assert "_admin_payables_confirm_button_text(total_cents)" in payables_other_source
    assert "Провести взаимозачёт" in payables_deduction_source
    assert "Доступны реквизиты для перевода" in payables_transfer_source and "usdt_network_label" in payables_transfer_source
    token_assignment = "confirmation_token = _extract_confirmation_token(c.data)"
    assert token_assignment in payables_deduction_apply_source
    assert payables_deduction_apply_source.find(token_assignment) < payables_deduction_apply_source.find(
        "token=confirmation_token"
    )
    assert payables_other_apply_source.count(token_assignment) == 1
    assert app._admin_payables_confirm_button_text(0) == "✓ Подтвердить закрытия на 0 руб."
    assert "12.34 руб. переведено" in app._admin_payables_confirm_button_text(1_234)
    assert 'indicator = "!" if int(item["total_cents"]) < 0 else "⌕"' in worker_mark_paid_source
    assert "✓ Средства отправлены — отметить" in worker_mark_paid_confirm_source

    creation_source = Path(app.__file__).read_text(encoding="utf-8")
    assert "Описание отсутствует" not in creation_source
    assert "*paid*-чек" not in creation_source
    assert "worker-чеками" not in creation_source
    assert "адміном paid" not in creation_source
    assert "* сылок" not in creation_source
    assert "проєкт(ов)" not in creation_source
    assert "Worker ID" not in creation_source
    assert "Неправильний chat_id" not in creation_source
    assert 'details.append(f"Rate limit:' not in creation_source
    assert "Выбирай этот вариант" in app.APPROVAL_ACTION_RATE
    assert "Все его учтённые заявки в открытых офферах" in creation_source
    assert "Закрытые проекты и созданные чеки сохранят прежние суммы." in creation_source
    assert "APPROVAL_ACTION_RATE" in creation_source

    offers_source = inspect.getsource(app.adm_offers_overview)
    assert "+ Создать оффер" in offers_source
    assert "← К админ-панели" in offers_source

    transition_list_source = inspect.getsource(app.adm_transitions)
    transition_detail_source = inspect.getsource(app.adm_transition_detail)
    transition_verify_source = inspect.getsource(app.adm_transition_verify)
    assert "→ *Переходники*" in transition_list_source
    assert "▤ *Состояние*" in transition_list_source
    assert "Готовы к замене" in transition_list_source
    assert "Задач в очереди" in transition_list_source
    assert "Ожидают записи в БД" in transition_list_source
    assert "Последняя техническая причина" in transition_detail_source
    assert "⌕ Проверить сейчас" in transition_detail_source
    assert "_refresh_transition_access" in transition_verify_source

    stop_source = inspect.getsource(app.cb_offer_stop)
    stop_confirm_source = inspect.getsource(app.cb_offer_stop_confirm)
    assert "_offer_return_card_callback(offer_id, return_mode, return_page)" in stop_source
    assert "_offer_action_context_suffix(return_mode, return_page)" in stop_source
    assert "_offer_return_list_callback(return_mode, return_page)" in stop_confirm_source
    assert "▣ Открыть карточку проекта" in stop_confirm_source
    assert "Итоговый отчёт сохранён" in stop_confirm_source

    broadcast_start_source = inspect.getsource(app.adm_broadcast_confirm)
    broadcast_run_source = inspect.getsource(app._execute_broadcast_locked)
    assert "Ход отправки и итог появятся в отдельном сообщении" in broadcast_start_source
    assert 'reply_markup=kb_back("admin", home=False)' in broadcast_run_source

    wipe_source = inspect.getsource(app.adm_memory_wipe_execute)
    assert "get_or_create_worker" not in wipe_source
    assert "Системные настройки и журнал действий сохранены" in wipe_source
    assert "await c.message.edit_text" in wipe_source

    payment_control_source = inspect.getsource(app.adm_payment_control)
    assert "page = max(0, min(int(page or 0), total_pages - 1))" in payment_control_source
    assert "adm_payment_enable_all:page:{page}" in payment_control_source
    assert "await c.answer()" in payment_control_source  # page-info path
    assert "refresh_requested = _callback_is_refresh_action(c)" in payment_control_source
    assert 'await c.answer("Данные обновлены" if refresh_requested else None)' in payment_control_source
    assert payment_control_source.find("await edit_panel(") < payment_control_source.find(
        'await c.answer("Данные обновлены"'
    )

    with TemporaryDirectory(prefix="admin_ui_cosmetics_") as temp_dir:
        engine = create_engine(
            f"sqlite:///{Path(temp_dir) / 'admin_ui.sqlite3'}",
            future=True,
        )
        Session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
        Base.metadata.create_all(engine)

        with Session.begin() as s:
            worker = Worker(
                tg_id=99001,
                username="admin_ui_traffer",
                display_name="Тестовый трафер с длинным именем",
                is_approved=True,
                payout_method="T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb",
            )
            offer = Offer(
                title="Большой тестовый проєкт для адмінского интерфейса",
                channel_id=-99001,
                price_uah=123_456,
                description="",
                is_open=True,
                start_at=datetime.now(timezone.utc),
            )
            s.add_all([worker, offer])
            s.flush()
            worker_id = int(worker.id)
            offer_id = int(offer.id)
            s.add(WorkerOfferLink(
                worker_id=worker_id,
                offer_id=offer_id,
                invite_link="https://t.me/+admin-ui-test",
                invite_code="admin-ui-test",
                link_name="Тестовый трафер #1",
            ))
            s.add(Lead(
                worker_id=worker_id,
                offer_id=offer_id,
                user_tg_id=99001001,
                source_channel_id=-99001,
                invited_by_link="https://t.me/+admin-ui-test",
                invited_by_code="admin-ui-test",
                worker_price_uah=123_456,
            ))
            link_request = LinkRequest(
                worker_id=worker_id,
                offer_id=offer_id,
                requested_total=4,
                reason="scale",
                note="Потрібні додаткові источники трафика",
                status="pending",
            )
            s.add(link_request)
            s.flush()
            link_request_id = int(link_request.id)

        original_session = app.session
        original_db_session = db.session
        original_edit_panel = app.edit_panel
        original_is_admin = app.is_admin
        original_is_owner = app.is_owner
        original_admin_permissions_for = app.admin_permissions_for
        original_has_permission = app.has_permission
        original_load_teamlead_access = app.load_teamlead_access
        original_get_or_create_worker = app.get_or_create_worker
        original_deliver_worker_notification = app._deliver_worker_notification
        try:
            app.session = lambda: Session()
            db.session = lambda: Session()

            detail = app._build_admin_offer_detail_view(offer_id, page=4)
            assert detail is not None
            detail_text, detail_markup = detail
            assert "▤ *Учёт заявок*" in detail_text
            assert "↻ *Пересечения аудитории*" in detail_text
            assert "✓ Оплачено: *1*" not in detail_text
            detail_callbacks = {callback for _text, callback in _buttons(detail_markup)}
            assert f"adm_offer_stats:{offer_id}:page:0:r:a:4" in detail_callbacks
            assert f"adm_offer_links_list:{offer_id}:page:0:sp:4" in detail_callbacks
            assert f"adm_offer_overlaps:{offer_id}:page:0:r:a:4" in detail_callbacks
            assert f"adm_offer_image:{offer_id}:page:4" in detail_callbacks
            assert "adm_offers:page:4" in detail_callbacks

            image_view = app._admin_offer_image_view(offer_id, return_page=4)
            assert image_view is not None
            image_text, image_markup = image_view
            assert "Изображение ещё не загружено" in image_text
            assert (
                "↑ Загрузить изображение",
                f"adm_offer_image_upload:{offer_id}:page:4",
            ) in _buttons(image_markup)
            with Session.begin() as s:
                image_offer = s.get(Offer, offer_id)
                image_offer.image_file_id = "offer-image-file-id"
                image_offer.image_visible = True
            visible_image_view = app._admin_offer_image_view(offer_id, return_page=4)
            assert visible_image_view is not None
            assert "Изображение отображается" in visible_image_view[0]
            with Session() as s:
                assert app._offer_photo_file_id(
                    s.get(Offer, offer_id)
                ) == "offer-image-file-id"

            # Opening analytics from the ordinary offer card must return to
            # that same card, while analytics opened from the admin panel keep
            # the existing admin-card return route.
            ordinary_stats_callback = app._admin_offer_subview_callback(
                "adm_offer_stats",
                offer_id,
                page=0,
                return_offer_page=3,
            )
            ordinary_card_buttons = _buttons(kb_offer_card(
                offer_id,
                is_admin=True,
                back_callback="offers:page:3",
                stats_callback=ordinary_stats_callback,
                stop_callback=f"offer_stop:{offer_id}:r:o:3",
            ))
            assert ("▤ Статистика", ordinary_stats_callback) in ordinary_card_buttons
            assert ("⊘ Остановить", f"offer_stop:{offer_id}:r:o:3") in ordinary_card_buttons
            parsed_page, parsed_return_page = app._parse_admin_offer_subview_navigation(
                ordinary_stats_callback
            )
            assert (parsed_page, parsed_return_page) == (0, 3)
            assert app._admin_offer_subview_back_callback(
                offer_id,
                parsed_return_page,
            ) == f"offer_open:{offer_id}:page:3"
            assert app._admin_offer_subview_back_callback(
                offer_id,
                None,
            ) == f"adm_offer_detail:{offer_id}:sp:0"
            admin_stats_callback = app._admin_offer_subview_callback(
                "adm_offer_stats",
                offer_id,
                page=2,
                return_admin_page=4,
            )
            assert app._parse_admin_offer_subview_admin_page(admin_stats_callback) == 4
            assert app._admin_offer_subview_back_callback(
                offer_id,
                None,
                4,
            ) == f"adm_offer_detail:{offer_id}:sp:4"
            for prefix in (
                "adm_offer_stats_refresh",
                "adm_offer_quality_refresh",
                "adm_offer_overlaps",
            ):
                callback = app._admin_offer_subview_callback(
                    prefix,
                    2_147_483_647,
                    page=999,
                    return_offer_page=999,
                )
                assert len(callback.encode("utf-8")) <= 64

            rendered_stats = []

            async def fake_edit_panel(_bot, _worker, text, markup, **_kwargs):
                rendered_stats.append((text, markup))

            class FakeCallback:
                data = ordinary_stats_callback
                from_user = type("User", (), {
                    "id": 99000,
                    "username": "admin_ui_owner",
                    "full_name": "Тестовый адміністратор",
                })()
                message = type("Message", (), {"reply_markup": None})()

                def __init__(self):
                    self.answers = []

                async def answer(self, *args, **kwargs):
                    self.answers.append((args, kwargs))
                    return None

            app.edit_panel = fake_edit_panel
            app.is_admin = lambda _tg_id: True
            app.is_owner = lambda tg_id: int(tg_id) == int(FakeCallback.from_user.id)
            app.admin_permissions_for = lambda _tg_id: app.TEAMLEAD_ALL_PERMISSIONS
            app.has_permission = lambda _tg_id, _permission: True
            app.get_or_create_worker = lambda *_args, **_kwargs: worker

            app.admin_permissions_for = lambda _tg_id: frozenset({"offers.view"})
            restricted_detail = app._build_admin_offer_detail_view(
                offer_id,
                page=4,
                viewer_tg_id=FakeCallback.from_user.id,
            )
            assert restricted_detail is not None
            assert "≡ *Чеки по проекту*" not in restricted_detail[0]
            app.admin_permissions_for = lambda _tg_id: app.TEAMLEAD_ALL_PERMISSIONS

            async def fake_deliver_worker_notification(_notification_id):
                return True

            app._deliver_worker_notification = fake_deliver_worker_notification
            asyncio.run(app.adm_offer_stats(FakeCallback()))
            assert rendered_stats
            stats_buttons = _buttons(rendered_stats[-1][1])
            assert (
                "← К карточке проекта",
                f"offer_open:{offer_id}:page:3",
            ) in stats_buttons
            assert any(
                callback.endswith(":r:o:3")
                for _text, callback in stats_buttons
                if callback.startswith((
                    "adm_offer_stats",
                    "adm_offer_quality",
                    "adm_offer_overlaps",
                ))
            )

            rendered_stats.clear()
            asyncio.run(app._render_admin_team_payables_worker_panel(
                FakeCallback(),
                worker_id,
                source_page=5,
                force_refresh=True,
                from_worker_card=True,
            ))
            assert rendered_stats
            payables_from_card_buttons = _buttons(rendered_stats[-1][1])
            assert (
                "← К карточке траффера",
                f"adm_w:{worker_id}:pg:5",
            ) in payables_from_card_buttons

            rendered_stats.clear()
            asyncio.run(app._render_admin_team_payables_worker_panel(
                FakeCallback(),
                worker_id,
                source_page=5,
                force_refresh=True,
                from_worker_card=False,
            ))
            assert rendered_stats
            payables_from_list_buttons = _buttons(rendered_stats[-1][1])
            assert (
                "← К списку выплат",
                "adm_team_payables:page:5",
            ) in payables_from_list_buttons

            contextual_overlap = app._build_admin_offer_overlap_view(
                offer_id,
                return_offer_page=3,
            )
            assert contextual_overlap is not None
            assert (
                "← К карточке проекта",
                f"offer_open:{offer_id}:page:3",
            ) in _buttons(contextual_overlap[1])

            admin_overlap = app._build_admin_offer_overlap_view(
                offer_id,
                return_admin_page=4,
            )
            assert admin_overlap is not None
            assert (
                "← К карточке проекта",
                f"adm_offer_detail:{offer_id}:sp:4",
            ) in _buttons(admin_overlap[1])

            links = app._render_offer_links_admin(
                None,
                offer_id,
                worker_id,
                return_page=4,
                source_page=6,
            )
            assert links is not None
            assert "→ *Ссылки траффера*" in links["text"]
            assert "Ссылок: *1/1*" in links["text"]
            links_buttons = _buttons(links["kb"])
            assert not any(callback.startswith("adm_offer_newlink:") for _text, callback in links_buttons)
            # An owner target has unlimited links; an ordinary traffer keeps
            # the quota. Do not turn the payout fixture into an owner account.
            app.is_owner = lambda tg_id: int(tg_id) in {99000, 99001}
            owner_links = app._render_offer_links_admin(None, offer_id, worker_id)
            assert "Ссылок: *1* · ∞ без лимита" in owner_links["text"]
            assert any(text == "+ Ссылка" for text, _callback in _buttons(owner_links["kb"]))
            app.is_owner = lambda tg_id: int(tg_id) == int(FakeCallback.from_user.id)
            assert (
                "← К трафферам",
                f"adm_offer_links_list:{offer_id}:page:4:sp:6",
            ) in links_buttons

            request_view = app._build_admin_link_request_view(link_request_id, return_page=2)
            assert request_view is not None
            request_text, request_markup = request_view
            request_buttons = _buttons(request_markup)
            assert "Запрошен общий лимит: *4*" in request_text
            assert "Простое открытие" not in request_text
            assert (
                "✓ Установить лимит и одобрить",
                f"link_req_approve:{link_request_id}:page:2",
            ) in request_buttons
            assert (
                "× Перейти к отклонению",
                f"link_req_reject:{link_request_id}:page:2",
            ) in request_buttons

            reject_view = app._build_admin_link_request_view(
                link_request_id,
                return_page=2,
                reject_confirmation=True,
            )
            assert reject_view is not None
            reject_text, reject_markup = reject_view
            assert "Текущий лимит не изменится" not in reject_text
            assert "текущий лимит не изменится" in reject_text
            assert (
                "× Да, отклонить запрос",
                f"link_req_reject_apply:{link_request_id}:page:2",
            ) in _buttons(reject_markup)

            class FakeState:
                def __init__(self, data):
                    self.data = dict(data)
                    self.current_state = None

                async def get_data(self):
                    return dict(self.data)

                async def update_data(self, **kwargs):
                    self.data.update(kwargs)

                async def set_state(self, value):
                    self.current_state = value

                async def clear(self):
                    self.data.clear()
                    self.current_state = None

            class FakeMessage:
                text = "4"
                from_user = FakeCallback.from_user

                def __init__(self):
                    self.answers = []

                async def answer(self, text, **kwargs):
                    self.answers.append((text, kwargs))
                    return None

            limit_state = FakeState({
                "worker_id": worker_id,
                "offer_id": offer_id,
                "request_id": link_request_id,
                "return_page": 2,
            })
            limit_message = FakeMessage()
            asyncio.run(app.admin_link_limit_total(limit_message, limit_state))
            with Session() as s:
                assert s.get(LinkRequest, link_request_id).status == "pending"
                assert app._get_links_limit_for(s, worker_id, offer_id) == 1
            assert limit_state.current_state == app.AdminLinkLimitFlow.confirm.state
            assert limit_state.data["new_limit"] == 4
            assert "данные ещё *не изменены*" in limit_message.answers[-1][0]

            apply_callback = FakeCallback()
            apply_callback.data = "adm_link_limit_apply"
            asyncio.run(app.adm_link_limit_apply(apply_callback, limit_state))
            with Session() as s:
                assert s.get(LinkRequest, link_request_id).status == "approved"
                assert app._get_links_limit_for(s, worker_id, offer_id) == 4
                assert app._get_global_links_limit(s, worker_id) == 4
            assert not limit_state.data

            with Session.begin() as s:
                second_request = LinkRequest(
                    worker_id=worker_id,
                    offer_id=offer_id,
                    requested_total=6,
                    reason="more_sources",
                    note="Перевірка безопасного отклонения",
                    status="pending",
                )
                s.add(second_request)
                s.flush()
                second_request_id = int(second_request.id)

            reject_callback = FakeCallback()
            reject_callback.data = f"link_req_reject:{second_request_id}:page:0"
            asyncio.run(app.link_req_reject(reject_callback))
            with Session() as s:
                assert s.get(LinkRequest, second_request_id).status == "pending"

            reject_apply_callback = FakeCallback()
            reject_apply_callback.data = f"link_req_reject_apply:{second_request_id}:page:0"
            asyncio.run(app.link_req_reject_apply(reject_apply_callback))
            with Session() as s:
                assert s.get(LinkRequest, second_request_id).status == "rejected"
                assert app._get_links_limit_for(s, worker_id, offer_id) == 4

            with Session.begin() as s:
                s.get(Offer, offer_id).is_open = False

            closed_links = app._render_offer_links_admin(None, offer_id, worker_id)
            assert closed_links is not None
            assert "Новые ссылки недоступны." in closed_links["text"]
            assert not any(
                callback.startswith("adm_offer_newlink:")
                for _text, callback in _buttons(closed_links["kb"])
            )

            # Worker browsing without finance/transition rights must not leak
            # those sections through secondary profile and project screens.
            app.has_permission = lambda _tg_id, permission: permission not in {
                "finance.view", "transitions.view",
            }
            rendered_stats.clear()
            restricted_profile = FakeCallback()
            restricted_profile.data = f"adm_worker_profile:{worker_id}"
            asyncio.run(app.adm_worker_profile(restricted_profile))
            assert "Переходник:" not in rendered_stats[-1][0]
            rendered_stats.clear()
            restricted_profile_by_tg = FakeCallback()
            restricted_profile_by_tg.data = f"adm_worker_profile_by_tg:{worker.tg_id}"
            asyncio.run(app.adm_worker_profile_by_tg(restricted_profile_by_tg))
            assert "Переходник:" not in rendered_stats[-1][0]

            class CaptureMessage:
                def __init__(self):
                    self.text = ""
                    self.reply_markup = None

                async def edit_text(self, text, **kwargs):
                    self.text = str(text)
                    self.reply_markup = kwargs.get("reply_markup")

            restricted_projects = FakeCallback()
            restricted_projects.data = f"adm_worker_offers:{worker_id}:page:0"
            restricted_projects.message = CaptureMessage()
            asyncio.run(app.adm_worker_offers(restricted_projects))
            assert "Заявок:" in restricted_projects.message.text
            assert "Оплата:" not in restricted_projects.message.text
            assert "За заявками:" not in restricted_projects.message.text
            assert "У суммах закрытых проектов" not in restricted_projects.message.text
            app.has_permission = lambda _tg_id, _permission: True

            rendered_stats.clear()
            asyncio.run(app._render_admin_team_payables_worker_panel(
                FakeCallback(),
                worker_id,
                source_page=5,
                force_refresh=True,
                from_worker_card=True,
            ))
            payables_text, payables_markup = rendered_stats[-1]
            payables_buttons = _buttons(payables_markup)
            formatted_amount = app._fmt_money_cents(123_456)
            assert "₽ *Расчёты с траффером*" in payables_text
            assert f"Всего не выплачено: *{formatted_amount}* руб." in payables_text, payables_text
            assert "Реквизиты USDT: *✓ добавлено: 1*" in payables_text
            assert any(text == "▣ Выбрать проект для выплаты" for text, _callback in payables_buttons)
            assert any(text.startswith(f"₽ Всё доступное • {formatted_amount} руб.") for text, _callback in payables_buttons)

            # A team lead may inspect their own balance, but even broad money
            # permissions must not expose an actionable self-payment button.
            app.is_owner = lambda _tg_id: False
            app.load_teamlead_access = lambda _tg_id: type(
                "Access", (), {"worker_id": worker_id}
            )()
            rendered_stats.clear()
            asyncio.run(app._render_admin_team_payables_worker_panel(
                FakeCallback(),
                worker_id,
                source_page=5,
                force_refresh=True,
                from_worker_card=True,
            ))
            self_payables_text, self_payables_markup = rendered_stats[-1]
            self_payables_buttons = _buttons(self_payables_markup)
            assert "Собственные выплаты и взаимозачёты" in self_payables_text
            assert not any(
                text == "▣ Выбрать проект для выплаты"
                or text.startswith("₽ Всё доступное")
                or text.startswith("↻ Провести взаимозачёт")
                for text, _callback in self_payables_buttons
            )
            app.is_owner = lambda tg_id: int(tg_id) == int(FakeCallback.from_user.id)
            app.load_teamlead_access = original_load_teamlead_access

            rendered_stats.clear()
            asyncio.run(app._render_admin_team_payables_projects_panel(
                FakeCallback(),
                worker_id,
                source_page=5,
                from_worker_card=True,
            ))
            projects_text, projects_markup = rendered_stats[-1]
            assert "▣ *Выплата по отдельному проекту*" in projects_text
            assert "✓ доступно · ◌ отложено · ! требуется исправление" in projects_text
            assert any(
                text.startswith("✓ Большой тестовый проєкт")
                for text, _callback in _buttons(projects_markup)
            )

            rendered_stats.clear()
            asyncio.run(app._render_admin_team_payables_mark_project_confirm(
                FakeCallback(),
                worker_id,
                offer_id,
                source_page=5,
                from_worker_card=True,
            ))
            confirmation_text, confirmation_markup = rendered_stats[-1]
            assert "₽ *Подтверждение выплаты*" in confirmation_text
            assert f"К переводу: *{formatted_amount}* руб." in confirmation_text
            assert "USDT TRC20: `T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb`" in confirmation_text
            assert any(
                text == app._admin_payables_confirm_button_text(123_456)
                for text, _callback in _buttons(confirmation_markup)
            )

            # The final mutual-offset button used to reference an undefined
            # confirmation token and fail only after a real click. Exercise
            # the complete confirmation/apply path against the disposable DB.
            with Session.begin() as s:
                s.add(FinancialAdjustment(
                    worker_id=worker_id,
                    kind="admin_deduction",
                    note="UI regression mutual offset",
                    amount_uah=-10_000,
                ))

            rendered_stats.clear()
            asyncio.run(app._render_admin_team_payables_deduct_close_confirm(
                FakeCallback(),
                worker_id,
                source_page=5,
                from_worker_card=True,
            ))
            deduction_text, deduction_markup = rendered_stats[-1]
            assert "↻ *Подтверждение частичного взаимозачёта*" in deduction_text
            deduction_callback = next(
                callback
                for text, callback in _buttons(deduction_markup)
                if text.startswith("✓ Провести взаимозачёт")
            )
            apply_deduction = FakeCallback()
            apply_deduction.data = deduction_callback
            asyncio.run(app.adm_team_payables_deduct_close_apply(apply_deduction))
            assert any(
                args and "Взаимозачёт проведён на 100" in str(args[0])
                for args, _kwargs in apply_deduction.answers
            )
            with Session() as s:
                zero_payment = s.scalar(
                    select(Payment)
                    .where(Payment.worker_id == worker_id, Payment.origin == "admin_manual_paid")
                    .order_by(Payment.id.desc())
                )
                assert zero_payment is not None
                assert zero_payment.status == "paid" and zero_payment.amount_uah == 0

            # The offer card counts payment documents rather than unique
            # workers. A check linked through both supported tables must still
            # be deduplicated by Payment.id.
            with Session.begin() as s:
                payment_worker = Worker(
                    tg_id=99002,
                    username="payment_count_worker",
                    display_name="Payment count worker",
                    is_approved=True,
                )
                payment_offer = Offer(
                    title="Payment count project",
                    channel_id=-99002,
                    price_uah=100,
                    description="",
                    is_open=True,
                    start_at=datetime.now(timezone.utc),
                )
                s.add_all([payment_worker, payment_offer])
                s.flush()
                payment_offer_id = int(payment_offer.id)
                paid_checks = [
                    Payment(
                        worker_id=payment_worker.id,
                        usdt_trc20="T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb",
                        amount_uah=40,
                        status="paid",
                    ),
                    Payment(
                        worker_id=payment_worker.id,
                        usdt_trc20="T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb",
                        amount_uah=60,
                        status="paid",
                    ),
                ]
                s.add_all(paid_checks)
                s.flush()
                s.add_all([
                    PaymentItem(
                        payment_id=paid_checks[0].id,
                        offer_id=payment_offer.id,
                        leads_count=1,
                        price_uah=40,
                        subtotal_uah=40,
                    ),
                    PaymentItem(
                        payment_id=paid_checks[1].id,
                        offer_id=payment_offer.id,
                        leads_count=1,
                        price_uah=60,
                        subtotal_uah=60,
                    ),
                    PaymentProjectClaim(
                        payment_id=paid_checks[0].id,
                        worker_id=payment_worker.id,
                        offer_id=payment_offer.id,
                    ),
                ])
            payment_detail = app._build_admin_offer_detail_view(payment_offer_id)
            assert payment_detail is not None
            assert "≡ *Чеки по проекту*" in payment_detail[0]
            assert "✓ Оплачено чеков: *2*" in payment_detail[0]
        finally:
            app.session = original_session
            db.session = original_db_session
            app.edit_panel = original_edit_panel
            app.is_admin = original_is_admin
            app.is_owner = original_is_owner
            app.admin_permissions_for = original_admin_permissions_for
            app.has_permission = original_has_permission
            app.load_teamlead_access = original_load_teamlead_access
            app.get_or_create_worker = original_get_or_create_worker
            app._deliver_worker_notification = original_deliver_worker_notification
            engine.dispose()

    print("OK: admin UI cosmetic checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
