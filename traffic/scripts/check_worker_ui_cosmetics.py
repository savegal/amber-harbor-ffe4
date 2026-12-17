"""Regression checks for worker-facing texts, buttons, and offer-link panels."""

from __future__ import annotations

import asyncio
import inspect
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app
import db
from db import (
    Base,
    Lead,
    Offer,
    TransitionAlert,
    TransitionChannel,
    Worker,
    WorkerNotification,
    WorkerOfferLink,
)
from keyboards import kb_back, kb_main, kb_profile_edit
from texts import (
    ACCESS_DENIED,
    ASK_USDT,
    HISTORY_EMPTY,
    HISTORY_EMPTY_ALL,
    HISTORY_OPS_EMPTY,
    OFFERS_EMPTY,
)


def _buttons(markup) -> list[tuple[str, str]]:
    return [
        (str(button.text or ""), str(button.callback_data or ""))
        for row in getattr(markup, "inline_keyboard", [])
        for button in row
    ]


def main() -> int:
    # These rendering/handler checks must not issue a real getMe request.
    app._BOT_ID_CACHE = 123456789
    bounded_cache: dict[tuple[int, int], object] = {}
    app._remember_offer_link_cache_value(bounded_cache, (1, 1), "first", max_entries=2)
    app._remember_offer_link_cache_value(bounded_cache, (2, 2), "second", max_entries=2)
    app._remember_offer_link_cache_value(bounded_cache, (3, 3), "third", max_entries=2)
    assert list(bounded_cache) == [(2, 2), (3, 3)]

    class TransientCheckBot:
        async def get_chat(self, _channel_id):
            raise OSError("temporary Telegram transport failure")

    rights_ok, _chat, transient_message, confirmed = asyncio.run(
        app._transition_member_checks(TransientCheckBot(), -1001)
    )
    assert not rights_ok and not confirmed
    assert "не изменено" in transient_message

    ordinary_member_update = type(
        "OrdinaryMemberUpdate",
        (),
        {
            "chat": type("Chat", (), {"id": -1002})(),
            "old_chat_member": type("Old", (), {"status": "left"})(),
            "new_chat_member": type(
                "New",
                (),
                {"status": "member", "user": type("User", (), {"id": 2})()},
            )(),
        },
    )()
    captured_membership_events: list[dict[str, object]] = []
    original_membership_ingest = app._accept_membership_event

    def _capture_membership_event(_session_factory, **payload):
        captured_membership_events.append(dict(payload))
        return {"auto_stopped_offer_ids": []}

    app._accept_membership_event = _capture_membership_event
    try:
        asyncio.run(app.on_chat_member(ordinary_member_update))
    finally:
        app._accept_membership_event = original_membership_ingest
    assert len(captured_membership_events) == 1
    assert captured_membership_events[0]["channel_id"] == -1002
    assert captured_membership_events[0]["affected_user_tg_id"] == 2
    assert captured_membership_events[0]["old_status"] == "left"
    assert captured_membership_events[0]["new_status"] == "member"

    main_buttons = _buttons(kb_main(is_admin=False, show_project_top=True))
    assert ("◎ Профиль", "profile") in main_buttons
    assert not any(callback.startswith("adm_") for _text, callback in main_buttons)
    assert _buttons(kb_back("menu")) == [("⌂ Главное меню", "menu")]

    empty_profile_buttons = _buttons(
        kb_profile_edit(has_usdt=False, has_transition=False)
    )
    saved_profile_buttons = _buttons(
        kb_profile_edit(has_usdt=True, has_transition=True)
    )
    hidden_transition_buttons = _buttons(
        kb_profile_edit(
            has_usdt=True,
            has_transition=True,
            transition_available=False,
        )
    )
    assert ("◇ Добавить USDT-кошелёк", "profile:edit_usdt") in empty_profile_buttons
    assert ("◇ Управлять USDT-кошельками", "profile:edit_usdt") in saved_profile_buttons
    assert ("+ Добавить переходник", "transition:menu:profile") in empty_profile_buttons
    assert ("→ Настроить переходник", "transition:menu:profile") in saved_profile_buttons
    assert ("→ Настроить переходник", "transition:menu:profile") in hidden_transition_buttons
    assert ("◇ Управлять USDT-кошельками", "profile:edit_usdt") in hidden_transition_buttons

    assert OFFERS_EMPTY.startswith("▣ *Офферы*")
    assert HISTORY_EMPTY.startswith("≡ *История проектов*")
    assert "Завершённые проекты" in OFFERS_EMPTY and "«История»" in OFFERS_EMPTY
    assert "разделе «Офферы»" in HISTORY_EMPTY
    assert "разделе «Офферы»" in HISTORY_EMPTY_ALL
    assert HISTORY_OPS_EMPTY.startswith("≡ *История операций*")
    assert ASK_USDT.startswith("◇ *USDT-кошелёк*")
    assert "обращайся к администратору" in ACCESS_DENIED

    next_step_buttons = _buttons(app._worker_empty_state_keyboard(
        ("▣ Перейти к оферам", "offers"),
        ("▣ Дубликат", "offers"),
    ))
    assert next_step_buttons == [
        ("▣ Перейти к оферам", "offers"),
        ("⌂ Главное меню", "menu"),
    ]

    offer_source = inspect.getsource(app.cb_offer_open)
    assert "✓ *Открыт*" in offer_source
    assert "Описание не добавлено." in offer_source

    new_offer_source = Path(app.__file__).read_text(encoding="utf-8")
    assert "*Ссылка* → *Получить ссылку*" in new_offer_source
    assert "*Ссылка* → *Ещё ссылка*" not in new_offer_source
    transition_menu_source = inspect.getsource(app._render_transition_menu)
    transition_markup_source = inspect.getsource(app._transition_menu_markup)
    transition_instructions_source = inspect.getsource(app.transition_instructions)
    transition_check_source = inspect.getsource(app._refresh_transition_access)
    assert "→ *Переходник*" in transition_menu_source
    assert "Подключение" in transition_menu_source
    assert "администратору" in app.TRANSITION_WORKER_SUPPORT_TEXT
    assert "Права проверены" in transition_menu_source
    assert "*Что сделать*" in transition_menu_source
    assert "↻ Проверить права" in transition_markup_source
    assert "Ⅱ Отключить автозамену" in transition_markup_source
    assert "▷ Включить автозамену" in transition_markup_source
    assert "_transition_setup_text()" in transition_instructions_source
    setup_text = app._transition_setup_text()
    assert "*Если ссылки ещё нет*" in setup_text
    assert "*Для обоих вариантов*" in setup_text
    assert "Если публикация не пересылается" in setup_text
    assert "добавь один символ" in setup_text
    assert '== "content_error"' in transition_check_source
    assert "if not confirmed" in transition_check_source
    assert "return False, False, reason" in transition_check_source

    request_source = inspect.getsource(app._show_link_request_reason)
    assert "Создано ссылок" in request_source
    assert "Текущий лимит" in request_source
    assert "К ссылкам" in request_source
    assert "await c.answer()" in request_source

    with TemporaryDirectory(prefix="worker_ui_cosmetics_") as temp_dir:
        engine = create_engine(
            f"sqlite:///{Path(temp_dir) / 'worker_ui.sqlite3'}",
            future=True,
        )
        Session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
        Base.metadata.create_all(engine)

        with Session.begin() as s:
            worker = Worker(
                tg_id=88001,
                username="ui_worker",
                display_name="UI Traffer",
                is_approved=True,
            )
            offer = Offer(
                title="Дуже довгий тестовый офер",
                channel_id=-88001,
                price_uah=12_300,
                description="",
                is_open=True,
                start_at=datetime.now(timezone.utc),
            )
            s.add_all([worker, offer])
            s.flush()
            worker_id = int(worker.id)
            offer_id = int(offer.id)
            transition = TransitionChannel(
                worker_id=worker_id,
                channel_id=-10088009,
                channel_title="UI bridge",
                channel_username="ui_bridge",
                message_id=55,
                snapshot_json="{}",
                content_fingerprint="ui-bridge",
                auto_replace_enabled=True,
                status="active",
            )
            s.add(transition)
            s.flush()
            transition_id = int(transition.id)

        with Session() as s:
            worker = s.get(Worker, worker_id)

        original_session = app.session
        original_db_session = db.session
        original_is_admin = app.is_admin
        original_transition_switch = app._transition_automation_enabled
        try:
            app.session = lambda: Session()
            db.session = lambda: Session()
            app.is_admin = lambda _tg_id: False
            app._transition_automation_enabled = lambda: True
            app._offer_links_snapshot_cache.clear()
            app._offer_links_displayed_counts_cache.clear()

            class ValidChannelBot:
                async def get_chat(self, channel_id):
                    return type(
                        "Chat",
                        (),
                        {"id": channel_id, "type": "channel", "title": "UI bridge"},
                    )()

                async def get_me(self):
                    return type("User", (), {"id": 99001})()

                async def get_chat_member(self, _channel_id, _user_id):
                    return type(
                        "Member",
                        (),
                        {
                            "status": "administrator",
                            "can_invite_users": True,
                        },
                    )()

            channel_ok, _channel_id, channel_reason = asyncio.run(
                app._validate_offer_channel_id_for_creation(
                    ValidChannelBot(),
                    -10088009,
                )
            )
            assert not channel_ok
            assert "переходник" in channel_reason.lower()

            access_ok, access_confirmed, _message = asyncio.run(
                app._refresh_transition_access(
                    TransientCheckBot(),
                    transition_id,
                    expected_worker_id=worker_id,
                )
            )
            assert not access_ok and not access_confirmed
            with Session() as s:
                unchanged_transition = s.get(TransitionChannel, transition_id)
                assert unchanged_transition.status == "active"
                assert unchanged_transition.last_checked_at is None

            demotion_update = type(
                "MemberUpdate",
                (),
                {
                    "chat": type("Chat", (), {"id": -10088009})(),
                    "old_chat_member": type(
                        "OldMember", (), {"status": "administrator"}
                    )(),
                    "new_chat_member": type(
                        "Member",
                        (),
                        {
                            "status": "member",
                            "user": type("User", (), {"id": 88001})(),
                        },
                    )(),
                },
            )()
            asyncio.run(app.on_chat_member(demotion_update))
            asyncio.run(app.on_chat_member(demotion_update))
            with Session() as s:
                transition = s.scalar(select(TransitionChannel))
                assert transition.status == "active"
                assert transition.auto_replace_enabled
                assert transition.last_checked_at is None
                assert not list(s.scalars(select(WorkerNotification.id)).all())
                assert not list(s.scalars(select(TransitionAlert.id)).all())

            empty_panel = app._render_offer_links(
                None,
                worker,
                offer_id,
                offer_page=3,
                force_refresh=True,
            )
            empty_buttons = _buttons(empty_panel["kb"])
            assert "Заявок: *0*" in empty_panel["text"]
            assert "Ссылок: *0/1*" in empty_panel["text"]
            assert "Нажми «Получить ссылку»" in empty_panel["text"]
            assert (
                "+ Получить ссылку",
                f"offer_newlink:{offer_id}:page:0:op:3",
            ) in empty_buttons, empty_buttons
            assert ("‹ К офферу", f"offer_open:{offer_id}:page:3") in empty_buttons

            with Session.begin() as s:
                s.add(WorkerOfferLink(
                    worker_id=worker_id,
                    offer_id=offer_id,
                    invite_link="https://t.me/+worker-ui-test",
                    invite_code="worker-ui-test",
                    link_name="UI Traffer #1",
                ))
                s.add(Lead(
                    worker_id=worker_id,
                    offer_id=offer_id,
                    user_tg_id=88101,
                    source_channel_id=-88001,
                    invited_by_link="https://t.me/+worker-ui-test",
                    invited_by_code="worker-ui-test",
                    worker_price_uah=12_300,
                ))

            app._offer_links_snapshot_cache.clear()
            links_panel = app._render_offer_links(
                None,
                worker,
                offer_id,
                offer_page=3,
                force_refresh=True,
            )
            link_buttons = _buttons(links_panel["kb"])
            assert "Заработок: *123 руб.*" in links_panel["text"]
            assert "Заявок: *1*" in links_panel["text"]
            assert "Ссылок: *1/1*" in links_panel["text"]
            assert "пересеч" not in links_panel["text"].lower()
            assert ("+ Запросить", f"offer_request_links:{offer_id}:page:0:op:3") in link_buttons
            assert ("‹ К офферу", f"offer_open:{offer_id}:page:3") in link_buttons

            # Seed a second visible link at zero, then emulate independent
            # growth on both links and verify exact per-link money and deltas.
            with Session.begin() as s:
                s.add(WorkerOfferLink(
                    worker_id=worker_id,
                    offer_id=offer_id,
                    invite_link="https://t.me/+worker-ui-second",
                    invite_code="worker-ui-second",
                    link_name="UI Traffer #2",
                ))
            app._offer_links_snapshot_cache.clear()
            app._render_offer_links(
                None,
                worker,
                offer_id,
                force_refresh=True,
            )
            with Session.begin() as s:
                s.add_all([
                    Lead(
                        worker_id=worker_id,
                        offer_id=offer_id,
                        user_tg_id=88102,
                        source_channel_id=-88001,
                        invited_by_link="https://t.me/+worker-ui-test",
                        invited_by_code="worker-ui-test",
                        worker_price_uah=15_500,
                    ),
                    Lead(
                        worker_id=worker_id,
                        offer_id=offer_id,
                        user_tg_id=88103,
                        source_channel_id=-88001,
                        invited_by_link="https://t.me/+worker-ui-second",
                        invited_by_code="worker-ui-second",
                        worker_price_uah=12_300,
                    ),
                    Lead(
                        worker_id=worker_id,
                        offer_id=offer_id,
                        user_tg_id=88104,
                        source_channel_id=-88001,
                        invited_by_link="https://t.me/+worker-ui-second",
                        invited_by_code="worker-ui-second",
                        worker_price_uah=12_300,
                    ),
                ])
            app._offer_links_snapshot_cache.clear()
            refreshed_links = app._render_offer_links(
                None,
                worker,
                offer_id,
                force_refresh=True,
                show_refresh_delta=True,
            )["text"]
            assert "Заявок: *2* `(+1)`\nЗаработок: *278 руб.*" in refreshed_links
            assert "Заявок: *2* `(+2)`\nЗаработок: *246 руб.*" in refreshed_links
            exact_snapshot = app._offer_links_snapshot_cache[(worker_id, offer_id)]
            assert exact_snapshot["total_earnings_cents"] == 52_400

            # A later request through another administrator's external link
            # removes the old lead and shows the actual negative refresh delta.
            transfer_at = datetime.now(timezone.utc) + timedelta(minutes=1)
            removed_result = app._process_lead_sync(
                -88001,
                "https://t.me/+external-admin-ui",
                "External administrator",
                88102,
                transfer_at,
            )
            assert removed_result == (None, None, offer_id, worker_id)
            removed_panel = app._render_offer_links(
                None,
                worker,
                offer_id,
                force_refresh=True,
                show_refresh_delta=True,
            )
            assert removed_panel["total_leads"] == 3
            assert "Заявок: *1* `(−1)`\nЗаработок: *123 руб.*" in removed_panel["text"]
            assert "Заявок: *2*\nЗаработок: *246 руб.*" in removed_panel["text"]

            # A genuinely newer request on the worker's link restores exactly
            # one lead and its current rate, and reports +1 from the last view.
            returned_result = app._process_lead_sync(
                -88001,
                "https://t.me/+worker-ui-test",
                "UI Traffer #1",
                88102,
                transfer_at + timedelta(minutes=1),
            )
            assert returned_result[:2] == (offer_id, worker_id)
            returned_panel = app._render_offer_links(
                None,
                worker,
                offer_id,
                force_refresh=True,
                show_refresh_delta=True,
            )
            assert returned_panel["total_leads"] == 4
            assert "Заявок: *2* `(+1)`\nЗаработок: *246 руб.*" in returned_panel["text"]
            assert app._offer_links_snapshot_cache[(worker_id, offer_id)]["total_earnings_cents"] == 49_200
            with Session() as s:
                transfer_rows = app._get_offer_worker_overlap_rows(s, offer_id)
                transfer_by_worker = {
                    int(row["worker_id"]): row for row in transfer_rows["rows"]
                }
                assert transfer_by_worker[worker_id]["current_leads"] == 4
                assert transfer_by_worker[worker_id]["outgoing_users"] == 1
                assert transfer_by_worker[worker_id]["incoming_users"] == 1
                transfer_links = app._get_offer_link_overlap_rows(s, offer_id)
                transfer_by_link = {
                    str(row["invite_link"]): row for row in transfer_links["rows"]
                }
                returned_link = transfer_by_link["https://t.me/+worker-ui-test"]
                assert returned_link["current_leads"] == 2
                assert returned_link["outgoing_users"] == returned_link["outgoing_events"] == 1
                assert returned_link["incoming_users"] == returned_link["incoming_events"] == 1

            with Session() as s:
                payout_text, payout_markup = app._build_payout_selection_panel(
                    s,
                    worker_id,
                    back_callback="menu",
                )
            payout_buttons = _buttons(payout_markup)
            assert "Нет доступных проектов для выплаты" in payout_text
            assert ("≡ История проектов", "history") in payout_buttons
            assert ("▣ Открытые офферы", "offers") in payout_buttons
            assert ("⌂ Главное меню", "menu") in payout_buttons
        finally:
            app.session = original_session
            db.session = original_db_session
            app.is_admin = original_is_admin
            app._transition_automation_enabled = original_transition_switch
            app._offer_links_snapshot_cache.clear()
            app._offer_links_displayed_counts_cache.clear()
            engine.dispose()

    print("OK: worker UI cosmetic checks passed")
    return 0


if __name__ == "__main__":
    with TemporaryDirectory(prefix="worker_ui_shared_") as temp_dir:
        engine = create_engine(f"sqlite:///{Path(temp_dir) / 'shared.sqlite3'}")
        try:
            Base.metadata.create_all(engine)
            with patch.object(db, "SessionLocal", sessionmaker(bind=engine, expire_on_commit=False)):
                raise SystemExit(main())
        finally:
            engine.dispose()
