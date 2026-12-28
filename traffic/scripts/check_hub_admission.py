"""Checks for Hub unified Worker schema, migrations, admission rules, and worker card."""
from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from sqlalchemy import create_engine, inspect, select

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _buttons(markup) -> list[tuple[str, str]]:
    return [
        (str(b.text or ""), str(b.callback_data or ""))
        for row in getattr(markup, "inline_keyboard", [])
        for b in row
    ]


def main() -> int:
    with TemporaryDirectory(prefix="hub_admission_check_", ignore_cleanup_errors=True) as tmp:
        db_path = Path(tmp) / "legacy_upgrade.db"
        os.environ["DATABASE_URL"] = "sqlite:///" + db_path.as_posix()
        os.environ["APP_ENV"] = "development"
        os.environ["BOT_TOKEN"] = "123456:TESTTOKEN"
        os.environ["ADMIN_IDS"] = "9001"
        os.environ["ENABLE_TASK_DISPATCH"] = "false"

        # Simulate the old SQLite schema with a quoted Boolean default and no access revision.
        pre_engine = create_engine(os.environ["DATABASE_URL"])
        with pre_engine.begin() as conn:
            conn.exec_driver_sql(
                """
                CREATE TABLE workers (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    tg_id BIGINT UNIQUE,
                    username VARCHAR(64),
                    display_name VARCHAR(160),
                    payout_method VARCHAR(64),
                    fixed_price_uah INTEGER,
                    is_blocked BOOLEAN DEFAULT 0,
                    is_approved BOOLEAN DEFAULT 0,
                    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
                    approved_at DATETIME,
                    rejected_at DATETIME,
                    broadcast_fail_count INTEGER DEFAULT 0,
                    last_broadcast_error_at DATETIME,
                    approval_notified_at DATETIME,
                    last_started_bot_username VARCHAR(64),
                    last_started_at DATETIME,
                    soft_access BOOLEAN NOT NULL DEFAULT 'false'
                )
                """
            )
            conn.exec_driver_sql(
                "INSERT INTO workers (tg_id, username, display_name, is_approved, is_blocked) "
                "VALUES (7001, 'olduser', 'Old User', 1, 0)"
            )
        pre_engine.dispose()

        import app
        import db
        import hub_features
        import keyboards

        db.init_db()
        with db.engine.begin() as conn:
            conn.exec_driver_sql("ALTER TABLE admin_notifications DROP COLUMN buttons_json")
            conn.exec_driver_sql(
                "INSERT INTO admin_notifications (tg_id, category, text, status, attempts, last_error) "
                "VALUES (9001, 'legacy', 'Saved notification', 'sent', 0, '')"
            )
        db.ensure_schema()
        db.ensure_schema()  # idempotent on repeat
        cols = {c["name"] for c in inspect(db.engine).get_columns("workers")}
        assert {"soft_access", "last_section"} <= cols
        with db.session() as s:
            legacy = s.scalar(select(db.AdminNotification).where(db.AdminNotification.category == "legacy"))
            assert legacy.text == "Saved notification" and legacy.buttons_json is None

        with db.session() as s:
            old_w = s.scalar(select(db.Worker).where(db.Worker.tg_id == 7001))
            assert old_w is not None
            assert old_w.soft_access is False
            assert old_w.last_section == "traffic"

        with db.engine.begin() as conn:
            conn.exec_driver_sql("INSERT INTO workers (tg_id, is_approved, is_blocked) VALUES (7002,1,0)")
            default_access = conn.exec_driver_sql("SELECT soft_access FROM workers WHERE tg_id=7002").scalar()
            assert default_access == 0 and type(default_access) is int

        # worker_can_enter & resolve_worker_section matrix (fail-closed)
        assert hub_features.worker_can_enter(None, "traffic", owner_ids=[9001]) is False
        assert hub_features.resolve_worker_section(None, owner_ids=[9001]) == "denied"

        pending_spoof = SimpleNamespace(tg_id=101, is_approved=False, is_blocked=False, soft_access=True, last_section="soft")
        assert hub_features.worker_can_enter(pending_spoof, "traffic", owner_ids=[9001]) is False
        assert hub_features.worker_can_enter(pending_spoof, "soft", owner_ids=[9001]) is False

        blocked_w = SimpleNamespace(tg_id=102, is_approved=True, is_blocked=True, soft_access=True, last_section="soft")
        assert hub_features.worker_can_enter(blocked_w, "traffic", owner_ids=[9001]) is False
        assert hub_features.worker_can_enter(blocked_w, "soft", owner_ids=[9001]) is False

        traffic_only = SimpleNamespace(tg_id=103, is_approved=True, is_blocked=False, soft_access=False, last_section="soft")
        assert hub_features.worker_can_enter(traffic_only, "traffic", owner_ids=[9001]) is True
        assert hub_features.worker_can_enter(traffic_only, "soft", owner_ids=[9001]) is False
        assert hub_features.resolve_worker_section(traffic_only, owner_ids=[9001]) == "traffic"

        full_member = SimpleNamespace(tg_id=104, is_approved=True, is_blocked=False, soft_access=True, last_section="soft")
        assert hub_features.worker_can_enter(full_member, "traffic", owner_ids=[9001]) is True
        assert hub_features.worker_can_enter(full_member, "soft", owner_ids=[9001]) is True
        assert hub_features.resolve_worker_section(full_member, owner_ids=[9001]) == "soft"

        owner_spoof = SimpleNamespace(tg_id=9001, is_approved=False, is_blocked=True, soft_access=False, last_section="soft")
        assert hub_features.worker_can_enter(owner_spoof, "soft", owner_ids=[9001]) is True
        assert hub_features.resolve_worker_section(owner_spoof, owner_ids=[9001]) == "soft"

        # Approval keyboard & handlers
        kb_btns = _buttons(keyboards.kb_approval(5001))
        assert ("▣ Офферы и заработок", "approve:5001:e:p") in kb_btns
        assert ("◇ Полный доступ · TikTok + офферы", "approve_soft:5001:e:p") in kb_btns
        assert ("◈ Только боты-воронки", "approve_funnel:5001:e:p") in kb_btns

        with db.session() as s, s.begin():
            s.add_all([
                db.Worker(tg_id=5001, username="tronly", display_name="Traffic Only", is_approved=False, is_blocked=False),
                db.Worker(tg_id=5002, username="withsoft", display_name="With Soft", is_approved=False, is_blocked=False),
                db.Worker(tg_id=5003, username="cmdsoft", display_name="Cmd Soft", is_approved=False, is_blocked=False),
            ])

        owner_user = SimpleNamespace(id=9001, username="owner", full_name="Owner")
        other_user = SimpleNamespace(id=7777, username="nonowner", full_name="NonOwner")

        async def run_flows():
            from aiogram.fsm.context import FSMContext
            from aiogram.fsm.storage.base import StorageKey
            from aiogram.types import Update

            owner_state = FSMContext(app.dp.storage, StorageKey(bot_id=app.bot.id, chat_id=9001, user_id=9001))
            app._set_worker_last_section_sync(9001, "soft")
            pending = SimpleNamespace(
                from_user=SimpleNamespace(id=5004, full_name="New <member>", username="newmember"),
                text="/start", answer=AsyncMock(),
            )
            admin_send = AsyncMock(side_effect=[OSError("offline"), True])
            with (
                patch.object(app, "bot", SimpleNamespace(send_message=admin_send)),
                patch.object(app, "_get_bot_username", AsyncMock(return_value="testbot")),
            ):
                await app.on_start(pending, owner_state)
                await asyncio.gather(*app._ADMIN_NOTIFICATION_BACKGROUND_TASKS)
                assert "Запрос на доступ" in admin_send.await_args.args[1]
                assert "New &lt;member&gt;" in admin_send.await_args.args[1]
                with db.session() as s, s.begin():
                    notification = s.scalar(select(db.AdminNotification).where(
                        db.AdminNotification.category == "worker_approval:5004:0"))
                    assert notification.tg_id == 9001 and notification.status == "retry"
                    notification.next_attempt_at = None
                await app._retry_queued_admin_notifications()
                assert ("◈ Только боты-воронки", "approve_funnel:5004:e:p") in _buttons(
                    admin_send.await_args.kwargs["reply_markup"])
                assert app._load_hub_worker(5004).approval_notified_at is not None

            notice_markup = keyboards.kb_approval(5003)
            admin_send = AsyncMock(side_effect=[OSError("offline"), True])
            with patch.object(app, "bot", SimpleNamespace(send_message=admin_send)):
                assert await app.notify_admins("Карточка для проверки", reply_markup=notice_markup) == 0
                with db.session() as s, s.begin():
                    notice = s.scalar(select(db.AdminNotification).where(db.AdminNotification.category.startswith("direct:")))
                    assert notice.status == "retry" and notice.buttons_json
                    notice.next_attempt_at = None
                await app._retry_queued_admin_notifications()
                assert admin_send.await_args.args[1] == "Офферы и статистика\n\nКарточка для проверки"
                assert _buttons(admin_send.await_args.kwargs["reply_markup"]) == _buttons(notice_markup)
                assert app._load_hub_worker(9001).last_section == "soft"

            user = {"id": 9001, "is_bot": False, "first_name": "Owner"}
            msg = {"message_id": 991, "date": 1700000000, "chat": {"id": 9001, "type": "private"}}
            rate_cb = Update.model_validate({"update_id": 991, "callback_query": {
                "id": "test-rate", "from": user, "chat_instance": "private", "data": "approve_rate:5004:e:p",
                "message": {**msg, "text": "Запрос на доступ"},
            }})
            rate_msg = Update.model_validate({"update_id": 992, "message": {**msg, "from": user, "text": "12.50"}})
            with (
                patch.object(app.bot.session, "make_request", AsyncMock(return_value=True)),
                patch.object(app, "_forward_hub_event_to_soft", AsyncMock()) as soft_forward,
                patch.object(app, "_deliver_worker_notification", AsyncMock()),
                patch.object(app, "_reset_main_menu_panel", AsyncMock()),
            ):
                await app.dp.feed_update(app.bot, rate_cb)
                assert await owner_state.get_state() == app.AdminApprovalRateFlow.price.state
                await app.dp.feed_update(app.bot, rate_msg)
                assert app._load_hub_worker(5004).is_approved
                assert await owner_state.get_state() is None
                soft_forward.assert_not_awaited()
            assert app._load_hub_worker(9001).last_section == "soft"

            app._set_worker_last_section_sync(9001, "traffic")
            with (
                patch.object(app, "_get_bot_username", AsyncMock(return_value="testbot")),
                patch.object(app, "_hub_open_soft", AsyncMock(return_value=True)) as open_soft,
                patch.object(app, "_open_hub_main_menu", AsyncMock()) as open_home,
                patch.object(app, "_install_hub_keyboard", AsyncMock()),
            ):
                start = SimpleNamespace(from_user=owner_user, text="/start", answer=AsyncMock())
                await app.on_start(start, owner_state)
                open_soft.assert_not_awaited()
                open_home.assert_awaited_once()
                app._set_worker_last_section_sync(9001, "soft")
                start.text = "/start referral"
                await app.on_start(start, owner_state)
                assert open_home.await_count == 2
                start.text = "/start"
                app.set_setting("hub_start:9001", "soft")
                await app.on_start(start, owner_state)
                open_soft.assert_awaited_once()
                open_soft.return_value = False
                await app.on_start(start, owner_state)
                assert open_home.await_count == 3
                app.set_setting("hub_start:9001", "hub")

            with (
                patch.object(app, "_deliver_worker_notification", new=AsyncMock()),
                patch.object(app, "_reset_main_menu_panel", new=AsyncMock()),
            ):
                # Default 1-step approve grants Traffic-only
                cb1 = SimpleNamespace(
                    data="approve:5001:e:p",
                    from_user=owner_user,
                    message=SimpleNamespace(chat=SimpleNamespace(id=9001, type="private"), text="req", message_id=1),
                    bot=SimpleNamespace(),
                    answer=AsyncMock(),
                )
                with patch.object(app, "_safe_edit", new=AsyncMock()):
                    await app.cb_approve(cb1)

                # Non-owner denied approve_soft
                cb_deny_soft = SimpleNamespace(
                    data="approve_soft:5002:e:p",
                    from_user=other_user,
                    message=SimpleNamespace(chat=SimpleNamespace(id=7777, type="private"), text="req", message_id=2),
                    bot=SimpleNamespace(),
                    answer=AsyncMock(),
                )
                await app.cb_approve(cb_deny_soft)
                assert cb_deny_soft.answer.await_args.kwargs.get("show_alert") is True

                # Owner 1-step approve_soft grants Traffic + Soft
                cb2 = SimpleNamespace(
                    data="approve_soft:5002:e:p",
                    from_user=owner_user,
                    message=SimpleNamespace(chat=SimpleNamespace(id=9001, type="private"), text="req", message_id=3),
                    bot=SimpleNamespace(),
                    answer=AsyncMock(),
                )
                with patch.object(app, "_safe_edit", new=AsyncMock()):
                    await app.cb_approve(cb2)

                # /approve 5003 soft command
                cmd_m = SimpleNamespace(
                    text="/approve 5003 soft",
                    from_user=owner_user,
                    answer=AsyncMock(),
                )
                await app.cmd_approve(cmd_m)

            with db.session() as s:
                w1 = s.scalar(select(db.Worker).where(db.Worker.tg_id == 5001))
                w2 = s.scalar(select(db.Worker).where(db.Worker.tg_id == 5002))
                w3 = s.scalar(select(db.Worker).where(db.Worker.tg_id == 5003))
                assert w1.is_approved is True and w1.soft_access is False
                assert w2.is_approved is True and w2.soft_access is True
                assert w3.is_approved is True and w3.soft_access is True
                w2_id = int(w2.id)

            # Moderation card includes approve_soft button
            with patch.object(app, "edit_panel", new=AsyncMock()) as ep:
                await app.adm_approval_worker_card(SimpleNamespace(
                    data="adm_approval_worker:5001:approved:0",
                    from_user=owner_user,
                    message=SimpleNamespace(chat=SimpleNamespace(id=9001, type="private")),
                    answer=AsyncMock(),
                ))
                assert "Доступ к TikTok:" in ep.await_args.args[2]

            # Worker card renders Soft summary + fallback and toggle / profile buttons
            fake_bot = SimpleNamespace(get_chat_member=AsyncMock(return_value=SimpleNamespace(status="left")))
            with (
                patch.object(app, "bot", fake_bot),
                patch.object(app, "_fetch_soft_member_summary", new=AsyncMock(return_value={
                    "subscription_label": "до 31.12.2026",
                    "workspace_label": "Кабинет Alpha", "member_exists": True,
                })),
                patch.object(app, "edit_panel", new=AsyncMock()) as ep,
            ):
                await app.adm_worker_card(SimpleNamespace(
                    data=f"adm_w:{w2_id}",
                    from_user=owner_user,
                    message=SimpleNamespace(chat=SimpleNamespace(id=9001, type="private")),
                    answer=AsyncMock(),
                ))
                card_panel, card_kb = ep.await_args.args[2], ep.await_args.args[3]
                card_text = getattr(card_panel, "plain_text", str(card_panel))
                assert "Доступ к TikTok: *выдан*" in card_text
                assert "до 31.12.2026" in card_text
                assert "Кабинет Alpha" in card_text
                cbs = _buttons(card_kb)
                assert ("⚙ Доступы и лимиты", f"adm_wr:{w2_id}") in cbs
                assert ("◈ Тип доступа", f"pa:view:u{w2_id}") in cbs
                assert "Тип доступа: *Полный доступ*" in card_text
                assert "Тип доступа" in card_panel.rich_html
                assert any(cb == f"adm_soft_profile:{w2_id}" for _t, cb in cbs)
                access_request = SimpleNamespace(
                    data=f"adm_wr:{w2_id}:pg:7", from_user=owner_user,
                    message=SimpleNamespace(chat=SimpleNamespace(id=9001, type="private")), answer=AsyncMock(),
                )
                await app.adm_worker_access(access_request)
                buttons = _buttons(ep.await_args.args[3])
                assert ("◈ Тип доступа", f"pa:view:u{w2_id}:pg:7") in buttons
                revoke_data = next(cb for _, cb in buttons if cb.startswith(f"adm_soft_toggle:{w2_id}:0:"))
                assert ("◈ Подписка и лимиты заказов", f"adm_soft_controls:{w2_id}:pg:7") in buttons
                assert ("≋ Лимит ссылок", f"adm_link_perm_edit:{w2_id}:ar:pg:7") in buttons
                assert ("‹ К карточке", f"adm_w:{w2_id}:pg:7") in buttons

            # Fallback when Soft unreachable
            with (
                patch.object(app, "bot", fake_bot),
                patch.object(app, "_fetch_soft_member_summary", new=AsyncMock(return_value=None)),
                patch.object(app, "edit_panel", new=AsyncMock()) as ep,
            ):
                await app.adm_worker_card(SimpleNamespace(
                    data=f"adm_w:{w2_id}",
                    from_user=owner_user,
                    message=SimpleNamespace(chat=SimpleNamespace(id=9001, type="private")),
                    answer=AsyncMock(),
                ))
                card_text = getattr(ep.await_args.args[2], "plain_text", str(ep.await_args.args[2]))
                assert "данные Soft недоступны" in card_text

            # Revoking Soft leaves Traffic active & resets last_section="traffic"
            with db.session() as s, s.begin():
                s.get(db.Worker, w2_id).last_section = "soft"
            with (
                patch.object(app, "_deliver_worker_notification", new=AsyncMock()),
                patch.object(app, "_return_owner_to_worker_card", new=AsyncMock()),
            ):
                revoke = SimpleNamespace(
                    data=revoke_data, from_user=owner_user,
                    message=SimpleNamespace(chat=SimpleNamespace(id=9001, type="private")), answer=AsyncMock(),
                )
                with patch.object(app, "edit_panel", new=AsyncMock()) as confirmation:
                    await app.adm_worker_soft_toggle(revoke)
                assert app._load_hub_worker(5002).soft_access
                assert ("‹ К карточке траффера", f"adm_wr:{w2_id}:pg:7") in _buttons(confirmation.await_args.args[3])
                revoke.data = next(route for _, route in _buttons(confirmation.await_args.args[3])
                                   if route.endswith(":confirm"))
                await app.adm_worker_soft_toggle(revoke)
            with db.session() as s:
                w2_after = s.get(db.Worker, w2_id)
                assert w2_after.soft_access is False
                assert w2_after.is_approved is True and w2_after.is_blocked is False
                assert w2_after.last_section == "traffic"
                assert app._worker_can_enter(w2_after, "traffic") is True
                assert app._worker_can_enter(w2_after, "soft") is False
                grant_data = f"adm_soft_toggle:{w2_id}:1:{w2_after.soft_access_revision}"

            # Global block denies both even if soft_access restored
            with (
                patch.object(app, "_deliver_worker_notification", new=AsyncMock()),
                patch.object(app, "_return_owner_to_worker_card", new=AsyncMock()),
                patch.object(app, "_retry_invite_link_revocations", new=AsyncMock()),
                patch.object(app, "adm_worker_card", new=AsyncMock()),
            ):
                await app.adm_worker_soft_toggle(SimpleNamespace(
                    data=grant_data,
                    from_user=owner_user,
                    message=SimpleNamespace(chat=SimpleNamespace(id=9001, type="private")),
                    answer=AsyncMock(),
                ))
                stale = SimpleNamespace(data=revoke_data + ":confirm", from_user=owner_user, answer=AsyncMock())
                await app.adm_worker_soft_toggle(stale)
                assert "изменился" in stale.answer.await_args.args[0]
                await app.adm_block_confirm(SimpleNamespace(
                    data=f"adm_block_confirm:{w2_id}",
                    from_user=owner_user,
                    message=SimpleNamespace(chat=SimpleNamespace(id=9001, type="private"), edit_text=AsyncMock()),
                    answer=AsyncMock(),
                ))
            with db.session() as s:
                w2_blocked = s.get(db.Worker, w2_id)
                assert w2_blocked.is_blocked is True and w2_blocked.soft_access is True
                assert app._worker_can_enter(w2_blocked, "traffic") is False
                assert app._worker_can_enter(w2_blocked, "soft") is False
                blocked_grant_data = f"adm_soft_toggle:{w2_id}:1:{w2_blocked.soft_access_revision}"
                pending_notices = list(s.scalars(select(db.WorkerNotification).where(
                    db.WorkerNotification.worker_id == w2_id, db.WorkerNotification.category.like("soft_access:%"),
                )))
            grant_blocked = SimpleNamespace(data=blocked_grant_data, from_user=owner_user, answer=AsyncMock())
            await app.adm_worker_soft_toggle(grant_blocked)
            assert "Сначала восстанови" in grant_blocked.answer.await_args.args[0]
            assert len(pending_notices) == 2
            for entry in pending_notices:
                assert not await app._deliver_worker_notification(entry.id)
                with db.session() as s:
                    assert s.get(db.WorkerNotification, entry.id).status == "superseded"

        async def run_broadcast():
            from aiohttp import ConnectionTimeoutError
            from aiogram.fsm.context import FSMContext
            from aiogram.fsm.storage.base import StorageKey
            from aiogram.methods import SendMessage
            from aiogram.types import Update

            app._set_worker_last_section_sync(9001, "soft")
            app._set_worker_last_section_sync(5001, "traffic")
            app._set_worker_last_section_sync(5003, "soft")
            calls = []
            connection_error = app.TelegramNetworkError(method=SendMessage(chat_id=5003, text="test"), message="offline")
            connection_error.__cause__ = ConnectionTimeoutError()

            async def send(tg_id, text, **kwargs):
                calls.append((tg_id, text))
                if tg_id == 5001:
                    app._set_worker_last_section_sync(9001, "traffic")
                elif tg_id == 5003 and sum(aid == 5003 for aid, _ in calls) == 1:
                    raise connection_error
                return SimpleNamespace(message_id=5)

            audience = {"deliverable_workers": [app._load_hub_worker(5001), app._load_hub_worker(5003)],
                        "segment_total": 2, "deliverable_total": 2, "skipped_not_started": 0,
                        "current_bot_username": "testbot"}
            state = FSMContext(app.dp.storage, StorageKey(bot_id=app.bot.id, chat_id=9001, user_id=9001))
            await state.set_state(app.BroadcastState.text)
            await state.update_data(segment="all")
            preview = Update.model_validate({"update_id": 993, "message": {"message_id": 993, "date": 1700000000,
                "chat": {"id": 9001, "type": "private"}, "from": {"id": 9001, "first_name": "Owner", "is_bot": False},
                "text": "Текст рассылки"}})
            with (
                patch.object(app, "_prepare_broadcast_audience", AsyncMock(return_value=audience)),
                patch.object(app.bot.session, "make_request", AsyncMock(return_value=True)) as api,
                patch.object(app, "_forward_hub_event_to_soft", AsyncMock()) as forward,
            ):
                await app.dp.feed_update(app.bot, preview)
                assert await state.get_state() == app.BroadcastState.confirm.state
                assert "Офферы и статистика\n\nТекст рассылки" in api.await_args.args[1].text
                forward.assert_not_awaited()
            await state.clear()

            with (
                patch.object(app, "bot", SimpleNamespace(send_message=send, edit_message_text=AsyncMock())) as transport,
                patch.object(app, "_prepare_broadcast_audience", AsyncMock(return_value=audience)),
            ):
                await app._execute_broadcast_locked(SimpleNamespace(chat=SimpleNamespace(id=9001)), "Сообщение", "all")
                assert "В очереди на повтор: 1" in transport.edit_message_text.await_args.kwargs["text"]
                app._set_worker_last_section_sync(5003, "traffic")
                await app._retry_queued_worker_notifications()
            assert [(aid, text) for aid, text in calls if text.endswith("\n\nСообщение")] == [
                (5001, "Офферы и статистика\n\nСообщение"),
                (5003, "Офферы и статистика\n\nСообщение"),
                (5003, "Офферы и статистика\n\nСообщение"),
            ]

        async def run_all():
            await run_flows()
            await run_broadcast()

        asyncio.run(run_all())

    db.engine.dispose()
    asyncio.run(db.async_engine.dispose())
    print("OK: Hub schema migration, shared Worker admission, and worker card checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
