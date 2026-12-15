"""Regression checks for Proxima Hub disabled Traffic features and owner blacklist."""
from __future__ import annotations

import asyncio
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.base import StorageKey
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import CallbackQuery, Chat, Message, User
from sqlalchemy import func, select

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _buttons(markup) -> list[tuple[str, str]]:
    return [
        (str(btn.text or ""), str(btn.callback_data or ""))
        for row in getattr(markup, "inline_keyboard", [])
        for btn in row
    ]


def _make_user(uid: int, username: str = "user") -> User:
    return User(id=uid, is_bot=False, first_name="Test", username=username)


def main() -> int:
    with TemporaryDirectory(prefix="hub_policy_check_", ignore_cleanup_errors=True) as tmp:
        db_path = Path(tmp) / "hub_policy.db"
        os.environ["DATABASE_URL"] = "sqlite:///" + db_path.as_posix()
        os.environ["APP_ENV"] = "development"
        os.environ["BOT_TOKEN"] = "123456:TESTTOKEN"
        os.environ["ADMIN_IDS"] = "9001"
        os.environ["ENABLE_TASK_DISPATCH"] = "false"

        import app
        import autoresponder_policy
        import blacklist_ui
        import db
        import group_guard
        import group_inactivity
        import hub_features
        import keyboards
        import membership_service
        import teamlead_access

        db.ensure_schema()

        # 1. Policy defaults & disabled_action()
        assert hub_features.HUB_FEATURES.greetings is False
        assert hub_features.HUB_FEATURES.audience_collection is False
        assert hub_features.HUB_FEATURES.teamleads is False
        from audience_collection import drain_capture_batch, set_mode
        from audience_exports import build_export
        from greeting_campaigns import authorize_send, create_campaign
        from greeting_service import begin_send, claim_next, set_enabled

        disabled_operations = (
            lambda: set_enabled(True, 9001),
            lambda: set_mode("resume"),
            lambda: build_export("usernames", "all"),
            lambda: create_campaign(text="test", photo="", button_text="", button_url="", actor_id=9001),
        )
        for operation in disabled_operations:
            try:
                operation()
            except ValueError as exc:
                assert "отключ" in str(exc)
            else:
                raise AssertionError("A disabled Hub service accepted an operation")
        assert claim_next() is None and begin_send(1) is None
        assert authorize_send(1, 1) is False and drain_capture_batch() == 0
        assert hub_features.disabled_action("gr:menu") is not None
        assert hub_features.disabled_action("adm_audience:export") is not None
        assert hub_features.disabled_action("tl:o:5") is not None
        assert hub_features.disabled_action({"state": "GreetingInput:waiting"}) is not None
        assert hub_features.disabled_action({"state": "TeamLeadEditorFlow:configuring"}) is not None
        assert hub_features.disabled_action("bl:menu") is None
        assert hub_features.disabled_action("admin") is None
        assert hub_features.disabled_action("offers") is None

        now = datetime.now(timezone.utc)
        old = now - timedelta(days=35)
        with db.session() as s, s.begin():
            owner = db.Worker(tg_id=9001, username="owner", display_name="Owner", is_approved=True, created_at=old, approved_at=old)
            lead_w = db.Worker(tg_id=9002, username="former_tl", display_name="Former TL", is_approved=True, created_at=old, approved_at=old)
            s.add_all([owner, lead_w])
            s.flush()
            owner_id = int(owner.id)
            lead_wid = int(lead_w.id)
            s.add(db.TeamLeadRole(worker_id=lead_wid, is_active=True, appointed_by_tg_id=9001, updated_by_tg_id=9001))
            s.flush()
            s.add(db.TeamLeadPermission(worker_id=lead_wid, permission_key="offers.view"))
            s.add(db.GreetingConfig(id=1, enabled=True, recipients_per_batch=10, batch_size=10))
            s.add(db.AudienceCollectionConfig(id=1, mode="all", last_active_mode="all", changed_at=now))
            s.add(db.Offer(id=1, title="Test Offer", description="Desc", channel_id=-100777111, price_uah=100, is_open=True, start_at=old))
            s.flush()
            s.add(db.GreetingProject(offer_id=1, enabled=True, updated_by=9001))
            s.add(db.WorkerOfferLink(worker_id=lead_wid, offer_id=1, invite_link="https://t.me/+hubtest1", invite_code="hubtest1", link_name="hubtest1"))
            s.add(db.TeamGroupConfig(id=1, chat_id=-100888222, title="Team", enabled=True, updated_at=now, updated_by=9001))

        # 2. Teamleads disabled even with active DB rows; owner-only admin auth
        assert app.is_owner(9001) is True
        assert app.is_owner(9002) is False
        assert app.is_admin(9001) is True
        assert app.is_admin(9002) is False
        assert teamlead_access.has_admin_access(9002) is False
        assert teamlead_access.has_permission(9002, "offers.view") is False
        assert teamlead_access.load_teamlead_access(9002) is None
        assert teamlead_access.load_worker_teamlead_access(lead_wid) is None
        assert app._stale_callback_router is app.dp.sub_routers[-1]
        assert app._greeting_admin_router not in app.dp.sub_routers
        assert blacklist_ui.router in app.dp.sub_routers

        # 3. Menus & worker card hide disabled features and expose owner blacklist
        owner_admin_text, owner_admin_kb = app._admin_menu_view(9001)
        admin_cbs = {cb for _lbl, cb in _buttons(owner_admin_kb)}
        assert "bl:menu" in admin_cbs
        assert "gr:menu" not in admin_cbs
        assert "adm_audience" not in admin_cbs

        _tl_admin_text, tl_admin_kb = app._admin_menu_view(9002)
        assert "тимлид" not in _tl_admin_text.lower()
        assert _buttons(tl_admin_kb) == [("↻ Обновить", "admin:refresh"), (keyboards.BTN_MAIN_MENU, "menu")]

        with db.session() as s:
            lead_worker_obj = s.get(db.Worker, lead_wid)
        tl_home_text, tl_home_kb = app._main_menu_view(lead_worker_obj)
        assert "тимлид" not in tl_home_text.lower()
        assert "admin" not in {cb for _lbl, cb in _buttons(tl_home_kb)}

        # Inactivity scanner treats former teamlead as an ordinary worker
        assert group_inactivity.candidate_by_worker(lead_wid) is not None

        # 4. Callback middleware rejects disabled prefixes even for owner, and access guard makes 0 greeting queries
        async def run_async_checks():
            storage = MemoryStorage()
            owner_state = FSMContext(storage=storage, key=StorageKey(bot_id=123456, chat_id=9001, user_id=9001))

            policy_mw = app._HubFeaturePolicyMiddleware()
            for cb_data in ("gr:menu", "adm_audience", "tl:o:2"):
                called = False

                async def should_not_run(_e, _d):
                    nonlocal called
                    called = True

                cb = SimpleNamespace(
                    data=cb_data,
                    from_user=_make_user(9001, "owner"),
                    message=SimpleNamespace(chat=SimpleNamespace(type="private", id=9001)),
                    answer=AsyncMock(),
                )
                # isinstance check in _HubFeaturePolicyMiddleware uses CallbackQuery/Message;
                # use real Aiogram CallbackQuery or run direct handlers & test isinstance:
                real_cb = CallbackQuery(
                    id="cb1",
                    from_user=_make_user(9001, "owner"),
                    chat_instance="ci1",
                    data=cb_data,
                    message=Message(
                        message_id=1,
                        date=now,
                        chat=Chat(id=9001, type="private"),
                    ),
                )
                with patch.object(CallbackQuery, "answer", new=AsyncMock()) as ans_mock:
                    res = await policy_mw(should_not_run, real_cb, {"state": owner_state})
                    assert res is None and not called
                    assert ans_mock.await_count == 1
                    assert ans_mock.await_args.kwargs.get("show_alert") is True

            # Verify obsolete GreetingInput FSM state is cleared and blocked
            from greeting_ui import GreetingInput
            await owner_state.set_state(GreetingInput.waiting)
            msg = Message(message_id=2, date=now, chat=Chat(id=9001, type="private"), from_user=_make_user(9001, "owner"), text="hi")
            with patch.object(Message, "answer", new=AsyncMock()) as m_ans:
                called = False

                async def h_msg(_e, _d):
                    nonlocal called
                    called = True

                await policy_mw(h_msg, msg, {"state": owner_state})
                assert not called and m_ans.await_count == 1
                assert await owner_state.get_state() is None

            # Verify AccessGuard makes zero greeting DB lookups
            guard = app._AccessGuardMiddleware()
            with patch.object(app._greetings, "is_external_recipient", side_effect=AssertionError("unexpected greeting lookup")):
                passed = False

                async def pass_handler(_e, _d):
                    nonlocal passed
                    passed = True
                    return "ok"

                w_msg = Message(message_id=3, date=now, chat=Chat(id=9002, type="private"), from_user=_make_user(9002, "former_tl"), text="ping")
                assert await guard(pass_handler, w_msg, {}) == "ok" and passed

            # Verify worker card hides teamlead section & button, and adm_block succeeds despite stale TeamLeadRole
            fake_bot = SimpleNamespace(
                get_chat_member=AsyncMock(return_value=SimpleNamespace(status="member")),
                edit_message_text=AsyncMock(),
                send_message=AsyncMock(),
            )
            with patch.object(app, "bot", fake_bot), patch.object(app, "edit_panel", new=AsyncMock()) as ep:
                card_cb = SimpleNamespace(
                    data=f"adm_w:{lead_wid}",
                    from_user=_make_user(9001, "owner"),
                    message=SimpleNamespace(chat=SimpleNamespace(type="private", id=9001)),
                    answer=AsyncMock(),
                )
                await app.adm_worker_card(card_cb)
                text_rendered = ep.await_args.args[2]
                markup_rendered = ep.await_args.args[3]
                assert "Роль тимлида" not in text_rendered
                assert all(not c.startswith("tl:") for _t, c in _buttons(markup_rendered))

            with (
                patch.object(app, "bot", fake_bot),
                patch.object(app, "_deliver_worker_notification", new=AsyncMock()),
                patch.object(app, "_retry_invite_link_revocations", new=AsyncMock()),
                patch.object(app, "adm_worker_card", new=AsyncMock()),
            ):
                block_msg = SimpleNamespace(chat=SimpleNamespace(type="private", id=9001), edit_text=AsyncMock())
                block_cb = SimpleNamespace(
                    data=f"adm_block:{lead_wid}",
                    from_user=_make_user(9001, "owner"),
                    message=block_msg,
                    answer=AsyncMock(),
                )
                await app.adm_block(block_cb)
                confirm_cb = SimpleNamespace(
                    data=f"adm_block_confirm:{lead_wid}",
                    from_user=_make_user(9001, "owner"),
                    message=block_msg,
                    answer=AsyncMock(),
                )
                await app.adm_block_confirm(confirm_cb)
            with db.session() as s:
                assert s.get(db.Worker, lead_wid).is_blocked is True

            # 5. Owner-only blacklist router works for owner, denies non-owner, and enforces group/autoresponder checks
            with patch.object(blacklist_ui, "_show", new=AsyncMock()) as bl_show:
                denied_bl = SimpleNamespace(
                    data="bl:menu",
                    from_user=_make_user(9002, "former_tl"),
                    message=SimpleNamespace(chat=SimpleNamespace(type="private", id=9002)),
                    answer=AsyncMock(),
                )
                await blacklist_ui.blacklist_callback(denied_bl, owner_state)
                assert denied_bl.answer.await_args.kwargs.get("show_alert") is True
                assert bl_show.await_count == 0

                allow_bl = SimpleNamespace(
                    data="bl:menu",
                    from_user=_make_user(9001, "owner"),
                    message=SimpleNamespace(chat=SimpleNamespace(type="private", id=9001)),
                    answer=AsyncMock(),
                )
                await blacklist_ui.blacklist_callback(allow_bl, owner_state)
                assert bl_show.await_count == 1
                assert "Общий чёрный список" in bl_show.await_args.args[1]

                await blacklist_ui.blacklist_callback(SimpleNamespace(
                    data="bl:add",
                    from_user=_make_user(9001, "owner"),
                    message=SimpleNamespace(chat=SimpleNamespace(type="private", id=9001)),
                    answer=AsyncMock(),
                ), owner_state)
                add_msg = SimpleNamespace(
                    text="777888999 @blocked_hub",
                    caption="",
                    forward_origin=None,
                    from_user=_make_user(9001, "owner"),
                    answer=AsyncMock(),
                )
                await blacklist_ui.blacklist_input(add_msg, owner_state)

            with db.session() as s:
                assert autoresponder_policy.blacklisted(s, 777888999, None, remember=False) is True
                assert autoresponder_policy.blacklisted(s, 111222333, "blocked_hub", remember=False) is True
            assert group_guard._decision(-100888222, 777888999, None, "req-bl")[1] == "id"

        asyncio.run(run_async_checks())

        # 6. Example D: even with DB flags ON, lead & membership ingestion write 0 rows to disabled tables
        req_id, created = app._enqueue_lead_ingest_once_sync(
            -100777111, "https://t.me/+hubtest1", "hubtest1",
            444555666, now, username="leaduser", user_chat_id=444555666,
            display_name="Lead", channel_title="Chan",
        )
        assert created and req_id > 0
        mem_res = membership_service.accept_membership_event(
            db.session, bot_id=123456, update_id=501, channel_id=-100777111,
            affected_user_tg_id=444555667, affected_username="joinuser",
            affected_display_name="Join", channel_title="Chan",
            old_status="left", new_status="member", event_at=now,
        )
        assert not mem_res["duplicate"]
        # Admin promotion still populates channel admin blacklist!
        admin_res = membership_service.accept_membership_event(
            db.session, bot_id=123456, update_id=502, channel_id=-100777111,
            affected_user_tg_id=444555668, affected_username="chanadmin",
            affected_display_name="ChanAdmin", actor_tg_id=9001,
            old_status="member", new_status="administrator", event_at=now,
        )
        assert not admin_res["duplicate"]
        with db.session() as s:
            assert s.scalar(select(func.count()).select_from(db.LeadIngestEvent)) == 1
            assert s.scalar(select(func.count()).select_from(db.MembershipEvent)) == 2
            assert s.scalar(select(func.count()).select_from(db.GreetingBlacklistId).where(db.GreetingBlacklistId.user_tg_id == 444555668)) == 1
            assert s.scalar(select(func.count()).select_from(db.GreetingEvent)) == 0
            assert s.scalar(select(func.count()).select_from(db.AudienceCaptureInbox)) == 0
            assert s.scalar(select(func.count()).select_from(db.AudienceAccount)) == 0

        # 7. Disabled tasks/cleanups/recovery stay guarded behind HUB_FEATURES in app.main()
        import ast

        app_source = (ROOT / "app.py").read_text(encoding="utf-8")
        tree = ast.parse(app_source)
        forbidden_names = {
            "_audience_capture_dispatcher",
            "_audience_export_cleanup_dispatcher",
            "_cleanup_old_audience_exports",
            "_cleanup_old_greeting_exports",
            "_greeting_worker",
            "_greeting_campaign_worker",
            "_greetings",
            "_greeting_campaigns",
        }
        guarded_calls = 0

        def _is_hub_feature_guard(test: ast.AST, attr: str) -> bool:
            if isinstance(test, ast.Attribute) and test.attr == attr:
                if isinstance(test.value, ast.Name) and test.value.id == "HUB_FEATURES":
                    return True
            return False

        def _visit_stmt_list(stmts: list[ast.stmt], *, guarded_attr: str | None = None) -> None:
            nonlocal guarded_calls
            for stmt in stmts:
                if isinstance(stmt, ast.If):
                    attr = None
                    if _is_hub_feature_guard(stmt.test, "greetings"):
                        attr = "greetings"
                    elif _is_hub_feature_guard(stmt.test, "audience_collection"):
                        attr = "audience_collection"
                    _visit_stmt_list(stmt.body, guarded_attr=guarded_attr or attr)
                    _visit_stmt_list(stmt.orelse, guarded_attr=guarded_attr)
                elif isinstance(stmt, ast.Try):
                    _visit_stmt_list(stmt.body, guarded_attr=guarded_attr)
                    for h in stmt.handlers:
                        _visit_stmt_list(h.body, guarded_attr=guarded_attr)
                    _visit_stmt_list(stmt.orelse, guarded_attr=guarded_attr)
                    _visit_stmt_list(stmt.finalbody, guarded_attr=guarded_attr)
                elif isinstance(stmt, (ast.With, ast.AsyncWith, ast.For, ast.AsyncFor, ast.While)):
                    _visit_stmt_list(stmt.body, guarded_attr=guarded_attr)
                else:
                    for sub in ast.walk(stmt):
                        if isinstance(sub, ast.Name) and sub.id in forbidden_names:
                            assert guarded_attr in {"greetings", "audience_collection"}, (
                                f"Unguarded reference to {sub.id} in main(): guarded_attr={guarded_attr}"
                            )
                            guarded_calls += 1

        for node in ast.walk(tree):
            if isinstance(node, ast.AsyncFunctionDef) and node.name == "main":
                _visit_stmt_list(node.body)
                break
        assert guarded_calls >= 8, guarded_calls

        # Also verify direct calls to adm_audience / teamlead_editor_open fail closed
        async def check_direct_handlers():
            for handler, data in (
                (app.adm_audience, "adm_audience"),
                (app.teamlead_editor_open, "tl:o:1"),
            ):
                c = SimpleNamespace(
                    data=data,
                    from_user=_make_user(9001, "owner"),
                    message=SimpleNamespace(chat=SimpleNamespace(type="private", id=9001)),
                    answer=AsyncMock(),
                )
                if handler is app.teamlead_editor_open:
                    st = FSMContext(storage=MemoryStorage(), key=StorageKey(bot_id=1, chat_id=9001, user_id=9001))
                    await handler(c, st)
                else:
                    await handler(c)
                assert c.answer.await_args.kwargs.get("show_alert") is True

        asyncio.run(check_direct_handlers())

    db.engine.dispose()
    asyncio.run(db.async_engine.dispose())
    print("OK: Hub feature policy, zero disabled DB capture/tasks, and owner blacklist verified")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
