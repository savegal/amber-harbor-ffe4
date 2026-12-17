"""Checks for Traffic single-inbox routing, parent .env isolation, and Soft bridge failure UX."""
from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.base import StorageKey
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import CallbackQuery, Chat, Message, Update, User
from sqlalchemy import select

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _check_parent_dotenv_isolation() -> None:
    with TemporaryDirectory(prefix="traffic_env_parent_", ignore_cleanup_errors=True) as tmp:
        parent = Path(tmp) / "parent"
        child = parent / "traffic_child"
        parent.mkdir()
        child.mkdir()
        (parent / ".env").write_text("BOT_TOKEN=999999:PARENT_POISON\n", encoding="utf-8")
        # Copy config.py into child so BASE_DIR resolves to child and check no parent lookup occurs.
        (child / "config.py").write_text((ROOT / "config.py").read_text(encoding="utf-8"), encoding="utf-8")
        env = dict(os.environ)
        env.pop("BOT_TOKEN", None)
        env.pop("TELEGRAM_BOT_TOKEN", None)
        env.pop("PROXIMA_ENV_FILE", None)
        env["PROXIMA_DISABLE_DOTENV"] = "false"
        code = (
            "import config; "
            "assert config.CFG.BOT_TOKEN == '', f'Leaked parent BOT_TOKEN: {config.CFG.BOT_TOKEN!r}'"
        )
        proc = subprocess.run([sys.executable, "-c", code], cwd=str(child), env=env, capture_output=True, text=True)
        assert proc.returncode == 0, proc.stdout + "\n" + proc.stderr


def main() -> int:
    _check_parent_dotenv_isolation()

    with TemporaryDirectory(prefix="hub_bridge_check_", ignore_cleanup_errors=True) as tmp:
        os.environ["DATABASE_URL"] = "sqlite:///" + (Path(tmp) / "bridge.db").as_posix()
        os.environ["APP_ENV"] = "development"
        os.environ["BOT_TOKEN"] = "123456:TESTTOKEN"
        os.environ["ADMIN_IDS"] = "9001"
        os.environ["ENABLE_TASK_DISPATCH"] = "false"
        os.environ["PROXIMA_HUB_SOFT_URL"] = "http://127.0.0.1:1"
        os.environ["PROXIMA_HUB_INTERNAL_TOKEN"] = "bridge-test-token-for-unauthenticated-test"

        import app
        import db
        import hub_bridge

        db.ensure_schema()
        now = datetime.now(timezone.utc)
        with db.session() as s, s.begin():
            s.add_all([
                db.Worker(tg_id=9001, username="owner", display_name="Owner", is_approved=True, is_blocked=False, soft_access=True),
                db.Worker(tg_id=5001, username="softy", display_name="Softy", is_approved=True, is_blocked=False, soft_access=True, last_section="traffic"),
                db.Worker(tg_id=5002, username="tronly", display_name="TrafficOnly", is_approved=True, is_blocked=False, soft_access=False, last_section="traffic"),
            ])

        async def run():
            storage = MemoryStorage()
            st_5001 = FSMContext(storage=storage, key=StorageKey(bot_id=123456, chat_id=5001, user_id=5001))
            owner_u = User(id=9001, is_bot=False, first_name="Owner", username="owner")
            softy_u = User(id=5001, is_bot=False, first_name="Softy", username="softy")
            tronly_u = User(id=5002, is_bot=False, first_name="TrafficOnly", username="tronly")

            # 1. Soft downtime on hub:soft shows visible retry/fallback WITHOUT flipping last_section or opening Traffic
            c_msg = SimpleNamespace(
                chat=Chat(id=5001, type="private"),
                message_id=11,
                answer=AsyncMock(),
            )
            c_down = SimpleNamespace(
                id="cb_down",
                data="hub:soft",
                from_user=softy_u,
                message=c_msg,
                answer=AsyncMock(),
            )
            with patch.object(app, "_edit_main_menu_panel", side_effect=AssertionError("must not fall back to Traffic!")):
                ok = await app._hub_open_soft(c_down, state=st_5001, admin=False)
                assert ok is False
            c_down.answer.assert_awaited_once_with()
            assert c_msg.answer.await_count == 1
            retry_cbs = [
                btn.callback_data
                for row in c_msg.answer.await_args.kwargs["reply_markup"].inline_keyboard
                for btn in row
            ]
            assert retry_cbs == ["hub:soft", "hub:main"]
            with db.session() as s:
                assert s.scalar(select(db.Worker).where(db.Worker.tg_id == 5001)).last_section == "traffic"

            # 2. Successful hub:soft flips last_section="soft", clears Traffic FSM, preserves auth
            await st_5001.set_state(app.AdminWorkerSearchFlow.waiting_id)
            with patch("hub_bridge._request_json", new=AsyncMock(return_value=(200, {"ok": True}, None))) as req_mock:
                c_ok = SimpleNamespace(
                    id="cb_ok",
                    data="hub:soft",
                    from_user=softy_u,
                    message=c_msg,
                    answer=AsyncMock(),
                )
                assert await app._hub_open_soft(c_ok, state=st_5001, admin=False) is True
                assert req_mock.await_args.args == ("POST", "/internal/hub/action")
                claim = req_mock.await_args.kwargs["json_body"]["hub_access"]
                assert claim["tg_id"] == 5001 and claim["allowed"] is True and claim["soft_access"] is True
                assert await st_5001.get_state() is None
            with db.session() as s:
                assert s.scalar(select(db.Worker).where(db.Worker.tg_id == 5001)).last_section == "soft"

            # 3. Forwarded message preserves Update payload & strips any spoofed _hub_access; Soft outage does NOT reset last_section="soft"
            raw_upd = Update.model_validate({
                "update_id": 777,
                "message": {
                    "message_id": 77,
                    "date": int(now.timestamp()),
                    "chat": {"id": 5001, "type": "private"},
                    "from": {"id": 5001, "is_bot": False, "first_name": "Softy", "username": "softy"},
                    "text": "my TikTok link",
                },
            })
            msg_77 = SimpleNamespace(
                message_id=77,
                chat=Chat(id=5001, type="private"),
                from_user=softy_u,
                text="my TikTok link",
                answer=AsyncMock(),
            )
            with patch("hub_bridge._request_json", new=AsyncMock(return_value=(0, None, "unreachable"))):
                await app._hub_forward_soft_message(msg_77, hub_update=raw_upd)
                assert msg_77.answer.await_count == 1
                assert "недоступен" in msg_77.answer.await_args.args[0].lower()
            with db.session() as s:
                assert s.scalar(select(db.Worker).where(db.Worker.tg_id == 5001)).last_section == "soft"

            with patch("hub_bridge._request_json", new=AsyncMock(return_value=(200, {"ok": True, "duplicate": False}, None))) as fwd_mock:
                await asyncio.wait_for(asyncio.gather(*app._HUB_FORWARD_TASKS), timeout=8)
                forwarded = fwd_mock.await_args.kwargs["json_body"]["update"]
                assert forwarded["update_id"] == 777
                assert forwarded["message"]["text"] == "my TikTok link"
                assert forwarded["_hub_access"]["tg_id"] == 5001 and forwarded["_hub_access"]["allowed"] is True

            # 4. Deep link /start ar_test stays in Traffic even when last_section == "soft"
            deep_msg = SimpleNamespace(
                text="/start ar_deep123",
                from_user=softy_u,
                chat=Chat(id=5001, type="private"),
                answer=AsyncMock(),
            )
            with (
                patch.object(app, "_hub_open_soft", side_effect=AssertionError("deep link must stay in Traffic")),
                patch.object(app, "_install_hub_keyboard", new=AsyncMock()),
                patch.object(app, "_open_hub_main_menu", new=AsyncMock()) as main_menu_mock,
                patch.object(app, "_get_bot_username", new=AsyncMock(return_value="test_bot")),
            ):
                await app.on_start(deep_msg, st_5001)
                assert main_menu_mock.await_count == 1

            # 5. entry: callback is rejected cleanly and never sent to Soft
            entry_cb = SimpleNamespace(
                data="entry:request",
                from_user=tronly_u,
                message=SimpleNamespace(chat=Chat(id=5002, type="private")),
                answer=AsyncMock(),
            )
            with patch.object(app, "_forward_hub_event_to_soft", side_effect=AssertionError("entry: blocked")):
                await app._hub_forward_soft_callback(entry_cb)
                assert entry_cb.answer.await_args.kwargs.get("show_alert") is True

            # 6. Traffic-only worker tapping Soft callback or sending /workspaces is denied
            ws_cb = SimpleNamespace(
                data="ws:menu",
                from_user=tronly_u,
                message=SimpleNamespace(chat=Chat(id=5002, type="private")),
                answer=AsyncMock(),
            )
            await app._hub_forward_soft_callback(ws_cb)
            assert ws_cb.answer.await_args.kwargs.get("show_alert") is True

            # 7. hub:traffic switches back safely (suspending Soft draft best-effort even if Soft is down)
            c_back = SimpleNamespace(
                data="hub:traffic",
                from_user=softy_u,
                message=c_msg,
                answer=AsyncMock(),
            )
            with (
                patch("hub_bridge._request_json", new=AsyncMock(return_value=(0, None, "unreachable"))),
                patch.object(app, "_edit_main_menu_panel", new=AsyncMock()) as em,
            ):
                assert await app._hub_open_traffic(c_back, state=st_5001, admin=False) is True
                assert em.await_count == 1
            with db.session() as s:
                assert s.scalar(select(db.Worker).where(db.Worker.tg_id == 5001)).last_section == "traffic"

            # 8. Owner-only hub:soft_admin denied for non-owner
            c_non_owner_adm = SimpleNamespace(
                data="hub:soft_admin",
                from_user=softy_u,
                message=c_msg,
                answer=AsyncMock(),
            )
            assert await app._hub_open_soft(c_non_owner_adm, state=st_5001, admin=True) is False
            assert c_non_owner_adm.answer.await_args.kwargs.get("show_alert") is True
            assert app._stale_callback_router is app.dp.sub_routers[-1]

            # 9. Verify _required_polling_update_types(dp) still includes message, callback_query, chat_join_request, chat_member, my_chat_member
            allowed_updates = set(app._required_polling_update_types(app.dp))
            assert {"message", "callback_query", "chat_join_request", "chat_member", "my_chat_member"} <= allowed_updates, allowed_updates

            # 10. Serializing updates containing Aiogram Default(...) sentinels does not fail with PydanticSerializationError
            cb_preview = Update.model_validate({
                "update_id": 778,
                "callback_query": {
                    "id": "cb-preview",
                    "from": {"id": 5001, "is_bot": False, "first_name": "Softy", "username": "softy"},
                    "chat_instance": "private",
                    "data": "wc:test",
                    "message": {
                        "message_id": 78,
                        "date": int(now.timestamp()),
                        "chat": {"id": 5001, "type": "private"},
                        "text": "link preview",
                        "link_preview_options": {"is_disabled": True},
                    },
                },
            }, context={"bot": app.bot})
            serialized_preview = app._serialize_hub_update(cb_preview.callback_query, cb_preview)
            assert serialized_preview["callback_query"]["message"]["link_preview_options"] == {"is_disabled": True}

        asyncio.run(run())

    db.engine.dispose()
    asyncio.run(db.async_engine.dispose())
    print("OK: Hub single-inbox routing, parent .env isolation, deep links, and Soft outage fallback checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
