"""Offline search, rule removal and greeting blacklist UI regressions."""
from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.base import StorageKey
from aiogram.fsm.storage.memory import MemoryStorage

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def buttons(markup):
    result = [button for row in markup.inline_keyboard for button in row]
    for button in result:
        assert len(button.callback_data.encode("utf-8")) <= 64
        assert len(button.text.encode("utf-16-le")) // 2 <= 64
    return result


def main() -> int:
    with TemporaryDirectory(prefix="greeting_blacklist_search_") as folder:
        os.environ.update(
            DATABASE_URL="sqlite:///" + (Path(folder) / "check.db").as_posix(),
            APP_ENV="development", BOT_TOKEN="123456:TESTTOKEN", ADMIN_IDS="123",
        )
        import db
        import greeting_service as service
        import greeting_ui as ui

        db.ensure_schema()
        now = datetime.now(timezone.utc)
        with db.session() as s, s.begin():
            s.add_all([
                db.GreetingBlacklistId(user_tg_id=101, username="Mixed_Name"),
                db.GreetingBlacklistId(user_tg_id=102, username=" @Mixed_Name ", source="username_match"),
                db.GreetingBlacklistId(user_tg_id=103, username="mixed_name_other"),
                *(db.GreetingBlacklistId(user_tg_id=uid) for uid in range(104, 108)),
                db.GreetingBlacklistId(user_tg_id=201, username="protected", source="channel_admin"),
                db.GreetingBlacklistId(user_tg_id=202, username="protected_old"),
                db.GreetingBlacklistId(user_tg_id=311, username="CASE_RULE", source="username_match"),
                db.GreetingBlacklistId(user_tg_id=312, username="case_rule", source="manual"),
                db.GreetingBlacklistId(user_tg_id=313, username="Case_Rule", source="username_match"),
                db.GreetingBlacklistId(user_tg_id=service.MAX_USER_ID, username="n" * 32),
                *(db.GreetingBlacklistId(user_tg_id=uid, username="many_people")
                  for uid in range(5001, 5013)),
                *(db.GreetingBlacklistId(user_tg_id=uid, username=f"unrelated_{uid}")
                  for uid in range(10000, 12000)),
                *(db.GreetingBlacklistUsername(username=name) for name in (
                    "mixed_name", "only_rule", "case_rule", "CASE_RULE", "many_people", "n" * 32,
                )),
                db.Worker(tg_id=104, username="@Fallback_Worker"),
                db.Worker(tg_id=301, username="only_rule"),
                db.AudienceAccount(user_tg_id=105, username="Audience_Name",
                                   first_seen_at=now, last_seen_at=now),
                db.GreetingContact(user_tg_id=106, username="Contact_Name",
                                   first_interaction_at=now, last_interaction_at=now),
                db.ChannelAdminPerson(user_tg_id=107, username="Observed_Name",
                                      first_seen_at=now, last_seen_at=now),
                *(db.ChannelAdminPerson(user_tg_id=uid, username=name, confirmed_admin_ever=True,
                                       first_seen_at=now, last_seen_at=now)
                  for uid, name in ((201, "protected"), (202, "protected_old"), (313, "Case_Rule"))),
            ])

        for raw in ("MiXeD_NaMe", "@MiXeD_NaMe", "https://t.me/Mixed_Name", "t.me/Mixed_Name/"):
            found = service.search_blacklist(raw)
            assert found["query"] == "@mixed_name"
            assert [row[0] for row in found["ids"]] == [101, 102]
            assert found["names"] == ["mixed_name"]
        assert service.search_blacklist("000101")["ids"][0][0] == 101
        assert service.search_blacklist(str(service.MAX_USER_ID))["id_count"] == 1
        for raw in ("", "0", "-1", str(service.MAX_USER_ID + 1), "1" * 1000,
                    "@bad name", "@@mixed_name", "<script>", "101 102", "x" * 33):
            try:
                service.search_blacklist(raw)
            except ValueError:
                pass
            else:
                raise AssertionError(f"Invalid search accepted: {raw[:50]}")
        for uid, name in ((104, "fallback_worker"), (105, "audience_name"),
                          (106, "contact_name"), (107, "observed_name")):
            assert service.search_blacklist("@" + name.upper())["ids"][0][0] == uid
            assert service.search_blacklist(str(uid))["ids"][0][1] == name
        assert service.search_blacklist("301")["names"] == ["only_rule"]
        missing = service.search_blacklist("999999")
        assert missing["id_count"] == missing["name_count"] == 0
        many = service.search_blacklist("many_people", page=999)
        assert many["page"] == 1 and many["pages"] == 2
        assert len(many["ids"]) == 2 and many["id_count"] == 12

        # Case-insensitive removal clears derived IDs but preserves explicit
        # ID rules and the permanent automatic administrator exclusions.
        assert service.remove_blacklist("username", "@CaSe_RuLe")
        with db.session() as s:
            assert s.get(db.GreetingBlacklistId, 311) is None
            assert s.get(db.GreetingBlacklistId, 312) is not None
            assert s.get(db.GreetingBlacklistId, 313).source == "channel_admin"
            assert s.get(db.GreetingBlacklistUsername, "case_rule") is None
            assert s.get(db.GreetingBlacklistUsername, "CASE_RULE") is None
        assert not service.remove_blacklist("id", "202")
        assert service.search_blacklist("202")["ids"][0][2] == "channel_admin"

        async def check_ui():
            storage = MemoryStorage()
            state = FSMContext(storage=storage, key=StorageKey(bot_id=123456, chat_id=123, user_id=123))

            def callback(data, uid=123):
                return SimpleNamespace(data=data, from_user=SimpleNamespace(id=uid),
                                       message=SimpleNamespace(), bot=object(), answer=AsyncMock())

            def message(text, uid=123):
                return SimpleNamespace(text=text, caption="", forward_origin=None,
                                       from_user=SimpleNamespace(id=uid), answer=AsyncMock())

            async def search(raw):
                await ui.greeting_callback(callback("gr:black:search"), state)
                assert await state.get_state() == ui.GreetingInput.waiting.state
                await ui.greeting_input(message(raw), state)
                assert await state.get_state() is None
                return await state.get_data()

            show = AsyncMock()
            try:
                with patch.object(ui, "_show", show):
                    await ui._blacklist(message(""))
                    assert any(b.callback_data == "gr:black:search" for b in buttons(show.call_args.args[2]))
                    await ui.greeting_callback(callback("gr:black:search"), state)
                    invalid = message("101 102")
                    await ui.greeting_input(invalid, state)
                    assert invalid.answer.called
                    assert await state.get_state() == ui.GreetingInput.waiting.state

                    saved = await search("101")
                    token = saved["blacklist_search_token"]
                    assert "отдельные правила" in show.call_args.args[1]
                    options = buttons(show.call_args.args[2])
                    assert any(b.callback_data == f"gr:br:{token}:i:101:0" for b in options)
                    assert any(b.callback_data == f"gr:br:{token}:u:mixed_name:0" for b in options)
                    denied = callback(f"gr:br:{token}:i:101:0", uid=999)
                    await ui.greeting_callback(denied, state)
                    assert denied.answer.call_args.kwargs["show_alert"]
                    assert service.search_blacklist("101")["id_count"] == 1
                    await ui.greeting_input(message("101", uid=999), state)
                    assert service.search_blacklist("101")["id_count"] == 1

                    malformed = callback(f"gr:br:{token}:i:101:bad")
                    await ui.greeting_callback(malformed, state)
                    assert malformed.answer.call_args.kwargs["show_alert"]
                    assert service.search_blacklist("101")["id_count"] == 1
                    await ui.greeting_callback(callback(f"gr:br:{token}:i:101:0"), state)
                    assert "Правило удалено" in show.call_args.args[1]
                    assert "mixed_name" in show.call_args.args[1]
                    assert any(b.callback_data == f"gr:br:{token}:u:mixed_name:0"
                               for b in buttons(show.call_args.args[2]))
                    await ui.greeting_callback(callback(f"gr:br:{token}:u:mixed_name:0"), state)
                    assert "Совпадений" in show.call_args.args[1]
                    with db.session() as s:
                        assert s.get(db.GreetingBlacklistId, 102) is None
                        assert s.get(db.GreetingBlacklistId, 103) is not None
                        assert service._exclusion_tx(s, SimpleNamespace(user_tg_id=101, username="mixed_name")) == ""

                    old_token = token
                    saved = await search("many_people")
                    token = saved["blacklist_search_token"]
                    await ui.greeting_callback(callback(f"gr:bs:{token}:1"), state)
                    assert "Страница 2 из 2" in show.call_args.args[1]
                    buttons(show.call_args.args[2])
                    stale = callback(f"gr:br:{old_token}:i:5001:0")
                    await ui.greeting_callback(stale, state)
                    assert stale.answer.call_args.kwargs["show_alert"]
                    assert service.search_blacklist("5001")["id_count"] == 1
                    saved = await search("201")
                    admin_token = saved["blacklist_search_token"]
                    assert "не добавит этот ID обратно" in show.call_args.args[1]
                    assert any(":i:201:" in b.callback_data for b in buttons(show.call_args.args[2]))
                    denied_admin = callback(f"gr:br:{admin_token}:i:201:0", uid=999)
                    await ui.greeting_callback(denied_admin, state)
                    assert service.search_blacklist("201")["id_count"] == 1
                    await ui.greeting_callback(callback(f"gr:br:{admin_token}:i:201:0"), state)
                    assert "Совпадений" in show.call_args.args[1]
                    with db.session() as s:
                        assert s.get(db.GreetingAdminBlacklistExemption, 201).added_by == 123
                        assert s.get(db.ChannelAdminPerson, 201).confirmed_admin_ever
                    await search(str(service.MAX_USER_ID))
                    buttons(show.call_args.args[2])
                    await search("999999")
                    assert "Совпадений" in show.call_args.args[1]
                    await ui.greeting_callback(callback("gr:black:search"), state)
                    await ui.greeting_callback(callback("gr:black:0"), state)
                    assert await state.get_state() is None and await state.get_data() == {}
            finally:
                await storage.close()

        try:
            asyncio.run(check_ui())
        finally:
            db.engine.dispose()
    print("OK: exact ID/username search, identity lookup, pagination, removal, stale controls and admin protection; no Telegram calls")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
