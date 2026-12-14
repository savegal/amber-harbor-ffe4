"""Owner workflows: safe post editing, complete lists and mobile navigation."""
# ruff: noqa: E402 -- load the existing disposable application fixture first.
from __future__ import annotations

import argparse
import asyncio
from datetime import timedelta
import json
from pathlib import Path
import os
import sys
from unittest.mock import patch
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import check_autoresponder_regressions as fixture
from scripts.check_autoresponder_admin import API
from scripts.check_autoresponder_ui_cosmetics import check_panel
from aiogram import Bot
from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.base import StorageKey
from aiogram.methods import SendMessage, EditMessageText
from aiogram.types import Update
from sqlalchemy.exc import SQLAlchemyError

import autoresponder_admin as ui
from autoresponder_admin_store import STORE
from autoresponder_models import ReplyOutgoing, ReplyProfile
from autoresponder_service import AUTOMATION, now, ReplyError
from autoresponder_requests import REQUEST_STORE
from autoresponder_owner_views import duration

db, OWNER, WORKER, ACCOUNT = fixture.db, 999, 51001, 52001


async def checks(output=None):
    api = API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    AUTOMATION.pacer.wait = fixture.no_wait
    with db.session() as s, s.begin():
        s.add(db.Worker(tg_id=OWNER, display_name="Owner", is_approved=True))
    fixture.bind(api, WORKER, ACCOUNT, "owner-mobile")
    state = FSMContext(storage=fixture.fixture.app.dp.storage,
        key=StorageKey(bot_id=bot.id, chat_id=OWNER, user_id=OWNER))
    snapshots, errors, serial = [], [], 90000

    async def catch_error(event):
        errors.append(event.exception)
        return True

    fixture.fixture.app.dp.errors.register(catch_error)

    def panel(label=None):
        last = [call for call in api.calls if isinstance(call, (SendMessage, EditMessageText)) and call.reply_markup][-1]
        check_panel(last.text, last.reply_markup)
        assert all(len(row) <= 2 for row in last.reply_markup.inline_keyboard)
        if label:
            snapshots.append({"name": label, "text": last.text,
                              "rows": [[button.text for button in row] for row in last.reply_markup.inline_keyboard]})
        return last

    async def click(data):
        await fixture.feed(bot, OWNER, data)
        return panel()

    async def write(text=None, *, message_id=None, **extra):
        nonlocal serial
        serial += 1
        payload = dict(message_id=message_id or serial, date=int(now().timestamp()),
            chat=dict(id=OWNER, type="private"), from_user=dict(id=OWNER, is_bot=False, first_name="Owner"), text=text, **extra)
        await fixture.fixture.app.dp.feed_update(bot, Update.model_validate(
            dict(update_id=serial, message=payload), context={"bot": bot}))

    def post(text, mid=1):
        return {"kind": "message", "kwargs": {"text": text}, "message_id": mid, "group": None}

    try:
        assert duration(72) == "1 мин 12 сек"
        assert duration(5400) == "1 ч 30 мин"
        await click("ara:home")
        assert len(panel("Центр управления").reply_markup.inline_keyboard) <= 6
        await click("arc:home")
        panel("Рассылки · начало")
        assert "72 часа" in panel().text
        await click("ara:help")
        assert "1. Подключите команду" in panel("Управление · инструкция").text
        campaign = STORE.create(OWNER, automatic=True)
        key = campaign["id"]
        await click("arc:view:" + key)
        assert "1 из 3" in panel("Новая авторассылка").text
        STORE.configure(OWNER, key, "senders", [ACCOUNT])
        old_post = post("Привет! Забирай материалы из канала и присоединяйся к обсуждению.")
        STORE.add_content(OWNER, key, old_post)

        # Merely opening, cancelling, or submitting invalid content cannot
        # erase the old saved post, even when the editor is abandoned.
        original = STORE.get(OWNER, key)
        await click("arc:content:" + key)
        assert STORE.get(OWNER, key)["content"] == original["content"]
        await write("Несохранённый новый пост")
        assert STORE.get(OWNER, key)["content"] == original["content"]
        await click("arc:view:" + key)
        assert STORE.get(OWNER, key)["content"] == original["content"]
        await click("arc:content:" + key)
        await write(None)
        assert STORE.get(OWNER, key)["content"] == original["content"]
        await write("Новый пост")
        await click("arc:done:" + key)
        assert STORE.get(OWNER, key)["content"][0]["kwargs"]["text"] == "Новый пост"
        assert await state.get_state() is None

        # Reject a stale editor instead of overwriting newer settings.
        await click("arc:content:" + key)
        await write("Устаревший пост")
        STORE.configure(OWNER, key, "premium_only", True)
        await click("arc:done:" + key)
        assert "Черновик изменился" in panel().text
        assert STORE.get(OWNER, key)["content"][0]["kwargs"]["text"] == "Новый пост"
        await click("arc:view:" + key)
        STORE.configure(OWNER, key, "premium_only", False)

        # Concurrent album parts arrive out of order; saving is explicit and
        # never loses another part through a get/update FSM race.
        await click("arc:content:" + key)
        photo = [dict(file_id="photo", file_unique_id="photo-unique", width=10, height=10)]
        await asyncio.gather(write(None, message_id=91002, photo=photo, media_group_id="mobile-album"),
                             write(None, message_id=91001, photo=photo, media_group_id="mobile-album"))
        assert len((await state.get_data())["ar_content"]) == 2
        with patch.object(ui, "now", return_value=now() + timedelta(seconds=3)):
            await click("arc:done:" + key)
        assert [p["message_id"] for p in STORE.get(OWNER, key)["content"]] == [91001, 91002]
        current = STORE.get(OWNER, key)
        STORE.replace_content(OWNER, key, [old_post], current["revision"])

        # Ordinary card refreshes must not run the expensive audience scan.
        with patch.object(STORE, "audience", side_effect=AssertionError("Unnecessary audience scan")):
            await click("arc:view:" + key)
        panel("Авторассылка · настройки")
        await click("arc:preview:" + key)
        panel("Авторассылка · подтверждение")
        current = STORE.get(OWNER, key)
        STORE.start(OWNER, key, current["revision"])
        await click("arc:view:" + key)
        panel("Авторассылка · работает")
        await click(f"arc:senders:{key}:0")
        assert any(str(ACCOUNT) in b.text for row in panel().reply_markup.inline_keyboard for b in row)
        assert not any(b.callback_data.startswith(("arc:all:", "arc:sender:"))
                       for row in panel().reply_markup.inline_keyboard for b in row)
        account_button = next(b.callback_data for row in panel().reply_markup.inline_keyboard for b in row
                              if b.callback_data.startswith("ara:card:"))
        await click(account_button)
        assert any(b.callback_data == f"arc:senders:{key}:0"
                   for row in panel().reply_markup.inline_keyboard for b in row)

        # Pagination exposes every old campaign and keeps the live rule first.
        for _ in range(14):
            STORE.create(OWNER)
        seen = []
        for page_index in range(3):
            campaigns, actual_page, total = STORE.campaigns(OWNER, page_index)
            assert actual_page == page_index and total == 15
            seen += [row["id"] for row in campaigns]
        assert len(set(seen)) == 15 and seen[0] == key
        await click("arc:home:2")
        assert "Страница 3 из 3" in panel().text
        panel("Рассылки · архив")

        # Destructive actions require confirmation tied to the displayed
        # revision; opening or cancelling the confirmation changes nothing.
        await click("arc:pause:" + key)
        assert any(b.callback_data == f"arc:content:{key}"
                   for row in panel().reply_markup.inline_keyboard for b in row)
        await click(f"arc:content:{key}")
        await write("Edited while paused")
        await click(f"arc:done:{key}")
        assert STORE.get(OWNER, key)["status"] == "paused"
        assert STORE.get(OWNER, key)["content"][0]["kwargs"]["text"] == "Edited while paused"
        await click(f"arc:senders:{key}:0")
        assert any(b.callback_data.startswith(f"arc:sender:{key}:")
                   for row in panel().reply_markup.inline_keyboard for b in row)
        await click(f"arc:preview:{key}")
        assert any(b.callback_data == f"arc:resume:{key}:{STORE.get(OWNER, key)['revision']}"
                   for row in panel().reply_markup.inline_keyboard for b in row)
        revision = STORE.get(OWNER, key)["revision"]
        await click("arc:cancel:" + key)
        assert STORE.get(OWNER, key)["status"] == "paused"
        STORE.status(OWNER, key, "running")
        await click(f"arc:cancel_apply:{key}:{revision}")
        assert STORE.get(OWNER, key)["status"] == "automatic"
        fresh = STORE.create(OWNER)
        await click("arc:discard:" + fresh["id"])
        assert STORE.get(OWNER, fresh["id"])["status"] == "draft"
        STORE.configure(OWNER, fresh["id"], "premium_only", True)
        await click(f"arc:discard_apply:{fresh['id']}:{fresh['revision']}")
        assert STORE.get(OWNER, fresh["id"])["status"] == "draft"
        await click("arc:discard:" + fresh["id"])
        await click(f"arc:discard_apply:{fresh['id']}:{STORE.get(OWNER, fresh['id'])['revision']}")
        assert STORE.get(OWNER, fresh["id"])["status"] == "deleted"
        await click("arc:pause:" + key)
        await click("arc:cancel:" + key)
        await click(f"arc:cancel_apply:{key}:{STORE.get(OWNER, key)['revision']}")
        assert STORE.get(OWNER, key)["status"] == "cancelled"
        await click("arc:delete:" + key)
        assert STORE.get(OWNER, key)["status"] == "cancelled"
        await click(f"arc:delete_apply:{key}:{STORE.get(OWNER, key)['revision']}")
        assert STORE.get(OWNER, key)["status"] == "deleted"

        # History search and entry Back retain the source, status and page.
        worker_id = fixture.repo.snapshot(WORKER)["worker_id"]
        with db.session() as s, s.begin():
            for peer in range(94000, 94008):
                s.add(ReplyOutgoing(id=uuid4().hex, worker_id=worker_id, account_id=ACCOUNT,
                    peer_id=peer, connection_id="owner-mobile", source="request", status="sent",
                    content=json.dumps([old_post]), created_at=now(), available_at=now(), telegram_date=now()))
        await click("arh:list:request:0:1:sent")
        entry = next(button.callback_data for row in panel().reply_markup.inline_keyboard for button in row
                     if (button.callback_data or "").startswith("arh:entry:"))
        await click(entry)
        assert any(button.callback_data == "arh:list:request:0:1:sent"
                   for row in panel().reply_markup.inline_keyboard for button in row)
        await click("arh:search")
        await write("94000")
        assert "История постов по условию" in panel().text and "Отправлено" in panel().text
        assert "Получатель: <code>94000</code>" in panel().text
        panel("История · поиск")
        await click("arh:filters:request:94000:sent")
        check_panel(panel().text, panel().reply_markup)
        await click("ara:search")
        await write(str(WORKER))
        worker_button = next(b.callback_data for row in panel().reply_markup.inline_keyboard for b in row
                             if b.callback_data.startswith("ara:card:"))
        await click(worker_button)
        panel("Карточка траффера")
        assert any(b.callback_data == "ara:found:0" for row in panel().reply_markup.inline_keyboard for b in row)

        config = REQUEST_STORE.snapshot(OWNER)
        REQUEST_STORE.save(OWNER, [old_post], config["revision"])
        await click("arq:home")
        panel("Пост по условию")
        await click("arq:conditions")
        panel("Выбор условия")
        # A paused timer cannot silently resume after its binding changed.
        another = STORE.create(OWNER, automatic=True)
        STORE.configure(OWNER, another["id"], "senders", [ACCOUNT])
        STORE.add_content(OWNER, another["id"], old_post)
        STORE.start(OWNER, another["id"], STORE.get(OWNER, another["id"])["revision"])
        STORE.status(OWNER, another["id"], "paused")
        with db.session() as s, s.begin():
            s.get(ReplyProfile, worker_id).binding_revision += 1
        try:
            STORE.status(OWNER, another["id"], "running")
        except ReplyError:
            pass
        else:
            raise AssertionError("Resumed an automatic rule with an obsolete binding")
        assert STORE.get(OWNER, another["id"])["status"] == "paused"

        # Account posts use the same explicit, atomic editor as the common
        # post. Cancelling or using a stale reset never overwrites a saved post.
        second_account = 8_925_268_999
        fixture.bind(api, WORKER + 1, second_account, "owner-mobile-second")
        custom = STORE.create(OWNER, automatic=True)
        custom_key = custom["id"]
        STORE.configure(OWNER, custom_key, "senders", [ACCOUNT, second_account])
        STORE.replace_content(OWNER, custom_key, [post("Common")], STORE.get(OWNER, custom_key)["revision"])
        await click(f"arc:posts:{custom_key}:0")
        assert sum("общий" in b.text for row in panel().reply_markup.inline_keyboard for b in row) >= 2
        panel("Посты аккаунтов · общий")
        await click(f"arc:ac:{custom_key}:{second_account}")
        await write("Unsaved custom")
        await click(f"arc:ap:{custom_key}:{second_account}")
        assert str(second_account) not in STORE.get(OWNER, custom_key)["account_posts"]
        await click(f"arc:ac:{custom_key}:{second_account}")
        await write("Own for second")
        await click(f"arc:done:{custom_key}")
        assert STORE.get(OWNER, custom_key)["account_posts"][str(second_account)][0]["kwargs"]["text"] == "Own for second"
        assert "Используется свой пост" in panel("Пост аккаунта · отдельный").text
        STORE.replace_content(OWNER, custom_key, [post("Changed common")], STORE.get(OWNER, custom_key)["revision"])
        assert STORE.get(OWNER, custom_key)["account_posts"][str(second_account)][0]["kwargs"]["text"] == "Own for second"
        await click(f"arc:reset:{custom_key}:{second_account}")
        assert str(second_account) in STORE.get(OWNER, custom_key)["account_posts"]
        revision = STORE.get(OWNER, custom_key)["revision"]
        STORE.configure(OWNER, custom_key, "premium_only", True)
        await click(f"arc:rp:{custom_key}:{second_account}:{revision}")
        assert str(second_account) in STORE.get(OWNER, custom_key)["account_posts"]
        await click(f"arc:reset:{custom_key}:{second_account}")
        await click(f"arc:rp:{custom_key}:{second_account}:{STORE.get(OWNER, custom_key)['revision']}")
        assert str(second_account) not in STORE.get(OWNER, custom_key)["account_posts"]
        assert "Используется общий пост" in panel().text
        for aid in (ACCOUNT, second_account):
            STORE.replace_account_content(OWNER, custom_key, aid, [post(f"Own {aid}")], STORE.get(OWNER, custom_key)["revision"])
        STORE.configure(OWNER, custom_key, "content", [])
        STORE.clear_account_content(OWNER, custom_key, ACCOUNT, STORE.get(OWNER, custom_key)["revision"])
        await click(f"arc:preview:{custom_key}")
        assert "не задан пост" in panel().text
        assert any(b.callback_data == f"arc:view:{custom_key}"
                   for row in panel().reply_markup.inline_keyboard for b in row)
        STORE.replace_account_content(OWNER, custom_key, ACCOUNT, [post(f"Own {ACCOUNT}")], STORE.get(OWNER, custom_key)["revision"])
        await click(f"arc:view:{custom_key}")
        assert "3 из 3" in panel("Все аккаунты · свои посты").text
        await click(f"arc:preview:{custom_key}")
        assert any(b.callback_data == f"arc:launch:{custom_key}:{STORE.get(OWNER, custom_key)['revision']}"
                   for row in panel().reply_markup.inline_keyboard for b in row)
        await click(f"arc:posts:{custom_key}:0")
        assert sum("свой пост" in b.text for row in panel().reply_markup.inline_keyboard for b in row) == 2
        await click(f"arc:av:{custom_key}:{second_account}")
        assert any(isinstance(call, SendMessage) and call.text == f"Own {second_account}" for call in api.calls)
        with patch.object(STORE, "campaigns", side_effect=SQLAlchemyError("Injected SQL error")):
            await click("arc:home")
            assert "временно недоступны" in panel().text
        assert not errors, errors
        if output:
            output = Path(output)
            output.parent.mkdir(parents=True, exist_ok=True)
            output.write_text(json.dumps(snapshots, ensure_ascii=False, indent=2), encoding="utf-8")
    finally:
        await ui.ADMIN_ENGINE.close()
        await bot.session.close()
    print("OWNER_MOBILE_OK: account posts, shared fallback, explicit saves, confirmations, pagination, scoped history and SQL recovery")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--preview-data")
    args = parser.parse_args()

    async def run():
        try:
            await checks(args.preview_data)
        finally:
            await db.async_engine.dispose()
    try:
        db.ensure_schema()
        if sys.platform == "win32":
            asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
        asyncio.run(run())
    finally:
        db.engine.dispose()
        fixture.fixture.scratch.cleanup()
