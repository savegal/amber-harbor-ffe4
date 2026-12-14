"""Responder states, real Rich navigation, owner controls and mobile snapshots."""
# ruff: noqa: E402 -- disposable fixture configuration precedes app imports.
from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import sys
import threading
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import check_autoresponder_regressions as fixture
from scripts.check_rich_interface import RichAPI, CheckedRich, callbacks, rich_calls
from aiogram import Bot
from aiogram.methods import GetBusinessConnection
from aiogram.types import Message
from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.base import StorageKey
from sqlalchemy import event, select
from autoresponder_admin_store import STORE
from autoresponder_models import ReplyAccount, ReplyConnection, ReplyProfile, ReplyInbox, ReplyJob
from autoresponder_presentation import responder_state, worker_home, rich_article
from autoresponder_service import ReplyError
from autoresponder_ui import dashboard_keyboard, rich_dashboard, restricted_panel
from autoresponder_owner_views import control_panel, worker_card_panel
import autoresponder_admin as admin_ui
import autoresponder_service as service

db, repo = fixture.db, fixture.repo
OWNER = 999


async def checks():
    api = RichAPI()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    errors = []
    async def capture_error(error):
        errors.append(error.exception)
        return True
    fixture.fixture.app.dp.errors.register(capture_error)
    with db.session() as s, s.begin():
        s.add_all([db.Worker(tg_id=tg, display_name=f"Worker {tg}", is_approved=True) for tg in (OWNER, 30110, 30111, 30112)])
    ids = {}
    for offset in range(1, 9):
        tg, account, key = 30100 + offset, 40100 + offset, f"v2-{offset}"
        fixture.bind(api, tg, account, key)
        ids[tg] = repo.snapshot(tg)["worker_id"]
    repo.change(30102, "enabled", False)
    repo.snapshot(30111)  # Opened the section but has not connected an account.
    with db.session() as s, s.begin():
        s.get(ReplyConnection, "v2-3").enabled = False
        s.get(ReplyConnection, "v2-4").can_reply = False
        s.get(ReplyProfile, ids[30105]).button_url = ""
        s.get(db.Worker, ids[30106]).is_blocked = True
        s.add(db.Worker(tg_id=40107, display_name="New primary identity", is_approved=True))
        s.get(ReplyAccount, 40108).worker_id = None
        empty_id = s.scalar(select(db.Worker.id).where(db.Worker.tg_id == 30112))
    repo.set_worker_access(OWNER, empty_id, True, 0)
    summary = STORE.summary(OWNER)
    assert summary["states"] == {"running": 1, "paused": 1, "attention": 5, "setup": 2, "denied": 1}, summary["states"]
    assert summary["participants"] == 10 and summary["running"] == 1
    expected = {30101: "running", 30102: "paused", 30103: "attention", 30104: "attention", 30105: "setup", 30106: "attention", 30107: "attention", 30108: "attention", 30111: "setup", 30112: "denied"}
    all_rows = []
    for page in (0, 1):
        records, actual_page, total = STORE.users(OWNER, "configured", page)
        assert actual_page == page and total == 10
        all_rows += records
    assert len({row["id"] for row in all_rows}) == 10
    assert {row["tg_id"]: row["responder_state"] for row in all_rows} == expected
    for row in all_rows:
        card = STORE.card(OWNER, row["id"])
        assert responder_state(card["responder_data"])[0] == row["responder_state"], row
    for state, count in summary["states"].items():
        rows, _page, total = STORE.users(OWNER, state)
        assert total == count and all(row["responder_state"] == state for row in rows)
    with db.session() as s, s.begin():
        settings = s.get(ReplyProfile, ids[30105])
        old_text = settings.reply_text
        settings.reply_text, settings.button_url = "\n\t\u00a0 ", "https://t.me/test"
    blank_card = STORE.card(OWNER, ids[30105])
    assert responder_state(blank_card["responder_data"])[0] == "setup"
    assert STORE.users(OWNER, "setup", query="30105")[2] == 1
    with db.session() as s, s.begin():
        settings = s.get(ReplyProfile, ids[30105])
        settings.reply_text, settings.button_url = old_text, ""
    assert STORE.users(OWNER, "all", query="30110")[2] == 1
    assert STORE.users(OWNER, "configured", query="30110")[2] == 0
    select_count = []
    def track(_conn, _cursor, statement, *_args):
        if statement.lstrip().upper().startswith("SELECT"):
            select_count.append(statement)
    event.listen(db.engine, "before_cursor_execute", track)
    try:
        STORE.users(OWNER, "configured")
    finally:
        event.remove(db.engine, "before_cursor_execute", track)
    assert len(select_count) <= 4, "Account-list SQL must be bounded, not one query per worker"
    fixture.capture("v2-1", 700001)
    inbox = repo.claim(ReplyInbox)
    repo.apply_inbox(inbox["id"])
    job = repo.claim(ReplyJob)
    assert job is not None
    with db.session() as s, s.begin():
        s.get(ReplyJob, job["id"]).status = "sending"
    assert STORE.summary(OWNER)["reply_queue"] == STORE.card(OWNER, ids[30101])["queued"] == repo.snapshot(30101)["queued"] == 1
    with db.session() as s, s.begin():
        s.get(ReplyJob, job["id"]).status = "queued"
    summary = STORE.summary(OWNER)
    try:
        STORE.summary(30101)
    except ReplyError:
        pass
    else:
        raise AssertionError("Owner data became accessible to a worker")
    print("PASS mutually exclusive live states, matching counters/filters/cards, scope and bounded SQL")

    previews = []
    def capture(name, panel, markup):
        CheckedRich(panel.rich_html)
        assert len(panel.encode("utf-16-le")) // 2 < 4096
        assert all(len(row) <= 2 for row in markup.inline_keyboard)
        for row in markup.inline_keyboard:
            for button in row:
                assert not button.callback_data or len(button.callback_data.encode()) <= 64
        previews.append({"name": name, "text": str(panel), "rich_html": panel.rich_html,
                         "rows": [[b.text for b in row] for row in markup.inline_keyboard]})

    await fixture.feed(bot, OWNER, "ara:home")
    root = rich_calls(api)[-1]
    assert "Одобрены:" not in root.rich_message["html"]
    assert "ara:users:attention:0" in callbacks(root.reply_markup)
    text, rows = control_panel(summary)
    capture("Центр управления", text, fixture.fixture.ui.keyboard(rows))
    state = FSMContext(fixture.fixture.app.dp.storage, StorageKey(bot_id=bot.id, chat_id=OWNER, user_id=OWNER))
    await fixture.feed(bot, OWNER, "ara:users:configured:1")
    await fixture.feed(bot, OWNER, "ara:filters")
    assert "ara:users:configured:1" in callbacks(rich_calls(api)[-1].reply_markup)
    await fixture.feed(bot, OWNER, "ara:users:configured:1")
    page_records = STORE.users(OWNER, "configured", 1)[0]
    await fixture.feed(bot, OWNER, f"ara:card:{page_records[0]['id']}")
    assert "ara:users:configured:1" in callbacks(rich_calls(api)[-1].reply_markup)
    await fixture.feed(bot, OWNER, "ara:search")
    assert "ara:users:configured:1" in callbacks(rich_calls(api)[-1].reply_markup)
    await fixture.feed(bot, OWNER, "ara:users:attention:0")
    await fixture.feed(bot, OWNER, f"ara:card:{ids[30101]}")
    deny_button = next(b.callback_data for row in rich_calls(api)[-1].reply_markup.inline_keyboard for b in row if (b.callback_data or "").startswith("ara:access:"))
    await fixture.feed(bot, OWNER, deny_button)
    assert STORE.card(OWNER, ids[30101])["access_denied"]
    await fixture.feed(bot, 30101, "ar:toggle")
    assert "запретил" in rich_calls(api)[-1].rich_message["html"]
    await fixture.feed(bot, OWNER, f"ara:card:{ids[30101]}")
    allow_button = next(b.callback_data for row in rich_calls(api)[-1].reply_markup.inline_keyboard for b in row if (b.callback_data or "").startswith("ara:access:"))
    await fixture.feed(bot, OWNER, allow_button)
    assert not repo.snapshot(30101)["enabled"]
    await fixture.feed(bot, OWNER, deny_button)  # Stale revision cannot re-ban.
    assert not STORE.card(OWNER, ids[30101])["access_denied"]
    repo.change(30101, "enabled", True)
    before = len(rich_calls(api))
    await fixture.feed(bot, 30102, "ara:home")
    assert len(rich_calls(api)) == before, "An unauthorized worker must not receive the control panel"
    denied_text = str(getattr(api.calls[-1], "text", "")).lower()
    assert "доступ" in denied_text or "владельц" in denied_text
    print("PASS owner-only Rich navigation, pagination, filter/search return, direct restriction and stale controls")

    await fixture.feed(bot, 30102, "ar:home")
    start = next(cb for cb in callbacks(rich_calls(api)[-1].reply_markup) if cb.startswith("ar:run:1:"))
    await fixture.feed(bot, 30102, start)
    first_run = repo.snapshot(30102)
    assert first_run["enabled"]
    fixture.capture("v2-2", 700002)
    inbox = repo.claim(ReplyInbox)
    repo.apply_inbox(inbox["id"])
    assert repo.snapshot(30102)["queued"] == 1
    await fixture.feed(bot, 30102, start)
    repeated = repo.snapshot(30102)
    assert repeated["enabled"] and repeated["revision"] == first_run["revision"] and repeated["queued"] == 1
    pause = next(cb for cb in callbacks(rich_calls(api)[-1].reply_markup) if cb.startswith("ar:run:0:"))
    await fixture.feed(bot, 30102, pause)
    paused = repo.snapshot(30102)
    await fixture.feed(bot, 30102, pause)
    assert not repo.snapshot(30102)["enabled"] and repo.snapshot(30102)["revision"] == paused["revision"]
    await fixture.feed(bot, 30102, start)
    assert not repo.snapshot(30102)["enabled"] and repo.snapshot(30102)["queued"] == 0
    print("PASS repeated run/pause clicks preserve state and fresh queues; stale start cannot undo a later pause")

    revision = repo.snapshot(30102)["revision"]
    barrier = threading.Barrier(2)
    def simultaneous_read(_conn, _cursor, statement, *_args):
        if statement.lstrip().startswith("SELECT ar_profiles.worker_id"):
            barrier.wait(timeout=10)
    use_barrier = db.engine.dialect.name == "sqlite"
    if use_barrier:
        event.listen(db.engine, "after_cursor_execute", simultaneous_read)
    try:
        with patch.object(service, "_cancel", wraps=service._cancel) as cancel:
            with ThreadPoolExecutor(max_workers=2) as pool:
                futures = [pool.submit(repo.change, 30102, "enabled", True, expected_revision=revision) for _ in range(2)]
                for future in futures:
                    future.result(timeout=20)
            assert cancel.call_count == 1, "Concurrent duplicate starts must not invalidate a fresh queue twice"
    finally:
        if use_barrier:
            event.remove(db.engine, "after_cursor_execute", simultaneous_read)
    current = repo.snapshot(30102)
    assert current["enabled"] and current["revision"] == revision + 1
    repo.change(30102, "enabled", False)
    print("PASS concurrent duplicate starts change the revision and cancel the old queue only once")

    for tg, label in ((30101, "Траффер · работает"), (30102, "Траффер · пауза"), (30103, "Траффер · отключён"), (30104, "Траффер · нет права ответа"), (30105, "Траффер · нужна ссылка"), (30111, "Траффер · первый запуск")):
        profile = repo.snapshot(tg)
        panel, markup = rich_dashboard(profile), dashboard_keyboard(profile)
        capture(label, panel, markup)
        cbs = callbacks(panel.rich_markup)
        if profile["active_account_id"]:
            assert {"ar:preview", "ar:edit:reply_text", "ar:edit:button_url"} <= cbs
            assert "Настройки ответа</summary>" not in panel.rich_html, "Primary editors must stay visible"
            if tg in {30103, 30104}:
                assert "ar:refresh" in cbs, "Checking a recoverable connection must not require an extra menu"
        else:
            assert cbs == {"ar:connect", "ar:help", "profile"}
        assert not any(cb.startswith(("arc:", "arq:", "ara:")) for cb in cbs)
    owner_profile = {**repo.snapshot(30101), "is_owner": True}
    owner_callbacks = callbacks(dashboard_keyboard(owner_profile))
    assert "ara:home" in owner_callbacks
    assert not any(cb.startswith(("arc:", "arq:")) for cb in owner_callbacks), "Use one management entry instead of duplicate owner menus"
    panel, markup = restricted_panel()
    capture("Траффер · запрет", panel, markup)
    info = STORE.card(OWNER, ids[30104])
    card, rows = worker_card_panel(info, owner_target=False, date_label=admin_ui.date)
    capture("Карточка · проблема", card, fixture.fixture.ui.keyboard(rows))
    await fixture.feed(bot, 30104, "ar:home")
    before = sum(isinstance(call, GetBusinessConnection) for call in api.calls)
    await fixture.feed(bot, 30104, "ar:refresh")
    assert sum(isinstance(call, GetBusinessConnection) for call in api.calls) > before
    # Duplicate names without usernames remain distinguishable in the list.
    with db.session() as s, s.begin():
        for tg in (30101, 30102):
            worker = s.get(db.Worker, ids[tg])
            worker.display_name, worker.username = "Одинаковое имя", None
    list_message = Message.model_validate({
        "message_id": 900, "date": int(fixture.now().timestamp()),
        "chat": {"id": OWNER, "type": "private"},
        "from_user": {"id": bot.id, "is_bot": True, "first_name": "Bot"},
        "text": "Panel",
    }, context={"bot": bot})
    # Search for either worker even when the directory spans several pages.
    for tg in (30101, 30102):
        await admin_ui.users(list_message, OWNER, "all", 0, str(tg))
        target = [b for row in rich_calls(api)[-1].reply_markup.inline_keyboard for b in row if b.callback_data == f"ara:card:{ids[tg]}"]
        assert len(target) == 1 and str(tg) in target[0].text
    for route in ("ar:home", "ar:account", "ar:settings", "ar:help", "ar:guide", "ar:rules"):
        before = len(rich_calls(api))
        await fixture.feed(bot, 30102, route)
        assert len(rich_calls(api)) > before
    # Multiline names and escaped text must survive native block conversion.
    CheckedRich(rich_article("<b>Name\nsecond line</b>\nState\n\n<blockquote>&lt;bad&gt;</blockquote>").rich_html)
    output = Path(".runtime/autoresponder-v2-preview")
    output.mkdir(parents=True, exist_ok=True)
    (output / "panels.json").write_text(json.dumps(previews, ensure_ascii=False, indent=2), encoding="utf-8")
    await state.clear()
    assert not errors, errors
    await bot.session.close()
    print("PASS visible primary actions, distinct setup/problem screens, single owner entry and mobile snapshots")
    print("AUTORESPONDER_INTERFACE_V2_OK")


if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    async def run():
        try:
            await checks()
        finally:
            await db.async_engine.dispose()
    try:
        db.ensure_schema()
        asyncio.run(run())
    finally:
        db.engine.dispose()
        fixture.fixture.scratch.cleanup()
