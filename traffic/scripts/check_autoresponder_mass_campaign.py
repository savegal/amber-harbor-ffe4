"""One-off mass delivery, owner controls and the final recipient guard."""

# ruff: noqa: E402 -- the fixture configures an isolated DB before app imports.
from __future__ import annotations

import asyncio
from datetime import timedelta
import json
import os
from pathlib import Path
import sys
from unittest.mock import patch
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import check_autoresponder_regressions as fixture
from scripts.check_autoresponder_admin import API
from aiogram import Bot
from aiogram.methods import EditMessageText, SendMessage
from aiogram.types import Update
from sqlalchemy import select

import autoresponder_admin_store as store_module
from autoresponder_admin import ADMIN_ENGINE
from autoresponder_admin_store import AdminStore, STORE, _broadcast_delay, history_csv
from autoresponder_models import ReplyConnection, ReplyContact, ReplyOutgoing
from autoresponder_service import AUTOMATION, ReplyError, now


db, repo = fixture.db, fixture.repo
OWNER, A, B = 999, 81001, 81002
FIRST, SECOND = 82001, 82002


async def checks():
    api = API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    AUTOMATION.pacer.wait = fixture.no_wait
    panels = []
    with db.session() as s, s.begin():
        s.add(db.Worker(tg_id=OWNER, display_name="Owner", is_approved=True))
    fixture.bind(api, A, FIRST, "mass-a")
    fixture.bind(api, B, SECOND, "mass-b")
    at = now()
    with db.session() as s, s.begin():
        s.add_all([
            ReplyContact(account_id=FIRST, peer_id=83001, incoming_at=at - timedelta(hours=2), premium=False),
            ReplyContact(account_id=SECOND, peer_id=83001, incoming_at=at - timedelta(hours=1), premium=True),
            ReplyContact(account_id=FIRST, peer_id=83002, incoming_at=at - timedelta(hours=3), premium=True),
            ReplyContact(account_id=FIRST, peer_id=83003, incoming_at=at - timedelta(hours=25)),
            ReplyContact(account_id=FIRST, peer_id=83004, incoming_at=at - timedelta(hours=1)),
            ReplyContact(account_id=FIRST, peer_id=83005),
            ReplyContact(account_id=SECOND, peer_id=83006, incoming_at=at - timedelta(minutes=10)),
            db.GreetingBlacklistId(user_tg_id=83004, source="manual", added_by=OWNER),
            ReplyOutgoing(id=uuid4().hex, worker_id=repo.snapshot(B)["worker_id"], account_id=SECOND,
                peer_id=83001, connection_id="mass-b", source="broadcast", status="sent",
                content="[]", created_at=at, finished_at=at, available_at=at),
        ])
        s.add_all(ReplyContact(account_id=FIRST, peer_id=peer, incoming_at=at - timedelta(minutes=5))
                  for peer in range(83100, 83203))

    async def click(callback, snapshot=None):
        start = len(api.calls)
        await fixture.feed(bot, OWNER, callback)
        panel = next(call for call in reversed(api.calls[start:])
                     if isinstance(call, (SendMessage, EditMessageText)) and call.reply_markup)
        if snapshot:
            rows = panel.reply_markup.inline_keyboard
            panels.append(dict(name=snapshot, text=panel.text,
                rows=[[b.text for b in row] for row in rows],
                styles=[[b.style for b in row] for row in rows]))
        return {b.callback_data: b for row in panel.reply_markup.inline_keyboard for b in row}

    async def write(text, message_id):
        await fixture.fixture.app.dp.feed_update(bot, Update.model_validate(dict(
            update_id=message_id, message=dict(message_id=message_id, date=int(now().timestamp()),
                chat=dict(id=OWNER, type="private"), from_user=dict(id=OWNER, is_bot=False, first_name="Owner"),
                text=text)), context={"bot": bot}))

    root = await click("ara:home", "Панель управления")
    assert root["arc:mass_new"].style == "primary"
    assert root["ars:conversion:0:0"].style == "primary"
    await click("arc:mass_new", "Рассылка по всем · черновик")
    assert "3–10 сек." in panels[-1]["text"]
    draft, = STORE.recent(OWNER)
    key = draft["id"]
    assert STORE.get(OWNER, key)["mass"] and draft["senders"] == [FIRST, SECOND] and draft["recipient_limit"] == 0
    assert STORE.audience(OWNER, key)["fresh_count"] == 106
    STORE.configure(OWNER, key, "senders", [FIRST])
    assert STORE.audience(OWNER, key)["fresh_count"] == 105
    STORE.configure(OWNER, key, "premium_only", True)
    assert STORE.audience(OWNER, key)["fresh_count"] == 1
    STORE.configure(OWNER, key, "senders", [FIRST, SECOND])
    assert STORE.audience(OWNER, key)["fresh_count"] == 2
    STORE.configure(OWNER, key, "premium_only", False)

    await click(f"arc:limit:{key}", "Лимит получателей")
    await write("1000", 92001)
    assert STORE.get(OWNER, key)["recipient_limit"] == 1000
    await click(f"arc:unlimited:{key}")
    assert STORE.get(OWNER, key)["recipient_limit"] == 0
    await click(f"arc:content:{key}")
    await write("Пост для всех доступных диалогов", 92002)
    await click(f"arc:done:{key}")
    preview = await click(f"arc:preview:{key}", "Рассылка по всем · подтверждение")
    assert "3–10 сек." in panels[-1]["text"]
    revision = STORE.get(OWNER, key)["revision"]
    launch = f"arc:launch:{key}:{revision}"
    assert preview[launch].style == "success"
    assert STORE.report(OWNER, key) == {}
    await click(launch)
    await asyncio.wait_for(asyncio.gather(*list(ADMIN_ENGINE.tasks.values())), 10)
    assert STORE.get(OWNER, key)["status"] == "running"
    with db.session() as s:
        rows = {row.peer_id: row for row in s.scalars(select(ReplyOutgoing).where(ReplyOutgoing.campaign_id == key))}
        assert len(rows) == 106
        assert rows[83001].account_id == SECOND
        assert not {83003, 83004, 83005}.intersection(rows)
    assert STORE.next_id() == rows[83002].id, "The oldest eligible dialog should be serviced first"

    delays = {_broadcast_delay(f"mtest{peer}", 1, mass=True) for peer in range(83000, 83256)}
    assert delays == set(range(3, 11))
    clock = [now()]
    with patch.object(store_module, "now", side_effect=lambda: clock[0]):
        await ADMIN_ENGINE.process(bot, rows[83001].id)
        assert STORE.next_id() is None
        gap = _broadcast_delay(rows[83001].id, 1, mass=True)
        clock[0] += timedelta(seconds=gap, milliseconds=-1)
        await ADMIN_ENGINE.process(bot, rows[83002].id)
        assert STORE.entry(OWNER, rows[83002].id)["status"] == "pending"
        assert AdminStore().next_id() is None
        clock[0] += timedelta(milliseconds=1)
        assert STORE.next_id() == rows[83002].id
    sent = STORE.entry(OWNER, rows[83001].id)
    assert sent["status"] == "sent"  # Despite the prior campaign and no auto reply.
    with db.session() as s, s.begin():
        s.add(db.GreetingBlacklistId(user_tg_id=83002, source="manual", added_by=OWNER))
    with patch.object(store_module, "now", return_value=now() + timedelta(seconds=30)):
        await ADMIN_ENGINE.process(bot, rows[83002].id)
        api.fail_next = "bad"
        await ADMIN_ENGINE.process(bot, rows[83100].id)
    assert STORE.entry(OWNER, rows[83002].id)["status"] == "skipped"
    assert STORE.entry(OWNER, rows[83100].id)["status"] == "failed"
    totals, senders, issues = STORE.mass_report(OWNER, key)
    assert totals == {"pending": 103, "sent": 1, "skipped": 1, "failed": 1}
    assert {row["id"] for row in senders} == {FIRST, SECOND}
    assert {row[0] for row in issues} == {"skipped", "failed"}
    export, _, count = STORE.history(OWNER, campaign=key, export=True)
    csv = history_csv(export).decode("utf-8-sig")
    assert count == 106 and "Пост JSON" not in csv.splitlines()[0]
    assert ";failed;" in csv and ";skipped;" in csv
    report = await click(f"arc:results:{key}:0", "Отчёт по рассылке")
    assert {f"arh:list:{key}:0:0:failed", f"arh:list:{key}:0:0:skipped", f"arh:csv:{key}:0"} <= report.keys()
    await click(f"arc:pause:{key}", "Рассылка по всем · пауза")
    try:
        STORE.configure(OWNER, key, "recipient_limit", 1)
    except ReplyError:
        pass
    else:
        raise AssertionError("A paused mass campaign must preserve its saved audience")
    assert STORE.report(OWNER, key) == totals
    with db.session() as s, s.begin():
        s.get(ReplyConnection, "mass-a").can_reply = False
    await click(f"arc:resume:{key}:{STORE.get(OWNER, key)['revision']}")
    await asyncio.wait_for(asyncio.gather(*list(ADMIN_ENGINE.tasks.values())), 10)
    assert STORE.get(OWNER, key)["status"] == "running"
    with patch.object(store_module, "now", return_value=now() + timedelta(minutes=2)):
        await ADMIN_ENGINE.process(bot, rows[83101].id)
        await ADMIN_ENGINE.process(bot, rows[83006].id)
    assert STORE.entry(OWNER, rows[83101].id)["status"] == "skipped"
    assert STORE.entry(OWNER, rows[83006].id)["status"] == "sent"
    await click(f"arc:pause:{key}")
    confirmation = await click(f"arc:cancel:{key}", "Отмена очереди")
    cancel = next(value for value in confirmation if value.startswith("arc:cancel_apply:"))
    assert confirmation[cancel].style == "danger"
    await click(cancel)
    assert STORE.report(OWNER, key) == {"cancelled": 101, "sent": 2, "skipped": 2, "failed": 1}
    assert STORE.get(OWNER, key)["status"] == "cancelled"
    with db.session() as s, s.begin():
        s.get(ReplyConnection, "mass-a").can_reply = True

    capped = STORE.create(OWNER, mass=True)["id"]
    STORE.configure(OWNER, capped, "recipient_limit", 1)
    STORE.replace_content(OWNER, capped, STORE.get(OWNER, key)["content"], STORE.get(OWNER, capped)["revision"])
    STORE.start(OWNER, capped, STORE.get(OWNER, capped)["revision"])
    assert STORE.report(OWNER, capped) == {"pending": 1}
    with db.session() as s:
        assert s.scalar(select(ReplyOutgoing.peer_id).where(ReplyOutgoing.campaign_id == capped)) == 83001
    output = Path(".runtime/autoresponder-mass-preview")
    output.mkdir(parents=True, exist_ok=True)
    (output / "panels.json").write_text(json.dumps(panels, ensure_ascii=False), encoding="utf-8")
    await bot.session.close()
    print("PASS mass audience includes prior recipients, deduplicates accounts, and supports 100+ contacts")
    print("PASS mass pacing of 3–10 seconds across accounts, owner menus, delivery, blacklist and cancellation")


if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

    async def run():
        try:
            await checks()
        finally:
            await ADMIN_ENGINE.close()
            await db.async_engine.dispose()

    try:
        db.ensure_schema()
        asyncio.run(run())
    finally:
        db.engine.dispose()
        fixture.fixture.scratch.cleanup()
