"""Offline transition opt-in, reporting, rejoin, permissions and crash checks."""
import asyncio
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace as Obj
from unittest.mock import AsyncMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
scratch = TemporaryDirectory(ignore_cleanup_errors=True)
os.environ.update(PROXIMA_DISABLE_DOTENV="true", DATABASE_URL=f"sqlite:///{scratch.name}/audit.db",
                  APP_ENV="development", ADMIN_IDS="999", BOT_TOKEN="123456:TESTTOKEN")

from aiogram.exceptions import TelegramRetryAfter
from aiogram.methods import UnbanChatMember
from aiogram.types import User
from sqlalchemy import select

import app
import db
import transition_cleanup as tc
import transition_runtime as tr
from membership_service import ingest_membership_event
from telegram_mutations import TelegramMutationGate

CID, OWNER = -100001, 7100


def due(tid):
    with db.session() as s, s.begin():
        cfg = s.get(tc.Cleanup, tid)
        if cfg.mode != "off":
            cfg.next_at = tc.now()
    return tc.claim()


def panel(tid, action="view", token=None):
    return tc.configure(tid, OWNER, action, token)


def invalid(fn):
    try:
        fn()
    except ValueError:
        return
    raise AssertionError("unexpected acceptance")


class Bot:
    id = 123456
    public = True
    admin = True
    removed = []
    switched = False

    async def get_chat(self, cid):
        return Obj(id=cid, type="channel", username="demo" if self.public else None)

    async def get_chat_member(self, cid, uid):
        assert cid == CID
        if uid in {OWNER, self.id}:
            return Obj(status="administrator", can_restrict_members=self.admin)
        user = User(id=uid, first_name="Test", is_bot=uid == 14,
                    is_premium=True if uid in {11, 12} or self.switched else None)
        return Obj(user=user, status={13: "administrator", 15: "kicked"}.get(uid, "member"))

    async def unban_chat_member(self, cid, uid, *, only_if_banned):
        assert cid == CID and only_if_banned is False and uid not in self.removed
        self.removed.append(uid)
        return True


async def controls(bot, tid):
    from aiogram import Dispatcher

    dispatcher = Dispatcher()
    tc.register(dispatcher)
    callback = dispatcher.callback_query.handlers[0].callback
    event = Obj(bot=bot, from_user=Obj(id=OWNER), message=Obj(chat=Obj(type="private")), answer=AsyncMock())
    bot.get_chat_member_count = AsyncMock(return_value=21)
    with patch.object(tc, "edit_panel", AsyncMock()) as edit:
        async def click(data):
            event.data = data
            await callback(event)
            args = edit.call_args.args
            return args[2], {b.callback_data.split(":")[1]: b.callback_data
                             for row in args[3].inline_keyboard for b in row if b.callback_data.startswith("ta:")}
        text, actions = await click(f"ta:view:{tid}")
        assert "выключена" in text and "on" not in actions
        text, actions = await click(actions["ask"])
        assert "Эффект не подтверждён" in text and "Включить чистку" in text and tc.claim() is None
        old = actions["on"]
        text, actions = await click(old)
        assert "включена" in text and "off" in actions
        text, _ = await click(actions["off"])
        assert "выключена" in text and tc.claim() is None
        await click(old)
        assert event.answer.call_args.kwargs["show_alert"] and panel(tid)[1].mode == "off"


async def main():
    db.ensure_schema()
    bot = Bot()
    with db.session() as s, s.begin():
        worker = db.Worker(tg_id=OWNER, display_name="W", is_approved=True)
        s.add(worker)
        s.flush()
        tid, other, pending = [tr.save_binding_tx(s, worker_id=worker.id, channel_id=cid,
            channel_title="A & B", channel_username="demo", message_id=3, snapshot={"kind": "text"},
            awaiting_confirmation=cid == CID - 2).id for cid in (CID, CID - 1, CID - 2)]
        for uid in range(2, 16):
            s.add(db.MembershipState(channel_id=CID, user_tg_id=uid, is_present=True, status="member"))
        s.add(db.MembershipState(channel_id=CID - 1, user_tg_id=1, is_present=True, status="member"))
    ingest_membership_event(db.session, bot_id=bot.id, update_id=1, channel_id=CID, affected_user_tg_id=1,
                            old_status="left", new_status="member")
    assert tc.claim() is None
    invalid(lambda: tc.configure(tid, OWNER + 1))
    invalid(lambda: panel(pending))
    await controls(bot, tid)
    channel, cfg = panel(tid)
    assert cfg.mode == "off" and tc.claim() is None
    text, kb = tc.panel(channel, cfg, tc.totals(tid, CID), 90)
    assert "Эффект не подтверждён" in text and "A &amp; B" in text and "90" in text
    assert "Ожидают проверки" in text and "(0,0%)" not in text
    sampled, _ = tc.panel(channel, cfg, (2, 8, 5, 3, 0), 90)
    assert "(20,0%)" in sampled and "среди проверенных" in sampled
    assert kb.inline_keyboard[0][0].style == "primary"
    confirm, controls_kb = tc.panel(channel, cfg, (2, 8, 5, 3, 0), 90, confirm=True)
    assert "9 из 10" in confirm and "автоматически не вернутся" in confirm
    assert [row[0].callback_data.split(":")[1] for row in controls_kb.inline_keyboard] == ["on", "view"]
    assert controls_kb.inline_keyboard[0][0].style == "danger"
    assert all(len(b.callback_data.encode()) <= 64 for row in kb.inline_keyboard for b in row)
    assert tc.totals(tid, CID) == (0, 0, 15, 0, 0), tc.totals(tid, CID)
    assert "ta:view" in str(app._transition_menu_markup(tr.worker_transition_summary(worker.id, tid)))
    assert "ta:view" not in str(app._transition_menu_markup(tr.worker_transition_summary(worker.id, pending)))
    panel(tid, "scan", cfg.generation)
    for _ in range(15):
        job = due(tid)
        assert job and job.cid == CID and not job.clean and tc.claim() is None
        await tc.process(bot, job)
    assert due(tid) is None and not bot.removed and panel(tid)[1].mode == "off"
    assert tc.totals(tid, CID) == (2, 10, 0, 0, 0), tc.totals(tid, CID)
    invalid(lambda: panel(tid, "on", cfg.generation))
    cfg = panel(tid, "on", panel(tid)[1].generation)[1]
    for _ in range(10):
        job = due(tid)
        assert job
        await tc.process(bot, job)
        if bot.removed:
            wait = (panel(tid)[1].next_at.replace(tzinfo=tc.timezone.utc) - tc.now()).total_seconds()
            assert 87 <= wait <= 181
    assert bot.removed == list(range(2, 11)), bot.removed
    assert tc.totals(tid, CID) == (2, 1, 0, 9, 0)
    assert due(tid) is None and panel(other)[1].mode == "off"
    print("PASS: 10 regular, 2 Premium, admin, bot, banned, dry run and exactly 9 removals")
    with db.session() as s, s.begin():
        s.scalar(select(tc.Member).where(tc.Member.channel_id == CID, tc.Member.user_tg_id == 2)).revision += 1
        s.add(tc.Member(channel_id=CID, user_tg_id=16, status="member", is_present=True))
    job = due(tid)
    assert job.uid == 2
    await tc.process(bot, job)
    assert len(bot.removed) == 9
    job = due(tid)
    assert job.uid == 16
    panel(tid, "off", cfg.generation)
    await tc.process(bot, job)
    assert len(bot.removed) == 9 and due(tid) is None
    cfg = panel(tid, "on", panel(tid)[1].generation)[1]
    bot.admin = False
    await tc.process(bot, due(tid))
    assert panel(tid)[1].mode == "off"
    bot.admin, bot.public = True, False
    cfg = panel(tid, "on", panel(tid)[1].generation)[1]
    await tc.process(bot, due(tid))
    assert panel(tid)[1].mode == "off" and len(bot.removed) == 9
    bot.public = True
    cfg = panel(tid, "on", panel(tid)[1].generation)[1]
    job = due(tid)
    with db.session() as s, s.begin():
        s.add(db.Offer(title="Protected", channel_id=CID, is_open=True, description="", start_at=tc.now(), price_uah=100))
    await tc.process(bot, job)
    assert panel(tid)[1].mode == "off" and len(bot.removed) == 9
    invalid(lambda: panel(tid, "on", panel(tid)[1].generation))
    with db.session() as s, s.begin():
        s.scalar(select(db.Offer)).channel_id = CID - 10
    cfg = panel(tid, "on", panel(tid)[1].generation)[1]
    await tc.process(bot, due(tid))  # 11th regular is kept
    with db.session() as s, s.begin():
        for uid in (17, 18, 19):
            s.add(tc.Member(channel_id=CID, user_tg_id=uid, status="member", is_present=True))
    job = due(tid)
    assert job.uid == 17
    class Switch:
        async def run(self, operation, **kwargs):
            bot.switched = True
            return await operation()
    with patch.object(tc, "telegram_mutation_gate", Switch()):
        await tc.process(bot, job)
    bot.switched = False
    assert len(bot.removed) == 9
    job = due(tid)
    retry = TelegramRetryAfter(method=UnbanChatMember(chat_id=CID, user_id=job.uid), message="wait", retry_after=300)
    with patch.object(bot, "unban_chat_member", AsyncMock(side_effect=retry)), \
            patch.object(tc, "telegram_mutation_gate", TelegramMutationGate(0)):
        await tc.process(bot, job)
    panel(tid, "off", panel(tid)[1].generation)
    panel(tid, "on", panel(tid)[1].generation)
    assert (panel(tid)[1].next_at.replace(tzinfo=tc.timezone.utc) - tc.now()).total_seconds() >= 300
    job = due(tid)
    assert job.uid == 18
    with patch.object(bot, "unban_chat_member", AsyncMock(side_effect=TimeoutError)), patch.object(tc.logging, "exception"):
        await tc.process(bot, job)
    assert tc.totals(tid, CID)[4] == 1
    assert due(tid).uid == 19
    with db.session() as s, s.begin():
        tr.save_binding_tx(s, worker_id=worker.id, channel_id=CID - 4, channel_title="New",
                           channel_username="new", message_id=5, snapshot={"kind": "text"},
                           replace_id=tid, replace_version=channel.version)
    invalid(lambda: panel(tid, "on", cfg.generation))
    assert panel(tid)[1].mode == "off" and tc.totals(tid, CID - 4) == (0, 0, 0, 0, 0)
    assert tr.unlink_transition(worker.id, expected_transition_id=tid)
    invalid(lambda: panel(tid))
    print("PASS: rejoin, stop, rights, public only, offer exclusion, Premium recheck, retry, timeout, rebind")


if __name__ == "__main__":
    try:
        with patch.object(tc, "telegram_mutation_gate", TelegramMutationGate(0)):
            asyncio.run(main())
    finally:
        db.engine.dispose()
        scratch.cleanup()
