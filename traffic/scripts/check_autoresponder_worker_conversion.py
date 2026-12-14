"""Owner ranking, completed conversion windows and durable low-rate alerts."""

# ruff: noqa: E402 -- fixtures configure a disposable DB before app imports.
from __future__ import annotations

import asyncio
from datetime import timedelta
import os
from pathlib import Path
import sys
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts.check_autoresponder_conversion import A, B, OWNER, db, fixture, repo, request, stat
from aiogram import Bot
from aiogram.methods import AnswerCallbackQuery, SendMessage
from sqlalchemy import select

import autoresponder_analytics as analytics
from autoresponder_admin import ADMIN_ENGINE
from autoresponder_models import ReplyExposure, ReplyJob, ReplyNotice, ReplyProfile
from autoresponder_service import Automation, now, utc


def alerts():
    with db.session() as s:
        return s.execute(
            select(ReplyNotice.id, ReplyNotice.chat_id, ReplyNotice.text, ReplyNotice.callback)
            .where(ReplyNotice.callback.startswith("ars:ranked:"))
        ).mappings().all()


async def checks():
    api = fixture.fixture.API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    engine = Automation(repo)
    engine.pacer.wait = fixture.no_wait
    with db.session() as s, s.begin():
        s.add(db.Worker(tg_id=OWNER, display_name="Owner", is_approved=True))
        offer = db.Offer(title="Project", description="Test", channel_id=-10050001, is_open=True)
        s.add(offer)
        for tg_id in range(52001, 52007):
            worker = db.Worker(tg_id=tg_id, display_name=f"Worker {tg_id}", is_approved=True)
            s.add(worker)
            s.flush()
            s.add(ReplyProfile(worker_id=worker.id))
        offer_id = offer.id

    workers = {}
    for actor, name, code in ((A, "<Алиса>", "RankAlice"), (B, "Борис & Co", "RankBoris")):
        fixture.bind(api, actor, actor + 10000, code)
        with db.session() as s, s.begin():
            worker = s.scalar(select(db.Worker).where(db.Worker.tg_id == actor))
            workers[actor] = worker.id
            worker.display_name = name
            s.add(db.WorkerOfferLink(
                worker_id=worker.id, offer_id=offer_id, invite_link=f"https://t.me/+{code}",
                invite_code=code, link_name="Test",
            ))
        repo.change(actor, "button_url", f"https://t.me/+{code}")

    at = now()

    async def send(peer, code, *, mature, converted):
        fixture.capture(code, peer)
        await fixture.apply_all(bot, engine)
        job = repo.claim(ReplyJob)
        assert job
        await engine.process_job(bot, job)
        with db.session() as s, s.begin():
            exposure = s.scalar(select(ReplyExposure).where(
                ReplyExposure.peer_id == peer, ReplyExposure.invite_code == code,
            ))
            assert exposure and not exposure.reason and exposure.sent_at
            if mature:
                exposure.sent_at = at - timedelta(days=2)
                exposure.incoming_at = exposure.sent_at - timedelta(seconds=1)
                exposure.deadline_at = exposure.sent_at + timedelta(days=1)
            sent_at = utc(exposure.sent_at)
        if converted:
            request(peer, code, sent_at + timedelta(seconds=1))
        return sent_at

    for i in range(5):
        await send(71001 + i, "RankAlice", mature=True, converted=i < 3)
    await send(71001, "RankBoris", mature=True, converted=True)
    repo.change(B, "reply_text", "Новая версия поста")
    b_unconverted = await send(72002, "RankBoris", mature=True, converted=False)
    await send(72003, "RankBoris", mature=False, converted=False)
    await send(72004, "RankBoris", mature=False, converted=False)
    await send(71006, "RankAlice", mature=False, converted=False)

    rank = stat("conversion", at=at)
    assert rank["total"] == 8
    assert [(r["id"], r["converted"], r["people"]) for r in rank["rows"][:2]] == [
        (workers[A], 3, 5), (workers[B], 1, 2),
    ]
    assert all(r["people"] == 0 for r in rank["rows"][2:])
    with patch.object(analytics, "now", return_value=at):
        second = analytics.snapshot(OWNER, "conversion", page=99)
        assert second["page"] == 1 and len(second["rows"]) == 2
        assert analytics.queue_conversion_alerts() == 1
        assert analytics.queue_conversion_alerts() == 0
    first, = alerts()
    assert first["chat_id"] == OWNER
    assert first["callback"] == f"ars:ranked:{workers[B]}:0"
    assert "50,0%" in first["text"] and "Борис &amp; Co" in first["text"]
    await engine.process_notice(bot, first)
    delivered = api.calls[-1]
    assert isinstance(delivered, SendMessage) and delivered.chat_id == OWNER
    assert delivered.reply_markup.inline_keyboard[0][0].callback_data == first["callback"]

    # A delayed fact can close a low-rate episode. Fresh nonconversions can
    # start a new one only after their full conversion windows have elapsed.
    request(72002, "RankBoris", b_unconverted + timedelta(hours=1))
    with patch.object(analytics, "now", return_value=at):
        assert analytics.queue_conversion_alerts() == 0
        assert stat("conversion", at=at)["rows"][0]["id"] == workers[B]
    with patch.object(analytics, "now", return_value=at + timedelta(hours=25)):
        assert analytics.queue_conversion_alerts() == 2
        assert analytics.queue_conversion_alerts() == 0
    assert len(alerts()) == 3
    print("PASS ranking, no-data placement, 60% boundary, delayed windows and repeat alerts after recovery")

    async def screen(actor, data):
        start = len(api.calls)
        await fixture.feed(bot, actor, data)
        tasks = [task for key, task in ADMIN_ENGINE.tasks.items() if key.startswith("stats:")]
        if tasks:
            await asyncio.wait_for(asyncio.gather(*tasks), 10)
        return api.calls[start:]

    def buttons(calls):
        return {
            b.callback_data for method in calls
            for row in getattr(getattr(method, "reply_markup", None), "inline_keyboard", [])
            for b in row
        }

    assert "ars:conversion:0:0" in buttons(await screen(OWNER, "ara:home"))
    listing = await screen(OWNER, "ars:conversion:0:0")
    assert "ars:conversion:0:1" in buttons(listing)
    assert first["callback"] in buttons(listing)
    card = await screen(OWNER, first["callback"])
    assert {f"ars:posts:{workers[B]}:0", f"ars:worker:{workers[B]}:0", "ars:conversion:0:0"} <= buttons(card)
    posts = await screen(OWNER, f"ars:posts:{workers[B]}:0")
    assert len([key for key in buttons(posts) if key and key.startswith("ars:post:")]) == 2
    for action in ("ars:conversion:0:0", first["callback"], f"ars:posts:{workers[B]}:0"):
        denied = await screen(A, action)
        assert any(isinstance(method, AnswerCallbackQuery) and method.show_alert for method in denied)
        assert not buttons(denied)
    await bot.session.close()
    print("AUTORESPONDER_WORKER_CONVERSION_OK")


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
