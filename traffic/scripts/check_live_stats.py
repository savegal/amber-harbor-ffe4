"""Exercise both dashboards through aiogram, a temporary ledger and fake Telegram."""

import asyncio
from datetime import datetime, timezone
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from time import monotonic
from unittest.mock import patch

from aiogram.exceptions import TelegramRetryAfter
from aiogram.types import Message

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

ADMIN, USER = 9001, 5001
URL = "https://t.me/+test"


def button(markup, prefix):
    return next(b for row in markup.inline_keyboard for b in row if b.text.startswith(prefix))


async def check_load(app):
    # Saturate the lead pool with eight active views, then let it recover.
    calls = []
    saturated = True

    async def refresh(view):
        calls.append((view.chat_id, monotonic()))

    live = app.LiveStats(refresh, lambda: saturated)
    try:
        for uid in range(8):
            screen = app.StatsScreen(1, 0, {}, (), links_from=-2)
            live.shown(app.StatsView(uid, uid, 1, screen), True)
            live.active[uid].due = 0
        async with asyncio.timeout(10):
            while len(calls) < 8:
                await asyncio.sleep(0.05)
        assert len({uid for uid, _ in calls}) == 8
        assert calls[-1][1] - calls[0][1] >= 3.3
        assert all(v.delay == 3.0 for v in live.active.values())
        saturated = False
        for view in live.active.values():
            view.due = 0
        live.changed(1, 4)
        async with asyncio.timeout(3):
            while len(calls) == 8:
                await asyncio.sleep(0.05)
        assert calls[-1][0] == 4 and live.active[4].delay == 1.5
        assert len(calls) == 9
    finally:
        await live.close()


async def exercise(app, db):
    live = app._live_stats
    with db.session() as s, s.begin():
        worker = db.Worker(tg_id=USER, display_name="Test", is_approved=True)
        offer = db.Offer(title="Live", channel_id=-10005001, price_uah=300, description="", is_open=True)
        s.add_all([worker, offer, db.Worker(tg_id=ADMIN, display_name="Owner", is_approved=True)])
        s.flush()
        oid, wid = offer.id, worker.id
        s.add(db.WorkerOfferLink(worker_id=wid, offer_id=oid, invite_link=URL, link_name="Test"))

    def add_leads(start, count):
        with db.session() as s, s.begin():
            for i in range(start, start + count):
                s.add(db.Lead(offer_id=oid, worker_id=wid, user_tg_id=10000+i,
                              invited_by_link=URL, created_at=datetime.now(timezone.utc), worker_price_uah=300))

    edits, keyboards, answers = [], {}, []
    reject = False

    async def transport(_bot, method, **kwargs):
        nonlocal reject
        if method.__api_method__ == "answerCallbackQuery":
            answers.append(method.text)
            return True
        assert method.__api_method__ in ("editMessageText", "editMessageReplyMarkup", "sendMessage"), method
        uid, mid = method.chat_id, getattr(method, "message_id", 99)
        if reject:
            reject = False
            raise TelegramRetryAfter(method, "Too many requests", retry_after=2)
        keyboards[uid, mid] = method.reply_markup
        if method.__api_method__ == "editMessageText":
            body = method.rich_message["html"] if isinstance(method, app.EditRichMessage) else method.text
            edits.append((uid, mid, body))
        return Message(message_id=mid, date=1700000000, chat={"id": uid, "type": "private"},
                       reply_markup=method.reply_markup)

    async def click(uid, mid, data):
        markup = keyboards.get((uid, mid))
        if data.startswith(("⚪", "🟢", "↻")):
            data = button(markup, data).callback_data
        await app.dp.feed_raw_update(app.bot, {
            "update_id": len(answers)+1,
            "callback_query": {
                "id": str(len(answers)+1), "data": data, "chat_instance": "test",
                "from": {"id": uid, "is_bot": False, "first_name": "Test"},
                "message": {"message_id": mid, "date": 1700000000, "chat": {"id": uid, "type": "private"},
                            "reply_markup": markup.model_dump(exclude_none=True) if markup else None},
            },
        })

    async def until(condition):
        async with asyncio.timeout(8):
            while not condition():
                await asyncio.sleep(0.05)

    admin_route = f"adm_offer_stats:{oid}:page:0:r:a:3"
    links_route = app._offer_links_callback(oid, offer_page=-2)
    add_leads(0, 1)
    with patch.object(app.bot.session, "make_request", transport):
        await click(ADMIN, 10, admin_route)
        await click(USER, 20, "hub:links")
        assert not live.active and live.task is None
        for uid, mid in ((ADMIN, 10), (USER, 20)):
            assert button(keyboards[uid, mid], "⚪ Live OFF")
            await click(uid, mid, "⚪")
            assert button(keyboards[uid, mid], "🟢 Live ON")
        assert set(live.active) == {ADMIN, USER}
        edits.clear()
        add_leads(1, 17)
        for _ in range(10000):
            await app._background_updates(oid, wid)
        assert live.pending == {(oid, wid)}
        await until(lambda: len(edits) == 2)
        assert {uid for uid, _, text in edits if "+17" in text} == {ADMIN, USER}, edits
        assert "<table" in next(text for uid, _, text in edits if uid == USER)
        for view in live.active.values():
            await app._refresh_live_stats(view)
        assert len(edits) == 2, "unchanged data must keep the last delta without an edit"

        await click(USER, 20, "↻ Обновить")
        assert USER in live.active
        await click(USER, 20, "🟢")
        assert USER not in live.active and button(keyboards[USER, 20], "⚪ Live OFF")
        await click(USER, 20, "⚪")
        await click(USER, 21, links_route)
        assert USER not in live.active and button(keyboards[USER, 21], "⚪ Live OFF")
        await click(USER, 21, "⚪")
        await click(USER, 20, "🟢")
        assert live.active[USER].message_id == 21
        await click(USER, 21, "hub:workspace")
        assert USER not in live.visible
        await click(USER, 21, links_route)
        assert USER not in live.active and button(keyboards[USER, 21], "⚪ Live OFF")
        await click(USER, 21, "⚪")
        await app.bot.send_message(USER, "Newer message")
        assert USER not in live.visible
        await click(USER, 21, links_route)
        await click(USER, 21, "⚪")
        assert USER not in live.active

        # A rejected edit must not consume any part of the next delta.
        view = live.active[ADMIN]
        add_leads(18, 3)
        reject = True
        view.due = 0
        live.changed(oid, wid)
        await until(lambda: live.pause_until > monotonic())
        assert view.delay > 1.5 and view.screen.counts[wid] == 18
        add_leads(21, 5)
        live.changed(oid, wid)
        await until(lambda: view.screen.counts[wid] == 26)
        assert "+8" in edits[-1][2]
        with db.session() as s, s.begin():
            s.query(db.Lead).filter(db.Lead.user_tg_id >= 10022).delete()
        await app._refresh_live_stats(view)
        assert "−4" in edits[-1][2] or "-4" in edits[-1][2], edits[-1]

        with db.session() as s, s.begin():
            s.query(db.Lead).delete()
        await app._refresh_live_stats(view)
        assert "−22" in edits[-1][2] and button(keyboards[ADMIN, 10], "🟢 Live ON")

        # Simulate a navigation while the SQL read is still in progress.
        original = app._read_live_stats
        loop = asyncio.get_running_loop()

        def navigate_during_read(v):
            loop.call_soon_threadsafe(live.navigate, ADMIN, 10, "hub:main")
            return original(v)

        add_leads(26, 1)
        before = len(edits)
        with patch.object(app, "_read_live_stats", navigate_during_read):
            await app._refresh_live_stats(view)
        assert not live.active and len(edits) == before
        await click(ADMIN, 10, admin_route)
        assert button(keyboards[ADMIN, 10], "⚪ Live OFF")
        await click(ADMIN, 10, "⚪")
        with patch.object(app, "has_permission", return_value=False):
            await app._refresh_live_stats(live.active[ADMIN])
        assert not live.active


async def main():
    with TemporaryDirectory() as temp:
        os.environ.update(PROXIMA_DISABLE_DOTENV="1", APP_ENV="development", ADMIN_IDS=str(ADMIN),
                          BOT_TOKEN="123456:TEST_TOKEN", PROXIMA_HUB_TRAFFIC_ONLY="1",
                          DATABASE_URL="sqlite:///" + (Path(temp) / "live.db").as_posix())
        import app
        import db

        db.Base.metadata.create_all(db.engine)
        try:
            await check_load(app)
            await exercise(app, db)
        finally:
            await app._live_stats.close()
            await app.bot.session.close()
            await db.async_engine.dispose()
            db.engine.dispose()
    print("OK: Live toggle, isolation, actual deltas, burst coalescing, retry, permissions and navigation")


if __name__ == "__main__":
    asyncio.run(main())
