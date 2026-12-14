"""Account-specific campaign posts, safe editing and additive legacy migration."""

# ruff: noqa: E402 -- fixture configures isolated credentials before imports.
from __future__ import annotations

import asyncio
from datetime import timedelta
import json
import os
from pathlib import Path
import sys
from unittest.mock import AsyncMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import check_autoresponder_admin as fixture
from scripts import check_autoresponder_regressions as base
from aiogram import Bot
from aiogram.methods import SendMessage, SendPhoto, SendVideo
from aiogram.types import Message
from sqlalchemy import inspect, select

from autoresponder_admin import AdminEngine
from autoresponder_admin_store import STORE
from autoresponder_content import make_piece
from autoresponder_models import ReplyCampaignAudience, ReplyCampaignPost, ReplyContact, ReplyInbox, ReplyJob, ReplyOutgoing
from autoresponder_service import AUTOMATION, ReplyError, now

db, repo = base.db, base.repo
OWNER, A, B, AA, AB = 999, 111001, 111002, 112001, 112002


def denied(operation):
    try:
        operation()
    except (ReplyError, ValueError):
        return
    raise AssertionError("Invalid campaign change was accepted")


class API(fixture.API):
    async def make_request(self, bot, method, timeout=None):
        if isinstance(method, SendVideo):
            self.calls.append(method)
            return Message(message_id=len(self.calls), date=now(),
                           chat={"id": method.chat_id, "type": "private"}, caption=method.caption)
        return await super().make_request(bot, method, timeout)


async def checks():
    api = API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    engine = AdminEngine()
    AUTOMATION.pacer.wait = base.no_wait
    clock = [now()]
    with db.session() as s, s.begin():
        s.add(db.Worker(tg_id=OWNER, display_name="Owner", is_approved=True))

    # A deployed old database acquires only a new optional table and an index.
    ReplyCampaignPost.__table__.drop(db.engine)
    ReplyCampaignAudience.__table__.drop(db.engine)
    guard = next(i for i in ReplyOutgoing.__table__.indexes if i.name == "ix_ar_outgoing_broadcast_guard")
    guard.drop(db.engine)
    db._SCHEMA_READY = False
    db.ensure_schema()
    assert "ar_campaign_posts" in inspect(db.engine).get_table_names()
    assert "ar_campaign_audiences" in inspect(db.engine).get_table_names()
    assert guard.name in {i["name"] for i in inspect(db.engine).get_indexes("ar_outgoing")}
    with db.session() as s:
        assert s.scalar(select(db.Worker).where(db.Worker.tg_id == OWNER))
    base.bind(api, A, AA, "posts-a")
    base.bind(api, B, AB, "posts-b")

    def piece(text, kind="message", mid=1):
        payload = dict(message_id=mid, date=now(), chat={"id": OWNER, "type": "private"})
        if kind == "message":
            payload.update(text=text, entities=[{"type": "bold", "offset": 0, "length": len(text)}])
        elif kind == "photo":
            payload.update(photo=[{"file_id": "photo_file", "file_unique_id": "unique", "width": 10, "height": 10}], caption=text)
        else:
            payload.update(video={"file_id": "video_file", "file_unique_id": "unique", "width": 10,
                                  "height": 10, "duration": 1}, caption=text)
        return [make_piece(Message.model_validate(payload))]

    def rows(key):
        with db.session() as s:
            return list(s.scalars(select(ReplyOutgoing).where(ReplyOutgoing.campaign_id == key)))

    async def contact(aid, peer):
        base.capture("posts-a" if aid == AA else "posts-b", peer, msg_id=peer)
        await AUTOMATION.process_inbox(bot, repo.claim(ReplyInbox))
        await AUTOMATION.process_job(bot, repo.claim(ReplyJob))
        with db.session() as s, s.begin():
            s.get(ReplyContact, (aid, peer)).incoming_at = clock[0] - timedelta(hours=2)

    def set_common(key, post):
        STORE.replace_content(OWNER, key, post, STORE.get(OWNER, key)["revision"])

    def set_own(key, aid, post):
        STORE.replace_account_content(OWNER, key, aid, post, STORE.get(OWNER, key)["revision"])

    def start(key):
        STORE.start(OWNER, key, STORE.get(OWNER, key)["revision"])

    with patch("autoresponder_admin_store.now", side_effect=lambda: clock[0]), \
         patch("autoresponder_policy.now", side_effect=lambda: clock[0]):
        key = STORE.create(OWNER, True)["id"]
        STORE.configure(OWNER, key, "senders", [AA, AB])
        STORE.configure(OWNER, key, "auto_delay_seconds", 60)
        common, special = piece("Common"), piece("Photo post", "photo")
        set_common(key, common)
        revision = STORE.get(OWNER, key)["revision"]
        denied(lambda: STORE.replace_account_content(A, key, AB, special, revision))
        denied(lambda: STORE.replace_account_content(OWNER, key, 999999999999999999999, special, revision))
        set_own(key, AB, special)
        denied(lambda: STORE.replace_account_content(OWNER, key, AB, common, revision))
        saved = STORE.get(OWNER, key)
        assert saved["post_ready"] and saved["own_post_count"] == 1
        assert saved["account_posts"][str(AB)] == special
        start(key)
        denied(lambda: set_own(key, AA, special))
        await contact(AA, 113001)
        await contact(AB, 113001)
        STORE.enqueue_automatic()
        for row in sorted(rows(key), key=lambda r: r.account_id):
            clock[0] += timedelta(seconds=21)
            await engine.process(bot, row.id)
        actual = [r for r in api.calls if getattr(r, "business_connection_id", None)
                  and r.chat_id == 113001 and isinstance(r, (SendMessage, SendPhoto))]
        assert any(isinstance(r, SendMessage) and r.text == "Common" and r.business_connection_id == "posts-a"
                   and r.entities[0].type == "bold" for r in actual)
        assert any(isinstance(r, SendPhoto) and r.caption == "Photo post" and r.business_connection_id == "posts-b"
                   for r in actual)
        delivered = {r.id: (r.content, r.message_ids, r.status) for r in rows(key)}
        assert all(r.status == "sent" for r in rows(key))

        await contact(AA, 113002)
        await contact(AB, 113002)
        STORE.enqueue_automatic()
        STORE.status(OWNER, key, "paused")
        common2, special2 = piece("Updated common", mid=2), piece("Video post", "video", mid=3)
        set_common(key, common2)
        set_own(key, AB, special2)
        STORE.configure(OWNER, key, "senders", [AA])
        assert STORE.get(OWNER, key)["account_posts"][str(AB)] == special2
        STORE.toggle_sender(OWNER, key, AB)
        saved_a, saved_b = api.connections["posts-a"], api.connections["posts-b"]
        api.connections["posts-a"] = saved_a.model_copy(update={"rights": None})
        api.connections["posts-b"] = saved_b.model_copy(update={"is_enabled": False})
        revision = STORE.get(OWNER, key)["revision"]
        with patch("autoresponder_admin.tell", new_callable=AsyncMock) as notice:
            await engine.prepare(bot, OWNER, key, revision, resume=True)
            assert STORE.get(OWNER, key)["status"] == "paused"
            assert "Нет доступных аккаунтов" in notice.await_args.args[1]

            api.connections["posts-b"] = saved_b
            await engine.prepare(bot, OWNER, key, revision, resume=True)
            resumed = STORE.get(OWNER, key)
            assert resumed["status"] == "automatic" and resumed["senders"] == [AA, AB]
            assert "продолжена" in notice.await_args.args[1] and str(AA) in notice.await_args.args[1]
        for row in rows(key):
            if row.id in delivered:
                assert (row.content, row.message_ids, row.status) == delivered[row.id]
            else:
                assert json.loads(row.content) == (common2 if row.account_id == AA else special2)
        video_row = next(r for r in rows(key) if r.peer_id == 113002 and r.account_id == AB)
        clock[0] += timedelta(seconds=21)
        await engine.process(bot, video_row.id)
        assert STORE.entry(OWNER, video_row.id)["status"] == "sent"
        assert any(isinstance(r, SendVideo) and r.caption == "Video post" for r in api.calls)
        unavailable_row = next(r for r in rows(key) if r.peer_id == 113002 and r.account_id == AA)
        clock[0] += timedelta(seconds=21)
        before = len(api.calls)
        await engine.process(bot, unavailable_row.id)
        assert STORE.entry(OWNER, unavailable_row.id)["status"] == "skipped"
        assert len(api.calls) == before
        api.connections["posts-a"] = saved_a
        await AUTOMATION.refresh(bot, "posts-a")
        repo.change(A, "enabled", True)
        repo.change(B, "enabled", True)
        STORE.status(OWNER, key, "paused")
        rev = STORE.get(OWNER, key)["revision"]
        denied(lambda: STORE.clear_account_content(OWNER, key, AB, rev - 1))
        STORE.clear_account_content(OWNER, key, AB, rev)
        assert str(AB) not in STORE.get(OWNER, key)["account_posts"]
        STORE.status(OWNER, key, "running")
        STORE.status(OWNER, key, "cancelled")

        # With a post for every selected account, the common post is optional.
        own_only = STORE.create(OWNER, True)["id"]
        STORE.configure(OWNER, own_only, "senders", [AA, AB])
        set_own(own_only, AA, common)
        assert not STORE.get(OWNER, own_only)["post_ready"]
        denied(lambda: start(own_only))
        set_own(own_only, AB, special)
        assert STORE.get(OWNER, own_only)["post_ready"]
        start(own_only)
        STORE.delete(OWNER, own_only, STORE.get(OWNER, own_only)["revision"])

        # Manual broadcasts use the same selection and immutable post snapshots.
        await contact(AB, 113003)
        manual = STORE.create(OWNER)["id"]
        STORE.configure(OWNER, manual, "senders", [AB])
        set_own(manual, AB, special)
        start(manual)
        queued = next(r for r in rows(manual) if r.peer_id == 113003)
        assert json.loads(queued.content) == special
        await contact(AB, 113004)
        await contact(AA, 113004)
        STORE.status(OWNER, manual, "paused")
        STORE.toggle_sender(OWNER, manual, AA)
        set_own(manual, AA, common2)
        set_own(manual, AB, special2)
        STORE.status(OWNER, manual, "running")
        assert STORE.entry(OWNER, queued.id)["content"] == special2
        assert any(r.account_id == AA and r.peer_id == 113004 for r in rows(manual))
        assert not any(r.account_id == AB and r.peer_id == 113004 for r in rows(manual)), (
            "A manual pause/resume silently extended the audience of an existing account")
        STORE.delete(OWNER, manual, STORE.get(OWNER, manual)["revision"])
        assert all(STORE.entry(OWNER, rid)["status"] == "sent" for rid in delivered)

    await engine.close()
    await bot.session.close()
    print("CAMPAIGN_POSTS_OK: migration, fallback, per-account media, manual/auto, paused edits, CAS and history")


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
        base.fixture.scratch.cleanup()
