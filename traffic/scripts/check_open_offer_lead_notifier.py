"""All open-offer requests, including external admins; isolated SQL/fake Telegram."""
# ruff: noqa: E402
from __future__ import annotations

import asyncio
from datetime import timedelta
import sys
from unittest.mock import patch

from check_owner_lead_notifier import (
    A, BLOCKED, CHANNEL, NOW, OTHER_OWNER, OWNER, TOKEN,
    Notice, Subscription, Telegram, app, db, legacy_database, scratch,
)
from aiogram import Bot
from aiogram.methods import SendMessage
from aiogram.types import Update
from sqlalchemy import func, inspect, select
from notifier_control import encrypt_token, write_control_tx

ADMIN_A, ADMIN_B = 710001, 710002
SECOND_CHANNEL, CLOSED_CHANNEL, QUEUED_CHANNEL, GROUP = (
    -100910002, -100910003, -100910004, -100910005,
)


async def checks(workers, offer_id):
    api = Telegram()
    bot = Bot(TOKEN, session=api)
    serial = 0
    errors = []
    with db.session() as s, s.begin():
        s.get(db.Offer, offer_id).start_at = NOW - timedelta(hours=1)
        extra = []
        for channel, opened, queued in ((SECOND_CHANNEL, True, False),
                                       (CLOSED_CHANNEL, False, False),
                                       (QUEUED_CHANNEL, False, True), (GROUP, True, False)):
            offer = db.Offer(title=f"Channel {channel}", description="", channel_id=channel,
                             is_open=opened, auto_start_queued=queued, price_uah=100,
                             start_at=NOW - timedelta(hours=1))
            s.add(offer)
            s.flush()
            extra.append(int(offer.id))
        s.add(db.TeamGroupKnownChat(chat_id=GROUP, added_at=NOW))
        control = dict(revision=1, epoch=1, enabled=True, bot_id=bot.id,
                       username="owner_notifier_bot", title="Notifier",
                       token=encrypt_token(TOKEN, app.CFG.BOT_TOKEN))
        write_control_tx(s, control)

    async def no_wait(*args, **kwargs):
        pass

    async def record_error(text, **kwargs):
        errors.append(text)

    async def feed(text=None, *, data=None, user=OWNER):
        nonlocal serial
        serial += 1
        actor = {"id": user, "first_name": "Worker", "is_bot": False}
        message = {"message_id": serial, "date": 1, "chat": {"id": user, "type": "private"},
                   "from": actor, "text": text or "Mode"}
        if data is None:
            payload = {"update_id": serial, "message": message}
        else:
            message["from"] = {"id": bot.id, "first_name": "Notifier", "is_bot": True}
            payload = {"update_id": serial, "callback_query": {"id": str(serial), "from": actor,
                       "chat_instance": "open-offer-feed", "data": data, "message": message}}
        before = len(api.calls)
        await app.notifier_dp.feed_update(bot, Update.model_validate(payload, context={"bot": bot}))
        assert not errors, errors
        return api.calls[before:]

    def enqueue(link, *, meta=None, channel=CHANNEL, at=NOW, update_id=None):
        nonlocal serial
        serial += 1
        parsed = app.parse_invite(link, allow_code=False)
        event_id, created = app._enqueue_lead_ingest_once_sync(
            channel, link, parsed.code, 810001, at,
            telegram_update_id=update_id or 20000 + serial, invite_metadata=meta)
        with db.session() as s:
            rows = s.scalars(select(Notice).where(Notice.ingest_event_id == event_id)).all()
        return event_id, created, {int(row.recipient_tg_id): int(row.id) for row in rows}

    def subscription(tg_id=OWNER):
        with db.session() as s:
            return s.get(Subscription, workers[tg_id])

    def snapshot(row_id):
        with db.session() as s:
            return s.get(Notice, row_id)

    alpha = dict(creator_tg_id=ADMIN_A, creator_name="Админ <А>",
                 creator_username="admin_alpha", creator_is_bot=False)
    beta = dict(creator_tg_id=ADMIN_B, creator_name="Админ Б", creator_is_bot=False)
    main_creator = dict(creator_tg_id=app.bot.id, creator_name="Main bot", creator_is_bot=True)
    with (patch.object(app, "notifier_bot", bot), patch.object(app, "_NOTIFIER_SWITCHING", False),
          patch.object(app, "_NOTIFIER_CONTROL_CACHE", app._public_notifier_control(control)),
          patch.object(app, "_TRAFFER_NOTIFIER_RUNTIME", None),
          patch.object(app, "notify_admins", record_error)):
        runtime = app._get_traffer_notifier_runtime()
        try:
            with patch.object(runtime, "wait_slot", no_wait):
                calls = await feed("/start")
                assert "Все заявки открытых офферов" in calls[-1].text
                choices = {button.callback_data for row in calls[-1].reply_markup.inline_keyboard for button in row}
                assert {"notifier:mode:all", "notifier:mode:offer"} <= choices
                await feed(data="notifier:mode:offer")
                assert subscription().mode == "offer"
                await feed("/start", user=OTHER_OWNER)
                await feed(data="notifier:mode:all", user=OTHER_OWNER)
                calls = await feed("/start", user=A)
                assert not any(button.callback_data == "notifier:mode:offer"
                               for row in calls[-1].reply_markup.inline_keyboard for button in row)
                calls = await feed(data="notifier:mode:offer", user=A)
                assert len(calls) == 1 and calls[0].show_alert and "владельцу" in calls[0].text
                await feed(data="notifier:mode:every", user=A)
                print("OK separate owner-only open-offer mode, old team mode remains available", flush=True)

                tracked = enqueue(f"https://t.me/+Owner{A}", meta=main_creator)[2]
                own = enqueue(f"https://t.me/+Owner{OWNER}", meta=main_creator)[2]
                assert set(tracked) == {OWNER, OTHER_OWNER, A} and set(own) == {OWNER, OTHER_OWNER}
                assert snapshot(tracked[OWNER]).source_kind == "worker"
                assert snapshot(tracked[OWNER]).source_tg_id == A
                assert await app._deliver_traffer_lead_notification(own[OWNER])
                assert "Твоя заявка:" in api.calls[-1].text
                assert await app._deliver_traffer_lead_notification(tracked[OWNER])
                assert "Траффер:" in api.calls[-1].text and "Main bot" not in api.calls[-1].text
                event, _, admin = enqueue("https://t.me/+ExternalAlpha", meta=alpha, update_id=700000)
                _, created, duplicate = enqueue("https://t.me/+ExternalAlpha", meta=alpha, update_id=700000)
                assert not created and duplicate == admin and set(admin) == {OWNER}
                cached = enqueue("https://t.me/+ExternalAlpha")[2]
                other = enqueue("https://t.me/+ExternalBeta", meta=beta)[2]
                registered_admin = enqueue("https://t.me/+WorkerAsAdmin", meta={
                    "creator_tg_id": A, "creator_name": "Worker as admin", "creator_is_bot": False})[2]
                hidden = enqueue("https://t.me/+Ab...", meta=beta)[2]
                unknown = enqueue("https://t.me/+ExternalAl...")[2]
                bot_source = enqueue("https://t.me/+UnassignedBot", meta=main_creator)[2]
                blocked = enqueue(f"https://t.me/+Owner{BLOCKED}", meta=main_creator)[2]
                assert set(blocked) == {OWNER}  # All channel requests, even blocked worker traffic.
                assert snapshot(blocked[OWNER]).source_tg_id == BLOCKED
                assert snapshot(registered_admin[OWNER]).source_kind == "admin"
                assert snapshot(hidden[OWNER]).source_tg_id == ADMIN_B
                assert snapshot(unknown[OWNER]).source_tg_id is None
                assert snapshot(unknown[OWNER]).source_kind == "unknown"
                assert snapshot(bot_source[OWNER]).source_kind == "bot"
                batch = app._prepare_traffer_notification_batch_sync(admin[OWNER])
                assert set(batch["ids"]) == {admin[OWNER], cached[OWNER]}
                assert "Админ канала:" in batch["text"] and "Админ &lt;А&gt; · @admin_alpha" in batch["text"]
                assert "+2 заявок" in batch["text"] and "Админ Б" not in batch["text"]
                assert await app._deliver_traffer_lead_notification(admin[OWNER])
                assert snapshot(other[OWNER]).status == "pending"
                assert "Источник не определён" in app._prepare_traffer_notification_batch_sync(unknown[OWNER])["text"]
                assert "Создатель ссылки · бот:" in app._prepare_traffer_notification_batch_sync(bot_source[OWNER])["text"]
                with db.session() as s, s.begin():
                    app._queue_traffer_lead_notification_tx(s, s.get(db.LeadIngestEvent, event), alpha)
                    assert s.scalar(select(func.count(Notice.id)).where(Notice.ingest_event_id == event)) == 1
                print("OK worker/admin identities, masked creators, cached creators, raw repeats and dedup", flush=True)

                second = enqueue("https://t.me/+SecondAlpha", channel=SECOND_CHANNEL, meta=alpha)[2]
                assert snapshot(second[OWNER]).offer_id == extra[0]
                assert OWNER not in enqueue("https://t.me/+Outside", channel=-100999000, meta=alpha)[2]
                assert OWNER not in enqueue("https://t.me/+Closed", channel=CLOSED_CHANNEL, meta=alpha)[2]
                assert OWNER not in enqueue("https://t.me/+Queued", channel=QUEUED_CHANNEL, meta=alpha)[2]
                assert OWNER not in enqueue("https://t.me/+TeamGroup", channel=GROUP, meta=alpha)[2]
                assert OWNER not in enqueue("https://t.me/+TooOld", at=NOW - timedelta(days=1), meta=alpha)[2]
                print("OK simultaneous channels, team-group exclusion, stopped/queued offers and old updates", flush=True)

                # The notification feed is independent of optional admin analytics.
                with db.session() as s, s.begin():
                    config = s.get(db.ChannelAdminAnalyticsConfig, 1)
                    if config is None:
                        config = db.ChannelAdminAnalyticsConfig(id=1, changed_at=NOW)
                        s.add(config)
                    config.enabled = False
                independent = enqueue("https://t.me/+NoAnalytics", meta=alpha)[2]
                assert snapshot(independent[OWNER]).source_label == "Админ <А> · @admin_alpha"
                print("OK creator signatures work with channel-admin analytics disabled", flush=True)

                with db.session() as s, s.begin():
                    project = s.get(db.Offer, offer_id)
                    project.is_open, project.stop_at = False, NOW + timedelta(seconds=1)
                assert OWNER not in enqueue("https://t.me/+StoppedAlpha", meta=alpha,
                                            at=NOW + timedelta(seconds=2))[2]
                assert set(enqueue(f"https://t.me/+Owner{A}", at=NOW + timedelta(seconds=2))[2]) == {A, OTHER_OWNER}
                # Accepted while open: deliver after stop, using saved name/title.
                assert await app._deliver_traffer_lead_notification(independent[OWNER])
                with db.session() as s, s.begin():
                    restarted = db.Offer(title="New round", description="", channel_id=CHANNEL,
                                         is_open=True, price_uah=100, start_at=NOW + timedelta(seconds=10))
                    s.add(restarted)
                    s.flush()
                    restarted_id = int(restarted.id)
                assert OWNER not in enqueue("https://t.me/+LatePrevious", meta=alpha,
                                            at=NOW + timedelta(seconds=5))[2]
                fresh = enqueue(f"https://t.me/+Owner{A}", at=NOW + timedelta(seconds=12), meta=main_creator)[2]
                assert snapshot(fresh[OWNER]).offer_id == restarted_id
                assert snapshot(fresh[OWNER]).source_tg_id == A
                assert snapshot(fresh[OWNER]).offer_title == "New round"
                assert snapshot(fresh[A]).offer_id == offer_id  # Existing personal-mode semantics retained.
                assert OWNER in enqueue("https://t.me/+ReopenedAdmin", at=NOW + timedelta(seconds=12), meta=beta)[2]
                print("OK stop blocks new open-offer notices; a reopened channel starts a separate round", flush=True)

                await feed(data="notifier:mode:all")
                assert snapshot(fresh[OWNER]).status == "superseded"
                assert snapshot(fresh[A]).status == "pending"
                assert OWNER not in enqueue("https://t.me/+OldTeamMode", at=NOW + timedelta(seconds=12), meta=alpha)[2]
                assert OWNER in enqueue(f"https://t.me/+Owner{A}", at=NOW + timedelta(seconds=12))[2]
                await feed(data="notifier:mode:offer")
                pending = enqueue("https://t.me/+Pending", channel=SECOND_CHANNEL, meta=alpha)[2]
                with patch.object(app.CFG, "ADMIN_IDS", [OTHER_OWNER]):
                    assert not app._prepare_traffer_notification_batch_sync(pending[OWNER])
                    assert OWNER not in enqueue("https://t.me/+Revoked", channel=SECOND_CHANNEL, meta=alpha)[2]
                    calls = await feed(data="notifier:mode:offer")
                    assert calls[0].show_alert
                disabled = app._set_notifier_global_enabled_sync(False, control["revision"])
                app._publish_notifier_control(disabled)
                assert enqueue("https://t.me/+GlobalOff", channel=SECOND_CHANNEL, meta=alpha)[2] == {}
                with db.session() as s:
                    assert s.scalar(select(func.count(db.Lead.id))) == 0
                    assert s.scalar(select(func.count(db.Payment.id))) == 0
                assert all(call.parse_mode == "HTML" for call in api.calls if isinstance(call, SendMessage))
                print("OK mode cancellation, owner permission recheck, global disable and unchanged accounting", flush=True)
        finally:
            runtime.close(wait=True)
            await bot.session.close()


def main():
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    try:
        workers, offer_id = legacy_database(previous_owner_feed=True)
        batch_index = next(item for item in inspect(db.engine).get_indexes(Notice.__tablename__)
                           if item["name"] == "idx_traffer_notifications_source_batch")
        assert "source_tg_id" in batch_index["column_names"]
        asyncio.run(checks(workers, offer_id))
        return 0
    finally:
        db.engine.dispose()
        scratch.cleanup()


if __name__ == "__main__":
    raise SystemExit(main())
