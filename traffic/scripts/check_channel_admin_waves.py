"""Exercise the request-wave detector with recorded channel observations."""

# ruff: noqa: E402 -- isolate storage before importing the application.
import asyncio
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from time import perf_counter
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from aiogram.exceptions import TelegramBadRequest
from aiogram.types import CallbackQuery, Message
from sqlalchemy import create_engine, inspect, select, text
from sqlalchemy.exc import SQLAlchemyError

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
scratch = TemporaryDirectory(prefix="admin_request_waves_")
os.environ.update({
    "DATABASE_URL": os.getenv("CHANNEL_ADMIN_WAVES_TEST_DATABASE_URL")
    or f"sqlite:///{Path(scratch.name, 'waves.db').as_posix()}",
    "BOT_TOKEN": "123456789:" + "A" * 35,
    "ADMIN_IDS": "999,998",
    "APP_ENV": "development",
})

import app
import channel_admin_service as admins
import channel_admin_ui as ui
import channel_admin_waves as waves
import db


BASE = waves._bucket_after(datetime(2026, 11, 19, 12, tzinfo=timezone.utc))
OWNERS = tuple(db.CFG.ADMIN_IDS)
FIRST, REPEATS, SEASONAL, YOUNG, OUTSIDE, RESTORED, FAST, NOISY, ONGOING, ENDED = (
    -1001110 - i for i in range(10)
)
WORKER_URL = "https://t.me/+worker123"
SERIAL = 0


def insert(s, channel, bucket, count, *, creator=1234, kind="admin", people=None,
           delay_after_window=None, request=True, url=""):
    global SERIAL
    at = waves._time(bucket) + timedelta(seconds=10)
    received = (waves._time(bucket + 1) + timedelta(seconds=delay_after_window)
                if delay_after_window is not None else at)
    for index in range(count):
        SERIAL += 1
        s.add(db.ChannelTrafficEvent(
            event_key=f"wave-fixture:{SERIAL}", event_kind="request" if request else "join",
            channel_id=channel, user_tg_id=1_000_000 + (people[index] if people is not None else SERIAL),
            event_at=at, received_at=received, admission="outside", source_kind=kind,
            source_id=creator, invite_link=url, link_quality="exact" if url else "hidden",
        ))


def sample_time(end):
    return waves._time(end) + timedelta(seconds=waves.ARRIVAL_GRACE + 1)


def scan(end):
    return waves.scan(app._queue_admin_notifications_tx, OWNERS, now=sample_time(end))


def scan_with_competing_commit(end):
    if db.engine.dialect.name != "sqlite":
        return scan(end)
    read_counts = waves._counts
    concurrent_commit = False

    def counts_with_competing_writer(s, channel_id, *args, **kwargs):
        nonlocal concurrent_commit
        result = read_counts(s, channel_id, *args, **kwargs)
        if channel_id == FIRST and not concurrent_commit:
            concurrent_commit = True
            # Commit from a separate connection while the sampler holds its
            # WAL read snapshot and hasn't persisted the wave.
            with db.session() as writer, writer.begin():
                writer.add(db.Setting(key=f"wave_competing_writer:{end}", value="committed"))
        return result

    with patch.object(waves, "_counts", side_effect=counts_with_competing_writer):
        delivered = scan(end)
    assert concurrent_commit
    return delivered


def add_open(s, channel, start, *, title="Канал"):
    s.add(db.Offer(title=title, channel_id=channel, start_at=waves._time(start), description="", is_open=True))


def check_large_postgres_sample():
    if db.engine.dialect.name != "postgresql":
        return
    with db.session() as s:
        s.execute(text("""
            INSERT INTO channel_traffic_events (
                event_key, event_kind, channel_id, user_tg_id, event_at, received_at,
                admission, source_kind, source_id, invite_code, invite_link, link_quality
            ) SELECT 'wave-load:' || n, 'request', -1009999, n, stamp, stamp, 'outside',
                CASE WHEN n % 3 = 0 THEN 'worker' ELSE 'admin' END, 1234, '', '', 'hidden'
            FROM generate_series(1, 60000) AS n
            CROSS JOIN LATERAL (SELECT CASE WHEN n <= 30000 THEN :first ELSE :second END AS stamp) AS times
        """), {"first": waves._time(BASE - 2), "second": waves._time(BASE - 1)})
        waves._limit_queries(s)
        started = perf_counter()
        assert waves._counts(s, -1009999, BASE - 2, BASE, OWNERS) == {
            BASE - 2: (30000, 30000), BASE - 1: (30000, 30000),
        }
        assert waves._top_sources(s, -1009999, BASE, OWNERS) == (
            [(("admin", 1234), 40000, 20000), (("worker", 1234), 20000, 10000)], 60000)
        assert waves._requests_by_interval(s, -1009999, BASE - 2, BASE, 60).intervals == {
            (BASE - 2) // 60 * 60: 60000,
        }
        print(f"PASS: PostgreSQL aggregated and confirmed 60,000 test events in {perf_counter() - started:.2f}s")


def check_wave_regressions():
    plateau, brief, delayed, finished, idle = (-1003400 - index for index in range(5))
    start = BASE + 60

    def sample(channel, end):
        return waves._sample_channel(channel, end, sample_time(end), OWNERS, app._queue_admin_notifications_tx)

    with db.session() as s, s.begin():
        for channel in (plateau, brief, delayed, finished, idle):
            s.add(db.ChannelAdminChannel(channel_id=channel, title="Канал", first_seen_at=waves._time(start - 30)))
            s.add(db.ChannelAdminOfferChannel(channel_id=channel))
            add_open(s, channel, start - 30)
            if channel != idle:
                for bucket in range(start - 20, start):
                    insert(s, channel, bucket, 2)
        for offset, count in enumerate((25, 25, 3, 3, 3, 3, 3, 3, 50, 50)):
            insert(s, plateau, start + offset, count)
        insert(s, brief, start, 70, delay_after_window=70)
        for channel in (delayed, finished):
            insert(s, channel, start, 12)
            insert(s, channel, start + 1, 14, delay_after_window=150)
            for offset in (2, 3, 4):
                insert(s, channel, start + offset, 2)

    for channel in (plateau, brief, delayed, finished):
        assert sample(channel, start) == []
    first = sample(plateau, start + 2)
    assert len(first) == len(OWNERS)
    assert sample(plateau, start + 8) == []
    second = sample(plateau, start + 10)
    assert len(second) == len(OWNERS)
    stats = waves.history(plateau, 60, 0, 6, now=sample_time(start + 10))
    newer, earlier = stats["rows"]
    assert earlier.finished_reason == "settled"
    assert newer.usual == 3 and newer.first_count == newer.second_count == 50

    assert waves.history(idle, 15, 0, 6, now=sample_time(start))["measured_channels"] == 0
    short_alert = sample(brief, start + 1)
    assert len(short_alert) == len(OWNERS) and sample(brief, start + 1) == []
    short_stats = waves.history(brief, 15, 0, 6, now=sample_time(start + 1))
    short_wave, = short_stats["rows"]
    assert waves.signal_windows(short_wave) == 1 and short_wave.first_count == 70
    assert "Резкий всплеск" in waves.episode_text(short_wave)

    assert not sample(delayed, start + 4)  # already back to normal
    delayed_stats = waves.history(delayed, 15, 0, 6, now=sample_time(start + 4))
    caught, = delayed_stats["rows"]
    assert (caught.started_bucket, caught.first_count, caught.second_count) == (start, 12, 14)
    assert not sample(finished, start + 5)  # keep history without a stale alert
    ended, = waves.history(finished, 15, 0, 6, now=sample_time(start + 5))["rows"]
    assert ended.finished_reason == "quiet"

    assert sample(brief, start + 4) == []
    send = AsyncMock()
    with (patch.object(app, "bot", SimpleNamespace(send_message=send)),
          patch.object(admins, "utc", return_value=sample_time(start + 4))):
        assert not asyncio.run(app._deliver_admin_notification(short_alert[0]))
    with (patch.object(app, "bot", SimpleNamespace(send_message=send)),
          patch.object(admins, "utc", return_value=sample_time(start + 70))):
        assert not asyncio.run(app._deliver_admin_notification(second[0]))
    send.assert_not_awaited()
    with db.session() as s:
        assert s.get(db.AdminNotification, short_alert[0]).status == "superseded"
        assert s.get(db.AdminNotification, second[0]).status == "superseded"


def check_catch_up_signals():
    channel, plateau = -1003450, -1003451
    start = BASE + 90
    with db.session() as s, s.begin():
        for fixture in (channel, plateau):
            s.add(db.ChannelAdminChannel(channel_id=fixture, first_seen_at=waves._time(start - 30)))
            add_open(s, fixture, start - 30)
            for bucket in range(start - 20, start):
                insert(s, fixture, bucket, 2)
        for offset, count in ((0, 12), (1, 14), (5, 13), (6, 14)):
            insert(s, channel, start + offset, count)
        for offset in range(11):
            insert(s, plateau, start + offset, 4)

    def sample(fixture, end):
        return waves._sample_channel(fixture, end, sample_time(end), OWNERS, app._queue_admin_notifications_tx)

    assert not sample(channel, start)
    ids = sample(channel, start + 7)
    assert len(ids) == len(set(ids)) == len(OWNERS), ids
    assert not sample(channel, start + 7)
    with db.session() as s:
        categories = {notice.category for notice in s.scalars(select(db.AdminNotification).where(
            db.AdminNotification.id.in_(ids),
        ))}
        assert categories == {f"{waves.CATEGORY_PREFIX}{channel}:{start + 7}"}
        with patch.object(admins, "utc", return_value=sample_time(start + 7)):
            assert all(admins.prepare_admin_notice(notice_id, s.get(db.AdminNotification, notice_id).category)
                       for notice_id in ids)

    assert not sample(plateau, start)
    assert len(sample(plateau, start + 5)) == len(OWNERS)
    assert not sample(plateau, start + 11)
    wave, = waves.history(plateau, 60, 0, 6, now=sample_time(start + 11))["rows"]
    assert wave.peak_count == 4 and wave.finished_reason is None


def check_period_volume():
    channel = -1003600
    start = BASE + 60
    with db.session() as s, s.begin():
        s.add(db.ChannelAdminChannel(channel_id=channel, title="Темп без волны",
                                     first_seen_at=waves._time(start - 30)))
        s.add(db.ChannelAdminOfferChannel(channel_id=channel))
        add_open(s, channel, start - 30)
        s.flush()
        s.add(db.ChannelAdminRequestWave(channel_id=channel, sampled_through=start,
            recent_counts=json.dumps([150] * 20), daily_peaks="{}"))
        insert(s, channel, start, 190)
        insert(s, channel, start + 1, 208)
        insert(s, channel, start + 2, 180)
        insert(s, channel, start + 2, 50, creator=OWNERS[0])
        insert(s, channel, start + 2, 50, kind="worker")
    assert waves._sample_channel(channel, start + 3, sample_time(start + 3), OWNERS,
                                 app._queue_admin_notifications_tx) == []
    data = waves.history(channel, 1440, 0, 6, now=sample_time(start + 3))
    assert data["total"] == 0 and data["period_requests"] == 678
    assert (data["timeline"][-1].requests, data["timeline"][-1].peak) == (678, 280)
    assert (data["timeline"][-1].end - data["timeline"][0].start) == timedelta(hours=24)
    target = SimpleNamespace(from_user=SimpleNamespace(id=OWNERS[0]))
    with patch.object(ui, "show", new_callable=AsyncMock) as show, patch.object(waves, "history", return_value=data):
        asyncio.run(ui.wave_history(target, channel, 1440, 0))
    screen = show.await_args.args[1]
    assert "<b>678</b> / 280" in screen and "Волны за выбранное время</b> · 0" in screen
    assert "Сводка за 24 часа" in screen and "Израиль" in screen
    assert "▰▰▰▰▰▰</code>  <b>678</b> / 280" in screen

    async def open_report(*, reject_rich=False):
        telegram = AsyncMock()
        if reject_rich:
            async def reject(method):
                raise TelegramBadRequest(method=method, message="Rich messages are not supported")
            telegram.side_effect = reject
        query = CallbackQuery.model_validate(dict(
            id="waves-report", chat_instance="test", data=f"ca:waves:{channel}:1440:0",
            from_user=dict(id=OWNERS[0], is_bot=False, first_name="Owner"),
            message=dict(message_id=1, date=sample_time(start + 3), chat=dict(id=OWNERS[0], type="private")),
        ), context={"bot": telegram})
        state = SimpleNamespace(get_state=AsyncMock(return_value=None))
        with (patch.object(ui, "has_permission", return_value=True),
              patch.object(waves, "history", return_value=data),
              patch.object(CallbackQuery, "answer", new_callable=AsyncMock),
              patch.object(Message, "edit_text", new_callable=AsyncMock) as edit,
              patch.object(Message, "answer", new_callable=AsyncMock) as answer):
            await ui.callback(query, state)
            answer.assert_not_awaited()
            telegram.assert_awaited_once()
            method = telegram.await_args.args[0]
            assert method.__api_method__ == "editMessageText"
            rich = method.rich_message["html"]
            assert "<table compact striped>" in rich and "<details><summary>Динамика по времени</summary>" in rich
            assert "<code>▰▰▰▰▰▰</code>&nbsp;<b>678</b>" in rich and '<td align="right">280</td>' in rich
            assert f'style="primary" type="callback_data" data="ca:waves:{channel}:1440:0"' in rich
            assert not any(button.text == "✓ 24 часа" for row in method.reply_markup.inline_keyboard for button in row)
            assert any(button.callback_data == f"ca:wnow:{channel}" for row in method.reply_markup.inline_keyboard for button in row)
            if reject_rich:
                edit.assert_awaited_once()
                body = edit.await_args.args[0]
                assert "Сводка за 24 часа" in body and "<b>678</b> / 280" in body
                keyboard = edit.await_args.kwargs["reply_markup"]
                assert any(button.text == "✓ 24 часа" for row in keyboard.inline_keyboard for button in row)
            else:
                edit.assert_not_awaited()

    asyncio.run(open_report())
    asyncio.run(open_report(reject_rich=True))

    with patch.object(waves, "_requests_by_interval", side_effect=SQLAlchemyError("test statement timeout")), \
         patch.object(waves.LOG, "warning") as warning:
        incomplete = waves.history(channel, 1440, 0, 6, now=sample_time(start + 3))
    assert incomplete["period_requests"] is None
    assert (incomplete["timeline"][-1].requests, incomplete["timeline"][-1].peak) == (None, 280)
    warning.assert_called_once()


def check_sensitivity_and_ingestion():
    start = BASE + 240
    quick, steady, noisy, repeated, normal = range(-1004040, -1004035)
    fixtures = (quick, steady, noisy, repeated, normal)
    with db.session() as s, s.begin():
        for channel in fixtures:
            add_open(s, channel, start - 30, title=f"Test {channel}")
            s.add(db.ChannelAdminChannel(channel_id=channel, first_seen_at=waves._time(start - 30)))
            for bucket in range(start - 20, start):
                insert(s, channel, bucket, 2)
        for offset in range(5):
            insert(s, steady, start + offset, 4)
            insert(s, noisy, start + offset, 8 if offset == 4 else 2)
            insert(s, repeated, start + offset, 4, people=list(range(4)))
            insert(s, normal, start + offset, 2)

    # The same entry point used by the Telegram join-request handler writes
    # external-admin events even when Telegram masks the actual invite URL.
    original_utc = admins.utc
    for offset in range(2):
        at = waves._time(start + offset) + timedelta(seconds=10)
        with patch.object(admins, "utc", side_effect=lambda value=None: original_utc(at if value is None else value)):
            for index in range(4):
                app._enqueue_lead_ingest_once_sync(
                    quick, "https://t.me/+…", "", 991000 + offset * 4 + index, at,
                    invite_metadata={"creator_tg_id": 1234, "creator_is_bot": False}, channel_title="Реальный вход",
                )

    def sample(channel, end):
        return waves._sample_channel(channel, end, sample_time(end), OWNERS, app._queue_admin_notifications_tx)

    for channel in fixtures:
        assert not sample(channel, start)
    assert waves.preferences() == (True, "medium")
    assert not sample(quick, start + 1)
    assert waves.set_sensitivity("high") and not waves.set_sensitivity("high")
    quick_ids = sample(quick, start + 2)
    assert len(quick_ids) == len(OWNERS)
    with db.session() as s, s.begin():
        insert(s, quick, start + 2, 3)
    card = waves.history(quick, 15, 0, 6, now=sample_time(start + 2))
    assert card["live"] == 19 and card["period_requests"] == 18 and card["latest_unique"] == 4, card
    assert card["period_end"] - card["period_start"] == timedelta(minutes=15)
    assert card["mode"] == "high" and card["active"] == 1
    target = SimpleNamespace(from_user=SimpleNamespace(id=OWNERS[0]))
    with patch.object(ui, "show", new_callable=AsyncMock) as show, patch.object(waves, "history", return_value=card):
        asyncio.run(ui.wave_history(target, quick, 15, 0))
    body = show.await_args.args[1]
    assert "▱▱▱▱▱▱</code>  <b>0</b> / —" in body
    assert "▰▰▰▱▱▱</code>  <b>2</b> / 2" in body
    assert "▰▰▰▰▰▰</code>  <b>4</b> / 4" in body
    live = waves.overview(quick, now=sample_time(start + 2))
    assert live["active"] and live["current"] == 4 and live["usual"] == 2
    assert live["live"] == 19 and [count for _, count in live["sources"]] == [19]
    assert live["until"] - live["since"] == timedelta(minutes=15)
    with patch.object(ui, "show", new_callable=AsyncMock) as show, patch.object(waves, "overview", return_value=live):
        asyncio.run(ui.wave_now(target, quick))
    panel = show.await_args.args[1]
    assert "<h3>⚡ Волна подтверждена</h3>" in panel.rich_html and "Есть повод проверить TikTok" in panel
    assert "<b>4</b> уникальных за 2 мин · обычно <b>2</b> · <b>×2</b>" in panel
    assert "По чьим ссылкам" in panel.rich_html and "▰" not in panel.rich_html
    assert '<tg-time unix=' in panel.rich_html and 'format="r"' in panel.rich_html
    assert waves.set_sensitivity("medium")
    steady_ids = sample(steady, start + 5)
    assert len(steady_ids) == len(OWNERS)
    episode, = waves.history(steady, 60, 0, 6, now=sample_time(start + 5))["rows"]
    assert waves.signal_windows(episode) == 5 and 16 <= episode.first_count + episode.second_count <= 20
    assert episode.peak_count == 4
    telegram = AsyncMock()
    with (patch.object(app, "bot", telegram),
          patch.object(admins, "utc", return_value=sample_time(start + 5))):
        assert asyncio.run(app._deliver_admin_notification(steady_ids[0]))
    telegram.assert_awaited_once()
    method = telegram.await_args.args[0]
    assert method.__api_method__ == "sendRichMessage"
    rich = method.rich_message["html"]
    assert "Устойчивый рост" in rich and "<footer>Есть повод проверить TikTok" in rich, rich
    assert "<h3>Источники на старте</h3><ul><li>" in rich
    assert method.reply_markup.inline_keyboard[0][0].style == "primary"
    telegram.send_message.assert_not_awaited()
    for channel in (noisy, repeated, normal):
        assert not sample(channel, start + 5), channel
    thresholds = [waves._forecast([2] * 12, {}, start, p)["quick"] for p in waves.SENSITIVITY.values()]
    assert thresholds == [8, 5, 4, 3]

    def surface_buttons(markup):
        return {button.callback_data for row in markup.inline_keyboard for button in row}

    with (patch.object(app, "_main_menu_offer_state", return_value=(1, 47)),
          patch.object(app, "_project_top_is_enabled", return_value=False),
          patch.object(app, "load_teamlead_access", return_value=SimpleNamespace(permissions={"channel_admins.view"}))):
        owner = SimpleNamespace(tg_id=OWNERS[0], display_name="Owner")
        teamlead = SimpleNamespace(tg_id=919100, display_name="Teamlead")
        assert "ca:wstart" in surface_buttons(app._main_menu_view(owner)[1])
        assert "ca:wstart" not in surface_buttons(app._main_menu_view(teamlead)[1])
        with (patch.object(app._funnel_ui, "profile_status", side_effect=SQLAlchemyError("temporary failure")),
              patch.object(app.logging, "warning") as warning):
            available = surface_buttons(app._main_menu_view(owner)[1])
            assert "ca:wstart" in available and "fb:home" not in available
            warning.assert_called_once()
    async def check_access():
        for action in ("wstart", "wlist:0", "warchive", f"wnow:{quick}", f"waves:{quick}:60:0", f"wave:{episode.id}:{steady}:60:0",
                       f"wconfig:{quick}:60", "wmode:max:0:60", "waveset:0:0:60:0"):
            callback = CallbackQuery.model_validate(dict(
                id="delegated-wave", chat_instance="test", data=f"ca:{action}",
                from_user=dict(id=919100, is_bot=False, first_name="Teamlead"),
                message=dict(message_id=1, date=sample_time(start), chat=dict(id=919100, type="private")),
            ))
            with (patch.object(ui, "has_permission", return_value=True),
                  patch.object(CallbackQuery, "answer", new_callable=AsyncMock) as answer,
                  patch.object(ui, "show", new_callable=AsyncMock) as show):
                await ui.callback(callback, SimpleNamespace())
                answer.assert_awaited_once_with("Волны заявок доступны только владельцу.", show_alert=True)
                show.assert_not_awaited()

        for action, expected in (("wlist:0", f"ca:waves:{quick}:1440:0"),
                                 ("wstart", f"ca:waves:{quick}:1440:0"),
                                 (f"wnow:{quick}", f"ca:waves:{quick}:1440:0"),
                                 (f"wconfig:{quick}:60", f"ca:wmode:medium:{quick}:60")):
            callback = CallbackQuery.model_validate(dict(
                id="owner-wave", chat_instance="test", data=f"ca:{action}",
                from_user=dict(id=OWNERS[0], is_bot=False, first_name="Owner"),
                message=dict(message_id=1, date=sample_time(start), chat=dict(id=OWNERS[0], type="private")),
            ))
            channels = channel_list
            if action == "wstart":
                channels = {**channel_list, "total": 1, "rows": [(quick, "Реальный вход")]}
            with (patch.object(CallbackQuery, "answer", new_callable=AsyncMock) as answer,
                  patch.object(ui, "show", new_callable=AsyncMock) as show,
                  patch.object(waves, "channels", return_value=channels),
                  patch.object(waves, "overview", return_value={**live, "enabled": True, "mode": "medium"})):
                await ui.callback(callback, SimpleNamespace(get_state=AsyncMock(return_value=None)))
                answer.assert_awaited_once()
                _, panel, markup = show.await_args.args
                assert expected in surface_buttons(markup)
                if action == "wstart":
                    assert "Сводка за 24 часа" in panel
    channel_list = waves.channels(0, 6, now=sample_time(start))
    asyncio.run(check_access())
    return steady, steady_ids[1]


def check_current_sources():
    channel, new_channel = -1004850, -1004851
    start = BASE + 300
    now = sample_time(start)
    with db.session() as s, s.begin():
        for fixture, open_since in ((channel, start - 30), (new_channel, start - 2)):
            s.add(db.ChannelAdminChannel(channel_id=fixture, first_seen_at=waves._time(open_since)))
            add_open(s, fixture, open_since)
        s.add(db.ChannelAdminPerson(user_tg_id=4001, username="traffic_source", display_name="Source",
                                   is_bot=False, first_seen_at=now, last_seen_at=now))
        for creator, count in ((4001, 4), (4002, 3), (4003, 2), (4004, 1)):
            insert(s, channel, start - 1, count, creator=creator, people=[10] * count)
        insert(s, channel, start - 1, 2, creator=OWNERS[0])
        insert(s, channel, start - 1, 2, kind="worker")
        insert(s, channel, start - 1, 2, kind="bot")
        insert(s, channel, start - 1, 2, delay_after_window=150)
        insert(s, new_channel, start - 3, 6)
        insert(s, new_channel, start - 1, 2)
        s.flush()
        s.add(db.ChannelAdminRequestWave(channel_id=channel, sampled_through=start,
            recent_counts=json.dumps([2] * 15 + [5]), daily_peaks="{}"))

    live = waves.overview(channel, now=now)
    assert not live["active"] and (live["current"], live["usual"]) == (5, 2)
    assert live["live"] == 16 and live["others"] == 7
    assert live["sources"] == [("@traffic_source", 4), ("ID 4002", 3), ("ID 4003", 2)]
    partial = waves.overview(new_channel, now=now)
    assert partial["partial"] and partial["since"] == waves._time(start - 2) and partial["live"] == 2
    assert partial["usual"] is None and not partial["active"]
    stale = waves.overview(channel, now=sample_time(start + 9))
    assert stale["current"] is None and stale["usual"] is None and stale["live"] == 0

    target = SimpleNamespace(from_user=SimpleNamespace(id=OWNERS[0]))
    for snapshot, status in ((live, "Темп выше обычного"), (partial, "Темп пока не оценён"), (stale, "Свежих заявок нет")):
        with patch.object(ui, "show", new_callable=AsyncMock) as show, patch.object(waves, "overview", return_value=snapshot):
            asyncio.run(ui.wave_now(target, channel))
        panel = show.await_args.args[1]
        assert status in panel and "Есть повод проверить TikTok" not in panel
        if snapshot is partial:
            assert "за последние 15 мин" not in panel and "Израиль" in panel
    with db.session() as s, s.begin():
        s.scalar(select(db.Offer).where(db.Offer.channel_id == channel)).channel_access_failure_reason = "invite_permission_lost"
    inaccessible = waves.overview(channel, now=now)
    assert inaccessible["access_lost"] and not inaccessible["active"] and inaccessible["live"] is None


def check_archive(steady: int, undelivered: int):
    start = BASE + 240
    reopened, legacy, retained, empty, newest = range(-1004600, -1004595)
    snapshot = sample_time(start + 40)
    with db.session() as s, s.begin():
        active = s.scalar(select(db.Offer).where(db.Offer.channel_id == steady))
        active.is_open, active.stop_at = False, waves._time(start + 6)
        for offset, channel in enumerate((legacy, retained, empty, newest, reopened), 10):
            s.add(db.ChannelAdminChannel(channel_id=channel, title="Закрытый", first_seen_at=waves._time(start - 30)))
            s.add(db.Offer(title="Закрытый", channel_id=channel, start_at=waves._time(start - 30),
                           stop_at=waves._time(start + offset), description="", is_open=False))
            if channel != empty:
                insert(s, channel, start + 8, 12)
        # Multiple offers on the same channel consume only one archive slot.
        s.add(db.Offer(title="Повторный", channel_id=newest, start_at=waves._time(start + 13),
                       stop_at=waves._time(start + 15), description="", is_open=False))
        add_open(s, reopened, start + 20)
        s.flush()
        for channel in (legacy, retained, newest, reopened):
            s.add(db.ChannelAdminRequestWave(channel_id=channel, sampled_through=start + 9,
                recent_counts="[12]", daily_peaks="{}"))
        s.add(db.AdminNotification(tg_id=OWNERS[0], category="unrelated:test", text="Fixture",
                                   created_at=snapshot - timedelta(days=8), status="sent"))
        s.add(db.AdminNotification(tg_id=OWNERS[0], category=f"{waves.CATEGORY_PREFIX}{legacy}:{start}", text="Fixture",
                                   created_at=snapshot - timedelta(days=8), status="sent"))

    selected = waves.channels(0, 6, archived=True, now=snapshot)
    assert [row.channel_id for row in selected["rows"]] == [newest, retained]
    assert waves.history(newest, 60, 0, 6, now=snapshot)["archived"]
    assert not waves.history(reopened, 60, 0, 6, now=snapshot)["archived"]
    with db.session() as s:
        notice = s.get(db.AdminNotification, undelivered)
        stale_category = notice.category
    with patch.object(admins, "utc", return_value=sample_time(start + 6)):
        assert not admins.prepare_admin_notice(undelivered, stale_category)
    assert not waves._sample_channel(newest, start + 40, snapshot, OWNERS, app._queue_admin_notifications_tx)
    waves.prune_history(now=snapshot)
    waves.prune_history(now=snapshot)
    with db.session() as s:
        for channel in (legacy, steady):
            assert s.get(db.ChannelAdminRequestWave, channel) is None
            assert not s.scalar(select(db.ChannelAdminWaveEpisode.id).where(db.ChannelAdminWaveEpisode.channel_id == channel))
        for channel in (newest, retained, reopened):
            assert s.get(db.ChannelAdminRequestWave, channel) is not None
        assert s.scalar(select(db.ChannelTrafficEvent.id).where(db.ChannelTrafficEvent.channel_id == legacy).limit(1))
        assert s.scalar(select(db.AdminNotification.id).where(db.AdminNotification.category == "unrelated:test"))
        assert not s.scalar(select(db.AdminNotification.id).where(db.AdminNotification.category == f"{waves.CATEGORY_PREFIX}{legacy}:{start}"))


def check_existing_schema():
    # Exercise the real additive migration on a disposable pre-update schema.
    engine = create_engine("sqlite://")
    with engine.begin() as con:
        con.exec_driver_sql("CREATE TABLE channel_admin_request_waves (channel_id BIGINT PRIMARY KEY)")
        con.exec_driver_sql("CREATE TABLE channel_admin_wave_episodes (id INTEGER PRIMARY KEY, sources TEXT)")
        con.exec_driver_sql("INSERT INTO channel_admin_request_waves VALUES (-100)")
        con.exec_driver_sql("INSERT INTO channel_admin_wave_episodes VALUES (1, 'legacy source')")
    with patch.object(db, "engine", engine):
        db._migrate_channel_admin_wave_confirmation()
        db._migrate_channel_admin_wave_confirmation()
    with engine.connect() as con:
        fields = {field["name"] for field in inspect(con).get_columns("channel_admin_wave_episodes")}
        assert {"last_alert_rate", "alert_level", "last_alert_bucket", "typical_peak", "confirmation_buckets"} <= fields
        assert con.exec_driver_sql("SELECT channel_id, channel_wide FROM channel_admin_request_waves").one() == (-100, None)
        assert con.exec_driver_sql("SELECT sources, alert_level FROM channel_admin_wave_episodes").one() == ("legacy source", None)
    engine.dispose()


def check_adaptive_alerts():
    start = BASE + 600
    growth, stable, repeats, learned, legacy, high = range(-1005500, -1005494)
    fixtures = (growth, stable, repeats, learned, legacy, high)

    def sample(channel, offset):
        end = start + offset
        return waves._sample_channel(channel, end, sample_time(end), OWNERS, app._queue_admin_notifications_tx)

    def message(ids):
        assert len(ids) == len(OWNERS)
        with db.session() as s:
            recipients = [s.get(db.AdminNotification, nid) for nid in ids]
            assert {r.tg_id for r in recipients} == set(OWNERS)
            assert len({r.category for r in recipients}) == 1
            return recipients[0].text

    with db.session() as s, s.begin():
        for channel in fixtures:
            s.add(db.ChannelAdminChannel(channel_id=channel, title="<Рост>", first_seen_at=waves._time(start - 80)))
            add_open(s, channel, start - 80)
            for b in range(start - 40, start):
                insert(s, channel, b, 2)
        for i, amount in enumerate([6, 6, 12, 12, 45, 45] + [110] * 7):
            # Team links alone must also be able to trigger the signal.
            insert(s, growth, start + i, amount, kind="worker", creator=1)
        for i in range(12):
            insert(s, stable, start + i, 6)
            insert(s, repeats, start + i, 6 if i < 2 else 7,
                   people=None if i < 2 else [900000 + n for n in range(7)])
        for i in range(2):
            insert(s, learned, start + i, 30)
        # A new version must not train on the narrower, old admin-only baseline.
        s.flush()
        s.add(db.ChannelAdminRequestWave(channel_id=legacy, channel_wide=False, sampled_through=start - 1,
              recent_counts="[300,300,300,300]", daily_peaks='{"1":{"0":300}}'))
        for i, peak in enumerate((10, 15, 1000)):
            first = start - 200 - i * 30
            s.add(db.ChannelAdminWaveEpisode(channel_id=learned, channel_title="Test", started_bucket=first,
                through_bucket=first + 6, observed_buckets=6, confirmation_buckets=2, finished_reason="quiet",
                usual=2, reference_minutes=60, seasonal=0, trained_days=0, threshold=5, first_count=7,
                second_count=8, peak_count=peak, requests_count=100, sources="[[],0]", alert_level=2,
                last_alert_bucket=first + 2, last_alert_rate=7.5))
        for i in range(60):
            insert(s, high, start + i, 84, kind="worker" if i % 2 else "admin")

    for channel in fixtures:
        assert not sample(channel, 0)
    with db.session() as s:
        upgraded = s.get(db.ChannelAdminRequestWave, legacy)
        assert upgraded.channel_wide and json.loads(upgraded.recent_counts)[-10:] == [2] * 10
        assert "300" not in upgraded.daily_peaks
    first = sample(growth, 2)
    initial = message(first)
    assert "📈 Волна заявок" in initial and "Трафферы <b>12</b>" in initial and "&lt;Рост&gt;" in initial
    assert not sample(growth, 3)
    second = sample(growth, 4)
    assert "Заявки идут активнее" in message(second)
    assert not sample(growth, 4)
    with db.session() as s:
        assert not waves.notice_is_current_tx(s, growth, start + 2, sample_time(start + 4))
        assert waves.notice_is_current_tx(s, growth, start + 4, sample_time(start + 4))
    assert "🔥 Волна усилилась" in message(sample(growth, 6))
    assert "🚨 Новый скачок" in message(sample(growth, 8))
    assert not sample(growth, 12)
    assert "🚨 Поток всё ещё очень высокий" in message(sample(growth, 13))
    card = waves.history(growth, 15, 0, 6, now=sample_time(start + 13))
    assert card["active"] == 1 and card["total"] == 1
    assert card["requests"] == card["period_requests"] == 770
    assert card["split"]["worker"] == 770 and card["volumes"][card["active_id"]] == 770
    assert card["rows"][0].requests_count == 896  # whole episode vs. 15 minute slice
    assert not sample(growth, 16)
    with db.session() as s:
        assert not waves.notice_is_current_tx(s, growth, start + 13, sample_time(start + 16))
    assert "Волна заявок" in message(sample(stable, 2))
    assert not sample(stable, 11)
    assert "Высокий темп держится" in message(sample(stable, 12))
    assert not sample(stable, 12)
    assert sample(repeats, 2) and not sample(repeats, 12)
    learned_text = message(sample(learned, 2))
    assert "🔥 Сильная волна" in learned_text and "Типичный пик прошлых волн · 15" in learned_text
    assert "🔥 Сильная волна" in message(sample(high, 2))
    assert not sample(high, 8)
    assert "Сильная волна продолжается" in message(sample(high, 9))
    for i in range(16, 59, 7):
        message(sample(high, i))
    # At 120 minutes this is above 5,000 actual requests, not an extrapolation.
    report = waves.history(high, 1440, 0, 6, now=sample_time(start + 60))
    assert report["period_requests"] == 5120
    assert report["trend"] == (420, 420, 5040)
    with patch.object(ui, "show", new_callable=AsyncMock) as show, patch.object(waves, "history", return_value=report):
        asyncio.run(ui.wave_history(SimpleNamespace(), high, 1440, 0))
    _, panel, keyboard = show.await_args.args
    assert "5 040" in panel and "Трафферы <b>2 520</b>" in panel and "420 → <b>420</b>" in panel
    assert len(panel.encode("utf-16-le")) // 2 < 3900
    assert all(len(b.callback_data.encode()) <= 64 for row in keyboard.inline_keyboard for b in row)
    with db.session() as s:
        ten, previous, two_hours, split = waves._volume(s, high, start + 60, sample_time(start + 60), OWNERS)
        assert (ten, previous, two_hours) == (420, 420, 5040)
        assert split == {"admin": 168, "worker": 252}
    print("PASS: growth, escalation, sustained reminders, duplicates, upgrade, 5,040 requests and clipped intervals")


def check():
    db.ensure_schema()
    check_existing_schema()
    midnight_day = BASE // waves.BUCKETS_PER_DAY
    last_slot = str(waves.BUCKETS_PER_DAY // waves.SLOT_BUCKETS - 1)
    previous_nights = {str(midnight_day - i - 1): {last_slot: 12 + i} for i in range(1, 4)}
    assert waves._seasonal_peak(previous_nights, midnight_day * waves.BUCKETS_PER_DAY) == (14, 3)
    day, bucket_today = divmod(BASE - 1, waves.BUCKETS_PER_DAY)
    seasonal_now = {str(day - i): {str(bucket_today // waves.SLOT_BUCKETS): 25} for i in range(1, 4)}
    steady_peak = [2] * 22 + [25] * 12
    with db.session() as s:
        assert waves._signal_reference(s, ONGOING, steady_peak, {}, BASE, None) is not None
        assert waves._signal_reference(s, ONGOING, steady_peak, seasonal_now, BASE, None) is None
    with db.session() as s, s.begin():
        for channel in (FIRST, REPEATS, SEASONAL, YOUNG, OUTSIDE, RESTORED, FAST, NOISY, ONGOING, ENDED):
            coverage = {YOUNG: 4, FAST: 5, NOISY: 5}.get(channel, 70)
            at = waves._time(BASE - coverage)
            s.add(db.ChannelAdminChannel(channel_id=channel, title="<Канал>", first_seen_at=at))
            if channel != OUTSIDE:
                s.add(db.ChannelAdminOfferChannel(channel_id=channel))
                add_open(s, channel, BASE - coverage)
        s.add(db.ChannelAdminPerson(user_tg_id=1234, display_name="<Админ>", first_seen_at=waves._time(BASE),
                                    last_seen_at=waves._time(BASE), is_bot=False))
        worker = db.Worker(tg_id=911, display_name="Worker", is_approved=True)
        offer = db.Offer(title="Previous offer", channel_id=FIRST, start_at=waves._time(BASE - 60),
                         price_uah=100, is_open=False, description="")
        s.add_all((worker, offer))
        s.flush()
        s.add(db.WorkerOfferLink(worker_id=worker.id, offer_id=offer.id, invite_link=WORKER_URL, link_name="Fixture"))
        for bucket in range(BASE - 38, BASE - 2):
            insert(s, FIRST, bucket, 2)
            insert(s, REPEATS, bucket, 2)
            insert(s, ONGOING, bucket, 25 if bucket >= BASE - 12 else 2)
            insert(s, ENDED, bucket, 25 if BASE - 12 <= bucket < BASE - 5 else 2)
        for bucket, attractive, volatile in zip(range(BASE - 5, BASE), (2, 3, 2, 15, 16), (1, 20, 1, 16, 16)):
            insert(s, FAST, bucket, attractive)
            insert(s, NOISY, bucket, volatile)
        for bucket in (BASE - 2, BASE - 1):
            insert(s, FIRST, bucket, 12 if bucket == BASE - 2 else 14)
            insert(s, FIRST, bucket, 20, creator=999)
            insert(s, FIRST, bucket, 20, creator=998)
            insert(s, FIRST, bucket, 20, kind="worker")
            insert(s, FIRST, bucket, 20, kind="bot")
            insert(s, FIRST, bucket, 20, creator=None)
            insert(s, FIRST, bucket, 20, url=WORKER_URL)
            insert(s, FIRST, bucket, 20, request=False)
            insert(s, REPEATS, bucket, 18, people=list(range(18)))
            insert(s, YOUNG, bucket, 20)
            insert(s, OUTSIDE, bucket, 30)
            insert(s, RESTORED, bucket, 30)
            insert(s, SEASONAL, bucket, 12)
            insert(s, ONGOING, bucket, 25)
        bot_id = admins.current_bot_id()
        s.add_all([
            db.ChannelAdminBotAccess(channel_id=RESTORED, bot_id=bot_id, is_admin=False,
                                     observed_at=waves._time(BASE - 46), event_key="fixture:lost"),
            db.ChannelAdminBotAccess(channel_id=RESTORED, bot_id=bot_id, is_admin=True,
                                     observed_at=waves._time(BASE - 4), event_key="fixture:restore"),
        ])
        day, bucket_today = divmod(BASE - 1, waves.BUCKETS_PER_DAY)
        slot = str(bucket_today // waves.SLOT_BUCKETS)
        s.add(db.ChannelAdminRequestWave(channel_id=SEASONAL, sampled_through=BASE - 2,
            recent_counts=json.dumps([2] * 30), daily_peaks=json.dumps({str(day - i): {slot: 12} for i in range(1, 4)})))

    cursor = waves._ScanCursor()
    with patch.object(waves, "BATCH_SIZE", 1), patch.object(waves, "_sample_channel", return_value=[]) as sample:
        for _ in range(2):
            waves.scan(app._queue_admin_notifications_tx, OWNERS, now=sample_time(BASE), cursor=cursor)
    assert len({call.args[0] for call in sample.call_args_list}) == 2

    delivered = scan_with_competing_commit(BASE)
    assert len(delivered) == 3 * len(OWNERS)
    assert scan(BASE) == []
    with db.session() as s:
        scopes = {entry.channel_id: entry for entry in s.scalars(select(db.ChannelAdminWaveEpisode))}
        assert set(scopes) == {FIRST, FAST, ONGOING}
        assert scopes[FAST].reference_minutes == 6
        assert scopes[ONGOING].usual == 2 and scopes[ONGOING].first_count == 25
        alerts = s.scalars(select(db.AdminNotification).where(
            db.AdminNotification.category == f"{waves.CATEGORY_PREFIX}{FIRST}:{BASE}",
        )).all()
        ids = [entry.id for entry in alerts]
        assert {entry.tg_id for entry in alerts} == set(OWNERS)
        assert all(entry.category == f"{waves.CATEGORY_PREFIX}{FIRST}:{BASE}" for entry in alerts)
        assert all("<b>266</b>" in entry.text and "<b>132</b>" in entry.text and "<b>134</b>" in entry.text for entry in alerts)
        assert all("&lt;Канал&gt;" in entry.text and "Трафферы <b>80</b>" in entry.text for entry in alerts)
        assert s.get(db.ChannelAdminRequestWave, SEASONAL).release_below is None
        assert s.get(db.ChannelAdminRequestWave, OUTSIDE) is None
        assert len(json.loads(s.get(db.ChannelAdminRequestWave, RESTORED).recent_counts)) == 4
        first_recipient = s.get(db.AdminNotification, ids[0]).tg_id
    send = AsyncMock()
    with (patch.object(app, "bot", SimpleNamespace(send_message=send)),
          patch.object(admins, "utc", return_value=sample_time(BASE))):
        assert asyncio.run(app._deliver_admin_notification(ids[0]))
    assert send.await_args.args[0] == first_recipient
    assert send.await_args.kwargs["parse_mode"] == "HTML"
    assert send.await_args.kwargs["reply_markup"].inline_keyboard[0][0].callback_data == f"ca:waves:{FIRST}:1440:0"

    with db.session() as s, s.begin():
        insert(s, FIRST, BASE, 30)
        insert(s, FIRST, BASE + 1, 30)
    assert scan_with_competing_commit(BASE + 2) == []  # The active wave survives a second write conflict.
    with db.session() as s:
        assert s.get(db.ChannelAdminRequestWave, FIRST).sampled_through == BASE + 2
    assert scan(BASE + 5) == []  # Three quiet two-minute buckets rearm it.
    with db.session() as s, s.begin():
        # A previously long peak can still dominate the full 90-minute history.
        s.get(db.ChannelAdminRequestWave, FIRST).recent_counts = json.dumps([30] * 42 + [0] * 3)
        insert(s, FIRST, BASE + 5, 30)
    assert scan(BASE + 6) == []
    with db.session() as s, s.begin():
        # These were received on time but their transaction committed after the first sample.
        insert(s, FIRST, BASE + 5, 8)
        insert(s, FIRST, BASE + 6, 30)
    repeated = scan(BASE + 7)
    assert len(repeated) == len(OWNERS) and set(repeated).isdisjoint(ids)
    with db.session() as s:
        state = s.get(db.ChannelAdminRequestWave, FIRST)
        assert len(json.loads(state.recent_counts)) <= waves.RECENT_BUCKETS
        alert = s.get(db.AdminNotification, repeated[0])
        category = alert.category
    assert scan(BASE + 13) == []  # A sampler outage cannot rearm a live wave.
    with db.session() as s:
        assert s.get(db.ChannelAdminRequestWave, FIRST).release_below is not None
    timestamp = sample_time(BASE + 13)
    with patch.object(admins, "utc", return_value=timestamp):
        assert not admins.prepare_admin_notice(repeated[0], category)
    stats = waves.history(FIRST, 60, 0, 6, now=timestamp)
    assert (stats["enabled"], stats["total"], stats["active"], stats["peak"], stats["requests"]) == (
        True, 2, 1, 134, 394,
    )
    newest, earlier = stats["rows"]
    assert waves.episode(earlier.id).finished_reason == "quiet"
    assert newest.observed_buckets < newest.through_bucket - newest.started_bucket
    assert waves.history(FIRST, 15, 0, 6, now=timestamp)["total"] == 1
    fast = waves.history(FAST, 15, 0, 6, now=sample_time(BASE))
    assert [window.peak for window in fast["timeline"] if window.peak is not None] == [2, 3, 2, 15, 16]
    assert fast["period_requests"] == sum(window.requests for window in fast["timeline"]) == 38
    day_view = waves.history(FIRST, 1440, 0, 6, now=timestamp)
    assert any(window.peak is None for window in day_view["timeline"])
    assert day_view["period_requests"] == sum(window.requests for window in day_view["timeline"])
    assert day_view["period_requests"] > max(window.peak or 0 for window in day_view["timeline"])
    assert ui._wave_window("7") == waves.DEFAULT_WINDOW and ui._wave_window("180") == 180

    target = SimpleNamespace(from_user=SimpleNamespace(id=OWNERS[0]))
    show = AsyncMock()
    with patch.object(ui, "show", show), patch.object(waves, "history", return_value=stats):
        asyncio.run(ui.wave_history(target, FIRST, 60, 0))
    _, screen, keyboard = show.await_args.args
    assert all(label in screen for label in ("пик людей за 2 мин", "1 час", "Волны заявок", "Израиль"))
    assert any(button.callback_data == f"ca:waves:{FIRST}:60:0" and button.style == "primary"
               for row in keyboard.inline_keyboard for button in row)
    assert any(button.callback_data == f"ca:waves:{FIRST}:1440:0" for row in keyboard.inline_keyboard for button in row)
    with patch.object(ui, "show", show):
        asyncio.run(ui.wave_details(target, newest.id, FIRST, 60, 0))
    assert "Данные есть за" in show.await_args.args[1]

    check_wave_regressions()
    check_catch_up_signals()
    check_period_volume()
    waves.set_enabled(False, now=timestamp)
    assert scan(BASE + 14) == []
    assert waves.episode(newest.id).finished_reason == "disabled"
    assert not waves.history(FIRST, 180, 0, 6, now=timestamp)["enabled"]
    assert not admins.prepare_admin_notice(repeated[0], category)
    waves.set_enabled(True, now=waves._time(BASE + 15))
    with db.session() as s, s.begin():
        insert(s, FIRST, BASE + 14, 40)
        insert(s, FIRST, BASE + 15, 40)
    assert scan(BASE + 16) == []  # Resuming does not reuse time spent disabled.
    check_archive(*check_sensitivity_and_ingestion())
    check_current_sources()
    check_adaptive_alerts()
    admins.set_analytics_enabled(False)
    assert scan(BASE + 17) == []
    check_large_postgres_sample()
    print("PASS: ingestion, owner access, four sensitivities, three signal types, recent totals and bounded archive")


if __name__ == "__main__":
    try:
        check()
    finally:
        db.engine.dispose()
        scratch.cleanup()
