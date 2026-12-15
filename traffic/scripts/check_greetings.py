"""Disposable SQLite acceptance checks for greeting selection and campaigns."""
from __future__ import annotations

import os
import asyncio
import sys
import tempfile
from unittest.mock import patch
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
scratch = tempfile.TemporaryDirectory(prefix="statbot_greetings_")
os.environ["DATABASE_URL"] = "sqlite:///" + (Path(scratch.name) / "test.db").as_posix()
os.environ["APP_ENV"] = "development"
os.environ.setdefault("BOT_TOKEN", "123456:TESTTOKEN")

from dataclasses import replace
import hub_features
# Exercise the original feature in this isolated process.
hub_features.HUB_FEATURES = replace(hub_features.HUB_FEATURES, greetings=True)

import db  # noqa: E402
import greeting_service as greetings  # noqa: E402
import greeting_campaigns as campaigns  # noqa: E402
import app  # noqa: E402
import membership_service  # noqa: E402
import greeting_ui  # noqa: E402
import greeting_runtime  # noqa: E402
from sqlalchemy import create_engine, func, inspect, select  # noqa: E402


def capture(key: str, user_id: int, *, kind: str = "request", username: str = "user",
            at: datetime | None = None, chat: int | None = None) -> None:
    with db.session() as s, s.begin():
        greetings.capture_event_tx(
            s, source_key=key, source_kind=kind, channel_id=-100777,
            user_tg_id=user_id, username=username, display_name="Тест ◇",
            channel_title="Канал", event_at=at or datetime.now(timezone.utc),
            recipient_chat_id=chat if chat is not None else user_id,
        )


try:
    assert app.dp is not None
    db.ensure_schema()
    assert "idx_greeting_event_deadline" in {
        index["name"] for index in inspect(db.engine).get_indexes("greeting_events")
    }
    with db.session() as s, s.begin():
        s.add(db.Offer(title="Проект", channel_id=-100777, description="Тест",
                       price_uah=0, billing_basis="join_request", join_mode="approval_required",
                       start_at=datetime.now(timezone.utc) - timedelta(hours=1),
                       is_open=True, auto_start_queued=False))
    offer_id = greetings.snapshot()["projects"][0]["id"]
    assert greetings.snapshot()["enabled"] is False
    greetings.save_variant(None, text="Здравствуйте, {name}! {channel} / {offer}", actor_id=123)
    greetings.set_project(offer_id, True, 123)
    greetings.set_quota(10, 123)
    revision = greetings.snapshot()["revision"]
    greetings.set_enabled(True, 123, minutes=60, expected_revision=revision)
    with db.session() as s:
        started_at = s.get(db.Offer, offer_id).start_at
    capture("before-project-start", 9091, at=started_at - timedelta(minutes=1))
    with db.session() as s:
        assert s.scalar(select(db.GreetingEvent.status).where(
            db.GreetingEvent.source_key == "before-project-start")) == "skipped_no_project"
    capture("expired-backlog", 9090)
    with db.session() as s, s.begin():
        stale = s.scalar(select(db.GreetingEvent).where(
            db.GreetingEvent.source_key == "expired-backlog"))
        stale.deadline_at = datetime.now(timezone.utc) - timedelta(seconds=1)
    capture("r1", 1001)
    candidate = greetings.claim_next()
    assert candidate and candidate["send"]
    assert greetings.expire_stale_pending() == 1
    with db.session() as s:
        assert s.scalar(select(db.GreetingEvent.status).where(
            db.GreetingEvent.source_key == "expired-backlog")) == "expired"
    sending = greetings.begin_send(candidate["id"])
    assert sending and sending["chat_id"] == 1001
    assert "Тест ◇" in sending["text"]
    greetings.finish_send(candidate["id"], "sent", message_id=555)
    capture("r2", 1001)
    assert greetings.claim_next()["send"] is False
    with db.session() as s:
        assert s.scalar(select(db.GreetingEvent.status).where(db.GreetingEvent.source_key == "r2")) == "skipped_contacted"
    assert greetings.record_private_interaction(1001, "user", source_key="message:1001:1")
    assert not greetings.record_private_interaction(1001, "user", source_key="message:1001:1")
    with db.session() as s:
        assert s.get(db.GreetingContact, 1001).interaction_count == 1
    assert campaigns.audience_summary()["available"] == 1
    campaign_id = campaigns.create_campaign(text="Рассылка", photo="", button_text="",
                                            button_url="", actor_id=123, expected_audience=1)
    item = campaigns.claim_next()
    assert item and item["send"] and item["user_tg_id"] == 1001
    campaigns.finish_send(campaign_id, 1001, "sent", message_id=777)
    assert campaigns.claim_next() is None
    greetings.add_blacklist([2001], ["BlockedUser"], 123)
    capture("r3", 2001)
    assert greetings.claim_next()["send"] is False
    capture("r4", 2002, username="blockeduser")
    assert greetings.claim_next()["send"] is False
    with db.session() as s:
        assert s.get(db.GreetingBlacklistId, 2002) is not None
    assert greetings.remove_blacklist("username", "BLOCKEDUSER")
    with db.session() as s:
        assert s.get(db.GreetingBlacklistId, 2002) is None
    capture("r4-after-remove", 2002, username="blockeduser")
    unblocked = greetings.claim_next()
    assert unblocked and unblocked["send"]
    assert greetings.begin_send(unblocked["id"])
    greetings.finish_send(unblocked["id"], "sent", message_id=2002)
    greetings.add_blacklist([], ["SecondRule"], 123)
    capture("second-rule", 2003, username="secondrule")
    assert greetings.claim_next()["send"] is False
    assert greetings.add_blacklist([2003], [], 123)[0] == 1
    assert greetings.remove_blacklist("username", "secondrule")
    with db.session() as s:
        assert s.get(db.GreetingBlacklistId, 2003).source == "manual"
    capture("second-rule-manual-id", 2003, username="renamed")
    assert greetings.claim_next()["send"] is False
    assert greetings.clear_blacklist() == 2
    with db.session() as s:
        assert s.get(db.GreetingBlacklistId, 2001) is None
        assert s.get(db.GreetingBlacklistId, 2003) is None
    capture("expired", 3001, at=datetime.now(timezone.utc) - timedelta(minutes=6))
    with db.session() as s:
        assert s.scalar(select(db.GreetingEvent.status).where(db.GreetingEvent.source_key == "expired")) == "expired"
    capture("join", 4001, kind="join")
    candidate = greetings.claim_next()
    assert candidate and candidate["send"]
    assert greetings.begin_send(candidate["id"])["chat_id"] == 4001
    assert greetings.recover_interrupted() == 1
    with db.session() as s:
        assert s.get(db.GreetingEvent, candidate["id"]).status == "uncertain"
    assert greetings.record_private_interaction(4001, "joined")
    assert campaigns.audience_summary()["available"] == 2
    campaign_two = campaigns.create_campaign(text="Вторая рассылка", photo="",
        button_text="", button_url="", actor_id=123, expected_audience=2)
    first_contact = campaigns.claim_next()
    assert first_contact and first_contact["send"]
    greetings.add_blacklist([first_contact["user_tg_id"]], [], 123)
    assert not campaigns.authorize_send(campaign_two, first_contact["user_tg_id"])
    second_contact = campaigns.claim_next()
    assert second_contact and second_contact["send"]
    assert campaigns.authorize_send(campaign_two, second_contact["user_tg_id"])
    campaigns.finish_send(campaign_two, second_contact["user_tg_id"], "retry", retry_after=10)
    assert campaigns.claim_next() is None
    with db.session() as s, s.begin():
        row = s.get(db.GreetingCampaignRecipient, (campaign_two, second_contact["user_tg_id"]))
        row.next_attempt_at = datetime.now(timezone.utc) - timedelta(seconds=1)
    repeated = campaigns.claim_next()
    assert repeated and repeated["send"]
    campaigns.finish_send(campaign_two, repeated["user_tg_id"], "sent", message_id=778)
    assert campaigns.claim_next() is None
    # A greeting delayed by Telegram's retry timer must not freeze campaigns.
    capture("delayed-greeting", 5003)
    delayed = greetings.claim_next()
    assert delayed and delayed["send"]
    assert greetings.begin_send(delayed["id"])
    greetings.finish_send(delayed["id"], "retry", retry_after=60)
    campaign_three = campaigns.create_campaign(text="Очередь", photo="",
        button_text="", button_url="", actor_id=123, expected_audience=1)
    campaign_item = campaigns.claim_next()
    assert campaign_item and campaign_item["send"]
    capture("urgent-after-campaign-claim", 5004)
    assert not campaigns.authorize_send(campaign_three, campaign_item["user_tg_id"])
    urgent = greetings.claim_next()
    assert urgent and urgent["send"]
    assert greetings.begin_send(urgent["id"])
    greetings.finish_send(urgent["id"], "sent", message_id=5004)
    campaign_item = campaigns.claim_next()
    assert campaign_item and campaign_item["send"]
    campaigns.finish_send(campaign_three, campaign_item["user_tg_id"], "sent", message_id=779)
    assert campaigns.claim_next() is None
    with db.session() as s, s.begin():
        bulk = db.GreetingCampaign(status="queued", active_slot=1, text="Проверка остановки",
                                   created_by=123, total_count=251)
        s.add(bulk)
        s.flush()
        bulk_id = int(bulk.id)
        s.add_all(db.GreetingCampaignRecipient(campaign_id=bulk_id,
                  user_tg_id=90_000 + index, status="pending") for index in range(250))
        s.add(db.GreetingCampaignRecipient(campaign_id=bulk_id,
              user_tg_id=90_250, status="sending", sending_at=datetime.now(timezone.utc)))
    assert campaigns.stop_campaign(bulk_id)
    with db.session() as s:
        assert s.scalar(select(func.count()).select_from(db.GreetingCampaignRecipient).where(
            db.GreetingCampaignRecipient.campaign_id == bulk_id,
            db.GreetingCampaignRecipient.status == "cancelled")) == 250
        assert s.get(db.GreetingCampaignRecipient, (bulk_id, 90_250)).status == "sending"
    assert campaigns.recover_interrupted() == 1
    with db.session() as s:
        assert s.get(db.GreetingCampaignRecipient, (bulk_id, 90_250)).status == "uncertain"
    greetings.set_quota(5, 123)
    selected = 0
    for index in range(20):
        capture(f"quota-{index}", 6000 + index)
        picked = greetings.claim_next()
        if picked["send"]:
            assert greetings.begin_send(picked["id"])
            greetings.finish_send(picked["id"], "sent", message_id=7000 + index)
            selected += 1
    assert selected == 10
    for numerator, denominator, groups in ((1, 20, 2), (20, 20, 1), (1, 13, 2)):
        greetings.set_quota(numerator, 123, denominator)
        current = greetings.snapshot()
        assert (current["quota"], current["batch_size"]) == (numerator, denominator)
        selected = 0
        for index in range(denominator * groups):
            user_id = 100_000 + denominator * 1000 + numerator * 100 + index
            capture(f"frequency-{numerator}-{denominator}-{index}", user_id)
            picked = greetings.claim_next()
            assert picked is not None
            if picked["send"]:
                assert greetings.begin_send(picked["id"])
                greetings.finish_send(picked["id"], "sent", message_id=user_id)
                selected += 1
        assert selected == numerator * groups
    for numerator, denominator in ((21, 20), (1, 21), (1, 0), (-1, 20)):
        try:
            greetings.set_quota(numerator, 123, denominator)
            raise AssertionError("invalid greeting frequency accepted")
        except ValueError:
            pass
    legacy_engine = create_engine("sqlite:///" + (Path(scratch.name) / "legacy.db").as_posix())
    with legacy_engine.begin() as connection:
        connection.exec_driver_sql("CREATE TABLE greeting_config ("
            "id INTEGER PRIMARY KEY, recipients_per_ten INTEGER NOT NULL, "
            "batch_cursor INTEGER NOT NULL)")
        connection.exec_driver_sql("INSERT INTO greeting_config VALUES (1, 7, 4)")
    with patch.object(db, "engine", legacy_engine):
        db._migrate_greeting_frequency_columns()
        db._migrate_greeting_frequency_columns()
    with legacy_engine.connect() as connection:
        assert connection.exec_driver_sql("SELECT recipients_per_batch, batch_size, "
            "batch_cursor_v2 FROM greeting_config").one() == (7, 10, 4)
        assert {"recipients_per_batch", "batch_size", "batch_cursor_v2"}.issubset(
            {column["name"] for column in inspect(connection).get_columns("greeting_config")})
    legacy_engine.dispose()
    greetings.set_quota(10, 123)
    capture("black-after-reserve", 7001)
    picked = greetings.claim_next()
    assert picked["send"]
    greetings.add_blacklist([7001], [], 123)
    assert greetings.begin_send(picked["id"]) is None
    with db.session() as s:
        assert s.get(db.GreetingEvent, picked["id"]).status == "skipped_blacklist"
    capture("project-off-after-reserve", 7002)
    picked = greetings.claim_next()
    assert picked["send"]
    greetings.set_project(offer_id, False, 123)
    assert greetings.begin_send(picked["id"]) is None
    with db.session() as s:
        assert s.get(db.GreetingEvent, picked["id"]).status == "cancelled_project"
    greetings.set_project(offer_id, True, 123)
    with db.session() as s, s.begin():
        greetings.observe_admin_tx(s, channel_id=-100777, user_tg_id=7003,
                                   is_admin=True, observed_at=datetime.now(timezone.utc))
    capture("observed-admin", 7003)
    picked = greetings.claim_next()
    assert not picked["send"]
    with db.session() as s:
        assert s.get(db.GreetingEvent, picked["id"]).status == "skipped_admin"
    request_id, created = app._enqueue_lead_ingest_once_sync(
        -100777, "https://t.me/+sample", "sample", 5001,
        datetime.now(timezone.utc), username="integrated",
        user_chat_id=6001, display_name="Интеграция", channel_title="Канал",
    )
    assert request_id > 0 and created
    with db.session() as s:
        assert s.scalar(select(db.GreetingEvent.recipient_chat_id).where(
            db.GreetingEvent.user_tg_id == 5001)) == 6001
    accepted = membership_service.accept_membership_event(
        db.session, bot_id=123, update_id=12345, channel_id=-100777,
        affected_user_tg_id=5002, affected_username="joined",
        affected_display_name="Подписчик", channel_title="Канал",
        old_status="left", new_status="member",
        event_at=datetime.now(timezone.utc),
    )
    assert not accepted["duplicate"]
    with db.session() as s:
        assert s.scalar(select(db.GreetingEvent.id).where(
            db.GreetingEvent.user_tg_id == 5002,
            db.GreetingEvent.source_kind == "join")) is not None
    # Optional capture failures must not roll back the durable statistics inboxes.
    with (patch.object(app, "_capture_greeting_event_tx", side_effect=RuntimeError("test capture failure")),
          patch("logging.exception")):
        isolated_request, created = app._enqueue_lead_ingest_once_sync(
            -100777, "", "", 5011, datetime.now(timezone.utc))
    assert created and isolated_request > 0
    with db.session() as s:
        assert s.get(db.LeadIngestEvent, isolated_request) is not None
    with (patch.object(membership_service, "capture_event_tx", side_effect=RuntimeError("test capture failure")),
          patch("logging.exception")):
        isolated_join = membership_service.accept_membership_event(
            db.session, bot_id=123, update_id=12346, channel_id=-100777,
            affected_user_tg_id=5012, old_status="left", new_status="member",
            event_at=datetime.now(timezone.utc))
    assert not isolated_join["duplicate"]
    with db.session() as s:
        assert s.get(db.MembershipEvent, isolated_join["event_id"]) is not None
    csv_parts = greetings.export_csv_parts(Path(scratch.name) / "exports", max_bytes=600)
    assert len(csv_parts) > 1
    assert all(path.read_text(encoding="utf-8-sig").startswith("id,событие,статус")
               for path in csv_parts)
    for _ in range(2):
        existing = greetings.claim_next()
        if existing and existing["send"]:
            greetings.begin_send(existing["id"])
            greetings.finish_send(existing["id"], "sent", message_id=9000 + existing["id"])
    for index in range(10):
        capture(f"unavailable-chat-{index}", 7900 + index, kind="join")
        picked = greetings.claim_next()
        assert picked and picked["send"]
        assert greetings.begin_send(picked["id"])
        result = greetings.finish_send(picked["id"], "failed", kind="forbidden")
        assert not result["auto_disabled"]
    assert greetings.snapshot()["enabled"] is True
    assert greetings.snapshot()["errors"] == 0
    auto_stops = 0
    for index in range(10):
        capture(f"error-{index}", 8000 + index)
        picked = greetings.claim_next()
        assert picked and picked["send"]
        assert greetings.begin_send(picked["id"])
        result = greetings.finish_send(picked["id"], "failed", kind="bad_request")
        auto_stops += int(result["auto_disabled"])
    assert auto_stops == 1
    assert greetings.snapshot()["enabled"] is False
    outcomes = greetings.outcome_summary()
    assert outcomes["failed"] >= 20
    assert outcomes["sent"] >= 1
    assert outcomes["skipped"] >= 1
    assert outcomes["total"] >= outcomes["failed"] + outcomes["sent"] + outcomes["skipped"]
    outcome_report = greetings.report()
    assert any(status.startswith("skipped_") for status, _count in outcome_report["skips"])
    assert any(kind == "bad_request" for kind, _count in outcome_report["errors"])

    # Removing an older manual blacklist entry cannot make a confirmed
    # channel administrator eligible for contact campaigns.
    with db.session() as s, s.begin():
        observed_at = datetime.now(timezone.utc)
        s.add(db.GreetingContact(user_tg_id=8801, username="admin",
            first_interaction_at=observed_at, last_interaction_at=observed_at,
            interaction_count=1, can_message=True))
    greetings.add_blacklist([8801], [], 123)
    with db.session() as s, s.begin():
        observed_at = datetime.now(timezone.utc)
        s.add(db.ChannelAdminPerson(user_tg_id=8801, username="admin",
            display_name="Администратор", is_bot=False,
            confirmed_admin_ever=True, first_seen_at=observed_at,
            last_seen_at=observed_at))
    assert not greetings.remove_blacklist("id", "8801")
    with db.session() as s:
        assert s.get(db.GreetingBlacklistId, 8801).source == "channel_admin"
        assert not campaigns._eligible_recipient_tx(s, 8801)

    class FakeMessage:
        def __init__(self):
            self.sent = []

        async def answer(self, text, **kwargs):
            self.sent.append((text, kwargs))

    async def check_screens():
        target = FakeMessage()
        for screen in (greeting_ui.menu, greeting_ui._projects,
                       greeting_ui._variants, greeting_ui._stats,
                       greeting_ui._campaigns):
            await screen(target)
        await greeting_ui._blacklist(target, 0)
        assert len(target.sent) == 6
        assert all(item[1].get("reply_markup") is not None for item in target.sent)
        assert "Результат за 24 часа" in target.sent[0][0]
        assert "Причины пропусков и ошибок" in str(target.sent[3][1]["reply_markup"])
        long_report = greeting_ui._report_text("<b>Отчёт</b>",
            [f"<b>{index}</b> " + "данные " * 35 for index in range(100)])
        assert greetings.units(long_report) < 4096
        assert "Полный журнал доступен в CSV" in long_report
        wake = greeting_runtime._wake_event()
        wake.clear()
        greeting_runtime.notify_new_event()
        assert wake.is_set()
        wake.clear()
        first = asyncio.Event()
        second = asyncio.Event()
        loop = asyncio.get_running_loop()
        calls = 0

        def empty_claim():
            nonlocal calls
            calls += 1
            if calls == 1:
                loop.call_soon_threadsafe(first.set)
            elif calls == 2:
                loop.call_soon_threadsafe(second.set)
            return None

        with (patch.object(greeting_runtime.greetings, "claim_next", side_effect=empty_claim),
              patch.object(greeting_runtime.greetings, "recover_stale_sending", return_value=0)):
            worker = asyncio.create_task(greeting_runtime.greeting_worker(object()))
            try:
                await asyncio.wait_for(first.wait(), timeout=3)
                greeting_runtime.notify_new_event()
                await asyncio.wait_for(second.wait(), timeout=0.8)
            finally:
                worker.cancel()
                await asyncio.gather(worker, return_exceptions=True)

    asyncio.run(check_screens())
    with db.session() as s, s.begin():
        s.add_all(db.GreetingCampaign(status="cancelled", text=f"Архив {index}",
                 created_by=123, total_count=0) for index in range(16))
    archive = campaigns.dashboard(100, 6)
    assert archive["page"] == (archive["total"] - 1) // 6
    assert archive["campaigns"]
    assert greeting_ui._page_controls("gr:campaigns", 0, 6, 6) == []
    assert any(callback == f"gr:campaigns:{archive['page']}"
               for _label, callback in greeting_ui._page_controls(
                   "gr:campaigns", 0, archive["total"], 6))

    async def check_campaign_pages():
        target = FakeMessage()
        await greeting_ui._campaigns(target, 0)
        first_text, first_kwargs = target.sent[-1]
        assert "История рассылок:" in first_text
        assert "Страница 1 из" in first_text
        first_callbacks = {button.callback_data for row in first_kwargs["reply_markup"].inline_keyboard
                           for button in row}
        assert f"gr:campaigns:{archive['page']}" in first_callbacks
        await greeting_ui._campaigns(target, 100)
        last_text, last_kwargs = target.sent[-1]
        assert f"Страница {archive['page'] + 1} из" in last_text
        last_callbacks = {button.callback_data for row in last_kwargs["reply_markup"].inline_keyboard
                          for button in row}
        assert "gr:campaigns:0" in last_callbacks
    asyncio.run(check_campaign_pages())
    print("Greetings acceptance: OK")
finally:
    db.engine.dispose()
    asyncio.run(db.async_engine.dispose())
    scratch.cleanup()
