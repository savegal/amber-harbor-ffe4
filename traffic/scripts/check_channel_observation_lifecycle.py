"""Channel-wide analytics and audience capture across offer/access lifecycles."""
from __future__ import annotations

import asyncio
import csv
import html
import os
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
scratch = tempfile.TemporaryDirectory(prefix="statbot_channel_lifecycle_")
os.environ["DATABASE_URL"] = (os.environ.get("CHANNEL_ADMIN_TEST_DATABASE_URL") or
    "sqlite:///" + (Path(scratch.name) / "check.db").as_posix())
os.environ["APP_ENV"] = "development"
os.environ["BOT_TOKEN"] = "123456:TESTTOKEN"
os.environ["ADMIN_IDS"] = "999"

from dataclasses import replace
import hub_features
# Exercise the original feature in this isolated process.
hub_features.HUB_FEATURES = replace(hub_features.HUB_FEATURES, audience_collection=True)

import db
import app
import audience_collection as collection
import channel_admin_service as svc
import channel_admin_ui as ui
import membership_service as membership
from sqlalchemy import func, select

CID, BOT, A, B = -1009876543210, int(app.bot.id), 710001, 710002
start = datetime.now(timezone.utc) - timedelta(hours=1)


def request(index, person, actor, minute):
    return app._enqueue_lead_ingest_once_sync(CID, f"https://t.me/+Link{actor}" if actor else "",
        f"Link{actor}" if actor else "", person, start + timedelta(minutes=minute),
        telegram_update_id=900000 + index, username=f"Person{person}", channel_title="Канал без оффера",
        is_premium=True, invite_metadata={"creator_tg_id": actor, "creator_name": f"Источник {actor}"} if actor else {})


class Message:
    def __init__(self):
        self.from_user = SimpleNamespace(id=999)
        self.chat = SimpleNamespace(type="private")
        self.text = ""
        self.markup = None

    async def answer(self, text="", **kwargs):
        self.text, self.markup = text, kwargs.get("reply_markup")
        assert len(text.encode("utf-16-le")) // 2 <= 4096
        assert "Часть текста не поместилась" not in text
        if self.markup:
            assert all(len(b.callback_data.encode()) <= 64 for row in self.markup.inline_keyboard for b in row)
            assert all(len(row) <= 2 for row in self.markup.inline_keyboard)
            assert all(len(b.text) <= 32 for row in self.markup.inline_keyboard for b in row)
            assert all(sum(len(b.text) for b in row) <= 30 for row in self.markup.inline_keyboard
                       if len(row) == 2)


try:
    db.ensure_schema()
    collection.set_mode("all")
    collection.set_mode("resume")
    svc.note_bot_access(CID, BOT, True, start, "Канал без оффера")
    request(1, 810001, A, 1)
    membership.accept_membership_event(db.session, bot_id=BOT, update_id=910001, channel_id=CID,
        affected_user_tg_id=810001, affected_username="Person810001", affected_is_premium=True,
        actor_tg_id=810001, old_status="left", new_status="member", event_at=start + timedelta(minutes=2),
        invite_link=f"https://t.me/+Link{A}", invite_creator_tg_id=A)
    assert svc.project_report(CID)["audience"] == 1
    assert svc.project_report(CID, event_kind="join")["audience"] == 1
    assert svc.projects_page()["rows"][0]["id"] == CID
    with db.session() as s, s.begin():
        offer = db.Offer(title="Первый оффер", channel_id=CID, price_uah=0, description="",
            billing_basis="join_request", is_open=True, start_at=start + timedelta(minutes=3), auto_start_queued=False)
        s.add(offer)
        s.flush()
        old_id = offer.id
    request(2, 810001, B, 4)
    with db.session() as s, s.begin():
        offer = s.get(db.Offer, old_id)
        offer.is_open, offer.stop_at = False, start + timedelta(minutes=5)
    request(3, 810002, A, 6)
    request(4, 810001, A, 7)
    assert (svc.project_report(CID)["events"], svc.project_report(old_id)["audience"]) == (4, 2)
    with db.session() as s, s.begin():
        offer = db.Offer(title="Новый оффер", channel_id=CID, price_uah=0, description="",
            billing_basis="subscriber", join_mode="direct", is_open=True,
            start_at=start + timedelta(minutes=8), auto_start_queued=False)
        s.add(offer)
        s.flush()
        new_id = offer.id
    request(5, 810003, B, 9)
    request(6, 810004, None, 9.5)
    # Turning off administrators' analytics does not turn off account collection.
    svc.set_analytics_enabled(False)
    request(7, 810005, A, 10)
    assert svc.project_report(CID)["events"] == 6
    assert svc.project_report(CID)["observation_status"] == "disabled"
    svc.set_analytics_enabled(True)
    collection.set_mode("off")
    request(8, 810006, A, 11)
    assert svc.project_report(CID)["events"] == 7
    collection.set_mode("resume")
    # Exercise the actual Telegram own-membership handler, without API calls.
    async def own_status(admin, minute):
        update = SimpleNamespace(chat=SimpleNamespace(id=CID, type="channel", title="Канал без оффера"),
            new_chat_member=SimpleNamespace(status="administrator" if admin else "left"),
            date=start + timedelta(minutes=minute))
        async def no_probe(*args, **kwargs):
            return None
        with patch.object(app, "_confirm_access_loss_after_member_update", no_probe):
            await app.on_my_chat_member(update)
            await asyncio.sleep(0)
    asyncio.run(own_status(False, 12))
    request(9, 810007, A, 13)
    assert svc.project_report(CID)["events"] == 7
    assert svc.project_report(CID)["observation_status"] == "no_rights"
    # A late delivered fact before loss is retained, even after its offer stopped.
    request(10, 810008, B, 11.5)
    assert svc.project_report(CID)["events"] == 8
    asyncio.run(own_status(True, 14))
    request(11, 810007, B, 15)
    request(12, 810009, A, 12.5)  # delayed, but within the known access gap
    assert request(11, 810007, B, 15)[1] is False  # duplicate Telegram delivery
    # A late access notification must not undo a later restoration confirmation.
    svc.note_bot_access(CID, BOT, False, start + timedelta(minutes=12))
    report = svc.project_report(CID)
    assert (report["events"], report["audience"], report["current_unknown"], report["source_crossings"]) == (9, 7, 1, 1)
    assert report["observation_status"] == "collecting"
    assert svc.project_report(old_id)["audience"] == svc.project_report(new_id)["audience"] == 7
    assert svc.project_report(CID, event_kind="join")["audience"] == 1
    sources = {row["id"]: row for row in report["sources"]}
    assert (sources[A]["current"], sources[A]["incoming"], sources[A]["outgoing"]) == (3, 1, 0)
    assert (sources[B]["current"], sources[B]["incoming"], sources[B]["outgoing"]) == (3, 0, 1)
    assert sum(row["current"] for row in sources.values()) + report["current_unknown"] == report["audience"]
    assert svc.source_details(CID, "admin", A)["current"] == 3
    # Details, list, URL lookup, export and the main screen share the same scope.
    link = svc.link_identity(CID, f"Link{A}")
    assert svc.code_from_ref(CID, link["ref"]) == f"Link{A}"
    assert svc.link_details(CID, f"Link{A}")["current"] == 3
    row = next(item for item in svc.projects_page()["rows"] if item["id"] == CID)
    assert (row["events"], row["audience"], row["join_audience"]) == (9, 7, 1)
    assert svc.person_card(A)["projects"][0]["offer_id"] == CID
    for metric, expected in (("request", 9), ("join", 1)):
        folder = Path(scratch.name) / metric
        folder.mkdir()
        files, count = ui._write_export(folder, "project", CID, event_kind=metric)
        assert count == expected
        with files[0].open(encoding="utf-8-sig", newline="") as stream:
            assert {row["event_kind"] for row in csv.DictReader(stream)} == {metric}
    while collection.drain_capture_batch():
        pass
    with db.session() as s:
        people = set(s.scalars(select(db.AudienceAccount.user_tg_id)))
        assert people == {810001, 810002, 810003, 810004, 810005, 810007, 810008}, people
        assert s.get(db.AudienceAccount, 810001).username == "person810001"
        assert s.get(db.AudienceAccount, 810001).request_events == 3
        assert s.get(db.AudienceAccount, 810001).join_events == 1
        assert s.scalar(select(func.count()).select_from(db.Lead)) == 0

    async def screens():
        target = Message()
        await ui.project(target, old_id)
        assert "Уникальных заявителей: <b>7</b>" in target.text
        assert "Проект активен" not in target.text and "Проект остановлен" not in target.text
        assert "Канал без оффера" in target.text
        assert any(b.callback_data == f"ca:project:{CID}:0:j" for row in target.markup.inline_keyboard for b in row)
        async def get_state():
            return None
        state = SimpleNamespace(get_state=get_state)
        # Callback dispatch must retain the selected metric in all detail links.
        captured = Message()
        async def show(_, body, markup):
            await captured.answer(body, reply_markup=markup)
        query = SimpleNamespace(from_user=SimpleNamespace(id=999), message=Message(),
            answer=Message().answer, data=f"ca:project:{CID}:0:j")
        acknowledgments = []
        async def acknowledge(*args, **kwargs):
            acknowledgments.append((args, kwargs))
        query.answer = acknowledge
        original_report = svc.project_report
        def report_after_ack(*args, **kwargs):
            assert acknowledgments and acknowledgments[-1][0] == ("Открываю данные…",)
            return original_report(*args, **kwargs)
        with patch.object(ui, "show", show), patch.object(ui, "has_permission", return_value=True), \
                patch.object(svc, "project_report", side_effect=report_after_ack):
            await ui.callback(query, state)
        assert "Уникальных вступивших: <b>1</b>" in captured.text
        source_button = next(b for row in captured.markup.inline_keyboard for b in row if b.callback_data.startswith("ca:source:"))
        assert source_button.callback_data.endswith(":j")
        query.data = source_button.callback_data
        acknowledgments.clear()
        original_source = svc.source_details
        def source_after_ack(*args, **kwargs):
            assert acknowledgments and acknowledgments[-1][0] == ("Открываю данные…",)
            return original_source(*args, **kwargs)
        with patch.object(ui, "show", show), patch.object(ui, "has_permission", return_value=True), \
                patch.object(svc, "source_details", side_effect=source_after_ack):
            await ui.callback(query, state)
        assert "Сейчас: 1 уникальных" in captured.text
        assert ui._STAT_KIND.get() == "request"
        # Repeated clicks must not queue a second heavy report for one person.
        loaded, release = asyncio.Event(), asyncio.Event()
        opened = []
        async def slow_screen(*args):
            opened.append(args)
            loaded.set()
            await release.wait()
        query.data = f"ca:project:{CID}:0"
        acknowledgments.clear()
        with patch.object(ui, "project", side_effect=slow_screen), \
                patch.object(ui, "has_permission", return_value=True):
            first = asyncio.create_task(ui.callback(query, state))
            await loaded.wait()
            await ui.callback(query, state)
            assert len(opened) == 1
            assert "уже загружаются" in acknowledgments[-1][0][0]
            release.set()
            await first
        assert 999 not in ui._SCREEN_JOBS
        assert ui._STAT_KIND.get() == "request"
        await ui.transfers(target, CID, "admin", A, 0)
        await ui.quality(target, CID)
        assert "Наличие, остановка и смена оффера не влияют" in target.text
        svc.set_analytics_enabled(False)
        await ui.project(target, CID)
        assert "Сбор статистики выключен" in target.text
        svc.set_analytics_enabled(True)
    asyncio.run(screens())

    # A repeated Telegram update repairs an observation that was lost after
    # the durable inbox row committed, without creating a second request.
    retry_channel = CID - 1
    retry_at = start + timedelta(minutes=18)
    svc.note_bot_access(retry_channel, BOT, True, start)
    retry_args = (retry_channel, "", "", 820001, retry_at)
    retry_kwargs = {"telegram_update_id": 990001, "channel_title": "Канал повтора"}
    retry_id, created = app._enqueue_lead_ingest_once_sync(*retry_args, **retry_kwargs)
    assert created
    with db.session() as s, s.begin():
        row = s.scalar(select(db.ChannelTrafficEvent).where(
            db.ChannelTrafficEvent.channel_id == retry_channel))
        assert row is not None
        s.delete(row)
    assert app._enqueue_lead_ingest_once_sync(*retry_args, **retry_kwargs) == (retry_id, False)
    assert (svc.project_report(retry_channel)["events"],
            svc.project_report(retry_channel)["title"]) == (1, "Канал повтора")

    # A replay of a pruned inbox row must commit the repaired observation even
    # when Telegram supplied no invite metadata.
    archived_channel = CID - 2
    svc.note_bot_access(archived_channel, BOT, True, start)
    archived_user = 820002
    archived_update_id = 990002
    archived_key = app._lead_ingest_key(archived_channel, archived_user, "", "",
        retry_at, None, archived_update_id)
    with db.session() as s, s.begin():
        s.add(db.JoinRequestFact(ingest_key=archived_key, source_event_id=424242,
            source_channel_id=archived_channel, user_tg_id=archived_user,
            invite_link="", invite_code="", event_at=retry_at))
    assert app._enqueue_lead_ingest_once_sync(archived_channel, "", "",
        archived_user, retry_at, telegram_update_id=archived_update_id) == (424242, False)
    assert svc.project_report(archived_channel)["events"] == 1

    # A failed channel observation must leave Telegram's event unacknowledged:
    # retrying the same update then commits both the inbox and the observation.
    atomic_channel = CID - 3
    svc.note_bot_access(atomic_channel, BOT, True, start)
    with patch.object(svc, "record_request_tx", side_effect=RuntimeError("temporary observation failure")):
        try:
            app._enqueue_lead_ingest_once_sync(atomic_channel, "", "", 820003,
                retry_at, telegram_update_id=990003)
        except RuntimeError:
            pass
        else:
            raise AssertionError("Request observation failure was swallowed")
    with db.session() as s:
        assert s.scalar(select(func.count()).select_from(db.LeadIngestEvent).where(
            db.LeadIngestEvent.source_channel_id == atomic_channel)) == 0
    app._enqueue_lead_ingest_once_sync(atomic_channel, "", "", 820003,
        retry_at, telegram_update_id=990003)
    assert svc.project_report(atomic_channel)["events"] == 1

    join_kwargs = dict(bot_id=BOT, update_id=990004, channel_id=atomic_channel,
        affected_user_tg_id=820004, actor_tg_id=820004,
        old_status="left", new_status="member", event_at=retry_at)
    with patch.object(membership, "record_join_tx", side_effect=RuntimeError("temporary observation failure")):
        try:
            membership.accept_membership_event(db.session, **join_kwargs)
        except RuntimeError:
            pass
        else:
            raise AssertionError("Join observation failure was swallowed")
    with db.session() as s:
        assert s.scalar(select(func.count()).select_from(db.MembershipEvent).where(
            db.MembershipEvent.channel_id == atomic_channel)) == 0
    membership.accept_membership_event(db.session, **join_kwargs)
    assert svc.project_report(atomic_channel, event_kind="join")["events"] == 1

    # Optional visual fixture: render the actual mobile message and keyboard.
    preview = os.environ.get("CHANNEL_ADMIN_PREVIEW_DIR")
    if preview:
        with db.session() as s, s.begin():
            names = {A: "DARVEN куплю каналы", B: "Cebupel 2.0", 710003: "Георгий Карташев", 710004: "Андрій"}
            for actor, name in names.items():
                person = s.get(db.ChannelAdminPerson, actor)
                if person:
                    person.display_name = name
                else:
                    s.add(db.ChannelAdminPerson(user_tg_id=actor, display_name=name, username="",
                        is_bot=False, first_seen_at=start, last_seen_at=start))
            for n in range(2400):
                actor = list(names)[n % 4]
                s.add(db.ChannelTrafficEvent(event_key=f"request:preview-{n}", event_kind="request",
                    channel_id=CID, user_tg_id=900000 + n, event_at=start + timedelta(minutes=20),
                    received_at=start, source_kind="admin", source_id=actor, admission="outside",
                    invite_link="", invite_code="", link_quality="hidden"))
        target = Message()
        asyncio.run(ui.project(target, CID))
        out = Path(preview)
        out.mkdir(parents=True, exist_ok=True)
        buttons = "".join('<div class="row">'+"".join('<button>'+html.escape(b.text)+'</button>' for b in row)+'</div>' for row in target.markup.inline_keyboard)
        style = 'body{margin:0;background:#0e1621;color:#eef2f5;font:16px/1.35 Arial,sans-serif}main{max-width:420px;margin:auto;padding:8px;box-sizing:border-box}.message{background:#182533;padding:12px;border-radius:12px;margin-bottom:5px;overflow-wrap:anywhere}.row{display:flex;gap:4px;margin:4px 0}button{font:15px Arial;color:#edf3fa;background:#273b50;border:0;border-radius:8px;min-height:43px;flex:1;min-width:0;padding:8px 4px;overflow-wrap:anywhere}small{display:block;margin:10px;color:#8eabc5}'
        (out / "channel-admin-mobile.html").write_text('<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Тестовый предпросмотр статистики</title><style>'+style+'</style><main><small>Тестовый предпросмотр · данные проверки</small><div class="message">'+target.text.replace('\n','<br>')+'</div>'+buttons+'</main>', encoding="utf-8")
    print("Channel observation lifecycle: OK", flush=True)
finally:
    db.engine.dispose()
    scratch.cleanup()
