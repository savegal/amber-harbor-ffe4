"""Disposable acceptance checks for channel roles, exact overlap and billing basis."""
from __future__ import annotations

import os
import asyncio
import csv
import random
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
scratch = tempfile.TemporaryDirectory(prefix="statbot_channel_admin_")
os.environ["DATABASE_URL"] = (os.environ.get("CHANNEL_ADMIN_TEST_DATABASE_URL") or
    "sqlite:///" + (Path(scratch.name) / "check.db").as_posix())
os.environ["APP_ENV"] = "development"
os.environ.setdefault("BOT_TOKEN", "123456:TESTTOKEN")

import db  # noqa: E402
import channel_admin_service as service  # noqa: E402
import channel_admin_ui as ui  # noqa: E402
import greeting_service as greetings  # noqa: E402
import audience_exports as audience_exports  # noqa: E402
from sqlalchemy import func, select  # noqa: E402


def request(key: str, user_id: int, code: str, creator: int | None,
            when: datetime, offer_id: int, hidden: bool = False,
            channel_id: int = -100777) -> None:
    url = "https://t.me/+…" if hidden else (f"https://t.me/+{code}" if code else "")
    with db.session() as s, s.begin():
        row = db.LeadIngestEvent(ingest_key=key, source_channel_id=channel_id,
            user_tg_id=user_id, invite_link=url, invite_code="" if hidden else code,
            event_at=when, status="processing")
        s.add(row)
        s.flush()
        service.record_request_tx(s, ingest_key=key, channel_id=channel_id,
            user_tg_id=user_id, event_at=when, invite_link=url,
            metadata={"creator_tg_id": creator, "creator_name": f"Админ {creator}"} if creator else {})
        s.flush()
        service.finalize_request_tx(s, int(row.id))


try:
    db.ensure_schema()
    start = datetime.now(timezone.utc) - timedelta(hours=2)
    with db.session() as s, s.begin():
        s.add(db.Offer(title="Длинный проект", channel_id=-100777,
            description="Тест", price_uah=0, start_at=start,
            billing_basis="join_request", is_open=True, auto_start_queued=False))
    with db.session() as s:
        project_id = int(s.scalar(select(db.Offer.id).where(db.Offer.channel_id == -100777)))
    events = [
        (1001, "A1code", 101), (1001, "A2code", 101), (1001, "B1code", 102),
        (1002, "A1code", 101), (1002, "A1code", 101), (1003, "A2code", 101),
    ]
    for n, (user, code, creator) in enumerate(events):
        request(f"r{n}", user, code, creator, start + timedelta(minutes=n + 1), project_id)
    report = service.project_report(project_id)
    assert (report["events"], report["audience"], report["source_crossings"],
            report["link_crossings"]) == (6, 3, 1, 1), report
    compact = service.project_report(project_id, include_sources=False, include_links=False,
        include_source_crossings=False, include_link_crossings=False, include_current_unknown=False)
    for field in ("events", "audience", "unknown_events", "hidden_events", "missing_link_events",
                  "sources_total", "links_total", "first_event_at", "last_event_at"):
        assert compact[field] == report[field], (field, compact[field], report[field])
    assert compact["sources"] == compact["links"] == []
    assert compact["source_crossings"] is compact["link_crossings"] is compact["current_unknown"] is None
    compact_links = service.project_report(project_id, include_sources=False,
        include_source_crossings=False, include_link_crossings=False, include_current_unknown=False)
    assert compact_links["links"] == report["links"]
    if db.engine.dialect.name == "postgresql":
        # Transaction-local report tables are reused inside one snapshot and
        # removed before their connection can serve the next screen.
        with db.session() as s:
            service.begin_report_snapshot(s)
            first = service.report_events_tx(s, -100777, "request")
            assert first is service.report_events_tx(s, -100777, "request")
            assert s.scalar(select(func.count()).select_from(first)) == 6
            s.rollback()
            service.begin_report_snapshot(s)
            second = service.report_events_tx(s, -100777, "request")
            assert s.scalar(select(func.count()).select_from(second)) == 6
        with db.session() as s:
            assert s.connection().exec_driver_sql("SELECT count(*) FROM pg_class "
                "WHERE relnamespace = pg_my_temp_schema() "
                "AND relname LIKE 'ca_report_observations_%%'").scalar() == 0
    assert service.observation_health(-100777) == {"requests": 0, "joins": 0}
    with db.session() as s, s.begin():
        s.add(db.LeadIngestEvent(ingest_key="missing-observation",
            source_channel_id=-100777, user_tg_id=30003,
            invite_link="", invite_code="", event_at=start, status="done"))
    assert service.observation_health(-100777)["requests"] == 1
    with db.session() as s, s.begin():
        inbox = s.scalar(select(db.LeadIngestEvent).where(
            db.LeadIngestEvent.ingest_key == "missing-observation"))
        s.add(db.JoinRequestFact(ingest_key=inbox.ingest_key, source_event_id=int(inbox.id),
            source_channel_id=-100777, user_tg_id=30003,
            invite_link="", invite_code="", event_at=start))
    assert service.observation_health(-100777)["requests"] == 1
    sources = {x["id"]: x for x in report["sources"]}
    assert (sources[101]["audience"], sources[101]["current"], sources[101]["events"]) == (3, 2, 5)
    assert (sources[102]["audience"], sources[102]["current"]) == (1, 1)
    assert (sources[101]["incoming"], sources[101]["outgoing"], sources[101]["unattributed"]) == (0, 1, 0)
    assert (sources[102]["incoming"], sources[102]["outgoing"], sources[102]["exclusive_current"]) == (1, 0, 0)
    links = {x["code"]: x for x in report["links"]}
    assert [(links[c]["audience"], links[c]["current"]) for c in ("A1code", "A2code", "B1code")] == [(2, 1), (2, 1), (1, 1)]
    assert service.source_details(project_id, "admin", 101)["inside_crossings"] == 1
    assert service.link_details(project_id, "A1code")["crossing_people"] == 1
    assert len(service.project_report(project_id, pairs_kind="sources")["source_pairs"]) == 1
    for mode, total_key, pairs_key in (("sources", "source_crossings", "source_pairs"),
                                       ("links", "link_crossings", "link_pairs")):
        full = service.project_report(project_id, pairs_kind=mode)
        compact = service.crossings_page(project_id, mode)
        assert (compact["channel_id"], compact["crossings"], compact["pairs"]) == (
            -100777, full[total_key], full[pairs_key])
        assert compact["uncertain_events"] == (full["unknown_events"] if mode == "sources"
                                                else full["missing_link_events"])
    inside_full = service.project_report(project_id, pairs_kind="inside",
                                         inside_source=("admin", 101))
    inside_compact = service.crossings_page(project_id, "inside",
                                            inside_source=("admin", 101))
    assert inside_compact["crossings"] == 1
    assert inside_compact["pairs"] == inside_full["inside_pairs"]
    activity = service.activity_report(project_id, "month")
    assert activity["window_start"] < activity["window_end"]
    assert activity["events"] <= report["events"]
    class FakeMessage:
        def __init__(self):
            self.text = ""
            self.markup = None
        async def answer(self, text, **kwargs):
            assert len(text.encode("utf-16-le")) // 2 <= 4096
            self.text, self.markup = text, kwargs.get("reply_markup")
            if self.markup:
                for row in self.markup.inline_keyboard:
                    assert len(row) <= 2
                    assert all(len(button.text) <= 32 for button in row)
                    if len(row) == 2:
                        assert sum(len(button.text) for button in row) <= 30

    async def check_screens():
        target = FakeMessage()
        await ui.projects(target, 0)
        assert "Заявителей: <b>3</b>" in target.text
        assert any(button.callback_data == "ca:projects:0" for row in target.markup.inline_keyboard
                   for button in row)
        await ui.project(target, project_id)
        assert "Уникальных заявителей: <b>3</b>" in target.text
        assert "Пересекались между источниками: <b>1</b>" in target.text
        assert "Сейчас: <b>2</b> уникальных" in target.text
        assert "Ушло: <b>1</b>" in target.text
        assert any(button.callback_data == "ca:project:-100777:0"
                   for row in target.markup.inline_keyboard for button in row)
        await ui.activity(target, project_id, "month")
        assert "Активность" in target.text and "Уникальных людей:" in target.text
        await ui.source(target, project_id, "admin", 101)
        assert "Сейчас: 2 уникальных" in target.text
        assert "Сейчас: 2\nУ других: 1\nБез источника: 0\nИтого: <b>3</b>" in target.text
        assert "Между своими ссылками: 1" in target.text
        await ui.transfers(target, project_id, "admin", 101, 0)
        assert "К нему, сейчас у него: <b>1</b>" in target.text
        assert "От него, сейчас здесь: <b>0</b>" in target.text
        ref = service.link_identity(project_id, "A1code")["ref"]
        await ui.link(target, project_id, ref)
        assert "https://t.me/+A1code" in target.text
        assert "Аудитория ссылки: <b>2</b>" in target.text
        await ui.links(target, project_id, 0)
        assert "Полные ссылки канала" in target.text
        assert any(button.callback_data.startswith("ca:link:") for row in target.markup.inline_keyboard
                   for button in row)
        await ui.crossings(target, project_id, "sources", 0)
        assert "Людей с доказанным пересечением: <b>1</b>" in target.text
        await ui.crossings(target, project_id, "inside", 0, "admin", 101)
        assert "своими ссылками" in target.text
        assert "Людей с доказанным пересечением: <b>1</b>" in target.text
        await ui.quality(target, project_id)
        assert "без наблюдения — 1 заявка" in target.text
        assert all(len(button.callback_data or "") <= 64 for row in target.markup.inline_keyboard
                   for button in row)
    asyncio.run(check_screens())
    assert service.people_page()["total"] == 0  # creators are not confirmed administrators yet
    assert service.people_page(mode="creator")["total"] == 2

    # A known creator with a masked link retains owner attribution, but no
    # fabricated exact link and no invented exact-link crossing.
    request("masked", 1004, "ignored", 101, start + timedelta(minutes=12), project_id, hidden=True)
    report = service.project_report(project_id)
    assert report["audience"] == 4 and report["hidden_events"] == 1
    assert service.source_details(project_id, "admin", 101)["hidden_people"] == 1
    assert service.crossings_page(project_id, "inside", inside_source=("admin", 101))[
        "uncertain_events"] == service.source_details(project_id, "admin", 101)["missing_link_events"]

    # A later unknown source takes the current person without creating a new
    # proven source intersection.
    request("unknown", 1003, "", None, start + timedelta(minutes=13), project_id)
    report = service.project_report(project_id)
    assert report["current_unknown"] == 1 and report["source_crossings"] == 1
    lost_unknown = service.source_details(project_id, "admin", 101)
    assert (lost_unknown["unattributed"], lost_unknown["outgoing"]) == (1, 1)
    request("no_link_known", 1006, "", 101, start + timedelta(minutes=14), project_id)
    report = service.project_report(project_id)
    assert report["missing_link_events"] == 3 and report["hidden_events"] == 1
    assert service.source_details(project_id, "admin", 101)["missing_link_events"] == 2

    # Failed scans preserve roles; removing a role preserves historical ID exclusion.
    with db.session() as s, s.begin():
        s.add(db.AudienceAccount(user_tg_id=101, username="admin", first_seen_at=start,
                                 last_seen_at=start, request_events=1, join_events=0))
    service.scan_result(-100777, [
        {"id": 101, "name": "Админ А", "is_bot": False, "role": "administrator"},
        {"id": 102, "name": "", "is_bot": False, "role": "creator"},
    ])
    with db.session() as s:
        assert s.get(db.AudienceAccount, 101) is None
        assert s.get(db.GreetingBlacklistId, 101).source == "channel_admin"
    assert service.people_page()["total"] == 2
    assert service.person_card(102)["id"] == 102
    service.scan_result(-100777, None, error="timeout")
    assert service.people_page(mode="current")["total"] == 2
    service.scan_result(-100777, [{"id": 102, "is_bot": False, "role": "creator"}])
    assert service.people_page(mode="former")["total"] == 1
    # A scan started before a role update cannot undo the newer Telegram fact.
    with db.session() as s, s.begin():
        service.note_role_update_tx(s, channel_id=-100777, user_tg_id=102,
                                    is_admin=False, role_name="member", is_bot=False,
                                    event_at=datetime.now(timezone.utc))
    service.scan_result(-100777, [{"id": 102, "is_bot": False, "role": "creator"}],
                        scan_started_at=datetime.now(timezone.utc) - timedelta(minutes=1))
    assert service.people_page(mode="current")["total"] == 0
    service.scan_result(-100777, [{"id": 103, "is_bot": True, "role": "administrator"}])
    channel_data = service.channel_card(-100777, 100)
    assert (channel_data["page"], channel_data["human_admins"],
            channel_data["bot_admins"]) == (0, 0, 1)
    assert (channel_data["requests"], channel_data["applicants"],
            channel_data["joins"], channel_data["joined_people"]) == (9, 5, 0, 0)
    assert service.channels_page(100)["page"] == 0
    assert service.projects_page(100)["page"] == 0
    async def check_channel_screens():
        target = FakeMessage()
        await ui.channels(target, 100)
        assert "Заявителей: <b>5</b>\nВступивших: <b>0</b>" in target.text
        assert "↻ Обновить" in {b.text for row in target.markup.inline_keyboard for b in row}
        await ui.channel(target, -100777, 100)
        assert "Людей: <b>0</b>\nБотов: <b>1</b>" in target.text
        assert "Получено заявок: 9" in target.text
        assert "Администраторы по последним наблюдениям" in target.text
        assert any(b.callback_data == "ca:channel:-100777:0"
                   for row in target.markup.inline_keyboard for b in row)
    asyncio.run(check_channel_screens())
    with db.session() as s:
        assert s.get(db.GreetingBlacklistId, 103).source == "channel_admin"
        assert greetings._exclusion_tx(s, SimpleNamespace(user_tg_id=103, username="")) == "skipped_admin"
    with db.session() as s:
        assert s.get(db.GreetingBlacklistId, 101) is not None
        assert greetings._exclusion_tx(s, SimpleNamespace(user_tg_id=101, username="")) == "skipped_admin"
    assert greetings.remove_blacklist("id", "101") is False
    with db.session() as s, s.begin():
        s.add(db.AudienceAccount(user_tg_id=101, username="admin", first_seen_at=start,
                                 last_seen_at=start, request_events=1, join_events=0))
    with db.session() as s:
        assert list(audience_exports._account_rows(s, "all")) == []
    export_folder = Path(scratch.name) / "exports"
    export_folder.mkdir()
    files, count = ui._write_export(export_folder, "project", project_id)
    assert count == 9 and len(files) == 1
    assert "telegram_id" in files[0].read_text(encoding="utf-8-sig")
    files, count = ui._write_export(export_folder, "ids", None)
    assert count == 2 and "101" in files[0].read_text(encoding="utf-8-sig")
    files, count = ui._write_export(export_folder, "pairs_sources", project_id)
    assert count == 1 and "1001" in files[0].read_text(encoding="utf-8-sig")
    files, count = ui._write_export(export_folder, "pairs_links", project_id)
    assert count == 3 and "A1code" in files[0].read_text(encoding="utf-8-sig")

    # A reused exact code belongs to one link, but source pages must count
    # only events observed for the selected creator.
    with db.session() as s, s.begin():
        s.add(db.Offer(title="Два создателя", channel_id=-100556,
                       description="Тест", price_uah=0, start_at=start,
                       billing_basis="join_request", is_open=True,
                       auto_start_queued=False))
    with db.session() as s:
        shared_id = int(s.scalar(select(db.Offer.id).where(db.Offer.channel_id == -100556)))
    request("shared-a", 3001, "SameCode", 101, start + timedelta(minutes=30),
            shared_id, channel_id=-100556)
    request("shared-b", 3002, "SameCode", 102, start + timedelta(minutes=31),
            shared_id, channel_id=-100556)
    all_links = service.project_report(shared_id)["links"]
    own_links = service.project_report(shared_id,
        link_source_filter=("admin", 101))["links"]
    assert (all_links[0]["events"], own_links[0]["events"], own_links[0]["current"]) == (2, 1, 1)

    # A retained unresolved observation can receive a prospective explicit
    # mapping without being rewritten (the production schema permits only one
    # active offer per channel at a time).
    with db.session() as s, s.begin():
        s.add(db.Offer(title="Назначение", channel_id=-100557,
                       description="Тест", price_uah=0, start_at=start,
                       billing_basis="join_request", is_open=True,
                       auto_start_queued=False))
    request("ambiguous-old", 4001, "Ambiguous", 111,
            start + timedelta(minutes=35), project_id, channel_id=-100557)
    with db.session() as s, s.begin():
        earlier = s.scalar(select(db.ChannelTrafficEvent).where(
            db.ChannelTrafficEvent.event_key == "request:ambiguous-old"))
        earlier.admission = "unresolved"
        earlier.offer_id = None
    unresolved = service.unresolved_source_page(-100557)
    assert unresolved["total"] == 1
    observed_id = unresolved["rows"][0]["event_id"]
    choices = service.assignment_choices(observed_id)
    assert choices["total"] == 1
    async def check_assignment_screens():
        target = FakeMessage()
        await ui.unresolved(target, -100557, 0)
        assert "Источники без проекта" in target.text
        await ui.assign(target, observed_id, 0)
        assert "Ранее полученные события" in target.text
        assert any(button.callback_data.startswith("ca:asave:")
                   for row in target.markup.inline_keyboard for button in row)
    asyncio.run(check_assignment_screens())
    assigned_offer_id = choices["offers"][0]["id"]
    saved = service.save_assignment(observed_id, "link", assigned_offer_id, 999)
    assert saved["created"] and not service.save_assignment(
        observed_id, "link", assigned_offer_id, 999)["created"]
    request("ambiguous-new", 4002, "Ambiguous", 111,
            datetime.now(timezone.utc) + timedelta(seconds=1),
            assigned_offer_id, channel_id=-100557)
    with db.session() as s:
        old = s.scalar(select(db.ChannelTrafficEvent).where(
            db.ChannelTrafficEvent.event_key == "request:ambiguous-old"))
        new = s.scalar(select(db.ChannelTrafficEvent).where(
            db.ChannelTrafficEvent.event_key == "request:ambiguous-new"))
        assert old.admission == "unresolved" and old.offer_id is None
        assert new.admission == "admitted" and new.offer_id == assigned_offer_id

    # Subscriber projects count joins, not requests.
    with db.session() as s, s.begin():
        s.add(db.Offer(title="Подписчики", channel_id=-100888, description="Тест",
                       price_uah=0, start_at=start, billing_basis="subscriber",
                       join_mode="direct", is_open=True, auto_start_queued=False))
    with db.session() as s:
        subscriber_id = int(s.scalar(select(db.Offer.id).where(db.Offer.channel_id == -100888)))
    with db.session() as s, s.begin():
        event = SimpleNamespace(event_key="join-1", transition_kind="join", channel_id=-100888,
            affected_user_tg_id=1005, event_at=start + timedelta(minutes=2),
            received_at=start + timedelta(minutes=2), invite_creator_tg_id=105,
            observed_link_id=None, invite_code="JoinCode", invite_link_is_exact=True,
            invite_link="https://t.me/+JoinCode", worker_id=None,
            worker_offer_link_id=None, offer_id=None)
        service.record_join_tx(s, event)
        s.flush()
        service.finalize_join_tx(s, "join-1")
    report = service.project_report(subscriber_id, event_kind="join")
    assert (report["events"], report["audience"], report["sources"][0]["id"]) == (1, 1, 105)
    subscriber_row = next(r for r in service.projects_page(0)["rows"] if r["id"] == -100888)
    assert (subscriber_row["events"], subscriber_row["audience"], subscriber_row["join_audience"]) == (0, 0, 1)
    with db.session() as s, s.begin():
        late_join = SimpleNamespace(**{**event.__dict__, "event_key": "join-2",
                                       "affected_user_tg_id": 1007})
        service.record_join_tx(s, late_join)
        s.flush()
        assert s.scalar(select(db.ChannelTrafficEvent.admission).where(
            db.ChannelTrafficEvent.event_key == "join:join-2")) == "pending"
    with db.session() as s, s.begin():
        s.get(db.Offer, subscriber_id).is_open = False
        service.finalize_join_tx(s, "join-2")
    report = service.project_report(subscriber_id, event_kind="join")
    assert (report["events"], report["audience"], report["pending"]) == (2, 2, 0)
    join_crossings = service.crossings_page(subscriber_id, "sources", event_kind="join")
    assert (join_crossings["crossings"], join_crossings["pairs"]) == (
        report["source_crossings"], [])
    subscriber_screen = FakeMessage()
    metric_token = ui._STAT_KIND.set("join")
    asyncio.run(ui.project(subscriber_screen, subscriber_id))
    ui._STAT_KIND.reset(metric_token)
    assert "Уникальных вступивших: <b>2</b>" in subscriber_screen.text
    assert "Финансовый зачёт — в основной статистике" in subscriber_screen.text
    assert "не число участников канала сейчас" in subscriber_screen.text

    # Unknown owners on two different exact links prove a link crossing only.
    request("x1", 1010, "Xcode", None, start + timedelta(minutes=20), project_id)
    request("x2", 1010, "Ycode", None, start + timedelta(minutes=21), project_id)
    report = service.project_report(project_id)
    assert report["link_crossings"] == 2 and report["source_crossings"] == 1

    # Three captured worker requests: the second closes the offer, so the
    # third is still an observed person in administrator analytics after stop.
    with db.session() as s, s.begin():
        worker = db.Worker(tg_id=999990, display_name="Траффер", username="worker",
                           is_approved=True, is_blocked=False)
        s.add(worker)
        s.flush()
        offer = db.Offer(title="Порог", channel_id=-100999, description="Тест",
                         price_uah=0, start_at=start, billing_basis="join_request",
                         is_open=True, auto_start_queued=False)
        s.add(offer)
        s.flush()
        threshold_id = int(offer.id)
        s.add(db.WorkerOfferLink(worker_id=int(worker.id), offer_id=threshold_id,
                                 invite_link="https://t.me/+Threshold", invite_code="Threshold",
                                 link_name="Порог"))
    captured = []
    for index in range(3):
        with db.session() as s, s.begin():
            inbox = db.LeadIngestEvent(ingest_key=f"threshold-{index}",
                source_channel_id=-100999, user_tg_id=2000 + index,
                invite_link="https://t.me/+Threshold", invite_code="Threshold",
                event_at=start + timedelta(minutes=index + 1), status="processing")
            s.add(inbox)
            s.flush()
            service.record_request_tx(s, ingest_key=inbox.ingest_key,
                channel_id=-100999, user_tg_id=inbox.user_tg_id,
                event_at=inbox.event_at, invite_link=inbox.invite_link,
                metadata={"creator_tg_id": 999999, "creator_is_bot": True})
            captured.append(int(inbox.id))
    threshold_page = service.projects_page(0)
    threshold_row = next(r for r in threshold_page["rows"] if r["id"] == -100999)
    assert (threshold_row["events"], threshold_row["audience"], threshold_row["pending"]) == (3, 3, 0)
    for index, event_id in enumerate(captured):
        with db.session() as s, s.begin():
            if index == 1:
                s.get(db.Offer, threshold_id).is_open = False
            service.finalize_request_tx(s, event_id,
                result_offer_id=threshold_id if index < 2 else None)
    report = service.project_report(threshold_id)
    assert (report["events"], report["audience"], report["pending"]) == (3, 3, 0)
    with db.session() as s:
        assert s.scalar(select(db.ChannelTrafficEvent.admission).where(
            db.ChannelTrafficEvent.event_key == "request:threshold-2")) == "outside"

    # A worker who also creates a channel link is one person and one source.
    with db.session() as s, s.begin():
        mixed_offer = db.Offer(title="Две роли", channel_id=-100991,
            description="Тест", price_uah=0, start_at=start,
            billing_basis="join_request", is_open=True, auto_start_queued=False)
        s.add(mixed_offer)
        s.flush()
        mixed_id = int(mixed_offer.id)
        s.add(db.WorkerOfferLink(worker_id=int(worker.id),
            offer_id=mixed_id, invite_link="https://t.me/+WorkerCode",
            invite_code="WorkerCode", link_name="Траффер"))
    with db.session() as s:
        mixed_worker_id = int(s.scalar(select(db.Worker.id).where(db.Worker.tg_id == 999990)))
    request("mixed-worker", 77771, "WorkerCode", 999999,
        start + timedelta(minutes=25), mixed_id, channel_id=-100991)
    request("mixed-admin", 77771, "OwnCode", 999990,
        start + timedelta(minutes=26), mixed_id, channel_id=-100991)
    mixed = service.project_report(mixed_id, pairs_kind="sources")
    assert (mixed["events"], mixed["audience"], mixed["sources_total"],
            mixed["source_crossings"], mixed["link_crossings"]) == (2, 1, 1, 0, 1), mixed
    assert mixed["sources"][0]["mixed_roles"] is True
    assert (mixed["sources"][0]["kind"], mixed["sources"][0]["id"],
            mixed["sources"][0]["current"]) == ("worker", mixed_worker_id, 1)
    assert service.source_details(mixed_id, "worker", mixed_worker_id)["inside_crossings"] == 1
    assert service.source_details(mixed_id, "admin", 999990)["external_crossings"] == 0
    assert service.project_report(mixed_id, link_source_filter=("worker", mixed_worker_id))["links_total"] == 2
    assert service.project_report(mixed_id, pairs_kind="inside",
        inside_source=("worker", mixed_worker_id))["inside_pairs"][0]["people"] == 1
    assert any(item["offer_id"] == -100991 and item["kind"] == "worker"
               for item in service.person_card(999990)["projects"])
    # A later offer must not reset channel observations or duplicate a person.
    with db.session() as s, s.begin():
        previous = db.Offer(title="Первый запуск", channel_id=-100997,
            description="Тест", price_uah=0, start_at=start,
            billing_basis="join_request", is_open=True, auto_start_queued=False)
        s.add(previous)
        s.flush()
        previous_id = int(previous.id)
        s.add(db.WorkerOfferLink(worker_id=mixed_worker_id, offer_id=previous_id,
            invite_link="https://t.me/+PreviousWorkerCode", link_name="Старая ссылка"))
        s.add(db.ChannelAdminSourceAssignment(channel_id=-100997,
            source_kind="admin", source_id=999992, invite_code="OldAssigned",
            offer_id=previous_id, effective_at=start,
            created_by_tg_id=999999, created_at=start))
    request("previous-person", 77771, "PreviousExternalCode", 999990,
        start + timedelta(minutes=39), previous_id, channel_id=-100997)
    with db.session() as s, s.begin():
        previous = s.get(db.Offer, previous_id)
        previous.is_open = False
        previous.stop_at = start + timedelta(minutes=40)
        renewed = db.Offer(title="Новый запуск", channel_id=-100997,
            description="Тест", price_uah=0,
            start_at=start + timedelta(minutes=41), billing_basis="join_request",
            is_open=True, auto_start_queued=False)
        s.add(renewed)
        s.flush()
        renewed_id = int(renewed.id)
    request("renewed-person", 77771, "FreshExternalCode", 999990,
        start + timedelta(minutes=42), renewed_id, channel_id=-100997)
    request("renewed-old-worker-link", 77771, "PreviousWorkerCode", 999991,
        start + timedelta(minutes=43), renewed_id, channel_id=-100997)
    request("renewed-old-assignment", 77772, "OldAssigned", 999992,
        start + timedelta(minutes=44), renewed_id, channel_id=-100997)
    previous_report = service.project_report(previous_id)
    renewed_report = service.project_report(renewed_id)
    assert (previous_report["audience"], previous_report["events"]) == (2, 4)
    assert (renewed_report["audience"], renewed_report["events"],
            renewed_report["source_crossings"],
            renewed_report["link_crossings"]) == (2, 4, 0, 1)
    with db.session() as s:
        old_link_event = s.scalar(select(db.ChannelTrafficEvent).where(
            db.ChannelTrafficEvent.event_key == "request:renewed-old-worker-link"))
        old_assignment_event = s.scalar(select(db.ChannelTrafficEvent).where(
            db.ChannelTrafficEvent.event_key == "request:renewed-old-assignment"))
        assert all(row.offer_id == renewed_id and row.admission == "admitted"
                   for row in (old_link_event, old_assignment_event))
        assert old_link_event.source_kind == "worker"
        assert old_link_event.source_id == mixed_worker_id
        assert old_link_event.worker_offer_link_id is None
    mixed_export = Path(scratch.name) / "mixed_export"
    mixed_export.mkdir()
    _, mixed_pairs = ui._write_export(mixed_export, "pairs_sources", mixed_id)
    assert mixed_pairs == 0
    tiny_export = Path(scratch.name) / "tiny_export"
    tiny_export.mkdir()
    tiny_files, tiny_count = ui._write_export(tiny_export, "project", mixed_id,
                                              max_part_bytes=1)
    assert tiny_count == 2 and len(tiny_files) == 2
    exported_rows = []
    for path in tiny_files:
        with path.open(encoding="utf-8-sig", newline="") as stream:
            exported_rows.extend(csv.DictReader(stream))
    assert len(exported_rows) == 2
    assert {row["actor_tg_id"] for row in exported_rows} == {"999990"}
    assert {row["actor_kind"] for row in exported_rows} == {"actor"}
    with db.session() as s, s.begin():
        role_offer = db.Offer(title="Уточнение роли", channel_id=-100992,
            description="Тест", price_uah=0, start_at=start,
            billing_basis="join_request", is_open=True, auto_start_queued=False)
        s.add(role_offer)
        s.flush()
        role_offer_id = int(role_offer.id)
    request("role-before", 77773, "RoleFirst", 777700,
        start + timedelta(minutes=28), role_offer_id, channel_id=-100992)
    with db.session() as s, s.begin():
        inbox = db.LeadIngestEvent(ingest_key="role-after",
            source_channel_id=-100992, user_tg_id=77773,
            invite_link="https://t.me/+RoleSecond", invite_code="RoleSecond",
            event_at=start + timedelta(minutes=29), status="processing")
        s.add(inbox)
        s.flush()
        service.record_request_tx(s, ingest_key=inbox.ingest_key,
            channel_id=-100992, user_tg_id=77773, event_at=inbox.event_at,
            invite_link=inbox.invite_link,
            metadata={"creator_tg_id": 777700, "creator_is_bot": True})
        s.flush()
        service.finalize_request_tx(s, int(inbox.id))
    role_report = service.project_report(role_offer_id)
    assert (role_report["sources_total"], role_report["source_crossings"],
            role_report["link_crossings"]) == (1, 0, 1)
    assert service.source_details(role_offer_id, "admin", 777700)["inside_crossings"] == 1
    assert service.source_details(role_offer_id, "bot", 777700)["external_crossings"] == 0
    assert any(item["offer_id"] == -100992 for item in service.person_card(777700)["projects"])
    with db.session() as s, s.begin():
        delayed_offer = db.Offer(title="Позднее событие", channel_id=-100993,
            description="Тест", price_uah=0, start_at=start,
            billing_basis="join_request", is_open=True, auto_start_queued=False)
        s.add(delayed_offer)
        s.flush()
        delayed_id = int(delayed_offer.id)
    request("newer-first", 77774, "NewerCode", 88881,
        start + timedelta(minutes=50), delayed_id, channel_id=-100993)
    request("older-second", 77774, "OlderCode", 88882,
        start + timedelta(minutes=49), delayed_id, channel_id=-100993)
    delayed_report = service.project_report(delayed_id)
    assert (delayed_report["audience"], delayed_report["events"],
            delayed_report["source_crossings"], delayed_report["link_crossings"]) == (1, 2, 1, 1)
    assert {row["id"]: row["current"] for row in delayed_report["sources"]} == {88881: 1, 88882: 0}
    with db.session() as s, s.begin():
        reassigned = db.Offer(title="Иной проект", channel_id=-100991,
            description="Тест", price_uah=0, start_at=start,
            billing_basis="join_request", is_open=False, auto_start_queued=False)
        s.add(reassigned)
        s.flush()
        reassigned_id = int(reassigned.id)
        inbox = db.LeadIngestEvent(ingest_key="reassigned-worker-link",
            source_channel_id=-100991, user_tg_id=77772,
            invite_link="https://t.me/+WorkerCode", invite_code="WorkerCode",
            event_at=start + timedelta(minutes=27), status="processing")
        s.add(inbox)
        s.flush()
        service.record_request_tx(s, ingest_key=inbox.ingest_key,
            channel_id=-100991, user_tg_id=77772, event_at=inbox.event_at,
            invite_link=inbox.invite_link,
            metadata={"creator_tg_id": 88888, "creator_is_bot": False})
        s.flush()
        service.finalize_request_tx(s, int(inbox.id), reassigned_id)
    reassigned_report = service.project_report(reassigned_id)
    # Financial project reassignment does not change the exact channel link owner.
    assert reassigned_report["sources"][0]["kind"] == "worker"
    assert reassigned_report["sources"][0]["id"] == mixed_worker_id

    # The worker's closed subscriber credit follows the financial correction,
    # while source audience remains the observed people.
    with db.session() as s, s.begin():
        worker_id = int(s.scalar(select(db.Worker.id).where(db.Worker.tg_id == 999990)))
        corrected_offer = db.Offer(title="Финальная корректировка", channel_id=-100890,
            description="Тест", price_uah=0, start_at=start,
            billing_basis="subscriber", join_mode="direct", is_open=False,
            auto_start_queued=False)
        s.add(corrected_offer)
        s.flush()
        final = db.SubscriberProjectFinal(offer_id=int(corrected_offer.id),
            status="ready", stop_at=datetime.now(timezone.utc), quantity=2,
            gross_cents=200)
        s.add(final)
        s.flush()
        for n in (1, 2):
            s.add(db.SubscriberProjectFinalLine(final_id=int(final.id),
                offer_id=int(corrected_offer.id), channel_id=-100890,
                user_tg_id=5000 + n, worker_id=worker_id,
                worker_offer_link_id=None, membership_episode_id=n,
                rate_cents=100, amount_cents=100,
                source_confidence="telegram_link_exact", joined_at=start,
                final_version=1))
        s.add(db.ChannelTrafficEvent(event_key="join:corrected", event_kind="join",
            channel_id=-100890, user_tg_id=5001, event_at=start,
            received_at=start, offer_id=int(corrected_offer.id),
            admission="admitted", source_kind="worker", source_id=worker_id,
            invite_code="Corrected", invite_link="https://t.me/+Corrected",
            link_quality="exact"))
        s.add(db.SubscriberCountCorrection(operation_key="admin-test-correction",
            offer_id=int(corrected_offer.id), worker_id=worker_id,
            worker_offer_link_id=None, baseline_count=2, previous_count=2,
            accepted_count=1, previous_amount_cents=200,
            accepted_amount_cents=100, correction_revision=1,
            reason_code="manual", admin_tg_id=999))
        corrected_id = int(corrected_offer.id)
    assert service.source_details(corrected_id, "worker", worker_id, event_kind="join")["credited"] == 1

    # Exact catalog evidence can recover an omitted creator field safely.
    with db.session() as s, s.begin():
        catalog_offer = db.Offer(title="Каталог создателя", channel_id=-100996,
            description="Тест", price_uah=0, start_at=start,
            billing_basis="join_request", is_open=True, auto_start_queued=False)
        s.add(catalog_offer)
        s.flush()
        catalog_id = int(catalog_offer.id)
        s.add(db.ObservedInviteLink(channel_id=-100996,
            invite_link="https://t.me/+CatalogCode", invite_code="CatalogCode",
            creator_tg_id=44444, creator_name="Создатель каталога",
            creator_is_bot=False, first_seen_at=start, last_seen_at=start))
    request("catalog-owner", 91001, "CatalogCode", None,
        start + timedelta(minutes=70), catalog_id, channel_id=-100996)
    catalog_report = service.project_report(catalog_id)
    assert catalog_report["sources"][0]["id"] == 44444
    with db.session() as s:
        evidence = s.scalar(select(db.ChannelTrafficEvent).where(
            db.ChannelTrafficEvent.event_key == "request:catalog-owner"))
        assert evidence.creator_tg_id == 44444

    # Compare SQL intersections with an independent person-level calculation.
    rng = random.Random(47)
    with db.session() as s, s.begin():
        sample_offer = db.Offer(title="Матрица пересечений", channel_id=-100994,
            description="Тест", price_uah=0, start_at=start,
            billing_basis="join_request", is_open=False, auto_start_queued=False)
        s.add(sample_offer)
        s.flush()
        sample_id = int(sample_offer.id)
        sample = []
        options = (("admin", 901, 901), ("bot", 901, 901),
                   ("worker", worker_id, 999990), ("admin", 902, 902),
                   ("unknown", None, None))
        for n in range(36):
            source_kind, source_id, actor_id = rng.choice(options)
            code = rng.choice(("C1", "C2", "C3", ""))
            user_id = 91000 + rng.randrange(8)
            at = start + timedelta(minutes=60 + n % 19)
            s.add(db.ChannelTrafficEvent(event_key=f"request:matrix-{n}",
                event_kind="request", channel_id=-100994, user_tg_id=user_id,
                event_at=at, received_at=at, offer_id=sample_id,
                admission="admitted", source_kind=source_kind, source_id=source_id,
                invite_code=code, invite_link=f"https://t.me/+{code}" if code else "",
                link_quality="exact" if code else "unknown"))
            sample.append((user_id, actor_id, code, at, n))
    grouped = {}
    for row in sample:
        grouped.setdefault(row[0], []).append(row)
    expected_sources = sum(len({row[1] for row in rows if row[1] is not None}) >= 2
                           for rows in grouped.values())
    expected_links = sum(len({row[2] for row in rows if row[2]}) >= 2
                         for rows in grouped.values())
    expected_current = {}
    for rows in grouped.values():
        latest = max(rows, key=lambda row: (row[3], row[4]))
        if latest[1] is not None:
            expected_current[latest[1]] = expected_current.get(latest[1], 0) + 1
    matrix = service.project_report(sample_id)
    assert (matrix["events"], matrix["audience"], matrix["source_crossings"],
            matrix["link_crossings"]) == (36, len(grouped), expected_sources, expected_links)
    for mode, total_key, pairs_key in (("sources", "source_crossings", "source_pairs"),
                                       ("links", "link_crossings", "link_pairs")):
        full = service.project_report(sample_id, pairs_kind=mode)
        compact = service.crossings_page(sample_id, mode)
        assert (compact["crossings"], compact["pairs"]) == (
            full[total_key], full[pairs_key])
        assert compact["uncertain_events"] == (full["unknown_events"] if mode == "sources"
                                                else full["missing_link_events"])
    actual_current = {}
    for row in matrix["sources"]:
        actor_id = 999990 if row["kind"] == "worker" else row["id"]
        actual_current[actor_id] = row["current"]
        expected_incoming = expected_outgoing = expected_unknown = 0
        for history in grouped.values():
            actors = {event[1] for event in history if event[1] is not None}
            current_actor = max(history, key=lambda event: (event[3], event[4]))[1]
            if actor_id not in actors:
                continue
            expected_incoming += current_actor == actor_id and len(actors) > 1
            expected_outgoing += current_actor is not None and current_actor != actor_id
            expected_unknown += current_actor is None
        assert (row["incoming"], row["outgoing"], row["unattributed"]) == (
            expected_incoming, expected_outgoing, expected_unknown), row
        assert row["audience"] == row["current"] + row["outgoing"] + row["unattributed"]
        assert row["current"] == row["incoming"] + row["exclusive_current"]
        pairs = service.project_report(sample_id, source_filter=(row["kind"], row["id"]),
            pairs_kind="transfers")["transfers"]
        for pair in pairs:
            peer = int(pair["key"].split(":")[1])
            shared = [history for history in grouped.values()
                      if {actor_id, peer} <= {event[1] for event in history}]
            winners = [max(history, key=lambda event: (event[3], event[4]))[1] for history in shared]
            assert pair["people"] == len(shared)
            assert pair["incoming"] == winners.count(actor_id)
            assert pair["outgoing"] == winners.count(peer)
            assert pair["unknown"] == winners.count(None)
            assert pair["people"] == sum(pair[key] for key in ("incoming", "outgoing", "unknown", "elsewhere"))
    assert actual_current == {actor_id: expected_current.get(actor_id, 0)
                              for actor_id in {901, 902, 999990}}
    assert sum(actual_current.values()) + matrix["current_unknown"] == matrix["audience"]

    # Explicit movement cases: repeats, return, third source, unknown owner.
    # Pending/outside financial status does not discard observed requests.
    # Joins still cannot change a request-based report.
    with db.session() as s, s.begin():
        flow_offer = db.Offer(title="Переходы", channel_id=-100995,
            description="Тест", price_uah=0, start_at=start,
            billing_basis="join_request", is_open=True, auto_start_queued=False)
        s.add(flow_offer)
        s.flush()
        flow_id = int(flow_offer.id)
        histories = {1: [94001, 94002, 94001, 94001],
                     2: [94001, 94002, 94003, 94003],
                     3: [94001, None], 4: [None, 94002],
                     5: [94001, 94001], 6: [94003, 94001]}
        for person, history in histories.items():
            for index, actor in enumerate(history):
                at = start + timedelta(minutes=90, seconds=index)
                s.add(db.ChannelTrafficEvent(event_key=f"request:flow-{person}-{index}",
                    event_kind="request", channel_id=-100995, user_tg_id=95000 + person,
                    event_at=at, received_at=at, offer_id=flow_id, admission="admitted",
                    source_kind="admin" if actor else "unknown", source_id=actor,
                    link_quality="hidden", invite_code="", invite_link=""))
        for status, unit in (("pending", "request"), ("outside", "request"), ("admitted", "join")):
            at = start + timedelta(minutes=95)
            s.add(db.ChannelTrafficEvent(event_key=f"{unit}:flow-excluded-{status}",
                event_kind=unit, channel_id=-100995, user_tg_id=95005,
                event_at=at, received_at=at, offer_id=flow_id, admission=status,
                source_kind="admin", source_id=94003,
                link_quality="hidden", invite_code="", invite_link=""))
    flow_report = service.project_report(flow_id)
    flow_sources = {row["id"]: row for row in flow_report["sources"]}
    assert (flow_report["audience"], flow_report["current_unknown"], flow_report["source_crossings"]) == (6, 1, 4)
    for actor, expected in {94001: (2, 2, 2, 1, 5), 94002: (1, 0, 2, 0, 3),
                            94003: (2, 2, 1, 0, 3)}.items():
        row = flow_sources[actor]
        assert tuple(row[key] for key in ("current", "incoming", "outgoing", "unattributed", "audience")) == expected
    flow_pairs = service.project_report(flow_id, source_filter=("admin", 94001), pairs_kind="transfers")
    peers = {row["key"]: row for row in flow_pairs["transfers"]}
    assert (peers["actor:94002"]["incoming"], peers["actor:94002"]["outgoing"],
            peers["actor:94002"]["elsewhere"]) == (1, 0, 1)
    assert (peers["actor:94003"]["incoming"], peers["actor:94003"]["outgoing"]) == (1, 2)
    assert flow_report["link_crossings"] == 0 and flow_report["hidden_events"] == flow_report["events"]
    # The activity window has its own ownership history, without later moves.
    first_step = service.project_report(flow_id, window_start=start + timedelta(minutes=90),
        window_end=start + timedelta(minutes=90, seconds=1))
    assert first_step["audience"] == 6 and first_step["source_crossings"] == 0
    assert all(row["incoming"] == row["outgoing"] == 0 for row in first_step["sources"])

    async def check_flow_screens():
        target = FakeMessage()
        await ui.project(target, flow_id)
        assert "Без текущего источника: <b>1</b>" in target.text
        assert "не менее 0" not in target.text
        assert "Пришедшие от других уже входят" in target.text
        await ui.source(target, flow_id, "admin", 94001)
        assert "Сейчас: 2\nУ других: 2\nБез источника: 1\nИтого: <b>5</b>" in target.text
        await ui.transfers(target, flow_id, "admin", 94001, 100)
        assert "Уже у третьих источников: 1" in target.text
        assert any(button.callback_data == "ca:source:-100995:admin:94001"
                   for row in target.markup.inline_keyboard for button in row)
        await ui.crossings(target, flow_id, "links", 0)
        assert "не выявлены · данные неполные" in target.text
        assert "не менее 0" not in target.text
    asyncio.run(check_flow_screens())
    # Stale page buttons clamp to the last populated page. Source pages do not
    # change the project-wide intersection or audience totals.
    with db.session() as s, s.begin():
        paged_offer = db.Offer(title="Восемь источников", channel_id=-100998,
            description="Тест", price_uah=0, start_at=start,
            billing_basis="join_request", is_open=True, auto_start_queued=False)
        s.add(paged_offer)
        s.flush()
        paged_id = int(paged_offer.id)
        for index in range(8):
            at = start + timedelta(minutes=80 + index)
            s.add(db.ChannelTrafficEvent(event_key=f"request:paged-{index}",
                event_kind="request", channel_id=-100998,
                user_tg_id=92000 + index, event_at=at, received_at=at,
                offer_id=paged_id, admission="admitted", source_kind="admin",
                source_id=93000 + index, invite_code=f"P{index}",
                invite_link=f"https://t.me/+P{index}", link_quality="exact"))
    first_page = service.project_report(paged_id, source_page=0)
    last_page = service.project_report(paged_id, source_page=100)
    assert (first_page["sources_total"], len(first_page["sources"]),
            last_page["source_page"], len(last_page["sources"])) == (8, 6, 1, 2)
    assert first_page["audience"] == last_page["audience"] == 8
    assert first_page["source_crossings"] == last_page["source_crossings"] == 0
    project_listing = service.projects_page(100)
    channel_listing = service.channels_page(100)
    assert project_listing["rows"] and project_listing["page"] == (project_listing["total"] - 1) // 6
    assert channel_listing["rows"] and channel_listing["page"] == (channel_listing["total"] - 1) // 6
    async def check_last_source_page():
        target = FakeMessage()
        await ui.project(target, paged_id, 100)
        assert "Админы и источники · 2/2" in target.text
        assert any(b.callback_data == "ca:project:-100998:1"
                   for row in target.markup.inline_keyboard for b in row)
    asyncio.run(check_last_source_page())
    # Seven counterparties span two pages, without multiplying a single person.
    with db.session() as s, s.begin():
        for index in range(8):
            at = start + timedelta(minutes=96, seconds=index)
            s.add(db.ChannelTrafficEvent(event_key=f"request:paged-shared-{index}",
                event_kind="request", channel_id=-100998, user_tg_id=92999,
                event_at=at, received_at=at, offer_id=paged_id, admission="admitted",
                source_kind="admin", source_id=93000 + index, invite_code="",
                invite_link="", link_quality="hidden"))
    for page in (0, 1):
        full = service.project_report(paged_id, pairs_kind="sources", pairs_page=page)
        compact = service.crossings_page(paged_id, "sources", page)
        assert compact["crossings"] == full["source_crossings"] == 1
        assert compact["pairs"] == full["source_pairs"]
    flow_first = service.project_report(paged_id, source_filter=("admin", 93007),
        pairs_kind="transfers", pairs_page=0)
    flow_last = service.project_report(paged_id, source_filter=("admin", 93007),
        pairs_kind="transfers", pairs_page=100)
    assert (flow_first["transfers_total"], len(flow_first["transfers"]),
            flow_last["transfers_page"], len(flow_last["transfers"])) == (7, 6, 1, 1)
    assert flow_first["sources"][0]["incoming"] == flow_last["sources"][0]["incoming"] == 1
    assert sum(row["incoming"] for row in flow_first["transfers"] + flow_last["transfers"]) == 7
    all_sources = service.project_report(paged_id)["sources"] + service.project_report(paged_id, source_page=1)["sources"]
    assert sum(row["current"] for row in all_sources) == 9
    async def check_flow_navigation():
        target = FakeMessage()
        await ui.transfers(target, paged_id, "admin", 93007, 100)
        assert any(button.callback_data == "ca:flows:-100998:admin:93007:0"
                   for row in target.markup.inline_keyboard for button in row)
    asyncio.run(check_flow_navigation())
    # One administrator may have more projects and channel roles than fit on a
    # card. Every entry must remain reachable, including after a stale tap.
    with db.session() as s, s.begin():
        for index in range(14):
            channel_id = -1005000 - index
            offer = db.Offer(title=f"Архив {index}", channel_id=channel_id,
                description="Тест", price_uah=0, start_at=start,
                billing_basis="join_request", is_open=False, auto_start_queued=False)
            s.add(offer)
            s.flush()
            at = start + timedelta(minutes=100 + index)
            s.add(db.ChannelTrafficEvent(event_key=f"request:person-pages-{index}",
                event_kind="request", channel_id=channel_id,
                user_tg_id=99000 + index, event_at=at, received_at=at,
                offer_id=int(offer.id), admission="admitted", source_kind="admin",
                source_id=101, invite_code=f"R{index}",
                invite_link=f"https://t.me/+R{index}", link_quality="exact"))
            s.add(db.ChannelAdminChannel(channel_id=channel_id,
                title=f"Канал {index}", first_seen_at=at))
            s.add(db.ChannelAdminRole(channel_id=channel_id, user_tg_id=101,
                role="administrator", is_current=True, first_seen_at=at,
                last_seen_at=at))
    project_pages = [service.person_card(101, index) for index in range(3)]
    assert project_pages[0]["projects_total"] >= 14
    assert len({row["offer_id"] for data in project_pages for row in data["projects"]}) == project_pages[0]["projects_total"]
    assert service.person_card(101, 100)["project_page"] == 2
    role_pages = [service.person_roles_page(101, index) for index in range(3)]
    assert role_pages[0]["total"] >= 14
    assert len({row["channel_id"] for data in role_pages for row in data["rows"]}) == role_pages[0]["total"]
    assert service.person_roles_page(101, 100)["page"] == 2
    assert ui.pages("ca:projects", 0, 6) == []
    assert any(callback == "ca:projects:2" for _label, callback in ui.pages("ca:projects", 0, 15))
    async def check_person_pages():
        target = FakeMessage()
        await ui.person(target, 101, 100)
        assert "Каналы с событиями ·" in target.text
        assert any(button.callback_data == "ca:person:101:0"
                   for row in target.markup.inline_keyboard for button in row)
        await ui.person_roles(target, 101, 100)
        assert "Каналы и роли" in target.text
        assert any(button.callback_data == "ca:roles:101:0"
                   for row in target.markup.inline_keyboard for button in row)
    asyncio.run(check_person_pages())
    async def check_remaining_mobile_screens():
        target = FakeMessage()
        state = SimpleNamespace(get_data=lambda: asyncio.sleep(0, result={"ca_query": ""}))
        await ui.home(target)
        await ui.people(target, state, "all", 0)
        await ui.person(target, 101)
        await ui.person_roles(target, 101)
        await ui.history(target, 101, 0)
        await ui.channels(target, 0)
        await ui.channel(target, -100777)
        await ui.unresolved(target, -100557, 0)
        await ui.assign(target, observed_id, 0)
        await ui.activity(target, project_id, "today")
        await ui.activity(target, project_id, "week")
        await ui.links(target, project_id, 0, source_kind="admin", source_id=101)
        await ui.crossings(target, project_id, "links", 0)
    asyncio.run(check_remaining_mobile_screens())
    print("Channel administrators acceptance: OK")
finally:
    db.engine.dispose()
    scratch.cleanup()
