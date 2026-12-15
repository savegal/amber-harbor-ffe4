"""Offer channels, bridge onboarding, and historical scope repair."""
from __future__ import annotations

import os
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
scratch = tempfile.TemporaryDirectory(prefix="statbot_channel_scope_")
os.environ["DATABASE_URL"] = (os.environ.get("CHANNEL_ADMIN_TEST_DATABASE_URL") or
    "sqlite:///" + (Path(scratch.name) / "check.db").as_posix())
os.environ["APP_ENV"] = "development"
os.environ["BOT_TOKEN"] = "123456:TESTTOKEN"

from dataclasses import replace
import hub_features
# Exercise the original feature in this isolated process.
hub_features.HUB_FEATURES = replace(hub_features.HUB_FEATURES, audience_collection=True)

import audience_collection as audience  # noqa: E402
import channel_admin_service as service  # noqa: E402
import db  # noqa: E402
import greeting_service as greetings  # noqa: E402
import membership_service as membership  # noqa: E402
from sqlalchemy import delete, func, select  # noqa: E402

FIRST, SECOND, TEAM = -100900001, -100900002, -100900003
BRIDGE = -100900004
BOT = 123456
at = datetime.now(timezone.utc) - timedelta(hours=1)


def request(key: str, channel_id: int, person_id: int, minute: int) -> None:
    with db.session() as s, s.begin():
        service.record_request_tx(s, ingest_key=key, channel_id=channel_id,
            user_tg_id=person_id, event_at=at + timedelta(minutes=minute),
            invite_link="", metadata={"channel_title": f"Канал {channel_id}"})


try:
    db.ensure_schema()
    service.note_bot_access(BRIDGE, BOT, True, at, "Переходник до привязки")
    assert not service.request_scan(BRIDGE, force=True)
    assert service.scan_result(BRIDGE, [{"id": 810090, "role": "creator"}]) == []
    accepted = membership.accept_membership_event(
        db.session, bot_id=BOT, update_id=987, channel_id=BRIDGE,
        affected_user_tg_id=810090, old_status="member", new_status="administrator",
        event_at=at,
    )
    request("before-bridge-binding", BRIDGE, 810091, 0)
    greetings.remember_admins(BRIDGE, [810090])
    with db.session() as s:
        assert s.get(db.MembershipEvent, accepted["event_id"]) is not None
        assert s.get(db.ChannelAdminPerson, 810090) is None
        assert s.get(db.GreetingBlacklistId, 810090) is None
        observation = s.get(db.ChannelAdminChannel, BRIDGE)
        assert observation is not None and observation.title == f"Канал {BRIDGE}"
    with db.session() as s, s.begin():
        offer = db.Offer(title="Единственный оффер", channel_id=FIRST,
            description="", price_uah=0, start_at=at,
            billing_basis="join_request", is_open=True, auto_start_queued=False)
        s.add(offer)
        s.flush()
        first_offer_id = int(offer.id)
        # An older accidental observation must disappear from channel reports
        # once this chat is configured as the team group.
        s.add(db.ChannelTrafficEvent(event_key="request:old-team", event_kind="request",
            channel_id=TEAM, user_tg_id=990001, event_at=at, received_at=at,
            admission="outside", source_kind="unknown", invite_link="",
            invite_code="", link_quality="unknown"))
        s.add(db.TeamGroupConfig(id=1, chat_id=TEAM, title="Группа команды",
            enabled=True, updated_at=at, updated_by=1))
        s.add(db.TeamGroupKnownChat(chat_id=TEAM, added_at=at))
        worker = db.Worker(tg_id=810090, display_name="Траффер")
        worker_with_draft = db.Worker(tg_id=810091, display_name="Траффер с черновиком")
        s.add_all([worker, worker_with_draft])
        s.flush()
        s.add(db.TransitionChannel(worker_id=worker.id, channel_id=BRIDGE, message_id=42))
        s.add(db.TransitionChannel(
            worker_id=worker_with_draft.id, channel_id=FIRST, message_id=43,
            binding_pending=True, auto_replace_enabled=False, status="awaiting_link",
        ))
        s.add(db.ChannelAdminPerson(user_tg_id=810050, username="creator",
            display_name="Создатель", first_seen_at=at, last_seen_at=at))
        s.add(db.ObservedInviteLink(channel_id=FIRST,
            invite_link="https://t.me/+channel_scope", invite_code="channel_scope",
            creator_tg_id=810050, first_seen_at=at, last_seen_at=at))
        s.add(db.ObservedInviteLink(channel_id=TEAM,
            invite_link="https://t.me/+team_scope", invite_code="team_scope",
            creator_tg_id=810050, first_seen_at=at, last_seen_at=at))
        s.add(db.AdminNotification(tg_id=999, category=f"channel_admin_new:{BRIDGE}:810090:scan2",
                                  text="Старый алерт"))
        for user in (810090, 810092, 810093):
            s.add(db.ChannelAdminPerson(user_tg_id=user, confirmed_admin_ever=True,
                                        first_seen_at=at, last_seen_at=at))
            s.add(db.ChannelAdminRole(channel_id=BRIDGE, user_tg_id=user, role="creator",
                                      first_seen_at=at, last_seen_at=at))
            s.add(db.GreetingBlacklistId(user_tg_id=user, source="channel_admin",
                                         added_by=999 if user == 810092 else None))
        s.add(db.ChannelAdminRole(channel_id=FIRST, user_tg_id=810093, role="administrator",
                                  first_seen_at=at, last_seen_at=at))
    service.note_bot_access(FIRST, BOT, True, at, "Первый канал")
    service.note_bot_access(FIRST, BOT + 1, False, at + timedelta(seconds=30))
    assert service.repair_out_of_scope_admins() == 1
    assert service.repair_out_of_scope_admins() == 0
    with db.session() as s:
        assert service.utc(s.get(db.ChannelAdminChannel, FIRST).first_seen_at) == at
        assert s.get(db.GreetingBlacklistId, 810090) is None
        assert not s.get(db.ChannelAdminPerson, 810090).confirmed_admin_ever
        assert s.get(db.GreetingBlacklistId, 810092).source == "manual"
        assert s.get(db.GreetingBlacklistId, 810093).source == "channel_admin"
        notice = s.scalar(select(db.AdminNotification))
    assert not service.prepare_admin_notice(notice.id, notice.category)
    with db.session() as s:
        assert s.get(db.AdminNotification, notice.id).status == "superseded"
    assert service.people_page(query="810090")["total"] == 0
    assert service.person_roles_page(810093)["total"] == 1
    audience.set_mode("all")
    assert service.person_card(810050)["known_links"] == 1

    request("first", FIRST, 810001, 1)
    request("second", SECOND, 810001, 2)
    request("team", TEAM, 810002, 3)
    assert service.project_report(FIRST)["audience"] == 1
    assert service.project_report(FIRST)["observation_status"] == "collecting"
    assert service.project_report(first_offer_id)["events"] == 1
    assert {row["id"] for row in service.projects_page()["rows"]} == {FIRST}
    assert {row["id"] for row in service.channels_page()["rows"]} == {FIRST}
    assert service.dashboard()["channels"] == 1
    assert not {TEAM, BRIDGE, SECOND}.intersection(service.due_channels())
    assert service.request_scan(TEAM) is False
    assert service.request_all_scans() == 1
    assert service.observation_health(TEAM) == {"requests": 0, "joins": 0}
    with db.session() as s, s.begin():
        assert not audience.record_capture_tx(s, event_key="team", source_kind="request",
            channel_id=TEAM, user_tg_id=810002, username="team",
            is_premium=False, event_at=at + timedelta(minutes=3))
        service.record_join_tx(s, SimpleNamespace(transition_kind="join", channel_id=TEAM,
            event_at=at + timedelta(minutes=3)))
        s.add(db.AudienceAccount(user_tg_id=810002, username="imported",
            first_seen_at=at, last_seen_at=at, request_events=0, join_events=0))
        s.add(db.AudienceCaptureInbox(event_key="request:queued-before-group-config",
            source_kind="request", channel_id=TEAM, user_tg_id=810002,
            username="team", is_premium=False, event_at=at, received_at=at,
            capture_mode="all", status="pending", attempts=0, last_error=""))
    assert audience.drain_capture_batch() == 1
    with db.session() as s:
        account = s.get(db.AudienceAccount, 810002)
        assert (account.username, account.request_events, account.join_events) == ("imported", 0, 0)
        assert s.scalar(select(db.AudienceCaptureInbox.status).where(
            db.AudienceCaptureInbox.event_key == "request:queued-before-group-config")) == "skipped"
    assert service.note_bot_access(TEAM, BOT, True, at + timedelta(minutes=4)) is None
    with db.session() as s:
        assert s.scalar(select(func.count()).select_from(db.ChannelAdminBotAccess).where(
            db.ChannelAdminBotAccess.channel_id == TEAM)) == 0
        assert s.scalar(select(func.count()).select_from(db.ChannelTrafficEvent).where(
            db.ChannelTrafficEvent.channel_id == TEAM)) == 1
    for target in (TEAM, BRIDGE, SECOND):
        try:
            service.project_report(target)
        except ValueError:
            pass
        else:
            raise AssertionError(f"Unregistered channel {target} appeared in analytics")

    # Two simultaneous offers in different channels stay independent.
    with db.session() as s, s.begin():
        second_offer = db.Offer(title="Второй оффер", channel_id=SECOND,
            description="", price_uah=0, start_at=at,
            billing_basis="join_request", is_open=False, auto_start_queued=True, owner_approval_pending=True)
        s.add(second_offer)
        s.flush()
        second_offer_id = int(second_offer.id)
    assert not service.request_scan(SECOND)
    assert service.scan_result(SECOND, [{"id": 810099, "role": "creator"}]) == []
    with db.session() as s, s.begin():
        second_offer = s.get(db.Offer, second_offer_id)
        second_offer.owner_approval_pending = False
        second_offer.is_open = True
        second_offer.auto_start_queued = False
        s.flush()
        service.register_offer_channel_tx(s, SECOND, "Второй канал")
    service.note_bot_access(SECOND, BOT, True, at + timedelta(minutes=4), "Второй канал")
    request("multi-offer", SECOND, 810003, 5)
    assert service.project_report(FIRST)["events"] == 1
    assert service.project_report(first_offer_id)["events"] == 1
    assert service.project_report(second_offer_id)["events"] == 1
    assert service.project_report(SECOND)["events"] == 1
    with db.session() as s, s.begin():
        offer = s.get(db.Offer, first_offer_id)
        offer.is_open = False
        offer.stop_at = at + timedelta(minutes=6)
    request("no-offer", FIRST, 810004, 7)
    assert service.project_report(FIRST)["events"] == 2
    assert service.project_report(SECOND)["events"] == 1
    # Rights are channel-specific: losing admin in one channel does not stop
    # the other, and collection resumes after rights return.
    service.note_bot_access(SECOND, BOT, False, at + timedelta(minutes=8))
    service.note_bot_access(SECOND, BOT + 1, True, at + timedelta(minutes=8, seconds=30))
    request("second-without-rights", SECOND, 810005, 9)
    request("first-still-admin", FIRST, 810006, 9)
    assert service.project_report(FIRST)["events"] == 3
    assert service.project_report(SECOND)["events"] == 1
    service.note_bot_access(SECOND, BOT, True, at + timedelta(minutes=10))
    request("second-restored", SECOND, 810007, 11)
    assert service.project_report(SECOND)["events"] == 2
    with db.session() as s, s.begin():
        service.snapshot_offer_sources_tx(s, first_offer_id)
        s.execute(delete(db.Offer).where(db.Offer.id == first_offer_id))
    assert service.project_report(FIRST)["events"] == 3
    assert service.repair_out_of_scope_admins() == 0
    print("Offer channels, transitions, team groups and existing blacklist repair: OK", flush=True)
finally:
    db.engine.dispose()
    scratch.cleanup()
