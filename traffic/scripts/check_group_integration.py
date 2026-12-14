"""Team events must be routed away from offer accounting."""
from __future__ import annotations

import asyncio
import json
import logging
import os
import sys
import tempfile
from pathlib import Path
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
scratch = tempfile.TemporaryDirectory(prefix="statbot_group_integration_")
os.environ["DATABASE_URL"] = os.environ.get(
    "TEAM_GROUP_TEST_DATABASE_URL", "sqlite:///" + (Path(scratch.name) / "check.db").as_posix(),
)
os.environ["APP_ENV"] = "development"
os.environ["BOT_TOKEN"] = "123456:TESTTOKEN"
os.environ["ADMIN_IDS"] = "123"

import app  # noqa: E402
import db  # noqa: E402
import group_guard  # noqa: E402
import group_leave  # noqa: E402
from aiogram.exceptions import TelegramBadRequest  # noqa: E402
from aiogram.methods import SendMessage  # noqa: E402
from autoresponder_models import (  # noqa: E402
    ReplyAccount, ReplyConnection, ReplyContact, ReplyDialog, ReplyInbox, ReplyJob, ReplyProfile,
)
from keyboards import kb_admin  # noqa: E402
from recruitment_models import RecruitmentChat, RecruitmentInbox  # noqa: E402


async def check_request_notices(team_bot, team_chat):
    now = datetime.now(timezone.utc)
    with db.session() as s, s.begin():
        worker = db.Worker(tg_id=340, display_name="Траффер", is_approved=True)
        admin_traffic = db.Worker(tg_id=999, display_name="Администратор и траффер", is_approved=True)
        old_admin = db.Worker(tg_id=123, display_name="Администратор", is_approved=True)
        s.add_all([worker, admin_traffic, old_admin])
        s.flush()
        s.add_all([ReplyAccount(tg_id=1340, worker_id=worker.id), ReplyAccount(tg_id=1341),
                   ReplyAccount(tg_id=1342, worker_id=admin_traffic.id)])
        s.flush()
        s.add(ReplyConnection(id="traffic", account_id=1340, created_at=now, enabled=True, can_reply=True))
        s.add_all([
            ReplyContact(account_id=1340, peer_id=461, incoming_at=now),
            ReplyContact(account_id=1341, peer_id=462, incoming_at=now),
            ReplyDialog(account_id=1341, peer_id=462, worker_id=worker.id, last_incoming_at=now),
            ReplyInbox(id="traffic:463:1", payload=json.dumps({
                "connection": "traffic", "peer": 463, "sender": 463,
            }), available_at=now),
            ReplyInbox(id="traffic:465:1", payload="{broken", available_at=now),
            ReplyProfile(worker_id=admin_traffic.id, active_account_id=1342),
            ReplyContact(account_id=1342, peer_id=468, incoming_at=now),
            ReplyJob(id="historical-source", worker_id=old_admin.id, account_id=1341, peer_id=469,
                     connection_id="retired", incoming_id=1, revision=0, settings="{}", status="sent",
                     due_at=now, available_at=now, created_at=now),
            RecruitmentChat(owner_id=123, peer_id=470, connection_id="personal", source_account_id=1400,
                            first_message_id=1, first_sent_at=now, changed_at=now),
        ])
        for peer in (466, 467):
            s.add(RecruitmentInbox(id=f"unknown:{peer}:1", owner_id=123, connection_id="unknown",
                                   peer_id=peer, update_id=peer, received_at=now, available_at=now, payload="{}"))

    async def request(user_id, update_id, username=None):
        await app.on_join_req(SimpleNamespace(
            chat=team_chat, date=now,
            from_user=SimpleNamespace(id=user_id, username=username, full_name="Имя <&>", is_bot=False),
        ), SimpleNamespace(update_id=update_id))

    send_message = team_bot.send_message

    async def reject_private_link(chat_id, text, **kwargs):
        markup = kwargs.get("reply_markup")
        if markup and markup.inline_keyboard[0][0].url == "tg://user?id=465":
            raise TelegramBadRequest(SendMessage(chat_id=chat_id, text=text), "Bad Request: BUTTON_USER_PRIVACY_RESTRICTED")
        await send_message(chat_id, text, **kwargs)

    before = len(team_bot.sent_messages)
    with (patch.object(app, "bot", team_bot),
          patch.object(group_guard.CFG, "ADMIN_IDS", [123, 999]),
          patch.object(group_guard.CFG, "RECRUITMENT_OWNER_ID", 123),
          patch.object(team_bot, "send_message", side_effect=reject_private_link)):
        for user_id in (461, 462, 463):
            await request(user_id, 200 + user_id)
        await request(464, 664, "candidate_one")
        await request(464, 664, "renamed_candidate")
        await request(465, 665)
        await request(466, 666)
        await request(467, 667)
        for peer in (468, 469, 470):
            await request(peer, peer + 200)
        await asyncio.gather(*tuple(app._ADMIN_NOTIFICATION_BACKGROUND_TASKS))
        sent = team_bot.sent_messages[before:]
        assert len(sent) == 2 and all(chat_id == 123 for chat_id, _, _ in sent)
        assert "Имя &lt;&amp;&gt;" in sent[0][1] and "@candidate_one" in sent[0][1]
        assert sent[0][2]["reply_markup"].inline_keyboard[0][0].url == "tg://user?id=464"
        assert sent[1][2]["reply_markup"].inline_keyboard[0][0].copy_text.text == "465"
        with db.session() as s, s.begin():
            rows = s.query(db.AdminNotification).filter(db.AdminNotification.category.like("team_group_request:%")).all()
            notices = {int(row.category.split(":")[1]): row for row in rows}
            assert len(rows) == 10 and set(notices) == set(range(461, 471))
            assert [notices[peer].status for peer in (461, 462, 463, 468, 469, 470)] == ["superseded"] * 6
            assert [notices[peer].status for peer in (464, 465)] == ["sent", "sent"]
            assert s.get(db.TeamGroupJoinRequest, (team_chat.id, 464)).status == "pending"
            for peer in (466, 467):
                assert notices[peer].status == "pending" and notices[peer].next_attempt_at is not None
                notices[peer].next_attempt_at = now - timedelta(seconds=1)
                s.get(RecruitmentInbox, f"unknown:{peer}:1").status = "done"
            s.add(ReplyInbox(id="traffic:466:1", payload=json.dumps({
                "connection": "traffic", "peer": 466, "sender": 466,
            }), available_at=now))
            legacy = db.AdminNotification(tg_id=123, category="team_group_request:469:777:old_name",
                                          text="В истории автоответчиков трафферов входящих нет.", status="pending")
            s.add(legacy)
            s.flush()
            legacy_id = legacy.id
        await app._retry_queued_admin_notifications()
        assert len(team_bot.sent_messages) == before + 3 and "<code>467</code>" in team_bot.sent_messages[-1][1]
        with db.session() as s:
            assert s.get(db.AdminNotification, legacy_id).status == "superseded"

        person = SimpleNamespace(id=464, is_bot=False, full_name="Имя", username="candidate_one")
        await app.on_chat_member(SimpleNamespace(
            chat=team_chat, date=now + timedelta(seconds=1),
            old_chat_member=SimpleNamespace(status="left", user=person),
            new_chat_member=SimpleNamespace(status="member", user=person),
        ), SimpleNamespace(update_id=668))
        await request(464, 664, "renamed_candidate")
        assert not group_guard.membership_state_sync(464)["observed_request_pending"]
        with db.session() as s:
            assert s.get(db.TeamGroupJoinRequest, (team_chat.id, 464)).status == "joined"


async def checks():
    db.ensure_schema()
    updates = app._required_polling_update_types(app.dp)
    assert {"chat_join_request", "chat_member", "callback_query", "message"} <= set(updates)
    assert any(button.callback_data == "tg:menu" for row in kb_admin().inline_keyboard
               for button in row)
    assert not any(button.callback_data == "tg:menu" for row in
                   kb_admin(permissions=frozenset({"workers.view"})).inline_keyboard
                   for button in row)

    request = SimpleNamespace(chat=SimpleNamespace(id=-100123),
                              from_user=SimpleNamespace(id=456))
    with patch.object(group_guard, "handle_join_request", new=AsyncMock(return_value=True)) as guard:
        await app.on_join_req(request)
        guard.assert_awaited_once()

    user = SimpleNamespace(id=456)
    member = SimpleNamespace(chat=SimpleNamespace(id=-100123),
                             new_chat_member=SimpleNamespace(user=user))
    with (patch.object(group_guard, "handle_member_join", new=AsyncMock(return_value=True)) as guard,
          patch.object(group_leave, "handle_leave_event", new=AsyncMock(return_value=True)) as leave):
        await app.on_chat_member(member)
        guard.assert_awaited_once()
        leave.assert_awaited_once()

    class TeamBot:
        def __init__(self):
            self.banned = []
            self.sent_messages = []

        async def get_chat(self, chat_id):
            return SimpleNamespace(id=chat_id, type="supergroup", title="Команда")

        async def get_me(self):
            return SimpleNamespace(id=777)

        async def get_chat_member(self, chat_id, user_id):
            return SimpleNamespace(status="administrator", can_restrict_members=True,
                                   can_invite_users=True)

        async def ban_chat_member(self, chat_id, user_id, **kwargs):
            self.banned.append((chat_id, user_id))

        async def decline_chat_join_request(self, chat_id, user_id):
            pass

        async def send_message(self, chat_id, text, **kwargs):
            self.sent_messages.append((chat_id, text, kwargs))

    team_bot = TeamBot()
    await group_guard.set_group(team_bot, -100123, 123)
    with db.session() as s, s.begin():
        s.add(db.GreetingBlacklistId(user_tg_id=456))
    group_guard._set_request_state(-100123, 456, "pending")
    person = SimpleNamespace(id=456, username="bad", full_name="Тест", is_bot=False)
    team_chat = SimpleNamespace(id=-100123, title="Команда", type="supergroup")
    team_request = SimpleNamespace(chat=team_chat, from_user=person)
    team_member = SimpleNamespace(
        chat=team_chat, from_user=person,
        old_chat_member=SimpleNamespace(status="left", user=person),
        new_chat_member=SimpleNamespace(status="member", user=person),
    )
    sending, release_delivery = asyncio.Event(), asyncio.Event()
    original_send = team_bot.send_message

    async def slow_blacklist_notice(*args, **kwargs):
        sending.set()
        await release_delivery.wait()
        return await original_send(*args, **kwargs)

    with (patch.object(app, "bot", team_bot),
          patch.object(team_bot, "send_message", side_effect=slow_blacklist_notice),
          patch.object(app, "_enqueue_lead_ingest_durably", new=AsyncMock()) as leads,
          patch.object(app, "_accept_membership_event_durably", new=AsyncMock()) as members):
        await app.on_join_req(team_request, SimpleNamespace(update_id=101))
        await app.on_chat_member(team_member, SimpleNamespace(update_id=102))
        try:
            await asyncio.wait_for(sending.wait(), timeout=5)
            retry = asyncio.create_task(app._retry_queued_admin_notifications())
            await asyncio.sleep(0)
        finally:
            release_delivery.set()
        await asyncio.gather(retry, *tuple(app._ADMIN_NOTIFICATION_BACKGROUND_TASKS))
        leads.assert_not_awaited()
        members.assert_not_awaited()
    assert team_bot.banned == [(-100123, 456), (-100123, 456)]
    assert len(team_bot.sent_messages) == 2
    assert all("ЧЕЛОВЕК В ЧЁРНОМ СПИСКЕ" in text for _, text, _ in team_bot.sent_messages)
    assert any("удалён из группы" in text for _, text, _ in team_bot.sent_messages)
    with db.session() as s:
        assert s.get(db.TeamGroupJoinRequest, (-100123, 456)).status == "blocked"
    await check_request_notices(team_bot, team_chat)

    # A group-configuration race must not route the request into channel data.
    with (patch.object(group_guard, "_decision", return_value=(False, "", "")),
          patch.object(app, "_enqueue_lead_ingest_durably", new=AsyncMock()) as leads):
        await app.on_join_req(team_request, SimpleNamespace(update_id=106))
        leads.assert_not_awaited()
    with (patch.object(group_guard, "handle_join_request", new=AsyncMock(return_value=False)),
          patch.object(group_guard, "handle_member_join", new=AsyncMock(return_value=False)),
          patch.object(app, "_enqueue_lead_ingest_durably", new=AsyncMock()) as leads,
          patch.object(app, "_accept_membership_event_durably", new=AsyncMock()) as members,
          patch.object(group_leave, "handle_leave_event", new=AsyncMock())):
        await app.on_join_req(team_request, SimpleNamespace(update_id=107))
        await app.on_chat_member(team_member, SimpleNamespace(update_id=108))
        leads.assert_not_awaited()
        members.assert_not_awaited()

    previous_log_level = logging.root.manager.disable
    logging.disable(logging.CRITICAL)
    try:
        with (patch.object(app, "bot", team_bot),
              patch.object(team_bot, "send_message", new=AsyncMock(
                  side_effect=RuntimeError("temporary Telegram outage")))):
            await app.on_join_req(team_request, SimpleNamespace(update_id=105))
            await asyncio.gather(*tuple(app._ADMIN_NOTIFICATION_BACKGROUND_TASKS))
    finally:
        logging.disable(previous_log_level)
    with db.session() as s, s.begin():
        failed_notice = s.query(db.AdminNotification).filter(
            db.AdminNotification.category.like("team_group_guard:%"),
            db.AdminNotification.status == "retry",
        ).one()
        failed_notice.next_attempt_at = datetime.now(timezone.utc) - timedelta(seconds=1)
        failed_notice_id = failed_notice.id
    with patch.object(app, "bot", team_bot):
        await app._retry_queued_admin_notifications()
    recovered_markup = team_bot.sent_messages[-1][2].get("reply_markup")
    assert recovered_markup is not None and any(
        button.callback_data and button.callback_data.startswith("team_guard:allow:")
        for row in recovered_markup.inline_keyboard for button in row
    ), "Retried group alert must retain its owner actions"
    with db.session() as s:
        notice = s.get(db.AdminNotification, failed_notice_id)
        assert notice.status == "sent", (
            f"The admin outbox did not recover the group alert: "
            f"{notice.status}: {notice.last_error}"
        )

    await group_guard.set_group(team_bot, -100456, 123)
    with (patch.object(app, "bot", team_bot),
          patch.object(app, "_enqueue_lead_ingest_durably", new=AsyncMock()) as leads,
          patch.object(app, "_accept_membership_event_durably", new=AsyncMock()) as members):
        await app.on_join_req(team_request, SimpleNamespace(update_id=103))
        await app.on_chat_member(team_member, SimpleNamespace(update_id=104))
        leads.assert_not_awaited()
        members.assert_not_awaited()

    fake_bot = SimpleNamespace(get_chat_member=AsyncMock(
        return_value=SimpleNamespace(status="left")))
    original_bot = app.bot
    app.bot = fake_bot
    try:
        with (patch.object(group_guard, "get_config", return_value={
                  "chat_id": -100123, "enabled": True}),
              patch.object(group_guard, "membership_state_sync", return_value={
                  "group_id": -100123, "observed_request_pending": False})):
            assert "не состоит" in await app._team_group_approval_note(456)
        with (patch.object(group_guard, "get_config", return_value={
                  "chat_id": -100123, "enabled": True}),
              patch.object(group_guard, "membership_state_sync", return_value={
                  "group_id": -100123, "observed_request_pending": True})):
            assert await app._team_group_approval_note(456) == ""
        fake_bot.get_chat_member.return_value = SimpleNamespace(
            status="restricted", is_member=False)
        with (patch.object(group_guard, "get_config", return_value={
                  "chat_id": -100123, "enabled": True}),
              patch.object(group_guard, "membership_state_sync", return_value={
                  "group_id": -100123, "observed_request_pending": False})):
            assert "не состоит" in await app._team_group_approval_note(456)
    finally:
        app.bot = original_bot


try:
    asyncio.run(checks())
    print("OK: team group routing, owner menu and approval note")
finally:
    db.engine.dispose()
    asyncio.run(db.async_engine.dispose())
    scratch.cleanup()
