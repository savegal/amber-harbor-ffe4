"""Focused security and UI checks for delegated team-lead access."""

from __future__ import annotations

import asyncio
import inspect
import json
import sys
from contextlib import ExitStack
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

from sqlalchemy import create_engine, select
from sqlalchemy.dialects import postgresql
from sqlalchemy.orm import sessionmaker
from sqlalchemy.schema import CreateTable

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from dataclasses import replace
import hub_features
# Exercise the original feature in this isolated process.
hub_features.HUB_FEATURES = replace(hub_features.HUB_FEATURES, teamleads=True)

import app
from admin_audit import add_admin_audit_tx, render_admin_audit_detail
from config import CFG
from db import (
    AdminAuditLog,
    AdminNotification,
    Base,
    Offer,
    TeamLeadPermission,
    TeamLeadRole,
    Worker,
    WorkerOfferLink,
    WorkerNotification,
)
from keyboards import kb_admin, kb_main, kb_offer_card
from teamlead_access import (
    ALL_PERMISSIONS,
    GROUP_PERMISSION_KEYS,
    OWNER_ONLY,
    PERMISSION_PRESETS,
    change_permission_selection,
    coherent_permission_selection,
    is_delegated_self_target,
    load_teamlead_access,
    permission_group_audit_details,
    required_permission_for_callback,
    required_permission_for_state,
)


OWNER_TG_ID = 9_900_001
TEAMLEAD_TG_ID = 9_900_002
BLOCKED_TG_ID = 9_900_003
INACTIVE_TG_ID = 9_900_004


def _buttons(markup) -> list[tuple[str, str]]:
    return [
        (str(button.text or ""), str(button.callback_data or ""))
        for row in getattr(markup, "inline_keyboard", [])
        for button in row
    ]


def _assert_callback_limits(markup) -> None:
    for label, callback in _buttons(markup):
        assert len(label.encode("utf-16-le")) // 2 <= 64, label
        assert len(callback.encode("utf-8")) <= 64, callback


class _FakeState:
    def __init__(self, raw_state: str | None, data: dict[str, object] | None = None):
        self.raw_state = raw_state
        self.data = dict(data or {})
        self.cleared = False

    async def get_state(self):
        return self.raw_state

    async def get_data(self):
        return dict(self.data)

    async def clear(self):
        self.raw_state = None
        self.data.clear()
        self.cleared = True


class _FakeCallback:
    def __init__(self, actor, callback_data: str):
        self.from_user = actor
        self.data = callback_data
        self.message = SimpleNamespace()
        self.answers: list[tuple[str | None, bool]] = []

    async def answer(self, text=None, *, show_alert=False, **_kwargs):
        self.answers.append((text, bool(show_alert)))


def main() -> int:
    assert len(ALL_PERMISSIONS) == 26
    assert set().union(*map(set, GROUP_PERMISSION_KEYS.values())) == set(ALL_PERMISSIONS)
    assert set(PERMISSION_PRESETS) == {"operations", "full", "readonly"}
    assert PERMISSION_PRESETS["full"][2] == ALL_PERMISSIONS
    assert "offers.leads_adjust" in ALL_PERMISSIONS
    assert app._teamlead_progress_bar(0, len(ALL_PERMISSIONS)) == "○" * 10
    assert app._teamlead_progress_bar(1, len(ALL_PERMISSIONS)).startswith("●")
    assert app._teamlead_progress_bar(len(ALL_PERMISSIONS) - 1, len(ALL_PERMISSIONS)).endswith("○")
    assert app._teamlead_progress_bar(len(ALL_PERMISSIONS), len(ALL_PERMISSIONS)) == "●" * 10

    # Dependencies must never produce an unusable draft: granting an action
    # adds its navigation right and removing navigation removes dependants.
    with_stop = coherent_permission_selection({"offers.stop"})
    assert with_stop == frozenset({"offers.stop", "offers.view"})
    assert coherent_permission_selection({"offers.create"}) == frozenset({
        "offers.create", "offers.view",
    })
    assert change_permission_selection(
        with_stop, "offers.view", enabled=False
    ) == frozenset()
    with_deduction = coherent_permission_selection({"deductions.manage"})
    assert {"deductions.manage", "finance.view", "workers.view"} <= with_deduction
    with_lead_correction = coherent_permission_selection({"offers.leads_adjust"})
    assert {
        "offers.leads_adjust", "offers.view", "workers.view", "finance.view",
    } <= with_lead_correction
    assert is_delegated_self_target(TEAMLEAD_TG_ID, TEAMLEAD_TG_ID)
    assert not is_delegated_self_target(TEAMLEAD_TG_ID, OWNER_TG_ID)
    rights_snapshot = permission_group_audit_details({
        "offers.stop", "payments.manage",
    })
    assert set(rights_snapshot) == {
        "rights_offers", "rights_workers", "rights_traffic",
        "rights_money", "rights_system",
    }
    assert "Остановка офферов" in rights_snapshot["rights_offers"]
    assert "Управление выплатами" in rights_snapshot["rights_money"]

    # The policy is fail-closed for new administrator callbacks and states.
    assert required_permission_for_callback("offer_stop_confirm:7") == "offers.stop"
    assert required_permission_for_callback("adm_worker_deduct_confirm:7") == "deductions.manage"
    assert required_permission_for_callback("adm_payment_detail_reject:7") == "payments.manage"
    assert required_permission_for_callback("lcc:7:8:abcdef0123456789") == "offers.leads_adjust"
    assert required_permission_for_callback("lcap:7:8:token") == "offers.leads_adjust"
    assert required_permission_for_callback("ca:project:7") == "channel_admins.view"
    assert required_permission_for_callback("adm_future_dangerous_action") == OWNER_ONLY
    assert required_permission_for_callback("tl:o:7") == OWNER_ONLY
    assert required_permission_for_callback("adm_wr:7:pg:3") == "workers.view"
    assert required_permission_for_callback("adm_soft_controls:7:pg:3") == OWNER_ONLY
    assert required_permission_for_callback("adm_link_perm_edit:7:ar:pg:3") == "links.manage"
    assert required_permission_for_state("AdminWorkerRateFlow:price") == "workers.rates"
    assert required_permission_for_state("AdminLeadCountCorrectionFlow:count") == "offers.leads_adjust"
    assert required_permission_for_state("AdminNotifierTokenFlow:token") == OWNER_ONLY
    assert required_permission_for_state("AdminFutureFlow:value") == OWNER_ONLY
    assert app._parse_approve_command_text("/approve 123") == (True, None)
    assert app._parse_approve_command_text("/approve@Test_bot 123") == (
        True, "Test_bot",
    )
    assert app._parse_approve_command_text("/approve@ 123") == (True, None)
    assert app._parse_approve_command_text("/APPROVE@Test_bot 123") == (False, None)
    assert app._parse_approve_command_text("/approve_bypass") == (False, None)
    assert app._teamlead_callback_target_worker_id(
        "adm_offer_rate_toggle:12:34:page:0"
    ) == (True, 34)
    assert app._teamlead_callback_target_worker_id("adm_worker_deduct:55") == (True, 55)
    assert app._teamlead_callback_target_worker_id("adm_worker_deduct:bad") == (True, None)
    assert app._teamlead_callback_target_worker_id("adm_workers:page:0") == (False, None)
    middleware_source = inspect.getsource(app._TeamLeadPermissionMiddleware)
    assert "_schedule_pending_teamlead_owner_notifications" in middleware_source
    assert "bind_teamlead_action_context" in middleware_source
    assert "reset_teamlead_action_context" in middleware_source
    assert "_teamlead_action_targets_self" in middleware_source
    assert "finally:" in middleware_source
    assert 'has_permission(m.from_user.id, "offers.edit")' in inspect.getsource(
        app.offer_edit_title_save
    )
    assert 'has_permission(m.from_user.id, "offers.edit")' in inspect.getsource(
        app.offer_edit_desc_save
    )

    # A command-like title remains form input unless it is the exact command
    # shape accepted by aiogram's Command("approve") filter. Keeping only the
    # moderation right must not bypass a revoked offer-edit right.
    original_is_owner = app.is_owner
    original_load_access = app.load_teamlead_access
    original_schedule_owner_notifications = (
        app._schedule_pending_teamlead_owner_notifications
    )
    original_get_bot_username = app._get_bot_username
    try:
        app.is_owner = lambda _tg_id: False
        app.load_teamlead_access = lambda _tg_id: SimpleNamespace(
            worker_id=17,
            tg_id=TEAMLEAD_TG_ID,
            permissions=frozenset({"workers.moderate"}),
        )

        async def _skip_owner_notifications():
            return None

        async def _test_bot_username():
            return "Test_bot"

        app._schedule_pending_teamlead_owner_notifications = _skip_owner_notifications
        app._get_bot_username = _test_bot_username

        async def _run_message_guard(text: str, raw_state: str | None):
            called = False

            async def _handler(_event, _data):
                nonlocal called
                called = True
                return "handled"

            event = app.Message(
                message_id=1,
                date=datetime.now(timezone.utc),
                chat=app.types.Chat(id=TEAMLEAD_TG_ID, type="private"),
                from_user=app.types.User(
                    id=TEAMLEAD_TG_ID,
                    is_bot=False,
                    first_name="Teamlead",
                ),
                text=text,
            )
            result = await app._TeamLeadPermissionMiddleware()(
                _handler,
                event,
                {"state": _FakeState(raw_state)},
            )
            return called, result

        bypass_called, bypass_result = asyncio.run(_run_message_guard(
            "/approve_bypass",
            app.EditOffer.title.state,
        ))
        assert not bypass_called and bypass_result is None
        command_called, command_result = asyncio.run(_run_message_guard(
            "/approve 123456",
            None,
        ))
        assert command_called and command_result == "handled"
        mentioned_called, mentioned_result = asyncio.run(_run_message_guard(
            "/approve@test_BOT 123456",
            app.EditOffer.title.state,
        ))
        assert mentioned_called and mentioned_result == "handled"
        wrong_mention_called, wrong_mention_result = asyncio.run(_run_message_guard(
            "/approve@other_bot 123456",
            app.EditOffer.title.state,
        ))
        assert not wrong_mention_called and wrong_mention_result is None
        uppercase_called, uppercase_result = asyncio.run(_run_message_guard(
            "/APPROVE@Test_bot 123456",
            app.EditOffer.title.state,
        ))
        assert not uppercase_called and uppercase_result is None
    finally:
        app.is_owner = original_is_owner
        app.load_teamlead_access = original_load_access
        app._schedule_pending_teamlead_owner_notifications = (
            original_schedule_owner_notifications
        )
        app._get_bot_username = original_get_bot_username

    original_has_permission = app.has_permission
    try:
        app.has_permission = lambda _tg_id, permission: permission == "offers.stop"
        tokens = app.bind_teamlead_action_context(TEAMLEAD_TG_ID, "offers.stop")
        try:
            assert app.is_admin(TEAMLEAD_TG_ID)
        finally:
            app.reset_teamlead_action_context(tokens)
        tokens = app.bind_teamlead_action_context(TEAMLEAD_TG_ID, "offers.delete")
        try:
            assert not app.is_admin(TEAMLEAD_TG_ID)
        finally:
            app.reset_teamlead_action_context(tokens)
    finally:
        app.has_permission = original_has_permission

    original_is_owner = app.is_owner
    original_load_access = app.load_teamlead_access
    try:
        app.is_owner = lambda _tg_id: False
        app.load_teamlead_access = lambda _tg_id: SimpleNamespace(worker_id=17)
        assert app._without_delegated_self(TEAMLEAD_TG_ID, {16, 17, 18}) == {16, 18}
        assert app._teamlead_self_management_denied(
            TEAMLEAD_TG_ID,
            SimpleNamespace(tg_id=TEAMLEAD_TG_ID),
        )
        app.is_owner = lambda _tg_id: True
        assert not app._teamlead_self_management_denied(
            OWNER_TG_ID,
            SimpleNamespace(tg_id=OWNER_TG_ID),
        )
    finally:
        app.is_owner = original_is_owner
        app.load_teamlead_access = original_load_access

    # Sensitive entry points and every delegated mutation discovered during
    # the role audit keep their server-side guard and journal coverage.
    assert "is_owner(m.from_user.id)" in inspect.getsource(app.cmd_tick)
    assert "add_admin_audit_tx(" in inspect.getsource(app.adm_worker_lead_notifier_mode)
    new_link_source = inspect.getsource(app.adm_offer_newlink)
    assert "add_admin_audit_tx(" in new_link_source
    assert 'has_permission(c.from_user.id, "links.manage")' in new_link_source
    assert 'has_permission(c.from_user.id, "offers.stop")' in inspect.getsource(
        app.cb_offer_stop_confirm
    )
    broadcast_source = inspect.getsource(app._execute_broadcast_locked)
    assert 'has_permission(delegated_actor_tg_id, "broadcast.send")' in broadcast_source
    assert "broadcast_stopped_access_revoked" in broadcast_source
    review_source = inspect.getsource(app.teamlead_editor_save)
    apply_source = inspect.getsource(app.teamlead_editor_apply)
    revoke_source = inspect.getsource(app.teamlead_revoke_apply)
    assert "_teamlead_editor_review_view" in review_source
    for source in (apply_source, revoke_source):
        assert "is_owner(c.from_user.id)" in source
        assert ".with_for_update()" in source
        assert "add_admin_audit_tx(" in source
        assert "TeamLeadPermission" in source
        assert "teamlead_permission_audit_details" in source

    # A filtered panel contains only explicitly granted functions. Owner-only
    # token, artwork and data-removal controls never appear for a team lead.
    delegated_permissions = frozenset({
        "offers.view", "offers.stop", "workers.view", "stats.global", "audit.view",
    })
    delegated_buttons = _buttons(kb_admin(permissions=delegated_permissions))
    delegated_callbacks = {callback for _label, callback in delegated_buttons}
    assert {"adm_offers", "adm_workers", "adm_global", "alog:all:0:a"} <= delegated_callbacks
    assert "adm_create_offer" not in delegated_callbacks
    assert "adm_payments:page:0" not in delegated_callbacks
    assert "adm_notifier" not in delegated_callbacks
    assert "adm_images" not in delegated_callbacks
    assert "adm_memory" not in delegated_callbacks
    assert ("◇ Панель тимлида", "admin") in _buttons(
        kb_main(True, admin_label="◇ Панель тимлида")
    )
    _assert_callback_limits(kb_admin(permissions=ALL_PERMISSIONS))
    _assert_callback_limits(kb_offer_card(7, show_admin_stats=True, show_stop=False))
    assert "offer_stop:7" not in {
        callback for _label, callback in _buttons(
            kb_offer_card(7, show_admin_stats=True, show_stop=False)
        )
    }

    # Every delegated dashboard callback either has an explicit permission or
    # is harmless root navigation. This protects future keyboard refactors.
    for _label, callback in _buttons(kb_admin(permissions=ALL_PERMISSIONS)):
        if callback in {"admin:refresh", "menu"}:
            continue
        assert required_permission_for_callback(callback) not in {None, OWNER_ONLY}, callback

    role_ddl = str(CreateTable(TeamLeadRole.__table__).compile(
        dialect=postgresql.dialect()
    ))
    permission_ddl = str(CreateTable(TeamLeadPermission.__table__).compile(
        dialect=postgresql.dialect()
    ))
    assert "team_lead_roles" in role_ddl
    assert "team_lead_permissions" in permission_ddl
    assert "ON DELETE CASCADE" in permission_ddl

    original_admin_ids = list(CFG.ADMIN_IDS)
    CFG.ADMIN_IDS = [OWNER_TG_ID]
    try:
        with TemporaryDirectory(prefix="teamlead_access_") as temp_dir, ExitStack() as cleanup:
            engine = create_engine(
                f"sqlite:///{Path(temp_dir) / 'teamlead.sqlite3'}",
                future=True,
            )
            cleanup.callback(engine.dispose)
            Session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
            Base.metadata.create_all(engine)

            with Session.begin() as db_session:
                owner = Worker(
                    tg_id=OWNER_TG_ID,
                    username="owner",
                    display_name="Власник",
                    is_approved=True,
                )
                teamlead = Worker(
                    tg_id=TEAMLEAD_TG_ID,
                    username="teamlead",
                    display_name="Тестовий тимлід",
                    is_approved=True,
                )
                blocked = Worker(
                    tg_id=BLOCKED_TG_ID,
                    username="blocked_teamlead",
                    display_name="Заблокований тимлід",
                    is_approved=True,
                    is_blocked=True,
                )
                inactive = Worker(
                    tg_id=INACTIVE_TG_ID,
                    username="inactive_teamlead",
                    display_name="Колишній тимлід",
                    is_approved=True,
                )
                candidate = Worker(
                    tg_id=9_900_005,
                    username="new_teamlead",
                    display_name="Новий тимлід",
                    is_approved=True,
                )
                db_session.add_all((owner, teamlead, blocked, inactive, candidate))
                db_session.flush()
                for worker, active in ((teamlead, True), (blocked, True), (inactive, False)):
                    db_session.add(TeamLeadRole(
                        worker_id=int(worker.id),
                        is_active=active,
                        revision=1,
                        appointed_by_tg_id=OWNER_TG_ID,
                        updated_by_tg_id=OWNER_TG_ID,
                    ))
                db_session.flush()
                for worker in (teamlead, blocked, inactive):
                    db_session.add(TeamLeadPermission(
                        worker_id=int(worker.id),
                        permission_key="offers.stop",
                    ))

            with Session() as db_session:
                access = load_teamlead_access(TEAMLEAD_TG_ID, db_session=db_session)
                assert access is not None
                assert access.permissions == frozenset({"offers.stop"})
                assert access.revision == 1
                assert load_teamlead_access(OWNER_TG_ID, db_session=db_session) is None
                assert load_teamlead_access(BLOCKED_TG_ID, db_session=db_session) is None
                assert load_teamlead_access(INACTIVE_TG_ID, db_session=db_session) is None

            # A whole-offer subscriber decision can unblock the teamlead's own
            # payout even if the individual corrected event belongs to someone else.
            with Session.begin() as db_session:
                db_session.add(TeamLeadPermission(
                    worker_id=int(teamlead.id), permission_key="offers.leads_adjust"
                ))
                own_offer = Offer(
                    title="Teamlead subscriber offer", channel_id=-990001,
                    description="Access regression", billing_basis="subscriber",
                    join_mode="direct", is_open=False,
                    finalization_status="review_required",
                )
                unrelated_offer = Offer(
                    title="Unrelated subscriber offer", channel_id=-990002,
                    description="Access regression", billing_basis="subscriber",
                    join_mode="direct", is_open=False,
                    finalization_status="review_required",
                )
                db_session.add_all((own_offer, unrelated_offer))
                db_session.flush()
                db_session.add(WorkerOfferLink(
                    worker_id=int(teamlead.id), offer_id=int(own_offer.id),
                    invite_link="https://t.me/+teamlead-access-test",
                    link_name="Teamlead source", expected_join_mode="direct",
                ))
            with Session() as db_session:
                try:
                    app._assert_subscriber_offer_financial_decision_allowed_tx(
                        db_session, TEAMLEAD_TG_ID, int(own_offer.id)
                    )
                except ValueError as exc:
                    assert "Тимлид не может" in str(exc)
                else:
                    raise AssertionError("Teamlead approved their own subscriber offer")
                app._assert_subscriber_offer_financial_decision_allowed_tx(
                    db_session, TEAMLEAD_TG_ID, int(unrelated_offer.id)
                )
                app._assert_subscriber_offer_financial_decision_allowed_tx(
                    db_session, OWNER_TG_ID, int(own_offer.id)
                )
            original_session_factory = app.session
            app.session = Session
            try:
                try:
                    app._subscriber_refinalize_sync(
                        int(own_offer.id), force_exclude_unresolved=True,
                        actor=SimpleNamespace(id=TEAMLEAD_TG_ID),
                    )
                except ValueError as exc:
                    assert "Тимлид не может" in str(exc)
                else:
                    raise AssertionError("Teamlead refinalized their own subscriber offer")
            finally:
                app.session = original_session_factory

            # Execute the real first-appointment handler. This specifically
            # guards the parent-role/permission FK ordering that source-code
            # assertions and updates of an existing role cannot detect.
            appointment_state = _FakeState(
                app.TeamLeadEditorFlow.configuring.state,
                {
                    "teamlead_worker_id": int(candidate.id),
                    "teamlead_base_revision": 0,
                    "teamlead_source_page": 0,
                    "teamlead_permissions": ["offers.view", "offers.stop"],
                },
            )
            appointment_callback = _FakeCallback(
                SimpleNamespace(
                    id=OWNER_TG_ID,
                    username="owner",
                    full_name="Власник",
                ),
                f"tl:apply:{int(candidate.id)}",
            )
            original_session_factory = app.session
            original_return_to_card = app._return_owner_to_worker_card
            original_schedule_delivery = app._schedule_worker_notification_delivery
            scheduled_notification_ids: list[int] = []

            async def _skip_return_to_card(*_args, **_kwargs):
                return None

            def _remember_delivery(notification_ids, **_kwargs):
                scheduled_notification_ids.extend(int(value) for value in notification_ids)

            try:
                app.session = Session
                app._return_owner_to_worker_card = _skip_return_to_card
                app._schedule_worker_notification_delivery = _remember_delivery
                asyncio.run(app.teamlead_editor_apply(
                    appointment_callback,
                    appointment_state,
                ))
            finally:
                app.session = original_session_factory
                app._return_owner_to_worker_card = original_return_to_card
                app._schedule_worker_notification_delivery = original_schedule_delivery

            assert appointment_state.cleared
            assert appointment_callback.answers[-1] == (
                "✓ Роль и права сохранены", True,
            )
            assert len(scheduled_notification_ids) == 1
            with Session() as db_session:
                appointed_role = db_session.get(TeamLeadRole, int(candidate.id))
                assert appointed_role is not None and appointed_role.is_active
                assert appointed_role.revision == 1
                assert set(db_session.scalars(select(
                    TeamLeadPermission.permission_key
                ).where(
                    TeamLeadPermission.worker_id == int(candidate.id)
                )).all()) == {"offers.view", "offers.stop"}
                appointment_log = db_session.scalar(select(AdminAuditLog).where(
                    AdminAuditLog.action_key == "teamlead_appointed",
                    AdminAuditLog.target_id == int(candidate.id),
                ))
                assert appointment_log is not None
                appointment_notice = db_session.get(
                    WorkerNotification, scheduled_notification_ids[0]
                )
                assert appointment_notice is not None
                assert appointment_notice.category == (
                    f"teamlead_access:{int(candidate.id)}:1"
                )
                candidate_access = load_teamlead_access(
                    int(candidate.tg_id), db_session=db_session
                )
                assert candidate_access is not None
                assert candidate_access.permissions == frozenset({
                    "offers.view", "offers.stop",
                })

            actor = SimpleNamespace(
                id=TEAMLEAD_TG_ID,
                username="teamlead",
                full_name="Тестовий тимлід",
            )
            with Session.begin() as db_session:
                record = add_admin_audit_tx(
                    db_session,
                    actor,
                    category="offers",
                    action_key="test_teamlead_stop",
                    summary="Зупинив тестовий офер",
                    target_type="Офер",
                    target_id=77,
                    target_label="Тестовий офер",
                    details={"status": "Закрито"},
                )
                record_id = int(record.id)

            with Session() as db_session:
                stored = db_session.get(AdminAuditLog, record_id)
                assert stored is not None
                details = json.loads(stored.details_json)
                assert details["actor_role"] == "Тимлид"
                assert "Роль на момент действия:</b> Тимлид" in render_admin_audit_detail(stored)
                notices = list(db_session.scalars(select(AdminNotification)).all())
                assert len(notices) == 1
                assert notices[0].tg_id == OWNER_TG_ID
                assert notices[0].category == f"teamlead_audit:{record_id}"
                assert "Действие тимлида" in notices[0].text
                assert "Тестовий офер" in notices[0].text

            # A long-running delegated action keeps the role snapshot captured
            # at its start even if the owner revokes the role before it ends.
            with Session.begin() as db_session:
                role = db_session.scalar(
                    select(TeamLeadRole).where(
                        TeamLeadRole.worker_id == int(access.worker_id)
                    )
                )
                role.is_active = False
                stale_access_notice = WorkerNotification(
                    worker_id=int(access.worker_id),
                    tg_id=TEAMLEAD_TG_ID,
                    category=f"teamlead_access:{int(access.worker_id)}:1",
                    text="stale appointment",
                )
                current_revoke_notice = WorkerNotification(
                    worker_id=int(access.worker_id),
                    tg_id=TEAMLEAD_TG_ID,
                    category=f"teamlead_revoked:{int(access.worker_id)}:1",
                    text="current revocation",
                )
                db_session.add_all((stale_access_notice, current_revoke_notice))
                db_session.flush()
                stale_access_notice_id = int(stale_access_notice.id)
                current_revoke_notice_id = int(current_revoke_notice.id)

            class _FakeBot:
                def __init__(self):
                    self.sent: list[tuple[int, str]] = []

                async def send_message(self, tg_id, text, **_kwargs):
                    self.sent.append((int(tg_id), str(text)))

            fake_bot = _FakeBot()
            original_session_factory = app.session
            original_bot = app.bot
            try:
                app.session = Session
                app.bot = fake_bot

                async def _deliver_role_notices() -> None:
                    assert not await app._deliver_worker_notification(stale_access_notice_id)
                    assert await app._deliver_worker_notification(current_revoke_notice_id)

                asyncio.run(_deliver_role_notices())
            finally:
                app.session = original_session_factory
                app.bot = original_bot
                assert fake_bot.sent == [(TEAMLEAD_TG_ID, "Офферы и статистика\n\ncurrent revocation")]
            with Session() as db_session:
                assert db_session.get(
                    WorkerNotification, stale_access_notice_id
                ).status == "superseded"
                assert db_session.get(
                    WorkerNotification, current_revoke_notice_id
                ).status == "sent"
            context_tokens = app.bind_teamlead_action_context(
                TEAMLEAD_TG_ID, "broadcast.send"
            )
            try:
                with Session.begin() as db_session:
                    completed_after_revoke = add_admin_audit_tx(
                        db_session,
                        actor,
                        category="system",
                        action_key="test_teamlead_broadcast_completed",
                        summary="Завершив тестове розсилання",
                    )
                    completed_after_revoke_id = int(completed_after_revoke.id)
            finally:
                app.reset_teamlead_action_context(context_tokens)
            with Session() as db_session:
                completed_after_revoke = db_session.get(
                    AdminAuditLog, completed_after_revoke_id
                )
                assert json.loads(completed_after_revoke.details_json)["actor_role"] == "Тимлид"
                assert len(list(db_session.scalars(select(AdminNotification)).all())) == 2

            # Owner changes are still journalled, but do not notify the owner
            # about their own action through the team-lead outbox.
            with Session.begin() as db_session:
                add_admin_audit_tx(
                    db_session,
                    SimpleNamespace(id=OWNER_TG_ID, username="owner", full_name="Власник"),
                    category="settings",
                    action_key="owner_test",
                    summary="Змінив налаштування",
                )
            with Session() as db_session:
                assert len(list(db_session.scalars(select(AdminNotification)).all())) == 2

        snapshot = {
            "worker_id": 77,
            "tg_id": TEAMLEAD_TG_ID,
            "name": "Тестовий тимлід",
            "is_active": True,
            "permissions": ["offers.view"],
        }
        overview_text, overview_markup = app._teamlead_editor_overview(
            snapshot,
            PERMISSION_PRESETS["operations"][2],
            source_page=2,
        )
        assert "Шаблон изменяет только черновик" in overview_text
        assert app.BRAND_HEADER in overview_text
        assert "Шаг *1 из 3*" in overview_text
        assert "●" in overview_text and "○" in overview_text
        assert "Изменения в черновике" in overview_text
        assert "не может изменять собственные" in overview_text
        assert "Все завершённые изменения тимлида" in overview_text
        assert any(callback.startswith("tl:save:77") for _label, callback in _buttons(overview_markup))
        assert any(callback.startswith("tl:c:77") for _label, callback in _buttons(overview_markup))
        group_view = app._teamlead_editor_group_view(
            snapshot,
            frozenset({"offers.view", "offers.stop"}),
            "offers",
        )
        assert group_view is not None
        assert app.BRAND_HEADER in group_view[0]
        assert "Шаг *2 из 3*" in group_view[0]
        assert "✓ *Остановка офферов*" in group_view[0]
        assert "⊘ *Удаление офферов*" in group_view[0]
        review_text, review_markup = app._teamlead_editor_review_view(
            snapshot,
            frozenset({"offers.view", "offers.stop"}),
        )
        assert "Итоговая матрица" in review_text
        assert app.BRAND_HEADER in review_text
        assert "Шаг *3 из 3*" in review_text
        assert "• ✓ Остановка офферов" in review_text
        assert "• ⊘ Удаление офферов" in review_text
        assert len(review_text.encode("utf-16-le")) // 2 <= 4096
        assert any(callback == "tl:apply:77" for _label, callback in _buttons(review_markup))
        unchanged_text, unchanged_markup = app._teamlead_editor_review_view(
            snapshot,
            frozenset({"offers.view"}),
        )
        assert "уже совпадают" in unchanged_text
        assert not any(callback.startswith("tl:apply:") for _label, callback in _buttons(unchanged_markup))
        revoke_text, revoke_markup = app._teamlead_revoke_view({
            **snapshot,
            "revision": 4,
        })
        assert app.BRAND_HEADER in revoke_text
        assert "Отзыв роли тимлида" in revoke_text
        assert "не удаляются" in revoke_text
        assert any(callback == "tl:xa:77:4" for _label, callback in _buttons(revoke_markup))
        access_notice = app._teamlead_access_notification_text(
            frozenset({"offers.view", "offers.stop"}),
            was_active=False,
        )
        assert app.BRAND_HEADER in access_notice
        assert "Ты назначен тимлидом" in access_notice
        assert "Доступны разделы" in access_notice
        assert len(access_notice.encode("utf-16-le")) // 2 <= 4096
        revoked_notice = app._teamlead_revoked_notification_text()
        assert app.BRAND_HEADER in revoked_notice
        assert "Обычный профиль траффера" in revoked_notice
        original_offer_state = app._main_menu_offer_state
        original_is_owner = app.is_owner
        original_load_access = app.load_teamlead_access
        try:
            app._main_menu_offer_state = lambda: (2, None)
            app.is_owner = lambda _tg_id: False
            app.load_teamlead_access = lambda tg_id: SimpleNamespace(
                tg_id=int(tg_id),
                permissions=frozenset({"offers.view", "stats.global"}),
            )
            main_text, main_markup = app._main_menu_view(SimpleNamespace(
                tg_id=TEAMLEAD_TG_ID,
                display_name="Тестовий тимлід",
                username="teamlead",
            ))
            assert f"◇ Роль: *тимлид* · доступ *2/{len(ALL_PERMISSIONS)}*" in main_text
            assert any(
                label == "◇ Панель тимлида" and callback == "admin"
                for label, callback in _buttons(main_markup)
            )
        finally:
            app._main_menu_offer_state = original_offer_state
            app.is_owner = original_is_owner
            app.load_teamlead_access = original_load_access
        _assert_callback_limits(overview_markup)
        _assert_callback_limits(group_view[1])
        _assert_callback_limits(review_markup)
        _assert_callback_limits(revoke_markup)
    finally:
        CFG.ADMIN_IDS = original_admin_ids

    # Appointment and revocation are owner-only, revision-protected,
    # transactional, audited and backed by durable worker notices.
    for handler in (app.teamlead_editor_apply, app.teamlead_revoke_apply):
        source = inspect.getsource(handler)
        assert "is_owner(" in source
        assert "with_for_update()" in source
        assert "add_admin_audit_tx(" in source
        assert "_queue_worker_notification_id_tx(" in source
        assert "s.commit()" in source

    assert "team_lead_permissions" in app._WIPE_DATA_TABLES
    assert "team_lead_roles" in app._WIPE_DATA_TABLES
    assert app._WIPE_DATA_TABLES.index("team_lead_permissions") < app._WIPE_DATA_TABLES.index("team_lead_roles")
    assert app._WIPE_DATA_TABLES.index("team_lead_roles") < app._WIPE_DATA_TABLES.index("workers")

    print("Team-lead access checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
