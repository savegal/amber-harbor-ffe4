"""End-to-end regressions for offer creation and worker moderation actions."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace

from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import sessionmaker


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app
from db import (
    AdminAuditLog, Base, Offer, OfferCustomerRateRevision, Worker,
    WorkerNotification,
)
from teamlead_access import required_permission_for_callback


class FakeState:
    def __init__(self, data: dict | None = None, current_state=None):
        self.data = dict(data or {})
        self.current_state = current_state

    async def clear(self):
        self.data.clear()
        self.current_state = None

    async def get_data(self):
        return dict(self.data)

    async def update_data(self, **values):
        self.data.update(values)

    async def set_state(self, value):
        self.current_state = value

    async def get_state(self):
        value = self.current_state
        return getattr(value, "state", value)


class FakeMessage:
    def __init__(self, user_id: int, text: str = ""):
        self.from_user = type(
            "FakeUser",
            (),
            {"id": user_id, "username": "admin", "full_name": "Admin"},
        )()
        self.text = text
        self.photo = []
        self.bot = object()
        self.chat_shared = None
        self.forward_origin = None
        self.forward_from_chat = None
        self.chat = type("FakeChat", (), {"id": user_id, "type": "private"})()
        self.message_id = 100
        self.rendered: list[tuple[str, dict]] = []

    async def edit_text(self, text: str, **kwargs):
        self.text = text
        self.rendered.append((str(text), kwargs))

    async def answer(self, text: str, **kwargs):
        self.rendered.append((str(text), kwargs))

    async def answer_photo(self, photo, **kwargs):
        self.rendered.append((str(kwargs.get("caption", "")), {"photo": photo}))


class FakeCallback:
    def __init__(self, user_id: int, data: str, message: FakeMessage | None = None):
        self.data = data
        self.from_user = type(
            "FakeUser",
            (),
            {"id": user_id, "username": "admin", "full_name": "Admin"},
        )()
        self.message = message or FakeMessage(user_id)
        self.bot = object()
        self.answers: list[tuple[tuple, dict]] = []
        self.id = f"callback-{data}"

    async def answer(self, *args, **kwargs):
        self.answers.append((args, kwargs))


async def check_full_offer_copy(Session, admin_id):
    with Session.begin() as s:
        source = Offer(
            title="Полная копия <проект>", channel_id=-1009900, description="Условия копии",
            price_uah=1234, customer_rate_cents=2050, billing_basis="subscriber", join_mode="direct",
            is_open=False, image_file_id="photo-source", image_visible=True,
            lead_notification_threshold=321, lead_notification_action="stop", lead_notification_reached_count=321,
        )
        s.add(source)
        s.flush()
        source_id = source.id

    state = FakeState()
    menu = FakeCallback(admin_id, "adm_create_offer")
    await app.adm_create_offer(menu, state)
    buttons = [button for row in menu.message.rendered[-1][1]["reply_markup"].inline_keyboard for button in row]
    routes = {button.callback_data for button in buttons}
    copy_route = f"adm_create_offer_copy:{source_id}"
    assert {"adm_create_offer_new", copy_route} <= routes
    assert required_permission_for_callback(copy_route) == "offers.create"
    assert "&lt;проект&gt;" in menu.message.rendered[-1][0]

    await app.adm_create_offer_new(FakeCallback(admin_id, "adm_create_offer_new"), state)
    assert state.current_state == app.CreateOffer.title
    await app.adm_create_offer(menu, state)
    await app.adm_create_offer_copy(FakeCallback(admin_id, copy_route), state)
    assert state.current_state == app.CreateOffer.channel and "channel" not in state.data
    assert "customer_price" not in app._offer_copy_source(owner_view=False, source_id=source_id)
    assert "lead_notification_reached_count" not in state.data

    first_channel = FakeMessage(admin_id, "-1009901")
    await app.adm_set_channel(first_channel, state)
    assert state.current_state == app.CreateOffer.preview
    preview, options = first_channel.rendered[-1]
    assert "Audit channel" in preview and "-1009901" in preview and "Цена заказчика" in preview
    assert any(output.get("photo") == "photo-source" for _, output in first_channel.rendered)
    change = next(button.callback_data for row in options["reply_markup"].inline_keyboard for button in row
                  if button.text == "↻ Изменить канал")
    assert required_permission_for_callback(change) == "offers.create"
    await app.adm_create_offer_copy_channel(FakeCallback(admin_id, change, first_channel), state)
    assert state.current_state == app.CreateOffer.channel and state.data["channel"] is None
    chosen_channel = FakeMessage(admin_id, "-1009902")
    await app.adm_set_channel(chosen_channel, state)
    snapshot = await state.get_data()
    assert snapshot["offer_preview_id"] != change.rsplit(":", 1)[1]
    copy_token = snapshot["create_token"]
    with Session() as s:
        assert s.scalar(select(Offer).where(Offer.create_token == copy_token)) is None

    callback = FakeCallback(admin_id, f"adm_offer_confirm_create:{snapshot['offer_preview_id']}", chosen_channel)
    await app.cb_hub_offer_preview(callback, state)
    callback.data = f"adm_offer_confirm_multiple:{snapshot['offer_preview_id']}"
    await app.cb_hub_offer_preview(callback, state)
    with Session() as s:
        created = s.scalar(select(Offer).where(Offer.create_token == copy_token))
        original = s.get(Offer, source_id)
        assert created.is_open and created.channel_id == -1009902 and original.channel_id == -1009900
        for field in ("title", "description", "price_uah", "customer_rate_cents", "billing_basis", "join_mode",
                      "image_file_id", "image_visible", "lead_notification_threshold", "lead_notification_action"):
            assert getattr(created, field) == getattr(original, field), field
        assert created.lead_notification_reached_count is None
        assert not created.owner_approval_pending and not created.auto_start_queued


def main() -> int:
    admin_id = 99001
    with TemporaryDirectory(prefix="offer_creation_approval_") as temp_dir:
        engine = create_engine(
            f"sqlite:///{Path(temp_dir) / 'critical_actions.sqlite3'}",
            future=True,
        )
        Session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
        Base.metadata.create_all(engine)

        with Session.begin() as s:
            admin_worker = Worker(
                tg_id=admin_id,
                username="admin",
                display_name="Admin",
                is_approved=False,
                is_blocked=True,
                rejected_at=datetime.now(timezone.utc),
                last_started_bot_username="audit_bot",
                last_started_at=datetime.now(timezone.utc),
            )
            started_worker = Worker(
                tg_id=99101,
                username="started",
                display_name="Started Traffer",
                is_approved=True,
                last_started_bot_username="audit_bot",
                last_started_at=datetime.now(timezone.utc),
            )
            other_bot_worker = Worker(
                tg_id=99102,
                username="other_bot",
                display_name="Other Bot Traffer",
                is_approved=True,
                last_started_bot_username="another_bot",
                last_started_at=datetime.now(timezone.utc),
            )
            pending_standard = Worker(
                tg_id=99103,
                display_name="Pending Standard",
                is_approved=False,
                is_blocked=False,
                fixed_price_uah=999,
            )
            pending_personal = Worker(
                tg_id=99104,
                display_name="Pending Personal",
                is_approved=False,
                is_blocked=False,
            )
            pending_reject = Worker(
                tg_id=99105,
                display_name="Pending Reject",
                is_approved=False,
                is_blocked=False,
            )
            s.add_all([
                admin_worker,
                started_worker,
                other_bot_worker,
                pending_standard,
                pending_personal,
                pending_reject,
            ])

        original_session = app.session
        original_admin_ids = list(app.CFG.ADMIN_IDS)
        original_is_admin = app.is_admin
        original_validate_channel = app._validate_offer_channel_id_for_creation
        original_get_bot_username = app._get_bot_username
        original_schedule_notifications = app._schedule_worker_notification_delivery
        original_schedule_admin_notifications = app._schedule_admin_notification_delivery
        original_deliver_notification = app._deliver_worker_notification
        original_refresh_approvals = app._refresh_admin_approvals_after_action
        original_reset_panel = app.reset_panel
        original_edit_panel = app.edit_panel
        scheduled_notification_ids: list[int] = []
        validated_channel_candidates: list[int] = []

        async def validate_channel(_bot, raw_channel):
            validated_channel_candidates.append(int(raw_channel))
            return True, int(raw_channel), "Audit channel"

        async def get_bot_username():
            return "audit_bot"

        def schedule_notifications(notification_ids, **_kwargs):
            scheduled_notification_ids.extend(int(value) for value in notification_ids)

        async def deliver_notification(*_args, **_kwargs):
            return True

        async def refresh_approvals(*_args, **_kwargs):
            return True

        async def reset_panel(*_args, **_kwargs):
            return None

        async def capture_panel(_bot, _worker, text, reply_markup=None, parse_mode="Markdown", message=None, **_kwargs):
            # These cases isolate creation/moderation from Telegram transport.
            # Native Rich transport is covered by check_rich_interface.py.
            if message is not None:
                await message.edit_text(str(text), reply_markup=reply_markup, parse_mode=parse_mode)

        try:
            app.CFG.ADMIN_IDS = [admin_id]
            app.session = lambda: Session()
            app.is_admin = lambda tg_id: int(tg_id) == admin_id
            app._validate_offer_channel_id_for_creation = validate_channel
            app._get_bot_username = get_bot_username
            app._schedule_worker_notification_delivery = schedule_notifications
            app._schedule_admin_notification_delivery = lambda *_args, **_kwargs: None
            app._deliver_worker_notification = deliver_notification
            app._refresh_admin_approvals_after_action = refresh_approvals
            app.reset_panel = reset_panel
            app.edit_panel = capture_panel

            # The channel step supports Telegram's native picker, a forwarded
            # channel post, and the original numeric-ID fallback. Every path
            # still reaches the same authoritative validator.
            picker = app.kb_offer_channel_request(731)
            picker_button = picker.keyboard[0][0]
            assert picker_button.request_chat is not None
            assert picker_button.request_chat.request_id == 731
            assert picker_button.request_chat.chat_is_channel is True
            assert picker_button.request_chat.user_administrator_rights.can_invite_users is True
            assert picker_button.request_chat.bot_administrator_rights.can_invite_users is True

            title_state = FakeState({}, app.CreateOffer.title)
            title_message = FakeMessage(admin_id, "Picker test")
            asyncio.run(app.adm_set_title(title_message, title_state))
            assert title_state.current_state == app.CreateOffer.channel
            request_id = int(title_state.data["offer_channel_request_id"])
            assert 1 <= request_id <= 2_147_483_647
            assert title_message.rendered[-1][1]["reply_markup"].keyboard[0][0].request_chat.request_id == request_id

            native_state = FakeState(
                {"title": "Native", "offer_channel_request_id": 801},
                app.CreateOffer.channel,
            )
            native_message = FakeMessage(admin_id)
            native_message.chat_shared = SimpleNamespace(request_id=801, chat_id=-1008101)
            asyncio.run(app.adm_set_channel(native_message, native_state))
            assert native_state.data["channel"] == -1008101
            assert native_state.data["offer_channel_request_id"] is None
            assert native_state.current_state == app.CreateOffer.billing_basis

            forwarded_state = FakeState(
                {"title": "Forwarded", "offer_channel_request_id": 802},
                app.CreateOffer.channel,
            )
            forwarded_message = FakeMessage(admin_id)
            forwarded_message.forward_origin = SimpleNamespace(
                type="channel",
                chat=SimpleNamespace(id=-1008102, title="Forwarded channel"),
            )
            asyncio.run(app.adm_set_channel(forwarded_message, forwarded_state))
            assert forwarded_state.data["channel"] == -1008102
            assert forwarded_state.current_state == app.CreateOffer.billing_basis

            manual_state = FakeState(
                {"title": "Manual", "offer_channel_request_id": 803},
                app.CreateOffer.channel,
            )
            asyncio.run(app.adm_set_channel(FakeMessage(admin_id, "-1008103"), manual_state))
            assert manual_state.data["channel"] == -1008103
            assert manual_state.current_state == app.CreateOffer.billing_basis
            assert validated_channel_candidates[:3] == [-1008101, -1008102, -1008103]

            # A ChatShared service message is tied to one keyboard request.
            # Rejecting an old request prevents a delayed tap from replacing
            # the channel in a newer offer draft.
            stale_state = FakeState(
                {"title": "Stale", "offer_channel_request_id": 901},
                app.CreateOffer.channel,
            )
            stale_message = FakeMessage(admin_id)
            stale_message.chat_shared = SimpleNamespace(request_id=900, chat_id=-1008999)
            asyncio.run(app.adm_set_channel(stale_message, stale_state))
            assert stale_state.current_state == app.CreateOffer.channel
            assert "устаревшему шагу" in stale_message.rendered[-1][0]
            assert -1008999 not in validated_channel_candidates

            copied_state = FakeState(
                {"title": "Copied", "offer_channel_request_id": 902},
                app.CreateOffer.channel,
            )
            copied_message = FakeMessage(admin_id)
            copied_message.photo = [SimpleNamespace(file_id="copied-photo")]
            asyncio.run(app.adm_set_channel(copied_message, copied_state))
            assert copied_state.current_state == app.CreateOffer.channel
            assert "Скопированный текст" in copied_message.rendered[-1][0]

            cancel_state = FakeState(
                {"title": "Cancel", "offer_channel_request_id": 903},
                app.CreateOffer.channel,
            )
            cancel_message = FakeMessage(admin_id, app.OFFER_CHANNEL_CANCEL_TEXT)
            asyncio.run(app.adm_set_channel(cancel_message, cancel_state))
            assert cancel_state.data == {}
            assert cancel_state.current_state is None
            keys = cancel_message.rendered[0][1]["reply_markup"].keyboard
            assert [button.text for row in keys for button in row][:2] == ["🏠 Меню", "💼 Офферы и доход"]

            assert app._ensure_configured_admin_accounts_active([admin_id]) == 1
            with Session() as s:
                active_admin = s.scalar(select(Worker).where(Worker.tg_id == admin_id))
                assert active_admin is not None
                assert active_admin.is_approved is True
                assert active_admin.is_blocked is False
                assert active_admin.rejected_at is None

            # Both optional offer fields can be skipped without losing the draft.
            skip_state = FakeState(
                {
                    "title": "Skip test", "channel": -1007001,
                    "billing_basis": "join_request",
                    "join_mode": "approval_required", "worker_price": "12.50",
                    "customer_price": "15.00",
                },
                app.CreateOffer.desc,
            )
            skip_callback = FakeCallback(admin_id, "adm_offer_skip_description")
            asyncio.run(app.adm_offer_skip_description(skip_callback, skip_state))
            assert skip_state.data["description"] == ""
            assert skip_state.current_state == app.CreateOffer.image
            asyncio.run(app.adm_offer_create_image_skip(skip_callback, skip_state))
            assert skip_state.data["offer_image_file_id"] is None
            assert skip_state.data["offer_image_visible"] is False
            assert skip_state.current_state == app.CreateOffer.lead_notification
            asyncio.run(app.adm_offer_skip_lead_notification(skip_callback, skip_state))
            assert skip_state.data["lead_notification_threshold"] is None
            assert skip_state.current_state == app.CreateOffer.preview
            assert skip_state.data.get("create_token")

            draft = {
                "title": "Production offer",
                "channel": -1007002,
                "billing_basis": "join_request",
                "join_mode": "approval_required",
                "worker_price": "12.50",
                "customer_price": "15.00",
                "description": "",
                "lead_notification_threshold": 100_000,
                "lead_notification_action": "stop",
                "offer_image_file_id": "production-offer-photo",
                "offer_image_visible": True,
                "create_token": "audit-create-token",
            }
            create_state = FakeState(draft, app.CreateOffer.preview)
            create_callback = FakeCallback(admin_id, "adm_offer_confirm_create")
            asyncio.run(app.adm_offer_confirm_create(create_callback, create_state))
            assert create_state.data == {}

            with Session() as s:
                offers = s.scalars(select(Offer)).all()
                assert len(offers) == 1
                offer = offers[0]
                assert offer.title == "Production offer"
                assert int(offer.channel_id) == -1007002
                assert int(offer.price_uah) == 1_250
                assert offer.description == ""
                assert offer.image_file_id == "production-offer-photo"
                assert offer.image_visible is True
                assert int(offer.lead_notification_threshold) == 100_000
                assert offer.lead_notification_action == "stop"
                assert offer.is_open is True
                announcements = s.scalars(
                    select(WorkerNotification).where(
                        WorkerNotification.category == f"offer_announcement:{offer.id}"
                    )
                ).all()
                assert sorted(int(row.tg_id) for row in announcements) == [99001, 99101]
                assert sorted(scheduled_notification_ids) == sorted(
                    int(row.id) for row in announcements
                )

            # Replayed confirmation with the same durable token is idempotent.
            replay_state = FakeState(draft, app.CreateOffer.preview)
            asyncio.run(
                app.adm_offer_confirm_create(
                    FakeCallback(admin_id, "adm_offer_confirm_create"), replay_state
                )
            )
            with Session() as s:
                assert int(s.scalar(select(func.count(Offer.id))) or 0) == 1
                assert int(s.scalar(select(func.count(WorkerNotification.id))) or 0) == 2
            assert len(scheduled_notification_ids) == 2

            # The creation wizard offers the most recently saved offer image and
            # copies its Telegram file_id into the new draft without downloading it.
            reuse_state = FakeState(
                {"title": "Reuse image"},
                app.CreateOffer.image,
            )
            reuse_callback = FakeCallback(admin_id, "adm_offer_create_image_previous")
            asyncio.run(
                app._show_offer_creation_image_choice(reuse_callback.message, reuse_state)
            )
            assert reuse_state.data["offer_image_previous_id"] == offer.id
            asyncio.run(app.adm_offer_create_image_previous(reuse_callback, reuse_state))
            assert reuse_state.data["offer_image_file_id"] == "production-offer-photo"
            assert reuse_state.data["offer_image_visible"] is True
            assert reuse_state.data["offer_image_source_offer_id"] == offer.id
            assert reuse_state.current_state == app.CreateOffer.lead_notification

            # Uploading a fresh photo stores the largest Telegram photo size in
            # the draft and proceeds through the same image step.
            upload_state = FakeState({"title": "Upload image"}, app.CreateOffer.image)
            upload_message = FakeMessage(admin_id)
            upload_message.photo = [
                type("Photo", (), {"file_id": "small-photo"})(),
                type("Photo", (), {"file_id": "largest-photo"})(),
            ]
            asyncio.run(app.adm_offer_create_image_input(upload_message, upload_state))
            assert upload_state.data["offer_image_file_id"] == "largest-photo"
            assert upload_state.data["offer_image_visible"] is True
            assert upload_state.current_state == app.CreateOffer.lead_notification

            # A second offer gets the safe auto-start choice before the legacy
            # simultaneous-open path that disables transition automation.
            second_draft = dict(draft)
            second_draft.update(
                title="Second channel",
                channel=-1007003,
                create_token="second-channel-token",
            )
            second_state = FakeState(second_draft, app.CreateOffer.preview)
            second_callback = FakeCallback(admin_id, "adm_offer_confirm_create")
            asyncio.run(app.adm_offer_confirm_create(second_callback, second_state))
            assert "Активный оффер уже есть" in second_callback.message.text
            assert not second_state.data.get("multiple_offers_confirmed")
            with Session() as s:
                assert int(s.scalar(select(func.count(Offer.id))) or 0) == 1

            second_callback.data = "adm_offer_confirm_queued"
            asyncio.run(app.adm_offer_confirm_queued(second_callback, second_state))
            with Session() as s:
                second_offer = s.scalar(
                    select(Offer).where(Offer.create_token == "second-channel-token")
                )
                assert second_offer is not None
                assert second_offer.is_open is False
                assert second_offer.auto_start_queued is True
                assert second_offer.auto_start_queued_at is not None
                assert second_offer.auto_start_due_at is None
                assert second_offer.image_file_id == "production-offer-photo"
                assert second_offer.image_visible is True
                assert int(s.scalar(select(func.count(Offer.id))) or 0) == 2
                assert int(s.scalar(select(func.count(WorkerNotification.id))) or 0) == 2

            # A second active offer cannot claim the same Telegram channel.
            conflict_draft = dict(draft)
            conflict_draft.update(
                title="Conflict",
                create_token="other-token",
                creation_mode="immediate",
                multiple_offers_confirmed=True,
            )
            conflict_state = FakeState(conflict_draft, app.CreateOffer.preview)
            conflict_callback = FakeCallback(admin_id, "adm_offer_confirm_create")
            asyncio.run(app.adm_offer_confirm_create(conflict_callback, conflict_state))
            assert conflict_state.current_state == app.CreateOffer.channel
            with Session() as s:
                assert int(s.scalar(select(func.count(Offer.id))) or 0) == 2

            # Ordinary approval deliberately resets a stale personal rate.
            asyncio.run(
                app.cb_approve(
                    FakeCallback(admin_id, "approve:99103:e:p")
                )
            )
            with Session() as s:
                worker = s.scalar(select(Worker).where(Worker.tg_id == 99103))
                assert worker.is_approved and not worker.is_blocked
                assert worker.fixed_price_uah is None
                assert worker.approved_at is not None

            # Price-and-approve saves the exact personal rate in kopecks.
            personal_state = FakeState({
                "approval_rate_tg_id": 99104,
                "approval_rate_filter": "pending",
                "approval_rate_page": 0,
                "approval_rate_has_return": True,
                "approval_rate_expected_state": "pending",
            }, app.AdminApprovalRateFlow.price)
            personal_message = FakeMessage(admin_id, text="17.25")
            asyncio.run(app.approve_with_rate_save(personal_message, personal_state))
            with Session() as s:
                worker = s.scalar(select(Worker).where(Worker.tg_id == 99104))
                assert worker.is_approved and not worker.is_blocked
                assert int(worker.fixed_price_uah) == 1_725

            # Reject blocks access, and the same worker can later be approved again.
            asyncio.run(
                app.cb_deny(
                    FakeCallback(admin_id, "deny:99105:e:p")
                )
            )
            with Session() as s:
                worker = s.scalar(select(Worker).where(Worker.tg_id == 99105))
                assert not worker.is_approved and worker.is_blocked
                assert worker.rejected_at is not None

            reapprove_state = FakeState({
                "approval_rate_tg_id": 99105,
                "approval_rate_filter": "rejected",
                "approval_rate_page": 0,
                "approval_rate_has_return": True,
                "approval_rate_expected_state": "rejected",
            }, app.AdminApprovalRateFlow.price)
            asyncio.run(
                app.approve_with_rate_save(
                    FakeMessage(admin_id, text="20"), reapprove_state
                )
            )
            with Session() as s:
                worker = s.scalar(select(Worker).where(Worker.tg_id == 99105))
                assert worker.is_approved and not worker.is_blocked
                assert int(worker.fixed_price_uah) == 2_000

            # Team leads prepare an inactive draft. Only an owner can set the
            # private price and explicitly release it into the start queue.
            app.is_admin = lambda tg_id: int(tg_id) in {admin_id, 99002}
            teamlead_state = FakeState({
                "title": "Team lead draft", "channel": -1007003,
                "billing_basis": "join_request", "worker_price": "12.50",
                "description": "", "create_token": "teamlead-create-token",
            }, app.CreateOffer.preview)
            asyncio.run(app.adm_offer_confirm_create(
                FakeCallback(99002, "adm_offer_confirm_create"), teamlead_state,
            ))
            with Session() as s:
                delegated_offer = s.scalar(
                    select(Offer).where(Offer.create_token == "teamlead-create-token")
                )
                assert delegated_offer is not None
                assert delegated_offer.is_open is False
                assert delegated_offer.auto_start_queued is True
                assert delegated_offer.owner_approval_pending is True
                assert delegated_offer.customer_rate_cents is None
                assert delegated_offer.auto_start_due_at is None
                assert not s.scalars(select(WorkerNotification).where(
                    WorkerNotification.category == f"offer_announcement:{delegated_offer.id}"
                )).all()

            delegated_id = int(delegated_offer.id)
            unauthorized = FakeCallback(99002, f"adm_customer_approve:{delegated_id}")
            asyncio.run(app.adm_customer_approve(unauthorized))
            assert unauthorized.answers[-1][1].get("show_alert") is True
            owner_approval = FakeCallback(admin_id, f"adm_customer_approve:{delegated_id}")
            asyncio.run(app.adm_customer_approve(owner_approval))
            assert "Сначала укажи цену" in owner_approval.answers[-1][0][0]

            owner_price_state = FakeState()
            owner_price_callback = FakeCallback(
                admin_id, f"adm_customer_price:{delegated_id}",
            )
            asyncio.run(app.adm_customer_price_open(
                owner_price_callback, owner_price_state,
            ))
            assert owner_price_state.current_state == app.EditOfferCustomerPrice.rate
            asyncio.run(app.adm_customer_price_input(
                FakeMessage(admin_id, "15.00"), owner_price_state,
            ))
            assert owner_price_state.current_state == app.EditOfferCustomerPrice.confirm
            asyncio.run(app.adm_customer_price_confirm(
                FakeCallback(admin_id, f"adm_customer_confirm:{delegated_id}"),
                owner_price_state,
            ))
            asyncio.run(app.adm_customer_approve(owner_approval))
            with Session() as s:
                released = s.get(Offer, delegated_id)
                assert released is not None
                assert released.customer_rate_cents == 1_500
                assert released.owner_approval_pending is False
                assert released.auto_start_queued is True
                assert released.auto_start_due_at is None  # another offer is active
                assert s.scalar(select(func.count(OfferCustomerRateRevision.id)).where(
                    OfferCustomerRateRevision.offer_id == delegated_id,
                )) == 1
                assert s.scalar(select(func.count(AdminAuditLog.id)).where(
                    AdminAuditLog.action_key == "offer_owner_approved",
                    AdminAuditLog.target_id == str(delegated_id),
                )) == 1

            # Description reuse follows the image workflow, including closed
            # sources, skipped empty fields, and a source pinned to the prompt.
            assert app._offer_description_reuse_candidate() is None
            empty_description_message = FakeMessage(admin_id)
            asyncio.run(app._show_offer_creation_description_choice(
                empty_description_message, FakeState({}, app.CreateOffer.desc),
            ))
            empty_buttons = empty_description_message.rendered[-1][1]["reply_markup"].inline_keyboard
            assert all(
                button.callback_data != "adm_offer_create_description_previous"
                for row in empty_buttons for button in row
            )
            saved_description = "Условия *проекта*\n\nГео: Украина 🇺🇦\nhttps://example.com/terms"
            source_title = "Прошлый *оффер* [тест] " + "🚀" * 40
            with Session.begin() as s:
                source = Offer(
                    title=source_title, channel_id=-1009001,
                    description=saved_description, is_open=False,
                )
                s.add(source)
                s.flush()
                source_id = int(source.id)
                s.add_all([
                    Offer(title="Без описания", channel_id=-1009002, description="", is_open=False),
                    Offer(title="Пробелы", channel_id=-1009003, description=" \n\t ", is_open=False),
                    Offer(title="Старый длинный текст", channel_id=-1009004,
                          description="x" * (app._OFFER_DESCRIPTION_MAX_CHARS + 1), is_open=False),
                ])
            candidate = app._offer_description_reuse_candidate()
            assert candidate["offer_id"] == source_id
            assert candidate["description"] == saved_description

            copy_state = FakeState({
                "title": "Копия описания", "channel": -1009010,
                "billing_basis": "join_request", "join_mode": "approval_required",
                "worker_price": "12.50",
            }, app.CreateOffer.customer_price)
            price_message = FakeMessage(admin_id, "15.00")
            asyncio.run(app.adm_set_offer_customer_price(price_message, copy_state))
            assert copy_state.current_state == app.CreateOffer.desc
            assert copy_state.data["offer_description_previous_id"] == source_id
            prompt, prompt_options = price_message.rendered[-1]
            assert app._md_escape(source_title) in prompt
            copy_action = "adm_offer_create_description_previous"
            buttons = [button for row in prompt_options["reply_markup"].inline_keyboard for button in row]
            assert any(button.callback_data == copy_action for button in buttons)
            for button in buttons:
                assert len(button.text.encode("utf-16-le")) // 2 <= 64
                assert len(button.callback_data.encode("utf-8")) <= 64
            assert required_permission_for_callback(copy_action) == "offers.create"

            # A newly created source must not silently change the displayed choice.
            with Session.begin() as s:
                newest = Offer(title="Новее", channel_id=-1009005,
                               description="Другое описание", is_open=False)
                s.add(newest)
                s.flush()
                newest_id = int(newest.id)
            copy_callback = FakeCallback(admin_id, copy_action)
            asyncio.run(app.adm_offer_create_description_previous(copy_callback, copy_state))
            assert copy_state.data["description"] == saved_description
            assert copy_state.data["worker_price"] == "12.50"
            assert copy_state.data["customer_price"] == "15.00"
            assert copy_state.data["channel"] == -1009010
            assert copy_state.current_state == app.CreateOffer.image
            snapshot = dict(copy_state.data)
            asyncio.run(app.adm_offer_create_description_previous(copy_callback, copy_state))
            assert copy_state.data == snapshot
            assert copy_callback.answers[-1][1]["show_alert"] is True

            # The copied text reaches preview and the new offer unchanged.
            asyncio.run(app.adm_offer_create_image_skip(copy_callback, copy_state))
            asyncio.run(app.adm_offer_skip_lead_notification(copy_callback, copy_state))
            assert app._md_escape(saved_description) in copy_callback.message.rendered[-1][0]
            copy_token = copy_state.data["create_token"]
            asyncio.run(copy_state.update_data(creation_mode="queued"))
            asyncio.run(app.adm_offer_confirm_create(copy_callback, copy_state))
            with Session() as s:
                copied_offer = s.scalar(select(Offer).where(Offer.create_token == copy_token))
                assert copied_offer is not None and copied_offer.description == saved_description
                assert s.get(Offer, source_id).description == saved_description

            # Delegated creators see the same option after the worker-price step.
            lead_state = FakeState({"billing_basis": "join_request"}, app.CreateOffer.worker_price)
            lead_message = FakeMessage(99002, "12.50")
            asyncio.run(app.adm_set_worker_price(lead_message, lead_state))
            assert lead_state.current_state == app.CreateOffer.desc
            assert lead_state.data["customer_price"] is None
            lead_callback = FakeCallback(99002, copy_action)
            asyncio.run(app.adm_offer_create_description_previous(lead_callback, lead_state))
            assert lead_state.data["description"] == saved_description

            # Editing a copied description keeps the standard typed-input path.
            edit_state = FakeState(snapshot, app.CreateOffer.preview)
            edit_callback = FakeCallback(admin_id, "adm_offer_edit")
            asyncio.run(app.adm_offer_edit(edit_callback, edit_state))
            assert edit_state.current_state == app.CreateOffer.desc
            asyncio.run(app.adm_finish_offer(FakeMessage(admin_id, "Свои условия"), edit_state))
            assert edit_state.data["description"] == "Свои условия"
            assert edit_state.current_state == app.CreateOffer.image

            # Removed or malformed sources never copy another offer implicitly.
            missing_state = FakeState({"description": "Оставить черновик"}, app.CreateOffer.desc)
            asyncio.run(app._show_offer_creation_description_choice(FakeMessage(admin_id), missing_state))
            missing_id = missing_state.data["offer_description_previous_id"]
            with Session.begin() as s:
                s.get(Offer, missing_id).description = ""
            missing_callback = FakeCallback(admin_id, copy_action)
            asyncio.run(app.adm_offer_create_description_previous(missing_callback, missing_state))
            assert missing_callback.answers[-1][1]["show_alert"] is True
            assert missing_state.current_state == app.CreateOffer.desc
            assert missing_state.data["description"] == "Оставить черновик"
            assert missing_state.data["offer_description_previous_id"] == newest_id
            missing_state.data["offer_description_previous_id"] = "invalid"
            asyncio.run(app.adm_offer_create_description_previous(missing_callback, missing_state))
            assert missing_state.data["description"] == "Оставить черновик"
            denied_state = FakeState(dict(missing_state.data), app.CreateOffer.desc)
            denied_callback = FakeCallback(99101, copy_action)
            asyncio.run(app.adm_offer_create_description_previous(denied_callback, denied_state))
            assert denied_state.data == missing_state.data
            assert denied_callback.answers[-1][0][0] == "× Нет доступа"

            asyncio.run(check_full_offer_copy(Session, admin_id))
        finally:
            app.CFG.ADMIN_IDS = original_admin_ids
            app.session = original_session
            app.is_admin = original_is_admin
            app._validate_offer_channel_id_for_creation = original_validate_channel
            app._get_bot_username = original_get_bot_username
            app._schedule_worker_notification_delivery = original_schedule_notifications
            app._schedule_admin_notification_delivery = original_schedule_admin_notifications
            app._deliver_worker_notification = original_deliver_notification
            app._refresh_admin_approvals_after_action = original_refresh_approvals
            app.reset_panel = original_reset_panel
            app.edit_panel = original_edit_panel
            engine.dispose()

    print("OK: offer creation and worker approval action checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
