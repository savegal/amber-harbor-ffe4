"""Persistent campaigns for people who interacted privately after a greeting."""
from __future__ import annotations

from datetime import timedelta

from sqlalchemy import exists, func, insert, literal, or_, select, update

from config import CFG
from db import (
    ChannelAdminPerson, GreetingBlacklistId, GreetingBlacklistUsername, GreetingCampaign,
    GreetingCampaignRecipient, GreetingConfig, GreetingContact, GreetingEvent,
    GreetingObservedAdmin, TeamLeadRole, Worker, session,
)
from greeting_service import utc_now, validate_button, units
from hub_features import HUB_FEATURES, disabled_action_message


def _eligible_expression():
    return (
        GreetingContact.can_message.is_(True),
        ~GreetingContact.user_tg_id.in_([int(x) for x in CFG.ADMIN_IDS] or [-1]),
        ~exists(select(Worker.id).where(Worker.tg_id == GreetingContact.user_tg_id,
                                         Worker.is_approved.is_(True))),
        ~exists(select(TeamLeadRole.worker_id).join(Worker, Worker.id == TeamLeadRole.worker_id)
                .where(Worker.tg_id == GreetingContact.user_tg_id,
                       TeamLeadRole.is_active.is_(True))),
        ~exists(select(GreetingBlacklistId.user_tg_id).where(
            GreetingBlacklistId.user_tg_id == GreetingContact.user_tg_id)),
        ~exists(select(ChannelAdminPerson.user_tg_id).where(
            ChannelAdminPerson.user_tg_id == GreetingContact.user_tg_id,
            ChannelAdminPerson.confirmed_admin_ever.is_(True))),
        ~exists(select(GreetingBlacklistUsername.username).where(
            func.lower(GreetingBlacklistUsername.username) == func.lower(GreetingContact.username))),
        ~exists(select(GreetingObservedAdmin.user_tg_id).where(
            GreetingObservedAdmin.user_tg_id == GreetingContact.user_tg_id,
            GreetingObservedAdmin.is_admin.is_(True))),
    )


def audience_summary() -> dict[str, int]:
    with session() as s:
        return {
            "interacted": int(s.scalar(select(func.count()).select_from(GreetingContact)) or 0),
            "available": int(s.scalar(select(func.count()).select_from(GreetingContact)
                                      .where(*_eligible_expression())) or 0),
            "blocked": int(s.scalar(select(func.count()).select_from(GreetingContact)
                                    .where(GreetingContact.can_message.is_(False))) or 0),
        }


def validate_content(text: str, photo: str = "", button_text: str = "", button_url: str = "") -> tuple[str, str, str, str]:
    text, photo = str(text or "").strip(), str(photo or "").strip()
    if not text or units(text) > (1024 if photo else 4096):
        raise ValueError("Текст слишком длинный для сообщения или подписи к фото.")
    if len(photo) > 1024:
        raise ValueError("Некорректная фотография.")
    button_text, button_url = validate_button(button_text, button_url)
    return text, photo, button_text, button_url


def create_campaign(*, text: str, photo: str, button_text: str, button_url: str,
                    actor_id: int, expected_audience: int | None = None) -> int:
    if not HUB_FEATURES.greetings:
        raise ValueError(disabled_action_message("greetings"))
    text, photo, button_text, button_url = validate_content(text, photo, button_text, button_url)
    with session() as s, s.begin():
        active = s.scalar(select(GreetingCampaign.id).where(
            GreetingCampaign.status.in_(("queued", "running"))).limit(1).with_for_update())
        if active:
            raise ValueError("Сначала завершите текущую рассылку.")
        count = int(s.scalar(select(func.count()).select_from(GreetingContact)
                             .where(*_eligible_expression())) or 0)
        if expected_audience is not None and count != int(expected_audience):
            raise ValueError("Состав аудитории изменился. Проверьте предпросмотр заново.")
        if not count:
            raise ValueError("Пока нет доступных контактов.")
        campaign = GreetingCampaign(status="queued", active_slot=1, text=text, photo_file_id=photo,
                                    button_text=button_text, button_url=button_url,
                                    created_by=int(actor_id), total_count=count)
        s.add(campaign)
        s.flush()
        eligible = select(literal(int(campaign.id)), GreetingContact.user_tg_id,
                          literal("pending")).where(*_eligible_expression())
        s.execute(insert(GreetingCampaignRecipient).from_select(
            ["campaign_id", "user_tg_id", "status"], eligible))
        actual_count = int(s.scalar(select(func.count()).select_from(GreetingCampaignRecipient).where(
            GreetingCampaignRecipient.campaign_id == int(campaign.id))) or 0)
        if actual_count != count:
            raise ValueError("Состав аудитории изменился. Проверьте предпросмотр заново.")
        return int(campaign.id)


def dashboard(page: int = 0, size: int = 6) -> dict:
    page = max(0, int(page))
    with session() as s:
        total = int(s.scalar(select(func.count()).select_from(GreetingCampaign)) or 0)
        page = min(page, max(0, (total - 1) // size))
        campaigns = s.scalars(select(GreetingCampaign).order_by(GreetingCampaign.id.desc())
                              .offset(page * size).limit(size)).all()
        result = []
        for campaign in campaigns:
            counts = dict(s.execute(select(GreetingCampaignRecipient.status, func.count())
                                    .where(GreetingCampaignRecipient.campaign_id == campaign.id)
                                    .group_by(GreetingCampaignRecipient.status)).all())
            result.append({"id": int(campaign.id), "status": campaign.status,
                           "total": int(campaign.total_count), "counts": counts,
                           "created_at": campaign.created_at, "text": campaign.text})
        return {"campaigns": result, "audience": audience_summary(),
                "page": page, "total": total}


def stop_campaign(campaign_id: int) -> bool:
    with session() as s, s.begin():
        campaign = s.scalar(select(GreetingCampaign).where(GreetingCampaign.id == int(campaign_id)).with_for_update())
        if campaign is None or campaign.status not in {"queued", "running"}:
            return False
        campaign.status = "cancelled"
        campaign.active_slot = None
        campaign.finished_at = utc_now()
        s.execute(update(GreetingCampaignRecipient).where(
            GreetingCampaignRecipient.campaign_id == campaign.id,
            GreetingCampaignRecipient.status == "pending").values(status="cancelled"))
        return True


def _eligible_recipient_tx(s, user_id: int) -> bool:
    return bool(s.scalar(select(GreetingContact.user_tg_id).where(
        GreetingContact.user_tg_id == int(user_id), *_eligible_expression()).limit(1)))


def _urgent_greeting_exists_tx(s) -> bool:
    now = utc_now()
    return bool(s.scalar(select(GreetingEvent.id).join(
        GreetingConfig, GreetingConfig.id == 1).where(
        GreetingConfig.enabled.is_(True),
        GreetingEvent.selection_epoch == GreetingConfig.selection_epoch,
        GreetingEvent.status.in_(("pending", "reserved")),
        GreetingEvent.deadline_at > now,
        or_(GreetingEvent.next_attempt_at.is_(None),
            GreetingEvent.next_attempt_at <= now)).limit(1)))


def claim_next() -> dict | None:
    """Campaign work is intentionally subordinate to time-limited greetings."""
    if not HUB_FEATURES.greetings:
        return None
    with session() as s, s.begin():
        if _urgent_greeting_exists_tx(s):
            return None
        campaign = s.scalar(select(GreetingCampaign).where(
            GreetingCampaign.status.in_(("queued", "running")))
            .order_by(GreetingCampaign.id).limit(1).with_for_update(skip_locked=True))
        if campaign is None:
            return None
        recipient = s.scalar(select(GreetingCampaignRecipient).where(
            GreetingCampaignRecipient.campaign_id == campaign.id,
            GreetingCampaignRecipient.status == "pending",
            or_(GreetingCampaignRecipient.next_attempt_at.is_(None),
                GreetingCampaignRecipient.next_attempt_at <= utc_now()))
            .order_by(GreetingCampaignRecipient.user_tg_id).limit(1)
            .with_for_update(skip_locked=True))
        if recipient is None and s.scalar(select(GreetingCampaignRecipient.user_tg_id).where(
            GreetingCampaignRecipient.campaign_id == campaign.id,
            GreetingCampaignRecipient.status == "pending").limit(1)):
            return None
        if recipient is None:
            campaign.status = "completed"
            campaign.active_slot = None
            campaign.finished_at = utc_now()
            return None
        if not _eligible_recipient_tx(s, int(recipient.user_tg_id)):
            recipient.status = "skipped"
            recipient.error_kind = "excluded_or_unavailable"
            return {"send": False}
        recipient.status = "sending"
        recipient.attempt_count += 1
        recipient.sending_at = utc_now()
        campaign.status = "running"
        return {"send": True, "campaign_id": int(campaign.id),
                "user_tg_id": int(recipient.user_tg_id), "text": campaign.text,
                "photo": campaign.photo_file_id or "", "button_text": campaign.button_text or "",
                "button_url": campaign.button_url or ""}


def authorize_send(campaign_id: int, user_tg_id: int) -> bool:
    """Recheck mutable exclusions after any rate-limit pause, just before I/O."""
    if not HUB_FEATURES.greetings:
        return False
    with session() as s, s.begin():
        campaign = s.get(GreetingCampaign, int(campaign_id))
        row = s.scalar(select(GreetingCampaignRecipient).where(
            GreetingCampaignRecipient.campaign_id == int(campaign_id),
            GreetingCampaignRecipient.user_tg_id == int(user_tg_id)).with_for_update())
        if row is None or row.status != "sending":
            return False
        if campaign is None or campaign.status not in {"queued", "running"}:
            row.status = "cancelled"
            row.sending_at = None
            return False
        if _urgent_greeting_exists_tx(s):
            row.status = "pending"
            row.sending_at = None
            return False
        if not _eligible_recipient_tx(s, int(user_tg_id)):
            row.status = "skipped"
            row.error_kind = "excluded_or_unavailable"
            row.sending_at = None
            return False
        return True


def finish_send(campaign_id: int, user_tg_id: int, status: str, *, kind: str = "",
                message_id: int | None = None, retry_after: float | None = None) -> bool:
    if status not in {"sent", "failed", "uncertain", "skipped", "retry"}:
        raise ValueError("Некорректный статус рассылки")
    with session() as s, s.begin():
        row = s.scalar(select(GreetingCampaignRecipient).where(
            GreetingCampaignRecipient.campaign_id == int(campaign_id),
            GreetingCampaignRecipient.user_tg_id == int(user_tg_id)).with_for_update())
        if row is None or row.status != "sending":
            return False
        if status == "retry":
            if row.attempt_count >= 5:
                row.status = "failed"
                row.error_kind = "rate_limit_exhausted"
                row.sending_at = None
                return True
            row.status = "pending"
            row.next_attempt_at = utc_now() + timedelta(seconds=max(float(retry_after or 1), 1))
            row.sending_at = None
            return True
        row.status = status
        row.sending_at = None
        row.error_kind = str(kind or "")[:48]
        row.telegram_message_id = message_id
        if status == "sent":
            row.sent_at = utc_now()
        if status == "failed" and kind in {"forbidden", "chat_not_found"}:
            contact = s.get(GreetingContact, int(user_tg_id))
            if contact:
                contact.can_message = False
                contact.last_error = kind
        return True


def recover_interrupted() -> int:
    with session() as s, s.begin():
        result = s.execute(update(GreetingCampaignRecipient).where(
            GreetingCampaignRecipient.status == "sending").values(
                status="uncertain", error_kind="interrupted", sending_at=None))
        return int(result.rowcount or 0)


def recover_stale_sending(*, older_than_minutes: int = 3) -> int:
    cutoff = utc_now() - timedelta(minutes=max(int(older_than_minutes), 1))
    with session() as s, s.begin():
        rows = s.scalars(select(GreetingCampaignRecipient).where(
            GreetingCampaignRecipient.status == "sending",
            GreetingCampaignRecipient.sending_at <= cutoff)
            .limit(100).with_for_update(skip_locked=True)).all()
        for row in rows:
            row.status = "uncertain"
            row.error_kind = "stale_sending"
            row.sending_at = None
        return len(rows)
