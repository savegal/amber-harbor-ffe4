"""Durable, independent greeting selection and delivery policy.

The event receiver only writes a small row in its existing transaction. This
module never changes financial facts and never calls Telegram while holding a
database transaction.
"""
from __future__ import annotations

import csv
import json
import re
import secrets
import string
import threading
from functools import wraps
from pathlib import Path
from datetime import datetime, timedelta, timezone
from urllib.parse import urlsplit

from sqlalchemy import delete, extract, func, or_, select, union_all, update

from config import CFG
from db import (
    AudienceAccount,
    ChannelAdminPerson,
    GreetingAdminBlacklistExemption,
    GreetingBlacklistId, GreetingBlacklistUsername, GreetingConfig,
    GreetingContact, GreetingEvent, GreetingInteraction, GreetingObservedAdmin, GreetingProject,
    GreetingVariant, Offer, TeamLeadRole, Worker, session,
)
from teamlead_access import is_owner
from hub_features import HUB_FEATURES, disabled_action_message

MAX_VARIANTS = 5
MAX_TEXT_UNITS = 3800
REQUEST_WINDOW = timedelta(minutes=4, seconds=40)
JOIN_WINDOW = timedelta(hours=1)
_RANDOM = secrets.SystemRandom()
_USERNAME = re.compile(r"^[A-Za-z0-9_]{1,32}$")
_IDS = re.compile(r"^[0-9]{1,16}$")
_FIELDS = {"name", "username", "channel", "offer"}
MAX_USER_ID = (1 << 52) - 1
_SELECTION_LOCK = threading.RLock()


def _serialized(function):
    @wraps(function)
    def locked(*args, **kwargs):
        with _SELECTION_LOCK:
            return function(*args, **kwargs)
    return locked


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def aware(value: datetime | None) -> datetime:
    if value is None:
        return utc_now()
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def units(value: str) -> int:
    return len(value.encode("utf-16-le")) // 2


def truncate(value: str, maximum: int) -> str:
    if units(value) <= maximum:
        return value
    result = []
    used = 0
    for character in value:
        size = units(character)
        if used + size > maximum - 1:
            break
        result.append(character)
        used += size
    return "".join(result) + "…"


def validate_text(value: str) -> str:
    value = str(value or "").strip()
    if not value or units(value) > MAX_TEXT_UNITS:
        raise ValueError("Текст должен содержать от 1 до 3800 символов UTF-16.")
    try:
        for _, field, format_spec, conversion in string.Formatter().parse(value):
            if field is not None and (field not in _FIELDS or format_spec or conversion):
                raise ValueError("Допустимы только {name}, {username}, {channel}, {offer}.")
    except (ValueError, KeyError) as exc:
        raise ValueError("Проверьте фигурные скобки и переменные в тексте.") from exc
    return value


def validate_button(text: str, url: str) -> tuple[str, str]:
    text, url = str(text or "").strip(), str(url or "").strip()
    if not text and not url:
        return "", ""
    if not text or units(text) > 64 or len(url) > 2048:
        raise ValueError("Кнопке нужны название до 64 символов и ссылка до 2048 знаков.")
    parts = urlsplit(url)
    if (parts.scheme.lower() not in {"https", "http"} or not parts.hostname
        or parts.username or parts.password or any(char.isspace() or ord(char) < 32 for char in url)):
        raise ValueError("Укажите полную ссылку http:// или https:// без логина и пароля.")
    return text, url


def render(template: str, *, name: str, username: str, channel: str, offer: str, photo: bool) -> str:
    values = {
        "name": name or "друг", "username": f"@{username}" if username else "без username",
        "channel": channel or "канал", "offer": offer or "проект",
    }
    return truncate(template.format_map(values), 1024 if photo else 4096)


def _config_tx(s, *, lock: bool = False) -> GreetingConfig:
    stmt = select(GreetingConfig).where(GreetingConfig.id == 1)
    if lock:
        stmt = stmt.with_for_update()
    config = s.scalar(stmt)
    if config is None:
        config = GreetingConfig(id=1, enabled=False, batch_positions="[]", variant_order="[]")
        s.add(config)
        s.flush()
    if config.enabled and config.enabled_until and aware(config.enabled_until) <= utc_now():
        config.enabled = False
        config.enabled_until = None
        config.revision += 1
    return config


def _open_offer_ids_tx(s, channel_id: int, event_at: datetime) -> list[int]:
    now = utc_now()
    return [int(x) for x in s.scalars(select(Offer.id).where(
        Offer.channel_id == channel_id, Offer.is_open.is_(True),
        Offer.auto_start_queued.is_(False),
        Offer.start_at <= event_at, Offer.start_at <= now,
        or_(Offer.stop_at.is_(None), Offer.stop_at > now),
    ).order_by(Offer.id).limit(2)).all()]


def capture_event_tx(
    s, *, source_key: str, source_kind: str, channel_id: int, user_tg_id: int,
    username: str | None, display_name: str | None, channel_title: str | None,
    event_at: datetime, recipient_chat_id: int | None,
    invite_link: str | None = None, invite_code: str | None = None,
) -> bool:
    """Called inside the already durable request/membership inbox transaction."""
    if not HUB_FEATURES.greetings:
        return False
    config = s.get(GreetingConfig, 1)
    if config is None or not config.enabled:
        return False
    if config.enabled_until and aware(config.enabled_until) <= utc_now():
        return False
    if source_kind not in {"request", "join"}:
        return False
    if s.scalar(select(GreetingEvent.id).where(GreetingEvent.source_key == source_key)):
        return False
    event_time = aware(event_at)
    offers = _open_offer_ids_tx(s, int(channel_id), event_time)
    offer_id = offers[0] if len(offers) == 1 else None
    enabled = bool(offer_id and s.get(GreetingProject, offer_id) and s.get(GreetingProject, offer_id).enabled)
    status = "pending"
    if len(offers) > 1:
        status = "skipped_ambiguous"
    elif not offers:
        status = "skipped_no_project"
    elif not enabled:
        status = "skipped_project"
    elif source_kind == "request" and not recipient_chat_id:
        status = "skipped_no_chat"
    elif event_time + (REQUEST_WINDOW if source_kind == "request" else JOIN_WINDOW) <= utc_now():
        status = "expired"
    s.add(GreetingEvent(
        source_key=str(source_key)[:160], source_kind=source_kind,
        channel_id=int(channel_id), offer_id=offer_id, user_tg_id=int(user_tg_id),
        recipient_chat_id=int(recipient_chat_id) if recipient_chat_id else None,
        username=str(username or "").lstrip("@")[:64] or None,
        display_name=str(display_name or "")[:128] or None,
        channel_title=str(channel_title or "")[:128] or None,
        invite_link=str(invite_link or "")[:2048],
        invite_code=str(invite_code or "")[:255],
        event_at=event_time,
        deadline_at=event_time + (REQUEST_WINDOW if source_kind == "request" else JOIN_WINDOW),
        selection_epoch=int(config.selection_epoch),
        status=status,
    ))
    return status == "pending"


def observe_admin_tx(s, *, channel_id: int, user_tg_id: int, is_admin: bool, observed_at: datetime) -> None:
    from channel_admin_service import confirm_admin_tx, is_admin_channel_tx
    if not is_admin_channel_tx(s, channel_id):
        return
    if is_admin:
        confirm_admin_tx(s, int(user_tg_id), at=observed_at)
    row = s.get(GreetingObservedAdmin, (int(channel_id), int(user_tg_id)))
    if row is None:
        row = GreetingObservedAdmin(channel_id=int(channel_id), user_tg_id=int(user_tg_id))
    if row.observed_at is None or aware(row.observed_at) <= aware(observed_at):
        row.is_admin = bool(is_admin)
        row.observed_at = aware(observed_at)
        s.add(row)


def remember_admins(channel_id: int, user_ids: list[int]) -> None:
    with session() as s, s.begin():
        confirmed = {int(user_id) for user_id in user_ids}
        previous = s.scalars(select(GreetingObservedAdmin).where(
            GreetingObservedAdmin.channel_id == int(channel_id))).all()
        observed_at = utc_now()
        for row in previous:
            if int(row.user_tg_id) not in confirmed:
                observe_admin_tx(s, channel_id=channel_id, user_tg_id=int(row.user_tg_id),
                                 is_admin=False, observed_at=observed_at)
        for user_id in confirmed:
            observe_admin_tx(s, channel_id=channel_id, user_tg_id=user_id,
                             is_admin=True, observed_at=observed_at)


def _exclusion_tx(s, event: GreetingEvent) -> str:
    from channel_admin_service import channel_in_admin_scope

    if int(event.user_tg_id) in {int(x) for x in CFG.ADMIN_IDS}:
        return "skipped_team"
    known_admin = s.get(ChannelAdminPerson, int(event.user_tg_id))
    if known_admin is not None and known_admin.confirmed_admin_ever:
        return "skipped_admin"
    if s.get(GreetingBlacklistId, int(event.user_tg_id)):
        return "skipped_blacklist"
    name = str(event.username or "").lower()
    if name:
        rule = s.get(GreetingBlacklistUsername, name)
        if rule:
            s.add(GreetingBlacklistId(user_tg_id=int(event.user_tg_id),
                                      username=name, source="username_match",
                                      added_by=rule.added_by))
            return "skipped_blacklist"
    if s.scalar(select(Worker.id).where(Worker.tg_id == event.user_tg_id,
                                        Worker.is_approved.is_(True)).limit(1)):
        return "skipped_team"
    if s.scalar(select(TeamLeadRole.worker_id).join(Worker, Worker.id == TeamLeadRole.worker_id)
                .where(Worker.tg_id == event.user_tg_id, TeamLeadRole.is_active.is_(True)).limit(1)):
        return "skipped_team"
    if s.scalar(select(GreetingObservedAdmin.user_tg_id).where(
        GreetingObservedAdmin.user_tg_id == event.user_tg_id,
        GreetingObservedAdmin.is_admin.is_(True),
        channel_in_admin_scope(GreetingObservedAdmin.channel_id)).limit(1)):
        return "skipped_admin"
    return ""


def _eligible_tx(s, config: GreetingConfig, event: GreetingEvent) -> str:
    if not config.enabled:
        return "cancelled"
    if event.selection_epoch is not None and int(event.selection_epoch) != int(config.selection_epoch):
        return "cancelled"
    if event.offer_id is None:
        return "skipped_no_project"
    offer = s.get(Offer, int(event.offer_id))
    project = s.get(GreetingProject, int(event.offer_id))
    if (not offer or not offer.is_open or offer.auto_start_queued
            or aware(offer.start_at) > utc_now()
            or aware(offer.start_at) > aware(event.event_at)
            or (offer.stop_at and aware(offer.stop_at) <= utc_now())):
        return "cancelled_project"
    if not project or not project.enabled:
        return "cancelled_project"
    if event.deadline_at and aware(event.deadline_at) <= utc_now():
        return "expired"
    return _exclusion_tx(s, event)


def _positions(config: GreetingConfig) -> list[int]:
    size = int(config.batch_size)
    quota = int(config.recipients_per_batch)
    try:
        positions = sorted({int(x) for x in json.loads(config.batch_positions or "[]")})
    except (ValueError, TypeError):
        positions = []
    if len(positions) != quota or any(x < 1 or x > size for x in positions):
        positions = sorted(_RANDOM.sample(range(1, size + 1), quota))
        config.batch_positions = json.dumps(positions)
    return positions


def _variant_tx(s, config: GreetingConfig) -> GreetingVariant | None:
    variants = s.scalars(select(GreetingVariant).order_by(GreetingVariant.position, GreetingVariant.id)).all()
    if not variants:
        return None
    ids = [int(v.id) for v in variants]
    try:
        order = [int(x) for x in json.loads(config.variant_order or "[]")]
    except (ValueError, TypeError):
        order = []
    if sorted(order) != sorted(ids) or int(config.variant_cursor) >= len(order):
        order = ids[:]
        _RANDOM.shuffle(order)
        config.variant_cursor = 0
    chosen = next(v for v in variants if v.id == order[int(config.variant_cursor)])
    config.variant_cursor += 1
    config.variant_order = json.dumps(order)
    if config.variant_cursor >= len(order):
        config.variant_cursor = 0
        config.variant_order = "[]"
    return chosen


@_serialized
def claim_next() -> dict | None:
    """Choose one pending event quickly; preserve quota and content snapshots."""
    if not HUB_FEATURES.greetings:
        return None
    with session() as s, s.begin():
        config = _config_tx(s, lock=True)
        event = s.scalar(select(GreetingEvent).where(
            GreetingEvent.status.in_(("pending", "reserved")),
            GreetingEvent.deadline_at > utc_now(),
            or_(GreetingEvent.next_attempt_at.is_(None), GreetingEvent.next_attempt_at <= utc_now()),
        ).order_by(GreetingEvent.id).limit(1).with_for_update(skip_locked=True))
        if event is None:
            return None
        if event.status == "pending":
            reason = _eligible_tx(s, config, event)
            if not reason:
                already = s.scalar(select(GreetingEvent.id).where(
                    GreetingEvent.user_tg_id == event.user_tg_id,
                    GreetingEvent.id != event.id,
                    GreetingEvent.status.in_(("reserved", "sending", "sent", "uncertain")),
                ).limit(1))
                if already:
                    reason = "skipped_contacted"
            if not reason:
                prior = s.scalar(select(GreetingEvent.id).where(
                    GreetingEvent.user_tg_id == event.user_tg_id,
                    GreetingEvent.id != event.id,
                    GreetingEvent.selection_epoch == config.selection_epoch,
                    GreetingEvent.status.in_(("skipped_quota", "failed")),
                ).limit(1))
                if prior:
                    reason = "skipped_repeat"
            if reason:
                event.status = reason
                return {"id": int(event.id), "send": False}
            if not s.scalar(select(GreetingVariant.id).limit(1)):
                event.status = "skipped_no_template"
                return {"id": int(event.id), "send": False}
            positions = _positions(config)
            position = int(config.batch_cursor_v2) + 1
            event.selection_epoch = int(config.selection_epoch)
            event.batch_number = int(config.batch_number)
            event.batch_position = position
            config.batch_cursor_v2 = position if position < int(config.batch_size) else 0
            config.batch_cursor = min(int(config.batch_cursor_v2), 9)
            if position == int(config.batch_size):
                config.batch_number += 1
                config.batch_positions = "[]"
            if position not in positions:
                event.status = "skipped_quota"
                return {"id": int(event.id), "send": False}
            variant = _variant_tx(s, config)
            if variant is None:
                event.status = "skipped_no_template"
                return {"id": int(event.id), "send": False}
            event.variant_id = int(variant.id)
            event.text_snapshot = variant.text
            event.photo_snapshot = variant.photo_file_id or ""
            event.button_text_snapshot = variant.button_text or ""
            event.button_url_snapshot = variant.button_url or ""
            event.status = "reserved"
        return {"id": int(event.id), "send": True}


@_serialized
def begin_send(event_id: int) -> dict | None:
    """Last policy check, then commit the no-blind-retry sending boundary."""
    if not HUB_FEATURES.greetings:
        return None
    with session() as s, s.begin():
        config = _config_tx(s, lock=True)
        event = s.scalar(select(GreetingEvent).where(GreetingEvent.id == int(event_id)).with_for_update())
        if event is None or event.status != "reserved":
            return None
        reason = _eligible_tx(s, config, event)
        if reason:
            event.status = reason
            return None
        event.status = "sending"
        event.sending_at = utc_now()
        event.attempt_count += 1
        offer = s.get(Offer, int(event.offer_id))
        return {
            "id": int(event.id), "user_tg_id": int(event.user_tg_id),
            "chat_id": int(event.recipient_chat_id or event.user_tg_id),
            "deadline_at": event.deadline_at,
            "text": render(event.text_snapshot or "", name=event.display_name or "",
                           username=event.username or "", channel=event.channel_title or "",
                           offer=offer.title if offer else "",
                           photo=bool(event.photo_snapshot)),
            "photo": event.photo_snapshot or "", "button_text": event.button_text_snapshot or "",
            "button_url": event.button_url_snapshot or "",
        }


@_serialized
def finish_send(event_id: int, status: str, *, kind: str = "", message_id: int | None = None,
                retry_after: float | None = None) -> dict:
    if status not in {"sent", "failed", "uncertain", "retry"}:
        raise ValueError("Некорректный исход отправки")
    with session() as s, s.begin():
        config = _config_tx(s, lock=True)
        event = s.scalar(select(GreetingEvent).where(GreetingEvent.id == int(event_id)).with_for_update())
        if event is None or event.status != "sending":
            return {"updated": False, "auto_disabled": False}
        if status == "retry":
            due = utc_now() + timedelta(seconds=max(float(retry_after or 1), 1))
            if event.attempt_count >= 5:
                status = "failed"
                kind = "rate_limit_exhausted"
            elif event.deadline_at and due >= aware(event.deadline_at):
                status = "expired"
            else:
                event.status = "reserved"
                event.next_attempt_at = due
                event.sending_at = None
                return {"updated": True, "auto_disabled": False}
        event.status = status
        event.error_kind = str(kind or "")[:48]
        if status == "sent":
            event.sent_at = utc_now()
            event.telegram_message_id = message_id
            if config.enabled:
                config.consecutive_errors = 0
                config.last_error = ""
        elif status == "failed" and kind in {"forbidden", "chat_not_found"}:
            # A subscriber may never have opened this bot's private chat.
            # Telegram refusing that individual delivery is expected and
            # must not shut off greetings that can reach requesters.
            config.consecutive_errors = 0
            config.last_error = event.error_kind
        elif status in {"failed", "uncertain"}:
            config.consecutive_errors += 1
            config.last_error = event.error_kind
            if config.consecutive_errors >= 10 and config.enabled:
                config.enabled = False
                config.enabled_until = None
                config.auto_disabled_at = utc_now()
                config.revision += 1
                return {"updated": True, "auto_disabled": True}
        return {"updated": True, "auto_disabled": False}


def recover_interrupted() -> int:
    with session() as s, s.begin():
        result = s.execute(update(GreetingEvent).where(
            GreetingEvent.status == "sending").values(
                status="uncertain", error_kind="interrupted"))
        return int(result.rowcount or 0)


def recover_stale_sending(*, older_than_minutes: int = 3) -> int:
    """Resolve a lost result without retrying a possibly delivered message."""
    cutoff = utc_now() - timedelta(minutes=max(int(older_than_minutes), 1))
    with session() as s, s.begin():
        rows = s.scalars(select(GreetingEvent).where(
            GreetingEvent.status == "sending", GreetingEvent.sending_at <= cutoff)
            .limit(100).with_for_update(skip_locked=True)).all()
        for row in rows:
            row.status = "uncertain"
            row.error_kind = "stale_sending"
        return len(rows)


def expire_stale_pending(limit: int = 500) -> int:
    """Clear expired backlog separately so it cannot delay fresh greetings."""
    now = utc_now()
    with session() as s, s.begin():
        ids = s.scalars(select(GreetingEvent.id).where(
            GreetingEvent.status.in_(("pending", "reserved")),
            or_(GreetingEvent.deadline_at.is_(None), GreetingEvent.deadline_at <= now))
            .order_by(GreetingEvent.id).limit(max(1, min(int(limit), 1000)))
            .with_for_update(skip_locked=True)).all()
        if ids:
            s.execute(update(GreetingEvent).where(GreetingEvent.id.in_(ids),
                GreetingEvent.status.in_(("pending", "reserved"))).values(
                status="expired", error_kind="deadline"))
        return len(ids)


def snapshot() -> dict:
    with session() as s, s.begin():
        config = _config_tx(s)
        variants = s.scalars(select(GreetingVariant).order_by(GreetingVariant.position, GreetingVariant.id)).all()
        projects = s.execute(select(Offer.id, Offer.title, Offer.channel_id, GreetingProject.enabled)
                             .outerjoin(GreetingProject, GreetingProject.offer_id == Offer.id)
                             .where(Offer.is_open.is_(True), Offer.auto_start_queued.is_(False))
                             .order_by(Offer.id.desc()).limit(30)).all()
        return {
            "enabled": bool(config.enabled), "until": config.enabled_until,
            "quota": int(config.recipients_per_batch), "batch_size": int(config.batch_size),
            "revision": int(config.revision),
            "epoch": int(config.selection_epoch), "errors": int(config.consecutive_errors),
            "last_error": config.last_error or "",
            "variants": [{"id": int(v.id), "position": int(v.position), "text": v.text,
                          "photo": v.photo_file_id or "", "button_text": v.button_text or "",
                          "button_url": v.button_url or ""} for v in variants],
            "projects": [{"id": int(r[0]), "title": r[1], "channel_id": int(r[2]),
                          "enabled": bool(r[3])} for r in projects],
        }


@_serialized
def set_enabled(enabled: bool, actor_id: int, *, minutes: int | None = None,
                expected_revision: int | None = None) -> dict:
    if enabled and not HUB_FEATURES.greetings:
        raise ValueError(disabled_action_message("greetings"))
    if minutes is not None and not 1 <= int(minutes) <= 525600:
        raise ValueError("Срок должен быть от 1 минуты до 1 года.")
    with session() as s, s.begin():
        config = _config_tx(s, lock=True)
        if expected_revision is not None and config.revision != expected_revision:
            raise ValueError("Настройки изменились. Проверьте экран и подтвердите ещё раз.")
        if enabled:
            if not s.scalar(select(GreetingVariant.id).limit(1)):
                raise ValueError("Сначала добавьте текст приветствия.")
            if not s.scalar(select(GreetingProject.offer_id).join(Offer, Offer.id == GreetingProject.offer_id)
                            .where(GreetingProject.enabled.is_(True), Offer.is_open.is_(True)).limit(1)):
                raise ValueError("Сначала включите приветствия хотя бы в одном открытом проекте.")
            config.selection_epoch += 1
            config.batch_cursor = 0
            config.batch_cursor_v2 = 0
            config.batch_positions = "[]"
            config.variant_cursor = 0
            config.variant_order = "[]"
            config.consecutive_errors = 0
            config.last_error = ""
            config.auto_disabled_at = None
        config.enabled = bool(enabled)
        if not enabled:
            s.execute(update(GreetingEvent)
                      .where(GreetingEvent.status.in_(("pending", "reserved")))
                      .values(status="cancelled"))
        config.enabled_until = utc_now() + timedelta(minutes=int(minutes)) if enabled and minutes else None
        config.updated_by = int(actor_id)
        config.updated_at = utc_now()
        config.revision += 1
        return {"revision": config.revision, "enabled": config.enabled}


@_serialized
def set_quota(quota: int, actor_id: int, batch_size: int = 10) -> None:
    if not 1 <= int(batch_size) <= 20 or not 0 <= int(quota) <= int(batch_size):
        raise ValueError("Укажите число получателей от 0 до размера группы (1–20).")
    with session() as s, s.begin():
        config = _config_tx(s, lock=True)
        config.recipients_per_batch = int(quota)
        config.batch_size = int(batch_size)
        config.recipients_per_ten = min(int(quota), 10)  # legacy column
        config.batch_cursor = 0
        config.batch_cursor_v2 = 0
        config.batch_positions = "[]"
        config.batch_number += 1
        config.revision += 1
        config.updated_by = actor_id
        config.updated_at = utc_now()


@_serialized
def set_project(offer_id: int, enabled: bool, actor_id: int) -> None:
    with session() as s, s.begin():
        config = _config_tx(s, lock=True)
        offer = s.get(Offer, int(offer_id))
        if not offer or not offer.is_open or offer.auto_start_queued:
            raise ValueError("Проект закрыт или ещё не запущен.")
        project = s.get(GreetingProject, int(offer_id))
        if project is None:
            project = GreetingProject(offer_id=int(offer_id))
        project.enabled = bool(enabled)
        if not enabled:
            s.execute(update(GreetingEvent)
                      .where(GreetingEvent.offer_id == int(offer_id),
                             GreetingEvent.status.in_(("pending", "reserved")))
                      .values(status="cancelled_project"))
        project.updated_at = utc_now()
        project.updated_by = int(actor_id)
        config.revision += 1
        s.add(project)


@_serialized
def save_variant(variant_id: int | None, *, text: str, photo: str = "",
                 button_text: str = "", button_url: str = "", actor_id: int) -> int:
    text = validate_text(text)
    button_text, button_url = validate_button(button_text, button_url)
    if len(photo) > 1024:
        raise ValueError("Некорректный файл фотографии.")
    with session() as s, s.begin():
        config = _config_tx(s, lock=True)
        row = s.get(GreetingVariant, int(variant_id)) if variant_id else None
        if variant_id and row is None:
            raise ValueError("Вариант не найден.")
        if row is None:
            count = int(s.scalar(select(func.count()).select_from(GreetingVariant)) or 0)
            if count >= MAX_VARIANTS:
                raise ValueError("Можно создать не более пяти вариантов.")
            row = GreetingVariant(position=count + 1, text=text)
            s.add(row)
        row.text, row.photo_file_id = text, photo
        row.button_text, row.button_url = button_text, button_url
        row.updated_at = utc_now()
        config.variant_order = "[]"
        config.variant_cursor = 0
        config.revision += 1
        config.updated_by = actor_id
        s.flush()
        return int(row.id)


@_serialized
def remove_variant(variant_id: int, actor_id: int) -> None:
    with session() as s, s.begin():
        config = _config_tx(s, lock=True)
        row = s.get(GreetingVariant, int(variant_id))
        if row is None:
            raise ValueError("Вариант не найден.")
        if config.enabled and int(s.scalar(select(func.count()).select_from(GreetingVariant)) or 0) == 1:
            raise ValueError("Нельзя удалить единственный вариант при включённых приветствиях.")
        s.delete(row)
        config.variant_order = "[]"
        config.variant_cursor = 0
        config.revision += 1
        config.updated_by = actor_id


def parse_blacklist(raw: str) -> tuple[list[int], list[str], list[str]]:
    ids, names, errors = [], [], []
    for token in re.split(r"[\s,;]+", raw.strip()):
        if not token:
            continue
        token = token.strip().removeprefix("https://t.me/").removeprefix("http://t.me/")
        if token.lower().startswith("tg://user?id="):
            token = token.split("=", 1)[1]
        if _IDS.fullmatch(token) and 0 < int(token) <= MAX_USER_ID:
            ids.append(int(token))
        elif _USERNAME.fullmatch(token.lstrip("@")):
            names.append(token.lstrip("@").lower())
        else:
            errors.append(token[:50])
    return sorted(set(ids)), sorted(set(names)), errors


def add_blacklist(ids: list[int], names: list[str], actor_id: int) -> tuple[int, int]:
    added_ids = added_names = 0
    with session() as s, s.begin():
        for user_id in sorted(set(ids)):
            exemption = s.get(GreetingAdminBlacklistExemption, int(user_id))
            if exemption is not None:
                if not is_owner(actor_id):
                    raise ValueError("Изменять исключения администраторов может только владелец.")
                s.delete(exemption)
            row = s.get(GreetingBlacklistId, int(user_id))
            if row is None:
                s.add(GreetingBlacklistId(user_tg_id=int(user_id), added_by=actor_id))
                added_ids += 1
            elif row.source == "username_match":
                # An explicit ID rule must outlive removal of its username rule.
                row.source = "manual"
                row.added_by = int(actor_id)
                added_ids += 1
        for name in sorted(set(names)):
            name = name.lower().lstrip("@")
            if not _USERNAME.fullmatch(name):
                continue
            if not s.get(GreetingBlacklistUsername, name):
                s.add(GreetingBlacklistUsername(username=name, added_by=actor_id))
                added_names += 1
    return added_ids, added_names


def blacklist_page(page: int, size: int = 10) -> dict:
    with session() as s:
        ids = s.scalars(select(GreetingBlacklistId).order_by(GreetingBlacklistId.added_at.desc())
                        .offset(max(page, 0) * size).limit(size)).all()
        names = s.scalars(select(GreetingBlacklistUsername).order_by(GreetingBlacklistUsername.username)
                          .offset(max(page, 0) * size).limit(size)).all()
        return {"ids": [(x.user_tg_id, x.username, x.source) for x in ids],
                "names": [x.username for x in names],
                "id_count": int(s.scalar(select(func.count()).select_from(GreetingBlacklistId)) or 0),
                "name_count": int(s.scalar(select(func.count()).select_from(GreetingBlacklistUsername)) or 0)}


def _blacklist_username(column):
    return func.lower(func.ltrim(func.trim(column), "@"))


def parse_blacklist_search(raw: str) -> tuple[str, str]:
    value = str(raw or "").strip()
    for prefix in ("https://t.me/", "http://t.me/", "t.me/"):
        if value.lower().startswith(prefix):
            value = value[len(prefix):].rstrip("/")
            break
    if value.isascii() and value.isdigit():
        if len(value) <= 16 and 0 < int(value) <= MAX_USER_ID:
            return "id", str(int(value))
        raise ValueError("Введите положительный Telegram ID не больше 4503599627370495.")
    username = value.removeprefix("@")
    if not _USERNAME.fullmatch(username):
        raise ValueError("Введите один Telegram ID или @username, например 123456789 или @example.")
    return "username", username.lower()


def search_blacklist(
    raw: str,
    page: int = 0,
    size: int = 10,
    *,
    known_usernames: tuple[str, ...] = (),
) -> dict:
    """Find exact rules and known identity names without contacting Telegram."""
    kind, value = parse_blacklist_search(raw)
    size = max(1, min(int(size), 10))
    sources = (
        (GreetingBlacklistId.user_tg_id, GreetingBlacklistId.username),
        (ChannelAdminPerson.user_tg_id, ChannelAdminPerson.username),
        (Worker.tg_id, Worker.username),
        (AudienceAccount.user_tg_id, AudienceAccount.username),
        (GreetingContact.user_tg_id, GreetingContact.username),
    )
    columns = [name for _, name in sources]
    effective_name = func.coalesce(*(
        func.nullif(_blacklist_username(column), "") for column in columns
    ))
    ids = (select(GreetingBlacklistId.user_tg_id, effective_name.label("username"),
                  GreetingBlacklistId.source)
        .select_from(GreetingBlacklistId)
        .outerjoin(ChannelAdminPerson, ChannelAdminPerson.user_tg_id == GreetingBlacklistId.user_tg_id)
        .outerjoin(Worker, Worker.tg_id == GreetingBlacklistId.user_tg_id)
        .outerjoin(AudienceAccount, AudienceAccount.user_tg_id == GreetingBlacklistId.user_tg_id)
        .outerjoin(GreetingContact, GreetingContact.user_tg_id == GreetingBlacklistId.user_tg_id))
    with session() as s:
        if kind == "id":
            # Keep already resolved names during this search, so deleting an ID
            # cannot hide a separate username rule that still blocks the person.
            usernames = {
                name.lower() for name in known_usernames
                if isinstance(name, str) and _USERNAME.fullmatch(name)
            }
            found_names = s.scalars(union_all(*(
                select(name).where(user_id == int(value)) for user_id, name in sources
            )))
            for name in found_names:
                normalized = str(name or "").strip().lstrip("@").lower()
                if _USERNAME.fullmatch(normalized):
                    usernames.add(normalized)
            ids = ids.where(GreetingBlacklistId.user_tg_id == int(value))
        else:
            usernames = {value}
            ids = ids.where(or_(*(_blacklist_username(column) == value for column in columns)))
        names = select(GreetingBlacklistUsername.username).where(
            _blacklist_username(GreetingBlacklistUsername.username).in_(sorted(usernames)))
        id_count = int(s.scalar(select(func.count()).select_from(ids.subquery())) or 0)
        name_count = int(s.scalar(select(func.count()).select_from(names.subquery())) or 0)
        pages = max(1, (max(id_count, name_count) + size - 1) // size)
        page = max(0, min(int(page), pages - 1))
        return {
            "query": value if kind == "id" else "@" + value,
            "usernames": sorted(usernames), "page": page, "pages": pages,
            "ids": [tuple(row) for row in s.execute(ids.order_by(
                GreetingBlacklistId.user_tg_id).offset(page * size).limit(size))],
            "names": list(s.scalars(names.order_by(
                GreetingBlacklistUsername.username).offset(page * size).limit(size))),
            "id_count": id_count, "name_count": name_count,
        }


def remove_blacklist(kind: str, value: str, *, actor_id: int | None = None) -> bool:
    with session() as s, s.begin():
        if kind == "id" and value.isdigit():
            from channel_admin_service import restore_admin_blacklist_tx
            # Match scan lock order, including old rows whose person record
            # exists but has not yet been marked as a confirmed administrator.
            s.scalar(select(ChannelAdminPerson.user_tg_id).where(
                ChannelAdminPerson.user_tg_id == int(value)).with_for_update())
            restore_admin_blacklist_tx(s, user_tg_id=int(value))
        elif kind == "username":
            from channel_admin_service import restore_admin_blacklist_tx
            restore_admin_blacklist_tx(s)
        name = value.strip().lower().lstrip("@")
        row = (s.scalar(select(GreetingBlacklistId).where(
                   GreetingBlacklistId.user_tg_id == int(value)).with_for_update()
                   .execution_options(populate_existing=True)) if kind == "id" and value.isdigit()
               else s.scalar(select(GreetingBlacklistUsername).where(
                   _blacklist_username(GreetingBlacklistUsername.username) == name).limit(1))
               if kind == "username" else None)
        if row is None:
            return False
        if kind == "id" and row.source == "channel_admin":
            if not is_owner(actor_id):
                return False
            if s.get(GreetingAdminBlacklistExemption, int(value)) is None:
                s.add(GreetingAdminBlacklistExemption(
                    user_tg_id=int(value), added_by=int(actor_id)))
        if kind == "username":
            s.execute(delete(GreetingBlacklistId).where(
                GreetingBlacklistId.source == "username_match",
                _blacklist_username(GreetingBlacklistId.username) == name))
            s.execute(delete(GreetingBlacklistUsername).where(
                _blacklist_username(GreetingBlacklistUsername.username) == name))
        else:
            s.delete(row)
        return True


def clear_blacklist() -> int:
    with session() as s, s.begin():
        from channel_admin_service import restore_admin_blacklist_tx
        restore_admin_blacklist_tx(s)
        ids = s.execute(delete(GreetingBlacklistId).where(
            GreetingBlacklistId.source.in_(("manual", "username_match", "legacy_import"))))
        names = s.execute(delete(GreetingBlacklistUsername))
        return int(ids.rowcount or 0) + int(names.rowcount or 0)


def outcome_summary() -> dict[str, int]:
    """Compact 24-hour delivery picture for the greeting dashboard."""
    cutoff = utc_now() - timedelta(hours=24)
    with session() as s:
        counts = dict(s.execute(
            select(GreetingEvent.status, func.count())
            .where(GreetingEvent.received_at >= cutoff)
            .group_by(GreetingEvent.status)
        ).all())
    return {
        "total": sum(int(value) for value in counts.values()),
        "sent": int(counts.get("sent", 0)),
        "failed": int(counts.get("failed", 0)),
        "uncertain": int(counts.get("uncertain", 0)),
        "skipped": sum(int(value) for status, value in counts.items() if status.startswith("skipped_")),
        "pending": sum(int(counts.get(status, 0)) for status in ("pending", "reserved", "sending")),
    }


def report() -> dict:
    now = utc_now()
    with session() as s:
        buckets = {}
        for label, cutoff in (("today", now.replace(hour=0, minute=0, second=0, microsecond=0)),
                              ("week", now - timedelta(days=7)), ("all", None)):
            stmt = select(GreetingEvent.status, func.count()).group_by(GreetingEvent.status)
            if cutoff:
                stmt = stmt.where(GreetingEvent.received_at >= cutoff)
            buckets[label] = dict(s.execute(stmt).all())
        recent = s.scalars(select(GreetingEvent).order_by(GreetingEvent.id.desc()).limit(8)).all()
        days = s.execute(select(func.date(GreetingEvent.received_at), GreetingEvent.status, func.count())
                         .where(GreetingEvent.received_at >= now - timedelta(days=7))
                         .group_by(func.date(GreetingEvent.received_at), GreetingEvent.status)
                         .order_by(func.date(GreetingEvent.received_at))).all()
        offers = s.execute(select(GreetingEvent.offer_id, GreetingEvent.status, func.count())
                           .group_by(GreetingEvent.offer_id, GreetingEvent.status)
                           .order_by(func.count().desc()).limit(30)).all()
        hours = s.execute(select(func.date(GreetingEvent.received_at),
                                 extract("hour", GreetingEvent.received_at),
                                 GreetingEvent.status, func.count())
                          .where(GreetingEvent.received_at >= now - timedelta(hours=24))
                          .group_by(func.date(GreetingEvent.received_at),
                                    extract("hour", GreetingEvent.received_at),
                                    GreetingEvent.status)
                          .order_by(func.date(GreetingEvent.received_at),
                                    extract("hour", GreetingEvent.received_at))).all()
        sources = s.execute(select(GreetingEvent.source_kind, GreetingEvent.status, func.count())
                            .group_by(GreetingEvent.source_kind, GreetingEvent.status)).all()
        links = s.execute(select(GreetingEvent.invite_code, GreetingEvent.source_kind,
                                 GreetingEvent.status, func.count())
                          .where(GreetingEvent.invite_code != "")
                          .group_by(GreetingEvent.invite_code, GreetingEvent.source_kind,
                                    GreetingEvent.status)
                          .order_by(func.count().desc()).limit(15)).all()
        errors = s.execute(select(GreetingEvent.error_kind, func.count())
                           .where(GreetingEvent.error_kind != "",
                                  GreetingEvent.status.in_(("failed", "uncertain")),
                                  GreetingEvent.received_at >= now - timedelta(days=7))
                           .group_by(GreetingEvent.error_kind)
                           .order_by(func.count().desc()).limit(20)).all()
        skips = s.execute(select(GreetingEvent.status, func.count())
                          .where(GreetingEvent.status.startswith("skipped_"),
                                 GreetingEvent.received_at >= now - timedelta(days=7))
                          .group_by(GreetingEvent.status)
                          .order_by(func.count().desc())).all()
        return {"buckets": buckets, "recent": [(int(x.id), x.status, x.user_tg_id,
                   x.source_kind, x.offer_id, x.error_kind) for x in recent],
                "days": [tuple(x) for x in days], "offers": [tuple(x) for x in offers],
                "hours": [tuple(x) for x in hours], "sources": [tuple(x) for x in sources],
                "links": [tuple(x) for x in links], "errors": [tuple(x) for x in errors],
                "skips": [tuple(x) for x in skips]}


def export_csv_parts(directory: str | Path, *, max_bytes: int = 20_000_000) -> list[Path]:
    """Stream a fixed journal snapshot to bounded CSV parts for Telegram."""
    root = Path(directory)
    root.mkdir(parents=True, exist_ok=True)
    paths: list[Path] = []
    header = ("id", "событие", "статус", "проект", "канал", "код ссылки", "ссылка", "telegram_id", "username",
              "дата события UTC", "дата отправки UTC", "ошибка", "message_id")
    file = None
    try:
        with session() as s:
            high_id = int(s.scalar(select(func.max(GreetingEvent.id))) or 0)
            rows = s.execute(select(GreetingEvent).where(GreetingEvent.id <= high_id)
                             .order_by(GreetingEvent.id).execution_options(yield_per=500))
            for row in rows:
                if file is None or file.tell() >= max_bytes:
                    if file is not None:
                        file.close()
                    path = root / f"greeting_journal_{len(paths) + 1:03d}.csv"
                    file = path.open("w", encoding="utf-8-sig", newline="")
                    paths.append(path)
                    writer = csv.writer(file)
                    writer.writerow(header)
                x = row[0]
                writer.writerow((x.id, x.source_kind, x.status, x.offer_id, x.channel_id,
                                 x.invite_code, x.invite_link,
                                 x.user_tg_id, x.username or "", x.event_at, x.sent_at or "",
                                 x.error_kind, x.telegram_message_id or ""))
        if file is None:
            path = root / "greeting_journal_001.csv"
            with path.open("w", encoding="utf-8-sig", newline="") as empty:
                csv.writer(empty).writerow(header)
            paths.append(path)
        return paths
    finally:
        if file is not None and not file.closed:
            file.close()


def record_private_interaction(user_tg_id: int, username: str | None, *, kind: str = "message",
                               source_key: str | None = None) -> bool:
    """A join event alone never grants a campaign contact; a private reply does."""
    if not HUB_FEATURES.greetings:
        return False
    if kind not in {"message", "callback"}:
        return False
    with session() as s, s.begin():
        if not s.scalar(select(GreetingEvent.id).where(
            GreetingEvent.user_tg_id == int(user_tg_id),
            GreetingEvent.status.in_(("sent", "uncertain"))).limit(1)):
            return False
        if source_key:
            key = str(source_key)[:160]
            if s.get(GreetingInteraction, key):
                return False
            s.add(GreetingInteraction(source_key=key, user_tg_id=int(user_tg_id),
                                      occurred_at=utc_now()))
        row = s.get(GreetingContact, int(user_tg_id))
        now = utc_now()
        if row is None:
            row = GreetingContact(user_tg_id=int(user_tg_id), first_interaction_at=now,
                                  last_interaction_at=now, interaction_count=0)
        row.username = str(username or "")[:64] or None
        row.last_interaction_at = now
        row.interaction_count += 1
        row.can_message = True
        row.last_error = ""
        s.add(row)
        return True


def mark_contact_available(user_tg_id: int, available: bool, reason: str = "") -> None:
    with session() as s, s.begin():
        row = s.get(GreetingContact, int(user_tg_id))
        if row:
            row.can_message = bool(available)
            row.last_error = str(reason or "")[:48]


def is_external_recipient(user_tg_id: int) -> bool:
    if not HUB_FEATURES.greetings:
        return False
    with session() as s:
        user_id = int(user_tg_id)
        if user_id in {int(x) for x in CFG.ADMIN_IDS}:
            return False
        # Most private chats have no greeting history. Check that indexed path
        # first so routine worker updates do not query team tables twice.
        if not s.scalar(select(GreetingEvent.id).where(
            GreetingEvent.user_tg_id == user_id,
            GreetingEvent.status.in_(("reserved", "sending", "sent", "uncertain"))).limit(1)):
            return False
        if s.scalar(select(Worker.id).where(Worker.tg_id == user_id,
                                            Worker.is_approved.is_(True)).limit(1)):
            return False
        if s.scalar(select(TeamLeadRole.worker_id).join(Worker, Worker.id == TeamLeadRole.worker_id)
                    .where(Worker.tg_id == user_id, TeamLeadRole.is_active.is_(True)).limit(1)):
            return False
        return True
