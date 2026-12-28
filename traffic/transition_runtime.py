"""Durable transition-channel automation for traffer bridge posts."""

from __future__ import annotations

import asyncio
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
import json
import logging
import os
from pathlib import Path
import re
import threading
import time
from typing import Any, Awaitable, Callable
from uuid import uuid4

from aiogram.exceptions import (
    TelegramAPIError,
    TelegramBadRequest,
    TelegramForbiddenError,
    TelegramNotFound,
    TelegramNetworkError,
    TelegramRetryAfter,
    TelegramServerError,
)
from aiogram.methods.base import TelegramMethod
from aiogram.types import (
    InlineKeyboardMarkup,
    InputRichMessage,
    LinkPreviewOptions,
    Message,
    MessageEntity,
)
from sqlalchemy import and_, case, delete, func, or_, select, update
from sqlalchemy.exc import IntegrityError

from config import CFG
from platform_access import policy
from db import (
    InviteLinkRevocation,
    LinkPermission,
    OFFER_LIFECYCLE_DB_LOCK,
    Offer,
    Setting,
    TransitionAlert,
    TransitionAlertDelivery,
    TransitionChannel,
    TransitionJob,
    TransitionLinkHistory,
    TransitionPostCandidate,
    Worker,
    WorkerNotification,
    WorkerOfferLink,
    WorkerUnitRate,
    begin_sqlite_immediate,
    get_setting,
    session,
    set_setting,
)
from funnel_service import trusted_bot_urls
from offer_tool_links import (
    channel_routes,
    TRANSITION, active_links, assigned_link, known_offer_link, link_permissions,
    transition_offer, transition_selection, transition_selection_key, valid_link,
)
from telegram_mutations import telegram_mutation_gate
from traffic_link_policy import (
    RESTRICTED, access as link_access, clean_snapshot, fallback_offer_url, is_allowed, known_urls, reference_key,
    snapshot_references,
)
from transition_posts import (
    classify_snapshot_links,
    distinct_snapshot_urls,
    link_fingerprint,
    normalize_url,
    replace_snapshot_link,
    rich_message_to_input,
    snapshot_fingerprint,
    snapshot_json,
)


LINK_CONTROL_SETTING_KEY = "transition_link_control_enabled"
AUTOMATION_SETTING_KEY = "transition_automation_enabled"
BACKGROUND_TELEGRAM_PRIORITY = 10
LINK_CONTROL_ALERT_KINDS = ("multiple_links", "unknown_link", "foreign_link")
OFFER_SELECTION_REQUIRED = (
    "Выберите новый оффер. Бот обновит ссылку в привязанной публикации."
)
OFFER_REPLACEMENT_QUEUED = "Обновление ссылки в очереди."
TRANSITION_CANDIDATE_LIMIT = 20
TRANSITION_POST_SPOOL_DIR = (
    Path(__file__).resolve().parent / ".runtime" / "transition-post-inbox"
)
_TRANSITION_POST_INGEST_LOCK = threading.Lock()
_TRANSITION_SEQUENCE_LOCK = threading.Lock()
_LAST_TRANSITION_INGEST_SEQUENCE = 0
AWAITING_SYNC_REASONS = (
    "awaiting_post_sync",
    "awaiting_post_sync_manual_off",
    "awaiting_post_sync_multiple_offers",
)

_ADMIN_DISABLED_NOTICE = (
            "○ Автозамена в переходнике отключена\n\n"
    "Администратор временно отключил эту функцию для всей команды. Бот больше "
    "не меняет ссылку в привязанном посте — меняй ссылки новых офферов вручную.\n\n"
    "Данные сохранены: канал и выбранный пост остаются привязанными. Когда функция "
    "снова станет доступна, включи автозамену вручную в профиле."
)
_ADMIN_REENABLED_PENDING_NOTICE = (
    "▷ Автозамена снова доступна\n\n"
    "Функция снова доступна в профиле, но твой переходник остался выключенным — "
    "бот не включает редактирование поста без твоего решения.\n\n"
    "Что сделать: открой «Профиль» → «Переходник» и включи автозамену. До этого "
    "меняй ссылки новых офферов вручную."
)
TRANSITION_WORKER_SUPPORT_TEXT = (
    "Если не удаётся подключить или восстановить переходник, обратись к "
    "администратору — он поможет."
)


class TransitionContextChanged(RuntimeError):
    """The post or transition state changed while a queued edit was waiting."""


class RemoteInviteCheckpointError(RuntimeError):
    """Telegram returned a URL but its immediate durable checkpoint failed."""

    def __init__(self, chat_id: int, invite_url: str, cause: Exception):
        super().__init__(f"Remote invite checkpoint failed: {cause}")
        self.chat_id = int(chat_id)
        self.invite_url = str(invite_url or "")


class RemoteInviteOutcomeUnknown(RuntimeError):
    """A create request may have reached Telegram but returned no usable URL."""


def _with_worker_support(text: str) -> str:
    value = str(text or "").strip()
    if TRANSITION_WORKER_SUPPORT_TEXT in value:
        return value
    return f"{value}\n\n{TRANSITION_WORKER_SUPPORT_TEXT}"


class _EditRichMessageText(TelegramMethod[Message]):
    """Edit a rich message without requiring a separate text field."""

    __returning__ = Message
    __api_method__ = "editMessageText"

    chat_id: int | str
    message_id: int
    rich_message: InputRichMessage
    link_preview_options: LinkPreviewOptions | None = None
    reply_markup: InlineKeyboardMarkup | None = None


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def spool_channel_post_update(
    *,
    channel_id: int,
    message_id: int,
    snapshot: dict[str, Any],
    channel_title: str = "",
    channel_username: str = "",
    ingest_sequence: int | None = None,
) -> Path:
    """Atomically persist a channel update before acknowledging Telegram."""
    spool_dir = TRANSITION_POST_SPOOL_DIR
    spool_dir.mkdir(parents=True, exist_ok=True)
    sequence = max(
        int(
            ingest_sequence
            if ingest_sequence is not None
            else new_channel_post_ingest_sequence()
        ),
        1,
    )
    payload = {
        "channel_id": int(channel_id),
        "message_id": int(message_id),
        "snapshot": dict(snapshot or {}),
        "channel_title": str(channel_title or "")[:255],
        "channel_username": str(channel_username or "").lstrip("@")[:64],
        "received_at": utc_now().isoformat(),
        "ingest_sequence": sequence,
    }
    final_path = spool_dir / (
        f"{sequence:020d}_{abs(int(channel_id))}_{int(message_id)}_"
        f"{uuid4().hex}.json"
    )
    temporary_path = final_path.with_suffix(".tmp")
    try:
        with temporary_path.open("w", encoding="utf-8", newline="") as handle:
            handle.write(
                json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
            )
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary_path, final_path)
        # On the Linux VPS, fsync the directory entry as well.  The guarded
        # fallback keeps local Windows development compatible.
        directory_flag = getattr(os, "O_DIRECTORY", 0)
        if directory_flag:
            try:
                directory_fd = os.open(str(spool_dir), os.O_RDONLY | directory_flag)
                try:
                    os.fsync(directory_fd)
                finally:
                    os.close(directory_fd)
            except OSError:
                logging.warning("Could not fsync transition inbox directory")
    finally:
        try:
            temporary_path.unlink()
        except FileNotFoundError:
            pass
    return final_path


def new_channel_post_ingest_sequence() -> int:
    """Return the local monotonic-enough ordering token used by direct/spool paths."""
    global _LAST_TRANSITION_INGEST_SEQUENCE
    with _TRANSITION_SEQUENCE_LOCK:
        _LAST_TRANSITION_INGEST_SEQUENCE = max(
            int(time.time_ns()),
            int(_LAST_TRANSITION_INGEST_SEQUENCE) + 1,
            1,
        )
        return int(_LAST_TRANSITION_INGEST_SEQUENCE)


def _spool_path_sequence(path: Path) -> int:
    try:
        return max(int(path.name.split("_", 1)[0]), 1)
    except (TypeError, ValueError):
        return 1


def discard_spooled_channel_post(path: str | Path) -> None:
    """Remove only a known inbox JSON file after its database commit."""
    candidate = Path(path).resolve()
    spool_dir = TRANSITION_POST_SPOOL_DIR.resolve()
    if candidate.parent != spool_dir or candidate.suffix.lower() != ".json":
        raise ValueError("Refusing to remove a file outside the transition inbox")
    try:
        candidate.unlink()
    except FileNotFoundError:
        pass


def drain_spooled_channel_posts(*, limit: int = 100) -> int:
    """Replay persisted channel updates oldest-first and stop on DB failure."""
    if not automation_enabled():
        return 0
    spool_dir = TRANSITION_POST_SPOOL_DIR
    if not spool_dir.exists():
        return 0
    processed = 0
    for path in sorted(spool_dir.glob("*.json"))[: max(int(limit), 1)]:
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(payload, dict) or not isinstance(payload.get("snapshot"), dict):
                raise ValueError("invalid transition post inbox payload")
            record_channel_post(
                channel_id=int(payload["channel_id"]),
                message_id=int(payload["message_id"]),
                snapshot=dict(payload["snapshot"]),
                channel_title=str(payload.get("channel_title") or ""),
                channel_username=str(payload.get("channel_username") or ""),
                ingest_sequence=int(
                    payload.get("ingest_sequence") or _spool_path_sequence(path)
                ),
            )
            discard_spooled_channel_post(path)
            processed += 1
        except (KeyError, TypeError, ValueError, json.JSONDecodeError):
            logging.exception("Invalid transition inbox file %s", path.name)
            invalid_path = path.with_suffix(".invalid")
            try:
                path.replace(invalid_path)
            except FileNotFoundError:
                pass
        except Exception:
            logging.exception("Could not replay transition inbox file %s", path.name)
            break
    return processed


def count_spooled_channel_posts() -> int:
    """Return the number of durable channel updates still waiting for the DB."""
    spool_dir = TRANSITION_POST_SPOOL_DIR
    if not spool_dir.exists():
        return 0
    return sum(1 for _path in spool_dir.glob("*.json"))


def has_pending_spooled_channel_post(channel_id: int, message_id: int) -> bool:
    """Return True while a newer durable snapshot may not be in PostgreSQL yet."""
    spool_dir = TRANSITION_POST_SPOOL_DIR
    if not spool_dir.exists():
        return False
    pattern = f"*_{abs(int(channel_id))}_{int(message_id)}_*.json"
    return next(spool_dir.glob(pattern), None) is not None


def due_access_check_transition_id(*, excluded_ids: tuple[int, ...] = ()) -> int | None:
    """Pick one enabled transition whose Telegram access should be rechecked."""
    now = utc_now()
    healthy_cutoff = now - timedelta(
        minutes=int(CFG.TRANSITION_ACCESS_CHECK_INTERVAL_MINUTES)
    )
    retry_cutoff = now - timedelta(
        minutes=int(CFG.TRANSITION_ACCESS_RETRY_MINUTES)
    )
    due_condition = or_(
        TransitionChannel.last_checked_at.is_(None),
        and_(
            TransitionChannel.status == "no_rights",
            TransitionChannel.last_checked_at <= retry_cutoff,
        ),
        and_(
            or_(
                TransitionChannel.status.is_(None),
                TransitionChannel.status != "no_rights",
            ),
            TransitionChannel.last_checked_at <= healthy_cutoff,
        ),
    )
    with session() as s:
        if not automation_enabled_tx(s):
            return None
        query = (
            select(TransitionChannel.id)
            .join(Worker, Worker.id == TransitionChannel.worker_id)
            .where(TransitionChannel.auto_replace_enabled == True)  # noqa: E712
            .where(Worker.is_approved == True)  # noqa: E712
            .where(Worker.is_blocked == False)  # noqa: E712
            .where(due_condition)
            .order_by(
                case((TransitionChannel.status == "no_rights", 0), else_=1),
                TransitionChannel.last_checked_at.asc().nullsfirst(),
                TransitionChannel.id.asc(),
            )
            .limit(1)
        )
        excluded = tuple(sorted({int(value) for value in excluded_ids}))
        if excluded:
            query = query.where(TransitionChannel.id.not_in(excluded))
        transition_id = s.scalar(query)
        return int(transition_id) if transition_id is not None else None


def _setting_value_is_enabled(value: object, *, default: bool = True) -> bool:
    normalized = str(value or "").strip().lower()
    if normalized in {"0", "false", "no", "off"}:
        return False
    if normalized in {"1", "true", "yes", "on"}:
        return True
    return bool(default)


def automation_enabled_tx(s) -> bool:
    """Read the global transition switch inside the caller's transaction."""
    raw = s.scalar(
        select(Setting.value)
        .where(Setting.key == AUTOMATION_SETTING_KEY)
        .limit(1)
    )
    return _setting_value_is_enabled(raw, default=True)


def automation_enabled() -> bool:
    """Return whether workers may see and use transition automation."""
    with session() as s:
        return automation_enabled_tx(s)


def awaiting_sync_reason_for_transition(transition: TransitionChannel) -> str:
    """Preserve the user's intended switch state across an unobserved period."""
    reason = str(transition.disabled_reason or "")
    if reason in {"worker_disabled", "awaiting_post_sync_manual_off"}:
        return "awaiting_post_sync_manual_off"
    return "awaiting_post_sync"


def set_automation_enabled(enabled: bool) -> dict[str, Any]:
    """Persist the global switch and safely converge every connected transition."""
    requested = bool(enabled)
    notification_ids: list[int] = []
    disabled_count = 0
    now = utc_now()
    with session() as s:
        setting = s.scalar(
            select(Setting)
            .where(Setting.key == AUTOMATION_SETTING_KEY)
            .limit(1)
            .with_for_update()
        )
        previous = _setting_value_is_enabled(
            setting.value if setting is not None else None,
            default=True,
        )
        changed = previous != requested
        if setting is None:
            setting = Setting(
                key=AUTOMATION_SETTING_KEY,
                value="1" if requested else "0",
            )
        else:
            setting.value = "1" if requested else "0"
        s.add(setting)

        if not requested:
            if changed:
                s.execute(
                    update(WorkerNotification)
                    .where(WorkerNotification.category.like("transition_%"))
                    .where(WorkerNotification.status.in_(("pending", "retry")))
                    .values(
                        status="superseded",
                        next_attempt_at=None,
                        last_error=(
                            "Глобальное отключение автозамены заменило предыдущее "
                            "уведомление переходника."
                        ),
                    )
                )
            if changed:
                transitions = s.scalars(
                    select(TransitionChannel)
                    .order_by(TransitionChannel.id.asc())
                    .with_for_update()
                ).all()
                for transition in transitions:
                    was_enabled = bool(transition.auto_replace_enabled)
                    transition.auto_replace_enabled = False
                    transition.disabled_reason = (
                        "awaiting_post_sync_manual_off"
                        if was_enabled
                        else awaiting_sync_reason_for_transition(transition)
                    )
                    if str(transition.status or "") not in {
                        "awaiting_link",
                        "no_rights",
                        "missing",
                        "content_error",
                        "error",
                    }:
                        transition.status = "awaiting_sync"
                        transition.status_reason = (
                            "Нужна новая синхронизация поста после периода, "
                            "когда функция была отключена."
                        )
                    transition.updated_at = now
                    transition.last_ingest_sequence = max(
                        int(transition.last_ingest_sequence or 0),
                        new_channel_post_ingest_sequence(),
                    )
                    transition.version = int(transition.version or 0) + 1
                    s.add(transition)
                    cancel_transition_jobs_tx(
                        s,
                        int(transition.id),
                        "Автозамена глобально отключена администратором.",
                    )
                    if was_enabled:
                        notification_id = _queue_worker_notice_tx(
                            s,
                            int(transition.worker_id),
                            category=(
                                f"transition_admin_disabled:{int(transition.id)}:"
                                f"{int(transition.version)}"
                            ),
                            text=_ADMIN_DISABLED_NOTICE,
                        )
                        if notification_id is not None:
                            notification_ids.append(int(notification_id))
                        disabled_count += 1

            # Fail closed even if an old or manually repaired row contains a
            # queued job while its per-worker switch is already false.  The
            # central cancellation path also releases its held offer message.
            cancel_all_transition_jobs_tx(
                s,
                "Автозамена глобально отключена администратором.",
            )
            alerts = s.scalars(
                select(TransitionAlert)
                .where(TransitionAlert.resolved_at.is_(None))
                .order_by(TransitionAlert.id.asc())
            ).all()
            for alert in alerts:
                alert.resolved_at = now
                if not str(alert.dedupe_key or "").startswith("transition:closed:"):
                    alert.dedupe_key = f"transition:closed:{int(alert.id)}"
                s.add(alert)
        elif changed:
            # If Telegram delivery was delayed until after re-enabling, keep the
            # warning accurate instead of telling the worker the feature is
            # still globally unavailable.
            s.execute(
                update(WorkerNotification)
                .where(WorkerNotification.category.like("transition_admin_disabled:%"))
                .where(WorkerNotification.status.in_(("pending", "retry")))
                .values(text=_ADMIN_REENABLED_PENDING_NOTICE)
            )

        s.commit()
    return {
        "enabled": requested,
        "changed": bool(changed),
        "disabled_count": int(disabled_count),
        "notification_ids": notification_ids,
    }


def link_control_enabled() -> bool:
    raw = str(get_setting(LINK_CONTROL_SETTING_KEY, "1") or "").strip().lower()
    return raw not in {"0", "false", "no", "off"}


def set_link_control_enabled(enabled: bool) -> None:
    set_setting(LINK_CONTROL_SETTING_KEY, "1" if bool(enabled) else "0")
    if not enabled:
        with session() as s:
            alerts = s.scalars(
                select(TransitionAlert)
                .where(TransitionAlert.kind.in_(LINK_CONTROL_ALERT_KINDS))
                .where(~TransitionAlert.dedupe_key.like("transition:closed:%"))
                .order_by(TransitionAlert.id.asc())
            ).all()
            now = utc_now()
            for alert in alerts:
                alert.dedupe_key = f"transition:closed:{int(alert.id)}"
                if alert.resolved_at is None:
                    alert.resolved_at = now
                s.add(alert)
            s.commit()


def open_offer_count_tx(s, *, linkable=False, worker_id=None) -> int:

    rights = policy(s, worker_id)
    if not rights.mode.transitions:
        return 0
    query = select(func.count(Offer.id)).where(Offer.is_open.is_(True), rights.condition(Offer.id))
    if linkable:
        query = query.where(Offer.channel_id.is_not(None))
    return int(s.scalar(query) or 0)


def transition_post_url(channel_id: int, username: str | None, message_id: int) -> str:
    clean_username = str(username or "").strip().lstrip("@")
    if clean_username:
        return f"https://t.me/{clean_username}/{int(message_id)}"
    raw_channel = str(abs(int(channel_id)))
    internal = raw_channel[3:] if raw_channel.startswith("100") else raw_channel
    return f"https://t.me/c/{internal}/{int(message_id)}"


def _load_snapshot(raw_value: str | None) -> dict[str, Any]:
    try:
        value = json.loads(str(raw_value or "{}"))
    except (TypeError, ValueError, json.JSONDecodeError):
        return {}
    return value if isinstance(value, dict) else {}


def worker_transition_tx(s, worker_id: int, transition_id=None) -> TransitionChannel | None:
    query = select(TransitionChannel).where(TransitionChannel.worker_id == int(worker_id))
    if transition_id is not None:
        query = query.where(TransitionChannel.id == transition_id)
    return s.scalar(query.order_by(TransitionChannel.id).limit(1))


def confirmed_transition_channel_tx(s, channel_id: int) -> TransitionChannel | None:
    return s.scalar(
        select(TransitionChannel)
        .where(TransitionChannel.channel_id == int(channel_id))
        .where(TransitionChannel.binding_pending.is_(False))
    )


def transition_channel_used_by_offer_tx(s, channel_id: int) -> bool:
    return s.scalar(
        select(Offer.id)
        .where(Offer.channel_id == int(channel_id))
        .where(or_(Offer.is_open.is_(True), Offer.auto_start_queued.is_(True)))
        .limit(1)
    ) is not None


def worker_transition_summary(worker_id: int, transition_id=None) -> dict[str, Any] | None:

    with session() as s:
        rights = policy(s, worker_id)
        transition = worker_transition_tx(s, int(worker_id), transition_id)
        if transition is None:
            return None
        candidate_count = int(
            s.scalar(
                select(func.count(TransitionPostCandidate.id))
                .where(TransitionPostCandidate.transition_id == int(transition.id))
                .where(TransitionPostCandidate.message_id != int(transition.message_id))
                .where(TransitionPostCandidate.is_valid == True)  # noqa: E712
            )
            or 0
        )
        offer = s.get(Offer, int(transition.current_offer_id)) if transition.current_offer_id else None
        if offer and not rights.accepts(offer.id):
            offer = None
        can_choose = transition_choice_tx(s, worker_id, transition.id, allow_switch=True) is not None
        open_ids = list(s.scalars(select(Offer.id).where(
            Offer.is_open.is_(True), Offer.channel_id.is_not(None), rights.condition(Offer.id)).limit(2))) if can_choose else []
        target = transition_offer(s, transition) if can_choose else None
        status = str(transition.status or "error")
        status_reason = str(transition.status_reason or "")
        if transition.binding_pending:
            if confirmed_transition_channel_tx(s, transition.channel_id) is not None:
                status = "binding_conflict"
                status_reason = "Этот канал уже подключил другой траффер."
            elif transition_channel_used_by_offer_tx(s, transition.channel_id):
                status = "binding_conflict"
                status_reason = "Этот канал уже используется открытым или запланированным оффером."
        return {
            "id": int(transition.id),
            "version": int(transition.version or 1),
            "worker_id": int(transition.worker_id),
            "channel_id": int(transition.channel_id),
            "channel_title": str(transition.channel_title or ""),
            "channel_username": str(transition.channel_username or ""),
            "message_id": int(transition.message_id),
            "post_url": transition_post_url(
                int(transition.channel_id),
                transition.channel_username,
                int(transition.message_id),
            ),
            "binding_pending": bool(transition.binding_pending),
            "auto_enabled": bool(transition.auto_replace_enabled),
            "status": status,
            "status_reason": status_reason,
            "disabled_reason": str(transition.disabled_reason or ""),
            "last_seen_at": transition.last_seen_at,
            "last_checked_at": transition.last_checked_at,
            "last_success_at": transition.last_success_at,
            "current_offer_title": str(offer.title or "") if offer else "",
            "candidate_count": candidate_count,
            "total": s.scalar(select(func.count()).select_from(TransitionChannel).where(
                TransitionChannel.worker_id == worker_id)),
            "can_choose": can_choose,
            "only_open_offer_id": open_ids[0] if len(open_ids) == 1 else None,
            "next_offer_title": target.title if target and target.id != transition.current_offer_id else "",
        }


def _ownership_for_snapshot_tx(
    s,
    worker_id: int,
    snapshot: dict[str, Any],
) -> tuple[set[str], set[str]]:
    fingerprints = {
        link_fingerprint(url)
        for url in distinct_snapshot_urls(snapshot)
        if link_fingerprint(url)
    }
    if not fingerprints:
        return set(), set()
    rows = s.execute(
        select(
            TransitionLinkHistory.worker_id,
            TransitionLinkHistory.link_fingerprint,
        ).where(TransitionLinkHistory.link_fingerprint.in_(fingerprints))
    ).all()
    owners_by_fingerprint: dict[str, set[int]] = {}
    for owner_id, fingerprint in rows:
        owners_by_fingerprint.setdefault(str(fingerprint), set()).add(int(owner_id))
    # Telegram invite links are globally unique in normal operation. If an
    # imported/corrupted history associates one link with multiple workers,
    # fail closed: it is foreign/ambiguous for everyone until data is fixed.
    own = {
        fingerprint
        for fingerprint, owner_ids in owners_by_fingerprint.items()
        if owner_ids == {int(worker_id)}
    }
    foreign = {
        fingerprint
        for fingerprint, owner_ids in owners_by_fingerprint.items()
        if owner_ids != {int(worker_id)}
    }
    return own, foreign


def validate_binding_snapshot_tx(
    s,
    worker_id: int,
    snapshot: dict[str, Any],
) -> tuple[bool, str, set[str], set[str]]:
    own, foreign = _ownership_for_snapshot_tx(s, int(worker_id), snapshot)
    worker = s.get(Worker, worker_id)
    references = set(snapshot_references(snapshot))
    if references:
        if worker and link_access(s, worker.tg_id).active:
            return True, "", own, foreign
        known = known_urls(s, worker_id)
        known.update(reference_key(url) for url in distinct_snapshot_urls(snapshot) if link_fingerprint(url) in own)
        if any(not is_allowed(value, known) for value in references):
            return False, RESTRICTED, own, foreign
        if foreign:
            return False, "В посте найдена ссылка другого траффера.", own, foreign
        if not own:
            return True, "", own, foreign
    matched_own_urls = {
        normalized
        for normalized in distinct_snapshot_urls(snapshot)
        if link_fingerprint(normalized) in own
    }
    if not matched_own_urls:
        if foreign:
            return (
                False,
                "В посте нет твоей известной ссылки, но найдена персональная ссылка другого траффера.",
                own,
                foreign,
            )
        return (
            False,
            "В посте нет ссылки, которую бот ранее создавал именно для тебя. "
            "Сначала установи свою ссылку из раздела «Офферы».",
            own,
            foreign,
        )
    if len(matched_own_urls) > 1:
        return (
            False,
            "В посте несколько разных старых ссылок этого траффера. "
            "Оставь одну целевую ссылку и повтори привязку.",
            own,
            foreign,
        )
    return True, "", own, foreign


def _select_replacement_source_url(
    old_own_links: set[str],
    preferred_source_url: str | None,
) -> str | None:
    """Choose the last confirmed source link, otherwise require uniqueness."""
    preferred = normalize_url(preferred_source_url)
    if preferred and preferred in old_own_links:
        return preferred
    if len(old_own_links) == 1:
        return next(iter(old_own_links))
    return None


def _queue_worker_notice_tx(
    s,
    worker_id: int,
    *,
    category: str,
    text: str,
) -> int | None:
    category = str(category or "transition")[:128]
    existing = s.scalar(
        select(WorkerNotification.id)
        .where(WorkerNotification.worker_id == int(worker_id))
        .where(WorkerNotification.category == category)
        .where(WorkerNotification.status.in_(("pending", "retry", "sent")))
        .limit(1)
    )
    if existing is not None:
        return int(existing)
    worker = s.get(Worker, int(worker_id))
    if worker is None:
        return None
    notification = WorkerNotification(
        worker_id=int(worker.id),
        tg_id=int(worker.tg_id),
        category=category,
        text=str(text),
        parse_mode=None,
        status="pending",
        attempts=0,
    )
    s.add(notification)
    s.flush()
    return int(notification.id)


def _notice_text(value: Any, *, limit: int) -> str:
    compact = " ".join(str(value or "").split())
    if len(compact) <= int(limit):
        return compact
    return compact[: max(int(limit) - 1, 1)].rstrip() + "…"


_INVITE_SECRET_RE = re.compile(
    r"(?i)(?:https?://)?(?:t\.me|telegram\.me)/(?:\+|joinchat/)[A-Za-z0-9_-]+"
    r"|tg://join\?invite=[A-Za-z0-9_-]+"
)


def _safe_transition_alert_text(value: Any) -> str:
    redacted = _INVITE_SECRET_RE.sub("[персональная ссылка скрыта]", str(value or ""))
    return redacted[:3500]


def _notice_rate(cents: int | None) -> str:
    value = max(int(cents or 0), 0)
    whole, fraction = divmod(value, 100)
    grouped = f"{whole:,}".replace(",", " ")
    return f"{grouped}.{fraction:02d}" if fraction else grouped


def build_transition_offer_notification_text(
    *,
    offer_title: str,
    offer_description: str,
    rate_cents: int,
    channel_title: str,
    post_url: str,
    outcome: str,
    reason: str = "",
    target_url: str = "",
    billing_basis: str = "join_request",
) -> str:
    """Build the one worker message for an offer and its transition result."""
    title = _notice_text(offer_title or "Новый оффер", limit=180)
    description = _notice_text(offer_description, limit=900) or "—"
    channel = _notice_text(channel_title or "Переходник", limit=180)
    normalized_outcome = str(outcome or "manual")
    rate_unit = "подписчика" if billing_basis == "subscriber" else "заявку"
    lines = [
        "→ Новый оффер · Proxima Bot",
        "",
        f"▣ {title}",
        f"₽ {_notice_rate(rate_cents)} руб. за {rate_unit}",
        f"≡ {description}",
        "",
    ]
    if normalized_outcome == "success":
        lines.extend([
            "✓ Ссылка в переходнике заменена",
            "Бот установил персональную ссылку нового оффера. Текст, оформление "
            "и остальные ссылки в посте не изменены.",
        ])
    elif normalized_outcome == "current":
        lines.extend([
            "✓ В переходнике уже была актуальная ссылка",
            "Бот проверил пост — дополнительное редактирование не понадобилось.",
        ])
    elif normalized_outcome == "pending":
        lines.extend([
            "◌ Автозамена выполняется",
            "Итоговое сообщение появится после подтверждения результата Telegram.",
        ])
    else:
        lines.append(
            "! Автозамена не выполнена"
            if normalized_outcome == "failed"
            else "ⓘ Ссылку нужно заменить вручную"
        )
        clean_reason = _notice_text(reason, limit=850)
        if clean_reason:
            lines.append(f"Причина: {clean_reason}")
        if target_url:
            lines.extend(["", "Новая персональная ссылка:", str(target_url).strip()])
        else:
            lines.extend([
                "",
                "Получи персональную ссылку в разделе «Офферы» и установи её вручную.",
            ])
        lines.extend(["", TRANSITION_WORKER_SUPPORT_TEXT])
    if post_url:
        lines.extend(["", f"→ Пост в переходнике · {channel}", str(post_url).strip()])
    return "\n".join(lines)


def _offer_announcement_tx(
    s,
    worker_id: int,
    offer_id: int,
) -> WorkerNotification | None:
    return s.scalar(
        select(WorkerNotification)
        .where(WorkerNotification.worker_id == int(worker_id))
        .where(WorkerNotification.category == f"offer_announcement:{int(offer_id)}")
        .order_by(WorkerNotification.id.desc())
        .limit(1)
    )


def _release_offer_announcement_tx(
    s,
    *,
    worker: Worker,
    offer: Offer,
    transition: TransitionChannel | None,
    outcome: str,
    reason: str = "",
    target_url: str = "",
    held_only: bool = False,
) -> int | None:
    notification = _offer_announcement_tx(s, int(worker.id), int(offer.id))
    if notification is not None:
        current_status = str(notification.status or "")
        if current_status in {"sent", "undeliverable", "superseded"}:
            return None
        if held_only and current_status != "held":
            return None
    elif held_only:
        # A pre-upgrade/recovered job may not have a held row. It still needs
        # one final combined result instead of silently finishing.
        notification = None

    post_url = ""
    channel_title = "Переходник"
    if transition is not None:
        channel_title = str(
            transition.channel_title
            or transition.channel_username
            or transition.channel_id
        )
        post_url = transition_post_url(
            int(transition.channel_id),
            str(transition.channel_username or ""),
            int(transition.message_id),
        )
    billing_basis = str(
        getattr(offer, "billing_basis", "join_request") or "join_request"
    )
    if billing_basis == "subscriber":
        typed_rate = s.scalar(
            select(WorkerUnitRate)
            .where(WorkerUnitRate.worker_id == int(worker.id))
            .where(WorkerUnitRate.billing_basis == "subscriber")
            .limit(1)
        )
        rate_cents = int(
            typed_rate.rate_cents if typed_rate is not None else offer.price_uah or 0
        )
    else:
        rate_cents = (
            int(worker.fixed_price_uah)
            if worker.fixed_price_uah is not None
            else int(offer.price_uah or 0)
        )
    text = build_transition_offer_notification_text(
        offer_title=str(offer.title or f"Оффер #{int(offer.id)}"),
        offer_description=str(offer.description or ""),
        rate_cents=rate_cents,
        channel_title=channel_title,
        post_url=post_url,
        outcome=outcome,
        reason=reason,
        target_url=target_url,
        billing_basis=billing_basis,
    )
    if notification is None:
        notification = WorkerNotification(
            worker_id=int(worker.id),
            tg_id=int(worker.tg_id),
            category=f"offer_announcement:{int(offer.id)}",
            text=text,
            parse_mode=None,
            status="pending",
            attempts=0,
        )
    else:
        notification.text = text
        notification.parse_mode = None
        notification.status = "pending"
        notification.attempts = 0
        notification.next_attempt_at = None
        notification.last_error = ""
    s.add(notification)
    s.flush()
    return int(notification.id)


def _hold_offer_announcement_tx(s, worker_id: int, offer_id: int) -> None:
    notification = _offer_announcement_tx(s, int(worker_id), int(offer_id))
    if notification is not None and str(notification.status or "") in {
        "pending",
        "retry",
    }:
        notification.status = "held"
        notification.next_attempt_at = None
        s.add(notification)


def ensure_worker_notice_tx(
    s,
    worker_id: int,
    *,
    category: str,
    text: str,
) -> int | None:
    """Public idempotent outbox helper for Telegram membership handlers."""
    return _queue_worker_notice_tx(
        s,
        int(worker_id),
        category=category,
        text=text,
    )


def _transition_admin_alert_text_tx(
    s,
    transition: TransitionChannel,
    *,
    kind: str,
    detail: str,
    offer_id: int | None,
) -> str:
    worker = s.get(Worker, int(transition.worker_id))
    offer = s.get(Offer, int(offer_id)) if offer_id is not None else None
    titles = {
        "multiple_links": "! В переходнике несколько ссылок",
        "foreign_link": "! В переходнике чужая персональная ссылка",
        "unknown_link": "! В переходнике неизвестная ссылка",
        "no_rights": "⊘ Автозамена в переходнике остановлена",
        "error": "! Ошибка автозамены в переходнике",
    }
    actions = {
        "multiple_links": (
            "Известную старую ссылку бот может заменить автоматически. "
            "Остальные ссылки бот не меняет."
        ),
        "foreign_link": (
            "Бот ничего не меняет, чтобы не затронуть ссылку другого траффера."
        ),
        "unknown_link": (
            "Бот ничего не меняет, пока не найдёт известную ссылку этого траффера."
        ),
        "no_rights": (
            "Автозамена этого переходника остановлена. Остальные функции бота продолжают работать."
        ),
        "error": (
            "Изменение поста не подтверждено. Трафферу отправлена инструкция для ручной замены."
        ),
    }
    recommendations = {
        "multiple_links": "Проверь пост и убедись, что дополнительные ссылки оставлены намеренно.",
        "foreign_link": "Проверь пост и уточни, кому принадлежит установленная ссылка.",
        "unknown_link": "Попроси траффера установить свою ссылку или заново привязать нужный пост.",
        "no_rights": "Проверь, что у бота в канале есть право «Изменение сообщений», затем повтори проверку.",
        "error": "Открой пост, проверь его состояние и при необходимости помоги заменить ссылку вручную.",
    }
    worker_name = str(
        getattr(worker, "display_name", None)
        or getattr(worker, "username", None)
        or f"ID {getattr(worker, 'tg_id', '—')}"
    )
    channel_name = str(
        transition.channel_title
        or transition.channel_username
        or transition.channel_id
    )
    lines = [
        titles.get(str(kind), "! Переходник требует внимания"),
        "",
        f"Траффер: {_notice_text(worker_name, limit=180)}",
        f"Канал: {_notice_text(channel_name, limit=180)}",
    ]
    if offer is not None:
        lines.append(f"Оффер: {_notice_text(offer.title or f'#{offer.id}', limit=180)}")
    lines.extend([
        "",
        f"Ситуация: {_notice_text(detail, limit=1000)}",
        f"Действие бота: {actions.get(str(kind), actions['error'])}",
        "",
        f"Что проверить: {recommendations.get(str(kind), recommendations['error'])}",
        "",
        "→ Пост в переходнике",
        transition_post_url(
            int(transition.channel_id),
            str(transition.channel_username or ""),
            int(transition.message_id),
        ),
    ])
    return "\n".join(lines)


def _ensure_alert_tx(
    s,
    transition: TransitionChannel,
    *,
    kind: str,
    token: str,
    text: str,
    offer_id: int | None = None,
) -> int:
    dedupe_key = _alert_dedupe_key(transition, kind=kind, token=token)
    formatted_text = _transition_admin_alert_text_tx(
        s,
        transition,
        kind=str(kind),
        detail=str(text or "Требуется ручная проверка."),
        offer_id=int(offer_id) if offer_id is not None else None,
    )
    existing = s.scalar(
        select(TransitionAlert)
        .where(TransitionAlert.dedupe_key == dedupe_key)
        .limit(1)
    )
    if existing is not None:
        if existing.resolved_at is None and str(existing.text or "") != formatted_text:
            existing.text = formatted_text
            s.add(existing)
        return int(existing.id)
    alert = TransitionAlert(
        transition_id=int(transition.id),
        worker_id=int(transition.worker_id),
        offer_id=int(offer_id) if offer_id is not None else None,
        kind=str(kind)[:32],
        dedupe_key=dedupe_key,
        text=formatted_text,
    )
    s.add(alert)
    s.flush()
    return int(alert.id)


def _alert_dedupe_key(
    transition: TransitionChannel,
    *,
    kind: str,
    token: str,
) -> str:
    return f"transition:{int(transition.id)}:{str(kind)}:{str(token)}"[:128]


def _resolve_stale_link_control_alerts_tx(
    s,
    transition: TransitionChannel,
    *,
    keep_dedupe_key: str | None,
) -> None:
    """Close old warning episodes while retaining their immutable history."""
    alerts = s.scalars(
        select(TransitionAlert)
        .where(TransitionAlert.transition_id == int(transition.id))
        .where(TransitionAlert.kind.in_(LINK_CONTROL_ALERT_KINDS))
        .order_by(TransitionAlert.id.asc())
    ).all()
    now = utc_now()
    for alert in alerts:
        if keep_dedupe_key and str(alert.dedupe_key) == str(keep_dedupe_key):
            continue
        if str(alert.dedupe_key or "").startswith("transition:closed:"):
            continue
        # Free the content-based unique key so the same problem can alert
        # again after it was genuinely fixed and later returned.  Delivery
        # rows continue pointing to this archived alert by its stable ID.
        alert.dedupe_key = f"transition:closed:{int(alert.id)}"
        if alert.resolved_at is None:
            alert.resolved_at = now
        s.add(alert)


def resolve_recovered_alerts_tx(
    s,
    transition: TransitionChannel,
    *,
    include_errors: bool = True,
) -> None:
    """Close operational warnings once an explicit check confirms recovery."""
    kinds = ("no_rights", "error") if include_errors else ("no_rights",)
    s.execute(
        update(TransitionAlert)
        .where(TransitionAlert.transition_id == int(transition.id))
        .where(TransitionAlert.kind.in_(kinds))
        .where(TransitionAlert.resolved_at.is_(None))
        .values(resolved_at=utc_now())
    )


def ensure_access_alert_tx(
    s,
    transition: TransitionChannel,
    *,
    worker_name: str,
    reason: str,
    offer_id: int | None = None,
) -> int:
    """Create one durable alert for the current confirmed access-loss episode."""
    return _ensure_alert_tx(
        s,
        transition,
        kind="no_rights",
        token=(
            f"{int(transition.version or 1)}:"
            f"{str(transition.content_fingerprint or '')}"
        ),
        offer_id=offer_id,
        text=str(reason or "Права доступа к каналу не подтверждены."),
    )


def save_binding_tx(
    s,
    *,
    worker_id: int,
    channel_id: int,
    channel_title: str,
    channel_username: str,
    message_id: int,
    snapshot: dict[str, Any],
    awaiting_confirmation: bool = False,
    replace_id: int | None = None,
    replace_version: int | None = None,
) -> TransitionChannel:
    now = utc_now()
    transition = worker_transition_tx(s, worker_id, replace_id) if replace_id is not None else s.scalar(
        select(TransitionChannel).where(TransitionChannel.worker_id == worker_id,
                                        TransitionChannel.channel_id == channel_id))
    if transition:
        s.refresh(transition, with_for_update=True)
    if replace_id is not None and (not transition or transition.version != replace_version):
        raise ValueError("Карточка изменилась. Открой переходник заново.")
    keeps_channel_claim = bool(
        transition is not None
        and int(transition.channel_id) == int(channel_id)
        and not transition.binding_pending
    )
    preserved_disabled_reason = (
        str(transition.disabled_reason or "")
        if transition is not None
        and str(transition.disabled_reason or "")
        == "worker_disabled"
        else ""
    )
    if transition is None:
        transition = TransitionChannel(worker_id=int(worker_id), channel_id=int(channel_id))
    else:
        cancel_transition_jobs_tx(
            s,
            int(transition.id),
            "Привязанный канал или пост был изменён траффером.",
        )
        s.execute(
            delete(TransitionPostCandidate).where(
                TransitionPostCandidate.transition_id == int(transition.id)
            )
        )
    if transition.id and not keeps_channel_claim:
        from db import TransitionCleanup
        s.execute(delete(TransitionCleanup).where(TransitionCleanup.transition_id == transition.id))
    transition.channel_id = int(channel_id)
    transition.binding_pending = awaiting_confirmation and not keeps_channel_claim
    if awaiting_confirmation:
        transition.last_ingest_sequence = new_channel_post_ingest_sequence()
    transition.channel_title = str(channel_title or "")[:255]
    transition.channel_username = str(channel_username or "").lstrip("@")[:64]
    transition.message_id = int(message_id)
    transition.message_kind = str(snapshot.get("kind") or "text")[:16]
    transition.snapshot_json = snapshot_json(snapshot)
    transition.current_offer_id = transition.current_link_id = None
    transition.current_source_url = transition.current_source_fingerprint = ""
    transition.content_fingerprint = snapshot_fingerprint(snapshot)
    transition.status = "active"
    transition.status_reason = ""
    transition.updated_at = now
    transition.last_seen_at = now
    transition.version = max(int(transition.version or 0) + 1, 1)
    if not automation_enabled_tx(s):
        transition.auto_replace_enabled = False
        transition.disabled_reason = "admin_disabled"
    elif preserved_disabled_reason:
        transition.auto_replace_enabled = False
        transition.disabled_reason = preserved_disabled_reason
    else:
        transition.auto_replace_enabled = True
        transition.disabled_reason = ""
    s.add(transition)
    s.flush()
    s.execute(
        update(TransitionPostCandidate)
        .where(TransitionPostCandidate.transition_id == int(transition.id))
        .where(TransitionPostCandidate.message_id == int(message_id))
        .values(last_seen_at=now)
    )
    return transition


def _cancel_transition_jobs_tx(
    s,
    *,
    reason: str,
    transition_id: int | None = None,
    offer_id: int | None = None,
    release_held_announcement: bool = True,
) -> int:
    query = (
        select(TransitionJob)
        .where(TransitionJob.status.in_(("pending", "retry", "processing")))
        .order_by(TransitionJob.id.asc())
        .with_for_update()
    )
    if transition_id is not None:
        query = query.where(TransitionJob.transition_id == int(transition_id))
    if offer_id is not None:
        query = query.where(TransitionJob.offer_id == int(offer_id))
    jobs = list(s.scalars(query).all())
    if not jobs and release_held_announcement:
        return 0
    now = utc_now()
    clean_reason = str(reason or "Автозамена остановлена.")[:2000]
    affected: set[tuple[int, int, int]] = set()
    for job in jobs:
        _queue_remote_invite_cleanup_tx(s, job)
        affected.add((int(job.worker_id), int(job.offer_id), int(job.transition_id)))
        job.status = "skipped"
        job.finished_at = now
        job.next_attempt_at = None
        job.last_error = clean_reason
        s.add(job)
    s.flush()
    if not release_held_announcement:
        # A stopped offer must never announce itself later as a new project.
        # Its dedicated stop notification is queued by the offer lifecycle.
        s.execute(
            update(WorkerNotification)
            .where(
                WorkerNotification.category
                == f"offer_announcement:{int(offer_id or 0)}"
            )
            .where(WorkerNotification.status.in_(("held", "pending", "retry")))
            .values(
                status="superseded",
                next_attempt_at=None,
                last_error=clean_reason,
            )
        )
        return len(jobs)
    for worker_id, offer_id, affected_transition_id in affected:
        live_job = s.scalar(
            select(TransitionJob.id)
            .where(TransitionJob.worker_id == worker_id)
            .where(TransitionJob.offer_id == offer_id)
            .where(TransitionJob.status.in_(("pending", "retry", "processing")))
            .limit(1)
        )
        if live_job is not None:
            continue
        worker = s.get(Worker, worker_id)
        offer = s.get(Offer, offer_id)
        transition = s.get(TransitionChannel, affected_transition_id)
        if worker is not None and offer is not None:
            _release_offer_announcement_tx(
                s,
                worker=worker,
                offer=offer,
                transition=transition,
                outcome="failed",
                reason=clean_reason,
                held_only=True,
            )
    return len(jobs)


def _queue_remote_invite_cleanup_tx(s, job: TransitionJob) -> bool:
    remote_url = str(job.remote_invite_url or "").strip()
    if str(job.remote_invite_state or "") not in {"created", "cleanup"} or not remote_url:
        return False
    offer = s.get(Offer, int(job.offer_id))
    if offer is None:
        return False
    existing = s.scalar(
        select(InviteLinkRevocation.id)
        .where(InviteLinkRevocation.chat_id == int(offer.channel_id))
        .where(InviteLinkRevocation.invite_link == remote_url)
        .limit(1)
    )
    if existing is None:
        s.add(
            InviteLinkRevocation(
                chat_id=int(offer.channel_id),
                invite_link=remote_url,
                attempts=0,
            )
        )
    job.remote_invite_state = "cleanup"
    s.add(job)
    return True


def cancel_transition_jobs_tx(s, transition_id: int, reason: str) -> int:
    return _cancel_transition_jobs_tx(
        s,
        transition_id=int(transition_id),
        reason=reason,
    )


def cancel_offer_transition_jobs_for_stop_tx(
    s,
    offer_id: int,
    reason: str = "Оффер завершён до выполнения автозамены.",
) -> int:
    """Cancel stale work without releasing a misleading new-offer announcement."""
    return _cancel_transition_jobs_tx(
        s,
        offer_id=int(offer_id),
        reason=reason,
        release_held_announcement=False,
    )


def cancel_all_transition_jobs_tx(s, reason: str) -> int:
    return _cancel_transition_jobs_tx(s, reason=reason)


def recover_orphaned_offer_announcements_tx(s) -> int:
    """Release held offer notices that no live transition job can finish."""
    notifications = list(
        s.scalars(
            select(WorkerNotification)
            .where(WorkerNotification.status == "held")
            .where(WorkerNotification.category.like("offer_announcement:%"))
            .order_by(WorkerNotification.id.asc())
            .with_for_update()
        ).all()
    )
    recovered = 0
    for notification in notifications:
        try:
            offer_id = int(str(notification.category).rsplit(":", 1)[-1])
        except (TypeError, ValueError):
            continue
        live_job = s.scalar(
            select(TransitionJob.id)
            .where(TransitionJob.worker_id == int(notification.worker_id))
            .where(TransitionJob.offer_id == offer_id)
            .where(TransitionJob.status.in_(("pending", "retry", "processing")))
            .limit(1)
        )
        if live_job is not None:
            continue
        worker = s.get(Worker, int(notification.worker_id))
        offer = s.get(Offer, offer_id)
        transition = worker_transition_tx(s, int(notification.worker_id))
        if worker is not None and offer is not None:
            _release_offer_announcement_tx(
                s,
                worker=worker,
                offer=offer,
                transition=transition,
                outcome="failed",
                reason=(
                    "Ожидавшее выполнения задание автозамены остановлено. "
                    "Проверь ссылку и при необходимости замени её вручную."
                ),
                held_only=True,
            )
        else:
            notification.status = "pending"
            notification.next_attempt_at = None
            notification.last_error = ""
            notification.text = (
                f"{str(notification.text or '').rstrip()}\n\n"
                "ⓘ Автозамена остановлена. Проверь ссылку вручную."
            ).strip()
            s.add(notification)
        recovered += 1
    return recovered


def recover_terminal_remote_invites_tx(s) -> int:
    """Queue cleanup for checkpointed URLs whose jobs cannot resume."""
    jobs = list(
        s.scalars(
            select(TransitionJob)
            .where(TransitionJob.status.in_(("done", "failed", "skipped")))
            .where(TransitionJob.remote_invite_state.in_(("created", "cleanup")))
            .order_by(TransitionJob.id.asc())
            .with_for_update()
        ).all()
    )
    queued = 0
    for job in jobs:
        if _queue_remote_invite_cleanup_tx(s, job):
            queued += 1
    return queued


def transition_job_key(transition: TransitionChannel, offer_id: int) -> str:
    return f"transition:{int(transition.id)}:offer:{int(offer_id)}:v:{int(transition.version or 1)}"


def queue_transition_job_tx(
    s,
    transition: TransitionChannel,
    offer: Offer,
    *,
    priority: int = BACKGROUND_TELEGRAM_PRIORITY,
) -> TransitionJob:
    job_key = transition_job_key(transition, offer.id)
    # Sessions use autoflush=False.  A repeated enqueue in the same transaction
    # must also see a not-yet-flushed object, otherwise both rows reach the
    # unique constraint at commit time.
    for pending in s.new:
        if isinstance(pending, TransitionJob) and str(pending.job_key or "") == job_key:
            return pending
    existing = s.scalar(select(TransitionJob).where(TransitionJob.job_key == job_key).limit(1))
    if existing is not None:
        # A skipped row is not a permanent error.  It can occur when a traffer
        # was blocked between enqueue and execution.  If the caller has now
        # re-validated eligibility, allow the same idempotency key to continue.
        existing_target = (
            s.get(WorkerOfferLink, int(existing.target_link_id))
            if existing.target_link_id is not None
            else None
        )
        revoked_completed_target = bool(
            str(existing.status or "") == "done"
            and existing_target is not None
            and not bool(existing_target.is_active)
        )
        if str(existing.status or "") == "skipped" or revoked_completed_target:
            existing.status = "pending"
            existing.attempts = 0
            existing.next_attempt_at = None
            existing.last_error = ""
            existing.started_at = None
            existing.finished_at = None
            if revoked_completed_target:
                existing.target_link_id = None
            s.add(existing)
            _hold_offer_announcement_tx(
                s,
                int(existing.worker_id),
                int(existing.offer_id),
            )
        return existing
    job = TransitionJob(
        transition_id=int(transition.id),
        worker_id=int(transition.worker_id),
        offer_id=int(offer.id),
        job_key=job_key,
        priority=int(priority),
        status="pending",
        attempts=0,
    )
    try:
        # A savepoint isolates the only expected race: the minute recovery and
        # a foreground toggle can enqueue the same version concurrently.  The
        # database unique key decides the winner without rolling back the
        # surrounding offer/binding transaction.
        with s.begin_nested():
            s.add(job)
            s.flush()
            _hold_offer_announcement_tx(
                s,
                int(job.worker_id),
                int(job.offer_id),
            )
        return job
    except IntegrityError:
        existing = s.scalar(
            select(TransitionJob).where(TransitionJob.job_key == job_key).limit(1)
        )
        if existing is None:
            raise
        _hold_offer_announcement_tx(
            s,
            int(existing.worker_id),
            int(existing.offer_id),
        )
        return existing


def queue_offer_transition_jobs_tx(s, offer: Offer) -> int:
    """Queue changes only for transitions whose own destination matches this offer."""
    if (
        not automation_enabled_tx(s)
        or not bool(offer.is_open)
    ):
        return 0
    transitions = s.scalars(
        select(TransitionChannel)
        .join(Worker, Worker.id == TransitionChannel.worker_id)
        .where(TransitionChannel.auto_replace_enabled == True)  # noqa: E712
        .where(TransitionChannel.status == "active")
        .where(TransitionChannel.binding_pending.is_(False))
        .where(Worker.is_approved == True, Worker.is_blocked == False)  # noqa: E712
        .order_by(TransitionChannel.id.asc())
    ).all()
    queued = 0
    routes = channel_routes(s, transitions)
    for transition in transitions:
        target = routes[transition.id][0]
        if not target or target.id != offer.id:
            continue
        queue_transition_job_tx(s, transition, offer)
        queued += 1
    return queued


def recover_current_offer_jobs() -> int:
    """Idempotently include traffers approved/unblocked after offer creation."""
    with session() as s:
        recover_terminal_remote_invites_tx(s)
        recover_orphaned_offer_announcements_tx(s)
        if not automation_enabled_tx(s):
            cancel_all_transition_jobs_tx(
                s,
                "Автозамена глобально отключена администратором.",
            )
            s.commit()
            return 0
        # An unexpected exception can occur after a job was claimed but before
        # its context was loaded.  Reclaim only genuinely stale work; an
        # in-flight Telegram request is never touched by the minute recovery.
        stale_cutoff = utc_now() - timedelta(minutes=15)
        s.execute(
            update(TransitionJob)
            .where(TransitionJob.status == "processing")
            .where(TransitionJob.started_at <= stale_cutoff)
            .values(
                status="retry",
                next_attempt_at=None,
                last_error="Восстановлено после зависшей фоновой операции.",
            )
        )
        transitions = s.scalars(select(TransitionChannel).join(Worker).where(
            TransitionChannel.status == "active", TransitionChannel.binding_pending.is_(False),
            Worker.is_approved.is_(True), Worker.is_blocked.is_(False),
        )).all()
        before = s.scalar(select(func.count(TransitionJob.id)))
        for transition in transitions:
            if transition.disabled_reason == "multiple_open_offers":
                transition.auto_replace_enabled, transition.disabled_reason = True, ""
                transition.version += 1
        enabled = [row for row in transitions if row.auto_replace_enabled]
        routes = channel_routes(s, enabled)
        for transition in enabled:
            target, _, source = routes[transition.id]
            if target:
                if transition.status_reason == OFFER_SELECTION_REQUIRED:
                    transition.status_reason = ""
                queue_transition_job_tx(s, transition, target)
            elif transition.current_source_url and transition.status_reason != OFFER_SELECTION_REQUIRED:
                known, _, old_offer = source
                if known and old_offer and open_offer_count_tx(s, linkable=True, worker_id=transition.worker_id) > 1:
                    transition.status_reason = OFFER_SELECTION_REQUIRED
                    old = s.get(Offer, old_offer) if policy(s, transition.worker_id).accepts(old_offer) else None
                    _queue_worker_notice_tx(s, transition.worker_id,
                        category=f"transition_select_offer:{transition.id}:{transition.version}",
                        text=f"↻ Переходник · {transition.channel_title or transition.channel_id} ожидает выбора\n\nОффер «{old.title if old else 'предыдущий'}» завершён.\n\n{OFFER_SELECTION_REQUIRED}")
        s.flush()
        queued = s.scalar(select(func.count(TransitionJob.id))) - before
        s.commit()
        return queued


def transition_choice_tx(s, worker_id, transition_id=None, *, allow_switch=False):
    worker = s.get(Worker, worker_id)
    channel = worker_transition_tx(s, worker_id, transition_id)
    if (not worker or not worker.is_approved or worker.is_blocked or not channel or not automation_enabled_tx(s)
            or channel.status != "active" or channel.binding_pending or not channel.auto_replace_enabled
            or (not allow_switch and transition_offer(s, channel) is not None)):
        return None
    known, _, previous = known_offer_link(s, worker_id, channel.current_source_url)
    return channel if known and previous and open_offer_count_tx(s, linkable=True, worker_id=worker_id) > (0 if allow_switch else 1) else None


def choose_transition_destination(worker_id, transition_id, version, *, offer_id=None, link_id=None):

    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        link = s.get(WorkerOfferLink, link_id) if link_id else None
        offer = s.get(Offer, link.offer_id if link else offer_id) if link or offer_id else None
        if offer:
            s.refresh(offer, with_for_update=True)
        s.get(Worker, worker_id, with_for_update=True)
        channel = s.get(TransitionChannel, transition_id, with_for_update=True)
        access = policy(s, worker_id)
        if (not channel or channel.version != version or channel is not transition_choice_tx(s, worker_id, transition_id, allow_switch=True)
                or not offer or not offer.is_open or not offer.channel_id
                or not access.mode.transitions or not access.accepts(offer.id)
                or (link_id is not None and not valid_link(link, worker_id, offer))):
            return False
        usable = [row for row in active_links(s, worker_id, offer) if valid_link(row, worker_id, offer)]
        if not link and len(usable) > 1:
            return False
        link = link or (usable[0] if usable else None)
        cancel_transition_jobs_tx(s, transition_id, "Выбран новый оффер переходника.")
        channel.version += 1
        channel.status_reason = OFFER_REPLACEMENT_QUEUED
        channel.updated_at = utc_now()
        key = transition_selection_key(channel.id)
        selection = s.scalar(select(Setting).where(Setting.key == key))
        value = f"{channel.version}:{offer.id}:{link.id if link else 0}"
        if selection:
            selection.value = value
        else:
            s.add(Setting(key=key, value=value))
        s.flush()
        queue_transition_job_tx(s, channel, offer, priority=1)
        return True


def set_auto_enabled(
    worker_id: int,
    enabled: bool,
    *,
    expected_transition_id: int | None = None,
    expected_version: int | None = None,
) -> tuple[bool, str]:
    with session() as s:
        begin_sqlite_immediate(s)
        if not automation_enabled_tx(s):
            return False, (
                "Автозамена временно отключена администратором. "
                "Меняй ссылки офферов вручную."
            )
        worker = s.get(Worker, int(worker_id), with_for_update=True)
        transition = worker_transition_tx(s, int(worker_id), expected_transition_id)
        if transition is None:
            return False, "Переходник ещё не подключён."
        s.refresh(transition, with_for_update=True)
        if (
            expected_transition_id is not None
            and int(transition.id) != int(expected_transition_id)
        ) or (
            expected_version is not None
            and int(transition.version or 1) != int(expected_version)
        ):
            return False, "Настройка уже изменилась. Открой актуальный экран переходника."
        if (
            worker is None
            or not worker.is_approved
            or worker.is_blocked
        ):
            return False, "Профиль траффера неактивен."
        if enabled:
            status = str(transition.status or "error")
            disabled_reason = str(transition.disabled_reason or "")
            if (
                transition.binding_pending
                or status in {"awaiting_sync", "awaiting_link"}
                or disabled_reason in AWAITING_SYNC_REASONS
            ):
                return (
                    False,
                    "Сначала добавь свою ссылку в исходный пост и сохрани его. "
                    "Если ссылка уже есть, измени пост ещё раз для синхронизации."
                    if status == "awaiting_link" else
                    "Сначала один раз измени исходный пост, чтобы завершить точную синхронизацию.",
                )
            if status != "active":
                status_messages = {
                    "no_rights": "Сначала верни права и нажми «Проверить права».",
                    "needs_link": "В посте нет твоей известной ссылки. Сначала исправь пост.",
                    "ambiguous": "В посте несколько твоих старых ссылок. Оставь одну.",
                    "missing": "Привязанный пост не найден. Проверь канал или привяжи новый пост.",
                    "content_error": (
                        "Telegram не смог безопасно сохранить оформление этого поста. "
                        "Исправь пост или привяжи другой."
                    ),
                    "error": "Сначала нажми «Проверить права», чтобы безопасно повторить проверку.",
                }
                return False, status_messages.get(
                    status,
                    "Переходник пока не готов. Сначала проверь его состояние.",
                )
            snapshot = _load_snapshot(transition.snapshot_json)
            valid, reason, own, _foreign = validate_binding_snapshot_tx(
                s, int(worker_id), snapshot
            )
            if not valid:
                transition.status = "ambiguous" if len(own) > 1 else "needs_link"
                transition.status_reason = reason
                transition.updated_at = utc_now()
                s.add(transition)
                s.commit()
                return False, reason
        if bool(transition.auto_replace_enabled) == bool(enabled):
            return True, "Автозамена уже включена." if enabled else "Автозамена уже выключена."
        transition.auto_replace_enabled = bool(enabled)
        transition.disabled_reason = "" if enabled else "worker_disabled"
        transition.updated_at = utc_now()
        transition.version = int(transition.version or 0) + 1
        if not enabled:
            cancel_transition_jobs_tx(s, int(transition.id), "Автозамена отключена траффером.")
            if transition.status_reason in {OFFER_SELECTION_REQUIRED, OFFER_REPLACEMENT_QUEUED}:
                transition.status_reason = ""
        else:
            sole = transition_offer(s, transition)
            if sole is not None:
                queue_transition_job_tx(s, transition, sole)
        s.add(transition)
        s.commit()
        return True, "Автозамена включена." if enabled else "Автозамена выключена."


def unlink_transition(
    worker_id: int,
    *,
    expected_transition_id: int | None = None,
    expected_version: int | None = None,
) -> bool:
    with session() as s:
        begin_sqlite_immediate(s)
        transition = worker_transition_tx(s, worker_id, expected_transition_id)
        if transition:
            s.refresh(transition, with_for_update=True)
        if transition is None:
            return False
        if (
            expected_transition_id is not None
            and int(transition.id) != int(expected_transition_id)
        ) or (
            expected_version is not None
            and int(transition.version or 1) != int(expected_version)
        ):
            return False
        cancel_transition_jobs_tx(
            s,
            int(transition.id),
            "Траффер отвязал переходник. Замени ссылку нового оффера вручную.",
        )
        s.execute(delete(Setting).where(Setting.key == transition_selection_key(transition.id)))
        s.delete(transition)
        s.commit()
        return True


def promote_candidate(worker_id: int, candidate_id: int) -> tuple[bool, str]:
    with session() as s:
        if not automation_enabled_tx(s):
            return False, "Автозамена временно отключена администратором."
        candidate = s.get(TransitionPostCandidate, int(candidate_id))
        transition = worker_transition_tx(s, worker_id, candidate.transition_id) if candidate else None
        if (
            transition is None
            or transition.binding_pending
            or candidate is None
            or not bool(candidate.is_valid)
            or int(candidate.transition_id) != int(transition.id)
        ):
            return False, "Новый пост больше не найден."
        worker = s.get(Worker, int(worker_id))
        if (
            worker is None
            or not worker.is_approved
            or worker.is_blocked
        ):
            return False, "Профиль траффера неактивен."
        snapshot = _load_snapshot(candidate.snapshot_json)
        valid, reason, _own, _foreign = validate_binding_snapshot_tx(
            s, int(worker_id), snapshot
        )
        if not valid:
            return False, reason
        transition.message_id = int(candidate.message_id)
        transition.message_kind = str(candidate.message_kind or "text")
        transition.snapshot_json = snapshot_json(snapshot)
        transition.current_offer_id = transition.current_link_id = None
        transition.current_source_url = transition.current_source_fingerprint = ""
        transition.content_fingerprint = snapshot_fingerprint(snapshot)
        transition.status = "active"
        transition.status_reason = ""
        transition.last_seen_at = candidate.last_seen_at
        transition.updated_at = utc_now()
        transition.version = int(transition.version or 0) + 1
        s.add(transition)
        s.execute(
            delete(TransitionPostCandidate).where(
                TransitionPostCandidate.transition_id == int(transition.id)
            )
        )
        sole = transition_offer(s, transition)
        if transition.auto_replace_enabled and sole is not None:
            queue_transition_job_tx(s, transition, sole)
        s.commit()
        return True, "Новый пост привязан."


def latest_candidate(worker_id: int, transition_id=None) -> dict[str, Any] | None:
    with session() as s:
        transition = worker_transition_tx(s, int(worker_id), transition_id)
        if transition is None or transition.binding_pending:
            return None
        candidates = s.scalars(
            select(TransitionPostCandidate)
            .where(TransitionPostCandidate.transition_id == int(transition.id))
            .where(TransitionPostCandidate.message_id != int(transition.message_id))
            .where(TransitionPostCandidate.is_valid == True)  # noqa: E712
            .order_by(TransitionPostCandidate.last_seen_at.desc(), TransitionPostCandidate.id.desc())
            .limit(2)
        ).all()
        if not candidates:
            return None
        row = candidates[0]
        return {
            "id": int(row.id),
            "message_id": int(row.message_id),
            "post_url": transition_post_url(
                int(transition.channel_id), transition.channel_username, int(row.message_id)
            ),
            "ambiguous": len(candidates) > 1,
        }


def record_channel_post(
    *,
    channel_id: int,
    message_id: int,
    snapshot: dict[str, Any],
    channel_title: str | None = None,
    channel_username: str | None = None,
    ingest_sequence: int | None = None,
) -> dict[str, Any]:
    """Track edits and safe replacement candidates from Telegram updates."""
    # Both the foreground handler and the durable spool replay use this one
    # lane.  Together with the persisted sequence fence this prevents two
    # consumers from interleaving an older snapshot after a newer one.
    with _TRANSITION_POST_INGEST_LOCK:
        return _record_channel_post_locked(
            channel_id=channel_id,
            message_id=message_id,
            snapshot=snapshot,
            channel_title=channel_title,
            channel_username=channel_username,
            ingest_sequence=ingest_sequence,
        )


def _record_channel_post_locked(
    *,
    channel_id: int,
    message_id: int,
    snapshot: dict[str, Any],
    channel_title: str | None,
    channel_username: str | None,
    ingest_sequence: int | None,
) -> dict[str, Any]:
    incoming_sequence = max(
        int(
            ingest_sequence
            if ingest_sequence is not None
            else new_channel_post_ingest_sequence()
        ),
        1,
    )
    with ExitStack() as guards, session() as s:
        if not automation_enabled_tx(s):
            return {"tracked": False, "disabled": True}
        drafts_query = (
            select(TransitionChannel, Worker.is_approved, Worker.is_blocked)
            .join(Worker, Worker.id == TransitionChannel.worker_id)
            .where(TransitionChannel.channel_id == int(channel_id))
            .where(TransitionChannel.message_id == int(message_id))
            .where(TransitionChannel.binding_pending.is_(True))
            .where(TransitionChannel.last_ingest_sequence < incoming_sequence)
        )
        has_drafts = s.scalar(drafts_query.with_only_columns(TransitionChannel.id).limit(1)) is not None
        if has_drafts:
            # Offer creation and queued activation hold the same lock, so the
            # channel cannot acquire both roles between validation and commit.
            guards.enter_context(OFFER_LIFECYCLE_DB_LOCK)
        transition = confirmed_transition_channel_tx(s, channel_id)
        if has_drafts:
            drafts = s.execute(drafts_query.with_for_update(of=TransitionChannel)).all()
            matches = []
            if (
                transition is None
                and automation_enabled_tx(s)
                and not transition_channel_used_by_offer_tx(s, channel_id)
            ):
                matches = [
                    draft for draft, approved, blocked in drafts
                    if approved and not blocked and draft.status != "no_rights"
                    and validate_binding_snapshot_tx(s, int(draft.worker_id), snapshot)[0]
                ]
            if len(matches) == 1:
                transition = matches[0]
                transition.binding_pending = False
                transition.disabled_reason = awaiting_sync_reason_for_transition(transition)
            for draft, _approved, _blocked in drafts:
                if draft is not transition:
                    # A newer edit without a matching link must still block
                    # an older spooled edit from confirming the draft later.
                    draft.last_ingest_sequence = incoming_sequence
            if len(matches) != 1 and drafts:
                s.commit()
        if transition is None:
            return {"tracked": has_drafts}
        is_current = int(message_id) == int(transition.message_id)
        if (
            is_current
            and incoming_sequence <= int(transition.last_ingest_sequence or 0)
        ):
            return {
                "tracked": True,
                "current": True,
                "stale": True,
            }
        candidate = None
        if not is_current:
            candidate = s.scalar(
                select(TransitionPostCandidate)
                .where(TransitionPostCandidate.transition_id == int(transition.id))
                .where(TransitionPostCandidate.message_id == int(message_id))
                .limit(1)
            )
            if (
                candidate is not None
                and incoming_sequence <= int(candidate.last_ingest_sequence or 0)
            ):
                return {
                    "tracked": True,
                    "current": False,
                    "candidate": bool(candidate.is_valid),
                    "stale": True,
                }

        # Do not read optional transition settings for ordinary offer-channel
        # posts that are not connected to this feature.
        control_links = link_control_enabled()
        now = utc_now()
        if channel_title is not None:
            transition.channel_title = str(channel_title or "")[:255]
        if channel_username is not None:
            transition.channel_username = str(channel_username or "").lstrip("@")[:64]
        worker = s.get(Worker, int(transition.worker_id))
        permission = link_access(s, worker.tg_id) if worker else None
        external_allowed = bool(permission and permission.existing_allowed)
        control_links = control_links and not external_allowed
        post_url = transition_post_url(
            int(transition.channel_id),
            transition.channel_username,
            int(message_id),
        )
        own, foreign = _ownership_for_snapshot_tx(s, int(transition.worker_id), snapshot)
        all_urls = set(distinct_snapshot_urls(snapshot))
        funnel_urls = trusted_bot_urls(s, int(transition.worker_id),
                                       distinct_snapshot_urls(snapshot, include_mentions=True))
        all_urls -= funnel_urls
        own_urls = {
            url
            for url in all_urls
            if link_fingerprint(url) in own
        }
        preferred_source_url = normalize_url(transition.current_source_url)
        if transition.current_link_id is not None:
            preferred_source_link = s.get(
                WorkerOfferLink,
                int(transition.current_link_id),
            )
            if (
                preferred_source_link is not None
                and int(preferred_source_link.worker_id)
                == int(transition.worker_id)
            ):
                live_source_url = normalize_url(preferred_source_link.invite_link)
                if not preferred_source_url:
                    preferred_source_url = live_source_url
                    transition.current_source_url = live_source_url
                    transition.current_source_fingerprint = link_fingerprint(
                        live_source_url
                    )
        preferred_source_present = bool(
            preferred_source_url and preferred_source_url in own_urls
        )
        ready_notification_id: int | None = None
        if is_current:
            if permission and permission.grace:
                previous = _load_snapshot(transition.snapshot_json)
                previously_allowed = {reference_key(value) for value in snapshot_references(previous)}
                previously_allowed.difference_update(previous.get("_link_policy_blocked", ()))
                known = known_urls(s, transition.worker_id) | previously_allowed
                blocked = {reference_key(value) for value in snapshot_references(snapshot) if not is_allowed(value, known)}
                if blocked:
                    snapshot = {**snapshot, "_link_policy_blocked": sorted(blocked)}
            transition.last_ingest_sequence = incoming_sequence
            if len(own_urls) == 1:
                installed_source_url = next(iter(own_urls))
                transition.current_source_url = installed_source_url
                transition.current_source_fingerprint = link_fingerprint(
                    installed_source_url
                )
                _, installed_link, source_offer_id = known_offer_link(s, transition.worker_id, installed_source_url)
                transition.current_link_id = installed_link.id if installed_link else None
                transition.current_offer_id = source_offer_id if source_offer_id and s.get(Offer, source_offer_id) else None
            incoming_fingerprint = snapshot_fingerprint(snapshot)
            if (
                incoming_fingerprint == str(transition.content_fingerprint or "")
                and str(transition.disabled_reason or "") not in AWAITING_SYNC_REASONS
            ):
                # The VPS inbox intentionally uses at-least-once replay.  If
                # cleanup failed after a successful DB commit, acknowledge the
                # exact duplicate without changing version or creating jobs.
                transition.last_seen_at = now
                transition.updated_at = now
                s.add(transition)
                s.commit()
                return {
                    "tracked": True,
                    "current": True,
                    "own_links": len(own_urls),
                    "foreign": bool(foreign),
                    "duplicate": True,
                }
            previous_status = str(transition.status or "error")
            previous_status_reason = str(transition.status_reason or "")
            protected_operational_status = previous_status in {"no_rights", "error"}
            transition.message_kind = str(snapshot.get("kind") or "text")[:16]
            transition.snapshot_json = snapshot_json(snapshot)
            transition.content_fingerprint = incoming_fingerprint
            transition.last_seen_at = now
            transition.updated_at = now
            transition.version = int(transition.version or 0) + 1
            current_alert_kind: str | None = None
            current_alert_text = ""
            if control_links and own_urls and len(all_urls) > 1:
                current_alert_kind = "multiple_links"
                current_alert_text = (
                    f"Обнаружено разных ссылок: {len(all_urls)}. "
                    "Среди них есть известная ссылка этого траффера."
                )
            elif control_links and not own_urls and foreign:
                current_alert_kind = "foreign_link"
                current_alert_text = (
                    "Известная ссылка этого траффера не найдена, но обнаружена "
                    "персональная ссылка другого траффера."
                )
            elif control_links and not own_urls and all_urls:
                current_alert_kind = "unknown_link"
                current_alert_text = (
                    "Известная персональная ссылка этого траффера не найдена. "
                    f"Неизвестных ссылок в посте: {len(all_urls)}."
                )
            current_alert_key = (
                _alert_dedupe_key(
                    transition,
                    kind=current_alert_kind,
                    token=transition.content_fingerprint,
                )
                if current_alert_kind
                else None
            )
            _resolve_stale_link_control_alerts_tx(
                s,
                transition,
                keep_dedupe_key=current_alert_key,
            )
            if current_alert_kind:
                _ensure_alert_tx(
                    s,
                    transition,
                    kind=current_alert_kind,
                    token=transition.content_fingerprint,
                    text=current_alert_text,
                )
            direct_destination = bool(funnel_urls and not all_urls or external_allowed and any(snapshot_references(snapshot)))
            if direct_destination and not own_urls:
                transition.current_link_id = transition.current_offer_id = None
                transition.current_source_url = transition.current_source_fingerprint = ""
            if not own_urls and not direct_destination:
                if previous_status == "awaiting_link" and not foreign:
                    transition.status = "awaiting_link"
                    transition.status_reason = (
                        "Бот ещё не увидел личную ссылку в исходной публикации."
                    )
                else:
                    if not protected_operational_status:
                        transition.status = "needs_link"
                        transition.status_reason = "В привязанном посте больше нет известной ссылки."
                    _queue_worker_notice_tx(
                        s,
                        int(transition.worker_id),
                        category=f"transition_needs_link:{int(transition.id)}:{transition.content_fingerprint[:16]}",
                        text=(
                            "! Переходник требует внимания\n\n"
                            "В привязанном посте больше нет твоей известной ссылки, поэтому бот "
                            "ничего не изменил и не будет вставлять ссылку в случайное место.\n\n"
                            "Что сделать: установи в этот пост персональную ссылку из раздела "
                            "«Офферы» или привяжи другой пост.\n\n"
                            f"→ Пост в переходнике\n{post_url}\n\n"
                            f"{TRANSITION_WORKER_SUPPORT_TEXT}"
                        ),
                    )
            elif len(own_urls) > 1 and not preferred_source_present:
                if not protected_operational_status:
                    transition.status = "ambiguous"
                    transition.status_reason = "В посте несколько разных исторических ссылок."
            else:
                pending_sync_reason = str(transition.disabled_reason or "")
                if protected_operational_status:
                    # If this was the exact post-sync update, remember that it
                    # completed without pretending the edit permission was
                    # restored.  A successful explicit rights check can then
                    # resume the intended switch state without another edit.
                    if pending_sync_reason in AWAITING_SYNC_REASONS:
                        worker_eligible = bool(
                            worker is not None
                            and worker.is_approved
                            and not worker.is_blocked
                        )
                        if not worker_eligible:
                            transition.auto_replace_enabled = False
                            transition.disabled_reason = "worker_inactive"
                        elif pending_sync_reason == "awaiting_post_sync_manual_off":
                            transition.auto_replace_enabled = False
                            transition.disabled_reason = "worker_disabled"
                        else:
                            transition.auto_replace_enabled = True
                            transition.disabled_reason = ""
                    transition.status = previous_status
                    transition.status_reason = previous_status_reason
                elif pending_sync_reason in AWAITING_SYNC_REASONS:
                    transition.status = "active"
                    transition.status_reason = ""
                    worker_eligible = bool(
                        worker is not None
                        and worker.is_approved
                        and not worker.is_blocked
                    )
                    if not worker_eligible:
                        transition.auto_replace_enabled = False
                        transition.disabled_reason = "worker_inactive"
                    elif pending_sync_reason == "awaiting_post_sync_manual_off":
                        transition.auto_replace_enabled = False
                        transition.disabled_reason = "worker_disabled"
                    else:
                        transition.auto_replace_enabled = True
                        transition.disabled_reason = ""
                        sole = transition_offer(s, transition)
                        if sole is not None:
                            chosen = assigned_link(s, transition.worker_id, sole, TRANSITION, transition_id=transition.id)
                            if not chosen or chosen.id != transition.current_link_id:
                                queue_transition_job_tx(s, transition, sole)
                    ready_notification_id = _queue_worker_notice_tx(
                        s,
                        int(transition.worker_id),
                        category=(
                            f"transition_ready:{int(transition.id)}:"
                            f"{int(transition.message_id)}"
                        ),
                        text=(
                            "✓ Публикация переходника подтверждена\n\n"
                            "Бот увидел исходную публикацию и нашёл твою ссылку. "
                            "Привязка завершена.\n\n"
                            f"Публикация: {post_url}\n\n"
                            "Текущий режим автозамены показан в разделе "
                            "«Профиль» → «Переходник»."
                        ),
                    )
                else:
                    transition.status = "active"
                    transition.status_reason = ""
                    if transition.auto_replace_enabled and own_urls:
                        sole = transition_offer(s, transition)
                        if sole is not None:
                            target_link = assigned_link(s, transition.worker_id, sole, TRANSITION, transition_id=transition.id)
                            target_present = bool(
                                target_link is not None
                                and link_fingerprint(target_link.invite_link)
                                in {
                                    link_fingerprint(url)
                                    for url in own_urls
                                    if link_fingerprint(url)
                                }
                            )
                            if target_present:
                                transition.current_offer_id = int(sole.id)
                                transition.current_link_id = int(target_link.id)
                                transition.current_source_url = normalize_url(
                                    target_link.invite_link
                                )
                                transition.current_source_fingerprint = (
                                    link_fingerprint(target_link.invite_link)
                                )
                                if transition.last_success_at is None:
                                    transition.last_success_at = now
                            else:
                                queue_transition_job_tx(s, transition, sole)
            s.add(transition)
        else:
            candidate_valid, _candidate_reason, _candidate_own, _candidate_foreign = (
                validate_binding_snapshot_tx(s, int(transition.worker_id), snapshot)
            )
            if not candidate_valid:
                if candidate is None:
                    candidate = TransitionPostCandidate(
                        transition_id=int(transition.id),
                        message_id=int(message_id),
                    )
                candidate.message_kind = str(snapshot.get("kind") or "text")[:16]
                candidate.snapshot_json = snapshot_json(snapshot)
                candidate.content_fingerprint = snapshot_fingerprint(snapshot)
                candidate.matched_link_fingerprints = "[]"
                candidate.is_valid = False
                candidate.last_ingest_sequence = incoming_sequence
                candidate.last_seen_at = now
                s.add(candidate)
                s.commit()
                return {
                    "tracked": True,
                    "current": False,
                    "own_links": len(own_urls),
                    "foreign": bool(foreign),
                    "candidate": False,
                }
            if candidate is None:
                candidate = TransitionPostCandidate(
                    transition_id=int(transition.id), message_id=int(message_id)
                )
            candidate.message_kind = str(snapshot.get("kind") or "text")[:16]
            candidate.snapshot_json = snapshot_json(snapshot)
            candidate.content_fingerprint = snapshot_fingerprint(snapshot)
            candidate.matched_link_fingerprints = json.dumps(sorted(own))
            candidate.is_valid = True
            candidate.last_ingest_sequence = incoming_sequence
            candidate.last_seen_at = now
            s.add(candidate)
            s.flush()
            stale_candidate_ids = list(s.scalars(
                select(TransitionPostCandidate.id)
                .where(TransitionPostCandidate.transition_id == int(transition.id))
                .order_by(
                    TransitionPostCandidate.last_seen_at.desc(),
                    TransitionPostCandidate.id.desc(),
                )
                .offset(TRANSITION_CANDIDATE_LIMIT)
                .limit(1_000)
            ).all())
            if stale_candidate_ids:
                s.execute(
                    delete(TransitionPostCandidate).where(
                        TransitionPostCandidate.id.in_(stale_candidate_ids)
                    )
                )
            _queue_worker_notice_tx(
                s,
                int(transition.worker_id),
                category=f"transition_candidate:{int(transition.id)}:{int(message_id)}",
                text=(
                    "⌕ Найден другой пост с твоей ссылкой\n\n"
                    "В подключённом канале появился новый пост с персональной ссылкой, "
                    "которую бот уже распознаёт. Текущий привязанный пост не изменён.\n\n"
                    "Если теперь нужно работать с найденным постом, открой «Профиль» → "
                    "«Переходник» и выбери его вручную.\n\n"
                    "→ Найденный пост\n"
                    f"{transition_post_url(int(transition.channel_id), transition.channel_username, int(message_id))}"
                ),
            )
        s.commit()
        return {
            "tracked": True,
            "current": is_current,
            "own_links": len(own_urls),
            "foreign": bool(foreign),
            "ready_notification_id": ready_notification_id,
        }


def _claim_job() -> dict[str, Any] | None:
    now = utc_now()
    with session() as s:
        if not automation_enabled_tx(s):
            cancel_all_transition_jobs_tx(
                s,
                "Автозамена глобально отключена администратором.",
            )
            s.commit()
            return None
        query = (
            select(TransitionJob)
            .where(TransitionJob.status.in_(("pending", "retry")))
            .where(or_(TransitionJob.next_attempt_at.is_(None), TransitionJob.next_attempt_at <= now))
            .order_by(TransitionJob.priority.asc(), TransitionJob.id.asc())
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        job = s.scalar(query)
        if job is None:
            return None
        job.status = "processing"
        job.attempts = int(job.attempts or 0) + 1
        job.started_at = now
        job.next_attempt_at = None
        s.add(job)
        s.commit()
        return {"id": int(job.id), "attempts": int(job.attempts)}


def reset_interrupted_jobs() -> int:
    with session() as s:
        result = s.execute(
            update(TransitionJob)
            .where(TransitionJob.status == "processing")
            .values(
                status="retry",
                next_attempt_at=None,
                last_error="Восстановлено после перезапуска процесса.",
            )
        )
        s.commit()
        return int(result.rowcount or 0)


def _finish_job(
    job_id: int,
    *,
    status: str,
    error: str = "",
    retry_after: int | None = None,
    target_link_id: int | None = None,
) -> None:
    with session() as s:
        job = s.get(TransitionJob, int(job_id))
        if job is None:
            return
        # A user/admin action can cancel a claimed job while its Telegram call
        # is in flight.  Cancellation must win: a late API response must never
        # resurrect the row as done/retry/failed and make the UI misleading.
        if str(job.status or "") != "processing":
            return
        job.status = str(status)
        job.last_error = str(error or "")[:2000]
        job.target_link_id = int(target_link_id) if target_link_id is not None else job.target_link_id
        if status != "retry" and str(job.remote_invite_state or "") in {
            "created",
            "cleanup",
        }:
            _queue_remote_invite_cleanup_tx(s, job)
        if status == "retry":
            delay = (
                max(int(retry_after), 1)
                if retry_after is not None
                else min(30 * (2 ** max(int(job.attempts or 1) - 1, 0)), 3600)
            )
            job.next_attempt_at = utc_now() + timedelta(seconds=delay)
            job.finished_at = None
        else:
            job.next_attempt_at = None
            job.finished_at = utc_now()
            live_sibling_job = s.scalar(
                select(TransitionJob.id)
                .where(TransitionJob.id != int(job.id))
                .where(TransitionJob.worker_id == int(job.worker_id))
                .where(TransitionJob.offer_id == int(job.offer_id))
                .where(TransitionJob.status.in_(("pending", "retry", "processing")))
                .order_by(TransitionJob.id.asc())
                .limit(1)
            )
            worker = s.get(Worker, int(job.worker_id))
            offer = s.get(Offer, int(job.offer_id))
            transition = s.get(TransitionChannel, int(job.transition_id))
            # A post edit can create a newer versioned job while the old one
            # is still running.  Do not release a premature failure message:
            # the last live job owns the single combined offer notification.
            if (
                live_sibling_job is None
                and worker is not None
                and offer is not None
            ):
                _release_offer_announcement_tx(
                    s,
                    worker=worker,
                    offer=offer,
                    transition=transition,
                    outcome="failed",
                    reason=(
                        str(error or "Автозамена не была завершена.")
                        if status != "done"
                        else "Telegram не подтвердил итоговое состояние переходника."
                    ),
                    held_only=True,
                )
        s.add(job)
        s.commit()


def ready_offer_notification_id_for_job(job_id: int) -> int | None:
    """Return the combined offer/result notice released by a terminal job."""
    with session() as s:
        job = s.get(TransitionJob, int(job_id))
        if job is None or str(job.status or "") not in {"done", "failed", "skipped"}:
            return None
        notification = _offer_announcement_tx(
            s,
            int(job.worker_id),
            int(job.offer_id),
        )
        if notification is None or str(notification.status or "") not in {"pending", "retry"}:
            return None
        next_attempt = notification.next_attempt_at
        if next_attempt is not None:
            if next_attempt.tzinfo is None:
                next_attempt = next_attempt.replace(tzinfo=timezone.utc)
            if next_attempt > utc_now():
                return None
        return int(notification.id)


def _job_context(job_id: int) -> dict[str, Any] | None:
    with session() as s:
        job = s.get(TransitionJob, int(job_id))
        if job is None:
            return None
        transition = s.get(TransitionChannel, int(job.transition_id))
        worker = s.get(Worker, int(job.worker_id))
        offer = s.get(Offer, int(job.offer_id))
        if transition is None or worker is None or offer is None:
            return None
        sole = transition_offer(s, transition)
        if (
            not automation_enabled_tx(s)
            or transition.binding_pending
            or not transition.auto_replace_enabled
            or str(transition.status or "") != "active"
            or not worker.is_approved
            or worker.is_blocked
        ):
            return {"skip": "Траффер или переходник больше не активны."}
        if sole is None or int(sole.id) != int(offer.id):
            return {"skip": "Для переходника выбран другой оффер или нужен ручной выбор ссылки."}
        _, selected_id = transition_selection(s, transition)
        selected = s.get(WorkerOfferLink, selected_id) if selected_id else None
        link = selected if valid_link(selected, worker.id, offer) else assigned_link(s, worker.id, offer, TRANSITION, transition_id=transition.id)
        source_link = (
            s.get(WorkerOfferLink, int(transition.current_link_id))
            if transition.current_link_id is not None
            else None
        )
        source_link_url = (
            str(source_link.invite_link or "")
            if source_link is not None
            and int(source_link.worker_id) == int(worker.id)
            else ""
        )
        if not source_link_url:
            source_link_url = str(transition.current_source_url or "")
        return {
            "job_id": int(job.id),
            "attempts": int(job.attempts or 0),
            "transition_id": int(transition.id),
            "worker_id": int(worker.id),
            "worker_name": str(worker.display_name or worker.username or f"ID{worker.tg_id}"),
            "offer_id": int(offer.id),
            "offer_title": str(offer.title or f"Оффер #{offer.id}"),
            "offer_channel_id": int(offer.channel_id),
            "billing_basis": str(getattr(offer, "billing_basis", "join_request") or "join_request"),
            "join_mode": str(getattr(offer, "join_mode", "approval_required") or "approval_required"),
            "snapshot": _load_snapshot(transition.snapshot_json),
            "transition_version": int(transition.version or 1),
            "transition_status": str(transition.status or ""),
            "channel_id": int(transition.channel_id),
            "channel_title": str(transition.channel_title or ""),
            "channel_username": str(transition.channel_username or ""),
            "message_id": int(transition.message_id),
            "link_id": int(link.id) if link else None,
            "link_url": str(link.invite_link or "") if link else "",
            "source_link_url": source_link_url,
            "job_remote_invite_url": str(job.remote_invite_url or ""),
            "job_remote_invite_code": str(job.remote_invite_code or ""),
            "job_remote_invite_state": str(job.remote_invite_state or ""),
            "job_link_generation": int(job.link_generation or 0),
        }


def _refresh_context_snapshot(context: dict[str, Any]) -> bool:
    """Refresh mutable post data immediately before the Telegram edit.

    Link creation is an awaited network operation.  During that pause the
    traffer can edit the post or bind a different post.  Never write the old
    snapshot back over such a change.
    """
    with session() as s:
        transition = s.get(TransitionChannel, int(context["transition_id"]))
        worker = s.get(Worker, int(context["worker_id"]))
        sole = transition_offer(s, transition)
        if (
            not automation_enabled_tx(s)
            or transition is None
            or worker is None
            or sole is None
            or int(sole.id) != int(context["offer_id"])
            or not transition.auto_replace_enabled
            or str(transition.status or "") != "active"
            or not worker.is_approved
            or worker.is_blocked
            or int(transition.channel_id) != int(context["channel_id"])
            or int(transition.message_id) != int(context["message_id"])
        ):
            return False
        if context.get("link_id") and not valid_link(
            s.get(WorkerOfferLink, context["link_id"]), worker.id, sole
        ):
            return False
        context["snapshot"] = _load_snapshot(transition.snapshot_json)
        context["transition_version"] = int(transition.version or 1)
        context["transition_status"] = str(transition.status or "")
        context["channel_title"] = str(transition.channel_title or "")
        context["channel_username"] = str(transition.channel_username or "")
        return True


async def _validate_live_transition_access(bot, context: dict[str, Any]) -> str:
    """Return a confirmed access problem; transient Telegram errors propagate."""
    channel_id = int(context["channel_id"])
    chat = await telegram_mutation_gate.run(
        lambda: bot.get_chat(channel_id),
        priority=BACKGROUND_TELEGRAM_PRIORITY,
    )
    chat_type_raw = getattr(chat, "type", "") or ""
    chat_type = str(getattr(chat_type_raw, "value", chat_type_raw)).split(".")[-1].lower()
    if chat_type != "channel":
        return "Привязанный чат больше не является Telegram-каналом."

    current_title = str(getattr(chat, "title", "") or "")[:255]
    current_username = str(getattr(chat, "username", "") or "").lstrip("@")[:64]
    if (
        current_title != str(context.get("channel_title") or "")
        or current_username != str(context.get("channel_username") or "")
    ):
        with session() as s:
            transition = s.get(TransitionChannel, int(context["transition_id"]))
            if (
                transition is not None
                and int(transition.channel_id) == int(context["channel_id"])
                and int(transition.message_id) == int(context["message_id"])
                and int(transition.version or 1)
                == int(context.get("transition_version") or 1)
            ):
                transition.channel_title = current_title
                transition.channel_username = current_username
                transition.updated_at = utc_now()
                s.add(transition)
                s.commit()
        context["channel_title"] = current_title
        context["channel_username"] = current_username

    bot_user_id = int(getattr(bot, "id", 0) or 0)
    if bot_user_id <= 0:
        me = await telegram_mutation_gate.run(
            bot.get_me,
            priority=BACKGROUND_TELEGRAM_PRIORITY,
        )
        bot_user_id = int(me.id)
    bot_member = await telegram_mutation_gate.run(
        lambda: bot.get_chat_member(channel_id, bot_user_id),
        priority=BACKGROUND_TELEGRAM_PRIORITY,
    )
    bot_status_raw = getattr(bot_member, "status", "") or ""
    bot_status = str(
        getattr(bot_status_raw, "value", bot_status_raw)
    ).split(".")[-1].lower()
    bot_can_edit = bot_status in {"creator", "owner"} or (
        bot_status == "administrator"
        and bool(getattr(bot_member, "can_edit_messages", False))
    )
    if not bot_can_edit:
        return "Бот потерял право «Изменение сообщений» в переходнике."

    with session() as s:
        transition = s.get(TransitionChannel, int(context["transition_id"]))
        if (
            transition is not None
            and int(transition.channel_id) == int(context["channel_id"])
            and int(transition.message_id) == int(context["message_id"])
            and int(transition.version or 1)
            == int(context.get("transition_version") or 1)
        ):
            transition.last_checked_at = utc_now()
            transition.updated_at = utc_now()
            s.add(transition)
            s.commit()
    return ""


def _record_link_history_tx(s, link: WorkerOfferLink) -> None:
    normalized = str(link.invite_link or "").strip()
    fingerprint = link_fingerprint(normalized)
    if not fingerprint:
        return
    existing = s.scalar(
        select(TransitionLinkHistory)
        .where(TransitionLinkHistory.worker_id == int(link.worker_id))
        .where(TransitionLinkHistory.link_fingerprint == fingerprint)
        .limit(1)
    )
    now = utc_now()
    if existing is None:
        s.add(TransitionLinkHistory(
            worker_id=int(link.worker_id),
            source_offer_id=int(link.offer_id),
            source_worker_offer_link_id=int(link.id),
            invite_link=normalized,
            link_fingerprint=fingerprint,
            first_seen_at=getattr(link, "created_at", None) or now,
            last_seen_at=now,
        ))
    else:
        existing.invite_link = normalized
        existing.source_offer_id = int(link.offer_id)
        existing.source_worker_offer_link_id = int(link.id)
        existing.last_seen_at = now
        s.add(existing)


async def _ensure_target_link(
    context: dict[str, Any],
    *,
    bot,
    total_link_limit: int,
    build_link_name: Callable[[str, int, int], str],
    revoke_orphan: Callable[[int, str], Awaitable[bool]],
) -> tuple[int, str]:
    if context.get("link_id") and context.get("link_url"):
        return int(context["link_id"]), str(context["link_url"])

    job_id = int(context.get("job_id") or 0)
    generation = 0
    checkpointed_url = ""
    checkpointed_code = ""
    with session() as s:
        offer = s.get(Offer, context["offer_id"])
        if not offer or not offer.is_open:
            raise TransitionContextChanged("Оффер больше недоступен.")
        rows = active_links(s, context["worker_id"], offer)
        if len({row.invite_link for row in rows}) >= link_permissions(s, context["worker_id"], offer.id)[0]:
            raise RuntimeError("Достигнут личный лимит ссылок оффера.")
        total_count = int(
            s.scalar(
                select(func.count(WorkerOfferLink.id))
                .where(WorkerOfferLink.offer_id == int(context["offer_id"]))
                .where(WorkerOfferLink.is_active == True)  # noqa: E712
            )
            or 0
        )
        if total_count >= int(total_link_limit):
            raise RuntimeError(
                f"Достигнут общий лимит проекта: {int(total_link_limit)} ссылок."
            )
        link_name = build_link_name(
            str(context["worker_name"]), int(context["worker_id"]), 1
        )
        job = (
            s.scalar(
                select(TransitionJob)
                .where(TransitionJob.id == job_id)
                .with_for_update()
            )
            if job_id > 0
            else None
        )
        if (
            job is not None
            and str(job.remote_invite_state or "") == "created"
            and str(job.remote_invite_url or "").strip()
        ):
            generation = int(job.link_generation or 1)
            checkpointed_url = str(job.remote_invite_url).strip()
            checkpointed_code = str(job.remote_invite_code or "")
        elif (
            job is not None
            and str(job.remote_invite_state or "") in {"planned", "uncertain"}
            and int(job.attempts or 0) > 1
        ):
            job.remote_invite_state = "uncertain"
            s.add(job)
            s.commit()
            raise RemoteInviteOutcomeUnknown(
                "Предыдущий createChatInviteLink завершился без подтверждённого ответа. "
                "Новая ссылка автоматически не создаётся, чтобы не оставить дубликаты."
            )
        elif job is not None:
            generation = int(job.link_generation or 0) + 1
            job.link_generation = generation
            job.remote_invite_url = ""
            job.remote_invite_code = ""
            job.remote_invite_state = "planned"
            s.add(job)
            s.commit()
        else:
            # Kept for isolated unit calls; production transition jobs always
            # carry their durable job id.
            generation = max(int(context.get("job_link_generation") or 0) + 1, 1)

    async def create_operation():
        # A foreground request may have been served while this background
        # operation was waiting in the shared Telegram lane.  Re-check inside
        # the lane so an already persisted manual link wins and no redundant
        # Telegram invite is created.
        with session() as s:
            offer = s.get(Offer, context["offer_id"])
            transition = s.get(TransitionChannel, context["transition_id"])
            target = transition_offer(s, transition)
            if not target or target.id != context["offer_id"]:
                raise TransitionContextChanged("Назначение переходника изменилось.")
            existing = assigned_link(s, context["worker_id"], offer, TRANSITION, transition_id=transition.id)
            if existing is not None:
                if job_id > 0:
                    planned_job = s.get(TransitionJob, job_id)
                    if (
                        planned_job is not None
                        and int(planned_job.link_generation or 0) == generation
                        and str(planned_job.remote_invite_state or "") == "planned"
                    ):
                        planned_job.remote_invite_state = ""
                        s.add(planned_job)
                        s.commit()
                return ("existing", int(existing.id), str(existing.invite_link))
        invite = await bot.create_chat_invite_link(
            chat_id=int(context["offer_channel_id"]),
            name=str(link_name)[:32],
            creates_join_request=(str(context.get("billing_basis") or "join_request") != "subscriber"),
        )
        expected_request_mode = str(context.get("billing_basis") or "join_request") != "subscriber"
        observed_request_mode = getattr(invite, "creates_join_request", None)
        if observed_request_mode is None or bool(observed_request_mode) != bool(expected_request_mode):
            try:
                await telegram_mutation_gate.run(
                    lambda: bot.revoke_chat_invite_link(
                        chat_id=int(context["offer_channel_id"]),
                        invite_link=str(invite.invite_link or ""),
                    ),
                    priority=BACKGROUND_TELEGRAM_PRIORITY,
                )
            except Exception:
                logging.exception("Could not revoke a transition invite with a mismatched mode")
            raise RuntimeError("Telegram returned a transition invite with a mismatched join mode")
        created_url = str(invite.invite_link or "").strip()
        created_code = created_url.split("+")[-1] if "+" in created_url else ""
        if job_id > 0:
            try:
                with session() as checkpoint_session:
                    current_job = checkpoint_session.scalar(
                        select(TransitionJob)
                        .where(TransitionJob.id == job_id)
                        .with_for_update()
                    )
                    if (
                        current_job is None
                        or int(current_job.link_generation or 0) != generation
                    ):
                        raise RuntimeError("Transition job changed before invite checkpoint")
                    current_job.remote_invite_url = created_url
                    current_job.remote_invite_code = created_code
                    current_job.remote_invite_state = "created"
                    checkpoint_session.add(current_job)
                    checkpoint_session.commit()
            except Exception as exc:
                raise RemoteInviteCheckpointError(
                    int(context["offer_channel_id"]),
                    created_url,
                    exc,
                ) from exc
        return ("created", created_url, created_code)

    if checkpointed_url:
        creation_result = ("created", checkpointed_url, checkpointed_code)
    else:
        creation_task = asyncio.create_task(
            telegram_mutation_gate.run(
                create_operation,
                priority=BACKGROUND_TELEGRAM_PRIORITY,
            )
        )
        try:
            creation_result = await asyncio.shield(creation_task)
        except asyncio.CancelledError:
            # A normal service stop should not interrupt the tiny
            # create-and-checkpoint section after Telegram has returned.
            try:
                await asyncio.wait_for(asyncio.shield(creation_task), timeout=20)
            except RemoteInviteCheckpointError as exc:
                await revoke_orphan(exc.chat_id, exc.invite_url)
            except Exception:
                pass
            raise
        except RemoteInviteCheckpointError as exc:
            await revoke_orphan(exc.chat_id, exc.invite_url)
            raise
        except (TelegramRetryAfter, TelegramBadRequest, TelegramForbiddenError):
            if job_id > 0:
                with session() as s:
                    job = s.get(TransitionJob, job_id)
                    if (
                        job is not None
                        and int(job.link_generation or 0) == generation
                        and str(job.remote_invite_state or "") == "planned"
                    ):
                        job.remote_invite_state = ""
                        s.add(job)
                        s.commit()
            raise
        except (TelegramNetworkError, TelegramServerError) as exc:
            if job_id > 0:
                with session() as s:
                    job = s.get(TransitionJob, job_id)
                    if (
                        job is not None
                        and int(job.link_generation or 0) == generation
                    ):
                        job.remote_invite_state = "uncertain"
                        s.add(job)
                        s.commit()
            raise RemoteInviteOutcomeUnknown(
                "Telegram не подтвердил результат создания ссылки; "
                "повторное создание остановлено для защиты от дублирования."
            ) from exc
    if creation_result[0] == "existing":
        return int(creation_result[1]), str(creation_result[2])
    created_url = str(creation_result[1])
    created_code = str(creation_result[2] or "")
    keep_created = False
    try:
        with session() as s:
            offer = s.scalar(
                select(Offer)
                .where(Offer.id == int(context["offer_id"]))
                .with_for_update()
            )
            transition = s.get(TransitionChannel, int(context["transition_id"]))
            worker = s.get(Worker, int(context["worker_id"]))
            job = s.get(TransitionJob, job_id) if job_id > 0 else None
            sole = transition_offer(s, transition)
            if (
                offer is None
                or transition is None
                or worker is None
                or sole is None
                or int(sole.id) != int(offer.id)
                or not transition.auto_replace_enabled
                or str(transition.status or "") != "active"
                or not worker.is_approved
                or worker.is_blocked
            ):
                raise RuntimeError("Оффер или доступ траффера изменился во время создания ссылки.")
            existing = assigned_link(s, worker.id, offer, TRANSITION, transition_id=transition.id)
            if existing is not None:
                s.commit()
                return int(existing.id), str(existing.invite_link)
            if len({row.invite_link for row in active_links(s, worker.id, offer)}) >= link_permissions(s, worker.id, offer.id)[0]:
                raise RuntimeError("Достигнут личный лимит ссылок оффера.")
            total_count = int(
                s.scalar(
                    select(func.count(WorkerOfferLink.id))
                    .where(WorkerOfferLink.offer_id == int(offer.id))
                    .where(WorkerOfferLink.is_active == True)  # noqa: E712
                )
                or 0
            )
            if total_count >= int(total_link_limit):
                raise RuntimeError(
                    f"Достигнут общий лимит проекта: {int(total_link_limit)} ссылок."
                )
            link = WorkerOfferLink(
                worker_id=int(worker.id),
                offer_id=int(offer.id),
                invite_link=created_url,
                invite_code=created_code,
                link_name=str(link_name),
                expected_join_mode=str(context.get("join_mode") or "approval_required"),
                observed_join_mode=str(context.get("join_mode") or "approval_required"),
                mode_verified_at=utc_now(),
                mode_mismatch=False,
                creation_request_key=(
                    f"transition-job:{job_id}:g:{generation}"
                    if job_id > 0
                    else f"transition:{int(context['transition_id'])}:g:{generation}:{uuid4().hex[:12]}"
                ),
            )
            s.add(link)
            s.flush()
            _record_link_history_tx(s, link)
            project_permission = s.scalar(
                select(LinkPermission)
                .where(LinkPermission.worker_id == int(worker.id))
                .where(LinkPermission.offer_id == int(offer.id))
                .limit(1)
            )
            if project_permission is None:
                default_permission = s.scalar(
                    select(LinkPermission)
                    .where(LinkPermission.worker_id == int(worker.id))
                    .where(LinkPermission.offer_id.is_(None))
                    .order_by(LinkPermission.id.desc())
                    .limit(1)
                )
                try:
                    frozen_limit = max(
                        int(getattr(default_permission, "max_links", 1) or 1),
                        1,
                    )
                except (TypeError, ValueError):
                    frozen_limit = 1
                s.add(LinkPermission(
                    worker_id=int(worker.id),
                    offer_id=int(offer.id),
                    max_links=frozen_limit,
                ))
            if job is not None:
                job.target_link_id = int(link.id)
                job.remote_invite_state = "persisted"
                s.add(job)
            s.commit()
            keep_created = True
            return int(link.id), created_url
    finally:
        if not keep_created:
            try:
                revoked = await revoke_orphan(
                    int(context["offer_channel_id"]), created_url
                )
                if job_id > 0:
                    with session() as s:
                        job = s.get(TransitionJob, job_id)
                        if (
                            job is not None
                            and int(job.link_generation or 0) == generation
                            and str(job.remote_invite_url or "") == created_url
                        ):
                            job.remote_invite_state = (
                                "revoked" if revoked else "cleanup"
                            )
                            s.add(job)
                            s.commit()
            except Exception:
                logging.exception("Could not queue orphan transition invite for revocation")


def _snapshot_ownership_context(
    transition_id: int,
    worker_id: int,
    snapshot: dict[str, Any],
) -> tuple[set[str], set[str]]:
    with session() as s:
        return _ownership_for_snapshot_tx(s, int(worker_id), snapshot)


def _context_post_url(context: dict[str, Any]) -> str:
    return transition_post_url(
        int(context["channel_id"]),
        str(context.get("channel_username") or ""),
        int(context["message_id"]),
    )


def _mark_transition_problem(
    context: dict[str, Any],
    *,
    status: str,
    reason: str,
    alert_kind: str | None = None,
    alert_token: str = "",
    alert_text: str = "",
) -> None:
    with session() as s:
        transition = s.get(TransitionChannel, int(context["transition_id"]))
        if (
            transition is None
            or int(transition.channel_id) != int(context["channel_id"])
            or int(transition.message_id) != int(context["message_id"])
            or int(transition.version or 1)
            != int(context.get("transition_version") or 1)
        ):
            return
        transition.status = str(status)[:32]
        transition.status_reason = str(reason)
        if str(status) == "no_rights":
            transition.disabled_reason = awaiting_sync_reason_for_transition(
                transition
            )
            transition.auto_replace_enabled = False
            transition.last_ingest_sequence = max(
                int(transition.last_ingest_sequence or 0),
                new_channel_post_ingest_sequence(),
            )
            transition.version = int(transition.version or 0) + 1
        transition.last_checked_at = utc_now()
        transition.updated_at = utc_now()
        s.add(transition)
        if alert_kind:
            _ensure_alert_tx(
                s,
                transition,
                kind=alert_kind,
                token=alert_token or str(context.get("offer_id") or ""),
                text=_safe_transition_alert_text(alert_text or reason),
                offer_id=int(context["offer_id"]) if context.get("offer_id") else None,
            )
        s.commit()


def _queue_permanent_failure_notice(
    context: dict[str, Any],
    reason: str,
    *,
    custom_hint: str | None = None,
) -> None:
    with session() as s:
        transition = s.get(TransitionChannel, int(context["transition_id"]))
        if (
            transition is None
            or int(transition.channel_id) != int(context["channel_id"])
            or int(transition.message_id) != int(context["message_id"])
            or int(transition.version or 1)
            != int(context.get("transition_version") or 1)
        ):
            return
        worker = s.get(Worker, int(context["worker_id"]))
        offer = s.get(Offer, int(context.get("offer_id") or 0))
        if worker is None or offer is None:
            return
        detailed_reason = str(reason or "Автозамена не выполнена.").strip()
        if custom_hint:
            detailed_reason = f"{detailed_reason} {' '.join(str(custom_hint).split())}"
        _release_offer_announcement_tx(
            s,
            worker=worker,
            offer=offer,
            transition=transition,
            outcome="failed",
            reason=detailed_reason,
            target_url=str(context.get("link_url") or "").strip(),
        )
        s.commit()


def _retry_or_fail_job(
    job_id: int,
    context: dict[str, Any],
    exc: Exception,
    *,
    retry_after: int | None = None,
    target_link_id: int | None = None,
) -> None:
    error = f"{type(exc).__name__}: {exc}"
    attempts = int(context.get("attempts") or 1)
    if attempts < int(CFG.TRANSITION_JOB_MAX_ATTEMPTS):
        _finish_job(
            int(job_id),
            status="retry",
            error=error,
            retry_after=retry_after,
            target_link_id=target_link_id,
        )
        return
    if isinstance(exc, TelegramRetryAfter):
        worker_reason = (
            "Telegram получал запросы слишком часто и не позволил завершить замену вовремя."
        )
    elif isinstance(exc, (TelegramNetworkError, TelegramServerError)):
        worker_reason = (
            "Telegram был временно недоступен и не подтвердил замену ссылки."
        )
    else:
        worker_reason = "Telegram не подтвердил замену ссылки."
    reason = f"{worker_reason} Выполнено автоматических повторных попыток: {attempts}."
    _mark_transition_problem(
        context,
        status="error",
        reason=reason,
        alert_kind="error",
        alert_token=f"{context.get('offer_id')}:{context.get('transition_version')}:max-retries",
        alert_text=(
            f"Автозамена в переходнике не выполнена после {attempts} попыток. "
            f"Траффер: {context['worker_name']}. Причина: {exc}\n"
            f"Пост: {_context_post_url(context)}"
        ),
    )
    _queue_permanent_failure_notice(context, reason)
    _finish_job(
        int(job_id),
        status="failed",
        error=error,
        target_link_id=target_link_id,
    )


def _promote_unique_candidate_after_missing(context: dict[str, Any]) -> bool:
    with session() as s:
        transition = s.get(TransitionChannel, int(context["transition_id"]))
        if (
            transition is None
            or int(transition.channel_id) != int(context["channel_id"])
            or int(transition.message_id) != int(context["message_id"])
        ):
            return False
        candidates = s.scalars(
            select(TransitionPostCandidate)
            .where(TransitionPostCandidate.transition_id == int(transition.id))
            .where(TransitionPostCandidate.message_id != int(transition.message_id))
            .where(TransitionPostCandidate.is_valid == True)  # noqa: E712
            .order_by(TransitionPostCandidate.last_seen_at.desc(), TransitionPostCandidate.id.desc())
            .limit(4)
        ).all()
        # More than three candidates means that a bounded scan cannot prove
        # uniqueness.  Refuse automatic promotion and let the traffer select
        # the intended post explicitly.
        if len(candidates) > 3:
            return False
        viable: list[tuple[TransitionPostCandidate, dict[str, Any]]] = []
        for candidate in candidates:
            snapshot = _load_snapshot(candidate.snapshot_json)
            valid, _reason, own, _foreign = validate_binding_snapshot_tx(
                s, int(transition.worker_id), snapshot
            )
            # Recheck ownership and subscription before adopting a saved post.
            if valid and (own or trusted_bot_urls(s, transition.worker_id, distinct_snapshot_urls(snapshot))):
                viable.append((candidate, snapshot))
        if len(viable) != 1:
            return False
        candidate, snapshot = viable[0]
        transition.message_id = int(candidate.message_id)
        transition.message_kind = str(candidate.message_kind or "text")
        transition.snapshot_json = snapshot_json(snapshot)
        transition.content_fingerprint = snapshot_fingerprint(snapshot)
        transition.status = "active"
        transition.status_reason = ""
        transition.last_seen_at = candidate.last_seen_at
        transition.updated_at = utc_now()
        transition.version = int(transition.version or 0) + 1
        s.add(transition)
        s.execute(
            delete(TransitionPostCandidate).where(
                TransitionPostCandidate.transition_id == int(transition.id)
            )
        )
        s.commit()
        return True


def _entities(snapshot: dict[str, Any]) -> list[MessageEntity] | None:
    rows = list(snapshot.get("entities") or [])
    return [MessageEntity.model_validate(row) for row in rows] if rows else None


def _markup(snapshot: dict[str, Any]) -> InlineKeyboardMarkup | None:
    value = snapshot.get("reply_markup")
    return InlineKeyboardMarkup.model_validate(value) if value else None


def _link_preview_options(snapshot: dict[str, Any]) -> LinkPreviewOptions | None:
    value = snapshot.get("link_preview_options")
    return LinkPreviewOptions.model_validate(value) if value else None


def _assert_edit_context_current(
    context: dict[str, Any],
    *,
    expected_source_fingerprint: str,
) -> None:
    """Re-check mutable state inside the Telegram lane, immediately before edit."""
    if has_pending_spooled_channel_post(
        int(context["channel_id"]),
        int(context["message_id"]),
    ):
        # The polling handler has already made a newer Telegram update durable,
        # but its database transaction may still be in progress. Never let a
        # stale queued edit overtake that update.
        raise TransitionContextChanged(
            "Получено более новое изменение поста; устаревшая замена остановлена."
        )
    with session() as s:
        transition = s.get(TransitionChannel, int(context["transition_id"]))
        worker = s.get(Worker, int(context["worker_id"]))
        if context.get("link_policy_cleanup"):
            if (
                not automation_enabled_tx(s) or transition is None or worker is None or transition.binding_pending
                or transition.channel_id != context["channel_id"] or transition.message_id != context["message_id"]
                or transition.version != context["transition_version"]
                or str(transition.content_fingerprint or "") != expected_source_fingerprint
                or not worker.is_approved or worker.is_blocked
            ):
                raise TransitionContextChanged("Публикация переходника изменилась.")
            permission = link_access(s, worker.tg_id)
            if not permission.confirmed or permission.active or bool(context.get("link_policy_grace")) != permission.grace:
                raise TransitionContextChanged("Условия доступа к ссылкам изменились.")
            return
        sole = transition_offer(s, transition)
        if (
            transition is None
            or worker is None
            or sole is None
            or int(sole.id) != int(context["offer_id"])
            or not transition.auto_replace_enabled
            or str(transition.status or "") != "active"
            or not worker.is_approved
            or worker.is_blocked
            or int(transition.channel_id) != int(context["channel_id"])
            or int(transition.message_id) != int(context["message_id"])
            or int(transition.version or 1) != int(context.get("transition_version") or 1)
            or str(transition.content_fingerprint or "")
            != str(expected_source_fingerprint or "")
            or not valid_link(s.get(WorkerOfferLink, context["link_id"]), int(context["worker_id"]), sole)
        ):
            raise TransitionContextChanged(
                "Пост или состояние переходника изменились во время ожидания в очереди."
            )


async def _edit_transition_post(
    bot,
    context: dict[str, Any],
    snapshot: dict[str, Any],
    *,
    expected_source_fingerprint: str,
):
    kind = str(snapshot.get("kind") or "")
    markup = _markup(snapshot)
    if kind == "text":
        async def edit_text():
            _assert_edit_context_current(
                context,
                expected_source_fingerprint=expected_source_fingerprint,
            )
            return await bot.edit_message_text(
                chat_id=int(context["channel_id"]),
                message_id=int(context["message_id"]),
                text=str(snapshot.get("text") or ""),
                entities=_entities(snapshot),
                link_preview_options=_link_preview_options(snapshot),
                reply_markup=markup,
                parse_mode=None,
            )
        return await telegram_mutation_gate.run(
            edit_text,
            priority=BACKGROUND_TELEGRAM_PRIORITY,
        )
    if kind == "rich":
        rich_value = snapshot.get("rich_message")
        if not rich_value:
            raise RuntimeError("Снимок Rich Message не содержит блоков.")
        async def edit_rich():
            _assert_edit_context_current(
                context,
                expected_source_fingerprint=expected_source_fingerprint,
            )
            return await bot(_EditRichMessageText(
                chat_id=int(context["channel_id"]),
                message_id=int(context["message_id"]),
                rich_message=InputRichMessage.model_validate(
                    rich_message_to_input(rich_value)
                ),
                link_preview_options=_link_preview_options(snapshot),
                reply_markup=markup,
            ))
        return await telegram_mutation_gate.run(
            edit_rich,
            priority=BACKGROUND_TELEGRAM_PRIORITY,
        )
    if kind == "caption":
        async def edit_caption():
            _assert_edit_context_current(
                context,
                expected_source_fingerprint=expected_source_fingerprint,
            )
            return await bot.edit_message_caption(
                chat_id=int(context["channel_id"]),
                message_id=int(context["message_id"]),
                caption=str(snapshot.get("text") or ""),
                caption_entities=_entities(snapshot),
                reply_markup=markup,
                show_caption_above_media=bool(snapshot.get("show_caption_above_media", False)),
                parse_mode=None,
            )
        return await telegram_mutation_gate.run(
            edit_caption,
            priority=BACKGROUND_TELEGRAM_PRIORITY,
        )
    if kind == "markup":
        async def edit_markup():
            _assert_edit_context_current(
                context,
                expected_source_fingerprint=expected_source_fingerprint,
            )
            return await bot.edit_message_reply_markup(
                chat_id=int(context["channel_id"]),
                message_id=int(context["message_id"]),
                reply_markup=markup,
            )
        return await telegram_mutation_gate.run(
            edit_markup,
            priority=BACKGROUND_TELEGRAM_PRIORITY,
        )
    raise RuntimeError("Неподдерживаемый тип публикации переходника.")


def _link_cleanup_batch(after_id, limit):
    with session() as s:
        if not automation_enabled_tx(s):
            return 0, []
        rows = s.execute(select(TransitionChannel, Worker).join(Worker, Worker.id == TransitionChannel.worker_id).where(
            TransitionChannel.id > after_id, TransitionChannel.binding_pending.is_(False),
            Worker.is_approved.is_(True), Worker.is_blocked.is_(False),
        ).order_by(TransitionChannel.id).limit(limit)).all()
        work = []
        for post, worker in rows:
            if not policy(s, worker.id, tg_id=worker.tg_id).mode.transitions:
                continue
            permission = link_access(s, worker.tg_id)
            if not permission.confirmed or permission.active:
                continue
            snapshot = _load_snapshot(post.snapshot_json)
            references = set(snapshot_references(snapshot))
            if not references:
                continue
            known = known_urls(s, worker.id)
            if permission.grace:
                blocked = set(snapshot.get("_link_policy_blocked", ()))
                if not blocked:
                    continue
                known.update(reference_key(value) for value in references if reference_key(value) not in blocked)
            if all(is_allowed(value, known) for value in references):
                continue
            fallback = fallback_offer_url(s, worker.id, "transition", post.current_source_url, transition_id=post.id)
            snapshot.pop("_link_policy_blocked", None)
            work.append(({
                "link_policy_cleanup": True, "transition_id": post.id, "worker_id": worker.id,
                "channel_id": post.channel_id, "message_id": post.message_id, "transition_version": post.version,
                "link_policy_grace": permission.grace,
            }, str(post.content_fingerprint or ""), clean_snapshot(snapshot, known, fallback)))
        return (rows[-1][0].id if len(rows) == limit else 0), work


def _save_link_cleanup(context, fingerprint, snapshot):
    with session() as s, s.begin():
        post = s.get(TransitionChannel, context["transition_id"], with_for_update=True)
        if not post or post.version != context["transition_version"] or str(post.content_fingerprint or "") != fingerprint:
            return
        post.snapshot_json = snapshot_json(snapshot)
        post.content_fingerprint = snapshot_fingerprint(snapshot)
        post.version += 1
        post.updated_at = utc_now()


async def clean_transition_links(bot, after_id, *, limit=25):
    cursor, work = await asyncio.to_thread(_link_cleanup_batch, after_id, limit)
    for context, fingerprint, snapshot in work:
        try:
            await _edit_transition_post(bot, context, snapshot, expected_source_fingerprint=fingerprint)
        except TransitionContextChanged:
            continue
        except TelegramBadRequest as exc:
            if "message is not modified" not in str(exc).lower():
                logging.warning("Telegram rejected link cleanup for transition %s", context["transition_id"])
                continue
        except (TelegramForbiddenError, TelegramNotFound):
            logging.warning("Telegram denied link cleanup for transition %s", context["transition_id"])
            continue
        await asyncio.to_thread(_save_link_cleanup, context, fingerprint, snapshot)
    return cursor


def _mark_success(
    context: dict[str, Any],
    *,
    snapshot: dict[str, Any],
    link_id: int,
    already_current: bool,
) -> bool:
    with session() as s:
        transition = s.get(TransitionChannel, int(context["transition_id"]))
        worker = s.get(Worker, int(context["worker_id"]))
        offer = s.get(Offer, int(context["offer_id"]))
        sole = transition_offer(s, transition)
        if (
            not automation_enabled_tx(s)
            or transition is None
            or worker is None
            or offer is None
            or sole is None
            or not bool(offer.is_open)
            or int(sole.id) != int(offer.id)
            or not valid_link(s.get(WorkerOfferLink, link_id), int(context["worker_id"]), offer)
            or not worker.is_approved
            or worker.is_blocked
            or int(transition.channel_id) != int(context["channel_id"])
            or int(transition.message_id) != int(context["message_id"])
            or str(transition.status or "") != "active"
        ):
            # Telegram and the database cannot be committed atomically. If an
            # offer changed while editMessage* was in flight, never confirm the
            # stale target or release its held announcement. A newer sole offer
            # gets a compensating durable replacement job immediately.
            if (
                transition is not None
                and sole is not None
                and transition.auto_replace_enabled
                and str(transition.status or "") == "active"
                and worker is not None
                and worker.is_approved
                and not worker.is_blocked
                and int(sole.id) != int(context["offer_id"])
            ):
                queue_transition_job_tx(s, transition, sole)
                s.commit()
            return False
        replacement_fingerprint = snapshot_fingerprint(snapshot)
        current_version = int(transition.version or 1)
        context_version = int(context.get("transition_version") or 1)
        if (
            current_version != context_version
            and str(transition.content_fingerprint or "") != replacement_fingerprint
        ):
            # A channel update with this exact fingerprint can be the bot's
            # own successful edit.  Any other newer fingerprint belongs to a
            # user edit and must not be overwritten by this stale task.
            return False
        transition.snapshot_json = snapshot_json(snapshot)
        transition.content_fingerprint = replacement_fingerprint
        transition.message_kind = str(snapshot.get("kind") or "text")[:16]
        transition.status = "active"
        transition.status_reason = ""
        transition.current_offer_id = int(context["offer_id"])
        transition.current_link_id = int(link_id)
        confirmed_source_url = normalize_url(str(context.get("link_url") or ""))
        if confirmed_source_url:
            transition.current_source_url = confirmed_source_url
            transition.current_source_fingerprint = link_fingerprint(
                confirmed_source_url
            )
        transition.last_checked_at = utc_now()
        transition.last_success_at = utc_now()
        transition.updated_at = utc_now()
        s.add(transition)
        resolve_recovered_alerts_tx(s, transition)
        notification = _release_offer_announcement_tx(
            s,
            worker=worker,
            offer=offer,
            transition=transition,
            outcome="current" if already_current else "success",
            target_url=str(context.get("link_url") or "").strip(),
        )
        if notification is None and not already_current:
            _queue_worker_notice_tx(
                s, worker.id, category=f"transition_link_changed:{transition.id}:{link_id}:{current_version}",
                text=f"Ссылка в переходнике «{transition.channel_title or transition.channel_id}» обновлена. Оффер: {offer.title}",
            )
        s.commit()
        return True


async def process_one_job(
    job_id: int,
    *,
    bot,
    total_link_limit: int,
    build_link_name: Callable[[str, int, int], str],
    revoke_orphan: Callable[[int, str], Awaitable[bool]],
) -> None:
    try:
        context = _job_context(int(job_id))
    except Exception as exc:
        # Do not leave the durable row in `processing` until the next process
        # restart if a context read fails after the claim transaction.
        logging.exception("Could not load transition job %s context", job_id)
        try:
            _finish_job(
                int(job_id),
                status="retry",
                error=f"{type(exc).__name__}: {exc}",
            )
        except Exception:
            logging.exception("Could not return transition job %s to retry", job_id)
        return
    if context is None:
        return _finish_job(job_id, status="skipped", error="Контекст задания удалён.")
    if context.get("skip"):
        return _finish_job(job_id, status="skipped", error=str(context["skip"]))
    try:
        # Every Telegram probe is paced separately.  The lane can therefore
        # serve a foreground/manual link between probes, while RetryAfter from
        # any one call still pauses all subsequent transition operations.
        context["operation_stage"] = "transition_access"
        access_problem = await _validate_live_transition_access(bot, context)
        if access_problem:
            _mark_transition_problem(
                context,
                status="no_rights",
                reason=access_problem,
                alert_kind="no_rights",
                alert_token=(
                    f"{context.get('transition_version')}:"
                    f"{snapshot_fingerprint(context.get('snapshot') or {})}"
                ),
                alert_text=(
                    f"Автозамена переходника остановлена. Траффер: {context['worker_name']}. "
                    f"Причина: {access_problem}\n"
                    f"Пост: {_context_post_url(context)}"
                ),
            )
            _queue_permanent_failure_notice(context, access_problem)
            return _finish_job(job_id, status="failed", error=access_problem)
        if not _refresh_context_snapshot(context):
            return _finish_job(
                job_id,
                status="skipped",
                error="Переходник изменился после проверки прав; устаревшее задание остановлено.",
            )
        context["operation_stage"] = "target_link"
        link_id, target_url = await _ensure_target_link(
            context,
            bot=bot,
            total_link_limit=int(total_link_limit),
            build_link_name=build_link_name,
            revoke_orphan=revoke_orphan,
        )
        context["link_id"] = int(link_id)
        context["link_url"] = str(target_url)
        if not _refresh_context_snapshot(context):
            return _finish_job(
                job_id,
                status="skipped",
                error="Пост, доступ или состав открытых офферов изменился во время операции.",
                target_link_id=link_id,
            )
        snapshot = dict(context.get("snapshot") or {})
        own, foreign = _snapshot_ownership_context(
            int(context["transition_id"]), int(context["worker_id"]), snapshot
        )
        classification = classify_snapshot_links(
            snapshot,
            own_fingerprints=own,
            foreign_fingerprints=foreign,
            target_url=target_url,
        )
        with session() as s:
            funnel_urls = trusted_bot_urls(s, int(context["worker_id"]),
                                           distinct_snapshot_urls(snapshot, include_mentions=True))
            worker = s.get(Worker, int(context["worker_id"]))
            external_allowed = bool(worker and link_access(s, worker.tg_id).existing_allowed)
        inspected_urls = set(classification.all_urls) - funnel_urls
        target_normalized = normalize_url(target_url)
        old_own_links = set(classification.own_links) - {target_normalized}
        unknown_links = (
            inspected_urls
            - set(classification.own_links)
            - set(classification.foreign_links)
        )
        control_links = link_control_enabled() and not external_allowed

        if funnel_urls and not inspected_urls:
            return _finish_job(job_id, status="done", target_link_id=link_id)
        if external_allowed and not classification.own_links and any(snapshot_references(snapshot)):
            return _finish_job(job_id, status="done", target_link_id=link_id)

        if control_links and classification.own_links and len(inspected_urls) > 1:
            with session() as s:
                transition = s.get(TransitionChannel, int(context["transition_id"]))
                if transition is not None:
                    _ensure_alert_tx(
                        s,
                        transition,
                        kind="multiple_links",
                        token=snapshot_fingerprint(snapshot),
                        offer_id=int(context["offer_id"]),
                        text=(
                            f"Обнаружено разных ссылок: {len(inspected_urls)}. "
                            "Среди них есть известная ссылка этого траффера."
                        ),
                    )
                    s.commit()

        if (
            control_links
            and not classification.own_links
            and (unknown_links or classification.foreign_links)
        ):
            with session() as s:
                transition = s.get(TransitionChannel, int(context["transition_id"]))
                if transition is not None:
                    has_foreign = bool(classification.foreign_links)
                    _ensure_alert_tx(
                        s,
                        transition,
                        kind="foreign_link" if has_foreign else "unknown_link",
                        token=snapshot_fingerprint(snapshot),
                        offer_id=int(context["offer_id"]),
                        text=(
                            "Известная старая ссылка этого траффера не найдена. "
                            f"Обнаружена {'персональная ссылка другого траффера' if has_foreign else 'неизвестная ссылка'}."
                        ),
                    )
                    s.commit()

        if classification.target_present and not old_own_links:
            success_recorded = _mark_success(
                context,
                snapshot=snapshot,
                link_id=link_id,
                already_current=True,
            )
            return _finish_job(
                job_id,
                status="done" if success_recorded else "skipped",
                error="" if success_recorded else "Пост изменился до фиксации результата.",
                target_link_id=link_id,
            )

        old_url = _select_replacement_source_url(
            old_own_links,
            context.get("source_link_url"),
        )
        if old_url is None:
            if not old_own_links:
                reason = "В привязанном посте не найдена известная старая ссылка этого траффера."
                status = "needs_link"
            else:
                reason = "В посте найдено несколько разных исторических ссылок этого траффера."
                status = "ambiguous"
            _mark_transition_problem(context, status=status, reason=reason)
            _queue_permanent_failure_notice(context, reason)
            return _finish_job(job_id, status="failed", error=reason, target_link_id=link_id)

        source_fingerprint = snapshot_fingerprint(snapshot)
        replacement = replace_snapshot_link(snapshot, old_url, target_url)
        if replacement.replacements <= 0:
            raise RuntimeError("Ссылка распознана, но безопасная замена не удалась.")
        if normalize_url(old_url) in distinct_snapshot_urls(replacement.snapshot):
            raise RuntimeError(
                "После замены старая кликабельная ссылка осталась в посте."
            )
        output = replacement.snapshot
        with session() as s:
            worker = s.get(Worker, context["worker_id"])
            permission = link_access(s, worker.tg_id) if worker else None
            if permission and permission.confirmed and not permission.active:
                known = known_urls(s, worker.id) | {reference_key(target_url)}
                blocked = set(snapshot.get("_link_policy_blocked", ()))
                if permission.grace:
                    known.update(reference_key(url) for url in snapshot_references(snapshot)
                                 if reference_key(url) not in blocked)
                if any(not is_allowed(url, known) for url in snapshot_references(output)):
                    output = clean_snapshot(output, known, target_url)
                    output.pop("_link_policy_blocked", None)

        try:
            context["operation_stage"] = "post_edit"
            await _edit_transition_post(
                bot,
                context,
                output,
                expected_source_fingerprint=source_fingerprint,
            )
        except TransitionContextChanged as exc:
            return _finish_job(
                job_id,
                status="skipped",
                error=str(exc),
                target_link_id=link_id,
            )
        except TelegramBadRequest as exc:
            normalized_error = str(exc).lower()
            if "message is not modified" in normalized_error:
                pass
            elif any(
                marker in normalized_error
                for marker in ("message to edit not found", "message_id_invalid", "message not found")
            ):
                reason = "Привязанный пост удалён или больше недоступен."
                _mark_transition_problem(context, status="missing", reason=reason)
                if _promote_unique_candidate_after_missing(context):
                    return _finish_job(
                        job_id,
                        status="retry",
                        error="Старый пост недоступен; найден однозначно подходящий новый пост.",
                        retry_after=1,
                        target_link_id=link_id,
                    )
                _mark_transition_problem(
                    context,
                    status="missing",
                    reason=reason,
                    alert_kind="error",
                    alert_token=(
                        f"{context.get('offer_id')}:{context.get('transition_version')}:"
                        "missing-post"
                    ),
                    alert_text=(
                        f"{reason} Траффер: {context['worker_name']}. "
                        "Нужно выбрать найденный новый пост или привязать другой.\n"
                        f"Пост: {_context_post_url(context)}"
                    ),
                )
                _queue_permanent_failure_notice(context, reason)
                return _finish_job(
                    job_id,
                    status="failed",
                    error=f"{reason} {exc}",
                    target_link_id=link_id,
                )
            elif any(
                marker in normalized_error
                for marker in (
                    "chat_admin_required",
                    "not enough rights",
                    "need administrator rights",
                    "bot is not a member",
                )
            ):
                reason = "Telegram подтвердил, что бот больше не имеет права редактировать этот пост."
                _mark_transition_problem(
                    context,
                    status="no_rights",
                    reason=reason,
                    alert_kind="no_rights",
                    alert_token=(
                        f"{context.get('transition_version')}:"
                        f"{snapshot_fingerprint(context.get('snapshot') or {})}"
                    ),
                    alert_text=(
                        f"{reason} Траффер: {context['worker_name']}.\n"
                        f"Пост: {_context_post_url(context)}"
                    ),
                )
                _queue_permanent_failure_notice(context, reason)
                return _finish_job(
                    job_id,
                    status="failed",
                    error=f"{reason} {exc}",
                    target_link_id=link_id,
                )
            elif any(
                marker in normalized_error
                for marker in (
                    "message can't be edited",
                    "message is too long",
                    "message caption is too long",
                    "can't parse entities",
                    "button_url_invalid",
                    "wrong file identifier",
                    "there is no text in the message to edit",
                )
            ):
                reason = (
                    "Telegram не позволил безопасно отредактировать содержимое этого поста. "
                    "Ссылку нужно установить вручную или привязать другой пост."
                )
                _mark_transition_problem(
                    context,
                    status="content_error",
                    reason=reason,
                    alert_kind="error",
                    alert_token=(
                        f"{context.get('offer_id')}:{context.get('transition_version')}:"
                        "permanent-bad-request"
                    ),
                    alert_text=(
                        f"{reason} Траффер: {context['worker_name']}.\n"
                        f"Пост: {_context_post_url(context)}"
                    ),
                )
                _queue_permanent_failure_notice(context, reason)
                return _finish_job(
                    job_id,
                    status="failed",
                    error=f"{reason} {exc}",
                    target_link_id=link_id,
                )
            else:
                raise

        success_recorded = _mark_success(
            context,
            snapshot=output,
            link_id=link_id,
            already_current=False,
        )
        _finish_job(
            job_id,
            status="done" if success_recorded else "skipped",
            error="" if success_recorded else "Привязка изменилась до фиксации результата.",
            target_link_id=link_id,
        )
    except RemoteInviteOutcomeUnknown as exc:
        reason = (
            "Telegram не подтвердил результат создания персональной ссылки. "
            "Бот остановил повторное создание, чтобы не оставить несколько "
            "неучтённых ссылок. Администратору нужно проверить ссылки канала оффера."
        )
        _mark_transition_problem(
            context,
            status="error",
            reason=reason,
            alert_kind="error",
            alert_token=(
                f"{context.get('offer_id')}:{context.get('transition_version')}:"
                "invite-outcome-unknown"
            ),
            alert_text=(
                f"Автозамена остановлена из-за неопределённого результата "
                f"createChatInviteLink. Траффер: {context['worker_name']}. "
                f"Оффер: {context.get('offer_title')}. Причина: {exc}\n"
                f"Пост: {_context_post_url(context)}"
            ),
        )
        _queue_permanent_failure_notice(context, reason)
        _finish_job(
            job_id,
            status="failed",
            error=str(exc),
            target_link_id=context.get("link_id"),
        )
    except TelegramRetryAfter as exc:
        _retry_or_fail_job(
            job_id,
            context,
            exc,
            retry_after=int(getattr(exc, "retry_after", 1) or 1),
            target_link_id=context.get("link_id"),
        )
    except (TelegramNetworkError, TelegramServerError) as exc:
        _retry_or_fail_job(
            job_id,
            context,
            exc,
            target_link_id=context.get("link_id"),
        )
    except TelegramBadRequest as exc:
        stage = str(context.get("operation_stage") or "")
        if stage == "transition_access":
            status = "no_rights"
            alert_kind = "no_rights"
            reason = "Telegram подтвердил, что переходник больше недоступен боту."
            custom_hint = None
        elif stage == "target_link":
            status = "error"
            alert_kind = "error"
            reason = (
                "Telegram не позволил создать персональную ссылку в канале оффера. "
                "Администратору нужно проверить канал и права бота."
            )
            custom_hint = (
                "\n\nНовая ссылка пока не создана. Администратор уже получил точную причину."
            )
        else:
            status = "content_error" if stage == "post_edit" else "error"
            alert_kind = "error"
            reason = (
                "Telegram отклонил редактирование содержимого переходника. "
                "Ссылку нужно установить вручную или привязать другой пост."
            )
            custom_hint = None
        _mark_transition_problem(
            context,
            status=status,
            reason=reason,
            alert_kind=alert_kind,
            alert_token=(
                f"{context.get('offer_id')}:{context.get('transition_version')}:"
                f"bad-request:{stage or 'unknown'}"
            ),
            alert_text=(
                f"Автозамена в переходнике не выполнена. Траффер: {context['worker_name']}. "
                f"Этап: {stage or 'не определён'}. Причина: {reason} Telegram: {exc}\n"
                f"Пост: {_context_post_url(context)}"
            ),
        )
        _queue_permanent_failure_notice(
            context,
            reason,
            custom_hint=custom_hint,
        )
        _finish_job(
            job_id,
            status="failed",
            error=f"{reason} {exc}",
            target_link_id=context.get("link_id"),
        )
    except TelegramForbiddenError as exc:
        stage = str(context.get("operation_stage") or "")
        transition_access_failure = stage in {"transition_access", "post_edit"}
        reason = (
            "Бот потерял доступ к переходнику или право редактировать сообщения."
            if transition_access_failure
            else (
                "Бот потерял доступ к каналу оффера или право создавать в нём ссылки. "
                "Администратору нужно восстановить права бота."
            )
        )
        _mark_transition_problem(
            context,
            status="no_rights" if transition_access_failure else "error",
            reason=reason,
            alert_kind="no_rights" if transition_access_failure else "error",
            alert_token=(
                f"{context.get('transition_version')}:"
                f"{snapshot_fingerprint(context.get('snapshot') or {})}:"
                f"forbidden:{stage or 'unknown'}"
            ),
            alert_text=(
                f"{reason} Траффер: {context['worker_name']}.\n"
                f"Пост: {_context_post_url(context)}"
            ),
        )
        _queue_permanent_failure_notice(
            context,
            reason,
            custom_hint=(
                None
                if transition_access_failure
                else "\n\nНовая ссылка пока не создана. Администратор уже уведомлён."
            ),
        )
        _finish_job(
            job_id,
            status="failed",
            error=f"{reason} {exc}",
            target_link_id=context.get("link_id"),
        )
    except TelegramAPIError as exc:
        _retry_or_fail_job(
            job_id,
            context,
            exc,
            target_link_id=context.get("link_id"),
        )
    except (IntegrityError, RuntimeError, ValueError) as exc:
        attempts = int(context.get("attempts") or 1)
        normalized_local_error = str(exc).lower()
        permanent_local_error = isinstance(exc, ValueError) or any(
            marker in normalized_local_error
            for marker in (
                "лимит проекта",
                "неподдерживаемый тип публикации",
                "не содержит блоков",
                "безопасная замена не удалась",
                "старая кликабельная ссылка осталась",
            )
        )
        if attempts < int(CFG.TRANSITION_JOB_MAX_ATTEMPTS) and not permanent_local_error:
            _finish_job(
                job_id,
                status="retry",
                error=f"{type(exc).__name__}: {exc}",
                target_link_id=context.get("link_id"),
            )
        else:
            if "лимит проекта" in normalized_local_error:
                worker_reason = (
                    "В оффере достигнут общий лимит ссылок. Администратору нужно "
                    "освободить место или увеличить допустимый лимит."
                )
                problem_status = "error"
            elif permanent_local_error:
                worker_reason = (
                    "Бот не смог безопасно сохранить оформление этого поста во время замены ссылки. "
                    "Используй другой пост или установи ссылку вручную."
                )
                problem_status = "content_error"
            else:
                worker_reason = (
                    "Внутренняя операция не завершилась после автоматических повторов."
                )
                problem_status = "error"
            _mark_transition_problem(
                context,
                status=problem_status,
                reason=worker_reason,
                alert_kind="error",
                alert_token=f"{context.get('offer_id')}:{context.get('transition_version')}",
                alert_text=(
                    f"Автозамена в переходнике не выполнена. Траффер: {context['worker_name']}. "
                    f"Причина: {exc}\n"
                    f"Пост: {_context_post_url(context)}"
                ),
            )
            _queue_permanent_failure_notice(context, worker_reason)
            _finish_job(
                job_id,
                status="failed",
                error=f"{type(exc).__name__}: {exc}",
                target_link_id=context.get("link_id"),
            )
    except Exception as exc:
        logging.exception("Unexpected transition job %s failure", job_id)
        _retry_or_fail_job(
            job_id,
            context,
            exc,
            target_link_id=context.get("link_id"),
        )


async def process_due_jobs(
    *,
    bot,
    total_link_limit: int,
    build_link_name: Callable[[str, int, int], str],
    revoke_orphan: Callable[[int, str], Awaitable[bool]],
    deliver_worker_notification: Callable[[int], Awaitable[bool]] | None = None,
    limit: int | None = None,
) -> int:
    if not automation_enabled():
        return 0
    processed = 0
    batch_limit = max(int(limit or CFG.TRANSITION_JOB_BATCH_SIZE), 1)
    while processed < batch_limit:
        payload = _claim_job()
        if payload is None:
            break
        await process_one_job(
            int(payload["id"]),
            bot=bot,
            total_link_limit=int(total_link_limit),
            build_link_name=build_link_name,
            revoke_orphan=revoke_orphan,
        )
        if deliver_worker_notification is not None:
            notification_id = ready_offer_notification_id_for_job(int(payload["id"]))
            if notification_id is not None:
                try:
                    await deliver_worker_notification(int(notification_id))
                except Exception:
                    # The outbox row remains pending/retry and the ordinary
                    # durable notification dispatcher will try again.
                    logging.exception(
                        "Could not immediately deliver transition result notification %s",
                        notification_id,
                    )
        processed += 1
    return processed


async def deliver_pending_alerts(bot, *, limit: int = 20) -> int:
    delivered_count = 0
    admin_ids = sorted({int(value) for value in CFG.ADMIN_IDS})
    if not admin_ids:
        return 0
    with session() as s:
        alert_ids = [
            int(value)
            for value in s.scalars(
                select(TransitionAlert.id)
                .where(TransitionAlert.resolved_at.is_(None))
                .order_by(TransitionAlert.id.asc())
                .limit(max(int(limit), 1))
            ).all()
        ]
    for alert_id in alert_ids:
        with session() as s:
            alert = s.get(TransitionAlert, int(alert_id))
            if alert is None or alert.resolved_at is not None:
                continue
            if (
                str(alert.kind or "") in LINK_CONTROL_ALERT_KINDS
                and not link_control_enabled()
            ):
                alert.resolved_at = utc_now()
                alert.dedupe_key = f"transition:closed:{int(alert.id)}"
                s.add(alert)
                s.commit()
                continue
            sent = {
                int(value)
                for value in s.scalars(
                    select(TransitionAlertDelivery.admin_tg_id)
                    .where(TransitionAlertDelivery.alert_id == int(alert_id))
                ).all()
            }
            text = str(alert.text or "")
        for admin_id in admin_ids:
            if admin_id in sent:
                continue
            try:
                await telegram_mutation_gate.run(
                    lambda: bot.send_message(
                        int(admin_id),
                        text,
                        parse_mode=None,
                        disable_web_page_preview=True,
                    ),
                    priority=BACKGROUND_TELEGRAM_PRIORITY,
                )
            except TelegramRetryAfter:
                # The shared lane has already recorded Telegram's retry_after.
                # Stop this delivery batch instead of immediately trying the
                # next alert and extending flood control.
                return delivered_count
            except Exception:
                logging.exception(
                    "Could not deliver transition alert %s to admin %s", alert_id, admin_id
                )
                continue
            with session() as s:
                try:
                    s.add(TransitionAlertDelivery(
                        alert_id=int(alert_id), admin_tg_id=int(admin_id)
                    ))
                    s.commit()
                except IntegrityError:
                    s.rollback()
            sent.add(int(admin_id))
            delivered_count += 1
        if set(admin_ids).issubset(sent):
            with session() as s:
                alert = s.get(TransitionAlert, int(alert_id))
                if alert is not None and alert.resolved_at is None:
                    alert.resolved_at = utc_now()
                    s.add(alert)
                    s.commit()
    return delivered_count


def admin_transition_page(page: int, *, per_page: int = 8) -> dict[str, Any]:
    with session() as s:
        total = int(s.scalar(select(func.count(TransitionChannel.id))) or 0)
        total_pages = max((total + per_page - 1) // per_page, 1)
        page = max(0, min(int(page or 0), total_pages - 1))
        rows = s.execute(
            select(TransitionChannel, Worker)
            .join(Worker, Worker.id == TransitionChannel.worker_id)
            .order_by(TransitionChannel.updated_at.desc(), TransitionChannel.id.desc())
            .offset(page * per_page)
            .limit(per_page)
        ).all()
        enabled_preference = int(
            s.scalar(
                select(func.count(TransitionChannel.id))
                .where(TransitionChannel.auto_replace_enabled == True)  # noqa: E712
            )
            or 0
        )
        working_query = (
            select(func.count(TransitionChannel.id))
            .join(Worker, Worker.id == TransitionChannel.worker_id)
            .where(TransitionChannel.auto_replace_enabled == True)  # noqa: E712
            .where(TransitionChannel.status == "active")
            .where(Worker.is_approved == True)  # noqa: E712
            .where(Worker.is_blocked == False)  # noqa: E712
        )
        working = int(s.scalar(working_query) or 0)
        errors = int(
            s.scalar(
                select(func.count(TransitionChannel.id))
                .where(TransitionChannel.status.not_in(("active",)))
            )
            or 0
        )
        pending_jobs = int(
            s.scalar(
                select(func.count(TransitionJob.id)).where(
                    TransitionJob.status.in_(("pending", "retry", "processing"))
                )
            )
            or 0
        )
        items = []
        for transition, worker in rows:
            items.append({
                "id": int(transition.id),
                "worker_id": int(worker.id),
                "worker_name": str(worker.display_name or worker.username or f"ID{worker.tg_id}"),
                "channel_title": str(transition.channel_title or transition.channel_id),
                "auto_enabled": bool(transition.auto_replace_enabled),
                "disabled_reason": str(transition.disabled_reason or ""),
                "status": str(transition.status or "error"),
            })
        return {
            "page": page,
            "total_pages": total_pages,
            "total": total,
            "enabled": enabled_preference,
            "working": working,
            "disabled": max(total - enabled_preference, 0),
            "errors": errors,
            "pending_jobs": pending_jobs,
            "inbox_pending": count_spooled_channel_posts(),
            "items": items,
        }


def admin_transition_detail(transition_id: int) -> dict[str, Any] | None:
    with session() as s:
        transition = s.get(TransitionChannel, int(transition_id))
        if transition is None:
            return None
        worker = s.get(Worker, int(transition.worker_id))
        offer = s.get(Offer, int(transition.current_offer_id)) if transition.current_offer_id else None
        pending_jobs = int(
            s.scalar(
                select(func.count(TransitionJob.id))
                .where(TransitionJob.transition_id == int(transition.id))
                .where(TransitionJob.status.in_(("pending", "retry", "processing")))
            )
            or 0
        )
        latest_job = s.scalar(
            select(TransitionJob)
            .where(TransitionJob.transition_id == int(transition.id))
            .order_by(TransitionJob.id.desc())
            .limit(1)
        )
        candidate_count = int(
            s.scalar(
                select(func.count(TransitionPostCandidate.id))
                .where(TransitionPostCandidate.transition_id == int(transition.id))
                .where(TransitionPostCandidate.message_id != int(transition.message_id))
                .where(TransitionPostCandidate.is_valid == True)  # noqa: E712
            )
            or 0
        )
        return {
            "id": int(transition.id),
            "worker_id": int(transition.worker_id),
            "worker_tg_id": int(worker.tg_id) if worker else 0,
            "worker_name": str(worker.display_name or worker.username or f"ID{worker.tg_id}") if worker else "—",
            "channel_id": int(transition.channel_id),
            "channel_title": str(transition.channel_title or ""),
            "channel_username": str(transition.channel_username or ""),
            "message_id": int(transition.message_id),
            "post_url": transition_post_url(
                int(transition.channel_id), transition.channel_username, int(transition.message_id)
            ),
            "auto_enabled": bool(transition.auto_replace_enabled),
            "disabled_reason": str(transition.disabled_reason or ""),
            "status": str(transition.status or "error"),
            "status_reason": str(transition.status_reason or ""),
            "last_seen_at": transition.last_seen_at,
            "last_checked_at": transition.last_checked_at,
            "last_success_at": transition.last_success_at,
            "current_offer_title": str(offer.title or "") if offer else "",
            "pending_jobs": pending_jobs,
            "candidate_count": candidate_count,
            "latest_job_status": str(latest_job.status or "") if latest_job else "",
            "latest_job_attempts": int(latest_job.attempts or 0) if latest_job else 0,
            "latest_job_error": str(latest_job.last_error or "") if latest_job else "",
        }
