"""Safe recording and presentation helpers for the administrator action log."""

from __future__ import annotations

import html
import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Mapping

from sqlalchemy import func, select

from config import CFG
from db import AdminAuditLog, AdminNotification, TeamLeadRole, Worker
from hub_features import HUB_FEATURES
from teamlead_access import OWNER_ONLY, current_teamlead_action_context
from texts import BRAND_NAME
from utils import fmt_dt, fmt_dt_short


AUDIT_PAGE_SIZE = 8
AUDIT_FILTERS: dict[str, tuple[str, str]] = {
    "all": ("Все", "◇"),
    "offers": ("Офферы", "▣"),
    "workers": ("Трафферы", "◎"),
    "payments": ("Выплаты", "₽"),
    "links": ("Ссылки", "→"),
    "settings": ("Настройки", "≋"),
    "system": ("Система", "▣"),
}

_CATEGORY_EMOJI = {
    key: emoji for key, (_label, emoji) in AUDIT_FILTERS.items() if key != "all"
}
_DETAIL_LABELS = {
    "amount": "Сумма",
    "count": "Количество",
    "from": "Было",
    "to": "Стало",
    "price": "Ставка",
    "reason": "Причина",
    "status": "Статус",
    "recipients": "Получателей",
    "sent": "Отправлено",
    "failed": "Не доставлено",
    "changed": "Изменено",
    "skipped": "Пропущено",
    "settings_preserved": "Системные настройки сохранены",
    "audit_preserved": "Журнал действий сохранён",
    "rights_offers": "Права · офферы",
    "rights_workers": "Права · трафферы",
    "rights_traffic": "Права · ссылки",
    "rights_money": "Права · финансы",
    "rights_system": "Права · система",
}
_SENSITIVE_KEY_PARTS = (
    "token", "secret", "password", "wallet", "address", "requisite", "payload"
)
_DETAIL_VALUE_LABELS = {
    "enabled": "Разрешено",
    "blocked": "Заблокировано",
    "delayed": "Задержано",
    "open": "Открыто",
    "queued": "Ожидает автозапуска",
    "unknown": "Неизвестно",
}


def _clean_text(value: Any, limit: int) -> str:
    raw_value = "" if value is None else str(value)
    compact = " ".join(raw_value.split())
    if len(compact) <= limit:
        return compact
    return compact[: max(limit - 1, 0)].rstrip() + "…"


def _utf16_length(value: str) -> int:
    return len(value.encode("utf-16-le")) // 2


def _escaped_text(value: Any, *, visible_limit: int, markup_limit: int) -> str:
    """Escape user-controlled text and keep even the raw HTML payload bounded."""
    cleaned = _clean_text(value, visible_limit)
    escaped = html.escape(cleaned)
    if _utf16_length(escaped) <= markup_limit:
        return escaped

    suffix = "…"
    candidate = cleaned
    while candidate:
        candidate = candidate[:-1].rstrip()
        escaped = html.escape(candidate + suffix)
        if _utf16_length(escaped) <= markup_limit:
            return escaped
    return suffix


def _safe_details(details: Mapping[str, Any] | None) -> dict[str, str]:
    result: dict[str, str] = {}
    for raw_key, raw_value in (details or {}).items():
        key = _clean_text(raw_key, 48).lower()
        if not key or any(part in key for part in _SENSITIVE_KEY_PARTS):
            continue
        if isinstance(raw_value, bool):
            value = "Да" if raw_value else "Нет"
        elif raw_value is None:
            value = "—"
        else:
            value = _clean_text(raw_value, 160)
        result[key] = value
        if len(result) >= 8:
            break
    return result


def add_admin_audit_tx(
    db_session,
    actor,
    *,
    category: str,
    action_key: str,
    summary: str,
    target_type: str = "",
    target_id: int | str | None = None,
    target_label: str = "",
    details: Mapping[str, Any] | None = None,
) -> AdminAuditLog:
    """Append one sanitized snapshot to an existing database transaction."""
    normalized_category = str(category or "").strip().lower()
    if normalized_category not in AUDIT_FILTERS or normalized_category == "all":
        raise ValueError(f"Unsupported admin audit category: {category!r}")
    normalized_action_key = _clean_text(action_key, 64)
    normalized_summary = _clean_text(summary, 320)
    if not normalized_action_key:
        raise ValueError("Admin audit action_key must not be empty")
    if not normalized_summary:
        raise ValueError("Admin audit summary must not be empty")

    actor_id = getattr(actor, "id", None)
    admin_tg_id = int(actor if actor_id is None else actor_id)
    worker = db_session.scalar(
        select(Worker).where(Worker.tg_id == admin_tg_id).limit(1)
    )
    username = _clean_text(
        getattr(actor, "username", None) or getattr(worker, "username", ""), 64
    ).lstrip("@")
    full_name = _clean_text(
        getattr(actor, "full_name", None) or getattr(worker, "display_name", ""),
        160,
    )
    is_configured_owner = admin_tg_id in {int(value) for value in CFG.ADMIN_IDS}
    if HUB_FEATURES.teamleads:
        context_tg_id, context_permission = current_teamlead_action_context()
        is_teamlead_action_snapshot = bool(
            not is_configured_owner
            and context_tg_id == admin_tg_id
            and context_permission not in {None, OWNER_ONLY}
        )
        teamlead_role = (
            db_session.get(TeamLeadRole, int(worker.id))
            if worker is not None and not is_configured_owner else None
        )
        is_active_teamlead = bool(
            teamlead_role
            and teamlead_role.is_active
            and worker is not None
            and worker.is_approved
            and not worker.is_blocked
        )
        is_teamlead_action = is_active_teamlead or is_teamlead_action_snapshot
    else:
        is_teamlead_action = False
    actor_role = (
        "Владелец"
        if is_configured_owner
        else ("Тимлид" if is_teamlead_action else "Администратор")
    )
    audit_details = {"actor_role": actor_role}
    audit_details.update(dict(details or {}))
    record = AdminAuditLog(
        admin_tg_id=admin_tg_id,
        admin_username=username,
        admin_name=full_name,
        category=normalized_category,
        action_key=normalized_action_key,
        summary=normalized_summary,
        target_type=_clean_text(target_type, 32),
        target_id=_clean_text(target_id, 96),
        target_label=_clean_text(target_label, 240),
        details_json=json.dumps(
            _safe_details(audit_details), ensure_ascii=False, separators=(",", ":")
        ),
    )
    db_session.add(record)
    db_session.flush()

    # A team-lead mutation and the owner's durable notice share one
    # transaction. A crash can therefore produce neither or both, never an
    # unreported committed change.
    if is_teamlead_action:
        actor_caption = f"@{username}" if username else (full_name or f"ID {admin_tg_id}")
        safe_summary = html.escape(normalized_summary)
        safe_actor = html.escape(actor_caption)
        safe_target = html.escape(_clean_text(target_label or target_type or "—", 180))
        safe_action_time = html.escape(fmt_dt(record.created_at or datetime.now(timezone.utc)))
        notice_text = (
            f"◉ <b>{html.escape(BRAND_NAME)}</b>\n\n"
            "◇ <b>Действие тимлида</b>\n\n"
            f"◎ <b>Тимлид:</b> {safe_actor}\n"
            f"≋ <b>Действие:</b> {safe_summary}\n"
            f"◎ <b>Объект:</b> {safe_target}\n"
            f"· <b>Время:</b> {safe_action_time}\n"
            f"◇ <b>Запись в журнале:</b> <code>#{int(record.id)}</code>\n\n"
            "Открыть: Админ-панель → Журнал действий."
        )
        for owner_tg_id in sorted({int(value) for value in CFG.ADMIN_IDS}):
            db_session.add(AdminNotification(
                tg_id=int(owner_tg_id),
                category=f"teamlead_audit:{int(record.id)}",
                text=notice_text,
                parse_mode="HTML",
                status="pending",
                attempts=0,
            ))
    return record


def write_admin_audit(session_factory, actor, **kwargs) -> bool:
    """Record a completed action without making that action fail on log errors."""
    try:
        with session_factory() as db_session:
            add_admin_audit_tx(db_session, actor, **kwargs)
            db_session.commit()
        return True
    except Exception:
        logging.exception("Failed to append administrator audit log")
        return False


def _actor_caption(record: AdminAuditLog) -> str:
    role = _actor_role_snapshot(record)
    if record.admin_username:
        caption = f"@{record.admin_username}"
    elif record.admin_name:
        caption = record.admin_name
    else:
        caption = f"ID {record.admin_tg_id}"
    return f"{'◇ ' if role == 'Тимлид' else ''}{caption}"


def _actor_role_snapshot(record: AdminAuditLog) -> str:
    try:
        details = json.loads(record.details_json or "{}")
    except (TypeError, ValueError, json.JSONDecodeError):
        details = {}
    role = str(details.get("actor_role") or "Администратор") if isinstance(details, dict) else "Администратор"
    role = {"Власник": "Владелец", "Тимлід": "Тимлид", "Адміністратор": "Администратор"}.get(role, role)
    return role if role in {"Владелец", "Тимлид", "Администратор"} else "Администратор"


def _normalized_filter(filter_key: str) -> str:
    return filter_key if filter_key in AUDIT_FILTERS else "all"


def load_admin_audit_page(
    db_session,
    *,
    filter_key: str,
    page: int,
    actor_tg_id: int | None = None,
    page_size: int = AUDIT_PAGE_SIZE,
) -> dict[str, Any]:
    """Return a bounded page and exact counters used by the Telegram panel."""
    normalized_filter = _normalized_filter(filter_key)
    conditions = []
    if normalized_filter != "all":
        conditions.append(AdminAuditLog.category == normalized_filter)
    if actor_tg_id is not None:
        conditions.append(AdminAuditLog.admin_tg_id == int(actor_tg_id))

    total = int(
        db_session.scalar(
            select(func.count()).select_from(AdminAuditLog).where(*conditions)
        )
        or 0
    )
    safe_page_size = max(1, min(int(page_size), 20))
    pages = max(1, (total + safe_page_size - 1) // safe_page_size)
    safe_page = max(0, min(int(page or 0), pages - 1))
    rows = list(
        db_session.scalars(
            select(AdminAuditLog)
            .where(*conditions)
            .order_by(AdminAuditLog.created_at.desc(), AdminAuditLog.id.desc())
            .offset(safe_page * safe_page_size)
            .limit(safe_page_size)
        ).all()
    )
    since = datetime.now(timezone.utc) - timedelta(hours=24)
    recent_24h = int(
        db_session.scalar(
            select(func.count())
            .select_from(AdminAuditLog)
            .where(*conditions, AdminAuditLog.created_at >= since)
        )
        or 0
    )
    return {
        "filter": normalized_filter,
        "page": safe_page,
        "pages": pages,
        "total": total,
        "recent_24h": recent_24h,
        "page_size": safe_page_size,
        "rows": rows,
    }


def render_admin_audit_list(snapshot: Mapping[str, Any], *, mine_only: bool) -> str:
    filter_key = _normalized_filter(str(snapshot.get("filter") or "all"))
    filter_label = AUDIT_FILTERS[filter_key][0]
    total = int(snapshot.get("total") or 0)
    recent_24h = int(snapshot.get("recent_24h") or 0)
    page = int(snapshot.get("page") or 0)
    pages = int(snapshot.get("pages") or 1)
    page_size = max(1, int(snapshot.get("page_size") or AUDIT_PAGE_SIZE))
    rows = list(snapshot.get("rows") or [])
    scope_label = "только мои действия" if mine_only else "все администраторы"
    lines = [
        "◇ <b>Журнал действий администраторов</b>",
        "",
        f"Фильтр: <b>{html.escape(filter_label)}</b> · {scope_label}",
        f"За 24 часа: <b>{recent_24h}</b> · Всего: <b>{total}</b>",
    ]
    if not rows:
        lines.extend([
            "",
            "○ Здесь пока нет записей.",
            "Журнал фиксирует только завершённые изменения, а не обычные просмотры.",
        ])
    else:
        lines.extend(["", "<b>Последние изменения</b>"])
        for number, record in enumerate(rows, start=1 + page * page_size):
            emoji = _CATEGORY_EMOJI.get(record.category, "•")
            lines.extend([
                "",
                f"<b>{number}.</b> {emoji} "
                f"{_escaped_text(record.summary, visible_limit=220, markup_limit=280)}",
                f"   {html.escape(fmt_dt_short(record.created_at))} · "
                f"{_escaped_text(_actor_caption(record), visible_limit=100, markup_limit=140)}",
            ])
    if pages > 1:
        lines.extend(["", f"Страница <b>{page + 1} из {pages}</b>"])
    lines.extend([
        "",
        "ⓘ Имена и названия сохраняются такими, какими они были на момент действия.",
    ])
    return "\n".join(lines)


def load_admin_audit_detail(db_session, record_id: int) -> AdminAuditLog | None:
    return db_session.get(AdminAuditLog, int(record_id))


def render_admin_audit_detail(record: AdminAuditLog) -> str:
    filter_label = AUDIT_FILTERS.get(record.category, (record.category, "•"))[0]
    target = record.target_label or record.target_type or "—"
    if record.target_id:
        target += f" · ID {record.target_id}"
    try:
        details = json.loads(record.details_json or "{}")
    except (TypeError, ValueError, json.JSONDecodeError):
        details = {}
    lines = [
        "◇ <b>Детали действия</b>",
        "",
        f"{_CATEGORY_EMOJI.get(record.category, '•')} "
        f"<b>{_escaped_text(record.summary, visible_limit=280, markup_limit=360)}</b>",
        "",
        f"· <b>Время:</b> {html.escape(fmt_dt(record.created_at))}",
        f"◎ <b>Администратор:</b> "
        f"{_escaped_text(_actor_caption(record), visible_limit=140, markup_limit=190)}",
        f"⊘ <b>Роль на момент действия:</b> {html.escape(_actor_role_snapshot(record))}",
        f"# <b>Telegram ID:</b> <code>{record.admin_tg_id}</code>",
        f"# <b>Раздел:</b> {html.escape(filter_label)}",
        f"◎ <b>Объект:</b> "
        f"{_escaped_text(target, visible_limit=260, markup_limit=340)}",
    ]
    if isinstance(details, dict) and details:
        lines.extend(["", "<b>Что изменилось</b>"])
        for key, value in details.items():
            if str(key) == "actor_role":
                continue
            label = _DETAIL_LABELS.get(str(key), str(key).replace("_", " ").capitalize())
            shown_value = _DETAIL_VALUE_LABELS.get(str(value), str(value))
            lines.append(
                f"• {_escaped_text(label, visible_limit=64, markup_limit=90)}: "
                f"<b>{_escaped_text(shown_value, visible_limit=160, markup_limit=220)}</b>"
            )
    lines.extend(["", f"Запись <code>#{record.id}</code>"])
    return "\n".join(lines)
