"""Protect the configured team group using the greeting blacklist.

This module has no offer/statistics side effects. Event handlers in app.py call
the two ``handle_*`` functions before their channel attribution paths.
"""
from __future__ import annotations

import asyncio
import html
import json
import logging
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone

from aiogram import F, Router
from aiogram.exceptions import TelegramBadRequest
from aiogram.types import CallbackQuery, CopyTextButton, InlineKeyboardButton, InlineKeyboardMarkup
from sqlalchemy import and_, delete, or_, select, update
from sqlalchemy.exc import IntegrityError

from config import CFG
from texts import BTN_CANCEL
from utils import traffic_notice
from db import (
    AdminNotification,
    GreetingBlacklistId,
    GreetingBlacklistUsername,
    TeamGroupConfig,
    TeamGroupKnownChat,
    TeamGroupGuardEvent,
    TeamGroupJoinRequest,
    TeamGroupMemberOverride,
    Worker,
    session,
)

router = Router(name="team_group_guard")
_CONFIG_CACHE_TTL = 3.0
_CONFIG_LOCK = threading.RLock()
_CONFIG_CACHE: tuple[float, dict | None] | None = None
_KNOWN_CHATS_CACHE: tuple[float, frozenset[int]] | None = None
_ALERT_TASKS: set[asyncio.Task] = set()
_ALERT_TASK_LIMIT = 16
_REQUEST_NOTICE_PREFIX = "team_group_request:"
_BLACKLIST_HEADING = "🚨 <b>ЧЕЛОВЕК В ЧЁРНОМ СПИСКЕ</b>"


def _now() -> datetime:
    return datetime.now(timezone.utc)


def get_config() -> dict | None:
    global _CONFIG_CACHE
    with _CONFIG_LOCK:
        if _CONFIG_CACHE is not None and _CONFIG_CACHE[0] > time.monotonic():
            return dict(_CONFIG_CACHE[1]) if _CONFIG_CACHE[1] is not None else None
        with session() as s:
            row = s.get(TeamGroupConfig, 1)
            value = None if row is None else {
                "chat_id": int(row.chat_id),
                "title": row.title,
                "enabled": bool(row.enabled),
                "updated_at": row.updated_at,
            }
        _CONFIG_CACHE = (time.monotonic() + _CONFIG_CACHE_TTL, value)
        return dict(value) if value is not None else None


def _invalidate_config_cache() -> None:
    global _CONFIG_CACHE, _KNOWN_CHATS_CACHE
    with _CONFIG_LOCK:
        _CONFIG_CACHE = None
        _KNOWN_CHATS_CACHE = None


def is_team_group(chat_id: int) -> bool:
    config = get_config()
    return bool(config and config["enabled"] and config["chat_id"] == int(chat_id))


def is_known_team_group(chat_id: int) -> bool:
    """Keep the configured chat out of offer statistics while guard is paused."""
    config = get_config()
    if config and config["chat_id"] == int(chat_id):
        return True
    global _KNOWN_CHATS_CACHE
    with _CONFIG_LOCK:
        if _KNOWN_CHATS_CACHE is None or _KNOWN_CHATS_CACHE[0] <= time.monotonic():
            with session() as s:
                known_ids = frozenset(int(value) for value in s.scalars(
                    select(TeamGroupKnownChat.chat_id)))
            _KNOWN_CHATS_CACHE = (time.monotonic() + 60.0, known_ids)
        return int(chat_id) in _KNOWN_CHATS_CACHE[1]


async def validate_group(bot, chat_id: int) -> str:
    """Return a title only when the bot can protect this Telegram group."""
    chat = await bot.get_chat(int(chat_id))
    chat_type = str(getattr(getattr(chat, "type", ""), "value", getattr(chat, "type", "")))
    if chat_type not in {"group", "supergroup"}:
        raise ValueError("Укажите группу или супергруппу Telegram")
    me = await bot.get_me()
    member = await bot.get_chat_member(int(chat_id), int(me.id))
    status = _status(member)
    if status not in {"administrator", "creator", "owner"}:
        raise ValueError("Сначала назначьте бота администратором группы")
    if status == "administrator" and not bool(getattr(member, "can_restrict_members", False)):
        raise ValueError("Боту нужно право блокировать участников")
    if status == "administrator" and not bool(getattr(member, "can_invite_users", False)):
        raise ValueError("Боту нужно право управлять заявками на вступление")
    return str(getattr(chat, "title", "") or "Группа команды")[:255]


async def set_group(bot, chat_id: int, actor_id: int) -> dict:
    """Check Telegram permissions before persisting the single group setting."""
    if int(actor_id) not in {int(value) for value in CFG.ADMIN_IDS}:
        raise PermissionError("Только администратор бота может подключить группу")
    title = await validate_group(bot, chat_id)
    with session() as s, s.begin():
        row = s.get(TeamGroupConfig, 1)
        known_ids = {int(chat_id)}
        if row is not None:
            known_ids.add(int(row.chat_id))
        for known_id in known_ids:
            if s.get(TeamGroupKnownChat, known_id) is None:
                s.add(TeamGroupKnownChat(chat_id=known_id, added_at=_now()))
        if row is None:
            row = TeamGroupConfig(id=1, chat_id=int(chat_id), title=title,
                                  enabled=True, updated_at=_now(), updated_by=int(actor_id))
            s.add(row)
        else:
            row.chat_id = int(chat_id)
            row.title = title
            row.enabled = True
            row.updated_at = _now()
            row.updated_by = int(actor_id)
    _invalidate_config_cache()
    return get_config()


def disable_group(actor_id: int) -> bool:
    if int(actor_id) not in {int(value) for value in CFG.ADMIN_IDS}:
        raise PermissionError("Только администратор бота может отключить группу")
    with session() as s, s.begin():
        row = s.get(TeamGroupConfig, 1)
        if row is None or not row.enabled:
            return False
        row.enabled = False
        row.updated_at = _now()
        row.updated_by = int(actor_id)
    _invalidate_config_cache()
    return True


async def warn_if_permissions_lost(bot, updated) -> None:
    """Tell owners when the configured group's guard can no longer work."""
    config = await asyncio.to_thread(get_config)
    if not config or not config["enabled"] or config["chat_id"] != int(updated.chat.id):
        return
    old = getattr(updated, "old_chat_member", None)
    new = getattr(updated, "new_chat_member", None)

    def usable(member) -> bool:
        status = _status(member)
        return status in {"creator", "owner"} or (
            status == "administrator"
            and bool(getattr(member, "can_restrict_members", False))
            and bool(getattr(member, "can_invite_users", False))
        )

    if not usable(old) or usable(new):
        return
    group_id = int(updated.chat.id)
    group_title = html.escape(str(getattr(updated.chat, "title", "") or group_id))
    message = (
        "! Контроль группы команды остановился: бот потерял права администратора "
        "или права удалять участников и управлять заявками.\n\n"
        f"Группа: {group_title}\nID: <code>{group_id}</code>\n"
        "Верните права боту, затем проверьте раздел «Группа»."
    )
    for admin_id in sorted({int(value) for value in CFG.ADMIN_IDS}):
        try:
            await bot.send_message(admin_id, traffic_notice(message), parse_mode="HTML")
        except Exception:
            logging.exception("[group-guard] Could not report lost rights to admin %s", admin_id)


def membership_state_sync(user_id: int) -> dict:
    """Return only observed request state; Telegram has no list/cancel feed."""
    with session() as s:
        config = s.get(TeamGroupConfig, 1)
        if config is None or not config.enabled:
            return {"group_id": None, "observed_request_pending": False}
        row = s.get(TeamGroupJoinRequest, (int(config.chat_id), int(user_id)))
        return {
            "group_id": int(config.chat_id),
            "observed_request_pending": bool(row and row.status == "pending"),
        }


def _status(member) -> str:
    value = getattr(member, "status", "") or ""
    return str(getattr(value, "value", value)).split(".")[-1].lower()


def _is_member(member) -> bool:
    status = _status(member)
    return status in {"member", "administrator", "creator", "owner"} or (
        status == "restricted" and bool(getattr(member, "is_member", False))
    )


async def worker_membership_label(bot, user_tg_id: int, config: dict | None = None) -> str:
    """Return an observed membership label without treating API errors as absence."""
    try:
        if config is None:
            config = await asyncio.to_thread(get_config)
        if not config:
            return "группа не подключена"
        if bot is None:
            return "не удалось проверить"
        member = await asyncio.wait_for(
            bot.get_chat_member(int(config["chat_id"]), int(user_tg_id)), timeout=3.0
        )
        if _is_member(member):
            return "состоит"
        if _status(member) in {"left", "kicked", "banned", "restricted"}:
            return "не состоит"
        return "не удалось определить"
    except Exception:
        logging.warning("[team-group] Could not verify worker membership", exc_info=True)
        return "не удалось проверить"


async def bot_permissions_ok(bot, chat_id: int) -> bool:
    me = await bot.get_me()
    member = await bot.get_chat_member(int(chat_id), int(me.id))
    status = _status(member)
    return status in {"creator", "owner"} or (
        status == "administrator"
        and bool(getattr(member, "can_restrict_members", False))
        and bool(getattr(member, "can_invite_users", False))
    )


def _decision(chat_id: int, user_id: int, username: str | None,
              event_key: str) -> tuple[bool, str, str]:
    """Check the shared blacklist without Telegram calls in the transaction."""
    with session() as s:
        config = s.get(TeamGroupConfig, 1)
        if config is None or int(config.chat_id) != int(chat_id):
            return False, "", ""
        if not config.enabled:
            return True, "disabled", ""
        if int(user_id) in {int(value) for value in CFG.ADMIN_IDS}:
            return True, "owner", ""
        prior = s.scalar(select(TeamGroupGuardEvent).where(
            TeamGroupGuardEvent.event_key == event_key).limit(1))
        if prior is not None and prior.status != "failed":
            return True, "duplicate", ""
        if s.get(TeamGroupMemberOverride, (int(chat_id), int(user_id))) is not None:
            return True, "allowed", ""
        by_id = s.get(GreetingBlacklistId, int(user_id))
        if by_id is not None:
            return True, "id", str(user_id)
        name = str(username or "").lstrip("@").lower()
        name_rule = s.get(GreetingBlacklistUsername, name) if name else None
        if name_rule is not None:
            # Match greeting_service's policy: a username hit also records
            # the exact ID, so changing the username cannot bypass the rule.
            s.add(GreetingBlacklistId(user_tg_id=int(user_id), username=name,
                                      source="username_match", added_by=name_rule.added_by))
            try:
                s.commit()
            except IntegrityError:
                # Another event may have persisted the same exact ID first.
                s.rollback()
            return True, "username", name
        return True, "", ""


def _write_request_state(s, chat_id: int, user_id: int, status: str, at: datetime, *,
                         username: str | None = None, auto_state: str | None = None) -> bool:
    from recruitment_service import _insert_once, utc

    if status == "pending" and _insert_once(s, TeamGroupJoinRequest, {
        "group_id": chat_id, "user_tg_id": user_id, "status": status, "requested_at": at, "changed_at": at,
        "request_username": username, "auto_state": auto_state,
    }):
        return True
    row = s.get(TeamGroupJoinRequest, (chat_id, user_id), with_for_update=True)
    if row is None:
        return False
    changed = utc(row.changed_at)
    if status == "pending":
        if at <= changed:
            return False
        row.requested_at = at
        row.request_username, row.auto_state = username, auto_state
        row.auto_retry_at, row.auto_attempts = None, 0
    elif at < changed.replace(microsecond=0):
        return False
    elif row.auto_state in ("queued", "checking"):
        row.auto_state = "blocked" if status == "blocked" else "closed"
        row.auto_retry_at = None
    row.status, row.changed_at = status, max(at, changed)
    return True


def _set_request_state(chat_id: int, user_id: int, status: str, at: datetime | None = None) -> None:
    from recruitment_service import _write_session, utc

    with _write_session() as s:
        _write_request_state(s, int(chat_id), int(user_id), status, utc(at) if at else _now())


def _has_traffic_history(s, owner: int, user_id: int) -> bool:
    from autoresponder_models import ReplyAccount, ReplyConnection, ReplyContact, ReplyDialog, ReplyInbox, ReplyJob
    from recruitment_models import RecruitmentChat
    from recruitment_service import _traffic_worker

    # Recruitment already records the source once it can attribute a dialog.
    # That evidence survives detaching the account or removing its worker.
    chat = s.get(RecruitmentChat, (owner, user_id))
    if chat and chat.source_account_id is not None:
        return True
    traffic_worker = _traffic_worker()
    # Check pending input before the projection it becomes. Joining immediately
    # after writing must not depend on the speed of the autoresponder queue.
    pending = s.scalars(select(ReplyInbox.payload).where(
        ReplyInbox.status.in_(("queued", "processing")), ReplyInbox.id.like(f"%:{user_id}:%"),
    )).all()
    pending_connections = set()
    for payload in pending:
        try:
            data = json.loads(payload)
        except json.JSONDecodeError:
            continue
        if isinstance(data, dict) and data.get("peer") == data.get("sender") == user_id:
            if isinstance(connection := data.get("connection"), str):
                pending_connections.add(connection)
    pending_traffic = (select(ReplyConnection.id)
                       .join(ReplyAccount, ReplyAccount.tg_id == ReplyConnection.account_id)
                       .join(Worker, Worker.id == ReplyAccount.worker_id)
                       .where(ReplyConnection.id.in_(pending_connections), traffic_worker))
    contact = (select(ReplyContact.peer_id)
               .join(ReplyAccount, ReplyAccount.tg_id == ReplyContact.account_id)
               .outerjoin(ReplyDialog, and_(ReplyDialog.account_id == ReplyContact.account_id,
                                            ReplyDialog.peer_id == ReplyContact.peer_id))
               .outerjoin(Worker, Worker.id == ReplyAccount.worker_id)
               .where(ReplyContact.peer_id == user_id, ReplyContact.incoming_at.is_not(None),
                      or_(traffic_worker, ReplyDialog.worker_id.is_not(None))))
    job = select(ReplyJob.id).where(ReplyJob.peer_id == user_id)
    return bool(s.scalar(select(or_(pending_traffic.exists(), contact.exists(), job.exists()))))


def _contact_button(user_id: int) -> InlineKeyboardButton:
    return InlineKeyboardButton(text="✉ Написать в ЛС", url=f"tg://user?id={user_id}")


async def send_group_notice(bot, chat_id, text, *, parse_mode, reply_markup):
    text = traffic_notice(text)
    try:
        await bot.send_message(chat_id, text, parse_mode=parse_mode, reply_markup=reply_markup)
    except TelegramBadRequest as exc:
        rows = reply_markup.inline_keyboard if reply_markup else []
        url = rows[0][0].url if rows and rows[0] else None
        error = exc.message.strip().lower().removeprefix("bad request: ").replace(" ", "_")
        if not url or not url.startswith("tg://user?id=") or error not in {
            "button_user_invalid", "button_user_privacy_restricted",
        }:
            raise
        fallback = InlineKeyboardButton(
            text="⧉ Скопировать ID", copy_text=CopyTextButton(text=url.removeprefix("tg://user?id=")),
        )
        markup = InlineKeyboardMarkup(inline_keyboard=[[fallback, *rows[0][1:]], *rows[1:]])
        await bot.send_message(chat_id, text, parse_mode=parse_mode, reply_markup=markup)


def _record_pending_request(event, event_key: str, matched_by: str) -> int | None:
    from autoresponder_policy import blacklisted
    from recruitment_approval import queue_state_tx
    from recruitment_service import _insert_once, _write_session, owner_id, utc

    user = event.from_user
    user_id, group_id = int(user.id), int(event.chat.id)
    date = getattr(event, "date", None)
    username = str(getattr(user, "username", "") or "")[:64]
    title = html.escape(getattr(event.chat, "title", None) or str(group_id))
    name = html.escape(str(getattr(user, "full_name", "") or "Без имени"))
    handle = html.escape(f"@{username}" if username else "без username")
    token = event_key.removeprefix("request:")
    owner = owner_id()
    candidate = owner and matched_by != "owner" and not getattr(user, "is_bot", False)
    requested_at = utc(date) if date else _now()
    with _write_session() as s:
        config = s.get(TeamGroupConfig, 1)
        if not config or not config.enabled or config.chat_id != group_id:
            return None
        auto_state = queue_state_tx(s, owner, config, requested_at) if candidate else None
        if not _write_request_state(s, group_id, user_id, "pending", requested_at,
                                    username=username or None, auto_state=auto_state):
            return None
        if not candidate:
            return None
        in_blacklist = matched_by == "allowed" and blacklisted(s, user_id, username, remember=False)
        mode = "override" if in_blacklist else "history"
        category = f"{_REQUEST_NOTICE_PREFIX}{user_id}:{group_id}:{token}:{mode}"
        heading = _BLACKLIST_HEADING if in_blacklist else "🔔 <b>Новая заявка в команду</b>"
        note = ("Для этого человека действует ручное разрешение на вход в группу." if in_blacklist
                else "В сохранённой истории автоответчиков трафферов входящих от этого человека нет.")
        text = f"{heading}\n\n<b>{name}</b> · {handle}\nID · <code>{user_id}</code>\n◎ {title}\n\n{note}"
        _insert_once(s, AdminNotification, {
            "tg_id": owner, "category": category, "text": text, "parse_mode": "HTML",
        })
        return s.scalar(select(AdminNotification.id).where(
            AdminNotification.tg_id == owner, AdminNotification.category == category,
            AdminNotification.status == "pending",
        ))


def prepare_request_notice(notification_id: int, category: str) -> bool:
    from recruitment_models import RecruitmentInbox
    from recruitment_service import owner_id

    parts = category.removeprefix(_REQUEST_NOTICE_PREFIX).split(":")
    with session() as s, s.begin():
        notice = s.get(AdminNotification, notification_id)
        if notice is None or notice.status not in ("pending", "retry"):
            return False
        config = s.get(TeamGroupConfig, 1)
        if (not config or not config.enabled or notice.tg_id != owner_id()
                or (len(parts) == 4 and str(config.chat_id) != parts[1])):
            notice.status, notice.next_attempt_at = "superseded", None
            return False
        if len(parts) == 4 and parts[3] != "history":
            return True
        if len(parts) == 3 and notice.text.startswith(_BLACKLIST_HEADING):
            return True
        if len(parts) not in (3, 4) or not parts[0].isdecimal():
            return True
        peer_id = int(parts[0])
        # Connection lookup runs separately and can move the update to
        # ReplyInbox. Observe its queue first to cover that handoff.
        unresolved = s.scalar(select(RecruitmentInbox.id).where(
            RecruitmentInbox.owner_id == notice.tg_id, RecruitmentInbox.peer_id == peer_id,
            RecruitmentInbox.resolved.is_(False), RecruitmentInbox.status.in_(("queued", "processing")),
        ).limit(1))
        if _has_traffic_history(s, notice.tg_id, peer_id):
            notice.status, notice.next_attempt_at = "superseded", None
            return False
        if unresolved:
            notice.next_attempt_at = _now() + timedelta(seconds=5)
            return False
        return True


def _save_event(*, event_key: str, chat_id: int, user,
                matched_by: str, matched_value: str, source_kind: str,
                status: str, chat_title: str, immediate: bool) -> tuple[int, list[int]]:
    with session() as s, s.begin():
        row = s.scalar(select(TeamGroupGuardEvent).where(
            TeamGroupGuardEvent.event_key == event_key).limit(1))
        changed = row is not None and row.status != status
        if row is None:
            row = TeamGroupGuardEvent(
                event_key=event_key, group_id=int(chat_id), user_tg_id=int(user.id),
                username=str(getattr(user, "username", "") or "")[:64] or None,
                display_name=str(getattr(user, "full_name", "") or "")[:255] or None,
                matched_by=matched_by, matched_value=matched_value,
                source_kind=source_kind, status=status, created_at=_now(),
            )
            s.add(row)
        else:
            row.status = status
        s.flush()
        alert_text = _alert_text(int(row.id), user, chat_id, chat_title,
                                 matched_by, matched_value, source_kind,
                                 removed=status == "removed")
        category = f"team_group_guard:{int(row.id)}"
        if changed and immediate:
            s.execute(update(AdminNotification).where(
                AdminNotification.category == category, AdminNotification.status.in_(("pending", "retry")),
            ).values(status="superseded", next_attempt_at=None))
            # A failed moderation attempt may already be in delivery. Give
            # its corrected outcome a separate row so that send cannot mark both as sent.
            category += f":{status}"
        queued = []
        next_attempt = None if immediate else _now() + timedelta(seconds=15)
        for admin_id in sorted({int(value) for value in CFG.ADMIN_IDS}):
            notice = s.scalar(select(AdminNotification).where(
                AdminNotification.tg_id == admin_id,
                AdminNotification.category == category).limit(1))
            if notice is None:
                notice = AdminNotification(tg_id=admin_id, category=category,
                                           text=alert_text, parse_mode="HTML",
                                           status="pending", attempts=0, next_attempt_at=next_attempt)
                s.add(notice)
            elif notice.status not in {"sent", "undeliverable"} or (changed and notice.status == "sent"):
                notice.text = alert_text
                notice.status = "pending"
                notice.next_attempt_at = next_attempt
            if notice.status == "pending":
                queued.append(notice)
        s.flush()
        return int(row.id), [int(notice.id) for notice in queued]


def _keyboard(event_id: int, user_id: int, *, allowed: bool = False,
              acknowledged: bool = False, failed: bool = False) -> InlineKeyboardMarkup:
    rows = [[_contact_button(user_id)]]
    if failed:
        rows.append([InlineKeyboardButton(text="↻ Повторить удаление",
                                          callback_data=f"team_guard:retry:{event_id}")])
    elif not acknowledged and not allowed:
        rows.append([InlineKeyboardButton(text="✓ Спасибо за удаление",
                                          callback_data=f"team_guard:ack:{event_id}")])
    if not allowed:
        rows.append([InlineKeyboardButton(text="✓ Разрешить в группе",
                                          callback_data=f"team_guard:allow:{event_id}")])
    rows.append([InlineKeyboardButton(text="≡ Открыть случай",
                                    callback_data=f"tg:case:{event_id}:0")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def _alert_text(event_id: int, user, chat_id: int, chat_title: str,
                matched_by: str, matched_value: str, source_kind: str,
                removed: bool) -> str:
    username = str(getattr(user, "username", "") or "")
    display_name = str(getattr(user, "full_name", "") or "")
    premium = getattr(user, "is_premium", None)
    premium_text = "да" if premium is True else ("нет" if premium is False else "неизвестно")
    language = str(getattr(user, "language_code", "") or "")
    return (
        _BLACKLIST_HEADING + "\n\n"
        + (("⊘ Заявка участника из чёрного списка отклонена, повторный вход запрещён."
          if source_kind == "request" else
          "⊘ Ранее вступивший участник из чёрного списка удалён из группы."
          if source_kind == "existing" else
          "⊘ Участник из чёрного списка удалён из группы.") if removed else
         "! Не удалось заблокировать человека из чёрного списка!")
        + f"\n\nГруппа: {html.escape(chat_title or str(chat_id))}"
        + f"\nИмя: {html.escape(display_name or 'не указано')}"
        + f"\nUsername: {html.escape('@' + username if username else 'нет')}"
        + f"\nID: <code>{int(user.id)}</code>"
        + f"\nTelegram Premium: {premium_text}"
        + (f"\nЯзык: {html.escape(language)}" if language else "")
        + f"\nТип: {'заявка на вступление' if source_kind == 'request' else 'проверка прежних участников' if source_kind == 'existing' else 'вступление'}"
        + f"\nСовпадение: {'ID' if matched_by == 'id' else 'username'} — "
          f"{html.escape(matched_value)}"
        + f"\nСлучай: #{event_id} · подробности в разделе «Группа»."
    )


def _mark_alert_sent(event_id: int, admin_id: int) -> None:
    with session() as s, s.begin():
        notice = s.scalar(select(AdminNotification).where(
            AdminNotification.tg_id == int(admin_id),
            AdminNotification.category == f"team_group_guard:{int(event_id)}").limit(1))
        if notice is not None:
            notice.status = "sent"
            notice.sent_at = _now()
            notice.next_attempt_at = None
            notice.last_error = ""


async def _notify(bot, event_id: int, user, chat_id: int, chat_title: str,
                  matched_by: str, matched_value: str, source_kind: str,
                  removed: bool) -> None:
    text = _alert_text(event_id, user, chat_id, chat_title, matched_by,
                       matched_value, source_kind, removed)
    for admin_id in sorted({int(value) for value in CFG.ADMIN_IDS}):
        try:
            await send_group_notice(
                bot, admin_id, text, parse_mode="HTML",
                reply_markup=_keyboard(event_id, int(user.id), failed=not removed),
            )
        except Exception:
            logging.exception("[group-guard] Could not alert admin %s about user %s",
                              admin_id, user.id)
            continue
        try:
            await asyncio.to_thread(_mark_alert_sent, event_id, admin_id)
        except Exception:
            logging.exception("[group-guard] Alert delivered but delivery status was not saved for %s",
                              admin_id)


def _schedule_alert(bot, event_id: int, user, chat_id: int, chat_title: str,
                    matched_by: str, matched_value: str, source_kind: str,
                    removed: bool) -> None:
    # Overflow remains pending in the persistent admin outbox. The existing
    # minute dispatcher retries it, including after a process restart.
    if len(_ALERT_TASKS) >= _ALERT_TASK_LIMIT:
        return
    task = asyncio.create_task(
        _notify(bot, event_id, user, chat_id, chat_title, matched_by,
                matched_value, source_kind, removed),
        name=f"team_group_alert_{event_id}",
    )
    _ALERT_TASKS.add(task)

    def finished(done: asyncio.Task) -> None:
        _ALERT_TASKS.discard(done)
        if not done.cancelled():
            try:
                done.result()
            except Exception:
                logging.exception("[group-guard] Background alert failed")

    task.add_done_callback(finished)


async def drain_alerts() -> None:
    """Wait for currently scheduled alerts during tests and clean shutdown."""
    if _ALERT_TASKS:
        await asyncio.gather(*tuple(_ALERT_TASKS), return_exceptions=True)


async def _block(bot, event, *, source_kind: str, event_key: str,
                 matched_by: str, matched_value: str, user, schedule_notice=None) -> bool:
    chat_id = int(event.chat.id)
    removed = False
    try:
        await bot.ban_chat_member(chat_id, int(user.id), revoke_messages=True)
        removed = True
    except Exception:
        logging.exception("[group-guard] Ban failed for %s in %s", user.id, chat_id)
    if source_kind == "request":
        # A successful ban normally resolves the pending request. Decline is
        # harmless if Telegram has already cleared it.
        try:
            await bot.decline_chat_join_request(chat_id, int(user.id))
            # A declined request is not necessarily banned from reapplying.
            # Keep the failure visible if ban_chat_member failed.
        except Exception:
            if not removed:
                logging.exception("[group-guard] Decline failed for %s in %s", user.id, chat_id)
    event_id, notice_ids = await asyncio.to_thread(
        _save_event, event_key=event_key, chat_id=chat_id, user=user,
        matched_by=matched_by, matched_value=matched_value,
        source_kind=source_kind, status="removed" if removed else "failed",
        chat_title=str(getattr(event.chat, "title", "") or ""),
        immediate=schedule_notice is not None,
    )
    if source_kind == "request":
        await asyncio.to_thread(_set_request_state, chat_id, int(user.id), "blocked", getattr(event, "date", None))
    if schedule_notice is not None:
        schedule_notice(notice_ids, task_name="team_group_guard_notice")
    else:
        _schedule_alert(bot, event_id, user, chat_id,
                        str(getattr(event.chat, "title", "") or ""),
                        matched_by, matched_value, source_kind, removed)
    return removed


async def handle_join_request(bot, event, update_id: int | None = None, *, schedule_notice=None) -> bool:
    """Consume a team-group join request before offer lead ingestion."""
    chat_id = int(event.chat.id)
    if not await asyncio.to_thread(is_known_team_group, chat_id):
        return False
    if not await asyncio.to_thread(is_team_group, chat_id):
        return True
    user = event.from_user
    event_key = f"request:{update_id}" if update_id is not None else f"request:{uuid.uuid4().hex}"
    configured, matched_by, matched_value = await asyncio.to_thread(
        _decision, chat_id, int(user.id), getattr(user, "username", None), event_key)
    if not configured:
        # A configuration race must never pass a known team-group request to
        # the channel lead and audience handlers.
        return True
    if matched_by in {"duplicate", "disabled"}:
        return True
    if matched_by in {"id", "username"}:
        await _block(bot, event, source_kind="request", event_key=event_key,
                     matched_by=matched_by, matched_value=matched_value, user=user, schedule_notice=schedule_notice)
    else:
        notice_id = await asyncio.to_thread(_record_pending_request, event, event_key, matched_by)
        if notice_id is not None and schedule_notice:
            schedule_notice([notice_id], task_name="team_group_request_notice")
    return True


async def handle_member_join(bot, event, update_id: int | None = None, *, schedule_notice=None) -> bool:
    """Consume every team-group membership update; block only new joins."""
    chat_id = int(event.chat.id)
    if not await asyncio.to_thread(is_known_team_group, chat_id):
        return False
    if not await asyncio.to_thread(is_team_group, chat_id):
        return True
    old = getattr(event, "old_chat_member", None)
    new = getattr(event, "new_chat_member", None)
    if old is None or new is None or _is_member(old) or not _is_member(new):
        return True
    user = new.user  # from_user can be the administrator who added this user.
    event_key = f"member:{update_id}" if update_id is not None else f"member:{uuid.uuid4().hex}"
    _, matched_by, matched_value = await asyncio.to_thread(
        _decision, chat_id, int(user.id), getattr(user, "username", None), event_key)
    if matched_by == "duplicate":
        return True
    blocked = matched_by in {"id", "username"} and await _block(
        bot, event, source_kind="member", event_key=event_key,
        matched_by=matched_by, matched_value=matched_value, user=user, schedule_notice=schedule_notice,
    )
    await asyncio.to_thread(_set_request_state, chat_id, int(user.id), "blocked" if blocked else "joined",
                            getattr(event, "date", None))
    return True


def _event_for_action(event_id: int) -> dict | None:
    with session() as s:
        row = s.get(TeamGroupGuardEvent, int(event_id))
        if row is None:
            return None
        return {"id": int(row.id), "group_id": int(row.group_id),
                "user_id": int(row.user_tg_id), "status": row.status}


def outbox_keyboard(category: str) -> InlineKeyboardMarkup | None:
    """Rebuild guard actions when the durable admin outbox retries an alert."""
    if category.startswith(_REQUEST_NOTICE_PREFIX):
        user_id = category.removeprefix(_REQUEST_NOTICE_PREFIX).partition(":")[0]
        return InlineKeyboardMarkup(inline_keyboard=[[_contact_button(int(user_id))]]) if user_id.isdecimal() else None
    prefix = "team_group_guard:"
    event_id = category.removeprefix(prefix).partition(":")[0]
    if not category.startswith(prefix) or not event_id.isdigit():
        return None
    event = _event_for_action(int(event_id))
    if event is None:
        return None
    status = event["status"]
    return _keyboard(
        event["id"], event["user_id"],
        allowed=status == "allowed", acknowledged=status == "acknowledged",
        failed=status == "failed",
    )


def _mark_event(event_id: int, status: str, actor_id: int) -> None:
    with session() as s, s.begin():
        row = s.get(TeamGroupGuardEvent, int(event_id))
        if row is not None:
            row.status = status
            row.acted_at = _now()
            row.acted_by = int(actor_id)


async def allow_member(bot, event_id: int, actor_id: int) -> bool:
    """Unban from this group and persist an exception to its guard only."""
    if int(actor_id) not in {int(value) for value in CFG.ADMIN_IDS}:
        raise PermissionError("Недостаточно прав")
    event = await asyncio.to_thread(_event_for_action, int(event_id))
    config = await asyncio.to_thread(get_config)
    if event is None or config is None or event["group_id"] != config["chat_id"]:
        return False
    # First confirm Telegram accepted the unban. Otherwise a failed request
    # would leave an active blacklist exception behind. Unban once more after
    # the commit in case a very fast rejoin was blocked in between.
    def persist_exception() -> datetime | None:
        with session() as s, s.begin():
            row = s.get(TeamGroupMemberOverride, (event["group_id"], event["user_id"]))
            if row is None:
                allowed_at = _now()
                s.add(TeamGroupMemberOverride(group_id=event["group_id"],
                                              user_tg_id=event["user_id"],
                                              allowed_at=allowed_at, allowed_by=int(actor_id)))
                return allowed_at
            return None

    def undo_new_exception(allowed_at: datetime) -> None:
        with session() as s, s.begin():
            s.execute(delete(TeamGroupMemberOverride).where(
                TeamGroupMemberOverride.group_id == event["group_id"],
                TeamGroupMemberOverride.user_tg_id == event["user_id"],
                TeamGroupMemberOverride.allowed_at == allowed_at,
                TeamGroupMemberOverride.allowed_by == int(actor_id),
            ))

    await bot.unban_chat_member(event["group_id"], event["user_id"], only_if_banned=True)
    newly_allowed_at = await asyncio.to_thread(persist_exception)
    try:
        await bot.unban_chat_member(event["group_id"], event["user_id"], only_if_banned=True)
    except Exception:
        if newly_allowed_at is not None:
            await asyncio.to_thread(undo_new_exception, newly_allowed_at)
        raise
    await asyncio.to_thread(_mark_event, int(event_id), "allowed", int(actor_id))
    return True


@router.callback_query(F.data.startswith("team_guard:"))
async def guard_action(callback: CallbackQuery) -> None:
    if int(callback.from_user.id) not in {int(value) for value in CFG.ADMIN_IDS}:
        await callback.answer("Недостаточно прав", show_alert=True)
        return
    try:
        parts = (callback.data or "").split(":")
        if len(parts) not in {3, 4}:
            raise ValueError("invalid callback")
        _, action, event_text = parts[:3]
        event_id = int(event_text)
        page = int(parts[3]) if len(parts) == 4 else None
        if page is not None and page < 0:
            raise ValueError("invalid page")
    except (TypeError, ValueError):
        await callback.answer("Кнопка недействительна", show_alert=True)
        return
    event = await asyncio.to_thread(_event_for_action, event_id)
    if event is None:
        await callback.answer("Событие не найдено", show_alert=True)
        return
    if action == "ack":
        if event["status"] == "failed":
            await callback.answer("Удаление не удалось. Сначала повторите попытку.", show_alert=True)
            return
        if event["status"] != "allowed":
            await asyncio.to_thread(_mark_event, event_id, "acknowledged", int(callback.from_user.id))
        await callback.answer("Принято")
        markup = _keyboard(event_id, event["user_id"],
                           allowed=event["status"] == "allowed", acknowledged=True)
    elif action == "allow":
        if event["status"] == "allowed":
            await callback.answer("Человек уже разрешён в группе.", show_alert=True)
            return
        await callback.answer(
            "Разрешение действует только для группы. В чёрном списке приветствий человек останется.",
            show_alert=True,
        )
        if callback.message is not None:
            suffix = f":{page}" if page is not None else ""
            await callback.message.edit_reply_markup(reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="✓ Да, разрешить в группе",
                                      callback_data=f"team_guard:allow_confirm:{event_id}{suffix}")],
                [InlineKeyboardButton(text=BTN_CANCEL, callback_data=f"team_guard:allow_cancel:{event_id}{suffix}")],
            ]))
        return
    elif action == "allow_cancel":
        await callback.answer("Разрешение отменено")
        markup = _keyboard(event_id, event["user_id"],
                           failed=event["status"] == "failed",
                           allowed=event["status"] == "allowed",
                           acknowledged=event["status"] == "acknowledged")
    elif action == "allow_confirm":
        try:
            success = await allow_member(callback.bot, event_id, int(callback.from_user.id))
        except Exception:
            logging.exception("[group-guard] Could not unban event %s", event_id)
            await callback.answer(
                "Не удалось завершить действие. Проверьте статус человека в группе и повторите.",
                show_alert=True,
            )
            return
        if not success:
            await callback.answer("Группа больше не подключена", show_alert=True)
            return
        await callback.answer("Блокировка в группе снята. Человек может вступить снова.", show_alert=True)
        markup = _keyboard(event_id, event["user_id"], allowed=True)
    elif action == "retry":
        if event["status"] != "failed":
            await callback.answer("Это удаление уже обработано.", show_alert=True)
            return
        config = await asyncio.to_thread(get_config)
        if not config or not config["enabled"] or event["group_id"] != config["chat_id"]:
            await callback.answer("Группа больше не подключена", show_alert=True)
            return
        try:
            await callback.bot.ban_chat_member(event["group_id"], event["user_id"],
                                               revoke_messages=True)
        except Exception:
            logging.exception("[group-guard] Retry ban failed for event %s", event_id)
            await callback.answer("Не удалось удалить. Проверьте права бота.", show_alert=True)
            return
        await asyncio.to_thread(_mark_event, event_id, "removed", int(callback.from_user.id))
        await callback.answer("Человек заблокирован в группе")
        markup = _keyboard(event_id, event["user_id"])
    else:
        await callback.answer("Кнопка недействительна", show_alert=True)
        return
    if callback.message is not None:
        try:
            if page is not None:
                from group_ui import _case_detail
                detail = await asyncio.to_thread(_case_detail, event["group_id"], event_id, page)
                if detail is not None:
                    await callback.message.edit_text(detail[0], reply_markup=detail[1],
                                                     parse_mode="HTML")
                    return
            await callback.message.edit_reply_markup(reply_markup=markup)
        except Exception:
            logging.debug("[group-guard] Could not refresh alert keyboard", exc_info=True)
