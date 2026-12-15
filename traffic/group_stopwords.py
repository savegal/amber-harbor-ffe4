"""Literal stop-word moderation for the configured team group only."""
from __future__ import annotations

import asyncio
from collections import deque
import hashlib
import html
import json
import logging
import threading
import time
import unicodedata
from weakref import WeakValueDictionary
from datetime import datetime, timedelta, timezone

from aiogram import F, Router
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import CallbackQuery, ChatPermissions, InlineKeyboardButton, InlineKeyboardMarkup, Message
from aiogram.types import LinkPreviewOptions
from sqlalchemy import case as sql_case, func, or_, select, update

from config import CFG
from texts import BTN_CANCEL
from db import AdminNotification, TeamGroupMessageCase, TeamGroupStopWord, session
from group_guard import get_config
from teamlead_access import is_owner
from utils import traffic_notice

router = Router(name="team_group_stopwords")
_PAGE = 8
_PREFIX = "team_group_stopword:"
_FIELDS = tuple(ChatPermissions.model_fields)
_LOCKS: WeakValueDictionary[tuple[int, int], asyncio.Lock] = WeakValueDictionary()
_CACHE_LOCK = threading.RLock()
_CACHE: dict = {}
_ALERT_TASKS: set[asyncio.Task] = set()
_LOG = logging.getLogger(__name__)


class StopWordInput(StatesGroup):
    words = State()


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _utc(value: datetime | None) -> datetime | None:
    return value.replace(tzinfo=timezone.utc) if value and value.tzinfo is None else value


def _status(member) -> str:
    value = getattr(member, "status", "")
    return str(getattr(value, "value", value)).lower()


def normalize(text: str) -> str:
    # Literal matching, never user-supplied regex. Ignore invisible format chars.
    text = unicodedata.normalize("NFKC", text).casefold()
    return " ".join("".join(c for c in text if unicodedata.category(c) != "Cf").split())


def _word_char(char: str) -> bool:
    return char.isalnum() or char == "_" or unicodedata.category(char).startswith("M")


def _member_lock(group_id: int, user_id: int) -> asyncio.Lock:
    # Weak references keep only in-flight members in memory. Unrelated members
    # must not share a lock while Telegram is slow for one of them.
    key = (int(group_id), int(user_id))
    lock = _LOCKS.get(key)
    if lock is None:
        lock = asyncio.Lock()
        _LOCKS[key] = lock
    return lock


class Matcher:
    """Aho-Corasick: scan each message once, without one regex per rule."""
    def __init__(self, rules: list[tuple[str, str]]):
        self.edges: list[dict[str, int]] = [{}]
        self.fail = [0]
        self.output: list[list[tuple[str, str]]] = [[]]
        for key, label in rules:
            node = 0
            for char in key:
                if char not in self.edges[node]:
                    self.edges[node][char] = len(self.edges)
                    self.edges.append({})
                    self.fail.append(0)
                    self.output.append([])
                node = self.edges[node][char]
            self.output[node].append((key, label))
        queue = deque(self.edges[0].values())
        while queue:
            parent = queue.popleft()
            for char, child in self.edges[parent].items():
                queue.append(child)
                fallback = self.fail[parent]
                while fallback and char not in self.edges[fallback]:
                    fallback = self.fail[fallback]
                self.fail[child] = self.edges[fallback].get(char, 0)
                self.output[child].extend(self.output[self.fail[child]])

    def match(self, body: str) -> str | None:
        text = normalize(body)
        node = 0
        for index, char in enumerate(text):
            while node and char not in self.edges[node]:
                node = self.fail[node]
            node = self.edges[node].get(char, 0)
            for key, label in self.output[node]:
                start, end = index + 1 - len(key), index + 1
                if _word_char(key[0]) and start and _word_char(text[start - 1]):
                    continue
                if _word_char(key[-1]) and end < len(text) and _word_char(text[end]):
                    continue
                return label
        return None


def _invalidate() -> None:
    with _CACHE_LOCK:
        _CACHE.clear()


def _matcher(group_id: int) -> Matcher:
    with _CACHE_LOCK:
        if _CACHE.get("group") == group_id and _CACHE.get("expires", 0) > time.monotonic():
            return _CACHE["matcher"]
        with session() as s:
            rules = list(s.execute(select(TeamGroupStopWord.normalized, TeamGroupStopWord.text)
                                  .where(TeamGroupStopWord.group_id == group_id)).all())
        matcher = Matcher(rules)
        _CACHE.update(group=group_id, expires=time.monotonic() + 30, matcher=matcher)
        return matcher


def add_words(group_id: int, body: str, actor: int) -> tuple[int, int]:
    if not is_owner(actor):
        raise PermissionError("Owner only")
    added = duplicates = 0
    with session() as s, s.begin():
        for line in body.splitlines():
            label, key = line.strip(), normalize(line)
            if not key:
                continue
            fingerprint = hashlib.sha256(key.encode()).hexdigest()
            exists = s.scalar(select(TeamGroupStopWord.id).where(
                TeamGroupStopWord.group_id == group_id,
                TeamGroupStopWord.fingerprint == fingerprint))
            if exists is not None:
                duplicates += 1
                continue
            s.add(TeamGroupStopWord(group_id=group_id, text=label, normalized=key,
                                   fingerprint=fingerprint, added_by=actor, added_at=_now()))
            s.flush()
            added += 1
    _invalidate()
    return added, duplicates


def remove_word(group_id: int, rule_id: int, actor: int) -> bool:
    if not is_owner(actor):
        raise PermissionError("Owner only")
    with session() as s, s.begin():
        row = s.get(TeamGroupStopWord, rule_id)
        if row is None or row.group_id != group_id:
            return False
        s.delete(row)
    _invalidate()
    return True


def case_by_id(case_id: int) -> dict | None:
    with session() as s:
        row = s.get(TeamGroupMessageCase, case_id)
        return {column.name: getattr(row, column.name) for column in row.__table__.columns} if row else None


def _patch(case_id: int, **values) -> None:
    with session() as s, s.begin():
        row = s.get(TeamGroupMessageCase, case_id)
        if row:
            for key, value in values.items():
                setattr(row, key, value)


def _case_text(case: dict) -> str:
    status = case["status"]
    labels = {"review": "Ожидает твоего решения", "day": "Мут на сутки",
              "false_positive": "Ложное срабатывание", "ban": "Заблокирован в группе",
              "superseded": "Есть более новый случай"}
    action = labels.get(status, status)
    if status != "superseded" and not case["action_done"]:
        action += " · действие ещё не выполнено"
    who = html.escape(case["display_name"] or "Участник")
    if case["user_tg_id"] > 0:
        who = f'<a href="tg://user?id={case["user_tg_id"]}">{who}</a>'
    lines = [f"! <b>Стоп-слово · случай #{case['id']}</b>",
             html.escape(case["group_title"] or str(case["group_id"])), "",
             who + (" · @" + html.escape(case["username"]) if case["username"] else ""),
             f"ID: <code>{case['user_tg_id']}</code>" if case["user_tg_id"] > 0 else "Анонимный отправитель",
             "Совпадение: <b>" + html.escape(case["matched_word"][:200]) + "</b>", "",
             "<b>Сообщение</b>", html.escape(case["message_text"][:1000]), "",
             "✓ Сообщение удалено" if case["deleted"] else "! Сообщение пока не удалено",
             "Статус: " + action]
    if status == "review" and case["action_done"]:
        lines.append("⊘ Участник не может писать до твоего решения.")
    if status == "day" and case["mute_until"]:
        lines.append("До: " + _utc(case["mute_until"]).strftime("%d.%m.%Y %H:%M UTC"))
        if _utc(case["mute_until"]) <= _now() and case["action_done"] and not case["restore_at"]:
            lines.append("✓ Срок мута закончился.")
    if status == "false_positive" and case["action_done"] and not case["action_error"]:
        lines.append("✓ Мут снят. Прежние ограничения сохранены.")
    for title, key in (("Удаление", "delete_error"), ("Ограничения", "action_error")):
        if case[key]:
            lines.append(f"! {title}: " + html.escape(case[key][:240]))
    if status == "review":
        lines.append("\nВыбери решение. Блокировка запрещает повторный вход в эту группу.")
    return "\n".join(lines)


def _case_keyboard(case: dict) -> InlineKeyboardMarkup:
    rows = []
    if case["status"] == "review":
        if case["user_tg_id"] > 0:
            rows.extend([
                [InlineKeyboardButton(text="⊘ Заблокировать в группе", callback_data=f"gsw:ban:{case['id']}")],
                [InlineKeyboardButton(text="◷ Мут на сутки", callback_data=f"gsw:day:{case['id']}")],
            ])
        rows.append([InlineKeyboardButton(text="✓ Ложное срабатывание · снять мут",
                                          callback_data=f"gsw:false_positive:{case['id']}")])
    if len(case["message_text"]) > 1000:
        rows.append([InlineKeyboardButton(text="▤ Полный текст сообщения", callback_data=f"gsw:text:{case['id']}")])
    rows.extend([
        [InlineKeyboardButton(text="↻ Обновить случай", callback_data=f"gsw:case:{case['id']}")],
        [InlineKeyboardButton(text="← Стоп-слова", callback_data="gsw:menu:0")],
    ])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def outbox_payload(category: str) -> tuple[str, InlineKeyboardMarkup] | None:
    if not category.startswith(_PREFIX) or not category[len(_PREFIX):].isdigit():
        return None
    case = case_by_id(int(category[len(_PREFIX):]))
    return (_case_text(case), _case_keyboard(case)) if case else None


def _queue_notice_tx(s, row) -> None:
    case = {column.name: getattr(row, column.name) for column in row.__table__.columns}
    for owner in sorted({int(value) for value in CFG.ADMIN_IDS}):
        s.add(AdminNotification(tg_id=owner, category=_PREFIX + str(row.id), text=_case_text(case),
                                parse_mode="HTML", status="pending", attempts=0,
                                next_attempt_at=_now() + timedelta(seconds=30)))


def _record(message, matched: str, update_id: int | None = None) -> tuple[int, bool]:
    body = message.text or message.caption or ""
    version = update_id if update_id is not None else str(getattr(message, "edit_date", None) or "")
    key = hashlib.sha256(f"{message.chat.id}:{message.message_id}:{version}:{body}".encode()).hexdigest()
    user = message.from_user if not getattr(message, "sender_chat", None) else None
    user_id = int(user.id) if user else 0
    with session() as s, s.begin():
        existing = s.scalar(select(TeamGroupMessageCase.id).where(TeamGroupMessageCase.event_key == key))
        if existing is not None:
            return int(existing), False
        active_cases = list(s.scalars(select(TeamGroupMessageCase).where(
            TeamGroupMessageCase.group_id == message.chat.id,
            TeamGroupMessageCase.user_tg_id == user_id,
            or_(TeamGroupMessageCase.status == "review", (TeamGroupMessageCase.status == "day") & or_(
                TeamGroupMessageCase.mute_until > _now(), TeamGroupMessageCase.restore_at.is_not(None),
                TeamGroupMessageCase.action_done.is_(False)),
                (TeamGroupMessageCase.status == "false_positive") & or_(
                    TeamGroupMessageCase.restore_at.is_not(None), TeamGroupMessageCase.action_done.is_(False))))
            .order_by(TeamGroupMessageCase.id.desc())).all()) if user_id else []
        prior = active_cases[0] if active_cases else None
        row = TeamGroupMessageCase(event_key=key, group_id=message.chat.id,
            group_title=str(getattr(message.chat, "title", "") or "")[:255],
            user_tg_id=user_id, display_name=(str(getattr(user, "full_name", "") or "") if user else
                str(getattr(getattr(message, "sender_chat", None), "title", "") or "Анонимный отправитель"))[:255],
            username=str(getattr(user, "username", "") or "")[:64],
            message_id=message.message_id, message_text=body, matched_word=matched,
            status="review", deleted=False, delete_error="", action_done=False, action_error="",
            previous_restricted=False, restriction_attempted=False, attempts=0,
            created_at=_now(), next_attempt_at=_now())
        if prior:
            row.previous_permissions = prior.previous_permissions
            row.previous_case_id = prior.id if prior.status == "day" else prior.previous_case_id
            row.previous_until = prior.previous_until
            row.previous_restricted = prior.previous_restricted
            row.restriction_attempted = prior.restriction_attempted
            row.applied_until = prior.applied_until
            row.release_permissions = prior.release_permissions
        # Suspend every older permission job, including a failed release and
        # its resumed parent. Only the newest review may control this member.
        for older in active_cases:
            older.status = "superseded"
            older.restore_at = None
        s.add(row)
        s.flush()
        _queue_notice_tx(s, row)
        return int(row.id), True


async def _api(awaitable):
    return await asyncio.wait_for(awaitable, timeout=6)


def _error(exc: Exception) -> str:
    if isinstance(exc, TelegramBadRequest):
        return str(exc.message)[:500]
    if isinstance(exc, TelegramForbiddenError):
        return "Нет доступа к группе или нужных прав администратора."
    if isinstance(exc, TelegramRetryAfter):
        return f"Telegram просит подождать {exc.retry_after} сек."
    return f"Временная ошибка ({type(exc).__name__}); бот повторит действие."


def _defer_retry(case_id: int, exc: Exception) -> None:
    if not isinstance(exc, TelegramRetryAfter):
        return
    retry_at = _now() + timedelta(seconds=max(1, int(exc.retry_after)) + 1)
    # Deletion and restriction run concurrently. Keep the larger flood-wait
    # deadline atomically, even if both operations fail at the same time.
    with session() as s, s.begin():
        deadline = TeamGroupMessageCase.next_attempt_at
        s.execute(update(TeamGroupMessageCase).where(TeamGroupMessageCase.id == case_id).values(
            next_attempt_at=sql_case((or_(deadline.is_(None), deadline < retry_at), retry_at), else_=deadline)))


async def _delete_message(bot, case: dict) -> None:
    if case["deleted"]:
        return
    try:
        await _api(bot.delete_message(case["group_id"], case["message_id"]))
    except TelegramBadRequest as exc:
        if "message to delete not found" not in str(exc.message).lower():
            await asyncio.to_thread(_patch, case["id"], delete_error=_error(exc))
            return
    except Exception as exc:
        await asyncio.to_thread(_patch, case["id"], delete_error=_error(exc))
        await asyncio.to_thread(_defer_retry, case["id"], exc)
        return
    await asyncio.to_thread(_patch, case["id"], deleted=True, delete_error="")


def _full_mute(member) -> bool:
    return _status(member) == "restricted" and all(not getattr(member, name, False) for name in _FIELDS)


def _matches_release(member, case: dict) -> bool:
    if _status(member) != "restricted" or not case["release_permissions"] or _expiry(member) is not None:
        return False
    permissions = json.loads(case["release_permissions"])
    return all(bool(getattr(member, name, False)) == permissions.get(name, False) for name in _FIELDS)


def _expiry(member) -> datetime | None:
    value = _utc(getattr(member, "until_date", None))
    return value if value and value.timestamp() > 0 else None


def _matches_original_restriction(member, case: dict) -> bool:
    if _status(member) != "restricted" or not case["previous_permissions"]:
        return False
    until = _utc(case["previous_until"])
    if not case["previous_restricted"] or (until and until <= _now()):
        return False
    permissions = json.loads(case["previous_permissions"])
    return _expiry(member) == until and all(
        bool(getattr(member, name, False)) == permissions.get(name, False) for name in _FIELDS)


async def _restrict(bot, case: dict) -> None:
    day_expired = (case["status"] == "day" and case["mute_until"] and _utc(case["mute_until"]) <= _now()
                   and (not case["action_done"] or case["restore_at"] is not None))
    release_due = case["restore_at"] and _utc(case["restore_at"]) <= _now()
    restore = case["status"] == "false_positive" or day_expired or release_due
    if case["status"] == "superseded" or (case["action_done"] and not day_expired and not release_due):
        return
    try:
        if not case["user_tg_id"]:
            if restore:
                await asyncio.to_thread(_patch, case["id"], action_done=True, action_error="")
                return
            raise ValueError("Анонимного администратора нельзя замутить; отключите анонимность в Telegram.")
        if case["status"] == "ban":
            await _api(bot.ban_chat_member(case["group_id"], case["user_tg_id"], revoke_messages=True))
        else:
            member = await _api(bot.get_chat_member(case["group_id"], case["user_tg_id"]))
            status = _status(member)
            if restore:
                # Never unban, re-add, or demote a member as a side effect of release.
                if status in {"kicked", "left", "administrator", "creator", "owner", "member"} or not case["restriction_attempted"]:
                    await asyncio.to_thread(_patch, case["id"], action_done=True, action_error="", restore_at=None)
                    return
                current_until, expected = _expiry(member), _utc(case["applied_until"])
                parent = await asyncio.to_thread(case_by_id, case["previous_case_id"]) if (
                    case["status"] == "false_positive" and case["previous_case_id"]) else None
                # A day decision may have failed before replacing the review's
                # indefinite mute. Either expiry can therefore belong to us.
                accepted_expiries = {expected, None} if case["status"] == "day" else {expected}
                if parent:
                    accepted_expiries.add(_utc(parent["applied_until"]))
                parent_finished = parent and parent["status"] == "day" and parent["action_done"] and (
                    parent["mute_until"] and _utc(parent["mute_until"]) <= _now())
                if (not parent or parent_finished) and _matches_original_restriction(member, case):
                    # The Telegram call may have succeeded before the SQL commit
                    # failed. The requested original state already exists.
                    await asyncio.to_thread(_patch, case["id"], action_done=True, action_error="",
                                            restore_at=None, release_permissions=None)
                    return
                if not (_full_mute(member) and current_until in accepted_expiries) and not _matches_release(member, case):
                    await asyncio.to_thread(_patch, case["id"], action_done=True, restore_at=None,
                        action_error="Ограничения уже изменены в Telegram. Бот сохранил новое решение администратора.")
                    return
                if parent and parent["status"] in {"superseded", "day"}:
                    # A false alarm must resume an earlier day mute, including
                    # that mute's restoration of pre-existing admin restrictions.
                    await asyncio.to_thread(_patch, parent["id"], status="day", action_done=False,
                                            action_error="", next_attempt_at=_now())
                    await _process_locked(bot, parent["id"])
                    parent = await asyncio.to_thread(case_by_id, parent["id"])
                    await asyncio.to_thread(_patch, case["id"], action_done=parent["action_done"],
                                            action_error=parent["action_error"], restore_at=None)
                    return
                permissions = json.loads(case["previous_permissions"] or "{}")
                until = _utc(case["previous_until"])
                if not case["previous_restricted"] or (until and until <= _now()):
                    permissions, until = dict.fromkeys(_FIELDS, True), None
                if until and (until - _now()).total_seconds() < 60:
                    # Telegram treats a short expiry (<30s) as forever. Restore
                    # the original permissions now and lift them at their real expiry.
                    await asyncio.to_thread(_patch, case["id"], release_permissions=json.dumps(permissions),
                                            restore_at=until, applied_until=None)
                    await _api(bot.restrict_chat_member(case["group_id"], case["user_tg_id"],
                        permissions=ChatPermissions(**permissions), until_date=0, use_independent_chat_permissions=True))
                    await asyncio.to_thread(_patch, case["id"], action_done=True, action_error="")
                    return
                await _api(bot.restrict_chat_member(case["group_id"], case["user_tg_id"],
                    permissions=ChatPermissions(**permissions), until_date=until or 0,
                    use_independent_chat_permissions=True))
            else:
                if status in {"administrator", "creator", "owner"}:
                    raise ValueError("Telegram не позволяет мутить администратора. Сначала снимите его права.")
                if status in {"kicked", "left"}:
                    raise ValueError("Участник уже покинул группу или заблокирован; мут не применён.")
                owned_expiries = {_utc(case["applied_until"])}
                if case["status"] == "day":
                    owned_expiries.add(None)  # The review mute may still be active after a failed retry.
                still_ours = case["restriction_attempted"] and (
                    (_full_mute(member) and _expiry(member) in owned_expiries) or _matches_release(member, case))
                if case["previous_permissions"] is None or not still_ours:
                    restricted = status == "restricted"
                    permissions = {name: bool(getattr(member, name, False)) if restricted else True for name in _FIELDS}
                    case.update(previous_permissions=json.dumps(permissions), previous_until=_expiry(member),
                                previous_restricted=restricted, previous_case_id=None)
                    await asyncio.to_thread(_patch, case["id"], previous_permissions=case["previous_permissions"],
                                            previous_until=case["previous_until"], previous_restricted=restricted,
                                            previous_case_id=None)
                until = _utc(case["mute_until"]) if case["status"] == "day" else None
                # Telegram has one permission set/expiry per member. Keep a longer
                # pre-existing restriction and restore it ourselves at the day boundary.
                previous_until = _utc(case["previous_until"])
                longer = until and ((case["previous_restricted"] and (previous_until is None or previous_until > until))
                                    or (until - _now()).total_seconds() < 60)
                restore_at = until if longer else None
                applied_until = None if longer else until
                await asyncio.to_thread(_patch, case["id"], restriction_attempted=True,
                                        applied_until=applied_until, restore_at=restore_at, release_permissions=None)
                await _api(bot.restrict_chat_member(case["group_id"], case["user_tg_id"],
                    permissions=ChatPermissions(**dict.fromkeys(_FIELDS, False)), until_date=applied_until or 0,
                    use_independent_chat_permissions=True))
        await asyncio.to_thread(_patch, case["id"], action_done=True, action_error="",
                                **({"restore_at": None, "release_permissions": None} if restore else {}))
    except Exception as exc:
        error = str(exc) if isinstance(exc, ValueError) else _error(exc)
        await asyncio.to_thread(_patch, case["id"], action_done=False, action_error=error[:500])
        await asyncio.to_thread(_defer_retry, case["id"], exc)


async def _process_locked(bot, case_id: int) -> None:
    case = await asyncio.to_thread(case_by_id, case_id)
    if not case:
        return
    if case["status"] == "superseded" and case["restore_at"] is not None:
        await asyncio.to_thread(_patch, case_id, restore_at=None)
    await asyncio.gather(_delete_message(bot, case), _restrict(bot, case))
    case = await asyncio.to_thread(case_by_id, case_id)
    pending = not case["deleted"] or (not case["action_done"] and case["status"] != "superseded")
    attempts = int(case["attempts"]) + 1
    next_attempt = _now() + timedelta(seconds=min(300, 15 * 2 ** min(attempts, 5))) if pending else None
    deferred = _utc(case["next_attempt_at"])
    if pending and deferred is not None and deferred > next_attempt:
        next_attempt = deferred
    await asyncio.to_thread(_patch, case_id, attempts=attempts, next_attempt_at=next_attempt)


async def _notify(bot, case_id: int) -> None:
    payload = await asyncio.to_thread(outbox_payload, _PREFIX + str(case_id))
    if not payload:
        return
    for owner in sorted({int(value) for value in CFG.ADMIN_IDS}):
        try:
            await _api(bot.send_message(owner, traffic_notice(payload[0]), parse_mode="HTML", reply_markup=payload[1],
                                       link_preview_options=LinkPreviewOptions(is_disabled=True)))
        except Exception as exc:
            await asyncio.to_thread(_mark_notice_failed, case_id, owner, exc)
            _LOG.warning("[group-stopwords] Owner notification queued for retry (%s)", case_id)
            continue
        await asyncio.to_thread(_mark_sent, case_id, owner)


def _mark_sent(case_id: int, owner: int) -> None:
    with session() as s, s.begin():
        notice = s.scalar(select(AdminNotification).where(AdminNotification.category == _PREFIX + str(case_id),
                                                         AdminNotification.tg_id == owner))
        if notice:
            notice.status, notice.sent_at, notice.next_attempt_at = "sent", _now(), None


def _mark_notice_failed(case_id: int, owner: int, exc: Exception) -> None:
    with session() as s, s.begin():
        notice = s.scalar(select(AdminNotification).where(AdminNotification.category == _PREFIX + str(case_id),
                                                         AdminNotification.tg_id == owner))
        if not notice or notice.status in {"sent", "undeliverable", "superseded"}:
            return
        notice.attempts = int(notice.attempts or 0) + 1
        notice.last_error = _error(exc)
        if isinstance(exc, TelegramForbiddenError):
            notice.status, notice.next_attempt_at = "undeliverable", None
        else:
            wait = max(30, int(exc.retry_after) + 1) if isinstance(exc, TelegramRetryAfter) else 30
            due = _now() + timedelta(seconds=wait)
            notice.status = "retry"
            notice.next_attempt_at = max(due, _utc(notice.next_attempt_at) or due)


def _schedule_notice(bot, case_id: int) -> None:
    if len(_ALERT_TASKS) >= 16:
        return  # Durable outbox will deliver; no unbounded tasks during a flood.
    task = asyncio.create_task(_notify(bot, case_id), name=f"group_stopword_notice_{case_id}")
    _ALERT_TASKS.add(task)
    def done(result):
        _ALERT_TASKS.discard(result)
        if not result.cancelled() and result.exception():
            _LOG.error("[group-stopwords] Alert remains in outbox", exc_info=result.exception())
    task.add_done_callback(done)


async def drain_alerts() -> None:
    if _ALERT_TASKS:
        await asyncio.gather(*tuple(_ALERT_TASKS), return_exceptions=True)


async def handle_message(bot, message, update_id: int | None = None) -> bool:
    body = message.text or message.caption or ""
    user = message.from_user
    if not body or (user and user.is_bot and not getattr(message, "sender_chat", None)):
        return False
    config = await asyncio.to_thread(get_config)
    if not config or not config["enabled"] or int(config["chat_id"]) != int(message.chat.id):
        return False
    matcher = await asyncio.to_thread(_matcher, int(message.chat.id))
    matched = matcher.match(body)
    if not matched:
        return False
    user_id = int(user.id) if user and not getattr(message, "sender_chat", None) else 0
    async with _member_lock(message.chat.id, user_id):
        case_id, fresh = await asyncio.to_thread(_record, message, matched, update_id)
        await _process_locked(bot, case_id)
        if fresh:
            _schedule_notice(bot, case_id)
    return True


async def decide(bot, case_id: int, action: str, actor: int) -> tuple[bool, str]:
    if not is_owner(actor) or action not in {"ban", "day", "false_positive"}:
        return False, "Доступно только владельцу."
    case = await asyncio.to_thread(case_by_id, case_id)
    if not case:
        return False, "Случай не найден."
    async with _member_lock(case["group_id"], case["user_tg_id"]):
        case = await asyncio.to_thread(case_by_id, case_id)
        if case["status"] != "review":
            return False, "Решение уже принято или появился более новый случай."
        if not case["user_tg_id"] and action != "false_positive":
            return False, "Telegram не сообщает ID анонимного отправителя."
        await asyncio.to_thread(_patch, case_id, status=action, acted_at=_now(), acted_by=actor,
                                action_done=False, action_error="", restore_at=None,
                                mute_until=_now().replace(microsecond=0) + timedelta(days=1) if action == "day" else None)
        await _process_locked(bot, case_id)
        result = await asyncio.to_thread(case_by_id, case_id)
        return True, "✓ Решение сохранено." if result["action_done"] else "! Решение сохранено. Telegram не выполнил действие; бот повторит его."


def _due_ids() -> list[int]:
    with session() as s:
        return list(s.scalars(select(TeamGroupMessageCase.id).where(or_(
            TeamGroupMessageCase.next_attempt_at <= _now(),
            (TeamGroupMessageCase.restore_at <= _now()) & (
                TeamGroupMessageCase.next_attempt_at.is_(None) | (TeamGroupMessageCase.next_attempt_at <= _now()))
        )).order_by(TeamGroupMessageCase.id).limit(10)).all())


async def _retry_case(bot, case_id: int) -> None:
    case = await asyncio.to_thread(case_by_id, case_id)
    if not case:
        return
    async with _member_lock(case["group_id"], case["user_tg_id"]):
        case = await asyncio.to_thread(case_by_id, case_id)
        if not case:
            return
        now = _now()
        deadline, restore_at = _utc(case["next_attempt_at"]), _utc(case["restore_at"])
        if not ((deadline and deadline <= now) or (restore_at and restore_at <= now and (not deadline or deadline <= now))):
            return  # An owner action may have changed the deadline while we waited.
        await _process_locked(bot, case_id)


async def retry_pending(bot) -> None:
    ids = await asyncio.to_thread(_due_ids)
    # At most ten cases in flight; one slow member cannot delay all restores.
    results = await asyncio.gather(*(_retry_case(bot, case_id) for case_id in ids), return_exceptions=True)
    for case_id, result in zip(ids, results):
        if isinstance(result, Exception):
            _LOG.error("[group-stopwords] Case %s remains queued", case_id, exc_info=result)


async def run_periodically(bot) -> None:
    while True:
        try:
            await retry_pending(bot)
        except asyncio.CancelledError:
            raise
        except Exception:
            _LOG.exception("[group-stopwords] Retry failed")
        await asyncio.sleep(5)


def _page(group_id: int, page: int, *, cases: bool = False) -> tuple[str, InlineKeyboardMarkup]:
    model = TeamGroupMessageCase if cases else TeamGroupStopWord
    with session() as s:
        total = int(s.scalar(select(func.count()).select_from(model).where(model.group_id == group_id)) or 0)
        page = min(max(0, page), max(0, (total - 1) // _PAGE))
        records = s.scalars(select(model).where(model.group_id == group_id).order_by(model.id.desc())
                            .offset(page * _PAGE).limit(_PAGE)).all()
        lines = ["≡ <b>Случаи по стоп-словам</b>" if cases else "⊘ <b>Стоп-слова группы</b>",
                 f"Всего: <b>{total}</b> · страница {page + 1}/{max(1, (total + _PAGE - 1) // _PAGE)}"]
        rows = []
        if not cases:
            lines.extend(["", "Слова и фразы проверяются без учёта регистра, в тексте, подписях и правках сообщений.",
                "Слово ищется целиком: «бот» не совпадёт с «работа». Символы ищутся буквально.",
                "\nСовпадение → удаление сообщения → мут до твоего решения → уведомление тебе.",
                "Владелец выбирает блокировку в группе, мут на сутки или снятие мута.",
                "\nДобавляй по одному слову или фразе на строку. Количество не ограничено."])
            rows.extend([[InlineKeyboardButton(text="+ Добавить стоп-слова", callback_data="gsw:add")],
                         [InlineKeyboardButton(text="≡ Случаи и решения", callback_data="gsw:cases:0")]])
        for record in records:
            if cases:
                label = {"review": "Решение нужно", "day": "Сутки", "false_positive": "Снят",
                         "ban": "Бан", "superseded": "Новый случай"}.get(record.status, record.status)
                rows.append([InlineKeyboardButton(text=f"#{record.id} · {label} · {record.display_name or 'Участник'}"[:60],
                                                  callback_data=f"gsw:case:{record.id}")])
            else:
                lines.append(f"\n{record.id}. {html.escape(record.text[:120])}")
                rows.append([InlineKeyboardButton(text=f"× Удалить: {record.text}"[:60],
                                                  callback_data=f"gsw:remove:{record.id}:{page}")])
        if not records:
            lines.append("\nСлучаев пока нет." if cases else "\nСписок пуст. Добавь первое стоп-слово.")
        navigation = []
        destination = "cases" if cases else "menu"
        if page:
            navigation.append(InlineKeyboardButton(text="←", callback_data=f"gsw:{destination}:{page - 1}"))
        if (page + 1) * _PAGE < total:
            navigation.append(InlineKeyboardButton(text="→", callback_data=f"gsw:{destination}:{page + 1}"))
        if navigation:
            rows.append(navigation)
        rows.append([InlineKeyboardButton(text="↻ Обновить", callback_data=f"gsw:{destination}:{page}")])
        rows.append([InlineKeyboardButton(text="← Стоп-слова" if cases else "← Группа",
                                          callback_data="gsw:menu:0" if cases else "tg:menu")])
        return "\n".join(lines), InlineKeyboardMarkup(inline_keyboard=rows)


async def _rights_warning(bot, group_id: int) -> str:
    try:
        bot_id = getattr(bot, "id", None)
        if not isinstance(bot_id, int):
            bot_id = (await _api(bot.get_me())).id
        chat, member = await asyncio.gather(_api(bot.get_chat(group_id)),
                                           _api(bot.get_chat_member(group_id, bot_id)))
        if str(getattr(chat.type, "value", chat.type)) != "supergroup":
            return "Мут работает только в супергруппе Telegram. Преобразуй обычную группу в супергруппу."
        if _status(member) not in {"creator", "owner"} and (
            _status(member) != "administrator" or not getattr(member, "can_delete_messages", False)
            or not getattr(member, "can_restrict_members", False)):
            return "Выдай боту права «Удалять сообщения» и «Блокировать участников»."
    except Exception:
        return "Не удалось проверить права бота. Нужны «Удалять сообщения» и «Блокировать участников»."
    return ""


async def _edit(c: CallbackQuery, text: str, markup) -> None:
    try:
        await c.message.edit_text(text, reply_markup=markup, parse_mode="HTML",
                                  link_preview_options=LinkPreviewOptions(is_disabled=True))
    except TelegramBadRequest as exc:
        if "message is not modified" not in str(exc.message).lower():
            await c.message.answer(text, reply_markup=markup, parse_mode="HTML",
                                   link_preview_options=LinkPreviewOptions(is_disabled=True))


@router.callback_query(F.data.startswith("gsw:"))
async def callback(c: CallbackQuery, state: FSMContext) -> None:
    if not c.from_user or not is_owner(c.from_user.id):
        await c.answer("Доступно только владельцу.", show_alert=True)
        return
    if not c.message or str(getattr(c.message.chat.type, "value", c.message.chat.type)) != "private":
        await c.answer("Открой раздел в личном чате с ботом.", show_alert=True)
        return
    parts = str(c.data or "").split(":")
    action = parts[1] if len(parts) > 1 else ""
    if action not in {"menu", "add", "remove", "cases", "case", "text", "ban", "day", "false_positive"} or (
        action != "add" and (len(parts) < 3 or not parts[2].isdigit())):
        await c.answer("Кнопка устарела.", show_alert=True)
        return
    await c.answer()
    await state.clear()
    if action in {"case", "text", "ban", "day", "false_positive"}:
        case_id = int(parts[2])
        if action not in {"case", "text"}:
            _changed, note = await decide(c.bot, case_id, action, c.from_user.id)
        else:
            note = ""
        case = await asyncio.to_thread(case_by_id, case_id)
        if case and action == "text":
            for start in range(0, len(case["message_text"]), 3000):
                await c.message.answer(case["message_text"][start:start + 3000], parse_mode=None,
                                       link_preview_options=LinkPreviewOptions(is_disabled=True))
            return
        if case:
            await _edit(c, (html.escape(note) + "\n\n" if note else "") + _case_text(case), _case_keyboard(case))
        else:
            await c.message.answer("Случай не найден.")
        return
    config = await asyncio.to_thread(get_config)
    if not config:
        await c.message.answer("Сначала подключи группу в разделе «Группа».")
        return
    group_id = int(config["chat_id"])
    if action == "add":
        await state.set_state(StopWordInput.words)
        await state.update_data(stopwords_group_id=group_id)
        await _edit(c, "<b>Добавить стоп-слова</b>\n\nПришли слова или фразы, каждое с новой строки. "
                    "Регистр не важен. Например:\n<code>продам аккаунт\nспам</code>\n\nПовторы пропускаются.",
                    InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text=BTN_CANCEL, callback_data="gsw:menu:0")]]))
        return
    page = int(parts[2]) if action in {"menu", "cases"} else 0
    if action == "remove":
        await asyncio.to_thread(remove_word, group_id, int(parts[2]), c.from_user.id)
        page = int(parts[3]) if len(parts) > 3 and parts[3].isdigit() else 0
    text, markup = await asyncio.to_thread(_page, group_id, page, cases=action == "cases")
    if action != "cases":
        if not config["enabled"]:
            text = "! Контроль группы отключён; сообщения не проверяются.\n\n" + text
        warning = await _rights_warning(c.bot, group_id)
        if warning:
            text = "! " + html.escape(warning) + "\n\n" + text
    await _edit(c, text, markup)


@router.message(StopWordInput.words, F.chat.type == "private")
async def enter_words(message: Message, state: FSMContext) -> None:
    if not message.from_user or not is_owner(message.from_user.id):
        return
    if not message.text or not normalize(message.text):
        await message.answer("Пришли стоп-слова текстом, по одному на строку.")
        return
    if message.text.strip() in {"Отмена", "/cancel"}:
        await state.clear()
        await message.answer("Добавление отменено.")
        return
    if message.text.strip().split("@", 1)[0] in {"/start", "/menu", "/help"}:
        await state.clear()
        await message.answer("Добавление отменено. Открой раздел «Стоп-слова», чтобы продолжить.")
        return
    config = await asyncio.to_thread(get_config)
    data = await state.get_data()
    if not config or int(config["chat_id"]) != data.get("stopwords_group_id"):
        await state.clear()
        await message.answer("Группа изменилась. Открой «Стоп-слова» заново.")
        return
    added, duplicates = await asyncio.to_thread(add_words, int(config["chat_id"]), message.text, message.from_user.id)
    await state.clear()
    text, markup = await asyncio.to_thread(_page, int(config["chat_id"]), 0)
    await message.answer(f"✓ Добавлено: {added} · повторов: {duplicates}\n\n" + text,
                         reply_markup=markup, parse_mode="HTML")


@router.edited_message(F.chat.type.in_({"group", "supergroup"}))
async def edited_group_message(message: Message) -> None:
    # Registration makes edited_message part of polling's allowed_updates.
    # Actual moderation happens in the outer update gate before any bot form.
    return
