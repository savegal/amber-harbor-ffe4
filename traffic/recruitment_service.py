"""Owner recruitment through Telegram Business, with a separate durable queue."""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import hashlib
import html
import json
import logging
from uuid import uuid4

from aiogram.exceptions import (
    TelegramAPIError, TelegramBadRequest, TelegramForbiddenError, TelegramNotFound, TelegramRetryAfter,
)
from aiogram.types import LinkPreviewOptions, Message
from sqlalchemy import delete, func, literal, or_, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from autoresponder_models import ReplyAccount, ReplyConnection, ReplyContact, ReplyDelivery, ReplyJob, ReplyOutgoing, ReplyProfile
from autoresponder_policy import blacklisted
from autoresponder_service import (
    AUTOMATION, Pacer, ReplyError, _connection_error_reason, _run_db, now, run_ingress_db, utc,
)
from config import CFG
from db import Worker, session
from group_stopwords import Matcher, normalize
from queue_polling import due, signal_due_queues, wait_for_work
from recruitment_answers import effective_keys, experience_answer
from recruitment_models import (
    STOP_WORDS, RecruitmentChat, RecruitmentConnection, RecruitmentInbox,
    RecruitmentNotice, RecruitmentSettings, RecruitmentSource, RecruitmentStopWord,
)


LOG = logging.getLogger(__name__)
_EXECUTOR = ThreadPoolExecutor(max_workers=1, thread_name_prefix="recruitment-db")
_ROUTE_EXECUTOR = ThreadPoolExecutor(max_workers=1, thread_name_prefix="recruitment-ingress")
PENDING = ("first_pending", "second_pending")
SENDING = ("first_sending", "second_sending")
CASES = {
    "off": "Ответы на набор выключены.",
    "no_history": "Истории сообщений на рабочих аккаунтах нет.",
    "no_reply": "Ранее писал на рабочий аккаунт, подтверждённого автоответа нет.",
    "source": "Автоответ был, но подходящий траффер сейчас не выбран.",
    "blacklist": "Собеседник в общем чёрном списке.",
    "manual": "Ты написал собеседнику вручную.",
    "access": "Подключение, права или настройки ответов изменились.",
    "expired": "Окно отправки Telegram истекло.",
    "unreachable": "Личка недоступна для ответа.",
    "failed": "Telegram отклонил отправку.",
    "unknown": "Результат отправки неизвестен. Проверь личный чат.",
    "inbox_failed": "Входящее сообщение не удалось обработать после повторных попыток.",
}
_REOPENABLE = frozenset(CASES[key] for key in ("off", "access", "no_history", "no_reply", "source"))
_UNREACHABLE_PEER_ERRORS = frozenset({
    "business_peer_invalid", "business_peer_usage_missing", "peer_id_invalid",
    "chat_write_forbidden", "chat_send_plain_forbidden", "chat_restricted",
    "user_is_blocked", "you_blocked_user", "input_user_deactivated", "privacy_premium_required",
    "chat not found", "private chat not found", "bot was blocked by the user", "user is deactivated",
})


class RecruitmentSetupRequired(ReplyError):
    pass


def owner_id() -> int | None:
    admins = CFG.ADMIN_IDS
    configured = CFG.RECRUITMENT_OWNER_ID
    if configured:
        return configured if configured in admins else None
    return admins[0] if len(admins) == 1 else None


async def run_db(function, *args, **kwargs):
    return await _run_db(_EXECUTOR, function, args, kwargs)


async def run_ingress(function, *args, **kwargs):
    return await _run_db(_ROUTE_EXECUTOR, function, args, kwargs)


def _require_owner(actor) -> int:
    if actor is None or actor != owner_id():
        raise ReplyError("Раздел доступен только владельцу набора.")
    return actor


def _insert_once(s, model, values):
    insert = pg_insert if s.get_bind().dialect.name == "postgresql" else sqlite_insert
    stmt = insert(model).values(**values).on_conflict_do_nothing().returning(literal(1))
    return s.execute(stmt).scalar_one_or_none() is not None


@contextmanager
def _write_session():
    with session() as s, s.begin():
        if s.get_bind().dialect.name == "sqlite":
            s.connection().exec_driver_sql("BEGIN IMMEDIATE")
        yield s


def _settings(s, actor, *, create=True):
    settings = s.get(RecruitmentSettings, actor, with_for_update=True)
    if settings is None and create:
        if _insert_once(s, RecruitmentSettings, {"owner_id": actor}):
            s.add_all(RecruitmentStopWord(owner_id=actor, key=normalize(word), label=word)
                      for word in STOP_WORDS)
        settings = s.get(RecruitmentSettings, actor, with_for_update=True)
    return settings


def _connection(s, settings):
    return s.get(RecruitmentConnection, settings.connection_id) if settings.connection_id else None


def _activation_issue(settings, connection):
    if connection is None or not connection.enabled:
        return "Подключи бота в Telegram → Настройки → Автоматизация чатов."
    if not connection.can_reply:
        return "Разреши боту отвечать от твоего имени в настройках автоматизации."
    if not settings.confirmed_at:
        return "Убедись, что в Telegram выбраны только новые чаты, и подтверди выбор здесь."
    return None


def _scope_token(connection):
    return hashlib.sha256(f"{connection.id}:{connection.revision}".encode()).hexdigest()[:24]


def _cancel_pending(s, settings):
    # The first reply still needs an alert. Invalidate its generation and let
    # the queue report the cancellation even if the switch is turned on again.
    settings.generation += 1
    s.execute(update(RecruitmentChat).where(
        RecruitmentChat.owner_id == settings.owner_id,
        RecruitmentChat.status == "first_pending",
    ).values(due_at=now()))
    s.execute(update(RecruitmentChat).where(
        RecruitmentChat.owner_id == settings.owner_id,
        RecruitmentChat.status.in_(("wait_second", "second_pending")),
    ).values(status="done", due_at=None, reason=CASES["access"], changed_at=now(), second_input=None))


def _notice(s, connection, key, text, *, urgent=False):
    _insert_once(s, RecruitmentNotice, {
        "id": hashlib.sha256(key.encode()).hexdigest(), "owner_id": connection.owner_id,
        "chat_id": connection.owner_chat_id, "text": text, "available_at": now(), "urgent": urgent,
    })


def _traffic_worker():
    has_profile = (
        select(ReplyProfile.worker_id)
        .where(ReplyProfile.worker_id == Worker.id)
        .correlate(Worker)
        .exists()
    )
    return or_(Worker.tg_id.not_in(CFG.ADMIN_IDS), has_profile)


def _eligible_traffer():
    return (
        _traffic_worker(),
        Worker.is_approved.is_(True),
        Worker.is_blocked.is_(False),
    )


def _source_allowed(actor):
    return ~select(RecruitmentSource.worker_id).where(
        RecruitmentSource.owner_id == actor, RecruitmentSource.worker_id == Worker.id,
        RecruitmentSource.excluded.is_(True),
    ).correlate(Worker).exists()


def _source_connected():
    return (select(ReplyProfile.worker_id)
            .join(ReplyAccount, ReplyAccount.tg_id == ReplyProfile.active_account_id)
            .join(ReplyConnection, ReplyConnection.id == ReplyAccount.active_connection_id)
            .where(ReplyProfile.worker_id == Worker.id, ReplyAccount.worker_id == Worker.id,
                   ReplyConnection.account_id == ReplyAccount.tg_id,
                   ReplyConnection.enabled.is_(True), ReplyConnection.can_reply.is_(True))
            .correlate(Worker).exists())


def _source(s, actor, chat, *, selected):
    # A completed job and its final successful delivery are the evidence.
    # A separately sent link is part of the first autosend in plain-link mode.
    delivered_at = func.coalesce(
        ReplyOutgoing.telegram_date, ReplyOutgoing.finished_at, ReplyDelivery.created_at
    )
    cutoff = chat.first_incoming_at
    query = (
        select(ReplyJob.worker_id, Worker.display_name, ReplyJob.account_id,
               ReplyAccount.username, ReplyAccount.name)
        .select_from(ReplyJob)
        .join(ReplyDelivery, ReplyDelivery.job_id == ReplyJob.id)
        .outerjoin(ReplyOutgoing, ReplyOutgoing.id == ReplyDelivery.id)
        .join(Worker, Worker.id == ReplyJob.worker_id)
        .join(ReplyAccount, ReplyAccount.tg_id == ReplyJob.account_id)
        .where(ReplyJob.peer_id == chat.peer_id, ReplyJob.status == "sent",
               ReplyDelivery.status == "sent",
               ReplyDelivery.part.in_(("button", "url")),
               delivered_at <= cutoff)
        .order_by(delivered_at.desc(), ReplyOutgoing.finished_at.desc().nulls_last(),
                  ReplyDelivery.created_at.desc(), ReplyDelivery.id.desc()).limit(1)
    )
    if selected:
        query = query.where(*_eligible_traffer(), _source_allowed(actor))
    return s.execute(query).first()


def _remember_source(chat, source):
    if source:
        worker_id, worker_name, account_id, username, name = source
        chat.source_worker_id, chat.source_worker = worker_id, worker_name
        chat.source_account_id = account_id
        chat.source_account = f"@{username}" if username else name


def _describe_source(chat):
    if chat.source_account_id is None:
        return ""
    worker = html.escape(chat.source_worker or f"ID {chat.source_worker_id}")
    account = html.escape(chat.source_account or "Рабочий аккаунт")
    return f"\nТраффер: {worker}\nАккаунт: {account} · <code>{chat.source_account_id}</code>"


def _state(chat, status, reason=""):
    chat.status, chat.reason, chat.changed_at = status, reason, now()


def _chat_inbox(chat):
    return (
        RecruitmentInbox.owner_id == chat.owner_id,
        RecruitmentInbox.connection_id == chat.connection_id,
        RecruitmentInbox.peer_id == chat.peer_id,
    )


def _pending_event(chat):
    return select(RecruitmentInbox.id).where(
        *_chat_inbox(chat), RecruitmentInbox.status.in_(("queued", "processing")),
    ).exists()


def _clear_screened(s, chat):
    s.execute(update(RecruitmentInbox).where(*_chat_inbox(chat), RecruitmentInbox.status == "screened")
              .values(status="done", payload=""))


def _wake_chat_inbox(s, chat):
    s.execute(update(RecruitmentInbox).where(*_chat_inbox(chat), RecruitmentInbox.status == "queued")
              .values(available_at=now()))


def _chat_notice(s, connection, key, peer, name, username, reason, *, heading, source=""):
    label = html.escape(name or "Без имени")
    handle = f" · @{html.escape(username)}" if username else ""
    banned = blacklisted(s, peer, username, remember=False)
    blacklist = "<b>В ЧЁРНОМ СПИСКЕ</b>" if banned else "В общем чёрном списке: нет"
    text = (
        f"🔔 <b>Набор в команду · {heading}</b>\n\n"
        f"{label}{handle} · <code>{peer}</code>\n"
        f"{blacklist}\n{html.escape(reason)}{source}"
    )
    _notice(s, connection, key, text)


def _suppress(s, settings, connection, chat, reason):
    if reason == CASES["manual"] and chat.status == "silent" and chat.reason.startswith("Стоп-слово:"):
        return
    if chat.status in ("first_pending", "first_sending"):
        _clear_screened(s, chat)
    _state(chat, "done" if chat.first_message_id is not None else "silent", reason)
    chat.due_at, chat.second_input = None, None
    second = chat.first_message_id is not None
    delivery_issue = reason in (CASES["failed"], CASES["unknown"])
    if (connection and chat.first_incoming_at is not None
            and reason != CASES["unreachable"] and (not second or delivery_issue)):
        if chat.source_account_id is None:
            _remember_source(chat, _source(s, settings.owner_id, chat, selected=False))
        key = f"chat:{settings.owner_id}:{chat.peer_id}"
        if delivery_issue:
            key += f":delivery:{chat.first_message_id or 0}"
        _chat_notice(
            s, connection, key, chat.peer_id, chat.name, chat.username, reason,
            heading="сбой второго ответа" if second else "чат без автоответа",
            source=_describe_source(chat),
        )


def _in_confirmed_scope(settings, event, data):
    confirmed = utc(settings.confirmed_at) if settings.confirmed_at else None
    return bool(confirmed and utc(event.received_at) >= confirmed
                and data["date"] >= confirmed.replace(microsecond=0).timestamp())


def _experience(settings, body):
    return experience_answer(settings.yes_keys, settings.no_keys, body)


def _reply_for(settings, chat, first):
    if first:
        return settings.first_text, None
    if settings.second_enabled:
        choice, no_experience, _ = _experience(settings, chat.second_input or "")
        if choice == "yes":
            return settings.yes_text, "yes"
        if choice == "no":
            return settings.no_text, "no" if no_experience else "unclear"
    return None, None


def _parse_words(text):
    words = {}
    for line in text.splitlines():
        label = line.strip()
        key = normalize(label)
        if key:
            if max(len(label), len(key)) > 160:
                raise ReplyError("Каждое слово или фраза должны занимать до 160 символов.")
            words.setdefault(key, label)
    if not words:
        raise ReplyError("Введи хотя бы одно слово или фразу отдельной строкой.")
    return words


class RecruitmentRepository:
    def __init__(self):
        self._stop_cache = None

    def _stop_match(self, s, settings, body):
        stamp = settings.owner_id, settings.words_revision
        if self._stop_cache is None or self._stop_cache[0] != stamp:
            rows = s.execute(select(RecruitmentStopWord.key, RecruitmentStopWord.label)
                             .where(RecruitmentStopWord.owner_id == settings.owner_id)).all()
            self._stop_cache = stamp, Matcher(rows)
        return self._stop_cache[1].match(body)

    def panel(self, actor):
        with _write_session() as s:
            settings = _settings(s, _require_owner(actor))
            connection = _connection(s, settings)
            count, connected = s.execute(
                select(func.count().filter(_source_allowed(actor)), func.count()).select_from(Worker)
                .where(*_eligible_traffer(), _source_connected())
            ).one()
            return {
                "connected": bool(connection and connection.enabled),
                "can_reply": bool(connection and connection.can_reply),
                "manual_seen": bool(connection and connection.manual_seen),
                "activation_issue": _activation_issue(settings, connection),
                "scope_token": _scope_token(connection) if connection else None,
                "confirmed": bool(settings.confirmed_at), "enabled": settings.enabled,
                "delay": settings.delay_seconds, "sources": count, "sources_connected": connected,
                "first_text": settings.first_text, "yes_text": settings.yes_text,
                "no_text": settings.no_text, "yes_keys": effective_keys(settings.yes_keys, positive=True),
                "no_keys": effective_keys(settings.no_keys, positive=False), "second_enabled": settings.second_enabled,
            }

    def change(self, actor, field, value):
        with _write_session() as s:
            settings = _settings(s, _require_owner(actor))
            if field == "confirm":
                connection = _connection(s, settings)
                if not (connection and connection.enabled):
                    raise ReplyError("Сначала подключи бота в «Автоматизации чатов».")
                if value != _scope_token(connection):
                    raise ReplyError("Подключение изменилось. Обнови экран перед подтверждением.")
                if settings.confirmed_at is None:
                    settings.confirmed_at = now()
            elif field == "enabled":
                if value and (issue := _activation_issue(settings, _connection(s, settings))):
                    raise RecruitmentSetupRequired(issue)
                if settings.enabled and not value:
                    _cancel_pending(s, settings)
                settings.enabled = bool(value)
            elif field == "delay_seconds":
                if not isinstance(value, int) or not 0 <= value <= 3600:
                    raise ReplyError("Задержка должна быть от 0 до 3600 секунд.")
                settings.delay_seconds = value
            elif field == "second_enabled":
                if settings.second_enabled and not value:
                    s.execute(update(RecruitmentChat).where(
                        RecruitmentChat.owner_id == actor, RecruitmentChat.status == "second_pending",
                    ).values(status="wait_second", due_at=None, second_input=None, changed_at=now()))
                settings.second_enabled = bool(value)
            elif field in ("first_text", "yes_text", "no_text"):
                value = value.strip()
                if not value or len(value.encode("utf-16-le")) // 2 > 4096:
                    raise ReplyError("Нужен текст длиной от 1 до 4096 символов.")
                setattr(settings, field, value)
            elif field in ("yes_keys", "no_keys"):
                setattr(settings, field, "\n".join(_parse_words(value)))
            else:
                raise ReplyError("Неизвестная настройка.")

    def sources(self, actor, page, query="", *, connected_only=True):
        _require_owner(actor)
        with session() as s:
            selected, connected = _source_allowed(actor), _source_connected()
            stmt = (select(Worker.id, Worker.tg_id, Worker.display_name, Worker.username,
                           selected.label("enabled"), connected.label("connected"))
                    .where(*_eligible_traffer()).order_by(selected.desc(), Worker.display_name, Worker.id))
            if connected_only:
                stmt = stmt.where(connected)
            query = normalize(query.strip().lstrip("@"))
            if not query:
                return _page(s, stmt, page)
            telegram_id = int(query) if query.isdecimal() and len(query) <= 16 else None
            # SQLite and PostgreSQL with the C locale fold ASCII only in SQL.
            rows = [row for row in s.execute(stmt).mappings()
                    if row["tg_id"] == telegram_id or query in normalize(row["display_name"] or "")
                    or query in normalize(row["username"] or "")]
            page = _page_number(page, len(rows))
            return rows[page * PAGE_SIZE:(page + 1) * PAGE_SIZE], page, len(rows)

    def set_source(self, actor, worker_id, enabled):
        with _write_session() as s:
            _settings(s, _require_owner(actor))
            worker = s.get(Worker, worker_id)
            has_profile = s.get(ReplyProfile, worker_id) is not None
            if (
                not worker
                or (worker.tg_id in CFG.ADMIN_IDS and not has_profile)
                or not worker.is_approved
                or worker.is_blocked
            ):
                raise ReplyError("Траффер недоступен.")
            key = (actor, worker_id)
            current = s.get(RecruitmentSource, key)
            if enabled:
                if current is not None:
                    s.delete(current)
            elif current is None:
                s.add(RecruitmentSource(owner_id=actor, worker_id=worker_id, excluded=True))
            else:
                current.excluded = True

    def words(self, actor, page):
        _require_owner(actor)
        with session() as s:
            stmt = (select(RecruitmentStopWord.key, RecruitmentStopWord.label)
                    .where(RecruitmentStopWord.owner_id == actor).order_by(RecruitmentStopWord.key))
            return _page(s, stmt, page)

    def add_words(self, actor, body):
        words = _parse_words(body)
        with _write_session() as s:
            settings = _settings(s, _require_owner(actor))
            s.flush()
            added = sum(_insert_once(s, RecruitmentStopWord, {"owner_id": actor, "key": key, "label": label})
                        for key, label in words.items())
            if added:
                settings.words_revision += 1
            return added

    def remove_word(self, actor, ref):
        with _write_session() as s:
            settings = _settings(s, _require_owner(actor))
            for word in s.scalars(select(RecruitmentStopWord).where(RecruitmentStopWord.owner_id == actor)):
                if word_ref(word.key) == ref:
                    s.delete(word)
                    settings.words_revision += 1
                    return
            raise ReplyError("Стоп-слово уже удалено.")

    def history(self, actor, page):
        _require_owner(actor)
        with _write_session() as s:
            for chat in s.scalars(select(RecruitmentChat).where(
                RecruitmentChat.owner_id == actor,
                RecruitmentChat.first_incoming_at.is_not(None),
                RecruitmentChat.source_account_id.is_(None),
            )):
                source = _source(s, actor, chat, selected=False)
                if source:
                    _remember_source(chat, source)
            stmt = (
                select(
                    RecruitmentChat.name, RecruitmentChat.username, RecruitmentChat.peer_id,
                    RecruitmentChat.status, RecruitmentChat.reason,
                    RecruitmentChat.source_worker_id,
                    func.coalesce(Worker.display_name, RecruitmentChat.source_worker).label("source_worker"),
                    Worker.username.label("source_worker_username"),
                    RecruitmentChat.source_account, RecruitmentChat.source_account_id,
                    RecruitmentChat.changed_at,
                )
                .select_from(RecruitmentChat)
                .outerjoin(Worker, Worker.id == RecruitmentChat.source_worker_id)
                .where(RecruitmentChat.owner_id == actor, RecruitmentChat.first_incoming_at.is_not(None))
            )
            return _page(s, stmt.order_by(RecruitmentChat.changed_at.desc(), RecruitmentChat.peer_id.desc()), page)

    def route(self, actor, connection_id):
        with session() as s:
            account_id = s.scalar(select(ReplyConnection.account_id).where(ReplyConnection.id == connection_id))
            if account_id is not None and account_id != actor:
                return "traffic"
            connection = s.get(RecruitmentConnection, connection_id)
            if connection and connection.owner_id == actor:
                return "owner"
            return None

    def connection_for_refresh(self, actor):
        _require_owner(actor)
        with session() as s:
            settings = s.get(RecruitmentSettings, actor)
            connection = _connection(s, settings) if settings else None
            if connection:
                return connection.id, connection.revision
            legacy_id = s.scalar(select(ReplyConnection.id).where(
                ReplyConnection.account_id == actor, ReplyConnection.enabled.is_(True),
            ).order_by(ReplyConnection.created_at.desc(), ReplyConnection.update_id.desc()).limit(1))
            return legacy_id, None

    def reconcile_connection(self, actor, connection_id, revision, *, enabled, can_reply):
        with _write_session() as s:
            settings = _settings(s, _require_owner(actor), create=False)
            connection = _connection(s, settings) if settings else None
            if (not connection or connection.id != connection_id or connection.revision != revision
                    or (connection.enabled, connection.can_reply) == (enabled, can_reply)):
                return
            connection.enabled, connection.can_reply = enabled, can_reply
            connection.manual_seen = False
            connection.revision += 1
            if not (enabled and can_reply):
                self._connection_lost(s, settings, connection)
            else:
                settings.enabled, settings.confirmed_at = False, None
                _cancel_pending(s, settings)

    def observe_connection(self, event, update_id=0, *, only_if_missing=False):
        actor = _require_owner(event.user.id)
        with _write_session() as s:
            settings = _settings(s, actor)
            if only_if_missing and settings.connection_id:
                return
            connection = s.get(RecruitmentConnection, event.id)
            if connection and (connection.owner_id != actor or not update_id or connection.update_id >= update_id):
                return
            current = _connection(s, settings)
            rights = getattr(event, "rights", None)
            can_reply = bool(getattr(rights, "can_reply", False))
            was_available = bool(connection and connection.enabled and connection.can_reply)
            can_activate = connection is None or not connection.enabled
            if connection is None:
                connection = RecruitmentConnection(
                    id=event.id, owner_id=actor, created_at=event.date, owner_chat_id=event.user_chat_id,
                    enabled=event.is_enabled, can_reply=can_reply, update_id=update_id, revision=0,
                )
                s.add(connection)
            else:
                connection.owner_chat_id = event.user_chat_id
                connection.enabled, connection.can_reply = event.is_enabled, can_reply
                connection.manual_seen = False
                connection.update_id = update_id
                connection.revision += 1
            if current is None or (
                current.id != connection.id and connection.enabled and can_activate
                and (utc(connection.created_at), connection.update_id) > (utc(current.created_at), current.update_id)
            ):
                settings.connection_id = connection.id
                if current is not None:
                    if settings.confirmed_at:
                        _notice(s, connection, f"replaced:{actor}:{connection.id}",
                                "⚠️ <b>Набор в команду</b>\nПодключение обновилось. Проверь новые чаты и включи ответы в разделе.",
                                urgent=True)
                    settings.enabled, settings.confirmed_at = False, None
                    _cancel_pending(s, settings)
            elif current.id == connection.id and was_available and not (event.is_enabled and can_reply):
                self._connection_lost(s, settings, connection)
            elif current.id == connection.id and settings.confirmed_at:
                # The Bot API does not expose the recipient scope. A newer
                # settings update can include a change from new to old chats.
                _notice(s, connection, f"scope:{event.id}:{connection.revision}",
                        "⚠️ <b>Набор в команду</b>\nTelegram обновил настройки подключения. "
                        "Подтверди «Только новые чаты» и включи ответы заново.", urgent=True)
                settings.enabled, settings.confirmed_at = False, None
                _cancel_pending(s, settings)

    def _connection_lost(self, s, settings, connection):
        settings.enabled = False
        connection.manual_seen = False
        _cancel_pending(s, settings)
        if settings.confirmed_at:
            _notice(s, connection, f"loss:{connection.id}:{connection.revision}",
                    "⚠️ <b>Набор в команду · ответы остановлены</b>\n"
                    "Telegram отключил подключение или право ответа. Проверь «Автоматизацию чатов».",
                    urgent=True)
        # Chats cancelled by this failure still use the last confirmation to
        # report what happened. A separate connection requires confirmation.

    def report_connection_loss(self, actor, connection_id, revision, *, invalid=False):
        with _write_session() as s:
            settings = _settings(s, _require_owner(actor), create=False)
            connection = _connection(s, settings) if settings else None
            if (connection and connection.id == connection_id and connection.revision == revision
                    and (connection.can_reply or (invalid and connection.enabled))):
                was_available = connection.enabled and connection.can_reply
                connection.can_reply = False
                if invalid:
                    connection.enabled = False
                connection.revision += 1
                if was_available:
                    self._connection_lost(s, settings, connection)

    def capture(self, actor, message, update_id, *, edited=False, resolved=True):
        actor = _require_owner(actor)
        suffix = f":edit:{update_id}" if edited else ""
        key = f"{message.business_connection_id}:{message.chat.id}:{message.message_id}{suffix}"
        stamp = now()
        with _write_session() as s:
            # Serialize inbox insertion with the due-send check. Contact
            # attribution and phrase matching run in the background.
            settings = _settings(s, actor, create=False)
            if resolved:
                data = _message_data(message)
                data["admission_generation"] = settings.generation if settings and settings.enabled else None
                if data["sender"] == actor:
                    connection = s.get(RecruitmentConnection, message.business_connection_id)
                    data["connection_revision"] = connection.revision if connection else None
                payload = json.dumps(data, ensure_ascii=False)
            else:
                payload = message.model_dump_json(exclude_none=True, exclude_unset=True)
            inserted = _insert_once(s, RecruitmentInbox, {
                "id": key, "owner_id": actor, "connection_id": message.business_connection_id,
                "peer_id": message.chat.id, "update_id": update_id, "payload": payload,
                "received_at": stamp, "available_at": stamp, "edited": edited, "resolved": resolved,
            })
            if (inserted and resolved and not edited and settings
                    and settings.connection_id == message.business_connection_id
                    and message.from_user.id == message.chat.id):
                from recruitment_funnel import remember_progress_tx

                remember_progress_tx(s, actor, message.chat.id, "owner_incoming_at", message.date, update_id=update_id)
            return inserted

    def capture_deletion(self, actor, connection_id, peer, deleted_ids, update_id):
        with _write_session() as s:
            settings = _settings(s, actor, create=False)
            connection = s.get(RecruitmentConnection, connection_id)
            if not settings or not connection or connection.owner_id != actor:
                return
            chat = s.get(RecruitmentChat, (actor, peer))
            tracked = chat and (chat.first_message_id is not None or chat.status in SENDING
                                or chat.last_incoming_message_id in deleted_ids)
            if not tracked:
                queued = select(RecruitmentInbox.id).where(
                    RecruitmentInbox.owner_id == actor,
                    RecruitmentInbox.connection_id == connection_id,
                    RecruitmentInbox.peer_id == peer,
                    RecruitmentInbox.status.in_(("queued", "processing")),
                ).exists()
                if not s.scalar(select(queued)):
                    return
            stamp = now()
            _insert_once(s, RecruitmentInbox, {
                "id": f"{connection_id}:{peer}:delete:{update_id}", "owner_id": actor,
                "connection_id": connection_id, "peer_id": peer, "update_id": update_id,
                "payload": json.dumps({"deleted_ids": deleted_ids}),
                "received_at": stamp, "available_at": stamp, "resolved": True,
            })

    def claim_inbox(self, actor, *, lookup=None):
        with _write_session() as s:
            query = select(RecruitmentInbox).where(
                RecruitmentInbox.owner_id == actor, RecruitmentInbox.status == "queued",
                RecruitmentInbox.available_at <= now(),
            )
            if lookup is not None:
                known = or_(RecruitmentInbox.resolved.is_(True), select(RecruitmentConnection.id).where(
                    RecruitmentConnection.id == RecruitmentInbox.connection_id,
                    RecruitmentConnection.owner_id == actor,
                ).exists())
                query = query.where(~known if lookup else known)
            event = s.scalar(query.order_by(RecruitmentInbox.received_at, RecruitmentInbox.update_id)
                .limit(1).with_for_update(skip_locked=True))
            if event is None:
                return None
            event.status = "processing"
            return event.id

    def apply_event(self, actor, event_id):
        with _write_session() as s:
            settings = _settings(s, actor, create=False)
            event = s.get(RecruitmentInbox, event_id)
            if event is None or event.owner_id != actor or event.status != "processing":
                return None
            connection = s.get(RecruitmentConnection, event.connection_id)
            if not event.resolved and (connection is None or connection.owner_id != actor):
                return event.payload, event.edited, event.update_id
            if settings and connection and connection.owner_id == actor:
                data = (json.loads(event.payload) if event.resolved else
                        _message_data(Message.model_validate_json(event.payload)))
                applied = True
                if "deleted_ids" in data:
                    applied = self._apply_deletion(s, settings, connection, event.peer_id, data["deleted_ids"])
                elif settings.connection_id == event.connection_id:
                    if not event.resolved and not event.edited and data["sender"] == event.peer_id:
                        from recruitment_funnel import remember_progress_tx

                        remember_progress_tx(
                            s, actor, event.peer_id, "owner_incoming_at",
                            datetime.fromtimestamp(data["date"], timezone.utc), update_id=event.update_id,
                        )
                    applied = self._apply_owner_event(s, settings, connection, event, data)
                if not applied:
                    event.status, event.available_at = "queued", now() + timedelta(seconds=1)
                    return None
            if event.status != "screened":
                event.status, event.payload = "done", ""
            return None

    def _apply_deletion(self, s, settings, connection, peer, deleted_ids):
        chat = s.get(RecruitmentChat, (settings.owner_id, peer))
        if not chat or connection.id not in (chat.connection_id, settings.connection_id):
            return True
        if chat.status in SENDING:
            return False  # The acknowledgement can still supply a deleted outgoing ID.
        deleted = set(deleted_ids)
        if chat.last_incoming_message_id in deleted:
            chat.last_incoming_message_id = None
        if not deleted.intersection((chat.first_message_id, chat.second_trigger_id, chat.second_message_id)):
            return True
        chat.approval_veto = True
        if chat.first_message_id in deleted and chat.status in ("wait_second", "second_pending"):
            _suppress(s, settings, connection, chat, "Первое сообщение было удалено.")
        elif chat.second_trigger_id in deleted and chat.status == "second_pending":
            _state(chat, "wait_second")
            chat.due_at, chat.second_input, chat.second_trigger_id = None, None, None
        return True

    def _apply_owner_event(self, s, settings, connection, event, data):
        actor = settings.owner_id
        peer = event.peer_id
        manual = data["sender"] == actor
        if peer == actor or (not manual and data["sender"] != peer):
            return True
        if (manual and not event.edited and
                data.get("connection_revision", 0 if not event.resolved else None) == connection.revision):
            connection.manual_seen = True
        if not manual and not _in_confirmed_scope(settings, event, data):
            return True
        chat = s.get(RecruitmentChat, (actor, peer))
        if chat is None:
            if event.edited:
                return True
            chat = RecruitmentChat(owner_id=actor, peer_id=peer, connection_id=connection.id,
                                   generation=settings.generation, changed_at=now())
            s.add(chat)
            s.flush()
        if manual:
            if not event.edited:
                chat.manual = True
                if chat.status not in SENDING:
                    _suppress(s, settings, connection, chat, CASES["manual"])
            return True
        if chat.status == "first_sending":
            # The peer can answer before the HTTP acknowledgement is committed.
            return False
        incoming = datetime.fromtimestamp(data["date"], timezone.utc)
        if not event.edited and (
            not chat.last_incoming_at or (incoming, data["id"]) >= (
                utc(chat.last_incoming_at), chat.last_incoming_message_id or 0,
            )
        ):
            chat.last_incoming_at = incoming
            chat.last_incoming_message_id = data["id"]
            chat.name, chat.username = data["name"], data["username"]
        statement = "" if data.get("forwarded") else data.get("unquoted_body", data["body"])
        after_first = bool(chat.first_sent_at and
                           (incoming, data["id"]) > (utc(chat.first_sent_at), chat.first_message_id))
        choice = None
        if after_first:
            if self._stop_match(s, settings, data["body"]):
                chat.approval_veto = True
            trigger_id = chat.second_trigger_id
            if chat.second_result is None or chat.second_result == "no":
                choice, clear_no, review = _experience(settings, statement)
                edited_trigger = event.edited and trigger_id is not None and data["id"] == trigger_id
                if review or (edited_trigger and not clear_no):
                    chat.approval_veto = True
                if edited_trigger and chat.status in ("second_pending", "second_sending"):
                    chat.second_input = statement
        reply_to = data.get("reply_to")
        if (reply_to and reply_to["sender"] == actor
                and reply_to["id"] not in (chat.first_message_id, chat.second_message_id)):
            chat.manual = True
            if chat.first_incoming_at is not None:
                if chat.status not in SENDING:
                    _suppress(s, settings, connection, chat, CASES["manual"])
                return True
        if chat.first_incoming_at is None and not event.edited:
            chat.first_incoming_at = incoming
            from recruitment_funnel import remember_progress_tx

            remember_progress_tx(s, actor, peer, "owner_incoming_at", incoming, update_id=event.update_id)
            self._admit(s, settings, connection, chat, data, event.received_at)
        elif (
            chat.status == "silent" and chat.first_message_id is None and not chat.manual
            and chat.reason in _REOPENABLE
        ):
            if matched := self._stop_match(s, settings, data["body"]):
                _suppress(s, settings, connection, chat, f"Стоп-слово: {matched}")
            elif not event.edited and settings.enabled and _source(s, actor, chat, selected=True) is not None:
                chat.connection_id = connection.id
                self._admit(s, settings, connection, chat, data, event.received_at)
        elif chat.status == "first_pending":
            matched = self._stop_match(s, settings, data["body"])
            if matched:
                _suppress(s, settings, connection, chat, f"Стоп-слово: {matched}")
        elif chat.status == "wait_second" and settings.second_enabled and not event.edited and choice:
            _state(chat, "second_pending")
            chat.second_input = statement
            chat.second_trigger_id = data["id"]
            chat.due_at = now()
        if chat.status == "first_pending" and data["body"]:
            # Keep only the text needed to apply rules added during the delay.
            event.status, event.payload = "screened", normalize(data["body"]).replace("\x00", "")
        return True

    def _admit(self, s, settings, connection, chat, data, received_at):
        source = _source(s, settings.owner_id, chat, selected=True)
        _remember_source(chat, source)
        matched = self._stop_match(s, settings, data["body"])
        if chat.manual:
            reason = CASES["manual"]
        elif blacklisted(s, chat.peer_id, chat.username, remember=False):
            reason = CASES["blacklist"]
        elif matched:
            reason = f"Стоп-слово: {matched}"
        elif not connection.enabled or not connection.can_reply:
            reason = CASES["access"]
        elif not settings.enabled or _activation_issue(settings, connection):
            reason = CASES["off"]
        elif data.get("admission_generation") != settings.generation:
            reason = CASES["access"]
        elif not source:
            other = _source(s, settings.owner_id, chat, selected=False)
            if other:
                _remember_source(chat, other)
                reason = CASES["source"]
            else:
                cutoff = chat.first_incoming_at
                known = s.scalar(select(or_(
                    select(ReplyJob.id).where(
                        ReplyJob.peer_id == chat.peer_id, ReplyJob.created_at <= cutoff,
                    ).exists(),
                    select(ReplyContact.peer_id).where(
                        ReplyContact.peer_id == chat.peer_id,
                        ReplyContact.incoming_at <= cutoff,
                        ReplyContact.account_id.in_(select(ReplyConnection.account_id)),
                    ).exists(),
                )))
                reason = CASES["no_reply" if known else "no_history"]
        else:
            _state(chat, "first_pending")
            # Anchor the delay once. Later messages can cancel this reply.
            chat.due_at = utc(received_at) + timedelta(seconds=settings.delay_seconds)
            chat.generation = settings.generation
            return
        _suppress(s, settings, connection, chat, reason)

    def complete_inbox(self, event_id, *, retry=False):
        with _write_session() as s:
            event = s.get(RecruitmentInbox, event_id)
            if not event or event.status != "processing":
                return
            if retry and event.attempts < 8:
                event.attempts += 1
                event.status, event.available_at = "queued", now() + timedelta(seconds=min(60, 2**event.attempts))
            else:
                if retry:
                    self._report_inbox_failure(s, event)
                event.status, event.payload = ("failed" if retry else "done"), ""

    def _report_inbox_failure(self, s, event):
        LOG.warning("[recruitment] Inbox processing exhausted retries (resolved=%s)", event.resolved)
        if event.edited:
            return
        settings = _settings(s, event.owner_id, create=False)
        connection = _connection(s, settings) if settings else None
        if (not connection or connection.id != event.connection_id
                or connection.owner_id != event.owner_id):
            return
        try:
            if event.resolved:
                data = json.loads(event.payload)
            else:
                message = Message.model_validate_json(event.payload)
                sender = message.from_user
                if not sender or sender.is_bot or message.sender_business_bot is not None:
                    return
                data = {"sender": sender.id, "name": sender.full_name,
                        "username": sender.username, "date": message.date.timestamp()}
        except ValueError:
            return
        if (not isinstance(data, dict) or data.get("sender") != event.peer_id
                or not isinstance(data.get("date"), (float, int)) or event.peer_id == event.owner_id
                or not _in_confirmed_scope(settings, event, data)):
            return
        chat = s.get(RecruitmentChat, (event.owner_id, event.peer_id))
        _chat_notice(
            s, connection, f"inbox:{event.owner_id}:{event.peer_id}:{connection.id}:{connection.revision}",
            event.peer_id, data.get("name"), data.get("username"), CASES["inbox_failed"],
            heading="сбой обработки сообщения", source=_describe_source(chat) if chat else "",
        )

    def begin_send(self, actor):
        with _write_session() as s:
            settings = _settings(s, actor, create=False)
            if not settings:
                return None
            chat = s.scalar(select(RecruitmentChat).where(
                RecruitmentChat.owner_id == actor, RecruitmentChat.status.in_(PENDING),
                RecruitmentChat.due_at <= now(), ~_pending_event(RecruitmentChat),
            ).order_by(RecruitmentChat.due_at, RecruitmentChat.peer_id).limit(1)
                .with_for_update(skip_locked=True))
            if chat is None:
                return None
            connection = _connection(s, settings)
            first = chat.status == "first_pending"
            reason = self._send_block(s, settings, connection, chat, first)
            if reason:
                _suppress(s, settings, connection, chat, reason)
                return {}
            text, experience = _reply_for(settings, chat, first)
            if text is None:
                _state(chat, "wait_second")
                chat.due_at, chat.second_input = None, None
                return {}
            _state(chat, "first_sending" if first else "second_sending")
            chat.send_token = uuid4().hex
            return {
                "owner_id": actor, "peer": chat.peer_id, "first": first,
                "connection": connection.id, "connection_revision": connection.revision,
                "read_message_id": chat.last_incoming_message_id or chat.second_trigger_id,
                "token": chat.send_token, "text": text, "experience": experience,
            }

    def _send_block(self, s, settings, connection, chat, first):
        if chat.manual:
            return CASES["manual"]
        if (
            not settings.enabled or _activation_issue(settings, connection)
            or chat.connection_id != settings.connection_id or chat.generation != settings.generation
        ):
            return CASES["access"]
        if blacklisted(s, chat.peer_id, chat.username, remember=False):
            return CASES["blacklist"]
        if not chat.last_incoming_at or utc(chat.last_incoming_at) <= now() - timedelta(hours=24):
            return CASES["expired"]
        if first:
            bodies = s.scalars(select(RecruitmentInbox.payload).where(
                *_chat_inbox(chat), RecruitmentInbox.status == "screened",
            ).order_by(RecruitmentInbox.received_at, RecruitmentInbox.update_id))
            for body in bodies:
                if matched := self._stop_match(s, settings, body):
                    return f"Стоп-слово: {matched}"
        source = _source(s, settings.owner_id, chat, selected=True)
        if source is None:
            return CASES["source"]
        if first:
            _remember_source(chat, source)
        return None

    def authorize_send(self, request):
        actor, first = request["owner_id"], request["first"]
        with _write_session() as s:
            settings = _settings(s, actor, create=False)
            chat = s.get(RecruitmentChat, (actor, request["peer"]))
            if not settings or not chat or chat.send_token != request["token"] or chat.status not in SENDING:
                return None
            connection = _connection(s, settings)
            if s.scalar(select(_pending_event(chat))):
                chat.send_token = None
                _state(chat, "first_pending" if first else "second_pending")
                if first:
                    _wake_chat_inbox(s, chat)
                return None
            reason = self._send_block(s, settings, connection, chat, first)
            if reason:
                chat.send_token = None
                _suppress(s, settings, connection, chat, reason)
                return None
            text, experience = _reply_for(settings, chat, first)
            if text is None:
                chat.send_token = None
                _state(chat, "wait_second")
                chat.due_at, chat.second_input = None, None
                return None
            request["experience"] = experience
            return text

    def finish_send(self, request, result, *, sent=None, delay=0, lost=False, invalid=False):
        actor = request["owner_id"]
        with _write_session() as s:
            settings = _settings(s, actor, create=False)
            chat = s.get(RecruitmentChat, (actor, request["peer"]))
            if not settings or not chat or chat.send_token != request["token"] or chat.status not in SENDING:
                return
            connection = _connection(s, settings)
            if (
                lost and connection and connection.id == request["connection"]
                and connection.revision == request["connection_revision"]
                and connection.enabled and connection.can_reply
            ):
                connection.can_reply = False
                if invalid:
                    connection.enabled = False
                connection.revision += 1
                self._connection_lost(s, settings, connection)
            chat.send_token = None
            valid = bool(settings.enabled and chat.generation == settings.generation and not chat.manual)
            if request["first"]:
                _wake_chat_inbox(s, chat)
            if result == "sent":
                if request["first"]:
                    _clear_screened(s, chat)
                    chat.first_message_id, chat.first_sent_at = sent.message_id, sent.date
                    _state(chat, "wait_second" if valid else "done", CASES["manual"] if chat.manual else "")
                else:
                    chat.second_message_id = sent.message_id
                    if valid and settings.second_enabled:
                        chat.second_result = request.get("experience")
                    _state(chat, "done", CASES["manual"] if chat.manual else "")
                chat.due_at, chat.second_input = None, None
            elif result == "retry" and valid:
                _state(chat, "first_pending" if request["first"] else "second_pending")
                chat.due_at = now() + timedelta(seconds=max(1, delay))
            else:
                reason = CASES["manual"] if chat.manual else CASES["access" if lost or result == "retry" else result]
                _suppress(s, settings, connection, chat, reason)

    def claim_notice(self, actor):
        with _write_session() as s:
            notice = s.scalar(select(RecruitmentNotice).where(
                RecruitmentNotice.owner_id == actor, RecruitmentNotice.status == "queued",
                RecruitmentNotice.available_at <= now(),
            ).order_by(RecruitmentNotice.urgent.desc(), RecruitmentNotice.available_at, RecruitmentNotice.id)
                .limit(1).with_for_update(skip_locked=True))
            if notice is None:
                return None
            notice.status = "processing"
            return notice.id, notice.chat_id, notice.text

    def finish_notice(self, notice_id, status, delay=0):
        with _write_session() as s:
            notice = s.get(RecruitmentNotice, notice_id)
            if notice and notice.status == "processing":
                notice.status, notice.available_at = status, now() + timedelta(seconds=delay)

    def recover(self, actor):
        with _write_session() as s:
            for model in (RecruitmentInbox, RecruitmentNotice):
                s.execute(update(model).where(model.owner_id == actor, model.status == "processing")
                          .values(status="queued"))
            settings = _settings(s, actor, create=False)
            if settings:
                connection = _connection(s, settings)
                for chat in s.scalars(select(RecruitmentChat).where(
                    RecruitmentChat.owner_id == actor, RecruitmentChat.status.in_(SENDING)
                )):
                    chat.send_token = None
                    _suppress(s, settings, connection, chat, CASES["unknown"])

    def cleanup(self, actor):
        with _write_session() as s:
            cutoff = now() - timedelta(days=7)
            for model in (RecruitmentInbox, RecruitmentNotice):
                s.execute(delete(model).where(
                    model.owner_id == actor, model.status.in_(("done", "sent", "failed")),
                    model.available_at < cutoff,
                ))


PAGE_SIZE = 6


def _page_number(page, total):
    return max(0, min(page, (total - 1) // PAGE_SIZE))


def _page(s, stmt, page):
    total = s.scalar(select(func.count()).select_from(stmt.order_by(None).subquery()))
    page = _page_number(page, total)
    return list(s.execute(stmt.limit(PAGE_SIZE).offset(page * PAGE_SIZE)).mappings()), page, total


def word_ref(key):
    return hashlib.sha256(key.encode()).hexdigest()[:24]


def _message_data(message):
    user = message.from_user
    body = message.text or message.caption or ""
    data = {"id": message.message_id, "sender": user.id, "name": user.full_name[:256],
            "username": user.username, "date": message.date.timestamp(),
            "body": body}
    if message.forward_origin is not None:
        data["forwarded"] = True
    entities = message.entities if message.text else message.caption_entities
    quotes = sorted(
        (entity for entity in entities or () if entity.type in ("blockquote", "expandable_blockquote")),
        key=lambda entity: entity.offset,
    )
    if quotes:
        encoded = body.encode("utf-16-le")
        parts = []
        offset = 0
        for quote in quotes:
            start = quote.offset * 2
            if start > offset:
                parts.append(encoded[offset:start].decode("utf-16-le"))
            offset = max(offset, start + quote.length * 2)
        parts.append(encoded[offset:].decode("utf-16-le"))
        data["unquoted_body"] = " ".join(parts)
    reply_to = message.reply_to_message
    if reply_to and reply_to.from_user and reply_to.sender_business_bot is None:
        data["reply_to"] = {"id": reply_to.message_id, "sender": reply_to.from_user.id}
    return data


class RecruitmentAutomation:
    def __init__(self, repo=None):
        self.repo = repo or RecruitmentRepository()
        self._routes = OrderedDict()
        self._ingress_gate = asyncio.Lock()
        self._resume = asyncio.Event()
        self._resume.set()
        self._task = None
        self.reply_pacer, self.notice_pacer, self.lookup_pacer = Pacer(), Pacer(), Pacer()

    @property
    def accepting_updates(self):
        return self._resume.is_set()

    def _remember_route(self, actor, connection_id, route):
        key = actor, connection_id
        self._routes[key] = route
        self._routes.move_to_end(key)
        if len(self._routes) > 4096:
            self._routes.popitem(last=False)

    def remember_traffic_connection(self, connection_id):
        actor = owner_id()
        if actor:
            self._remember_route(actor, connection_id, "traffic")

    async def connection_event(self, event, update_id):
        actor = owner_id()
        if event.user.id != actor:
            return False
        async with self._ingress_gate:
            if self._resume.is_set():
                await run_ingress(self.repo.observe_connection, event, update_id)
                self._remember_route(actor, event.id, "owner")
        return True

    async def restore_connection(self, bot, actor):
        connection_id, revision = await run_db(self.repo.connection_for_refresh, actor)
        if not connection_id:
            return
        try:
            remote = await bot.get_business_connection(connection_id, request_timeout=5)
        except (TelegramBadRequest, TelegramForbiddenError, TelegramNotFound) as exc:
            if revision is not None and _connection_error_reason(exc):
                invalid = bool(_connection_error_reason(exc, allow_access_denied=False))
                await run_db(self.repo.report_connection_loss, actor, connection_id, revision, invalid=invalid)
            raise
        if remote.id != connection_id or remote.user.id != actor:
            raise ReplyError("Telegram вернул другое подключение. Переподключи бота с личного аккаунта.")
        if revision is not None:
            await run_db(self.repo.reconcile_connection, actor, connection_id, revision, enabled=remote.is_enabled,
                         can_reply=bool(remote.is_enabled and remote.rights and remote.rights.can_reply))
        elif remote.is_enabled:
            await run_db(self.repo.observe_connection, remote, only_if_missing=True)

    async def capture(self, message, update_id, *, edited=False):
        actor = owner_id()
        conn = message.business_connection_id
        if not actor or not conn:
            return False
        if (message.chat.type != "private" or not message.from_user
                or message.from_user.is_bot or message.sender_business_bot is not None):
            return False
        route = self._routes.get((actor, conn))
        if route == "traffic":
            return False
        async with self._ingress_gate:
            if not self._resume.is_set():
                return True
            if route is None:
                route = await run_ingress(self.repo.route, actor, conn)
                if route in ("owner", "traffic"):
                    self._remember_route(actor, conn, route)
            if route == "traffic":
                return False
            await run_ingress(self.repo.capture, actor, message, update_id,
                              edited=edited, resolved=route == "owner")
            return True

    async def capture_deletion(self, event, update_id):
        actor = owner_id()
        connection_id = event.business_connection_id
        if not actor or event.chat.type != "private" or self._routes.get((actor, connection_id)) == "traffic":
            return
        async with self._ingress_gate:
            if self._resume.is_set():
                await run_ingress(self.repo.capture_deletion, actor, connection_id, event.chat.id,
                                  event.message_ids, update_id)

    async def _process_inbox(self, bot, actor, event_id):
        unresolved = await run_db(self.repo.apply_event, actor, event_id)
        if unresolved is None:
            return
        raw, edited, update_id = unresolved
        message = Message.model_validate_json(raw)
        conn = message.business_connection_id
        route = await run_db(self.repo.route, actor, conn)
        if route is None:
            await self.lookup_pacer.wait()
            try:
                remote = await bot.get_business_connection(conn, request_timeout=8)
            except TelegramRetryAfter as exc:
                self.lookup_pacer.postpone(exc.retry_after)
                await run_db(self.repo.complete_inbox, event_id, retry=True)
                return
            if remote.id != conn:
                raise ReplyError("Telegram вернул другое подключение.")
            if remote.user.id == actor:
                await run_db(self.repo.observe_connection, remote)
                route = "owner"
            else:
                await run_ingress_db(AUTOMATION.repo.observe_connection, remote, expected_state=None)
                route = "traffic"
            self._remember_route(actor, conn, route)
        if route == "owner":
            await run_db(self.repo.apply_event, actor, event_id)
        else:
            await run_ingress_db(AUTOMATION.repo.capture, message, update_id, edited)
            await run_db(self.repo.complete_inbox, event_id)

    async def _inbox_worker(self, bot, actor, wake, *, lookup=False):
        while True:
            event_id = await run_db(self.repo.claim_inbox, actor, lookup=lookup)
            if event_id is None:
                await wait_for_work(wake)
                continue
            try:
                await self._process_inbox(bot, actor, event_id)
            except (TelegramAPIError, ReplyError):
                await run_db(self.repo.complete_inbox, event_id, retry=True)
            except Exception:
                LOG.exception("[recruitment] Inbox processing failed")
                await run_db(self.repo.complete_inbox, event_id, retry=True)

    async def _show_reply_activity(self, bot, request):
        context = {
            "chat_id": request["peer"], "business_connection_id": request["connection"],
            "request_timeout": 3,
        }
        if request["read_message_id"]:
            try:
                await bot.read_business_message(message_id=request["read_message_id"], **context)
            except TelegramRetryAfter as exc:
                self.reply_pacer.postpone(exc.retry_after)
                await self.reply_pacer.wait()
                return
            except TelegramAPIError as exc:
                LOG.debug("[recruitment] Could not mark message read: %s", type(exc).__name__)
        try:
            typing = await bot.send_chat_action(action="typing", **context)
        except TelegramRetryAfter as exc:
            self.reply_pacer.postpone(exc.retry_after)
            await self.reply_pacer.wait()
        except TelegramAPIError as exc:
            LOG.debug("[recruitment] Could not show typing: %s", type(exc).__name__)
        else:
            if typing:
                await asyncio.sleep(0.8)

    async def _send(self, bot, request):
        attempted = False
        try:
            if await run_db(self.repo.authorize_send, request) is None:
                return
            await self._show_reply_activity(bot, request)
            text = await run_db(self.repo.authorize_send, request)
            if text is None:
                return
            attempted = True
            sent = await bot.send_message(
                chat_id=request["peer"], business_connection_id=request["connection"],
                text=text, parse_mode=None, request_timeout=10,
                link_preview_options=LinkPreviewOptions(is_disabled=True),
            )
        except TelegramRetryAfter as exc:
            self.reply_pacer.postpone(exc.retry_after)
            await run_db(self.repo.finish_send, request, "retry", delay=exc.retry_after)
        except (TelegramBadRequest, TelegramForbiddenError, TelegramNotFound) as exc:
            lost = bool(_connection_error_reason(exc))
            error = exc.message.strip().casefold()
            for prefix in ("bad request:", "forbidden:", "not found:"):
                error = error.removeprefix(prefix).strip()
            result = "unreachable" if not lost and error in _UNREACHABLE_PEER_ERRORS else "failed"
            if result == "failed" and not lost:
                LOG.warning("[recruitment] Telegram rejected a reply (%s): %r", type(exc).__name__, error[:200])
            await run_db(
                self.repo.finish_send, request, result, lost=lost,
                invalid=bool(_connection_error_reason(exc, allow_access_denied=False)),
            )
        except asyncio.CancelledError:
            await run_db(self.repo.finish_send, request, "unknown" if attempted else "retry")
            raise
        except Exception as exc:
            LOG.warning("[recruitment] Reply outcome unknown (%s)", type(exc).__name__)
            await run_db(self.repo.finish_send, request, "unknown")
        else:
            if sent.message_id > 0:
                await run_db(self.repo.finish_send, request, "sent", sent=sent)
            else:
                await run_db(self.repo.finish_send, request, "unknown")

    async def _reply_worker(self, bot, actor, wake):
        while True:
            await self.reply_pacer.wait()
            request = await run_db(self.repo.begin_send, actor)
            if request:
                await self._send(bot, request)
            elif request is None:
                await wait_for_work(wake)

    async def _notice_worker(self, bot, actor, wake):
        while True:
            await self.notice_pacer.wait()
            notice = await run_db(self.repo.claim_notice, actor)
            if not notice:
                await wait_for_work(wake)
                continue
            key, chat_id, text = notice
            try:
                await bot.send_message(chat_id=chat_id, text=text, parse_mode="HTML", request_timeout=8)
            except TelegramRetryAfter as exc:
                self.notice_pacer.postpone(exc.retry_after)
                await run_db(self.repo.finish_notice, key, "queued", exc.retry_after)
            except (TelegramBadRequest, TelegramForbiddenError) as exc:
                LOG.warning("[recruitment] Telegram rejected an owner notice (%s)", type(exc).__name__)
                await run_db(self.repo.finish_notice, key, "failed")
            except Exception:
                await run_db(self.repo.finish_notice, key, "queued", 30)
            else:
                await run_db(self.repo.finish_notice, key, "sent")

    async def _maintenance(self, actor):
        while True:
            await run_db(self.repo.cleanup, actor)
            await asyncio.sleep(3600)

    async def run(self, bot, actor):
        from recruitment_approval import run_approvals
        from recruitment_funnel import run_followups

        await run_db(self.repo.recover, actor)
        inbox, replies, notices = asyncio.Event(), asyncio.Event(), asyncio.Event()
        checks = {
            inbox: due(RecruitmentInbox, RecruitmentInbox.owner_id == actor,
                       RecruitmentInbox.status == "queued"),
            replies: due(RecruitmentChat, RecruitmentChat.owner_id == actor,
                         RecruitmentChat.status.in_(PENDING), at=RecruitmentChat.due_at),
            notices: due(RecruitmentNotice, RecruitmentNotice.owner_id == actor,
                         RecruitmentNotice.status == "queued"),
        }
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(signal_due_queues(run_db, checks, clock=now, interval=0.25))
            tasks.create_task(self._inbox_worker(bot, actor, inbox))
            tasks.create_task(self._inbox_worker(bot, actor, inbox, lookup=True))
            tasks.create_task(self._reply_worker(bot, actor, replies))
            tasks.create_task(self._notice_worker(bot, actor, notices))
            tasks.create_task(self._maintenance(actor))
            tasks.create_task(run_followups(bot, actor))
            tasks.create_task(run_approvals(bot, actor))

    async def run_isolated(self, bot):
        actor = owner_id()
        if actor is None:
            return
        while True:
            await self._resume.wait()
            self._task = asyncio.create_task(self.run(bot, actor), name="owner_recruitment_runtime")
            try:
                await self._task
            except asyncio.CancelledError:
                if asyncio.current_task().cancelling():
                    raise
            except Exception:
                LOG.exception("[recruitment] Runtime failed; retrying")
                await asyncio.sleep(10)
            finally:
                self._task = None

    async def pause_for_reset(self):
        self._resume.clear()
        async with self._ingress_gate:
            if self._task is not None:
                task = self._task
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            self._routes.clear()
            self.repo._stop_cache = None

    def resume_after_reset(self):
        self._resume.set()


RECRUITMENT = RecruitmentAutomation()
