"""Durable chat automation. No account sessions and no writes to offer statistics.

Business updates only commit small inbox rows in polling. Four bounded background
workers perform API calls; delay/rate-limit waiting never blocks the main receiver.
The reply modes and partial-send handling follow the original Startup responder.
"""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextvars import copy_context
from functools import partial
import hashlib
import html
import json
import logging
import secrets
import time
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from aiogram.exceptions import (
    TelegramAPIError,
    TelegramBadRequest,
    TelegramForbiddenError,
    TelegramNotFound,
    TelegramRetryAfter,
)
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup, LinkPreviewOptions
from sqlalchemy import BigInteger, and_, case, delete, func, literal, or_, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import aliased

from config import CFG
from admin_audit import add_admin_audit_tx
from db import Offer, Setting, Worker, WorkerOfferLink, session
from queue_polling import due, signal_due_queues, wait_for_work
from teamlead_access import is_owner
from autoresponder_models import (
    ReplyAccount,
    ReplyConnection,
    ReplyDelivery,
    ReplyDialog,
    ReplyInbox,
    ReplyJob,
    ReplyLinkAutomation,
    ReplyLinkJob,
    ReplyNotice,
    ReplyPairing,
    ReplyProfile,
    ReplyWorkerAccess,
)

LOG = logging.getLogger(__name__)
PAIRING_ACCOUNT_IN_USE = (
    "Этот рабочий аккаунт уже привязан к другому трафферу. "
    "Попросите этого траффера отвязать аккаунт в разделе «Профиль → Автоответчик»."
)
ACCESS_DENIED_TEXT = (
    "Администратор запретил вам пользоваться автоответчиком. "
    "Автоответ остановлен. Включить его можно будет только после разрешения администратора."
)
PAIRING_CONFIRMED_TEXT = "✓ Рабочий аккаунт привязан. Настраивайте автоответчик из основного профиля траффера."
AUTORESPONDER_TRAFFERS_SETTING_KEY = "autoresponder_traffers_enabled"
GLOBAL_DISABLED_TEXT = "Автоответчик отключён администратором."
HELPER_GLOBAL_DISABLED_TEXT = (
    "Доступ к боту с этого аккаунта заблокирован на время пока не включена функция автоответчика, "
    "пользуйтесь ботом со своего личного аккаунта"
)
_UNSET = object()
# Keep optional SQL outside the default executor used by durable lead ingest.
# The separate compact-write lane also keeps polling from waiting behind a
# long history/backfill query. Neither queue waits for Telegram API delays.
_DB_EXECUTOR = ThreadPoolExecutor(max_workers=4, thread_name_prefix="autoresponder-db")
_INGRESS_DB_EXECUTOR = ThreadPoolExecutor(max_workers=1, thread_name_prefix="autoresponder-inbox")
_UI_DB_EXECUTOR = ThreadPoolExecutor(max_workers=1, thread_name_prefix="autoresponder-ui")


def now():
    return datetime.now(timezone.utc)


def utc(value):
    return (
        value.replace(tzinfo=timezone.utc) if value and value.tzinfo is None else value
    )


def allowed(worker):
    return bool(
        worker
        and not worker.is_blocked
        and (worker.is_approved or is_owner(worker.tg_id))
    )


def traffers_autoresponder_enabled_tx(s) -> bool:
    row = s.scalar(
        select(Setting).where(Setting.key == AUTORESPONDER_TRAFFERS_SETTING_KEY)
    )
    if row is None or row.value is None:
        return True
    return str(row.value).strip().lower() not in {"0", "false", "no", "off"}


def traffers_autoresponder_enabled() -> bool:
    with session() as s:
        return traffers_autoresponder_enabled_tx(s)


def traffer_autoresponder_feature_enabled_tx(s, tg_id: int | None) -> bool:
    from platform_access import for_user_tx

    if tg_id is not None and is_owner(tg_id):
        return True
    return traffers_autoresponder_enabled_tx(s) and (tg_id is None or for_user_tx(s, tg_id).mode.replies)


def traffer_autoresponder_feature_enabled(tg_id: int | None) -> bool:
    with session() as s:
        return traffer_autoresponder_feature_enabled_tx(s, tg_id)


class ReplyError(ValueError):
    pass


async def run_db(function, *args, **kwargs):
    """Bound optional SQL work without occupying main-bot executor slots."""
    return await _run_db(_DB_EXECUTOR, function, args, kwargs)


async def run_ingress_db(function, *args, **kwargs):
    """Reserve a SQL lane for compact business-update persistence in polling."""
    return await _run_db(_INGRESS_DB_EXECUTOR, function, args, kwargs)


async def run_ui_db(function, *args, **kwargs):
    """Keep read-only owner panels independent of background sender SQL waits."""
    return await _run_db(_UI_DB_EXECUTOR, function, args, kwargs)


async def _run_db(executor, function, args, kwargs):
    """A cancelled await cannot stop SQL already running in a thread.

    Drain that work before declaring a sender stopped, especially before a
    main-bot data reset. Otherwise a late commit could repopulate the database.
    """
    task = asyncio.get_running_loop().run_in_executor(
        executor, partial(copy_context().run, function, *args, **kwargs)
    )
    cancelled = False
    while True:
        try:
            result = await asyncio.shield(task)
            break
        except asyncio.CancelledError:
            if task.cancelled():
                raise
            cancelled = True
        except Exception:
            if cancelled:
                raise asyncio.CancelledError from None
            raise
    if cancelled:
        raise asyncio.CancelledError
    return result


def _worker(
    s,
    *,
    tg_id=None,
    worker_id=None,
    lock=True,
    allow_denied=False,
    allow_globally_disabled=False,
):
    q = (
        select(Worker).where(Worker.tg_id == tg_id)
        if tg_id is not None
        else select(Worker).where(Worker.id == worker_id)
    )
    w = s.scalar(q.with_for_update() if lock else q)
    if not allowed(w):
        raise ReplyError(
            "Автоответчик доступен одобренному трафферу с действующим доступом."
        )
    if not allow_globally_disabled and not traffer_autoresponder_feature_enabled_tx(
        s, w.tg_id
    ):
        raise ReplyError(GLOBAL_DISABLED_TEXT)
    if not allow_denied and _access_denied(s, w.id):
        raise ReplyError(ACCESS_DENIED_TEXT)
    return w


def _access_denied(s, worker_id):
    access = s.get(ReplyWorkerAccess, worker_id)
    return bool(access and access.denied)


def reply_link_automation_allowed(s, worker):
    if not allowed(worker) or not traffer_autoresponder_feature_enabled_tx(s, worker.tg_id):
        return False
    access = s.get(ReplyWorkerAccess, worker.id)
    return not (access and (access.denied or access.link_resume_required))


def _record_reply_start_tx(s, worker):
    from recruitment_funnel import record_tool_tx

    access = s.get(ReplyWorkerAccess, worker.id)
    if access and access.link_resume_required:
        access.link_resume_required = False
    record_tool_tx(s, worker.tg_id, "auto_at")


def _set_manual_reply_link(s, worker, profile, url):
    from autoresponder_links import manual_link_tx
    from traffic_link_policy import RESTRICTED, allows_input, remember_reply_offer_url, reply_links_current
    from transition_posts import replace_snapshot_link, utf16_length

    old = profile.button_url
    texts = (profile.reply_text, profile.button_text)
    updated = tuple(replace_snapshot_link(dict(kind="text", text=text, entities=[]), old, url).snapshot["text"]
                    for text in texts) if old and old != url else texts
    if utf16_length(updated[0]) > 4096 or utf16_length(updated[1]) > 64:
        raise ReplyError("После замены ссылки текст или подпись кнопки слишком длинные. Сократите их и повторите.")
    if not allows_input(s, worker, updated, (url,), previous_texts=texts, previous_urls=(old,)):
        raise ReplyError(RESTRICTED)
    if not reply_links_current(s, worker.id, dict(reply_text=updated[0], button_text=updated[1],
                                button_url=url, use_button=profile.use_button), include_text=True):
        raise ReplyError("В ответе есть недействительная ссылка оффера. Обновите её в тексте или на кнопке.")
    if old != url:
        remember_reply_offer_url(s, worker.id, old)
    profile.reply_text, profile.button_text, profile.button_url = *updated, url
    manual_link_tx(s, worker.id, url)


def _pairing_allowed(s, worker):
    access = s.get(ReplyWorkerAccess, worker.id)
    return is_owner(worker.tg_id) or bool(access and access.pairing_allowed)


def _profile(s, worker_id):
    p = s.get(ReplyProfile, worker_id)
    if p is None:
        p = ReplyProfile(worker_id=worker_id)
        s.add(p)
        s.flush()
    return p


def _notice(s, chat_id, text, callback=None, *, urgent=False):
    s.add(
        ReplyNotice(
            id=uuid4().hex,
            chat_id=chat_id,
            text=text,
            callback=callback,
            status="queued_urgent" if urgent else "queued",
            available_at=now(),
        )
    )


def _notify_owners_of_stop(s, worker, reason, account=None):
    worker_name = html.escape(worker.display_name or str(worker.tg_id))
    account_line = ""
    if account:
        account_name = html.escape(
            f"@{account.username}" if account.username else account.name or str(account.tg_id)
        )
        account_line = f"\nАккаунт: {account_name} · <code>{account.tg_id}</code>"
    for owner_id in set(CFG.ADMIN_IDS) - {worker.tg_id}:
        _notice(
            s, owner_id,
            "⚠️ <b>Автоответчик остановлен</b>\n\n"
            f"Траффер: {worker_name} · <code>{worker.tg_id}</code>{account_line}\n"
            f"{reason}",
            f"ara:card:{worker.id}",
            urgent=True,
        )


def _cancel(s, worker_id):
    # An in-flight API request may finish. Queued/claimed jobs are invalidated
    # by revision and rechecked immediately before every request.
    s.execute(
        update(ReplyJob)
        .where(
            ReplyJob.worker_id == worker_id,
            ReplyJob.status.in_(["queued", "processing"]),
        )
        .values(
            status="cancelled", error="Автоответ остановлен или подключение изменено."
        )
    )


def _connection(s, account):
    return (
        s.get(ReplyConnection, account.active_connection_id)
        if account and account.active_connection_id
        else None
    )


def _lock_account(s, account_id):
    return s.scalar(
        select(ReplyAccount)
        .where(ReplyAccount.tg_id == account_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )


def _bound_to_other(s, account, worker_id):
    if account is None or account.worker_id in (None, worker_id):
        return False
    return s.scalar(select(ReplyProfile.active_account_id).where(
        ReplyProfile.worker_id == account.worker_id,
    )) == account.tg_id


def _ensure_account_row(s, account_id):
    from sqlalchemy.dialects.postgresql import insert as pg_insert
    from sqlalchemy.dialects.sqlite import insert as sqlite_insert

    insert = pg_insert if s.get_bind().dialect.name == "postgresql" else sqlite_insert
    s.execute(
        insert(ReplyAccount)
        .values(tg_id=account_id)
        .on_conflict_do_nothing(index_elements=[ReplyAccount.tg_id])
    )


def _lock_account_and_worker(s, account_id):
    # Pairing and disconnect lock worker first. Release stale locks before
    # retrying if ownership changed between the read and lock acquisition.
    while True:
        owner_id = s.scalar(
            select(ReplyAccount.worker_id).where(ReplyAccount.tg_id == account_id)
        )
        with s.begin_nested() as locks:
            worker = (
                s.scalar(select(Worker).where(Worker.id == owner_id).with_for_update())
                if owner_id is not None
                else None
            )
            account = _lock_account(s, account_id)
            if (account.worker_id if account else None) == owner_id:
                return account, worker
            locks.rollback()


def _begin_pairing_write(s):
    # SQLite ignores row locks. Serialize these short account mutations there.
    if s.get_bind().dialect.name == "sqlite":
        s.connection().exec_driver_sql("BEGIN IMMEDIATE")


def _primary_expression(account_id):
    """Use one identity policy at pairing, delivery and bulk SQL selection.

    /start creates a pending Worker and rejecting it sets is_blocked plus
    rejected_at. Neither makes an account a traffer's primary identity when
    it has never been approved. Established profiles remain protected after
    access revocation; a block without a rejected registration stays denied.
    """
    identity = aliased(Worker)
    main_profile = (
        select(identity.id)
        .where(
            identity.tg_id == account_id,
            or_(
                identity.is_approved.is_(True),
                identity.approved_at.is_not(None),
                and_(identity.is_blocked.is_(True), identity.rejected_at.is_(None)),
            ),
        )
        .exists()
    )
    return or_(account_id.in_([int(value) for value in CFG.ADMIN_IDS]), main_profile)


def _primary(s, account_id):
    # A small account ID must not make the expanding owner-ID list INTEGER:
    # PostgreSQL Telegram IDs need BIGINT even when this account fits int32.
    account = literal(account_id, type_=BigInteger())
    return bool(s.scalar(select(_primary_expression(account))))


def _connection_stamp(s, connection_id):
    row = s.execute(
        select(
            ReplyConnection.account_id,
            ReplyConnection.update_id,
            ReplyConnection.enabled,
            ReplyConnection.can_reply,
            ReplyConnection.can_read,
            ReplyAccount.active_connection_id,
            ReplyAccount.worker_id,
            ReplyProfile.binding_revision,
        )
        .join(ReplyAccount, ReplyAccount.tg_id == ReplyConnection.account_id)
        .outerjoin(ReplyProfile, ReplyProfile.worker_id == ReplyAccount.worker_id)
        .where(ReplyConnection.id == connection_id)
    ).first()
    return tuple(row) if row else None


def _connection_error_reason(exc, *, allow_access_denied=True):
    message = exc.message.strip().casefold()
    for prefix in ("bad request:", "forbidden:", "not found:"):
        message = message.removeprefix(prefix).strip()
    if allow_access_denied and message in {"access_denied", "access denied"}:
        return "Telegram отозвал доступ к автоответчику (<code>access_denied</code>)."
    if message in {"business_connection_invalid", "business connection not found"}:
        return "Telegram больше не распознаёт подключение рабочего аккаунта."
    return None


def _ready_notice(s, pairing, account, connection):
    if not pairing.owner_approved or pairing.status != "claimed" or utc(pairing.expires_at) <= now():
        return
    if _bound_to_other(s, account, pairing.worker_id):
        return
    if not connection or not connection.enabled or not connection.can_reply:
        return
    w = _worker(s, worker_id=pairing.worker_id, lock=False)
    pairing.status = "ready"
    username = "@" + account.username if account.username else "без username"
    _notice(
        s,
        w.tg_id,
        "◎ <b>Подтвердите рабочий аккаунт</b>\n\n"
        f"{html.escape(account.name)} · {html.escape(username)}\nID: <code>{account.tg_id}</code>\n\n"
        "Подключение проверено. Подтверждение заменит прежний рабочий аккаунт. "
        "Настройки сохранятся; автоответ останется выключенным до вашего включения.",
        "ar:confirm:" + pairing.id,
    )


def profile_status_tx(s, w, p):
    """Read the existing worker profile and its actual delivery configuration."""
    a = (
        s.get(ReplyAccount, p.active_account_id)
        if p.active_account_id
        else None
    )
    c = _connection(s, a)
    data = {
        key: getattr(p, key)
        for key in (
            "worker_id",
            "active_account_id",
            "enabled",
            "revision",
            "binding_revision",
            "reply_text",
            "button_url",
            "button_text",
            "use_button",
            "delay_seconds",
        )
    }
    data.update(
        is_owner=is_owner(w.tg_id),
        account_name=a.name if a else "",
        account_username=a.username if a else None,
        connection_id=c.id if c else None,
        connection_enabled=bool(c and c.enabled),
        can_reply=bool(c and c.can_reply),
        can_read=bool(c and c.can_read),
        binding_valid=bool(
            a and a.worker_id == w.id and not _primary(s, a.tg_id)
            and (not c or c.account_id == a.tg_id)
        ),
    )
    from autoresponder_links import snapshot_tx
    from offer_tool_links import known_offer_link, valid_link
    from traffic_link_policy import reply_links_current

    data.update(snapshot_tx(s, w.id))
    from platform_access import policy

    known, link, offer_id = known_offer_link(s, w.id, p.button_url)
    if offer_id and not policy(s, w.id, tg_id=w.tg_id).accepts(offer_id):
        link, offer_id = None, None
    offer = s.get(Offer, offer_id) if offer_id else None
    data.update(offer_title=offer.title if offer else "", offer_id=offer_id, offer_closed=bool(offer and not offer.is_open),
                link_name=link.link_name if link else "", link_invalid=known and not valid_link(link, w.id, offer),
                reply_links_invalid=not reply_links_current(s, w.id, data, include_text=True))
    return data


class Repository:
    def access_state(self, tg_id):
        """Read the permission screen without exposing or enabling settings."""
        with session() as s:
            w = _worker(s, tg_id=tg_id, lock=False, allow_denied=True)
            return {"worker_id": w.id, "denied": _access_denied(s, w.id)}

    def set_worker_access(self, actor, worker_id, denied, expected_revision):
        """Serialize permission changes with enabling, pairing and delivery."""
        if not is_owner(actor):
            raise ReplyError("Только администратор может менять доступ к автоответчику.")
        with session() as s, s.begin():
            _begin_pairing_write(s)
            w = s.scalar(select(Worker).where(Worker.id == worker_id).with_for_update())
            if w is None:
                raise ReplyError("Траффер не найден.")
            if is_owner(w.tg_id):
                raise ReplyError("Нельзя ограничить доступ администратора.")
            access = s.get(ReplyWorkerAccess, w.id)
            revision = access.revision if access else 0
            if revision != expected_revision:
                raise ReplyError("Доступ уже изменён. Обновите карточку траффера.")
            if bool(access and access.denied) == bool(denied):
                return False
            if access is None:
                access = ReplyWorkerAccess(worker_id=w.id, revision=0)
                s.add(access)
            access.denied = bool(denied)
            access.revision = revision + 1
            access.link_resume_required = True
            # Restoring permission also leaves the responder paused. This
            # invalidates any late settings write from before the restriction.
            p = s.get(ReplyProfile, w.id)
            if p:
                p.enabled = False
                p.revision += 1
            _cancel(s, w.id)
            if denied:
                from autoresponder_links import cancel_worker_link_jobs_tx

                cancel_worker_link_jobs_tx(s, w.id)
                s.execute(update(ReplyNotice).where(ReplyNotice.chat_id == w.tg_id,
                          ReplyNotice.callback.like("ar:%"), ReplyNotice.status.in_(["queued", "queued_urgent"]))
                          .values(status="cancelled"))
                s.execute(
                    update(ReplyPairing)
                    .where(
                        ReplyPairing.worker_id == w.id,
                        ReplyPairing.status.in_(["approval_pending", "waiting", "claimed", "ready"]),
                    )
                    .values(status="cancelled")
                )
            if traffer_autoresponder_feature_enabled_tx(s, w.tg_id):
                _notice(
                    s, w.tg_id,
                    "⊘ <b>Доступ к автоответчику запрещён</b>\n\n"
                    "Администратор запретил вам пользоваться функцией автоответчика. "
                    "Если автоответ был включён, сейчас он остановлен. "
                    "Приостановите трафик на этот рабочий аккаунт. "
                    "Включить автоответ пока невозможно без разрешения администратора."
                    if denied else
                    "✓ <b>Доступ к автоответчику разрешён</b>\n\n"
                    "Администратор снова разрешил вам пользоваться автоответчиком. "
                    "Включите его самостоятельно: главное меню → Профиль → Автоответчик.",
                    urgent=denied,
                )
            if denied and traffer_autoresponder_feature_enabled_tx(s, w.tg_id):
                _notify_owners_of_stop(
                    s, w, "Доступ к автоответчику отозван администратором (<code>access_denied</code>).",
                    s.get(ReplyAccount, p.active_account_id) if p and p.active_account_id else None,
                )
            add_admin_audit_tx(
                s, actor, category="workers",
                action_key="worker_autoresponder_denied" if denied else "worker_autoresponder_allowed",
                summary=("Запретил" if denied else "Разрешил") + " автоответчик трафферу",
                target_type="Траффер", target_id=w.tg_id,
                target_label=w.display_name or str(w.tg_id),
                details={"autoresponder_allowed": not denied},
            )
            return True

    def pending_pairing(self, tg_id):
        with session() as s:
            w = _worker(s, tg_id=tg_id, lock=False)
            t = s.scalar(
                select(ReplyPairing)
                .where(
                    ReplyPairing.worker_id == w.id,
                    ReplyPairing.owner_approved.is_(True),
                    ReplyPairing.status.in_(["waiting", "claimed", "ready"]),
                    ReplyPairing.expires_at > now(),
                )
                .order_by(ReplyPairing.expires_at.desc())
                .limit(1)
            )
            if not t:
                return None
            a = s.get(ReplyAccount, t.account_id) if t.account_id else None
            c = _connection(s, a)
            return dict(
                id=t.id,
                account_id=t.account_id,
                status=t.status,
                name=a.name if a else "",
                connection_id=c.id if c else None,
            )

    def offer_link_picker(self, tg_id, offer_id=None, page=0):
        from app import (
            _get_links_limit_for,
            _get_offer_total_links_count,
            _get_worker_offer_links_count,
            _worker_has_unlimited_link_creation,
            _worker_offer_rate_cents,
        )
        from db import Lead, SubscriberParticipation
        from invite_link_rules import OFFER_TOTAL_LINKS_LIMIT
        from offer_tool_links import active_links, known_offer_link, valid_link
        from platform_access import policy

        with session() as s:
            w = _worker(s, tg_id=tg_id, lock=False)
            profile = s.get(ReplyProfile, w.id)
            _, current, _ = known_offer_link(s, w.id, profile.button_url if profile else "")
            offers = list(s.scalars(select(Offer).where(Offer.is_open.is_(True), Offer.channel_id.is_not(None),
                                                       policy(s, w.id).condition(Offer.id))
                                    .order_by(Offer.id.desc())))
            selected = next((row for row in offers if row.id == offer_id), None)
            if offer_id is not None and not selected:
                raise ReplyError("Оффер закрыт. Откройте выбор ссылки заново.")
            if not selected and len(offers) == 1:
                selected = offers[0]
            if not selected:
                page = min(max(0, page), max(0, (len(offers) - 1) // 6))
                visible = offers[page * 6:(page + 1) * 6]
                return dict(page=page, total=len(offers), offers=[
                    (row.id, row.title, _worker_offer_rate_cents(w, row),
                     sum(valid_link(link, w.id, row) for link in active_links(s, w.id, row)),
                     bool(current and valid_link(current, w.id, row))) for row in visible
                ])
            rows = active_links(s, w.id, selected)
            usable = [row for row in rows if valid_link(row, w.id, selected)]
            page = min(max(0, page), max(0, (len(usable) - 1) // 6))
            links = []
            subscribers = selected.billing_basis == "subscriber"
            for link in usable[page * 6:(page + 1) * 6]:
                if subscribers:
                    counted = select(func.count()).select_from(SubscriberParticipation).where(
                        SubscriberParticipation.current_worker_offer_link_id == link.id,
                        SubscriberParticipation.is_present.is_(True),
                    )
                else:
                    counted = select(func.count()).select_from(Lead).where(
                        Lead.worker_id == w.id, Lead.offer_id == selected.id,
                        or_(Lead.invited_by_link == link.invite_link,
                            and_(link.invite_code != "", Lead.invited_by_code == link.invite_code)),
                    )
                links.append((link.id, link.link_name, s.scalar(counted), bool(current and current.id == link.id)))
            unlimited = _worker_has_unlimited_link_creation(w)
            offer_has_space = _get_offer_total_links_count(s, selected.id) < OFFER_TOTAL_LINKS_LIMIT
            can_add = _get_worker_offer_links_count(s, w.id, selected.id) < _get_links_limit_for(s, w.id, selected.id)
            return dict(offer_id=selected.id, title=selected.title, links=links, page=page, total=len(usable),
                        current=current.link_name if current and valid_link(current, w.id, selected) else "",
                        subscribers=subscribers, multiple=len(offers) > 1,
                        can_create=unlimited or offer_has_space and can_add,
                        can_request=not unlimited and offer_has_space and not can_add)

    def choose_link(self, tg_id, link_id):
        from offer_tool_links import valid_link
        from platform_access import policy

        with session() as s, s.begin():
            w = _worker(s, tg_id=tg_id)
            link = s.scalar(
                select(WorkerOfferLink)
                .join(Offer)
                .where(
                    WorkerOfferLink.id == link_id,
                    WorkerOfferLink.worker_id == w.id,
                    WorkerOfferLink.is_active.is_(True),
                    WorkerOfferLink.revoked_at.is_(None),
                    Offer.is_open.is_(True),
                    policy(s, w.id).condition(Offer.id),
                )
            )
            if not valid_link(link, w.id, s.get(Offer, link.offer_id) if link else None):
                raise ReplyError(
                    "Ссылка недоступна или оффер уже остановлен. Выберите другую."
                )
            p = _profile(s, w.id)
            _set_manual_reply_link(s, w, p, link.invite_link)

    def snapshot(self, tg_id, stats=True):
        with session() as s, s.begin():
            w = _worker(s, tg_id=tg_id)
            p = _profile(s, w.id)
            data = profile_status_tx(s, w, p)
            if stats:
                from autoresponder_policy import answered_people
                from autoresponder_analytics import Exposure, metrics

                data["requests"] = metrics(s, "my", 0, (Exposure.worker_id == w.id,))["converted"]
                data["people"] = (
                    s.scalar(
                        select(func.count(func.distinct(ReplyDialog.peer_id))).where(
                            ReplyDialog.worker_id == w.id
                        )
                    )
                    or 0
                )
                data["answered"] = answered_people(s, w.id)
                data["sent"], data["unknown"] = s.execute(
                    select(
                        func.count(case((ReplyDelivery.status == "sent", 1))),
                        func.count(case((ReplyDelivery.status == "unknown", 1))),
                    ).where(ReplyDelivery.worker_id == w.id)
                ).one()
                data["queued"] = (
                    s.scalar(
                        select(func.count())
                        .select_from(ReplyJob)
                        .where(
                            ReplyJob.worker_id == w.id,
                            ReplyJob.status.in_(["queued", "processing", "sending"]),
                        )
                    )
                    or 0
                )
            return data

    def set_traffers_autoresponder_enabled(self, actor, enabled: bool):
        if not is_owner(actor):
            raise ReplyError("Только владелец может управлять автоответчиком.")
        enabled = bool(enabled)
        owner_ids = [int(value) for value in CFG.ADMIN_IDS]
        with session() as s, s.begin():
            _begin_pairing_write(s)
            row = s.scalar(
                select(Setting)
                .where(Setting.key == AUTORESPONDER_TRAFFERS_SETTING_KEY)
                .with_for_update()
            )
            if row is None:
                from sqlalchemy.dialects.postgresql import insert as pg_insert
                from sqlalchemy.dialects.sqlite import insert as sqlite_insert

                insert = (
                    pg_insert
                    if s.get_bind().dialect.name == "postgresql"
                    else sqlite_insert
                )
                s.execute(
                    insert(Setting)
                    .values(key=AUTORESPONDER_TRAFFERS_SETTING_KEY, value="1")
                    .on_conflict_do_nothing(index_elements=["key"])
                )
                row = s.scalar(
                    select(Setting)
                    .where(Setting.key == AUTORESPONDER_TRAFFERS_SETTING_KEY)
                    .with_for_update()
                )
            was_enabled = (
                row is None
                or row.value is None
                or str(row.value).strip().lower() not in {"0", "false", "no", "off"}
            )
            row.value = "1" if enabled else "0"
            stopped_profiles = 0
            cancelled_jobs = 0
            if not enabled:
                from autoresponder_links import _cleanup as _cleanup_link_job

                traffer_filter = (
                    Worker.tg_id.notin_(owner_ids) if owner_ids else literal(True)
                )
                affected_ids = sorted(
                    set(
                        s.scalars(
                            select(Worker.id)
                            .outerjoin(ReplyProfile, ReplyProfile.worker_id == Worker.id)
                            .outerjoin(
                                ReplyLinkAutomation,
                                ReplyLinkAutomation.worker_id == Worker.id,
                            )
                            .where(
                                traffer_filter,
                                or_(
                                    ReplyProfile.worker_id.is_not(None),
                                    ReplyLinkAutomation.enabled.is_(True),
                                ),
                            )
                        ).all()
                    )
                    | set(
                        s.scalars(
                            select(ReplyJob.worker_id)
                            .join(Worker, Worker.id == ReplyJob.worker_id)
                            .where(
                                traffer_filter,
                                ReplyJob.status.in_(["queued", "processing"]),
                            )
                        ).all()
                    )
                    | set(
                        s.scalars(
                            select(ReplyPairing.worker_id)
                            .join(Worker, Worker.id == ReplyPairing.worker_id)
                            .where(
                                traffer_filter,
                                ReplyPairing.status.in_(
                                    ["approval_pending", "waiting", "claimed", "ready"]
                                ),
                            )
                        ).all()
                    )
                    | set(
                        s.scalars(
                            select(ReplyLinkJob.worker_id)
                            .join(Worker, Worker.id == ReplyLinkJob.worker_id)
                            .where(
                                traffer_filter,
                                ReplyLinkJob.status.in_(
                                    ["queued", "processing", "retry"]
                                ),
                            )
                        ).all()
                    )
                )
                if affected_ids:
                    s.scalars(
                        select(Worker)
                        .where(Worker.id.in_(affected_ids))
                        .order_by(Worker.id)
                        .with_for_update()
                    ).all()
                    for profile in s.scalars(
                        select(ReplyProfile)
                        .where(ReplyProfile.worker_id.in_(affected_ids))
                        .with_for_update()
                        .execution_options(populate_existing=True)
                    ).all():
                        if profile.enabled:
                            stopped_profiles += 1
                        profile.enabled = False
                        profile.revision += 1
                    cancelled_jobs = int(
                        s.execute(
                            update(ReplyJob)
                            .where(
                                ReplyJob.worker_id.in_(affected_ids),
                                ReplyJob.status.in_(["queued", "processing"]),
                            )
                            .values(
                                status="cancelled",
                                error=GLOBAL_DISABLED_TEXT,
                            )
                        ).rowcount
                        or 0
                    )
                    s.execute(
                        update(ReplyPairing)
                        .where(
                            ReplyPairing.worker_id.in_(affected_ids),
                            ReplyPairing.status.in_(
                                ["approval_pending", "waiting", "claimed", "ready"]
                            ),
                        )
                        .values(status="cancelled")
                    )
                    for auto_link in s.scalars(
                        select(ReplyLinkAutomation)
                        .where(
                            ReplyLinkAutomation.worker_id.in_(affected_ids),
                            ReplyLinkAutomation.enabled.is_(True),
                        )
                        .with_for_update()
                        .execution_options(populate_existing=True)
                    ).all():
                        auto_link.enabled = False
                        auto_link.version += 1
                        auto_link.status = "off"
                        auto_link.reason = GLOBAL_DISABLED_TEXT
                        auto_link.updated_at = now()
                    for lj in s.scalars(
                        select(ReplyLinkJob)
                        .where(
                            ReplyLinkJob.worker_id.in_(affected_ids),
                            ReplyLinkJob.status.in_(["queued", "processing", "retry"]),
                        )
                        .with_for_update()
                        .execution_options(populate_existing=True)
                    ).all():
                        _cleanup_link_job(s, lj)
                        lj.status = "cancelled"
                        lj.error = GLOBAL_DISABLED_TEXT
                non_owner_tg_ids = select(Worker.tg_id).where(traffer_filter)
                s.execute(
                    update(ReplyNotice)
                    .where(
                        ReplyNotice.status.in_(["queued", "queued_urgent"]),
                        ReplyNotice.chat_id.in_(non_owner_tg_ids),
                        ReplyNotice.callback.like("ar:%"),
                    )
                    .values(status="cancelled")
                )
            if bool(was_enabled) != enabled:
                add_admin_audit_tx(
                    s,
                    actor,
                    category="settings",
                    action_key=(
                        "autoresponder_traffers_enabled"
                        if enabled
                        else "autoresponder_traffers_disabled"
                    ),
                    summary=(
                        "Включил автоответчик для трафферов"
                        if enabled
                        else "Отключил автоответчик для трафферов"
                    ),
                    target_type="Настройки",
                    target_id="autoresponder_traffers",
                    target_label="Автоответчик для трафферов",
                    details={
                        "status": "Включено" if enabled else "Отключено",
                        "stopped_profiles": stopped_profiles,
                        "cancelled_jobs": cancelled_jobs,
                    },
                )
            return dict(
                changed=bool(was_enabled) != enabled,
                enabled=enabled,
                stopped_profiles=stopped_profiles,
                cancelled_jobs=cancelled_jobs,
            )

    def helper_account(self, tg_id):
        with session() as s:
            a = s.get(ReplyAccount, tg_id)
            if a is None:
                return False
            w = s.scalar(select(Worker).where(Worker.tg_id == tg_id))
            return a is not None and not allowed(w)

    def helper_globally_blocked(self, tg_id):
        with session() as s:
            if traffers_autoresponder_enabled_tx(s):
                return False
            a = s.get(ReplyAccount, tg_id)
            if a is None:
                return False
            w = s.scalar(select(Worker).where(Worker.tg_id == tg_id))
            if allowed(w):
                return False
            if a.worker_id is not None:
                owner_worker = s.get(Worker, a.worker_id)
                if owner_worker and is_owner(owner_worker.tg_id):
                    return False
            return True

    def request_pairing(self, tg_id, *, submit=True):
        with session() as s, s.begin():
            if submit:
                _begin_pairing_write(s)
            w = _worker(s, tg_id=tg_id, lock=submit)
            if _pairing_allowed(s, w):
                return "allowed"
            existing = s.scalar(select(ReplyPairing).where(
                ReplyPairing.worker_id == w.id, ReplyPairing.status == "approval_pending",
            ))
            if existing:
                return "pending"
            if not submit:
                return "required"
            p = _profile(s, w.id)
            request_id = uuid4().hex
            ticket = ReplyPairing(
                id=request_id, token_hash=f"request:{request_id}", worker_id=w.id,
                revision=p.binding_revision, status="approval_pending", expires_at=now(),
            )
            s.add(ticket)
            worker_name = html.escape(w.display_name or str(w.tg_id))
            action = "Замена рабочего аккаунта" if p.active_account_id else "Подключение рабочего аккаунта"
            account = s.get(ReplyAccount, p.active_account_id) if p.active_account_id else None
            current = f"\nТекущий аккаунт · <code>{account.tg_id}</code>" if account else ""
            for owner_id in set(CFG.ADMIN_IDS):
                _notice(s, owner_id, "◎ <b>Запрос на подключение автоответчика</b>\n\n"
                        f"{worker_name} · <code>{w.tg_id}</code>\n{action}{current}",
                        f"ara:pair:{request_id}", urgent=True)
            return "requested"

    def pairing_request(self, request_id):
        with session() as s:
            ticket = s.get(ReplyPairing, request_id)
            if not ticket or ticket.status != "approval_pending":
                raise ReplyError("Заявка уже закрыта.")
            worker = s.get(Worker, ticket.worker_id)
            if worker is None:
                raise ReplyError("Траффер не найден.")
            profile = s.get(ReplyProfile, worker.id)
            return worker.id, worker.tg_id, worker.display_name, profile.active_account_id if profile else None

    def decide_pairing(self, actor, request_id, approved):
        if not is_owner(actor):
            raise ReplyError("Решить заявку может только владелец.")
        with session() as s, s.begin():
            _begin_pairing_write(s)
            worker_id = s.scalar(select(ReplyPairing.worker_id).where(ReplyPairing.id == request_id))
            if worker_id is None:
                raise ReplyError("Заявка уже закрыта.")
            w = _worker(s, worker_id=worker_id)
            ticket = s.get(ReplyPairing, request_id, with_for_update=True)
            if not ticket or ticket.status != "approval_pending":
                raise ReplyError("Заявка уже закрыта.")
            ticket.status = "approved" if approved else "rejected"
            if approved:
                access = s.get(ReplyWorkerAccess, w.id)
                if access is None:
                    access = ReplyWorkerAccess(worker_id=w.id)
                    s.add(access)
                else:
                    access.revision += 1
                access.pairing_allowed = True
                _notice(s, w.tg_id, "✓ <b>Подключение автоответчика разрешено</b>\n\n"
                        "Теперь можешь создавать ссылки для подключения и замены рабочего аккаунта.",
                        "ar:pair_status")
            else:
                _notice(s, w.tg_id, "⊘ <b>Запрос на подключение автоответчика отклонён</b>", "ar:home")
            add_admin_audit_tx(s, actor, category="workers", action_key="worker_autoresponder_pairing_decision",
                               summary="Разрешил привязку автоответчика" if approved else "Отклонил запрос на привязку",
                               target_type="Траффер", target_id=w.tg_id, target_label=w.display_name or str(w.tg_id),
                               details={"pairing_allowed": approved})
            return w.id

    def revoke_pairing(self, actor, worker_id, expected_revision):
        if not is_owner(actor):
            raise ReplyError("Только владелец может отозвать разрешение.")
        with session() as s, s.begin():
            _begin_pairing_write(s)
            w = s.scalar(select(Worker).where(Worker.id == worker_id).with_for_update())
            access = s.get(ReplyWorkerAccess, worker_id)
            if not w or is_owner(w.tg_id) or not access or not access.pairing_allowed:
                raise ReplyError("Разрешение уже отозвано.")
            if access.revision != expected_revision:
                raise ReplyError("Разрешение изменилось. Обновите карточку траффера.")
            access.pairing_allowed = False
            access.revision += 1
            s.execute(update(ReplyPairing).where(
                ReplyPairing.worker_id == worker_id, ReplyPairing.status.in_(("waiting", "claimed", "ready")),
            ).values(status="cancelled"))
            if traffer_autoresponder_feature_enabled_tx(s, w.tg_id):
                _notice(s, w.tg_id, "⊘ <b>Разрешение на привязку аккаунтов отозвано</b>\n\n"
                        "Для новой привязки потребуется согласие владельца.", "ar:home")
            add_admin_audit_tx(s, actor, category="workers", action_key="worker_autoresponder_pairing_revoked",
                               summary="Отозвал разрешение на привязку автоответчика", target_type="Траффер",
                               target_id=w.tg_id, target_label=w.display_name or str(w.tg_id))

    def new_pairing(self, tg_id):
        with session() as s, s.begin():
            _begin_pairing_write(s)
            w = _worker(s, tg_id=tg_id)
            if not _pairing_allowed(s, w):
                raise ReplyError("Сначала получи разрешение владельца на подключение.")
            p = _profile(s, w.id)
            s.execute(update(ReplyPairing).where(
                ReplyPairing.worker_id == w.id, ReplyPairing.status.in_(("waiting", "claimed", "ready")),
            ).values(status="cancelled"))
            raw = secrets.token_urlsafe(24)
            s.add(ReplyPairing(id=uuid4().hex, token_hash=hashlib.sha256(raw.encode()).hexdigest(),
                               worker_id=w.id, revision=p.binding_revision, owner_approved=True,
                               expires_at=now() + timedelta(minutes=10)))
        return raw

    def claim_pairing(self, raw, user):
        digest = hashlib.sha256(raw.encode()).hexdigest()
        with session() as s, s.begin():
            _begin_pairing_write(s)
            ticket = s.scalar(
                select(ReplyPairing).where(ReplyPairing.token_hash == digest)
            )
            if not ticket:
                raise ReplyError(
                    "Ссылка подключения недействительна. Получите новую в основном профиле."
                )
            # Same lock order for all account mutations: worker, pairing/account.
            worker = _worker(s, worker_id=ticket.worker_id)
            ticket = s.scalar(
                select(ReplyPairing)
                .where(ReplyPairing.token_hash == digest)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            if (not ticket or not ticket.owner_approved or not _pairing_allowed(s, worker)
                    or utc(ticket.expires_at) <= now() or ticket.status not in {
                "waiting",
                "claimed",
                "ready",
            }):
                raise ReplyError(
                    "Ссылка истекла или уже использована. Получите новую в основном профиле."
                )
            if _primary(s, user.id):
                raise ReplyError(
                    "Основной аккаунт траффера подключать нельзя. Откройте ссылку с отдельного рабочего аккаунта."
                )
            different_candidate = ticket.account_id not in (None, user.id)
            previous = s.get(ReplyAccount, ticket.account_id) if different_candidate else None
            can_replace = _bound_to_other(s, previous, ticket.worker_id)
            a = _lock_account(s, user.id)
            if a is None and (not different_candidate or can_replace):
                _ensure_account_row(s, user.id)
                a = _lock_account(s, user.id)
            if _bound_to_other(s, a, ticket.worker_id):
                raise ReplyError(
                    PAIRING_ACCOUNT_IN_USE
                    + " Для подключения другого аккаунта откройте с него ту же ссылку."
                )
            if different_candidate and not can_replace:
                raise ReplyError(
                    "Эту ссылку уже открыл другой аккаунт. Получите новую."
                )
            if can_replace:
                # Keep the URL, but invalidate buttons sent for the old account.
                ticket.id = uuid4().hex
                ticket.status = "waiting"
            a.name, a.username = user.full_name, user.username
            from autoresponder_admin_store import record_account

            record_account(s, user)
            ticket.account_id = user.id
            if ticket.status == "waiting":
                ticket.status = "claimed"
            _ready_notice(s, ticket, a, _connection(s, a))
            return ticket.id

    def pairing_target(self, ticket_id, account_id):
        with session() as s:
            ticket = s.get(ReplyPairing, ticket_id)
            if (not ticket or not ticket.owner_approved or ticket.account_id != account_id
                    or ticket.status not in ("claimed", "ready") or utc(ticket.expires_at) <= now()):
                raise ReplyError("Привязка недействительна.")
            worker = _worker(s, worker_id=ticket.worker_id, lock=False)
            if not _pairing_allowed(s, worker):
                raise ReplyError("Привязка недействительна.")
            return dict(name=worker.display_name or "Траффер", tg_id=worker.tg_id)

    def candidate(self, tg_id, ticket_id):
        with session() as s:
            w = _worker(s, tg_id=tg_id, lock=False)
            t = s.get(ReplyPairing, ticket_id)
            if (
                not t
                or t.worker_id != w.id
                or not t.owner_approved
                or not _pairing_allowed(s, w)
                or t.status != "ready"
                or utc(t.expires_at) <= now()
            ):
                raise ReplyError(
                    "Подтверждение недействительно. Создайте новую ссылку подключения."
                )
            a = s.get(ReplyAccount, t.account_id)
            if _bound_to_other(s, a, w.id):
                raise ReplyError(PAIRING_ACCOUNT_IN_USE)
            c = _connection(s, a)
            if not c or not c.enabled or not c.can_reply:
                raise ReplyError(
                    "Подключение выключено или нет права ответа. Проверьте настройки рабочего аккаунта."
                )
            return dict(connection_id=c.id, account_id=a.tg_id)

    def confirm(self, tg_id, ticket_id, verified_connection_id):
        with session() as s, s.begin():
            _begin_pairing_write(s)
            w = _worker(s, tg_id=tg_id)
            t = s.scalar(
                select(ReplyPairing)
                .where(ReplyPairing.id == ticket_id)
                .with_for_update()
            )
            if (
                not t
                or t.worker_id != w.id
                or not t.owner_approved
                or not _pairing_allowed(s, w)
                or t.status != "ready"
                or utc(t.expires_at) <= now()
            ):
                raise ReplyError("Подтверждение истекло или уже использовано.")
            p = _profile(s, w.id)
            if p.binding_revision != t.revision:
                raise ReplyError(
                    "Рабочий аккаунт уже изменён. Создайте новую ссылку подключения."
                )
            a = _lock_account(s, t.account_id)
            if not a or _primary(s, a.tg_id):
                raise ReplyError(
                    "Это основной аккаунт траффера. Подключите отдельный рабочий аккаунт."
                )
            c = _connection(s, a)
            if _bound_to_other(s, a, w.id):
                raise ReplyError(PAIRING_ACCOUNT_IN_USE)
            if (
                not c
                or c.id != verified_connection_id
                or not c.enabled
                or not c.can_reply
            ):
                raise ReplyError(
                    "Подключение изменилось. Проверьте его и подтвердите снова."
                )
            a.worker_id = w.id
            p.active_account_id, p.enabled = a.tg_id, False
            p.revision += 1
            p.binding_revision += 1
            t.status = "confirmed"
            _cancel(s, w.id)
            # A pending link job may have been cancelled while no account was
            # connected. Start a fresh generation for the confirmed binding.
            from autoresponder_links import manual_link_tx

            manual_link_tx(s, w.id, p.button_url)
            _notice(
                s,
                a.tg_id,
                PAIRING_CONFIRMED_TEXT,
            )

    def connection_state(self, connection_id):
        with session() as s:
            return _connection_stamp(s, connection_id)

    def reject_connection(self, connection_id, expected_state, reason=None):
        if expected_state is None:
            return False
        with session() as s:
            a = s.get(ReplyAccount, expected_state[0])
            c = s.get(ReplyConnection, connection_id)
            if not a or not c:
                return False
            from aiogram.types import BusinessConnection, User

            event = BusinessConnection(
                id=connection_id,
                user=User(
                    id=a.tg_id,
                    is_bot=False,
                    first_name=a.name or "Аккаунт",
                    username=a.username,
                ),
                user_chat_id=a.tg_id,
                date=c.created_at,
                is_enabled=False,
            )
        return self.observe_connection(event, expected_state=expected_state, reason=reason)

    def observe_connection(self, event, update_id=0, expected_state=_UNSET, *, reason=None):
        with session() as s, s.begin():
            a, w = _lock_account_and_worker(s, event.user.id)
            if (
                expected_state is not _UNSET
                and _connection_stamp(s, event.id) != expected_state
            ):
                return False
            if a is None:
                _ensure_account_row(s, event.user.id)
                a, w = _lock_account_and_worker(s, event.user.id)
            owner = a.worker_id
            c = s.get(ReplyConnection, event.id)
            if c and c.account_id != event.user.id:
                raise ReplyError(
                    "Telegram изменил владельца подключения; событие отклонено."
                )
            if c and update_id and c.update_id >= update_id:
                return False
            can_activate = c is None or not c.enabled
            old = _connection(s, a)
            rights = getattr(event, "rights", None)
            can_reply = bool(
                getattr(rights, "can_reply", getattr(event, "can_reply", False))
            )
            can_read = bool(getattr(rights, "can_read_messages", False))
            if c is None:
                c = ReplyConnection(
                    id=event.id, account_id=a.tg_id, created_at=event.date
                )
                s.add(c)
                s.flush()
            c.enabled, c.can_reply, c.can_read = event.is_enabled, can_reply, can_read
            c.update_id = max(int(c.update_id or 0), int(update_id))
            a.name, a.username = event.user.full_name, event.user.username
            from autoresponder_admin_store import record_account

            record_account(s, event.user)
            activate = (
                old is None
                or old.id == c.id
                or (
                    event.is_enabled
                    and can_activate
                    and (utc(c.created_at), c.update_id)
                    > (utc(old.created_at), old.update_id)
                )
            )
            if activate:
                changed_connection = a.active_connection_id != c.id
                a.active_connection_id = c.id
                p = s.get(ReplyProfile, owner) if owner else None
                if p and p.active_account_id == a.tg_id and (
                    changed_connection or (p.enabled and (not event.is_enabled or not can_reply))
                ):
                    was_enabled = p.enabled
                    p.enabled = False
                    p.revision += 1
                    _cancel(s, p.worker_id)
                    if w and traffer_autoresponder_feature_enabled_tx(s, w.tg_id):
                        loss_reason = reason or (
                            "Telegram отключил подключение рабочего аккаунта." if not event.is_enabled
                            else "Telegram снял право отвечать от имени рабочего аккаунта." if not can_reply
                            else "Подключение рабочего аккаунта изменилось."
                        )
                        _notice(
                            s,
                            w.tg_id,
                            "⚠️ <b>Автоответ остановлен</b>\n\n"
                            f"{loss_reason}\n"
                            "Приостановите трафик на рабочий аккаунт. Проверьте подключение и право ответа "
                            "в Telegram, затем включите автоответчик в профиле и проверьте автоответ.",
                            "ar:home",
                            urgent=was_enabled,
                        )
                        if was_enabled:
                            _notify_owners_of_stop(s, w, loss_reason, a)
            for t in s.scalars(
                select(ReplyPairing).where(
                    ReplyPairing.account_id == a.tg_id,
                    ReplyPairing.status == "claimed",
                    ReplyPairing.expires_at > now(),
                ).with_for_update(skip_locked=True)
            ):
                try:
                    _ready_notice(s, t, a, _connection(s, a))
                except ReplyError:
                    t.status = "cancelled"
            return True

    def change(self, tg_id, field, value, *, expected_revision=None):
        if field not in {
            "enabled",
            "reply_text",
            "button_url",
            "button_text",
            "use_button",
            "delay_seconds",
        }:
            raise ReplyError("Неизвестная настройка.")
        with session() as s, s.begin():
            if field == "enabled":
                _begin_pairing_write(s)
            w = _worker(s, tg_id=tg_id)
            p = _profile(s, w.id)
            if field == "button_url":
                _set_manual_reply_link(s, w, p, value)
                return
            if field in {"reply_text", "button_text"}:
                from traffic_link_policy import RESTRICTED, allows_input

                previous = getattr(p, field)
                if not allows_input(s, w, (value,), previous_texts=(previous,)):
                    raise ReplyError(RESTRICTED)
            if field == "enabled" and expected_revision is not None:
                # Explicit run/pause buttons are idempotent. Repeated clicks
                # cannot undo the first one or invalidate its fresh queue.
                if bool(p.enabled) == bool(value):
                    return
                if p.revision != expected_revision:
                    raise ReplyError("Состояние автоответчика изменилось. Обновите экран и повторите действие.")
            if field == "enabled" and value:
                a = (
                    s.get(ReplyAccount, p.active_account_id)
                    if p.active_account_id
                    else None
                )
                c = _connection(s, a)
                if (
                    not a
                    or a.worker_id != w.id
                    or not c
                    or not c.enabled
                    or not c.can_reply
                    or _primary(s, a.tg_id)
                ):
                    raise ReplyError(
                        "Подключите рабочий аккаунт и разрешите ответы в Telegram."
                    )
                if not p.reply_text.strip() or not p.button_url.strip():
                    raise ReplyError("Сначала укажите текст ответа и ссылку.")
            if field == "enabled" and expected_revision is not None:
                changed = s.execute(
                    update(ReplyProfile)
                    .where(ReplyProfile.worker_id == w.id, ReplyProfile.revision == expected_revision)
                    .values(enabled=bool(value), revision=ReplyProfile.revision + 1)
                    .execution_options(synchronize_session=False)
                ).rowcount
                if not changed:
                    # Also protect SQLite, where SELECT FOR UPDATE is ignored.
                    current = s.scalar(select(ReplyProfile.enabled).where(ReplyProfile.worker_id == w.id))
                    if bool(current) == bool(value):
                        return
                    raise ReplyError("Состояние автоответчика изменилось. Обновите экран и повторите действие.")
                _cancel(s, w.id)
                if value:
                    _record_reply_start_tx(s, w)
                return
            setattr(p, field, value)
            if field == "enabled":
                p.revision += 1
                _cancel(s, w.id)
                if value:
                    _record_reply_start_tx(s, w)
            # Existing jobs retain the captured answer, as in Startup. Template
            # edits apply to new jobs and must not silently lose queued leads.

    def disconnect(self, tg_id, expected_binding_revision):
        with session() as s, s.begin():
            _begin_pairing_write(s)
            w = _worker(s, tg_id=tg_id)
            p = _profile(s, w.id)
            if p.binding_revision != expected_binding_revision:
                raise ReplyError(
                    "Аккаунт уже изменён. Откройте подтверждение отключения заново."
                )
            a = _lock_account(s, p.active_account_id) if p.active_account_id else None
            self._disconnect_tx(s, w.id, p, a)

    @staticmethod
    def _disconnect_tx(s, worker_id, profile, account):
        if account and account.worker_id == worker_id:
            account.worker_id = None
        profile.active_account_id, profile.enabled = None, False
        profile.revision += 1
        profile.binding_revision += 1
        _cancel(s, worker_id)
        s.execute(update(ReplyPairing).where(
            ReplyPairing.worker_id == worker_id,
            ReplyPairing.status.in_(("waiting", "claimed", "ready")),
        ).values(status="cancelled"))

    def disconnect_by_owner(self, actor, worker_id, account_id, expected_binding_revision):
        if not is_owner(actor):
            raise ReplyError("Отвязать рабочий аккаунт может только владелец.")
        with session() as s, s.begin():
            _begin_pairing_write(s)
            worker = s.scalar(select(Worker).where(Worker.id == worker_id).with_for_update())
            profile = s.get(ReplyProfile, worker_id)
            if (not worker or not profile or profile.active_account_id != account_id
                    or profile.binding_revision != expected_binding_revision):
                raise ReplyError("Привязка изменилась. Обновите карточку траффера.")
            account = _lock_account(s, account_id)
            if not account or account.worker_id != worker_id:
                raise ReplyError("Привязка изменилась. Обновите карточку траффера.")
            self._disconnect_tx(s, worker_id, profile, account)
            if traffer_autoresponder_feature_enabled_tx(s, worker.tg_id):
                _notice(s, worker.tg_id, "⊘ <b>Рабочий аккаунт отвязан владельцем</b>\n\n"
                        f"ID аккаунта <code>{account_id}</code>. Автоответ остановлен. "
                        "Если на этот аккаунт ещё идёт трафик, приостановите его.", "ar:home", urgent=True)
            add_admin_audit_tx(s, actor, category="workers", action_key="worker_autoresponder_detached",
                               summary="Отвязал рабочий аккаунт автоответчика", target_type="Траффер",
                               target_id=worker.tg_id, target_label=worker.display_name or str(worker.tg_id),
                               details={"account_id": account_id})

    def capture(self, message, update_id, edited=False):
        if (
            not message.business_connection_id
            or message.chat.type != "private"
            or not message.from_user
        ):
            return False
        if message.sender_business_bot is not None or message.from_user.is_bot:
            return False
        suffix = f":edit:{update_id}" if edited else ""
        key = f"{message.business_connection_id}:{message.chat.id}:{message.message_id}{suffix}"
        user = message.from_user
        payload = dict(
            connection=message.business_connection_id,
            peer=message.chat.id,
            incoming=message.message_id,
            sender=user.id,
            username=user.username,
            name=user.full_name,
            premium=user.is_premium,
            date=message.date.timestamp(),
            edited=edited,
            image_kind="photo"
            if message.photo
            else (
                "image_file"
                if message.document
                and (message.document.mime_type or "").lower().startswith("image/")
                else ""
            ),
            received_at=now().timestamp(),
            update_id=update_id,
            topic=message.direct_messages_topic.topic_id
            if message.direct_messages_topic
            else None,
        )
        try:
            with session() as s, s.begin():
                if s.get(ReplyInbox, key):
                    return False
                state = s.execute(
                    select(
                        ReplyAccount.worker_id,
                        ReplyProfile.revision,
                        ReplyProfile.binding_revision,
                        ReplyProfile.enabled,
                        ReplyProfile.active_account_id,
                        ReplyAccount.active_connection_id,
                        ReplyConnection.account_id,
                        ReplyConnection.enabled,
                        ReplyConnection.can_reply,
                        Worker.is_approved,
                        Worker.is_blocked,
                        Worker.tg_id,
                    )
                    .join(
                        ReplyConnection,
                        ReplyAccount.tg_id == ReplyConnection.account_id,
                    )
                    .join(
                        ReplyProfile, ReplyProfile.worker_id == ReplyAccount.worker_id
                    )
                    .join(Worker, Worker.id == ReplyAccount.worker_id)
                    .where(ReplyConnection.id == message.business_connection_id)
                ).first()
                payload["control"] = None
                if state:
                    (
                        wid,
                        rev,
                        binding_revision,
                        enabled,
                        active,
                        cid,
                        aid,
                        ce,
                        cr,
                        approved,
                        blocked,
                        primary,
                    ) = state
                    payload["binding_revision"] = binding_revision
                    payload["control"] = [
                        wid,
                        rev,
                        bool(
                            enabled
                            and active == aid
                            and cid == message.business_connection_id
                            and ce
                            and cr
                            and not blocked
                            and (approved or is_owner(primary))
                            and traffer_autoresponder_feature_enabled_tx(s, primary)
                            and not _primary(s, aid)
                        ),
                    ]
                s.add(
                    ReplyInbox(
                        id=key,
                        payload=json.dumps(payload, ensure_ascii=False),
                        available_at=now(),
                    )
                )
            return True
        except IntegrityError:
            return False  # Idempotent duplicate Telegram update.

    def claim(self, model, *, urgent=None):
        with session() as s, s.begin():
            statuses = ("queued",)
            if model is ReplyNotice and urgent is not False:
                statuses = ("queued_urgent",) if urgent else ("queued_urgent", "queued")
            row = s.scalar(
                select(model)
                .where(model.status.in_(statuses), model.available_at <= now())
                .order_by(model.status.desc(), model.available_at, model.id)
                .limit(1)
                .with_for_update(skip_locked=True)
            )
            if row is None:
                return None
            # Conditional update also protects concurrent SQLite test workers.
            changed = s.execute(
                update(model)
                .where(model.id == row.id, model.status == row.status)
                .values(status="processing_urgent" if row.status == "queued_urgent" else "processing")
            ).rowcount
            if not changed:
                return None
            return {
                column.name: getattr(row, column.name)
                for column in model.__table__.columns
            }

    def apply_inbox(self, inbox_id):
        with session() as s, s.begin():
            inbox = s.get(ReplyInbox, inbox_id)
            if not inbox or inbox.status != "processing":
                return None
            data = json.loads(inbox.payload)
            c = s.get(ReplyConnection, data["connection"])
            if c is None:
                return data["connection"]
            a, w = _lock_account_and_worker(s, c.account_id)
            if a is None or is_owner(a.tg_id):
                inbox.status, inbox.payload = "done", ""
                return None
            p = s.get(ReplyProfile, a.worker_id) if a.worker_id else None
            control = data.get("control")
            revision = data.get("binding_revision")
            if control and (
                control[0] != a.worker_id
                or (p is not None and revision is not None and revision != p.binding_revision)
            ):
                inbox.status, inbox.payload = "done", ""
                return None
            from autoresponder_admin_store import record_contact

            record_contact(s, a.tg_id, data)
            if data["sender"] == a.tg_id or not a.worker_id:
                inbox.status = "done"
                return None
            # Archived/replaced accounts and old connections keep their history
            # but cannot extend the current worker's audience or enqueue replies.
            if (
                not allowed(w)
                or not traffer_autoresponder_feature_enabled_tx(s, w.tg_id)
                or _access_denied(s, w.id)
                or not p
                or p.active_account_id != a.tg_id
                or a.active_connection_id != c.id
            ):
                inbox.status = "done"
                return None
            if data.get("image_kind") and not data["edited"]:
                from autoresponder_requests import record_image

                record_image(s, a, w, p, data)
            d = s.get(ReplyDialog, (a.tg_id, data["peer"]))
            incoming_at = datetime.fromtimestamp(data["date"], timezone.utc)
            fresh = d is None or incoming_at >= utc(d.last_incoming_at)
            if d is None:
                d = ReplyDialog(
                    account_id=a.tg_id,
                    peer_id=data["peer"],
                    worker_id=a.worker_id,
                    last_incoming_at=incoming_at,
                )
                s.add(d)
                s.flush()
            if fresh:
                d.last_incoming_at, d.username, d.name = (
                    incoming_at,
                    data["username"],
                    data["name"],
                )
            inbox.status = "done"
            from autoresponder_policy import blacklisted, notify_owner

            # Delayed updates must not bind an old, reassigned username to
            # this person's ID. The dialog retains the newest observed name.
            if blacklisted(s, data["peer"], d.username):
                s.execute(
                    update(ReplyJob)
                    .where(
                        ReplyJob.account_id == a.tg_id,
                        ReplyJob.peer_id == data["peer"],
                        ReplyJob.status.in_(["queued", "processing"]),
                    )
                    .values(
                        status="cancelled",
                        error="Получатель находится в общем чёрном списке.",
                    )
                )
                if not data["edited"] and incoming_at >= now() - timedelta(hours=24):
                    notify_owner(
                        s,
                        a,
                        w,
                        peer=data["peer"],
                        username=d.username,
                        display_name=d.name,
                        incoming_id=data["incoming"],
                    )
                return None
            current = s.get(ReplyJob, d.current_job_id) if d.current_job_id else None
            if data["edited"] or not fresh:
                return None
            if current and current.status in {"queued", "processing", "sending"}:
                return None
            # Clearing the dialog record must not create a parallel job or
            # bypass durable account/person history.
            active = s.scalar(
                select(ReplyJob.id)
                .where(
                    ReplyJob.account_id == a.tg_id,
                    ReplyJob.peer_id == d.peer_id,
                    ReplyJob.status.in_(["queued", "processing", "sending"]),
                )
                .limit(1)
            )
            if active:
                return None
            from autoresponder_policy import (
                AUTO_REPLY_REPEAT_INTERVAL,
                auto_reply_activity,
            )

            last_reply, in_flight = auto_reply_activity(s, a.tg_id, d.peer_id)
            expired = bool(
                last_reply is not None
                and last_reply + AUTO_REPLY_REPEAT_INTERVAL < incoming_at
                and last_reply + AUTO_REPLY_REPEAT_INTERVAL < now()
            )
            if in_flight:
                return None
            # Keep the account-wide cooldown after a transfer, but never
            # resume the previous worker's partially sent reply.
            same_worker = d.worker_id == w.id
            reply_step = d.reply_step if same_worker else 0
            previous_reply_finished = same_worker and (
                d.reply_state in {"replied", "unknown"} or reply_step >= 2
            )
            if not expired and (previous_reply_finished or (last_reply is not None and reply_step == 0)):
                return None
            if (
                not allowed(w)
                or not traffer_autoresponder_feature_enabled_tx(s, w.tg_id)
                or _access_denied(s, w.id)
                or not p
                or not p.enabled
                or p.active_account_id != a.tg_id
                or control != [w.id, p.revision, True]
            ):
                return None
            if a.active_connection_id != c.id or not c.enabled or not c.can_reply:
                return None
            if incoming_at < now() - timedelta(hours=24):
                return None
            if expired:
                reply_step = 0
            settings = {
                k: getattr(p, k)
                for k in (
                    "reply_text",
                    "button_url",
                    "button_text",
                    "use_button",
                    "delay_seconds",
                )
            }
            job = ReplyJob(
                id=uuid4().hex,
                worker_id=w.id,
                account_id=a.tg_id,
                connection_id=c.id,
                peer_id=d.peer_id,
                incoming_id=data["incoming"],
                topic_id=data["topic"],
                revision=p.revision,
                settings=json.dumps(settings, ensure_ascii=False),
                reply_step=reply_step,
                due_at=now() + timedelta(seconds=p.delay_seconds),
                available_at=now(),
                created_at=now(),
            )
            s.add(job)
            d.worker_id, d.reply_step = w.id, reply_step
            d.current_job_id, d.reply_state = job.id, "pending"
            return None

    def retry_inbox(self, inbox_id, failed=False):
        with session() as s, s.begin():
            row = s.get(ReplyInbox, inbox_id)
            row.attempts += 1
            row.status = "failed" if failed or row.attempts >= 5 else "queued"
            row.available_at = now() + timedelta(seconds=min(60, 2**row.attempts))

    def job_state(self, job_id, *, include_connection_stamp=False):
        with session() as s, s.begin():
            j = s.get(ReplyJob, job_id)
            if not j or j.status != "processing":
                return None
            w = s.scalar(
                select(Worker).where(Worker.id == j.worker_id).with_for_update()
            )
            p = s.get(ReplyProfile, j.worker_id)
            a = s.get(ReplyAccount, j.account_id)
            c = _connection(s, a)
            d = s.get(ReplyDialog, (j.account_id, j.peer_id))
            if not (
                allowed(w)
                and traffer_autoresponder_feature_enabled_tx(s, w.tg_id)
                and not _access_denied(s, w.id)
                and p
                and p.enabled
                and p.revision == j.revision
                and p.active_account_id == j.account_id
                and a
                and a.worker_id == j.worker_id
                and not _primary(s, a.tg_id)
                and c
                and c.id == j.connection_id
                and c.enabled
                and c.can_reply
                and d
                and utc(d.last_incoming_at) >= now() - timedelta(hours=24)
            ):
                j.status, j.error = (
                    "cancelled",
                    "Доступ, настройки, подключение или окно ответа изменились.",
                )
                return None
            from autoresponder_policy import block_job

            if block_job(s, j, a, w):
                return None
            from autoresponder_policy import repeat_job_reason

            reason = repeat_job_reason(s, j, now())
            if reason:
                j.status, j.error = "cancelled", reason
                return None
            from autoresponder_links import response_link_tx

            if not response_link_tx(s, j, p):
                return None
            result = {
                column.name: getattr(j, column.name) for column in j.__table__.columns
            }
            result["can_read"] = c.can_read
            if include_connection_stamp:
                result["connection_stamp"] = _connection_stamp(s, c.id)
            return result

    def reschedule(self, job_id, delay=0, read_done=None):
        with session() as s, s.begin():
            row = s.get(ReplyJob, job_id)
            if row and row.status == "processing":
                row.status, row.available_at = (
                    "queued",
                    now() + timedelta(seconds=delay),
                )
                if read_done is not None:
                    row.read_done = read_done

    def note_read(self, job_id):
        with session() as s, s.begin():
            row = s.get(ReplyJob, job_id)
            if row and row.status == "processing":
                row.read_done = True

    def begin_send(self, job_id, part, return_settings=False):
        # A send journal is committed before touching Telegram. On restart an
        # unfinished request becomes unknown, never an automatic duplicate.
        with session() as s, s.begin():
            j = s.get(ReplyJob, job_id)
            if not j or j.status != "processing":
                return None
            w = s.scalar(
                select(Worker).where(Worker.id == j.worker_id).with_for_update()
            )
            p, a = s.get(ReplyProfile, j.worker_id), s.get(ReplyAccount, j.account_id)
            c, d = _connection(s, a), s.get(ReplyDialog, (j.account_id, j.peer_id))
            if not (
                allowed(w)
                and traffer_autoresponder_feature_enabled_tx(s, w.tg_id)
                and not _access_denied(s, w.id)
                and p
                and p.enabled
                and p.revision == j.revision
                and p.active_account_id == j.account_id
                and a
                and a.worker_id == j.worker_id
                and not _primary(s, a.tg_id)
                and c
                and c.id == j.connection_id
                and c.enabled
                and c.can_reply
                and d
                and utc(d.last_incoming_at) >= now() - timedelta(hours=24)
            ):
                j.status = "cancelled"
                return None
            from autoresponder_links import response_link_tx

            if not response_link_tx(s, j, p):
                return None
            from autoresponder_policy import block_job

            if block_job(s, j, a, w):
                return None
            from autoresponder_policy import repeat_job_reason

            reason = repeat_job_reason(s, j, now())
            if reason:
                j.status, j.error = "cancelled", reason
                return None
            from traffic_link_policy import access as link_access, clean_reply_settings, reply_links_current

            settings = json.loads(j.settings)
            if not reply_links_current(s, w.id, settings, include_text=j.reply_step == 0):
                j.status, j.error = "cancelled", "В автоответе есть недействительная ссылка Proxima Hub."
                return None
            if not link_access(s, w.tg_id).existing_allowed:
                settings = clean_reply_settings(s, w.id, settings)
                j.settings = json.dumps(settings, ensure_ascii=False)
            if part in {"url", "button"} and not settings["button_url"]:
                j.status, j.error = "cancelled", "Нет действующей ссылки оффера для автоответа."
                return None
            delivery = ReplyDelivery(
                id=uuid4().hex,
                job_id=j.id,
                worker_id=j.worker_id,
                part=part,
                created_at=now(),
            )
            s.add(delivery)
            from autoresponder_admin_store import journal_auto

            journal_auto(s, delivery, j)
            try:
                with s.begin_nested():
                    from autoresponder_analytics import begin

                    begin(s, delivery, j)
            except Exception:
                LOG.exception(
                    "[autoresponder] Could not record conversion target; sending preserved"
                )
            j.status = "sending"
            return (
                dict(id=delivery.id, settings=settings,
                     connection_stamp=_connection_stamp(s, j.connection_id))
                if return_settings
                else delivery.id
            )

    def finish_send(
        self,
        delivery_id,
        status,
        message_id=None,
        error="",
        retry_after=0,
        telegram_date=None,
    ):
        with session() as s, s.begin():
            r = s.get(ReplyDelivery, delivery_id)
            j = s.get(ReplyJob, r.job_id)
            s.scalar(select(Worker).where(Worker.id == j.worker_id).with_for_update())
            d = s.get(ReplyDialog, (j.account_id, j.peer_id))
            r.status, r.message_id, r.error = status, message_id, error[:800]
            try:
                with s.begin_nested():
                    from autoresponder_analytics import finish

                    finish(s, r, telegram_date)
            except Exception:
                LOG.exception(
                    "[autoresponder] Could not finalize conversion target; delivery preserved"
                )
            from autoresponder_models import ReplyOutgoing

            outgoing = s.get(ReplyOutgoing, delivery_id)
            if outgoing:
                outgoing.status, outgoing.error, outgoing.finished_at = (
                    status,
                    error[:800],
                    now(),
                )
                outgoing.message_ids = json.dumps([message_id] if message_id else [])
                outgoing.telegram_date = telegram_date
            j.error = error[:800]
            if status == "sent":
                if r.part == "text":
                    j.reply_step, d.reply_step = 1, 1
                    p = s.get(ReplyProfile, j.worker_id)
                    j.status = (
                        "queued"
                        if p and p.enabled and p.revision == j.revision
                        else "cancelled"
                    )
                    j.available_at = now()
                else:
                    j.status, d.reply_state, d.reply_step = "sent", "replied", 2
            elif status == "rate_limited":
                j.status, j.available_at = (
                    "queued",
                    now() + timedelta(seconds=max(1, retry_after)),
                )
            else:
                j.status, d.reply_state = status, status

    def history(self, tg_id, page=0):
        with session() as s:
            w = _worker(s, tg_id=tg_id, lock=False)
            total = (
                s.scalar(
                    select(func.count())
                    .select_from(ReplyDelivery)
                    .where(ReplyDelivery.worker_id == w.id)
                )
                or 0
            )
            page = min(max(0, page), max(0, (total - 1) // 6))
            rows = s.execute(
                select(ReplyDelivery, ReplyJob)
                .join(ReplyJob, ReplyJob.id == ReplyDelivery.job_id)
                .where(ReplyDelivery.worker_id == w.id)
                .order_by(ReplyDelivery.created_at.desc(), ReplyDelivery.id.desc())
                .offset(page * 6)
                .limit(6)
            ).all()
            result = []
            for delivery, job in rows:
                d = s.get(ReplyDialog, (job.account_id, job.peer_id))
                result.append(
                    dict(
                        account_id=job.account_id,
                        peer_id=job.peer_id,
                        username=d.username if d else None,
                        status=delivery.status,
                        part=delivery.part,
                        at=utc(delivery.created_at),
                        error=delivery.error,
                    )
                )
            return result, page, total

    def notice_result(self, notice_id, status, retry_after=0):
        with session() as s, s.begin():
            r = s.get(ReplyNotice, notice_id)
            if status == "queued" and r.status == "processing_urgent":
                status = "queued_urgent"
            r.status, r.available_at = (
                status,
                now() + timedelta(seconds=max(1, retry_after)),
            )

    def notice_allowed(self, tg_id, callback=None, text=None):
        # All queued notices must be reauthorised, including messages without
        # keyboards (access-change notifications and pairing confirmations).
        if callback and not callback.startswith("ar:"):
            return is_owner(tg_id)
        if is_owner(tg_id):
            return True
        with session() as s:
            worker = s.scalar(select(Worker).where(Worker.tg_id == tg_id))
            if worker and (not allowed(worker)
                           or not traffer_autoresponder_feature_enabled_tx(s, tg_id)):
                return False
            if not callback and text == PAIRING_CONFIRMED_TEXT:
                # A work account need not have its own Proxima membership.
                # Only its current, eligible primary account can authorise it.
                account = s.get(ReplyAccount, tg_id)
                primary = s.get(Worker, account.worker_id) if account and account.worker_id else None
                profile = s.get(ReplyProfile, primary.id) if primary else None
                return bool(profile and profile.active_account_id == tg_id
                            and allowed(primary)
                            and traffer_autoresponder_feature_enabled_tx(s, primary.tg_id)
                            and not _access_denied(s, primary.id))
            # A personal autoresponder ban must itself still be communicated
            # to a worker whose platform mode includes the autoresponder.
            return bool(worker and (not callback or not _access_denied(s, worker.id)))

    def recover(self):
        with session() as s, s.begin():
            for r in s.scalars(
                select(ReplyDelivery).where(ReplyDelivery.status == "sending")
            ):
                r.status, r.error = (
                    "unknown",
                    "Процесс остановлен во время запроса Telegram. Повтор отключён.",
                )
                j = s.get(ReplyJob, r.job_id)
                j.status, j.error = "unknown", r.error
                d = s.get(ReplyDialog, (j.account_id, j.peer_id))
                if d:
                    d.reply_state = "unknown"
            s.execute(
                update(ReplyJob)
                .where(ReplyJob.status == "processing")
                .values(status="queued")
            )
            s.execute(
                update(ReplyInbox)
                .where(ReplyInbox.status == "processing")
                .values(status="queued")
            )
            from autoresponder_admin_store import recover

            recover(s)
            # A bot notification can tolerate retry; actual account sends cannot.
            s.execute(
                update(ReplyNotice)
                .where(ReplyNotice.status.in_(("processing", "processing_urgent")))
                .values(status=case((ReplyNotice.status == "processing_urgent", "queued_urgent"), else_="queued"))
            )

    def cleanup(self):
        with session() as s, s.begin():
            s.execute(
                delete(ReplyPairing).where(
                    ReplyPairing.status != "approval_pending",
                    ReplyPairing.expires_at < now() - timedelta(days=1)
                )
            )
            s.execute(
                delete(ReplyInbox).where(
                    ReplyInbox.status.in_(["done", "failed"]),
                    ReplyInbox.available_at < now() - timedelta(days=7),
                )
            )
            s.execute(
                delete(ReplyNotice).where(
                    ReplyNotice.status.in_(["sent", "failed"]),
                    ReplyNotice.available_at < now() - timedelta(days=7),
                )
            )


class Pacer:
    def __init__(self):
        self.lock = asyncio.Lock()
        self.next_at = 0.0

    async def wait(self):
        async with self.lock:
            delay = self.next_at - time.monotonic()
            while delay > 0:
                await asyncio.sleep(delay)
                delay = self.next_at - time.monotonic()
            self.next_at = (
                time.monotonic() + 0.25
            )  # Headroom for the main UI and other services.

    def postpone(self, seconds):
        self.next_at = max(self.next_at, time.monotonic() + seconds)


class Automation:
    def __init__(self, repo=None):
        self.repo = repo or Repository()
        self.pacer = Pacer()
        self.notice_pacer = Pacer()
        self._resume = asyncio.Event()
        self._resume.set()
        self._run_task = None

    async def run_isolated(self, bot, retry_delay=10):
        """Restart this optional subsystem without stopping main polling."""
        while True:
            await self._resume.wait()
            self._run_task = asyncio.create_task(
                self.run(bot), name="account_automation_runtime"
            )
            try:
                await self._run_task
                raise RuntimeError("Account automation returned unexpectedly")
            except asyncio.CancelledError:
                if asyncio.current_task().cancelling():
                    raise
                if self._resume.is_set():
                    LOG.warning(
                        "[autoresponder] Worker cancelled; restarting automation only"
                    )
            except Exception:
                LOG.exception(
                    "[autoresponder] Runtime unavailable; main polling continues"
                )
                await asyncio.sleep(retry_delay)
            finally:
                self._run_task = None

    async def pause_for_reset(self):
        self._resume.clear()
        task = self._run_task
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        from autoresponder_admin import ADMIN_ENGINE

        await ADMIN_ENGINE.close()

    def resume_after_reset(self):
        self._resume.set()

    async def refresh(self, bot, connection_id, update_id=0):
        stamp = await run_db(self.repo.connection_state, connection_id)
        try:
            remote = await bot.get_business_connection(connection_id, request_timeout=8)
        except (TelegramBadRequest, TelegramForbiddenError, TelegramNotFound) as exc:
            reason = _connection_error_reason(exc)
            if reason or not isinstance(exc, TelegramNotFound):
                await run_db(self.repo.reject_connection, connection_id, stamp, reason)
            raise
        if remote.id != connection_id:
            raise ReplyError("Telegram вернул другое подключение.")
        await run_db(self.repo.observe_connection, remote, update_id, stamp)
        return remote

    async def recheck_rejected_send(self, bot, connection_id, stamp, exc):
        reason = _connection_error_reason(exc)
        if reason:
            await run_db(self.repo.reject_connection, connection_id, stamp, reason)
            return
        try:
            await self.pacer.wait()
            await self.refresh(bot, connection_id)
        except (TelegramAPIError, OSError, asyncio.TimeoutError):
            LOG.warning("[autoresponder] Connection recheck failed after rejected send")

    async def reject_invalid_connection(self, state, exc):
        # Read and typing have their own limits. Only an invalid connection
        # proves that replies must stop when an optional action fails.
        reason = _connection_error_reason(exc, allow_access_denied=False)
        if reason is None:
            return False
        return await run_db(
            self.repo.reject_connection,
            state["connection_id"],
            state["connection_stamp"],
            reason,
        )

    async def process_inbox(self, bot, row):
        missing = await run_db(self.repo.apply_inbox, row["id"])
        if missing:
            await self.pacer.wait()
            try:
                await self.refresh(
                    bot, missing, json.loads(row["payload"]).get("update_id", 0)
                )
            except (TelegramAPIError, OSError, asyncio.TimeoutError):
                await run_db(self.repo.retry_inbox, row["id"])
                return
            await run_db(self.repo.apply_inbox, row["id"])

    async def process_job(self, bot, row):
        state = await run_db(self.repo.job_state, row["id"])
        if not state:
            return
        if state["can_read"] and not state["read_done"]:
            await self.pacer.wait()
            state = await run_db(
                self.repo.job_state, row["id"], include_connection_stamp=True
            )
            if not state:
                return
            try:
                await bot.read_business_message(
                    business_connection_id=state["connection_id"],
                    chat_id=state["peer_id"],
                    message_id=state["incoming_id"],
                    request_timeout=8,
                )
            except TelegramRetryAfter as exc:
                self.pacer.postpone(float(exc.retry_after))
            except (TelegramBadRequest, TelegramForbiddenError, TelegramNotFound) as exc:
                if await self.reject_invalid_connection(state, exc):
                    return
            except TelegramAPIError:
                pass
            await run_db(self.repo.note_read, row["id"])
        if utc(state["due_at"]) > now():
            await self.pacer.wait()
            state = await run_db(
                self.repo.job_state, row["id"], include_connection_stamp=True
            )
            if not state:
                return
            try:
                await bot.send_chat_action(
                    chat_id=state["peer_id"],
                    business_connection_id=state["connection_id"],
                    action="typing",
                    request_timeout=8,
                )
            except TelegramRetryAfter as exc:
                self.pacer.postpone(float(exc.retry_after))
            except (TelegramBadRequest, TelegramForbiddenError, TelegramNotFound) as exc:
                if await self.reject_invalid_connection(state, exc):
                    return
            except TelegramAPIError:
                pass
            delay = max(0, min(4.5, (utc(state["due_at"]) - now()).total_seconds()))
            await run_db(self.repo.reschedule, row["id"], delay, True)
            return
        settings = json.loads(state["settings"])
        use_button = settings["use_button"] and state["reply_step"] == 0
        part = (
            "button" if use_button else ("text" if state["reply_step"] == 0 else "url")
        )
        await self.pacer.wait()
        prepared = await run_db(self.repo.begin_send, row["id"], part, True)
        if not prepared:
            return
        delivery, settings = prepared["id"], prepared["settings"]
        text = settings["button_url"] if part == "url" else settings["reply_text"]
        keyboard = (
            InlineKeyboardMarkup(
                inline_keyboard=[
                    [
                        InlineKeyboardButton(
                            text=settings["button_text"], url=settings["button_url"]
                        )
                    ]
                ]
            )
            if use_button
            else None
        )
        try:
            result = await bot.send_message(
                chat_id=state["peer_id"],
                business_connection_id=state["connection_id"],
                direct_messages_topic_id=state["topic_id"],
                text=text,
                reply_markup=keyboard,
                parse_mode=None,
                link_preview_options=LinkPreviewOptions(is_disabled=True),
                request_timeout=10,
            )
        except TelegramRetryAfter as exc:
            self.pacer.postpone(float(exc.retry_after))
            await run_db(
                self.repo.finish_send,
                delivery,
                "rate_limited",
                error=str(exc),
                retry_after=exc.retry_after,
            )
        except (TelegramBadRequest, TelegramForbiddenError, TelegramNotFound) as exc:
            await run_db(self.repo.finish_send, delivery, "failed", error=str(exc))
            await self.recheck_rejected_send(
                bot, state["connection_id"], prepared["connection_stamp"], exc
            )
        except (Exception, asyncio.CancelledError) as exc:
            await run_db(
                self.repo.finish_send,
                delivery,
                "unknown",
                error=str(exc) or "Запрос прерван. Результат неизвестен.",
            )
            if isinstance(exc, asyncio.CancelledError):
                raise
        else:
            await run_db(
                self.repo.finish_send,
                delivery,
                "sent",
                message_id=result.message_id,
                telegram_date=result.date,
            )

    async def process_notice(self, bot, row):
        await self.notice_pacer.wait()
        if not await run_db(
            self.repo.notice_allowed, row["chat_id"], row["callback"], row["text"]
        ):
            await run_db(self.repo.notice_result, row["id"], "cancelled")
            return
        keyboard = (
            InlineKeyboardMarkup(
                inline_keyboard=[
                    [
                        InlineKeyboardButton(
                            text="◎ Открыть автоответчик"
                            if row["callback"] == "ar:home"
                            else "◎ Открыть привязку аккаунта"
                            if row["callback"] == "ar:pair_status"
                            else "◎ Рассмотреть заявку"
                            if row["callback"].startswith("ara:pair:")
                            else "▣ Управление автоответчиком"
                            if row["callback"] == "ara:home"
                            else "◎ Траффер и рабочий аккаунт"
                            if row["callback"].startswith("ara:card:")
                            else "Открыть статистику траффера"
                            if row["callback"].startswith("ars:ranked:")
                            else "📨 Открыть рассылку"
                            if row["callback"].startswith("arc:view:")
                            else "✓ Подтвердить аккаунт",
                            callback_data=row["callback"],
                        )
                    ]
                ]
            )
            if row["callback"]
            else None
        )
        try:
            await bot.send_message(
                chat_id=row["chat_id"],
                text=row["text"],
                reply_markup=keyboard,
                parse_mode="HTML",
                request_timeout=8,
            )
        except TelegramRetryAfter as exc:
            self.notice_pacer.postpone(float(exc.retry_after))
            await run_db(self.repo.notice_result, row["id"], "queued", exc.retry_after)
        except (TelegramBadRequest, TelegramForbiddenError):
            await run_db(self.repo.notice_result, row["id"], "failed")
        except TelegramAPIError:
            await run_db(self.repo.notice_result, row["id"], "queued", 30)
        else:
            await run_db(self.repo.notice_result, row["id"], "sent")

    async def worker(self, bot, queues, wake, *, urgent=None):
        while True:
            worked = False
            for model, processor in queues:
                try:
                    row = await run_db(self.repo.claim, model, urgent=urgent)
                except Exception:
                    LOG.exception("[autoresponder] Queue claim failed")
                    await asyncio.sleep(1)
                    continue
                if row:
                    worked = True
                    try:
                        await processor(bot, row)
                    except asyncio.CancelledError:
                        raise
                    except Exception:
                        LOG.exception(
                            "[autoresponder] Background %s failed", model.__tablename__
                        )
                        if model is ReplyInbox:
                            await run_db(self.repo.retry_inbox, row["id"])
                        elif model is ReplyJob:
                            await run_db(self.repo.reschedule, row["id"], 5)
                        else:
                            await run_db(
                                self.repo.notice_result, row["id"], "queued", 30
                            )
            if not worked:
                await wait_for_work(wake)

    async def run(self, bot):
        await run_db(self.repo.recover)

        async def maintenance():
            while True:
                await run_db(self.repo.cleanup)
                await asyncio.sleep(3600)

        business_queues = ((ReplyInbox, self.process_inbox), (ReplyJob, self.process_job))
        notice_queue = ((ReplyNotice, self.process_notice),)
        business, urgent, regular = asyncio.Event(), asyncio.Event(), asyncio.Event()
        checks = {
            business: or_(due(ReplyInbox, ReplyInbox.status == "queued"),
                          due(ReplyJob, ReplyJob.status == "queued")),
            urgent: due(ReplyNotice, ReplyNotice.status == "queued_urgent"),
            regular: due(ReplyNotice, ReplyNotice.status == "queued"),
        }
        tasks = [
            asyncio.create_task(self.worker(bot, business_queues, business), name=f"autoresponder_worker_{i}")
            for i in range(4)
        ]
        tasks.append(asyncio.create_task(
            signal_due_queues(run_db, checks, clock=now, interval=0.5), name="autoresponder_queue_poll"
        ))
        tasks.extend(
            asyncio.create_task(
                self.worker(bot, notice_queue, urgent, urgent=True), name=f"autoresponder_urgent_notice_{i}"
            )
            for i in range(2)
        )
        tasks.append(asyncio.create_task(
            self.worker(bot, notice_queue, regular, urgent=False), name="autoresponder_notice"
        ))
        tasks.append(asyncio.create_task(maintenance(), name="autoresponder_cleanup"))
        from autoresponder_admin import ADMIN_ENGINE, AdminEngine
        from autoresponder_requests import REQUEST_STORE

        request_engine = AdminEngine(REQUEST_STORE)
        tasks.append(
            asyncio.create_task(
                request_engine.run(bot), name="autoresponder_after_request"
            )
        )
        tasks.append(
            asyncio.create_task(ADMIN_ENGINE.run(bot), name="autoresponder_campaigns")
        )
        from autoresponder_links import LINK_ENGINE

        tasks.append(
            asyncio.create_task(
                LINK_ENGINE.run(bot), name="autoresponder_link_replacement"
            )
        )

        async def conversion_backfill():
            from autoresponder_analytics import backfill, queue_conversion_alerts

            batch_limit = 100
            next_alert_check = 0.0
            while True:
                try:
                    batch_size = await run_db(backfill, batch_limit)
                    if batch_size < batch_limit and time.monotonic() >= next_alert_check:
                        # Wait for historical analytics to catch up before the
                        # first scan, then check again even without new traffic.
                        next_alert_check = time.monotonic() + 300
                        await run_db(queue_conversion_alerts)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    LOG.exception("[autoresponder] Conversion maintenance failed")
                await asyncio.sleep(5)

        tasks.append(
            asyncio.create_task(
                conversion_backfill(), name="autoresponder_conversion_history"
            )
        )
        try:
            await asyncio.gather(*tasks)
        finally:
            for task in tasks:
                if not task.done() and not task.cancelling():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            await ADMIN_ENGINE.close()
            await request_engine.close()


AUTOMATION = Automation()
