"""Opt-in personal offer link replacement; independent of Business reply mode."""

from __future__ import annotations

import asyncio
from datetime import timedelta
import html
import json
import logging
from uuid import uuid4

from aiogram.exceptions import (
    TelegramBadRequest,
    TelegramForbiddenError,
    TelegramRetryAfter,
)
from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError

from db import (
    InviteLinkRevocation,
    LinkPermission,
    Offer,
    Setting,
    Worker,
    WorkerOfferLink,
    session,
)
from autoresponder_models import (
    ReplyAccount,
    ReplyLinkAutomation as Auto,
    ReplyLinkJob as Job,
    ReplyProfile,
    ReplyWorkerAccess,
)
from autoresponder_service import (
    ReplyError,
    _notice,
    _primary,
    _worker,
    now,
    reply_link_automation_allowed,
    run_db,
)
from invite_link_rules import OFFER_TOTAL_LINKS_LIMIT, build_invite_link_name
from offer_tool_links import REPLY, active_links, assigned_link, known_offer_link, link_permissions, reply_manual_key, reply_offer, valid_link
from telegram_mutations import telegram_mutation_gate
from transition_posts import (
    normalize_url,
    replace_snapshot_link,
    utf16_length,
)
from transition_runtime import _record_link_history_tx

LOG = logging.getLogger(__name__)


def config(s, worker_id):
    row = s.get(Auto, worker_id)
    if row is None:
        row = Auto(worker_id=worker_id, updated_at=now())
        s.add(row)
        s.flush()
    return row


def own_source(s, worker_id, url):
    return known_offer_link(s, worker_id, url)[2] is not None


def queue(s, a, offer):
    row = s.scalar(
        select(Job).where(
            Job.worker_id == a.worker_id,
            Job.offer_id == offer.id,
            Job.version == a.version,
        )
    )
    if row:
        return row
    row = Job(
        id=uuid4().hex,
        worker_id=a.worker_id,
        offer_id=offer.id,
        channel_id=offer.channel_id,
        version=a.version,
        available_at=now(),
    )
    # The activation hook and the recovery scan may observe the same generation.
    try:
        with s.begin_nested():
            s.add(row)
            s.flush()
    except IntegrityError:
        row = s.scalar(
            select(Job).where(
                Job.worker_id == a.worker_id,
                Job.offer_id == offer.id,
                Job.version == a.version,
            )
        )
    return row


def queue_replacement_jobs(s, offer_id=None):
    # Do not hold config locks before inserting Worker-FK jobs: foreground
    # changes lock Worker first. Stale generations are checked by the runner.
    rows = s.scalars(
        select(Auto)
        .join(Worker)
        .join(ReplyProfile, ReplyProfile.worker_id == Worker.id)
        .where(
            Auto.enabled.is_(True),
            Worker.is_blocked.is_(False),
            ReplyProfile.active_account_id.is_not(None),
        )
    ).all()
    total = 0
    for a in rows:
        worker = s.get(Worker, a.worker_id)
        if not reply_link_automation_allowed(s, worker):
            continue
        profile = s.get(ReplyProfile, a.worker_id)
        target = reply_offer(s, profile)
        if target and (offer_id is None or target.id == offer_id):
            _, link, _ = known_offer_link(s, a.worker_id, profile.button_url)
            if not valid_link(link, a.worker_id, target):
                job = queue(s, a, target)
                if job.status == "done" or (job.status == "cancelled" and job.remote_state not in {"planned", "uncertain"}):
                    a.version += 1
                    queue(s, a, target)
                total += 1
    return total


def queue_activation_tx(s, offer):
    return queue_replacement_jobs(s, offer.id) if offer.is_open and offer.channel_id else 0


def snapshot_tx(s, worker_id):
    a = s.get(Auto, worker_id)
    status, reason = (a.status, a.reason) if a else ("off", "")
    offer = None
    access = s.get(ReplyWorkerAccess, worker_id)
    if a and a.enabled and access and access.link_resume_required:
        status, reason = "access_paused", "Включите автоответчик, чтобы возобновить автозамену."
    elif a and a.enabled:
        p = s.get(ReplyProfile, worker_id)
        offer = reply_offer(s, p) if p else None
        known, link, _ = known_offer_link(s, worker_id, p.button_url) if p else (False, None, None)
        if not offer:
            status, reason = (
                "waiting",
                a.reason or ("Сторонняя ссылка сохранена." if p and p.button_url and not known else
                             "Автозамена сохранена. Выберите ссылку открытого оффера."),
            )
        else:
            job = s.scalar(
                select(Job).where(
                    Job.worker_id == worker_id,
                    Job.offer_id == offer.id,
                    Job.version == a.version,
                )
            )
            if job and job.status in {"queued", "processing", "retry"}:
                status, reason = "pending", "Обновление ссылки в очереди."
            elif valid_link(link, worker_id, offer):
                status, reason = "ready", ""
            elif job and job.status in {"failed", "unknown"}:
                status, reason = "error", job.error
            else:
                status, reason = "pending", "Ожидаем обновления ссылки."
    return dict(
        auto_link_enabled=bool(a and a.enabled),
        auto_link_status=status,
        auto_link_reason=reason,
        auto_link_version=a.version if a else 0,
        auto_link_offer_id=offer.id if offer else None,
        auto_link_offer_title=offer.title if offer else "",
    )


def set_enabled(tg_id, enabled, expected_version):
    with session() as s, s.begin():
        w = _worker(s, tg_id=tg_id)
        a = s.get(Auto, w.id)
        if expected_version != (a.version if a else 0):
            raise ReplyError("Настройка уже изменена. Обновите экран автоответчика.")
        a = a or config(s, w.id)
        p = s.get(ReplyProfile, w.id)
        if enabled:
            if not p or not p.active_account_id:
                raise ReplyError("Сначала подключите рабочий аккаунт.")
            account = s.get(ReplyAccount, p.active_account_id)
            if not account or account.worker_id != w.id or _primary(s, account.tg_id):
                raise ReplyError("Подключите отдельный рабочий аккаунт траффера.")
            if not own_source(s, w.id, p.button_url):
                raise ReplyError(
                    "Укажите свою личную ссылку из оффера в поле «Ссылка». Ссылка другого траффера не подходит."
                )
        a.enabled, a.version, a.updated_at = bool(enabled), a.version + 1, now()
        a.status, a.reason = (
            ("waiting", "Ждёт открытия оффера.") if enabled else ("off", "")
        )
        s.execute(
            update(Job)
            .where(
                Job.worker_id == w.id, Job.status.in_(["queued", "processing", "retry"])
            )
            .values(status="cancelled", error="Настройка автозамены изменена.")
        )
        offer = reply_offer(s, p) if enabled and reply_link_automation_allowed(s, w) else None
        if offer:
            a.status, a.reason = "pending", "Обновление ссылки в очереди."
            queue(s, a, offer)


def manual_link_tx(s, worker_id, url):
    _, link, _ = known_offer_link(s, worker_id, url)
    offer = s.get(Offer, link.offer_id) if link else None
    key = reply_manual_key(worker_id)
    manual = s.scalar(select(Setting).where(Setting.key == key))
    if valid_link(link, worker_id, offer):
        if manual:
            manual.value = str(link.id)
        else:
            s.add(Setting(key=key, value=str(link.id)))
    elif manual:
        s.delete(manual)
    a = s.get(Auto, worker_id)
    if not a or not a.enabled:
        return
    a.version += 1
    a.updated_at = now()
    a.applied_offer_id = offer.id if valid_link(link, worker_id, offer) else None
    a.status = "ready" if a.applied_offer_id else "waiting"
    a.reason = ""
    s.execute(update(Job).where(Job.worker_id == worker_id, Job.status.in_(["queued", "retry"]))
              .values(status="cancelled", error="Ссылка изменена вручную."))


def response_link_tx(s, j, p):
    """Refresh only links in delayed replies, keeping their captured wording."""
    w = s.get(Worker, j.worker_id)
    if not reply_link_automation_allowed(s, w):
        j.status = "cancelled"
        return False
    a = s.get(Auto, j.worker_id)
    if not a or not a.enabled:
        return True
    offer = reply_offer(s, p)
    if not offer:
        # Replacement never guesses a target with zero/multiple open offers.
        return True
    _, link, _ = known_offer_link(s, j.worker_id, p.button_url)
    if not valid_link(link, j.worker_id, offer):
        job = queue(s, a, offer)
        if job.status == "done":
            a.version += 1
            job = queue(s, a, offer)
        if job.status in {"failed", "unknown", "cancelled"}:
            j.status, j.error = "cancelled", "Нет действующей ссылки оффера для автоответа."
            return False
        j.status, j.available_at = "queued", now() + timedelta(seconds=2)
        return False
    settings = json.loads(j.settings)
    old = settings["button_url"]
    # Step 1 means the text was already delivered and only the URL remains.
    # Keep that historical text intact; it is no longer an outgoing payload.
    if j.reply_step == 0:
        settings["reply_text"] = replace_snapshot_link(
            dict(kind="text", text=settings["reply_text"], entities=[]),
            old,
            p.button_url,
        ).snapshot["text"]
        if utf16_length(settings["reply_text"]) > 4096:
            j.status, j.error = (
                "failed",
                "Ожидающий текст после замены ссылки длиннее 4096 знаков.",
            )
            w = s.get(Worker, j.worker_id)
            if reply_link_automation_allowed(s, w):
                _notice(
                    s,
                    w.tg_id,
                    "! Не удалось отправить ожидающий автоответ: после замены ссылки текст длиннее 4096 знаков.",
                    "ar:home",
                )
            return False
    settings["button_url"] = p.button_url
    j.settings = json.dumps(settings, ensure_ascii=False)
    return True


def _cleanup(s, j):
    if not j.remote_url or j.remote_state in {"persisted", "cleanup"}:
        return
    exists = s.scalar(
        select(InviteLinkRevocation.id)
        .where(
            InviteLinkRevocation.chat_id == j.channel_id,
            InviteLinkRevocation.invite_link == j.remote_url,
        )
        .limit(1)
    )
    if not exists:
        s.add(
            InviteLinkRevocation(
                chat_id=j.channel_id,
                invite_link=j.remote_url,
                attempts=0,
                last_error="",
                next_attempt_at=None,
            )
        )
    j.remote_state = "cleanup"


def cancel_worker_link_jobs_tx(s, worker_id):
    auto = s.get(Auto, worker_id)
    if auto:
        auto.version += 1
    for job in s.scalars(select(Job).where(Job.worker_id == worker_id,
                         Job.status.in_(["queued", "processing", "retry"]))):
        _cleanup(s, job)
        job.status, job.error = "cancelled", "Доступ к автоответчику отозван."


class LinkStore:
    def reconcile(self, restart=False):
        if restart:
            # Commit job recovery before acquiring any Worker/config locks.
            with session() as s, s.begin():
                for j in s.scalars(select(Job).where(Job.status == "processing")):
                    j.status = (
                        "unknown"
                        if j.remote_state in {"planned", "uncertain"}
                        else "queued"
                    )
                    if j.status == "unknown":
                        j.remote_state = "uncertain"
                        j.error = (
                            "Создание ссылки было прервано; повтор не выполняется."
                        )
        with session() as s, s.begin():
            # Older builds used this status only for temporary automatic stops.
            active_workers = select(Worker.id).where(Worker.is_approved.is_(True), Worker.is_blocked.is_(False))
            s.execute(update(Auto).where(Auto.enabled.is_(False), Auto.status == "multiple",
                                         Auto.worker_id.in_(active_workers))
                      .values(enabled=True, status="waiting", reason=""))
        with session() as s, s.begin():
            queue_replacement_jobs(s)
            active = list(s.scalars(select(Auto).where(Auto.enabled.is_(True))))
            for a in active:
                p = s.get(ReplyProfile, a.worker_id)
                w = s.get(Worker, a.worker_id)
                if not p or not reply_link_automation_allowed(s, w):
                    continue
                known, _, source_offer = known_offer_link(s, a.worker_id, p.button_url)
                if known and source_offer is not None and not reply_offer(s, p) and a.status != "choose_offer":
                    a.status = "choose_offer"
                    a.reason = "Ссылка недоступна. Выберите ссылку открытого оффера в профиле автоответчика."
                    _notice(s, w.tg_id, a.reason, "ar:home")
            for j in s.scalars(select(Job).where(Job.remote_state == "created")):
                a = s.get(Auto, j.worker_id)
                w = s.get(Worker, j.worker_id)
                p = s.get(ReplyProfile, j.worker_id)
                offer = reply_offer(s, p) if p else None
                if (
                    not a
                    or not a.enabled
                    or not reply_link_automation_allowed(s, w)
                    or not offer
                    or offer.id != j.offer_id
                    or a.version != j.version
                ):
                    _cleanup(s, j)
                    j.status = "cancelled"

    def claim(self):
        with session() as s, s.begin():
            j = s.scalar(
                select(Job)
                .where(Job.status.in_(["queued", "retry"]), Job.available_at <= now())
                .order_by(Job.available_at, Job.id)
                .limit(1)
                .with_for_update(skip_locked=True)
            )
            if not j:
                return None
            j.status, j.attempts = "processing", j.attempts + 1
            return j.id

    def context(self, key, planning=False):
        with session() as s, s.begin():
            j = s.get(Job, key)
            if not j or j.status != "processing":
                return None
            w = s.scalar(
                select(Worker).where(Worker.id == j.worker_id).with_for_update()
            )
            a = s.get(Auto, j.worker_id)
            p = s.get(ReplyProfile, j.worker_id)
            offer = reply_offer(s, p) if p else None
            if not (
                reply_link_automation_allowed(s, w)
                and a
                and a.enabled
                and a.version == j.version
                and p
                and p.active_account_id
                and offer
                and offer.id == j.offer_id
            ):
                _cleanup(s, j)
                j.status = "cancelled"
                return None
            mode = (
                "direct" if offer.billing_basis == "subscriber" else "approval_required"
            )
            links = s.scalars(
                select(WorkerOfferLink)
                .where(
                    WorkerOfferLink.worker_id == w.id,
                    WorkerOfferLink.offer_id == offer.id,
                    WorkerOfferLink.is_active.is_(True),
                    WorkerOfferLink.revoked_at.is_(None),
                )
                .order_by(WorkerOfferLink.id)
            ).all()
            valid = [
                item
                for item in links
                if valid_link(item, w.id, offer)
            ]
            link = next(
                (
                    item
                    for item in valid
                    if normalize_url(item.invite_link) == normalize_url(p.button_url)
                ),
                valid[0] if valid else None,
            )
            link = assigned_link(s, w.id, offer, REPLY) or link
            if not link and links:
                if len({item.invite_link for item in links}) >= link_permissions(s, w.id, offer.id)[0]:
                    raise ReplyError("Достигнут лимит ссылок. Проверьте режим входа или освободите место в оффере.")
            if (
                not link
                and s.scalar(
                    select(func.count())
                    .select_from(WorkerOfferLink)
                    .where(
                        WorkerOfferLink.offer_id == offer.id,
                        WorkerOfferLink.is_active.is_(True),
                    )
                )
                >= OFFER_TOTAL_LINKS_LIMIT
            ):
                raise ReplyError("В оффере достигнут общий лимит ссылок.")
            if planning and not link and not j.remote_url:
                if j.remote_state in {"planned", "uncertain"}:
                    raise ReplyError(
                        "Результат предыдущего создания ссылки неизвестен. Получите ссылку вручную и повторно включите автозамену."
                    )
                j.remote_state = "planned"
            return dict(
                id=j.id,
                worker_id=w.id,
                worker_name=w.display_name or w.username or f"ID{w.tg_id}",
                offer_id=offer.id,
                channel_id=offer.channel_id,
                mode=mode,
                version=a.version,
                link_url=link.invite_link if link else None,
                remote_url=j.remote_url,
            )

    def checkpoint(self, key, url):
        with session() as s, s.begin():
            j = s.get(Job, key)
            if not j:
                raise ReplyError("Задание автозамены удалено.")
            j.remote_url, j.remote_state = url, "created"

    def orphan(self, channel_id, url):
        with session() as s, s.begin():
            if not s.scalar(
                select(InviteLinkRevocation.id)
                .where(
                    InviteLinkRevocation.chat_id == channel_id,
                    InviteLinkRevocation.invite_link == url,
                )
                .limit(1)
            ):
                s.add(
                    InviteLinkRevocation(
                        chat_id=channel_id,
                        invite_link=url,
                        attempts=0,
                        last_error="",
                        next_attempt_at=None,
                    )
                )

    def apply(self, key):
        with session() as s, s.begin():
            j = s.get(Job, key)
            if not j:
                return
            offer = s.scalar(
                select(Offer).where(Offer.id == j.offer_id).with_for_update()
            )
            w = s.scalar(
                select(Worker).where(Worker.id == j.worker_id).with_for_update()
            )
            a = s.scalar(
                select(Auto).where(Auto.worker_id == j.worker_id).with_for_update()
            )
            p = s.get(ReplyProfile, j.worker_id)
            target = reply_offer(s, p) if p else None
            if not (
                j.status == "processing"
                and offer
                and target
                and target.id == j.offer_id
                and reply_link_automation_allowed(s, w)
                and a
                and a.enabled
                and a.version == j.version
                and p
                and p.active_account_id
            ):
                _cleanup(s, j)
                j.status = "cancelled"
                return
            mode = (
                "direct" if offer.billing_basis == "subscriber" else "approval_required"
            )
            links = s.scalars(
                select(WorkerOfferLink)
                .where(
                    WorkerOfferLink.worker_id == w.id,
                    WorkerOfferLink.offer_id == offer.id,
                    WorkerOfferLink.is_active.is_(True),
                    WorkerOfferLink.revoked_at.is_(None),
                    WorkerOfferLink.expected_join_mode == mode,
                    WorkerOfferLink.mode_mismatch.is_(False),
                )
                .order_by(WorkerOfferLink.id)
            ).all()
            links = [item for item in links if valid_link(item, w.id, offer)]
            link = next(
                (
                    item
                    for item in links
                    if normalize_url(item.invite_link) == normalize_url(p.button_url)
                ),
                links[0] if links else None,
            )
            link = assigned_link(s, w.id, offer, REPLY) or link
            if not link:
                if j.remote_state != "created" or not j.remote_url:
                    raise ReplyError("Telegram не вернул личную ссылку.")
                if len({item.invite_link for item in active_links(s, w.id, offer)}) >= link_permissions(s, w.id, offer.id)[0]:
                    raise ReplyError("Достигнут личный лимит ссылок оффера.")
                total = s.scalar(
                    select(func.count())
                    .select_from(WorkerOfferLink)
                    .where(
                        WorkerOfferLink.offer_id == offer.id,
                        WorkerOfferLink.is_active.is_(True),
                    )
                )
                if total >= OFFER_TOTAL_LINKS_LIMIT:
                    raise ReplyError("В оффере достигнут общий лимит ссылок.")
                link = WorkerOfferLink(
                    worker_id=w.id,
                    offer_id=offer.id,
                    invite_link=j.remote_url,
                    invite_code=j.remote_url.rsplit("+", 1)[-1],
                    link_name=build_invite_link_name(
                        w.display_name or w.username, w.id, 1
                    ),
                    expected_join_mode=mode,
                    observed_join_mode=mode,
                    mode_verified_at=now(),
                    mode_mismatch=False,
                    creation_request_key="ar-link:" + j.id,
                )
                s.add(link)
                s.flush()
                permission = s.scalar(
                    select(LinkPermission)
                    .where(
                        LinkPermission.worker_id == w.id,
                        LinkPermission.offer_id == offer.id,
                    )
                    .limit(1)
                )
                if permission is None:
                    default = s.scalar(
                        select(LinkPermission)
                        .where(
                            LinkPermission.worker_id == w.id,
                            LinkPermission.offer_id.is_(None),
                        )
                        .order_by(LinkPermission.id.desc())
                        .limit(1)
                    )
                    s.add(
                        LinkPermission(
                            worker_id=w.id,
                            offer_id=offer.id,
                            max_links=max(1, int(default.max_links or 1))
                            if default
                            else 1,
                        )
                    )
            old = p.button_url
            text = replace_snapshot_link(
                dict(kind="text", text=p.reply_text, entities=[]), old, link.invite_link
            ).snapshot["text"]
            if utf16_length(text) > 4096:
                raise ReplyError(
                    "После замены текст длиннее 4096 знаков. Сократите текст и повторно включите автозамену."
                )
            p.reply_text, p.button_url = text, link.invite_link
            manual = s.scalar(select(Setting).where(Setting.key == reply_manual_key(w.id)))
            if manual and manual.value != str(link.id):
                s.delete(manual)
            _record_link_history_tx(s, link)
            if j.remote_url == link.invite_link:
                j.remote_state = "persisted"
            else:
                _cleanup(s, j)
            j.status, j.error = "done", ""
            a.status, a.reason, a.applied_offer_id, a.updated_at = (
                "ready",
                "",
                offer.id,
                now(),
            )
            if (
                normalize_url(old) != normalize_url(link.invite_link)
                and reply_link_automation_allowed(s, w)
            ):
                _notice(
                    s,
                    w.tg_id,
                    "✓ <b>Ссылка автоответчика обновлена</b>\n\n"
                    f"Оффер: {html.escape(offer.title)}\n{html.escape(link.invite_link)}\n\n"
                    "Заменена личная ссылка и её копии в тексте. Остальные настройки сохранены.",
                    "ar:home",
                )

    def fail(self, key, error, retry=0, uncertain=False):
        with session() as s, s.begin():
            j = s.get(Job, key)
            if not j:
                return
            s.scalar(select(Worker).where(Worker.id == j.worker_id).with_for_update())
            if j.status not in {"processing"}:
                _cleanup(s, j)
                return
            a = s.get(Auto, j.worker_id)
            if uncertain:
                j.remote_state = "uncertain"
            if retry and j.attempts < 5 and j.status == "processing":
                j.status, j.available_at = "retry", now() + timedelta(seconds=retry)
                if j.remote_state == "planned":
                    j.remote_state = ""
                return
            _cleanup(s, j)
            j.status, j.error = ("unknown" if uncertain else "failed"), str(error)[:800]
            if a and a.version == j.version and a.enabled:
                a.status, a.reason = "error", j.error
                w = s.get(Worker, j.worker_id)
                if reply_link_automation_allowed(s, w):
                    _notice(
                        s,
                        w.tg_id,
                        "! <b>Не удалось обновить ссылку автоответчика</b>\n\n"
                        + html.escape(j.error)
                        + "\n\nПроверьте ссылку и повторно включите автозамену. Ответы для нового оффера ждут обновления ссылки.",
                        "ar:home",
                    )


class LinkEngine:
    def __init__(self):
        self.store = LinkStore()

    async def process(self, bot, key):
        async def operation():
            c = await run_db(self.store.context, key, True)
            if not c:
                return
            if not c["link_url"] and not c["remote_url"]:
                try:
                    invite = await bot.create_chat_invite_link(
                        chat_id=c["channel_id"],
                        name=build_invite_link_name(
                            c["worker_name"], c["worker_id"], 1
                        ),
                        creates_join_request=c["mode"] != "direct",
                        request_timeout=10,
                    )
                except (TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter):
                    raise
                except (Exception, asyncio.CancelledError):
                    await run_db(
                        self.store.fail,
                        key,
                        "Telegram не подтвердил создание ссылки. Получите ссылку вручную и включите автозамену повторно.",
                        uncertain=True,
                    )
                    raise
                try:
                    await run_db(self.store.checkpoint, key, invite.invite_link)
                except Exception:
                    # The RPC succeeded, but its local checkpoint did not. Keep
                    # the known URL for the main durable revocation worker.
                    try:
                        await run_db(
                            self.store.orphan, c["channel_id"], invite.invite_link
                        )
                    except Exception:
                        # If SQL is unavailable, make one immediate cleanup
                        # attempt while still holding the shared mutation gate.
                        await bot.revoke_chat_invite_link(
                            chat_id=c["channel_id"],
                            invite_link=invite.invite_link,
                            request_timeout=10,
                        )
                    raise
                if bool(invite.creates_join_request) != (c["mode"] != "direct"):
                    raise ReplyError("Telegram вернул ссылку с другим режимом входа.")
            await run_db(self.store.apply, key)

        try:
            await telegram_mutation_gate.run(operation, priority=10)
        except TelegramRetryAfter as exc:
            await run_db(
                self.store.fail,
                key,
                "Ограничение Telegram. Повторю позже.",
                retry=max(1, exc.retry_after),
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            # Never put invite URLs or arbitrary server text in notices/logs.
            error = (
                str(exc)
                if isinstance(exc, ReplyError)
                else "Не удалось обновить ссылку. Проверьте права бота в канале оффера."
            )
            await run_db(self.store.fail, key, error)

    async def run(self, bot):
        await run_db(self.store.reconcile, True)
        loop = asyncio.get_running_loop()
        checked = loop.time()
        while True:
            if loop.time() - checked >= 5:
                await run_db(self.store.reconcile)
                checked = loop.time()
            key = await run_db(self.store.claim)
            if key:
                await self.process(bot, key)
            else:
                await asyncio.sleep(0.5)


LINK_ENGINE = LinkEngine()
