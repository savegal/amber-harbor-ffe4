"""Owner operations for account automation, on the main PostgreSQL database."""

from __future__ import annotations

import csv
import hashlib
import io
import json
import re
import secrets
import time
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from sqlalchemy import String, and_, case, cast, func, insert, literal, or_, select, update
from sqlalchemy.exc import IntegrityError

from db import Worker, session
from config import CFG
from teamlead_access import is_owner
from autoresponder_models import (
    ReplyAccount,
    ReplyAccountInfo,
    ReplyAlias,
    ReplyCampaign,
    ReplyCampaignAutomation,
    ReplyCampaignAudience,
    ReplyCampaignPost,
    ReplyConnection,
    ReplyContact,
    ReplyDelivery,
    ReplyDialog,
    ReplyJob,
    ReplyMassCampaign,
    ReplyOutgoing,
    ReplyPairing,
    ReplyProfile,
    ReplyWorkerAccess,
    ReplyRequestMessageConfig,
)
from autoresponder_service import (
    ReplyError,
    _cancel,
    _connection_stamp,
    _notice,
    _primary,
    _primary_expression,
    _worker,
    allowed,
    now,
    traffer_autoresponder_feature_enabled_tx,
    traffers_autoresponder_enabled_tx,
    utc,
)
from autoresponder_content import build_request
from autoresponder_presentation import responder_state
from autoresponder_policy import (
    blacklist_expression,
    broadcast_blocked_expression,
    broadcast_next_allowed,
    completed_reply_expression,
    image_post_in_flight_expression,
    recipient_reason,
)

BROADCAST_DELAY_MIN_SECONDS = 5
BROADCAST_DELAY_MAX_SECONDS = 20
MASS_DELAY_MIN_SECONDS = 3
MASS_DELAY_MAX_SECONDS = 10
AUTO_DELAY_MIN_SECONDS = 60
AUTO_DELAY_MAX_SECONDS = 23 * 3600 + 55 * 60
EDIT_CANCELLED = "Исключено изменёнными настройками рассылки."
MASS_LIMIT_MAX = 100_000


def editable_campaign(s, campaign, *, resuming=False):
    if not campaign or campaign.status not in {"draft", "paused"}:
        raise ReplyError("Сначала приостановите рассылку, затем измените настройки.")
    if campaign.status == "paused" and not resuming and s.get(ReplyMassCampaign, campaign.id):
        raise ReplyError("Настройки уже запущенной рассылки по всем сохранены. Для нового поста создайте новую рассылку.")
    if campaign.status == "paused" and s.scalar(select(ReplyOutgoing.id).where(
        ReplyOutgoing.campaign_id == campaign.id, ReplyOutgoing.status == "sending",
    ).limit(1)):
        raise ReplyError("Завершается начатая отправка. Обновите карточку через несколько секунд.")


def select_senders(s, campaign, selected, available):
    selected = sorted(set(selected))
    if campaign.status == "paused":
        previous = set(json.loads(campaign.senders))
        if any(aid not in available and aid not in previous for aid in selected):
            raise ReplyError("Один из выбранных аккаунтов недоступен.")
        rule = s.get(ReplyCampaignAutomation, campaign.id)
        if rule:
            old = json.loads(rule.bindings)
            rule.bindings = json.dumps({str(aid): old.get(str(aid), {}) if aid in previous
                else available[aid] for aid in selected})
    campaign.senders = json.dumps(selected)


def campaign_posts(s, key):
    return {str(row.account_id): row.content for row in s.scalars(
        select(ReplyCampaignPost).where(ReplyCampaignPost.campaign_id == key))}


def post_for(campaign, account_id, posts):
    return posts.get(str(account_id), campaign.content)


def validate_campaign_posts(s, campaign):
    posts = campaign_posts(s, campaign.id)
    selected = json.loads(campaign.senders)
    if not selected:
        raise ReplyError("Выберите рабочие аккаунты для рассылки.")
    for aid in selected:
        try:
            build_request(json.loads(post_for(campaign, aid, posts)))
        except ValueError as exc:
            raise ReplyError(f"Для аккаунта {aid} не задан пост. Добавьте общий пост или свой пост аккаунта.") from exc
    return posts


def sync_pending(s, campaign, senders):
    """Only untouched settings-excluded rows may re-enter the same queue.

    Sent, failed and uncertain attempts remain immutable deduplication evidence.
    A Telegram retry keeps its existing not-before time and attempt counter.
    """
    scope = ReplyOutgoing.campaign_id == campaign.id
    selected = json.loads(campaign.senders)
    posts = campaign_posts(s, campaign.id)
    s.execute(update(ReplyOutgoing).where(scope, ReplyOutgoing.status == "pending",
        ~ReplyOutgoing.account_id.in_(selected)).values(
            status="cancelled", error=EDIT_CANCELLED, finished_at=now()))
    for aid in selected:
        sender = senders.get(aid)
        if sender is None:
            continue
        same = and_(ReplyOutgoing.worker_id == sender["worker_id"],
            ReplyOutgoing.connection_id == sender["connection_id"],
            ReplyOutgoing.binding_revision == sender["binding_revision"])
        s.execute(update(ReplyOutgoing).where(scope, ReplyOutgoing.account_id == aid,
            ReplyOutgoing.status == "pending", ~same).values(
                status="cancelled", error=EDIT_CANCELLED, finished_at=now()))
        mutable = or_(ReplyOutgoing.status == "pending", and_(
            ReplyOutgoing.status == "cancelled", ReplyOutgoing.error == EDIT_CANCELLED,
            func.coalesce(ReplyOutgoing.attempts, 0) == 0))
        s.execute(update(ReplyOutgoing).where(scope, ReplyOutgoing.account_id == aid,
            same, mutable).values(content=post_for(campaign, aid, posts), status="pending", error="",
                finished_at=None, available_at=case(
                    (func.coalesce(ReplyOutgoing.attempts, 0) == 0, now()),
                    else_=ReplyOutgoing.available_at)))


def same_sender_binding(current, saved, *, require_ready=True):
    return bool(current and saved and (not require_ready or current.get("ready")) and all(
        current.get(key) == saved.get(key)
        for key in ("worker_id", "account_id", "connection_id", "binding_revision")
    ))


def _broadcast_delay(outgoing_id, attempts, *, mass=False):
    seed = f"broadcast-delay:{outgoing_id}:{attempts or 0}".encode()
    value = int.from_bytes(hashlib.sha256(seed).digest()[:8], "big")
    minimum, maximum = (
        (MASS_DELAY_MIN_SECONDS, MASS_DELAY_MAX_SECONDS)
        if mass else (BROADCAST_DELAY_MIN_SECONDS, BROADCAST_DELAY_MAX_SECONDS)
    )
    return minimum + value % (maximum - minimum + 1)


def _broadcast_ready(s, campaign_id, at, *, mass):
    # Read the durable journal so pausing or restarting cannot reset the gap.
    # A single campaign can use several work accounts; they share this pace.
    scope = (
        ReplyOutgoing.campaign_id == campaign_id,
        ReplyOutgoing.source == "broadcast",
    )
    if s.scalar(
        select(ReplyOutgoing.id)
        .where(*scope, ReplyOutgoing.status == "sending")
        .limit(1)
    ):
        return False
    attempted_at = func.coalesce(ReplyOutgoing.finished_at, ReplyOutgoing.attempted_at)
    last = s.execute(
        select(ReplyOutgoing.id, ReplyOutgoing.attempts, attempted_at)
        .where(*scope, ReplyOutgoing.attempted_at.is_not(None))
        .order_by(attempted_at.desc(), ReplyOutgoing.id.desc())
        .limit(1)
    ).first()
    return last is None or at >= utc(last[2]) + timedelta(
        seconds=_broadcast_delay(last.id, last.attempts, mass=mass)
    )


def _mass_recipients(account_ids, premium_only, at):
    contact, account, profile, conn = ReplyContact, ReplyAccount, ReplyProfile, ReplyConnection
    ranked = (
        select(
            contact.account_id, contact.peer_id, contact.username, contact.incoming_at,
            account.worker_id, conn.id.label("connection_id"), profile.binding_revision,
            func.row_number().over(
                partition_by=contact.peer_id,
                order_by=(contact.incoming_at.desc(), contact.account_id),
            ).label("rank"),
        )
        .select_from(contact)
        .join(account, account.tg_id == contact.account_id)
        .join(Worker, Worker.id == account.worker_id)
        .join(profile, and_(profile.worker_id == Worker.id, profile.active_account_id == account.tg_id))
        .join(conn, and_(conn.id == account.active_connection_id, conn.account_id == account.tg_id))
        .where(
            contact.account_id.in_(account_ids), contact.peer_id > 0,
            contact.incoming_at > at - timedelta(hours=24), contact.incoming_at <= at,
            ~blacklist_expression(contact.peer_id, contact.username),
            Worker.is_blocked.is_(False),
            or_(Worker.is_approved.is_(True), Worker.tg_id.in_([int(i) for i in CFG.ADMIN_IDS])),
            conn.enabled.is_(True), conn.can_reply.is_(True), ~_primary_expression(account.tg_id),
        )
    )
    if premium_only:
        ranked = ranked.where(contact.premium.is_(True))
    recipients = ranked.subquery()
    return select(recipients).where(recipients.c.rank == 1)


def owner(s, tg_id, lock=False):
    if not is_owner(tg_id):
        raise ReplyError("Этот раздел доступен только владельцу.")
    return _worker(s, tg_id=tg_id, lock=lock)


def data(row):
    if row is None:
        return None
    result = {c.name: getattr(row, c.name) for c in row.__table__.columns}
    for key in ("content", "senders", "message_ids"):
        if key in result:
            result[key] = json.loads(result[key])
    return result


def finish_outgoing(s, key, status, error="", messages=None, retry_after=0):
    """Record a send outcome inside the caller's transaction."""
    r = s.get(ReplyOutgoing, key, with_for_update=True)
    if not r or r.status != "sending":
        return
    r.status, r.error, r.finished_at = status, error[:800], now()
    if status == "pending":
        if (r.attempts or 0) >= 5:
            r.status = "failed"
        else:
            r.available_at = now() + timedelta(seconds=max(1, retry_after))
    if messages:
        r.message_ids = json.dumps([m.message_id for m in messages])
        r.telegram_date = min(utc(m.date) for m in messages)


def record_contact(s, account_id, payload):
    """Called under the account lock. Edited posts retain their original date."""
    if payload["sender"] == account_id:
        return
    key = (account_id, payload["peer"])
    contact = s.get(ReplyContact, key)
    incoming = datetime.fromtimestamp(payload["date"], timezone.utc)
    if contact is None:
        contact = ReplyContact(account_id=account_id, peer_id=payload["peer"])
        s.add(contact)
    if contact.incoming_at is None or utc(contact.incoming_at) <= incoming:
        contact.incoming_at = incoming
        contact.username, contact.name = payload["username"], payload["name"]
        contact.premium = payload.get("premium")
    username = (payload.get("username") or "").lower()
    if username:
        # A username can be reassigned. Never merge two Telegram IDs by alias.
        if s.get(ReplyAlias, (username, payload["peer"])) is None:
            # Different accounts can observe the same alias concurrently.
            try:
                with s.begin_nested():
                    s.add(ReplyAlias(username=username, peer_id=payload["peer"]))
                    s.flush()
            except IntegrityError:
                pass


def record_account(s, user):
    info = s.get(ReplyAccountInfo, user.id)
    if info is None:
        info = ReplyAccountInfo(account_id=user.id, first_seen_at=now())
        s.add(info)
    info.last_seen_at, info.premium = now(), user.is_premium


def auto_content(job, part):
    settings = json.loads(job.settings)
    kwargs = {
        "text": settings["button_url"] if part == "url" else settings["reply_text"]
    }
    if part == "button":
        kwargs["reply_markup"] = {
            "inline_keyboard": [
                [{"text": settings["button_text"], "url": settings["button_url"]}]
            ]
        }
    return json.dumps([{"kind": "message", "kwargs": kwargs}], ensure_ascii=False)


def journal_auto(s, delivery, job):
    d = s.get(ReplyDialog, (job.account_id, job.peer_id))
    s.add(
        ReplyOutgoing(
            id=delivery.id,
            worker_id=job.worker_id,
            account_id=job.account_id,
            peer_id=job.peer_id,
            connection_id=job.connection_id,
            source="auto",
            status=delivery.status or "sending",
            content=auto_content(job, delivery.part),
            created_at=delivery.created_at,
            attempted_at=delivery.created_at,
            attempts=1,
            message_ids=json.dumps(
                [delivery.message_id] if delivery.message_id else []
            ),
            username_at_send=d.username if d else None,
            error=delivery.error or "",
            available_at=now(),
        )
    )


def recover(s):
    # Backfill the first profile implementation without inventing message dates.
    for delivery, job in s.execute(
        select(ReplyDelivery, ReplyJob)
        .join(ReplyJob, ReplyJob.id == ReplyDelivery.job_id)
        .outerjoin(ReplyOutgoing, ReplyOutgoing.id == ReplyDelivery.id)
        .where(ReplyOutgoing.id.is_(None))
    ).yield_per(500):
        journal_auto(s, delivery, job)
    for d in s.scalars(
        select(ReplyDialog)
        .outerjoin(
            ReplyContact,
            (ReplyContact.account_id == ReplyDialog.account_id)
            & (ReplyContact.peer_id == ReplyDialog.peer_id),
        )
        .where(ReplyContact.account_id.is_(None))
    ).yield_per(500):
        s.add(
            ReplyContact(
                account_id=d.account_id,
                peer_id=d.peer_id,
                incoming_at=d.last_incoming_at,
                username=d.username,
                name=d.name,
            )
        )
        s.flush()
        if d.username:
            record_contact(
                s,
                d.account_id,
                dict(
                    sender=d.peer_id,
                    peer=d.peer_id,
                    date=utc(d.last_incoming_at).timestamp(),
                    username=d.username,
                    name=d.name,
                ),
            )
    s.execute(
        update(ReplyOutgoing)
        .where(ReplyOutgoing.status == "sending")
        .values(
            status="unknown",
            error="Процесс прерван во время запроса. Повтор отключён.",
            finished_at=now(),
        )
    )
    s.execute(
        update(ReplyCampaign)
        .where(ReplyCampaign.status == "running")
        .values(
            status="paused",
            note="Пауза после перезапуска. Обработанные адресаты не повторяются.",
        )
    )
    # Existing primary-account bindings from an earlier version are stopped.
    for p in s.scalars(select(ReplyProfile).where(ReplyProfile.enabled.is_(True))):
        w = s.get(Worker, p.worker_id)
        feature_enabled = traffer_autoresponder_feature_enabled_tx(
            s, w.tg_id if w else None
        )
        if (
            not allowed(w)
            or not feature_enabled
            or (p.active_account_id and _primary(s, p.active_account_id))
        ):
            p.enabled = False
            p.revision += 1
            _cancel(s, p.worker_id)
            if w and feature_enabled:
                _notice(
                    s,
                    w.tg_id,
                    "! Автоответ выключен: доступ траффера отозван или подключён основной аккаунт. Проверьте доступ и рабочий аккаунт в профиле.",
                    "ar:home",
                )


def _responder_query(*columns):
    return (
        select(*columns).select_from(Worker)
        .outerjoin(ReplyProfile, ReplyProfile.worker_id == Worker.id)
        .outerjoin(ReplyAccount, ReplyAccount.tg_id == ReplyProfile.active_account_id)
        .outerjoin(ReplyConnection, ReplyConnection.id == ReplyAccount.active_connection_id)
        .outerjoin(ReplyWorkerAccess, ReplyWorkerAccess.worker_id == Worker.id)
    )


def _bound_accounts():
    return select(
        ReplyAccount.tg_id.label("account_id"), ReplyAccount.name, ReplyAccount.username,
        Worker.id.label("worker_id"), Worker.tg_id.label("worker_tg_id"),
        Worker.display_name.label("worker_name"), Worker.username.label("worker_username"),
        ReplyProfile.binding_revision,
    ).select_from(ReplyAccount).join(ReplyProfile, and_(
        ReplyProfile.active_account_id == ReplyAccount.tg_id,
        ReplyProfile.worker_id == ReplyAccount.worker_id,
    )).join(Worker, Worker.id == ReplyProfile.worker_id)


def _participating():
    return or_(ReplyProfile.worker_id.is_not(None), ReplyWorkerAccess.denied.is_(True))


def _blank_setting(column):
    # Portable on SQLite/PostgreSQL; legacy templates can contain only line
    # breaks or tabs even though the current input form rejects such values.
    value = func.coalesce(column, "")
    for whitespace in "\t\r\n\v\f\u00a0":
        value = func.replace(value, whitespace, " ")
    return func.trim(value) == ""


def _responder_status_expression():
    approved = or_(Worker.is_approved.is_(True), Worker.tg_id.in_(list(CFG.ADMIN_IDS)))
    return case(
        (ReplyWorkerAccess.denied.is_(True), "denied"),
        (or_(Worker.is_blocked.is_(True), ~approved), "attention"),
        (ReplyProfile.active_account_id.is_(None), "setup"),
        (or_(ReplyAccount.tg_id.is_(None), ReplyAccount.worker_id.is_(None), ReplyAccount.worker_id != Worker.id,
             _primary_expression(ReplyAccount.tg_id)), "attention"),
        (or_(ReplyConnection.id.is_(None), ReplyConnection.account_id != ReplyAccount.tg_id, ReplyConnection.enabled.is_(False),
             ReplyConnection.can_reply.is_(False)), "attention"),
        (or_(_blank_setting(ReplyProfile.reply_text), _blank_setting(ReplyProfile.button_url)), "setup"),
        (ReplyProfile.enabled.is_(True), "running"),
        else_="paused",
    )


def _responder_data(worker, profile, account, connection, access):
    return {
        **(data(profile) or {}),
        "access_denied": bool(access and access.denied),
        "worker_access": allowed(worker),
        "connection_enabled": bool(connection and connection.enabled),
        "can_reply": bool(connection and connection.can_reply),
        "binding_valid": bool(account and account.worker_id == worker.id and (not connection or connection.account_id == account.tg_id)),
    }


class AdminStore:
    def summary(self, actor):
        with session() as s:
            owner(s, actor)
            states_query = _responder_query(_responder_status_expression().label("state")).where(_participating()).subquery()
            states = dict(s.execute(select(states_query.c.state, func.count()).group_by(states_query.c.state)).all())
            outgoing = s.execute(select(ReplyOutgoing.source, ReplyOutgoing.status, func.count()).group_by(ReplyOutgoing.source, ReplyOutgoing.status)).all()
            deliveries = {}
            for source, status, count in outgoing:
                deliveries.setdefault(source, {})[status] = int(count)
            campaigns = dict(s.execute(select(ReplyCampaign.status, func.count()).group_by(ReplyCampaign.status)).all())
            request = s.get(ReplyRequestMessageConfig, 1)
            approved_access = or_(
                Worker.is_approved.is_(True), Worker.tg_id.in_(list(CFG.ADMIN_IDS))
            )
            denied_access = or_(
                Worker.is_blocked.is_(True),
                (Worker.is_approved.is_(False) & Worker.rejected_at.is_not(None)),
            )
            counts = dict(
                s.execute(
                    select(Worker.is_approved, func.count())
                    .where(
                        Worker.is_blocked.is_(False),
                        Worker.rejected_at.is_(None) | approved_access,
                    )
                    .group_by(Worker.is_approved)
                ).all()
            )
            return dict(
                states=states,
                participants=sum(states.values()),
                deliveries=deliveries,
                campaign_running=int(campaigns.get("automatic", 0)) + int(campaigns.get("running", 0)),
                campaign_paused=int(campaigns.get("paused", 0)),
                request_enabled=bool(request and request.enabled),
                reply_queue=s.scalar(select(func.count()).select_from(ReplyJob).where(ReplyJob.status.in_(["queued", "processing", "sending"]))) or 0,
                users=s.scalar(select(func.count()).select_from(Worker)) or 0,
                approved=counts.get(True, 0),
                pending=counts.get(False, 0),
                blocked=s.scalar(
                    select(func.count()).select_from(Worker).where(denied_access)
                )
                or 0,
                connected=s.scalar(
                    select(func.count())
                    .select_from(ReplyProfile)
                    .join(Worker)
                    .join(
                        ReplyAccount,
                        ReplyAccount.tg_id == ReplyProfile.active_account_id,
                    )
                    .join(
                        ReplyConnection,
                        ReplyConnection.id == ReplyAccount.active_connection_id,
                    )
                    .where(
                        Worker.is_blocked.is_(False),
                        approved_access,
                        ReplyConnection.enabled.is_(True),
                        ReplyConnection.can_reply.is_(True),
                    )
                )
                or 0,
                running=states.get("running", 0),
                people=s.scalar(select(func.count(func.distinct(ReplyContact.peer_id))))
                or 0,
                sent=s.scalar(
                    select(func.count())
                    .select_from(ReplyOutgoing)
                    .where(ReplyOutgoing.status == "sent")
                )
                or 0,
                traffers_enabled=traffers_autoresponder_enabled_tx(s),
            )

    def users(self, actor, section="all", page=0, query=""):
        with session() as s:
            owner(s, actor)
            state_expression = _responder_status_expression()
            q = _responder_query(Worker, ReplyProfile, ReplyAccount, ReplyConnection, ReplyWorkerAccess, state_expression.label("responder_state"))
            if section == "pending":
                q = q.where(
                    Worker.is_approved.is_(False),
                    Worker.is_blocked.is_(False),
                    Worker.rejected_at.is_(None),
                )
            elif section == "approved":
                q = q.where(Worker.is_approved.is_(True), Worker.is_blocked.is_(False))
            elif section == "blocked":
                q = q.where(
                    or_(
                        Worker.is_blocked.is_(True),
                        Worker.is_approved.is_(False) & Worker.rejected_at.is_not(None),
                    )
                )
            elif section == "configured":
                q = q.where(_participating())
            elif section in {"running", "paused", "attention", "denied", "setup"}:
                q = q.where(_participating(), state_expression == section)
            elif section != "all":
                raise ReplyError("Раздел недействителен.")
            if query:
                clean = query.strip().lstrip("@").lower()
                match = or_(
                    func.lower(Worker.username) == clean,
                    func.lower(Worker.display_name).contains(clean, autoescape=True),
                )
                if clean.isdecimal() and len(clean) < 20:
                    match = or_(match, Worker.tg_id == int(clean))
                q = q.where(match)
            total = s.scalar(select(func.count()).select_from(q.subquery())) or 0
            page = min(max(0, page), max(0, (total - 1) // 6))
            rows = []
            for w, p, account, connection, access, state_key in s.execute(q.order_by(Worker.id.desc()).offset(page * 6).limit(6)):
                status_data = _responder_data(w, p, account, connection, access)
                if state_key == "attention" and status_data["binding_valid"] and connection and connection.enabled and connection.can_reply:
                    status_data["binding_valid"] = False  # Primary-account identity changed.
                _key, reason = responder_state(status_data)
                rows.append({**data(w), "responder_state": state_key, "responder_reason": reason,
                             "account_username": account.username if account else None})
            return rows, page, total

    def find_bound_accounts(self, actor, query, page=0):
        query = re.sub(r"^(?:https?://)?(?:t\.me|telegram\.me)/", "@", query.strip(), flags=re.I).rstrip("/")
        username_only = query.startswith("@")
        term = query.removeprefix("@").casefold()
        if not term or len(term) > 160:
            raise ReplyError("Введите ID, username или имя рабочего аккаунта.")
        page = max(0, page)
        with session() as s:
            owner(s, actor)
            q = _bound_accounts().order_by(ReplyAccount.tg_id)
            exact_id = not username_only and term.isascii() and term.isdecimal()
            if exact_id:
                account_id = int(term)
                if not 0 < account_id <= 2**63 - 1:
                    return [], 0, 0
                q = q.where(ReplyAccount.tg_id == account_id)
            elif username_only:
                q = q.where(func.lower(ReplyAccount.username).contains(term, autoescape=True))
            # Account names can be Cyrillic even on databases whose lower()
            # only understands ASCII. Stream the binding list and retain pages.
            selected, last, total = [], [], 0
            for row in s.execute(q.execution_options(yield_per=120)).mappings():
                if (not exact_id and not username_only and term not in (row["username"] or "").casefold()
                        and term not in (row["name"] or "").casefold()):
                    continue
                if total % 6 == 0:
                    last = []
                last.append(dict(row))
                if total // 6 == page:
                    selected = last
                total += 1
            last_page = max(0, (total - 1) // 6)
            return (last if page > last_page else selected), min(page, last_page), total

    def account_binding(self, actor, account_id):
        with session() as s:
            owner(s, actor)
            row = s.execute(_bound_accounts().where(ReplyAccount.tg_id == account_id)).mappings().first()
            if row is None:
                raise ReplyError("Рабочий аккаунт уже отвязан. Обновите результаты поиска.")
            return dict(row)

    def card(self, actor, worker_id, *, expected_account_id=None):
        from autoresponder_policy import answered_people

        with session() as s:
            owner(s, actor)
            w = s.get(Worker, worker_id)
            if not w:
                raise ReplyError("Траффер не найден.")
            p = s.get(ReplyProfile, w.id)
            a = (
                s.get(ReplyAccount, p.active_account_id)
                if p and p.active_account_id
                else None
            )
            if expected_account_id is not None and (
                a is None or a.tg_id != expected_account_id or a.worker_id != w.id
            ):
                raise ReplyError("Привязка изменилась. Откройте аккаунт из поиска заново.")
            c = (
                s.get(ReplyConnection, a.active_connection_id)
                if a and a.active_connection_id
                else None
            )
            counts = dict(
                s.execute(
                    select(ReplyOutgoing.status, func.count())
                    .where(ReplyOutgoing.worker_id == w.id)
                    .group_by(ReplyOutgoing.status)
                ).all()
            )
            people = (
                s.scalar(
                    select(func.count(func.distinct(ReplyContact.peer_id)))
                    .join(ReplyAccount)
                    .where(ReplyAccount.worker_id == w.id)
                )
                or 0
            )
            return dict(
                worker=data(w),
                access_denied=bool((access := s.get(ReplyWorkerAccess, w.id)) and access.denied),
                access_revision=access.revision if access else 0,
                pairing_allowed=bool(access and access.pairing_allowed),
                pairing_request_id=s.scalar(select(ReplyPairing.id).where(
                    ReplyPairing.worker_id == w.id, ReplyPairing.status == "approval_pending",
                ).limit(1)),
                responder_data={**_responder_data(w, p, a, c, access), "binding_valid": bool(a and a.worker_id == w.id and not _primary(s, a.tg_id) and (not c or c.account_id == a.tg_id))},
                queued=s.scalar(select(func.count()).select_from(ReplyJob).where(ReplyJob.worker_id == w.id, ReplyJob.status.in_(["queued", "processing", "sending"]))) or 0,
                profile=data(p),
                account=data(a),
                connection=data(c),
                counts=counts,
                people=people,
                answered=answered_people(s, w.id),
                full_auto=s.scalar(
                    select(func.count())
                    .select_from(ReplyJob)
                    .where(ReplyJob.worker_id == w.id, ReplyJob.status == "sent")
                )
                or 0,
                account_info=data(s.get(ReplyAccountInfo, a.tg_id)) if a else None,
            )

    def pause(self, actor, worker_id):
        with session() as s, s.begin():
            owner(s, actor)
            s.scalar(select(Worker).where(Worker.id == worker_id).with_for_update())
            p = s.get(ReplyProfile, worker_id)
            if p:
                p.enabled = False
                p.revision += 1
                _cancel(s, worker_id)

    def senders(self, actor):
        with session() as s:
            owner(s, actor)
            rows = s.execute(
                select(Worker, ReplyProfile, ReplyAccount, ReplyConnection)
                .join(ReplyProfile, ReplyProfile.worker_id == Worker.id)
                .join(
                    ReplyAccount, and_(ReplyAccount.tg_id == ReplyProfile.active_account_id,
                                       ReplyAccount.worker_id == Worker.id)
                )
                .join(
                    ReplyConnection,
                    and_(ReplyConnection.id == ReplyAccount.active_connection_id,
                         ReplyConnection.account_id == ReplyAccount.tg_id),
                )
                .where(Worker.is_blocked.is_(False))
                .order_by(Worker.id)
            ).all()
            return [
                dict(
                    worker_id=w.id,
                    tg_id=w.tg_id,
                    name=w.display_name or str(w.tg_id),
                    account_id=a.tg_id,
                    connection_id=c.id,
                    ready=bool(c.enabled and c.can_reply),
                    binding_revision=p.binding_revision,
                )
                for w, p, a, c in rows
                if allowed(w) and not _primary(s, a.tg_id)
            ]

    def create(self, actor, automatic=False, *, mass=False):
        if automatic and mass:
            raise ReplyError("Выберите один режим рассылки.")
        selected = [r["account_id"] for r in self.senders(actor) if r["ready"]] if mass else []
        with session() as s, s.begin():
            owner(s, actor)
            c = ReplyCampaign(id=secrets.token_hex(6), owner_id=actor, created_at=now())
            if mass:
                c.senders, c.recipient_limit = json.dumps(selected), 0
            s.add(c)
            s.flush()
            if automatic:
                s.add(ReplyCampaignAutomation(campaign_id=c.id))
            if mass:
                s.add(ReplyMassCampaign(campaign_id=c.id))
            return data(c)

    def get(self, actor, key):
        with session() as s:
            owner(s, actor)
            c = s.get(ReplyCampaign, key)
            if not c:
                raise ReplyError("Рассылка не найдена.")
            result = data(c)
            result["mass"] = s.get(ReplyMassCampaign, key) is not None
            rule = s.get(ReplyCampaignAutomation, key)
            result["auto_delay_seconds"] = rule.delay_seconds if rule else None
            result["bindings"] = json.loads(rule.bindings) if rule else {}
            audience = s.get(ReplyCampaignAudience, key)
            result["audience_senders"] = json.loads(audience.senders) if audience else result["senders"]
            result["account_posts"] = {aid: json.loads(content) for aid, content in campaign_posts(s, key).items()}
            result["own_post_count"] = sum(str(aid) in result["account_posts"] for aid in result["senders"])
            result["post_ready"] = bool(result["senders"] and all(
                result["account_posts"].get(str(aid), result["content"]) for aid in result["senders"]))
            return result

    def recent(self, actor):
        with session() as s:
            owner(s, actor)
            rows = list(
                s.scalars(
                    select(ReplyCampaign)
                    .where(ReplyCampaign.status != "deleted")
                    .order_by(ReplyCampaign.created_at.desc())
                    .limit(10)
                )
            )
            active = s.scalar(
                select(ReplyCampaign).where(ReplyCampaign.status == "automatic")
            )
            if active and all(c.id != active.id for c in rows):
                rows.insert(0, active)
            return [data(c) for c in rows]

    def campaigns(self, actor, page=0):
        with session() as s:
            owner(s, actor)
            total = int(s.scalar(select(func.count()).select_from(ReplyCampaign)
                .where(ReplyCampaign.status != "deleted")) or 0)
            page = min(max(0, page), max(0, (total - 1) // 5))
            rows = s.execute(select(ReplyCampaign, ReplyCampaignAutomation.delay_seconds)
                .outerjoin(ReplyCampaignAutomation)
                .where(ReplyCampaign.status != "deleted")
                .order_by(case((ReplyCampaign.status.in_(["automatic", "running"]), 0), else_=1),
                          ReplyCampaign.created_at.desc(), ReplyCampaign.id.desc())
                .offset(page * 5).limit(5)).all()
            own = s.execute(select(ReplyCampaignPost.campaign_id, ReplyCampaignPost.account_id)
                .where(ReplyCampaignPost.campaign_id.in_([c.id for c, _ in rows]))
                ).all() if rows else []
            mass = set(s.scalars(select(ReplyMassCampaign.campaign_id).where(
                ReplyMassCampaign.campaign_id.in_([c.id for c, _ in rows])))) if rows else set()
            return [{**data(c), "auto_delay_seconds": delay, "mass": c.id in mass, "own_post_count": sum(
                        cid == c.id and aid in json.loads(c.senders) for cid, aid in own)}
                    for c, delay in rows], page, total

    def configure(self, actor, key, field, value):
        available = {r["account_id"]: r for r in self.senders(actor)} if field == "senders" else {}
        with session() as s, s.begin():
            owner(s, actor)
            c = s.scalar(
                select(ReplyCampaign).where(ReplyCampaign.id == key).with_for_update()
            )
            editable_campaign(s, c)
            if field == "senders":
                select_senders(s, c, value, available)
            elif field == "include_unknown":
                if value:
                    raise ReplyError(
                        "Рассылка без даты входящего и полного автоответа запрещена."
                    )
                c.include_unknown = False
            elif field == "premium_only":
                setattr(c, field, bool(value))
            elif field == "recipient_limit":
                mass = s.get(ReplyMassCampaign, key) is not None
                minimum, maximum = (0, MASS_LIMIT_MAX) if mass else (1, 100)
                if isinstance(value, bool) or not isinstance(value, int) or not minimum <= value <= maximum:
                    raise ReplyError(f"Введите число от {minimum} до {maximum}.")
                c.recipient_limit = value
            elif field == "auto_delay_seconds":
                rule = s.get(ReplyCampaignAutomation, key)
                if (
                    not rule
                    or isinstance(value, bool)
                    or not isinstance(value, int)
                    or not AUTO_DELAY_MIN_SECONDS <= value <= AUTO_DELAY_MAX_SECONDS
                ):
                    raise ReplyError("Задержка — от 1 минуты до 23 часов 55 минут.")
                rule.delay_seconds = value
            elif field == "content" and value == []:
                c.content, c.content_updated_at = "[]", now()
            else:
                raise ReplyError("Неверная настройка рассылки.")
            c.revision += 1

    def toggle_sender(self, actor, key, account_id):
        # RMW under the campaign lock, including multiple quick button presses.
        available = {r["account_id"]: r for r in self.senders(actor)}
        with session() as s, s.begin():
            owner(s, actor)
            c = s.scalar(
                select(ReplyCampaign).where(ReplyCampaign.id == key).with_for_update()
            )
            editable_campaign(s, c)
            selected = set(json.loads(c.senders))
            selected.symmetric_difference_update({account_id})
            select_senders(s, c, selected, available)
            c.revision += 1

    def add_content(self, actor, key, piece):
        with session() as s, s.begin():
            owner(s, actor)
            c = s.scalar(
                select(ReplyCampaign).where(ReplyCampaign.id == key).with_for_update()
            )
            editable_campaign(s, c)
            pieces = json.loads(c.content)
            if any(p.get("message_id") == piece["message_id"] for p in pieces):
                return
            if pieces and (
                not piece.get("group") or piece.get("group") != pieces[0].get("group")
            ):
                raise ReplyError(
                    "В черновике уже есть другой пост. Сначала очистите его."
                )
            pieces.append(piece)
            pieces.sort(key=lambda p: p["message_id"])
            build_request(pieces)
            c.content = json.dumps(pieces, ensure_ascii=False)
            c.content_updated_at, c.revision = now(), c.revision + 1

    def replace_content(self, actor, key, pieces, revision):
        build_request(pieces)
        with session() as s, s.begin():
            owner(s, actor)
            c = s.scalar(select(ReplyCampaign).where(ReplyCampaign.id == key).with_for_update())
            editable_campaign(s, c)
            if c.revision != revision:
                raise ReplyError(("Черновик изменился." if c.status == "draft" else "Настройки изменились.")
                                 + " Откройте редактирование поста заново.")
            c.content = json.dumps(pieces, ensure_ascii=False)
            c.content_updated_at, c.revision = now(), c.revision + 1

    def replace_account_content(self, actor, key, account_id, pieces, revision):
        build_request(pieces)
        with session() as s, s.begin():
            owner(s, actor)
            c = s.scalar(select(ReplyCampaign).where(ReplyCampaign.id == key).with_for_update())
            editable_campaign(s, c)
            if c.revision != revision:
                raise ReplyError("Настройки изменились. Откройте редактирование поста заново.")
            if account_id not in json.loads(c.senders):
                raise ReplyError("Сначала выберите этот аккаунт в рассылке.")
            row = s.get(ReplyCampaignPost, (key, account_id))
            if row is None:
                row = ReplyCampaignPost(campaign_id=key, account_id=account_id)
                s.add(row)
            row.content = json.dumps(pieces, ensure_ascii=False)
            c.content_updated_at, c.revision = now(), c.revision + 1

    def clear_account_content(self, actor, key, account_id, revision):
        with session() as s, s.begin():
            owner(s, actor)
            c = s.scalar(select(ReplyCampaign).where(ReplyCampaign.id == key).with_for_update())
            editable_campaign(s, c)
            if c.revision != revision:
                raise ReplyError("Настройки изменились. Подтвердите возврат к общему посту заново.")
            if account_id not in json.loads(c.senders):
                raise ReplyError("Этот аккаунт больше не выбран в рассылке.")
            row = s.get(ReplyCampaignPost, (key, account_id))
            if row:
                s.delete(row)
                c.content_updated_at, c.revision = now(), c.revision + 1

    def audience(self, actor, key, *, account_ids=None):
        campaign = self.get(actor, key)
        wanted = set(campaign["senders"])
        if account_ids is not None:
            wanted.intersection_update(account_ids)
        selected = {
            r["account_id"]: r
            for r in self.senders(actor)
            if r["account_id"] in wanted and r["ready"]
        }
        result = dict(
            fresh=[],
            fresh_count=0,
            unknown=[],
            unknown_date=0,
            expired=0,
            blacklisted=0,
            unanswered=0,
            premium_unknown=0,
            cooldown=0,
            unavailable=len(wanted - set(selected)),
        )
        if not selected:
            return result
        with session() as s:
            if campaign["mass"]:
                q = _mass_recipients(list(selected), campaign["premium_only"], now())
                result["fresh_count"] = s.scalar(select(func.count()).select_from(q.subquery()))
                return result
            blocked = blacklist_expression(ReplyContact.peer_id, ReplyContact.username)
            complete = completed_reply_expression(
                ReplyContact.account_id, ReplyContact.peer_id
            )
            confirmed = and_(~blocked, complete)
            at = now()
            cooling = broadcast_blocked_expression(ReplyContact.account_id, ReplyContact.peer_id, at)
            window = and_(
                ReplyContact.incoming_at.is_not(None),
                ReplyContact.incoming_at > at - timedelta(hours=24),
                ReplyContact.incoming_at <= at,
            )

            def count(condition):
                return func.coalesce(func.sum(case((condition, 1), else_=0)), 0)

            totals = s.execute(
                select(
                    count(blocked),
                    count(and_(~blocked, ~complete)),
                    count(
                        and_(
                            confirmed,
                            ReplyContact.incoming_at < at - timedelta(hours=24),
                        )
                    ),
                    count(
                        and_(
                            confirmed,
                            or_(
                                ReplyContact.incoming_at.is_(None),
                                ReplyContact.incoming_at > at,
                            ),
                        )
                    ),
                    count(and_(confirmed, window, ReplyContact.premium.is_(None))),
                    count(and_(confirmed, window, cooling)),
                ).where(ReplyContact.account_id.in_(selected))
            ).one()
            for field, number in zip(
                (
                    "blacklisted",
                    "unanswered",
                    "expired",
                    "unknown_date",
                    "premium_unknown",
                    "cooldown",
                ),
                totals,
            ):
                result[field] = int(number)
            q = select(ReplyContact.account_id, ReplyContact.peer_id).where(
                ReplyContact.account_id.in_(selected), confirmed, window, ~cooling
            )
            if campaign["auto_delay_seconds"] is not None:
                q = q.where(
                    ReplyContact.incoming_at
                    <= at - timedelta(seconds=campaign["auto_delay_seconds"])
                )
            if campaign["premium_only"]:
                q = q.where(ReplyContact.premium.is_(True))
            if campaign["status"] == "paused":
                q = q.where(~select(ReplyOutgoing.id).where(
                    ReplyOutgoing.campaign_id == key,
                    ReplyOutgoing.account_id == ReplyContact.account_id,
                    ReplyOutgoing.peer_id == ReplyContact.peer_id,
                ).exists())
            result["fresh_count"] = int(
                s.scalar(select(func.count()).select_from(q.subquery())) or 0
            )
            # The campaign sends at most 100 messages. Sample in SQL instead of
            # loading all contacts and unverified private chats into RAM.
            result["fresh"] = [
                (aid, peer)
                for aid, peer in s.execute(
                    q.order_by(func.random()).limit(campaign["recipient_limit"])
                )
            ]
        return result

    def start(self, actor, key, revision):
        c = self.get(actor, key)
        if c["auto_delay_seconds"] is not None:
            return self.start_automatic(actor, key, revision)
        if not c["mass"]:
            a = self.audience(actor, key)
            secrets.SystemRandom().shuffle(a["fresh"])
            pairs = a["fresh"][: c["recipient_limit"]]
            if not pairs:
                raise ReplyError("Подходящих адресатов нет. Проверьте аккаунты и окно 24 часа.")
            senders = {r["account_id"]: r for r in self.senders(actor)}
        try:
            with session() as s, s.begin():
                owner(s, actor, lock=True)
                row = s.scalar(
                    select(ReplyCampaign)
                    .where(ReplyCampaign.id == key)
                    .with_for_update()
                )
                if row.status != "draft" or row.revision != revision:
                    raise ReplyError("Черновик изменился. Откройте новый предпросмотр.")
                posts = validate_campaign_posts(s, row)
                if c["mass"]:
                    self._start_mass(s, row)
                    return
                added = 0
                for aid, peer in pairs:
                    sender = senders[aid]
                    contact = s.get(ReplyContact, (aid, peer))
                    if recipient_reason(s, aid, peer, premium_only=row.premium_only):
                        continue
                    if broadcast_next_allowed(s, aid, peer) is not None:
                        continue
                    s.add(
                        ReplyOutgoing(
                            id=uuid4().hex,
                            campaign_id=key,
                            worker_id=sender["worker_id"],
                            account_id=aid,
                            peer_id=peer,
                            connection_id=sender["connection_id"],
                            binding_revision=sender["binding_revision"],
                            source="broadcast",
                            status="pending",
                            content=post_for(row, aid, posts),
                            created_at=now(),
                            available_at=now(),
                            username_at_send=contact.username,
                        )
                    )
                    added += 1
                if not added:
                    raise ReplyError(
                        "Состав аудитории изменился: подходящих адресатов больше нет."
                    )
                row.status, row.note, row.include_unknown = "running", "", False
                s.add(ReplyCampaignAudience(campaign_id=key, senders=row.senders))
        except IntegrityError as exc:
            raise ReplyError(
                "Уже есть запущенная рассылка. Остановите её перед запуском другой."
            ) from exc

    def _start_mass(self, s, campaign):
        at = now()
        recipients = _mass_recipients(json.loads(campaign.senders), campaign.premium_only, at).subquery()
        # A campaign-prefixed ID supports set-based inserts and one row per person.
        out_id = literal(f"m{campaign.id}") + cast(recipients.c.peer_id, String)
        timestamp = literal(at, type_=ReplyOutgoing.__table__.c.created_at.type)
        posts = ReplyCampaignPost
        query = (
            select(
                out_id, literal(campaign.id), recipients.c.worker_id, recipients.c.account_id,
                recipients.c.peer_id, recipients.c.connection_id, recipients.c.binding_revision,
                literal("broadcast"), literal("pending"),
                func.coalesce(posts.content, literal(campaign.content)),
                timestamp, timestamp, recipients.c.username,
            )
            .select_from(recipients)
            .outerjoin(posts, and_(posts.campaign_id == campaign.id, posts.account_id == recipients.c.account_id))
            .order_by(recipients.c.incoming_at, recipients.c.peer_id)
        )
        if campaign.recipient_limit:
            query = query.limit(campaign.recipient_limit)
        s.execute(insert(ReplyOutgoing).from_select(
            ["id", "campaign_id", "worker_id", "account_id", "peer_id", "connection_id",
             "binding_revision", "source", "status", "content", "created_at", "available_at", "username_at_send"],
            query,
        ))
        if not s.scalar(select(ReplyOutgoing.id).where(ReplyOutgoing.campaign_id == campaign.id).limit(1)):
            raise ReplyError("Подходящих адресатов нет. Проверьте аккаунты и окно 24 часа.")
        campaign.status = "running"
        s.add(ReplyCampaignAudience(campaign_id=campaign.id, senders=campaign.senders))

    def start_automatic(self, actor, key, revision):
        senders = {str(r["account_id"]): r for r in self.senders(actor) if r["ready"]}
        try:
            with session() as s, s.begin():
                owner(s, actor, lock=True)
                c = s.scalar(
                    select(ReplyCampaign)
                    .where(ReplyCampaign.id == key)
                    .with_for_update()
                )
                rule = s.get(ReplyCampaignAutomation, key)
                if not c or not rule or c.status != "draft" or c.revision != revision:
                    raise ReplyError("Черновик изменился. Откройте новый предпросмотр.")
                validate_campaign_posts(s, c)
                if (
                    not AUTO_DELAY_MIN_SECONDS
                    <= rule.delay_seconds
                    <= AUTO_DELAY_MAX_SECONDS
                ):
                    raise ReplyError("Задержка должна быть меньше 24 часов.")
                selected = json.loads(c.senders)
                if not selected or any(str(aid) not in senders for aid in selected):
                    raise ReplyError(
                        "Выберите доступные рабочие аккаунты с правом ответа."
                    )
                rule.bindings = json.dumps(
                    {str(aid): senders[str(aid)] for aid in selected}
                )
                c.status, c.note, c.include_unknown = "automatic", "", False
        except IntegrityError as exc:
            raise ReplyError(
                "Уже включена другая авторассылка. Сначала приостановите её."
            ) from exc

    def status(self, actor, key, value, *, expected_revision=None, confirmed_senders=None):
        if value not in {"paused", "cancelled", "running"}:
            raise ReplyError("Неверный статус.")
        senders = {}
        extra = []
        unavailable = None
        if value == "running":
            current = self.get(actor, key)
            if not current["mass"]:
                senders = {r["account_id"]: r for r in self.senders(actor)}
            if current["auto_delay_seconds"] is None and not current["mass"]:
                new_accounts = set(current["senders"]) - set(current["audience_senders"])
                if new_accounts:
                    extra = self.audience(actor, key, account_ids=new_accounts)["fresh"]
        try:
            with session() as s, s.begin():
                owner(s, actor, lock=True)
                c = s.scalar(
                    select(ReplyCampaign)
                    .where(ReplyCampaign.id == key)
                    .with_for_update()
                )
                if not c or c.status not in {"running", "automatic", "paused"}:
                    raise ReplyError("Рассылка уже закрыта или ещё не запущена.")
                if expected_revision is not None and c.revision != expected_revision:
                    raise ReplyError("Состояние рассылки изменилось. Откройте её заново.")
                if value == "running" and c.status != "paused":
                    raise ReplyError(
                        "Продолжить можно только приостановленную рассылку."
                    )
                rule = s.get(ReplyCampaignAutomation, key)
                mass = s.get(ReplyMassCampaign, c.id) is not None
                saved_audience = s.get(ReplyCampaignAudience, key) if rule is None else None
                if rule is None and saved_audience is None:
                    # For an older paused campaign there is no reliable prior
                    # selection: preserve its queue instead of guessing.
                    saved_audience = ReplyCampaignAudience(campaign_id=key, senders=c.senders)
                    s.add(saved_audience)
                if value == "running":
                    editable_campaign(s, c, resuming=True)
                if value == "running" and not mass:
                    posts = validate_campaign_posts(s, c)
                    selected = json.loads(c.senders)
                    if rule is None and any(aid not in senders or not senders[aid]["ready"] for aid in selected):
                        raise ReplyError("Выберите доступные рабочие аккаунты с правом ответа.")
                if value == "running" and rule is not None:
                    bindings = json.loads(rule.bindings)
                    saved = {aid: bindings[str(aid)] for aid in selected if bindings.get(str(aid))}
                    ready = {aid for aid in selected if same_sender_binding(senders.get(aid), saved.get(aid))}
                    if confirmed_senders is not None and (unverified := ready - confirmed_senders):
                        accounts = ", ".join(map(str, sorted(unverified)))
                        raise ReplyError(f"Telegram не подтвердил подключение аккаунтов {accounts}. "
                                         "Проверьте их подключение или снимите галочки и повторите.")
                    if not ready:
                        accounts = ", ".join(map(str, selected))
                        raise ReplyError(f"Нет доступных аккаунтов с подтверждённой привязкой ({accounts}). "
                                         "Восстановите право ответа. После перепривязки выберите аккаунт заново.")
                    unavailable = [aid for aid in selected if aid not in ready]
                if value == "running" and not mass:
                    sync_pending(s, c, saved if rule is not None else senders)
                    if rule is None:
                        # A plain pause/resume keeps a one-off audience fixed.
                        # Only newly added accounts may extend its saved queue;
                        # new conversations on existing accounts belong to a
                        # new campaign, not an implicit repeating manual run.
                        previous_accounts = set(json.loads(saved_audience.senders))
                        extra = [(aid, peer) for aid, peer in extra if aid not in previous_accounts]
                        used = int(s.scalar(select(func.count()).select_from(ReplyOutgoing).where(
                            ReplyOutgoing.campaign_id == key, or_(ReplyOutgoing.status != "cancelled",
                                func.coalesce(ReplyOutgoing.attempts, 0) > 0))) or 0)
                        if used > c.recipient_limit:
                            raise ReplyError(f"Лимит меньше сохранённой очереди и обработанных адресатов ({used}). Увеличьте лимит.")
                        for aid, peer in extra[:max(0, c.recipient_limit - used)]:
                            sender = senders.get(aid)
                            if not sender or recipient_reason(s, aid, peer, premium_only=c.premium_only):
                                continue
                            if broadcast_next_allowed(s, aid, peer) is not None:
                                continue
                            if s.scalar(select(ReplyOutgoing.id).where(ReplyOutgoing.campaign_id == key,
                                ReplyOutgoing.account_id == aid, ReplyOutgoing.peer_id == peer)):
                                continue
                            s.add(ReplyOutgoing(id=uuid4().hex, campaign_id=key,
                                worker_id=sender["worker_id"], account_id=aid, peer_id=peer,
                                connection_id=sender["connection_id"], binding_revision=sender["binding_revision"],
                                source="broadcast", status="pending", content=post_for(c, aid, posts),
                                created_at=now(), available_at=now()))
                        saved_audience.senders = c.senders
                c.status = (
                    ("automatic" if rule else "running")
                    if value == "running"
                    else value
                )
                c.revision += 1
                c.note = (
                    "Выполняющийся запрос может завершиться."
                    if value != "running"
                    else ""
                )
                if value == "cancelled":
                    s.execute(
                        update(ReplyOutgoing)
                        .where(
                            ReplyOutgoing.campaign_id == key,
                            ReplyOutgoing.status == "pending",
                        )
                        .values(status="cancelled", error="Рассылка остановлена владельцем.", finished_at=now())
                    )
        except IntegrityError as exc:
            raise ReplyError("Уже есть другая запущенная рассылка.") from exc
        return unavailable

    def delete(self, actor, key, revision, *, draft_only=False):
        with session() as s, s.begin():
            owner(s, actor, lock=True)
            c = s.scalar(select(ReplyCampaign).where(ReplyCampaign.id == key).with_for_update())
            if not c:
                raise ReplyError("Рассылка не найдена.")
            if c.status == "deleted":
                return
            if c.revision != revision or draft_only and c.status != "draft":
                raise ReplyError("Рассылка изменилась. Подтвердите удаление заново.")
            c.status, c.note, c.revision = "deleted", "Удалена из списка. История отправок сохранена.", c.revision + 1
            s.execute(update(ReplyOutgoing).where(ReplyOutgoing.campaign_id == key,
                ReplyOutgoing.status == "pending").values(status="cancelled",
                    error="Рассылка удалена владельцем.", finished_at=now()))

    def enqueue_automatic(self):
        """Bounded catch-up from durable incoming dates, including after restart."""
        with session() as s, s.begin():
            c = s.scalar(
                select(ReplyCampaign)
                .where(ReplyCampaign.status == "automatic")
                .with_for_update()
            )
            if c is None:
                return
            boss = s.scalar(select(Worker).where(Worker.tg_id == c.owner_id))
            if not is_owner(c.owner_id) or not allowed(boss):
                c.status, c.note = "paused", "Доступ владельца изменился."
                return
            rule = s.get(ReplyCampaignAutomation, c.id)
            if rule is None:
                c.status, c.note = "paused", "Настройки авторассылки отсутствуют."
                return
            at = now()
            posts = campaign_posts(s, c.id)
            bindings = json.loads(rule.bindings)
            for aid in json.loads(c.senders):
                binding = bindings.get(str(aid))
                if not binding or binding.get("account_id") != aid:
                    continue
                p = s.get(ReplyProfile, binding["worker_id"])
                a = s.get(ReplyAccount, aid)
                conn = s.get(ReplyConnection, binding["connection_id"])
                w = s.get(Worker, binding["worker_id"])
                if not (
                    allowed(w)
                    and p
                    and p.active_account_id == aid
                    and p.binding_revision == binding["binding_revision"]
                    and a
                    and a.worker_id == w.id
                    and not _primary(s, aid)
                    and conn
                    and a.active_connection_id == conn.id
                    and conn.account_id == aid
                ):
                    continue
                if not conn.enabled or not conn.can_reply:
                    continue
                already = (
                    select(ReplyOutgoing.id)
                    .where(
                        ReplyOutgoing.campaign_id == c.id,
                        ReplyOutgoing.account_id == aid,
                        ReplyOutgoing.peer_id == ReplyContact.peer_id,
                    )
                    .exists()
                )
                q = select(ReplyContact).where(
                    ReplyContact.account_id == aid,
                    ReplyContact.incoming_at > at - timedelta(hours=24),
                    ReplyContact.incoming_at
                    <= at - timedelta(seconds=rule.delay_seconds),
                    ~already,
                    ~broadcast_blocked_expression(ReplyContact.account_id, ReplyContact.peer_id, at),
                    ~blacklist_expression(ReplyContact.peer_id, ReplyContact.username),
                    completed_reply_expression(
                        ReplyContact.account_id, ReplyContact.peer_id
                    ),
                )
                if c.premium_only:
                    q = q.where(ReplyContact.premium.is_(True))
                for contact in s.scalars(
                    q.order_by(ReplyContact.incoming_at, ReplyContact.peer_id).limit(
                        100
                    )
                ):
                    s.add(
                        ReplyOutgoing(
                            id=uuid4().hex,
                            campaign_id=c.id,
                            worker_id=w.id,
                            account_id=aid,
                            peer_id=contact.peer_id,
                            connection_id=conn.id,
                            binding_revision=binding["binding_revision"],
                            source="broadcast",
                            status="pending",
                            content=post_for(c, aid, posts),
                            created_at=at,
                            available_at=at,
                            username_at_send=contact.username,
                        )
                    )

    def next_id(self):
        # A timer, never an incoming-message handler, grows the audience. A
        # restart only resets the scan clock; the unique journal prevents repeats.
        if time.monotonic() >= getattr(self, "_auto_scan_at", 0):
            self.enqueue_automatic()
            self._auto_scan_at = time.monotonic() + 5
        with session() as s:
            campaigns = s.execute(
                select(ReplyCampaign.id, ReplyMassCampaign.campaign_id)
                .outerjoin(ReplyMassCampaign, ReplyMassCampaign.campaign_id == ReplyCampaign.id)
                .where(ReplyCampaign.status.in_(("running", "automatic")))
                .order_by(case((ReplyCampaign.status == "running", 0), else_=1))
            ).all()
            at = now()
            for campaign_id, mass_id in campaigns:
                if _broadcast_ready(s, campaign_id, at, mass=mass_id is not None):
                    query = (
                        select(ReplyOutgoing.id)
                        .where(
                            ReplyOutgoing.campaign_id == campaign_id,
                            ReplyOutgoing.status == "pending",
                            ReplyOutgoing.available_at <= at,
                        )
                    )
                    if mass_id:
                        # Send the oldest live dialogs first. New incoming
                        # messages extend the window while a row is queued.
                        query = query.outerjoin(ReplyContact, and_(
                            ReplyContact.account_id == ReplyOutgoing.account_id,
                            ReplyContact.peer_id == ReplyOutgoing.peer_id,
                        )).order_by(ReplyContact.incoming_at.asc().nulls_first())
                    key = s.scalar(query.order_by(ReplyOutgoing.created_at, ReplyOutgoing.id).limit(1))
                    if key:
                        return key
            return None

    def begin(self, row_id):
        with session() as s, s.begin():
            r = s.get(ReplyOutgoing, row_id)
            if not r or r.status != "pending":
                return None
            w = s.scalar(
                select(Worker).where(Worker.id == r.worker_id).with_for_update()
            )
            c = s.scalar(
                select(ReplyCampaign)
                .where(ReplyCampaign.id == r.campaign_id)
                .with_for_update()
            )
            if not c or c.status not in {"running", "automatic"}:
                return None
            # Another sender may have finished this row while the campaign
            # lock was being acquired. Recheck after that lock, before the RPC.
            s.refresh(r)
            at = now()
            mass = s.get(ReplyMassCampaign, c.id) is not None
            if (
                r.status != "pending"
                or utc(r.available_at) > at
                or not _broadcast_ready(s, c.id, at, mass=mass)
            ):
                return None
            p = s.get(ReplyProfile, w.id)
            a = s.get(ReplyAccount, r.account_id)
            conn = s.get(ReplyConnection, r.connection_id)
            contact = s.get(ReplyContact, (r.account_id, r.peer_id))
            rule = s.get(ReplyCampaignAutomation, c.id)
            reason = ""
            boss = s.scalar(select(Worker).where(Worker.tg_id == c.owner_id))
            if not is_owner(c.owner_id) or not allowed(boss):
                c.status, c.note = "paused", "Доступ владельца изменился."
                return None
            if not allowed(w):
                reason = "У траффера отозван доступ."
            elif not (
                p
                and p.active_account_id == r.account_id
                and p.binding_revision == r.binding_revision
                and a
                and a.worker_id == w.id
                and a.active_connection_id == r.connection_id
                and conn
                and conn.account_id == r.account_id
                and conn.enabled
                and conn.can_reply
                and not _primary(s, a.tg_id)
            ):
                reason = "Рабочий аккаунт, подключение или права изменились."
            elif rule and not same_sender_binding(
                {"worker_id": r.worker_id, "account_id": r.account_id,
                 "connection_id": r.connection_id, "binding_revision": r.binding_revision},
                json.loads(rule.bindings).get(str(r.account_id)), require_ready=False,
            ):
                reason = "Привязка рабочего аккаунта не подтверждена для этой авторассылки."
            else:
                reason = recipient_reason(
                    s, r.account_id, r.peer_id, premium_only=c.premium_only, require_auto_reply=not mass,
                )
            if reason:
                r.status, r.error, r.finished_at = "skipped", reason, at
                return None
            retry_at = broadcast_next_allowed(s, r.account_id, r.peer_id, at=at,
                                              exclude_outgoing=r.id, in_flight_only=mass)
            if retry_at is not None:
                r.available_at = retry_at
                r.error = ("Ожидаем завершения другой отправки." if mass else
                           "Следующая рассылка этому человеку возможна через 72 часа после предыдущей.")
                return None
            if rule:
                if s.scalar(select(image_post_in_flight_expression(r.account_id, r.peer_id))):
                    r.available_at = at + timedelta(seconds=2)
                    return None
                due_at = utc(contact.incoming_at) + timedelta(
                    seconds=rule.delay_seconds
                )
                if due_at > at:
                    r.available_at = due_at
                    return None
            r.status, r.attempted_at = "sending", now()
            r.attempts += 1
            r.username_at_send = contact.username
            return dict(data(r), connection_stamp=_connection_stamp(s, r.connection_id))

    def finish(self, key, status, error="", messages=None, retry_after=0):
        with session() as s, s.begin():
            row = s.get(ReplyOutgoing, key)
            c = s.scalar(select(ReplyCampaign).where(ReplyCampaign.id == row.campaign_id)
                .with_for_update()) if row else None
            if status == "pending" and c and c.status in {"deleted", "cancelled"}:
                status, error = "cancelled", "Рассылка остановлена владельцем."
            finish_outgoing(s, key, status, error, messages, retry_after)

    def complete(self):
        with session() as s, s.begin():
            for c in s.scalars(
                select(ReplyCampaign)
                .where(ReplyCampaign.status == "running")
                .with_for_update()
            ):
                remaining = s.scalar(
                    select(func.count())
                    .select_from(ReplyOutgoing)
                    .where(
                        ReplyOutgoing.campaign_id == c.id,
                        ReplyOutgoing.status.in_(["pending", "sending"]),
                    )
                )
                if not remaining:
                    c.status = "completed"

    def report(self, actor, key):
        self.get(actor, key)
        with session() as s:
            return dict(
                s.execute(
                    select(ReplyOutgoing.status, func.count())
                    .where(ReplyOutgoing.campaign_id == key)
                    .group_by(ReplyOutgoing.status)
                ).all()
            )

    def mass_report(self, actor, key):
        with session() as s:
            owner(s, actor)
            if s.get(ReplyMassCampaign, key) is None:
                raise ReplyError("Отчёт доступен для рассылки по всем.")
            scope = ReplyOutgoing.campaign_id == key
            accounts, totals = {}, {}
            for aid, name, status, count in s.execute(
                select(ReplyOutgoing.account_id, Worker.display_name, ReplyOutgoing.status, func.count())
                .join(Worker, Worker.id == ReplyOutgoing.worker_id)
                .where(scope)
                .group_by(ReplyOutgoing.account_id, Worker.display_name, ReplyOutgoing.status)
                .order_by(ReplyOutgoing.account_id)
            ):
                account = accounts.setdefault(aid, dict(id=aid, name=name, counts={}))
                account["counts"][status] = account["counts"].get(status, 0) + count
                totals[status] = totals.get(status, 0) + count
            volume = func.count()
            issues = s.execute(
                select(ReplyOutgoing.status, ReplyOutgoing.error, volume)
                .where(scope, ReplyOutgoing.status.in_(("failed", "skipped", "unknown")))
                .group_by(ReplyOutgoing.status, ReplyOutgoing.error)
                .order_by(volume.desc(), ReplyOutgoing.status, ReplyOutgoing.error)
                .limit(5)
            ).all()
            return totals, list(accounts.values()), issues

    def find_peer(self, actor, query):
        with session() as s:
            owner(s, actor)
            q = (
                query.strip()
                .removeprefix("https://")
                .removeprefix("http://")
                .removeprefix("t.me/")
                .strip("/@ ")
                .lower()
            )
            if q.isdecimal() and len(q) < 20:
                return [int(q)]
            return list(
                s.scalars(
                    select(ReplyAlias.peer_id)
                    .where(ReplyAlias.username == q)
                    .order_by(ReplyAlias.peer_id)
                )
            )

    def history(
        self,
        actor,
        *,
        campaign=None,
        peer=None,
        status="all",
        page=0,
        export=False,
        source=None,
    ):
        with session() as s:
            owner(s, actor)
            q = select(ReplyOutgoing)
            if campaign:
                q = q.where(ReplyOutgoing.campaign_id == campaign)
            if source:
                q = q.where(ReplyOutgoing.source == source)
            if peer:
                q = q.where(ReplyOutgoing.peer_id == peer)
            if status != "all":
                q = q.where(ReplyOutgoing.status == status)
            total = s.scalar(select(func.count()).select_from(q.subquery())) or 0
            page = min(max(0, page), max(0, (total - 1) // 6))
            q = q.order_by(ReplyOutgoing.created_at.desc(), ReplyOutgoing.id.desc())
            if export and campaign and s.get(ReplyMassCampaign, campaign):
                # Large campaigns repeat the post on every journal row. The
                # delivery report needs IDs and outcomes, not copies of the post.
                columns = [col for col in ReplyOutgoing.__table__.columns if col.name != "content"]
                return [dict(row) for row in s.execute(q.with_only_columns(*columns)).mappings()], page, total
            if not export:
                q = q.offset(page * 6).limit(6)
            return [data(r) for r in s.scalars(q)], page, total

    def entry(self, actor, key):
        with session() as s:
            owner(s, actor)
            row = s.get(ReplyOutgoing, key)
            if not row:
                raise ReplyError("Запись не найдена.")
            result = data(row)
            result["contact"] = data(s.get(ReplyContact, (row.account_id, row.peer_id)))
            result["account"] = data(s.get(ReplyAccount, row.account_id))
            if row.source == "request":
                from autoresponder_models import (
                    ReplyRequestMessage,
                    ReplyImageMessage,
                    ReplyIncomingImage,
                )

                result["request"] = data(s.get(ReplyRequestMessage, row.id))
                image = s.get(ReplyImageMessage, row.id)
                result["condition"] = image.mode if image else "request"
                result["image"] = (
                    data(s.get(ReplyIncomingImage, image.image_id)) if image else None
                )
            return result


def history_csv(rows):
    include_post = not rows or "content" in rows[0]
    def safe(value):
        value = str(value if value is not None else "")
        return "'" + value if value.lstrip().startswith(("=", "+", "-", "@")) else value

    out = io.StringIO(newline="")
    writer = csv.writer(out, delimiter=";")
    writer.writerow(
        [
            "ID",
            "Источник",
            "Рассылка",
            "Аккаунт",
            "Получатель",
            "Username при запросе",
            "Статус",
            "Создано UTC",
            "Последняя попытка UTC",
            "Завершено UTC",
            "Дата Telegram UTC",
            "Попыток",
            "Подключение",
            "Ошибка",
            "ID сообщений",
        ] + (["Пост JSON"] if include_post else [])
    )
    for r in rows:
        writer.writerow(
            [
                safe(r.get(k))
                for k in (
                    "id",
                    "source",
                    "campaign_id",
                    "account_id",
                    "peer_id",
                    "username_at_send",
                    "status",
                    "created_at",
                    "attempted_at",
                    "finished_at",
                    "telegram_date",
                    "attempts",
                    "connection_id",
                    "error",
                    "message_ids",
                )
            ]
            + ([safe(json.dumps(r["content"], ensure_ascii=False))] if include_post else [])
        )
    return out.getvalue().encode("utf-8-sig")


STORE = AdminStore()
