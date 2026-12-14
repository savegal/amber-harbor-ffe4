"""Shared blacklist enforcement and strict broadcast recipient evidence."""

from __future__ import annotations

from datetime import timedelta
import hashlib
import html

from sqlalchemy import and_, case, extract, func, or_, select, union
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import aliased

from config import CFG
from db import GreetingBlacklistId, GreetingBlacklistUsername
from autoresponder_models import (
    ReplyContact,
    ReplyCampaignAutomation,
    ReplyDialog,
    ReplyDelivery,
    ReplyExposure,
    ReplyImageMessage,
    ReplyJob,
    ReplyNotice,
    ReplyOutgoing,
)
from autoresponder_service import now, utc

AUTO_REPLY_REPEAT_INTERVAL = timedelta(days=3)
BROADCAST_REPEAT_INTERVAL = timedelta(days=3)
IMAGE_REPLY_MIN_SECONDS = 10


def _broadcast_activity_stamp(outgoing):
    # Recovery may finish an uncertain attempt much later. That recovery date
    # must not extend the reservation; use the original attempt instead.
    return case(
        (outgoing.status == "sent", func.coalesce(
            outgoing.telegram_date, outgoing.finished_at,
            outgoing.attempted_at, outgoing.created_at,
        )),
        else_=func.coalesce(outgoing.attempted_at, outgoing.created_at),
    )


def broadcast_blocked_expression(account_id, peer_id, at, *, exclude_outgoing=None):
    """One shared 72-hour guard for all owner campaigns on this dialog.

    Campaign state is deliberately absent: pause, deletion and a new campaign
    never erase delivery evidence. A safe FloodWait retry excludes its own row.
    """
    outgoing = aliased(ReplyOutgoing)
    query = select(1).select_from(outgoing).where(
        outgoing.account_id == account_id,
        outgoing.peer_id == peer_id,
        outgoing.source == "broadcast",
        or_(
            outgoing.status == "sending",
            and_(outgoing.status.in_(("sent", "unknown")),
                 _broadcast_activity_stamp(outgoing) > utc(at) - BROADCAST_REPEAT_INTERVAL),
        ),
    )
    if exclude_outgoing is not None:
        query = query.where(outgoing.id != exclude_outgoing)
    return query.correlate_except(outgoing).exists()


def broadcast_activity(s, account_id, peer_id, *, exclude_outgoing=None):
    """Durable last delivery/uncertain attempt and an active RPC flag.

    Ordinary replies and conditional posts have their own rules. Neither they
    nor pending/failed campaign rows consume the broadcast interval.
    """
    outgoing = aliased(ReplyOutgoing)
    query = select(
        func.max(_broadcast_activity_stamp(outgoing)),
        func.count(case((outgoing.status == "sending", 1))),
    ).where(
        outgoing.account_id == account_id,
        outgoing.peer_id == peer_id,
        outgoing.source == "broadcast",
        outgoing.status.in_(("sent", "sending", "unknown")),
    )
    if exclude_outgoing is not None:
        query = query.where(outgoing.id != exclude_outgoing)
    last, in_flight = s.execute(query).one()
    return utc(last), bool(in_flight)


def broadcast_next_allowed(s, account_id, peer_id, *, at=None, exclude_outgoing=None, in_flight_only=False):
    """Return a pending row's next check time, or None when it may send now."""
    at = utc(at or now())
    last, in_flight = broadcast_activity(
        s, account_id, peer_id, exclude_outgoing=exclude_outgoing,
    )
    if in_flight:
        # Wait for the other RPC's actual outcome before applying 72 hours.
        return at + timedelta(seconds=2)
    if not in_flight_only and last is not None and last + BROADCAST_REPEAT_INTERVAL > at:
        return last + BROADCAST_REPEAT_INTERVAL
    return None


def automatic_broadcast_expression(account_id, peer_id, *, status="sent"):
    """Automatic campaigns retain their identity after pause or completion."""
    outgoing = aliased(ReplyOutgoing)
    rule = aliased(ReplyCampaignAutomation)
    query = (
        select(1).select_from(outgoing)
        .join(rule, rule.campaign_id == outgoing.campaign_id)
        .where(
            outgoing.account_id == account_id,
            outgoing.peer_id == peer_id,
            outgoing.source == "broadcast",
            outgoing.status == status,
        )
    )
    if status == "sent":
        query = query.where(
            outgoing.telegram_date.is_not(None),
            outgoing.message_ids.not_in(("", "[]", "null")),
        )
    return query.correlate_except(outgoing, rule).exists()


def image_post_in_flight_expression(account_id, peer_id):
    outgoing, image = aliased(ReplyOutgoing), aliased(ReplyImageMessage)
    return (
        select(1).select_from(outgoing)
        .join(image, image.outgoing_id == outgoing.id)
        .where(
            outgoing.account_id == account_id,
            outgoing.peer_id == peer_id,
            outgoing.source == "request",
            outgoing.status == "sending",
        )
        .correlate_except(outgoing, image).exists()
    )


def image_reply_ready_expression(account_id, peer_id, worker_id, connection_id, image_at):
    """Compare Telegram event dates, never time elapsed while a queue waited.

    The last completed URL/button reply in this dialog is authoritative;
    an older reply cannot bypass the ten-second boundary of a newer reply.
    Epoch extraction works on PostgreSQL and SQLite; Telegram dates use seconds.
    """
    exposure, delivery = aliased(ReplyExposure), aliased(ReplyDelivery)
    outgoing, job = aliased(ReplyOutgoing), aliased(ReplyJob)
    sent_at = (
        select(exposure.sent_at).select_from(exposure)
        .join(delivery, delivery.id == exposure.delivery_id)
        .join(outgoing, outgoing.id == delivery.id)
        .join(job, job.id == delivery.job_id)
        .where(
            exposure.account_id == account_id,
            exposure.peer_id == peer_id,
            exposure.worker_id == worker_id,
            exposure.contains_link.is_(True),
            exposure.sent_at.is_not(None),
            delivery.status == "sent",
            delivery.message_id > 0,
            delivery.part.in_(("url", "button")),
            outgoing.source == "auto",
            outgoing.status == "sent",
            outgoing.telegram_date.is_not(None),
            job.account_id == account_id,
            job.peer_id == peer_id,
            job.worker_id == worker_id,
            job.connection_id == connection_id,
            job.status == "sent",
        )
        .order_by(exposure.sent_at.desc(), exposure.delivery_id.desc()).limit(1)
        .correlate_except(exposure, delivery, outgoing, job).scalar_subquery()
    )
    return extract("epoch", image_at) - extract("epoch", sent_at) >= IMAGE_REPLY_MIN_SECONDS


def auto_reply_activity(s, account_id, peer_id, *, exclude_job=None):
    """Use durable send history, never chat state or the newest incoming date.

    An unknown outcome reserves the same period from its original attempt;
    startup recovery timestamps must not restart that period.
    """
    stamp = case(
        (
            ReplyOutgoing.status == "sent",
            func.coalesce(
                ReplyOutgoing.telegram_date,
                ReplyOutgoing.finished_at,
                ReplyOutgoing.attempted_at,
                ReplyOutgoing.created_at,
            ),
        ),
        else_=func.coalesce(ReplyOutgoing.attempted_at, ReplyOutgoing.created_at),
    )
    q = select(
        func.max(stamp), func.count(case((ReplyOutgoing.status == "sending", 1)))
    ).where(
        ReplyOutgoing.account_id == account_id,
        ReplyOutgoing.peer_id == peer_id,
        ReplyOutgoing.source == "auto",
        ReplyOutgoing.status.in_(["sent", "sending", "unknown"]),
    )
    if exclude_job is not None:
        q = q.outerjoin(ReplyDelivery, ReplyDelivery.id == ReplyOutgoing.id).where(
            or_(ReplyDelivery.job_id.is_(None), ReplyDelivery.job_id != exclude_job)
        )
    last, in_flight = s.execute(q).one()
    return utc(last), bool(in_flight)


def repeat_job_reason(s, job, at):
    last, in_flight = auto_reply_activity(
        s, job.account_id, job.peer_id, exclude_job=job.id
    )
    if in_flight:
        return "Другой автоответ этому человеку уже отправляется."
    # A two-message response is one logical reply. Its second part and safe
    # FloodWait retries must not be blocked by its own delivery journal.
    if (
        job.reply_step == 0
        and last is not None
        and not (
            last + AUTO_REPLY_REPEAT_INTERVAL < utc(job.created_at)
            and last + AUTO_REPLY_REPEAT_INTERVAL < at
        )
    ):
        return "Повторный автоответ возможен только более чем через 3 дня."
    return ""


def answered_people(s, worker_id):
    # Starting the next response must not erase historical unique recipients
    # from statistics while their new job is pending or fails.
    peers = union(
        select(ReplyDialog.peer_id).where(
            ReplyDialog.worker_id == worker_id, ReplyDialog.reply_state == "replied"
        ),
        select(ReplyJob.peer_id).where(
            ReplyJob.worker_id == worker_id, ReplyJob.status == "sent"
        ),
    ).subquery()
    return s.scalar(select(func.count()).select_from(peers)) or 0


def name(value):
    return str(value or "").strip().lstrip("@").lower()


def blacklist_expression(peer, username):
    return or_(
        select(GreetingBlacklistId.user_tg_id)
        .where(GreetingBlacklistId.user_tg_id == peer)
        .exists(),
        select(GreetingBlacklistUsername.username)
        .where(
            GreetingBlacklistUsername.username
            == func.lower(func.ltrim(func.coalesce(username, ""), "@"))
        )
        .exists(),
    )


def blacklisted(s, peer, username=None, *, remember=True):
    if s.get(GreetingBlacklistId, int(peer)) is not None:
        return True
    normalized = name(username)
    rule = s.get(GreetingBlacklistUsername, normalized) if normalized else None
    if rule is None:
        return False
    if remember:
        # Same policy as greetings and the team group: persist the matched ID
        # so renaming the account cannot bypass the common blacklist.
        try:
            with s.begin_nested():
                s.add(
                    GreetingBlacklistId(
                        user_tg_id=int(peer),
                        username=normalized,
                        source="username_match",
                        added_by=rule.added_by,
                    )
                )
                s.flush()
        except IntegrityError:
            pass
    return True


def notify_owner(
    s, account, worker, *, peer, username=None, display_name="", incoming_id=None
):
    # One durable notice per actual incoming message/owner. Retried inbox
    # processing and the final send guard do not duplicate the same alert.
    label = html.escape(str(display_name or "Без имени")[:160])
    handle = "@" + html.escape(name(username)) if username else "без username"
    work_handle = (
        "@" + html.escape(account.username) if account.username else "без username"
    )
    text = (
        "! <b>Сообщение от человека из чёрного списка</b>\n\n"
        f"Человек: {label}\nUsername: {handle}\nID: <code>{int(peer)}</code>\n\n"
        f"Рабочий аккаунт: {html.escape(account.name or str(account.tg_id))}\n"
        f"{work_handle} · ID: <code>{account.tg_id}</code>\n"
        f"Траффер: {html.escape(worker.display_name or str(worker.tg_id))}\n\n"
        "Автоответ заблокирован. Рассылки этому человеку также запрещены."
    )
    for owner in CFG.ADMIN_IDS:
        key = hashlib.sha256(
            f"ar-blacklist:{account.tg_id}:{peer}:{incoming_id}:{owner}".encode()
        ).hexdigest()[:32]
        if s.get(ReplyNotice, key) is None:
            try:
                with s.begin_nested():
                    s.add(
                        ReplyNotice(
                            id=key,
                            chat_id=int(owner),
                            text=text,
                            callback=f"ara:card:{worker.id}",
                            available_at=now(),
                        )
                    )
                    s.flush()
            except IntegrityError:
                pass


def block_job(s, job, account, worker):
    contact = s.get(ReplyContact, (job.account_id, job.peer_id))
    username = contact.username if contact else None
    if not blacklisted(s, job.peer_id, username):
        return False
    job.status, job.error = "cancelled", "Получатель находится в общем чёрном списке."
    notify_owner(
        s,
        account,
        worker,
        peer=job.peer_id,
        username=username,
        display_name=contact.name if contact else "",
        incoming_id=job.incoming_id,
    )
    return True


def completed_reply_expression(account_id, peer_id):
    job = aliased(ReplyJob)
    delivery = aliased(ReplyDelivery)
    outgoing = aliased(ReplyOutgoing)
    text_delivery = aliased(ReplyDelivery)
    text_outgoing = aliased(ReplyOutgoing)
    text_sent = (
        select(1)
        .select_from(text_delivery)
        .join(text_outgoing, text_outgoing.id == text_delivery.id)
        .where(
            text_delivery.job_id == job.id,
            text_delivery.part == "text",
            text_delivery.status == "sent",
            text_delivery.message_id > 0,
            text_outgoing.status == "sent",
            text_outgoing.source == "auto",
            text_outgoing.telegram_date.is_not(None),
        )
        .correlate(job)
        .exists()
    )
    return (
        select(1)
        .select_from(job)
        .join(delivery, delivery.job_id == job.id)
        .join(outgoing, outgoing.id == delivery.id)
        .where(
            job.account_id == account_id,
            job.peer_id == peer_id,
            job.status == "sent",
            delivery.status == "sent",
            delivery.message_id > 0,
            or_(delivery.part == "button", and_(delivery.part == "url", text_sent)),
            outgoing.source == "auto",
            outgoing.status == "sent",
            outgoing.telegram_date.is_not(None),
        )
        .exists()
    )


def recipient_reason(s, account_id, peer_id, *, premium_only=False, require_auto_reply=True):
    contact = s.get(ReplyContact, (account_id, peer_id))
    if blacklisted(s, peer_id, contact.username if contact else None):
        return "Получатель находится в общем чёрном списке."
    if not contact or contact.incoming_at is None:
        return "Нет подтверждённой даты входящего сообщения."
    if not now() - timedelta(hours=24) < utc(contact.incoming_at) <= now():
        return "Нет входящего сообщения за последние 24 часа."
    if require_auto_reply and not s.scalar(select(completed_reply_expression(account_id, peer_id))):
        return (
            "Нет полного подтверждённого автоответа этому человеку от этого аккаунта."
        )
    if premium_only and contact.premium is not True:
        return "Premium по последнему входящему не подтверждён."
    return ""
