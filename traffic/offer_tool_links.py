"""Allocate offer links among the traffer's automatic tools."""

from datetime import datetime, timedelta, timezone
from hashlib import sha256

from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter
from sqlalchemy import func, or_, select
from sqlalchemy.exc import IntegrityError

from autoresponder_models import ReplyAccount, ReplyLinkAutomation, ReplyLinkJob, ReplyProfile
from db import InviteLinkRevocation, LinkPermission, Offer, Setting, TransitionChannel, TransitionJob, Worker, WorkerOfferLink, begin_sqlite_immediate, session
from funnel_models import Funnel, FunnelBot, ToolInviteAttempt
from invite_link_rules import OFFER_TOTAL_LINKS_LIMIT, build_invite_link_name

FUNNEL, REPLY, TRANSITION = "funnel", "reply", "transition"
GLOBAL_KEY = "funnel_bots_enabled"


def now():
    return datetime.now(timezone.utc)


def globally_enabled(s):
    flag = s.scalar(select(Setting.value).where(Setting.key == GLOBAL_KEY))
    return flag != "0"


def worker_enabled(worker):
    return bool(worker and worker.is_approved and not worker.is_blocked)


def live_bot(s, funnel):
    return s.get(FunnelBot, funnel.bot_id) if funnel and funnel.bot_id is not None else None


def valid_link(link, worker_id, offer):
    mode = "direct" if offer and offer.billing_basis == "subscriber" else "approval_required"
    return bool(
        link and offer and offer.is_open and offer.channel_id and link.offer_id == offer.id
        and link.worker_id == worker_id and link.is_active and not link.revoked_at
        and link.invite_link.strip() and link.expected_join_mode == mode and not link.mode_mismatch
    )


def link_permissions(s, worker_id, offer_id):
    rows = s.scalars(
        select(LinkPermission)
        .where(LinkPermission.worker_id == worker_id,
               or_(LinkPermission.offer_id == offer_id, LinkPermission.offer_id.is_(None)))
        .order_by(LinkPermission.id.desc())
    ).all()
    project = next((row for row in rows if row.offer_id == offer_id), None)
    default = next((row for row in rows if row.offer_id is None), None)
    return max(1, int((project or default).max_links or 1)) if rows else 1, project


def active_links(s, worker_id, offer):
    return list(s.scalars(
        select(WorkerOfferLink)
        .where(WorkerOfferLink.offer_id == offer.id, WorkerOfferLink.worker_id == worker_id,
               WorkerOfferLink.is_active.is_(True), WorkerOfferLink.revoked_at.is_(None))
        .order_by(WorkerOfferLink.id)
    ))


def active_slots(s, worker_id):
    from autoresponder_service import traffer_autoresponder_feature_enabled_tx
    from transition_runtime import automation_enabled_tx, worker_transition_tx

    worker = s.get(Worker, worker_id)
    if not worker_enabled(worker):
        return {}, None
    slots = {}
    funnel = s.get(Funnel, worker_id)
    identity = live_bot(s, funnel)
    if (funnel and funnel.auto and funnel.enabled and not funnel.paused and globally_enabled(s)
            and identity and identity.status not in {"invalid", "archived", "conflict"}):
        slots[FUNNEL] = funnel
    profile = s.get(ReplyProfile, worker_id)
    auto = s.get(ReplyLinkAutomation, worker_id)
    account = s.get(ReplyAccount, profile.active_account_id) if profile and profile.active_account_id else None
    if (auto and auto.enabled and account and account.worker_id == worker_id
            and traffer_autoresponder_feature_enabled_tx(s, worker.tg_id)):
        slots[REPLY] = (auto, profile)
    transition = worker_transition_tx(s, worker_id)
    if (transition and transition.status == "active" and not transition.binding_pending
            and transition.auto_replace_enabled and automation_enabled_tx(s)):
        slots[TRANSITION] = transition
    return slots, worker


def assignment(s, worker_id, offer, slots=None):
    """Use existing links in creation order and retain an explicit funnel choice."""
    if slots is None:
        slots, _ = active_slots(s, worker_id)
    limit, _ = link_permissions(s, worker_id, offer.id)
    rows = active_links(s, worker_id, offer)
    usable = list({row.invite_link: row for row in reversed(rows) if valid_link(row, worker_id, offer)}.values())
    usable.sort(key=lambda row: row.id)
    pool = usable[:limit]
    funnel = slots.get(FUNNEL)
    if funnel and limit > 1:
        selected = next((row for key in (funnel.manual_link_id, funnel.auto_link_id)
                         for row in usable if row.id == key), None)
        if selected:
            pool = [selected, *[row for row in usable if row.id != selected.id]][:limit]
    assigned = {
        slot: pool[index] if index < len(pool) else pool[0]
        for index, slot in enumerate(slots)
    } if pool else {}
    return assigned, rows, limit, len(pool)


def assigned_link(s, worker_id, offer, slot):
    return assignment(s, worker_id, offer)[0].get(slot)


def _can_create(s, offer, rows, limit, usable_count, slot_count):
    total = s.scalar(select(func.count(func.distinct(WorkerOfferLink.invite_link))).where(
        WorkerOfferLink.offer_id == offer.id, WorkerOfferLink.is_active.is_(True)
    ))
    own_count = len({row.invite_link.strip() for row in rows if row.invite_link.strip()})
    return usable_count < min(limit, slot_count) and own_count < limit and total < OFFER_TOTAL_LINKS_LIMIT


def _plan(worker_id, offer_id):
    from transition_runtime import sole_open_offer_tx

    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        offer = s.scalar(select(Offer).where(Offer.id == offer_id).with_for_update())
        sole = sole_open_offer_tx(s)
        if not offer or not offer.channel_id or not sole or sole.id != offer_id:
            return None
        slots, worker = active_slots(s, worker_id)
        _, rows, limit, count = assignment(s, worker_id, offer, slots)
        if not _can_create(s, offer, rows, limit, count, len(slots)):
            return None
        # A changed set of active links creates a new generation. If the API
        # outcome is uncertain we wait for a manual link in this generation.
        key = sha256(",".join(str(row.id) for row in rows).encode()).hexdigest()[:24]
        attempt = s.get(ToolInviteAttempt, (offer_id, worker_id, key))
        if attempt and attempt.status not in {"created", "retry"}:
            return None
        if attempt and attempt.retry_at and attempt.retry_at.replace(tzinfo=timezone.utc) > now():
            return None
        name = build_invite_link_name(worker.display_name or worker.username or str(worker.tg_id),
                                      worker_id, len(rows) + 1)
        if not attempt:
            attempt = ToolInviteAttempt(offer_id=offer_id, worker_id=worker_id, slot_key=key,
                                        channel_id=offer.channel_id, billing_basis=offer.billing_basis, name=name)
            s.add(attempt)
        if not attempt.url:
            attempt.status = "planned"
            attempt.channel_id, attempt.billing_basis, attempt.name = offer.channel_id, offer.billing_basis, name
        return attempt


def _checkpoint(attempt, status, url="", retry_at=None):
    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        current = s.get(ToolInviteAttempt, (attempt.offer_id, attempt.worker_id, attempt.slot_key))
        if current:
            current.status, current.url, current.retry_at = status, url, retry_at


def _finish(attempt, url, *, mode_matches=True):
    from transition_runtime import _record_link_history_tx, sole_open_offer_tx

    channel_id, basis, name = attempt.channel_id, attempt.billing_basis, attempt.name
    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        offer = s.scalar(select(Offer).where(Offer.id == attempt.offer_id).with_for_update())
        worker = s.scalar(select(Worker).where(Worker.id == attempt.worker_id).with_for_update())
        current = s.get(ToolInviteAttempt, (attempt.offer_id, attempt.worker_id, attempt.slot_key))
        sole = sole_open_offer_tx(s)
        if (mode_matches and offer and sole and sole.id == offer.id and offer.channel_id == channel_id
                and offer.billing_basis == basis and worker_enabled(worker)):
            slots, _ = active_slots(s, worker.id)
            _, rows, limit, count = assignment(s, worker.id, offer, slots)
            if _can_create(s, offer, rows, limit, count, len(slots)):
                mode = "direct" if basis == "subscriber" else "approval_required"
                row = WorkerOfferLink(
                    offer_id=offer.id, worker_id=worker.id, invite_link=url,
                    invite_code=url.rpartition("+")[2] if "+" in url else "",
                    link_name=name, expected_join_mode=mode, observed_join_mode=mode,
                    mode_verified_at=now(), creation_request_key=f"tools:{offer.id}:{worker.id}:{attempt.slot_key}",
                )
                s.add(row)
                if link_permissions(s, worker.id, offer.id)[1] is None:
                    s.add(LinkPermission(worker_id=worker.id, offer_id=offer.id, max_links=limit))
                s.flush()
                _record_link_history_tx(s, row)
                if current:
                    current.status = "done"
                return
        if not s.scalar(select(InviteLinkRevocation.id).where(
            InviteLinkRevocation.chat_id == channel_id, InviteLinkRevocation.invite_link == url
        )):
            try:
                with s.begin_nested():
                    s.add(InviteLinkRevocation(chat_id=channel_id, invite_link=url))
                    s.flush()
            except IntegrityError:
                pass
        if current:
            current.status = "retry"
            current.url = ""
            current.retry_at = now() + timedelta(minutes=5)


async def provision(bot, worker_id, offer_id, db):
    attempt = await db(_plan, worker_id, offer_id)
    if not attempt:
        return
    if attempt.url:
        await db(_finish, attempt, attempt.url)
        return
    try:
        invite = await bot.create_chat_invite_link(
            chat_id=attempt.channel_id, name=attempt.name, creates_join_request=attempt.billing_basis != "subscriber",
            request_timeout=10,
        )
    except TelegramRetryAfter as exc:
        await db(_checkpoint, attempt, "retry", "", now() + timedelta(seconds=exc.retry_after))
    except (TelegramBadRequest, TelegramForbiddenError):
        await db(_checkpoint, attempt, "retry", "", now() + timedelta(minutes=5))
    else:
        url = str(invite.invite_link)
        mode_matches = invite.creates_join_request == (attempt.billing_basis != "subscriber")
        await db(_checkpoint, attempt, "created" if mode_matches else "invalid", url)
        await db(_finish, attempt, url, mode_matches=mode_matches)


def recover_created_invites():
    with session() as s:
        checkpoints = list(s.scalars(select(ToolInviteAttempt).where(
            ToolInviteAttempt.status.in_(("created", "invalid")), ToolInviteAttempt.url != "",
        ).limit(20)))
    for attempt in checkpoints:
        _finish(attempt, attempt.url, mode_matches=attempt.status == "created")


def reconcile_tools(worker_id, offer_id):
    """Apply changed assignments through the tools' existing durable queues."""
    from autoresponder_links import own_source, queue
    from transition_runtime import queue_transition_job_tx, sole_open_offer_tx

    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        locked_offer = s.scalar(select(Offer).where(Offer.id == offer_id).with_for_update())
        offer = sole_open_offer_tx(s)
        if not locked_offer or not offer or offer.id != offer_id:
            return
        s.scalar(select(Worker).where(Worker.id == worker_id).with_for_update())
        slots, _ = active_slots(s, worker_id)
        assigned, _, _, _ = assignment(s, worker_id, offer, slots)
        if TRANSITION in assigned:
            channel = slots[TRANSITION]
            if channel.current_link_id != assigned[TRANSITION].id:
                channel = s.scalar(select(TransitionChannel).where(
                    TransitionChannel.id == channel.id).with_for_update(populate_existing=True))
                job = queue_transition_job_tx(s, channel, offer)
                if job.status == "done" and job.target_link_id != assigned[TRANSITION].id:
                    channel.version += 1
                    queue_transition_job_tx(s, channel, offer)
        if REPLY in assigned:
            auto, profile = slots[REPLY]
            auto = s.scalar(select(ReplyLinkAutomation).where(
                ReplyLinkAutomation.worker_id == worker_id).with_for_update(populate_existing=True))
            if profile.button_url != assigned[REPLY].invite_link and own_source(s, worker_id, profile.button_url):
                previous = s.scalar(select(ReplyLinkJob).where(
                    ReplyLinkJob.worker_id == worker_id, ReplyLinkJob.offer_id == offer_id,
                    ReplyLinkJob.version == auto.version,
                ))
                if previous and previous.status == "done":
                    auto.version += 1
                queue(s, auto, offer)
