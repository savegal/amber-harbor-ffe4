"""Allocate offer links among the traffer's automatic tools."""

from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
import re
from urllib.parse import urlsplit

from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter
from sqlalchemy import func, or_, select
from sqlalchemy.exc import IntegrityError

from autoresponder_models import ReplyAccount, ReplyLinkAutomation, ReplyLinkJob, ReplyProfile
from db import InviteLinkRevocation, LinkPermission, Offer, Setting, TransitionChannel, TransitionLinkHistory, Worker, WorkerNotification, WorkerOfferLink, begin_sqlite_immediate, session
from funnel_models import Funnel, FunnelBot, ToolInviteAttempt
from invite_link_rules import OFFER_TOTAL_LINKS_LIMIT, build_invite_link_name
from transition_posts import distinct_snapshot_urls, link_fingerprint, normalize_url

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
        and link.observed_join_mode in (None, mode)
    )


def invite_identity(value):
    normalized = normalize_url(value)
    try:
        url = urlsplit(normalized)
    except ValueError:
        return normalized
    if url.hostname in {"t.me", "telegram.me", "telegram.dog"}:
        match = re.fullmatch(r"/(?:\+|joinchat/)([\w-]+)", url.path, re.ASCII)
        if match:
            return "https://t.me/+" + match[1]
    return normalized


def known_offer_link(s, worker_id, value):
    """Return (known, current link row, old offer ID), including revoked and historical links."""
    identity = invite_identity(value)
    if not identity:
        return False, None, None
    raw = normalize_url(value)
    code = identity.removeprefix("https://t.me/+") if identity.startswith("https://t.me/+") else ""
    filters = [WorkerOfferLink.invite_link.in_({identity, raw, str(value).strip()})]
    if code:
        filters.append(WorkerOfferLink.invite_code == code)
    rows = [row for row in s.scalars(select(WorkerOfferLink).where(or_(*filters)))
            if invite_identity(row.invite_link) == identity]
    fingerprints = {link_fingerprint(raw), link_fingerprint(identity)}
    if code:
        fingerprints.add(link_fingerprint("https://t.me/joinchat/" + code))
    history = list(s.scalars(select(TransitionLinkHistory).where(
        TransitionLinkHistory.link_fingerprint.in_(fingerprints)
    ).order_by(TransitionLinkHistory.id.desc())))
    owners = {row.worker_id for row in [*rows, *history]}
    if owners != {worker_id}:
        return bool(owners), None, None
    link = max(rows, key=lambda row: (valid_link(row, worker_id, s.get(Offer, row.offer_id)), row.id),
               default=None)
    return True, link, link.offer_id if link else (history[0].source_offer_id or 0)


def replacement_offer(s, incumbent_id=None):
    incumbent = s.get(Offer, incumbent_id) if incumbent_id else None
    if incumbent and incumbent.is_open and incumbent.channel_id:
        return incumbent
    offers = list(s.scalars(select(Offer).where(Offer.is_open.is_(True), Offer.channel_id.is_not(None)).limit(2)))
    return offers[0] if len(offers) == 1 else None


def reply_offer(s, profile):
    known, _, offer_id = known_offer_link(s, profile.worker_id, profile.button_url)
    return replacement_offer(s, offer_id) if known and offer_id is not None else None


def transition_selection_key(channel_id):
    return f"traffic_transition_manual:{channel_id}"


def transition_selection(s, channel):
    value = s.scalar(select(Setting.value).where(Setting.key == transition_selection_key(channel.id)))
    parts = (value or "").split(":")
    if len(parts) == 3 and all(part.isdecimal() for part in parts) and int(parts[0]) == channel.version:
        offer = s.get(Offer, int(parts[1]))
        if offer and offer.is_open and offer.channel_id:
            return offer, int(parts[2])
    return None, None


def transition_offer(s, channel):
    if not channel:
        return None
    selected, _ = transition_selection(s, channel)
    if selected:
        return selected
    if channel.current_source_url:
        known, _link, offer_id = known_offer_link(s, channel.worker_id, channel.current_source_url)
        return replacement_offer(s, offer_id) if known and offer_id is not None else None
    try:
        snapshot = json.loads(channel.snapshot_json or "{}")
    except (TypeError, ValueError):
        return None
    urls = distinct_snapshot_urls(snapshot) if isinstance(snapshot, dict) else ()
    if urls:
        sources = {offer_id for url in urls if (offer_id := known_offer_link(s, channel.worker_id, url)[2]) is not None}
        if len(sources) == 1:
            return replacement_offer(s, sources.pop())
        return None
    return replacement_offer(s, channel.current_offer_id)


def funnel_offer(s, funnel):
    for link_id in (funnel.manual_link_id, funnel.auto_link_id, funnel.restored_link_id):
        link = s.get(WorkerOfferLink, link_id) if link_id else None
        offer = s.get(Offer, link.offer_id) if link and link.worker_id == funnel.worker_id else None
        if offer and offer.is_open and offer.channel_id:
            return offer
    return replacement_offer(s)


def reply_manual_key(worker_id):
    return f"traffic_reply_manual:{worker_id}"


def slot_offers(s, slots):
    destinations = {
        FUNNEL: lambda funnel: funnel_offer(s, funnel),
        REPLY: lambda pair: reply_offer(s, pair[1]),
        TRANSITION: lambda channel: transition_offer(s, channel),
    }
    return {slot: offer for slot, config in slots.items() if (offer := destinations[slot](config))}


def slots_for_offer(s, slots, offer):
    return {slot: slots[slot] for slot, target in slot_offers(s, slots).items() if target.id == offer.id}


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
    from autoresponder_service import reply_link_automation_allowed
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
            and reply_link_automation_allowed(s, worker)):
        slots[REPLY] = (auto, profile)
    transition = worker_transition_tx(s, worker_id)
    if (transition and transition.status == "active" and not transition.binding_pending
            and transition.auto_replace_enabled and automation_enabled_tx(s)):
        slots[TRANSITION] = transition
    return slots, worker


def assignment(s, worker_id, offer, slots=None):
    """Reserve explicit selections, retain installed links, then fill free slots."""
    if slots is None:
        slots, _ = active_slots(s, worker_id)
    slots = slots_for_offer(s, slots, offer)
    limit, _ = link_permissions(s, worker_id, offer.id)
    rows = active_links(s, worker_id, offer)
    usable = list({row.invite_link: row for row in reversed(rows) if valid_link(row, worker_id, offer)}.values())
    usable.sort(key=lambda row: row.id)
    if not usable:
        return {}, rows, limit, 0
    by_id = {row.id: row for row in usable}
    pinned, installed = {}, {}
    funnel = slots.get(FUNNEL)
    if funnel:
        pinned[FUNNEL] = by_id.get(funnel.manual_link_id)
        installed[FUNNEL] = by_id.get(funnel.auto_link_id) or by_id.get(funnel.restored_link_id)
    if REPLY in slots:
        profile = slots[REPLY][1]
        _, current, _ = known_offer_link(s, worker_id, profile.button_url)
        installed[REPLY] = by_id.get(current.id) if current else None
        manual = s.scalar(select(Setting).where(Setting.key == reply_manual_key(worker_id)))
        if manual and current and manual.value == str(current.id):
            pinned[REPLY] = installed[REPLY]
    if TRANSITION in slots:
        channel = slots[TRANSITION]
        _, selected_link_id = transition_selection(s, channel)
        pinned[TRANSITION] = by_id.get(selected_link_id)
        _, current, _ = known_offer_link(s, worker_id, channel.current_source_url)
        installed[TRANSITION] = by_id.get(current.id if current else channel.current_link_id)
    pool = list(dict.fromkeys(row for row in [*pinned.values(), *installed.values(), *usable] if row))[:limit]
    assigned = {slot: row for slot, row in pinned.items() if row is not None}
    for slot, row in installed.items():
        if slot not in assigned and row in pool and row not in assigned.values():
            assigned[slot] = row
    for slot in slots:
        if slot not in assigned:
            assigned[slot] = next((row for row in pool if row not in assigned.values()),
                                  installed.get(slot) if installed.get(slot) in pool else pool[0])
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
    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        offer = s.scalar(select(Offer).where(Offer.id == offer_id).with_for_update())
        if not offer or not offer.is_open or not offer.channel_id:
            return None
        slots, worker = active_slots(s, worker_id)
        slots = slots_for_offer(s, slots, offer)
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
    from transition_runtime import _record_link_history_tx

    channel_id, basis, name = attempt.channel_id, attempt.billing_basis, attempt.name
    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        offer = s.scalar(select(Offer).where(Offer.id == attempt.offer_id).with_for_update())
        worker = s.scalar(select(Worker).where(Worker.id == attempt.worker_id).with_for_update())
        current = s.get(ToolInviteAttempt, (attempt.offer_id, attempt.worker_id, attempt.slot_key))
        if (mode_matches and offer and offer.is_open and offer.channel_id == channel_id
                and offer.billing_basis == basis and worker_enabled(worker)):
            slots, _ = active_slots(s, worker.id)
            slots = slots_for_offer(s, slots, offer)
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
    from transition_runtime import queue_transition_job_tx

    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        offer = s.scalar(select(Offer).where(Offer.id == offer_id).with_for_update())
        if not offer or not offer.is_open:
            return
        s.scalar(select(Worker).where(Worker.id == worker_id).with_for_update())
        slots, _ = active_slots(s, worker_id)
        slots = slots_for_offer(s, slots, offer)
        assigned, _, _, _ = assignment(s, worker_id, offer, slots)
        pending = bool(slots and not assigned)
        if TRANSITION in assigned:
            channel = slots[TRANSITION]
            if channel.current_link_id != assigned[TRANSITION].id:
                pending = True
                channel = s.scalar(select(TransitionChannel).where(
                    TransitionChannel.id == channel.id).with_for_update().execution_options(populate_existing=True))
                job = queue_transition_job_tx(s, channel, offer)
                if job.status == "done" and job.target_link_id != assigned[TRANSITION].id:
                    channel.version += 1
                    queue_transition_job_tx(s, channel, offer)
        if REPLY in assigned:
            auto, profile = slots[REPLY]
            auto = s.scalar(select(ReplyLinkAutomation).where(
                ReplyLinkAutomation.worker_id == worker_id).with_for_update().execution_options(populate_existing=True))
            if profile.button_url != assigned[REPLY].invite_link and own_source(s, worker_id, profile.button_url):
                pending = True
                previous = s.scalar(select(ReplyLinkJob).where(
                    ReplyLinkJob.worker_id == worker_id, ReplyLinkJob.offer_id == offer_id,
                    ReplyLinkJob.version == auto.version,
                ))
                if previous and previous.status == "done":
                    auto.version += 1
                queue(s, auto, offer)
        return pending


def notify_allocation_delay(worker_id):
    with session() as s, s.begin():
        worker = s.get(Worker, worker_id)
        if worker_enabled(worker):
            s.add(WorkerNotification(
                worker_id=worker.id, tg_id=worker.tg_id, category="tool_link_allocation_delay",
                text="Не удалось обновить распределение ссылок. Бот повторит попытку. Проверьте текущие ссылки в профиле.",
            ))
