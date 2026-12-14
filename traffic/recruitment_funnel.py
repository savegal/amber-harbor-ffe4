"""Recruitment cohorts, observed milestones and post-join follow-ups."""

from __future__ import annotations

import asyncio
import logging
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from uuid import uuid4

from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramNotFound, TelegramRetryAfter
from aiogram.types import LinkPreviewOptions
from sqlalchemy import and_, case, func, or_, select, update

from autoresponder_models import ReplyAccount, ReplyConnection, ReplyJob, ReplyProfile
from autoresponder_policy import blacklisted
from autoresponder_service import Pacer, ReplyError, _connection_error_reason, _run_db, now, utc
from db import Lead, OfferWorkerFinalLead, TeamGroupConfig, TeamGroupJoinRequest, TeamGroupLeave, TransitionChannel, Worker, session
from group_guard import _is_member, get_config
from recruitment_models import (
    RecruitmentChat, RecruitmentConnection, RecruitmentFollowupRule, RecruitmentInbox, RecruitmentMember,
    RecruitmentProgress, RecruitmentSettings,
)
from recruitment_service import RECRUITMENT, _insert_once, _require_owner, _write_session, owner_id


LOG = logging.getLogger(__name__)
_INGRESS = ThreadPoolExecutor(max_workers=1, thread_name_prefix="recruitment-milestones")
_REPORTS = ThreadPoolExecutor(max_workers=1, thread_name_prefix="recruitment-funnel")
_DELIVERY = ThreadPoolExecutor(max_workers=1, thread_name_prefix="recruitment-followups")
PERIODS = (7, 30, 90, 0)
ACTIVE_DAYS = 7
MAX_DELAY = 30 * 1440


async def run_report(function, *args, **kwargs):
    return await _run_db(_REPORTS, function, args, kwargs)


async def _run_delivery(function, *args, **kwargs):
    return await _run_db(_DELIVERY, function, args, kwargs)


def _group(s):
    return s.get(TeamGroupConfig, 1)


def remember_progress_tx(s, actor, peer, field, stamp, *, bot_id=None, update_id=None):
    # Observe only people in the recruitment cohort. Existing start and
    # tool history also covers events committed before their chat was processed.
    chat = s.get(RecruitmentChat, (actor, peer))
    if chat is None or chat.first_incoming_at is None or utc(stamp) < utc(chat.first_incoming_at):
        return
    column = getattr(RecruitmentProgress, field)
    values = {field: stamp}
    if field == "started_at":
        values.update(started_bot_id=bot_id, latest_started_at=stamp)
    elif field == "owner_incoming_at":
        values["owner_incoming_update_id"] = update_id or 0
    if _insert_once(s, RecruitmentProgress, {"owner_id": actor, "peer_id": peer, **values}):
        return
    row_key = (RecruitmentProgress.owner_id == actor, RecruitmentProgress.peer_id == peer)
    if field == "started_at":
        latest = RecruitmentProgress.latest_started_at
        is_latest = or_(latest.is_(None), latest <= stamp)
        s.execute(update(RecruitmentProgress).where(*row_key).values(
            started_at=case((or_(column.is_(None), column > stamp), stamp), else_=column),
            latest_started_at=case((is_latest, stamp), else_=latest),
            started_bot_id=case((is_latest, bot_id), else_=RecruitmentProgress.started_bot_id),
        ))
        return
    newer = field == "owner_incoming_at"
    compare = column < stamp if newer else column > stamp
    if newer:
        compare = or_(compare, and_(column == stamp, or_(
            RecruitmentProgress.owner_incoming_update_id.is_(None),
            RecruitmentProgress.owner_incoming_update_id < (update_id or 0),
        )))
    s.execute(update(RecruitmentProgress).where(
        *row_key, or_(column.is_(None), compare),
    ).values(**values))


def record_tool_tx(s, peer, field):
    actor = owner_id()
    if not actor:
        return
    try:
        with s.begin_nested():
            remember_progress_tx(s, actor, peer, field, now())
    except Exception:
        LOG.exception("[recruitment] Could not record tool adoption")


def _record_start(actor, peer, stamp, bot_id):
    with _write_session() as s:
        remember_progress_tx(s, actor, peer, "started_at", stamp, bot_id=bot_id)


async def capture_start(message, bot):
    actor = owner_id()
    user = message.from_user
    if not actor or not user or user.is_bot or user.id == actor:
        return
    command = (message.text or "").split(maxsplit=1)
    if not command:
        return
    name, addressed, mention = command[0].partition("@")
    if name.lower() not in ("/start", "/register"):
        return
    try:
        if addressed and mention.lower() != ((await bot.me()).username or "").lower():
            return
        await _run_db(_INGRESS, _record_start, (actor, user.id, message.date, bot.id), {})
    except Exception:
        LOG.exception("[recruitment] Could not record bot entry")


def _set_outcome(member, status, outcome=None):
    member.status, member.outcome, member.token = status, outcome, None
    member.followup_updated_at = now()
    if status not in ("queued", "checking"):
        member.due_at = None


def record_membership(actor, group_id, peer, stamp, update_id, present):
    with _write_session() as s:
        config = _group(s)
        if not config or config.chat_id != group_id:
            return
        rule = s.get(RecruitmentFollowupRule, actor, with_for_update=True)
        inserted = _insert_once(s, RecruitmentMember, {
            "owner_id": actor, "group_id": group_id, "peer_id": peer,
            "event_at": stamp, "update_id": update_id, "present": not present,
        })
        member = s.get(RecruitmentMember, (actor, group_id, peer), with_for_update=True)
        order = utc(stamp), update_id
        previous_order = utc(member.event_at), member.update_id
        if not inserted and order == previous_order:
            return
        if not inserted and order < previous_order:
            if present:
                if member.first_join_at is None or utc(stamp) < utc(member.first_join_at):
                    member.first_join_at = stamp
                if member.joined_at is None or utc(stamp) > utc(member.joined_at):
                    member.joined_at = stamp
            elif member.left_at is None or utc(stamp) > utc(member.left_at):
                member.left_at = stamp
            return
        member.event_at, member.update_id, member.present = stamp, update_id, present
        if not present:
            member.left_at = stamp
            if member.status in ("queued", "checking"):
                _set_outcome(member, "skipped", "left")
            return
        member.first_join_at = member.first_join_at or stamp
        member.joined_at = stamp
        if member.status in ("sent", "unknown"):
            return
        enabled_from = rule.enabled_at if rule else None
        if (rule and rule.enabled and config.enabled and enabled_from
                and utc(stamp) >= utc(enabled_from).replace(microsecond=0)):
            member.due_at = utc(stamp) + timedelta(minutes=rule.delay_minutes)
            member.rule_generation = rule.generation
            member.attempts = 0
            if member.status != "sending":
                _set_outcome(member, "queued")
        elif member.status == "sending":
            # Preserve the attempt token to record the outcome of a request
            # already at Telegram. A rejected request cannot revive this stay.
            member.rule_generation, member.due_at = None, None
        elif member.status in ("queued", "checking"):
            _set_outcome(member, "skipped", "off")


async def capture_membership(event, update_id):
    actor = owner_id()
    user = event.new_chat_member.user
    before, after = _is_member(event.old_chat_member), _is_member(event.new_chat_member)
    if not actor or user.is_bot or user.id == actor or before == after:
        return
    config = await _run_db(_INGRESS, get_config, (), {})
    if not config or config["chat_id"] != event.chat.id:
        return
    await _run_db(_INGRESS, record_membership,
                  (actor, event.chat.id, user.id, getattr(event, "date", None) or now(), int(update_id or 0), after), {})


def _lead_exists(worker_id, start, end, *, correlated=False):
    queries = []
    for model in (Lead, OfferWorkerFinalLead):
        query = select(model.id).where(
            model.worker_id == worker_id, model.created_at >= start, model.created_at <= end,
        )
        if correlated:
            query = query.correlate(Worker, RecruitmentChat, RecruitmentProgress)
        queries.append(query.exists())
    return or_(*queries)


def _left_after_join(joined_at, update_id):
    return or_(
        TeamGroupLeave.left_at > joined_at,
        and_(TeamGroupLeave.left_at == joined_at, TeamGroupLeave.left_update_id > update_id),
    )


def funnel(actor, days, source=None, *, by_source=False, at=None):
    _require_owner(actor)
    at = at or now()
    if days not in PERIODS:
        raise ReplyError("Неизвестный период.")
    with session() as s:
        config = _group(s)
        group_id = config.chat_id if config else 0
        chat, progress, member, legacy = RecruitmentChat, RecruitmentProgress, RecruitmentMember, TeamGroupJoinRequest
        since = chat.first_incoming_at
        legacy_joined = and_(legacy.status == "joined", legacy.changed_at.between(since, at))
        observed_join = case(
            (member.first_join_at.between(since, at), member.first_join_at),
            (member.joined_at.between(since, at), member.joined_at),
        )
        joined_at = case(
            (and_(legacy_joined, or_(observed_join.is_(None), legacy.changed_at < observed_join)), legacy.changed_at),
            else_=observed_join,
        )
        joined = joined_at.is_not(None)
        # A leave in the same second as the current observed join counts only
        # when its update follows the join, matching the "present" metric.
        same_second_before_join = and_(
            TeamGroupLeave.left_at == joined_at, member.present.is_(True), member.joined_at == joined_at,
            or_(TeamGroupLeave.left_update_id.is_(None), TeamGroupLeave.left_update_id < member.update_id),
        )
        old_leave = (select(TeamGroupLeave.id).where(
            TeamGroupLeave.group_id == group_id, TeamGroupLeave.user_tg_id == chat.peer_id,
            TeamGroupLeave.left_at.between(joined_at, at),
            case((same_second_before_join, 1), else_=0) == 0,
        ).correlate(chat, member, legacy).exists())
        old_leave_after_join = (select(TeamGroupLeave.id).where(
            TeamGroupLeave.group_id == group_id, TeamGroupLeave.user_tg_id == chat.peer_id,
            TeamGroupLeave.left_at >= legacy.changed_at, TeamGroupLeave.left_at <= at,
        ).correlate(chat, legacy).exists())
        leave_after_observed_join = (select(TeamGroupLeave.id).where(
            TeamGroupLeave.group_id == group_id, TeamGroupLeave.user_tg_id == chat.peer_id,
            _left_after_join(member.joined_at, member.update_id), TeamGroupLeave.left_at <= at,
        ).correlate(chat, member).exists())
        left = and_(joined, or_(member.left_at.between(joined_at, at), old_leave))
        present = and_(joined, or_(and_(member.present.is_(True), ~leave_after_observed_join),
                       and_(member.peer_id.is_(None), legacy_joined, ~old_leave_after_join)))
        first_start = case(
            (progress.started_at.between(since, at), progress.started_at),
            (Worker.last_started_at.between(since, at), Worker.last_started_at),
        )
        latest_start = case(
            (progress.latest_started_at.between(since, at), progress.latest_started_at),
            else_=first_start,
        )
        started = first_start.is_not(None)
        first_lead = _lead_exists(Worker.id, since, at, correlated=True)
        active = and_(Worker.is_approved.is_(True), Worker.is_blocked.is_(False), first_lead,
                      _lead_exists(Worker.id, at - timedelta(days=ACTIVE_DAYS), at, correlated=True))
        replied = (select(ReplyJob.id).where(
            ReplyJob.worker_id == Worker.id, ReplyJob.created_at.between(since, at),
            ReplyJob.status == "sent",
        ).correlate(Worker, chat).exists())
        enabled_connection = (select(ReplyProfile.worker_id)
            .join(ReplyAccount, ReplyAccount.tg_id == ReplyProfile.active_account_id)
            .join(ReplyConnection, ReplyConnection.id == ReplyAccount.active_connection_id)
            .where(ReplyProfile.worker_id == Worker.id, ReplyProfile.enabled.is_(True),
                   ReplyAccount.worker_id == Worker.id, ReplyConnection.enabled.is_(True),
                   ReplyConnection.can_reply.is_(True),
                   ReplyConnection.created_at.between(since, at))
            .correlate(Worker, chat).exists())
        auto = or_(progress.auto_at.between(since, at), replied, enabled_connection)
        bridge = or_(progress.bridge_at.between(since, at), select(TransitionChannel.id).where(
            TransitionChannel.worker_id == Worker.id, TransitionChannel.created_at.between(since, at),
        ).correlate(Worker, chat).exists())
        metrics = {
            "joined": joined, "present": present, "left": left, "started": started,
            "joined_started": latest_start >= joined_at, "first_lead": first_lead,
            "started_lead": _lead_exists(Worker.id, first_start, at, correlated=True), "active": active,
            "auto": auto, "bridge": bridge, "both": and_(auto, bridge),
            "either": or_(auto, bridge), "started_auto": and_(started, auto),
            "started_bridge": and_(started, bridge),
        }
        source_key = func.coalesce(chat.source_worker_id, 0)
        columns = [func.count().label("written")]
        columns.extend(func.coalesce(func.sum(case((condition, 1), else_=0)), 0).label(key)
                       for key, condition in metrics.items())
        if by_source:
            columns.extend([source_key.label("source"), func.max(chat.source_worker).label("name")])
        else:
            columns.append(func.max(chat.source_worker).label("name"))
        stmt = (select(*columns).select_from(chat)
                .outerjoin(Worker, Worker.tg_id == chat.peer_id)
                .outerjoin(progress, and_(progress.owner_id == chat.owner_id, progress.peer_id == chat.peer_id))
                .outerjoin(member, and_(member.owner_id == chat.owner_id, member.group_id == group_id,
                                        member.peer_id == chat.peer_id))
                .outerjoin(legacy, and_(legacy.group_id == group_id, legacy.user_tg_id == chat.peer_id))
                .where(chat.owner_id == actor, since <= at))
        if days:
            stmt = stmt.where(since >= at - timedelta(days=days))
        if source is not None:
            stmt = stmt.where(source_key == source)
        if by_source:
            return list(s.execute(stmt.group_by(source_key)).mappings())
        result = dict(s.execute(stmt).mappings().one())
        result["group"] = config.title or str(group_id) if config else ""
        result["at"] = at
        return result


def _rule(s, actor, *, create=False, lock=False):
    rule = s.get(RecruitmentFollowupRule, actor, with_for_update=lock)
    if rule is None and create:
        _insert_once(s, RecruitmentFollowupRule, {"owner_id": actor})
        rule = s.get(RecruitmentFollowupRule, actor, with_for_update=lock)
    return rule


def followup_panel(actor):
    _require_owner(actor)
    with _write_session() as s:
        rule = _rule(s, actor, create=True)
        config = _group(s)
        counts = dict(s.execute(select(RecruitmentMember.status, func.count()).join(
            RecruitmentChat, and_(RecruitmentChat.owner_id == RecruitmentMember.owner_id,
                                  RecruitmentChat.peer_id == RecruitmentMember.peer_id),
        ).where(RecruitmentMember.owner_id == actor,
                RecruitmentMember.group_id == (config.chat_id if config else 0),
                RecruitmentMember.joined_at >= RecruitmentChat.first_incoming_at,
                RecruitmentMember.status.is_not(None)).group_by(RecruitmentMember.status)).all())
        fields = ("enabled", "delay_minutes", "text", "sender", "skip_messaged", "skip_started", "skip_lead")
        return {**{field: getattr(rule, field) for field in fields}, "counts": counts,
                "group": (config.title or str(config.chat_id)) if config else ""}


def change_followup(actor, field, value):
    _require_owner(actor)
    with _write_session() as s:
        rule = _rule(s, actor, create=True, lock=True)
        if field == "enabled":
            config = _group(s)
            if value and (not config or not config.enabled):
                raise ReplyError("Сначала подключи и включи группу команды.")
            if rule.enabled and not value:
                rule.generation += 1
                s.execute(update(RecruitmentMember).where(
                    RecruitmentMember.owner_id == actor, RecruitmentMember.status.in_(("queued", "checking")),
                ).values(status="skipped", outcome="off", due_at=None, token=None, followup_updated_at=now()))
            elif value and not rule.enabled:
                rule.enabled_at = now()
        elif field == "delay_minutes":
            if not isinstance(value, int) or not 1 <= value <= MAX_DELAY:
                raise ReplyError("Укажи задержку от 1 минуты до 30 суток.")
        elif field == "text":
            value = value.strip()
            if not value or len(value.encode("utf-16-le")) // 2 > 4096:
                raise ReplyError("Нужен текст длиной от 1 до 4096 символов.")
        elif field == "sender":
            if value not in ("auto", "owner", "bot"):
                raise ReplyError("Неизвестный отправитель.")
        elif field not in ("skip_messaged", "skip_started", "skip_lead"):
            raise ReplyError("Неизвестная настройка.")
        setattr(rule, field, value)


def followup_history(actor, page, size=5):
    _require_owner(actor)
    with session() as s:
        config = _group(s)
        updated_at = func.coalesce(
            RecruitmentMember.followup_updated_at, RecruitmentMember.sent_at,
            RecruitmentMember.due_at, RecruitmentMember.joined_at,
        )
        stmt = (
            select(
                RecruitmentMember.peer_id, RecruitmentChat.name, RecruitmentChat.username,
                RecruitmentChat.source_worker_id,
                func.coalesce(Worker.display_name, RecruitmentChat.source_worker).label("source_worker"),
                Worker.username.label("source_worker_username"),
                RecruitmentChat.source_account, RecruitmentChat.source_account_id,
                RecruitmentMember.joined_at, RecruitmentMember.due_at, RecruitmentMember.sent_at,
                RecruitmentMember.status, RecruitmentMember.outcome, updated_at.label("updated_at"),
            )
            .join(RecruitmentChat, and_(RecruitmentChat.owner_id == RecruitmentMember.owner_id,
                                        RecruitmentChat.peer_id == RecruitmentMember.peer_id))
            .outerjoin(Worker, Worker.id == RecruitmentChat.source_worker_id)
            .where(RecruitmentMember.owner_id == actor, RecruitmentMember.status.is_not(None),
                   RecruitmentMember.group_id == (config.chat_id if config else 0),
                   RecruitmentMember.joined_at >= RecruitmentChat.first_incoming_at)
        )
        total = s.scalar(select(func.count()).select_from(stmt.subquery()))
        page = max(0, min(page, (total - 1) // size))
        return list(s.execute(stmt.order_by(updated_at.desc(), RecruitmentMember.peer_id)
                              .limit(size).offset(page * size)).mappings()), page, total


def _hit_after(stamp, event_id, member):
    return bool(stamp and (utc(stamp), event_id or 0) > (utc(member.joined_at), member.update_id))


def _pending_personal_event(s, actor, member, connection_id, *, after_join=False):
    if not connection_id:
        return False
    stmt = select(RecruitmentInbox.id).where(
        RecruitmentInbox.owner_id == actor, RecruitmentInbox.peer_id == member.peer_id,
        RecruitmentInbox.connection_id == connection_id, RecruitmentInbox.status.in_(("queued", "processing")),
    )
    if after_join:
        stmt = stmt.where(RecruitmentInbox.received_at >= member.joined_at)
    return bool(s.scalar(stmt.limit(1)))


def _eligibility(s, actor, rule, member, bot_id, username, *, sending=False, live_username=None):
    config = _group(s)
    if not config or not config.enabled or config.chat_id != member.group_id:
        return None, "group"
    if not rule or not rule.enabled or member.rule_generation != rule.generation:
        return None, "off"
    if not member.present:
        return None, "left"
    settings = s.get(RecruitmentSettings, actor, with_for_update=sending)
    connection_id = settings.connection_id if settings else None
    connection = s.get(RecruitmentConnection, connection_id) if connection_id else None
    chat = s.get(RecruitmentChat, (actor, member.peer_id))
    if not chat or not chat.first_incoming_at:
        reason = "pending" if _pending_personal_event(s, actor, member, connection_id) else "outside"
        return None, reason
    if not member.joined_at or utc(chat.first_incoming_at) > utc(member.joined_at):
        return None, "outside"
    # The existing group-leave handler may have committed the exit even if
    # the recruitment observer missed its update.
    if s.scalar(select(TeamGroupLeave.id).where(
        TeamGroupLeave.group_id == member.group_id, TeamGroupLeave.user_tg_id == member.peer_id,
        _left_after_join(member.joined_at, member.update_id),
    ).limit(1)):
        return None, "left"
    if (blacklisted(s, member.peer_id, chat.username, remember=False)
            or (live_username != chat.username and blacklisted(s, member.peer_id, live_username, remember=False))):
        return None, "blacklist"
    if chat.reason.startswith("Стоп-слово:"):
        return None, "stopword"
    if s.scalar(select(RecruitmentMember.peer_id).where(
        RecruitmentMember.owner_id == actor, RecruitmentMember.peer_id == member.peer_id,
        RecruitmentMember.group_id != member.group_id, RecruitmentMember.status.in_(("sent", "unknown")),
    ).limit(1)):
        return None, "already"
    progress = s.get(RecruitmentProgress, (actor, member.peer_id))
    worker = s.scalar(select(Worker).where(Worker.tg_id == member.peer_id))
    if worker and worker.is_blocked:
        return None, "blacklist"
    entered = bool(progress and progress.started_at and progress.started_bot_id == bot_id)
    old_entry = bool(worker and worker.last_started_at and username
                     and (worker.last_started_bot_username or "").lower() == username.lower())
    if rule.skip_started and (entered or old_entry):
        return None, "started"
    if rule.skip_lead and worker and s.scalar(select(_lead_exists(worker.id, chat.first_incoming_at, now()))):
        return None, "lead"
    if rule.skip_messaged:
        if (progress and _hit_after(progress.owner_incoming_at, progress.owner_incoming_update_id, member)
                or chat.last_incoming_at and utc(chat.last_incoming_at) > utc(member.joined_at)):
            return None, "messaged"
        if (not connection or not connection.enabled or not settings.confirmed_at
                or chat.connection_id != connection.id
                or utc(settings.confirmed_at).replace(microsecond=0) > utc(member.joined_at)):
            return None, "unknown_silence"
        if _pending_personal_event(s, actor, member, connection_id, after_join=True):
            return None, "pending"
    last_incoming = max((utc(stamp) for stamp in (
        chat.last_incoming_at, progress.owner_incoming_at if progress else None,
    ) if stamp is not None), default=None)
    personal = None
    if (rule.sender in ("auto", "owner") and connection and connection.enabled and connection.can_reply
            and settings.confirmed_at and chat.connection_id == connection.id and last_incoming
            and last_incoming > now() - timedelta(hours=24)):
        personal = connection.id
    direct = rule.sender in ("auto", "bot") and (entered or old_entry)
    if personal or direct:
        return {"personal": personal, "revision": connection.revision if personal else None,
                "direct": direct, "text": rule.text}, None
    return None, "unreachable"


def claim_followup(actor):
    with _write_session() as s:
        if not _rule(s, actor):
            return None
        member = s.scalar(select(RecruitmentMember).where(
            RecruitmentMember.owner_id == actor, RecruitmentMember.status == "queued",
            RecruitmentMember.due_at <= now(),
        ).order_by(RecruitmentMember.due_at, RecruitmentMember.peer_id)
            .limit(1).with_for_update(skip_locked=True))
        if member is None:
            return None
        member.status, member.token, member.followup_updated_at = "checking", uuid4().hex, now()
        return member.group_id, member.peer_id, member.token


def _job(s, actor, job):
    group, peer, token = job
    member = s.get(RecruitmentMember, (actor, group, peer), with_for_update=True)
    return member if member and member.token == token and member.status in ("checking", "sending") else None


def _retry(member, wait, outcome):
    member.attempts += 1
    if member.attempts > 8:
        _set_outcome(member, "failed", outcome)
    else:
        retry_at = now() + timedelta(seconds=max(1, wait))
        member.due_at = max(utc(member.due_at), retry_at) if member.due_at else retry_at
        _set_outcome(member, "queued")


def authorize_followup(actor, job, bot_id, username, *, send=False, direct_only=False, live_username=None):
    with _write_session() as s:
        rule = _rule(s, actor, lock=True)
        member = _job(s, actor, job)
        if not member:
            return None
        routes, reason = _eligibility(s, actor, rule, member, bot_id, username,
                                      sending=send, live_username=live_username)
        if reason == "pending":
            _retry(member, 10, "pending")
        elif reason:
            _set_outcome(member, "skipped", reason)
        elif member.due_at and utc(member.due_at) > now():
            _set_outcome(member, "queued")
        elif direct_only and not routes["direct"]:
            _set_outcome(member, "failed", "unreachable")
        else:
            if send:
                member.status = "sending"
                member.followup_updated_at = now()
            return routes
        return None


def finish_followup(actor, job, status, outcome=None, *, wait=None):
    with _write_session() as s:
        member = _job(s, actor, job)
        if not member:
            return
        if wait is not None:
            rule = _rule(s, actor)
            if not member.present:
                _set_outcome(member, "skipped", "left")
            elif rule and rule.enabled and member.rule_generation == rule.generation:
                _retry(member, wait, outcome)
            else:
                _set_outcome(member, "skipped", "off")
            return
        _set_outcome(member, status, outcome)
        if status == "sent":
            member.sent_at = now()


def recover_followups(actor):
    with _write_session() as s:
        s.execute(update(RecruitmentMember).where(
            RecruitmentMember.owner_id == actor, RecruitmentMember.status == "checking",
        ).values(status="queued", token=None, followup_updated_at=now()))
        s.execute(update(RecruitmentMember).where(
            RecruitmentMember.owner_id == actor, RecruitmentMember.status == "sending",
        ).values(status="unknown", outcome="interrupted", token=None, due_at=None, followup_updated_at=now()))


def observe_absent_member(actor, job, checked_at):
    with _write_session() as s:
        member = _job(s, actor, job)
        if not member or member.status != "checking":
            return
        # A live negative result repairs a missed leave without overwriting a
        # membership update that invalidated this check during the request.
        member.present, member.left_at = False, checked_at
        member.event_at, member.update_id = checked_at.replace(microsecond=0), 0
        _set_outcome(member, "skipped", "left")


async def _send_followup(bot, actor, job, username, pacer):
    group, peer, _ = job
    if not await _run_delivery(authorize_followup, actor, job, bot.id, username):
        return
    await pacer.wait()
    checked_at = now()
    try:
        member = await bot.get_chat_member(group, peer, request_timeout=8)
    except TelegramRetryAfter as exc:
        pacer.postpone(exc.retry_after)
        await _run_delivery(finish_followup, actor, job, "queued", "membership", wait=exc.retry_after)
        return
    except (TelegramBadRequest, TelegramForbiddenError):
        await _run_delivery(finish_followup, actor, job, "failed", "membership")
        return
    except Exception:
        await _run_delivery(finish_followup, actor, job, "queued", "membership", wait=60)
        return
    if member.user.id != peer:
        await _run_delivery(finish_followup, actor, job, "failed", "membership")
        return
    if not _is_member(member):
        await _run_delivery(observe_absent_member, actor, job, checked_at)
        return
    for direct_only in (False, True):
        await pacer.wait()
        routes = await _run_delivery(authorize_followup, actor, job, bot.id, username,
                                     send=True, direct_only=direct_only, live_username=member.user.username)
        if not routes:
            return
        connection = None if direct_only else routes["personal"]
        try:
            sent = await bot.send_message(
                peer, routes["text"], business_connection_id=connection, parse_mode=None,
                link_preview_options=LinkPreviewOptions(is_disabled=True), request_timeout=10,
            )
        except TelegramRetryAfter as exc:
            pacer.postpone(exc.retry_after)
            await _run_delivery(finish_followup, actor, job, "queued", "rate", wait=exc.retry_after)
        except (TelegramBadRequest, TelegramForbiddenError, TelegramNotFound) as exc:
            if connection and _connection_error_reason(exc):
                invalid = bool(_connection_error_reason(exc, allow_access_denied=False))
                await _run_delivery(RECRUITMENT.repo.report_connection_loss, actor, connection,
                                    routes["revision"], invalid=invalid)
            if connection and routes["direct"]:
                continue  # Telegram rejected the personal send, so a bot send cannot duplicate it.
            await _run_delivery(finish_followup, actor, job, "failed", "unreachable")
        except asyncio.CancelledError:
            await _run_delivery(finish_followup, actor, job, "unknown", "interrupted")
            raise
        except Exception:
            await _run_delivery(finish_followup, actor, job, "unknown", "interrupted")
        else:
            if sent.message_id:
                await _run_delivery(finish_followup, actor, job, "sent", "owner" if connection else "bot")
            else:
                await _run_delivery(finish_followup, actor, job, "unknown", "interrupted")
        return


async def run_followups(bot, actor):
    pacer = Pacer()
    while True:
        try:
            await _run_delivery(recover_followups, actor)
            while True:
                job = await _run_delivery(claim_followup, actor)
                if job is None:
                    await asyncio.sleep(2)
                    continue
                try:
                    username = (await bot.me()).username
                except Exception:
                    await _run_delivery(finish_followup, actor, job, "queued", "bot", wait=60)
                    continue
                routes = await _run_delivery(authorize_followup, actor, job, bot.id, username)
                if routes:
                    await _send_followup(bot, actor, job, username, pacer)
        except Exception:
            LOG.exception("[recruitment] Follow-up queue failed; retrying")
            await asyncio.sleep(10)
