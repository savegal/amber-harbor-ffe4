"""Channel administrators and independent, person-level source observations.

This module never writes Leads, subscriber units, balances or offer finals.
Telegram calls are made only by ``scan_due_channels`` outside DB transactions.
"""
from __future__ import annotations

import asyncio
from contextlib import contextmanager, nullcontext
import html
import logging
import os
import threading
import time
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError
from sqlalchemy import and_, case, cast, column, distinct, func, literal, or_, select, String, table, update
from sqlalchemy.exc import SQLAlchemyError

from db import (
    AdminNotification, AudienceAccount, ChannelAdminAnalyticsConfig, ChannelAdminBotAccess,
    ChannelAdminChannel, ChannelAdminOfferChannel, ChannelAdminPerson, ChannelAdminRole,
    ChannelAdminRoleHistory, ChannelAdminSourceAssignment, ChannelTrafficEvent, GreetingBlacklistId,
    GreetingAdminBlacklistExemption, GreetingBlacklistUsername,
    GreetingObservedAdmin, ObservedInviteLink, Offer, Worker, WorkerOfferLink,
    JoinRequestFact, LeadIngestEvent, MembershipEvent,
    SubscriberCountCorrection, SubscriberParticipation,
    SubscriberProjectFinal, SubscriberProjectFinalLine,
    Setting, TeamGroupConfig, TeamGroupKnownChat, TransitionChannel,
    session,
)
from invite_catalog import parse_invite
from config import CFG


SCAN_INTERVAL_SECONDS = max(60, int(os.getenv("CHANNEL_ADMIN_SCAN_INTERVAL_SECONDS", "900")))
_REPORT_GATE = threading.BoundedSemaphore(2)
REPORT_QUERY_TIMEOUT_SECONDS = max(5, min(120, int(os.getenv("CHANNEL_ADMIN_REPORT_QUERY_TIMEOUT_SECONDS", "15"))))


@contextmanager
def report_slot():
    started = time.monotonic()
    if not _REPORT_GATE.acquire(timeout=3.0):
        raise ValueError("Статистика сейчас занята. Повторите открытие через несколько секунд.")
    waited = time.monotonic() - started
    try:
        yield
    finally:
        _REPORT_GATE.release()
        elapsed = time.monotonic() - started
        if elapsed >= 2.0:
            logging.warning("[channel-admin] Report total=%.3fs queue=%.3fs", elapsed, waited)


def begin_report_snapshot(s, *, query_timeout_seconds: int | None = None) -> None:
    """Choose isolation from this session's actual database connection."""
    if s.get_bind().dialect.name == "sqlite":
        s.connection().exec_driver_sql("BEGIN")
    else:
        connection = s.connection(execution_options={"isolation_level": "REPEATABLE READ"})
        if query_timeout_seconds is not None:
            connection.execute(select(func.set_config("statement_timeout",
                str(int(query_timeout_seconds) * 1000), True)))


def utc(value: datetime | None = None) -> datetime:
    if value is None:
        return datetime.now(timezone.utc)
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def current_bot_id() -> int | None:
    try:
        return int(str(CFG.BOT_TOKEN).split(":", 1)[0])
    except (TypeError, ValueError):
        return None


def actor_columns(events=ChannelTrafficEvent):
    """One Telegram ID is one actor even when its observed role changes."""
    kind = case((events.source_kind.in_(("worker", "admin", "bot")), "actor"),
                else_=events.source_kind)
    actor_id = case((events.source_kind == "worker", Worker.tg_id), else_=events.source_id)
    return kind, actor_id


def channel_is_not_team_group(channel_id):
    """Keep the configured and previously configured team chats out of channel analytics."""
    excluded = select(TeamGroupKnownChat.chat_id).union(select(TeamGroupConfig.chat_id).where(
        TeamGroupConfig.id == 1, TeamGroupConfig.chat_id.is_not(None)))
    column = literal(channel_id) if isinstance(channel_id, int) else channel_id
    # A small hashed exclusion set preserves cardinality estimates. Correlated
    # anti-joins against a constant channel caused PostgreSQL to estimate ONE
    # observation and choose quadratic loops for thousands of distinct people.
    return column.not_in(excluded)


def is_team_group_tx(s, channel_id: int) -> bool:
    return not bool(s.scalar(select(literal(True)).where(
        channel_is_not_team_group(int(channel_id)))))


def is_team_group(channel_id: int) -> bool:
    with session() as s:
        return is_team_group_tx(s, channel_id)


def _offer_channels():
    return select(Offer.channel_id).where(Offer.owner_approval_pending.is_(False)).union(
        select(ChannelAdminOfferChannel.channel_id))


def _channel_can_be_monitored(column):
    confirmed_transitions = select(TransitionChannel.channel_id).where(
        TransitionChannel.binding_pending.is_(False)
    )
    return and_(channel_is_not_team_group(column), column.not_in(confirmed_transitions))


def channel_in_admin_scope(channel_id):
    column = literal(channel_id) if isinstance(channel_id, int) else channel_id
    return and_(column.in_(_offer_channels()), _channel_can_be_monitored(column))


def is_admin_channel_tx(s, channel_id: int) -> bool:
    return bool(s.scalar(select(literal(True)).where(channel_in_admin_scope(int(channel_id)))))


def channel_in_observation_scope(channel_id):
    """Observe offer channels and channels where the current bot held admin rights."""
    column = literal(channel_id) if isinstance(channel_id, int) else channel_id
    confirmed = select(ChannelAdminBotAccess.channel_id).where(ChannelAdminBotAccess.is_admin.is_(True))
    if (bot_id := current_bot_id()) is not None:
        confirmed = confirmed.where(ChannelAdminBotAccess.bot_id == bot_id)
    return and_(or_(column.in_(_offer_channels()), column.in_(confirmed)), _channel_can_be_monitored(column))


def is_observed_channel_tx(s, channel_id: int) -> bool:
    return bool(s.scalar(select(literal(True)).where(channel_in_observation_scope(int(channel_id)))))


def observation_access(channel_id: int | list[int] | None = None):
    """Ordered access facts, including late updates, as non-overlapping intervals."""
    stmt = select(ChannelAdminBotAccess.channel_id, ChannelAdminBotAccess.is_admin,
        ChannelAdminBotAccess.observed_at.label("since"),
        func.lead(ChannelAdminBotAccess.observed_at).over(
            partition_by=ChannelAdminBotAccess.channel_id,
            order_by=(ChannelAdminBotAccess.observed_at, ChannelAdminBotAccess.id)).label("until")
    )
    bot_id = current_bot_id()
    if bot_id is not None:
        stmt = stmt.where(ChannelAdminBotAccess.bot_id == bot_id)
    if channel_id is not None:
        ids = [int(channel_id)] if isinstance(channel_id, int) else [int(x) for x in channel_id]
        stmt = stmt.where(ChannelAdminBotAccess.channel_id.in_(ids))
    return stmt.cte("admin_access_intervals")


def observation_events(channel_id: int | list[int] | None = None):
    """Channel facts independent of every offer and its financial admission.

    The legacy offer_id label is a channel scope ID in this read-only view;
    positive IDs from old buttons are resolved by report_target_tx. Every event
    appears once. Requests and joins remain separate, including before any offer.
    """
    ids = ([int(channel_id)] if isinstance(channel_id, int) else
           [int(x) for x in channel_id] if channel_id is not None else None)
    access = observation_access(ids)
    gaps = select(access).where(access.c.is_admin.is_(False)).cte("admin_access_gaps")\
        .prefix_with("MATERIALIZED", dialect="postgresql")
    no_access = select(gaps.c.channel_id).where(
        gaps.c.channel_id == ChannelTrafficEvent.channel_id,
        gaps.c.since <= ChannelTrafficEvent.event_at,
        or_(gaps.c.until.is_(None), ChannelTrafficEvent.event_at < gaps.c.until)).exists()
    links = select(Offer.channel_id, WorkerOfferLink.invite_link,
        func.min(WorkerOfferLink.worker_id).label("worker_id"),
        func.min(WorkerOfferLink.id).label("link_id"))\
        .join(Offer, Offer.id == WorkerOfferLink.offer_id)\
        .where(WorkerOfferLink.invite_link != "")\
        .group_by(Offer.channel_id, WorkerOfferLink.invite_link)\
        .having(func.count(distinct(WorkerOfferLink.worker_id)) == 1)
    if ids is not None:
        links = links.where(Offer.channel_id.in_(ids))
    links = links.cte("admin_exact_workers").prefix_with("MATERIALIZED", dialect="postgresql")
    columns = [column for column in ChannelTrafficEvent.__table__.c
               if column.name not in {"offer_id", "source_kind", "source_id", "worker_offer_link_id"}]
    stmt = select(*columns, ChannelTrafficEvent.channel_id.label("offer_id"),
        case((links.c.worker_id.is_not(None), "worker"), else_=ChannelTrafficEvent.source_kind).label("source_kind"),
        func.coalesce(links.c.worker_id, ChannelTrafficEvent.source_id).label("source_id"),
        func.coalesce(links.c.link_id, ChannelTrafficEvent.worker_offer_link_id).label("worker_offer_link_id"))\
        .select_from(ChannelTrafficEvent)\
        .outerjoin(links, and_(links.c.channel_id == ChannelTrafficEvent.channel_id,
            ChannelTrafficEvent.link_quality == "exact",
            links.c.invite_link == ChannelTrafficEvent.invite_link))\
        .where(ChannelTrafficEvent.event_kind.in_(("request", "join")),
               ChannelTrafficEvent.admission != "admin_role", ~no_access,
               channel_in_observation_scope(ChannelTrafficEvent.channel_id))
    if ids is not None:
        stmt = stmt.where(ChannelTrafficEvent.channel_id.in_(ids))
    return stmt.cte("admin_observations")


def report_events_tx(s, channel_id: int, event_kind: str, *,
                     window_start: datetime | None = None, window_end: datetime | None = None):
    """Normalize a report's facts once, preserving its database snapshot.

    PostgreSQL re-evaluated the access/source view in every report query and
    guessed the cardinality of its CTEs. A private transaction-local table
    gives every subsequent aggregate the same facts and real statistics.
    It is dropped on commit/rollback; pooled connections retain no report.
    """
    observations = observation_events(int(channel_id))
    if s.get_bind().dialect.name != "postgresql":
        return observations
    report_columns = ("id", "event_kind", "channel_id", "user_tg_id", "event_at",
                      "invite_code", "link_quality", "offer_id", "source_kind", "source_id")
    query = select(*(observations.c[name] for name in report_columns)).where(
        observations.c.event_kind == event_kind)
    if window_start is not None:
        query = query.where(observations.c.event_at >= utc(window_start))
    if window_end is not None:
        query = query.where(observations.c.event_at < utc(window_end))
    return materialize_report_query_tx(s, (int(channel_id), str(event_kind), window_start, window_end), query)


def materialize_report_query_tx(s, key, query):
    if s.get_bind().dialect.name != "postgresql":
        return query.cte()
    connection = s.connection()
    transaction = s.get_transaction()
    previous_transaction, snapshots = s.info.get("ca_report_snapshots", (None, {}))
    if previous_transaction is not transaction:
        snapshots = {}
        s.info["ca_report_snapshots"] = (transaction, snapshots)
    if key in snapshots:
        return snapshots[key]
    name = f"ca_report_observations_{len(snapshots)}"
    compiled = query.compile(dialect=connection.dialect, compile_kwargs={"render_postcompile": True})
    connection.exec_driver_sql(f"CREATE TEMP TABLE {name} ON COMMIT DROP AS {compiled}", compiled.params)
    connection.exec_driver_sql(f"ANALYZE {name}")
    result = table(name, *(column(c.name, c.type) for c in query.selected_columns))
    snapshots[key] = result
    return result


def report_target_tx(s, target_id: int):
    """Accept a channel ID or a legacy offer button; both open the whole channel."""
    offer = s.get(Offer, int(target_id)) if int(target_id) > 0 else None
    channel_id = int(offer.channel_id) if offer else int(target_id)
    if not is_observed_channel_tx(s, channel_id):
        raise ValueError("Для канала нет подтверждённого доступа к статистике")
    channel = s.get(ChannelAdminChannel, channel_id)
    latest_offer = s.scalar(select(Offer).where(Offer.channel_id == channel_id)
                           .order_by(Offer.start_at.desc(), Offer.id.desc()).limit(1))
    first_seen = channel.first_seen_at if channel else s.scalar(select(func.min(ChannelTrafficEvent.event_at)).where(
        ChannelTrafficEvent.channel_id == channel_id))
    first_seen = first_seen or (latest_offer.start_at if latest_offer else None)
    return SimpleNamespace(id=channel_id, channel_id=channel_id,
        title=(channel.title if channel else "") or (latest_offer.title if latest_offer else str(channel_id)),
        billing_basis="join_request", is_open=True, stop_at=None, start_at=first_seen,
        financial_offer_id=int(offer.id) if offer else None)


def note_bot_access(channel_id: int, bot_id: int, is_admin: bool,
                    observed_at: datetime | None = None, title: str = "") -> None:
    at = utc(observed_at)
    key = f"{int(channel_id)}:{int(bot_id)}:{at.isoformat()}:{int(is_admin)}"
    with session() as s, s.begin():
        if is_team_group_tx(s, channel_id):
            return
        if is_admin_channel_tx(s, channel_id):
            _channel_tx(s, channel_id, title, at=at)
            s.flush()
            s.scalar(select(ChannelAdminChannel).where(
                ChannelAdminChannel.channel_id == int(channel_id)).with_for_update())
        # Keep confirmations too: a late loss update may belong between two
        # positive observations. Dropping the later confirmation would erase
        # the evidence that access was restored.
        if not s.scalar(select(ChannelAdminBotAccess.id).where(ChannelAdminBotAccess.event_key == key)):
            s.add(ChannelAdminBotAccess(event_key=key, channel_id=int(channel_id), bot_id=int(bot_id),
                                       is_admin=bool(is_admin), observed_at=at))


def observation_status(s, offer) -> dict:
    config = s.get(ChannelAdminAnalyticsConfig, 1)
    bot_id = current_bot_id()
    access_stmt = select(ChannelAdminBotAccess).where(
        ChannelAdminBotAccess.channel_id == int(offer.channel_id),
        ChannelAdminBotAccess.observed_at <= utc())
    gaps_stmt = select(ChannelAdminBotAccess.id).where(
        ChannelAdminBotAccess.channel_id == int(offer.channel_id),
        ChannelAdminBotAccess.is_admin.is_(False))
    if bot_id is not None:
        access_stmt = access_stmt.where(ChannelAdminBotAccess.bot_id == bot_id)
        gaps_stmt = gaps_stmt.where(ChannelAdminBotAccess.bot_id == bot_id)
    access = s.scalar(access_stmt.order_by(
        ChannelAdminBotAccess.observed_at.desc(), ChannelAdminBotAccess.id.desc()).limit(1))
    return {"observation_status": "disabled" if config and not config.enabled else
            "collecting" if access and access.is_admin else "no_rights" if access else "unknown",
            "observation_changed_at": access.observed_at if access else None,
            "observation_until": None,
            "collection_was_paused": bool(config and config.last_disabled_at),
            "had_access_gaps": bool(s.scalar(gaps_stmt.limit(1)))}


def analytics_enabled_tx(s) -> bool:
    config = s.get(ChannelAdminAnalyticsConfig, 1)
    return bool(config.enabled) if config is not None else True


def analytics_enabled() -> bool:
    with session() as s:
        return analytics_enabled_tx(s)


def set_analytics_enabled(enabled: bool) -> None:
    with session() as s, s.begin():
        config = s.get(ChannelAdminAnalyticsConfig, 1, with_for_update=True)
        if config is None:
            config = ChannelAdminAnalyticsConfig(id=1, enabled=True, changed_at=utc())
            s.add(config)
        config.enabled, config.changed_at = bool(enabled), utc()
        if not enabled:
            config.last_disabled_at = utc()
            from channel_admin_waves import finish_open_tx

            finish_open_tx(s, "coverage")


def event_access_allowed_tx(s, channel_id: int, event_at: datetime | None) -> bool:
    """A delayed fact from before access loss is allowed; a known gap is not."""
    if is_team_group_tx(s, channel_id):
        return False
    stmt = select(ChannelAdminBotAccess).where(
        ChannelAdminBotAccess.channel_id == int(channel_id),
        ChannelAdminBotAccess.observed_at <= utc(event_at))
    bot_id = current_bot_id()
    if bot_id is not None:
        stmt = stmt.where(ChannelAdminBotAccess.bot_id == bot_id)
    access = s.scalar(stmt.order_by(
        ChannelAdminBotAccess.observed_at.desc(), ChannelAdminBotAccess.id.desc()).limit(1))
    return access is None or bool(access.is_admin)


def _actor_identity_tx(s, kind: str, source_id: int) -> tuple[str, int]:
    if kind == "worker":
        worker_id = s.scalar(select(Worker.tg_id).where(Worker.id == int(source_id)))
        if worker_id is None:
            raise ValueError("Траффер не найден")
        return "actor", int(worker_id)
    if kind in {"admin", "bot"}:
        return "actor", int(source_id)
    raise ValueError("Неизвестный тип источника")


def _person_tx(s, user_id: int, *, name: str = "", username: str = "",
               is_bot: bool | None = None, at: datetime | None = None,
               force: bool = False) -> ChannelAdminPerson:
    now = utc(at)
    row = s.get(ChannelAdminPerson, int(user_id))
    if row is None:
        row = ChannelAdminPerson(user_tg_id=int(user_id), username=str(username or "")[:64],
                                 display_name=str(name or "")[:128], is_bot=is_bot,
                                 confirmed_admin_ever=False, first_seen_at=now, last_seen_at=now)
        s.add(row)
    else:
        row.first_seen_at = min(utc(row.first_seen_at), now)
        if now >= utc(row.last_seen_at) and (
            force or now - utc(row.last_seen_at) >= timedelta(minutes=5)
            or (username and str(username)[:64] != row.username)
            or (name and str(name)[:128] != row.display_name)
            or (is_bot is not None and bool(is_bot) != row.is_bot)
        ):
            row.last_seen_at = now
            if username:
                row.username = str(username)[:64]
            if name:
                row.display_name = str(name)[:128]
            if is_bot is not None:
                row.is_bot = bool(is_bot)
    return row


def _exclude_admin_tx(s, person: ChannelAdminPerson) -> bool:
    """Persist an automatic rule unless the owner removed this exact ID."""
    user_id = int(person.user_tg_id)
    # Share a stable person-row lock with removal. Recheck the exemption only
    # after obtaining it, so a concurrent scan cannot resurrect a deleted rule.
    s.flush([person])
    s.scalar(select(ChannelAdminPerson.user_tg_id).where(
        ChannelAdminPerson.user_tg_id == user_id).with_for_update())
    rule = s.scalar(select(GreetingBlacklistId).where(
        GreetingBlacklistId.user_tg_id == user_id).with_for_update()
        .execution_options(populate_existing=True))
    repaired = False
    if s.get(GreetingAdminBlacklistExemption, user_id) is None:
        repaired = rule is None or rule.source != "channel_admin"
        if rule is None:
            s.add(GreetingBlacklistId(
                user_tg_id=user_id, username=person.username or None,
                display_name=person.display_name or None, source="channel_admin",
            ))
        else:
            rule.source = "channel_admin"
            if person.username:
                rule.username = person.username
            if person.display_name:
                rule.display_name = person.display_name
    s.execute(AudienceAccount.__table__.delete().where(
        AudienceAccount.user_tg_id == user_id
    ))
    return repaired


def confirm_admin_tx(s, user_tg_id: int, *, name: str = "", username: str = "",
                     is_bot: bool | None = None, at: datetime | None = None,
                     force: bool = False) -> ChannelAdminPerson:
    """Keep confirmed admin IDs permanently excluded in the caller's transaction."""
    person = _person_tx(s, int(user_tg_id), name=name, username=username,
                        is_bot=is_bot, at=at, force=force)
    person.confirmed_admin_ever = True
    _exclude_admin_tx(s, person)
    # Sessions disable autoflush; repeated observations in one transaction
    # must see these exact-ID rows instead of scheduling duplicate inserts.
    s.flush()
    return person


def restore_admin_blacklist_tx(s, *, user_tg_id: int | None = None) -> int:
    """Repair exclusions from saved evidence, including pre-existing databases."""
    people_query = select(ChannelAdminPerson).where(
        ChannelAdminPerson.confirmed_admin_ever.is_(True))
    roles_query = select(ChannelAdminRole.user_tg_id,
                         ChannelAdminRole.last_seen_at.label("observed_at")).where(
        channel_in_admin_scope(ChannelAdminRole.channel_id))
    observed_query = select(GreetingObservedAdmin.user_tg_id,
                            GreetingObservedAdmin.observed_at).where(
        GreetingObservedAdmin.is_admin.is_(True),
        channel_in_admin_scope(GreetingObservedAdmin.channel_id))
    if user_tg_id is not None:
        people_query = people_query.where(ChannelAdminPerson.user_tg_id == int(user_tg_id))
        roles_query = roles_query.where(ChannelAdminRole.user_tg_id == int(user_tg_id))
        observed_query = observed_query.where(GreetingObservedAdmin.user_tg_id == int(user_tg_id))
    people = {int(person.user_tg_id): person for person in s.scalars(people_query)}
    evidence = roles_query.union_all(observed_query).subquery()
    for user_id, observed_at in s.execute(select(
        evidence.c.user_tg_id, func.max(evidence.c.observed_at)
    ).group_by(evidence.c.user_tg_id)):
        if int(user_id) not in people:
            person = s.get(ChannelAdminPerson, int(user_id))
            if person is None:
                person = _person_tx(s, int(user_id), at=observed_at)
            person.confirmed_admin_ever = True
            people[int(user_id)] = person
    repaired = 0
    for user_id, person in people.items():
        repaired += int(_exclude_admin_tx(s, person))
    s.flush()
    return repaired


def repair_out_of_scope_admins() -> int:
    """Remove automatic exclusions backed only by channels outside offer scope."""
    from legacy_channel_admins import HISTORICAL_ADMINS
    from legacy_greeting_blacklist import _load_additional_ids, _load_snapshot

    historical_admins = {user_id for user_id, _, _ in HISTORICAL_ADMINS}
    imported_ids = {user_id for user_id, _ in _load_snapshot()[0]} | set(_load_additional_ids())
    evidence = select(ChannelAdminRole.user_tg_id, ChannelAdminRole.channel_id).union(
        select(GreetingObservedAdmin.user_tg_id, GreetingObservedAdmin.channel_id).where(
            GreetingObservedAdmin.is_admin.is_(True)),
        select(MembershipEvent.affected_user_tg_id, MembershipEvent.channel_id).where(
            or_(MembershipEvent.old_status.in_(("administrator", "creator", "owner")),
                MembershipEvent.new_status.in_(("administrator", "creator", "owner")))),
    ).subquery()
    with session() as s, s.begin():
        marker = "channel_admin_offer_scope_repair_v1"
        if s.scalar(select(Setting).where(Setting.key == marker)) is not None:
            return 0
        legacy_channels = select(ChannelTrafficEvent.channel_id).where(
            ChannelTrafficEvent.offer_id.is_not(None),
            ChannelTrafficEvent.channel_id.not_in(select(Offer.channel_id)),
            ChannelTrafficEvent.channel_id.not_in(select(ChannelAdminOfferChannel.channel_id)),
            channel_is_not_team_group(ChannelTrafficEvent.channel_id),
        ).distinct()
        s.execute(ChannelAdminOfferChannel.__table__.insert().from_select(["channel_id"], legacy_channels))
        removed = 0
        stale = select(evidence.c.user_tg_id).except_(
            select(evidence.c.user_tg_id).where(channel_in_admin_scope(evidence.c.channel_id))
        )
        ids = select(ChannelAdminPerson.user_tg_id).where(
            ChannelAdminPerson.confirmed_admin_ever.is_(True),
            ChannelAdminPerson.user_tg_id.in_(stale),
            ChannelAdminPerson.user_tg_id.not_in(historical_admins),
        )
        for person in s.scalars(select(ChannelAdminPerson)
                                .where(ChannelAdminPerson.user_tg_id.in_(ids))
                                .order_by(ChannelAdminPerson.user_tg_id).with_for_update()):
            person.confirmed_admin_ever = False
            rule = s.get(GreetingBlacklistId, person.user_tg_id, with_for_update=True)
            if rule is None or rule.source != "channel_admin":
                continue
            username_rule = s.get(GreetingBlacklistUsername, (rule.username or "").lower())
            if person.user_tg_id in imported_ids:
                rule.source = "legacy_import"
            elif rule.added_by is not None:
                rule.source = "manual"
            elif username_rule is not None:
                rule.source = "username_match"
            else:
                s.delete(rule)
                removed += 1
        s.add(Setting(key=marker, value=str(removed)))
        return removed


def restore_admin_blacklist() -> int:
    with session() as s, s.begin():
        return restore_admin_blacklist_tx(s)


def _channel_tx(s, channel_id: int, title: str = "", at: datetime | None = None) -> ChannelAdminChannel:
    row = s.get(ChannelAdminChannel, int(channel_id))
    if row is None:
        row = ChannelAdminChannel(channel_id=int(channel_id), title=str(title or "")[:255],
                                  first_seen_at=utc(at), scan_count=0, last_error="")
        s.add(row)
    elif title:
        row.title = str(title)[:255]
    if at is not None and utc(row.first_seen_at) > utc(at):
        row.first_seen_at = utc(at)
    return row


def register_offer_channel_tx(s, channel_id: int, title: str = "") -> None:
    if is_admin_channel_tx(s, channel_id):
        _channel_tx(s, int(channel_id), title).requested_at = utc()


def _queue_new_admin_notice_tx(s, channel: ChannelAdminChannel,
                               person: ChannelAdminPerson, role_name: str,
                               category_suffix: str) -> None:
    caption = html.escape(person.display_name or ("@" + person.username if person.username else str(person.user_tg_id)))
    channel_caption = html.escape(channel.title or str(channel.channel_id))
    for owner_id in {int(value) for value in CFG.ADMIN_IDS}:
        s.add(AdminNotification(
            tg_id=owner_id,
            category=f"channel_admin_new:{channel.channel_id}:{person.user_tg_id}:{category_suffix}"[:160],
            text=(f"◎ <b>Новый администратор канала</b>\n\n"
                  f"{channel_caption}\n{caption} · ID <code>{person.user_tg_id}</code>\n"
                  f"Роль: {html.escape(role_name)}"),
            parse_mode="HTML", status="pending", attempts=0,
        ))


def prepare_admin_notice(notification_id: int, category: str) -> bool:
    from channel_admin_waves import CATEGORY_PREFIX, enabled_tx, notice_is_current_tx

    is_wave = category.startswith(CATEGORY_PREFIX)
    parts = category.split(":", 2)
    try:
        channel_id = int(parts[1])
        confirmed_through = int(parts[2]) if is_wave else 0
    except (IndexError, ValueError):
        channel_id = confirmed_through = 0
    with session() as s, s.begin():
        in_scope = channel_id and is_admin_channel_tx(s, channel_id)
        if in_scope and not is_wave:
            return True
        notice = s.get(AdminNotification, notification_id, with_for_update=True)
        if (in_scope and notice is not None and int(notice.tg_id) in CFG.ADMIN_IDS
                and notice.status in ("pending", "retry")
                and analytics_enabled_tx(s) and enabled_tx(s)
                and notice_is_current_tx(s, channel_id, confirmed_through, utc())):
            return True
        if notice is not None and notice.status in ("pending", "retry"):
            notice.status, notice.next_attempt_at = "superseded", None
        return False


def _source_tx(s, *, channel_id: int, code: str, creator_id: int | None,
               creator_is_bot: bool | None, at: datetime,
               invite_link: str = "") -> tuple[str, int | None, int | None]:
    if code:
        matches = s.execute(select(WorkerOfferLink.id, WorkerOfferLink.worker_id)
            .join(Offer, Offer.id == WorkerOfferLink.offer_id)
            .where(Offer.channel_id == int(channel_id), Offer.is_open.is_(True),
                   Offer.auto_start_queued.is_(False), Offer.start_at <= at,
                   or_(Offer.stop_at.is_(None), Offer.stop_at >= at),
                   or_(WorkerOfferLink.invite_code == code,
                       WorkerOfferLink.invite_link == str(invite_link or "")))
            .limit(2)).all()
        if len(matches) == 1:
            return "worker", int(matches[0][1]), int(matches[0][0])
    if code and invite_link:
        historical_worker, owner_count = s.execute(select(
            func.min(WorkerOfferLink.worker_id),
            func.count(distinct(WorkerOfferLink.worker_id)))
            .join(Offer, Offer.id == WorkerOfferLink.offer_id)
            .where(Offer.channel_id == int(channel_id),
                   WorkerOfferLink.invite_link == str(invite_link).strip())).one()
        if not owner_count:
            historical_worker, owner_count = s.execute(select(
                func.min(ChannelTrafficEvent.source_id),
                func.count(distinct(ChannelTrafficEvent.source_id)))
                .where(ChannelTrafficEvent.channel_id == int(channel_id),
                       ChannelTrafficEvent.invite_code == str(code),
                       ChannelTrafficEvent.invite_link == str(invite_link).strip(),
                       ChannelTrafficEvent.link_quality == "exact",
                       ChannelTrafficEvent.source_kind == "worker",
                       ChannelTrafficEvent.source_id.is_not(None))).one()
        if owner_count == 1:
            # Preserve the channel's observed owner after stop or deletion.
            # No active link ID is passed to the financial project selector.
            return "worker", int(historical_worker), None
    if creator_id is None and code and invite_link:
        observed = s.scalar(select(ObservedInviteLink).where(
            ObservedInviteLink.channel_id == int(channel_id),
            ObservedInviteLink.invite_link == str(invite_link).strip(),
            ObservedInviteLink.invite_code == code).limit(1))
        if observed is not None and observed.creator_tg_id is not None:
            creator_id = int(observed.creator_tg_id)
            creator_is_bot = observed.creator_is_bot
            _person_tx(s, creator_id, name=str(observed.creator_name or ""),
                       username=str(observed.creator_username or ""),
                       is_bot=creator_is_bot, at=at)
    if creator_id is not None:
        if creator_is_bot is None:
            person = s.get(ChannelAdminPerson, int(creator_id))
            creator_is_bot = person.is_bot if person else None
        return ("bot" if creator_is_bot else "admin"), int(creator_id), None
    return "unknown", None, None


def snapshot_offer_sources_tx(s, offer_id: int) -> None:
    """Keep exact channel source facts stable before an offer's links disappear."""
    offer = s.get(Offer, int(offer_id))
    if offer is None:
        return
    channel_id = int(offer.channel_id)
    if not offer.owner_approval_pending and is_admin_channel_tx(s, channel_id):
        if s.get(ChannelAdminOfferChannel, channel_id) is None:
            s.add(ChannelAdminOfferChannel(channel_id=channel_id))
        _channel_tx(s, channel_id, at=offer.start_at)
    owners = (select(WorkerOfferLink.invite_link,
                     func.min(WorkerOfferLink.worker_id).label("worker_id"))
        .join(Offer, Offer.id == WorkerOfferLink.offer_id)
        .where(Offer.channel_id == channel_id, WorkerOfferLink.invite_link != "")
        .group_by(WorkerOfferLink.invite_link)
        .having(func.count(distinct(WorkerOfferLink.worker_id)) == 1)
        .cte("channel_source_owners")
        .prefix_with("MATERIALIZED", dialect="postgresql"))
    # Once deleted, a stale link pointer must not make delayed financial
    # finalization discard the exact source identity saved in this channel.
    s.execute(update(ChannelTrafficEvent).where(
        ChannelTrafficEvent.channel_id == channel_id,
        ChannelTrafficEvent.link_quality == "exact",
        ChannelTrafficEvent.invite_link.in_(select(WorkerOfferLink.invite_link).where(
            WorkerOfferLink.offer_id == int(offer_id))),
        ChannelTrafficEvent.invite_link == owners.c.invite_link).values(
            source_kind="worker", source_id=owners.c.worker_id,
            worker_offer_link_id=None)
        .execution_options(synchronize_session=False))


def _project_tx(s, *, channel_id: int, at: datetime,
                worker_link_id: int | None, code: str = "",
                invite_link: str = "", source_kind: str = "unknown",
                source_id: int | None = None) -> tuple[int | None, str]:
    if worker_link_id is not None:
        link = s.get(WorkerOfferLink, int(worker_link_id))
        if link is not None:
            offer = s.get(Offer, int(link.offer_id))
            if (offer and offer.is_open and not offer.auto_start_queued
                    and int(offer.channel_id) == int(channel_id)
                    and utc(offer.start_at) <= utc(at)
                    and (offer.stop_at is None or utc(offer.stop_at) >= utc(at))):
                return int(offer.id), "pending"
            return None, "outside"
    assignment = None
    if code:
        assignment = s.scalar(select(ChannelAdminSourceAssignment).where(
            ChannelAdminSourceAssignment.channel_id == int(channel_id),
            ChannelAdminSourceAssignment.invite_code == str(code),
            ChannelAdminSourceAssignment.effective_at <= utc(at))
            .order_by(ChannelAdminSourceAssignment.effective_at.desc(),
                      ChannelAdminSourceAssignment.id.desc()).limit(1))
    if assignment is None and source_kind in {"admin", "bot"} and source_id is not None:
        assignment = s.scalar(select(ChannelAdminSourceAssignment).where(
            ChannelAdminSourceAssignment.channel_id == int(channel_id),
            ChannelAdminSourceAssignment.invite_code == "",
            ChannelAdminSourceAssignment.source_kind == source_kind,
            ChannelAdminSourceAssignment.source_id == int(source_id),
            ChannelAdminSourceAssignment.effective_at <= utc(at))
            .order_by(ChannelAdminSourceAssignment.effective_at.desc(),
                      ChannelAdminSourceAssignment.id.desc()).limit(1))
    if assignment is not None:
        assigned_offer = s.get(Offer, int(assignment.offer_id))
        if (assigned_offer is not None and assigned_offer.is_open
                and not assigned_offer.auto_start_queued
                and int(assigned_offer.channel_id) == int(channel_id)
                and utc(assigned_offer.start_at) <= utc(at)
                and (assigned_offer.stop_at is None or utc(assigned_offer.stop_at) >= utc(at))):
            return int(assigned_offer.id), "pending"
        # A stale assignment belongs to the old launch. Its observed request
        # can still be part of a newer launch of this channel, but the old
        # project's ownership must not carry over.
    # Historical worker ownership carries no active link ID. The financial
    # scope of its observation follows the channel's current launch.
    offers = s.scalars(select(Offer).where(
        Offer.channel_id == int(channel_id), Offer.is_open.is_(True),
        Offer.auto_start_queued.is_(False), Offer.start_at <= at,
        or_(Offer.stop_at.is_(None), Offer.stop_at >= at),
    ).limit(2)).all()
    if len(offers) == 1:
        return int(offers[0].id), "pending"
    return None, "unresolved" if len(offers) > 1 else "outside"


def record_request_tx(s, *, ingest_key: str, channel_id: int, user_tg_id: int,
                      event_at: datetime, invite_link: str, metadata: dict | None = None) -> None:
    if (not is_observed_channel_tx(s, channel_id) or not analytics_enabled_tx(s)
            or not event_access_allowed_tx(s, channel_id, event_at)):
        return
    key = "request:" + str(ingest_key)
    if s.scalar(select(ChannelTrafficEvent.id).where(ChannelTrafficEvent.event_key == key)):
        return
    meta = metadata or {}
    at = utc(event_at)
    _channel_tx(s, channel_id, str(meta.get("channel_title") or ""), at=at)
    creator_id = meta.get("creator_tg_id")
    if creator_id is not None:
        _person_tx(s, int(creator_id), name=str(meta.get("creator_name") or ""),
                   username=str(meta.get("creator_username") or ""),
                   is_bot=meta.get("creator_is_bot"), at=at)
    parsed = parse_invite(invite_link, allow_code=False)
    code = parsed.code if parsed.kind == "invite" else ""
    kind, source_id, worker_link_id = _source_tx(
        s, channel_id=channel_id, code=code, creator_id=creator_id,
        creator_is_bot=meta.get("creator_is_bot"), at=at,
        invite_link=str(invite_link or ""))
    offer_id, status = _project_tx(s, channel_id=channel_id, at=at,
                                   worker_link_id=worker_link_id, code=code,
                                   invite_link=str(invite_link or ""),
                                   source_kind=kind, source_id=source_id)
    s.add(ChannelTrafficEvent(
        event_key=key, event_kind="request", channel_id=int(channel_id),
        user_tg_id=int(user_tg_id), event_at=at, received_at=utc(),
        offer_id=offer_id, admission=status, source_kind=kind, source_id=source_id,
        invite_code=code, invite_link=str(invite_link or "") if code else "",
        link_quality="exact" if code else "hidden" if parsed.kind == "masked" else "unknown",
        creator_tg_id=(int(creator_id) if creator_id is not None else
                       int(source_id) if kind in {"admin", "bot"} and source_id is not None else None),
        worker_offer_link_id=worker_link_id,
    ))
    channel = s.get(ChannelAdminChannel, int(channel_id))
    if channel and (channel.requested_at is None or utc(channel.requested_at) < utc() - timedelta(minutes=2)):
        channel.requested_at = utc()


def finalize_request_tx(s, event_id: int, result_offer_id: int | None = None) -> None:
    """Called after the existing financial decision, before acknowledging inbox.

    A threshold-closing request carries its accepted offer ID. Later pending
    requests cannot enter the closed project merely because they were queued.
    """
    from db import LeadIngestEvent
    inbox = s.get(LeadIngestEvent, int(event_id))
    if inbox is None:
        return
    row = s.scalar(select(ChannelTrafficEvent).where(
        ChannelTrafficEvent.event_key == "request:" + str(inbox.ingest_key)).with_for_update())
    if row is None or row.admission != "pending":
        return
    if result_offer_id is not None:
        row.offer_id = int(result_offer_id)
        if row.worker_offer_link_id is not None:
            linked = s.get(WorkerOfferLink, int(row.worker_offer_link_id))
            if linked is None or int(linked.offer_id) != int(result_offer_id):
                # The billing decision is authoritative for project scope. An
                # unrelated worker link must not become this project's owner.
                creator = s.get(ChannelAdminPerson, int(row.creator_tg_id)) if row.creator_tg_id else None
                row.source_kind = "bot" if creator and creator.is_bot else "admin" if creator else "unknown"
                row.source_id = int(row.creator_tg_id) if creator else None
                row.worker_offer_link_id = None
    offer = s.get(Offer, int(row.offer_id)) if row.offer_id is not None else None
    if offer is None or str(offer.billing_basis or "join_request") != "join_request":
        row.admission = "other_basis" if offer else "outside"
    elif result_offer_id == row.offer_id or (
        offer.is_open and (offer.stop_at is None or utc(offer.stop_at) >= utc(row.event_at))
    ):
        row.admission = "admitted"
    else:
        row.admission = "outside"


def record_join_tx(s, event, *, creator_is_bot: bool | None = None) -> None:
    """Capture an actual membership transition independently of its billing unit."""
    if str(event.transition_kind) != "join":
        return
    if (not is_observed_channel_tx(s, event.channel_id) or not analytics_enabled_tx(s)
            or not event_access_allowed_tx(s, event.channel_id, event.event_at)):
        return
    key = "join:" + str(event.event_key)
    if s.scalar(select(ChannelTrafficEvent.id).where(ChannelTrafficEvent.event_key == key)):
        return
    _channel_tx(s, int(event.channel_id), at=event.event_at)
    creator_id = event.invite_creator_tg_id
    observed = s.get(ObservedInviteLink, int(event.observed_link_id)) if event.observed_link_id else None
    if (creator_id is None and observed is not None
            and int(observed.channel_id) == int(event.channel_id)):
        creator_id = observed.creator_tg_id
    if creator_id is not None:
        _person_tx(s, int(creator_id),
                   name=str(observed.creator_name or "") if observed else "",
                   username=str(observed.creator_username or "") if observed else "",
                   is_bot=creator_is_bot if creator_is_bot is not None else observed.creator_is_bot if observed else None,
                   at=event.event_at)
    code = str(event.invite_code or "") if event.invite_link_is_exact else ""
    kind, source_id, worker_link_id = _source_tx(
        s, channel_id=int(event.channel_id), code=code, creator_id=creator_id,
        creator_is_bot=creator_is_bot if creator_is_bot is not None else observed.creator_is_bot if observed else None,
        at=utc(event.event_at), invite_link=str(event.invite_link or ""))
    if event.worker_id is not None:
        kind, source_id = "worker", int(event.worker_id)
        worker_link_id = int(event.worker_offer_link_id) if event.worker_offer_link_id else worker_link_id
    offer_id = int(event.offer_id) if event.offer_id else None
    if event.worker_id is None:
        offer_id, provisional = _project_tx(s, channel_id=int(event.channel_id),
                                             at=utc(event.event_at), worker_link_id=worker_link_id,
                                             code=code, invite_link=str(event.invite_link or ""),
                                             source_kind=kind, source_id=source_id)
    elif offer_id is None:
        offer_id, provisional = _project_tx(s, channel_id=int(event.channel_id),
                                             at=utc(event.event_at), worker_link_id=worker_link_id,
                                             code=code, invite_link=str(event.invite_link or ""),
                                             source_kind=kind, source_id=source_id)
    else:
        provisional = "pending"
    if offer_id is not None and worker_link_id is not None:
        matched_link = s.get(WorkerOfferLink, int(worker_link_id))
        if matched_link is not None and int(matched_link.offer_id) != int(offer_id):
            # A link of another active launch is not this project's worker.
            kind, source_id, worker_link_id = _source_tx(
                s, channel_id=int(event.channel_id), code="", creator_id=creator_id,
                creator_is_bot=(creator_is_bot if creator_is_bot is not None else
                                observed.creator_is_bot if observed else None),
                at=utc(event.event_at),
            )
    offer = s.get(Offer, offer_id) if offer_id is not None else None
    if offer is None:
        admission = provisional
    elif str(offer.billing_basis or "join_request") != "subscriber":
        admission = "other_basis"
    elif (offer.is_open and int(offer.channel_id) == int(event.channel_id)
          and utc(offer.start_at) <= utc(event.event_at)
          and (offer.stop_at is None or utc(offer.stop_at) >= utc(event.event_at))):
        # The membership projection may close this offer at its threshold.
        # Admission is decided when that projection applies this exact event.
        admission = "pending"
    else:
        admission = "outside"
    if str(getattr(event, "new_status", "")) in {"administrator", "creator", "owner"}:
        admission = "admin_role"
    s.add(ChannelTrafficEvent(
        event_key=key, event_kind="join", channel_id=int(event.channel_id),
        user_tg_id=int(event.affected_user_tg_id), event_at=utc(event.event_at),
        received_at=utc(event.received_at), offer_id=offer_id, admission=admission,
        source_kind=kind, source_id=source_id, invite_code=code,
        invite_link=str(event.invite_link or "") if code else "",
        link_quality="exact" if code else "hidden" if parse_invite(event.invite_link, allow_code=False).kind == "masked" else "unknown",
        creator_tg_id=int(creator_id) if creator_id is not None else None,
        worker_offer_link_id=worker_link_id,
    ))


def finalize_join_tx(s, event_key: str) -> None:
    """Decide a join's project boundary in the membership projection transaction."""
    row = s.scalar(select(ChannelTrafficEvent).where(
        ChannelTrafficEvent.event_key == "join:" + str(event_key)).with_for_update())
    if row is None or row.admission != "pending":
        return
    offer = s.get(Offer, int(row.offer_id)) if row.offer_id is not None else None
    if offer is None:
        row.admission = "outside"
    elif str(offer.billing_basis or "join_request") != "subscriber":
        row.admission = "other_basis"
    elif (bool(offer.is_open) and int(offer.channel_id) == int(row.channel_id)
          and utc(offer.start_at) <= utc(row.event_at)
          and (offer.stop_at is None or utc(offer.stop_at) >= utc(row.event_at))):
        row.admission = "admitted"
    else:
        row.admission = "outside"


def note_role_update_tx(s, *, channel_id: int, user_tg_id: int,
                        is_admin: bool, role_name: str, is_bot: bool,
                        name: str = "", username: str = "",
                        event_at: datetime | None = None) -> None:
    """A Telegram role update is itself evidence; a scan later reconciles all roles."""
    if not is_admin_channel_tx(s, channel_id):
        return
    now = utc(event_at)
    channel = _channel_tx(s, int(channel_id), at=now)
    channel.requested_at = utc()
    role = s.get(ChannelAdminRole, (int(channel_id), int(user_tg_id)))
    # Even an older Telegram fact proves that this exact ID was an admin.
    if is_admin or role is not None:
        confirm_admin_tx(s, int(user_tg_id), name=name, username=username,
                         is_bot=is_bot, at=now)
    if role is not None and utc(role.last_seen_at) > now:
        return
    if not is_admin and role is None:
        return
    previous = role.role if role and role.is_current else ""
    next_role = str(role_name or "administrator")[:24] if is_admin else ""
    person = _person_tx(s, int(user_tg_id), name=name, username=username,
                        is_bot=is_bot, at=now, force=True)
    if is_admin:
        person.confirmed_admin_ever = True
    if role is None:
        role = ChannelAdminRole(channel_id=int(channel_id), user_tg_id=int(user_tg_id),
                                role=next_role, is_current=True,
                                first_seen_at=now, last_seen_at=now)
        s.add(role)
    else:
        role.is_current = bool(is_admin)
        role.last_seen_at = now
        role.removed_at = None if is_admin else now
        if is_admin:
            role.role = next_role
    if previous != next_role:
        s.add(ChannelAdminRoleHistory(channel_id=int(channel_id), user_tg_id=int(user_tg_id),
                                      old_role=previous, new_role=next_role, changed_at=now))
    if is_admin and not previous and channel.last_success_at is not None:
        _queue_new_admin_notice_tx(s, channel, person, next_role,
                                   f"event{int(now.timestamp())}")


def request_scan(channel_id: int, title: str = "", *, force: bool = False) -> bool:
    with session() as s:
        with s.begin():
            if not is_admin_channel_tx(s, channel_id):
                return False
            row = _channel_tx(s, int(channel_id), title)
            if not force and row.last_scan_at and utc(row.last_scan_at) > utc() - timedelta(seconds=60):
                return False
            row.requested_at = utc()
            return True


def request_all_scans(*, force: bool = False) -> int:
    with session() as s:
        known = _offer_channels().subquery()
        ids = list(s.scalars(select(known.c.channel_id).where(_channel_can_be_monitored(known.c.channel_id))))
        with s.begin_nested():
            now = utc()
            queued = 0
            for channel_id in ids:
                row = _channel_tx(s, channel_id)
                if not force and row.last_scan_at and utc(row.last_scan_at) > now - timedelta(seconds=60):
                    continue
                row.requested_at = now
                queued += 1
        s.commit()
        return queued


def scan_result(channel_id: int, members: list[dict] | None, *, error: str = "",
                title: str = "", scan_started_at: datetime | None = None) -> list[dict]:
    """Apply only a complete successful snapshot. Return newly found people."""
    now = utc()
    snapshot_at = utc(scan_started_at) if scan_started_at is not None else now
    with session() as s:
        with s.begin():
            if not is_admin_channel_tx(s, channel_id):
                return []
            channel = _channel_tx(s, channel_id, title)
            channel.last_scan_at = now
            channel.requested_at = None
            if members is None:
                channel.last_error = str(error or "Не удалось проверить права")[:1000]
                return []
            baseline = channel.last_success_at is None
            channel.last_success_at = now
            channel.last_error = ""
            channel.scan_count = int(channel.scan_count or 0) + 1
            current = {int(m["id"]): m for m in members if int(m.get("id") or 0) > 0}
            previous = {int(r.user_tg_id): r for r in s.scalars(select(ChannelAdminRole).where(
                ChannelAdminRole.channel_id == int(channel_id), ChannelAdminRole.is_current.is_(True)))}
            new_people = []
            for user_id, member in current.items():
                person = confirm_admin_tx(s, user_id, name=str(member.get("name") or ""),
                                    username=str(member.get("username") or ""),
                                    is_bot=bool(member.get("is_bot")), at=snapshot_at, force=True)
                role_name = str(member.get("role") or "administrator")[:24]
                role = s.get(ChannelAdminRole, (int(channel_id), user_id))
                if role is not None and utc(role.last_seen_at) > snapshot_at:
                    # A role update received during the Telegram API call is
                    # fresher than this full snapshot.
                    continue
                if role is None:
                    role = ChannelAdminRole(channel_id=int(channel_id), user_tg_id=user_id,
                                            role=role_name, is_current=True,
                                            first_seen_at=snapshot_at, last_seen_at=snapshot_at)
                    s.add(role)
                    old_role = ""
                else:
                    old_role = role.role if role.is_current else ""
                    role.role = role_name
                    role.is_current = True
                    role.last_seen_at = snapshot_at
                    role.removed_at = None
                if old_role != role_name:
                    s.add(ChannelAdminRoleHistory(channel_id=int(channel_id), user_tg_id=user_id,
                                                  old_role=old_role, new_role=role_name, changed_at=now))
                if old_role == "" and not baseline:
                    new_people.append({"id": user_id, "name": person.display_name,
                                       "username": person.username, "channel_id": int(channel_id)})
                    _queue_new_admin_notice_tx(s, channel, person, role_name,
                                               f"scan{channel.scan_count}")
                observed = s.get(GreetingObservedAdmin, (int(channel_id), user_id))
                if observed is None:
                    s.add(GreetingObservedAdmin(channel_id=int(channel_id), user_tg_id=user_id,
                                                is_admin=True, observed_at=now))
                else:
                    observed.is_admin = True
                    observed.observed_at = now
            for user_id, role in previous.items():
                if user_id not in current:
                    if utc(role.last_seen_at) > snapshot_at:
                        continue
                    role.is_current = False
                    role.removed_at = now
                    s.add(ChannelAdminRoleHistory(channel_id=int(channel_id), user_tg_id=user_id,
                                                  old_role=role.role, new_role="", changed_at=now))
                    observed = s.get(GreetingObservedAdmin, (int(channel_id), user_id))
                    if observed:
                        observed.is_admin = False
                        observed.observed_at = now
            return new_people


def due_channels(limit: int = 12) -> list[int]:
    now = utc()
    cutoff = now - timedelta(seconds=SCAN_INTERVAL_SECONDS)
    with session() as s:
        known = _offer_channels().subquery()
        ids = list(s.scalars(select(known.c.channel_id).where(_channel_can_be_monitored(known.c.channel_id))))
        rows = {int(r.channel_id): r for r in s.scalars(select(ChannelAdminChannel).where(
            ChannelAdminChannel.channel_id.in_(set(ids))))} if ids else {}
        due = [channel_id for channel_id in set(ids) if channel_id not in rows
               or rows[channel_id].last_scan_at is None
               or (rows[channel_id].requested_at is not None
                   and utc(rows[channel_id].requested_at) > utc(rows[channel_id].last_scan_at))
               or utc(rows[channel_id].last_scan_at) <= cutoff]
        return sorted(due, key=lambda cid: (0 if cid in rows and rows[cid].requested_at else 1,
                                             utc(rows[cid].last_scan_at).timestamp() if cid in rows and rows[cid].last_scan_at else 0))[:limit]


def observation_health(channel_id: int) -> dict[str, int]:
    """Find core facts whose optional channel-traffic observation is absent.

    This is channel-wide, including old facts from before the feature existed.
    It is invoked only on the diagnostic screen, never on the event path.
    """
    with report_slot(), session() as s:
        begin_report_snapshot(s, query_timeout_seconds=REPORT_QUERY_TIMEOUT_SECONDS)
        if not is_observed_channel_tx(s, channel_id):
            return {"requests": 0, "joins": 0}
        request_inbox = int(s.scalar(select(func.count()).select_from(LeadIngestEvent).where(
            LeadIngestEvent.source_channel_id == int(channel_id),
            ~select(ChannelTrafficEvent.id).where(
                ChannelTrafficEvent.event_key == literal("request:") + LeadIngestEvent.ingest_key
            ).exists())) or 0)
        request_archived = int(s.scalar(select(func.count()).select_from(JoinRequestFact).where(
            JoinRequestFact.source_channel_id == int(channel_id),
            ~select(LeadIngestEvent.id).where(
                LeadIngestEvent.ingest_key == JoinRequestFact.ingest_key
            ).exists(),
            ~select(ChannelTrafficEvent.id).where(
                ChannelTrafficEvent.event_key == literal("request:") + JoinRequestFact.ingest_key
            ).exists())) or 0)
        joins = int(s.scalar(select(func.count()).select_from(MembershipEvent).where(
            MembershipEvent.channel_id == int(channel_id),
            MembershipEvent.transition_kind == "join",
            ~select(ChannelTrafficEvent.id).where(
                ChannelTrafficEvent.event_key == literal("join:") + MembershipEvent.event_key
            ).exists())) or 0)
        return {"requests": request_inbox + request_archived, "joins": joins}


def _is_scan_access_denied(exc: Exception) -> bool:
    """Only Telegram's explicit channel-access errors are routine after closure."""
    if isinstance(exc, TelegramForbiddenError):
        return True
    if not isinstance(exc, TelegramBadRequest):
        return False
    detail = str(exc).lower().replace("_", " ")
    return any(marker in detail for marker in (
        "chat not found", "bot was kicked", "bot is not a member",
        "chat admin required", "not enough rights", "bot is not an administrator",
        "member list is inaccessible",
    ))


def _channel_has_current_offer(channel_id: int) -> bool:
    """A historical offer must never hide a failure on a reused channel."""
    with session() as s:
        return bool(s.scalar(select(Offer.id).where(
            Offer.channel_id == int(channel_id),
            or_(Offer.is_open.is_(True), Offer.auto_start_queued.is_(True),
                Offer.owner_approval_pending.is_(True)),
        ).limit(1)))


async def scan_due_channels(bot, *, paused=None) -> None:
    """Bounded periodic scanner; Telegram requests never hold a DB transaction."""
    while True:
        if paused and paused():
            await asyncio.sleep(2)
            continue
        try:
            for channel_id in await asyncio.to_thread(due_channels):
                if paused and paused():
                    break
                try:
                    scan_started_at = utc()
                    administrators = await bot.get_chat_administrators(channel_id, return_bots=True)
                    members = []
                    for item in administrators:
                        user = item.user
                        status = getattr(item, "status", "administrator")
                        members.append({"id": int(user.id), "username": getattr(user, "username", "") or "",
                                        "name": getattr(user, "full_name", "") or "",
                                        "is_bot": bool(getattr(user, "is_bot", False)),
                                        "role": str(getattr(status, "value", status))})
                    await asyncio.to_thread(scan_result, channel_id, members,
                                            scan_started_at=scan_started_at)
                    await asyncio.to_thread(note_bot_access, channel_id, int(bot.id),
                                            any(m["id"] == int(bot.id) for m in members), scan_started_at)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    if (_is_scan_access_denied(exc)
                            and not await asyncio.to_thread(_channel_has_current_offer, channel_id)):
                        # Owners normally remove our bot after closing an offer.
                        # Keep the failed scan in the journal/card and keep polling
                        # for restored access, without sending a diagnostic alert.
                        logging.info("[channel-admin] Historical channel %s unavailable: %s", channel_id, exc)
                    else:
                        logging.warning("[channel-admin] Scan %s failed: %s", channel_id, exc)
                    await asyncio.to_thread(scan_result, channel_id, None, error=str(exc))
                await asyncio.sleep(0.2)
        except asyncio.CancelledError:
            raise
        except Exception:
            logging.exception("[channel-admin] Scanner iteration failed")
        await asyncio.sleep(30)


def _project_report_internal(offer_id: int, *, pairs_kind: str = "", pairs_page: int = 0,
                   source_page: int = 0, source_size: int = 6, link_page: int = 0,
                   event_kind: str = "request",
                   source_filter: tuple[str, int] | None = None,
                   link_filter: str = "",
                   link_source_filter: tuple[str, int] | None = None,
                   inside_source: tuple[str, int] | None = None,
                   window_start: datetime | None = None,
                   window_end: datetime | None = None,
                   include_sources: bool = True,
                   include_links: bool = True,
                   include_source_crossings: bool = True,
                   include_link_crossings: bool = True,
                   include_current_unknown: bool = True,
                   _session=None) -> dict:
    """One SQL-consistent read snapshot; aggregates are over people, never pages.

    All queries use the same transaction. PostgreSQL receives a repeatable-read
    snapshot for this read, while SQLite's read transaction provides its normal
    statement snapshot. Financial admission does not gate observed traffic.
    Unrequested summary details are None, never a fabricated zero. Callers may
    omit only fields their screen does not display.
    """
    with (session() if _session is None else nullcontext(_session)) as s:
        if _session is None:
            begin_report_snapshot(s, query_timeout_seconds=REPORT_QUERY_TIMEOUT_SECONDS)
        offer = report_target_tx(s, offer_id)
        offer_id = int(offer.channel_id)
        if offer is None:
            raise ValueError("Проект не найден")
        events = report_events_tx(s, offer_id, event_kind,
                                 window_start=window_start, window_end=window_end).c
        channel = s.get(ChannelAdminChannel, int(offer.channel_id))
        if event_kind not in {"request", "join"}:
            raise ValueError("Неизвестный вид статистики")
        kind = event_kind
        actor_kind, actor_id = actor_columns(events)
        base_stmt = select(
            events.id.label("id"), events.user_tg_id.label("user_id"),
            events.event_at.label("event_at"),
            events.source_kind.label("source_kind"),
            events.source_id.label("source_id"),
            actor_kind.label("actor_kind"), actor_id.label("actor_id"),
            events.invite_code.label("code"),
            events.link_quality.label("quality"),
        ).outerjoin(Worker, and_(events.source_kind == "worker",
                                 Worker.id == events.source_id)).where(
                events.offer_id == int(offer_id),

                events.event_kind == kind)
        if window_start:
            base_stmt = base_stmt.where(events.event_at >= utc(window_start))
        if window_end:
            base_stmt = base_stmt.where(events.event_at < utc(window_end))
        base = base_stmt.cte("traffic_base")
        person_order = dict(partition_by=base.c.user_id,
                            order_by=(base.c.event_at.desc(), base.c.id.desc()))
        ranked_query = select(base,
            func.row_number().over(**person_order).label("rn"),
            func.first_value(base.c.actor_kind).over(**person_order).label("current_kind"),
            func.first_value(base.c.actor_id).over(**person_order).label("current_id"),
        )
        needs_latest = (include_sources or include_links or include_current_unknown
                        or pairs_kind == "transfers")
        latest_ranked = (materialize_report_query_tx(s,
            ("ranked", offer_id, event_kind, window_start, window_end), ranked_query)
            if needs_latest else ranked_query.cte("traffic_ranked"))
        latest = select(latest_ranked).where(latest_ranked.c.rn == 1).cte("traffic_latest")
        source_key = base.c.actor_kind + ":" + cast(base.c.actor_id, String)
        totals = s.execute(select(func.count(base.c.id), func.count(distinct(base.c.user_id)),
            func.min(base.c.event_at), func.max(base.c.event_at),
            func.sum(case((base.c.quality == "hidden", 1), else_=0)),
            func.sum(case((base.c.quality != "exact", 1), else_=0)),
            func.sum(case((base.c.actor_id.is_(None), 1), else_=0)),
            func.count(distinct(case((base.c.actor_id.is_not(None), source_key)))),
            func.count(distinct(case((and_(base.c.quality == "exact", base.c.code != ""), base.c.code)))),
        )).one()
        pending = 0  # Observations are visible before the independent billing decision.
        current_unknown = (int(s.scalar(select(func.count()).select_from(latest).where(
            latest.c.actor_id.is_(None))) or 0) if include_current_unknown else None)
        source_history = select(
            base.c.actor_kind, base.c.actor_id,
            func.max(case((base.c.source_kind == "worker", base.c.source_id))).label("worker_id"),
            func.max(case((base.c.source_kind == "admin", 1), else_=0)).label("admin_role"),
            func.max(case((base.c.source_kind == "bot", 1), else_=0)).label("bot_role"),
            func.count(base.c.id).label("events"),
            func.count(distinct(base.c.user_id)).label("audience"),
            func.sum(case((base.c.quality == "hidden", 1), else_=0)).label("hidden"),
        ).where(base.c.actor_id.is_not(None)).group_by(base.c.actor_kind, base.c.actor_id).subquery()
        # One row per person/source, regardless of repeated requests or links.
        # Movement is a CURRENT distribution, not a count of transition events:
        # A -> B -> A leaves the person at A, incoming once, outgoing once at B.
        # A -> B -> C is outgoing once at both A and B and incoming once at C.
        # Unknown latest sources are separate; they must not invent a recipient.
        # Carry the latest owner through the window before removing unknown
        # sources. Avoid joining whole person histories: PostgreSQL can choose
        # quadratic nested loops before its statistics catch up with a busy offer.
        source_people = select(latest_ranked.c.user_id, latest_ranked.c.actor_kind,
            latest_ranked.c.actor_id, latest_ranked.c.current_kind, latest_ranked.c.current_id)\
            .where(latest_ranked.c.actor_id.is_not(None)).distinct().cte("source_people")
        source_states = select(source_people, func.count().over(
            partition_by=source_people.c.user_id).label("sources")).cte("source_states")
        is_current = and_(source_states.c.actor_kind == source_states.c.current_kind,
                          source_states.c.actor_id == source_states.c.current_id)
        is_outgoing = and_(source_states.c.current_id.is_not(None), or_(
            source_states.c.actor_kind != source_states.c.current_kind,
            source_states.c.actor_id != source_states.c.current_id))
        source_current = (select(
            source_states.c.actor_kind.label("kind"), source_states.c.actor_id.label("id"),
            func.sum(case((is_current, 1), else_=0)).label("current"),
            func.sum(case((and_(is_current, source_states.c.sources > 1), 1), else_=0)).label("incoming"),
            func.sum(case((is_outgoing, 1), else_=0)).label("outgoing"),
            func.sum(case((source_states.c.current_id.is_(None), 1), else_=0)).label("unattributed"))
            .group_by(source_states.c.actor_kind, source_states.c.actor_id).subquery())
        source_total = int(totals[7] or 0)
        source_size = max(1, min(int(source_size), 6))
        source_page = min(max(0, int(source_page)), max(0, (source_total - 1) // source_size))
        source_stmt = select(source_history,
            func.coalesce(source_current.c.current, 0).label("current"),
            func.coalesce(source_current.c.incoming, 0).label("incoming"),
            func.coalesce(source_current.c.outgoing, 0).label("outgoing"),
            func.coalesce(source_current.c.unattributed, 0).label("unattributed"))\
            .outerjoin(source_current, and_(source_history.c.actor_kind == source_current.c.kind,
                                            source_history.c.actor_id == source_current.c.id))
        if source_filter:
            selected_kind, selected_id = _actor_identity_tx(s, *source_filter)
            source_stmt = source_stmt.where(source_history.c.actor_kind == selected_kind,
                                            source_history.c.actor_id == selected_id)
        else:
            source_stmt = source_stmt.order_by(func.coalesce(source_current.c.current, 0).desc(),
                source_history.c.audience.desc(), source_history.c.actor_kind,
                source_history.c.actor_id).limit(source_size).offset(max(0, source_page) * source_size)
        sources = [{"kind": "worker" if r.worker_id is not None else
                    ("bot" if r.bot_role else "admin" if r.actor_kind == "actor" else str(r.actor_kind)),
                    "id": int(r.worker_id if r.worker_id is not None else r.actor_id),
                    "mixed_roles": bool(r.worker_id is not None and (r.admin_role or r.bot_role)),
                    "events": int(r.events), "audience": int(r.audience),
                    "current": int(r.current), "incoming": int(r.incoming),
                    "outgoing": int(r.outgoing), "unattributed": int(r.unattributed),
                    "exclusive_current": int(r.current) - int(r.incoming),
                    "hidden_events": int(r.hidden or 0)}
                   for r in s.execute(source_stmt)] if include_sources else []
        transfers, transfers_total, transfers_page = [], 0, 0
        if pairs_kind == "transfers" and source_filter:
            visited_self = and_(
                source_people.c.actor_kind == selected_kind,
                source_people.c.actor_id == selected_id)
            peers = select(source_people, func.max(case((visited_self, 1), else_=0)).over(
                partition_by=source_people.c.user_id).label("visited_self")).subquery()
            at_self = and_(peers.c.current_kind == selected_kind, peers.c.current_id == selected_id)
            at_peer = and_(peers.c.current_kind == peers.c.actor_kind,
                           peers.c.current_id == peers.c.actor_id)
            transfer_rows = select(
                peers.c.actor_kind, peers.c.actor_id,
                func.count().label("people"),
                func.sum(case((at_self, 1), else_=0)).label("incoming"),
                func.sum(case((at_peer, 1), else_=0)).label("outgoing"),
                func.sum(case((peers.c.current_id.is_(None), 1), else_=0)).label("unknown"),
            ).where(peers.c.visited_self == 1, or_(peers.c.actor_kind != selected_kind,
                                                 peers.c.actor_id != selected_id))\
                .group_by(peers.c.actor_kind, peers.c.actor_id).subquery()
            transfers_total = int(s.scalar(select(func.count()).select_from(transfer_rows)) or 0)
            transfers_page = min(max(0, int(pairs_page)), max(0, (transfers_total - 1) // 6))
            transfers = [{"key": f"{r.actor_kind}:{r.actor_id}", "people": int(r.people),
                          "incoming": int(r.incoming), "outgoing": int(r.outgoing),
                          "unknown": int(r.unknown),
                          "elsewhere": int(r.people - r.incoming - r.outgoing - r.unknown)}
                         for r in s.execute(select(transfer_rows).order_by(
                             (transfer_rows.c.incoming + transfer_rows.c.outgoing).desc(),
                             transfer_rows.c.people.desc(), transfer_rows.c.actor_kind,
                             transfer_rows.c.actor_id).limit(6).offset(transfers_page * 6))]
        link_base = base
        link_latest = latest
        if link_source_filter:
            selected_kind, selected_id = _actor_identity_tx(s, *link_source_filter)
            link_base = select(base).where(
                base.c.actor_kind == selected_kind,
                base.c.actor_id == selected_id).subquery()
            link_latest = select(latest).where(
                latest.c.actor_kind == selected_kind,
                latest.c.actor_id == selected_id).subquery()
        link_history = (select(link_base.c.code.label("code"),
            func.count(link_base.c.id).label("events"),
            func.count(distinct(link_base.c.user_id)).label("audience"))
            .where(link_base.c.quality == "exact", link_base.c.code != "")
            .group_by(link_base.c.code).subquery())
        link_current = (select(link_latest.c.code.label("code"), func.count().label("current"))
            .where(link_latest.c.quality == "exact", link_latest.c.code != "")
            .group_by(link_latest.c.code).subquery())
        link_stmt = select(link_history, func.coalesce(link_current.c.current, 0).label("current"))\
            .outerjoin(link_current, link_history.c.code == link_current.c.code)
        if link_source_filter:
            own_links = s.execute(select(
                func.count(distinct(case((and_(link_base.c.quality == "exact", link_base.c.code != ""), link_base.c.code)))),
                func.sum(case((link_base.c.quality != "exact", 1), else_=0)),
            )).one()
            link_total = int(own_links[0] or 0)
        else:
            link_total = int(totals[8] or 0)
        link_page = min(max(0, int(link_page)), max(0, (link_total - 1) // 6))
        if link_filter:
            link_stmt = link_stmt.where(link_history.c.code == str(link_filter))
        else:
            link_stmt = (link_stmt.order_by(func.coalesce(link_current.c.current, 0).desc(),
                link_history.c.audience.desc(), link_history.c.code)
                .limit(6).offset(max(0, link_page) * 6))
        links = [{"code": str(r.code), "events": int(r.events),
                  "audience": int(r.audience), "current": int(r.current)}
                 for r in s.execute(link_stmt)] if include_links else []

        # DISTINCT first: repeats by one person on the same source/link are
        # neither new people nor intersections. Unknown source is not an actor.
        source_points = select(base.c.user_id.label("user_id"),
            source_key.label("key")).where(base.c.actor_id.is_not(None)).distinct().subquery()
        source_crossing_people = select(source_points.c.user_id).group_by(
            source_points.c.user_id).having(func.count() >= 2).subquery()
        source_crossings = (int(s.scalar(select(func.count()).select_from(source_crossing_people)) or 0)
                            if include_source_crossings else None)
        exact_points = select(base.c.user_id.label("user_id"),
                              base.c.code.label("code"))\
            .where(base.c.quality == "exact", base.c.code != "").distinct().subquery()
        link_crossing_people = select(exact_points.c.user_id).group_by(
            exact_points.c.user_id).having(func.count(distinct(exact_points.c.code)) >= 2).subquery()
        link_crossings = (int(s.scalar(select(func.count()).select_from(link_crossing_people)) or 0)
                          if include_link_crossings else None)
        source_pairs, link_pairs, inside_pairs = [], [], []
        if pairs_kind == "sources":
            a, b = source_points.alias("a"), source_points.alias("b")
            source_pairs = [{"left": str(left), "right": str(right), "people": int(n)}
                            for left, right, n in s.execute(select(a.c.key, b.c.key, func.count())
                            .join(b, and_(a.c.user_id == b.c.user_id, a.c.key < b.c.key))
                            .group_by(a.c.key, b.c.key)
                            .order_by(func.count().desc(), a.c.key, b.c.key)
                            .limit(7).offset(max(0, pairs_page) * 6))]
        if pairs_kind == "links":
            la, lb = exact_points.alias("la"), exact_points.alias("lb")
            link_pairs = [{"left": str(left), "right": str(right), "people": int(n)}
                          for left, right, n in s.execute(select(la.c.code, lb.c.code, func.count())
                          .join(lb, and_(la.c.user_id == lb.c.user_id, la.c.code < lb.c.code))
                          .group_by(la.c.code, lb.c.code)
                          .order_by(func.count().desc(), la.c.code, lb.c.code)
                          .limit(7).offset(max(0, pairs_page) * 6))]
        if pairs_kind == "inside" and inside_source:
            selected_kind, selected_id = _actor_identity_tx(s, *inside_source)
            own_points = select(base.c.user_id.label("user_id"),
                                base.c.code.label("code"))\
                .where(base.c.actor_kind == selected_kind,
                       base.c.actor_id == selected_id,
                       base.c.quality == "exact", base.c.code != "")\
                .distinct().subquery()
            ia, ib = own_points.alias("ia"), own_points.alias("ib")
            inside_pairs = [{"left": str(left), "right": str(right), "people": int(n)}
                            for left, right, n in s.execute(select(ia.c.code, ib.c.code, func.count())
                            .join(ib, and_(ia.c.user_id == ib.c.user_id, ia.c.code < ib.c.code))
                            .group_by(ia.c.code, ib.c.code)
                            .order_by(func.count().desc(), ia.c.code, ib.c.code)
                            .limit(7).offset(max(0, pairs_page) * 6))]
        hidden_events = int(totals[4] or 0)
        missing_link_events = int(totals[5] or 0)
        source_missing_links = (int(own_links[1] or 0)
            if link_source_filter else missing_link_events)
        unknown_events = int(totals[6] or 0)
        return {
            **observation_status(s, offer),
            "offer_id": int(offer.id), "title": str(offer.title or ""),
            "channel_id": int(offer.channel_id), "billing_basis": "subscriber" if kind == "join" else "join_request", "event_kind": kind,
            "is_open": bool(offer.is_open), "stop_at": offer.stop_at,
            "window_start": window_start, "window_end": window_end,
            "coverage_started_at": channel.first_seen_at if channel else None,
            "incomplete_history": False,
            "events": int(totals[0] or 0), "audience": int(totals[1] or 0),
            "first_event_at": totals[2], "last_event_at": totals[3],
            "pending": int(pending), "current_unknown": current_unknown,
            "hidden_events": hidden_events, "missing_link_events": missing_link_events,
            "source_missing_link_events": source_missing_links,
            "unknown_events": unknown_events,
            "sources": sources, "sources_total": source_total,
            "source_page": source_page, "source_size": source_size,
            "links": links, "links_total": link_total, "link_page": link_page,
            "source_crossings": source_crossings, "link_crossings": link_crossings,
            "source_pairs": source_pairs, "link_pairs": link_pairs,
            "inside_pairs": inside_pairs,
            "transfers": transfers, "transfers_total": transfers_total,
            "transfers_page": transfers_page,
        }


def crossings_page(target_id: int, mode: str, page: int = 0, *,
                   event_kind: str = "request",
                   inside_source: tuple[str, int] | None = None) -> dict:
    """Read only the distinct people and pairs needed by the crossings screen."""
    if mode not in {"sources", "links", "inside"}:
        raise ValueError("Неизвестный вид пересечений")
    if event_kind not in {"request", "join"}:
        raise ValueError("Неизвестный вид статистики")
    if mode == "inside" and inside_source is None:
        raise ValueError("Источник не указан")
    with report_slot(), session() as s:
        begin_report_snapshot(s, query_timeout_seconds=REPORT_QUERY_TIMEOUT_SECONDS)
        target = report_target_tx(s, target_id)
        channel_id = int(target.channel_id)
        events = report_events_tx(s, channel_id, event_kind).c
        actor_kind, actor_id = actor_columns(events)
        base = select(
            events.user_tg_id.label("user_id"),
            actor_kind.label("actor_kind"), actor_id.label("actor_id"),
            events.invite_code.label("code"),
            events.link_quality.label("quality"),
        ).outerjoin(Worker, and_(events.source_kind == "worker",
                                 Worker.id == events.source_id)).where(
            events.offer_id == channel_id, events.event_kind == event_kind).cte("crossing_base")
        if mode == "sources":
            key = base.c.actor_kind + ":" + cast(base.c.actor_id, String)
            points = select(base.c.user_id, key.label("key")).where(
                base.c.actor_id.is_not(None)).distinct().cte("crossing_points")
            uncertain = base.c.actor_id.is_(None)
        else:
            point_base = base
            if mode == "inside":
                selected_kind, selected_id = _actor_identity_tx(s, *inside_source)
                point_base = select(base).where(
                    base.c.actor_kind == selected_kind,
                    base.c.actor_id == selected_id).cte("crossing_own_base")
            points = select(point_base.c.user_id,
                            point_base.c.code.label("key")).where(
                point_base.c.quality == "exact",
                point_base.c.code != "").distinct().cte("crossing_points")
            base = point_base
            uncertain = base.c.quality != "exact"
        crossed_people = select(points.c.user_id).group_by(points.c.user_id).having(
            func.count() >= 2).subquery()
        count, uncertain_events = s.execute(select(
            select(func.count()).select_from(crossed_people).scalar_subquery(),
            select(func.count()).select_from(base).where(uncertain).scalar_subquery(),
        )).one()
        left, right = points.alias("left_point"), points.alias("right_point")
        pairs = [{"left": str(a), "right": str(b), "people": int(people)}
                 for a, b, people in s.execute(select(
                     left.c.key, right.c.key, func.count())
                     .join(right, and_(left.c.user_id == right.c.user_id,
                                       left.c.key < right.c.key))
                     .group_by(left.c.key, right.c.key)
                     .order_by(func.count().desc(), left.c.key, right.c.key)
                     .limit(7).offset(max(0, int(page)) * 6))]
        return {"channel_id": channel_id, "pairs": pairs,
                "crossings": int(count or 0),
                "uncertain_events": int(uncertain_events or 0)}


def project_report(offer_id: int, **kwargs) -> dict:
    """Bound concurrent heavy reports so they cannot saturate financial DB work."""
    with report_slot():
        return _project_report_internal(offer_id, **kwargs)


def dashboard() -> dict:
    with session() as s:
        eligible_role = select(ChannelAdminRole.user_tg_id).where(
            ChannelAdminRole.user_tg_id == ChannelAdminPerson.user_tg_id,
            channel_in_admin_scope(ChannelAdminRole.channel_id)).exists()
        return {
            "people": int(s.scalar(select(func.count()).select_from(ChannelAdminPerson).where(
                ChannelAdminPerson.confirmed_admin_ever.is_(True),
                eligible_role,
                ChannelAdminPerson.is_bot.is_(False))) or 0),
            "bots": int(s.scalar(select(func.count()).select_from(ChannelAdminPerson).where(
                ChannelAdminPerson.confirmed_admin_ever.is_(True),
                eligible_role,
                ChannelAdminPerson.is_bot.is_(True))) or 0),
            "current": int(s.scalar(select(func.count(distinct(ChannelAdminRole.user_tg_id)))
                .join(ChannelAdminPerson, ChannelAdminPerson.user_tg_id == ChannelAdminRole.user_tg_id)
                .where(ChannelAdminRole.is_current.is_(True),
                       channel_in_admin_scope(ChannelAdminRole.channel_id),
                       ChannelAdminPerson.is_bot.is_(False))) or 0),
            "channels": int(s.scalar(select(func.count()).select_from(ChannelAdminChannel).where(
                channel_in_admin_scope(ChannelAdminChannel.channel_id))) or 0),
            "errors": int(s.scalar(select(func.count()).select_from(ChannelAdminChannel).where(
                ChannelAdminChannel.last_error != "",
                channel_in_admin_scope(ChannelAdminChannel.channel_id))) or 0),
            "last_scan": s.scalar(select(func.max(ChannelAdminChannel.last_success_at)).where(
                channel_in_admin_scope(ChannelAdminChannel.channel_id))),
            "first_seen": s.scalar(select(func.min(ChannelAdminChannel.first_seen_at)).where(
                channel_in_admin_scope(ChannelAdminChannel.channel_id))),
        }


def activity_report(offer_id: int, period: str, *, event_kind: str = "request") -> dict:
    """Calendar activity uses the same Kyiv-local boundaries as bot analytics."""
    from utils import get_ukraine_tz
    tz = get_ukraine_tz()
    now = utc().astimezone(tz)
    midnight = now.replace(hour=0, minute=0, second=0, microsecond=0)
    if period == "today":
        start = midnight
        end = midnight + timedelta(days=1)
        label = "Сегодня"
    elif period == "week":
        start = midnight - timedelta(days=midnight.weekday())
        end = start + timedelta(days=7)
        label = "Эта неделя"
    elif period == "month":
        start = midnight.replace(day=1)
        end = start.replace(year=start.year + 1, month=1) if start.month == 12 else start.replace(month=start.month + 1)
        label = "Этот месяц"
    else:
        raise ValueError("Период не найден")
    report = project_report(offer_id, event_kind=event_kind, include_links=False, window_start=start.astimezone(timezone.utc),
                            window_end=end.astimezone(timezone.utc))
    return {**report, "period": period, "period_label": label,
            "period_timezone": str(tz),
            "period_start_local": start, "period_end_local": end}


def projects_page(page: int = 0, size: int = 6) -> dict:
    """Show channel-wide statistics wherever the bot observed traffic."""
    with session() as s:
        begin_report_snapshot(s)
        channel_first_seen = (
            select(
                ChannelAdminChannel.channel_id.label("channel_id"),
                ChannelAdminChannel.first_seen_at.label("first_seen_at"),
            )
            .union_all(
                select(Offer.channel_id, func.min(Offer.start_at)).group_by(Offer.channel_id),
                select(
                    ChannelTrafficEvent.channel_id.label("channel_id"),
                    func.min(ChannelTrafficEvent.event_at).label("first_seen_at"),
                ).group_by(ChannelTrafficEvent.channel_id)
            )
        ).subquery()
        known = (
            select(
                channel_first_seen.c.channel_id,
                func.min(channel_first_seen.c.first_seen_at).label("first_seen_at"),
            )
            .group_by(channel_first_seen.c.channel_id)
            .subquery()
        )
        total = int(s.scalar(select(func.count()).select_from(known).where(
            channel_in_observation_scope(known.c.channel_id))) or 0)
        page = min(max(0, int(page)), max(0, (total - 1) // size))
        ids = list(s.scalars(select(known.c.channel_id).where(
            channel_in_observation_scope(known.c.channel_id))
            .order_by(known.c.first_seen_at.desc(), known.c.channel_id.desc())
                             .limit(size).offset(page * size)))
        events = observation_events(ids).c
        counts = {(int(channel_id), kind): (int(count), int(people))
            for channel_id, kind, count, people in s.execute(select(events.channel_id, events.event_kind,
                func.count(), func.count(distinct(events.user_tg_id)))
                .where(events.channel_id.in_(ids)).group_by(events.channel_id, events.event_kind))} if ids else {}
        result = []
        for channel_id in ids:
            target = report_target_tx(s, int(channel_id))
            requests, people = counts.get((channel_id, "request"), (0, 0))
            joins, members = counts.get((channel_id, "join"), (0, 0))
            result.append({"id": int(channel_id), "channel_id": int(channel_id),
                "title": target.title, "is_open": True, "billing_basis": "join_request", "stop_at": None,
                "events": requests, "audience": people, "join_events": joins, "join_audience": members,
                "pending": 0, **observation_status(s, target)})
        return {"total": total, "page": page, "rows": result}


def people_page(page: int = 0, *, query: str = "", mode: str = "all", size: int = 6) -> dict:
    page = max(0, int(page))
    with session() as s:
        current = select(ChannelAdminRole.user_tg_id).where(
            ChannelAdminRole.user_tg_id == ChannelAdminPerson.user_tg_id,
            channel_in_admin_scope(ChannelAdminRole.channel_id),
            ChannelAdminRole.is_current.is_(True)).exists()
        eligible_role = select(ChannelAdminRole.user_tg_id).where(
            ChannelAdminRole.user_tg_id == ChannelAdminPerson.user_tg_id,
            channel_in_admin_scope(ChannelAdminRole.channel_id)).exists()
        stmt = select(ChannelAdminPerson)
        if mode == "bots":
            stmt = stmt.where(ChannelAdminPerson.is_bot.is_(True),
                              ChannelAdminPerson.confirmed_admin_ever.is_(True))
        else:
            stmt = stmt.where(ChannelAdminPerson.is_bot.is_not(True))
        if mode == "current":
            stmt = stmt.where(current)
        elif mode == "former":
            stmt = stmt.where(ChannelAdminPerson.confirmed_admin_ever.is_(True), ~current)
        elif mode == "creator":
            stmt = stmt.where(ChannelAdminPerson.confirmed_admin_ever.is_(False))
        elif mode != "bots":
            stmt = stmt.where(ChannelAdminPerson.confirmed_admin_ever.is_(True))
        if mode == "creator":
            observed_creator = select(ChannelTrafficEvent.id).where(
                ChannelTrafficEvent.creator_tg_id == ChannelAdminPerson.user_tg_id,
                channel_in_admin_scope(ChannelTrafficEvent.channel_id)).exists()
            catalog_creator = select(ObservedInviteLink.id).where(
                ObservedInviteLink.creator_tg_id == ChannelAdminPerson.user_tg_id,
                channel_in_admin_scope(ObservedInviteLink.channel_id)).exists()
            stmt = stmt.where(or_(observed_creator, catalog_creator))
        else:
            stmt = stmt.where(eligible_role)
        query = str(query or "").strip().lstrip("@")[:80]
        if query:
            stmt = stmt.where(or_(cast(ChannelAdminPerson.user_tg_id, String) == query,
                                  ChannelAdminPerson.username.ilike(f"%{query}%"),
                                  ChannelAdminPerson.display_name.ilike(f"%{query}%")))
        total = int(s.scalar(select(func.count()).select_from(stmt.subquery())) or 0)
        page = min(page, max(0, (total - 1) // size))
        rows = s.scalars(stmt.order_by(ChannelAdminPerson.last_seen_at.desc(),
                                       ChannelAdminPerson.user_tg_id).limit(size).offset(page * size)).all()
        current_ids = set(int(x) for x in s.scalars(select(ChannelAdminRole.user_tg_id).where(
            ChannelAdminRole.is_current.is_(True),
            channel_in_admin_scope(ChannelAdminRole.channel_id),
            ChannelAdminRole.user_tg_id.in_([int(r.user_tg_id) for r in rows]))).all()) if rows else set()
        return {"total": total, "page": page, "rows": [{"id": int(r.user_tg_id),
            "name": r.display_name, "username": r.username,
            "current": int(r.user_tg_id) in current_ids,
            "confirmed": bool(r.confirmed_admin_ever)} for r in rows]}


def _person_activity(s, user_id: int, page: int, size: int) -> dict:
    worker_ids = select(Worker.id).where(Worker.tg_id == user_id)

    def attributed(kind, source):
        return or_(and_(kind.in_(("admin", "bot")), source == user_id),
                   and_(kind == "worker", source.in_(worker_ids)))

    raw = select(ChannelTrafficEvent.channel_id).where(
        attributed(ChannelTrafficEvent.source_kind, ChannelTrafficEvent.source_id))
    linked = select(Offer.channel_id).join(
        WorkerOfferLink, WorkerOfferLink.offer_id == Offer.id).where(
        WorkerOfferLink.worker_id.in_(worker_ids))
    channel_ids = list(s.scalars(raw.union(linked)))
    empty = dict(projects_total=0, project_page=0, projects=[],
                 activity=dict(requests=0, request_people=0, joins=0, join_people=0,
                               first=None, last=None))
    if not channel_ids:
        return empty

    e = observation_events(channel_ids).c
    observed = select(e.offer_id, e.user_tg_id, e.event_kind, e.event_at, e.source_kind, e.source_id)        .where(attributed(e.source_kind, e.source_id))        .cte("person_observations").prefix_with("MATERIALIZED", dialect="postgresql").c
    is_request = observed.event_kind == "request"
    is_join = observed.event_kind == "join"
    requests = func.count(case((is_request, 1)))
    joins = func.count(case((is_join, 1)))
    totals = select(
        func.count(distinct(observed.offer_id)).label("projects_total"),
        requests.label("requests"),
        func.count(distinct(case((is_request, observed.user_tg_id)))).label("request_people"),
        joins.label("joins"),
        func.count(distinct(case((is_join, observed.user_tg_id)))).label("join_people"),
        func.min(observed.event_at).label("first"),
        func.max(observed.event_at).label("last"),
    ).subquery()
    channels = select(
        observed.offer_id, func.count().label("events"),
        func.count(distinct(observed.user_tg_id)).label("audience"),
        func.max(case((observed.source_kind == "worker", observed.source_id))).label("worker_id"),
        func.max(case((observed.source_kind == "bot", 1), else_=0)).label("bot_role"),
        requests.label("request_events"), joins.label("join_events"),
        func.min(observed.event_at).label("first_seen"),
    ).group_by(observed.offer_id).subquery()
    channel_first_seen = func.coalesce(
        ChannelAdminChannel.first_seen_at, channels.c.first_seen
    ).label("channel_first_seen")

    def load(index):
        page_rows = (
            select(channels, ChannelAdminChannel.title, channel_first_seen)
            .outerjoin(ChannelAdminChannel, ChannelAdminChannel.channel_id == channels.c.offer_id)
            .order_by(channel_first_seen.desc(), channels.c.offer_id.desc())
            .limit(size).offset(index * size).subquery()
        )
        return s.execute(
            select(*totals.c, *page_rows.c)
            .select_from(totals).outerjoin(page_rows, literal(True))
            .order_by(page_rows.c.channel_first_seen.desc(), page_rows.c.offer_id.desc())
        ).mappings().all()

    rows = load(page)
    total = int(rows[0]["projects_total"])
    actual_page = min(page, max(0, (total - 1) // size))
    if actual_page != page and total:
        rows = load(actual_page)
    activity = {key: rows[0][key] for key in empty["activity"]}
    projects = [dict(offer_id=int(r["offer_id"]), title=r["title"],
                     events=int(r["events"]), audience=int(r["audience"]),
                     kind="worker" if r["worker_id"] is not None else "bot" if r["bot_role"] else "admin",
                     source_id=int(r["worker_id"] if r["worker_id"] is not None else user_id),
                     request_events=int(r["request_events"]), join_events=int(r["join_events"]),
                     event_kind="request" if r["request_events"] else "join")
                for r in rows if r["offer_id"] is not None]
    return dict(projects_total=total, project_page=actual_page, projects=projects, activity=activity)


def _person_roles(s, user_id: int, page: int, size: int) -> dict:
    r = ChannelAdminRole
    filters = (r.user_tg_id == user_id, channel_in_admin_scope(r.channel_id))
    total = int(s.scalar(select(func.count()).select_from(r).where(*filters)) or 0)
    page = max(0, min(page, max(0, (total - 1) // size)))
    rows = s.execute(select(r.channel_id, r.role, r.is_current, r.first_seen_at,
                            r.last_seen_at, r.removed_at, ChannelAdminChannel.title)
        .outerjoin(ChannelAdminChannel, ChannelAdminChannel.channel_id == r.channel_id)
        .where(*filters)
        .order_by(func.coalesce(ChannelAdminChannel.first_seen_at, r.first_seen_at).desc(),
                  r.channel_id.desc())
        .limit(size).offset(page * size)).all()
    return dict(page=page, total=total, rows=[
        dict(channel_id=int(row.channel_id), title=row.title, role=row.role,
             current=bool(row.is_current), first_seen=row.first_seen_at,
             last_seen=row.last_seen_at, removed_at=row.removed_at) for row in rows])


def _person_links_query(user_id: int):
    link = ObservedInviteLink
    return select(link).where(link.creator_tg_id == user_id,
                              channel_in_admin_scope(link.channel_id))


def person_card(user_id: int, project_page: int = 0, size: int = 6) -> dict:
    user_id = int(user_id)
    size = max(1, min(int(size), 10))
    with session() as s:
        begin_report_snapshot(s, query_timeout_seconds=REPORT_QUERY_TIMEOUT_SECONDS)
        person = s.get(ChannelAdminPerson, user_id)
        if person is None:
            raise ValueError("Администратор не найден")
        result = dict(id=user_id, name=person.display_name, username=person.username,
                      is_bot=person.is_bot, confirmed=bool(person.confirmed_admin_ever),
                      first_seen=person.first_seen_at, last_seen=person.last_seen_at,
                      roles=[], roles_total=None, project_size=size,
                      projects=[], projects_total=0, project_page=0, activity=None, known_links=None)
        # Keep available sections visible even if one reporting query fails.
        # A savepoint also clears PostgreSQL's failed-transaction state.
        try:
            with s.begin_nested():
                roles = _person_roles(s, user_id, 0, 3)
                result.update(roles=roles["rows"], roles_total=roles["total"])
        except SQLAlchemyError:
            logging.exception("[channel-admin] Person roles failed for %s", user_id)
        try:
            with s.begin_nested():
                links = _person_links_query(user_id).subquery()
                result["known_links"] = int(s.scalar(select(func.count()).select_from(links)) or 0)
        except SQLAlchemyError:
            logging.exception("[channel-admin] Person links failed for %s", user_id)
        try:
            with s.begin_nested():
                result.update(_person_activity(s, user_id, max(0, int(project_page)), size))
        except SQLAlchemyError:
            logging.exception("[channel-admin] Person activity failed for %s", user_id)
        return result


def person_roles_page(user_id: int, page: int = 0, size: int = 6) -> dict:
    with session() as s:
        return _person_roles(s, int(user_id), int(page), max(1, min(int(size), 10)))


def person_link_channels(user_id: int, page: int = 0, size: int = 6) -> dict:
    size = max(1, min(int(size), 10))
    with session() as s:
        links = _person_links_query(int(user_id)).subquery()
        total = int(s.scalar(select(func.count(distinct(links.c.channel_id)))) or 0)
        page = max(0, min(int(page), max(0, (total - 1) // size)))
        c = ChannelAdminChannel
        rows = s.execute(select(links.c.channel_id, c.channel_id.is_not(None).label("has_card"),
            func.coalesce(func.nullif(c.title, ""), func.max(func.nullif(links.c.channel_title, ""))).label("title"),
            func.count().label("links"), func.min(links.c.first_seen_at).label("first_seen"),
            func.max(links.c.last_seen_at).label("last_seen"))
            .select_from(links).outerjoin(c, c.channel_id == links.c.channel_id)
            .group_by(links.c.channel_id, c.channel_id, c.title, c.first_seen_at)
            .order_by(func.coalesce(c.first_seen_at, func.min(links.c.first_seen_at)).desc(),
                      links.c.channel_id.desc())
            .limit(size).offset(page * size)).mappings().all()
        return dict(total=total, page=page, rows=rows)


def channels_page(page: int = 0, size: int = 6) -> dict:
    page = max(0, int(page))
    with session() as s:
        begin_report_snapshot(s)
        total = int(s.scalar(select(func.count()).select_from(ChannelAdminChannel).where(
            channel_in_admin_scope(ChannelAdminChannel.channel_id))) or 0)
        page = min(page, max(0, (total - 1) // size))
        rows = s.scalars(select(ChannelAdminChannel).where(
            channel_in_admin_scope(ChannelAdminChannel.channel_id))
            .order_by(ChannelAdminChannel.first_seen_at.desc(), ChannelAdminChannel.channel_id.desc())
                         .limit(size).offset(page * size)).all()
        channel_ids = [int(row.channel_id) for row in rows]
        admins = dict(s.execute(select(ChannelAdminRole.channel_id, func.count())
            .where(ChannelAdminRole.channel_id.in_(channel_ids),
                   ChannelAdminRole.is_current.is_(True))
            .group_by(ChannelAdminRole.channel_id)).all()) if channel_ids else {}
        events = observation_events(channel_ids).c
        activity = {(int(channel_id), str(kind)): (int(count), int(people))
            for channel_id, kind, count, people in s.execute(select(
                events.channel_id, events.event_kind, func.count(events.id),
                func.count(distinct(events.user_tg_id)))
                .where(events.channel_id.in_(channel_ids))
                .group_by(events.channel_id, events.event_kind)).all()} if channel_ids else {}
        result = []
        for row in rows:
            result.append({"id": int(row.channel_id), "title": row.title,
                           "admins": int(admins.get(row.channel_id, 0)),
                           "requests": activity.get((int(row.channel_id), "request"), (0, 0))[0],
                           "applicants": activity.get((int(row.channel_id), "request"), (0, 0))[1],
                           "joins": activity.get((int(row.channel_id), "join"), (0, 0))[0],
                           "joined_people": activity.get((int(row.channel_id), "join"), (0, 0))[1],
                           "last_scan": row.last_success_at,
                           "error": bool(row.last_error),
                           **observation_status(s, SimpleNamespace(channel_id=row.channel_id))})
        return {"total": total, "page": page, "rows": result}


def channel_card(channel_id: int, page: int = 0) -> dict:
    with session() as s:
        begin_report_snapshot(s)
        row = s.get(ChannelAdminChannel, int(channel_id))
        if row is None or not is_admin_channel_tx(s, channel_id):
            raise ValueError("Канал не найден")
        total = int(s.scalar(select(func.count()).select_from(ChannelAdminRole).where(
            ChannelAdminRole.channel_id == int(channel_id),
            ChannelAdminRole.is_current.is_(True))) or 0)
        page = min(max(0, int(page)), max(0, (total - 1) // 6))
        events = observation_events(channel_id).c
        activity = {str(kind): (int(count), int(people))
            for kind, count, people in s.execute(select(
                events.event_kind, func.count(events.id),
                func.count(distinct(events.user_tg_id)))
                .where(events.channel_id == int(channel_id))
                .group_by(events.event_kind)).all()}
        unresolved_events = int(s.scalar(select(func.count()).select_from(ChannelTrafficEvent)
            .where(ChannelTrafficEvent.channel_id == int(channel_id),
                   ChannelTrafficEvent.admission == "unresolved")) or 0)
        role_kinds = s.execute(select(ChannelAdminPerson.is_bot, func.count())
            .select_from(ChannelAdminRole)
            .join(ChannelAdminPerson, ChannelAdminPerson.user_tg_id == ChannelAdminRole.user_tg_id)
            .where(ChannelAdminRole.channel_id == int(channel_id),
                   ChannelAdminRole.is_current.is_(True))
            .group_by(ChannelAdminPerson.is_bot)).all()
        humans = sum(int(n) for is_bot, n in role_kinds if not is_bot)
        bots = sum(int(n) for is_bot, n in role_kinds if is_bot)
        roles = s.execute(select(ChannelAdminRole.user_tg_id, ChannelAdminRole.role,
                                 ChannelAdminPerson.display_name, ChannelAdminPerson.username,
                                 ChannelAdminPerson.is_bot)
            .join(ChannelAdminPerson, ChannelAdminPerson.user_tg_id == ChannelAdminRole.user_tg_id)
            .where(ChannelAdminRole.channel_id == int(channel_id),
                   ChannelAdminRole.is_current.is_(True))
            .order_by(ChannelAdminRole.user_tg_id).limit(6).offset(page * 6)).all()
        return {"id": int(channel_id), "title": row.title,
                "last_scan": row.last_scan_at, "last_success": row.last_success_at,
                "error": row.last_error, "first_seen": row.first_seen_at,
                "roles_total": total, "page": page,
                "human_admins": humans, "bot_admins": bots,
                "requests": activity.get("request", (0, 0))[0],
                "applicants": activity.get("request", (0, 0))[1],
                "joins": activity.get("join", (0, 0))[0],
                "joined_people": activity.get("join", (0, 0))[1],
                "unresolved_events": unresolved_events,
                **observation_status(s, SimpleNamespace(channel_id=channel_id)),
                "roles": [dict(id=int(r[0]), role=str(r[1]), name=str(r[2] or ""),
                               username=str(r[3] or ""), is_bot=bool(r[4])) for r in roles]}


def unresolved_source_page(channel_id: int, page: int = 0, size: int = 6) -> dict:
    page = max(0, int(page))
    with session() as s:
        if not is_admin_channel_tx(s, channel_id) or s.get(ChannelAdminChannel, int(channel_id)) is None:
            raise ValueError("Канал не найден")
        groups = (select(
            func.min(ChannelTrafficEvent.id).label("event_id"),
            ChannelTrafficEvent.source_kind.label("kind"),
            ChannelTrafficEvent.source_id.label("source_id"),
            ChannelTrafficEvent.invite_code.label("code"),
            ChannelTrafficEvent.link_quality.label("quality"),
            func.count().label("events"),
        ).where(ChannelTrafficEvent.channel_id == int(channel_id),
                ChannelTrafficEvent.admission == "unresolved")
            .group_by(ChannelTrafficEvent.source_kind, ChannelTrafficEvent.source_id,
                      ChannelTrafficEvent.invite_code, ChannelTrafficEvent.link_quality)
            .subquery())
        total = int(s.scalar(select(func.count()).select_from(groups)) or 0)
        page = min(page, max(0, (total - 1) // size))
        rows = s.execute(select(groups).order_by(groups.c.events.desc(), groups.c.event_id)
            .limit(size).offset(page * size)).all()
        return {"total": total, "page": page, "rows": [dict(event_id=int(r.event_id),
            kind=str(r.kind), source_id=int(r.source_id) if r.source_id is not None else None,
            code=str(r.code or ""), quality=str(r.quality), events=int(r.events)) for r in rows]}


def assignment_choices(event_id: int, page: int = 0, size: int = 6) -> dict:
    page = max(0, int(page))
    now = utc()
    with session() as s:
        event = s.get(ChannelTrafficEvent, int(event_id))
        if event is None or event.admission != "unresolved" or not is_admin_channel_tx(s, event.channel_id):
            raise ValueError("Источник больше не ожидает назначения")
        offer_filter = (Offer.channel_id == int(event.channel_id),
                        Offer.is_open.is_(True), Offer.auto_start_queued.is_(False),
                        Offer.start_at <= now,
                        or_(Offer.stop_at.is_(None), Offer.stop_at >= now))
        total = int(s.scalar(select(func.count()).select_from(Offer).where(*offer_filter)) or 0)
        page = min(page, max(0, (total - 1) // size))
        offers = s.execute(select(Offer.id, Offer.title, Offer.billing_basis)
            .where(*offer_filter).order_by(Offer.id.desc())
            .limit(size).offset(page * size)).all()
        return {"channel_id": int(event.channel_id), "event_id": int(event.id),
                "page": page,
                "kind": str(event.source_kind), "source_id": event.source_id,
                "code": str(event.invite_code or ""), "quality": str(event.link_quality),
                "total": total, "offers": [dict(id=int(r.id), title=str(r.title or ""),
                    billing_basis=str(r.billing_basis or "join_request")) for r in offers]}


def save_assignment(event_id: int, mode: str, offer_id: int, actor_id: int) -> dict:
    """Start an explicit, prospective link/creator-to-project mapping."""
    now = utc()
    with session() as s, s.begin():
        event = s.get(ChannelTrafficEvent, int(event_id))
        offer = s.get(Offer, int(offer_id))
        if event is None or event.admission != "unresolved" or not is_admin_channel_tx(s, event.channel_id):
            raise ValueError("Источник больше не ожидает назначения")
        if (offer is None or int(offer.channel_id) != int(event.channel_id)
                or not offer.is_open or offer.auto_start_queued
                or utc(offer.start_at) > now
                or (offer.stop_at is not None and utc(offer.stop_at) < now)):
            raise ValueError("Проект больше не принимает события")
        if mode == "link" and event.link_quality == "exact" and event.invite_code:
            kind, source_id, code = "", None, str(event.invite_code)
        elif mode == "source" and event.source_kind in {"admin", "bot"} and event.source_id is not None:
            kind, source_id, code = str(event.source_kind), int(event.source_id), ""
        else:
            raise ValueError("Этот источник нельзя назначить выбранным способом")
        previous = s.scalar(select(ChannelAdminSourceAssignment).where(
            ChannelAdminSourceAssignment.channel_id == int(event.channel_id),
            ChannelAdminSourceAssignment.source_kind == kind,
            ChannelAdminSourceAssignment.source_id.is_(None) if source_id is None else
                ChannelAdminSourceAssignment.source_id == source_id,
            ChannelAdminSourceAssignment.invite_code == code)
            .order_by(ChannelAdminSourceAssignment.effective_at.desc(),
                      ChannelAdminSourceAssignment.id.desc()).limit(1))
        if previous is not None and int(previous.offer_id) == int(offer_id):
            return {"channel_id": int(event.channel_id), "offer_id": int(offer_id),
                    "mode": mode, "effective_at": previous.effective_at,
                    "created": False}
        row = ChannelAdminSourceAssignment(
            channel_id=int(event.channel_id), source_kind=kind, source_id=source_id,
            invite_code=code, offer_id=int(offer_id), effective_at=now,
            created_by_tg_id=int(actor_id), created_at=now)
        s.add(row)
        return {"channel_id": int(event.channel_id), "offer_id": int(offer_id),
                "mode": mode, "effective_at": now, "created": True}


def source_label(kind: str, source_id: int) -> str:
    with session() as s:
        if kind == "worker":
            worker = s.get(Worker, int(source_id))
            return str(worker.display_name or worker.username or worker.tg_id) if worker else f"Траффер #{source_id}"
        person = s.get(ChannelAdminPerson, int(source_id))
        if person:
            return str(person.display_name or ("@" + person.username if person.username else "") or source_id)
        return f"Бот {source_id}" if kind == "bot" else str(source_id)


def source_names(rows: list[dict]) -> dict[tuple[str, int], str]:
    """Resolve visible source captions in two small batched lookups."""
    worker_ids = {int(row["id"]) for row in rows if row["kind"] == "worker"}
    person_ids = {int(row["id"]) for row in rows if row["kind"] in {"admin", "bot"}}
    with session() as s:
        workers = {int(row.id): row for row in s.scalars(select(Worker).where(
            Worker.id.in_(worker_ids)))} if worker_ids else {}
        people = {int(row.user_tg_id): row for row in s.scalars(select(ChannelAdminPerson).where(
            ChannelAdminPerson.user_tg_id.in_(person_ids)))} if person_ids else {}
    result = {}
    for row in rows:
        kind, source_id = str(row["kind"]), int(row["id"])
        if kind == "worker":
            worker = workers.get(source_id)
            result[(kind, source_id)] = (
                str(worker.display_name or worker.username or worker.tg_id)
                if worker else f"Траффер #{source_id}")
        else:
            person = people.get(source_id)
            result[(kind, source_id)] = (
                str(person.display_name or ("@" + person.username if person.username else "") or source_id)
                if person else f"Бот {source_id}" if kind == "bot" else str(source_id))
    return result


def source_labels(keys: list[str]) -> dict[str, str]:
    """Resolve a page of pair keys without one database trip per actor."""
    parsed: dict[str, tuple[str, int]] = {}
    for key in keys:
        kind, separator, value = str(key).partition(":")
        if separator and kind == "actor" and value.isdigit():
            parsed[str(key)] = (kind, int(value))
    person_ids = {actor_id for _kind, actor_id in parsed.values()}
    with session() as s:
        workers = {int(row.tg_id): row for row in s.scalars(select(Worker).where(
            Worker.tg_id.in_(person_ids)))} if person_ids else {}
        people = {int(row.user_tg_id): row for row in s.scalars(select(ChannelAdminPerson).where(
            ChannelAdminPerson.user_tg_id.in_(person_ids)))} if person_ids else {}
    result = {}
    for key, (kind, actor_id) in parsed.items():
        person, worker = people.get(actor_id), workers.get(actor_id)
        caption = (str(person.display_name or ("@" + person.username if person.username else actor_id))
                   if person else str(worker.display_name or worker.username or worker.tg_id)
                   if worker else str(actor_id))
        role = ("Траффер / создатель" if worker and person else "Траффер" if worker else
                "Бот" if person and person.is_bot else "Создатель")
        result[key] = f"{role} · {caption} · ID {actor_id}"
    return result


def link_identity(offer_id: int, code: str) -> dict:
    with session() as s:
        offer = report_target_tx(s, offer_id)
        offer_id = int(offer.channel_id)
        events = observation_events(offer_id).c
        if offer is None:
            raise ValueError("Проект не найден")
        observed = s.scalar(select(ObservedInviteLink).where(
            ObservedInviteLink.channel_id == int(offer.channel_id),
            ObservedInviteLink.invite_code == str(code)).order_by(ObservedInviteLink.id).limit(1))
        if observed:
            return {"ref": f"o{observed.id}", "url": observed.invite_link,
                    "name": observed.link_name, "creator_id": observed.creator_tg_id,
                    "revoked": observed.is_revoked}
        worker_link = s.scalar(select(WorkerOfferLink).where(
            WorkerOfferLink.offer_id.in_(select(Offer.id).where(Offer.channel_id == int(offer_id))),
            WorkerOfferLink.invite_code == str(code)).order_by(WorkerOfferLink.id).limit(1))
        if worker_link:
            return {"ref": f"w{worker_link.id}", "url": worker_link.invite_link,
                    "name": worker_link.link_name, "creator_id": None,
                    "revoked": not bool(worker_link.is_active)}
        event_id = s.scalar(select(events.id).where(
            events.offer_id == int(offer_id),
            events.invite_code == str(code),
            events.link_quality == "exact")
            .order_by(events.id).limit(1))
        return {"ref": f"e{event_id}" if event_id else "", "url": f"https://t.me/+{code}", "name": "",
                "creator_id": None, "revoked": None}


def link_identities(offer_id: int, codes: list[str]) -> dict[str, dict]:
    """Resolve a visible page in three queries rather than one per row."""
    wanted = {str(code) for code in codes if code}
    if not wanted:
        return {}
    with session() as s:
        offer = report_target_tx(s, offer_id)
        offer_id = int(offer.channel_id)
        events = observation_events(offer_id).c
        if offer is None:
            raise ValueError("Проект не найден")
        result = {}
        for row in s.scalars(select(ObservedInviteLink).where(
            ObservedInviteLink.channel_id == int(offer.channel_id),
            ObservedInviteLink.invite_code.in_(wanted)).order_by(ObservedInviteLink.id)):
            result.setdefault(str(row.invite_code), {
                "ref": f"o{row.id}", "url": row.invite_link,
                "name": row.link_name, "creator_id": row.creator_tg_id,
                "revoked": row.is_revoked,
            })
        missing = wanted - result.keys()
        if missing:
            for row in s.scalars(select(WorkerOfferLink).where(
                WorkerOfferLink.offer_id.in_(select(Offer.id).where(Offer.channel_id == int(offer_id))),
                WorkerOfferLink.invite_code.in_(missing)).order_by(WorkerOfferLink.id)):
                result.setdefault(str(row.invite_code), {
                    "ref": f"w{row.id}", "url": row.invite_link,
                    "name": row.link_name, "creator_id": None,
                    "revoked": not bool(row.is_active),
                })
        missing = wanted - result.keys()
        if missing:
            for code, event_id in s.execute(select(events.invite_code,
                func.min(events.id)).where(
                events.offer_id == int(offer_id),
                events.link_quality == "exact",
                events.invite_code.in_(missing))
                .group_by(events.invite_code)):
                result[str(code)] = {"ref": f"e{event_id}",
                                     "url": f"https://t.me/+{code}", "name": "",
                                     "creator_id": None, "revoked": None}
        return result


def code_from_ref(offer_id: int, ref: str) -> str:
    if len(ref) < 2 or ref[0] not in {"o", "w", "e"} or not ref[1:].isdigit():
        raise ValueError("Ссылка не найдена")
    with session() as s:
        offer = report_target_tx(s, offer_id)
        offer_id = int(offer.channel_id)
        if offer is None:
            raise ValueError("Проект не найден")
        if ref[0] == "o":
            row = s.get(ObservedInviteLink, int(ref[1:]))
            if row and int(row.channel_id) == int(offer.channel_id):
                return str(row.invite_code)
        elif ref[0] == "w":
            row = s.get(WorkerOfferLink, int(ref[1:]))
            if row and s.scalar(select(Offer.channel_id).where(Offer.id == row.offer_id)) == int(offer_id):
                return str(row.invite_code)
        else:
            events = observation_events(offer_id).c
            code = s.scalar(select(events.invite_code).where(
                events.id == int(ref[1:]), events.offer_id == int(offer_id), events.link_quality == "exact"))
            if code:
                return str(code)
        raise ValueError("Ссылка не найдена")


def source_details(offer_id: int, kind: str, source_id: int, *, event_kind: str = "request",
                   include_credited: bool = True) -> dict:
    with report_slot(), session() as s:
        begin_report_snapshot(s, query_timeout_seconds=REPORT_QUERY_TIMEOUT_SECONDS)
        selected_kind, selected_id = _actor_identity_tx(s, kind, source_id)
        report = _project_report_internal(offer_id, source_filter=(kind, int(source_id)), event_kind=event_kind,
                                include_links=False, include_source_crossings=False,
                                include_link_crossings=False, _session=s)
        financial_offer_id = int(offer_id) if int(offer_id) > 0 else None
        offer_id = int(report["channel_id"])
        events = report_events_tx(s, offer_id, event_kind).c
        source = next(iter(report["sources"]), None)
        if source is None:
            raise ValueError("Источник не найден в канале")
        actor_kind, actor_id = actor_columns(events)
        base = select(events.user_tg_id.label("user_id"),
            actor_kind.label("kind"), actor_id.label("actor_id"),
            events.invite_code.label("code"),
            events.link_quality.label("quality"))\
            .outerjoin(Worker, and_(events.source_kind == "worker",
                                    Worker.id == events.source_id))\
            .where(events.offer_id == int(offer_id),

                   events.event_kind == ("join" if report["billing_basis"] == "subscriber" else "request"))\
            .subquery()
        source_points = select(base.c.user_id, base.c.kind, base.c.actor_id).where(
            base.c.actor_id.is_not(None)).distinct().cte("detail_source_points")
        person_sources = select(source_points.c.user_id).group_by(source_points.c.user_id).having(
            func.count() > 1,
            func.max(case((and_(source_points.c.kind == selected_kind,
                               source_points.c.actor_id == selected_id), 1), else_=0)) == 1).subquery()
        external_cross = int(s.scalar(select(func.count()).select_from(person_sources)) or 0)
        own_points = select(base.c.user_id, base.c.code).where(
            base.c.kind == selected_kind, base.c.actor_id == selected_id,
            base.c.quality == "exact", base.c.code != "").distinct().subquery()
        inside = select(own_points.c.user_id).group_by(own_points.c.user_id).having(
            func.count(distinct(own_points.c.code)) >= 2).subquery()
        inside_cross = int(s.scalar(select(func.count()).select_from(inside)) or 0)
        own_stats = s.execute(select(
            func.count(distinct(case((and_(base.c.quality == "exact", base.c.code != ""), base.c.code)))),
            func.count(distinct(case((base.c.quality == "hidden", base.c.user_id)))),
            func.sum(case((base.c.quality != "exact", 1), else_=0)),
        ).where(base.c.kind == selected_kind, base.c.actor_id == selected_id)).one()
        links, hidden_people, own_missing_links = (int(value or 0) for value in own_stats)
        credited = None
        if include_credited and source["kind"] == "worker" and financial_offer_id is not None:
            source_id = int(source["id"])
            financial_offer = s.get(Offer, financial_offer_id)
            if financial_offer.billing_basis == "subscriber":
                if financial_offer.is_open:
                    credited = int(s.scalar(select(func.count()).select_from(SubscriberParticipation).where(
                        SubscriberParticipation.offer_id == financial_offer_id,
                        SubscriberParticipation.current_worker_id == int(source_id),
                        SubscriberParticipation.is_billable.is_(True))) or 0)
                else:
                    final = s.scalar(select(SubscriberProjectFinal).where(
                        SubscriberProjectFinal.offer_id == financial_offer_id))
                    if final is not None and str(final.status) == "ready":
                        link_counts = {link_id: int(quantity) for link_id, quantity in s.execute(
                            select(SubscriberProjectFinalLine.worker_offer_link_id,
                                   func.count(SubscriberProjectFinalLine.id))
                            .where(SubscriberProjectFinalLine.offer_id == financial_offer_id,
                                   SubscriberProjectFinalLine.worker_id == int(source_id))
                            .group_by(SubscriberProjectFinalLine.worker_offer_link_id))}
                        corrections = s.scalars(select(SubscriberCountCorrection).where(
                            SubscriberCountCorrection.offer_id == financial_offer_id,
                            SubscriberCountCorrection.worker_id == int(source_id))
                            .order_by(SubscriberCountCorrection.correction_revision,
                                      SubscriberCountCorrection.id)).all()
                        for correction in corrections:
                            key = correction.worker_offer_link_id
                            link_counts[key] = max(int(correction.accepted_count or 0), 0)
                        credited = sum(link_counts.values())
            else:
                from stats_service import get_effective_worker_leads
                credited = int(get_effective_worker_leads(s, financial_offer_id, int(source_id)))
        return {**source, "external_crossings": external_cross,
                "inside_crossings": inside_cross, "links": links,
                "hidden_people": hidden_people, "missing_link_events": own_missing_links,
                "credited": credited,
                "report": report}


def link_details(offer_id: int, code: str, *, event_kind: str = "request") -> dict:
    with report_slot(), session() as s:
        begin_report_snapshot(s, query_timeout_seconds=REPORT_QUERY_TIMEOUT_SECONDS)
        report = _project_report_internal(offer_id, link_filter=str(code), event_kind=event_kind,
                                include_sources=False, include_source_crossings=False,
                                include_link_crossings=False, include_current_unknown=False, _session=s)
        offer_id = int(report["channel_id"])
        events = report_events_tx(s, offer_id, event_kind).c
        link = next((r for r in report["links"] if r["code"] == str(code)), None)
        if link is None:
            raise ValueError("Ссылка не найдена в проекте")
        base = select(events.user_tg_id.label("user_id"),
            events.invite_code.label("code"))\
            .where(events.offer_id == int(offer_id),

                   events.event_kind == ("join" if report["billing_basis"] == "subscriber" else "request"),
                   events.link_quality == "exact")\
            .subquery()
        points = select(base.c.user_id, base.c.code).where(base.c.code != "").distinct().cte("detail_link_points")
        marked = select(points, func.max(case((points.c.code == str(code), 1), else_=0)).over(
            partition_by=points.c.user_id).label("visited_self")).cte("detail_link_people")
        others = select(marked.c.user_id, marked.c.code).where(
            marked.c.visited_self == 1, marked.c.code != str(code)).cte("detail_link_others")
        crossing = int(s.scalar(select(func.count(distinct(others.c.user_id)))) or 0)
        pairs = [(str(other_code), int(count)) for other_code, count in s.execute(
            select(others.c.code, func.count()).group_by(others.c.code)
            .order_by(func.count().desc(), others.c.code).limit(6))]
        return {**link, "crossing_people": crossing, "pairs": pairs,
                "identity": link_identity(offer_id, code), "report": report}
