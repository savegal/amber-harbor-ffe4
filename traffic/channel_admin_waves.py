"""Detect sustained waves in the existing channel request observations."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import html
import json
import logging
import math
from statistics import median
from zoneinfo import ZoneInfo

from sqlalchemy import BigInteger, and_, case, cast, delete, distinct, func, or_, select, update
from sqlalchemy.exc import SQLAlchemyError

from channel_admin_service import (
    begin_report_snapshot, channel_in_admin_scope, current_bot_id, is_admin_channel_tx, report_slot, utc,
)
from config import CFG
from db import (
    AdminNotification, ChannelAdminAnalyticsConfig, ChannelAdminBotAccess, ChannelAdminChannel,
    ChannelAdminPerson, ChannelAdminRequestWave, ChannelAdminWaveEpisode, ChannelTrafficEvent,
    Offer, Setting, Worker, WorkerOfferLink, begin_sqlite_immediate, run_with_db_lock_retry, session,
)


LOG = logging.getLogger(__name__)
BUCKET_SECONDS = 120
ARRIVAL_GRACE = 90
RECENT_BUCKETS = 45
MIN_REFERENCE_BUCKETS = 12
FAST_REFERENCE_BUCKETS = 3
ONGOING_LOOKBACK_BUCKETS = 30
QUIET_BUCKETS = 3
SETTLED_BUCKETS = 6
REPLAY_BUCKETS = 15
NOTICE_MAX_AGE_SECONDS = 15 * 60
SLOT_BUCKETS = 5
BUCKETS_PER_DAY = 86_400 // BUCKET_SECONDS
HISTORY_DAYS = 7
BATCH_SIZE = 16
CATEGORY_PREFIX = "channel_admin_wave:"
SETTING_KEY = "channel_admin_request_waves"
SCAN_GATE = asyncio.Lock()
DEFAULT_WINDOW = 1440
WINDOWS = {15: "15 мин", 60: "1 час", 180: "3 часа", 360: "6 часов", 1440: "24 часа"}
TIMELINE_STRIDES = {15: 1, 60: 5, 180: 15, 360: 30, 1440: 30}
OWNER_TZ = ZoneInfo("Asia/Jerusalem")
SUSTAINED_BUCKETS = 5
ARCHIVE_CHANNELS = 3
MAINTENANCE_SECONDS = 300


@dataclass(frozen=True)
class Sensitivity:
    label: str
    floor: int
    ratio: float
    increase: int
    noise: float
    cold_floor: int
    cold_ratio: float
    cold_increase: int


SENSITIVITY = {
    "low": Sensitivity("Низкая", 8, 2.0, 5, 3.0, 16, 2.7, 10),
    "medium": Sensitivity("Средняя", 5, 1.65, 3, 2.0, 12, 2.5, 8),
    "high": Sensitivity("Высокая", 3, 1.4, 2, 1.35, 8, 2.0, 5),
    "max": Sensitivity("Максимальная", 2, 1.25, 1, 0.7, 5, 1.6, 3),
}
DEFAULT_SENSITIVITY = "medium"


@dataclass
class _ScanCursor:
    last_channel_id: int | None = None
    next_maintenance_at: float = 0


def _setting_tx(s) -> tuple[bool, int | None, str]:
    value = s.scalar(select(Setting.value).where(Setting.key == SETTING_KEY))
    if value is None:
        return True, None, DEFAULT_SENSITIVITY
    enabled, from_bucket, *options = json.loads(value)
    mode = options[0] if options and options[0] in SENSITIVITY else DEFAULT_SENSITIVITY
    return bool(enabled), int(from_bucket) if from_bucket is not None else None, mode


def enabled_tx(s) -> bool:
    return _setting_tx(s)[0]


def preferences() -> tuple[bool, str]:
    with session() as s:
        enabled, _, mode = _setting_tx(s)
        return enabled, mode


def finish_open_tx(s, reason: str) -> None:
    s.execute(update(ChannelAdminWaveEpisode).where(ChannelAdminWaveEpisode.finished_reason.is_(None))
              .values(finished_reason=reason))
    s.execute(update(ChannelAdminRequestWave).where(ChannelAdminRequestWave.episode_id.is_not(None))
              .values(episode_id=None, release_below=None))
    s.execute(update(AdminNotification).where(
        AdminNotification.category.startswith(CATEGORY_PREFIX, autoescape=True),
        AdminNotification.status.in_(("pending", "retry")),
    ).values(status="superseded", next_attempt_at=None))


def set_enabled(enabled: bool, *, now: datetime | None = None) -> None:
    with session() as s, s.begin():
        setting = s.scalar(select(Setting).where(Setting.key == SETTING_KEY).with_for_update())
        current, _, mode = _setting_tx(s)
        if current == enabled:
            return
        if setting is None:
            setting = Setting(key=SETTING_KEY)
            s.add(setting)
        setting.value = json.dumps((enabled, _bucket_after(utc(now)), mode))
        if not enabled:
            finish_open_tx(s, "disabled")


def set_sensitivity(mode: str) -> bool:
    if mode not in SENSITIVITY:
        raise ValueError("Выберите уровень чувствительности")
    with session() as s, s.begin():
        setting = s.scalar(select(Setting).where(Setting.key == SETTING_KEY).with_for_update())
        enabled, from_bucket, previous = _setting_tx(s)
        if previous == mode:
            return False
        if setting is None:
            setting = Setting(key=SETTING_KEY)
            s.add(setting)
        setting.value = json.dumps((enabled, from_bucket, mode))
        return True


def _time(bucket: int | float) -> datetime:
    return datetime.fromtimestamp(bucket * BUCKET_SECONDS, timezone.utc)


def _bucket_after(at: datetime) -> int:
    return math.ceil(utc(at).timestamp() / BUCKET_SECONDS)


def _completed_buckets(at: datetime) -> int:
    return math.floor((utc(at).timestamp() - ARRIVAL_GRACE) / BUCKET_SECONDS)


def clock_range(start: datetime, end: datetime) -> str:
    start, end = start.astimezone(OWNER_TZ), end.astimezone(OWNER_TZ)
    end_format = "%H:%M" if start.date() == end.date() else "%d.%m %H:%M"
    return f"{start:%d.%m %H:%M} — {end:{end_format}}"


def _open_offers(at: datetime):
    return (
        Offer.is_open.is_(True), Offer.auto_start_queued.is_(False),
        Offer.owner_approval_pending.is_(False), Offer.start_at <= at,
    )


def _open_channels(at: datetime):
    return select(Offer.channel_id).where(*_open_offers(at))


def _current_offer(s, channel_id: int, now: datetime):
    return s.execute(select(Offer.title, Offer.channel_access_failure_reason,
                            func.min(Offer.start_at).over().label("open_since")).where(
        Offer.channel_id == channel_id, *_open_offers(now),
    ).order_by(Offer.id.desc()).limit(1)).one_or_none()


def _closed_channels(at: datetime):
    closed_at = func.max(func.coalesce(Offer.stop_at, Offer.start_at))
    return select(Offer.channel_id.label("channel_id"), closed_at.label("closed_at"),
                  func.max(Offer.id).label("offer_id")).where(
        Offer.is_open.is_(False), Offer.auto_start_queued.is_(False),
        Offer.owner_approval_pending.is_(False), Offer.start_at <= at,
        channel_in_admin_scope(Offer.channel_id), Offer.channel_id.not_in(_open_channels(at)),
    ).group_by(Offer.channel_id).order_by(closed_at.desc(), func.max(Offer.id).desc()).limit(ARCHIVE_CHANNELS)


def _has_wave_data(channel_id):
    state, wave = ChannelAdminRequestWave, ChannelAdminWaveEpisode
    return or_(select(state.channel_id).where(state.channel_id == channel_id, state.recent_counts != "[]").exists(),
               select(wave.id).where(wave.channel_id == channel_id).exists())


def channels(page: int, limit: int, *, archived: bool = False, now: datetime | None = None) -> dict:
    now = utc(now)
    with session() as s:
        _limit_queries(s)
        channel = ChannelAdminChannel
        if archived:
            closed = _closed_channels(now).subquery()
            rows = s.execute(select(closed.c.channel_id, channel.title, closed.c.closed_at)
                .join(channel, channel.channel_id == closed.c.channel_id)
                .where(_has_wave_data(closed.c.channel_id))
                .order_by(closed.c.closed_at.desc(), closed.c.offer_id.desc())).all()
            return {"rows": rows, "page": 0, "total": len(rows), "has_archive": bool(rows)}
        opened = select(Offer.channel_id.label("channel_id"), func.max(Offer.id).label("offer_id")).where(
            *_open_offers(now), channel_in_admin_scope(Offer.channel_id),
        ).group_by(Offer.channel_id).subquery()
        total = s.scalar(select(func.count()).select_from(opened))
        page = max(0, min(int(page), (total - 1) // limit))
        rows = s.execute(select(opened.c.channel_id, func.coalesce(func.nullif(channel.title, ""), Offer.title))
            .join(Offer, Offer.id == opened.c.offer_id)
            .outerjoin(channel, channel.channel_id == opened.c.channel_id)
            .order_by(opened.c.offer_id.desc()).limit(limit).offset(page * limit)).all()
        closed = _closed_channels(now).subquery()
        has_archive = s.scalar(select(select(closed.c.channel_id).where(_has_wave_data(closed.c.channel_id)).exists()))
        return {"rows": rows, "page": page, "total": total, "has_archive": bool(has_archive)}


def _epoch(s, column):
    if s.get_bind().dialect.name == "sqlite":
        return cast(func.strftime("%s", column), BigInteger)
    return func.extract("epoch", column)


def _filter(channel_id, start: int, end: int):
    # Channel demand is independent of the offer's financial attribution.
    event = ChannelTrafficEvent
    return (
        event.channel_id == channel_id, event.event_kind == "request",
        event.admission != "admin_role",
        event.event_at >= _time(start), event.event_at < _time(end),
    )


def _sample_query(s, channel_id: int, start: int, end: int, owners: tuple[int, ...], *,
                  received_by=None, sources=True):
    event = ChannelTrafficEvent
    epoch = _epoch(s, event.event_at)
    quotient = epoch.op("/")(BUCKET_SECONDS)
    bucket = quotient if s.get_bind().dialect.name == "sqlite" else cast(func.floor(quotient), BigInteger)
    stmt = select(event.user_tg_id, event.id, event.event_at, bucket.label("bucket")).where(
        *_filter(channel_id, start, end))
    if sources:
        # Old observations may predate worker attribution. Only resolve
        # unambiguous exact links, once per channel, without multiplying rows.
        links = (select(WorkerOfferLink.invite_link, func.min(WorkerOfferLink.worker_id).label("worker_id"))
                 .join(Offer, Offer.id == WorkerOfferLink.offer_id)
                 .where(Offer.channel_id == channel_id, WorkerOfferLink.invite_link != "")
                 .group_by(WorkerOfferLink.invite_link)
                 .having(func.count(distinct(WorkerOfferLink.worker_id)) == 1).subquery())
        worker = or_(event.source_kind == "worker", event.worker_offer_link_id.is_not(None),
                     links.c.worker_id.is_not(None))
        admin = and_(event.source_kind == "admin", event.source_id.is_not(None))
        kind = case((worker, "worker"), (and_(admin, event.source_id.in_(owners)), "owner"),
                    (admin, "admin"), else_="other")
        actor = case((event.source_kind == "worker", event.source_id), (worker, links.c.worker_id),
                     (admin, event.source_id))
        stmt = stmt.outerjoin(links, and_(event.link_quality == "exact", links.c.invite_link == event.invite_link)
            ).add_columns(kind.label("kind"), func.coalesce(actor, 0).label("source_id"))
    return stmt.where(event.received_at <= received_by) if received_by is not None else stmt


def _counts(s, channel_id: int, start: int, end: int, owners: tuple[int, ...], *, received_by=None) -> dict[int, tuple[int, int]]:
    observations = _sample_query(s, channel_id, start, end, owners, received_by=received_by, sources=False).subquery()
    rows = s.execute(select(observations.c.bucket, func.count(distinct(observations.c.user_tg_id)),
                           func.count()).group_by(observations.c.bucket))
    return {int(bucket): (int(unique), int(requests)) for bucket, unique, requests in rows}


def _top_sources(s, channel_id: int, end: int, owners: tuple[int, ...], *, windows=2, received_by=None,
                 sustained_level: float | None = None):
    facts = _sample_query(s, channel_id, end - windows, end, owners, received_by=received_by).subquery()
    ranked = select(facts.c.kind, facts.c.source_id, facts.c.bucket, func.count().over().label("requests"), func.row_number().over(
        partition_by=facts.c.user_tg_id, order_by=(facts.c.event_at, facts.c.id),
    ).label("rank")).subquery()
    # Attribute each applicant only to their first request in the signal.
    per_bucket = [func.sum(case((ranked.c.bucket == bucket, 1), else_=0))
                  for bucket in range(end - windows, end)] if sustained_level is not None else []
    rows = s.execute(select(ranked.c.kind, ranked.c.source_id, func.count(),
        func.sum(case((ranked.c.bucket == end - 1, 1), else_=0)),
        func.max(ranked.c.requests), *per_bucket,
    ).where(ranked.c.rank == 1).group_by(ranked.c.kind, ranked.c.source_id).order_by(
        func.count().desc(), ranked.c.kind, ranked.c.source_id,
    )).tuples().all()
    if sustained_level is not None and not _sustained_pattern(
        [sum(counts) for counts in zip(*(row[5:] for row in rows))], sustained_level,
    ):
        return [], 0
    return [((kind, actor), unique, second) for kind, actor, unique, second, *_ in rows], rows[0][4] if rows else 0


def _seasonal_peak(daily: dict, bucket: int) -> tuple[float, int]:
    slots_per_day = BUCKETS_PER_DAY // SLOT_BUCKETS
    local = _time(bucket).astimezone(OWNER_TZ)
    peaks = []
    for offset in range(1, HISTORY_DAYS + 1):
        past_slot = int((local - timedelta(days=offset)).timestamp()) // (BUCKET_SECONDS * SLOT_BUCKETS)
        nearby = (divmod(slot, slots_per_day) for slot in range(past_slot - 1, past_slot + 2))
        values = [daily.get(str(day), {}).get(str(slot)) for day, slot in nearby]
        values = [value for value in values if value is not None]
        if values:
            peaks.append(max(values))
    return (float(median(peaks)), len(peaks)) if len(peaks) >= 3 else (0.0, len(peaks))


def _threshold(recent: list[int], daily: dict, end: int, *, minimum: int = MIN_REFERENCE_BUCKETS,
               windows: int = 2, profile: Sensitivity = SENSITIVITY[DEFAULT_SENSITIVITY],
               ) -> tuple[float, float, int, int] | None:
    reference = recent[:-windows] if windows else recent
    if len(reference) < FAST_REFERENCE_BUCKETS:
        return None
    long_typical = float(median(reference))
    typical = max(long_typical, float(median(reference[-5:])))
    mad = float(median(abs(value - long_typical) for value in reference))
    seasonal, trained_days = _seasonal_peak(daily, end - 1)
    level = max(typical, seasonal)
    threshold = max(profile.floor, math.ceil(level * profile.ratio),
                    math.ceil(level + max(profile.increase, profile.noise * math.sqrt(level), profile.noise * mad)))
    if len(reference) < minimum:
        # A short history can confirm a large jump, but needs a larger margin
        # over even the strongest of the few observed reference windows.
        peak = max(reference)
        threshold = max(threshold, profile.cold_floor, math.ceil(peak * profile.cold_ratio), peak + profile.cold_increase)
    return typical, seasonal, trained_days, threshold


def _wave_reference(s, channel_id: int, recent: list[int], end: int,
                    rearmed: tuple[int, str] | None, *, windows: int = 2) -> tuple[list[int], int]:
    if rearmed is None:
        wave = ChannelAdminWaveEpisode
        row = s.execute(select(wave.through_bucket, wave.finished_reason).where(
            wave.channel_id == channel_id, wave.through_bucket <= end,
            wave.through_bucket >= end - RECENT_BUCKETS, wave.finished_reason.in_(("quiet", "settled", "scope")),
        ).order_by(wave.started_bucket.desc()).limit(1)).one_or_none()
        if row is not None:
            rearmed = (row.through_bucket, row.finished_reason)
    if rearmed is not None:
        previous_end, reason = rearmed
        if previous_end > end - windows:
            return [], MIN_REFERENCE_BUCKETS
        if reason == "scope":
            return recent, MIN_REFERENCE_BUCKETS
        baseline = SETTLED_BUCKETS if reason == "settled" else QUIET_BUCKETS
        if previous_end <= end - windows and end - len(recent) <= previous_end - baseline:
            return recent[-(end - previous_end + baseline):], baseline
    return recent, MIN_REFERENCE_BUCKETS


def _release_below(reference) -> int:
    return min(reference[3], max(math.floor(max(reference[:2])) + 1, reference[3] // 2))


def _sustained_threshold(reference) -> int:
    level = max(reference[:2])
    return math.ceil(3 * level + 2 * reference[3])


def _sustained_pattern(values: list[int], level: float) -> bool:
    normal = max(1, math.ceil(level))
    return bool(values and values[-1] >= normal and sum(count >= normal for count in values) >= 4
                and sum(count > level for count in values) >= 3)


def _sharp_threshold(reference, recent) -> int:
    return max(30, 3 * reference[3], 2 * max(recent[-5:]))


def _signal_reference(s, channel_id, recent, daily, end, rearmed, profile=SENSITIVITY[DEFAULT_SENSITIVITY]):
    usable, minimum = _wave_reference(s, channel_id, recent, end, rearmed)
    if len(usable) < FAST_REFERENCE_BUCKETS + 2:
        return None
    current = min(usable[-2:])
    reference = _threshold(usable, daily, end, minimum=minimum, profile=profile)
    if reference and current >= reference[3]:
        return reference, (len(usable) - 2) * 2

    lookback = min(ONGOING_LOOKBACK_BUCKETS, len(usable) - MIN_REFERENCE_BUCKETS - 2)
    if lookback < 1:
        return None
    wave = ChannelAdminWaveEpisode
    previous_end = s.scalar(select(func.max(wave.through_bucket)).where(wave.channel_id == channel_id))
    if rearmed is not None:
        previous_end = max(previous_end or 0, rearmed[0])
    for lag in range(1, lookback + 1):
        candidate_end = end - lag
        if previous_end is not None and candidate_end - 2 < previous_end:
            break
        before = usable[:-lag]
        # The earlier windows supply the recent baseline. Check the learned
        # pattern at the time of the current signal, including slot changes.
        earlier = _threshold(before, daily, end, profile=profile)
        if current < earlier[3] or min(before[-2:]) < earlier[3]:
            continue
        release = _release_below(earlier)
        after = usable[-lag:]
        if any(max(after[i:i + QUIET_BUCKETS]) < release for i in range(len(after) - QUIET_BUCKETS + 1)):
            continue
        # Reports confirm the current elevated windows. Earlier observations
        # supply the baseline, but do not create historical notifications.
        return earlier, (len(before) - 2) * 2
    return None


def _remember_slot(daily: dict, recent: list[int], end: int) -> None:
    if end % SLOT_BUCKETS == 0 and len(recent) >= SLOT_BUCKETS:
        day, within_day = divmod(end - 1, BUCKETS_PER_DAY)
        daily.setdefault(str(day), {})[str(within_day // SLOT_BUCKETS)] = max(recent[-SLOT_BUCKETS:])


def _observation_start(s, channel, config, earliest: int, now: datetime) -> int | None:
    access = select(ChannelAdminBotAccess).where(
        ChannelAdminBotAccess.channel_id == channel.channel_id,
        ChannelAdminBotAccess.observed_at <= now,
    )
    bot_id = current_bot_id()
    if bot_id is not None:
        access = access.where(ChannelAdminBotAccess.bot_id == bot_id)
    newest = s.scalar(access.order_by(ChannelAdminBotAccess.observed_at.desc(),
                                     ChannelAdminBotAccess.id.desc()).limit(1))
    if newest is not None and not newest.is_admin:
        return None
    start = max(earliest, _bucket_after(channel.first_seen_at))
    if config and config.last_disabled_at:
        start = max(start, _bucket_after(config.changed_at))
    lost = s.scalar(access.where(ChannelAdminBotAccess.is_admin.is_(False),
                                 ChannelAdminBotAccess.observed_at >= _time(earliest)).order_by(
        ChannelAdminBotAccess.observed_at.desc(), ChannelAdminBotAccess.id.desc(),
    ).limit(1))
    if lost is None:
        prior = s.scalar(access.where(ChannelAdminBotAccess.observed_at < _time(earliest)).order_by(
            ChannelAdminBotAccess.observed_at.desc(), ChannelAdminBotAccess.id.desc(),
        ).limit(1))
        if prior is not None and not prior.is_admin:
            lost = prior
    if lost is not None:
        restored = s.scalar(access.where(ChannelAdminBotAccess.is_admin.is_(True), or_(
            ChannelAdminBotAccess.observed_at > lost.observed_at,
            (ChannelAdminBotAccess.observed_at == lost.observed_at) & (ChannelAdminBotAccess.id > lost.id),
        )).order_by(ChannelAdminBotAccess.observed_at, ChannelAdminBotAccess.id).limit(1))
        if restored is None:
            return None
        start = max(start, _bucket_after(restored.observed_at))
    return start


def _label(value: float) -> str:
    return f"{value:.1f}".rstrip("0").rstrip(".").replace(".", ",")


def signal_windows(wave: ChannelAdminWaveEpisode) -> int:
    return wave.confirmation_buckets or (2 if wave.second_count else 1)


def notice_is_current_tx(s, channel_id: int, confirmed_through: int, now: datetime) -> bool:
    age = now.timestamp() - _time(confirmed_through).timestamp()
    if not 0 <= age < NOTICE_MAX_AGE_SECONDS:
        return False
    state = s.get(ChannelAdminRequestWave, channel_id)
    if not state or not state.channel_wide or not state.episode_id:
        return False
    wave = s.get(ChannelAdminWaveEpisode, state.episode_id)
    if (not wave or wave.channel_id != channel_id or wave.finished_reason is not None
            or wave.last_alert_bucket != confirmed_through):
        return False
    offer = _current_offer(s, channel_id, now)
    channel = s.get(ChannelAdminChannel, channel_id)
    if not channel or not offer or offer.channel_access_failure_reason == "invite_permission_lost":
        return False
    available = _observation_start(s, channel, None, confirmed_through - SUSTAINED_BUCKETS, now)
    if available is None or max(available, _bucket_after(offer.open_since)) > max(
            wave.started_bucket, confirmed_through - SUSTAINED_BUCKETS):
        return False
    # Discard delayed retries once the latest completed windows show a drop.
    if state.sampled_through > confirmed_through:
        recent = json.loads(state.recent_counts)
        if not recent or not _still_elevated(wave, recent[-1]):
            return False
    return True


# Minutes between reminders. An increase can interrupt this cooldown.
REMINDER_MINUTES = {2: 20, 3: 14, 4: 10}
LEVELS = {1: "Волна", 2: "Высокий темп", 3: "Сильная волна", 4: "Мощный всплеск"}


def _typical_peak(s, channel_id: int, end: int) -> float | None:
    wave = ChannelAdminWaveEpisode
    peaks = s.scalars(select(wave.peak_count).where(
        wave.channel_id == channel_id, wave.started_bucket >= end - HISTORY_DAYS * BUCKETS_PER_DAY,
        wave.through_bucket <= end, wave.finished_reason.in_(("quiet", "settled")),
        wave.alert_level.is_not(None),
    ).order_by(wave.started_bucket.desc()).limit(30)).all()
    return float(median(peaks)) if len(peaks) >= 3 else None


def intensity(rate: float, usual: float, typical_peak: float | None) -> int:
    """A multiple of a quiet baseline alone must not trigger an urgent alert."""
    baseline = max(1.0, usual)
    if rate < max(4, 2 * baseline):
        return 1
    strong = max(20, 1.2 * typical_peak) if typical_peak else 40
    extreme = max(50, 2 * typical_peak) if typical_peak else 100
    if rate >= 3 * baseline and rate >= extreme:
        return 4
    if rate >= strong:
        return 3
    return 2


def _still_elevated(wave, latest):
    return latest > max(wave.usual, wave.seasonal) and latest >= 0.5 * wave.last_alert_rate


def _followup(s, wave, recent, end, now):
    confirmed = wave.started_bucket + signal_windows(wave)
    elapsed = (end - (wave.last_alert_bucket or confirmed)) * 2
    if elapsed < 4 or len(recent) < 2:
        return None
    normal = max(wave.usual, wave.seasonal)
    floor = max(4, 2 * normal)
    if min(recent[-2:]) < floor:
        return None
    # Two confirmed windows for acceleration, five for a sustained reminder.
    # COUNT(DISTINCT) across the full span prevents the same people reapplying
    # in each window from triggering another alert.
    windows = min(5, len(recent), end - wave.started_bucket)
    event = ChannelTrafficEvent
    four, ten = s.execute(select(
        func.count(distinct(event.user_tg_id)).filter(event.event_at >= _time(end - 2)),
        func.count(distinct(event.user_tg_id)),
    ).where(*_filter(wave.channel_id, end - windows, end), event.received_at <= now)).one()
    rate = min(four / 2, *recent[-2:])
    level = intensity(rate, normal, wave.typical_peak)
    if level < 2:
        return None
    if wave.last_alert_bucket is None:
        return "start", level, rate
    if level > wave.alert_level or rate >= max(wave.last_alert_rate + 3, 1.5 * wave.last_alert_rate):
        return "growth", level, rate
    if (windows < 5 or elapsed < REMINDER_MINUTES[level]
            or sum(value >= floor for value in recent[-5:]) < 4
            or rate < 0.75 * median(recent[-5:])):
        return None
    stable_rate = min(rate, ten / 5)
    stable_level = intensity(stable_rate, normal, wave.typical_peak)
    if stable_level < 2 or elapsed < REMINDER_MINUTES[stable_level]:
        return None
    return "steady", stable_level, stable_rate


def _fmt(value: int) -> str:
    return f"{int(value):,}".replace(",", " ")


def _volume(s, channel_id, end, now, owners):
    facts = _sample_query(s, channel_id, end - 60, end, owners, received_by=now).subquery()
    rows = s.execute(select(facts.c.kind, func.count(),
        func.count().filter(facts.c.bucket >= end - 5),
        func.count().filter(facts.c.bucket.between(end - 10, end - 6)),
    ).group_by(facts.c.kind)).all()
    ten = sum(row[2] for row in rows)
    previous = sum(row[3] for row in rows)
    two_hours = sum(row[1] for row in rows)
    split = {kind: count for kind, _, count, _ in rows}
    return ten, previous, two_hours, split


def split_text(split: dict) -> str:
    labels = {"admin": "Другие админы", "worker": "Трафферы", "owner": "Владельцы", "other": "Прочие"}
    return " · ".join(f"{label} <b>{_fmt(split.get(key, 0))}</b>" for key, label in labels.items()
                      if key in {"admin", "worker"} or split.get(key))


def _notice_text(s, wave, kind, level, rate, end, now, owners):
    ten, previous, two_hours, split = _volume(s, wave.channel_id, end, now, owners)
    if kind == "steady":
        heading = {2: "🔔 Высокий темп держится", 3: "🔥 Сильная волна продолжается",
                   4: "🚨 Поток всё ещё очень высокий"}[level]
    elif level == 4:
        heading = "🚨 Мощный всплеск заявок" if kind == "start" else "🚨 Новый скачок · поток очень высокий"
    elif level == 3:
        heading = "🔥 Сильная волна заявок" if kind == "start" else "🔥 Волна усилилась"
    else:
        heading = "📈 Волна заявок" if kind == "start" else "⚡ Заявки идут активнее"
    lines = [f"<b>{heading}</b>", html.escape(" ".join(wave.channel_title.split())[:100]), ""]
    ordinary = max(wave.usual, wave.seasonal)
    pace = f"Темп · <b>{_label(rate)}</b> чел. за 2 мин · обычно {_label(ordinary)}"
    if ordinary:
        pace += f" · <b>×{_label(rate / ordinary)}</b>"
    lines.append(pace)
    if kind == "growth":
        lines.append(f"При прошлом сигнале · {_label(wave.last_alert_rate)} чел. за 2 мин")
    elif kind == "steady":
        lines.append("Темп остаётся высоким последние 10 минут.")
    if wave.typical_peak is not None:
        lines.append(f"Типичный пик прошлых волн · {_label(wave.typical_peak)} чел. за 2 мин")
    lines.extend(("", f"<b>Заявки за 10 мин</b> · {_fmt(previous)} → <b>{_fmt(ten)}</b>",
                  split_text(split), f"Заявки за 2 часа · <b>{_fmt(two_hours)}</b>",
                  f"С начала волны · <b>{_fmt(wave.requests_count)}</b> за {wave.observed_buckets * 2} мин",
                  f"Замер на {_time(end).astimezone(OWNER_TZ):%H:%M} · Израиль"))
    if kind == "start":
        lines.extend(("", _start_summary(wave), "", _sources_text(wave)))
    if not split.get("admin") and split.get("worker"):
        hint = "Заявки идут по ссылкам команды. Проверь, какие ролики дают трафик в TikTok."
    elif level >= 3:
        hint = "Возможен инфоповод в TikTok. Проверь тренды сейчас, пока поток высокий."
    else:
        hint = "Есть повод проверить TikTok и посмотреть, какие видео сейчас набирают просмотры."
    lines.extend(("", hint))
    return "\n".join(lines)


def _start_summary(wave):
    windows = signal_windows(wave)
    total = wave.first_count + wave.second_count
    kind = {1: "Резкий всплеск", 2: "Быстрый рост", 5: "Устойчивый рост"}[windows]
    parts = f" · <b>{wave.first_count}</b> → <b>{wave.second_count}</b>" if windows == 2 else ""
    return f"{kind} · <b>{total}</b> уникальных за {windows * 2} мин{parts}"


def _sources_text(wave):
    lines = ["<b>Источники на старте</b>"]
    top, other = json.loads(wave.sources)
    for actor_id, label, count in top:
        caption = html.escape(" ".join(label.split())) or f"<code>{actor_id}</code>"
        lines.append(f"• {caption} · <b>{_fmt(count)}</b>")
    if other:
        lines.append(f"• Остальные · {_fmt(other)}")
    return "\n".join(lines)


def episode_text(wave: ChannelAdminWaveEpisode) -> str:
    windows = signal_windows(wave)
    start, end = _time(wave.started_bucket), _time(wave.started_bucket + windows)
    title = html.escape(" ".join(wave.channel_title.split())[:120])
    lines = ["📈 <b>Волна заявок</b>", f"<b>{title}</b>", "",
             _start_summary(wave), f"{clock_range(start, end)} · Израиль",
             f"До роста · {_label(wave.usual)} чел. за 2 мин по {wave.reference_minutes} мин наблюдений"]
    if wave.trained_days >= 3:
        lines.append(f"Обычный пик в это время · {_label(wave.seasonal)} чел. за 2 мин ({wave.trained_days} дн.)")
    if wave.alert_level is None:
        lines.append("До обновления учитывались только ссылки других админов.")
    else:
        if wave.last_alert_bucket is not None:
            stamp = _time(wave.last_alert_bucket).astimezone(OWNER_TZ)
            lines.append(f"Последний сигнал · {LEVELS[wave.alert_level]} · {stamp:%d.%m %H:%M}")
        if wave.typical_peak is not None:
            lines.append(f"Типичный пик прошлых волн · {_label(wave.typical_peak)} чел. за 2 мин")
    lines.extend(("", _sources_text(wave)))
    return "\n".join(lines)


def _source_labels(s, actors) -> dict:
    people = {row.user_tg_id: (f"@{row.username}" if row.username else row.display_name)
              for row in s.scalars(select(ChannelAdminPerson).where(
                  ChannelAdminPerson.user_tg_id.in_([uid for kind, uid in actors if kind in {"admin", "owner"}])))}
    workers = {wid: (f"@{name}" if name else title or f"ID {tg_id}")
               for wid, name, title, tg_id in s.execute(select(Worker.id, Worker.username, Worker.display_name,
                   Worker.tg_id).where(Worker.id.in_([uid for kind, uid in actors if kind == "worker"])))}
    labels = {}
    for kind, uid in actors:
        if kind == "worker":
            label = "Траффер · " + (workers.get(uid) or (f"№{uid}" if uid else "без имени"))
        elif kind == "other":
            label = "Боты и неизвестные"
        else:
            label = ("Владелец · " if kind == "owner" else "") + (people.get(uid) or f"ID {uid}")
        labels[kind, uid] = label
    return labels


def _source_snapshot(s, sources) -> str:
    top = sources[:3]
    labels = _source_labels(s, [key for key, _, _ in top])
    snapshot = [(key[1], labels[key][:80], int(count)) for key, count, _ in top]
    return json.dumps((snapshot, sum(count for _, count, _ in sources[len(top):])), ensure_ascii=False)


def _limit_queries(s) -> None:
    if s.get_bind().dialect.name == "postgresql":
        s.execute(select(func.set_config("statement_timeout", "3000", True),
                         func.set_config("lock_timeout", "500", True)))


def _start_wave(s, channel, recent, daily, end, rearmed, owners, now, profile):
    channel_id = channel.channel_id
    if len(recent) >= FAST_REFERENCE_BUCKETS + 2 and min(recent[-2:]) >= profile.floor:
        signal = _signal_reference(s, channel_id, recent, daily, end, rearmed, profile)
        if signal is not None:
            reference, minutes = signal
            sources, requests = _top_sources(s, channel_id, end, owners, received_by=now)
            second = sum(count for _, _, count in sources)
            first = sum(count for _, count, _ in sources) - second
            if min(first, second) >= reference[3]:
                return _new_episode(s, channel, end, 2, reference, minutes, reference[3],
                                    first, second, recent, sources, requests)

    if len(recent) > MIN_REFERENCE_BUCKETS and recent[-1] >= 30:
        usable, _ = _wave_reference(s, channel_id, recent, end, rearmed, windows=1)
        if len(usable) > MIN_REFERENCE_BUCKETS:
            reference = _threshold(usable, daily, end, windows=1, profile=profile)
            threshold = _sharp_threshold(reference, usable[:-1])
            if recent[-1] >= threshold:
                sources, requests = _top_sources(s, channel_id, end, owners, windows=1, received_by=now)
                first = sum(count for _, count, _ in sources)
                if first >= threshold:
                    return _new_episode(s, channel, end, 1, reference, (len(usable) - 1) * 2, threshold,
                                        first, 0, recent, sources, requests)

    windows = SUSTAINED_BUCKETS
    tail = recent[-windows:]
    if (len(recent) < MIN_REFERENCE_BUCKETS + windows or sum(tail) < 2 * profile.floor
            or sum(value > 0 for value in tail) < windows - 1 or not tail[-1]):
        return None, None
    usable, _ = _wave_reference(s, channel_id, recent, end, rearmed, windows=windows)
    if len(usable) < MIN_REFERENCE_BUCKETS + windows:
        return None, None
    reference = _threshold(usable, daily, end, windows=windows, profile=profile)
    threshold = _sustained_threshold(reference)
    level = max(reference[:2])
    if sum(tail) < threshold or not _sustained_pattern(tail, level):
        return None, None
    sources, requests = _top_sources(s, channel_id, end, owners, windows=windows, received_by=now, sustained_level=level)
    total = sum(count for _, count, _ in sources)
    if total < threshold:
        return None, None
    last = sum(count for _, _, count in sources)
    return _new_episode(s, channel, end, windows, reference, (len(usable) - windows) * 2, threshold,
                        total - last, last, recent, sources, requests)


def _new_episode(s, channel, end, windows, reference, minutes, threshold, first, second,
                 recent, sources, requests):
    typical = _typical_peak(s, channel.channel_id, end - windows)
    rate = (first + second) / windows
    wave = ChannelAdminWaveEpisode(
        last_alert_rate=rate, alert_level=intensity(rate, max(reference[:2]), typical),
        typical_peak=typical, last_alert_bucket=end, channel_id=channel.channel_id, channel_title=channel.title or str(channel.channel_id),
        started_bucket=end - windows, through_bucket=end, observed_buckets=windows, confirmation_buckets=windows,
        usual=reference[0], seasonal=reference[1], trained_days=reference[2], threshold=threshold,
        reference_minutes=minutes, first_count=first, second_count=second,
        peak_count=max(recent[-windows:]), requests_count=requests,
        sources=_source_snapshot(s, sources),
    )
    s.add(wave)
    s.flush()
    return wave, _release_below(reference)


def _finish_reason(wave, recent, release_below):
    if len(recent) >= QUIET_BUCKETS and max(recent[-QUIET_BUCKETS:]) < release_below:
        return "quiet"
    if len(recent) >= SETTLED_BUCKETS and wave.through_bucket - wave.started_bucket >= SETTLED_BUCKETS:
        tail = recent[-SETTLED_BUCKETS:]
        level = median(tail)
        # A lower plateau can still be a valuable, sustained opportunity.
        if level >= max(4, 2 * max(wave.usual, wave.seasonal)):
            return None
        if 2 * max(tail) <= wave.peak_count and max(tail) <= max(level + 2, 1.5 * level):
            return "settled"
    return None


def _sample_channel(channel_id: int, end: int, now: datetime, owners: tuple[int, ...], queue) -> list[int]:
    retrying = False

    def sample() -> list[int]:
        nonlocal retrying
        reserve_writer = retrying
        retrying = True
        return _sample_channel_once(channel_id, end, now, owners, queue, reserve_writer=reserve_writer)

    return run_with_db_lock_retry(sample, max_attempts=3)


def _sample_channel_once(
    channel_id: int, end: int, now: datetime, owners: tuple[int, ...], queue, *, reserve_writer: bool,
) -> list[int]:
    with session() as s, s.begin():
        if reserve_writer and s.get_bind().dialect.name == "sqlite":
            # Retry from a new snapshot and reserve the writer before reading.
            # The normal scan leaves the writer free while it computes counts.
            begin_sqlite_immediate(s)
        else:
            begin_report_snapshot(s)
        _limit_queries(s)
        channel = s.get(ChannelAdminChannel, channel_id)
        config = s.get(ChannelAdminAnalyticsConfig, 1)
        enabled, enabled_from, mode = _setting_tx(s)
        if not enabled or channel is None or (config and not config.enabled) or not is_admin_channel_tx(s, channel_id):
            return []
        offer = _current_offer(s, channel_id, now)
        if offer is None:
            return []
        open_since = offer.open_since
        profile = SENSITIVITY[mode]
        state = s.get(ChannelAdminRequestWave, channel_id, with_for_update=True)
        if state and state.sampled_through >= end:
            return []
        earliest = end - RECENT_BUCKETS
        available = _observation_start(s, channel, config, earliest, now)
        if offer.channel_access_failure_reason == "invite_permission_lost":
            available = None
        if available is not None:
            available = max(available, _bucket_after(open_since), enabled_from or earliest)
        previous = state.sampled_through if state else earliest
        recent = json.loads(state.recent_counts) if state else []
        daily = json.loads(state.daily_peaks) if state else {}
        active = s.get(ChannelAdminWaveEpisode, state.episode_id) if state and state.episode_id else None
        release_below = state.release_below if active else None
        upgraded = state is not None and not state.channel_wide
        if upgraded:
            # Never mix the old admin-only reference with the new channel rate.
            if active:
                active.finished_reason = "scope"
                s.flush()
            active = release_below = None
            recent, daily = [], {}
            state.channel_wide = True
            previous = earliest
        if available is None or previous < available:
            if active is not None:
                active.finished_reason = "coverage"
                active = None
            recent = []
            release_below = None
        start = min(end, max(previous, available)) if available is not None else end
        # Recheck two already sampled windows when idle in case a request was
        # committed late. Active episodes keep their counters monotonic.
        query_start = max(available, start - min(2, len(recent))) if recent and active is None else start
        counts = _counts(s, channel_id, query_start, end, owners, received_by=now) if query_start < end else {}
        for bucket in range(query_start, start):
            if recent[bucket - start] != counts.get(bucket, (0, 0))[0]:
                recent = recent[:bucket - start]
                start = bucket
                break
        if release_below is not None and end - previous > QUIET_BUCKETS + 1:
            # After a long pause, retain the final consecutive windows that
            # have observations. An empty gap cannot prove that a wave ended.
            observed_start = max(start, end - 1)
            while observed_start > start and observed_start - 1 in counts:
                observed_start -= 1
            if observed_start > start:
                recent = []
                start = observed_start
        day = (end - 1) // BUCKETS_PER_DAY
        daily = {key: slots for key, slots in daily.items() if 0 <= day - int(key) <= HISTORY_DAYS}
        # A first sample builds a baseline; subsequent scans replay recent missed windows.
        first_signal_bucket = end - (REPLAY_BUCKETS if state is not None and not upgraded else 1)
        notice_ids = []
        initial = None
        rearmed = None
        for bucket in range(start, end):
            unique, requests = counts.get(bucket, (0, 0))
            recent = (recent + [unique])[-RECENT_BUCKETS:]
            if active is not None:
                active.through_bucket = bucket + 1
                active.observed_buckets += 1
                active.requests_count += requests
                active.peak_count = max(active.peak_count, unique)
                reason = _finish_reason(active, recent, release_below)
                if reason is not None:
                    active.finished_reason = reason
                    active = None
                    release_below = None
                    rearmed = (bucket + 1, reason)
            elif bucket >= first_signal_bucket:
                active, release_below = _start_wave(s, channel, recent, daily, bucket + 1, rearmed, owners, now, profile)
                if active is not None:
                    initial = active
            _remember_slot(daily, recent, bucket + 1)
        # Decide once at the newest window, never burst through missed alerts
        # after downtime. State, alert idempotency key and outbox commit together.
        if active is not None:
            signal = _followup(s, active, recent, end, now)
            if active is initial and not signal:
                if (end == active.last_alert_bucket or
                        (_still_elevated(active, recent[-1]) and
                         (now - _time(active.last_alert_bucket)).total_seconds() < NOTICE_MAX_AGE_SECONDS)):
                    signal = ("start", active.alert_level, active.last_alert_rate)
                else:
                    active.last_alert_bucket = None
            if signal:
                kind, level, rate = signal
                if active is initial:
                    kind = "start"
                text = _notice_text(s, active, kind, level, rate, end, now, owners)
                active.last_alert_bucket, active.alert_level, active.last_alert_rate = end, level, rate
                notice_ids = queue(s, text, category=f"{CATEGORY_PREFIX}{channel_id}:{end}", parse_mode="HTML")
        if state is None:
            state = ChannelAdminRequestWave(channel_id=channel_id)
            s.add(state)
        state.sampled_through = end
        state.recent_counts = json.dumps(recent, separators=(",", ":"))
        state.daily_peaks = json.dumps(daily, separators=(",", ":"))
        state.release_below = release_below
        state.episode_id = active.id if active is not None else None
        return notice_ids


def scan(queue, owner_ids, *, now: datetime | None = None, cursor: _ScanCursor | None = None) -> list[int]:
    owners = tuple(sorted({int(value) for value in owner_ids}))
    if not owners:
        return []
    now = utc(now)
    end = _completed_buckets(now)
    channel = ChannelAdminChannel
    state = ChannelAdminRequestWave
    has_traffic = select(ChannelTrafficEvent.id).where(
        *_filter(channel.channel_id, end - RECENT_BUCKETS, end),
    ).exists()
    with session() as s:
        _limit_queries(s)
        config = s.get(ChannelAdminAnalyticsConfig, 1)
        if not enabled_tx(s) or (config and not config.enabled):
            return []
        due = select(channel.channel_id).outerjoin(state, state.channel_id == channel.channel_id).where(
            channel_in_admin_scope(channel.channel_id), channel.channel_id.in_(_open_channels(now)),
            or_(state.sampled_through.is_(None), state.sampled_through < end),
            or_(has_traffic, state.release_below.is_not(None)),
        )
        if cursor is not None and cursor.last_channel_id is not None:
            due = due.order_by(case((channel.channel_id <= cursor.last_channel_id, 1), else_=0))
        channel_ids = s.scalars(due.order_by(channel.channel_id).limit(BATCH_SIZE)).all()
    if cursor is not None and channel_ids:
        cursor.last_channel_id = channel_ids[-1]
    notice_ids = []
    for channel_id in channel_ids:
        try:
            notice_ids.extend(_sample_channel(channel_id, end, now, owners, queue))
        except Exception:
            LOG.exception("[channel-admin] Could not sample request waves for channel %s", channel_id)
    return notice_ids


def prune_history(*, now: datetime | None = None) -> None:
    now = utc(now)
    open_channels = _open_channels(now)
    closed = _closed_channels(now).subquery()
    kept = open_channels.union(select(closed.c.channel_id))
    state, wave, notice = ChannelAdminRequestWave, ChannelAdminWaveEpisode, AdminNotification
    with session() as s, s.begin():
        _limit_queries(s)
        s.execute(update(state).where(state.channel_id.in_(select(state.channel_id).where(
            state.episode_id.is_not(None), state.channel_id.not_in(open_channels),
        ).limit(100))).values(episode_id=None, release_below=None))
        s.execute(update(wave).where(wave.id.in_(select(wave.id).where(
            wave.finished_reason.is_(None), wave.channel_id.not_in(open_channels),
        ).limit(100))).values(finished_reason="closed"))
        s.execute(delete(state).where(state.channel_id.in_(select(state.channel_id).where(
            state.channel_id.not_in(kept),
        ).order_by(state.channel_id).limit(100))))
        s.execute(delete(wave).where(wave.id.in_(select(wave.id).where(
            wave.channel_id.not_in(kept),
        ).order_by(wave.id).limit(500))))
        s.execute(delete(notice).where(notice.id.in_(select(notice.id).where(
            notice.category.startswith(CATEGORY_PREFIX, autoescape=True),
            notice.created_at < now - timedelta(days=HISTORY_DAYS),
        ).order_by(notice.id).limit(500))))


@dataclass(frozen=True)
class TimelineWindow:
    start: datetime
    end: datetime
    peak: int | None
    requests: int | None


@dataclass(frozen=True)
class PeriodCounts:
    intervals: dict[int, int]
    requests: dict[int, int]
    peaks: dict[int, int]
    split: dict[str, int]


def _requests_by_interval(s, channel_id: int, start: int, end: int, stride: int, *,
                          first_at=None, received_by=None) -> PeriodCounts:
    # A single bounded aggregation (at most 721 rows) covers the chart, source
    # split and exact slices of episodes crossing the selected period boundary.
    owners = tuple(sorted({int(value) for value in CFG.ADMIN_IDS}))
    sample = _sample_query(s, channel_id, start, end, owners, received_by=received_by)
    if first_at is not None:
        sample = sample.where(ChannelTrafficEvent.event_at >= first_at)
    facts = sample.subquery()
    kinds = ("admin", "worker", "owner", "other")
    rows = s.execute(select(facts.c.bucket, func.count(), func.count(distinct(facts.c.user_tg_id)),
                           *(func.count().filter(facts.c.kind == kind) for kind in kinds))
                     .group_by(facts.c.bucket))
    result = PeriodCounts({}, {}, {}, dict.fromkeys(kinds, 0))
    for bucket, count, unique, *by_kind in rows:
        group = int(bucket) // stride * stride
        result.intervals[group] = result.intervals.get(group, 0) + count
        result.requests[int(bucket)] = count
        result.peaks[int(bucket)] = unique
        for kind, volume in zip(kinds, by_kind):
            result.split[kind] += volume
    return result


def _timeline(state, start: float, end: int, stride: int, counts: PeriodCounts | None) -> list[TimelineWindow]:
    if start >= end or (state is None and not (counts and counts.requests)):
        return []
    recent = json.loads(state.recent_counts) if state and state.channel_wide else []
    sampled_through = state.sampled_through if state else end
    first_recent = sampled_through - len(recent)
    points = []
    for group in range(math.floor(start / stride) * stride, end, stride):
        low, high = max(group, start), min(group + stride, end)
        values = []
        for bucket in range(math.floor(low), high):
            if counts and bucket in counts.peaks:
                values.append(counts.peaks[bucket])
            elif low <= bucket and first_recent <= bucket < sampled_through:
                values.append(recent[bucket - first_recent] if counts is None else 0)
        count = counts.intervals.get(group, 0) if counts is not None else None
        points.append(TimelineWindow(_time(low), _time(high), max(values, default=None), count))
    return points


def _forecast(recent, daily, end, profile) -> dict | None:
    reference = _threshold(recent, daily, end + 1, windows=0, profile=profile)
    if reference is None:
        return None
    trained = len(recent) >= MIN_REFERENCE_BUCKETS
    return {"usual": reference[0], "seasonal": reference[1], "days": reference[2], "minutes": len(recent) * 2,
            "quick": reference[3], "sustained": _sustained_threshold(reference) if trained else None,
            "sharp": _sharp_threshold(reference, recent) if trained else None}


def _live_facts(s, channel_id: int, since: datetime, now: datetime):
    owners = tuple(sorted({int(value) for value in CFG.ADMIN_IDS}))
    stmt = _sample_query(s, channel_id, math.floor(since.timestamp() / BUCKET_SECONDS), _bucket_after(now) + 1,
                         owners, received_by=now).where(ChannelTrafficEvent.event_at >= since, ChannelTrafficEvent.event_at <= now)
    return stmt.subquery()


def _live_requests(s, channel_id: int, now: datetime) -> int:
    return s.scalar(select(func.count()).select_from(_live_facts(s, channel_id, now - timedelta(minutes=15), now)))


def _live_sources(s, channel_id: int, since: datetime, now: datetime) -> tuple[int, list[tuple[str, int]], int]:
    facts = _live_facts(s, channel_id, since, now)
    count = func.count()
    rows = s.execute(select(facts.c.kind, facts.c.source_id, count, func.sum(count).over())
                     .group_by(facts.c.kind, facts.c.source_id).order_by(count.desc(), facts.c.kind, facts.c.source_id).limit(3)).all()
    if not rows:
        return 0, [], 0
    labels = _source_labels(s, [(kind, uid) for kind, uid, _, _ in rows])
    top = [(labels[kind, uid], int(requests)) for kind, uid, requests, _ in rows]
    total = int(rows[0][3])
    return total, top, total - sum(requests for _, requests in top)


def overview(channel_id: int, *, now: datetime | None = None, include_sources: bool = True) -> dict | None:
    """Read the current channel without scanning a historical or archive period."""
    now = utc(now)
    end = _completed_buckets(now)
    wave = ChannelAdminWaveEpisode
    with report_slot(), session() as s:
        begin_report_snapshot(s)
        _limit_queries(s)
        if not is_admin_channel_tx(s, channel_id):
            raise ValueError("Канал не относится к офферам")
        offer = _current_offer(s, channel_id, now)
        if offer is None:
            return None
        channel = s.get(ChannelAdminChannel, channel_id)
        config = s.get(ChannelAdminAnalyticsConfig, 1)
        enabled, enabled_from, mode = _setting_tx(s)
        collecting = config is None or config.enabled
        access_lost = offer.channel_access_failure_reason == "invite_permission_lost"
        available = None
        if channel is not None and not access_lost:
            available = _observation_start(s, channel, config, end - RECENT_BUCKETS, now)
            access_lost = available is None

        last_wave = s.scalar(select(wave).where(wave.channel_id == channel_id,
            wave.started_bucket >= _bucket_after(offer.open_since), wave.through_bucket <= end,
        ).order_by(wave.started_bucket.desc()).limit(1))
        state = s.get(ChannelAdminRequestWave, channel_id)
        latest_sample = current = usual = forecast = None
        active = False
        if enabled and collecting and available is not None and state and state.channel_wide and end - 1 <= state.sampled_through <= end:
            start = max(available, _bucket_after(offer.open_since), enabled_from or available)
            recent = json.loads(state.recent_counts)
            if recent and start < state.sampled_through:
                recent = recent[-(state.sampled_through - start):]
                latest_sample, current = _time(state.sampled_through), recent[-1]
                active = bool(last_wave and state.episode_id == last_wave.id and last_wave.finished_reason is None
                              and last_wave.through_bucket >= end - 1)
                if active:
                    usual = max(last_wave.usual, last_wave.seasonal)
                else:
                    daily = json.loads(state.daily_peaks)
                    forecast = _forecast(recent, daily, state.sampled_through, SENSITIVITY[mode])
                    if len(recent) > MIN_REFERENCE_BUCKETS:
                        reference = _threshold(recent, daily, state.sampled_through, windows=1)
                        usual = max(reference[:2])

        live, sources, others = None, [], 0
        window_start = now - timedelta(minutes=15)
        since = None
        if include_sources and collecting and available is not None:
            since = max(window_start, utc(offer.open_since), _time(available))
            if since < now:
                try:
                    with s.begin_nested():
                        live, sources, others = _live_sources(s, channel_id, since, now)
                except SQLAlchemyError:
                    LOG.warning("[channel-admin] Could not load latest sources for channel %s", channel_id, exc_info=True)
        return {
            "title": (channel.title if channel else "") or offer.title,
            "enabled": enabled, "collecting": collecting, "access_lost": access_lost, "mode": mode, "forecast": forecast,
            "current": current, "usual": usual, "latest_sample": latest_sample, "active": active, "last_wave": last_wave,
            "live": live, "sources": sources, "others": others,
            "since": since, "until": now, "partial": since is not None and since > window_start,
        }


def history(channel_id: int, minutes: int, page: int, limit: int, *, now: datetime | None = None,
            include_live: bool = True) -> dict:
    if minutes not in WINDOWS:
        raise ValueError("Выберите период в минутах или часах")
    wave = ChannelAdminWaveEpisode
    now = utc(now)
    end = _completed_buckets(now)
    with report_slot(), session() as s:
        begin_report_snapshot(s)
        _limit_queries(s)
        if not is_admin_channel_tx(s, channel_id):
            raise ValueError("Канал не относится к офферам")
        channel = s.get(ChannelAdminChannel, channel_id)
        state = s.get(ChannelAdminRequestWave, channel_id)
        offer = _current_offer(s, channel_id, now)
        archived = offer is None
        if archived:
            closed = _closed_channels(now).subquery()
            closed_at = s.scalar(select(closed.c.closed_at).where(closed.c.channel_id == channel_id,
                                                                  _has_wave_data(closed.c.channel_id)))
            if closed_at is None:
                raise ValueError("История волн для этого канала недоступна")
            end = math.floor(utc(closed_at).timestamp() / BUCKET_SECONDS)
        start = end - minutes * 60 / BUCKET_SECONDS
        criteria = [wave.channel_id == channel_id, wave.through_bucket > start, wave.started_bucket < end]
        spans = s.execute(select(wave.id, wave.started_bucket, wave.through_bucket).where(*criteria)).all()
        total = len(spans)
        page = max(0, min(int(page), (total - 1) // limit))
        rows = s.scalars(select(wave).where(*criteria).order_by(
            wave.started_bucket.desc(), wave.id.desc(),
        ).limit(limit).offset(page * limit)).all()
        config = s.get(ChannelAdminAnalyticsConfig, 1)
        enabled, enabled_from, mode = _setting_tx(s)
        collecting = config is None or config.enabled
        available = _observation_start(s, channel, config, end - RECENT_BUCKETS, now) if channel and not archived else None
        if offer and offer.channel_access_failure_reason == "invite_permission_lost":
            available = None
        recent = json.loads(state.recent_counts) if state and state.channel_wide else []
        latest_sample = state.sampled_through if recent and state.sampled_through <= end else None
        forecast = None
        fresh = False
        if available is not None and latest_sample is not None and latest_sample >= end - 1:
            from_bucket = max(available, _bucket_after(offer.open_since), enabled_from or available)
            if from_bucket < latest_sample:
                fresh = True
                if enabled and collecting:
                    forecast = _forecast(recent[-(latest_sample - from_bucket):], json.loads(state.daily_peaks),
                                         latest_sample, SENSITIVITY[mode])
        stride = TIMELINE_STRIDES[minutes]
        counts = live = None
        try:
            with s.begin_nested():
                counts = _requests_by_interval(s, channel_id, math.floor(start), end, stride,
                                                first_at=_time(start), received_by=now)
                if include_live and collecting and available is not None:
                    live = _live_requests(s, channel_id, now)
        except SQLAlchemyError:
            LOG.warning("[channel-admin] Could not load request totals for channel %s", channel_id, exc_info=True)
        in_waves, volumes = set(), {}
        if counts is not None:
            for wave_id, first, last in spans:
                buckets = range(max(first, math.floor(start)), min(end, last))
                volumes[wave_id] = sum(counts.requests.get(b, 0) for b in buckets)
                in_waves.update(buckets)
        active = s.get(wave, state.episode_id) if fresh and enabled and collecting and state.episode_id else None
        if active and (active.finished_reason or active.through_bucket < end - 1):
            active = None
        usual = max(active.usual, active.seasonal) if active else None
        if not active and forecast and len(recent) > FAST_REFERENCE_BUCKETS:
            reference = _threshold(recent[-(latest_sample - from_bucket):], json.loads(state.daily_peaks),
                                   latest_sample, windows=1)
            if reference:
                usual = max(reference[:2])
        trend = None
        if counts and minutes >= 120:
            trend = tuple(sum(counts.requests.get(b, 0) for b in range(end - offset, end - stop))
                          for offset, stop in ((10, 5), (5, 0), (60, 0)))
        return {"enabled": enabled, "collecting": collecting, "mode": mode, "archived": archived, "forecast": forecast,
                "trend": trend,
                "title": (channel.title if channel else "") or (offer.title if offer else ""),
                "total": total, "channels": int(bool(total)), "usual": usual,
                "active": int(bool(active)), "active_id": active.id if active else None,
                "split": counts.split if counts else {}, "volumes": volumes,
                "peak": max(counts.peaks.values(), default=0) if counts else None,
                "requests": sum(counts.requests.get(b, 0) for b in in_waves) if counts else None,
                "page": page, "rows": rows, "available": available is not None,
                "live": live, "latest_unique": recent[-1] if fresh and enabled and collecting else None,
                "measured_channels": int(latest_sample is not None and latest_sample > start),
                "latest_sample": _time(latest_sample) if latest_sample is not None else None,
                "period_start": _time(start), "period_end": _time(end),
                "period_requests": sum(counts.intervals.values()) if counts else None,
                "timeline": _timeline(state, start, end, stride, counts)}


def episode(episode_id: int, *, now: datetime | None = None) -> ChannelAdminWaveEpisode:
    with session() as s:
        item = s.get(ChannelAdminWaveEpisode, episode_id)
        if item is None or not is_admin_channel_tx(s, item.channel_id):
            raise ValueError("Волна не найдена")
        now = utc(now)
        if not s.scalar(select(Offer.id).where(Offer.channel_id == item.channel_id, *_open_offers(now)).limit(1)):
            closed = _closed_channels(now).subquery()
            if s.scalar(select(closed.c.channel_id).where(closed.c.channel_id == item.channel_id)) is None:
                raise ValueError("Волна не найдена")
        return item


async def run(queue, owner_ids, dispatch, *, paused) -> None:
    cursor = _ScanCursor()
    while True:
        try:
            async with SCAN_GATE:
                if not paused():
                    ids = await asyncio.to_thread(scan, queue, owner_ids(), cursor=cursor)
                    if ids and not paused():
                        dispatch(ids, task_name="channel_admin_wave_notifications")
                    tick = asyncio.get_running_loop().time()
                    if tick >= cursor.next_maintenance_at and not paused():
                        cursor.next_maintenance_at = tick + MAINTENANCE_SECONDS
                        await asyncio.to_thread(prune_history)
        except Exception:
            LOG.exception("[channel-admin] Request-wave scan failed")
        await asyncio.sleep(15)
