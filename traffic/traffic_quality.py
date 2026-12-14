"""Language-based traffic quality analytics and alert decisions.

The signal is deliberately conservative: language is useful for detecting a
change in audience composition, but is not proof of fraud and never blocks a
Telegram user or a traffic source automatically.
"""
from __future__ import annotations

import hashlib
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Iterable

from sqlalchemy import and_, case, exists, func, literal, or_, select

from config import CFG
from db import (
    Lead,
    Offer,
    OfferWorkerFinal,
    OfferWorkerFinalLead,
    TrafficQualityAlert,
    Worker,
    WorkerOfferLink,
)


STANDARD_LANGUAGE_CODES = frozenset({"ru", "uk"})
FULL_DEMO_OFFER_TOKEN_PREFIX = "demo_full:"


def normalize_language_code(value: object) -> str:
    """Return a bounded Telegram language tag suitable for storage."""
    raw = str(value or "").strip().lower().replace("_", "-")
    if not raw:
        return ""
    cleaned = "".join(ch for ch in raw if ch.isalnum() or ch == "-")
    return cleaned[:16]


def primary_language_code(value: object) -> str:
    return normalize_language_code(value).split("-", 1)[0]


def is_standard_language(value: object) -> bool:
    return primary_language_code(value) in STANDARD_LANGUAGE_CODES


def is_nonstandard_language(value: object) -> bool:
    return bool(primary_language_code(value)) and not is_standard_language(value)


def is_potential_quality_signal(value: object) -> bool:
    """Return True for a foreign or missing language worth a debounced check."""
    return not is_standard_language(value)


def language_label(value: object) -> str:
    code = normalize_language_code(value)
    labels = {
        "ru": "русский",
        "uk": "украинский",
        "en": "английский",
        "de": "немецкий",
        "ar": "арабский",
        "fr": "французский",
        "es": "испанский",
        "pl": "польский",
        "tr": "турецкий",
        "he": "иврит",
        "uz": "узбекский",
        "kk": "казахский",
    }
    primary = primary_language_code(code)
    if not primary:
        return "не определён"
    return labels.get(primary, code)


def _add_language_count(target: dict[int, dict[str, int]], worker_id: int, code: object, count: int) -> None:
    normalized = normalize_language_code(code)
    target[int(worker_id)][normalized] += max(int(count or 0), 0)


def _final_language_counts(
    s, *, offer_id: int | None = None, exclude_queued_offers: bool = False
) -> dict[int, dict[str, int]]:
    """Read immutable closed-offer rows and preserve legacy missing rows as unknown."""
    result: dict[int, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    grouped = select(
        OfferWorkerFinalLead.offer_id,
        OfferWorkerFinalLead.worker_id,
        OfferWorkerFinalLead.language_code,
        func.count(OfferWorkerFinalLead.id),
    )
    finals = select(
        OfferWorkerFinal.offer_id,
        OfferWorkerFinal.worker_id,
        OfferWorkerFinal.raw_leads,
    )
    if offer_id is not None:
        grouped = grouped.where(OfferWorkerFinalLead.offer_id == int(offer_id))
        finals = finals.where(OfferWorkerFinal.offer_id == int(offer_id))
    if exclude_queued_offers:
        grouped = grouped.join(Offer, Offer.id == OfferWorkerFinalLead.offer_id).where(
            Offer.auto_start_queued.is_(False)
        )
        finals = finals.join(Offer, Offer.id == OfferWorkerFinal.offer_id).where(
            Offer.auto_start_queued.is_(False)
        )
    grouped = grouped.group_by(
        OfferWorkerFinalLead.offer_id,
        OfferWorkerFinalLead.worker_id,
        OfferWorkerFinalLead.language_code,
    )
    frozen_totals: dict[tuple[int, int], int] = defaultdict(int)
    for frozen_offer_id, worker_id, code, count in s.execute(grouped).all():
        _add_language_count(result, int(worker_id), code, int(count or 0))
        frozen_totals[(int(frozen_offer_id), int(worker_id))] += int(count or 0)
    for final_offer_id, worker_id, raw_leads in s.execute(finals).all():
        pair = (int(final_offer_id), int(worker_id))
        missing = max(int(raw_leads or 0) - int(frozen_totals.get(pair, 0)), 0)
        if missing:
            _add_language_count(result, int(worker_id), "", missing)
    return result


def _summarize(worker_id: int, counts: dict[str, int], worker: Worker | None = None) -> dict[str, object]:
    total = sum(max(int(value or 0), 0) for value in counts.values())
    unknown = int(counts.get("", 0) or 0)
    standard = sum(
        int(count or 0) for code, count in counts.items() if is_standard_language(code)
    )
    nonstandard = sum(
        int(count or 0) for code, count in counts.items() if is_nonstandard_language(code)
    )
    known = standard + nonstandard
    share_bp = ((nonstandard * 10000) + (known // 2)) // known if known else 0
    unknown_share_bp = ((unknown * 10000) + (total // 2)) // total if total else 0
    sample_ready = (
        int(known) >= int(CFG.TRAFFIC_QUALITY_MIN_KNOWN)
        and int(nonstandard) >= int(CFG.TRAFFIC_QUALITY_MIN_NONSTANDARD)
    )
    unknown_sample_ready = (
        int(total) >= int(CFG.TRAFFIC_QUALITY_MIN_TOTAL)
        and int(unknown) >= int(CFG.TRAFFIC_QUALITY_MIN_UNKNOWN)
    )
    unknown_alert_ready = (
        unknown_sample_ready
        and int(unknown_share_bp)
        >= int(CFG.TRAFFIC_QUALITY_UNKNOWN_ALERT_PERCENT) * 100
    )
    breakdown = sorted(
        (
            {"code": code, "label": language_label(code), "count": int(count)}
            for code, count in counts.items()
            if code and int(count or 0) > 0
        ),
        key=lambda item: (-int(item["count"]), str(item["code"])),
    )
    return {
        "worker_id": int(worker_id),
        "worker": worker,
        "total": int(total),
        "known": int(known),
        "standard": int(standard),
        "nonstandard": int(nonstandard),
        "unknown": int(unknown),
        "share_bp": int(share_bp),
        "unknown_share_bp": int(unknown_share_bp),
        "sample_ready": bool(sample_ready),
        "unknown_sample_ready": bool(unknown_sample_ready),
        "unknown_alert_ready": bool(unknown_alert_ready),
        "quality_sample_ready": bool(sample_ready or unknown_sample_ready),
        "quality_risk_bp": max(
            int(share_bp) if sample_ready else 0,
            int(unknown_share_bp) if unknown_sample_ready else 0,
        ),
        "breakdown": breakdown,
    }


def _attach_workers_and_sort(s, counts: dict[int, dict[str, int]]) -> list[dict[str, object]]:
    worker_ids = sorted(int(worker_id) for worker_id in counts)
    workers = {
        int(worker.id): worker
        for worker in (
            s.scalars(select(Worker).where(Worker.id.in_(worker_ids))).all()
            if worker_ids else []
        )
    }
    rows = [_summarize(worker_id, counts[worker_id], workers.get(worker_id)) for worker_id in worker_ids]
    rows.sort(
        key=lambda row: (
            -int(bool(row["quality_sample_ready"])),
            -int(row["quality_risk_bp"]),
            -int(bool(row["sample_ready"])),
            -int(row["share_bp"]),
            -int(row["nonstandard"]),
            -int(row["unknown_share_bp"]),
            -int(row["unknown"]),
            -int(row["known"]),
            int(row["worker_id"]),
        )
    )
    return rows


def get_offer_language_quality(s, offer_id: int) -> dict[str, object]:
    """Exact effective language composition for one open or frozen offer."""
    offer = s.get(Offer, int(offer_id))
    if not offer:
        return {"offer": None, "rows": [], "totals": _summarize(0, {})}
    # Freeze/live selection is pair-scoped, not offer-scoped. A legacy closed
    # offer may contain a final row for worker A while worker B still has only
    # live Lead rows; switching the whole offer to finals would hide B.
    counts = _final_language_counts(s, offer_id=int(offer_id))
    final_pair_exists = exists(select(literal(1)).where(
        OfferWorkerFinal.offer_id == Lead.offer_id,
        OfferWorkerFinal.worker_id == Lead.worker_id,
    ))
    live_query = (
        select(Lead.worker_id, Lead.language_code, func.count(Lead.id))
        .where(Lead.offer_id == int(offer_id))
        .where(~final_pair_exists)
        .group_by(Lead.worker_id, Lead.language_code)
    )
    for worker_id, code, count in s.execute(live_query).all():
        _add_language_count(counts, int(worker_id), code, int(count or 0))
    rows = _attach_workers_and_sort(s, counts)
    total_counts: dict[str, int] = defaultdict(int)
    for language_counts in counts.values():
        for code, count in language_counts.items():
            total_counts[code] += int(count or 0)
    return {
        "offer": offer,
        "rows": rows,
        "totals": _summarize(0, total_counts),
    }


def get_global_language_quality(
    s,
    *,
    exclude_worker_tg_ids: Iterable[int] | None = None,
) -> dict[str, object]:
    """Exact all-offer ranking without double-counting frozen/live attribution."""
    counts = _final_language_counts(s, exclude_queued_offers=True)
    final_pair_exists = exists(select(literal(1)).where(
        OfferWorkerFinal.offer_id == Lead.offer_id,
        OfferWorkerFinal.worker_id == Lead.worker_id,
    ))
    live_query = (
        select(Lead.worker_id, Lead.language_code, func.count(Lead.id))
        .join(Offer, Offer.id == Lead.offer_id)
        .where(~final_pair_exists)
        .where(Offer.auto_start_queued.is_(False))
        .group_by(Lead.worker_id, Lead.language_code)
    )
    for worker_id, code, count in s.execute(live_query).all():
        _add_language_count(counts, int(worker_id), code, int(count or 0))
    excluded_tg_ids = tuple(sorted({int(value) for value in (exclude_worker_tg_ids or ())}))
    if excluded_tg_ids:
        excluded_worker_ids = s.scalars(
            select(Worker.id).where(Worker.tg_id.in_(excluded_tg_ids))
        ).all()
        for worker_id in excluded_worker_ids:
            counts.pop(int(worker_id), None)
    rows = _attach_workers_and_sort(s, counts)
    total_counts: dict[str, int] = defaultdict(int)
    for language_counts in counts.values():
        for code, count in language_counts.items():
            total_counts[code] += int(count or 0)
    return {"rows": rows, "totals": _summarize(0, total_counts)}


def _group_recent_languages(s, *conditions) -> dict[str, int]:
    rows = s.execute(
        select(Lead.language_code, func.count(Lead.id))
        .where(*conditions)
        .group_by(Lead.language_code)
    ).all()
    result: dict[str, int] = defaultdict(int)
    for code, count in rows:
        result[normalize_language_code(code)] += int(count or 0)
    return result


def get_recent_nonstandard_scopes(
    s,
    *,
    now_utc: datetime | None = None,
    limit: int | None = None,
) -> list[tuple[int, int, str]]:
    """Find active links worth evaluating after a restart or quiet burst."""
    now = _utc(now_utc or datetime.now(timezone.utc))
    window_start = now - timedelta(minutes=int(CFG.TRAFFIC_QUALITY_WINDOW_MINUTES))
    cooldown_cutoff = now - timedelta(
        minutes=int(CFG.TRAFFIC_QUALITY_ALERT_COOLDOWN_MINUTES)
    )
    normalized = func.lower(func.trim(Lead.language_code))
    known = and_(Lead.language_code.is_not(None), normalized != "")
    unknown = or_(Lead.language_code.is_(None), normalized == "")
    standard = or_(
        normalized == "ru",
        normalized.like("ru-%"),
        normalized == "uk",
        normalized.like("uk-%"),
    )
    nonstandard_count = func.sum(case((and_(known, ~standard), 1), else_=0))
    unknown_count = func.sum(case((unknown, 1), else_=0))
    total_count = func.count(Lead.id)
    query = (
        select(Lead.offer_id, Lead.worker_id, Lead.invited_by_link)
        .join(Offer, Offer.id == Lead.offer_id)
        .outerjoin(
            TrafficQualityAlert,
            and_(
                TrafficQualityAlert.offer_id == Lead.offer_id,
                TrafficQualityAlert.worker_id == Lead.worker_id,
                TrafficQualityAlert.invite_link == Lead.invited_by_link,
            ),
        )
        .where(
            Offer.is_open.is_(True),
            # The managed UI demo dataset deliberately contains strong
            # language anomalies.  Keep them fully visible in analytics but
            # never turn synthetic rows into real administrator pushes.
            or_(
                Offer.create_token.is_(None),
                ~Offer.create_token.like(f"{FULL_DEMO_OFFER_TOKEN_PREFIX}%"),
            ),
            Lead.created_at >= window_start,
            Lead.created_at <= now,
            or_(
                TrafficQualityAlert.id.is_(None),
                TrafficQualityAlert.last_sent_at <= cooldown_cutoff,
            ),
        )
        .group_by(Lead.offer_id, Lead.worker_id, Lead.invited_by_link)
        .having(or_(
            nonstandard_count >= int(CFG.TRAFFIC_QUALITY_MIN_NONSTANDARD),
            and_(
                total_count >= int(CFG.TRAFFIC_QUALITY_MIN_TOTAL),
                unknown_count >= int(CFG.TRAFFIC_QUALITY_MIN_UNKNOWN),
            ),
        ))
        .order_by((nonstandard_count + unknown_count).desc())
    )
    if limit is not None:
        query = query.limit(max(int(limit), 1))
    rows = s.execute(query).all()
    return [
        (int(offer_id), int(worker_id), str(invite_link or ""))
        for offer_id, worker_id, invite_link in rows
    ]


def _utc(value: datetime) -> datetime:
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def build_language_alert_candidate(
    s,
    offer_id: int,
    worker_id: int,
    invite_link: str,
    *,
    now_utc: datetime | None = None,
) -> dict[str, object] | None:
    """Return a conservative alert candidate or None, honoring durable cooldown."""
    now = _utc(now_utc or datetime.now(timezone.utc))
    window_start = now - timedelta(minutes=int(CFG.TRAFFIC_QUALITY_WINDOW_MINUTES))
    normalized_link = str(invite_link or "").strip()
    own_counts = _group_recent_languages(
        s,
        Lead.offer_id == int(offer_id),
        Lead.worker_id == int(worker_id),
        Lead.invited_by_link == normalized_link,
        Lead.created_at >= window_start,
        Lead.created_at <= now,
    )
    own = _summarize(int(worker_id), own_counts, s.get(Worker, int(worker_id)))
    total = int(own["total"])
    known = int(own["known"])
    nonstandard = int(own["nonstandard"])
    unknown = int(own["unknown"])
    nonstandard_minimum = (
        known >= int(CFG.TRAFFIC_QUALITY_MIN_KNOWN)
        and nonstandard >= int(CFG.TRAFFIC_QUALITY_MIN_NONSTANDARD)
    )
    unknown_minimum = (
        total >= int(CFG.TRAFFIC_QUALITY_MIN_TOTAL)
        and unknown >= int(CFG.TRAFFIC_QUALITY_MIN_UNKNOWN)
    )
    if not (nonstandard_minimum or unknown_minimum):
        return None

    peer_counts = _group_recent_languages(
        s,
        Lead.offer_id == int(offer_id),
        Lead.worker_id != int(worker_id),
        Lead.created_at >= window_start,
        Lead.created_at <= now,
    )
    peer = _summarize(0, peer_counts)
    nonstandard_share_bp = int(own["share_bp"])
    peer_nonstandard_share_bp = int(peer["share_bp"])
    nonstandard_absolute = (
        nonstandard_minimum
        and nonstandard_share_bp >= int(CFG.TRAFFIC_QUALITY_ALERT_PERCENT) * 100
    )
    nonstandard_comparative_floor_bp = max(
        2000,
        peer_nonstandard_share_bp + int(CFG.TRAFFIC_QUALITY_PEER_GAP_PERCENT) * 100,
    )
    nonstandard_comparative = (
        nonstandard_minimum
        and int(peer["known"]) >= int(CFG.TRAFFIC_QUALITY_MIN_KNOWN)
        and nonstandard_share_bp >= nonstandard_comparative_floor_bp
    )
    nonstandard_trigger = nonstandard_absolute or nonstandard_comparative

    unknown_share_bp = int(unknown * 10000 // total) if total else 0
    peer_total = int(peer["total"])
    peer_unknown = int(peer["unknown"])
    peer_unknown_share_bp = (
        int(peer_unknown * 10000 // peer_total) if peer_total else 0
    )
    unknown_absolute = (
        unknown_minimum
        and unknown_share_bp >= int(CFG.TRAFFIC_QUALITY_UNKNOWN_ALERT_PERCENT) * 100
    )
    unknown_comparative_floor_bp = max(
        6000,
        peer_unknown_share_bp
        + int(CFG.TRAFFIC_QUALITY_UNKNOWN_PEER_GAP_PERCENT) * 100,
    )
    unknown_comparative = (
        unknown_minimum
        and peer_total >= int(CFG.TRAFFIC_QUALITY_MIN_TOTAL)
        and unknown_share_bp >= unknown_comparative_floor_bp
    )
    unknown_trigger = unknown_absolute or unknown_comparative
    if not (nonstandard_trigger or unknown_trigger):
        return None

    # One durable cooldown is shared by both signals for the same link.  When
    # both qualify, report the stronger share and include the other counters
    # in the same notification instead of sending two alerts.
    if unknown_trigger and (
        not nonstandard_trigger or unknown_share_bp > nonstandard_share_bp
    ):
        signal_type = "unknown"
        signal_count = unknown
        signal_denominator = total
        share_bp = unknown_share_bp
        peer_share_bp = peer_unknown_share_bp
        absolute_trigger = unknown_absolute
    else:
        signal_type = "nonstandard"
        signal_count = nonstandard
        signal_denominator = known
        share_bp = nonstandard_share_bp
        peer_share_bp = peer_nonstandard_share_bp
        absolute_trigger = nonstandard_absolute

    fingerprint = hashlib.sha256(normalized_link.encode("utf-8")).hexdigest()
    alert = s.scalar(select(TrafficQualityAlert).where(
        TrafficQualityAlert.offer_id == int(offer_id),
        TrafficQualityAlert.worker_id == int(worker_id),
        TrafficQualityAlert.link_fingerprint == fingerprint,
    ))
    # This anchor identifies one alert generation.  It stays unchanged while
    # delivery to all configured administrators is being retried, even if new
    # leads arrive and the live counters change.  After a fully delivered alert
    # is recorded, ``last_sent_at`` advances and the next legitimate alert gets
    # a new generation.
    delivery_generation = (
        _utc(alert.last_sent_at).isoformat()
        if alert is not None
        else "initial"
    )
    if alert is not None:
        last_sent = _utc(alert.last_sent_at)
        cooldown_until = last_sent + timedelta(
            minutes=int(CFG.TRAFFIC_QUALITY_ALERT_COOLDOWN_MINUTES)
        )
        escalation_allowed_at = last_sent + timedelta(
            minutes=int(CFG.TRAFFIC_QUALITY_ESCALATION_MIN_MINUTES)
        )
        last_signal_type = str(
            getattr(alert, "last_signal_type", "nonstandard") or "nonstandard"
        )
        last_share_bp = int(alert.last_share_bp or 0)
        last_signal_count = int(alert.last_nonstandard_count or 0)
        same_signal = last_signal_type == signal_type
        share_escalation = same_signal and share_bp >= last_share_bp + 1000
        volume_escalation = (
            same_signal
            and signal_count >= max(last_signal_count * 2, last_signal_count + 10)
            and share_bp >= last_share_bp + 200
        )
        materially_worse = (
            now >= escalation_allowed_at
            and (share_escalation or volume_escalation)
        )
        if now < cooldown_until and not materially_worse:
            return None

    offer = s.get(Offer, int(offer_id))
    link_row = s.scalar(
        select(WorkerOfferLink)
        .where(
            WorkerOfferLink.offer_id == int(offer_id),
            WorkerOfferLink.worker_id == int(worker_id),
            WorkerOfferLink.invite_link == normalized_link,
        )
        .limit(1)
    )
    return {
        "offer_id": int(offer_id),
        "worker_id": int(worker_id),
        "invite_link": normalized_link,
        "link_fingerprint": fingerprint,
        "offer": offer,
        "worker": own["worker"],
        "link_name": str(getattr(link_row, "link_name", "") or ""),
        "total": total,
        "known": known,
        "nonstandard": nonstandard,
        "unknown": unknown,
        "nonstandard_share_bp": nonstandard_share_bp,
        "unknown_share_bp": unknown_share_bp,
        "signal_type": signal_type,
        "delivery_generation": delivery_generation,
        "signal_count": signal_count,
        "signal_denominator": signal_denominator,
        "share_bp": share_bp,
        "peer_known": int(peer["known"]),
        "peer_total": peer_total,
        "peer_unknown": peer_unknown,
        "peer_nonstandard_share_bp": peer_nonstandard_share_bp,
        "peer_unknown_share_bp": peer_unknown_share_bp,
        "peer_share_bp": peer_share_bp,
        "breakdown": [
            item for item in own["breakdown"] if is_nonstandard_language(item["code"])
        ],
        "window_start": window_start,
        "window_end": now,
        "trigger": "absolute" if absolute_trigger else "comparative",
    }


def record_language_alert_sent(s, candidate: dict[str, object]) -> None:
    """Persist delivery state only after the administrator notification call."""
    alert = s.scalar(select(TrafficQualityAlert).where(
        TrafficQualityAlert.offer_id == int(candidate["offer_id"]),
        TrafficQualityAlert.worker_id == int(candidate["worker_id"]),
        TrafficQualityAlert.link_fingerprint == str(candidate["link_fingerprint"]),
    ))
    sent_at = _utc(candidate.get("window_end") or datetime.now(timezone.utc))
    if alert is None:
        alert = TrafficQualityAlert(
            offer_id=int(candidate["offer_id"]),
            worker_id=int(candidate["worker_id"]),
            link_fingerprint=str(candidate["link_fingerprint"]),
            invite_link=str(candidate.get("invite_link") or ""),
            last_sent_at=sent_at,
        )
    alert.invite_link = str(candidate.get("invite_link") or "")
    alert.last_signal_type = str(candidate.get("signal_type") or "nonstandard")
    alert.last_known_count = int(candidate.get("signal_denominator") or 0)
    alert.last_nonstandard_count = int(candidate.get("signal_count") or 0)
    alert.last_share_bp = int(candidate.get("share_bp") or 0)
    alert.last_sent_at = sent_at
    s.add(alert)
    s.commit()
