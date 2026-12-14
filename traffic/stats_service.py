from __future__ import annotations

from collections import defaultdict
from bisect import bisect_left
from datetime import datetime, timedelta, timezone
from typing import Callable, Iterable

from sqlalchemy import BigInteger, and_, case, cast, exists, func, literal, or_, select, union_all

from db import (
    FinancialAdjustment,
    Lead,
    MembershipEpisode,
    Offer,
    OfferWorkerFinal,
    OfferWorkerFinalLead,
    OfferWorkerLinkLeadOverride,
    OfferWorkerLinkLeadProjection,
    OfferWorkerLinkLeadSource,
    OfferWorkerRateOverride,
    Payment,
    SubscriberCountCorrection,
    SubscriberFinalDiscrepancy,
    SubscriberParticipation,
    SubscriberProjectFinal,
    SubscriberProjectFinalLine,
    Worker,
    WorkerOfferLink,
)
from utils import get_ukraine_tz

# These rows are technical settlement entries.  They are required by payable
# balance calculations in app.py, but including them in earnings analytics
# would count the same administrator deduction twice.
WORKER_EXCLUDED_ADJUSTMENT_KINDS: set[str] = {
    "admin_deduction_offset",
    "admin_deduction_settled",
}


def _to_utc_aware(dt_value: datetime | None) -> datetime | None:
    if dt_value is None:
        return None
    if dt_value.tzinfo is None:
        return dt_value.replace(tzinfo=timezone.utc)
    return dt_value.astimezone(timezone.utc)


def _calendar_window_start_utc(now_utc: datetime, tz, days_inclusive: int) -> datetime:
    local_today_start = now_utc.astimezone(tz).replace(hour=0, minute=0, second=0, microsecond=0)
    return (local_today_start - timedelta(days=max(int(days_inclusive), 1) - 1)).astimezone(timezone.utc)


def _shift_year_month(year: int, month: int, delta_months: int) -> tuple[int, int]:
    absolute_month = (int(year) * 12) + (int(month) - 1) + int(delta_months)
    new_year = absolute_month // 12
    new_month = (absolute_month % 12) + 1
    return int(new_year), int(new_month)


def _calendar_month_bounds_local(reference_dt: datetime, tz, offset_months: int = 0) -> tuple[datetime, datetime]:
    local_ref = reference_dt.astimezone(tz)
    year, month = _shift_year_month(local_ref.year, local_ref.month, offset_months)
    start_local = datetime(year, month, 1, tzinfo=tz)
    next_year, next_month = _shift_year_month(year, month, 1)
    end_local = datetime(next_year, next_month, 1, tzinfo=tz)
    return start_local, end_local


def _calendar_month_window_utc(reference_dt: datetime, tz, offset_months: int = 0) -> tuple[datetime, datetime]:
    start_local, end_local = _calendar_month_bounds_local(reference_dt, tz, offset_months=offset_months)
    return start_local.astimezone(timezone.utc), end_local.astimezone(timezone.utc)


def _iter_recent_day_windows(now_utc: datetime, tz, days: int = 7):
    local_today_start = now_utc.astimezone(tz).replace(hour=0, minute=0, second=0, microsecond=0)
    for day_offset in range(max(int(days), 0)):
        day_local = local_today_start - timedelta(days=day_offset)
        next_day_local = day_local + timedelta(days=1)
        yield day_offset, day_local, day_local.astimezone(timezone.utc), next_day_local.astimezone(timezone.utc)


def _normalize_offer_ids(offer_ids: list[int] | tuple[int, ...] | set[int] | None) -> list[int]:
    if not offer_ids:
        return []
    result: list[int] = []
    seen: set[int] = set()
    for raw in offer_ids:
        if raw is None:
            continue
        offer_id = int(raw)
        if offer_id <= 0 or offer_id in seen:
            continue
        seen.add(offer_id)
        result.append(offer_id)
    return result


def _load_post_stop_rate_overrides(
    s,
    *,
    offer_ids: list[int] | tuple[int, ...] | set[int] | None = None,
    worker_id: int | None = None,
) -> dict[tuple[int, int], int]:
    """Return final rate corrections keyed by ``(offer_id, worker_id)``.

    A correction takes precedence over the rate saved on individual leads so
    it also covers synthetic leads used to fill a frozen post-stop total.
    """
    query = select(
        OfferWorkerRateOverride.offer_id,
        OfferWorkerRateOverride.worker_id,
        OfferWorkerRateOverride.rate_uah,
    )
    requested_ids = _normalize_offer_ids(offer_ids)
    if requested_ids:
        query = query.where(OfferWorkerRateOverride.offer_id.in_(requested_ids))
    if worker_id is not None:
        query = query.where(OfferWorkerRateOverride.worker_id == int(worker_id))
    return {
        (int(offer_id), int(worker_id_raw)): max(int(rate_uah or 0), 0)
        for offer_id, worker_id_raw, rate_uah in s.execute(query).all()
        if offer_id is not None and worker_id_raw is not None
    }


def _pair_sort_key(item: dict[str, object]) -> tuple[datetime, int]:
    return item["ts"], int(item.get("lead_id") or 0)


def _build_finalized_pair_rows(
    pair_rows: list[dict[str, object]],
    *,
    final_limit: int,
) -> list[dict[str, object]]:
    if final_limit <= 0 or not pair_rows:
        return []
    return sorted(pair_rows, key=_pair_sort_key)[:max(int(final_limit), 0)]


def _pair_synthetic_ts(ofr, final_created_at: datetime | None) -> datetime:
    return (
        final_created_at
        or _to_utc_aware(getattr(ofr, "stop_at", None))
        or _to_utc_aware(getattr(ofr, "start_at", None))
        or datetime.now(timezone.utc)
    )


def _build_effective_lead_events(
    *,
    pair_rows: dict[tuple[int, int], list[dict[str, object]]],
    frozen_rows_by_pair: dict[tuple[int, int], list[dict[str, object]]] | None,
    offers_by_id: dict[int, object],
    final_leads_by_pair: dict[tuple[int, int], int],
    final_created_by_pair: dict[tuple[int, int], datetime | None],
    event_factory: Callable[[dict[str, object], object, bool], dict[str, object]],
    synthetic_factory: Callable[[datetime, int, int, object], dict[str, object]],
) -> list[dict[str, object]]:
    lead_events: list[dict[str, object]] = []
    frozen_rows_by_pair = frozen_rows_by_pair or {}
    all_keys = sorted(
        set(pair_rows.keys()) | set(final_leads_by_pair.keys()) | set(frozen_rows_by_pair.keys())
    )

    for key in all_keys:
        offer_id, worker_id = int(key[0]), int(key[1])
        ofr = offers_by_id.get(offer_id)
        if not ofr:
            continue

        raw_rows = sorted(list(pair_rows.get(key) or []), key=_pair_sort_key)
        final_limit = final_leads_by_pair.get(key)

        if final_limit is None:
            for row in raw_rows:
                lead_events.append(event_factory(row, ofr, True))
            continue

        frozen_rows = sorted(list(frozen_rows_by_pair.get(key) or []), key=_pair_sort_key)
        # A complete immutable snapshot is the source of truth for a closed
        # offer. The live Lead row may later move to a newer offer in the same
        # Telegram channel, so it must never replace this historical row.
        if len(frozen_rows) == max(int(final_limit or 0), 0):
            for row in frozen_rows:
                lead_events.append(event_factory(row, ofr, False))
            continue

        selected_rows = _build_finalized_pair_rows(
            raw_rows,
            final_limit=int(final_limit or 0),
        )
        for row in selected_rows:
            lead_events.append(event_factory(row, ofr, False))

        selected_count = len(selected_rows)
        target_count = max(int(final_limit or 0), 0)
        if selected_count < target_count:
            synthetic_ts = _pair_synthetic_ts(ofr, final_created_by_pair.get(key))
            for _ in range(target_count - selected_count):
                lead_events.append(synthetic_factory(synthetic_ts, offer_id, worker_id, ofr))

    lead_events.sort(key=lambda item: (item["ts"], int(item["offer_id"]), int(item["worker_id"])))
    return lead_events


def _reconcile_synthetic_final_amounts(
    lead_events: list[dict[str, object]],
    *,
    final_amounts: dict[tuple[int, int], int],
    overrides: dict[tuple[int, int], int],
    amount_key: str,
) -> None:
    """Make synthetic legacy rows add up to the immutable financial total.

    Legacy finalizations may know the exact aggregate payment but not each
    lead's historical rate.  Their event dates remain approximate, yet totals
    shown in worker statistics must equal payouts and balances.
    """
    events_by_pair: dict[tuple[int, int], list[dict[str, object]]] = defaultdict(list)
    for event in lead_events:
        key = (int(event.get("offer_id") or 0), int(event.get("worker_id") or 0))
        if key[0] > 0 and key[1] > 0:
            events_by_pair[key].append(event)

    for key, final_amount in final_amounts.items():
        if final_amount <= 0 or key in overrides:
            continue
        pair_events = events_by_pair.get(key, [])
        synthetic_events = [event for event in pair_events if bool(event.get("synthetic"))]
        if not synthetic_events:
            continue
        known_amount = sum(
            int(event.get(amount_key) or 0)
            for event in pair_events
            if not bool(event.get("synthetic"))
        )
        remaining = int(final_amount) - known_amount
        base, remainder = divmod(remaining, len(synthetic_events))
        for index, event in enumerate(synthetic_events):
            event[amount_key] = int(base + (1 if index < remainder else 0))
            event["reconciled"] = True


def _load_frozen_lead_rows(
    s,
    *,
    worker_id: int | None = None,
    post_stop_rate_overrides: dict[tuple[int, int], int] | None = None,
) -> dict[tuple[int, int], list[dict[str, object]]]:
    """Load immutable closed-offer lead rows for the effective ledger."""
    query = select(
        OfferWorkerFinalLead.offer_id,
        OfferWorkerFinalLead.worker_id,
        OfferWorkerFinalLead.created_at,
        OfferWorkerFinalLead.source_lead_id,
        OfferWorkerFinalLead.invited_by_link,
        OfferWorkerFinalLead.worker_price_uah,
    )
    if worker_id is not None:
        query = query.where(OfferWorkerFinalLead.worker_id == int(worker_id))
    query = query.order_by(
        OfferWorkerFinalLead.offer_id.asc(),
        OfferWorkerFinalLead.worker_id.asc(),
        OfferWorkerFinalLead.created_at.asc(),
        OfferWorkerFinalLead.id.asc(),
    )
    overrides = post_stop_rate_overrides or {}
    result: dict[tuple[int, int], list[dict[str, object]]] = defaultdict(list)
    for offer_id_raw, worker_id_raw, created_at, source_lead_id, invited_by_link, worker_price_uah in s.execute(query).all():
        offer_id = int(offer_id_raw or 0)
        row_worker_id = int(worker_id_raw or 0)
        created_at_utc = _to_utc_aware(created_at)
        if offer_id <= 0 or row_worker_id <= 0 or created_at_utc is None:
            continue
        result[(offer_id, row_worker_id)].append({
            "ts": created_at_utc,
            "offer_id": offer_id,
            "worker_id": row_worker_id,
            "lead_id": int(source_lead_id or 0),
            "invited_by_link": str(invited_by_link or "").strip(),
            "worker_price_cents": int(
                overrides.get((offer_id, row_worker_id), int(worker_price_uah or 0))
            ),
        })
    return result


def _apply_link_correction_projection_to_events(
    s,
    lead_events: list[dict[str, object]],
    *,
    amount_key: str,
    worker_id: int | None = None,
) -> tuple[list[dict[str, object]], list[dict[str, object]]]:
    """Replace corrected frozen URLs with their aggregate time projection."""
    source_query = select(
        OfferWorkerLinkLeadSource.offer_id,
        OfferWorkerLinkLeadSource.worker_id,
        OfferWorkerLinkLeadSource.source_url,
    )
    if worker_id is not None:
        source_query = source_query.where(
            OfferWorkerLinkLeadSource.worker_id == int(worker_id)
        )
    corrected_sources = {
        (int(offer_id), int(row_worker_id), str(source_url or ""))
        for offer_id, row_worker_id, source_url in s.execute(source_query).all()
    }
    filtered = [
        event for event in lead_events
        if (
            int(event.get("offer_id") or 0),
            int(event.get("worker_id") or 0),
            str(event.get("invited_by_link") or ""),
        ) not in corrected_sources
    ]

    pair_rates = _load_post_stop_rate_overrides(s, worker_id=worker_id)
    projection_query = (
        select(
            OfferWorkerLinkLeadProjection.offer_id,
            OfferWorkerLinkLeadProjection.worker_id,
            OfferWorkerLinkLeadProjection.event_at,
            OfferWorkerLinkLeadProjection.accepted_count,
            OfferWorkerLinkLeadOverride.intrinsic_rate_cents,
            OfferWorkerLinkLeadOverride.baseline_first_at,
            OfferWorkerLinkLeadOverride.baseline_last_at,
            OfferWorkerLinkLeadOverride.baseline_count,
            OfferWorkerLinkLeadOverride.accepted_count.label("total_accepted_count"),
            OfferWorkerLinkLeadOverride.id,
        )
        .join(
            OfferWorkerLinkLeadOverride,
            OfferWorkerLinkLeadOverride.id == OfferWorkerLinkLeadProjection.override_id,
        )
        .where(OfferWorkerLinkLeadProjection.baseline_count > 0)
        .order_by(
            OfferWorkerLinkLeadProjection.event_at.asc(),
            OfferWorkerLinkLeadProjection.id.asc(),
        )
    )
    if worker_id is not None:
        projection_query = projection_query.where(
            OfferWorkerLinkLeadProjection.worker_id == int(worker_id)
        )
    ranges_by_override: dict[int, dict[str, object]] = {}
    for (
        offer_id, row_worker_id, event_at, event_count, intrinsic_rate,
        first_at, last_at, baseline_count, total_accepted_count, override_id,
    ) in s.execute(projection_query).all():
        pair = (int(offer_id), int(row_worker_id))
        rate = pair_rates.get(pair)
        if rate is None:
            rate = max(int(intrinsic_rate or 0), 0)
        count = max(int(event_count or 0), 0)
        if count > 0:
            filtered.append({
                "ts": _to_utc_aware(event_at),
                "offer_id": pair[0],
                "worker_id": pair[1],
                amount_key: count * int(rate),
                "event_count": count,
                "provisional": False,
                "synthetic": False,
                "manual_correction": True,
            })
        correction_range = ranges_by_override.setdefault(int(override_id), {
            "offer_id": pair[0],
            "worker_id": pair[1],
            "first_at": _to_utc_aware(first_at),
            "last_at": _to_utc_aware(last_at),
            "baseline_count": max(int(baseline_count or 0), 0),
            "accepted_count": max(int(total_accepted_count or 0), 0),
            "source_times": [],
        })
        correction_range["source_times"].append(_to_utc_aware(event_at))
    filtered.sort(key=lambda item: (
        item.get("ts") or datetime.min.replace(tzinfo=timezone.utc),
        int(item.get("offer_id") or 0),
        int(item.get("worker_id") or 0),
    ))
    return filtered, list(ranges_by_override.values())


def _correction_range_is_approximate(item, start_utc, end_utc) -> bool:
    baseline = int(item.get("baseline_count") or 0)
    accepted = int(item.get("accepted_count") or 0)
    if accepted <= 0 or accepted >= baseline:
        return False
    first_at = _to_utc_aware(item.get("first_at"))
    last_at = _to_utc_aware(item.get("last_at"))
    if first_at is None or last_at is None:
        return False
    if ((start_utc is None or start_utc <= first_at)
            and (end_utc is None or end_utc > last_at)):
        return False
    source_times = item.get("source_times")
    if source_times is not None:
        # Match SQL's source-group existence check, including groups allocated
        # zero. An empty gap between two source days has no uncertainty.
        index = bisect_left(source_times, start_utc) if start_utc is not None else 0
        return index < len(source_times) and (end_utc is None or source_times[index] < end_utc)
    return ((end_utc is None or first_at < end_utc)
            and (start_utc is None or last_at >= start_utc))


def get_raw_leads_by_pair(
    s,
    *,
    worker_id: int | None = None,
    offer_id: int | None = None,
    offer_ids: list[int] | tuple[int, ...] | set[int] | None = None,
) -> dict[tuple[int, int], int]:
    q = select(Lead.worker_id, Lead.offer_id, func.count(Lead.id)).group_by(Lead.worker_id, Lead.offer_id)
    if worker_id is not None:
        q = q.where(Lead.worker_id == int(worker_id))
    if offer_id is not None:
        q = q.where(Lead.offer_id == int(offer_id))
    else:
        normalized_offer_ids = _normalize_offer_ids(offer_ids)
        if normalized_offer_ids:
            q = q.where(Lead.offer_id.in_(normalized_offer_ids))
    rows = s.execute(q).all()
    return {
        (int(row.worker_id), int(row.offer_id)): int(row[2] or 0)
        for row in rows
        if row.worker_id is not None and row.offer_id is not None
    }


def get_effective_leads_by_pair(
    s,
    *,
    worker_id: int | None = None,
    offer_id: int | None = None,
    offer_ids: list[int] | tuple[int, ...] | set[int] | None = None,
) -> dict[tuple[int, int], int]:
    result = get_raw_leads_by_pair(s, worker_id=worker_id, offer_id=offer_id, offer_ids=offer_ids)

    q = select(OfferWorkerFinal.worker_id, OfferWorkerFinal.offer_id, OfferWorkerFinal.raw_leads)
    if worker_id is not None:
        q = q.where(OfferWorkerFinal.worker_id == int(worker_id))
    if offer_id is not None:
        q = q.where(OfferWorkerFinal.offer_id == int(offer_id))
    else:
        normalized_offer_ids = _normalize_offer_ids(offer_ids)
        if normalized_offer_ids:
            q = q.where(OfferWorkerFinal.offer_id.in_(normalized_offer_ids))

    for row in s.execute(q).all():
        if row.worker_id is None or row.offer_id is None:
            continue
        result[(int(row.worker_id), int(row.offer_id))] = max(int(row[2] or 0), 0)

    correction_query = select(
        OfferWorkerLinkLeadOverride.worker_id,
        OfferWorkerLinkLeadOverride.offer_id,
        func.coalesce(func.sum(
            OfferWorkerLinkLeadOverride.baseline_count
            - OfferWorkerLinkLeadOverride.accepted_count
        ), 0),
    ).group_by(
        OfferWorkerLinkLeadOverride.worker_id,
        OfferWorkerLinkLeadOverride.offer_id,
    )
    if worker_id is not None:
        correction_query = correction_query.where(
            OfferWorkerLinkLeadOverride.worker_id == int(worker_id)
        )
    if offer_id is not None:
        correction_query = correction_query.where(
            OfferWorkerLinkLeadOverride.offer_id == int(offer_id)
        )
    else:
        normalized_offer_ids = _normalize_offer_ids(offer_ids)
        if normalized_offer_ids:
            correction_query = correction_query.where(
                OfferWorkerLinkLeadOverride.offer_id.in_(normalized_offer_ids)
            )
    for correction_worker_id, correction_offer_id, excluded_count in s.execute(correction_query).all():
        key = (int(correction_worker_id), int(correction_offer_id))
        # A correction is only created for a complete final snapshot.  Keep a
        # defensive clamp so damaged legacy data can never produce negatives.
        result[key] = max(int(result.get(key, 0)) - int(excluded_count or 0), 0)
    return result


def get_worker_raw_leads_by_offer(
    s,
    worker_id: int,
    offer_ids: list[int] | tuple[int, ...] | set[int] | None = None,
) -> dict[int, int]:
    result: dict[int, int] = {}
    for (row_worker_id, row_offer_id), count in get_raw_leads_by_pair(s, worker_id=worker_id, offer_ids=offer_ids).items():
        if int(row_worker_id) != int(worker_id):
            continue
        result[int(row_offer_id)] = int(count or 0)
    return result


def get_worker_effective_leads_by_offer(
    s,
    worker_id: int,
    offer_ids: list[int] | tuple[int, ...] | set[int] | None = None,
) -> dict[int, int]:
    result: dict[int, int] = {}
    for (row_worker_id, row_offer_id), count in get_effective_leads_by_pair(s, worker_id=worker_id, offer_ids=offer_ids).items():
        if int(row_worker_id) != int(worker_id):
            continue
        result[int(row_offer_id)] = int(count or 0)
    return result


def get_effective_worker_leads(s, offer_id: int, worker_id: int) -> int:
    return int(get_effective_leads_by_pair(s, worker_id=worker_id, offer_id=offer_id).get((int(worker_id), int(offer_id)), 0) or 0)


def get_effective_offer_total_leads(s, offer_id: int) -> int:
    return int(sum(get_effective_leads_by_pair(s, offer_id=offer_id).values()))


def get_worker_effective_total_leads(s, worker_id: int) -> int:
    return int(sum(get_worker_effective_leads_by_offer(s, worker_id).values()))


def get_worker_adjustments_cents(s, worker_id: int) -> int:
    value = s.scalar(
        select(func.coalesce(func.sum(FinancialAdjustment.amount_uah), 0))
        .where(FinancialAdjustment.worker_id == int(worker_id))
        .where(~FinancialAdjustment.kind.in_(tuple(WORKER_EXCLUDED_ADJUSTMENT_KINDS)))
    ) or 0
    return int(value)


def get_worker_profile_snapshot(
    s,
    worker_id: int,
    *,
    balance_resolver: Callable[[object, int], int] | None = None,
) -> dict[str, object]:
    raw_by_offer = get_worker_raw_leads_by_offer(s, int(worker_id))
    effective_by_offer = get_worker_effective_leads_by_offer(s, int(worker_id))
    offer_ids = sorted({*raw_by_offer.keys(), *effective_by_offer.keys()})

    for offer_id in effective_by_offer:
        raw_by_offer.setdefault(int(offer_id), 0)
    for offer_id in raw_by_offer:
        effective_by_offer.setdefault(int(offer_id), int(raw_by_offer[offer_id] or 0))

    pricing_by_offer = get_worker_effective_pricing_by_offer(s, int(worker_id), offer_ids=offer_ids)
    earned_by_leads_cents = sum(
        int(pricing_by_offer.get(int(offer_id), {}).get("amount_cents") or 0)
        for offer_id in effective_by_offer
    )
    adjustments_cents = get_worker_adjustments_cents(s, int(worker_id))
    payable_balance_cents = int(balance_resolver(s, int(worker_id)) if balance_resolver else 0)

    return {
        "worker_id": int(worker_id),
        "raw_leads_by_offer": {int(k): int(v or 0) for k, v in raw_by_offer.items()},
        "effective_leads_by_offer": {int(k): int(v or 0) for k, v in effective_by_offer.items()},
        "raw_total_leads": int(sum(int(v or 0) for v in raw_by_offer.values())),
        "effective_total_leads": int(sum(int(v or 0) for v in effective_by_offer.values())),
        "best_project_raw_leads": int(max((int(v or 0) for v in raw_by_offer.values()), default=0)),
        "best_project_effective_leads": int(max((int(v or 0) for v in effective_by_offer.values()), default=0)),
        "earned_by_leads_cents": int(earned_by_leads_cents),
        "adjustments_cents": int(adjustments_cents),
        "total_earned_cents": int(earned_by_leads_cents + adjustments_cents),
        "payable_balance_cents": int(payable_balance_cents),
    }


def build_worker_offer_stats_rows(s, worker_id: int, *, customer_rates: bool = False) -> list[dict[str, object]]:
    """Return one exact all-time statistics row for every worker offer.

    The lead count and lead money come from the same frozen/live pricing ledger
    used by worker statistics and payouts.  Offers where the worker only took a
    link are retained with zero values, so an active project does not disappear
    from the table before its first request.
    """
    worker_id = int(worker_id)
    pricing_by_offer = get_worker_effective_pricing_by_offer(s, worker_id)
    # Local import avoids the module-level cycle: the typed facade itself
    # delegates join-request pricing back to this module.
    from billable_units_service import get_worker_billable_pricing_by_offer
    typed_pricing_by_offer = get_worker_billable_pricing_by_offer(s, worker_id)
    offer_ids = {int(offer_id) for offer_id in pricing_by_offer}
    offer_ids.update(int(offer_id) for offer_id in typed_pricing_by_offer)
    offer_ids.update(
        int(offer_id)
        for offer_id in s.scalars(
            select(WorkerOfferLink.offer_id)
            .where(WorkerOfferLink.worker_id == worker_id)
            .distinct()
        ).all()
        if offer_id is not None
    )

    adjustment_rows = s.execute(
        select(
            FinancialAdjustment.offer_id,
            func.coalesce(func.sum(FinancialAdjustment.amount_uah), 0),
        )
        .where(
            FinancialAdjustment.worker_id == worker_id,
            FinancialAdjustment.offer_id.is_not(None),
            ~FinancialAdjustment.kind.in_(tuple(WORKER_EXCLUDED_ADJUSTMENT_KINDS)),
        )
        .group_by(FinancialAdjustment.offer_id)
    ).all()
    adjustments_by_offer = {
        int(offer_id): int(amount or 0)
        for offer_id, amount in adjustment_rows
        if offer_id is not None
    }
    offer_ids.update(adjustments_by_offer)
    if not offer_ids:
        return []

    offers_by_id = {
        int(offer.id): offer
        for offer in s.scalars(select(Offer).where(Offer.id.in_(offer_ids))).all()
    }
    rows: list[dict[str, object]] = []
    for offer_id in offer_ids:
        offer = offers_by_id.get(int(offer_id))
        if offer is None:
            continue
        pricing = dict(pricing_by_offer.get(int(offer_id)) or {})
        typed_pricing = dict(typed_pricing_by_offer.get(int(offer_id)) or {})
        lead_count = max(int(pricing.get("leads") or 0), 0)
        lead_earned_cents = int(pricing.get("amount_cents") or 0)
        is_subscriber = str(getattr(offer, "billing_basis", "") or "") == "subscriber"
        subscriber_count = (
            max(int(typed_pricing.get("quantity") or 0), 0) if is_subscriber else 0
        )
        subscriber_earned_cents = (
            max(int(typed_pricing.get("amount_cents") or 0), 0) if is_subscriber else 0
        )
        adjustment_cents = int(adjustments_by_offer.get(int(offer_id), 0) or 0)
        if customer_rates:
            rate = int(offer.customer_rate_cents or 0)
            lead_earned_cents = 0 if is_subscriber else lead_count * rate
            provisional_subscriber_count = subscriber_count if is_subscriber and offer.is_open else 0
            if is_subscriber and (offer.is_open or offer.auto_start_queued
                    or offer.finalization_status != "ready" or not typed_pricing.get("is_final")
                    or typed_pricing.get("blocking_reasons")):
                subscriber_count = 0
            subscriber_earned_cents = subscriber_count * rate
            adjustment_cents = 0
        rows.append({
            "offer_id": int(offer_id),
            "owner_unpriced": bool(customer_rates and offer.customer_rate_cents is None
                                    and ((lead_count if not is_subscriber else 0) or subscriber_count)),
            "owner_pricing": customer_rates,
            "provisional_subscriber_count": provisional_subscriber_count if customer_rates else 0,
            "offer_title": str(getattr(offer, "title", None) or f"Оффер #{offer_id}"),
            "is_open": bool(getattr(offer, "is_open", False)),
            "lead_count": lead_count,
            "lead_earned_cents": lead_earned_cents,
            "subscriber_count": subscriber_count,
            "subscriber_earned_cents": subscriber_earned_cents,
            "adjustment_cents": adjustment_cents,
            "total_earned_cents": int(
                lead_earned_cents + subscriber_earned_cents + adjustment_cents
            ),
        })
    rows.sort(key=lambda row: (not bool(row["is_open"]), -int(row["offer_id"])))
    return rows


def _load_worker_offer_context(s, worker_id: int) -> tuple[dict[int, object], dict[int, int], dict[int, datetime | None]]:
    raw_rows = s.execute(
        select(Lead.offer_id, func.count(Lead.id))
        .where(Lead.worker_id == int(worker_id), Lead.offer_id.is_not(None))
        .group_by(Lead.offer_id)
    ).all()
    raw_by_offer = {int(offer_id): int(count or 0) for offer_id, count in raw_rows if offer_id is not None}
    final_rows = s.execute(
        select(OfferWorkerFinal.offer_id, OfferWorkerFinal.raw_leads, OfferWorkerFinal.created_at)
        .where(OfferWorkerFinal.worker_id == int(worker_id))
    ).all()
    final_leads_by_offer = {int(offer_id): max(int(raw or 0), 0) for offer_id, raw, _created_at in final_rows if offer_id is not None}
    final_created_by_offer = {int(offer_id): _to_utc_aware(created_at) for offer_id, _raw, created_at in final_rows if offer_id is not None}
    offer_ids = sorted({*raw_by_offer.keys(), *final_leads_by_offer.keys()})
    offers_by_id = {}
    if offer_ids:
        offers_by_id = {
            int(ofr.id): ofr
            for ofr in s.scalars(select(Offer).where(Offer.id.in_(offer_ids))).all()
        }
    return offers_by_id, final_leads_by_offer, final_created_by_offer


def build_worker_analytics_ledger(s, worker_id: int) -> dict[str, object]:
    offers_by_id, final_leads_by_offer, final_created_by_offer = _load_worker_offer_context(s, int(worker_id))
    post_stop_rate_overrides = _load_post_stop_rate_overrides(s, worker_id=int(worker_id))

    lead_rows = s.execute(
        select(Lead.offer_id, Lead.created_at, Lead.id, Lead.invited_by_link, Lead.worker_price_uah)
        .where(Lead.worker_id == int(worker_id), Lead.offer_id.is_not(None))
        .order_by(Lead.offer_id.asc(), Lead.created_at.asc(), Lead.id.asc())
    ).all()

    pair_rows: dict[tuple[int, int], list[dict[str, object]]] = defaultdict(list)
    for offer_id_raw, created_at, lead_id, invited_by_link, worker_price_uah in lead_rows:
        offer_id = int(offer_id_raw or 0)
        if offer_id <= 0:
            continue
        ofr = offers_by_id.get(offer_id)
        if not ofr:
            continue
        created_at_utc = _to_utc_aware(created_at)
        if created_at_utc is None:
            continue
        pair_rows[(offer_id, int(worker_id))].append({
            "ts": created_at_utc,
            "offer_id": int(offer_id),
            "worker_id": int(worker_id),
            "lead_id": int(lead_id or 0),
            "invited_by_link": str(invited_by_link or "").strip(),
            "worker_price_cents": (
                0
                if str(getattr(ofr, "billing_basis", "") or "") == "subscriber"
                else (
                    post_stop_rate_overrides.get((int(offer_id), int(worker_id)))
                    if (int(offer_id), int(worker_id)) in post_stop_rate_overrides
                    else (
                        int(worker_price_uah)
                        if worker_price_uah is not None
                        else int(getattr(ofr, "price_uah", 0) or 0)
                    )
                )
            ),
        })

    final_leads_by_pair = {
        (int(offer_id), int(worker_id)): int(final_leads or 0)
        for offer_id, final_leads in final_leads_by_offer.items()
    }
    final_created_by_pair = {
        (int(offer_id), int(worker_id)): final_created
        for offer_id, final_created in final_created_by_offer.items()
    }
    frozen_rows_by_pair = _load_frozen_lead_rows(
        s,
        worker_id=int(worker_id),
        post_stop_rate_overrides=post_stop_rate_overrides,
    )
    lead_events = _build_effective_lead_events(
        pair_rows=pair_rows,
        frozen_rows_by_pair=frozen_rows_by_pair,
        offers_by_id=offers_by_id,
        final_leads_by_pair=final_leads_by_pair,
        final_created_by_pair=final_created_by_pair,
        event_factory=lambda row, ofr, provisional: {
            "ts": row["ts"],
            "offer_id": int(row["offer_id"]),
            "worker_id": int(row["worker_id"]),
            "earned_cents": int(row.get("worker_price_cents") or 0),
            "invited_by_link": str(row.get("invited_by_link") or ""),
            "event_count": 1,
            "provisional": bool(provisional),
            "synthetic": False,
        },
        synthetic_factory=lambda synthetic_ts, offer_id, worker_id_value, ofr: {
            "ts": synthetic_ts,
            "offer_id": int(offer_id),
            "worker_id": int(worker_id_value),
            "earned_cents": (
                0
                if str(getattr(ofr, "billing_basis", "") or "") == "subscriber"
                else int(
                    post_stop_rate_overrides.get(
                        (int(offer_id), int(worker_id_value)),
                        int(getattr(ofr, "price_uah", 0) or 0),
                    )
                )
            ),
            "event_count": 1,
            "provisional": False,
            "synthetic": True,
        },
    )
    final_amounts = {
        (int(offer_id), int(worker_id)): max(int(amount_cents or 0), 0)
        for offer_id, worker_id, amount_cents in s.execute(
            select(
                OfferWorkerFinal.offer_id,
                OfferWorkerFinal.worker_id,
                case(
                    (Offer.billing_basis == "subscriber", 0),
                    else_=OfferWorkerFinal.final_earned_cents,
                ),
            )
            .join(Offer, Offer.id == OfferWorkerFinal.offer_id)
            .where(OfferWorkerFinal.worker_id == int(worker_id))
        ).all()
        if offer_id is not None and worker_id is not None
    }
    _reconcile_synthetic_final_amounts(
        lead_events,
        final_amounts=final_amounts,
        overrides=post_stop_rate_overrides,
        amount_key="earned_cents",
    )
    lead_events, correction_ranges = _apply_link_correction_projection_to_events(
        s,
        lead_events,
        amount_key="earned_cents",
        worker_id=int(worker_id),
    )

    adjustment_rows = s.execute(
        select(FinancialAdjustment.kind, FinancialAdjustment.amount_uah, FinancialAdjustment.created_at)
        .where(FinancialAdjustment.worker_id == int(worker_id))
        .where(~FinancialAdjustment.kind.in_(tuple(WORKER_EXCLUDED_ADJUSTMENT_KINDS)))
        .order_by(FinancialAdjustment.created_at.asc(), FinancialAdjustment.id.asc())
    ).all()
    adjustment_events: list[dict[str, object]] = []
    for kind_raw, amount_uah, created_at in adjustment_rows:
        ts = _to_utc_aware(created_at)
        if ts is None:
            continue
        adjustment_events.append({
            "ts": ts,
            "kind": str(kind_raw or ""),
            "amount_cents": int(amount_uah or 0),
        })

    return {
        "lead_events": lead_events,
        "adjustment_events": adjustment_events,
        "offers_by_id": offers_by_id,
        "correction_ranges": correction_ranges,
    }


def _get_effective_pricing_rows(
    s,
    *,
    worker_id: int | None = None,
    offer_ids: list[int] | tuple[int, ...] | set[int] | None = None,
) -> dict[tuple[int, int], dict[str, object]]:
    """Aggregate exact count/rate snapshots without materializing all leads.

    The result key is ``(worker_id, offer_id)``. Complete immutable snapshots
    and current live rows are reduced by SQL. Only an incomplete legacy final
    falls back to reading its bounded set of rows.
    """
    requested_ids = _normalize_offer_ids(offer_ids)

    live_rate = case(
        (Offer.billing_basis == "subscriber", 0),
        (Lead.worker_price_uah.is_(None), func.coalesce(Offer.price_uah, 0)),
        (Lead.worker_price_uah < 0, 0),
        else_=Lead.worker_price_uah,
    )
    live_query = (
        select(
            Lead.worker_id,
            Lead.offer_id,
            func.count(Lead.id),
            func.coalesce(func.sum(live_rate), 0),
            func.min(live_rate),
            func.max(live_rate),
        )
        .join(Offer, Offer.id == Lead.offer_id)
        .where(Lead.worker_id.is_not(None), Lead.offer_id.is_not(None))
        .group_by(Lead.worker_id, Lead.offer_id)
    )
    if worker_id is not None:
        live_query = live_query.where(Lead.worker_id == int(worker_id))
    if requested_ids:
        live_query = live_query.where(Lead.offer_id.in_(requested_ids))
    live_rows = {
        (int(row_worker_id), int(offer_id)): {
            "count": int(count or 0),
            "amount": int(amount or 0),
            "min_rate": int(min_rate or 0),
            "max_rate": int(max_rate or 0),
        }
        for row_worker_id, offer_id, count, amount, min_rate, max_rate in s.execute(live_query).all()
        if row_worker_id is not None and offer_id is not None
    }

    frozen_rate = case(
        (OfferWorkerFinalLead.worker_price_uah < 0, 0),
        else_=OfferWorkerFinalLead.worker_price_uah,
    )
    frozen_query = (
        select(
            OfferWorkerFinalLead.worker_id,
            OfferWorkerFinalLead.offer_id,
            func.count(OfferWorkerFinalLead.id),
            func.coalesce(func.sum(frozen_rate), 0),
            func.min(frozen_rate),
            func.max(frozen_rate),
        )
        .join(
            OfferWorkerFinal,
            and_(
                OfferWorkerFinal.offer_id == OfferWorkerFinalLead.offer_id,
                OfferWorkerFinal.worker_id == OfferWorkerFinalLead.worker_id,
            ),
        )
        .where(or_(
            OfferWorkerFinal.snapshot_complete.is_not(True),
            literal(bool(worker_id is not None or (requested_ids and len(requested_ids) <= 8))),
        ))
        .group_by(OfferWorkerFinalLead.worker_id, OfferWorkerFinalLead.offer_id)
    )
    if worker_id is not None:
        frozen_query = frozen_query.where(OfferWorkerFinalLead.worker_id == int(worker_id))
    if requested_ids:
        frozen_query = frozen_query.where(OfferWorkerFinalLead.offer_id.in_(requested_ids))
    frozen_rows = {
        (int(row_worker_id), int(offer_id)): {
            "count": int(count or 0),
            "amount": int(amount or 0),
            "min_rate": int(min_rate or 0),
            "max_rate": int(max_rate or 0),
        }
        for row_worker_id, offer_id, count, amount, min_rate, max_rate in s.execute(frozen_query).all()
        if row_worker_id is not None and offer_id is not None
    }

    final_query = select(
        OfferWorkerFinal.worker_id,
        OfferWorkerFinal.offer_id,
        OfferWorkerFinal.raw_leads,
        OfferWorkerFinal.final_earned_cents,
        OfferWorkerFinal.snapshot_complete,
    )
    if worker_id is not None:
        final_query = final_query.where(OfferWorkerFinal.worker_id == int(worker_id))
    if requested_ids:
        final_query = final_query.where(OfferWorkerFinal.offer_id.in_(requested_ids))
    final_rows = {
        (int(row_worker_id), int(offer_id)): {
            "count": max(int(raw_leads or 0), 0),
            "amount": max(int(final_amount or 0), 0),
            "snapshot_complete": bool(snapshot_complete),
        }
        for row_worker_id, offer_id, raw_leads, final_amount, snapshot_complete in s.execute(final_query).all()
        if row_worker_id is not None and offer_id is not None
    }

    all_keys = set(live_rows) | set(frozen_rows) | set(final_rows)
    if not all_keys:
        return {}
    relevant_offer_ids = sorted({offer_id for _row_worker_id, offer_id in all_keys})
    offer_rows = s.execute(
        select(Offer.id, Offer.price_uah, Offer.billing_basis)
        .where(Offer.id.in_(relevant_offer_ids))
    ).all()
    offer_rates = {
        int(offer_id): max(int(rate or 0), 0)
        for offer_id, rate, _billing_basis in offer_rows
    }
    subscriber_offer_ids = {
        int(offer_id)
        for offer_id, _rate, billing_basis in offer_rows
        if str(billing_basis or "") == "subscriber"
    }
    overrides = _load_post_stop_rate_overrides(
        s,
        worker_id=int(worker_id) if worker_id is not None else None,
        offer_ids=relevant_offer_ids,
    )
    correction_query = select(
        OfferWorkerLinkLeadOverride.worker_id,
        OfferWorkerLinkLeadOverride.offer_id,
        func.coalesce(func.sum(
            OfferWorkerLinkLeadOverride.baseline_count
            - OfferWorkerLinkLeadOverride.accepted_count
        ), 0).label("excluded_count"),
        func.coalesce(func.sum(OfferWorkerLinkLeadOverride.baseline_amount_cents), 0).label(
            "baseline_amount"
        ),
        func.coalesce(func.sum(
            cast(OfferWorkerLinkLeadOverride.accepted_count, BigInteger)
            * cast(OfferWorkerLinkLeadOverride.intrinsic_rate_cents, BigInteger)
        ), 0).label("accepted_intrinsic_amount"),
    ).group_by(
        OfferWorkerLinkLeadOverride.worker_id,
        OfferWorkerLinkLeadOverride.offer_id,
    )
    if worker_id is not None:
        correction_query = correction_query.where(
            OfferWorkerLinkLeadOverride.worker_id == int(worker_id)
        )
    if requested_ids:
        correction_query = correction_query.where(
            OfferWorkerLinkLeadOverride.offer_id.in_(requested_ids)
        )
    corrections = {
        (int(row_worker_id), int(offer_id)): {
            "excluded_count": max(int(excluded_count or 0), 0),
            "baseline_amount": max(int(baseline_amount or 0), 0),
            "accepted_intrinsic_amount": max(int(accepted_amount or 0), 0),
        }
        for row_worker_id, offer_id, excluded_count, baseline_amount, accepted_amount
        in s.execute(correction_query).all()
        if row_worker_id is not None and offer_id is not None
    }

    result: dict[tuple[int, int], dict[str, object]] = {}
    for key in sorted(all_keys):
        row_worker_id, offer_id = key
        final = final_rows.get(key)
        override_rate = overrides.get((int(offer_id), int(row_worker_id)))

        if final is None:
            source = live_rows.get(key)
            if not source or int(source["count"]) <= 0:
                continue
            leads = int(source["count"])
            if int(offer_id) in subscriber_offer_ids:
                result[key] = {
                    "leads": leads,
                    "amount_cents": 0,
                    "single_rate_cents": 0,
                }
                continue
            if override_rate is not None:
                amount = leads * max(int(override_rate), 0)
                single_rate = max(int(override_rate), 0)
            else:
                amount = int(source["amount"])
                single_rate = (
                    int(source["min_rate"])
                    if int(source["min_rate"]) == int(source["max_rate"])
                    else None
                )
            result[key] = {
                "leads": leads,
                "amount_cents": int(amount),
                "single_rate_cents": single_rate,
            }
            continue

        baseline_leads = int(final["count"])
        correction = corrections.get(key, {})
        leads = max(
            baseline_leads - int(correction.get("excluded_count") or 0),
            0,
        )
        if baseline_leads <= 0:
            continue
        if int(offer_id) in subscriber_offer_ids:
            result[key] = {
                "leads": leads,
                "amount_cents": 0,
                "single_rate_cents": 0,
            }
            continue
        if override_rate is not None:
            rate = max(int(override_rate), 0)
            result[key] = {
                "leads": leads,
                "amount_cents": leads * rate,
                "single_rate_cents": rate,
            }
            continue

        frozen = frozen_rows.get(key)
        if frozen is not None and int(frozen["count"]) == baseline_leads:
            amount = (
                int(frozen["amount"])
                - int(correction.get("baseline_amount") or 0)
                + int(correction.get("accepted_intrinsic_amount") or 0)
            )
            result[key] = {
                "leads": leads,
                "amount_cents": max(int(amount), 0),
                "single_rate_cents": (
                    int(frozen["min_rate"])
                    if not correction
                    and int(frozen["min_rate"]) == int(frozen["max_rate"])
                    else None
                ),
            }
            continue

        if bool(final.get("snapshot_complete")):
            # The parent amount was computed in the same transaction as the
            # verified immutable children. Team-wide payables can use it
            # directly instead of scanning millions of child rows.
            amount = (
                int(final["amount"])
                - int(correction.get("baseline_amount") or 0)
                + int(correction.get("accepted_intrinsic_amount") or 0)
            )
            result[key] = {
                "leads": leads,
                "amount_cents": max(int(amount), 0),
                "single_rate_cents": None,
            }
            continue

        # Legacy-only recovery path. It follows the historical rule: take the
        # oldest live rows up to the frozen count, then synthesize any missing
        # rows at the offer rate. If a durable aggregate amount exists and
        # synthetic rows were needed, that amount remains authoritative.
        legacy_rates = [
            max(
                int(saved_rate)
                if saved_rate is not None
                else int(offer_rates.get(int(offer_id), 0)),
                0,
            )
            for (saved_rate,) in s.execute(
                select(Lead.worker_price_uah)
                .where(
                    Lead.worker_id == int(row_worker_id),
                    Lead.offer_id == int(offer_id),
                )
                .order_by(Lead.created_at.asc(), Lead.id.asc())
                .limit(leads)
            ).all()
        ]
        missing = max(leads - len(legacy_rates), 0)
        fallback_rate = int(offer_rates.get(int(offer_id), 0))
        amount = sum(legacy_rates) + (missing * fallback_rate)
        forced_final = missing > 0 and int(final["amount"]) > 0
        if forced_final:
            amount = int(final["amount"])
        all_rates = legacy_rates + ([fallback_rate] * missing)
        result[key] = {
            "leads": leads,
            "amount_cents": int(amount),
            "single_rate_cents": (
                all_rates[0]
                if all_rates and len(set(all_rates)) == 1 and not forced_final
                else None
            ),
        }

    return result


def get_worker_effective_pricing_by_offer(
    s,
    worker_id: int,
    offer_ids: list[int] | tuple[int, ...] | set[int] | None = None,
) -> dict[int, dict[str, object]]:
    """Return effective lead count and earned amount per offer for one worker.

    A worker's rate may change over time. The ledger retains a rate snapshot
    for each lead and applies an explicit post-stop correction when one was
    configured, so this helper must be used instead of ``leads * offer.price``
    in worker payouts and balances.
    """
    return {
        int(offer_id): dict(row)
        for (row_worker_id, offer_id), row in _get_effective_pricing_rows(
            s,
            worker_id=int(worker_id),
            offer_ids=offer_ids,
        ).items()
        if int(row_worker_id) == int(worker_id)
    }


def get_effective_pricing_by_pair(
    s,
    offer_ids: list[int] | tuple[int, ...] | set[int] | None = None,
) -> dict[tuple[int, int], dict[str, object]]:
    """Return effective pricing for every worker/offer pair.

    This is the administrator counterpart of
    :func:`get_worker_effective_pricing_by_offer`; it builds one ledger for a
    whole team instead of recalculating a worker at a time.
    """
    return _get_effective_pricing_rows(s, offer_ids=offer_ids)


def worker_snapshot_from_ledger(
    ledger: dict[str, object],
    *,
    start_utc: datetime | None = None,
    end_utc: datetime | None = None,
) -> dict[str, object]:
    def _in_range(ts: datetime) -> bool:
        if start_utc is not None and ts < start_utc:
            return False
        if end_utc is not None and ts >= end_utc:
            return False
        return True

    lead_count = 0
    lead_earned_cents = 0
    adjustment_cents = 0
    adjustment_positive_cents = 0
    adjustment_negative_cents = 0
    exact = True
    period_exact = True

    for event in ledger.get("lead_events", []):
        ts = event["ts"]
        if not _in_range(ts):
            continue
        lead_count += max(int(event.get("event_count") or 1), 0)
        lead_earned_cents += int(event.get("earned_cents") or 0)
        if bool(event.get("provisional")) or bool(event.get("synthetic")):
            exact = False
        if bool(event.get("synthetic")):
            period_exact = False

    for item in list(ledger.get("correction_ranges") or []):
        if _correction_range_is_approximate(item, start_utc, end_utc):
            period_exact = False

    for event in ledger.get("adjustment_events", []):
        ts = event["ts"]
        if not _in_range(ts):
            continue
        amount_cents = int(event.get("amount_cents") or 0)
        adjustment_cents += amount_cents
        if amount_cents >= 0:
            adjustment_positive_cents += amount_cents
        else:
            adjustment_negative_cents += abs(amount_cents)

    return {
        "lead_count": int(lead_count),
        "lead_earned_cents": int(lead_earned_cents),
        "adjustment_cents": int(adjustment_cents),
        "adjustment_positive_cents": int(adjustment_positive_cents),
        "adjustment_negative_cents": int(adjustment_negative_cents),
        "total_earned_cents": int(lead_earned_cents + adjustment_cents),
        "exact": bool(exact),
        "period_exact": bool(period_exact),
    }


def _subscriber_worker_period_snapshots(
    s,
    worker_id: int,
    windows: dict[str, tuple[datetime | None, datetime | None]],
) -> dict[str, dict[str, int]]:
    """Aggregate effective subscriber finance and membership activity."""

    worker_id = int(worker_id)

    def in_window(value: datetime | None, bounds: tuple[datetime | None, datetime | None]) -> bool:
        value = _to_utc_aware(value)
        if value is None:
            return False
        start_at, end_at = bounds
        return (start_at is None or value >= start_at) and (end_at is None or value < end_at)

    final_rows = s.execute(
        select(
            SubscriberProjectFinalLine.offer_id,
            SubscriberProjectFinalLine.worker_offer_link_id,
            func.count(SubscriberProjectFinalLine.id).label("quantity"),
            func.sum(SubscriberProjectFinalLine.amount_cents).label("amount_cents"),
            SubscriberProjectFinal.stop_at,
        )
        .join(
            SubscriberProjectFinal,
            SubscriberProjectFinal.id == SubscriberProjectFinalLine.final_id,
        )
        .where(
            SubscriberProjectFinalLine.worker_id == worker_id,
            SubscriberProjectFinal.status == "ready",
        )
        .group_by(SubscriberProjectFinalLine.offer_id,
                  SubscriberProjectFinalLine.worker_offer_link_id, SubscriberProjectFinal.stop_at)
    ).all()
    offer_link_totals: dict[tuple[int, int | None], list[int]] = defaultdict(
        lambda: [0, 0]
    )
    final_stop_by_offer: dict[int, datetime] = {}
    for offer_id, link_id, quantity, amount_cents, stop_at in final_rows:
        offer_id = int(offer_id)
        key = (offer_id, int(link_id) if link_id is not None else None)
        offer_link_totals[key][0] += int(quantity)
        offer_link_totals[key][1] += max(int(amount_cents or 0), 0)
        normalized_stop = _to_utc_aware(stop_at)
        if normalized_stop is not None:
            final_stop_by_offer[offer_id] = normalized_stop

    corrections: dict[tuple[int, int | None], SubscriberCountCorrection] = {}
    for row in s.scalars(
        select(SubscriberCountCorrection)
        .where(SubscriberCountCorrection.worker_id == worker_id)
        .order_by(
            SubscriberCountCorrection.correction_revision,
            SubscriberCountCorrection.id,
        )
    ).all():
        corrections[(
            int(row.offer_id),
            int(row.worker_offer_link_id) if row.worker_offer_link_id is not None else None,
        )] = row

    offer_totals: dict[int, list[int]] = defaultdict(lambda: [0, 0])
    all_keys = set(offer_link_totals) | {
        key for key in corrections if key[0] in final_stop_by_offer
    }
    for key in all_keys:
        quantity, amount = offer_link_totals.get(key, [0, 0])
        correction = corrections.get(key)
        if correction is not None:
            quantity = max(int(correction.accepted_count or 0), 0)
            amount = max(int(correction.accepted_amount_cents or 0), 0)
        offer_totals[key[0]][0] += int(quantity)
        offer_totals[key[0]][1] += int(amount)

    overrides = {
        int(offer_id): max(int(rate or 0), 0)
        for offer_id, rate in s.execute(
            select(OfferWorkerRateOverride.offer_id, OfferWorkerRateOverride.rate_uah)
            .where(OfferWorkerRateOverride.worker_id == worker_id)
        ).all()
    }
    for offer_id, totals in offer_totals.items():
        if offer_id in overrides:
            totals[1] = int(totals[0]) * int(overrides[offer_id])

    episode_scope = (
        MembershipEpisode.worker_id == worker_id,
        MembershipEpisode.opening_event_id.is_not(None),
    )
    provisional_scope = (
        SubscriberParticipation.current_worker_id == worker_id,
        SubscriberParticipation.is_billable.is_(True), Offer.is_open.is_(True),
    )

    result: dict[str, dict[str, int]] = {}
    for name, bounds in windows.items():
        subscriber_count = subscriber_cents = 0
        for offer_id, (quantity, amount) in offer_totals.items():
            if in_window(final_stop_by_offer.get(offer_id), bounds):
                subscriber_count += int(quantity)
                subscriber_cents += int(amount)
        start_at, end_at = bounds
        joins = s.scalar(_windowed_query(
            select(func.count(MembershipEpisode.id)).where(*episode_scope),
            MembershipEpisode.joined_at, start_at, end_at,
        ).where(MembershipEpisode.joined_at.is_not(None))) or 0
        leaves = s.scalar(_windowed_query(
            select(func.count(MembershipEpisode.id)).where(
                *episode_scope, MembershipEpisode.closing_event_id.is_not(None),
                MembershipEpisode.left_at.is_not(None)),
            MembershipEpisode.left_at, start_at, end_at,
        )) or 0
        provisional_count, provisional_cents = s.execute(_windowed_query(
            select(func.count(SubscriberParticipation.id),
                   func.coalesce(func.sum(SubscriberParticipation.rate_cents), 0))
            .join(Offer, Offer.id == SubscriberParticipation.offer_id)
            .where(*provisional_scope),
            SubscriberParticipation.current_joined_at, start_at, end_at,
        )).one()
        result[name] = {
            "subscriber_count": subscriber_count,
            "subscriber_earned_cents": subscriber_cents,
            "subscriber_join_count": int(joins),
            "subscriber_leave_count": int(leaves),
            "provisional_subscriber_count": int(provisional_count),
            "provisional_subscriber_cents": int(provisional_cents),
        }
    return result


def _merge_subscriber_worker_snapshots(
    base: dict[str, dict[str, object]],
    subscriber: dict[str, dict[str, int]],
) -> dict[str, dict[str, object]]:
    for name, snapshot in base.items():
        additions = subscriber.get(name, {})
        snapshot.update(additions)
        snapshot["total_earned_cents"] = (
            int(snapshot.get("lead_earned_cents") or 0)
            + int(snapshot.get("subscriber_earned_cents") or 0)
            + int(snapshot.get("adjustment_cents") or 0)
        )
    return base


def _worker_period_snapshots_sql(
    s,
    worker_id: int,
    windows: dict[str, tuple[datetime | None, datetime | None]],
) -> dict[str, dict[str, object]]:
    """Aggregate modern complete ledgers once per source with bounded memory."""
    worker_id = int(worker_id)
    starts = [start for start, _end in windows.values() if start is not None]
    earliest_start = min(starts) if starts else None
    bounded_ends = [end for _start, end in windows.values() if end is not None]
    latest_end = (
        max(bounded_ends)
        if bounded_ends and all(end is not None for _start, end in windows.values())
        else None
    )

    def in_window(column, start_utc, end_utc):
        conditions = []
        if start_utc is not None:
            conditions.append(column >= start_utc)
        if end_utc is not None:
            conditions.append(column < end_utc)
        return and_(*conditions) if conditions else literal(True)

    final_exists = exists(select(literal(1)).where(
        OfferWorkerFinal.offer_id == Lead.offer_id,
        OfferWorkerFinal.worker_id == Lead.worker_id,
    ))
    live_rate = case(
        (Offer.billing_basis == "subscriber", 0),
        (OfferWorkerRateOverride.rate_uah.is_not(None), case(
            (OfferWorkerRateOverride.rate_uah < 0, 0),
            else_=OfferWorkerRateOverride.rate_uah,
        )),
        (Lead.worker_price_uah.is_(None), func.coalesce(Offer.price_uah, 0)),
        (Lead.worker_price_uah < 0, 0),
        else_=Lead.worker_price_uah,
    )

    live_columns = []
    for name, (start_utc, end_utc) in windows.items():
        condition = in_window(Lead.created_at, start_utc, end_utc)
        live_columns.extend((
            func.coalesce(func.sum(case((condition, 1), else_=0)), 0).label(f"{name}_count"),
            func.coalesce(func.sum(case((condition, live_rate), else_=0)), 0).label(f"{name}_amount"),
        ))
    live_query = (
        select(*live_columns)
        .select_from(Lead)
        .join(Offer, Offer.id == Lead.offer_id)
        .outerjoin(OfferWorkerRateOverride, and_(
            OfferWorkerRateOverride.offer_id == Lead.offer_id,
            OfferWorkerRateOverride.worker_id == Lead.worker_id,
        ))
        .where(Lead.worker_id == worker_id, ~final_exists)
    )
    if earliest_start is not None:
        live_query = live_query.where(Lead.created_at >= earliest_start)
    if latest_end is not None:
        live_query = live_query.where(Lead.created_at < latest_end)
    live_values = s.execute(live_query).one()._mapping

    override_rate = case(
        (OfferWorkerRateOverride.rate_uah < 0, 0),
        else_=OfferWorkerRateOverride.rate_uah,
    )
    frozen_rate = case(
        (Offer.billing_basis == "subscriber", 0),
        (OfferWorkerRateOverride.rate_uah.is_not(None), override_rate),
        (OfferWorkerFinalLead.worker_price_uah < 0, 0),
        else_=OfferWorkerFinalLead.worker_price_uah,
    )
    corrected_source_exists = exists(select(literal(1)).where(
        OfferWorkerLinkLeadSource.offer_id == OfferWorkerFinalLead.offer_id,
        OfferWorkerLinkLeadSource.worker_id == OfferWorkerFinalLead.worker_id,
        OfferWorkerLinkLeadSource.source_url == OfferWorkerFinalLead.invited_by_link,
    ))
    frozen_columns = []
    for name, (start_utc, end_utc) in windows.items():
        condition = in_window(OfferWorkerFinalLead.created_at, start_utc, end_utc)
        frozen_columns.extend((
            func.coalesce(func.sum(case((condition, 1), else_=0)), 0).label(f"{name}_count"),
            func.coalesce(func.sum(case((condition, frozen_rate), else_=0)), 0).label(f"{name}_amount"),
        ))
    frozen_query = (
        select(*frozen_columns)
        .select_from(OfferWorkerFinalLead)
        .join(
            OfferWorkerFinal,
            and_(
                OfferWorkerFinal.offer_id == OfferWorkerFinalLead.offer_id,
                OfferWorkerFinal.worker_id == OfferWorkerFinalLead.worker_id,
            ),
        )
        .join(Offer, Offer.id == OfferWorkerFinalLead.offer_id)
        .outerjoin(
            OfferWorkerRateOverride,
            and_(
                OfferWorkerRateOverride.offer_id == OfferWorkerFinalLead.offer_id,
                OfferWorkerRateOverride.worker_id == OfferWorkerFinalLead.worker_id,
            ),
        )
        .where(
            OfferWorkerFinalLead.worker_id == worker_id,
            OfferWorkerFinal.snapshot_complete.is_(True),
            ~corrected_source_exists,
        )
    )
    if earliest_start is not None:
        frozen_query = frozen_query.where(OfferWorkerFinalLead.created_at >= earliest_start)
    if latest_end is not None:
        frozen_query = frozen_query.where(OfferWorkerFinalLead.created_at < latest_end)
    frozen_values = s.execute(frozen_query).one()._mapping

    projection_rate = case(
        (Offer.billing_basis == "subscriber", 0),
        (OfferWorkerRateOverride.rate_uah.is_not(None), override_rate),
        else_=func.coalesce(OfferWorkerLinkLeadOverride.intrinsic_rate_cents, 0),
    )
    projection_columns = []
    for name, (start_utc, end_utc) in windows.items():
        condition = in_window(OfferWorkerLinkLeadProjection.event_at, start_utc, end_utc)
        projection_columns.extend((
            func.coalesce(func.sum(case(
                (condition, OfferWorkerLinkLeadProjection.accepted_count), else_=0
            )), 0).label(f"{name}_count"),
            func.coalesce(func.sum(case((condition,
                cast(OfferWorkerLinkLeadProjection.accepted_count, BigInteger)
                * cast(projection_rate, BigInteger)
            ), else_=0)), 0).label(f"{name}_amount"),
        ))
    projection_query = (
        select(*projection_columns)
        .select_from(OfferWorkerLinkLeadProjection)
        .join(
            OfferWorkerLinkLeadOverride,
            OfferWorkerLinkLeadOverride.id == OfferWorkerLinkLeadProjection.override_id,
        )
        .join(Offer, Offer.id == OfferWorkerLinkLeadProjection.offer_id)
        .outerjoin(
            OfferWorkerRateOverride,
            and_(
                OfferWorkerRateOverride.offer_id == OfferWorkerLinkLeadProjection.offer_id,
                OfferWorkerRateOverride.worker_id == OfferWorkerLinkLeadProjection.worker_id,
            ),
        )
        .where(OfferWorkerLinkLeadProjection.worker_id == worker_id)
    )
    if earliest_start is not None:
        projection_query = projection_query.where(
            OfferWorkerLinkLeadProjection.event_at >= earliest_start
        )
    if latest_end is not None:
        projection_query = projection_query.where(
            OfferWorkerLinkLeadProjection.event_at < latest_end
        )
    projection_values = s.execute(projection_query).one()._mapping

    correction_ranges = [
        (_to_utc_aware(first_at), _to_utc_aware(last_at), int(override_id))
        for override_id, first_at, last_at in s.execute(
            select(
                OfferWorkerLinkLeadOverride.id,
                OfferWorkerLinkLeadOverride.baseline_first_at,
                OfferWorkerLinkLeadOverride.baseline_last_at,
            ).where(
                OfferWorkerLinkLeadOverride.worker_id == worker_id,
                OfferWorkerLinkLeadOverride.accepted_count > 0,
                OfferWorkerLinkLeadOverride.accepted_count
                < OfferWorkerLinkLeadOverride.baseline_count,
            )
        ).all()
        if first_at is not None and last_at is not None
    ]

    adjustment_columns = []
    for name, (start_utc, end_utc) in windows.items():
        condition = in_window(FinancialAdjustment.created_at, start_utc, end_utc)
        adjustment_columns.extend((
            func.coalesce(func.sum(case((condition, FinancialAdjustment.amount_uah), else_=0)), 0).label(f"{name}_amount"),
            func.coalesce(func.sum(case(
                (and_(condition, FinancialAdjustment.amount_uah >= 0), FinancialAdjustment.amount_uah), else_=0
            )), 0).label(f"{name}_positive"),
            func.coalesce(func.sum(case(
                (and_(condition, FinancialAdjustment.amount_uah < 0), -FinancialAdjustment.amount_uah), else_=0
            )), 0).label(f"{name}_negative"),
        ))
    adjustment_query = select(*adjustment_columns).where(
        FinancialAdjustment.worker_id == worker_id,
        ~FinancialAdjustment.kind.in_(tuple(WORKER_EXCLUDED_ADJUSTMENT_KINDS)),
    )
    if earliest_start is not None:
        adjustment_query = adjustment_query.where(FinancialAdjustment.created_at >= earliest_start)
    if latest_end is not None:
        adjustment_query = adjustment_query.where(FinancialAdjustment.created_at < latest_end)
    adjustment_values = s.execute(adjustment_query).one()._mapping

    result: dict[str, dict[str, object]] = {}
    for name in windows:
        live_count = int(live_values.get(f"{name}_count") or 0)
        lead_count = (
            live_count
            + int(frozen_values.get(f"{name}_count") or 0)
            + int(projection_values.get(f"{name}_count") or 0)
        )
        lead_amount = (
            int(live_values.get(f"{name}_amount") or 0)
            + int(frozen_values.get(f"{name}_amount") or 0)
            + int(projection_values.get(f"{name}_amount") or 0)
        )
        start_utc, end_utc = windows[name]
        period_exact = True
        for first_at, last_at, override_id in correction_ranges:
            fully_covered = (
                (start_utc is None or start_utc <= first_at)
                and (end_utc is None or end_utc > last_at)
            )
            if fully_covered:
                continue
            overlap_query = select(OfferWorkerLinkLeadProjection.id).where(
                OfferWorkerLinkLeadProjection.override_id == override_id,
                OfferWorkerLinkLeadProjection.baseline_count > 0,
            )
            if start_utc is not None:
                overlap_query = overlap_query.where(
                    OfferWorkerLinkLeadProjection.event_at >= start_utc
                )
            if end_utc is not None:
                overlap_query = overlap_query.where(
                    OfferWorkerLinkLeadProjection.event_at < end_utc
                )
            if s.scalar(overlap_query.limit(1)) is not None:
                period_exact = False
                break
        adjustment = int(adjustment_values.get(f"{name}_amount") or 0)
        result[name] = {
            "lead_count": lead_count,
            "lead_earned_cents": lead_amount,
            "adjustment_cents": adjustment,
            "adjustment_positive_cents": int(adjustment_values.get(f"{name}_positive") or 0),
            "adjustment_negative_cents": int(adjustment_values.get(f"{name}_negative") or 0),
            "total_earned_cents": lead_amount + adjustment,
            "exact": live_count == 0,
            "period_exact": bool(period_exact),
        }
    return result


def _worker_total_snapshot_sql(s, worker_id: int) -> dict[str, object]:
    worker_id = int(worker_id)
    final_exists = exists(select(literal(1)).where(
        OfferWorkerFinal.offer_id == Lead.offer_id,
        OfferWorkerFinal.worker_id == Lead.worker_id,
    ))
    live_rate = case(
        (Offer.billing_basis == "subscriber", 0),
        (OfferWorkerRateOverride.rate_uah.is_not(None), case(
            (OfferWorkerRateOverride.rate_uah < 0, 0),
            else_=OfferWorkerRateOverride.rate_uah,
        )),
        (Lead.worker_price_uah.is_(None), func.coalesce(Offer.price_uah, 0)),
        (Lead.worker_price_uah < 0, 0),
        else_=Lead.worker_price_uah,
    )
    live_count, live_amount = s.execute(
        select(func.count(Lead.id), func.coalesce(func.sum(live_rate), 0))
        .select_from(Lead)
        .join(Offer, Offer.id == Lead.offer_id)
        .outerjoin(OfferWorkerRateOverride, and_(
            OfferWorkerRateOverride.offer_id == Lead.offer_id,
            OfferWorkerRateOverride.worker_id == Lead.worker_id,
        ))
        .where(Lead.worker_id == worker_id, ~final_exists)
    ).one()

    final_override_rate = case(
        (OfferWorkerRateOverride.rate_uah < 0, 0),
        else_=OfferWorkerRateOverride.rate_uah,
    )
    correction_totals = (
        select(
            OfferWorkerLinkLeadOverride.worker_id.label("worker_id"),
            OfferWorkerLinkLeadOverride.offer_id.label("offer_id"),
            func.coalesce(func.sum(
                OfferWorkerLinkLeadOverride.baseline_count
                - OfferWorkerLinkLeadOverride.accepted_count
            ), 0).label("excluded_count"),
            func.coalesce(func.sum(OfferWorkerLinkLeadOverride.baseline_amount_cents), 0).label(
                "baseline_amount"
            ),
            func.coalesce(func.sum(
                cast(OfferWorkerLinkLeadOverride.accepted_count, BigInteger)
                * cast(OfferWorkerLinkLeadOverride.intrinsic_rate_cents, BigInteger)
            ), 0).label("accepted_intrinsic_amount"),
        )
        .where(OfferWorkerLinkLeadOverride.worker_id == worker_id)
        .group_by(
            OfferWorkerLinkLeadOverride.worker_id,
            OfferWorkerLinkLeadOverride.offer_id,
        )
        .subquery("worker_lead_correction_totals")
    )
    effective_final_count = (
        cast(OfferWorkerFinal.raw_leads, BigInteger)
        - cast(func.coalesce(correction_totals.c.excluded_count, 0), BigInteger)
    )
    final_amount = case(
        (Offer.billing_basis == "subscriber", 0),
        (
            OfferWorkerRateOverride.rate_uah.is_not(None),
            effective_final_count * cast(final_override_rate, BigInteger),
        ),
        else_=(
            cast(OfferWorkerFinal.final_earned_cents, BigInteger)
            - cast(func.coalesce(correction_totals.c.baseline_amount, 0), BigInteger)
            + cast(func.coalesce(correction_totals.c.accepted_intrinsic_amount, 0), BigInteger)
        ),
    )
    final_count, final_amount_total = s.execute(
        select(
            func.coalesce(func.sum(effective_final_count), 0),
            func.coalesce(func.sum(final_amount), 0),
        )
        .select_from(OfferWorkerFinal)
        .join(Offer, Offer.id == OfferWorkerFinal.offer_id)
        .outerjoin(
            OfferWorkerRateOverride,
            and_(
                OfferWorkerRateOverride.offer_id == OfferWorkerFinal.offer_id,
                OfferWorkerRateOverride.worker_id == OfferWorkerFinal.worker_id,
            ),
        )
        .outerjoin(
            correction_totals,
            and_(
                correction_totals.c.offer_id == OfferWorkerFinal.offer_id,
                correction_totals.c.worker_id == OfferWorkerFinal.worker_id,
            ),
        )
        .where(
            OfferWorkerFinal.worker_id == worker_id,
            OfferWorkerFinal.snapshot_complete.is_(True),
        )
    ).one()

    adjustment, positive, negative = s.execute(
        select(
            func.coalesce(func.sum(FinancialAdjustment.amount_uah), 0),
            func.coalesce(func.sum(case((FinancialAdjustment.amount_uah >= 0, FinancialAdjustment.amount_uah), else_=0)), 0),
            func.coalesce(func.sum(case((FinancialAdjustment.amount_uah < 0, -FinancialAdjustment.amount_uah), else_=0)), 0),
        ).where(
            FinancialAdjustment.worker_id == worker_id,
            ~FinancialAdjustment.kind.in_(tuple(WORKER_EXCLUDED_ADJUSTMENT_KINDS)),
        )
    ).one()
    lead_count = int(live_count or 0) + int(final_count or 0)
    lead_amount = int(live_amount or 0) + int(final_amount_total or 0)
    return {
        "lead_count": lead_count,
        "lead_earned_cents": lead_amount,
        "adjustment_cents": int(adjustment or 0),
        "adjustment_positive_cents": int(positive or 0),
        "adjustment_negative_cents": int(negative or 0),
        "total_earned_cents": lead_amount + int(adjustment or 0),
        "exact": int(live_count or 0) == 0,
        "period_exact": True,
    }


def build_worker_period_snapshots(
    s,
    worker_id: int,
    windows: dict[str, tuple[datetime | None, datetime | None]],
    *, customer_rates: bool = False,
) -> dict[str, dict[str, object]]:
    """Return exact worker analytics for arbitrary half-open UTC windows.

    Modern databases are aggregated by SQL with bounded Python memory.  A
    legacy closed offer without a complete per-lead snapshot uses the same
    compatibility ledger as the payout and historical-statistics paths, so a
    new UI period can never silently switch to a different counting formula.
    """
    normalized_windows = {
        str(name): (start_utc, end_utc)
        for name, (start_utc, end_utc) in dict(windows or {}).items()
    }
    if not normalized_windows:
        return {}
    normalized_worker_id = int(worker_id)
    has_incomplete_legacy_final = bool(s.scalar(
        select(exists().where(
            OfferWorkerFinal.worker_id == normalized_worker_id,
            OfferWorkerFinal.snapshot_complete.is_not(True),
        ))
    ))
    if has_incomplete_legacy_final:
        ledger = build_worker_analytics_ledger(s, normalized_worker_id)
        base = {
            name: worker_snapshot_from_ledger(
                ledger,
                start_utc=start_utc,
                end_utc=end_utc,
            )
            for name, (start_utc, end_utc) in normalized_windows.items()
        }
    else:
        base = _worker_period_snapshots_sql(
            s,
            normalized_worker_id,
            normalized_windows,
        )
    result = _merge_subscriber_worker_snapshots(
        base,
        _subscriber_worker_period_snapshots(
            s, normalized_worker_id, normalized_windows
        ),
    )
    if customer_rates:
        from owner_economics import reprice_owner_worker_snapshots
        result = reprice_owner_worker_snapshots(s, normalized_worker_id, normalized_windows, result)
    return result


def get_worker_stats_oldest_timestamp(s, worker_id: int) -> datetime | None:
    """Return the oldest event that can affect the worker statistics pages."""
    normalized_worker_id = int(worker_id)
    has_incomplete_legacy_final = bool(s.scalar(
        select(exists().where(
            OfferWorkerFinal.worker_id == normalized_worker_id,
            OfferWorkerFinal.snapshot_complete.is_not(True),
        ))
    ))
    if has_incomplete_legacy_final:
        ledger = build_worker_analytics_ledger(s, normalized_worker_id)
        values = [
            _to_utc_aware(event.get("ts"))
            for source in ("lead_events", "adjustment_events")
            for event in list(ledger.get(source) or [])
            if isinstance(event, dict)
        ]
        lead_and_adjustment_oldest = min(
            (value for value in values if value is not None), default=None
        )
    else:
        final_exists = exists(select(literal(1)).where(
            OfferWorkerFinal.offer_id == Lead.offer_id,
            OfferWorkerFinal.worker_id == Lead.worker_id,
        ))
        live_oldest = s.scalar(
            select(func.min(Lead.created_at)).where(
                Lead.worker_id == normalized_worker_id,
                ~final_exists,
            )
        )
        frozen_oldest = s.scalar(
            select(func.min(OfferWorkerFinalLead.created_at))
            .join(
                OfferWorkerFinal,
                and_(
                    OfferWorkerFinal.offer_id == OfferWorkerFinalLead.offer_id,
                    OfferWorkerFinal.worker_id == OfferWorkerFinalLead.worker_id,
                ),
            )
            .where(
                OfferWorkerFinalLead.worker_id == normalized_worker_id,
                OfferWorkerFinal.snapshot_complete.is_(True),
            )
        )
        projection_oldest = s.scalar(
            select(func.min(OfferWorkerLinkLeadProjection.event_at)).where(
                OfferWorkerLinkLeadProjection.worker_id == normalized_worker_id,
                OfferWorkerLinkLeadProjection.accepted_count > 0,
            )
        )
        adjustment_oldest = s.scalar(
            select(func.min(FinancialAdjustment.created_at)).where(
                FinancialAdjustment.worker_id == normalized_worker_id,
                ~FinancialAdjustment.kind.in_(tuple(WORKER_EXCLUDED_ADJUSTMENT_KINDS)),
            )
        )
        lead_and_adjustment_oldest = min(
            (
                value for value in (
                    _to_utc_aware(live_oldest),
                    _to_utc_aware(frozen_oldest),
                    _to_utc_aware(projection_oldest),
                    _to_utc_aware(adjustment_oldest),
                )
                if value is not None
            ),
            default=None,
        )
    subscriber_join_oldest = s.scalar(
        select(func.min(MembershipEpisode.joined_at)).where(
            MembershipEpisode.worker_id == normalized_worker_id,
            MembershipEpisode.opening_event_id.is_not(None),
        )
    )
    subscriber_final_oldest = s.scalar(
        select(func.min(SubscriberProjectFinal.stop_at))
        .join(
            SubscriberProjectFinalLine,
            SubscriberProjectFinalLine.final_id == SubscriberProjectFinal.id,
        )
        .where(
            SubscriberProjectFinalLine.worker_id == normalized_worker_id,
            SubscriberProjectFinal.status == "ready",
        )
    )
    normalized_values = [
        value
        for value in (
            lead_and_adjustment_oldest,
            _to_utc_aware(subscriber_join_oldest),
            _to_utc_aware(subscriber_final_oldest),
        )
        if value is not None
    ]
    return min(normalized_values) if normalized_values else None


def build_worker_total_snapshot(s, worker_id: int, *, customer_rates: bool = False) -> dict[str, object]:
    """Return the worker lifetime total using the authoritative fast path."""
    normalized_worker_id = int(worker_id)
    has_incomplete_legacy_final = bool(s.scalar(
        select(exists().where(
            OfferWorkerFinal.worker_id == normalized_worker_id,
            OfferWorkerFinal.snapshot_complete.is_not(True),
        ))
    ))
    if has_incomplete_legacy_final:
        base = worker_snapshot_from_ledger(
            build_worker_analytics_ledger(s, normalized_worker_id)
        )
    else:
        base = _worker_total_snapshot_sql(s, normalized_worker_id)
    result = _merge_subscriber_worker_snapshots(
        {"total": base},
        _subscriber_worker_period_snapshots(
            s, normalized_worker_id, {"total": (None, None)}
        ),
    )
    if customer_rates:
        from owner_economics import reprice_owner_worker_snapshots
        result = reprice_owner_worker_snapshots(s, normalized_worker_id, {"total": (None, None)}, result)
    return result["total"]


def build_worker_effective_activity_snapshot(
    s, worker_id: int, now_utc: datetime
) -> dict[str, object]:
    """Rolling activity without loading a worker's lifetime ledger."""
    worker_id = int(worker_id)
    has_incomplete_legacy_final = bool(s.scalar(
        select(exists().where(
            OfferWorkerFinal.worker_id == worker_id,
            OfferWorkerFinal.snapshot_complete.is_not(True),
        ))
    ))
    if has_incomplete_legacy_final:
        ledger = build_worker_analytics_ledger(s, worker_id)
        last_lead_at = max(
            (event.get("ts") for event in list(ledger.get("lead_events") or []) if event.get("ts") is not None),
            default=None,
        )
        return {
            "last_lead_at": last_lead_at,
            "last_24h": worker_snapshot_from_ledger(
                ledger, start_utc=now_utc - timedelta(hours=24)
            ),
            "last_7d": worker_snapshot_from_ledger(
                ledger, start_utc=now_utc - timedelta(days=7)
            ),
        }

    snapshots = _worker_period_snapshots_sql(s, worker_id, {
        "last_24h": (now_utc - timedelta(hours=24), None),
        "last_7d": (now_utc - timedelta(days=7), None),
    })
    final_exists = exists(select(literal(1)).where(
        OfferWorkerFinal.offer_id == Lead.offer_id,
        OfferWorkerFinal.worker_id == Lead.worker_id,
    ))
    last_live = s.scalar(select(func.max(Lead.created_at)).where(
        Lead.worker_id == worker_id,
        ~final_exists,
    ))
    last_frozen = s.scalar(
        select(func.max(OfferWorkerFinalLead.created_at))
        .join(
            OfferWorkerFinal,
            and_(
                OfferWorkerFinal.offer_id == OfferWorkerFinalLead.offer_id,
                OfferWorkerFinal.worker_id == OfferWorkerFinalLead.worker_id,
            ),
        )
        .where(
            OfferWorkerFinalLead.worker_id == worker_id,
            OfferWorkerFinal.snapshot_complete.is_(True),
        )
    )
    normalized = [
        value for value in (_to_utc_aware(last_live), _to_utc_aware(last_frozen))
        if value is not None
    ]
    return {
        "last_lead_at": max(normalized) if normalized else None,
        "last_24h": snapshots["last_24h"],
        "last_7d": snapshots["last_7d"],
    }


def build_worker_my_stats_snapshot(s, worker_id: int, now_utc: datetime, analytics_tz,
                                   *, customer_rates: bool = False) -> dict[str, object]:
    today_start_utc = _calendar_window_start_utc(now_utc, analytics_tz, 1)
    # Recompute the previous local midnight before converting to UTC.  A local
    # calendar day is 23 or 25 hours at a daylight-saving transition.
    yesterday_start_utc = _calendar_window_start_utc(now_utc, analytics_tz, 2)
    week_start_utc = _calendar_window_start_utc(now_utc, analytics_tz, 7)
    month30_start_utc = _calendar_window_start_utc(now_utc, analytics_tz, 30)
    current_month_start_utc, current_month_end_utc = _calendar_month_window_utc(now_utc, analytics_tz, 0)
    prev_month_start_utc, prev_month_end_utc = _calendar_month_window_utc(now_utc, analytics_tz, -1)
    three_month_start_utc, _ = _calendar_month_window_utc(now_utc, analytics_tz, -2)
    current_week_start_utc, current_week_end_utc = calendar_week_window_utc(
        now_utc, analytics_tz, offset_weeks=0
    )
    prev_week_start_utc, prev_week_end_utc = calendar_week_window_utc(
        now_utc, analytics_tz, offset_weeks=-1
    )

    windows: dict[str, tuple[datetime | None, datetime | None]] = {
        "today": (today_start_utc, now_utc),
        "yesterday": (yesterday_start_utc, today_start_utc),
        "week": (week_start_utc, now_utc),
        "month30": (month30_start_utc, now_utc),
        "current_week": (current_week_start_utc, min(now_utc, current_week_end_utc)),
        "prev_week": (prev_week_start_utc, prev_week_end_utc),
        "current_month": (current_month_start_utc, min(now_utc, current_month_end_utc)),
        "prev_month": (prev_month_start_utc, prev_month_end_utc),
        "three_months": (three_month_start_utc, now_utc),
    }
    daily_metadata = list(_iter_recent_day_windows(now_utc, analytics_tz, days=7))
    for day_offset, _day_local, day_start_utc, day_end_utc in daily_metadata:
        windows[f"day_{int(day_offset)}"] = (
            day_start_utc,
            min(day_end_utc, now_utc) if int(day_offset) == 0 else day_end_utc,
        )
    snapshots = build_worker_period_snapshots(s, int(worker_id), windows, customer_rates=customer_rates)
    total_snapshot = build_worker_total_snapshot(s, int(worker_id), customer_rates=customer_rates)
    daily_rows = [
        {
            "day_offset": int(day_offset),
            "day_local": day_local,
            **snapshots[f"day_{int(day_offset)}"],
        }
        for day_offset, day_local, _day_start_utc, _day_end_utc in daily_metadata
    ]

    return {
        "today": snapshots["today"],
        "yesterday": snapshots["yesterday"],
        "week": snapshots["week"],
        "month30": snapshots["month30"],
        "current_week": snapshots["current_week"],
        "prev_week": snapshots["prev_week"],
        "current_month": snapshots["current_month"],
        "prev_month": snapshots["prev_month"],
        "three_months": snapshots["three_months"],
        "total": total_snapshot,
        "daily": daily_rows,
    }


def build_admin_effective_lead_ledger(s) -> dict[str, object]:
    """Build the one administrator-wide source of truth for counted leads.

    An event represents one effective application after the last-link rule and
    the frozen snapshot of a stopped offer have both been applied.  A permitted
    post-stop personal-rate correction takes precedence over the saved rate in
    every statistics and payout view.
    """
    offers = s.scalars(
        select(Offer)
        .where(Offer.auto_start_queued == False)  # noqa: E712
        .order_by(Offer.start_at.asc(), Offer.id.asc())
    ).all()
    offers_by_id = {int(ofr.id): ofr for ofr in offers}
    post_stop_rate_overrides = _load_post_stop_rate_overrides(s)

    final_rows = s.execute(
        select(
            OfferWorkerFinal.offer_id,
            OfferWorkerFinal.worker_id,
            OfferWorkerFinal.raw_leads,
            OfferWorkerFinal.created_at,
        )
    ).all()
    final_leads_by_pair = {
        (int(offer_id), int(worker_id)): max(int(raw_leads or 0), 0)
        for offer_id, worker_id, raw_leads, _created_at in final_rows
        if offer_id is not None and worker_id is not None
    }
    final_created_by_pair = {
        (int(offer_id), int(worker_id)): _to_utc_aware(created_at)
        for offer_id, worker_id, _raw_leads, created_at in final_rows
        if offer_id is not None and worker_id is not None
    }

    lead_rows = s.execute(
        select(Lead.offer_id, Lead.worker_id, Lead.created_at, Lead.id, Lead.invited_by_link, Lead.worker_price_uah)
        .where(Lead.offer_id.is_not(None), Lead.worker_id.is_not(None))
        .order_by(Lead.offer_id.asc(), Lead.worker_id.asc(), Lead.created_at.asc(), Lead.id.asc())
    ).all()

    pair_rows: dict[tuple[int, int], list[dict[str, object]]] = defaultdict(list)
    for offer_id_raw, worker_id_raw, created_at, lead_id, invited_by_link, worker_price_uah in lead_rows:
        offer_id = int(offer_id_raw or 0)
        worker_id = int(worker_id_raw or 0)
        if offer_id <= 0 or worker_id <= 0:
            continue
        ofr = offers_by_id.get(offer_id)
        if not ofr:
            continue
        created_at_utc = _to_utc_aware(created_at)
        if created_at_utc is None:
            continue
        pair_rows[(offer_id, worker_id)].append({
            "ts": created_at_utc,
            "offer_id": int(offer_id),
            "worker_id": int(worker_id),
            "lead_id": int(lead_id or 0),
            "invited_by_link": str(invited_by_link or "").strip(),
            "worker_price_cents": (
                0
                if str(getattr(ofr, "billing_basis", "") or "") == "subscriber"
                else (
                    post_stop_rate_overrides.get((int(offer_id), int(worker_id)))
                    if (int(offer_id), int(worker_id)) in post_stop_rate_overrides
                    else (
                        int(worker_price_uah)
                        if worker_price_uah is not None
                        else int(getattr(ofr, "price_uah", 0) or 0)
                    )
                )
            ),
        })

    lead_events = _build_effective_lead_events(
        pair_rows=pair_rows,
        frozen_rows_by_pair=_load_frozen_lead_rows(
            s,
            post_stop_rate_overrides=post_stop_rate_overrides,
        ),
        offers_by_id=offers_by_id,
        final_leads_by_pair=final_leads_by_pair,
        final_created_by_pair=final_created_by_pair,
        event_factory=lambda row, ofr, provisional: {
            "ts": row["ts"],
            "offer_id": int(row["offer_id"]),
            "worker_id": int(row["worker_id"]),
            "worker_rate_cents": int(row.get("worker_price_cents") or 0),
            "invited_by_link": str(row.get("invited_by_link") or ""),
            "event_count": 1,
            "provisional": bool(provisional),
            "synthetic": False,
        },
        synthetic_factory=lambda synthetic_ts, offer_id, worker_id, ofr: {
            "ts": synthetic_ts,
            "offer_id": int(offer_id),
            "worker_id": int(worker_id),
            "worker_rate_cents": (
                0
                if str(getattr(ofr, "billing_basis", "") or "") == "subscriber"
                else int(
                    post_stop_rate_overrides.get(
                        (int(offer_id), int(worker_id)),
                        int(getattr(ofr, "price_uah", 0) or 0),
                    )
                )
            ),
            "event_count": 1,
            "provisional": False,
            "synthetic": True,
        },
    )
    final_amounts = {
        (int(offer_id), int(worker_id)): max(int(amount_cents or 0), 0)
        for offer_id, worker_id, amount_cents in s.execute(
            select(
                OfferWorkerFinal.offer_id,
                OfferWorkerFinal.worker_id,
                case(
                    (Offer.billing_basis == "subscriber", 0),
                    else_=OfferWorkerFinal.final_earned_cents,
                ),
            )
            .join(Offer, Offer.id == OfferWorkerFinal.offer_id)
        ).all()
        if offer_id is not None and worker_id is not None
    }
    _reconcile_synthetic_final_amounts(
        lead_events,
        final_amounts=final_amounts,
        overrides=post_stop_rate_overrides,
        amount_key="worker_rate_cents",
    )
    lead_events, correction_ranges = _apply_link_correction_projection_to_events(
        s,
        lead_events,
        amount_key="worker_rate_cents",
    )

    return {
        "offers": offers,
        "offers_by_id": offers_by_id,
        "lead_events": lead_events,
        "correction_ranges": correction_ranges,
    }


def calendar_week_window_utc(
    reference_dt: datetime,
    analytics_tz,
    *,
    offset_weeks: int = 0,
) -> tuple[datetime, datetime]:
    """Return a Monday-to-Monday analytics window in UTC.

    All analytics pages use this helper so a week never becomes a rolling
    seven-day period and does not drift with the server time zone.
    """
    local_reference = reference_dt.astimezone(analytics_tz)
    local_monday = (local_reference - timedelta(days=local_reference.weekday())).replace(
        hour=0,
        minute=0,
        second=0,
        microsecond=0,
    )
    start_local = local_monday + timedelta(weeks=int(offset_weeks))
    end_local = start_local + timedelta(days=7)
    return start_local.astimezone(timezone.utc), end_local.astimezone(timezone.utc)


def _in_analytics_window(
    value: datetime | None,
    start_utc: datetime | None,
    end_utc: datetime | None,
) -> bool:
    value_utc = _to_utc_aware(value)
    if value_utc is None:
        return False
    if start_utc is not None and value_utc < start_utc:
        return False
    if end_utc is not None and value_utc >= end_utc:
        return False
    return True


def _windowed_query(query, column, start_utc: datetime | None, end_utc: datetime | None):
    if start_utc is not None:
        query = query.where(column >= start_utc)
    if end_utc is not None:
        query = query.where(column < end_utc)
    return query


def _normalized_tg_ids(values: Iterable[int] | None) -> tuple[int, ...]:
    """Return a stable, duplicate-free Telegram ID filter for analytics."""
    return tuple(sorted({int(value) for value in (values or ())}))


def _effective_lead_count_events_subquery():
    """Return a compact SQL source for effective lead counts and earnings.

    Live rows are used only before a worker/offer pair is finalized. Complete
    immutable rows replace them after stop. A missing legacy tail is emitted
    as one synthetic aggregate at finalization time and marked approximate.
    Every branch applies the same personal-rate precedence as payouts.
    """
    final_exists = exists(
        select(literal(1)).where(
            OfferWorkerFinal.offer_id == Lead.offer_id,
            OfferWorkerFinal.worker_id == Lead.worker_id,
        )
    )
    live_rate = case(
        (Offer.billing_basis == "subscriber", 0),
        (OfferWorkerRateOverride.rate_uah.is_not(None), case(
            (OfferWorkerRateOverride.rate_uah < 0, 0),
            else_=OfferWorkerRateOverride.rate_uah,
        )),
        (Lead.worker_price_uah.is_(None), func.coalesce(Offer.price_uah, 0)),
        (Lead.worker_price_uah < 0, 0),
        else_=Lead.worker_price_uah,
    )
    live_events = (
        select(
            Lead.offer_id.label("offer_id"),
            Lead.worker_id.label("worker_id"),
            Lead.created_at.label("event_at"),
            literal(1).label("event_count"),
            literal(0).label("synthetic_count"),
            cast(live_rate, BigInteger).label("amount_cents"),
        )
        .select_from(Lead)
        .join(Offer, Offer.id == Lead.offer_id)
        .outerjoin(OfferWorkerRateOverride, and_(
            OfferWorkerRateOverride.offer_id == Lead.offer_id,
            OfferWorkerRateOverride.worker_id == Lead.worker_id,
        ))
        .where(
            Lead.offer_id.is_not(None),
            Lead.worker_id.is_not(None),
            ~final_exists,
        )
    )

    final_with_frozen_count = (
        select(
            OfferWorkerFinal.offer_id.label("offer_id"),
            OfferWorkerFinal.worker_id.label("worker_id"),
            OfferWorkerFinal.raw_leads.label("raw_leads"),
            OfferWorkerFinal.final_earned_cents.label("final_earned_cents"),
            OfferWorkerFinal.created_at.label("final_created_at"),
            OfferWorkerFinal.snapshot_complete.label("snapshot_complete"),
        )
        .subquery("global_final_completeness")
    )

    override_rate = case(
        (OfferWorkerRateOverride.rate_uah < 0, 0),
        else_=OfferWorkerRateOverride.rate_uah,
    )
    frozen_rate = case(
        (Offer.billing_basis == "subscriber", 0),
        (OfferWorkerRateOverride.rate_uah.is_not(None), override_rate),
        (OfferWorkerFinalLead.worker_price_uah < 0, 0),
        else_=OfferWorkerFinalLead.worker_price_uah,
    )
    corrected_frozen_source_exists = exists(select(literal(1)).where(
        OfferWorkerLinkLeadSource.offer_id == OfferWorkerFinalLead.offer_id,
        OfferWorkerLinkLeadSource.worker_id == OfferWorkerFinalLead.worker_id,
        OfferWorkerLinkLeadSource.source_url == OfferWorkerFinalLead.invited_by_link,
    ))
    frozen_events = (
        select(
            OfferWorkerFinalLead.offer_id.label("offer_id"),
            OfferWorkerFinalLead.worker_id.label("worker_id"),
            OfferWorkerFinalLead.created_at.label("event_at"),
            literal(1).label("event_count"),
            literal(0).label("synthetic_count"),
            cast(frozen_rate, BigInteger).label("amount_cents"),
        )
        .select_from(OfferWorkerFinalLead)
        .join(
            final_with_frozen_count,
            and_(
                final_with_frozen_count.c.offer_id == OfferWorkerFinalLead.offer_id,
                final_with_frozen_count.c.worker_id == OfferWorkerFinalLead.worker_id,
            ),
        )
        .join(Offer, Offer.id == OfferWorkerFinalLead.offer_id)
        .outerjoin(
            OfferWorkerRateOverride,
            and_(
                OfferWorkerRateOverride.offer_id == OfferWorkerFinalLead.offer_id,
                OfferWorkerRateOverride.worker_id == OfferWorkerFinalLead.worker_id,
            ),
        )
        .where(
            final_with_frozen_count.c.snapshot_complete.is_(True),
            ~corrected_frozen_source_exists,
        )
    )

    projection_rate = case(
        (Offer.billing_basis == "subscriber", 0),
        (OfferWorkerRateOverride.rate_uah.is_not(None), override_rate),
        else_=func.coalesce(OfferWorkerLinkLeadOverride.intrinsic_rate_cents, 0),
    )
    correction_projection_events = (
        select(
            OfferWorkerLinkLeadProjection.offer_id.label("offer_id"),
            OfferWorkerLinkLeadProjection.worker_id.label("worker_id"),
            OfferWorkerLinkLeadProjection.event_at.label("event_at"),
            OfferWorkerLinkLeadProjection.accepted_count.label("event_count"),
            literal(0).label("synthetic_count"),
            (
                cast(OfferWorkerLinkLeadProjection.accepted_count, BigInteger)
                * cast(projection_rate, BigInteger)
            ).label("amount_cents"),
        )
        .select_from(OfferWorkerLinkLeadProjection)
        .join(
            OfferWorkerLinkLeadOverride,
            OfferWorkerLinkLeadOverride.id == OfferWorkerLinkLeadProjection.override_id,
        )
        .join(Offer, Offer.id == OfferWorkerLinkLeadProjection.offer_id)
        .outerjoin(
            OfferWorkerRateOverride,
            and_(
                OfferWorkerRateOverride.offer_id == OfferWorkerLinkLeadProjection.offer_id,
                OfferWorkerRateOverride.worker_id == OfferWorkerLinkLeadProjection.worker_id,
            ),
        )
        .where(OfferWorkerLinkLeadProjection.accepted_count > 0)
    )

    # The previous implementation selected the oldest live rows when a
    # legacy final lacked a complete immutable child snapshot. A window keeps
    # that same rule in SQL without loading the full team ledger into Python.
    ranked_legacy_live = (
        select(
            Lead.offer_id.label("offer_id"),
            Lead.worker_id.label("worker_id"),
            Lead.created_at.label("event_at"),
            final_with_frozen_count.c.raw_leads.label("raw_leads"),
            final_with_frozen_count.c.final_earned_cents.label("final_earned_cents"),
            final_with_frozen_count.c.final_created_at.label("final_created_at"),
            func.coalesce(Offer.price_uah, 0).label("offer_rate_cents"),
            OfferWorkerRateOverride.rate_uah.label("override_rate_cents"),
            cast(
                case(
                    (Offer.billing_basis == "subscriber", 0),
                    (
                        OfferWorkerRateOverride.rate_uah.is_not(None),
                        override_rate,
                    ),
                    (Lead.worker_price_uah.is_(None), func.coalesce(Offer.price_uah, 0)),
                    (Lead.worker_price_uah < 0, 0),
                    else_=Lead.worker_price_uah,
                ),
                BigInteger,
            ).label("amount_cents"),
            func.row_number().over(
                partition_by=(Lead.offer_id, Lead.worker_id),
                order_by=(Lead.created_at.asc(), Lead.id.asc()),
            ).label("row_number"),
        )
        .join(
            final_with_frozen_count,
            and_(
                final_with_frozen_count.c.offer_id == Lead.offer_id,
                final_with_frozen_count.c.worker_id == Lead.worker_id,
            ),
        )
        .join(Offer, Offer.id == Lead.offer_id)
        .outerjoin(
            OfferWorkerRateOverride,
            and_(
                OfferWorkerRateOverride.offer_id == Lead.offer_id,
                OfferWorkerRateOverride.worker_id == Lead.worker_id,
            ),
        )
        .where(
            final_with_frozen_count.c.snapshot_complete.is_not(True)
        )
        .subquery("global_ranked_legacy_live")
    )
    legacy_live_events = select(
        ranked_legacy_live.c.offer_id,
        ranked_legacy_live.c.worker_id,
        ranked_legacy_live.c.event_at,
        literal(1).label("event_count"),
        literal(0).label("synthetic_count"),
        ranked_legacy_live.c.amount_cents,
    ).where(ranked_legacy_live.c.row_number <= ranked_legacy_live.c.raw_leads)

    legacy_live_counts = (
        select(
            ranked_legacy_live.c.offer_id,
            ranked_legacy_live.c.worker_id,
            func.count().label("selected_count"),
            func.coalesce(func.sum(ranked_legacy_live.c.amount_cents), 0).label(
                "selected_amount_cents"
            ),
        )
        .where(ranked_legacy_live.c.row_number <= ranked_legacy_live.c.raw_leads)
        .group_by(ranked_legacy_live.c.offer_id, ranked_legacy_live.c.worker_id)
        .subquery("global_legacy_live_counts")
    )
    missing_count = (
        final_with_frozen_count.c.raw_leads
        - func.coalesce(legacy_live_counts.c.selected_count, 0)
    )
    synthetic_override_rate = case(
        (OfferWorkerRateOverride.rate_uah < 0, 0),
        else_=OfferWorkerRateOverride.rate_uah,
    )
    synthetic_amount = case(
        (Offer.billing_basis == "subscriber", 0),
        (
            OfferWorkerRateOverride.rate_uah.is_not(None),
            cast(missing_count, BigInteger) * cast(synthetic_override_rate, BigInteger),
        ),
        (
            final_with_frozen_count.c.final_earned_cents > 0,
            cast(final_with_frozen_count.c.final_earned_cents, BigInteger)
            - cast(
                func.coalesce(legacy_live_counts.c.selected_amount_cents, 0),
                BigInteger,
            ),
        ),
        else_=(
            cast(missing_count, BigInteger)
            * cast(func.coalesce(Offer.price_uah, 0), BigInteger)
        ),
    )
    synthetic_events = (
        select(
            final_with_frozen_count.c.offer_id.label("offer_id"),
            final_with_frozen_count.c.worker_id.label("worker_id"),
            final_with_frozen_count.c.final_created_at.label("event_at"),
            missing_count.label("event_count"),
            missing_count.label("synthetic_count"),
            cast(synthetic_amount, BigInteger).label("amount_cents"),
        )
        .select_from(final_with_frozen_count)
        .outerjoin(
            legacy_live_counts,
            and_(
                legacy_live_counts.c.offer_id == final_with_frozen_count.c.offer_id,
                legacy_live_counts.c.worker_id == final_with_frozen_count.c.worker_id,
            ),
        )
        .join(Offer, Offer.id == final_with_frozen_count.c.offer_id)
        .outerjoin(
            OfferWorkerRateOverride,
            and_(
                OfferWorkerRateOverride.offer_id == final_with_frozen_count.c.offer_id,
                OfferWorkerRateOverride.worker_id == final_with_frozen_count.c.worker_id,
            ),
        )
        .where(
            final_with_frozen_count.c.snapshot_complete.is_not(True),
            missing_count > 0,
        )
    )
    return union_all(
        live_events,
        frozen_events,
        correction_projection_events,
        legacy_live_events,
        synthetic_events,
    ).subquery(
        "effective_global_lead_events"
    )


def get_best_offer_id_for_worker(
    s,
    worker_id: int,
    start_at: datetime | None = None,
    end_at: datetime | None = None,
) -> int | None:
    """Largest effective project for one worker, aggregated entirely in SQL."""
    events = _effective_lead_count_events_subquery()

    def resolve(use_window: bool) -> int | None:
        query = (
            select(events.c.offer_id, func.sum(events.c.event_count).label("lead_count"))
            .where(events.c.worker_id == int(worker_id))
            .group_by(events.c.offer_id)
            .order_by(func.sum(events.c.event_count).desc(), events.c.offer_id.asc())
            .limit(1)
        )
        if use_window and start_at is not None:
            query = query.where(events.c.event_at >= start_at)
        if use_window and end_at is not None:
            # Preserve the historical inclusive end used by this selector.
            query = query.where(events.c.event_at <= end_at)
        row = s.execute(query).first()
        return int(row.offer_id) if row and row.offer_id is not None else None

    result = resolve(bool(start_at or end_at))
    if result is None and (start_at or end_at):
        result = resolve(False)
    return result


def _subscriber_global_snapshot(
    s,
    *,
    start_utc: datetime | None,
    end_utc: datetime | None,
    excluded_worker_ids: set[int],
    owner_worker_ids: set[int] | None = None,
) -> dict[str, object]:
    """Separate membership activity and ready subscriber finance for admin stats."""

    owner_worker_ids = set(owner_worker_ids or ())
    final_query = (
        select(
            SubscriberProjectFinalLine.offer_id,
            SubscriberProjectFinalLine.worker_id,
            SubscriberProjectFinalLine.worker_offer_link_id,
            func.count(SubscriberProjectFinalLine.id).label("quantity"),
            func.sum(SubscriberProjectFinalLine.amount_cents).label("amount_cents"),
        )
        .join(
            SubscriberProjectFinal,
            SubscriberProjectFinal.id == SubscriberProjectFinalLine.final_id,
        )
        .join(Offer, Offer.id == SubscriberProjectFinal.offer_id)
        .where(SubscriberProjectFinal.status == "ready")
        .where(
            Offer.is_open.is_(False),
            Offer.finalization_status == "ready",
            Offer.auto_start_queued.is_(False),
        )
        .where(~exists(select(literal(1)).where(
            SubscriberFinalDiscrepancy.offer_id == SubscriberProjectFinal.offer_id,
            SubscriberFinalDiscrepancy.status == "open",
        )))
        .where(SubscriberProjectFinalLine.worker_id.not_in(excluded_worker_ids))
        .group_by(SubscriberProjectFinalLine.offer_id, SubscriberProjectFinalLine.worker_id,
                  SubscriberProjectFinalLine.worker_offer_link_id)
    )
    final_query = _windowed_query(
        final_query, SubscriberProjectFinal.stop_at, start_utc, end_utc
    )
    final_rows = s.execute(final_query).all()
    link_totals: dict[tuple[int, int, int | None], list[int]] = defaultdict(
        lambda: [0, 0]
    )
    final_pairs: set[tuple[int, int]] = set()
    for row in final_rows:
        offer_id, worker_id = int(row.offer_id), int(row.worker_id)
        link_id = int(row.worker_offer_link_id) if row.worker_offer_link_id is not None else None
        link_totals[(offer_id, worker_id, link_id)][0] += int(row.quantity)
        link_totals[(offer_id, worker_id, link_id)][1] += max(int(row.amount_cents or 0), 0)
        final_pairs.add((offer_id, worker_id))

    corrections: dict[tuple[int, int, int | None], SubscriberCountCorrection] = {}
    if final_pairs:
        offer_ids = sorted({pair[0] for pair in final_pairs})
        for row in s.scalars(
            select(SubscriberCountCorrection)
            .where(SubscriberCountCorrection.offer_id.in_(offer_ids))
            .order_by(
                SubscriberCountCorrection.correction_revision,
                SubscriberCountCorrection.id,
            )
        ).all():
            key = (
                int(row.offer_id),
                int(row.worker_id),
                int(row.worker_offer_link_id) if row.worker_offer_link_id is not None else None,
            )
            if (key[0], key[1]) in final_pairs:
                corrections[key] = row
    pair_totals: dict[tuple[int, int], list[int]] = defaultdict(lambda: [0, 0])
    for key in set(link_totals) | set(corrections):
        quantity, amount = link_totals.get(key, [0, 0])
        correction = corrections.get(key)
        if correction is not None:
            quantity = max(int(correction.accepted_count or 0), 0)
            amount = max(int(correction.accepted_amount_cents or 0), 0)
        pair_totals[(key[0], key[1])][0] += int(quantity)
        pair_totals[(key[0], key[1])][1] += int(amount)
    if final_pairs:
        for offer_id, worker_id, rate in s.execute(
            select(
                OfferWorkerRateOverride.offer_id,
                OfferWorkerRateOverride.worker_id,
                OfferWorkerRateOverride.rate_uah,
            ).where(OfferWorkerRateOverride.offer_id.in_(sorted({p[0] for p in final_pairs})))
        ).all():
            key = (int(offer_id), int(worker_id))
            if key in pair_totals:
                pair_totals[key][1] = pair_totals[key][0] * max(int(rate or 0), 0)

    episode_scope = (
        MembershipEpisode.offer_id.is_not(None), MembershipEpisode.worker_id.is_not(None),
        MembershipEpisode.worker_id.not_in(excluded_worker_ids),
        MembershipEpisode.opening_event_id.is_not(None),
        MembershipEpisode.offer_id.in_(
            select(Offer.id).where(Offer.auto_start_queued.is_(False))
        ),
    )
    join_query = _windowed_query(
        select(MembershipEpisode.offer_id, MembershipEpisode.worker_id,
               func.count(MembershipEpisode.id).label("quantity"))
        .where(*episode_scope, MembershipEpisode.joined_at.is_not(None))
        .group_by(MembershipEpisode.offer_id, MembershipEpisode.worker_id),
        MembershipEpisode.joined_at, start_utc, end_utc,
    )
    joins_by_offer: dict[int, int] = defaultdict(int)
    leaves_by_offer: dict[int, int] = defaultdict(int)
    joins_by_worker: dict[int, int] = defaultdict(int)
    for offer_id, worker_id, quantity in s.execute(join_query):
        joins_by_offer[int(offer_id)] += int(quantity)
        joins_by_worker[int(worker_id)] += int(quantity)
    unique_people = _windowed_query(
        select(MembershipEpisode.offer_id, MembershipEpisode.user_tg_id)
        .where(*episode_scope, MembershipEpisode.joined_at.is_not(None))
        .distinct(), MembershipEpisode.joined_at, start_utc, end_utc,
    ).subquery()
    join_users = int(s.scalar(select(func.count()).select_from(unique_people)) or 0)
    leave_query = _windowed_query(
        select(MembershipEpisode.offer_id, func.count(MembershipEpisode.id))
        .where(*episode_scope, MembershipEpisode.closing_event_id.is_not(None),
               MembershipEpisode.left_at.is_not(None))
        .group_by(MembershipEpisode.offer_id),
        MembershipEpisode.left_at, start_utc, end_utc,
    )
    for offer_id, quantity in s.execute(leave_query):
        leaves_by_offer[int(offer_id)] = int(quantity)

    provisional_by_offer: dict[int, list[int]] = defaultdict(lambda: [0, 0])
    team_provisional_by_offer: dict[int, list[int]] = defaultdict(lambda: [0, 0])
    team_source = SubscriberParticipation.current_worker_id.not_in(owner_worker_ids)
    for offer_id, quantity, amount, team_quantity, team_amount in s.execute(
        select(SubscriberParticipation.offer_id, func.count(SubscriberParticipation.id),
               func.coalesce(func.sum(SubscriberParticipation.rate_cents), 0),
               func.coalesce(func.sum(case((team_source, 1), else_=0)), 0),
               func.coalesce(func.sum(case((team_source, SubscriberParticipation.rate_cents), else_=0)), 0))
        .join(Offer, Offer.id == SubscriberParticipation.offer_id)
        .where(SubscriberParticipation.is_billable.is_(True),
               SubscriberParticipation.current_worker_id.is_not(None),
               SubscriberParticipation.current_worker_id.not_in(excluded_worker_ids),
               Offer.is_open.is_(True), Offer.auto_start_queued.is_(False))
        .group_by(SubscriberParticipation.offer_id)
    ):
        provisional_by_offer[int(offer_id)] = [int(quantity), int(amount)]
        team_provisional_by_offer[int(offer_id)] = [int(team_quantity), int(team_amount)]

    final_by_offer: dict[int, list[int]] = defaultdict(lambda: [0, 0])
    final_by_worker: dict[int, list[int]] = defaultdict(lambda: [0, 0])
    team_final_by_offer: dict[int, list[int]] = defaultdict(lambda: [0, 0])
    for (offer_id, worker_id), (quantity, amount) in pair_totals.items():
        final_by_offer[offer_id][0] += quantity
        final_by_offer[offer_id][1] += amount
        final_by_worker[worker_id][0] += quantity
        final_by_worker[worker_id][1] += amount
        if worker_id not in owner_worker_ids:
            team_final_by_offer[offer_id][0] += quantity
            team_final_by_offer[offer_id][1] += amount
    # Current provisional balances belong to the "now" panel. They must not
    # make an otherwise empty historical week/month look active.
    project_ids = set(joins_by_offer) | set(leaves_by_offer) | {
        offer_id for offer_id, (quantity, amount) in final_by_offer.items()
        if quantity > 0 or amount > 0
    }
    if start_utc is None and end_utc is None:
        project_ids.update(
            offer_id for offer_id, (quantity, amount) in provisional_by_offer.items()
            if quantity > 0 or amount > 0
        )
    active_final_workers = {
        worker_id for worker_id, (quantity, amount) in final_by_worker.items()
        if quantity > 0 or amount > 0
    }
    return {
        "join_events": int(sum(joins_by_offer.values())),
        "join_users": int(join_users),
        "leave_events": int(sum(leaves_by_offer.values())),
        "final_quantity": int(sum(value[0] for value in final_by_offer.values())),
        "final_cents": int(sum(value[1] for value in final_by_offer.values())),
        "provisional_quantity": int(sum(value[0] for value in provisional_by_offer.values())),
        "provisional_cents": int(sum(value[1] for value in provisional_by_offer.values())),
        "active_workers": len(set(joins_by_worker) | active_final_workers),
        "projects": len(project_ids),
        "joins_by_offer": joins_by_offer,
        "leaves_by_offer": leaves_by_offer,
        "joins_by_worker": joins_by_worker,
        "final_by_offer": final_by_offer,
        "final_by_worker": final_by_worker,
        "provisional_by_offer": provisional_by_offer,
        "team_final_by_offer": team_final_by_offer,
        "team_provisional_by_offer": team_provisional_by_offer,
    }


def build_admin_global_snapshot(
    s,
    *,
    start_utc: datetime | None = None,
    end_utc: datetime | None = None,
    exclude_worker_tg_ids: Iterable[int] | None = None,
    owner_tg_ids: Iterable[int] | None = None,
) -> dict[str, object]:
    """Build global analytics with database aggregation and bounded memory.

    Configured administrator accounts also have rows in ``workers`` because
    they use the same Telegram UI state.  They are not team traffic sources,
    so callers can exclude their Telegram IDs from every worker-owned fact.
    """
    excluded_tg_ids = _normalized_tg_ids(exclude_worker_tg_ids)
    owner_ids = _normalized_tg_ids(owner_tg_ids)
    owner_worker_ids = set(s.scalars(select(Worker.id).where(Worker.tg_id.in_(owner_ids))).all()) if owner_ids else set()
    excluded_worker_ids = (
        select(Worker.id).where(Worker.tg_id.in_(excluded_tg_ids))
        if excluded_tg_ids
        else None
    )
    excluded_worker_id_values = {
        int(worker_id)
        for worker_id in (
            s.scalars(select(Worker.id).where(Worker.tg_id.in_(excluded_tg_ids))).all()
            if excluded_tg_ids else []
        )
    }

    def apply_worker_scope(query, worker_id_column):
        if excluded_worker_ids is not None:
            query = query.where(worker_id_column.not_in(excluded_worker_ids))
        return query

    # A queued offer has not started yet and therefore cannot legitimately own
    # applications. Keep a stale/corrupted lead or final row from leaking into
    # any global total before the offer is activated.
    eligible_offer_ids = select(Offer.id).where(
        Offer.auto_start_queued == False  # noqa: E712
    )

    if start_utc is None and end_utc is None:
        # All-time totals do not need individual frozen rows: the immutable
        # parent aggregate is authoritative. This turns a scan of tens of
        # millions of snapshots into one row per worker/project pair.
        final_exists = exists(select(literal(1)).where(
            OfferWorkerFinal.offer_id == Lead.offer_id,
            OfferWorkerFinal.worker_id == Lead.worker_id,
        ))
        live_counts = (
            select(
                Lead.offer_id.label("offer_id"),
                Lead.worker_id.label("worker_id"),
                func.count(Lead.id).label("event_count"),
                literal(0).label("synthetic_count"),
            )
            .where(
                Lead.offer_id.is_not(None),
                Lead.worker_id.is_not(None),
                Lead.offer_id.in_(eligible_offer_ids),
                ~final_exists,
            )
            .group_by(Lead.offer_id, Lead.worker_id)
        )
        live_counts = apply_worker_scope(live_counts, Lead.worker_id)
        all_time_corrections = (
            select(
                OfferWorkerLinkLeadOverride.offer_id.label("offer_id"),
                OfferWorkerLinkLeadOverride.worker_id.label("worker_id"),
                func.coalesce(func.sum(
                    OfferWorkerLinkLeadOverride.baseline_count
                    - OfferWorkerLinkLeadOverride.accepted_count
                ), 0).label("excluded_count"),
            )
            .group_by(
                OfferWorkerLinkLeadOverride.offer_id,
                OfferWorkerLinkLeadOverride.worker_id,
            )
            .subquery("all_time_lead_corrections")
        )
        all_time_final_count = (
            cast(OfferWorkerFinal.raw_leads, BigInteger)
            - cast(func.coalesce(all_time_corrections.c.excluded_count, 0), BigInteger)
        )
        final_counts = (
            select(
                OfferWorkerFinal.offer_id.label("offer_id"),
                OfferWorkerFinal.worker_id.label("worker_id"),
                all_time_final_count.label("event_count"),
                literal(0).label("synthetic_count"),
            )
            .outerjoin(
                all_time_corrections,
                and_(
                    all_time_corrections.c.offer_id == OfferWorkerFinal.offer_id,
                    all_time_corrections.c.worker_id == OfferWorkerFinal.worker_id,
                ),
            )
            .where(
                all_time_final_count > 0,
                OfferWorkerFinal.offer_id.in_(eligible_offer_ids),
            )
        )
        final_counts = apply_worker_scope(final_counts, OfferWorkerFinal.worker_id)
        all_time_counts = union_all(live_counts, final_counts).subquery("all_time_effective_counts")
        effective_query = select(
            all_time_counts.c.offer_id,
            all_time_counts.c.worker_id,
            func.coalesce(func.sum(all_time_counts.c.event_count), 0),
            literal(0),
        ).group_by(all_time_counts.c.offer_id, all_time_counts.c.worker_id)
    else:
        events = _effective_lead_count_events_subquery()
        effective_query = select(
            events.c.offer_id,
            events.c.worker_id,
            func.coalesce(func.sum(events.c.event_count), 0),
            func.coalesce(func.sum(events.c.synthetic_count), 0),
            func.coalesce(func.sum(events.c.amount_cents), 0),
        ).group_by(events.c.offer_id, events.c.worker_id)
        effective_query = _windowed_query(
            effective_query, events.c.event_at, start_utc, end_utc
        )
        effective_query = effective_query.where(
            events.c.offer_id.in_(eligible_offer_ids)
        )
        effective_query = apply_worker_scope(effective_query, events.c.worker_id)
    effective_rows_raw = s.execute(effective_query).all()
    if start_utc is None and end_utc is None:
        # Count aggregation above remains O(worker/project pairs). Reuse the
        # exact pricing ledger for money so post-stop personal rates and old
        # mixed per-lead snapshots never collapse to the offer's base rate.
        pricing_by_pair = _get_effective_pricing_rows(s)
        effective_rows = [
            (
                offer_id,
                worker_id,
                count,
                synthetic_count,
                int(
                    pricing_by_pair.get(
                        (int(worker_id), int(offer_id)), {}
                    ).get("amount_cents") or 0
                ),
            )
            for offer_id, worker_id, count, synthetic_count in effective_rows_raw
            if int(worker_id) not in excluded_worker_id_values
        ]
    else:
        effective_rows = list(effective_rows_raw)

    if start_utc is not None or end_utc is not None:
        partial_correction_query = select(
            OfferWorkerLinkLeadOverride.offer_id,
            OfferWorkerLinkLeadOverride.worker_id,
            OfferWorkerLinkLeadOverride.id,
            OfferWorkerLinkLeadOverride.baseline_first_at,
            OfferWorkerLinkLeadOverride.baseline_last_at,
        ).where(
            OfferWorkerLinkLeadOverride.accepted_count > 0,
            OfferWorkerLinkLeadOverride.accepted_count
            < OfferWorkerLinkLeadOverride.baseline_count,
        )
        partial_correction_rows = s.execute(partial_correction_query).all()
    else:
        partial_correction_rows = []

    raw_query = (
        select(Lead.offer_id, Lead.worker_id, func.count(Lead.id))
        .where(
            Lead.offer_id.is_not(None),
            Lead.worker_id.is_not(None),
            Lead.offer_id.in_(eligible_offer_ids),
        )
        .group_by(Lead.offer_id, Lead.worker_id)
    )
    raw_query = _windowed_query(raw_query, Lead.created_at, start_utc, end_utc)
    raw_query = apply_worker_scope(raw_query, Lead.worker_id)
    raw_rows = s.execute(raw_query).all()

    raw_by_offer: dict[int, int] = defaultdict(int)
    raw_by_worker: dict[int, int] = defaultdict(int)
    for offer_id, worker_id, count in raw_rows:
        raw_by_offer[int(offer_id)] += int(count or 0)
        raw_by_worker[int(worker_id)] += int(count or 0)

    counted_by_offer: dict[int, int] = defaultdict(int)
    counted_by_worker: dict[int, int] = defaultdict(int)
    earned_by_offer: dict[int, int] = defaultdict(int)
    team_earned_by_offer: dict[int, int] = defaultdict(int)
    owner_counted_by_offer: dict[int, int] = defaultdict(int)
    approximate_offer_ids: set[int] = set()
    approximate_worker_ids: set[int] = set()
    for offer_id, worker_id, count, synthetic_count, amount_cents in effective_rows:
        offer_id_int = int(offer_id)
        worker_id_int = int(worker_id)
        counted_by_offer[offer_id_int] += int(count or 0)
        counted_by_worker[worker_id_int] += int(count or 0)
        earned_by_offer[offer_id_int] += int(amount_cents or 0)
        if worker_id_int in owner_worker_ids:
            owner_counted_by_offer[offer_id_int] += int(count or 0)
        else:
            team_earned_by_offer[offer_id_int] += int(amount_cents or 0)
        if int(synthetic_count or 0) > 0:
            approximate_offer_ids.add(offer_id_int)
            approximate_worker_ids.add(worker_id_int)
    for offer_id, worker_id, override_id, first_at, last_at in partial_correction_rows:
        first_utc = _to_utc_aware(first_at)
        last_utc = _to_utc_aware(last_at)
        if first_utc is None or last_utc is None:
            continue
        fully_covered = (
            (start_utc is None or start_utc <= first_utc)
            and (end_utc is None or end_utc > last_utc)
        )
        if fully_covered:
            continue
        overlap_query = select(OfferWorkerLinkLeadProjection.id).where(
            OfferWorkerLinkLeadProjection.override_id == int(override_id),
            OfferWorkerLinkLeadProjection.baseline_count > 0,
        )
        overlap_query = _windowed_query(
            overlap_query,
            OfferWorkerLinkLeadProjection.event_at,
            start_utc,
            end_utc,
        )
        if s.scalar(overlap_query.limit(1)) is not None:
            approximate_offer_ids.add(int(offer_id))
            approximate_worker_ids.add(int(worker_id))

    def count_where(model, timestamp_column=None, *conditions) -> int:
        query = select(func.count(model.id)).where(*conditions)
        if model is Worker and excluded_tg_ids:
            query = query.where(Worker.tg_id.not_in(excluded_tg_ids))
        if timestamp_column is not None:
            query = _windowed_query(query, timestamp_column, start_utc, end_utc)
        return int(s.scalar(query) or 0)

    def payment_count_sum(*conditions, timestamp_column=None) -> tuple[int, int]:
        query = select(
            func.count(Payment.id),
            func.coalesce(func.sum(Payment.amount_uah), 0),
        ).where(*conditions)
        query = apply_worker_scope(query, Payment.worker_id)
        if timestamp_column is not None:
            query = _windowed_query(query, timestamp_column, start_utc, end_utc)
        count, amount = s.execute(query).one()
        return int(count or 0), int(amount or 0)

    processed_timestamp = func.coalesce(Payment.processed_at, Payment.created_at)
    payment_created_count, payment_created_cents = payment_count_sum(
        timestamp_column=Payment.created_at
    )
    paid_count, paid_cents = payment_count_sum(
        Payment.status == "paid", timestamp_column=processed_timestamp
    )
    rejected_count, rejected_cents = payment_count_sum(
        Payment.status.in_(("declined", "rejected")),
        timestamp_column=processed_timestamp,
    )
    pending_now_count, pending_now_cents = payment_count_sum(Payment.status == "pending")

    subscriber = _subscriber_global_snapshot(
        s,
        start_utc=start_utc,
        end_utc=end_utc,
        excluded_worker_ids=excluded_worker_id_values,
        owner_worker_ids=owner_worker_ids,
    )

    # The administrator asked for every project, including projects which have
    # no applications in the selected period yet.  Deleted projects cannot
    # have effective rows because the ledgers reference Offer with CASCADE.
    offers_by_id = {
        int(ofr.id): ofr
        for ofr in s.scalars(
            select(Offer)
            .where(Offer.auto_start_queued == False)  # noqa: E712
            .order_by(Offer.id.asc())
        ).all()
    }
    project_ids = sorted(offers_by_id)
    project_rows = [
        {
            "offer_id": int(offer_id),
            "offer_title": str(getattr(offers_by_id.get(offer_id), "title", "Проект") or "Проект"),
            "is_open": bool(getattr(offers_by_id.get(offer_id), "is_open", False)),
            "billing_basis": str(
                getattr(offers_by_id.get(offer_id), "billing_basis", "join_request")
                or "join_request"
            ),
            "raw_leads": int(raw_by_offer.get(offer_id, 0)),
            "calculated_leads": int(counted_by_offer.get(offer_id, 0)),
            "price_cents": max(
                int(getattr(offers_by_id.get(offer_id), "price_uah", 0) or 0),
                0,
            ),
            "owed_cents": int(earned_by_offer.get(offer_id, 0)),
            "owner_leads": int(owner_counted_by_offer.get(offer_id, 0)),
            "team_owed_cents": int(team_earned_by_offer.get(offer_id, 0)),
            "team_subscriber_final_cents": int(subscriber["team_final_by_offer"].get(offer_id, [0, 0])[1]),
            "team_subscriber_provisional_cents": int(subscriber["team_provisional_by_offer"].get(offer_id, [0, 0])[1]),
            "customer_rate_cents": getattr(offers_by_id.get(offer_id), "customer_rate_cents", None),
            "subscriber_join_events": int(subscriber["joins_by_offer"].get(offer_id, 0)),
            "subscriber_leave_events": int(subscriber["leaves_by_offer"].get(offer_id, 0)),
            "subscriber_final_quantity": int(subscriber["final_by_offer"].get(offer_id, [0, 0])[0]),
            "subscriber_final_cents": int(subscriber["final_by_offer"].get(offer_id, [0, 0])[1]),
            "subscriber_provisional_quantity": int(subscriber["provisional_by_offer"].get(offer_id, [0, 0])[0]),
            "subscriber_provisional_cents": int(subscriber["provisional_by_offer"].get(offer_id, [0, 0])[1]),
            "exact": offer_id not in approximate_offer_ids,
        }
        for offer_id in project_ids
    ]
    project_rows.sort(
        key=lambda row: (
            -(
                int(row["calculated_leads"])
                + int(row["subscriber_final_quantity"])
                + int(row["subscriber_join_events"])
            ),
            -int(row["raw_leads"]),
            int(row["offer_id"]),
        )
    )

    worker_ids = sorted(
        set(raw_by_worker)
        | set(counted_by_worker)
        | set(subscriber["joins_by_worker"])
        | set(subscriber["final_by_worker"])
    )
    workers_by_id = {
        int(worker.id): worker
        for worker in (
            s.scalars(select(Worker).where(Worker.id.in_(worker_ids))).all()
            if worker_ids else []
        )
    }
    worker_rows = [
        {
            "worker_id": int(worker_id),
            "worker": workers_by_id.get(worker_id),
            "is_owner": worker_id in owner_worker_ids,
            "raw_leads": int(raw_by_worker.get(worker_id, 0)),
            "calculated_leads": int(counted_by_worker.get(worker_id, 0)),
            "subscriber_join_events": int(subscriber["joins_by_worker"].get(worker_id, 0)),
            "subscriber_final_quantity": int(subscriber["final_by_worker"].get(worker_id, [0, 0])[0]),
            "subscriber_final_cents": int(subscriber["final_by_worker"].get(worker_id, [0, 0])[1]),
            "exact": worker_id not in approximate_worker_ids,
        }
        for worker_id in worker_ids
    ]
    worker_rows.sort(
        key=lambda row: (
            -(
                int(row["calculated_leads"])
                + int(row["subscriber_final_quantity"])
                + int(row["subscriber_join_events"])
            ),
            -int(row["raw_leads"]),
            int(row["worker_id"]),
        )
    )

    return {
        "raw_leads": int(sum(raw_by_offer.values())),
        "calculated_leads": int(sum(counted_by_offer.values())),
        "owner_leads": int(sum(owner_counted_by_offer.values())),
        "calculated_leads_exact": not bool(approximate_offer_ids),
        "active_workers": int(len(counted_by_worker)),
        "projects_with_leads": int(len(counted_by_offer)),
        "subscriber_join_events": int(subscriber["join_events"]),
        "subscriber_join_users": int(subscriber["join_users"]),
        "subscriber_leave_events": int(subscriber["leave_events"]),
        "subscriber_final_quantity": int(subscriber["final_quantity"]),
        "subscriber_final_cents": int(subscriber["final_cents"]),
        "subscriber_provisional_quantity": int(subscriber["provisional_quantity"]),
        "subscriber_provisional_cents": int(subscriber["provisional_cents"]),
        "active_subscriber_workers": int(subscriber["active_workers"]),
        "projects_with_subscribers": int(subscriber["projects"]),
        "workers_created": count_where(Worker, Worker.created_at),
        "workers_approved": count_where(Worker, Worker.approved_at, Worker.approved_at.is_not(None)),
        "offers_started": count_where(
            Offer,
            Offer.start_at,
            Offer.auto_start_queued == False,  # noqa: E712
        ),
        "offers_stopped": count_where(
            Offer,
            Offer.stop_at,
            Offer.stop_at.is_not(None),
            Offer.auto_start_queued == False,  # noqa: E712
        ),
        "workers_total": count_where(Worker),
        "workers_approved_total": count_where(
            Worker,
            None,
            Worker.is_approved == True,  # noqa: E712
            Worker.is_blocked == False,  # noqa: E712
        ),
        "offers_total": count_where(
            Offer,
            None,
            Offer.auto_start_queued == False,  # noqa: E712
        ),
        "offers_active_total": count_where(
            Offer,
            None,
            Offer.is_open == True,  # noqa: E712
            Offer.auto_start_queued == False,  # noqa: E712
        ),
        "payment_created_count": payment_created_count,
        "payment_created_cents": payment_created_cents,
        "paid_count": paid_count,
        "paid_cents": paid_cents,
        "rejected_count": rejected_count,
        "rejected_cents": rejected_cents,
        "pending_now_count": pending_now_count,
        "pending_now_cents": pending_now_cents,
        "project_rows": project_rows,
        "worker_rows": worker_rows,
    }


def get_admin_global_oldest_timestamp(
    s,
    *,
    exclude_worker_tg_ids: Iterable[int] | None = None,
) -> datetime | None:
    """Return the oldest analytics fact with a fixed number of scalar reads."""
    excluded_tg_ids = _normalized_tg_ids(exclude_worker_tg_ids)
    excluded_worker_ids = (
        select(Worker.id).where(Worker.tg_id.in_(excluded_tg_ids))
        if excluded_tg_ids
        else None
    )
    eligible_offer_ids = select(Offer.id).where(
        Offer.auto_start_queued == False  # noqa: E712
    )

    def oldest_worker_fact(
        timestamp_column,
        worker_id_column,
        offer_id_column=None,
    ):
        query = select(func.min(timestamp_column))
        if excluded_worker_ids is not None:
            query = query.where(worker_id_column.not_in(excluded_worker_ids))
        if offer_id_column is not None:
            query = query.where(offer_id_column.in_(eligible_offer_ids))
        return s.scalar(query)

    worker_created_query = select(func.min(Worker.created_at))
    worker_approved_query = select(func.min(Worker.approved_at))
    if excluded_tg_ids:
        worker_created_query = worker_created_query.where(Worker.tg_id.not_in(excluded_tg_ids))
        worker_approved_query = worker_approved_query.where(Worker.tg_id.not_in(excluded_tg_ids))
    subscriber_final_oldest_query = (
        select(func.min(SubscriberProjectFinal.stop_at))
        .join(
            SubscriberProjectFinalLine,
            SubscriberProjectFinalLine.final_id == SubscriberProjectFinal.id,
        )
        .where(SubscriberProjectFinalLine.offer_id.in_(eligible_offer_ids))
    )
    if excluded_worker_ids is not None:
        subscriber_final_oldest_query = subscriber_final_oldest_query.where(
            SubscriberProjectFinalLine.worker_id.not_in(excluded_worker_ids)
        )
    candidates = [
        oldest_worker_fact(Lead.created_at, Lead.worker_id, Lead.offer_id),
        oldest_worker_fact(
            OfferWorkerFinalLead.created_at,
            OfferWorkerFinalLead.worker_id,
            OfferWorkerFinalLead.offer_id,
        ),
        oldest_worker_fact(
            OfferWorkerFinal.created_at,
            OfferWorkerFinal.worker_id,
            OfferWorkerFinal.offer_id,
        ),
        s.scalar(worker_created_query),
        s.scalar(worker_approved_query),
        s.scalar(
            select(func.min(Offer.start_at)).where(
                Offer.auto_start_queued == False  # noqa: E712
            )
        ),
        s.scalar(
            select(func.min(Offer.stop_at)).where(
                Offer.auto_start_queued == False  # noqa: E712
            )
        ),
        oldest_worker_fact(Payment.created_at, Payment.worker_id),
        oldest_worker_fact(Payment.processed_at, Payment.worker_id),
        oldest_worker_fact(
            MembershipEpisode.joined_at,
            MembershipEpisode.worker_id,
            MembershipEpisode.offer_id,
        ),
        s.scalar(subscriber_final_oldest_query),
    ]
    normalized = [_to_utc_aware(value) for value in candidates if value is not None]
    return min(normalized) if normalized else None


def build_admin_global_ledger(s) -> dict[str, object]:
    """Load the source data used by the administrator-wide analytics pages.

    Effective applications are kept separately from raw database rows.  This
    lets the global screens use the same last-link and stopped-offer rules as
    the rest of the bot. Payment facts are retained only for the dedicated
    payout page.
    """
    effective_lead_ledger = build_admin_effective_lead_ledger(s)

    raw_lead_events: list[dict[str, object]] = []
    raw_lead_rows = s.execute(
        select(Lead.id, Lead.offer_id, Lead.worker_id, Lead.created_at)
        .where(Lead.offer_id.is_not(None), Lead.worker_id.is_not(None))
        .order_by(Lead.created_at.asc(), Lead.id.asc())
    ).all()
    for lead_id, offer_id, worker_id, created_at in raw_lead_rows:
        created_at_utc = _to_utc_aware(created_at)
        if created_at_utc is None:
            continue
        raw_lead_events.append({
            "id": int(lead_id or 0),
            "offer_id": int(offer_id),
            "worker_id": int(worker_id),
            "ts": created_at_utc,
        })

    return {
        "effective": effective_lead_ledger,
        "raw_lead_events": raw_lead_events,
        "workers": list(s.scalars(select(Worker).order_by(Worker.id.asc())).all()),
        "payments": list(s.scalars(select(Payment).order_by(Payment.id.asc())).all()),
    }


def admin_global_snapshot_from_ledger(
    ledger: dict[str, object],
    *,
    start_utc: datetime | None = None,
    end_utc: datetime | None = None,
) -> dict[str, object]:
    """Build an auditable admin snapshot for an inclusive/exclusive window.

    The returned dictionaries are deliberately presentation-neutral. This lets
    the Telegram UI render compact dashboards and table pages without
    reimplementing counting rules in handlers.
    """
    effective_ledger = dict(ledger.get("effective") or {})
    offers_by_id = {
        int(offer_id): offer
        for offer_id, offer in dict(effective_ledger.get("offers_by_id") or {}).items()
        if not bool(getattr(offer, "auto_start_queued", False))
    }
    workers = list(ledger.get("workers") or [])
    payments = list(ledger.get("payments") or [])

    raw_events = [
        event for event in list(ledger.get("raw_lead_events") or [])
        if int(event.get("offer_id") or 0) in offers_by_id
        and _in_analytics_window(event.get("ts"), start_utc, end_utc)
    ]
    counted_events = [
        event for event in list(effective_ledger.get("lead_events") or [])
        if int(event.get("offer_id") or 0) in offers_by_id
        and _in_analytics_window(event.get("ts"), start_utc, end_utc)
    ]

    raw_by_offer: dict[int, int] = defaultdict(int)
    raw_by_worker: dict[int, int] = defaultdict(int)
    for event in raw_events:
        raw_by_offer[int(event["offer_id"])] += 1
        raw_by_worker[int(event["worker_id"])] += 1

    counted_by_offer: dict[int, int] = defaultdict(int)
    counted_by_worker: dict[int, int] = defaultdict(int)
    earned_by_offer: dict[int, int] = defaultdict(int)
    approximate_offer_ids: set[int] = set()
    approximate_worker_ids: set[int] = set()
    for event in counted_events:
        offer_id = int(event["offer_id"])
        worker_id = int(event["worker_id"])
        event_count = max(int(event.get("event_count") or 1), 0)
        counted_by_offer[offer_id] += event_count
        counted_by_worker[worker_id] += event_count
        earned_by_offer[offer_id] += int(event.get("worker_rate_cents") or 0)
        if bool(event.get("synthetic")):
            approximate_offer_ids.add(offer_id)
            approximate_worker_ids.add(worker_id)
    for item in list(effective_ledger.get("correction_ranges") or []):
        offer_id = int(item.get("offer_id") or 0)
        worker_id = int(item.get("worker_id") or 0)
        if offer_id in offers_by_id and _correction_range_is_approximate(item, start_utc, end_utc):
            approximate_offer_ids.add(offer_id)
            approximate_worker_ids.add(worker_id)

    payment_created = [
        payment for payment in payments
        if _in_analytics_window(getattr(payment, "created_at", None), start_utc, end_utc)
    ]
    paid_in_period = [
        payment for payment in payments
        if str(getattr(payment, "status", "") or "") == "paid"
        and _in_analytics_window(
            getattr(payment, "processed_at", None) or getattr(payment, "created_at", None),
            start_utc,
            end_utc,
        )
    ]
    rejected_in_period = [
        payment for payment in payments
        if str(getattr(payment, "status", "") or "") in {"declined", "rejected"}
        and _in_analytics_window(
            getattr(payment, "processed_at", None) or getattr(payment, "created_at", None),
            start_utc,
            end_utc,
        )
    ]
    pending_now = [
        payment for payment in payments
        if str(getattr(payment, "status", "") or "") == "pending"
    ]
    workers_by_id = {int(getattr(worker, "id")): worker for worker in workers}
    active_worker_ids = set(counted_by_worker)
    used_offer_ids = set(counted_by_offer)
    period_worker_created = [
        worker for worker in workers
        if _in_analytics_window(getattr(worker, "created_at", None), start_utc, end_utc)
    ]
    period_worker_approved = [
        worker for worker in workers
        if _in_analytics_window(getattr(worker, "approved_at", None), start_utc, end_utc)
    ]
    offers = [
        offer
        for offer in list(effective_ledger.get("offers") or [])
        if not bool(getattr(offer, "auto_start_queued", False))
    ]
    period_offer_started = [
        offer for offer in offers
        if _in_analytics_window(getattr(offer, "start_at", None), start_utc, end_utc)
    ]
    period_offer_stopped = [
        offer for offer in offers
        if _in_analytics_window(getattr(offer, "stop_at", None), start_utc, end_utc)
    ]

    project_ids = sorted(int(offer_id) for offer_id in offers_by_id)
    project_rows: list[dict[str, object]] = []
    for offer_id in project_ids:
        offer = offers_by_id.get(int(offer_id))
        leads_count = int(counted_by_offer.get(int(offer_id), 0) or 0)
        price_cents = max(int(getattr(offer, "price_uah", 0) or 0), 0)
        project_rows.append({
            "offer_id": int(offer_id),
            "offer_title": str(getattr(offer, "title", "Проект") or "Проект"),
            "is_open": bool(getattr(offer, "is_open", False)),
            "raw_leads": int(raw_by_offer.get(int(offer_id), 0) or 0),
            "calculated_leads": leads_count,
            "price_cents": price_cents,
            "owed_cents": int(earned_by_offer.get(int(offer_id), 0)),
            "exact": int(offer_id) not in approximate_offer_ids,
        })
    project_rows.sort(
        key=lambda row: (
            -int(row["calculated_leads"]),
            -int(row["raw_leads"]),
            int(row["offer_id"]),
        )
    )

    worker_ids = sorted(set(raw_by_worker) | set(counted_by_worker))
    worker_rows: list[dict[str, object]] = []
    for worker_id in worker_ids:
        worker = workers_by_id.get(int(worker_id))
        worker_rows.append({
            "worker_id": int(worker_id),
            "worker": worker,
            "raw_leads": int(raw_by_worker.get(int(worker_id), 0) or 0),
            "calculated_leads": int(counted_by_worker.get(int(worker_id), 0) or 0),
            "exact": int(worker_id) not in approximate_worker_ids,
        })
    worker_rows.sort(
        key=lambda row: (
            -int(row["calculated_leads"]),
            -int(row["raw_leads"]),
            int(row["worker_id"]),
        )
    )

    def _money_total(items: list[object]) -> int:
        return int(sum(int(getattr(item, "amount_uah", 0) or 0) for item in items))

    return {
        "raw_leads": int(len(raw_events)),
        "calculated_leads": int(sum(
            max(int(event.get("event_count") or 1), 0)
            for event in counted_events
        )),
        "calculated_leads_exact": not bool(approximate_offer_ids),
        "active_workers": int(len(active_worker_ids)),
        "projects_with_leads": int(len(used_offer_ids)),
        "workers_created": int(len(period_worker_created)),
        "workers_approved": int(len(period_worker_approved)),
        "offers_started": int(len(period_offer_started)),
        "offers_stopped": int(len(period_offer_stopped)),
        "workers_total": int(len(workers)),
        "workers_approved_total": int(sum(
            bool(getattr(worker, "is_approved", False))
            and not bool(getattr(worker, "is_blocked", False))
            for worker in workers
        )),
        "offers_total": int(len(offers)),
        "offers_active_total": int(sum(bool(getattr(offer, "is_open", False)) for offer in offers)),
        "payment_created_count": int(len(payment_created)),
        "payment_created_cents": _money_total(payment_created),
        "paid_count": int(len(paid_in_period)),
        "paid_cents": _money_total(paid_in_period),
        "rejected_count": int(len(rejected_in_period)),
        "rejected_cents": _money_total(rejected_in_period),
        "pending_now_count": int(len(pending_now)),
        "pending_now_cents": _money_total(pending_now),
        "project_rows": project_rows,
        "worker_rows": worker_rows,
    }


def get_worker_diagnostic_snapshot(
    s,
    worker_id: int,
    *,
    balance_resolver: Callable[[object, int], int] | None = None,
) -> dict[str, object]:
    profile_snapshot = get_worker_profile_snapshot(s, int(worker_id), balance_resolver=balance_resolver)
    offer_ids = sorted({*profile_snapshot["raw_leads_by_offer"].keys(), *profile_snapshot["effective_leads_by_offer"].keys()})
    offers = {}
    if offer_ids:
        offers = {
            int(ofr.id): ofr
            for ofr in s.scalars(select(Offer).where(Offer.id.in_(offer_ids))).all()
        }

    pricing_by_offer = get_worker_effective_pricing_by_offer(s, int(worker_id), offer_ids=offer_ids)
    per_offer: list[dict[str, object]] = []
    for offer_id in offer_ids:
        raw_leads = int(profile_snapshot["raw_leads_by_offer"].get(offer_id, 0) or 0)
        effective_leads = int(profile_snapshot["effective_leads_by_offer"].get(offer_id, 0) or 0)
        per_offer.append({
            "offer_id": int(offer_id),
            "offer_title": getattr(offers.get(offer_id), "title", None),
            "raw_leads": raw_leads,
            "effective_leads": effective_leads,
            "earned_by_leads_cents": int(pricing_by_offer.get(offer_id, {}).get("amount_cents") or 0),
        })

    return {
        **profile_snapshot,
        "per_offer": per_offer,
    }


def get_offer_diagnostic_snapshot(s, offer_id: int) -> dict[str, object]:
    raw_by_pair = get_raw_leads_by_pair(s, offer_id=int(offer_id))
    effective_by_pair = get_effective_leads_by_pair(s, offer_id=int(offer_id))
    worker_ids = sorted({int(worker_id) for worker_id, _offer_id in set(raw_by_pair) | set(effective_by_pair)})
    rows: list[dict[str, object]] = []
    for worker_id in worker_ids:
        raw_leads = int(raw_by_pair.get((int(worker_id), int(offer_id)), 0) or 0)
        effective_leads = int(effective_by_pair.get((int(worker_id), int(offer_id)), raw_leads) or 0)
        rows.append({
            "worker_id": int(worker_id),
            "raw_leads": raw_leads,
            "effective_leads": effective_leads,
        })
    return {
        "offer_id": int(offer_id),
        "raw_total_leads": int(sum(int(item["raw_leads"] or 0) for item in rows)),
        "effective_total_leads": int(sum(int(item["effective_leads"] or 0) for item in rows)),
        "per_worker": rows,
    }
