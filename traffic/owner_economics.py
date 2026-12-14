"""Owner-only customer price and calculated project profit.

This module deliberately consumes the existing billable-unit ledgers.  It
never updates worker rates, payments, leads or subscriber finals.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timezone
from typing import Any, Iterable

from sqlalchemy import BigInteger, and_, case, cast, func, literal, select, update

from billable_units_service import BILLING_SUBSCRIBER, get_billable_pricing_by_pair
from db import Offer, OfferCustomerRateRevision, SubscriberFinalDiscrepancy, SubscriberProjectFinal, Worker
from stats_service import build_admin_global_snapshot, get_effective_pricing_by_pair, _effective_lead_count_events_subquery


MAX_CUSTOMER_RATE_CENTS = 2_147_483_647


def owner_billable_pricing(offer: Offer, summary: dict[str, Any]) -> dict[str, Any]:
    """Price only the owner's billable units; keep eligibility and quantities.

    Worker event prices remain intact for historical evidence. Payments already
    made retain their recorded amounts; callers subtract those separately.
    A missing customer price must never silently fall back to a worker rate.
    """
    result = dict(summary)
    quantity = max(int(result.get("quantity", result.get("leads", 0)) or 0), 0)
    rate = offer.customer_rate_cents
    rate = validate_customer_rate_cents(int(rate)) if rate is not None else None
    amount = quantity * int(rate or 0)
    reasons = list(result.get("blocking_reasons") or [])
    missing = bool(quantity and rate is None)
    if missing and "owner_customer_rate_missing" not in reasons:
        reasons.append("owner_customer_rate_missing")
    result.update(
        amount_cents=amount, gross_cents=amount, single_rate_cents=rate,
        rate_basis="customer_rate", owner_pricing=True, owner_unpriced=missing,
        blocking_reasons=reasons,
    )
    return result


def reprice_owner_worker_snapshots(s, worker_id: int, windows: dict, snapshots: dict) -> dict:
    """Display only this owner's effective traffic at customer prices."""
    source = _effective_lead_count_events_subquery()
    events = source.c
    columns = []
    for name, (start, end) in windows.items():
        bounds = and_(*(condition for condition in (
            events.event_at >= start if start is not None else literal(True),
            events.event_at < end if end is not None else literal(True),
        )))
        columns.extend((
            func.coalesce(func.sum(case((bounds,
                cast(events.event_count, BigInteger)
                * cast(func.coalesce(Offer.customer_rate_cents, 0), BigInteger)), else_=0)), 0)
                .label(f"{name}_revenue"),
            func.coalesce(func.sum(case((and_(bounds, Offer.customer_rate_cents.is_(None)),
                events.event_count), else_=0)), 0).label(f"{name}_unpriced"),
        ))
    values = s.execute(select(*columns).select_from(source)
        .join(Offer, Offer.id == events.offer_id)
        .where(events.worker_id == int(worker_id),
               func.coalesce(Offer.billing_basis, "join_request") != BILLING_SUBSCRIBER)).one()._mapping
    from billable_units_service import get_worker_billable_pricing_by_offer
    subscriber_pricing = get_worker_billable_pricing_by_offer(s, int(worker_id))
    finals = {int(offer_id): (stop_at, rate) for offer_id, stop_at, rate in s.execute(
        select(SubscriberProjectFinal.offer_id, SubscriberProjectFinal.stop_at,
               Offer.customer_rate_cents)
        .join(Offer, Offer.id == SubscriberProjectFinal.offer_id)
        .where(SubscriberProjectFinal.offer_id.in_(subscriber_pricing),
               Offer.is_open.is_(False), Offer.auto_start_queued.is_(False),
               Offer.finalization_status == "ready",
               SubscriberProjectFinal.status == "ready")).all()}
    for name, (start, end) in windows.items():
        row = snapshots[name]
        subscriber_revenue = 0
        subscriber_count = 0
        missing = bool(values[f"{name}_unpriced"])
        for offer_id, pricing in subscriber_pricing.items():
            if (pricing.get("billing_basis") != BILLING_SUBSCRIBER
                    or not pricing.get("is_final") or pricing.get("blocking_reasons")):
                continue
            stop_at, rate = finals.get(int(offer_id), (None, None))
            if stop_at is None:
                continue
            stop_at = stop_at.replace(tzinfo=timezone.utc) if stop_at.tzinfo is None else stop_at
            if (start is not None and stop_at < start) or (end is not None and stop_at >= end):
                continue
            quantity = int(pricing.get("quantity") or 0)
            subscriber_count += quantity
            subscriber_revenue += quantity * int(rate or 0)
            missing |= bool(quantity and rate is None)
        row["lead_earned_cents"] = int(values[f"{name}_revenue"])
        row["subscriber_earned_cents"] = subscriber_revenue
        row["subscriber_count"] = subscriber_count
        row["adjustment_cents"] = 0
        row["adjustment_positive_cents"] = row["adjustment_negative_cents"] = 0
        row["total_earned_cents"] = row["lead_earned_cents"] + subscriber_revenue
        row["owner_unpriced"] = missing
        row["owner_pricing"] = True
    return snapshots


def build_owner_global_snapshot(s, *, owner_tg_ids: Iterable[int],
                                start_utc=None, end_utc=None) -> dict:
    """One aggregate supplies all traffic and the actual non-owner costs."""
    snapshot = build_admin_global_snapshot(s, start_utc=start_utc, end_utc=end_utc,
                                           owner_tg_ids=owner_tg_ids)
    costs = {"project_rows": [dict(item,
        owed_cents=item["team_owed_cents"],
        subscriber_final_cents=item["team_subscriber_final_cents"],
        subscriber_provisional_cents=item["team_subscriber_provisional_cents"])
        for item in snapshot["project_rows"]]}
    rows = economics_from_global_snapshot(s, costs,
        include_open_subscriber_forecast=start_utc is None,
        quantity_snapshot=snapshot)
    snapshot["economics_rows"] = rows
    snapshot["owner_totals"] = economics_totals(rows)
    snapshot["owner_view"] = True
    snapshot["team_leads"] = int(snapshot["calculated_leads"]) - int(snapshot["owner_leads"])
    by_offer = {row.offer_id: row for row in rows}
    for item in snapshot["project_rows"]:
        row = by_offer[int(item["offer_id"])]
        item.update(owner_view=True, economics_status=row.status,
                    revenue_cents=row.revenue_cents, profit_cents=row.profit_cents,
                    worker_cost_cents=row.worker_cost_cents)
    return snapshot


def validate_customer_rate_cents(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("Цена заказчика должна быть целым числом копеек")
    if value < 0 or value > MAX_CUSTOMER_RATE_CENTS:
        raise ValueError("Цена заказчика вне допустимого диапазона")
    return value


def set_customer_rate_tx(
    s,
    offer: Offer,
    *,
    actor_tg_id: int,
    rate_cents: int,
    expected_old_rate_cents: int | None,
) -> bool:
    """Change a private rate in the caller's transaction with stale-form guard."""
    new_rate = validate_customer_rate_cents(rate_cents)
    previous = offer.customer_rate_cents
    if previous != expected_old_rate_cents:
        raise ValueError("Цена уже изменилась. Открой карточку проекта заново")
    if previous == new_rate:
        return False
    old_condition = (
        Offer.customer_rate_cents.is_(None)
        if expected_old_rate_cents is None
        else Offer.customer_rate_cents == int(expected_old_rate_cents)
    )
    changed = s.execute(
        update(Offer)
        .where(Offer.id == int(offer.id), old_condition)
        .values(customer_rate_cents=new_rate)
        .execution_options(synchronize_session="fetch")
    )
    if int(changed.rowcount or 0) != 1:
        raise ValueError("Цена уже изменилась. Открой карточку проекта заново")
    s.add(OfferCustomerRateRevision(
        offer_id=int(offer.id),
        actor_tg_id=int(actor_tg_id),
        old_rate_cents=previous,
        new_rate_cents=new_rate,
    ))
    from lead_count_corrections import bump_calculation_revision_tx
    bump_calculation_revision_tx(s)
    return True


@dataclass(frozen=True)
class EconomicsRow:
    offer_id: int
    title: str
    basis: str
    status: str
    quantity: int
    worker_cost_cents: int
    customer_rate_cents: int | None
    revenue_cents: int | None
    profit_cents: int | None
    exact: bool = True


def _row(
    offer: Offer,
    *,
    status: str,
    quantity: int,
    worker_cost_cents: int,
    exact: bool = True,
) -> EconomicsRow:
    rate = offer.customer_rate_cents
    rate = validate_customer_rate_cents(int(rate)) if rate is not None else None
    revenue = (
        int(quantity) * rate
        if rate is not None and status not in {"blocked", "queued", "forecast_outside_period"}
        else None
    )
    profit = revenue - int(worker_cost_cents) if revenue is not None else None
    return EconomicsRow(
        offer_id=int(offer.id),
        title=str(offer.title or f"Проект #{offer.id}"),
        basis=str(offer.billing_basis or "join_request"),
        status=status,
        quantity=max(int(quantity), 0),
        worker_cost_cents=max(int(worker_cost_cents), 0),
        customer_rate_cents=rate,
        revenue_cents=revenue,
        profit_cents=profit,
        exact=bool(exact),
    )


def economics_from_global_snapshot(
    s,
    snapshot: dict[str, object],
    *,
    include_open_subscriber_forecast: bool,
    quantity_snapshot: dict[str, object] | None = None,
) -> list[EconomicsRow]:
    """Revenue includes owners; costs come from the team-only accrual snapshot."""
    project_rows = list((quantity_snapshot if quantity_snapshot is not None else snapshot)
                        .get("project_rows") or [])
    costs_by_offer = {int(row["offer_id"]): row
                      for row in snapshot.get("project_rows") or []}
    ids = [int(row["offer_id"]) for row in project_rows]
    offers = {
        int(offer.id): offer
        for offer in s.scalars(select(Offer).where(Offer.id.in_(ids))).all()
    } if ids else {}
    disputed_ids = {
        int(offer_id)
        for offer_id in s.scalars(
            select(SubscriberFinalDiscrepancy.offer_id)
            .where(
                SubscriberFinalDiscrepancy.offer_id.in_(ids),
                SubscriberFinalDiscrepancy.status == "open",
            )
            .distinct()
        ).all()
    } if ids else set()
    result: list[EconomicsRow] = []
    for item in project_rows:
        offer = offers.get(int(item["offer_id"]))
        if offer is None:
            continue
        cost_item = costs_by_offer.get(int(offer.id), {})
        if str(offer.billing_basis or "join_request") == BILLING_SUBSCRIBER:
            if offer.is_open:
                if include_open_subscriber_forecast:
                    quantity = int(item.get("subscriber_provisional_quantity") or 0)
                    cost = int(cost_item.get("subscriber_provisional_cents") or 0)
                    status = "forecast"
                else:
                    quantity, cost, status = 0, 0, "forecast_outside_period"
            elif (
                str(offer.finalization_status or "") == "ready"
                and int(offer.id) not in disputed_ids
            ):
                quantity = int(item.get("subscriber_final_quantity") or 0)
                cost = int(cost_item.get("subscriber_final_cents") or 0)
                status = "final"
            else:
                quantity, cost, status = 0, 0, "blocked"
        else:
            quantity = int(item.get("calculated_leads") or 0)
            cost = int(cost_item.get("owed_cents") or 0)
            status = "live" if offer.is_open else "final"
        result.append(_row(
            offer,
            status=status,
            quantity=quantity,
            worker_cost_cents=cost,
            exact=bool(item.get("exact", True)) and bool(cost_item.get("exact", True)),
        ))
    return result


def economics_for_offer(
    s,
    offer: Offer,
    *,
    excluded_worker_tg_ids: Iterable[int] = (),
) -> EconomicsRow:
    """Read one project without building a global snapshot on each card open."""
    if bool(getattr(offer, "auto_start_queued", False)):
        return _row(offer, status="queued", quantity=0, worker_cost_cents=0)
    if (
        str(offer.billing_basis or "join_request") == BILLING_SUBSCRIBER
        and not offer.is_open
        and (
            str(offer.finalization_status or "") != "ready"
            or bool(s.scalar(
                select(func.count(SubscriberFinalDiscrepancy.id)).where(
                    SubscriberFinalDiscrepancy.offer_id == int(offer.id),
                    SubscriberFinalDiscrepancy.status == "open",
                )
            ))
        )
    ):
        return _row(offer, status="blocked", quantity=0, worker_cost_cents=0)
    excluded_ids = {int(value) for value in excluded_worker_tg_ids}
    excluded_workers = {
        int(worker_id)
        for worker_id in s.scalars(
            select(Worker.id).where(Worker.tg_id.in_(excluded_ids))
        ).all()
    } if excluded_ids else set()
    subscriber = str(offer.billing_basis or "join_request") == BILLING_SUBSCRIBER
    pricing = (
        get_billable_pricing_by_pair(s, [int(offer.id)])
        if subscriber else get_effective_pricing_by_pair(s, [int(offer.id)])
    )
    quantity = sum(
        int(item.get("quantity" if subscriber else "leads") or 0)
        for (worker_id, current_offer_id), item in pricing.items()
        if int(current_offer_id) == int(offer.id)
    )
    cost = sum(
        int(item.get("amount_cents") or 0)
        for (worker_id, current_offer_id), item in pricing.items()
        if int(current_offer_id) == int(offer.id) and int(worker_id) not in excluded_workers
    )
    status = (
        "forecast" if offer.is_open and str(offer.billing_basis) == BILLING_SUBSCRIBER
        else "live" if offer.is_open else "final"
    )
    return _row(offer, status=status, quantity=quantity, worker_cost_cents=cost)


def economics_totals(rows: Iterable[EconomicsRow]) -> dict[str, int]:
    """Never present a partial sum as complete when prices are missing."""
    totals = {
        "quantity": 0, "worker_cost_cents": 0, "revenue_cents": 0,
        "profit_cents": 0, "unpriced": 0, "blocked": 0, "forecast": 0,
        "approximate": 0, "priced_worker_cost_cents": 0,
    }
    for row in rows:
        if row.customer_rate_cents is None:
            totals["unpriced"] += 1
        if row.status == "queued":
            continue
        if row.status == "blocked":
            totals["blocked"] += 1
            continue
        if row.status in {"forecast", "forecast_outside_period"}:
            totals["forecast"] += 1
            continue
        if not row.exact:
            totals["approximate"] += 1
        totals["quantity"] += row.quantity
        totals["worker_cost_cents"] += row.worker_cost_cents
        if row.customer_rate_cents is None:
            continue
        totals["priced_worker_cost_cents"] += row.worker_cost_cents
        totals["revenue_cents"] += int(row.revenue_cents or 0)
        totals["profit_cents"] += int(row.profit_cents or 0)
    return totals
