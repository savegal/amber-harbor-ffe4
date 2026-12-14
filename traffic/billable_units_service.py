"""Typed financial facade for join-request and subscriber offers."""

from __future__ import annotations

from datetime import datetime, timezone
from dataclasses import dataclass
import hashlib
import json
from typing import Any, Iterable

from sqlalchemy import case, func, select

from db import (
    Offer,
    OfferWorkerRateOverride,
    SubscriberCountCorrection,
    SubscriberFinalDiscrepancy,
    SubscriberParticipation,
    SubscriberProjectFinal,
    SubscriberProjectFinalLine,
)
from stats_service import (
    get_effective_pricing_by_pair as get_lead_pricing_by_pair,
    get_worker_effective_pricing_by_offer as get_worker_lead_pricing_by_offer,
)


BILLING_JOIN_REQUEST = "join_request"
BILLING_SUBSCRIBER = "subscriber"
SUBSCRIBER_CORRECTION_REASONS = {
    "bad_audience",
    "review_clarification",
    "correction_fix",
    "other",
}


class SubscriberCountCorrectionError(ValueError):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = str(code)


@dataclass(frozen=True)
class SubscriberCorrectionPreview:
    offer_id: int
    worker_id: int
    worker_offer_link_id: int
    baseline_count: int
    baseline_amount_cents: int
    previous_count: int
    previous_amount_cents: int
    accepted_count: int
    accepted_amount_cents: int
    rate_cents: int | None
    final_version: int
    correction_revision: int
    finance_state: str
    payment_ids: tuple[int, ...]


def billing_basis_of(offer: Offer | None) -> str:
    value = str(getattr(offer, "billing_basis", BILLING_JOIN_REQUEST) or BILLING_JOIN_REQUEST)
    return value if value in {BILLING_JOIN_REQUEST, BILLING_SUBSCRIBER} else BILLING_JOIN_REQUEST


def unit_label(billing_basis: str, quantity: int = 0) -> str:
    if billing_basis == BILLING_SUBSCRIBER:
        n = abs(int(quantity or 0)) % 100
        last = n % 10
        return "подписчик" if last == 1 and n != 11 else ("подписчика" if last in {2, 3, 4} and n not in {12, 13, 14} else "подписчиков")
    n = abs(int(quantity or 0)) % 100
    last = n % 10
    return "заявка" if last == 1 and n != 11 else ("заявки" if last in {2, 3, 4} and n not in {12, 13, 14} else "заявок")


def _subscriber_correction_map(s, offer_id: int, worker_id: int) -> tuple[dict[int | None, SubscriberCountCorrection], int]:
    rows = s.scalars(
        select(SubscriberCountCorrection)
        .where(SubscriberCountCorrection.offer_id == int(offer_id))
        .where(SubscriberCountCorrection.worker_id == int(worker_id))
        .order_by(SubscriberCountCorrection.correction_revision.asc(), SubscriberCountCorrection.id.asc())
    ).all()
    latest: dict[int | None, SubscriberCountCorrection] = {}
    revision = 0
    for row in rows:
        key = int(row.worker_offer_link_id) if row.worker_offer_link_id is not None else None
        latest[key] = row
        revision = max(revision, int(row.correction_revision or 0))
    return latest, revision


def _subscriber_summary(s, worker_id: int, offer: Offer) -> dict[str, Any]:
    offer_id = int(offer.id)
    if bool(offer.is_open):
        rate_value = case(
            (SubscriberParticipation.rate_cents < 0, 0),
            else_=func.coalesce(SubscriberParticipation.rate_cents, 0),
        )
        quantity, amount, min_rate, max_rate, pricing_version = s.execute(
            select(
                func.count(SubscriberParticipation.id),
                func.coalesce(func.sum(rate_value), 0),
                func.min(rate_value),
                func.max(rate_value),
                func.coalesce(func.max(SubscriberParticipation.rate_version), 1),
            )
            .where(SubscriberParticipation.offer_id == offer_id)
            .where(SubscriberParticipation.current_worker_id == int(worker_id))
            .where(SubscriberParticipation.is_billable == True)  # noqa: E712
        ).one()
        return {
            "billing_basis": BILLING_SUBSCRIBER,
            "quantity": int(quantity),
            "gross_cents": int(amount),
            "amount_cents": int(amount),
            "leads": int(quantity),  # compatibility for legacy payment builders
            "single_rate_cents": int(min_rate) if min_rate is not None and min_rate == max_rate else None,
            "rate_basis": "episode_snapshot",
            "is_final": False,
            "as_of": datetime.now(timezone.utc),
            "final_version": None,
            "pricing_version": max(int(pricing_version or 1), 1),
            "correction_revision": 0,
            "membership_quality": "live_events",
            "blocking_reasons": ["subscriber_result_is_provisional"],
        }

    final = s.scalar(
        select(SubscriberProjectFinal)
        .where(SubscriberProjectFinal.offer_id == offer_id)
        .limit(1)
    )
    if final is None:
        return {
            "billing_basis": BILLING_SUBSCRIBER,
            "quantity": 0,
            "gross_cents": 0,
            "amount_cents": 0,
            "leads": 0,
            "single_rate_cents": None,
            "rate_basis": "missing_final",
            "is_final": False,
            "as_of": getattr(offer, "stop_at", None),
            "final_version": None,
            "pricing_version": int(getattr(offer, "billing_rule_version", 1) or 1),
            "correction_revision": 0,
            "membership_quality": "unknown",
            "blocking_reasons": ["subscriber_final_missing"],
        }
    amount_value = case(
        (SubscriberProjectFinalLine.amount_cents < 0, 0),
        else_=func.coalesce(SubscriberProjectFinalLine.amount_cents, 0),
    )
    rate_value = case(
        (SubscriberProjectFinalLine.rate_cents < 0, 0),
        else_=func.coalesce(SubscriberProjectFinalLine.rate_cents, 0),
    )
    grouped_lines = s.execute(
        select(
            SubscriberProjectFinalLine.worker_offer_link_id,
            func.count(SubscriberProjectFinalLine.id),
            func.coalesce(func.sum(amount_value), 0),
            func.min(rate_value),
            func.max(rate_value),
        )
        .where(SubscriberProjectFinalLine.final_id == int(final.id))
        .where(SubscriberProjectFinalLine.worker_id == int(worker_id))
        .group_by(SubscriberProjectFinalLine.worker_offer_link_id)
    ).all()
    quantity = 0
    amount = 0
    min_rate = max_rate = None
    baseline_by_link: dict[int | None, tuple[int, int]] = {}
    for link_id, count, subtotal, group_min_rate, group_max_rate in grouped_lines:
        key = int(link_id) if link_id is not None else None
        baseline_by_link[key] = (int(count), int(subtotal or 0))
        quantity += int(count)
        amount += int(subtotal or 0)
        if group_min_rate is not None:
            min_rate = int(group_min_rate) if min_rate is None else min(min_rate, int(group_min_rate))
            max_rate = int(group_max_rate) if max_rate is None else max(max_rate, int(group_max_rate))
    corrections, correction_revision = _subscriber_correction_map(s, offer_id, int(worker_id))
    if corrections:
        for link_key, correction in corrections.items():
            baseline_count, baseline_amount = baseline_by_link.get(link_key, (0, 0))
            quantity -= baseline_count
            amount -= baseline_amount
            quantity += max(int(correction.accepted_count or 0), 0)
            amount += max(int(correction.accepted_amount_cents or 0), 0)
    rate_override = s.scalar(
        select(OfferWorkerRateOverride)
        .where(OfferWorkerRateOverride.offer_id == offer_id)
        .where(OfferWorkerRateOverride.worker_id == int(worker_id))
        .limit(1)
    )
    override_rate_cents = (
        max(int(rate_override.rate_uah or 0), 0)
        if rate_override is not None else None
    )
    if override_rate_cents is not None:
        amount = max(int(quantity), 0) * int(override_rate_cents)
    blocking = []
    if str(final.status or "") != "ready":
        blocking.append(str(final.blocking_reason or "subscriber_final_not_ready"))
    discrepancy_count = int(
        s.scalar(
            select(func.count(SubscriberFinalDiscrepancy.id)).where(
                SubscriberFinalDiscrepancy.offer_id == int(offer_id),
                SubscriberFinalDiscrepancy.status == "open",
            )
        ) or 0
    )
    if discrepancy_count:
        blocking.append(f"subscriber_final_discrepancies:{discrepancy_count}")
    return {
        "billing_basis": BILLING_SUBSCRIBER,
        "quantity": max(int(quantity), 0),
        "gross_cents": max(int(amount), 0),
        "amount_cents": max(int(amount), 0),
        "leads": max(int(quantity), 0),  # compatibility only; callers should use quantity
        "single_rate_cents": (
            int(override_rate_cents)
            if override_rate_cents is not None
            else (min_rate if min_rate is not None and min_rate == max_rate and not corrections else None)
        ),
        "rate_basis": (
            "offer_worker_rate_override"
            if override_rate_cents is not None else "subscriber_final_lines"
        ),
        "is_final": str(final.status or "") == "ready",
        "as_of": final.stop_at,
        "final_version": int(final.version or 1),
        "pricing_version": int(final.version or 1),
        "correction_revision": int(correction_revision),
        "membership_quality": str(final.membership_quality or "unknown"),
        "blocking_reasons": blocking,
    }


def get_billable_summary(s, worker_id: int, offer_id: int, snapshot=None) -> dict[str, Any]:
    offer = s.get(Offer, int(offer_id))
    if offer is None:
        return {
            "billing_basis": BILLING_JOIN_REQUEST,
            "quantity": 0,
            "gross_cents": 0,
            "amount_cents": 0,
            "leads": 0,
            "is_final": False,
            "blocking_reasons": ["offer_missing"],
        }
    basis = billing_basis_of(offer)
    if basis == BILLING_SUBSCRIBER:
        return _subscriber_summary(s, int(worker_id), offer)

    lead = get_worker_lead_pricing_by_offer(s, int(worker_id), [int(offer_id)]).get(int(offer_id), {})
    quantity = max(int(lead.get("leads") or 0), 0)
    amount = max(int(lead.get("amount_cents") or 0), 0)
    result = dict(lead)
    result.update({
        "billing_basis": BILLING_JOIN_REQUEST,
        "quantity": quantity,
        "gross_cents": amount,
        "amount_cents": amount,
        "leads": quantity,
        "is_final": not bool(offer.is_open),
        "as_of": offer.stop_at if not bool(offer.is_open) else datetime.now(timezone.utc),
        "final_version": None,
        "pricing_version": int(lead.get("pricing_version") or 1),
        "correction_revision": int(lead.get("correction_revision") or 0),
        "membership_quality": None,
        "blocking_reasons": [],
    })
    return result


def get_worker_billable_pricing_by_offer(
    s,
    worker_id: int,
    offer_ids: Iterable[int] | None = None,
) -> dict[int, dict[str, Any]]:
    if offer_ids is None:
        # Keep the balance hot path proportional to this worker's activity;
        # loading every unrelated Offer object is both slow and observable in
        # long-lived SQLAlchemy sessions.
        lead_ids = set(
            int(value)
            for value in get_worker_lead_pricing_by_offer(
                s, int(worker_id), None
            ).keys()
        )
        subscriber_ids = {
            int(value) for value in s.scalars(
                select(SubscriberParticipation.offer_id)
                .where(SubscriberParticipation.current_worker_id == int(worker_id))
                .distinct()
            ).all()
        }
        subscriber_ids.update(
            int(value) for value in s.scalars(
                select(SubscriberProjectFinalLine.offer_id)
                .where(SubscriberProjectFinalLine.worker_id == int(worker_id))
                .distinct()
            ).all()
        )
        ids = sorted(lead_ids | subscriber_ids)
    else:
        ids = sorted({int(value) for value in offer_ids})
    return {
        offer_id: get_billable_summary(s, int(worker_id), offer_id)
        for offer_id in ids
    }


def get_billable_pricing_by_pair(
    s,
    offer_ids: Iterable[int] | None = None,
) -> dict[tuple[int, int], dict[str, Any]]:
    ids = (
        sorted({int(value) for value in offer_ids})
        if offer_ids is not None
        else [int(value) for value in s.scalars(select(Offer.id)).all()]
    )
    if not ids:
        return {}
    offers = {int(row.id): row for row in s.scalars(select(Offer).where(Offer.id.in_(ids))).all()}
    result: dict[tuple[int, int], dict[str, Any]] = {}

    lead_offer_ids = [oid for oid, offer in offers.items() if billing_basis_of(offer) == BILLING_JOIN_REQUEST]
    if lead_offer_ids:
        for pair, row in get_lead_pricing_by_pair(s, lead_offer_ids).items():
            worker_id, offer_id = int(pair[0]), int(pair[1])
            result[(worker_id, offer_id)] = get_billable_summary(s, worker_id, offer_id)

    subscriber_offer_ids = [oid for oid, offer in offers.items() if billing_basis_of(offer) == BILLING_SUBSCRIBER]
    if subscriber_offer_ids:
        subscriber_pairs = {
            (int(worker_id), int(offer_id))
            for offer_id, worker_id in s.execute(
                select(SubscriberParticipation.offer_id, SubscriberParticipation.current_worker_id)
                .where(SubscriberParticipation.offer_id.in_(subscriber_offer_ids))
                .where(SubscriberParticipation.current_worker_id.is_not(None))
                .distinct()
            ).all()
        }
        subscriber_pairs.update(
            (int(worker_id), int(offer_id))
            for offer_id, worker_id in s.execute(
                select(SubscriberProjectFinalLine.offer_id, SubscriberProjectFinalLine.worker_id)
                .where(SubscriberProjectFinalLine.offer_id.in_(subscriber_offer_ids))
                .distinct()
            ).all()
        )
        for worker_id, offer_id in sorted(subscriber_pairs):
            summary = get_billable_summary(s, worker_id, offer_id)
            if int(summary.get("quantity") or 0) > 0 or int(summary.get("amount_cents") or 0) > 0:
                result[(worker_id, offer_id)] = summary
    return result


def get_offer_unit_counts_by_worker(s, offer_id: int) -> dict[int, int]:
    return {
        int(worker_id): int(summary.get("quantity") or 0)
        for (worker_id, current_offer_id), summary in get_billable_pricing_by_pair(s, [int(offer_id)]).items()
        if int(current_offer_id) == int(offer_id)
    }


def assert_subscriber_summary_payable(summary: dict[str, Any]) -> None:
    if str(summary.get("billing_basis") or "") != BILLING_SUBSCRIBER:
        return
    reasons_list = list(summary.get("blocking_reasons") or [])
    if not bool(summary.get("is_final")) or reasons_list:
        reasons = ", ".join(str(value) for value in reasons_list)
        raise ValueError(
            "Подписной проект ещё не имеет готового финального среза"
            + (f": {reasons}" if reasons else ".")
        )


def preview_subscriber_count_correction(
    s,
    *,
    offer_id: int,
    worker_id: int,
    worker_offer_link_id: int,
    accepted_count: int,
    rate_cents: int | None = None,
) -> SubscriberCorrectionPreview:
    """Preview a financial-only correction over frozen remaining-at-stop rows."""

    offer = s.get(Offer, int(offer_id))
    if offer is None:
        raise SubscriberCountCorrectionError("offer_missing", "Проект не найден.")
    if billing_basis_of(offer) != BILLING_SUBSCRIBER:
        raise SubscriberCountCorrectionError(
            "wrong_billing_basis",
            "Эта операция доступна только для подписного проекта.",
        )
    if bool(offer.is_open) or bool(getattr(offer, "auto_start_queued", False)):
        raise SubscriberCountCorrectionError(
            "offer_not_closed",
            "Коррекция доступна только после остановки проекта.",
        )
    final = s.scalar(
        select(SubscriberProjectFinal)
        .where(SubscriberProjectFinal.offer_id == int(offer_id))
        .limit(1)
    )
    if final is None or str(final.status or "") != "ready":
        raise SubscriberCountCorrectionError(
            "final_not_ready",
            "Финальный срез подписчиков ещё не готов.",
        )
    link_id = int(worker_offer_link_id)
    amount_value = case(
        (SubscriberProjectFinalLine.amount_cents < 0, 0),
        else_=func.coalesce(SubscriberProjectFinalLine.amount_cents, 0),
    )
    rate_value = case(
        (SubscriberProjectFinalLine.rate_cents < 0, 0),
        else_=func.coalesce(SubscriberProjectFinalLine.rate_cents, 0),
    )
    baseline_count, baseline_amount, min_rate, max_rate = s.execute(
        select(
            func.count(SubscriberProjectFinalLine.id),
            func.coalesce(func.sum(amount_value), 0),
            func.min(rate_value),
            func.max(rate_value),
        )
        .where(SubscriberProjectFinalLine.final_id == int(final.id))
        .where(SubscriberProjectFinalLine.worker_id == int(worker_id))
        .where(SubscriberProjectFinalLine.worker_offer_link_id == link_id)
    ).one()
    if not baseline_count:
        raise SubscriberCountCorrectionError(
            "scope_missing",
            "В финальном срезе нет подписчиков этого траффера по выбранной ссылке.",
        )
    baseline_count = int(baseline_count)
    baseline_amount = int(baseline_amount or 0)
    final_rate_override = s.scalar(
        select(OfferWorkerRateOverride.rate_uah)
        .where(OfferWorkerRateOverride.offer_id == int(offer_id))
        .where(OfferWorkerRateOverride.worker_id == int(worker_id))
        .limit(1)
    )
    if final_rate_override is not None:
        baseline_amount = baseline_count * max(int(final_rate_override or 0), 0)
    new_count = int(accepted_count)
    if new_count < 0 or new_count > baseline_count:
        raise SubscriberCountCorrectionError(
            "outside_baseline",
            f"Укажи число от 0 до {baseline_count}.",
        )
    latest = s.scalar(
        select(SubscriberCountCorrection)
        .where(SubscriberCountCorrection.offer_id == int(offer_id))
        .where(SubscriberCountCorrection.worker_id == int(worker_id))
        .where(SubscriberCountCorrection.worker_offer_link_id == link_id)
        .order_by(
            SubscriberCountCorrection.correction_revision.desc(),
            SubscriberCountCorrection.id.desc(),
        )
        .limit(1)
    )
    previous_count = int(latest.accepted_count) if latest is not None else baseline_count
    previous_amount = int(latest.accepted_amount_cents) if latest is not None else baseline_amount
    effective_rate = (
        max(int(final_rate_override or 0), 0)
        if final_rate_override is not None
        else int(rate_cents) if rate_cents is not None
        else (int(min_rate) if min_rate is not None and min_rate == max_rate else None)
    )
    if latest is not None and final_rate_override is not None:
        previous_amount = max(int(latest.accepted_count or 0), 0) * int(effective_rate)
    if effective_rate is not None and effective_rate < 0:
        raise SubscriberCountCorrectionError("invalid_rate", "Ставка не может быть отрицательной.")
    if new_count == baseline_count:
        new_amount = baseline_amount
    elif new_count == 0:
        new_amount = 0
    elif effective_rate is None:
        raise SubscriberCountCorrectionError(
            "mixed_rates",
            "В финальном срезе разные ставки. Для частичной коррекции укажи итоговую ставку.",
        )
    else:
        new_amount = new_count * int(effective_rate)

    # Reuse the established paid/pending/claim and deduction safety contract.
    from lead_count_corrections import pair_finance_blocker

    finance = pair_finance_blocker(s, int(offer_id), int(worker_id))
    return SubscriberCorrectionPreview(
        offer_id=int(offer_id),
        worker_id=int(worker_id),
        worker_offer_link_id=link_id,
        baseline_count=baseline_count,
        baseline_amount_cents=baseline_amount,
        previous_count=previous_count,
        previous_amount_cents=previous_amount,
        accepted_count=new_count,
        accepted_amount_cents=max(int(new_amount), 0),
        rate_cents=effective_rate,
        final_version=int(final.version or 1),
        correction_revision=int(final.correction_revision or 0),
        finance_state=str(finance.state or "inconsistent"),
        payment_ids=tuple(int(value) for value in finance.payment_ids),
    )


def apply_subscriber_count_correction_tx(
    s,
    *,
    operation_key: str,
    offer_id: int,
    worker_id: int,
    worker_offer_link_id: int,
    accepted_count: int,
    reason_code: str,
    comment: str,
    admin_tg_id: int,
    rate_cents: int | None = None,
) -> tuple[SubscriberCountCorrection, SubscriberCorrectionPreview, bool]:
    """Append one idempotent correction without editing membership evidence."""

    key = str(operation_key or "").strip()
    if not key or len(key) > 64:
        raise SubscriberCountCorrectionError("invalid_operation_key", "Некорректный ключ операции.")
    request_hash = hashlib.sha256(json.dumps({
        "offer_id": int(offer_id), "worker_id": int(worker_id),
        "link_id": int(worker_offer_link_id), "count": int(accepted_count),
        "rate_cents": int(rate_cents) if rate_cents is not None else None,
        "reason": str(reason_code or "").strip(),
        "comment": " ".join(str(comment or "").split()),
        "admin_tg_id": int(admin_tg_id),
    }, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    # Serialize retries before looking up their key, including concurrent calls.
    # A successful retry still returns its original result after a later payout.
    s.scalar(select(SubscriberProjectFinal)
             .where(SubscriberProjectFinal.offer_id == int(offer_id))
             .with_for_update())
    existing = s.scalar(
        select(SubscriberCountCorrection)
        .where(SubscriberCountCorrection.operation_key == key)
        .limit(1)
    )
    if existing is not None:
        same_request = (
            int(existing.offer_id) == int(offer_id)
            and int(existing.worker_id) == int(worker_id)
            and int(existing.worker_offer_link_id or 0) == int(worker_offer_link_id or 0)
            and int(existing.accepted_count) == int(accepted_count)
            and str(existing.reason_code or "") == str(reason_code or "").strip()
            and str(existing.comment or "") == " ".join(str(comment or "").split())
            and int(existing.admin_tg_id) == int(admin_tg_id)
        )
        if existing.request_hash is not None:
            same_request = same_request and existing.request_hash == request_hash
        elif rate_cents is not None:
            # Old records did not retain the requested rate. Do not pretend
            # that an unverifiable financial input is an identical request.
            same_request = False
        if not same_request:
            raise SubscriberCountCorrectionError(
                "operation_key_conflict",
                "Этот ключ операции уже использован для другой коррекции.",
            )
        final = s.scalar(
            select(SubscriberProjectFinal)
            .where(SubscriberProjectFinal.offer_id == int(existing.offer_id))
            .limit(1)
        )
        effective_rate = (
            int(existing.accepted_amount_cents) // int(existing.accepted_count)
            if int(existing.accepted_count or 0) > 0
            and int(existing.accepted_amount_cents or 0) % int(existing.accepted_count) == 0
            else None
        )
        baseline_amount = int(
            s.scalar(
                select(func.coalesce(func.sum(SubscriberProjectFinalLine.amount_cents), 0))
                .where(SubscriberProjectFinalLine.offer_id == int(existing.offer_id))
                .where(SubscriberProjectFinalLine.worker_id == int(existing.worker_id))
                .where(
                    SubscriberProjectFinalLine.worker_offer_link_id
                    == int(existing.worker_offer_link_id)
                )
            ) or 0
        )
        # Idempotent retries must return the committed result even if a payment
        # became pending/paid after the first successful request.
        preview = SubscriberCorrectionPreview(
            offer_id=int(existing.offer_id),
            worker_id=int(existing.worker_id),
            worker_offer_link_id=int(existing.worker_offer_link_id),
            baseline_count=int(existing.baseline_count),
            baseline_amount_cents=baseline_amount,
            previous_count=int(existing.previous_count),
            previous_amount_cents=int(existing.previous_amount_cents),
            accepted_count=int(existing.accepted_count),
            accepted_amount_cents=int(existing.accepted_amount_cents),
            rate_cents=effective_rate,
            final_version=int(getattr(final, "version", 1) or 1),
            correction_revision=int(existing.correction_revision or 0),
            finance_state="idempotent",
            payment_ids=(),
        )
        return existing, preview, True

    reason = str(reason_code or "").strip()
    normalized_comment = " ".join(str(comment or "").split())
    if reason not in SUBSCRIBER_CORRECTION_REASONS:
        raise SubscriberCountCorrectionError("invalid_reason", "Выбери причину коррекции.")
    if len(normalized_comment) > 500:
        raise SubscriberCountCorrectionError("comment_too_long", "Комментарий может содержать до 500 символов.")
    if reason == "other" and not normalized_comment:
        raise SubscriberCountCorrectionError("comment_required", "Для другой причины добавь комментарий.")

    final = s.scalar(
        select(SubscriberProjectFinal)
        .where(SubscriberProjectFinal.offer_id == int(offer_id))
        .with_for_update()
    )
    if final is None:
        raise SubscriberCountCorrectionError("final_missing", "Финальный срез не найден.")
    preview = preview_subscriber_count_correction(
        s,
        offer_id=int(offer_id),
        worker_id=int(worker_id),
        worker_offer_link_id=int(worker_offer_link_id),
        accepted_count=int(accepted_count),
        rate_cents=rate_cents,
    )
    if preview.finance_state == "pending":
        raise SubscriberCountCorrectionError("payment_pending", "Чек уже находится на проверке.")
    if preview.finance_state == "paid":
        raise SubscriberCountCorrectionError("payment_paid", "Проект уже финансово закрыт.")
    if preview.finance_state != "clear":
        raise SubscriberCountCorrectionError(
            "finance_inconsistent",
            "Финансовые связи проекта противоречивы; коррекция остановлена.",
        )
    revision = max(int(final.correction_revision or 0) + 1, 1)
    row = SubscriberCountCorrection(
        operation_key=key,
        request_hash=request_hash,
        offer_id=int(offer_id),
        worker_id=int(worker_id),
        worker_offer_link_id=int(worker_offer_link_id),
        baseline_count=int(preview.baseline_count),
        previous_count=int(preview.previous_count),
        accepted_count=int(preview.accepted_count),
        previous_amount_cents=int(preview.previous_amount_cents),
        accepted_amount_cents=int(preview.accepted_amount_cents),
        correction_revision=revision,
        reason_code=reason,
        comment=normalized_comment,
        admin_tg_id=int(admin_tg_id),
    )
    final.correction_revision = revision
    s.add_all((row, final))
    s.flush()
    # Every process must invalidate money snapshots from the same committed
    # revision, just as it does for request corrections and final rate changes.
    from lead_count_corrections import bump_calculation_revision_tx
    bump_calculation_revision_tx(s)
    return row, preview, False
