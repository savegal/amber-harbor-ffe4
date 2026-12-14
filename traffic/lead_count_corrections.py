"""Safe accepted-lead corrections for immutable closed-offer link snapshots.

This module owns link identity, eligibility, absolute-count semantics and the
stable time projection.  It never edits Lead, LeadAttributionEvent or frozen
OfferWorkerFinal* rows.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
import hashlib
import json
import re
from typing import Any, Iterable
from urllib.parse import parse_qs, urlsplit

from sqlalchemy import delete, func, or_, select

from db import (
    AdminDeductionApplication,
    FinancialAdjustment,
    LeadCountCalculationRevision,
    Offer,
    OfferWorkerFinal,
    OfferWorkerFinalLead,
    OfferWorkerLinkLeadCorrection,
    OfferWorkerLinkLeadOverride,
    OfferWorkerLinkLeadProjection,
    OfferWorkerLinkLeadSource,
    OfferWorkerRateOverride,
    Payment,
    PaymentItem,
    PaymentProjectClaim,
    Worker,
    WorkerOfferLink,
)
from transition_posts import link_fingerprint, normalize_url
from utils import get_ukraine_tz


MAX_ACCEPTED_COUNT = 9_000_000_000_000_000_000
COMMENT_MAX_LENGTH = 500
# 16 keeps every callback, including a history page suffix, below Telegram's
# hard 64-byte callback_data limit even with two signed 64-bit IDs.
LINK_KEY_PREFIX_LENGTH = 16

REASON_LABELS: dict[str, str] = {
    "bad_audience": "Некачественная аудитория",
    "review_clarification": "Уточнение после проверки",
    "correction_fix": "Исправление предыдущей коррекции",
    "other": "Другая причина",
}


class LeadCountCorrectionError(ValueError):
    def __init__(self, code: str, message: str, *, context: dict[str, Any] | None = None):
        super().__init__(message)
        self.code = str(code)
        self.context = dict(context or {})


@dataclass(frozen=True)
class LinkCandidate:
    link_key: str
    link_key_prefix: str
    worker_offer_link_id: int | None
    link_url: str
    link_name: str
    source_urls: tuple[str, ...]
    source_snapshot_hash: str
    is_active: bool
    baseline_count: int
    baseline_amount_cents: int
    baseline_min_rate_cents: int
    baseline_max_rate_cents: int
    baseline_first_at: datetime
    baseline_last_at: datetime
    accepted_count: int
    revision: int
    last_correction_id: int | None
    intrinsic_rate_cents: int | None
    effective_rate_cents: int | None
    current_amount_cents: int

    @property
    def excluded_count(self) -> int:
        return max(int(self.baseline_count) - int(self.accepted_count), 0)


@dataclass(frozen=True)
class PairSnapshot:
    offer: Offer
    worker: Worker
    final: OfferWorkerFinal
    links: tuple[LinkCandidate, ...]
    pair_rate_override_cents: int | None
    baseline_count: int
    accepted_count: int
    baseline_amount_cents: int
    accepted_amount_cents: int


@dataclass(frozen=True)
class FinanceBlocker:
    state: str
    payment_ids: tuple[int, ...] = ()
    amount_cents: int = 0
    diagnostic: str = ""


@dataclass(frozen=True)
class CorrectionPreview:
    pair: PairSnapshot
    link: LinkCandidate
    new_count: int
    new_link_amount_cents: int
    new_pair_count: int
    new_pair_amount_cents: int
    rate_cents: int
    rate_basis: str
    finance: FinanceBlocker


@dataclass(frozen=True)
class ApplyResult:
    correction: OfferWorkerLinkLeadCorrection
    override: OfferWorkerLinkLeadOverride | None
    preview: CorrectionPreview | None
    idempotent: bool = False


def _utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _telegram_invite_code(value: str | None) -> str:
    raw = str(value or "").strip()
    if not raw:
        return ""
    candidate = raw if "://" in raw else f"https://{raw}" if raw.lower().startswith(("t.me/", "telegram.me/")) else raw
    try:
        parsed = urlsplit(candidate)
    except ValueError:
        parsed = None
    if parsed is not None:
        scheme = str(parsed.scheme or "").lower()
        host = str(parsed.netloc or "").lower()
        if scheme == "tg" and str(parsed.netloc or parsed.path or "").strip("/").lower() == "join":
            return str((parse_qs(parsed.query).get("invite") or [""])[0]).strip()
        if host in {"t.me", "telegram.me", "www.t.me", "www.telegram.me"}:
            path = str(parsed.path or "").strip("/")
            if path.startswith("+"):
                return path[1:]
            if path.lower().startswith("joinchat/"):
                return path.split("/", 1)[1]
    return ""


def canonical_link_key(value: str | None, *, invite_code: str | None = None) -> str:
    """Return one stable identity for equivalent Telegram invite URL forms."""
    code = str(invite_code or "").strip() or _telegram_invite_code(value)
    if code:
        material = f"telegram-invite:{code}"
        return hashlib.sha256(material.encode("utf-8")).hexdigest()
    return link_fingerprint(normalize_url(value))


def link_key_prefix(link_key: str) -> str:
    return str(link_key or "")[:LINK_KEY_PREFIX_LENGTH]


_PLAIN_INTEGER_RE = re.compile(r"(?:0|[1-9][0-9]*)\Z")
_GROUPED_INTEGER_RE = re.compile(r"[1-9][0-9]{0,2}(?:[ \u00a0\u202f][0-9]{3})+\Z")


def parse_accepted_count(text: str | None, *, baseline_count: int) -> int:
    raw = str(text or "").strip(" \t\r\n\u00a0\u202f")
    if not raw or len(raw) > 40 or not (
        _PLAIN_INTEGER_RE.fullmatch(raw) or _GROUPED_INTEGER_RE.fullmatch(raw)
    ):
        raise LeadCountCorrectionError(
            "invalid_count",
            "Введи целое неотрицательное число, например 2000 или 2 000.",
        )
    digits = raw.replace(" ", "").replace("\u00a0", "").replace("\u202f", "")
    if len(digits) > 19:
        raise LeadCountCorrectionError("count_too_large", "Число слишком большое.")
    value = int(digits)
    baseline = max(int(baseline_count or 0), 0)
    if value > MAX_ACCEPTED_COUNT or value > baseline:
        raise LeadCountCorrectionError(
            "above_baseline",
            f"В боте по этой ссылке зафиксировано {baseline} заявок. Укажи число от 0 до {baseline}.",
            context={"baseline_count": baseline},
        )
    return value


def validate_reason(reason_code: str, comment: str | None) -> tuple[str, str]:
    reason = str(reason_code or "").strip()
    normalized_comment = " ".join(str(comment or "").split())
    if reason not in REASON_LABELS:
        raise LeadCountCorrectionError("invalid_reason", "Выбери причину коррекции ещё раз.")
    if len(normalized_comment) > COMMENT_MAX_LENGTH:
        raise LeadCountCorrectionError(
            "comment_too_long", f"Комментарий может содержать не более {COMMENT_MAX_LENGTH} символов."
        )
    if reason == "other" and not normalized_comment:
        raise LeadCountCorrectionError("comment_required", "Для другой причины добавь короткий комментарий.")
    return reason, normalized_comment


def _source_hash(source_urls: Iterable[str]) -> str:
    payload = json.dumps(sorted(set(str(value) for value in source_urls)), ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _worker_label(worker: Worker) -> str:
    username = str(getattr(worker, "username", "") or "").strip().lstrip("@")
    if username:
        return f"@{username}"
    return str(getattr(worker, "display_name", "") or f"Траффер #{int(worker.id)}")


def load_pair_snapshot(s, offer_id: int, worker_id: int) -> PairSnapshot:
    offer_id = int(offer_id)
    worker_id = int(worker_id)
    offer = s.get(Offer, offer_id)
    worker = s.get(Worker, worker_id)
    if offer is None or worker is None:
        raise LeadCountCorrectionError("not_found", "Проект или траффер больше не найдены.")
    if str(getattr(offer, "billing_basis", "join_request") or "join_request") != "join_request":
        raise LeadCountCorrectionError(
            "wrong_billing_basis",
            "Этот экран корректирует только заявки. Для подписного проекта используй коррекцию подписчиков при остановке.",
        )
    if bool(offer.is_open) or bool(getattr(offer, "auto_start_queued", False)):
        raise LeadCountCorrectionError("offer_not_closed", "Коррекция доступна только после завершения проекта.")
    final = s.scalar(
        select(OfferWorkerFinal).where(
            OfferWorkerFinal.offer_id == offer_id,
            OfferWorkerFinal.worker_id == worker_id,
        )
    )
    if final is None or not bool(final.snapshot_complete):
        raise LeadCountCorrectionError(
            "snapshot_incomplete",
            "Для этой пары нет полного финального снимка. Точная коррекция недоступна.",
        )
    frozen_total = int(s.scalar(
        select(func.count(OfferWorkerFinalLead.id)).where(
            OfferWorkerFinalLead.offer_id == offer_id,
            OfferWorkerFinalLead.worker_id == worker_id,
        )
    ) or 0)
    if frozen_total != max(int(final.raw_leads or 0), 0):
        raise LeadCountCorrectionError(
            "snapshot_incomplete",
            "Финальный снимок не совпадает с исходным итогом. Коррекция остановлена.",
        )

    grouped_rows = s.execute(
        select(
            OfferWorkerFinalLead.invited_by_link,
            func.count(OfferWorkerFinalLead.id),
            func.coalesce(func.sum(OfferWorkerFinalLead.worker_price_uah), 0),
            func.min(OfferWorkerFinalLead.worker_price_uah),
            func.max(OfferWorkerFinalLead.worker_price_uah),
            func.min(OfferWorkerFinalLead.created_at),
            func.max(OfferWorkerFinalLead.created_at),
        )
        .where(
            OfferWorkerFinalLead.offer_id == offer_id,
            OfferWorkerFinalLead.worker_id == worker_id,
        )
        .group_by(OfferWorkerFinalLead.invited_by_link)
    ).all()
    if any(not str(url or "").strip() and int(count or 0) > 0 for url, count, *_rest in grouped_rows):
        raise LeadCountCorrectionError(
            "link_breakdown_incomplete",
            "В финальном снимке есть заявки без определённой ссылки. Коррекция по ссылке недоступна.",
        )

    ownership: dict[str, set[int]] = defaultdict(set)
    for owner_id, source_url in s.execute(
        select(OfferWorkerFinalLead.worker_id, OfferWorkerFinalLead.invited_by_link)
        .where(OfferWorkerFinalLead.offer_id == offer_id)
        .group_by(OfferWorkerFinalLead.worker_id, OfferWorkerFinalLead.invited_by_link)
    ).all():
        key = canonical_link_key(source_url)
        if key and owner_id is not None:
            ownership[key].add(int(owner_id))

    issued_rows = s.scalars(
        select(WorkerOfferLink)
        .where(WorkerOfferLink.offer_id == offer_id, WorkerOfferLink.worker_id == worker_id)
        .order_by(WorkerOfferLink.id.asc())
    ).all()
    issued_by_key: dict[str, WorkerOfferLink] = {}
    for row in issued_rows:
        key = canonical_link_key(row.invite_link, invite_code=row.invite_code)
        if key and key not in issued_by_key:
            issued_by_key[key] = row

    aggregates: dict[str, dict[str, Any]] = {}
    for source_url, count, amount, min_rate, max_rate, first_at, last_at in grouped_rows:
        url = str(source_url or "").strip()
        key = canonical_link_key(url)
        if not key:
            continue
        item = aggregates.setdefault(key, {
            "source_urls": [], "count": 0, "amount": 0, "min_rate": None,
            "max_rate": None, "first_at": None, "last_at": None,
        })
        item["source_urls"].append(url)
        item["count"] += int(count or 0)
        item["amount"] += max(int(amount or 0), 0)
        rate_min = max(int(min_rate or 0), 0)
        rate_max = max(int(max_rate or 0), 0)
        item["min_rate"] = rate_min if item["min_rate"] is None else min(int(item["min_rate"]), rate_min)
        item["max_rate"] = rate_max if item["max_rate"] is None else max(int(item["max_rate"]), rate_max)
        first_utc = _utc(first_at)
        last_utc = _utc(last_at)
        item["first_at"] = first_utc if item["first_at"] is None else min(item["first_at"], first_utc)
        item["last_at"] = last_utc if item["last_at"] is None else max(item["last_at"], last_utc)

    if sum(int(item["count"]) for item in aggregates.values()) != frozen_total:
        raise LeadCountCorrectionError(
            "link_breakdown_incomplete",
            "Не удалось однозначно восстановить финальный итог по ссылкам.",
        )
    ambiguous = [key for key in aggregates if ownership.get(key, set()) != {worker_id}]
    if ambiguous:
        raise LeadCountCorrectionError(
            "link_owner_ambiguous",
            "Невозможно однозначно подтвердить владельца одной из исторических ссылок.",
        )

    current_overrides = {
        str(row.link_key): row
        for row in s.scalars(
            select(OfferWorkerLinkLeadOverride).where(
                OfferWorkerLinkLeadOverride.offer_id == offer_id,
                OfferWorkerLinkLeadOverride.worker_id == worker_id,
            )
        ).all()
    }
    pair_rate_row = s.scalar(
        select(OfferWorkerRateOverride).where(
            OfferWorkerRateOverride.offer_id == offer_id,
            OfferWorkerRateOverride.worker_id == worker_id,
        )
    )
    pair_rate = max(int(pair_rate_row.rate_uah or 0), 0) if pair_rate_row is not None else None

    candidates: list[LinkCandidate] = []
    for key, item in aggregates.items():
        source_urls = tuple(sorted(set(item["source_urls"])))
        source_hash = _source_hash(source_urls)
        existing = current_overrides.get(key)
        baseline_count = int(item["count"])
        baseline_amount = int(item["amount"])
        min_rate = int(item["min_rate"] or 0)
        max_rate = int(item["max_rate"] or 0)
        if existing is not None and (
            int(existing.final_snapshot_id) != int(final.id)
            or int(existing.baseline_count) != baseline_count
            or str(existing.source_snapshot_hash) != source_hash
        ):
            raise LeadCountCorrectionError(
                "baseline_changed",
                "Исходный финальный снимок изменился после коррекции. Данные заблокированы для проверки.",
            )
        issued = issued_by_key.get(key)
        intrinsic_rate = min_rate if min_rate == max_rate else None
        if existing is not None and existing.intrinsic_rate_cents is not None:
            intrinsic_rate = max(int(existing.intrinsic_rate_cents), 0)
        accepted = int(existing.accepted_count) if existing is not None else baseline_count
        effective_rate = pair_rate if pair_rate is not None else intrinsic_rate
        current_amount = (
            accepted * int(pair_rate)
            if pair_rate is not None
            else (
                accepted * int(intrinsic_rate)
                if existing is not None and intrinsic_rate is not None
                else baseline_amount
            )
        )
        candidates.append(LinkCandidate(
            link_key=key,
            link_key_prefix=link_key_prefix(key),
            worker_offer_link_id=int(issued.id) if issued is not None else (
                int(existing.worker_offer_link_id) if existing is not None and existing.worker_offer_link_id is not None else None
            ),
            link_url=str(getattr(issued, "invite_link", "") or (existing.link_url_snapshot if existing is not None else source_urls[0])),
            link_name=str(getattr(issued, "link_name", "") or (existing.link_name_snapshot if existing is not None else "Историческая ссылка")),
            source_urls=source_urls,
            source_snapshot_hash=source_hash,
            is_active=bool(getattr(issued, "is_active", False)),
            baseline_count=baseline_count,
            baseline_amount_cents=baseline_amount,
            baseline_min_rate_cents=min_rate,
            baseline_max_rate_cents=max_rate,
            baseline_first_at=item["first_at"],
            baseline_last_at=item["last_at"],
            accepted_count=accepted,
            revision=int(existing.revision) if existing is not None else 0,
            last_correction_id=int(existing.last_correction_id) if existing is not None and existing.last_correction_id is not None else None,
            intrinsic_rate_cents=intrinsic_rate,
            effective_rate_cents=effective_rate,
            current_amount_cents=max(int(current_amount), 0),
        ))

    candidates.sort(key=lambda item: (
        item.worker_offer_link_id is None,
        int(item.worker_offer_link_id or 0),
        item.link_name.casefold(),
        item.link_key,
    ))
    accepted_count = sum(item.accepted_count for item in candidates)
    baseline_count = sum(item.baseline_count for item in candidates)
    baseline_amount = sum(item.baseline_amount_cents for item in candidates)
    accepted_amount = (
        accepted_count * int(pair_rate)
        if pair_rate is not None
        else sum(item.current_amount_cents for item in candidates)
    )
    return PairSnapshot(
        offer=offer,
        worker=worker,
        final=final,
        links=tuple(candidates),
        pair_rate_override_cents=pair_rate,
        baseline_count=baseline_count,
        accepted_count=accepted_count,
        baseline_amount_cents=baseline_amount,
        accepted_amount_cents=max(int(accepted_amount), 0),
    )


def resolve_link(snapshot: PairSnapshot, key_or_prefix: str) -> LinkCandidate:
    requested = str(key_or_prefix or "").strip().lower()
    matches = [item for item in snapshot.links if item.link_key.lower().startswith(requested)]
    if not requested or len(matches) != 1:
        raise LeadCountCorrectionError(
            "link_not_unique", "Ссылка не найдена или её идентификатор неоднозначен. Обнови список."
        )
    return matches[0]


def pair_finance_blocker(s, offer_id: int, worker_id: int) -> FinanceBlocker:
    offer_id = int(offer_id)
    worker_id = int(worker_id)
    payments: dict[int, tuple[str, int]] = {}
    item_payment_ids: set[int] = set()
    claim_payment_ids: set[int] = set()

    for payment_id, status, amount in s.execute(
        select(Payment.id, Payment.status, Payment.amount_uah)
        .join(PaymentItem, PaymentItem.payment_id == Payment.id)
        .where(Payment.worker_id == worker_id, PaymentItem.offer_id == offer_id)
    ).all():
        pid = int(payment_id)
        item_payment_ids.add(pid)
        payments[pid] = (str(status or "").lower(), int(amount or 0))
    for payment_id, status, amount in s.execute(
        select(Payment.id, Payment.status, Payment.amount_uah)
        .join(PaymentProjectClaim, PaymentProjectClaim.payment_id == Payment.id)
        .where(PaymentProjectClaim.worker_id == worker_id, PaymentProjectClaim.offer_id == offer_id)
    ).all():
        pid = int(payment_id)
        claim_payment_ids.add(pid)
        payments[pid] = (str(status or "").lower(), int(amount or 0))

    adjustment_payment_ids: set[int] = set()
    adjustment_rows = s.execute(
        select(FinancialAdjustment.payment_id, FinancialAdjustment.source_payment_id, FinancialAdjustment.taken)
        .where(FinancialAdjustment.worker_id == worker_id, FinancialAdjustment.offer_id == offer_id)
    ).all()
    for payment_id, source_payment_id, taken in adjustment_rows:
        if payment_id is not None:
            adjustment_payment_ids.add(int(payment_id))
        if source_payment_id is not None:
            adjustment_payment_ids.add(int(source_payment_id))
        if int(taken or 0) and payment_id is None and source_payment_id is None:
            return FinanceBlocker(
                "inconsistent", diagnostic="A taken project adjustment has no payment origin."
            )
    if adjustment_payment_ids:
        for payment_id, status, amount in s.execute(
            select(Payment.id, Payment.status, Payment.amount_uah)
            .where(Payment.id.in_(sorted(adjustment_payment_ids)))
        ).all():
            payments[int(payment_id)] = (str(status or "").lower(), int(amount or 0))

    pending = sorted(pid for pid, (status, _amount) in payments.items() if status == "pending")
    paid = sorted(pid for pid, (status, _amount) in payments.items() if status == "paid")
    if paid:
        return FinanceBlocker(
            "paid",
            tuple(paid),
            sum(max(payments[pid][1], 0) for pid in paid),
        )
    if pending:
        return FinanceBlocker(
            "pending",
            tuple(pending),
            sum(max(payments[pid][1], 0) for pid in pending),
        )
    inconsistent_claims = sorted(
        pid for pid in claim_payment_ids
        if payments.get(pid, ("", 0))[0] in {"declined", "rejected"}
    )
    unknown = sorted(pid for pid, (status, _amount) in payments.items() if status not in {"paid", "pending", "declined", "rejected"})
    missing_adjustment_payments = sorted(adjustment_payment_ids - set(payments))
    if inconsistent_claims or unknown or missing_adjustment_payments:
        ids = tuple(sorted(set(inconsistent_claims + unknown + missing_adjustment_payments)))
        return FinanceBlocker(
            "inconsistent", ids,
            diagnostic="Payment links or released claims are inconsistent with their status.",
        )
    return FinanceBlocker("clear")


def build_preview(s, offer_id: int, worker_id: int, key_or_prefix: str, new_count: int) -> CorrectionPreview:
    pair = load_pair_snapshot(s, offer_id, worker_id)
    link = resolve_link(pair, key_or_prefix)
    target = int(new_count)
    if target < 0 or target > int(link.baseline_count):
        raise LeadCountCorrectionError(
            "above_baseline",
            f"Укажи число от 0 до {int(link.baseline_count)}.",
        )
    if target == int(link.accepted_count):
        raise LeadCountCorrectionError(
            "no_change", f"Количество уже равно {target}. Изменений нет."
        )
    if link.effective_rate_cents is None:
        raise LeadCountCorrectionError(
            "mixed_rate",
            "По этой ссылке зафиксированы разные ставки. Сначала назначь итоговую ставку трафферу в проекте.",
        )
    rate = max(int(link.effective_rate_cents), 0)
    new_pair_count = int(pair.accepted_count) - int(link.accepted_count) + target
    new_link_amount = target * rate
    new_pair_amount = (
        new_pair_count * int(pair.pair_rate_override_cents)
        if pair.pair_rate_override_cents is not None
        else int(pair.accepted_amount_cents) - int(link.current_amount_cents) + new_link_amount
    )
    finance = pair_finance_blocker(s, offer_id, worker_id)
    rate_basis = "pair_override" if pair.pair_rate_override_cents is not None else "frozen_link"
    return CorrectionPreview(
        pair=pair,
        link=link,
        new_count=target,
        new_link_amount_cents=max(int(new_link_amount), 0),
        new_pair_count=max(int(new_pair_count), 0),
        new_pair_amount_cents=max(int(new_pair_amount), 0),
        rate_cents=rate,
        rate_basis=rate_basis,
        finance=finance,
    )


def _largest_remainder(weights: list[int], target: int) -> list[int]:
    total = sum(max(int(value), 0) for value in weights)
    target = max(int(target), 0)
    if not weights:
        return []
    if total <= 0:
        return [0 for _value in weights]
    base = [(target * max(int(weight), 0)) // total for weight in weights]
    remainders = [(target * max(int(weight), 0)) % total for weight in weights]
    remaining = target - sum(base)
    order = sorted(range(len(weights)), key=lambda index: (-remainders[index], index))
    for index in order[:remaining]:
        base[index] += 1
    return base


def _project_timestamp_rows(rows: list[tuple[datetime, int]], accepted_count: int) -> list[tuple[datetime, int, int]]:
    if not rows:
        return []
    tz = get_ukraine_tz()
    days: dict[date, list[tuple[datetime, int]]] = defaultdict(list)
    for event_at, count in rows:
        event_utc = _utc(event_at)
        if event_utc is not None and int(count) > 0:
            days[event_utc.astimezone(tz).date()].append((event_utc, int(count)))
    ordered_days = sorted(days)
    day_weights = [sum(count for _event_at, count in days[day]) for day in ordered_days]
    day_targets = _largest_remainder(day_weights, int(accepted_count))
    result: list[tuple[datetime, int, int]] = []
    for day, day_target in zip(ordered_days, day_targets):
        timestamp_rows = sorted(days[day], key=lambda item: item[0])
        allocations = _largest_remainder([count for _event_at, count in timestamp_rows], day_target)
        for (event_at, baseline_count), allocated in zip(timestamp_rows, allocations):
            result.append((event_at, baseline_count, allocated))
    return result


def build_projection_for_scope(
    s,
    *,
    offer_id: int,
    worker_id: int,
    link: LinkCandidate,
    accepted_count: int,
) -> list[tuple[datetime, int, int]]:
    grouped = [
        (_utc(event_at), int(count or 0))
        for event_at, count in s.execute(
            select(OfferWorkerFinalLead.created_at, func.count(OfferWorkerFinalLead.id))
            .where(
                OfferWorkerFinalLead.offer_id == int(offer_id),
                OfferWorkerFinalLead.worker_id == int(worker_id),
                OfferWorkerFinalLead.invited_by_link.in_(list(link.source_urls)),
            )
            .group_by(OfferWorkerFinalLead.created_at)
            .order_by(OfferWorkerFinalLead.created_at.asc())
        ).all()
        if event_at is not None and int(count or 0) > 0
    ]
    projection = _project_timestamp_rows(grouped, int(accepted_count))
    if sum(row[1] for row in projection) != int(link.baseline_count):
        raise LeadCountCorrectionError("projection_invalid", "Не удалось проверить исходное распределение заявок.")
    if sum(row[2] for row in projection) != int(accepted_count):
        raise LeadCountCorrectionError("projection_invalid", "Не удалось точно распределить новый итог по времени.")
    return projection


def get_calculation_revision(s) -> int:
    row = s.get(LeadCountCalculationRevision, 1)
    return max(int(row.revision or 0), 0) if row is not None else 0


def acquire_worker_financial_lock_tx(
    s,
    *,
    worker_id: int,
    offer_ids: Iterable[int] = (),
) -> None:
    """Serialize all money-affecting operations for a worker and its pairs."""
    bind = s.get_bind()
    dialect = str(bind.dialect.name)
    if dialect == "sqlite":
        connection = s.connection()
        driver_connection = getattr(connection.connection, "driver_connection", None)
        if driver_connection is None:
            driver_connection = getattr(connection.connection, "connection", None)
        if driver_connection is None or not bool(getattr(driver_connection, "in_transaction", False)):
            connection.exec_driver_sql("BEGIN IMMEDIATE")
        return

    locked_worker = s.scalar(
        select(Worker.id).where(Worker.id == int(worker_id)).with_for_update()
    )
    if locked_worker is None:
        raise LeadCountCorrectionError("worker_not_found", "Траффер больше не найден.")
    normalized_offer_ids = sorted({int(value) for value in offer_ids if int(value) > 0})
    if normalized_offer_ids:
        # Stable ordering prevents two multi-project settlements from taking
        # the same pair locks in opposite order.
        s.execute(
            select(OfferWorkerFinal.id)
            .where(
                OfferWorkerFinal.worker_id == int(worker_id),
                OfferWorkerFinal.offer_id.in_(normalized_offer_ids),
            )
            .order_by(OfferWorkerFinal.offer_id.asc(), OfferWorkerFinal.id.asc())
            .with_for_update()
        ).all()


def bump_calculation_revision_tx(s) -> int:
    """Advance the shared cache epoch inside the caller's business transaction."""
    row = s.scalar(
        select(LeadCountCalculationRevision)
        .where(LeadCountCalculationRevision.id == 1)
        .with_for_update()
    )
    if row is None:
        row = LeadCountCalculationRevision(id=1, revision=1)
        s.add(row)
    else:
        row.revision = max(int(row.revision or 0), 0) + 1
        s.add(row)
    s.flush()
    return int(row.revision)


def apply_correction_tx(
    s,
    *,
    offer_id: int,
    worker_id: int,
    key_or_prefix: str,
    accepted_count: int,
    operation_key: str,
    admin_tg_id: int,
    admin_username: str = "",
    admin_name: str = "",
    reason_code: str,
    comment: str = "",
) -> ApplyResult:
    acquire_worker_financial_lock_tx(
        s,
        worker_id=int(worker_id),
        offer_ids=(int(offer_id),),
    )
    operation = str(operation_key or "").strip()[:64]
    if not operation:
        raise LeadCountCorrectionError("missing_operation", "Подтверждение утрачено. Открой форму заново.")
    existing_history = s.scalar(
        select(OfferWorkerLinkLeadCorrection).where(
            OfferWorkerLinkLeadCorrection.operation_key == operation
        )
    )
    if existing_history is not None:
        current = s.scalar(
            select(OfferWorkerLinkLeadOverride).where(
                OfferWorkerLinkLeadOverride.offer_id == int(existing_history.offer_id),
                OfferWorkerLinkLeadOverride.worker_id == int(existing_history.worker_id),
                OfferWorkerLinkLeadOverride.link_key == str(existing_history.link_key),
            )
        )
        return ApplyResult(existing_history, current, None, idempotent=True)

    reason, normalized_comment = validate_reason(reason_code, comment)
    preview = build_preview(s, offer_id, worker_id, key_or_prefix, int(accepted_count))
    if preview.finance.state == "pending":
        raise LeadCountCorrectionError(
            "payment_pending", "Сначала отклони текущий чек на проверке.",
            context={"payment_ids": list(preview.finance.payment_ids)},
        )
    if preview.finance.state == "paid":
        raise LeadCountCorrectionError(
            "payment_paid", "Начисление по этому проекту уже зафиксировано финансово.",
            context={"payment_ids": list(preview.finance.payment_ids)},
        )
    if preview.finance.state != "clear":
        raise LeadCountCorrectionError(
            "finance_inconsistent", "Финансовые связи проекта противоречивы. Коррекция остановлена.",
            context={"diagnostic": preview.finance.diagnostic},
        )

    link = preview.link
    current = s.scalar(
        select(OfferWorkerLinkLeadOverride)
        .where(
            OfferWorkerLinkLeadOverride.offer_id == int(offer_id),
            OfferWorkerLinkLeadOverride.worker_id == int(worker_id),
            OfferWorkerLinkLeadOverride.link_key == link.link_key,
        )
        .with_for_update()
    )
    next_revision = int(current.revision) + 1 if current is not None else 1
    prior_correction_id = int(current.last_correction_id) if current is not None and current.last_correction_id is not None else None
    intrinsic_rate = (
        int(link.intrinsic_rate_cents)
        if link.intrinsic_rate_cents is not None else None
    )
    if current is None:
        current = OfferWorkerLinkLeadOverride(
            offer_id=int(offer_id),
            worker_id=int(worker_id),
            link_key=link.link_key,
            worker_offer_link_id=link.worker_offer_link_id,
            link_url_snapshot=link.link_url,
            link_name_snapshot=link.link_name,
            source_snapshot_hash=link.source_snapshot_hash,
            final_snapshot_id=int(preview.pair.final.id),
            final_snapshot_created_at=(
                preview.pair.final.created_at
                or getattr(preview.pair.offer, "stop_at", None)
                or getattr(preview.pair.offer, "start_at", None)
                or datetime.now(timezone.utc)
            ),
            baseline_count=int(link.baseline_count),
            baseline_amount_cents=int(link.baseline_amount_cents),
            intrinsic_rate_cents=intrinsic_rate,
            baseline_first_at=link.baseline_first_at,
            baseline_last_at=link.baseline_last_at,
            accepted_count=int(preview.new_count),
            revision=next_revision,
            updated_by_admin_id=int(admin_tg_id),
        )
        s.add(current)
        s.flush()
    else:
        current.worker_offer_link_id = link.worker_offer_link_id
        current.link_url_snapshot = link.link_url
        current.link_name_snapshot = link.link_name
        current.intrinsic_rate_cents = intrinsic_rate
        current.accepted_count = int(preview.new_count)
        current.revision = next_revision
        current.updated_by_admin_id = int(admin_tg_id)
        current.updated_at = datetime.now(timezone.utc)
        s.add(current)
        s.flush()
        s.execute(delete(OfferWorkerLinkLeadSource).where(OfferWorkerLinkLeadSource.override_id == int(current.id)))
        s.execute(delete(OfferWorkerLinkLeadProjection).where(OfferWorkerLinkLeadProjection.override_id == int(current.id)))

    for source_url in link.source_urls:
        s.add(OfferWorkerLinkLeadSource(
            override_id=int(current.id), offer_id=int(offer_id), worker_id=int(worker_id),
            link_key=link.link_key, source_url=source_url,
        ))
    for event_at, baseline_at_time, accepted_at_time in build_projection_for_scope(
        s,
        offer_id=int(offer_id),
        worker_id=int(worker_id),
        link=link,
        accepted_count=int(preview.new_count),
    ):
        s.add(OfferWorkerLinkLeadProjection(
            override_id=int(current.id), offer_id=int(offer_id), worker_id=int(worker_id),
            link_key=link.link_key, event_at=event_at, baseline_count=int(baseline_at_time),
            accepted_count=int(accepted_at_time), allocation_revision=next_revision,
        ))

    history = OfferWorkerLinkLeadCorrection(
        operation_key=operation,
        offer_id=int(offer_id),
        worker_id=int(worker_id),
        link_key=link.link_key,
        worker_offer_link_id=link.worker_offer_link_id,
        final_snapshot_id=int(preview.pair.final.id),
        correction_revision=next_revision,
        baseline_count=int(link.baseline_count),
        previous_count=int(link.accepted_count),
        accepted_count=int(preview.new_count),
        previous_link_amount_cents=int(link.current_amount_cents),
        accepted_link_amount_cents=int(preview.new_link_amount_cents),
        previous_pair_count=int(preview.pair.accepted_count),
        accepted_pair_count=int(preview.new_pair_count),
        previous_pair_amount_cents=int(preview.pair.accepted_amount_cents),
        accepted_pair_amount_cents=int(preview.new_pair_amount_cents),
        rate_cents=int(preview.rate_cents),
        rate_basis=preview.rate_basis,
        reason_code=reason,
        comment=normalized_comment,
        admin_tg_id=int(admin_tg_id),
        admin_username=str(admin_username or "").strip().lstrip("@")[:64],
        admin_name=str(admin_name or "").strip()[:160],
        offer_title_snapshot=str(preview.pair.offer.title or f"Проект #{offer_id}")[:128],
        worker_label_snapshot=_worker_label(preview.pair.worker)[:160],
        link_url_snapshot=link.link_url,
        link_name_snapshot=link.link_name[:128],
        corrects_correction_id=prior_correction_id,
    )
    s.add(history)
    s.flush()
    current.last_correction_id = int(history.id)
    s.add(current)
    # This is intentionally part of the same transaction as the data change.
    bump_calculation_revision_tx(s)
    s.flush()
    return ApplyResult(history, current, preview, idempotent=False)


def period_approximate_pairs(
    s,
    *,
    start_utc: datetime | None,
    end_utc: datetime | None,
    worker_id: int | None = None,
    offer_ids: Iterable[int] | None = None,
) -> set[tuple[int, int]]:
    """Return pairs whose selected window sees only part of an adjusted link."""
    query = select(OfferWorkerLinkLeadOverride).where(
        OfferWorkerLinkLeadOverride.accepted_count > 0,
        OfferWorkerLinkLeadOverride.accepted_count < OfferWorkerLinkLeadOverride.baseline_count,
    )
    if worker_id is not None:
        query = query.where(OfferWorkerLinkLeadOverride.worker_id == int(worker_id))
    normalized_offer_ids = sorted({int(value) for value in (offer_ids or ())})
    if normalized_offer_ids:
        query = query.where(OfferWorkerLinkLeadOverride.offer_id.in_(normalized_offer_ids))
    result: set[tuple[int, int]] = set()
    for row in s.scalars(query).all():
        first_at = _utc(row.baseline_first_at)
        last_at = _utc(row.baseline_last_at)
        if first_at is None or last_at is None:
            continue
        fully_covered = (
            (start_utc is None or start_utc <= first_at)
            and (end_utc is None or end_utc > last_at)
        )
        if fully_covered:
            continue
        overlap_query = select(OfferWorkerLinkLeadProjection.id).where(
            OfferWorkerLinkLeadProjection.override_id == int(row.id),
            OfferWorkerLinkLeadProjection.baseline_count > 0,
        )
        if start_utc is not None:
            overlap_query = overlap_query.where(OfferWorkerLinkLeadProjection.event_at >= start_utc)
        if end_utc is not None:
            overlap_query = overlap_query.where(OfferWorkerLinkLeadProjection.event_at < end_utc)
        if s.scalar(overlap_query.limit(1)) is not None:
            result.add((int(row.worker_id), int(row.offer_id)))
    return result
