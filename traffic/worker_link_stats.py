"""Daily application counts for a worker's links and offers."""

from datetime import datetime, timezone

from sqlalchemy import case, func, or_, select

from db import Lead, Offer, OfferWorkerFinal, OfferWorkerFinalLead, OfferWorkerLinkLeadOverride, OfferWorkerRateOverride


def offer_day_totals(session, worker_id: int, offer_ids: list[int], now: datetime, tz) -> dict:
    if not offer_ids:
        return {}
    start = now.astimezone(tz).replace(hour=0, minute=0, second=0, microsecond=0).astimezone(timezone.utc)
    # Older finals without complete timestamps and corrections that remove
    # applications cannot be split into exact calendar days.
    uncertain = set(session.scalars(
        select(OfferWorkerFinal.offer_id).where(
            OfferWorkerFinal.worker_id == worker_id,
            OfferWorkerFinal.offer_id.in_(offer_ids),
            or_(
                (OfferWorkerFinal.snapshot_complete.is_not(True) & (OfferWorkerFinal.raw_leads > 0)),
                select(OfferWorkerLinkLeadOverride.id).where(
                    OfferWorkerLinkLeadOverride.worker_id == worker_id,
                    OfferWorkerLinkLeadOverride.offer_id == OfferWorkerFinal.offer_id,
                    OfferWorkerLinkLeadOverride.accepted_count != OfferWorkerLinkLeadOverride.baseline_count,
                ).exists(),
            ),
        )
    ))
    result = {
        offer_id: {"count": 0, "earned_cents": 0, "links": {}}
        for offer_id in offer_ids if offer_id not in uncertain
    }
    if not result:
        return result
    for model, frozen in ((Lead, False), (OfferWorkerFinalLead, True)):
        has_final = select(OfferWorkerFinal.id).where(
            OfferWorkerFinal.worker_id == worker_id,
            OfferWorkerFinal.offer_id == model.offer_id,
        ).exists()
        rate = func.coalesce(OfferWorkerRateOverride.rate_uah, model.worker_price_uah, Offer.price_uah, 0)
        earnings = case((rate < 0, 0), else_=rate)
        rows = session.execute(
            select(model.offer_id, model.invited_by_link, func.count(model.id), func.sum(earnings))
            .join(Offer, Offer.id == model.offer_id)
            .outerjoin(OfferWorkerRateOverride, (OfferWorkerRateOverride.offer_id == model.offer_id)
                       & (OfferWorkerRateOverride.worker_id == worker_id))
            .where(model.worker_id == worker_id, model.offer_id.in_(result),
                   model.created_at >= start, model.created_at <= now,
                   has_final if frozen else ~has_final)
            .group_by(model.offer_id, model.invited_by_link)
        )
        for offer_id, url, count, amount in rows:
            totals = result[offer_id]
            totals["count"] += int(count)
            totals["earned_cents"] += int(amount or 0)
            link = str(url or "").strip()
            if link:
                totals["links"][link] = totals["links"].get(link, 0) + int(count)
    return result
