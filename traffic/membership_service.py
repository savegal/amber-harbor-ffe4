"""Durable Telegram membership projections and subscriber-offer finalization.

Join requests remain in the existing lead ledger.  This module owns only
membership facts, continuous-presence episodes and subscriber billing units.
All public write helpers commit one database transaction through the supplied
session factory, which makes them usable by the bot and disposable DB checks.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import json
import logging
import os
from typing import Any, Callable, Iterable

from sqlalchemy import and_, delete, func, or_, select, text
from sqlalchemy.exc import IntegrityError

from db import (
    Lead,
    MembershipCoverage,
    MembershipCoverageGap,
    MembershipEpisode,
    MembershipEvent,
    MembershipReconcileJob,
    MembershipState,
    ObservedInviteLink,
    Offer,
    OfferWorkerUnitLimit,
    ProjectSubscriberAcquisition,
    RequestMembershipLink,
    SubscriberAttributionResolution,
    SubscriberFinalDiscrepancy,
    SubscriberParticipation,
    SubscriberProjectFinal,
    SubscriberProjectFinalLine,
    Worker,
    WorkerOfferLink,
    WorkerUnitLimit,
    WorkerUnitRate,
    WorkerUnitRateHistory,
    begin_sqlite_immediate,
)
from audience_collection import record_capture_tx
from greeting_service import capture_event_tx, observe_admin_tx
from hub_features import HUB_FEATURES
from channel_admin_service import (
    confirm_admin_tx, finalize_join_tx, is_admin_channel_tx, note_role_update_tx, record_join_tx,
)


BILLING_JOIN_REQUEST = "join_request"
BILLING_SUBSCRIBER = "subscriber"
JOIN_MODE_APPROVAL = "approval_required"
JOIN_MODE_DIRECT = "direct"

PRESENT_STATUSES = {"creator", "owner", "administrator", "member"}
ABSENT_STATUSES = {"left", "kicked"}
SOURCE_EXACT = {"telegram_link_exact", "approval_operation_confirmed", "manual_confirmed"}


def _open_coverage_gap_tx(s, channel_id: int, started_at: datetime, reason: str) -> None:
    open_gap = s.scalar(
        select(MembershipCoverageGap)
        .where(MembershipCoverageGap.channel_id == int(channel_id))
        .where(MembershipCoverageGap.ended_at.is_(None))
        .order_by(MembershipCoverageGap.started_at.desc(), MembershipCoverageGap.id.desc())
        .limit(1)
    )
    if open_gap is None:
        s.add(MembershipCoverageGap(
            channel_id=int(channel_id),
            started_at=utc_aware(started_at) or utc_now(),
            reason=str(reason or "")[:2000],
        ))


def _close_coverage_gaps_tx(s, channel_id: int, ended_at: datetime) -> None:
    rows = s.scalars(
        select(MembershipCoverageGap)
        .where(MembershipCoverageGap.channel_id == int(channel_id))
        .where(MembershipCoverageGap.ended_at.is_(None))
        .with_for_update()
    ).all()
    normalized_end = utc_aware(ended_at) or utc_now()
    for row in rows:
        row.ended_at = max(normalized_end, utc_aware(row.started_at) or normalized_end)
        s.add(row)


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def utc_aware(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def normalize_status(value: object) -> str:
    raw = getattr(value, "value", value)
    return str(raw or "").split(".")[-1].strip().lower()


def is_present(status_or_member: object, is_member: bool | None = None) -> bool | None:
    """Normalize Telegram ChatMember variants without financial guessing."""

    if not isinstance(status_or_member, str):
        member = status_or_member
        status = normalize_status(getattr(member, "status", ""))
        if is_member is None:
            raw_flag = getattr(member, "is_member", None)
            is_member = bool(raw_flag) if raw_flag is not None else None
    else:
        status = normalize_status(status_or_member)
    if status in PRESENT_STATUSES:
        return True
    if status == "restricted":
        return is_member if is_member is not None else None
    if status in ABSENT_STATUSES:
        return False
    return None


def transition_kind(old_present: bool | None, new_present: bool | None) -> str:
    if old_present is False and new_present is True:
        return "join"
    if old_present is True and new_present is False:
        return "leave"
    if old_present is True and new_present is True:
        return "role_change"
    if old_present is False and new_present is False:
        return "nonmember_change"
    return "unknown"


def classify_leave_reason(
    *,
    kind: str,
    new_status: str,
    actor_tg_id: int | None,
    affected_user_tg_id: int,
) -> str:
    if kind != "leave":
        return ""
    if normalize_status(new_status) == "kicked":
        return "removed"
    if actor_tg_id is not None and int(actor_tg_id) != int(affected_user_tg_id):
        return "removed"
    if actor_tg_id is not None and int(actor_tg_id) == int(affected_user_tg_id):
        return "voluntary"
    return "unknown"


def join_mode_for_basis(billing_basis: object) -> str:
    return JOIN_MODE_DIRECT if str(billing_basis or "") == BILLING_SUBSCRIBER else JOIN_MODE_APPROVAL


def creates_join_request_for_basis(billing_basis: object) -> bool:
    return join_mode_for_basis(billing_basis) == JOIN_MODE_APPROVAL


def _event_key(payload: dict[str, Any]) -> str:
    bot_id = _stable_bot_id(payload.get("bot_id"), required=payload.get("update_id") is not None)
    update_id = payload.get("update_id")
    if update_id is not None:
        return f"telegram:{bot_id}:{int(update_id)}"
    stable = {
        key: payload.get(key)
        for key in (
            "bot_id", "channel_id", "affected_user_tg_id", "actor_tg_id",
            "event_at", "old_status", "new_status", "old_is_member",
            "new_is_member", "invite_link", "via_join_request",
            "via_chat_folder_invite_link",
        )
    }
    stable["event_at"] = str(stable.get("event_at") or "")
    digest = hashlib.sha256(
        json.dumps(stable, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    return f"membership:{digest}"


def _stable_bot_id(value: object, *, required: bool) -> int:
    """Resolve the bot identity without a network request.

    Telegram tokens start with the bot's numeric ID.  This fallback makes a
    redelivered update keep the same database key even when getMe is
    temporarily unavailable.  A Telegram update is never accepted under the
    placeholder identity 0.
    """

    try:
        bot_id = int(value or 0)
    except (TypeError, ValueError):
        bot_id = 0
    if bot_id > 0:
        return bot_id
    token_prefix = str(os.environ.get("BOT_TOKEN") or "").partition(":")[0]
    if token_prefix.isdigit() and int(token_prefix) > 0:
        return int(token_prefix)
    if required:
        raise ValueError("Stable bot identity is required for a Telegram update")
    return 0


def _invite_code(invite_link: str) -> str:
    from invite_catalog import parse_invite
    parsed = parse_invite(invite_link, allow_code=False)
    return parsed.code if parsed.kind == "invite" else ""


def _is_exact_invite_link(invite_link: str) -> bool:
    from invite_catalog import parse_invite
    return parse_invite(invite_link, allow_code=False).kind == "invite"


def _find_worker_link_tx(s, channel_id: int, invite_link: str, event_at: datetime):
    rows = s.execute(
        select(WorkerOfferLink, Offer)
        .join(Offer, Offer.id == WorkerOfferLink.offer_id)
        .where(Offer.channel_id == int(channel_id))
        .where(WorkerOfferLink.invite_link == str(invite_link))
        .order_by(WorkerOfferLink.id.desc())
    ).all()
    if not rows:
        return None, None
    event_at = utc_aware(event_at) or utc_now()
    in_window = []
    for link, offer in rows:
        start_at = utc_aware(getattr(offer, "start_at", None))
        stop_at = utc_aware(getattr(offer, "stop_at", None))
        if (start_at is None or event_at >= start_at) and (stop_at is None or event_at <= stop_at):
            in_window.append((link, offer))
    if len(in_window) == 1:
        return in_window[0]
    if len(in_window) > 1:
        return None, None
    # An exact link to a closed offer remains useful analytics evidence, but it
    # must never be reassigned to the currently open offer.
    return rows[0]


def _candidate_subscriber_offer_tx(s, channel_id: int, event_at: datetime):
    rows = s.scalars(
        select(Offer)
        .where(Offer.channel_id == int(channel_id))
        .where(Offer.billing_basis == BILLING_SUBSCRIBER)
        .order_by(Offer.start_at.desc(), Offer.id.desc())
    ).all()
    event_at = utc_aware(event_at) or utc_now()
    candidates = []
    for offer in rows:
        start_at = utc_aware(offer.start_at)
        stop_at = utc_aware(offer.stop_at)
        if (start_at is None or event_at >= start_at) and (stop_at is None or event_at <= stop_at):
            candidates.append(offer)
    return candidates[0] if len(candidates) == 1 else None


def _upsert_observed_link_tx(
    s,
    *,
    channel_id: int,
    invite_link: str,
    creator_tg_id: int | None,
    creates_join_request: bool | None,
    worker_offer_link_id: int | None,
    observed_at: datetime,
) -> ObservedInviteLink | None:
    if not _is_exact_invite_link(invite_link):
        return None
    observed_at = utc_aware(observed_at) or utc_now()
    code = _invite_code(invite_link)
    row = s.scalar(
        select(ObservedInviteLink)
        .where(ObservedInviteLink.channel_id == int(channel_id))
        .where(or_(
            ObservedInviteLink.invite_code == code,
            ObservedInviteLink.invite_link == str(invite_link),
        ))
        .order_by(ObservedInviteLink.id.asc())
        .limit(1)
    )
    if row is None:
        row = ObservedInviteLink(
            channel_id=int(channel_id),
            invite_link=str(invite_link),
            invite_code=code,
            creator_tg_id=int(creator_tg_id) if creator_tg_id is not None else None,
            creates_join_request=creates_join_request,
            worker_offer_link_id=(int(worker_offer_link_id) if worker_offer_link_id is not None else None),
            first_seen_at=observed_at,
            last_seen_at=observed_at,
        )
    else:
        is_latest_observation = observed_at >= (utc_aware(row.last_seen_at) or observed_at)
        row.first_seen_at = min(utc_aware(row.first_seen_at) or observed_at, observed_at)
        row.last_seen_at = max(utc_aware(row.last_seen_at) or observed_at, observed_at)
        if creator_tg_id is not None and row.creator_tg_id is None:
            row.creator_tg_id = int(creator_tg_id)
        if creates_join_request is not None and (is_latest_observation or row.creates_join_request is None):
            row.creates_join_request = bool(creates_join_request)
        if worker_offer_link_id is not None and (is_latest_observation or row.worker_offer_link_id is None):
            row.worker_offer_link_id = int(worker_offer_link_id)
    s.add(row)
    s.flush()
    return row


def _source_for_event_tx(
    s,
    *,
    channel_id: int,
    invite_link: str,
    event_at: datetime,
    creator_tg_id: int | None,
    creates_join_request: bool | None,
) -> dict[str, Any]:
    worker_link = offer = None
    if _is_exact_invite_link(invite_link):
        worker_link, offer = _find_worker_link_tx(s, channel_id, invite_link, event_at)
    observed = _upsert_observed_link_tx(
        s,
        channel_id=channel_id,
        invite_link=invite_link,
        creator_tg_id=creator_tg_id,
        creates_join_request=creates_join_request,
        worker_offer_link_id=(int(worker_link.id) if worker_link is not None else None),
        observed_at=event_at,
    )
    if worker_link is not None and offer is not None:
        return {
            "observed_link_id": int(observed.id) if observed is not None else None,
            "worker_offer_link_id": int(worker_link.id),
            "offer_id": int(offer.id),
            "worker_id": int(worker_link.worker_id),
            "confidence": "telegram_link_exact",
        }
    candidate = _candidate_subscriber_offer_tx(s, channel_id, event_at)
    return {
        "observed_link_id": int(observed.id) if observed is not None else None,
        "worker_offer_link_id": None,
        "offer_id": int(candidate.id) if candidate is not None else None,
        "worker_id": None,
        "confidence": "creator_only" if creator_tg_id is not None else "unknown",
    }


def _worker_rate_tx(
    s,
    worker_id: int | None,
    offer: Offer | None,
    joined_at: datetime,
) -> tuple[int | None, int]:
    if worker_id is None or offer is None or str(offer.billing_basis) != BILLING_SUBSCRIBER:
        return None, 1
    joined_at = utc_aware(joined_at) or utc_now()
    historical = s.scalar(
        select(WorkerUnitRateHistory)
        .where(WorkerUnitRateHistory.worker_id == int(worker_id))
        .where(WorkerUnitRateHistory.billing_basis == BILLING_SUBSCRIBER)
        .where(WorkerUnitRateHistory.effective_at <= joined_at)
        .order_by(
            WorkerUnitRateHistory.effective_at.desc(),
            WorkerUnitRateHistory.revision.desc(),
            WorkerUnitRateHistory.id.desc(),
        )
        .limit(1)
    )
    if historical is not None:
        if historical.rate_cents is None:
            return (
                max(int(offer.price_uah or 0), 0),
                max(int(historical.revision or 1), 1),
            )
        return (
            max(int(historical.rate_cents or 0), 0),
            max(int(historical.revision or 1), 1),
        )
    has_history = s.scalar(
        select(WorkerUnitRateHistory.id)
        .where(WorkerUnitRateHistory.worker_id == int(worker_id))
        .where(WorkerUnitRateHistory.billing_basis == BILLING_SUBSCRIBER)
        .limit(1)
    )
    if has_history is not None:
        # The first known personal rule starts after this delayed join.
        return max(int(offer.price_uah or 0), 0), max(int(offer.billing_rule_version or 1), 1)
    row = s.scalar(
        select(WorkerUnitRate)
        .where(WorkerUnitRate.worker_id == int(worker_id))
        .where(WorkerUnitRate.billing_basis == BILLING_SUBSCRIBER)
        .limit(1)
    )
    if row is not None:
        effective_at = utc_aware(row.updated_at)
        if effective_at is not None and joined_at < effective_at:
            return (
                max(int(offer.price_uah or 0), 0),
                max(int(offer.billing_rule_version or 1), 1),
            )
        return max(int(row.rate_cents or 0), 0), max(int(row.revision or 1), 1)
    return max(int(offer.price_uah or 0), 0), max(int(offer.billing_rule_version or 1), 1)


def _seed_legacy_worker_rate_history_tx(
    s,
    row: WorkerUnitRate,
    *,
    fallback_at: datetime,
) -> int:
    latest_revision = int(
        s.scalar(
            select(func.coalesce(func.max(WorkerUnitRateHistory.revision), 0))
            .where(WorkerUnitRateHistory.worker_id == int(row.worker_id))
            .where(WorkerUnitRateHistory.billing_basis == str(row.billing_basis))
        ) or 0
    )
    if latest_revision > 0:
        return latest_revision
    revision = max(int(row.revision or 1), 1)
    s.add(WorkerUnitRateHistory(
        worker_id=int(row.worker_id),
        billing_basis=str(row.billing_basis),
        rate_cents=max(int(row.rate_cents or 0), 0),
        revision=revision,
        effective_at=utc_aware(row.updated_at) or fallback_at,
        updated_by_tg_id=(
            int(row.updated_by_tg_id) if row.updated_by_tg_id is not None else None
        ),
    ))
    s.flush()
    return revision


def set_worker_unit_rate_tx(
    s,
    *,
    worker_id: int,
    billing_basis: str,
    rate_cents: int,
    updated_by_tg_id: int | None,
    effective_at: datetime | None = None,
) -> tuple[int | None, WorkerUnitRate, bool]:
    """Set a current typed rate and append its temporal rule revision."""

    basis = str(billing_basis or "")
    if basis not in {BILLING_JOIN_REQUEST, BILLING_SUBSCRIBER}:
        raise ValueError("Unsupported billing basis")
    rate = int(rate_cents)
    if rate < 0:
        raise ValueError("Rate cannot be negative")
    changed_at = utc_aware(effective_at) or utc_now()
    current = s.scalar(
        select(WorkerUnitRate)
        .where(WorkerUnitRate.worker_id == int(worker_id))
        .where(WorkerUnitRate.billing_basis == basis)
        .with_for_update()
    )
    previous = int(current.rate_cents) if current is not None else None
    if current is not None and previous == rate:
        return previous, current, False
    latest_revision = (
        _seed_legacy_worker_rate_history_tx(s, current, fallback_at=changed_at)
        if current is not None else int(
            s.scalar(
                select(func.coalesce(func.max(WorkerUnitRateHistory.revision), 0))
                .where(WorkerUnitRateHistory.worker_id == int(worker_id))
                .where(WorkerUnitRateHistory.billing_basis == basis)
            ) or 0
        )
    )
    revision = max(int(latest_revision) + 1, 1)
    s.add(WorkerUnitRateHistory(
        worker_id=int(worker_id),
        billing_basis=basis,
        rate_cents=rate,
        revision=revision,
        effective_at=changed_at,
        updated_by_tg_id=(int(updated_by_tg_id) if updated_by_tg_id is not None else None),
    ))
    if current is None:
        current = WorkerUnitRate(
            worker_id=int(worker_id),
            billing_basis=basis,
            rate_cents=rate,
            revision=revision,
        )
    else:
        current.rate_cents = rate
        current.revision = revision
    current.updated_by_tg_id = (
        int(updated_by_tg_id) if updated_by_tg_id is not None else None
    )
    current.updated_at = changed_at
    s.add(current)
    s.flush()
    return previous, current, True


def reset_worker_unit_rate_tx(
    s,
    *,
    worker_id: int,
    billing_basis: str,
    updated_by_tg_id: int | None,
    effective_at: datetime | None = None,
) -> tuple[int | None, bool]:
    """Return to the offer rate while keeping an immutable temporal marker."""

    basis = str(billing_basis or "")
    if basis not in {BILLING_JOIN_REQUEST, BILLING_SUBSCRIBER}:
        raise ValueError("Unsupported billing basis")
    changed_at = utc_aware(effective_at) or utc_now()
    current = s.scalar(
        select(WorkerUnitRate)
        .where(WorkerUnitRate.worker_id == int(worker_id))
        .where(WorkerUnitRate.billing_basis == basis)
        .with_for_update()
    )
    if current is None:
        return None, False
    previous = int(current.rate_cents)
    latest_revision = _seed_legacy_worker_rate_history_tx(
        s, current, fallback_at=changed_at
    )
    revision = max(int(latest_revision) + 1, 1)
    s.add(WorkerUnitRateHistory(
        worker_id=int(worker_id),
        billing_basis=basis,
        rate_cents=None,
        revision=revision,
        effective_at=changed_at,
        updated_by_tg_id=(int(updated_by_tg_id) if updated_by_tg_id is not None else None),
    ))
    s.delete(current)
    s.flush()
    return previous, True


def _admission_for_episode_tx(
    s,
    *,
    offer: Offer | None,
    worker_id: int | None,
    worker_offer_link_id: int | None,
    source_confidence: str,
    joined_at: datetime,
) -> tuple[bool, str]:
    if offer is None or str(offer.billing_basis or "") != BILLING_SUBSCRIBER:
        return False, "not_subscriber_offer"
    start_at = utc_aware(offer.start_at)
    stop_at = utc_aware(offer.stop_at)
    if (start_at is not None and joined_at < start_at) or (stop_at is not None and joined_at > stop_at):
        return False, "outside_offer_period"
    if source_confidence not in SOURCE_EXACT or worker_id is None or worker_offer_link_id is None:
        return False, "source_unconfirmed"
    worker = s.get(Worker, int(worker_id))
    if worker is None or not bool(worker.is_approved) or bool(worker.is_blocked):
        return False, "worker_inactive_at_join"
    link = s.get(WorkerOfferLink, int(worker_offer_link_id))
    if link is None or int(link.offer_id) != int(offer.id):
        return False, "source_link_invalid"
    expected = str(getattr(link, "expected_join_mode", "") or "")
    observed = str(getattr(link, "observed_join_mode", "") or "")
    if expected != JOIN_MODE_DIRECT or bool(getattr(link, "mode_mismatch", False)):
        return False, "link_mode_mismatch"
    if observed != JOIN_MODE_DIRECT:
        return False, "link_mode_unverified"
    return True, ""


def _latest_resolution_tx(s, opening_event_id: int):
    return s.scalar(
        select(SubscriberAttributionResolution)
        .where(SubscriberAttributionResolution.opening_event_id == int(opening_event_id))
        .order_by(SubscriberAttributionResolution.revision.desc(), SubscriberAttributionResolution.id.desc())
        .limit(1)
    )


def _request_link_for_episode_tx(s, episode: MembershipEpisode) -> None:
    if episode.joined_at is None or episode.offer_id is None:
        return
    lead = s.scalar(
        select(Lead)
        .where(Lead.user_tg_id == int(episode.user_tg_id))
        .where(Lead.source_channel_id == int(episode.channel_id))
        .where(Lead.offer_id == int(episode.offer_id))
        .where(Lead.created_at <= episode.joined_at)
        .order_by(Lead.attribution_observed_at.desc().nullslast(), Lead.created_at.desc(), Lead.id.desc())
        .limit(1)
    )
    if lead is None:
        return
    episode_link = (
        s.get(WorkerOfferLink, int(episode.worker_offer_link_id))
        if episode.worker_offer_link_id is not None else None
    )
    exact = bool(
        episode_link is not None
        and int(lead.offer_id or 0) == int(episode.offer_id or 0)
        and (utc_aware(lead.attribution_observed_at or lead.created_at) or utc_now())
        <= (utc_aware(episode.joined_at) or utc_now())
        and str(lead.invited_by_link or "").strip()
        and str(lead.invited_by_link or "").strip()
        == str(episode_link.invite_link or "").strip()
    )
    s.add(RequestMembershipLink(
        lead_id=int(lead.id),
        membership_episode_id=int(episode.id),
        evidence_kind="telegram_link_exact" if exact else "request_candidate",
        confidence="confirmed" if exact else "candidate",
    ))


def _lock_channel_offers_tx(s, channel_id: int) -> None:
    # Always lock parents before event/state/participation rows. NO KEY UPDATE
    # also permits independent inbox inserts holding foreign-key KEY SHARE.
    if s.get_bind().dialect.name == "postgresql":
        # Unknown/external channels may have no Offer row to serialize on.
        s.execute(text("SELECT pg_advisory_xact_lock(724119, hashtext(:channel))"),
                  {"channel": str(int(channel_id))})
    s.scalars(select(Offer).where(Offer.channel_id == int(channel_id))
              .order_by(Offer.id).with_for_update(key_share=True)
              .execution_options(populate_existing=True)).all()


def _rebuild_person_tx(s, channel_id: int, user_tg_id: int) -> set[int]:
    """Rebuild one person's ordered projection, including late old events."""

    old_episode_ids = [
        int(value) for value in s.scalars(
            select(MembershipEpisode.id)
            .where(MembershipEpisode.channel_id == int(channel_id))
            .where(MembershipEpisode.user_tg_id == int(user_tg_id))
        ).all()
    ]
    if old_episode_ids:
        s.execute(
            delete(RequestMembershipLink).where(
                RequestMembershipLink.membership_episode_id.in_(old_episode_ids)
            )
        )
    s.execute(
        delete(MembershipEpisode)
        .where(MembershipEpisode.channel_id == int(channel_id))
        .where(MembershipEpisode.user_tg_id == int(user_tg_id))
    )
    s.flush()

    events = s.scalars(
        select(MembershipEvent)
        .where(MembershipEvent.channel_id == int(channel_id))
        .where(MembershipEvent.affected_user_tg_id == int(user_tg_id))
        .order_by(MembershipEvent.event_at.asc(), MembershipEvent.id.asc())
    ).all()
    from membership_observations import reconciliations_tx
    reconciled = reconciliations_tx(s, channel_id, {int(user_tg_id)}).get(int(user_tg_id))
    last_absence = reconciliations_tx(
        s, channel_id, {int(user_tg_id)}, absent_only=True
    ).get(int(user_tg_id))
    absent_at = utc_aware(last_absence.observed_at) if last_absence is not None else None
    current: MembershipEpisode | None = None
    episodes: list[MembershipEpisode] = []
    seen_presence = False
    final_present: bool | None = None
    final_status = ""
    final_event: MembershipEvent | None = None
    final_received_at: datetime | None = None
    touched_offers: set[int] = set()

    for event in events:
        kind = str(event.transition_kind or "unknown")
        event_at = utc_aware(event.event_at) or utc_now()
        if kind == "join":
            if current is not None and bool(current.is_open):
                current.is_open = False
                current.left_at = event_at
                current.end_reason = "unknown"
                current.sequence_ambiguous = not bool(
                    absent_at is not None
                    and (utc_aware(current.joined_at) or event_at) <= absent_at < event_at
                )
                s.add(current)
            resolution = _latest_resolution_tx(s, int(event.id))
            offer_id = int(resolution.offer_id) if resolution is not None else (
                int(event.offer_id) if event.offer_id is not None else None
            )
            worker_id = int(resolution.worker_id) if resolution is not None and resolution.worker_id is not None else (
                int(event.worker_id) if event.worker_id is not None else None
            )
            worker_link_id = (
                int(resolution.worker_offer_link_id)
                if resolution is not None and resolution.worker_offer_link_id is not None
                else (int(event.worker_offer_link_id) if event.worker_offer_link_id is not None else None)
            )
            confidence = str(resolution.confidence) if resolution is not None else str(event.source_confidence or "unknown")
            offer = s.get(Offer, offer_id) if offer_id is not None else None
            resolution_revision = int(resolution.revision) if resolution is not None else 0
            snapshot_matches = bool(
                event.subscriber_admission_eligible is not None
                and int(event.subscriber_resolution_revision or 0) == resolution_revision
            )
            if snapshot_matches:
                rate_cents = (
                    int(event.subscriber_rate_cents)
                    if event.subscriber_rate_cents is not None else None
                )
                rate_version = max(int(event.subscriber_rate_version or 1), 1)
                admitted = bool(event.subscriber_admission_eligible)
                admission_reason = str(event.subscriber_admission_reason or "")
            else:
                rate_cents, rate_version = _worker_rate_tx(
                    s, worker_id, offer, event_at
                )
                admitted, admission_reason = _admission_for_episode_tx(
                    s,
                    offer=offer,
                    worker_id=worker_id,
                    worker_offer_link_id=worker_link_id,
                    source_confidence=confidence,
                    joined_at=event_at,
                )
                event.subscriber_rate_cents = rate_cents
                event.subscriber_rate_version = rate_version
                event.subscriber_admission_eligible = bool(admitted)
                event.subscriber_admission_reason = admission_reason
                event.subscriber_resolution_revision = resolution_revision
                s.add(event)
            current = MembershipEpisode(
                channel_id=int(channel_id),
                user_tg_id=int(user_tg_id),
                opening_event_id=int(event.id),
                joined_at=event_at,
                is_open=True,
                observed_link_id=(int(event.observed_link_id) if event.observed_link_id is not None else None),
                worker_offer_link_id=worker_link_id,
                offer_id=offer_id,
                worker_id=worker_id,
                source_confidence=confidence,
                rate_cents=rate_cents,
                rate_version=rate_version,
                admission_eligible=bool(admitted),
                admission_reason=admission_reason,
                is_return=bool(seen_presence),
                sequence_ambiguous=False,
            )
            s.add(current)
            s.flush()
            episodes.append(current)
            seen_presence = True
            if offer_id is not None:
                touched_offers.add(int(offer_id))
            _request_link_for_episode_tx(s, current)
        elif kind == "leave":
            if current is not None and bool(current.is_open):
                current.is_open = False
                current.closing_event_id = int(event.id)
                current.left_at = event_at
                current.end_reason = str(event.leave_reason or "unknown")
                s.add(current)
            else:
                # Confirms past presence but does not invent a join timestamp or
                # assign the person to whichever project happens to be open.
                historical = MembershipEpisode(
                    channel_id=int(channel_id),
                    user_tg_id=int(user_tg_id),
                    opening_event_id=None,
                    closing_event_id=int(event.id),
                    joined_at=None,
                    left_at=event_at,
                    is_open=False,
                    end_reason=str(event.leave_reason or "unknown"),
                    source_confidence="unknown",
                    admission_eligible=False,
                    admission_reason="join_not_observed",
                    sequence_ambiguous=True,
                )
                s.add(historical)
                episodes.append(historical)
                seen_presence = True
        if event.new_present is not None:
            final_present = bool(event.new_present)
            final_status = str(event.new_status or "")
            final_event = event
            final_received_at = utc_aware(event.received_at)

    state = s.scalar(
        select(MembershipState)
        .where(MembershipState.channel_id == int(channel_id))
        .where(MembershipState.user_tg_id == int(user_tg_id))
        .limit(1)
    )
    if state is None:
        state = MembershipState(channel_id=int(channel_id), user_tg_id=int(user_tg_id))
    state.is_present = final_present
    state.status = final_status
    state.confidence = "event" if final_present is not None else "unknown"
    state.last_event_id = int(final_event.id) if final_event is not None else None
    state.last_event_at = utc_aware(final_event.event_at) if final_event is not None else None
    state.last_received_at = final_received_at
    if reconciled is not None and (
        state.last_event_at is None
        or (utc_aware(reconciled.observed_at) or utc_now()) >= state.last_event_at
    ):
        state.is_present = reconciled.observed_present
        state.status = str(reconciled.observed_status or "")
        state.confidence = "reconciled" if state.is_present is not None else "unknown"
        state.last_received_at = utc_aware(reconciled.observed_at)
    state.unknown_since = None if final_present is not None else (state.unknown_since or utc_now())
    state.revision = max(int(state.revision or 0) + 1, 1)
    s.add(state)
    s.flush()

    existing_offer_ids = {
        int(value) for value in s.scalars(
            select(SubscriberParticipation.offer_id)
            .where(SubscriberParticipation.channel_id == int(channel_id))
            .where(SubscriberParticipation.user_tg_id == int(user_tg_id))
        ).all()
    }
    touched_offers.update(existing_offer_ids)
    for offer_id in sorted(touched_offers):
        offer = s.get(Offer, int(offer_id))
        if offer is None:
            continue
        offer_start_at = utc_aware(offer.start_at)
        offer_stop_at = utc_aware(offer.stop_at)
        project_episodes = [
            episode for episode in episodes
            if episode.offer_id is not None
            and int(episode.offer_id) == int(offer_id)
            and episode.joined_at is not None
            and (
                offer_start_at is None
                or (utc_aware(episode.joined_at) or utc_now()) >= offer_start_at
            )
            and (
                offer_stop_at is None
                or (utc_aware(episode.joined_at) or utc_now()) <= offer_stop_at
            )
        ]
        project_episodes.sort(key=lambda row: (utc_aware(row.joined_at) or utc_now(), int(row.id or 0)))
        is_subscriber_offer = str(offer.billing_basis or "") == BILLING_SUBSCRIBER
        participation = None
        if is_subscriber_offer:
            participation = s.scalar(
                select(SubscriberParticipation)
                .where(SubscriberParticipation.offer_id == int(offer_id))
                .where(SubscriberParticipation.user_tg_id == int(user_tg_id))
                .limit(1)
            )
        if not project_episodes:
            if participation is not None:
                participation.is_present = False
                participation.is_eligible = False
                participation.is_billable = False
                participation.exclusion_reason = "no_project_episode"
                participation.revision = int(participation.revision or 0) + 1
                participation.updated_at = utc_now()
                s.add(participation)
            continue

        first = project_episodes[0]
        latest = project_episodes[-1]
        acquisition = s.scalar(
            select(ProjectSubscriberAcquisition)
            .where(ProjectSubscriberAcquisition.offer_id == int(offer_id))
            .where(ProjectSubscriberAcquisition.user_tg_id == int(user_tg_id))
            .limit(1)
        )
        if acquisition is None:
            acquisition = ProjectSubscriberAcquisition(
                offer_id=int(offer_id),
                channel_id=int(channel_id),
                user_tg_id=int(user_tg_id),
                first_episode_id=int(first.id),
                first_worker_id=(int(first.worker_id) if first.worker_id is not None else None),
                first_worker_offer_link_id=(
                    int(first.worker_offer_link_id) if first.worker_offer_link_id is not None else None
                ),
                source_confidence=str(first.source_confidence or "unknown"),
                acquired_at=utc_aware(first.joined_at) or utc_now(),
            )
        else:
            acquisition.first_episode_id = int(first.id)
            acquisition.first_worker_id = int(first.worker_id) if first.worker_id is not None else None
            acquisition.first_worker_offer_link_id = (
                int(first.worker_offer_link_id) if first.worker_offer_link_id is not None else None
            )
            acquisition.source_confidence = str(first.source_confidence or "unknown")
            acquisition.acquired_at = utc_aware(first.joined_at) or utc_now()
        s.add(acquisition)

        # Acquisition/retention analytics apply to both project billing
        # modes. Only subscriber projects create financial participation.
        if not is_subscriber_offer:
            continue

        is_present_now = bool(latest.is_open and state.is_present)
        reconciled_absent = bool(
            absent_at is not None
            and absent_at >= (utc_aware(latest.joined_at) or absent_at)
        )
        eligible_now = bool(latest.admission_eligible and is_present_now and not reconciled_absent)
        exclusion_reason = (
            "reconciled_absent" if reconciled_absent else
            (latest.admission_reason or ("not_present" if not is_present_now else "ineligible"))
        )
        if participation is None:
            participation = SubscriberParticipation(
                offer_id=int(offer_id),
                channel_id=int(channel_id),
                user_tg_id=int(user_tg_id),
                first_episode_id=int(first.id),
                current_episode_id=int(latest.id),
                first_worker_id=(int(first.worker_id) if first.worker_id is not None else None),
                first_worker_offer_link_id=(
                    int(first.worker_offer_link_id) if first.worker_offer_link_id is not None else None
                ),
                current_worker_id=(int(latest.worker_id) if latest.worker_id is not None else None),
                current_worker_offer_link_id=(
                    int(latest.worker_offer_link_id) if latest.worker_offer_link_id is not None else None
                ),
                current_joined_at=utc_aware(latest.joined_at) or utc_now(),
                source_confidence=str(latest.source_confidence or "unknown"),
                is_present=is_present_now,
                is_eligible=eligible_now,
                is_billable=False,
                exclusion_reason=("" if eligible_now else exclusion_reason),
                rate_cents=max(int(latest.rate_cents or 0), 0),
                rate_version=max(int(latest.rate_version or 1), 1),
                latest_event_id=int(final_event.id if final_event is not None else latest.opening_event_id),
                reentry_observed=any(bool(row.is_return) for row in project_episodes),
            )
        else:
            participation.first_episode_id = int(first.id)
            participation.current_episode_id = int(latest.id)
            participation.first_worker_id = int(first.worker_id) if first.worker_id is not None else None
            participation.first_worker_offer_link_id = (
                int(first.worker_offer_link_id) if first.worker_offer_link_id is not None else None
            )
            participation.current_worker_id = int(latest.worker_id) if latest.worker_id is not None else None
            participation.current_worker_offer_link_id = (
                int(latest.worker_offer_link_id) if latest.worker_offer_link_id is not None else None
            )
            participation.current_joined_at = utc_aware(latest.joined_at) or utc_now()
            participation.source_confidence = str(latest.source_confidence or "unknown")
            participation.is_present = is_present_now
            participation.is_eligible = eligible_now
            participation.is_billable = False
            participation.exclusion_reason = "" if eligible_now else exclusion_reason
            participation.rate_cents = max(int(latest.rate_cents or 0), 0)
            participation.rate_version = max(int(latest.rate_version or 1), 1)
            participation.latest_event_id = int(final_event.id if final_event is not None else latest.opening_event_id)
            participation.reentry_observed = any(bool(row.is_return) for row in project_episodes)
            participation.revision = int(participation.revision or 0) + 1
            participation.updated_at = utc_now()
        s.add(participation)
    s.flush()
    return touched_offers


def _effective_worker_limit_tx(s, offer_id: int, worker_id: int) -> int | None:
    row = s.scalar(
        select(OfferWorkerUnitLimit)
        .where(OfferWorkerUnitLimit.offer_id == int(offer_id))
        .where(OfferWorkerUnitLimit.worker_id == int(worker_id))
        .where(OfferWorkerUnitLimit.billing_basis == BILLING_SUBSCRIBER)
        .limit(1)
    )
    if row is not None:
        return max(int(row.max_units or 0), 0)
    inherited = s.scalar(
        select(WorkerUnitLimit)
        .where(WorkerUnitLimit.worker_id == int(worker_id))
        .where(WorkerUnitLimit.billing_basis == BILLING_SUBSCRIBER)
        .limit(1)
    )
    if inherited is None:
        return None
    row = OfferWorkerUnitLimit(
        offer_id=int(offer_id),
        worker_id=int(worker_id),
        billing_basis=BILLING_SUBSCRIBER,
        max_units=max(int(inherited.max_units or 1), 1),
    )
    s.add(row)
    s.flush()
    return int(row.max_units)


def _effective_worker_limits_tx(
    s,
    offer_id: int,
    worker_ids: Iterable[int],
) -> dict[int, int | None]:
    """Load/snapshot typed worker limits in two set-based queries."""

    normalized = sorted({int(value) for value in worker_ids})
    if not normalized:
        return {}
    offer_rows = s.scalars(
        select(OfferWorkerUnitLimit)
        .where(OfferWorkerUnitLimit.offer_id == int(offer_id))
        .where(OfferWorkerUnitLimit.worker_id.in_(normalized))
        .where(OfferWorkerUnitLimit.billing_basis == BILLING_SUBSCRIBER)
    ).all()
    limits: dict[int, int | None] = {
        int(row.worker_id): max(int(row.max_units or 0), 0)
        for row in offer_rows
    }
    missing = [worker_id for worker_id in normalized if worker_id not in limits]
    if not missing:
        return limits
    inherited_rows = s.scalars(
        select(WorkerUnitLimit)
        .where(WorkerUnitLimit.worker_id.in_(missing))
        .where(WorkerUnitLimit.billing_basis == BILLING_SUBSCRIBER)
    ).all()
    inherited = {
        int(row.worker_id): max(int(row.max_units or 1), 1)
        for row in inherited_rows
    }
    for worker_id in missing:
        value = inherited.get(worker_id)
        limits[worker_id] = value
        if value is not None:
            s.add(OfferWorkerUnitLimit(
                offer_id=int(offer_id),
                worker_id=int(worker_id),
                billing_basis=BILLING_SUBSCRIBER,
                max_units=int(value),
            ))
    return limits


def _threshold(offer: Offer) -> tuple[int | None, str]:
    raw = getattr(offer, "lead_notification_threshold", None)
    try:
        threshold = int(raw) if raw is not None else None
    except (TypeError, ValueError):
        threshold = None
    if threshold is not None and threshold < 1:
        threshold = None
    action = str(getattr(offer, "lead_notification_action", "notify") or "notify")
    if action not in {"notify", "stop"}:
        action = "notify"
    return threshold, action


def recalculate_offer_allocations_tx(
    s, offer_id: int, *, changed_user_tg_id: int | None = None,
) -> dict[str, Any]:
    """Choose stable earliest present candidates under typed worker/global limits."""

    # The offer row is the cross-user serialization point.  Locking only the
    # currently visible participation rows is insufficient on PostgreSQL: two
    # concurrent joins can insert different rows and both miss the other one.
    offer = s.scalar(
        select(Offer)
        .where(Offer.id == int(offer_id))
        .with_for_update(key_share=True)
    )
    if offer is None or str(offer.billing_basis or "") != BILLING_SUBSCRIBER:
        return {"quantity": 0, "gross_cents": 0, "auto_stop": False}
    from sqlalchemy import case, update
    s.flush()
    participant = SubscriberParticipation
    threshold, action = _threshold(offer)
    global_limit = int(threshold) if threshold is not None and action == "stop" else None
    worker_ids = s.scalars(
        select(participant.current_worker_id)
        .where(participant.offer_id == int(offer_id), participant.current_worker_id.is_not(None))
        .distinct()
    ).all()
    worker_limits = _effective_worker_limits_tx(
        s, int(offer_id), worker_ids,
    )
    s.flush()
    # Rank in SQL and update only changed results. Loading/dirtying every ORM
    # entity on every membership event makes a 50k-person offer unusably slow.
    limited = {wid: int(limit) for wid, limit in worker_limits.items() if limit is not None}
    if global_limit is None and not limited:
        # With no allocation limits, only the rebuilt person can change their
        # billable state. Avoid ranking and rewriting the entire offer after
        # every ordinary join/leave; keep the aggregate SQL read exact.
        eligible_now = and_(
            participant.is_present.is_(True),
            participant.is_eligible.is_(True),
            participant.current_worker_id.is_not(None),
        )
        reason_now = case(
            (participant.is_present.is_(False), "not_present"),
            (participant.is_eligible.is_(False),
             func.coalesce(func.nullif(participant.exclusion_reason, ""), "ineligible")),
            (participant.current_worker_id.is_(None), participant.exclusion_reason),
            else_="",
        )
        changed = update(participant).where(participant.offer_id == int(offer_id))
        if changed_user_tg_id is not None:
            changed = changed.where(participant.user_tg_id == int(changed_user_tg_id))
        s.execute(
            changed.where(or_(
                participant.is_billable.is_distinct_from(eligible_now),
                participant.exclusion_reason.is_distinct_from(reason_now),
            )).values(is_billable=eligible_now, exclusion_reason=reason_now)
            .execution_options(synchronize_session="fetch")
        )
        selected, gross = s.execute(select(
            func.count(), func.coalesce(func.sum(participant.rate_cents), 0),
        ).where(participant.offer_id == int(offer_id),
                participant.is_billable.is_(True))).one()
    else:
        selected, gross = _recalculate_limited_allocations_tx(
            s, int(offer_id), participant, worker_limits, global_limit,
        )

    now = utc_now()
    auto_stop = False
    milestone_new = False
    coverage = s.get(MembershipCoverage, int(offer.channel_id))
    coverage_status = str(getattr(coverage, "status", "unknown") or "unknown")
    auto_stop_blocked = False
    if threshold is not None and selected >= int(threshold):
        if offer.lead_notification_reached_at is None:
            offer.lead_notification_reached_at = now
            offer.lead_notification_reached_count = int(selected)
            milestone_new = True
        if action == "stop" and bool(offer.is_open):
            if coverage_status != "healthy":
                auto_stop_blocked = True
            else:
                offer.is_open = False
                offer.stop_at = now
                offer.stop_reason = "subscriber_threshold"
                offer.finalization_status = "finalizing"
                offer.payment_enabled = False
                offer.payment_delayed = False
                offer.payment_enabled_at = None
                auto_stop = True
        s.add(offer)
    s.flush()
    return {
        "quantity": int(selected),
        "gross_cents": int(gross),
        "auto_stop": bool(auto_stop),
        "auto_stop_blocked": bool(auto_stop_blocked),
        "coverage_status": coverage_status,
        "milestone_new": bool(milestone_new),
        "threshold": threshold,
        "action": action,
    }


def _recalculate_limited_allocations_tx(
    s, offer_id: int, participant, worker_limits: dict[int, int | None],
    global_limit: int | None,
) -> tuple[int, int]:
    """Rank the complete offer only when a limit makes order significant."""
    from sqlalchemy import case, false, update

    ranked = select(
        participant.id, participant.current_worker_id, participant.current_joined_at,
        participant.rate_cents,
        func.row_number().over(
            partition_by=participant.current_worker_id,
            order_by=(participant.current_joined_at.asc(), participant.id.asc()),
        ).label("worker_rank"),
    ).where(
        participant.offer_id == int(offer_id), participant.is_present.is_(True),
        participant.is_eligible.is_(True), participant.current_worker_id.is_not(None),
    ).cte("ranked_candidates")
    limited = {wid: int(limit) for wid, limit in worker_limits.items() if limit is not None}
    eligible = select(ranked)
    if limited:
        limit_expr = case(limited, value=ranked.c.current_worker_id, else_=None)
        eligible = eligible.where(or_(limit_expr.is_(None), ranked.c.worker_rank <= limit_expr))
    eligible = eligible.order_by(ranked.c.current_joined_at.asc(), ranked.c.id.asc())
    if global_limit is not None:
        eligible = eligible.limit(global_limit)
    winners = eligible.cte("selected_candidates")
    selected, gross = s.execute(select(
        func.count(), func.coalesce(func.sum(winners.c.rate_cents), 0),
    ).select_from(winners)).one()
    selected_ids = select(winners.c.id)
    is_selected = participant.id.in_(selected_ids)
    full_worker = false()
    if limited:
        selected_limit = case(limited, value=winners.c.current_worker_id, else_=None)
        full_workers = (
            select(winners.c.current_worker_id)
            .group_by(winners.c.current_worker_id)
            .having(func.count() >= selected_limit)
        )
        full_worker = participant.current_worker_id.in_(full_workers)
    reason = case(
        (participant.is_present.is_(False), "not_present"),
        (participant.is_eligible.is_(False),
         func.coalesce(func.nullif(participant.exclusion_reason, ""), "ineligible")),
        (participant.current_worker_id.is_(None), participant.exclusion_reason),
        (is_selected, ""),
        (full_worker, "worker_limit"),
        else_="offer_limit",
    )
    s.execute(
        update(participant)
        .where(participant.offer_id == int(offer_id))
        .where(or_(participant.is_billable.is_distinct_from(is_selected),
                   participant.exclusion_reason.is_distinct_from(reason)))
        .values(is_billable=is_selected, exclusion_reason=reason)
        .execution_options(synchronize_session="fetch")
    )

    return int(selected), int(gross)


def _episodes_present_at_stop_tx(s, offer: Offer, stop_at: datetime) -> tuple[list[MembershipEpisode], int]:
    rows = s.scalars(
        select(MembershipEpisode)
        .where(MembershipEpisode.offer_id == int(offer.id))
        .where(MembershipEpisode.joined_at.is_not(None))
        .where(MembershipEpisode.joined_at <= stop_at)
        .order_by(MembershipEpisode.user_tg_id.asc(), MembershipEpisode.joined_at.asc(), MembershipEpisode.id.asc())
    ).all()
    current_by_user: dict[int, MembershipEpisode] = {}
    ambiguous = 0
    for episode in rows:
        left_at = utc_aware(episode.left_at)
        if left_at is not None and left_at <= stop_at:
            continue
        current_by_user[int(episode.user_tg_id)] = episode
        if bool(episode.sequence_ambiguous):
            ambiguous += 1
    if not current_by_user:
        return [], int(ambiguous)
    from membership_observations import presence_at_tx
    latest_presence = presence_at_tx(
        s, int(offer.channel_id), set(current_by_user), stop_at
    )
    for user_id, observation in latest_presence.items():
        episode = current_by_user.get(user_id)
        observed_at = utc_aware(observation.get("at"))
        joined_at = utc_aware(episode.joined_at) if episode is not None else None
        if (
            episode is not None
            and observation.get("present") is False
            and observed_at is not None
            and (joined_at is None or observed_at >= joined_at)
        ):
            current_by_user.pop(user_id, None)
    return list(current_by_user.values()), int(ambiguous)


def finalize_subscriber_offer_tx(
    s,
    offer_or_id: Offer | int,
    *,
    force_exclude_unresolved: bool = False,
) -> dict[str, Any]:
    """Freeze identities, current sources and episode rates at the stop boundary."""

    offer = offer_or_id if isinstance(offer_or_id, Offer) else s.get(Offer, int(offer_or_id))
    if offer is None:
        return {"status": "missing"}
    if str(offer.billing_basis or "") != BILLING_SUBSCRIBER:
        return {"status": "not_subscriber"}
    if bool(offer.is_open):
        return {"status": "open"}
    stop_at = utc_aware(offer.stop_at) or utc_now()
    offer.stop_at = stop_at
    existing = s.scalar(
        select(SubscriberProjectFinal)
        .where(SubscriberProjectFinal.offer_id == int(offer.id))
        .with_for_update()
    )
    if existing is not None and str(existing.status or "") == "ready":
        return {
            "status": "ready",
            "quantity": int(existing.quantity or 0),
            "gross_cents": int(existing.gross_cents or 0),
            "version": int(existing.version or 1),
            "worker_counts": {
                int(worker_id): int(count or 0)
                for worker_id, count in s.execute(
                    select(SubscriberProjectFinalLine.worker_id, func.count(SubscriberProjectFinalLine.id))
                    .where(SubscriberProjectFinalLine.offer_id == int(offer.id))
                    .group_by(SubscriberProjectFinalLine.worker_id)
                ).all()
            },
        }

    episodes, ambiguous_count = _episodes_present_at_stop_tx(s, offer, stop_at)
    unresolved = [
        row for row in episodes
        if row.source_confidence not in SOURCE_EXACT
        or row.worker_id is None
        or row.worker_offer_link_id is None
    ]
    coverage = s.get(MembershipCoverage, int(offer.channel_id))
    coverage_status = str(getattr(coverage, "status", "unknown") or "unknown")
    offer_start_at = utc_aware(offer.start_at) or stop_at
    overlapping_gap_count = int(
        s.scalar(
            select(func.count(MembershipCoverageGap.id))
            .where(MembershipCoverageGap.channel_id == int(offer.channel_id))
            .where(MembershipCoverageGap.started_at <= stop_at)
            .where(or_(
                MembershipCoverageGap.ended_at.is_(None),
                MembershipCoverageGap.ended_at >= offer_start_at,
            ))
        ) or 0
    )
    legacy_gap_overlaps = bool(
        coverage is not None
        and coverage.gap_started_at is not None
        and (utc_aware(coverage.gap_started_at) or stop_at) <= stop_at
        and (
            coverage.gap_ended_at is None
            or (utc_aware(coverage.gap_ended_at) or offer_start_at) >= offer_start_at
        )
    )
    coverage_problem = bool(
        coverage is None
        or coverage_status != "healthy"
        or overlapping_gap_count
        or legacy_gap_overlaps
    )
    pending_event_count = int(
        s.scalar(
            select(func.count(MembershipEvent.id))
            .where(MembershipEvent.channel_id == int(offer.channel_id))
            .where(MembershipEvent.event_at <= stop_at)
            .where(MembershipEvent.processed_at.is_(None))
        ) or 0
    )

    eligible = [
        row for row in episodes
        if bool(row.admission_eligible)
        and not bool(row.sequence_ambiguous)
        and row.worker_id is not None
        and row.worker_offer_link_id is not None
        and str(row.source_confidence or "") in SOURCE_EXACT
    ]
    eligible.sort(key=lambda row: (utc_aware(row.joined_at) or stop_at, int(row.id)))
    threshold, action = _threshold(offer)
    global_limit = int(threshold) if threshold is not None and action == "stop" else None
    selected: list[MembershipEpisode] = []
    selected_by_worker: dict[int, int] = {}
    worker_limits = _effective_worker_limits_tx(
        s,
        int(offer.id),
        (int(row.worker_id) for row in eligible if row.worker_id is not None),
    )
    for episode in eligible:
        worker_id = int(episode.worker_id)
        limit = worker_limits.get(worker_id)
        if limit is not None and selected_by_worker.get(worker_id, 0) >= int(limit):
            continue
        if global_limit is not None and len(selected) >= global_limit:
            continue
        selected.append(episode)
        selected_by_worker[worker_id] = selected_by_worker.get(worker_id, 0) + 1

    blocking: list[str] = []
    if unresolved and not force_exclude_unresolved:
        blocking.append(f"unresolved_sources:{len(unresolved)}")
    if ambiguous_count and not force_exclude_unresolved:
        blocking.append(f"ambiguous_sequences:{ambiguous_count}")
    if coverage_problem and not force_exclude_unresolved:
        blocking.append(
            f"coverage:{coverage_status}:gaps="
            f"{max(overlapping_gap_count, int(legacy_gap_overlaps))}"
        )
    if pending_event_count:
        blocking.append(f"pending_membership_events:{pending_event_count}")
    status = "review_required" if blocking else "ready"
    quality = (
        "manual_coverage_decision" if force_exclude_unresolved and coverage_problem
        else "manual_exclusions" if force_exclude_unresolved and (unresolved or ambiguous_count)
        else (
            "coverage_gap" if coverage_problem
            else ("pending_events" if pending_event_count else "complete_events")
        )
    )
    version = max(int(getattr(existing, "version", 0) or 0) + 1, 1)
    barrier_event_id = int(
        s.scalar(
            select(func.coalesce(func.max(MembershipEvent.id), 0))
            .where(MembershipEvent.channel_id == int(offer.channel_id))
            .where(MembershipEvent.received_at <= utc_now())
        ) or 0
    )
    if existing is None:
        existing = SubscriberProjectFinal(
            offer_id=int(offer.id),
            status=status,
            stop_at=stop_at,
            barrier_event_id=barrier_event_id,
            financial_limit=global_limit,
            version=version,
        )
        s.add(existing)
        s.flush()
    else:
        s.execute(
            delete(SubscriberProjectFinalLine).where(
                SubscriberProjectFinalLine.final_id == int(existing.id)
            )
        )
        existing.status = status
        existing.stop_at = stop_at
        existing.barrier_event_id = barrier_event_id
        existing.financial_limit = global_limit
        existing.version = version

    gross = 0
    for episode in selected:
        rate = max(int(episode.rate_cents or 0), 0)
        gross += rate
        s.add(SubscriberProjectFinalLine(
            final_id=int(existing.id),
            offer_id=int(offer.id),
            channel_id=int(offer.channel_id),
            user_tg_id=int(episode.user_tg_id),
            worker_id=int(episode.worker_id),
            worker_offer_link_id=int(episode.worker_offer_link_id),
            membership_episode_id=int(episode.id),
            rate_cents=rate,
            amount_cents=rate,
            source_confidence=str(episode.source_confidence or "unknown"),
            joined_at=utc_aware(episode.joined_at) or stop_at,
            final_version=version,
        ))
    existing.quantity = len(selected)
    existing.gross_cents = int(gross)
    existing.membership_quality = quality
    existing.blocking_reason = ",".join(blocking)
    existing.finalized_at = utc_now() if status == "ready" else None
    s.add(existing)
    offer.finalization_status = status
    if status != "ready":
        offer.payment_enabled = False
        offer.payment_delayed = False
        offer.payment_enabled_at = None
    s.add(offer)
    s.flush()
    return {
        "status": status,
        "quantity": len(selected),
        "gross_cents": int(gross),
        "version": version,
        "worker_counts": dict(selected_by_worker),
        "unresolved": len(unresolved),
        "ambiguous": ambiguous_count,
        "membership_quality": quality,
        "blocking_reasons": blocking,
        "pending_membership_events": pending_event_count,
    }


def finalize_subscriber_offer(session_factory, offer_id: int, *, force_exclude_unresolved: bool = False):
    with session_factory() as s:
        with s.begin():
            offer = s.scalar(select(Offer).where(Offer.id == int(offer_id)).with_for_update())
            return finalize_subscriber_offer_tx(
                s, offer if offer is not None else int(offer_id),
                force_exclude_unresolved=force_exclude_unresolved,
            )


def _record_late_discrepancy_tx(s, event: MembershipEvent) -> None:
    event_at = utc_aware(event.event_at)
    if event_at is None:
        return
    if event.offer_id is not None:
        candidates = s.execute(
            select(SubscriberProjectFinal, Offer)
            .join(Offer, Offer.id == SubscriberProjectFinal.offer_id)
            .where(SubscriberProjectFinal.offer_id == int(event.offer_id))
            .where(SubscriberProjectFinal.status == "ready")
        ).all()
    else:
        # An exact project is intentionally not guessed when active windows
        # overlap. A late pre-stop fact is nevertheless relevant to every
        # ready subscriber slice whose window contains its Telegram time.
        candidates = s.execute(
            select(SubscriberProjectFinal, Offer)
            .join(Offer, Offer.id == SubscriberProjectFinal.offer_id)
            .where(Offer.channel_id == int(event.channel_id))
            .where(Offer.billing_basis == BILLING_SUBSCRIBER)
            .where(SubscriberProjectFinal.status == "ready")
        ).all()
    for final, offer in candidates:
        start_at = utc_aware(offer.start_at)
        stop_at = utc_aware(final.stop_at)
        if (
            stop_at is None
            or event_at > stop_at
            or (start_at is not None and event_at < start_at)
        ):
            continue
        existing = s.scalar(
            select(SubscriberFinalDiscrepancy.id)
            .where(SubscriberFinalDiscrepancy.offer_id == int(offer.id))
            .where(SubscriberFinalDiscrepancy.membership_event_id == int(event.id))
            .limit(1)
        )
        if existing is not None:
            continue
        s.add(SubscriberFinalDiscrepancy(
            offer_id=int(offer.id),
            membership_event_id=int(event.id),
            user_tg_id=int(event.affected_user_tg_id),
            kind="late_pre_stop_event",
            details=(
                f"{event.transition_kind} at {event_at.isoformat()} arrived after ready final "
                f"version {int(final.version or 1)}"
            ),
        ))
        if bool(offer.payment_enabled):
            offer.payment_enabled = False
            offer.payment_enabled_at = None
            s.add(offer)


def _accept_membership_event_tx(s, **raw: Any) -> dict[str, Any]:
    """Persist the immutable Telegram fact before any derived projection work."""

    received_at = utc_aware(raw.get("received_at")) or utc_now()
    event_at = utc_aware(raw.get("event_at")) or received_at
    channel_id = int(raw["channel_id"])
    user_tg_id = int(raw["affected_user_tg_id"])
    actor_tg_id = int(raw["actor_tg_id"]) if raw.get("actor_tg_id") is not None else None
    old_status = normalize_status(raw.get("old_status"))
    new_status = normalize_status(raw.get("new_status"))
    old_present = is_present(old_status, raw.get("old_is_member"))
    new_present = is_present(new_status, raw.get("new_is_member"))
    kind = transition_kind(old_present, new_present)
    bot_id = _stable_bot_id(raw.get("bot_id"), required=raw.get("update_id") is not None)
    invite_link = str(raw.get("invite_link") or "").strip()
    source = _source_for_event_tx(
        s,
        channel_id=channel_id,
        invite_link=invite_link,
        event_at=event_at,
        creator_tg_id=(int(raw["invite_creator_tg_id"]) if raw.get("invite_creator_tg_id") is not None else None),
        creates_join_request=(
            bool(raw["invite_creates_join_request"])
            if raw.get("invite_creates_join_request") is not None else None
        ),
    )
    payload_for_key = dict(raw)
    payload_for_key.update({"event_at": event_at, "old_status": old_status, "new_status": new_status})
    event_key = str(raw.get("event_key") or _event_key(payload_for_key))
    existing = s.scalar(select(MembershipEvent).where(MembershipEvent.event_key == event_key).limit(1))
    if existing is not None:
        return {
            "duplicate": True,
            "event_id": int(existing.id),
            "already_processed": existing.processed_at is not None,
        }

    # Admission and rate belong to the accepted fact, not to the time when a
    # background worker happens to project it.  Persist the complete decision
    # in this transaction so a later worker block, rate update or link-mode
    # check cannot rewrite an already accepted join.
    subscriber_rate_cents: int | None = None
    subscriber_rate_version: int | None = None
    subscriber_admission_eligible: bool | None = None
    subscriber_admission_reason: str | None = None
    if kind == "join":
        source_offer = (
            s.get(Offer, int(source["offer_id"]))
            if source.get("offer_id") is not None else None
        )
        subscriber_rate_cents, subscriber_rate_version = _worker_rate_tx(
            s, source.get("worker_id"), source_offer, event_at
        )
        subscriber_admission_eligible, subscriber_admission_reason = (
            _admission_for_episode_tx(
                s,
                offer=source_offer,
                worker_id=source.get("worker_id"),
                worker_offer_link_id=source.get("worker_offer_link_id"),
                source_confidence=str(source.get("confidence") or "unknown"),
                joined_at=event_at,
            )
        )

    event = MembershipEvent(
        event_key=event_key,
        bot_id=bot_id,
        update_id=(int(raw["update_id"]) if raw.get("update_id") is not None else None),
        channel_id=channel_id,
        affected_user_tg_id=user_tg_id,
        actor_tg_id=actor_tg_id,
        event_at=event_at,
        received_at=received_at,
        old_status=old_status,
        new_status=new_status,
        old_is_member=(bool(raw["old_is_member"]) if raw.get("old_is_member") is not None else None),
        new_is_member=(bool(raw["new_is_member"]) if raw.get("new_is_member") is not None else None),
        old_present=old_present,
        new_present=new_present,
        transition_kind=kind,
        leave_reason=classify_leave_reason(
            kind=kind,
            new_status=new_status,
            actor_tg_id=actor_tg_id,
            affected_user_tg_id=user_tg_id,
        ),
        invite_link=invite_link,
        invite_code=_invite_code(invite_link),
        invite_link_is_exact=_is_exact_invite_link(invite_link),
        invite_creator_tg_id=(
            int(raw["invite_creator_tg_id"]) if raw.get("invite_creator_tg_id") is not None else None
        ),
        observed_link_id=source["observed_link_id"],
        worker_offer_link_id=source["worker_offer_link_id"],
        offer_id=source["offer_id"],
        worker_id=source["worker_id"],
        source_confidence=source["confidence"],
        subscriber_rate_cents=subscriber_rate_cents,
        subscriber_rate_version=subscriber_rate_version,
        subscriber_admission_eligible=subscriber_admission_eligible,
        subscriber_admission_reason=subscriber_admission_reason,
        subscriber_resolution_revision=0,
        via_join_request=bool(raw.get("via_join_request", False)),
        via_chat_folder_invite_link=bool(raw.get("via_chat_folder_invite_link", False)),
        payload_json=json.dumps(raw.get("payload") or {}, ensure_ascii=False, sort_keys=True, default=str),
    )
    s.add(event)
    s.flush()
    track_admin = (new_status in {"administrator", "creator", "owner"}
                   or old_status in {"administrator", "creator", "owner"})
    if kind == "join":
        # A join and its channel observation must commit together. Otherwise a
        # transient observation failure permanently understates unique joins.
        record_join_tx(s, event, creator_is_bot=raw.get("invite_creator_is_bot"))
        s.flush()
    track_admin = track_admin and is_admin_channel_tx(s, channel_id)
    if track_admin:
        # Blacklist protection must commit with the inbox fact. A failure must
        # retry this update instead of acknowledging an unprotected admin ID.
        confirm_admin_tx(
            s, user_tg_id, name=str(raw.get("affected_display_name") or ""),
            username=str(raw.get("affected_username") or ""),
            is_bot=bool(raw.get("affected_is_bot")), at=event_at,
        )
        try:
            with s.begin_nested():
                note_role_update_tx(
                    s, channel_id=channel_id, user_tg_id=user_tg_id,
                    is_admin=new_status in {"administrator", "creator", "owner"},
                    role_name=new_status,
                    is_bot=bool(raw.get("affected_is_bot")),
                    name=str(raw.get("affected_display_name") or ""),
                    username=str(raw.get("affected_username") or ""),
                    event_at=event_at,
                )
                s.flush()
        except Exception:
            logging.exception("[channel-admin] Membership observation failed")
    capture_greetings = (kind == "join") and HUB_FEATURES.greetings
    if capture_greetings or track_admin:
        try:
            with s.begin_nested():
                if track_admin:
                    observe_admin_tx(
                        s, channel_id=channel_id, user_tg_id=user_tg_id,
                        is_admin=new_status in {"administrator", "creator", "owner"},
                        observed_at=event_at,
                    )
                if capture_greetings:
                    capture_event_tx(
                        s, source_key=f"join:{event_key}", source_kind="join",
                        channel_id=channel_id, user_tg_id=user_tg_id,
                        username=raw.get("affected_username"),
                        display_name=raw.get("affected_display_name"),
                        channel_title=raw.get("channel_title"),
                        event_at=event_at, recipient_chat_id=user_tg_id,
                        invite_link=invite_link, invite_code=_invite_code(invite_link),
                    )
                s.flush()
        except Exception:
            logging.exception("[greeting] Capture failed; preserving the membership inbox")
    if kind == "join" and HUB_FEATURES.audience_collection:
        try:
            with s.begin_nested():
                record_capture_tx(
                    s,
                    event_key=event_key,
                    source_kind="join",
                    channel_id=channel_id,
                    user_tg_id=user_tg_id,
                    username=raw.get("affected_username"),
                    is_premium=raw.get("affected_is_premium"),
                    event_at=event_at,
                    received_at=received_at,
                )
                s.flush()
        except Exception:
            logging.exception("[audience] Join capture failed; preserving the membership inbox")
    _record_late_discrepancy_tx(s, event)
    coverage = s.get(MembershipCoverage, channel_id)
    if coverage is None:
        coverage = MembershipCoverage(
            channel_id=channel_id,
            status="healthy",
            started_at=received_at,
            revision=1,
        )
    coverage.last_event_at = event_at
    coverage.last_received_at = received_at
    if str(coverage.status or "") == "unknown":
        coverage.status = "healthy"
        coverage.reason = ""
    coverage.revision = max(int(coverage.revision or 0) + 1, 1)
    s.add(coverage)
    s.flush()

    return {
        "duplicate": False,
        "event_id": int(event.id),
        "already_processed": False,
    }


def _apply_membership_event_tx(
    s,
    event_id: int,
    *,
    duplicate: bool = False,
) -> dict[str, Any]:
    channel_id = s.scalar(select(MembershipEvent.channel_id).where(MembershipEvent.id == int(event_id)))
    if channel_id is None:
        raise ValueError("Membership event was not found")
    _lock_channel_offers_tx(s, int(channel_id))
    event = s.scalar(
        select(MembershipEvent)
        .where(MembershipEvent.id == int(event_id))
        .with_for_update()
    )
    if event is None:
        raise ValueError("Membership event was not found")
    if event.processed_at is not None:
        return {
            "duplicate": True,
            "event_id": int(event.id),
            "transition_kind": str(event.transition_kind or "unknown"),
            "offer_id": int(event.offer_id) if event.offer_id is not None else None,
            "worker_id": int(event.worker_id) if event.worker_id is not None else None,
            "source_confidence": str(event.source_confidence or "unknown"),
            "auto_stopped_offer_ids": [],
            "milestone_offer_ids": [],
            "offer_summaries": {},
        }

    if str(event.transition_kind) == "join":
        try:
            with s.begin_nested():
                finalize_join_tx(s, str(event.event_key))
                s.flush()
        except Exception:
            logging.exception("[channel-admin] Join admission failed; membership billing continues")

    # Lock the complete person stream as the database-level serialization
    # point. PostgreSQL consumers applying different event ids for the same
    # person then rebuild in a deterministic order; SQLite serializes writers.
    person_events = s.scalars(
        select(MembershipEvent)
        .where(MembershipEvent.channel_id == int(event.channel_id))
        .where(MembershipEvent.affected_user_tg_id == int(event.affected_user_tg_id))
        .order_by(MembershipEvent.id)
        .with_for_update()
    ).all()

    touched_offers = _rebuild_person_tx(
        s, int(event.channel_id), int(event.affected_user_tg_id)
    )

    # Mark the rebuilt person stream inside the same transaction before an
    # auto-stop evaluates its closing barrier. Any later failure still rolls
    # both the projection and these markers back together.
    processed_at = utc_now()
    for person_event in person_events:
        if person_event.processed_at is None:
            person_event.processed_at = processed_at
            person_event.last_processing_error = ""
            person_event.next_processing_attempt_at = None
            person_event.quarantined_at = None
            s.add(person_event)
    s.flush()

    # A forced/manual retry can recover the last quarantined projection.  Do
    # not leave current coverage permanently red after every quarantined fact
    # for this channel has been successfully rebuilt.
    remaining_quarantined = int(
        s.scalar(
            select(func.count(MembershipEvent.id))
            .where(MembershipEvent.channel_id == int(event.channel_id))
            .where(MembershipEvent.processed_at.is_(None))
            .where(MembershipEvent.quarantined_at.is_not(None))
        ) or 0
    )
    coverage = s.get(MembershipCoverage, int(event.channel_id))
    if (
        remaining_quarantined == 0
        and coverage is not None
        and str(coverage.status or "") == "quarantine"
        and str(coverage.reason or "").startswith("membership_event:")
    ):
        coverage.status = "healthy"
        coverage.reason = ""
        coverage.gap_ended_at = processed_at
        _close_coverage_gaps_tx(s, int(event.channel_id), processed_at)
        coverage.revision = max(int(coverage.revision or 0) + 1, 1)
        s.add(coverage)

    auto_stopped: list[int] = []
    refinalized: list[int] = []
    milestones: list[int] = []
    summaries: dict[int, dict[str, Any]] = {}
    for offer_id in sorted(touched_offers):
        allocation = recalculate_offer_allocations_tx(
            s, int(offer_id), changed_user_tg_id=int(event.affected_user_tg_id),
        )
        summaries[int(offer_id)] = allocation
        if allocation.get("milestone_new"):
            milestones.append(int(offer_id))
        if allocation.get("auto_stop"):
            final = finalize_subscriber_offer_tx(s, int(offer_id))
            allocation["final"] = final
            auto_stopped.append(int(offer_id))
        else:
            touched_offer = s.get(Offer, int(offer_id))
            if (
                touched_offer is not None
                and not bool(touched_offer.is_open)
                and str(touched_offer.finalization_status or "")
                in {"finalizing", "review_required"}
            ):
                final = finalize_subscriber_offer_tx(s, touched_offer)
                allocation["final"] = final
                refinalized.append(int(offer_id))

    return {
        "duplicate": bool(duplicate),
        "event_id": int(event.id),
        "transition_kind": str(event.transition_kind or "unknown"),
        "offer_id": int(event.offer_id) if event.offer_id is not None else None,
        "worker_id": int(event.worker_id) if event.worker_id is not None else None,
        "source_confidence": str(event.source_confidence),
        "auto_stopped_offer_ids": auto_stopped,
        "refinalized_offer_ids": refinalized,
        "milestone_offer_ids": milestones,
        "offer_summaries": summaries,
    }


def ingest_membership_event_tx(s, **raw: Any) -> dict[str, Any]:
    """Compatibility helper for callers that explicitly own one transaction."""

    _lock_channel_offers_tx(s, int(raw["channel_id"]))
    accepted = _accept_membership_event_tx(s, **raw)
    return _apply_membership_event_tx(
        s,
        int(accepted["event_id"]),
        duplicate=bool(accepted.get("duplicate")),
    )


def _prepare_membership_event(raw: dict[str, Any]) -> dict[str, Any]:
    """Freeze values used by idempotency before a persistence retry loop."""
    prepared = dict(raw)
    prepared["event_at"] = utc_aware(raw.get("event_at")) or utc_now()
    prepared["received_at"] = utc_aware(raw.get("received_at")) or utc_now()
    prepared["old_status"] = normalize_status(raw.get("old_status"))
    prepared["new_status"] = normalize_status(raw.get("new_status"))
    prepared["bot_id"] = _stable_bot_id(
        raw.get("bot_id"), required=raw.get("update_id") is not None
    )
    prepared["event_key"] = str(raw.get("event_key") or _event_key(prepared))
    return prepared


def accept_membership_event(session_factory, **raw: Any) -> dict[str, Any]:
    """Commit the immutable inbox fact without running derived projections."""

    prepared = _prepare_membership_event(raw)
    try:
        with session_factory() as s:
            with s.begin():
                begin_sqlite_immediate(s)
                accepted = _accept_membership_event_tx(s, **prepared)
    except IntegrityError:
        # A concurrent consumer can win the event-key uniqueness race. Read
        # the committed winner and still retry its unfinished projection.
        key = str(prepared["event_key"])
        with session_factory() as s:
            event = s.scalar(select(MembershipEvent).where(MembershipEvent.event_key == key).limit(1))
            if event is None:
                raise
            accepted = {
                "duplicate": True,
                "event_id": int(event.id),
                "already_processed": event.processed_at is not None,
            }
    return accepted


def ingest_membership_event(session_factory, **raw: Any) -> dict[str, Any]:
    """Compatibility path: durably accept, then project synchronously."""

    prepared = _prepare_membership_event(raw)
    accepted = accept_membership_event(session_factory, **prepared)
    try:
        with session_factory() as s:
            with s.begin():
                return _apply_membership_event_tx(
                    s,
                    int(accepted["event_id"]),
                    duplicate=bool(accepted.get("duplicate")),
                )
    except Exception as exc:
        _record_membership_projection_failure(
            session_factory, int(accepted["event_id"]), exc
        )
        raise


def _record_membership_projection_failure(
    session_factory,
    event_id: int,
    exc: Exception,
) -> None:
    now = utc_now()
    try:
        with session_factory() as s:
            with s.begin():
                event = s.scalar(
                    select(MembershipEvent)
                    .where(MembershipEvent.id == int(event_id))
                    .with_for_update()
                )
                if event is None or event.processed_at is not None:
                    return
                event.processing_attempts = max(int(event.processing_attempts or 0) + 1, 1)
                event.last_processing_error = f"{type(exc).__name__}: {exc}"[:2000]
                if int(event.processing_attempts) >= 8:
                    event.quarantined_at = now
                    event.next_processing_attempt_at = None
                    coverage = s.get(MembershipCoverage, int(event.channel_id))
                    coverage_was_healthy = coverage is None or str(
                        coverage.status or "unknown"
                    ) in {"healthy", "unknown"}
                    if coverage is None:
                        coverage = MembershipCoverage(
                            channel_id=int(event.channel_id),
                            started_at=utc_aware(event.received_at) or now,
                            status="healthy",
                        )
                    if coverage_was_healthy:
                        coverage.gap_started_at = now
                        _open_coverage_gap_tx(
                            s,
                            int(event.channel_id),
                            now,
                            f"membership_event:{int(event.id)} quarantined",
                        )
                    coverage.status = "quarantine"
                    coverage.reason = (
                        f"membership_event:{int(event.id)} failed "
                        f"{int(event.processing_attempts)} times"
                    )
                    coverage.revision = max(int(coverage.revision or 0) + 1, 1)
                    s.add(coverage)
                else:
                    delay_seconds = min(2 ** int(event.processing_attempts), 300)
                    event.next_processing_attempt_at = now + timedelta(seconds=delay_seconds)
                s.add(event)
    except Exception:
        # The immutable event was already committed. Keep the original
        # projection exception as the caller-visible failure if diagnostics
        # cannot be updated during a database outage.
        return


def process_pending_membership_events(
    session_factory,
    *,
    limit: int = 100,
    force: bool = False,
) -> dict[str, Any]:
    """Retry accepted membership facts whose projection did not commit."""

    batch_limit = max(min(int(limit), 1000), 1)
    now = utc_now()
    with session_factory() as s:
        pending_stmt = (
            select(MembershipEvent.id)
            .where(MembershipEvent.processed_at.is_(None))
            .order_by(MembershipEvent.received_at, MembershipEvent.id)
            .limit(batch_limit)
        )
        if not force:
            pending_stmt = (
                pending_stmt
                .where(MembershipEvent.quarantined_at.is_(None))
                .where(or_(
                    MembershipEvent.next_processing_attempt_at.is_(None),
                    MembershipEvent.next_processing_attempt_at <= now,
                ))
            )
        event_ids = [
            int(value) for value in s.scalars(
                pending_stmt
            ).all()
        ]
    processed = 0
    failed: list[dict[str, Any]] = []
    auto_stopped_offer_ids: set[int] = set()
    refinalized_offer_ids: set[int] = set()
    milestone_offer_ids: set[int] = set()
    affected_offer_ids: set[int] = set()
    for event_id in event_ids:
        try:
            with session_factory() as s:
                with s.begin():
                    result = _apply_membership_event_tx(s, int(event_id))
            processed += 1
            affected_offer_ids.update(result.get("offer_summaries") or {})
            auto_stopped_offer_ids.update(result.get("auto_stopped_offer_ids") or [])
            refinalized_offer_ids.update(result.get("refinalized_offer_ids") or [])
            milestone_offer_ids.update(result.get("milestone_offer_ids") or [])
        except Exception as exc:
            _record_membership_projection_failure(session_factory, int(event_id), exc)
            failed.append({
                "event_id": int(event_id),
                "error": f"{type(exc).__name__}: {exc}"[:500],
            })
    return {
        "selected": len(event_ids),
        "processed": int(processed),
        "failed": failed,
        "affected_offer_ids": sorted(affected_offer_ids),
        "auto_stopped_offer_ids": sorted(auto_stopped_offer_ids),
        "refinalized_offer_ids": sorted(refinalized_offer_ids),
        "milestone_offer_ids": sorted(milestone_offer_ids),
    }


def queue_known_membership_reconciliations(
    session_factory,
    *,
    channel_id: int,
    requested_at: datetime | None = None,
) -> dict[str, int]:
    """Queue one idempotent reconciliation generation for known people."""

    requested_at = utc_aware(requested_at) or utc_now()
    with session_factory() as s:
        with s.begin():
            coverage = s.scalar(
                select(MembershipCoverage)
                .where(MembershipCoverage.channel_id == int(channel_id))
                .with_for_update()
            )
            if coverage is None:
                return {"coverage_revision": 0, "known": 0, "queued": 0}
            revision = max(int(coverage.revision or 1), 1)
            user_ids = [
                int(value)
                for value in s.scalars(
                    select(MembershipState.user_tg_id)
                    .where(MembershipState.channel_id == int(channel_id))
                    .order_by(MembershipState.user_tg_id)
                ).all()
            ]
            if not user_ids:
                return {"coverage_revision": revision, "known": 0, "queued": 0}
            keys = {
                f"{int(channel_id)}:{int(user_id)}:{revision}"
                for user_id in user_ids
            }
            existing = set(s.scalars(
                select(MembershipReconcileJob.job_key).where(
                    MembershipReconcileJob.job_key.in_(sorted(keys))
                )
            ).all())
            queued = 0
            for user_id in user_ids:
                job_key = f"{int(channel_id)}:{int(user_id)}:{revision}"
                if job_key in existing:
                    continue
                s.add(MembershipReconcileJob(
                    job_key=job_key,
                    channel_id=int(channel_id),
                    user_tg_id=int(user_id),
                    coverage_revision=revision,
                    status="pending",
                    requested_at=requested_at,
                ))
                queued += 1
            return {
                "coverage_revision": revision,
                "known": len(user_ids),
                "queued": queued,
            }


def claim_membership_reconcile_jobs(
    session_factory,
    *,
    limit: int = 5,
) -> list[dict[str, int]]:
    """Claim due jobs and freeze each person's state revision before I/O."""

    now = utc_now()
    stale_before = now - timedelta(minutes=5)
    batch_limit = max(min(int(limit), 50), 1)
    with session_factory() as s:
        with s.begin():
            interrupted = s.scalars(
                select(MembershipReconcileJob)
                .where(MembershipReconcileJob.status == "running")
                .where(MembershipReconcileJob.started_at < stale_before)
                .with_for_update(skip_locked=True)
            ).all()
            for job in interrupted:
                job.status = "pending"
                job.next_attempt_at = now
                job.last_error = "interrupted_before_completion"
                s.add(job)
            jobs = s.scalars(
                select(MembershipReconcileJob)
                .where(MembershipReconcileJob.status == "pending")
                .where(or_(
                    MembershipReconcileJob.next_attempt_at.is_(None),
                    MembershipReconcileJob.next_attempt_at <= now,
                ))
                .order_by(MembershipReconcileJob.requested_at, MembershipReconcileJob.id)
                .limit(batch_limit)
                .with_for_update(skip_locked=True)
            ).all()
            result: list[dict[str, int]] = []
            for job in jobs:
                state = s.scalar(
                    select(MembershipState)
                    .where(MembershipState.channel_id == int(job.channel_id))
                    .where(MembershipState.user_tg_id == int(job.user_tg_id))
                    .with_for_update()
                )
                if state is None:
                    job.status = "stale"
                    job.completed_at = now
                    job.last_error = "membership_state_missing"
                    s.add(job)
                    continue
                job.status = "running"
                job.started_at = now
                job.base_state_revision = max(int(state.revision or 1), 1)
                job.attempts = max(int(job.attempts or 0) + 1, 1)
                job.next_attempt_at = None
                job.last_error = ""
                s.add(job)
                result.append({
                    "job_id": int(job.id),
                    "channel_id": int(job.channel_id),
                    "user_tg_id": int(job.user_tg_id),
                    "base_state_revision": int(job.base_state_revision),
                })
            return result


def apply_membership_reconcile_result(
    session_factory,
    *,
    job_id: int,
    observed_status: object,
    observed_is_member: bool | None = None,
    observed_at: datetime | None = None,
) -> dict[str, Any]:
    """Apply a point-in-time observation only if no newer fact won the race."""

    completed_at = utc_aware(observed_at) or utc_now()
    status = normalize_status(observed_status)
    present = is_present(status, observed_is_member)
    with session_factory() as s:
        with s.begin():
            channel_id = s.scalar(select(MembershipReconcileJob.channel_id).where(
                MembershipReconcileJob.id == int(job_id)))
            if channel_id is not None:
                _lock_channel_offers_tx(s, int(channel_id))
            job = s.scalar(
                select(MembershipReconcileJob)
                .where(MembershipReconcileJob.id == int(job_id))
                .with_for_update()
            )
            if job is None:
                raise ValueError("Membership reconciliation job was not found")
            if str(job.status or "") in {"applied", "stale"}:
                return {"status": str(job.status), "job_id": int(job.id)}
            if str(job.status or "") != "running" or job.started_at is None:
                raise ValueError("Membership reconciliation job is not running")
            state = s.scalar(
                select(MembershipState)
                .where(MembershipState.channel_id == int(job.channel_id))
                .where(MembershipState.user_tg_id == int(job.user_tg_id))
                .with_for_update()
            )
            job.observed_at = completed_at
            job.observed_status = status
            job.observed_is_member = observed_is_member
            job.observed_present = present
            job.completed_at = completed_at
            if (
                state is None
                or int(state.revision or 0) != int(job.base_state_revision or 0)
            ):
                job.status = "stale"
                job.last_error = "newer_membership_state_revision"
                s.add(job)
                return {"status": "stale", "job_id": int(job.id)}

            # This is only a present-time observation.  It deliberately does
            # not create/close MembershipEpisode and therefore cannot invent a
            # join timestamp, leave reason, source, or billable unit.
            state.is_present = present
            state.status = status
            state.confidence = "reconciled" if present is not None else "unknown"
            state.last_received_at = completed_at
            state.unknown_since = (
                None if present is not None else (state.unknown_since or completed_at)
            )
            state.revision = max(int(state.revision or 0) + 1, 1)
            s.add(state)
            affected_offer_ids: list[int] = []
            allocation_summaries: dict[int, dict[str, Any]] = {}
            if present is False:
                participations = s.scalars(
                    select(SubscriberParticipation)
                    .join(Offer, Offer.id == SubscriberParticipation.offer_id)
                    .where(SubscriberParticipation.channel_id == int(job.channel_id))
                    .where(SubscriberParticipation.user_tg_id == int(job.user_tg_id))
                    .where(Offer.is_open.is_(True))
                    .with_for_update()
                ).all()
                for participation in participations:
                    participation.is_present = False
                    participation.is_eligible = False
                    participation.is_billable = False
                    participation.exclusion_reason = "reconciled_absent"
                    participation.revision = max(int(participation.revision or 0) + 1, 1)
                    participation.updated_at = completed_at
                    s.add(participation)
                    affected_offer_ids.append(int(participation.offer_id))
                s.flush()
                for offer_id in sorted(set(affected_offer_ids)):
                    allocation_summaries[offer_id] = recalculate_offer_allocations_tx(
                        s, offer_id
                    )
            job.status = "applied"
            job.last_error = ""
            s.add(job)
            return {
                "status": "applied",
                "job_id": int(job.id),
                "is_present": present,
                "state_revision": int(state.revision),
                "affected_offer_ids": sorted(set(affected_offer_ids)),
                "offer_summaries": allocation_summaries,
            }


def fail_membership_reconcile_job(
    session_factory,
    *,
    job_id: int,
    error: object,
    permanent: bool = False,
) -> dict[str, Any]:
    """Retry transport failures without changing anyone's membership state."""

    now = utc_now()
    with session_factory() as s:
        with s.begin():
            job = s.scalar(
                select(MembershipReconcileJob)
                .where(MembershipReconcileJob.id == int(job_id))
                .with_for_update()
            )
            if job is None:
                return {"status": "missing", "job_id": int(job_id)}
            if str(job.status or "") in {"applied", "stale", "failed"}:
                return {"status": str(job.status), "job_id": int(job.id)}
            job.last_error = str(error or "unknown reconciliation failure")[:2000]
            if permanent or int(job.attempts or 0) >= 5:
                job.status = "failed"
                job.completed_at = now
                job.next_attempt_at = None
            else:
                job.status = "pending"
                job.next_attempt_at = now + timedelta(
                    seconds=min(2 ** max(int(job.attempts or 1), 1), 300)
                )
            s.add(job)
            return {
                "status": str(job.status),
                "job_id": int(job.id),
                "attempts": int(job.attempts or 0),
            }


def confirm_subscriber_source(
    session_factory,
    *,
    offer_id: int,
    user_tg_id: int,
    membership_episode_id: int,
    worker_offer_link_id: int,
    decided_by_tg_id: int,
    comment: str,
    authorization_check: Callable[[Any, int, int], None] | None = None,
) -> dict[str, Any]:
    """Manually confirm an unresolved source before the ready final."""

    normalized_comment = " ".join(str(comment or "").split())
    if not normalized_comment:
        raise ValueError("A manual source confirmation requires a comment")
    with session_factory() as s:
        with s.begin():
            channel_id = s.scalar(select(Offer.channel_id).where(Offer.id == int(offer_id)))
            if channel_id is not None:
                _lock_channel_offers_tx(s, int(channel_id))
            offer = s.scalar(select(Offer).where(Offer.id == int(offer_id)).with_for_update())
            if offer is None or str(offer.billing_basis or "") != BILLING_SUBSCRIBER:
                raise ValueError("Subscriber offer was not found")
            if str(offer.finalization_status or "") == "ready":
                raise ValueError("A ready financial final cannot be rewritten")
            episode = s.get(MembershipEpisode, int(membership_episode_id))
            if episode is None or int(episode.user_tg_id) != int(user_tg_id):
                raise ValueError("Membership episode was not found")
            if int(episode.channel_id) != int(offer.channel_id):
                raise ValueError("Membership episode belongs to another channel")
            participation = s.scalar(
                select(SubscriberParticipation).where(
                    SubscriberParticipation.offer_id == int(offer_id),
                    SubscriberParticipation.user_tg_id == int(user_tg_id),
                )
            )
            if (
                participation is None
                or int(participation.current_episode_id or 0) != int(episode.id)
                or not bool(episode.is_open)
            ):
                raise ValueError("Membership episode is no longer active for this participant")
            link = s.get(WorkerOfferLink, int(worker_offer_link_id))
            if link is None or int(link.offer_id) != int(offer_id):
                raise ValueError("The selected link does not belong to this offer")
            if authorization_check is not None:
                authorization_check(s, int(offer_id), int(link.worker_id))
            if episode.opening_event_id is None:
                raise ValueError("An unobserved join cannot receive a financial source")
            previous_revision = int(
                s.scalar(
                    select(func.coalesce(func.max(SubscriberAttributionResolution.revision), 0))
                    .where(SubscriberAttributionResolution.offer_id == int(offer_id))
                    .where(SubscriberAttributionResolution.user_tg_id == int(user_tg_id))
                ) or 0
            )
            resolution = SubscriberAttributionResolution(
                offer_id=int(offer_id),
                user_tg_id=int(user_tg_id),
                membership_episode_id=int(episode.id),
                opening_event_id=int(episode.opening_event_id),
                worker_id=int(link.worker_id),
                worker_offer_link_id=int(link.id),
                evidence_kind="manual_confirmed",
                confidence="manual_confirmed",
                revision=previous_revision + 1,
                decided_by_tg_id=int(decided_by_tg_id),
                comment=normalized_comment[:500],
            )
            s.add(resolution)
            _rebuild_person_tx(s, int(episode.channel_id), int(user_tg_id))
            allocation = recalculate_offer_allocations_tx(s, int(offer_id))
            if allocation.get("auto_stop"):
                allocation["final"] = finalize_subscriber_offer_tx(s, offer)
            return {"resolution_revision": previous_revision + 1, **allocation}


def set_membership_coverage(
    session_factory,
    *,
    channel_id: int,
    status: str,
    reason: str = "",
    observed_at: datetime | None = None,
) -> dict[str, Any]:
    normalized = str(status or "unknown")
    if normalized not in {"healthy", "gap", "no_rights", "quarantine", "unknown"}:
        raise ValueError("Unsupported membership coverage status")
    now = utc_aware(observed_at) or utc_now()
    with session_factory() as s:
        with s.begin():
            row = s.get(MembershipCoverage, int(channel_id))
            previous_status = str(getattr(row, "status", "unknown") or "unknown")
            is_new = row is None
            if row is None:
                row = MembershipCoverage(
                    channel_id=int(channel_id), started_at=now, status=normalized
                )
            current_status = str(row.status or "unknown")
            if normalized != "healthy" and (is_new or current_status in {"healthy", "unknown"}):
                row.gap_started_at = now
                _open_coverage_gap_tx(s, int(channel_id), now, str(reason or normalized))
            if normalized == "healthy" and not is_new and current_status != "healthy":
                row.gap_ended_at = now
                _close_coverage_gaps_tx(s, int(channel_id), now)
            row.status = normalized
            row.reason = str(reason or "")[:2000]
            row.revision = max(int(row.revision or 0) + 1, 1)
            s.add(row)
            s.flush()
            return {
                "channel_id": int(channel_id),
                "previous_status": previous_status,
                "status": normalized,
                "revision": int(row.revision),
            }


def required_polling_update_types(dispatcher) -> list[str]:
    """Return aiogram's full resolved list and assert membership coverage."""

    update_types = list(dispatcher.resolve_used_update_types())
    required = {"chat_join_request", "chat_member", "my_chat_member"}
    missing = sorted(required - set(update_types))
    if missing:
        raise RuntimeError("Dispatcher is missing required update types: " + ", ".join(missing))
    return update_types
