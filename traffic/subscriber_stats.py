"""Subscriber, conversion and retention statistics over membership facts."""

from __future__ import annotations

import csv
from datetime import datetime, timezone
import io
from typing import Any

from sqlalchemy import func, or_, select

from db import (
    Lead,
    LeadIngestEvent,
    MembershipEpisode,
    MembershipState,
    Offer,
    ProjectSubscriberAcquisition,
    RequestMembershipLink,
    SubscriberParticipation,
    SubscriberProjectFinal,
    SubscriberProjectFinalLine,
    WorkerOfferLink,
)


def _pct(value: int, total: int) -> float | None:
    return None if int(total) <= 0 else (int(value) * 100.0 / int(total))


def _utc_aware(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _latest_episode_for_people(s, channel_id: int, user_ids: set[int]) -> dict[int, MembershipEpisode]:
    if not user_ids:
        return {}
    rows = s.scalars(
        select(MembershipEpisode)
        .where(MembershipEpisode.channel_id == int(channel_id))
        .where(MembershipEpisode.user_tg_id.in_(sorted(user_ids)))
        .order_by(MembershipEpisode.user_tg_id.asc(), MembershipEpisode.joined_at.asc().nullsfirst(), MembershipEpisode.id.asc())
    ).all()
    result: dict[int, MembershipEpisode] = {}
    for row in rows:
        result[int(row.user_tg_id)] = row
    return result


def get_project_subscriber_stats(s, offer_id: int, *, as_of: datetime | None = None) -> dict[str, Any]:
    offer = s.get(Offer, int(offer_id))
    if offer is None:
        raise ValueError("Offer was not found")
    cutoff = _utc_aware(as_of)

    # Episodes are the effective attribution projection. Unlike immutable raw
    # events, they include an administrator's audited source confirmation.
    join_stmt = (
        select(
            MembershipEpisode.user_tg_id,
            MembershipEpisode.worker_offer_link_id,
            MembershipEpisode.worker_id,
        )
        .where(MembershipEpisode.offer_id == int(offer_id))
        .where(MembershipEpisode.opening_event_id.is_not(None))
        .order_by(MembershipEpisode.joined_at.asc(), MembershipEpisode.id.asc())
    )
    if cutoff is not None:
        join_stmt = join_stmt.where(MembershipEpisode.joined_at <= cutoff)
    join_rows = s.execute(join_stmt).all()
    join_users = {int(row[0]) for row in join_rows}
    join_events = len(join_rows)
    return_events = max(join_events - len(join_users), 0)

    acquisition_stmt = (
        select(ProjectSubscriberAcquisition)
        .where(ProjectSubscriberAcquisition.offer_id == int(offer_id))
    )
    if cutoff is not None:
        acquisition_stmt = acquisition_stmt.where(
            ProjectSubscriberAcquisition.acquired_at <= cutoff
        )
    acquisitions = s.scalars(acquisition_stmt).all()
    cohort_users = {int(row.user_tg_id) for row in acquisitions}
    cohort_size = len(cohort_users)
    states = {}
    latest_episodes: dict[int, MembershipEpisode] = {}
    if cohort_users and cutoff is None:
        states = {
            int(row.user_tg_id): row
            for row in s.scalars(
                select(MembershipState)
                .where(MembershipState.channel_id == int(offer.channel_id))
                .where(MembershipState.user_tg_id.in_(sorted(cohort_users)))
            ).all()
        }
        latest_episodes = _latest_episode_for_people(
            s, int(offer.channel_id), cohort_users
        )
    elif cohort_users:
        episode_rows = s.scalars(
            select(MembershipEpisode)
            .where(MembershipEpisode.channel_id == int(offer.channel_id))
            .where(MembershipEpisode.user_tg_id.in_(sorted(cohort_users)))
            .where(MembershipEpisode.joined_at.is_not(None))
            .where(MembershipEpisode.joined_at <= cutoff)
            .order_by(
                MembershipEpisode.user_tg_id.asc(),
                MembershipEpisode.joined_at.asc(),
                MembershipEpisode.id.asc(),
            )
        ).all()
        for episode in episode_rows:
            latest_episodes[int(episode.user_tg_id)] = episode

    from membership_observations import presence_at_tx
    cutoff_observations = presence_at_tx(
        s, int(offer.channel_id), cohort_users, cutoff
    ) if cutoff is not None else {}
    present = voluntary_absent = removed_absent = unknown_absent = unknown_state = 0
    for user_id in cohort_users:
        episode = latest_episodes.get(user_id)
        if cutoff is None:
            state = states.get(user_id)
            if state is None or state.is_present is None:
                unknown_state += 1
                continue
            if bool(state.is_present):
                present += 1
                continue
        else:
            observation = cutoff_observations.get(user_id)
            if observation is None or observation["present"] is None:
                unknown_state += 1
                continue
            if observation["present"]:
                present += 1
                continue
        reason = str(getattr(episode, "end_reason", "") or "unknown")
        if cutoff is not None:
            reason = cutoff_observations[user_id]["reason"]
        elif str(getattr(states.get(user_id), "confidence", "")) == "reconciled":
            reason = "unknown"
        if reason == "voluntary":
            voluntary_absent += 1
        elif reason == "removed":
            removed_absent += 1
        else:
            unknown_absent += 1

    voluntary_stmt = (
        select(MembershipEpisode.user_tg_id)
        .where(MembershipEpisode.offer_id == int(offer_id))
        .where(MembershipEpisode.end_reason == "voluntary")
    )
    removed_stmt = (
        select(MembershipEpisode.user_tg_id)
        .where(MembershipEpisode.offer_id == int(offer_id))
        .where(MembershipEpisode.end_reason == "removed")
    )
    returned_stmt = (
        select(MembershipEpisode.user_tg_id)
        .where(MembershipEpisode.offer_id == int(offer_id))
        .where(MembershipEpisode.is_return == True)  # noqa: E712
    )
    if cutoff is not None:
        voluntary_stmt = voluntary_stmt.where(MembershipEpisode.left_at <= cutoff)
        removed_stmt = removed_stmt.where(MembershipEpisode.left_at <= cutoff)
        returned_stmt = returned_stmt.where(MembershipEpisode.joined_at <= cutoff)
    ever_voluntary = len({int(value) for value in s.scalars(voluntary_stmt).all()})
    ever_removed = len({int(value) for value in s.scalars(removed_stmt).all()})
    returned_after_exit = len({int(value) for value in s.scalars(returned_stmt).all()})

    lead_request_stmt = select(Lead.user_tg_id).where(
        Lead.offer_id == int(offer_id)
    )
    if cutoff is not None:
        lead_request_stmt = lead_request_stmt.where(Lead.created_at <= cutoff)
    request_users = {
        int(value) for value in s.scalars(lead_request_stmt.distinct()).all()
    }
    offer_links = s.scalars(
        select(WorkerOfferLink).where(WorkerOfferLink.offer_id == int(offer_id))
    ).all()
    invite_urls = {
        str(row.invite_link or "").strip() for row in offer_links
        if str(row.invite_link or "").strip()
    }
    invite_codes = {
        str(row.invite_code or "").strip() for row in offer_links
        if str(row.invite_code or "").strip()
    }
    from request_history import request_facts
    fact_relation = request_facts()
    facts = fact_relation.c
    ingest_conditions = []
    if invite_urls:
        ingest_conditions.append(facts.invite_link.in_(sorted(invite_urls)))
    if invite_codes:
        ingest_conditions.append(facts.invite_code.in_(sorted(invite_codes)))
    request_event_users: list[int] = []
    if ingest_conditions:
        request_stmt = (
            select(facts.user_tg_id)
            .where(facts.source_channel_id == int(offer.channel_id))
            .where(facts.event_at >= offer.start_at)
            .where(or_(*ingest_conditions))
        )
        if offer.stop_at is not None:
            request_stmt = request_stmt.where(facts.event_at <= offer.stop_at)
        if cutoff is not None:
            request_stmt = request_stmt.where(facts.event_at <= cutoff)
        request_event_users = [
            int(value) for value in s.scalars(
                request_stmt.order_by(facts.event_at.asc(), facts.ingest_key.asc())
            ).all()
        ]
    request_users.update(request_event_users)
    # Old databases may have current Lead rows without their durable inbox
    # history.  In that case keep the conservative one-event-per-known-user
    # fallback instead of displaying a false zero.
    request_events = len(request_event_users) + len(request_users - set(request_event_users))
    confirmed_requester_stmt = (
        select(Lead.user_tg_id)
        .join(RequestMembershipLink, RequestMembershipLink.lead_id == Lead.id)
        .join(
            MembershipEpisode,
            MembershipEpisode.id == RequestMembershipLink.membership_episode_id,
        )
        .where(MembershipEpisode.offer_id == int(offer_id))
        .where(RequestMembershipLink.confidence == "confirmed")
    )
    if cutoff is not None:
        confirmed_requester_stmt = confirmed_requester_stmt.where(
            MembershipEpisode.joined_at <= cutoff
        )
    confirmed_requesters = {
        int(user_id) for user_id in s.scalars(
            confirmed_requester_stmt.distinct()
        ).all()
    }
    durable_confirmed = (
        select(MembershipEpisode.user_tg_id)
        .join(WorkerOfferLink, WorkerOfferLink.id == MembershipEpisode.worker_offer_link_id)
        .join(fact_relation, (facts.user_tg_id == MembershipEpisode.user_tg_id)
              & (facts.source_channel_id == MembershipEpisode.channel_id)
              & (facts.event_at <= MembershipEpisode.joined_at)
              & (facts.event_at >= offer.start_at)
              & or_(facts.invite_link == WorkerOfferLink.invite_link,
                     (facts.invite_code != "") & (facts.invite_code == WorkerOfferLink.invite_code)))
        .where(MembershipEpisode.offer_id == int(offer_id))
    )
    if cutoff is not None:
        durable_confirmed = durable_confirmed.where(MembershipEpisode.joined_at <= cutoff)
    if offer.stop_at is not None:
        durable_confirmed = durable_confirmed.where(facts.event_at <= offer.stop_at)
    confirmed_requesters.update(int(uid) for uid in s.scalars(durable_confirmed.distinct()))
    direct_without_request = len(join_users - request_users)

    participation_rows = s.scalars(
        select(SubscriberParticipation).where(SubscriberParticipation.offer_id == int(offer_id))
    ).all()
    provisional_quantity = sum(1 for row in participation_rows if bool(row.is_billable))
    provisional_cents = sum(
        max(int(row.rate_cents or 0), 0)
        for row in participation_rows if bool(row.is_billable)
    )
    unresolved_sources = sum(
        1 for row in participation_rows
        if bool(row.is_present) and str(row.source_confidence or "") not in {
            "telegram_link_exact", "approval_operation_confirmed", "manual_confirmed"
        }
    )

    final = s.scalar(
        select(SubscriberProjectFinal).where(SubscriberProjectFinal.offer_id == int(offer_id)).limit(1)
    )
    if final is not None:
        from billable_units_service import get_billable_pricing_by_pair
        final_summaries = [
            summary
            for (_worker_id, current_offer_id), summary in
            get_billable_pricing_by_pair(s, [int(offer_id)]).items()
            if int(current_offer_id) == int(offer_id)
        ]
        final_quantity = sum(int(row.get("quantity") or 0) for row in final_summaries)
        final_cents = sum(int(row.get("amount_cents") or 0) for row in final_summaries)
    else:
        final_quantity = None
        final_cents = None

    links_by_user: dict[int, set[int]] = {}
    workers_by_user: dict[int, set[int]] = {}
    for user_id, link_id, worker_id in join_rows:
        uid = int(user_id)
        if link_id is not None:
            links_by_user.setdefault(uid, set()).add(int(link_id))
        if worker_id is not None:
            workers_by_user.setdefault(uid, set()).add(int(worker_id))
    link_intersection_users = sum(1 for values in links_by_user.values() if len(values) > 1)
    worker_intersection_users = sum(1 for values in workers_by_user.values() if len(values) > 1)

    retention = {
        "cohort": cohort_size,
        "present": present,
        "voluntary_absent": voluntary_absent,
        "removed_absent": removed_absent,
        "unknown_absent": unknown_absent,
        "unknown_state": unknown_state,
        "present_pct": _pct(present, cohort_size),
        "voluntary_absent_pct": _pct(voluntary_absent, cohort_size),
        "removed_absent_pct": _pct(removed_absent, cohort_size),
        "absent_pct": _pct(voluntary_absent + removed_absent + unknown_absent, cohort_size),
        "unknown_state_pct": _pct(unknown_state, cohort_size),
        "ever_voluntary": ever_voluntary,
        "ever_voluntary_pct": _pct(ever_voluntary, cohort_size),
        "ever_removed": ever_removed,
        "returned_after_exit": returned_after_exit,
    }
    assert cohort_size == present + voluntary_absent + removed_absent + unknown_absent + unknown_state

    return {
        "offer_id": int(offer_id),
        "channel_id": int(offer.channel_id),
        "billing_basis": str(getattr(offer, "billing_basis", "join_request") or "join_request"),
        "as_of": cutoff or datetime.now(timezone.utc),
        "request_events": request_events,
        "request_users": len(request_users),
        "join_events": join_events,
        "join_users": len(join_users),
        "first_project_users": cohort_size,
        "return_events": return_events,
        "direct_without_request": direct_without_request,
        "converted_requesters": len(confirmed_requesters),
        "request_conversion_pct": _pct(len(confirmed_requesters), len(request_users)),
        "provisional_quantity": provisional_quantity,
        "provisional_cents": provisional_cents,
        "final_quantity": final_quantity,
        "final_cents": final_cents,
        "final_status": str(final.status) if final is not None else None,
        "membership_quality": str(final.membership_quality) if final is not None else "live_events",
        "unresolved_sources": unresolved_sources,
        "retention": retention,
        "link_intersection_users": link_intersection_users,
        "worker_intersection_users": worker_intersection_users,
    }


def get_project_source_stats(s, offer_id: int) -> dict[str, dict[int | None, dict[str, int]]]:
    """Return distinct first-cohort and current/final source groupings."""

    first_worker = {
        key: int(value)
        for key, value in s.execute(
            select(ProjectSubscriberAcquisition.first_worker_id, func.count(ProjectSubscriberAcquisition.id))
            .where(ProjectSubscriberAcquisition.offer_id == int(offer_id))
            .group_by(ProjectSubscriberAcquisition.first_worker_id)
        ).all()
    }
    first_link = {
        key: int(value)
        for key, value in s.execute(
            select(ProjectSubscriberAcquisition.first_worker_offer_link_id, func.count(ProjectSubscriberAcquisition.id))
            .where(ProjectSubscriberAcquisition.offer_id == int(offer_id))
            .group_by(ProjectSubscriberAcquisition.first_worker_offer_link_id)
        ).all()
    }
    current_worker = {
        key: int(value)
        for key, value in s.execute(
            select(SubscriberParticipation.current_worker_id, func.count(SubscriberParticipation.id))
            .where(SubscriberParticipation.offer_id == int(offer_id))
            .where(SubscriberParticipation.is_present == True)  # noqa: E712
            .group_by(SubscriberParticipation.current_worker_id)
        ).all()
    }
    current_link = {
        key: int(value)
        for key, value in s.execute(
            select(SubscriberParticipation.current_worker_offer_link_id, func.count(SubscriberParticipation.id))
            .where(SubscriberParticipation.offer_id == int(offer_id))
            .where(SubscriberParticipation.is_present == True)  # noqa: E712
            .group_by(SubscriberParticipation.current_worker_offer_link_id)
        ).all()
    }
    final_worker = {
        key: int(value)
        for key, value in s.execute(
            select(SubscriberProjectFinalLine.worker_id, func.count(SubscriberProjectFinalLine.id))
            .where(SubscriberProjectFinalLine.offer_id == int(offer_id))
            .group_by(SubscriberProjectFinalLine.worker_id)
        ).all()
    }
    final_link = {
        key: int(value)
        for key, value in s.execute(
            select(SubscriberProjectFinalLine.worker_offer_link_id, func.count(SubscriberProjectFinalLine.id))
            .where(SubscriberProjectFinalLine.offer_id == int(offer_id))
            .group_by(SubscriberProjectFinalLine.worker_offer_link_id)
        ).all()
    }
    return {
        "first": {"workers": first_worker, "links": first_link},
        "current": {"workers": current_worker, "links": current_link},
        "final": {"workers": final_worker, "links": final_link},
    }


def _csv_safe(value: object) -> object:
    if not isinstance(value, str):
        return value
    return "'" + value if value.startswith(("=", "+", "-", "@")) else value


def export_project_subscriber_csv(session_factory, offer_id: int) -> tuple[str, bytes]:
    """Build a UTF-8 CSV with one auditable row per observed project person."""

    with session_factory() as s:
        offer = s.get(Offer, int(offer_id))
        if offer is None:
            raise ValueError("Offer was not found")
        if str(getattr(offer, "billing_basis", "") or "") != "subscriber":
            raise ValueError("Offer is not subscriber-billed")

        acquisitions = {
            int(row.user_tg_id): row
            for row in s.scalars(
                select(ProjectSubscriberAcquisition)
                .where(ProjectSubscriberAcquisition.offer_id == int(offer_id))
            ).all()
        }
        participations = {
            int(row.user_tg_id): row
            for row in s.scalars(
                select(SubscriberParticipation)
                .where(SubscriberParticipation.offer_id == int(offer_id))
            ).all()
        }
        final = s.scalar(
            select(SubscriberProjectFinal)
            .where(SubscriberProjectFinal.offer_id == int(offer_id))
            .limit(1)
        )
        final_lines = {
            int(row.user_tg_id): row
            for row in s.scalars(
                select(SubscriberProjectFinalLine)
                .where(SubscriberProjectFinalLine.offer_id == int(offer_id))
            ).all()
        }
        join_events = s.scalars(
            select(MembershipEpisode)
            .where(MembershipEpisode.offer_id == int(offer_id))
            .where(MembershipEpisode.opening_event_id.is_not(None))
            .order_by(MembershipEpisode.joined_at, MembershipEpisode.id)
        ).all()
        joins_by_user: dict[int, list[MembershipEpisode]] = {}
        for episode in join_events:
            joins_by_user.setdefault(int(episode.user_tg_id), []).append(episode)

        user_ids = set(acquisitions) | set(participations) | set(final_lines) | set(joins_by_user)
        states = {
            int(row.user_tg_id): row
            for row in s.scalars(
                select(MembershipState)
                .where(MembershipState.channel_id == int(offer.channel_id))
                .where(MembershipState.user_tg_id.in_(sorted(user_ids)))
            ).all()
        } if user_ids else {}
        latest_episodes = _latest_episode_for_people(
            s, int(offer.channel_id), user_ids
        )
        stop_at = _utc_aware(getattr(final, "stop_at", None) or offer.stop_at)
        present_at_stop: set[int] = set()
        if user_ids and stop_at is not None:
            from membership_observations import presence_at_tx
            present_at_stop = {
                user_id
                for user_id, observation in presence_at_tx(
                    s, int(offer.channel_id), user_ids, stop_at
                ).items()
                if observation["present"] is True
            }
        request_users = {
            int(value) for value in s.scalars(
                select(Lead.user_tg_id)
                .where(Lead.offer_id == int(offer_id))
                .distinct()
            ).all()
        }
        from request_history import request_facts
        archived_requests = request_facts().c
        request_users.update(int(uid) for uid in s.scalars(
            select(archived_requests.user_tg_id)
            .join(WorkerOfferLink, WorkerOfferLink.invite_link == archived_requests.invite_link)
            .where(WorkerOfferLink.offer_id == int(offer_id))
            .where(archived_requests.source_channel_id == int(offer.channel_id))
            .where(archived_requests.event_at >= offer.start_at)
            .where(archived_requests.event_at <= (offer.stop_at or datetime.now(timezone.utc)))
            .distinct()
        ))

        columns = (
            "offer_id", "channel_id", "final_status", "stop_at",
            "user_tg_id", "in_first_project_cohort", "request_known",
            "join_events", "return_events", "join_link_ids", "join_worker_ids",
            "first_joined_at", "first_worker_id", "first_link_id",
            "current_present", "current_absence_reason", "current_worker_id",
            "current_link_id", "current_source_confidence",
            "provisional_billable", "provisional_exclusion_reason",
            "present_at_stop", "final_billable", "final_worker_id",
            "final_link_id", "final_rate_cents", "final_amount_cents",
            "final_source_confidence", "final_version", "membership_quality",
        )
        stream = io.StringIO(newline="")
        writer = csv.DictWriter(stream, fieldnames=columns, delimiter=";", lineterminator="\n")
        writer.writeheader()
        for user_id in sorted(user_ids):
            acquisition = acquisitions.get(user_id)
            participation = participations.get(user_id)
            final_line = final_lines.get(user_id)
            state = states.get(user_id)
            latest_episode = latest_episodes.get(user_id)
            events = joins_by_user.get(user_id, [])
            link_ids = sorted({int(row.worker_offer_link_id) for row in events if row.worker_offer_link_id is not None})
            worker_ids = sorted({int(row.worker_id) for row in events if row.worker_id is not None})
            current_present = (
                "unknown" if state is None or state.is_present is None
                else ("yes" if bool(state.is_present) else "no")
            )
            current_absence_reason = ""
            if current_present == "no":
                current_absence_reason = str(
                    getattr(latest_episode, "end_reason", "") or "unknown"
                )
            writer.writerow({
                "offer_id": int(offer_id),
                "channel_id": int(offer.channel_id),
                "final_status": str(getattr(final, "status", "") or "open"),
                "stop_at": (_utc_aware(getattr(final, "stop_at", None) or offer.stop_at).isoformat()
                            if (getattr(final, "stop_at", None) or offer.stop_at) is not None else ""),
                "user_tg_id": user_id,
                "in_first_project_cohort": "yes" if acquisition is not None else "no",
                "request_known": "yes" if user_id in request_users else "no",
                "join_events": len(events),
                "return_events": max(len(events) - 1, 0),
                "join_link_ids": "|".join(map(str, link_ids)),
                "join_worker_ids": "|".join(map(str, worker_ids)),
                "first_joined_at": (
                    _utc_aware(acquisition.acquired_at).isoformat()
                    if acquisition is not None else ""
                ),
                "first_worker_id": (
                    int(acquisition.first_worker_id)
                    if acquisition is not None and acquisition.first_worker_id is not None else ""
                ),
                "first_link_id": (
                    int(acquisition.first_worker_offer_link_id)
                    if acquisition is not None and acquisition.first_worker_offer_link_id is not None else ""
                ),
                "current_present": current_present,
                "current_absence_reason": current_absence_reason,
                "current_worker_id": (
                    int(participation.current_worker_id)
                    if participation is not None and participation.current_worker_id is not None else ""
                ),
                "current_link_id": (
                    int(participation.current_worker_offer_link_id)
                    if participation is not None and participation.current_worker_offer_link_id is not None else ""
                ),
                "current_source_confidence": (
                    str(participation.source_confidence or "") if participation is not None else ""
                ),
                "provisional_billable": (
                    "yes" if participation is not None and participation.is_billable else "no"
                ),
                "provisional_exclusion_reason": (
                    str(participation.exclusion_reason or "") if participation is not None else ""
                ),
                "present_at_stop": "yes" if user_id in present_at_stop else "no",
                "final_billable": "yes" if final_line is not None else "no",
                "final_worker_id": int(final_line.worker_id) if final_line is not None else "",
                "final_link_id": (
                    int(final_line.worker_offer_link_id)
                    if final_line is not None and final_line.worker_offer_link_id is not None else ""
                ),
                "final_rate_cents": int(final_line.rate_cents) if final_line is not None else "",
                "final_amount_cents": int(final_line.amount_cents) if final_line is not None else "",
                "final_source_confidence": (
                    str(final_line.source_confidence or "") if final_line is not None else ""
                ),
                "final_version": int(final.version or 1) if final is not None else "",
                "membership_quality": (
                    str(final.membership_quality or "") if final is not None else "live_events"
                ),
            })

        safe_title = "".join(
            char if char.isalnum() or char in {"-", "_"} else "_"
            for char in str(offer.title or "subscriber")
        ).strip("_")[:40] or "subscriber"
        filename = f"offer_{int(offer_id)}_{safe_title}_subscribers.csv"
        payload = ("\ufeff" + stream.getvalue()).encode("utf-8")
        return str(_csv_safe(filename)), payload
