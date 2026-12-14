"""Read persisted point-in-time membership observations without inventing events."""
from datetime import datetime, timezone

from sqlalchemy import select

from db import MembershipEvent, MembershipReconcileJob


def aware(value: datetime) -> datetime:
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def reconciliations_tx(s, channel_id, user_ids, *, as_of=None, absent_only=False):
    if not user_ids:
        return {}
    stmt = select(MembershipReconcileJob).where(
        MembershipReconcileJob.channel_id == int(channel_id),
        MembershipReconcileJob.user_tg_id.in_(sorted(user_ids)),
        MembershipReconcileJob.status == "applied",
        MembershipReconcileJob.observed_at.is_not(None),
    )
    if as_of is not None:
        stmt = stmt.where(MembershipReconcileJob.observed_at <= as_of)
    if absent_only:
        stmt = stmt.where(MembershipReconcileJob.observed_present.is_(False))
    result = {}
    for row in s.scalars(stmt.order_by(MembershipReconcileJob.observed_at, MembershipReconcileJob.id)):
        result[int(row.user_tg_id)] = row
    return result


def presence_at_tx(s, channel_id, user_ids, as_of):
    """Latest known presence and absence reason at a cutoff, including reconciliation.

    A getChatMember observation proves state only at its observation time. It
    neither proves an earlier exit time nor identifies who brought a return.
    """
    if not user_ids:
        return {}
    rows = s.scalars(select(MembershipEvent).where(
        MembershipEvent.channel_id == int(channel_id),
        MembershipEvent.affected_user_tg_id.in_(sorted(user_ids)),
        MembershipEvent.event_at <= as_of,
        MembershipEvent.new_present.is_not(None),
        MembershipEvent.processed_at.is_not(None),
    ).order_by(MembershipEvent.event_at, MembershipEvent.id))
    result = {}
    for row in rows:
        result[int(row.affected_user_tg_id)] = {
            "present": row.new_present, "at": aware(row.event_at),
            "reason": str(row.leave_reason or "unknown"),
        }
    for uid, row in reconciliations_tx(s, channel_id, user_ids, as_of=as_of).items():
        if uid not in result or aware(row.observed_at) >= result[uid]["at"]:
            result[uid] = {"present": row.observed_present,
                           "at": aware(row.observed_at), "reason": "unknown"}
    return result
