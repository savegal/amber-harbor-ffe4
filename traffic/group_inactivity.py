"""Quiet, restart-safe checks for approved team members with no traffic for 30 days."""
from __future__ import annotations

import asyncio
import html
import logging
from datetime import datetime, timedelta, timezone

from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup
from sqlalchemy import func, select

from config import CFG
from db import (
    Lead, LeadIngestEvent, MembershipEpisode, MembershipEvent, OfferWorkerFinalLead,
    TeamGroupInactivityAlert, TeamLeadRole, Worker, session,
)
from group_guard import get_config
from hub_features import HUB_FEATURES
from teamlead_access import is_owner

INACTIVE_DAYS = 30
SCAN_INTERVAL_SECONDS = 60 * 60


def _utc(value: datetime) -> datetime:
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def _activity_anchor(s, worker: Worker) -> tuple[datetime, datetime | None]:
    """Use persisted, attributed requests and joins, including stopped offers."""
    dates = [s.scalar(select(func.max(Lead.created_at)).where(Lead.worker_id == worker.id))]
    dates.append(s.scalar(select(func.max(OfferWorkerFinalLead.created_at)).where(
        OfferWorkerFinalLead.worker_id == worker.id)))
    dates.append(s.scalar(select(func.max(MembershipEvent.event_at)).where(
        MembershipEvent.worker_id == worker.id,
        MembershipEvent.transition_kind == "join",
        MembershipEvent.processed_at.is_not(None),
    )))
    dates.append(s.scalar(select(func.max(MembershipEpisode.joined_at)).where(
        MembershipEpisode.worker_id == worker.id,
        MembershipEpisode.opening_event_id.is_not(None),
    )))
    last_activity = max((_utc(value) for value in dates if value is not None), default=None)
    baseline = _utc(worker.approved_at or worker.created_at)
    return max(baseline, last_activity) if last_activity else baseline, last_activity


def _candidate(s, worker: Worker, now: datetime) -> dict | None:
    if not worker.is_approved or worker.is_blocked or is_owner(worker.tg_id):
        return None
    if HUB_FEATURES.teamleads:
        role = s.get(TeamLeadRole, int(worker.id))
        if role is not None and role.is_active:
            return None
    anchor, last_activity = _activity_anchor(s, worker)
    if anchor > now - timedelta(days=INACTIVE_DAYS):
        return None
    return {
        "worker_id": int(worker.id), "user_id": int(worker.tg_id),
        "name": str(worker.display_name or worker.username or worker.tg_id),
        "username": str(worker.username or ""), "anchor": anchor,
        "last_activity": last_activity,
    }


def candidate_by_worker(worker_id: int) -> dict | None:
    with session() as s:
        if _projection_busy(s, datetime.now(timezone.utc) - timedelta(days=INACTIVE_DAYS)):
            return None
        worker = s.get(Worker, int(worker_id))
        return _candidate(s, worker, datetime.now(timezone.utc)) if worker is not None else None


def _projection_busy(s, cutoff: datetime) -> bool:
    # A not-yet-projected event could belong to a candidate. Wait for the
    # ordinary inbox worker instead of sending a possibly false warning.
    pending_lead = s.scalar(select(LeadIngestEvent.id).where(
        LeadIngestEvent.event_at >= cutoff,
        LeadIngestEvent.status.in_(("pending", "processing")),
    ).limit(1))
    if pending_lead is not None:
        return True
    pending_join = s.scalar(select(MembershipEvent.id).where(
        MembershipEvent.event_at >= cutoff,
        MembershipEvent.transition_kind == "join",
        MembershipEvent.processed_at.is_(None),
        MembershipEvent.quarantined_at.is_(None),
    ).limit(1))
    return pending_join is not None


def _candidates() -> list[dict]:
    now = datetime.now(timezone.utc)
    with session() as s:
        if _projection_busy(s, now - timedelta(days=INACTIVE_DAYS)):
            return []
        workers = s.scalars(select(Worker).where(
            Worker.is_approved.is_(True), Worker.is_blocked.is_(False),
        ).order_by(Worker.id)).all()
        return [candidate for worker in workers
                if (candidate := _candidate(s, worker, now)) is not None]


def _reserve(group_id: int, owner_id: int, candidate: dict) -> tuple[int, bool]:
    """Persist the current inactivity spell before attempting Telegram delivery."""
    with session() as s, s.begin():
        row = s.scalar(select(TeamGroupInactivityAlert).where(
            TeamGroupInactivityAlert.group_id == int(group_id),
            TeamGroupInactivityAlert.worker_id == candidate["worker_id"],
            TeamGroupInactivityAlert.owner_tg_id == int(owner_id),
            TeamGroupInactivityAlert.activity_anchor_at == candidate["anchor"],
        ).with_for_update())
        if row is None:
            row = TeamGroupInactivityAlert(
                group_id=int(group_id), worker_id=candidate["worker_id"],
                owner_tg_id=int(owner_id), activity_anchor_at=candidate["anchor"],
                created_at=datetime.now(timezone.utc),
            )
            s.add(row)
            s.flush()
        return int(row.id), row.notified_at is None


def _mark_sent(alert_id: int, anchor: datetime) -> None:
    with session() as s, s.begin():
        row = s.get(TeamGroupInactivityAlert, int(alert_id))
        if row is not None and _utc(row.activity_anchor_at) == anchor:
            row.notified_at = datetime.now(timezone.utc)


def alert_by_id(alert_id: int) -> dict | None:
    with session() as s:
        row = s.get(TeamGroupInactivityAlert, int(alert_id))
        if row is None:
            return None
        worker = s.get(Worker, int(row.worker_id))
        spell_states = s.execute(select(
            TeamGroupInactivityAlert.bot_blocked_at,
            TeamGroupInactivityAlert.group_banned_at,
        ).where(
            TeamGroupInactivityAlert.group_id == row.group_id,
            TeamGroupInactivityAlert.worker_id == row.worker_id,
            TeamGroupInactivityAlert.activity_anchor_at == row.activity_anchor_at,
        )).all()
        return {
            "id": int(row.id), "group_id": int(row.group_id),
            "worker_id": int(row.worker_id), "owner_id": int(row.owner_tg_id),
            "user_id": int(worker.tg_id) if worker is not None else None,
            "worker_blocked": bool(worker.is_blocked) if worker is not None else False,
            "anchor": _utc(row.activity_anchor_at),
            "bot_blocked": any(blocked_at is not None for blocked_at, _ in spell_states),
            "group_banned": any(banned_at is not None for _, banned_at in spell_states),
        }


def mark_group_banned(alert_id: int) -> None:
    with session() as s, s.begin():
        row = s.get(TeamGroupInactivityAlert, int(alert_id))
        if row is not None:
            row.group_banned_at = datetime.now(timezone.utc)


def alert_keyboard(alert_id: int, user_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="◎ Открыть чат", url=f"tg://user?id={int(user_id)}")],
        [InlineKeyboardButton(text="⊘ Заблокировать в боте и группе",
                              callback_data=f"team_inactive:ask:{int(alert_id)}")],
    ])


def alert_text(candidate: dict, group_title: str) -> str:
    name = html.escape(candidate["name"])
    username = html.escape("@" + candidate["username"] if candidate["username"] else "нет")
    history = (f"Последняя заявка или подписка: {candidate['last_activity']:%d.%m.%Y} UTC."
               if candidate["last_activity"] else
               f"Одобрен в боте: {candidate['anchor']:%d.%m.%Y} UTC; трафика пока не было.")
    return (
        "<b>Траффер без активности — 30 дней</b>\n\n"
        f"◎ {name}\nUsername: {username}\nID: <code>{candidate['user_id']}</code>\n"
        f"Группа: {html.escape(group_title)}\n"
        "За последние 30 дней: <b>0 заявок и 0 подписок</b>.\n"
        f"{history}\n\n"
        "Человек сейчас состоит в группе команды. Решение о блокировке — за вами."
    )


def _is_member(member) -> bool:
    value = getattr(member, "status", "")
    status = str(getattr(value, "value", value)).split(".")[-1].lower()
    return status in {"member", "administrator", "creator", "owner"} or (
        status == "restricted" and bool(getattr(member, "is_member", False))
    )


async def scan_once(bot) -> int:
    config = await asyncio.to_thread(get_config)
    if not config or not config["enabled"]:
        return 0
    candidates = await asyncio.to_thread(_candidates)
    delivered = 0
    for candidate in candidates:
        current_config = await asyncio.to_thread(get_config)
        if not current_config or not current_config["enabled"] or current_config["chat_id"] != config["chat_id"]:
            break
        try:
            member = await bot.get_chat_member(config["chat_id"], candidate["user_id"])
        except Exception:
            logging.warning("[group-inactivity] Membership check failed for %s", candidate["user_id"], exc_info=True)
            continue
        if not _is_member(member):
            continue
        # A person may have generated traffic while Telegram membership was checked.
        fresh = await asyncio.to_thread(candidate_by_worker, candidate["worker_id"])
        if fresh is None or fresh["anchor"] != candidate["anchor"]:
            continue
        for owner_id in sorted({int(value) for value in CFG.ADMIN_IDS}):
            alert_id, should_send = await asyncio.to_thread(_reserve, config["chat_id"], owner_id, fresh)
            if not should_send:
                continue
            try:
                await bot.send_message(
                    owner_id, alert_text(fresh, config["title"]), parse_mode="HTML",
                    reply_markup=alert_keyboard(alert_id, fresh["user_id"]),
                )
            except Exception:
                logging.warning("[group-inactivity] Could not notify owner %s", owner_id, exc_info=True)
                continue
            await asyncio.to_thread(_mark_sent, alert_id, fresh["anchor"])
            delivered += 1
    return delivered


async def run_periodically(bot) -> None:
    await asyncio.sleep(25)
    while True:
        try:
            await scan_once(bot)
        except Exception:
            logging.exception("[group-inactivity] Scan failed")
        await asyncio.sleep(SCAN_INTERVAL_SECONDS)
