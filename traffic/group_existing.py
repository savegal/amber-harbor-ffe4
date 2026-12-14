"""Audit known team members and immediately enforce new blacklist rules.

Telegram Bot API cannot enumerate ordinary group members. We check exact IDs
already known to this bot, without holding up polling or lead statistics.
"""
from __future__ import annotations

import asyncio
import logging
import threading
import time
import uuid
from datetime import datetime, timezone
from types import SimpleNamespace

from aiogram.exceptions import TelegramBadRequest, TelegramRetryAfter
from sqlalchemy import event, func, select
from sqlalchemy.orm import Session

from config import CFG
from db import (
    GreetingBlacklistId, GreetingBlacklistUsername, TeamGroupExistingScan,
    Worker, session,
)
from group_guard import _block, _decision, _is_member, bot_permissions_ok, get_config

_SCAN_REQUESTED = asyncio.Event()
_SCAN_LOCK = asyncio.Lock()
_LOOKUP_SPACING_SECONDS = 0.35
_BLACKLIST_CHANGES_KEY = "team_group_blacklist_changes"
_BLACKLIST_LOCK = threading.Lock()
_BLACKLIST_IDS: set[int] = set()
_BLACKLIST_NAMES: set[str] = set()
_BLACKLIST_WAKE = asyncio.Event()
_BLACKLIST_LOOP: asyncio.AbstractEventLoop | None = None


def _queue_blacklist_checks(ids: set[int], names: set[str]) -> None:
    """Commit hooks also run in database threads; wake polling safely."""
    with _BLACKLIST_LOCK:
        _BLACKLIST_IDS.update(ids)
        _BLACKLIST_NAMES.update(names)
        loop = _BLACKLIST_LOOP
    if loop is not None and not loop.is_closed():
        try:
            loop.call_soon_threadsafe(_BLACKLIST_WAKE.set)
        except RuntimeError:
            # A concurrent shutdown must not turn a successful DB commit into
            # an application error. The startup scan also checks saved rules.
            pass


@event.listens_for(Session, "before_flush")
def _remember_blacklist_additions(db_session, _context, _instances) -> None:
    # Observe the shared tables, covering manual additions, discovered channel
    # admins and username-to-ID matches without coupling their callers to bots.
    ids, names = set(), set()
    for row in db_session.new:
        if isinstance(row, GreetingBlacklistId) and row.user_tg_id:
            ids.add(int(row.user_tg_id))
        elif isinstance(row, GreetingBlacklistUsername) and row.username:
            names.add(str(row.username).lstrip("@").lower())
    if ids or names:
        transaction = db_session.get_nested_transaction() or db_session.get_transaction()
        staged = db_session.info.setdefault(_BLACKLIST_CHANGES_KEY, {})
        prior_ids, prior_names = staged.setdefault(transaction, (set(), set()))
        prior_ids.update(ids)
        prior_names.update(names)


@event.listens_for(Session, "after_commit")
def _publish_blacklist_additions(db_session) -> None:
    staged = db_session.info.get(_BLACKLIST_CHANGES_KEY, {})
    transaction = db_session.get_nested_transaction() or db_session.get_transaction()
    ids, names = staged.pop(transaction, (set(), set()))
    if transaction is not None and transaction.parent is not None:
        # Releasing a savepoint is not a committed blacklist change yet.
        prior_ids, prior_names = staged.setdefault(transaction.parent, (set(), set()))
        prior_ids.update(ids)
        prior_names.update(names)
    elif ids or names:
        _queue_blacklist_checks(ids, names)


@event.listens_for(Session, "after_transaction_end")
def _discard_blacklist_additions(db_session, transaction) -> None:
    staged = db_session.info.get(_BLACKLIST_CHANGES_KEY)
    if staged is not None:
        staged.pop(transaction, None)
        if transaction.parent is None:
            db_session.info.pop(_BLACKLIST_CHANGES_KEY, None)


def _take_blacklist_checks() -> tuple[set[int], set[str]]:
    with _BLACKLIST_LOCK:
        ids, names = set(_BLACKLIST_IDS), set(_BLACKLIST_NAMES)
        _BLACKLIST_IDS.clear()
        _BLACKLIST_NAMES.clear()
    return ids, names


def _target_ids(ids: set[int], names: set[str]) -> list[int]:
    """Resolve only changed rules and recheck that they still exist."""
    with session() as s:
        targets = set(s.scalars(select(GreetingBlacklistId.user_tg_id).where(
            GreetingBlacklistId.user_tg_id.in_(ids)))) if ids else set()
        if names:
            current_names = set(s.scalars(select(GreetingBlacklistUsername.username).where(
                GreetingBlacklistUsername.username.in_(names))))
            if current_names:
                targets.update(s.scalars(select(Worker.tg_id).where(
                    func.lower(func.ltrim(Worker.username, "@")).in_(current_names))))
    targets.difference_update(int(value) for value in CFG.ADMIN_IDS)
    return sorted(int(value) for value in targets)


async def _check_blacklisted_member(bot, user_id: int) -> None:
    config = await asyncio.to_thread(get_config)
    if not config or not config["enabled"]:
        return
    group_id = int(config["chat_id"])
    member = await _member_or_error(bot, group_id, user_id)
    if member is None or not _is_member(member):
        return
    user = getattr(member, "user", None)
    if user is None or bool(getattr(user, "is_bot", False)):
        return
    key = f"existing:{group_id}:{user_id}:{uuid.uuid4().hex}"
    _, matched_by, matched_value = await asyncio.to_thread(
        _decision, group_id, user_id, getattr(user, "username", None), key)
    if matched_by not in {"id", "username"}:
        return
    current = await asyncio.to_thread(get_config)
    if not current or not current["enabled"] or int(current["chat_id"]) != group_id:
        return
    await _block(bot, SimpleNamespace(chat=SimpleNamespace(
        id=group_id, title=str(config.get("title") or ""))),
        source_kind="existing", event_key=key, matched_by=matched_by,
        matched_value=matched_value, user=user)


async def _run_blacklist_checks(bot) -> None:
    global _BLACKLIST_LOOP
    with _BLACKLIST_LOCK:
        _BLACKLIST_LOOP = asyncio.get_running_loop()
        if _BLACKLIST_IDS or _BLACKLIST_NAMES:
            _BLACKLIST_WAKE.set()
    try:
        last_lookup = 0.0
        pending: list[int] = []
        while True:
            if not pending:
                await _BLACKLIST_WAKE.wait()
            if _BLACKLIST_WAKE.is_set():
                _BLACKLIST_WAKE.clear()
                ids, names = _take_blacklist_checks()
                try:
                    targets = await asyncio.to_thread(_target_ids, ids, names)
                    # A new individual rule takes priority over an older bulk
                    # import, so it cannot wait behind hundreds of old IDs.
                    new_ids = set(targets)
                    pending = targets + [value for value in pending if value not in new_ids]
                except Exception:
                    logging.exception("[team-group] Could not resolve new blacklist members")
            if not pending:
                continue
            user_id = pending.pop(0)
            pause = max(_LOOKUP_SPACING_SECONDS - (time.monotonic() - last_lookup), 0.0)
            if pause:
                await asyncio.sleep(pause)
            try:
                await _check_blacklisted_member(bot, user_id)
            except Exception:
                logging.exception("[team-group] New blacklist member check failed for %s", user_id)
            last_lookup = time.monotonic()
    finally:
        with _BLACKLIST_LOCK:
            _BLACKLIST_LOOP = None


def request_scan() -> None:
    """Wake the background scanner after linking or re-enabling a group."""
    _SCAN_REQUESTED.set()


def scan_status(group_id: int) -> dict | None:
    with session() as s:
        row = s.get(TeamGroupExistingScan, int(group_id))
        if row is None:
            return None
        return {
            "status": row.status, "total": int(row.total_count),
            "checked": int(row.checked_count), "present": int(row.present_count),
            "removed": int(row.removed_count), "errors": int(row.error_count),
            "started_at": row.started_at, "finished_at": row.finished_at,
        }


def _candidate_ids() -> list[int]:
    """Exact blacklist IDs plus approved or username-matched known workers."""
    with session() as s:
        ids = {int(value) for value in s.scalars(select(GreetingBlacklistId.user_tg_id))}
        names = {str(value or "").lstrip("@").lower() for value in
                 s.scalars(select(GreetingBlacklistUsername.username))}
        for tg_id, username, approved in s.execute(
            select(Worker.tg_id, Worker.username, Worker.is_approved)
        ):
            if tg_id and (approved or str(username or "").lstrip("@").lower() in names):
                ids.add(int(tg_id))
    ids.difference_update(int(value) for value in CFG.ADMIN_IDS)
    return sorted(ids)


def _save_progress(group_id: int, *, status: str, total: int, checked: int,
                   present: int, removed: int, errors: int) -> None:
    now = datetime.now(timezone.utc)
    with session() as s, s.begin():
        row = s.get(TeamGroupExistingScan, int(group_id))
        if row is None:
            row = TeamGroupExistingScan(group_id=int(group_id), started_at=now)
            s.add(row)
        elif status == "running" and checked == 0:
            row.started_at = now
        row.status = status
        row.total_count = total
        row.checked_count = checked
        row.present_count = present
        row.removed_count = removed
        row.error_count = errors
        row.finished_at = now if status != "running" else None


async def _member_or_error(bot, group_id: int, user_id: int):
    for attempt in range(3):
        try:
            return await asyncio.wait_for(
                bot.get_chat_member(group_id, user_id), timeout=10.0
            )
        except TelegramRetryAfter as exc:
            if attempt == 2:
                break
            await asyncio.sleep(max(float(exc.retry_after), 1.0) + 0.5)
        except TelegramBadRequest as exc:
            # Telegram can reject an ID absent from this chat instead of
            # returning a "left" member. Neither response is a failed check.
            error_message = str(getattr(exc, "message", exc)).casefold()
            if (
                "user not found" in error_message
                or "member not found" in error_message
                or "participant_id_invalid" in error_message
            ):
                return SimpleNamespace(status="left")
            logging.warning("[team-group] Existing-member lookup rejected for %s", user_id,
                            exc_info=True)
            return None
        except Exception:
            logging.warning("[team-group] Existing-member lookup failed for %s", user_id,
                            exc_info=True)
            return None
    logging.warning("[team-group] Existing-member lookup exhausted retries for %s", user_id)
    return None


async def scan_once(bot, *, spacing_seconds: float = _LOOKUP_SPACING_SECONDS) -> dict | None:
    """Audit known IDs at a bounded Telegram rate; never query unknown users."""
    async with _SCAN_LOCK:
        config = await asyncio.to_thread(get_config)
        if not config or not config["enabled"]:
            return None
        group_id = int(config["chat_id"])
        ids = await asyncio.to_thread(_candidate_ids)
        total = len(ids)
        checked = present = removed = errors = 0
        await asyncio.to_thread(_save_progress, group_id, status="running", total=total,
                                checked=0, present=0, removed=0, errors=0)
        try:
            if not await bot_permissions_ok(bot, group_id):
                raise RuntimeError("У бота недостаточно прав администратора группы")
            chat = SimpleNamespace(id=group_id, title=str(config.get("title") or ""))
            last_lookup = 0.0
            status = "complete"
            for user_id in ids:
                current = await asyncio.to_thread(get_config)
                if not current or not current["enabled"] or int(current["chat_id"]) != group_id:
                    status = "stopped"
                    break
                pause = max(float(spacing_seconds) - (time.monotonic() - last_lookup), 0.0)
                if pause:
                    await asyncio.sleep(pause)
                member = await _member_or_error(bot, group_id, user_id)
                last_lookup = time.monotonic()
                checked += 1
                if member is None:
                    errors += 1
                elif _is_member(member):
                    user = getattr(member, "user", None)
                    if user is None:
                        errors += 1
                    elif not bool(getattr(user, "is_bot", False)):
                        present += 1
                        key = f"existing:{group_id}:{user_id}:{uuid.uuid4().hex}"
                        configured, matched_by, matched_value = await asyncio.to_thread(
                            _decision, group_id, user_id,
                            getattr(user, "username", None), key,
                        )
                        if configured and matched_by in {"id", "username"}:
                            current = await asyncio.to_thread(get_config)
                            if not current or not current["enabled"] or int(current["chat_id"]) != group_id:
                                status = "stopped"
                                break
                            event = SimpleNamespace(chat=chat)
                            if await _block(
                                bot, event, source_kind="existing", event_key=key,
                                matched_by=matched_by, matched_value=matched_value,
                                user=user,
                            ):
                                removed += 1
                            else:
                                errors += 1
                if checked % 20 == 0:
                    await asyncio.to_thread(_save_progress, group_id, status="running",
                                            total=total, checked=checked, present=present,
                                            removed=removed, errors=errors)
            if status == "complete" and errors:
                status = "partial"
        except asyncio.CancelledError:
            await asyncio.to_thread(_save_progress, group_id, status="stopped",
                                    total=total, checked=checked, present=present,
                                    removed=removed, errors=errors)
            raise
        except Exception:
            logging.exception("[team-group] Existing-member audit failed")
            status = "failed"
            errors += 1
        result = {"status": status, "total": total, "checked": checked,
                  "present": present, "removed": removed, "errors": errors}
        await asyncio.to_thread(_save_progress, group_id, **result)
        return result


async def run_scanner(bot) -> None:
    # New blacklist entries must not wait for startup delay or a long full scan.
    blacklist_task = asyncio.create_task(_run_blacklist_checks(bot),
                                         name="team_group_blacklist_member_checks")
    try:
        await asyncio.sleep(8)
        while True:
            _SCAN_REQUESTED.clear()
            try:
                await scan_once(bot)
            except asyncio.CancelledError:
                raise
            except Exception:
                logging.exception("[team-group] Existing-member scan could not start")
            await _SCAN_REQUESTED.wait()
    finally:
        blacklist_task.cancel()
        await asyncio.gather(blacklist_task, return_exceptions=True)
