"""Passive, durable collection of accounts seen in Telegram channel events.

The capture inbox is written in the same transaction as the source fact. Its
consumer is deliberately separate from lead and membership projections.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta, timezone
from typing import Callable

from sqlalchemy import case, func, or_, select
from sqlalchemy.exc import IntegrityError

from admin_audit import add_admin_audit_tx
from hub_features import HUB_FEATURES, disabled_action_message
from db import (
    AudienceAccount,
    AudienceLegacyImport,
    AudienceCaptureInbox,
    AudienceCollectionConfig,
    AudienceCollectionModeChange,
    ChannelAdminPerson,
    GreetingBlacklistId,
    is_sqlite_database,
    session,
)


MODES = {"off", "all", "premium"}


def utc(value: datetime | None) -> datetime:
    if value is None:
        return datetime.now(timezone.utc)
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def normalized_username(value: object) -> str | None:
    name = str(value or "").strip().lstrip("@").lower()
    return name[:64] or None


def premium_observation(user: object) -> bool | None:
    """Preserve an absent Telegram field as unknown rather than false."""
    fields = getattr(user, "model_fields_set", None)
    if fields is not None and "is_premium" not in fields:
        return None
    value = getattr(user, "is_premium", None)
    return None if value is None else bool(value)


def get_config_tx(s) -> dict:
    row = s.get(AudienceCollectionConfig, 1)
    stored_mode = str(row.mode) if row is not None else "off"
    stored_filter = str(row.last_active_mode) if row is not None else "all"
    return {
        "mode": stored_mode if HUB_FEATURES.audience_collection and stored_mode in MODES else "off",
        "last_active_mode": stored_filter if stored_filter in {"all", "premium"} else "all",
        "enabled_since": row.enabled_since if row is not None else None,
        "last_cleared_at": row.last_cleared_at if row is not None else None,
        "changed_at": row.changed_at if row is not None else None,
    }


def get_config() -> dict:
    with session() as s:
        return get_config_tx(s)


def visible_accounts_condition():
    return ~select(ChannelAdminPerson.user_tg_id).where(
        ChannelAdminPerson.user_tg_id == AudienceAccount.user_tg_id,
        ChannelAdminPerson.confirmed_admin_ever.is_(True),
    ).exists() & ~select(GreetingBlacklistId.user_tg_id).where(
        GreetingBlacklistId.user_tg_id == AudienceAccount.user_tg_id,
        GreetingBlacklistId.source == "channel_admin",
    ).exists()


def unknown_origin_condition():
    return AudienceAccount.legacy_imported.is_(None) | (
        AudienceAccount.legacy_imported.is_(False)
        & ~((AudienceAccount.request_events > 0) | (AudienceAccount.join_events > 0))
    )


def legacy_import_complete_tx(s) -> bool:
    if s.get(AudienceLegacyImport, 1) is None:
        return False
    # Old metadata alone does not prove that the account origins were marked.
    # EXISTS stops at the first ambiguous ID instead of counting the entire DB.
    unknown = select(AudienceAccount.user_tg_id).where(
        visible_accounts_condition(), unknown_origin_condition(),
    ).exists()
    return not bool(s.scalar(select(unknown)))


def legacy_import_complete() -> bool:
    with session() as s:
        return legacy_import_complete_tx(s)


def set_mode(mode: str, actor: object | None = None) -> dict:
    requested = str(mode or "").lower()
    if not HUB_FEATURES.audience_collection and requested != "off":
        raise ValueError(disabled_action_message("audience_collection"))
    if requested not in MODES and requested != "resume":
        raise ValueError("Неизвестный режим сбора")
    for attempt in range(2):
        try:
            with session() as s:
                with s.begin():
                    row = s.get(AudienceCollectionConfig, 1, with_for_update=True)
                    now = utc(None)
                    if row is None:
                        row = AudienceCollectionConfig(
                            id=1, mode="off", last_active_mode="all", changed_at=now,
                        )
                        s.add(row)
                        s.flush()
                    if row.mode not in MODES:
                        row.mode = "off"
                    if row.last_active_mode not in {"all", "premium"}:
                        row.last_active_mode = "all"
                    old_mode, old_filter = row.mode, row.last_active_mode
                    if requested == "off":
                        row.mode = "off"
                    elif requested == "resume":
                        row.mode = row.last_active_mode
                    else:
                        row.last_active_mode = requested
                        if row.mode != "off":
                            row.mode = requested
                    if row.mode != old_mode or row.last_active_mode != old_filter:
                        if old_mode == "off" and row.mode != "off":
                            row.enabled_since = now
                        elif row.mode == "off":
                            row.enabled_since = None
                        row.changed_at = now
                        s.add(AudienceCollectionModeChange(
                            old_mode=old_mode, new_mode=row.mode,
                            old_filter=old_filter, new_filter=row.last_active_mode,
                            changed_at=now,
                        ))
                        if actor is not None:
                            labels = {"off": "Выключен", "all": "Все", "premium": "Только Premium"}
                            add_admin_audit_tx(
                                s, actor,
                                category="settings",
                                action_key="audience_collection_mode_changed",
                                summary="Изменил режим сбора заявок и подписчиков",
                                target_type="Настройки",
                                target_id="audience_collection",
                                target_label="Сбор заявок и подписчиков",
                                details={
                                    "from": f"{labels[old_mode]} / {labels[old_filter]}",
                                    "to": f"{labels[row.mode]} / {labels[row.last_active_mode]}",
                                },
                            )
                return get_config()
        except IntegrityError:
            if attempt:
                raise
    raise RuntimeError("Не удалось изменить режим сбора")


def record_capture_tx(
    s,
    *,
    event_key: str,
    source_kind: str,
    channel_id: int,
    user_tg_id: int,
    username: str | None,
    is_premium: bool | None,
    event_at: datetime | None,
    received_at: datetime | None = None,
) -> bool:
    """Append one cheap fact; caller commits it with the Telegram source fact."""
    if not HUB_FEATURES.audience_collection:
        return False
    if source_kind not in {"request", "join"}:
        raise ValueError("Неизвестный тип наблюдения")
    if int(user_tg_id) <= 0:
        return False
    config = s.scalar(
        select(AudienceCollectionConfig)
        .where(AudienceCollectionConfig.id == 1)
        .with_for_update(read=True)
    )
    mode = str(config.mode) if config is not None else "off"
    if mode not in {"all", "premium"}:
        return False
    from channel_admin_service import event_access_allowed_tx
    if not event_access_allowed_tx(s, int(channel_id), event_at):
        return False
    admin = s.get(ChannelAdminPerson, int(user_tg_id))
    auto_rule = s.get(GreetingBlacklistId, int(user_tg_id))
    if ((admin is not None and admin.confirmed_admin_ever)
            or (auto_rule is not None and auto_rule.source == "channel_admin")):
        return False
    s.add(AudienceCaptureInbox(
        event_key=f"{source_kind}:{event_key}",
        source_kind=source_kind,
        channel_id=int(channel_id),
        user_tg_id=int(user_tg_id),
        username=normalized_username(username),
        is_premium=is_premium,
        event_at=utc(event_at),
        received_at=utc(received_at),
        capture_mode=mode,
        status="pending",
    ))
    return True


def _apply_one(s, row: AudienceCaptureInbox) -> None:
    from channel_admin_service import is_team_group_tx
    if is_team_group_tx(s, int(row.channel_id)):
        # The group may have been configured after this fact entered the queue.
        # Keep existing accounts sourced from channels or imports untouched.
        row.status = "skipped"
        row.processed_at = utc(None)
        row.next_attempt_at = None
        row.last_error = ""
        return
    admin = s.get(ChannelAdminPerson, int(row.user_tg_id))
    auto_rule = s.get(GreetingBlacklistId, int(row.user_tg_id))
    if ((admin is not None and admin.confirmed_admin_ever)
            or (auto_rule is not None and auto_rule.source == "channel_admin")):
        s.execute(AudienceAccount.__table__.delete().where(
            AudienceAccount.user_tg_id == int(row.user_tg_id)))
        row.status = "skipped"
    else:
        account = s.get(AudienceAccount, int(row.user_tg_id), with_for_update=True)
        observed_at = utc(row.event_at)
        accepts_event = row.capture_mode != "premium" or row.is_premium is True
        if account is None and accepts_event:
            account = AudienceAccount(
                user_tg_id=int(row.user_tg_id),
                username=row.username,
                username_event_at=observed_at,
                username_event_id=int(row.id),
                premium_confirmed_at=observed_at if row.is_premium is True else None,
                first_seen_at=observed_at,
                last_seen_at=observed_at,
                request_events=0,
                join_events=0,
                legacy_imported=False,
            )
            s.add(account)
        elif account is not None:
            if observed_at < utc(account.first_seen_at):
                account.first_seen_at = observed_at
            if observed_at > utc(account.last_seen_at):
                account.last_seen_at = observed_at
            last_username_at = utc(account.username_event_at) if account.username_event_at else None
            if last_username_at is None or not int(account.username_event_id or 0) or (observed_at, int(row.id)) > (
                last_username_at, int(account.username_event_id or 0)
            ):
                account.username = row.username
                account.username_event_at = observed_at
                account.username_event_id = int(row.id)
            if row.is_premium is True and (
                account.premium_confirmed_at is None
                or observed_at > utc(account.premium_confirmed_at)
            ):
                account.premium_confirmed_at = observed_at
        if accepts_event:
            if row.source_kind == "request":
                account.request_events = int(account.request_events or 0) + 1
            else:
                account.join_events = int(account.join_events or 0) + 1
            row.status = "applied"
        else:
            # Premium filtering controls additions and counted events. A
            # known ID still receives the latest observed username, including
            # its removal, without changing its legacy origin or adding a row.
            row.status = "skipped"
    row.processed_at = utc(None)
    row.next_attempt_at = None
    row.last_error = ""


def drain_capture_batch(limit: int = 200) -> int:
    """Each account update and inbox acknowledgement commit atomically."""
    if not HUB_FEATURES.audience_collection:
        return 0
    processed = 0
    for _ in range(max(1, min(int(limit), 500))):
        row_id = None
        try:
            with session() as s:
                with s.begin():
                    now = utc(None)
                    row = s.scalar(
                        select(AudienceCaptureInbox)
                        .where(AudienceCaptureInbox.status == "pending")
                        .where(or_(
                            AudienceCaptureInbox.next_attempt_at.is_(None),
                            AudienceCaptureInbox.next_attempt_at <= now,
                        ))
                        .order_by(AudienceCaptureInbox.id)
                        .limit(1)
                        .with_for_update(skip_locked=True)
                    )
                    if row is None:
                        return processed
                    row_id = int(row.id)
                    _apply_one(s, row)
                processed += 1
        except Exception as exc:
            if row_id is None:
                logging.exception("[audience] Could not load the capture queue")
                raise
            logging.warning(
                "[audience] Capture %s failed (%s); retry will be scheduled",
                row_id, type(exc).__name__,
            )
            try:
                with session() as s:
                    with s.begin():
                        failed = s.get(AudienceCaptureInbox, row_id, with_for_update=True)
                        if failed is not None and failed.status == "pending":
                            failed.attempts = int(failed.attempts or 0) + 1
                            delay = min(3600, 2 ** min(failed.attempts, 10))
                            failed.next_attempt_at = utc(None) + timedelta(seconds=delay)
                            failed.last_error = f"{type(exc).__name__}: {exc}"[:1000]
            except Exception:
                logging.warning("[audience] Could not save capture retry", exc_info=True)
                raise
    return processed


async def capture_dispatcher(
    gate: asyncio.Lock | None = None,
    paused: Callable[[], bool] | None = None,
) -> None:
    # SQLite has one writer. Give the lead/member inbox regular write slots;
    # PostgreSQL can drain larger batches without that global writer lock.
    batch_limit = 25 if is_sqlite_database else 100
    while True:
        try:
            if gate is None:
                count = await asyncio.to_thread(drain_capture_batch, batch_limit)
            else:
                async with gate:
                    count = (
                        0 if paused is not None and paused()
                        else await asyncio.to_thread(drain_capture_batch, batch_limit)
                    )
            await asyncio.sleep(0.2 if count >= batch_limit else 2.0)
        except asyncio.CancelledError:
            raise
        except Exception:
            logging.warning("[audience] Capture worker will retry", exc_info=True)
            await asyncio.sleep(5.0)


def collection_summary() -> dict:
    with session() as s:
        # A refresh must show one coherent cut of account counts and queue
        # status while the capture worker is committing new events.
        if is_sqlite_database:
            s.connection().exec_driver_sql("BEGIN")
        else:
            s.connection(execution_options={"isolation_level": "REPEATABLE READ"})
        snapshot_at = utc(None)
        config = get_config_tx(s)
        visible = visible_accounts_condition()
        old = AudienceAccount.legacy_imported.is_(True)
        new = (AudienceAccount.request_events > 0) | (AudienceAccount.join_events > 0)
        counts = s.execute(select(
            func.count(),
            func.sum(case((AudienceAccount.username.is_not(None), 1), else_=0)),
            func.sum(case((AudienceAccount.premium_confirmed_at.is_not(None), 1), else_=0)),
            func.coalesce(func.sum(AudienceAccount.request_events), 0),
            func.coalesce(func.sum(AudienceAccount.join_events), 0),
            func.sum(case((old, 1), else_=0)),
            func.sum(case((old & AudienceAccount.username.is_not(None), 1), else_=0)),
            func.sum(case((new, 1), else_=0)),
            func.sum(case((new & AudienceAccount.username.is_not(None), 1), else_=0)),
            func.sum(case((old & new, 1), else_=0)),
            func.sum(case((new & AudienceAccount.legacy_imported.is_(False), 1), else_=0)),
            func.sum(case((unknown_origin_condition(), 1), else_=0)),
            func.sum(case((AudienceAccount.request_events > 0, 1), else_=0)),
            func.sum(case((AudienceAccount.join_events > 0, 1), else_=0)),
            func.sum(case((old & AudienceAccount.premium_confirmed_at.is_not(None), 1), else_=0)),
            func.sum(case((new & AudienceAccount.premium_confirmed_at.is_not(None), 1), else_=0)),
        ).select_from(AudienceAccount).where(visible)).one()
        legacy_state = s.get(AudienceLegacyImport, 1)
        status_rows = dict(s.execute(select(
            AudienceCaptureInbox.status, func.count()
        ).group_by(AudienceCaptureInbox.status)).all())
        oldest_change = s.scalar(select(func.min(AudienceCollectionModeChange.changed_at)).where(
            AudienceCollectionModeChange.new_mode != "off"))
        changes = s.scalars(select(AudienceCollectionModeChange).order_by(
            AudienceCollectionModeChange.changed_at.desc(),
            AudienceCollectionModeChange.id.desc(),
        ).limit(4)).all()
        latest_error = s.scalar(select(AudienceCaptureInbox).where(
            AudienceCaptureInbox.status == "pending",
            AudienceCaptureInbox.attempts > 0,
        ).order_by(AudienceCaptureInbox.id.desc()).limit(1))
        return {
            **config,
            "snapshot_at": snapshot_at,
            "total": int(counts[0] or 0),
            "named": int(counts[1] or 0),
            "premium": int(counts[2] or 0),
            "request_events": int(counts[3] or 0),
            "join_events": int(counts[4] or 0),
            "old_total": int(counts[5] or 0),
            "old_named": int(counts[6] or 0),
            "new_total": int(counts[7] or 0),
            "new_named": int(counts[8] or 0),
            "old_new_overlap": int(counts[9] or 0),
            "new_only": int(counts[10] or 0),
            "unknown_origin": int(counts[11] or 0),
            "request_people": int(counts[12] or 0),
            "join_people": int(counts[13] or 0),
            "old_premium": int(counts[14] or 0),
            "new_premium": int(counts[15] or 0),
            "legacy_import_complete": legacy_state is not None and not int(counts[11] or 0),
            "legacy_source_available": legacy_state is not None,
            "legacy_source_total": int(legacy_state.source_total) if legacy_state else None,
            "legacy_source_named": int(legacy_state.source_named) if legacy_state else None,
            "legacy_source_premium": (
                int(legacy_state.source_premium) if legacy_state is not None
                and legacy_state.source_premium is not None else None
            ),
            "legacy_source_premium_known": (
                int(legacy_state.source_premium_known) if legacy_state is not None
                and legacy_state.source_premium_known is not None else None
            ),
            "pending": int(status_rows.get("pending", 0)),
            "applied": int(status_rows.get("applied", 0)),
            "skipped": int(status_rows.get("skipped", 0)),
            "errors": int(s.scalar(select(func.count()).select_from(AudienceCaptureInbox).where(
                AudienceCaptureInbox.status == "pending",
                AudienceCaptureInbox.attempts > 0,
            )) or 0),
            "first_enabled_at": oldest_change,
            "history": [(row.changed_at, row.new_mode, row.new_filter) for row in changes],
            "latest_error_kind": (
                str(latest_error.last_error or "").split(":", 1)[0][:60]
                if latest_error is not None else None
            ),
            "latest_error_retry_at": (
                latest_error.next_attempt_at if latest_error is not None else None
            ),
        }
