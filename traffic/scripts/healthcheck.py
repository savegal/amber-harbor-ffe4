"""Container health check for database durability and inbox freshness."""

from __future__ import annotations

import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from config import CFG, FUNNEL_RUNTIME_HEARTBEAT_PATH


RUNTIME_HEARTBEAT_PATH = ROOT_DIR / ".runtime" / "bot.heartbeat"


def _database_timestamp(value):
    # Untyped SQL queries return text dates on SQLite and datetime on psycopg.
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    # Naive database timestamps are UTC. Importing utils here also loads aiogram.
    if value is not None and value.tzinfo is not None:
        return value.astimezone(timezone.utc).replace(tzinfo=None)
    return value


def runtime_heartbeat_error(
    path: Path | None = None,
    *,
    now_timestamp: float | None = None,
) -> str | None:
    heartbeat_path = Path(path or RUNTIME_HEARTBEAT_PATH)
    try:
        heartbeat_age_seconds = max(
            float(time.time() if now_timestamp is None else now_timestamp)
            - heartbeat_path.stat().st_mtime,
            0.0,
        )
    except OSError as exc:
        return f"runtime heartbeat is missing: {type(exc).__name__}"
    if heartbeat_age_seconds > int(CFG.RUNTIME_HEARTBEAT_MAX_AGE_SECONDS):
        return f"runtime heartbeat is {int(heartbeat_age_seconds)}s old"
    return None


def main(*, funnel: bool = False) -> int:
    if funnel:
        error = runtime_heartbeat_error(FUNNEL_RUNTIME_HEARTBEAT_PATH)
        print(f"unhealthy: funnel {error}" if error else "healthy: funnel runner")
        return int(error is not None)

    # The funnel runner updates its file only after a successful DB heartbeat.
    # Keep ORM startup out of its five-second Docker probe.
    from sqlalchemy import text
    from db import engine

    try:
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))
            marker = connection.execute(
                text("SELECT value FROM settings WHERE key = 'prices_in_cents'")
            ).scalar_one_or_none()
            if str(marker or "") != "1":
                print("unhealthy: cents schema marker is missing")
                return 1
            oldest = connection.execute(text(
                "SELECT MIN(created_at) FROM lead_ingest_events "
                "WHERE status IN ('pending', 'processing')"
            )).scalar_one_or_none()
            oldest_membership = connection.execute(text(
                "SELECT MIN(received_at) FROM membership_events WHERE processed_at IS NULL"
            )).scalar_one_or_none()
            quarantined_membership = connection.execute(text(
                "SELECT COUNT(*) FROM membership_events "
                "WHERE processed_at IS NULL AND quarantined_at IS NOT NULL"
            )).scalar_one()
            oldest_notifier = None
            stored_control = connection.execute(text(
                "SELECT value FROM settings WHERE key = 'lead_notifier_control_v1'"
            )).scalar_one_or_none()
            control = json.loads(stored_control) if stored_control else {
                "token": CFG.NOTIFIER_BOT_TOKEN, "enabled": True, "epoch": 0,
            }
            if control.get("token"):
                table = "traffer_lead_notifications" if control.get("enabled") else "notifier_control_notices"
                oldest_notifier = connection.execute(text(
                    f"SELECT MIN(created_at) FROM {table} WHERE policy_epoch = :epoch AND "
                    "(status = 'pending' OR (status = 'retry' AND "
                    "(next_attempt_at IS NULL OR next_attempt_at <= CURRENT_TIMESTAMP)))"
                ), {"epoch": int(control.get("epoch", 0))}).scalar_one_or_none()
    except Exception as exc:
        print(f"unhealthy: database check failed: {type(exc).__name__}: {exc}")
        return 1

    if quarantined_membership:
        print(f"unhealthy: {int(quarantined_membership)} membership events are quarantined")
        return 1
    now_db = _database_timestamp(datetime.now(timezone.utc))
    oldest_membership_db = _database_timestamp(oldest_membership)
    if oldest_membership_db is not None:
        age = max((now_db - oldest_membership_db).total_seconds(), 0.0)
        if age > int(CFG.LEAD_INGEST_HEALTH_MAX_AGE_SECONDS):
            print(f"unhealthy: oldest membership event is {int(age)}s old")
            return 1
    oldest_db = _database_timestamp(oldest)
    if oldest_db is not None:
        age_seconds = max((now_db - oldest_db).total_seconds(), 0.0)
        if age_seconds > int(CFG.LEAD_INGEST_HEALTH_MAX_AGE_SECONDS):
            print(f"unhealthy: oldest application is {int(age_seconds)}s old")
            return 1
    oldest_notifier_db = _database_timestamp(oldest_notifier)
    if oldest_notifier_db is not None:
        notifier_age_seconds = max((now_db - oldest_notifier_db).total_seconds(), 0.0)
        if notifier_age_seconds > int(CFG.LEAD_NOTIFIER_HEALTH_MAX_AGE_SECONDS):
            print(
                "unhealthy: oldest traffer notification is "
                f"{int(notifier_age_seconds)}s old"
            )
            return 1
    heartbeat_error = runtime_heartbeat_error()
    if heartbeat_error:
        print(f"unhealthy: {heartbeat_error}")
        return 1
    print("healthy")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(funnel=sys.argv[1:] == ["--funnel"]))
