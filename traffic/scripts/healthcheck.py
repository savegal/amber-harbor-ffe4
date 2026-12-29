"""Container health check for database durability and inbox freshness."""

from __future__ import annotations

import json
import sys
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import runtime_env as CFG
from runtime_env import FUNNEL_RUNTIME_HEARTBEAT_PATH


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


@contextmanager
def _probe_connection():
    """Docker starts a fresh interpreter each time. Avoid building the ORM for PostgreSQL."""
    url = CFG.DATABASE_URL.strip()
    if url.startswith(("postgresql://", "postgres://", "postgresql+psycopg://")):
        import psycopg

        dsn = "postgresql://" + url.split("://", 1)[1]
        with psycopg.connect(dsn, connect_timeout=5) as connection:
            yield connection.execute, "%s"
    else:
        # Local SQLite installations share the application's engine and pragmas.
        from db import engine

        with engine.connect() as connection:
            yield connection.exec_driver_sql, "?"


def main(*, funnel: bool = False) -> int:
    if funnel:
        error = runtime_heartbeat_error(FUNNEL_RUNTIME_HEARTBEAT_PATH)
        print(f"unhealthy: funnel {error}" if error else "healthy: funnel runner")
        return int(error is not None)

    try:
        with _probe_connection() as (execute, param):
            def scalar(query, *args):
                row = execute(query, args).fetchone()
                return row[0] if row is not None else None

            marker = scalar("SELECT value FROM settings WHERE key = 'prices_in_cents'")
            if str(marker or "") != "1":
                print("unhealthy: cents schema marker is missing")
                return 1
            oldest = scalar(
                "SELECT MIN(created_at) FROM lead_ingest_events "
                "WHERE status IN ('pending', 'processing')"
            )
            oldest_membership = scalar(
                "SELECT MIN(received_at) FROM membership_events WHERE processed_at IS NULL"
            )
            quarantined_membership = scalar(
                "SELECT COUNT(*) FROM membership_events "
                "WHERE processed_at IS NULL AND quarantined_at IS NOT NULL"
            )
            oldest_notifier = None
            stored_control = scalar(
                "SELECT value FROM settings WHERE key = 'lead_notifier_control_v1'"
            )
            control = json.loads(stored_control) if stored_control else {
                "token": CFG.NOTIFIER_BOT_TOKEN, "enabled": True, "epoch": 0,
            }
            if control.get("token"):
                table = "traffer_lead_notifications" if control.get("enabled") else "notifier_control_notices"
                oldest_notifier = scalar(
                    f"SELECT MIN(created_at) FROM {table} WHERE policy_epoch = {param} AND "
                    "(status = 'pending' OR (status = 'retry' AND "
                    "(next_attempt_at IS NULL OR next_attempt_at <= CURRENT_TIMESTAMP)))",
                    int(control.get("epoch", 0)),
                )
    except Exception as exc:
        print(f"unhealthy: database check failed: {type(exc).__name__}")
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
