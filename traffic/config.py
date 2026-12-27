import os
from pathlib import Path

from pydantic import BaseModel

try:
    from dotenv import load_dotenv
except ImportError:  # pragma: no cover
    def load_dotenv(*_args, **_kwargs):
        return False


BASE_DIR = Path(__file__).resolve().parent
FUNNEL_RUNTIME_HEARTBEAT_PATH = BASE_DIR / ".runtime" / "funnel.heartbeat"


def _load_local_dotenv() -> None:
    """Load only explicit or service-local .env; never walk parent directories."""
    if os.getenv("PROXIMA_DISABLE_DOTENV", "").strip().lower() in ("1", "true", "yes"):
        return
    explicit = os.getenv("PROXIMA_ENV_FILE", "").strip()
    target = Path(explicit) if explicit else BASE_DIR / ".env"
    if target.is_file():
        load_dotenv(dotenv_path=target, override=False)


_load_local_dotenv()

DEFAULT_SQLITE = "sqlite:///" + (BASE_DIR / "data.db").as_posix()


def _parse_admin_ids(raw_value: str | None) -> list[int]:
    raw = (raw_value or "").strip()
    if not raw:
        return []
    chunks = [chunk.strip() for chunk in raw.split(",")]
    if any(not chunk.isdigit() or int(chunk) <= 0 for chunk in chunks):
        raise ValueError("ADMIN_IDS must contain only positive Telegram IDs separated by commas")
    values = [int(chunk) for chunk in chunks]
    if len(values) != len(set(values)):
        raise ValueError("ADMIN_IDS must not contain duplicate Telegram IDs")
    return values


def _env_int(name: str, default: int, *, minimum: int = 1, maximum: int | None = None) -> int:
    try:
        value = int(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        value = int(default)
    value = max(int(minimum), value)
    if maximum is not None:
        value = min(value, int(maximum))
    return value


class AppConfig(BaseModel):
    DATABASE_URL: str = os.getenv("DATABASE_URL", DEFAULT_SQLITE)
    BOT_TOKEN: str = os.getenv("BOT_TOKEN") or os.getenv("TELEGRAM_BOT_TOKEN") or ""
    BOT_USERNAME: str = os.getenv("BOT_USERNAME") or os.getenv("TELEGRAM_BOT_USERNAME") or ""
    # Legacy fallback, imported once into encrypted SQL settings at startup.
    # New installations configure the optional bot from the admin panel.
    NOTIFIER_BOT_TOKEN: str = (
        os.getenv("NOTIFIER_BOT_TOKEN")
        or os.getenv("LEAD_NOTIFIER_BOT_TOKEN")
        or ""
    )
    ADMIN_IDS: list[int] = _parse_admin_ids(os.getenv("ADMIN_IDS"))
    RECRUITMENT_OWNER_ID: int = _env_int("RECRUITMENT_OWNER_ID", 0, minimum=0)
    APP_ENV: str = (os.getenv("APP_ENV") or "development").strip().lower()
    ALLOW_SQLITE_IN_PRODUCTION: bool = os.getenv(
        "ALLOW_SQLITE_IN_PRODUCTION", "false"
    ).lower() in ("1", "true", "yes")

    # PostgreSQL connection pool. These values are deliberately bounded so a
    # configuration typo cannot exhaust all database connections on the VPS.
    DB_POOL_SIZE: int = _env_int("DB_POOL_SIZE", 16, minimum=2, maximum=100)
    DB_MAX_OVERFLOW: int = _env_int("DB_MAX_OVERFLOW", 8, minimum=0, maximum=200)
    DB_POOL_TIMEOUT_SECONDS: int = _env_int(
        "DB_POOL_TIMEOUT_SECONDS", 30, minimum=5, maximum=300
    )

    # Durable join-request ingestion. Polling persists an event before
    # Telegram is allowed to advance its update offset; these workers apply
    # the persisted events to the exact attribution ledger in parallel.
    LEAD_INGEST_WORKERS: int = _env_int(
        "LEAD_INGEST_WORKERS", 12, minimum=1, maximum=64
    )
    LEAD_INGEST_RETENTION_DAYS: int = _env_int(
        "LEAD_INGEST_RETENTION_DAYS", 14, minimum=1, maximum=90
    )
    # Sent per-event notifier rows are delivery state, not statistics. Keep a
    # modest audit window so high-volume offers do not grow the outbox forever.
    LEAD_NOTIFIER_RETENTION_DAYS: int = _env_int(
        "LEAD_NOTIFIER_RETENTION_DAYS", 30, minimum=1, maximum=365
    )
    # A traffer may enable notifications before opening the second bot. Keep a
    # useful, bounded backlog instead of storing an unlimited history and then
    # flooding the private chat on the first /start.
    LEAD_NOTIFIER_WAITING_RETENTION_HOURS: int = _env_int(
        "LEAD_NOTIFIER_WAITING_RETENTION_HOURS", 24, minimum=1, maximum=168
    )
    LEAD_NOTIFIER_WAITING_MAX_PER_WORKER: int = _env_int(
        "LEAD_NOTIFIER_WAITING_MAX_PER_WORKER", 100, minimum=1, maximum=10_000
    )
    LEAD_NOTIFIER_HEALTH_MAX_AGE_SECONDS: int = _env_int(
        "LEAD_NOTIFIER_HEALTH_MAX_AGE_SECONDS", 300, minimum=30, maximum=86400
    )
    # Leave headroom below Telegram's approximate 30/s free broadcast limit.
    # All notifier messages (including /start) share the same rate limiter.
    LEAD_NOTIFIER_MESSAGES_PER_SECOND: int = _env_int(
        "LEAD_NOTIFIER_MESSAGES_PER_SECOND", 25, minimum=1, maximum=25
    )
    LEAD_NOTIFIER_CHAT_INTERVAL_MS: int = _env_int(
        "LEAD_NOTIFIER_CHAT_INTERVAL_MS", 1100, minimum=1050, maximum=10000
    )
    LEAD_NOTIFIER_SEND_WORKERS: int = _env_int(
        "LEAD_NOTIFIER_SEND_WORKERS", 8, minimum=1, maximum=16
    )
    LEAD_NOTIFIER_BATCH_SIZE: int = _env_int(
        "LEAD_NOTIFIER_BATCH_SIZE", 500, minimum=1, maximum=500
    )
    LEAD_NOTIFIER_REQUEST_TIMEOUT_SECONDS: int = _env_int(
        "LEAD_NOTIFIER_REQUEST_TIMEOUT_SECONDS", 10, minimum=3, maximum=60
    )
    LEAD_INGEST_SHUTDOWN_SECONDS: int = _env_int(
        "LEAD_INGEST_SHUTDOWN_SECONDS", 30, minimum=5, maximum=300
    )
    # Stop/delete operations fail closed while earlier durable join requests
    # for the same channel are still waiting to be attributed.
    LEAD_INGEST_DRAIN_SECONDS: int = _env_int(
        "LEAD_INGEST_DRAIN_SECONDS", 30, minimum=5, maximum=300
    )
    LEAD_INGEST_HEALTH_MAX_AGE_SECONDS: int = _env_int(
        "LEAD_INGEST_HEALTH_MAX_AGE_SECONDS", 300, minimum=30, maximum=86400
    )
    # A permanently malformed event must not block every later application by
    # the same user forever. Exhausted rows remain in the database as failed
    # diagnostic records and can be requeued explicitly after the cause is fixed.
    LEAD_INGEST_MAX_ATTEMPTS: int = _env_int(
        "LEAD_INGEST_MAX_ATTEMPTS", 20, minimum=3, maximum=100
    )
    RUNTIME_HEARTBEAT_MAX_AGE_SECONDS: int = _env_int(
        "RUNTIME_HEARTBEAT_MAX_AGE_SECONDS", 120, minimum=60, maximum=86400
    )

    # Channel transition posts are deliberately updated through one paced
    # Telegram lane.  Manual link requests have priority, but use the same
    # limiter so a background batch cannot collide with foreground actions.
    TRANSITION_TELEGRAM_DELAY_MS: int = _env_int(
        "TRANSITION_TELEGRAM_DELAY_MS", 1800, minimum=500, maximum=10000
    )
    TRANSITION_JOB_MAX_ATTEMPTS: int = _env_int(
        "TRANSITION_JOB_MAX_ATTEMPTS", 8, minimum=3, maximum=30
    )
    TRANSITION_JOB_BATCH_SIZE: int = _env_int(
        "TRANSITION_JOB_BATCH_SIZE", 10, minimum=1, maximum=50
    )
    # Low-priority access probes catch revoked admin rights even when Telegram
    # does not deliver a useful membership update.  Failed transitions are
    # retried sooner, while healthy ones are checked conservatively.
    TRANSITION_ACCESS_CHECK_INTERVAL_MINUTES: int = _env_int(
        "TRANSITION_ACCESS_CHECK_INTERVAL_MINUTES", 360, minimum=30, maximum=10080
    )
    TRANSITION_ACCESS_RETRY_MINUTES: int = _env_int(
        "TRANSITION_ACCESS_RETRY_MINUTES", 60, minimum=10, maximum=1440
    )

    # Language-based traffic quality signals. Missing Telegram language stays
    # outside the foreign-language percentage, but a sufficiently large share
    # of missing values is evaluated as its own conservative anomaly.
    TRAFFIC_QUALITY_WINDOW_MINUTES: int = _env_int(
        "TRAFFIC_QUALITY_WINDOW_MINUTES", 60, minimum=10, maximum=1440
    )
    TRAFFIC_QUALITY_MIN_KNOWN: int = _env_int(
        "TRAFFIC_QUALITY_MIN_KNOWN", 20, minimum=5, maximum=10000
    )
    TRAFFIC_QUALITY_MIN_NONSTANDARD: int = _env_int(
        "TRAFFIC_QUALITY_MIN_NONSTANDARD", 8, minimum=2, maximum=10000
    )
    TRAFFIC_QUALITY_ALERT_PERCENT: int = _env_int(
        "TRAFFIC_QUALITY_ALERT_PERCENT", 35, minimum=5, maximum=100
    )
    TRAFFIC_QUALITY_PEER_GAP_PERCENT: int = _env_int(
        "TRAFFIC_QUALITY_PEER_GAP_PERCENT", 15, minimum=5, maximum=100
    )
    TRAFFIC_QUALITY_MIN_TOTAL: int = _env_int(
        "TRAFFIC_QUALITY_MIN_TOTAL", 30, minimum=10, maximum=10000
    )
    TRAFFIC_QUALITY_MIN_UNKNOWN: int = _env_int(
        "TRAFFIC_QUALITY_MIN_UNKNOWN", 20, minimum=5, maximum=10000
    )
    TRAFFIC_QUALITY_UNKNOWN_ALERT_PERCENT: int = _env_int(
        "TRAFFIC_QUALITY_UNKNOWN_ALERT_PERCENT", 80, minimum=20, maximum=100
    )
    TRAFFIC_QUALITY_UNKNOWN_PEER_GAP_PERCENT: int = _env_int(
        "TRAFFIC_QUALITY_UNKNOWN_PEER_GAP_PERCENT", 30, minimum=10, maximum=100
    )
    TRAFFIC_QUALITY_ALERT_COOLDOWN_MINUTES: int = _env_int(
        "TRAFFIC_QUALITY_ALERT_COOLDOWN_MINUTES", 360, minimum=15, maximum=10080
    )
    TRAFFIC_QUALITY_ESCALATION_MIN_MINUTES: int = _env_int(
        "TRAFFIC_QUALITY_ESCALATION_MIN_MINUTES", 30, minimum=5, maximum=1440
    )

    # Proxima Hub internal bridge from Traffic (single Telegram poller) to Soft.
    HUB_SOFT_URL: str = os.getenv("PROXIMA_HUB_SOFT_URL", "").strip().rstrip("/")
    HUB_INTERNAL_TOKEN: str = os.getenv("PROXIMA_HUB_INTERNAL_TOKEN", "").strip()
    HUB_SOFT_OWNER_ID: str = os.getenv("SOFT_OWNER_ID", "").strip()
    HUB_ACCESS_HOST: str = os.getenv("PROXIMA_HUB_ACCESS_HOST", "0.0.0.0").strip() or "0.0.0.0"
    HUB_ACCESS_PORT: int = _env_int("PROXIMA_HUB_ACCESS_PORT", 8082, maximum=65535)
    HUB_BRIDGE_TIMEOUT_SECONDS: int = _env_int(
        "PROXIMA_HUB_BRIDGE_TIMEOUT_SECONDS", 10, minimum=1, maximum=30
    )


CFG = AppConfig()
