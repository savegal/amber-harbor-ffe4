"""Shared environment settings for the bot and short-lived Docker probes."""

import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
FUNNEL_RUNTIME_HEARTBEAT_PATH = BASE_DIR / ".runtime" / "funnel.heartbeat"


def _load_local_dotenv() -> None:
    """Load only explicit or service-local .env; never walk parent directories."""
    if os.getenv("PROXIMA_DISABLE_DOTENV", "").strip().lower() in ("1", "true", "yes"):
        return
    explicit = os.getenv("PROXIMA_ENV_FILE", "").strip()
    target = Path(explicit) if explicit else BASE_DIR / ".env"
    if target.is_file():
        try:
            from dotenv import load_dotenv
        except ImportError:  # pragma: no cover
            return
        load_dotenv(dotenv_path=target, override=False)


_load_local_dotenv()

DEFAULT_SQLITE = "sqlite:///" + (BASE_DIR / "data.db").as_posix()


def _env_int(name: str, default: int, *, minimum: int = 1, maximum: int | None = None) -> int:
    try:
        value = int(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        value = int(default)
    value = max(int(minimum), value)
    if maximum is not None:
        value = min(value, int(maximum))
    return value


DATABASE_URL = os.getenv("DATABASE_URL", DEFAULT_SQLITE)
NOTIFIER_BOT_TOKEN = (
    os.getenv("NOTIFIER_BOT_TOKEN")
    or os.getenv("LEAD_NOTIFIER_BOT_TOKEN")
    or ""
)
LEAD_NOTIFIER_HEALTH_MAX_AGE_SECONDS = _env_int(
    "LEAD_NOTIFIER_HEALTH_MAX_AGE_SECONDS", 300, minimum=30, maximum=86400
)
LEAD_INGEST_HEALTH_MAX_AGE_SECONDS = _env_int(
    "LEAD_INGEST_HEALTH_MAX_AGE_SECONDS", 300, minimum=30, maximum=86400
)
RUNTIME_HEARTBEAT_MAX_AGE_SECONDS = _env_int(
    "RUNTIME_HEARTBEAT_MAX_AGE_SECONDS", 120, minimum=60, maximum=86400
)
