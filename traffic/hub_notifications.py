"""Personal delivery preferences and the Traffic notification history."""
from datetime import datetime, timedelta, timezone
import json

from sqlalchemy import String, cast, exists, select

from db import Setting, Worker, WorkerNotification, begin_sqlite_immediate, ensure_schema, get_setting, session
from hub_features import HUB_FEATURES
from utils import get_ukraine_tz

OPTIONS = {
    "offers": ("Новости офферов", True),
    "traffic_tools": ("Сводка сбоев трафика", True),
    "payments": ("Выплаты", True),
    "orders": ("Результаты заказов", True),
    "orders_started": ("Начало заказа", False),
    "subscription": ("Срок подписки", True),
    "daily": ("Ежедневная сводка · 19:00", False),
}
STATUS = {
    "pending": "Ожидает отправки", "retry": "В очереди на повтор",
    "sent": "Отправлено в Telegram", "muted": "Только в истории",
    "undeliverable": "Доставка недоступна", "expired": "Срок доставки истёк",
}
PAGE_SIZE = 8


PREFERENCE_PREFIX = "hub_notice_preferences:"
DIGEST_MINUTES = ("0", "5", "15", "60")


def preference_key(tg_id: int) -> str:
    return f"{PREFERENCE_PREFIX}{tg_id}"


def _json_value(raw):
    try:
        return json.loads(raw) if raw else None
    except (ValueError, TypeError, RecursionError):
        return None


def parse_preferences(raw: str | None) -> dict:
    """Validate each option independently so one bad field cannot undo a mute."""
    saved = _json_value(raw)
    defaults = {name: enabled for name, (_, enabled) in OPTIONS.items()}
    defaults["quiet"] = False
    if not isinstance(saved, dict):
        saved = {}
    for name in defaults:
        value = saved.get(name)
        if type(value) is bool:
            defaults[name] = value
        elif type(value) is int and value in (0, 1):
            defaults[name] = bool(value)
    digest = saved.get("digest")
    defaults["digest"] = str(digest) if type(digest) in (int, str) and str(digest) in DIGEST_MINUTES else "0"
    return defaults


def preferences(tg_id: int, *, database=None) -> dict:
    key = preference_key(tg_id)
    # Session.get uses the integer primary key. Keep this lookup in the
    # caller's transaction, including its uncommitted preference changes.
    raw = (get_setting(key) if database is None else
           database.scalar(select(Setting.value).where(Setting.key == key)))
    return parse_preferences(raw)


def set_preference(tg_id: int, key: str, value) -> dict:
    """Serialize changes to the same JSON row, including concurrent first writes."""
    from sqlalchemy.dialects.postgresql import insert as pg_insert
    from sqlalchemy.dialects.sqlite import insert as sqlite_insert

    if key == "digest":
        if value not in DIGEST_MINUTES:
            raise ValueError("Invalid digest interval")
    elif key not in (*OPTIONS, "quiet") or (value is not None and type(value) is not bool):
        raise ValueError("Invalid notification option")
    name = preference_key(tg_id)
    ensure_schema()
    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        insert = sqlite_insert if s.get_bind().dialect.name == "sqlite" else pg_insert
        s.execute(insert(Setting).values(key=name, value="{}").on_conflict_do_nothing(index_elements=[Setting.key]))
        row = s.scalar(select(Setting).where(Setting.key == name).with_for_update())
        policy = parse_preferences(row.value)
        policy[key] = not policy[key] if value is None else value
        row.value = json.dumps(policy)
        return policy


def daily_candidates(category: str) -> list:
    from platform_access import policy

    # Join on the exact textual key. A malformed suffix must never be cast
    # to bigint or prevent other recipients from receiving their summaries.
    query = (select(Worker, Setting.value)
             .join(Setting, Setting.key == PREFERENCE_PREFIX + cast(Worker.tg_id, String))
             .where(Worker.tg_id > 0, Worker.is_approved.is_(True), Worker.is_blocked.is_(False),
                    ~exists().where(WorkerNotification.worker_id == Worker.id,
                                    WorkerNotification.category == category))
             .order_by(Worker.id).execution_options(yield_per=200))
    with session() as s:
        result = []
        for worker, raw in s.execute(query):
            if parse_preferences(raw)["daily"] and not policy(s, worker.id, tg_id=worker.tg_id).compact:
                result.append(worker)
                if len(result) == 20:
                    break
        return result


def seen_ids(raw: str | None) -> list[int]:
    saved = _json_value(raw)
    if not isinstance(saved, list):
        return []
    return [v for v in saved if type(v) is int and 0 < v < 2**31][:128]


def read_cutoff(raw: str | None) -> int:
    if isinstance(raw, str) and len(raw) <= 10 and raw.isascii() and raw.isdecimal():
        value = int(raw)
        if value < 2**31:
            return value
    return 0


def policy_for(tg_id: int, *, database=None) -> dict:
    policy = preferences(tg_id, database=database)
    current = datetime.now(get_ukraine_tz())
    until = 0
    if policy["quiet"] and (current.hour >= 22 or current.hour < 8):
        morning = current.replace(hour=8, minute=0, second=0, microsecond=0)
        if current.hour >= 22:
            morning += timedelta(days=1)
        until = int(morning.timestamp())
    return {**policy, "quiet_until": until}


def traffic_notice_category(category: str) -> str | None:
    if category.startswith(("payment_", "offer_payment", "payout")):
        return "payments"
    if category.startswith(("offer_", "lead_limit", "link_limit")):
        return "offers"
    if category == "traffic_tools_status":
        return "traffic_tools"
    return None


def traffic_notices(tg_id: int, page: int = 0, *, notice_id: int | None = None,
                    offset: int | None = None, through_id: int | None = None) -> list[dict]:
    from platform_access import for_user_tx

    with session() as db_session:
        rights = for_user_tx(db_session, tg_id)
        if rights.compact:
            return []
        query = select(WorkerNotification).where(
            WorkerNotification.tg_id == tg_id, WorkerNotification.status != "superseded",
            WorkerNotification.category != "hub_home_fallback",
        )
        if not rights.mode.soft:
            # Restrict before pagination, including direct links to a single old notice.
            category = WorkerNotification.category
            query = query.where(
                ~category.startswith("soft_", autoescape=True),
                ~((category.in_(("access_approved", "access_unblocked")) | category.startswith("daily:"))
                  & (WorkerNotification.text.contains("TikTok") | WorkerNotification.text.contains("Proxima Soft"))),
            )
        if not HUB_FEATURES.lead_notifier_ui:
            query = query.where(~WorkerNotification.category.like("lead_notifier_mode:%"),
                                ~WorkerNotification.category.like("notifier_bot_changed:%"))
        if notice_id is not None:
            query = query.where(WorkerNotification.id == notice_id)
        else:
            if through_id is not None:
                # The SQL id is a 32-bit Integer on PostgreSQL.
                query = query.where(WorkerNotification.id <= min(through_id, 2**31 - 1))
            query = query.order_by(WorkerNotification.id.desc()).limit(PAGE_SIZE + 1).offset(
                page * PAGE_SIZE if offset is None else offset,
            )
        return [dict(id=row.id, category=row.category, text=row.text, parse_mode=row.parse_mode,
                     status=row.status, created_at=int((row.created_at if row.created_at.tzinfo else row.created_at.replace(tzinfo=timezone.utc)).timestamp()) if row.created_at else 0)
                for row in db_session.scalars(query)]
