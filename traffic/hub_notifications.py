"""Personal delivery preferences and the Traffic notification history."""
from datetime import datetime, timedelta, timezone
import json

from sqlalchemy import select

from db import Setting, WorkerNotification, get_setting, session, set_setting
from hub_features import HUB_FEATURES
from utils import get_ukraine_tz

OPTIONS = {
    "offers": ("Новости офферов", True),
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


def preference_key(tg_id: int) -> str:
    return f"hub_notice_preferences:{tg_id}"


def preferences(tg_id: int, *, database=None) -> dict:
    key = preference_key(tg_id)
    if database is None:
        raw = get_setting(key)
    else:
        row = database.get(Setting, key)
        raw = row.value if row is not None else None
    saved = json.loads(raw or "{}")
    return {**{key: enabled for key, (_, enabled) in OPTIONS.items()}, "quiet": False, "digest": "0", **saved}


def set_preference(tg_id: int, key: str, value) -> None:
    policy = preferences(tg_id)
    policy[key] = value
    set_setting(preference_key(tg_id), json.dumps(policy))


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
    return None


def traffic_notices(tg_id: int, page: int = 0, *, notice_id: int | None = None,
                    offset: int | None = None, through_id: int | None = None) -> list[dict]:
    with session() as db_session:
        query = select(WorkerNotification).where(
            WorkerNotification.tg_id == tg_id, WorkerNotification.status != "superseded",
            WorkerNotification.category != "hub_home_fallback",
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
