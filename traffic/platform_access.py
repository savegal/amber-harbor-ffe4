"""Shared worker navigation and funnel permissions. Read in both Hub and runner."""
from __future__ import annotations

from contextvars import ContextVar
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timezone
import json
import os
import re

from sqlalchemy import select

from config import CFG
from db import Setting, Worker, begin_sqlite_immediate, session

KEY = "hub_platform_access_v1"
DESTINATION = "_primary_url"
DENIED = "Пока недоступно."


@dataclass(frozen=True)
class Mode:
    offers: bool = True
    soft: bool = True
    funnels: bool = True
    replies: bool = True
    transitions: bool = True
    own: bool = False
    links: bool = True
    broadcast: bool = True
    limit: int = 0
    offer_only: bool = False

    @property
    def compact(self):
        return not (self.offers and self.funnels and self.replies and self.transitions)


# The two earnings plans share the entire Traffic workspace.
PRESETS = {
    "full": ("Полный доступ", Mode(own=True)),
    "offers": ("Офферы и заработок", Mode(soft=False, own=True)),
    "funnel": ("Только боты-воронки", Mode(
        offers=False, soft=False, replies=False, transitions=False, own=True, links=False, limit=2,
    )),
}


def worker_type(mode, worker):
    """Classify actual section access, including the independent legacy Soft grant."""
    if not worker or not worker.is_approved or worker.is_blocked:
        return None
    soft = mode.soft and worker.soft_access
    if mode.offers and mode.funnels and mode.transitions and mode.replies:
        return "full" if soft else "offers"
    if mode.funnels and not (mode.offers or soft or mode.transitions or mode.replies):
        return "funnel"
    return None


def worker_title(mode, worker):
    if worker.is_blocked:
        return "Заблокирован"
    if not worker.is_approved:
        return "Ждёт одобрения"
    key = worker_type(mode, worker)
    return PRESETS[key][0] if key else "Индивидуальные настройки"


LABELS = {
    "funnels": "Боты-воронки", "offers": "Офферы и доход", "soft": "TikTok · Proxima Soft",
    "replies": "Автоответчик", "transitions": "Переходники", "own": "Своя ссылка",
    "links": "Ссылки офферов", "broadcast": "Рассылки воронок",
}


def title(mode):
    if mode == Mode():
        return "Все разделы · ссылки офферов"
    return next((name for name, preset in PRESETS.values() if preset == mode), "Свой режим")


@dataclass(frozen=True)
class Access:
    mode: Mode = Mode()
    # Legacy restrictions remain private when upgrading an existing database.
    hidden: frozenset[int] = frozenset()

    def accepts(self, offer_id):
        return offer_id not in self.hidden

    def can_open_offer(self, offer_id):
        return self.mode.offers and self.accepts(offer_id)

    def condition(self, column):
        return column.not_in(self.hidden) if self.hidden else True

    @property
    def compact(self):
        return self.mode.compact


DEFAULT = Access()
current = ContextVar("hub_platform_access", default=DEFAULT)


def empty():
    return {"rev": 0, "global": {}, "personal": {}, "auto": "off", "auto_rev": 0}


def auto_choices():
    choices = {"funnel": PRESETS["funnel"][0], "offers": PRESETS["offers"][0]}
    if os.getenv("PROXIMA_HUB_TRAFFIC_ONLY") != "1":
        choices["full"] = PRESETS["full"][0]
    return {**choices, "off": "Вручную по заявке"}


def auto_mode(data):
    name = data.get("auto")
    return name if isinstance(name, str) and name in auto_choices() else "off"


def decode(raw):
    data = {**empty(), **(json.loads(raw) if raw else {})}
    # One-way upgrade. Remove invitations and memberships, keep the panel mode only.
    # Formerly private projects must never silently become public.
    old = data.pop("groups", {})
    members = data.pop("members", {})
    data.pop("next", None)
    if old:
        data["hidden"] = sorted({oid for g in old.values() for oid in g["offers"]})
        for uid, key in members.items():
            if key in old:
                data["personal"].setdefault(uid, old[key]["mode"])
    return data


def load(s):
    # Transactions are short. Never keep permissions in a process-wide cache.
    cached = s.info.get(KEY)
    if cached and cached[0] is s.get_transaction() and cached[0] is not None:
        return cached[1]
    raw = s.scalar(select(Setting.value).where(Setting.key == KEY))
    data = decode(raw)
    s.info[KEY] = (s.get_transaction(), data)
    return data


def resolve(data, worker_id):
    key = str(worker_id)
    values = data["personal"].get(key, data["global"])
    return Access(Mode(**values), frozenset(data.get("hidden", ())))


def policy(s, worker_id, *, tg_id=None):
    if worker_id is None:
        return DEFAULT
    data = load(s)
    if not data["rev"]:
        return DEFAULT
    if tg_id is None:
        worker = s.get(Worker, worker_id)
        tg_id = worker.tg_id if worker else None
    if tg_id in CFG.ADMIN_IDS:
        return DEFAULT
    return resolve(data, worker_id)


def lock_settings(s):
    if s.get_bind().dialect.name == "postgresql":
        from sqlalchemy.dialects.postgresql import insert
        s.execute(insert(Setting).values(key=KEY, value=json.dumps(empty()))
                  .on_conflict_do_nothing(index_elements=[Setting.key]))
    return s.scalar(select(Setting).where(Setting.key == KEY).with_for_update())


def save(s, row, data):
    data["rev"] += 1
    if not row:
        row = Setting(key=KEY)
        s.add(row)
    row.value = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
    s.flush()
    s.info.pop(KEY, None)


def assign_on_approval(s, worker, name):
    """Persist the chosen scope and the underlying Soft grant atomically."""
    row = lock_settings(s)
    _assign_locked(s, worker, name, row, decode(row.value if row else None))


def _assign_locked(s, worker, name, row, data):
    mode = PRESETS[name][1]
    if mode == mode_for(data, "all"):
        data["personal"].pop(str(worker.id), None)
    else:
        set_mode(data, f"u{worker.id}", mode)
    worker.soft_access = mode.soft
    worker.last_section = "traffic"
    save(s, row, data)


def auto_admit(worker_id, tg_id, *, queue_notice=None):
    """Serialize a private start with manual approvals, blocks and owner changes."""
    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        worker = s.get(Worker, worker_id, with_for_update=True)
        if not worker or worker.tg_id != tg_id or worker.is_blocked:
            return None, None, []
        if worker.is_approved:
            return worker, policy(s, worker_id, tg_id=tg_id), []
        if tg_id in CFG.ADMIN_IDS or worker.rejected_at or worker.approved_at:
            return worker, None, []
        row = s.scalar(select(Setting).where(Setting.key == KEY).with_for_update())
        data = decode(row.value if row else None)
        name = auto_mode(data)
        if name == "off":
            return worker, None, []
        worker.is_approved = True
        worker.approved_at = datetime.now(timezone.utc)
        _assign_locked(s, worker, name, row, data)
        notification_ids = queue_notice(s, worker, name) if queue_notice else []
        return worker, resolve(data, worker_id), notification_ids


def notice_allowed(rights, category):
    """Check both the enqueue and delivery paths, including jobs from older releases."""
    mode = rights.mode
    name, _, rest = category.partition(":")
    if category in {"access_approved", "access_unblocked", "access_rejected", "access_blocked"}:
        return True
    if name == "broadcast_retry":
        actor, _, segment = rest.partition(":")
        # Old rows had no audience field and were created for offer workers only.
        # Never reinterpret an old targeted message as a general broadcast.
        return actor.isascii() and actor.isdecimal() and (
            segment == "all" or segment in {"", "active_open", "inactive_clean"} and mode.offers)
    if name.startswith("funnel_"):
        if not mode.funnels:
            return False
        if name == "funnel_invalid":
            bot_id, _, generation = rest.partition(":")
            return bot_id.isascii() and bot_id.isdecimal() and generation.isascii() and generation.isdecimal()
        if name == "funnel_link_required":
            return mode.links and (not rest or rest.isascii() and rest.isdecimal())
        if name == "funnel_offer_changed":
            offer_id, _, _ = rest.partition(":")
            return mode.links and offer_id.isascii() and offer_id.isdecimal() and rights.accepts(int(offer_id))
        return False
    if name.startswith("soft_") or name == "hub_home_fallback":
        return mode.soft
    if name.startswith("transition_"):
        return mode.transitions
    if name.startswith(("reply_", "autoresponder_")):
        return mode.replies
    if name in {"daily", "traffic_tools_status"}:
        return not mode.compact
    if name in {"offer_stopped", "offer_announcement"}:
        oid = rest.partition(":")[0]
        return oid.isdecimal() and rights.can_open_offer(int(oid))
    return mode.offers


def for_user_tx(s, tg_id):
    if tg_id in CFG.ADMIN_IDS:
        return DEFAULT
    data = load(s)
    if not data["rev"]:
        return DEFAULT
    worker_id = s.scalar(select(Worker.id).where(Worker.tg_id == tg_id))
    return resolve(data, worker_id)


def for_user(tg_id):
    with session() as s:
        return for_user_tx(s, tg_id)


def mode_for(data, scope):
    if scope == "all":
        return Mode(**data["global"])
    return resolve(data, scope[1:]).mode


def change(mode, operation, value):
    if operation == "preset":
        if value not in PRESETS:
            raise ValueError("Откройте выбор доступа заново.")
        return PRESETS[value][1]
    if operation == "sources":
        if value not in {"free", "both", "offers"}:
            raise ValueError("Выберите источник ссылок.")
        return replace(mode, own=value != "offers", links=value != "free", offer_only=value == "offers")
    if operation == "limit":
        if not re.fullmatch(r"(?:0|[1-9][0-9]?|100)", value):
            raise ValueError("Введите целое число от 1 до 100 или выберите «Без лимита».")
        return replace(mode, limit=int(value))
    if operation != "toggle" or value not in LABELS:
        raise ValueError("Неизвестная настройка.")
    updated = replace(mode, **{value: not getattr(mode, value)})
    if value in {"own", "links"}:
        updated = replace(updated, offer_only=updated.links and not updated.own)
    if value == "funnels" and updated.funnels and not (updated.links or updated.own):
        updated = replace(updated, own=True, limit=2, broadcast=True)
    if updated.funnels and not (updated.links or updated.own):
        raise ValueError("Сначала включите другой источник ссылок.")
    if not any((updated.offers, updated.soft, updated.funnels, updated.transitions, updated.replies)):
        raise ValueError("Оставьте хотя бы один раздел.")
    return updated


def set_mode(data, scope, mode):
    if scope == "all":
        data["global"] = asdict(mode)
    else:
        data["personal"][scope[1:]] = asdict(mode)


def callback_allowed(route, access):
    """Classify a resolved worker callback, including buttons on old messages."""
    mode = access.mode
    route = (route or "").removeprefix("hb:")
    if route in {"menu", "hub:main", "hub:main:notice", "profile", "hub:profile", "hub:back",
                 "hub:help", "hub:guide", "hub:personal"}:
        return True
    if route.startswith(("wc:", "hub:soft", "help:tiktok", "hub:start:soft", "hub:n:soft", "hub:n:read:soft",
                         "hub:n:mix", "hub:n:toggle:orders", "hub:n:toggle:subscription")):
        return mode.soft
    if route.startswith("fb:"):
        offer = re.match(r"fb:(?:links|target|choose|breakoffer):(\d+)(?:$|:)", route)
        if offer and not access.accepts(int(offer[1])):
            return False
        if route.startswith(("fb:offers", "fb:links", "fb:target:", "fb:use:", "fb:auto:", "fb:choose:")):
            return mode.funnels and mode.links
        if route == "fb:own" or route.startswith(("fb:own:", "fb:link:", "fb:external:")):
            return mode.funnels and mode.own
        if route.startswith(("fb:breakdown:", "fb:breakoffer:")):
            return mode.funnels and mode.offers and mode.links
        return mode.funnels
    if route.startswith(("ar:", "ars:", "arq:")):
        return mode.replies
    if route.startswith(("transition:", "ts:", "ta:", "help:transition")):
        return mode.transitions
    if route.startswith(("hub:workspace", "hub:n:", "hub:notifications", "hub:preferences", "hub:start:")) and access.compact:
        return False
    if not mode.offers:
        return False
    match = re.match(r"(?:offer\w*|hist_offer|project_top:offer|my_links|link_req\w*|payout:offer):(\d+)(?:$|:)", route)
    if match and not access.accepts(int(match[1])):
        return False
    return True


def state_allowed(state, mode):
    if not state:
        return True
    name = state.partition(":")[0]
    if name == "FunnelToken":
        return mode.funnels
    if name == "FunnelDestination":
        return mode.funnels and mode.own
    if name in {"ReplyInput", "RequestMessageInput"}:
        return mode.replies
    if name == "TransitionBindFlow":
        return mode.transitions
    return mode.offers


def filter_markup(markup, access):
    if not markup or access == DEFAULT or not hasattr(markup, "inline_keyboard"):
        return markup
    rows = []
    for row in markup.inline_keyboard:
        kept = [b for b in row if not b.callback_data or callback_allowed(b.callback_data, access)]
        if kept:
            rows.append(kept)
    if not any(b.callback_data in {"hub:main", "menu", "hub:main:notice"} for row in rows for b in row):
        from aiogram.types import InlineKeyboardButton
        if len(rows) < len(markup.inline_keyboard):
            rows.append([InlineKeyboardButton(text="⌂ Главная", callback_data="hub:main")])
    return markup.model_copy(update={"inline_keyboard": rows})

