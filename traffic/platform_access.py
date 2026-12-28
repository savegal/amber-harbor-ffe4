"""Shared worker navigation and funnel permissions. Read in both Hub and runner."""
from __future__ import annotations

from contextvars import ContextVar
from dataclasses import asdict, dataclass, replace
import json
import re

from sqlalchemy import select

from config import CFG
from db import Setting, Worker, session

KEY = "hub_platform_access_v1"
DESTINATION = "_primary_url"
DENIED = "Раздел недоступен. Откройте главное меню командой /menu."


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

    @property
    def compact(self):
        return not (self.offers and self.funnels and self.replies and self.transitions)


PRESETS = {
    "full": ("Полная панель", Mode(own=True)),
    "funnel": ("Только воронки", Mode(False, False, True, False, False, True, False, False, 1)),
    "partner": ("Воронки + офферы", Mode(soft=False, replies=False, transitions=False, own=True, broadcast=False, limit=1)),
    "offers": ("Только офферы", Mode(True, False, False, False, False, False, False, False)),
    "soft": ("Только TikTok", Mode(False, True, False, False, False, False, False, False)),
}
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
    # An assigned team with private offers works only with that catalogue.
    allowed: frozenset[int] | None = None
    hidden: frozenset[int] = frozenset()

    def accepts(self, offer_id):
        return offer_id in self.allowed if self.allowed is not None else offer_id not in self.hidden

    def can_open_offer(self, offer_id):
        return self.mode.offers and self.accepts(offer_id)

    def condition(self, column):
        if self.allowed is not None:
            return column.in_(self.allowed)
        return column.not_in(self.hidden) if self.hidden else True

    @property
    def compact(self):
        return self.mode.compact


DEFAULT = Access()
current = ContextVar("hub_platform_access", default=DEFAULT)


def empty():
    return {"rev": 0, "global": {}, "groups": {}, "members": {}, "personal": {}, "next": 1}


def load(s):
    # Transactions are short. Never keep permissions in a process-wide cache.
    cached = s.info.get(KEY)
    if cached and cached[0] is s.get_transaction() and cached[0] is not None:
        return cached[1]
    raw = s.scalar(select(Setting.value).where(Setting.key == KEY))
    data = json.loads(raw) if raw else empty()
    s.info[KEY] = (s.get_transaction(), data)
    return data


def resolve(data, worker_id):
    key = str(worker_id)
    team = data["members"].get(key)
    group = data["groups"].get(team, {})
    values = data["personal"].get(key, group.get("mode", data["global"]))
    scoped = frozenset(group.get("offers", []))
    hidden = frozenset(oid for item in data["groups"].values() for oid in item["offers"])
    return Access(Mode(**values), scoped or None, hidden - scoped)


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


def groups():
    with session() as s:
        return {key: item["name"] for key, item in load(s)["groups"].items()}


def invite_group(data, code):
    if not re.fullmatch(r"[0-9a-f]{20}", code):
        return None
    return next((key for key, group in data["groups"].items() if group.get("invite") == code), None)


def approve_invite(s, worker_id, code):
    """Only the owner's approval changes membership, in the approval transaction."""
    row = s.scalar(select(Setting).where(Setting.key == KEY).with_for_update())
    data = json.loads(row.value) if row else empty()
    group = invite_group(data, code)
    key = str(worker_id)
    if not group or key in data["members"] or key in data["personal"]:
        return None
    data["members"][key] = group
    _save_locked(s, row, data)
    return data["groups"][group]["name"]


def _save_locked(s, row, data):
    data["rev"] += 1
    row.value = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
    s.flush()
    s.info.pop(KEY, None)


def bind_new_offer(s, group_id, offer_id):
    """Bind before scheduling any automation, in the same transaction as the new offer."""
    row = s.scalar(select(Setting).where(Setting.key == KEY).with_for_update())
    data = json.loads(row.value) if row else empty()
    group = data["groups"].get(group_id)
    if group is None:
        return False
    group["offers"].append(offer_id)
    group["mode"]["links"] = True
    _save_locked(s, row, data)
    return True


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
    if scope.startswith("g"):
        return Mode(**data["groups"][scope[1:]]["mode"])
    return resolve(data, scope[1:]).mode


def change(mode, operation, value):
    if operation == "preset":
        return PRESETS[value][1]
    if operation == "limit":
        if not re.fullmatch(r"(?:0|[1-9][0-9]?|100)", value):
            raise ValueError("Введите целое число от 1 до 100 или выберите «Без лимита».")
        return replace(mode, limit=int(value))
    if operation != "toggle" or value not in LABELS:
        raise ValueError("Неизвестная настройка.")
    updated = replace(mode, **{value: not getattr(mode, value)})
    if updated.funnels and not (updated.links or updated.own):
        raise ValueError("Сначала включите другой источник ссылок.")
    if not any((updated.offers, updated.soft, updated.funnels, updated.transitions, updated.replies)):
        raise ValueError("Оставьте хотя бы один раздел.")
    return updated


def set_mode(data, scope, mode):
    if scope == "all":
        data["global"] = asdict(mode)
    elif scope.startswith("g"):
        data["groups"][scope[1:]]["mode"] = asdict(mode)
    else:
        data["personal"][scope[1:]] = asdict(mode)


def callback_allowed(route, access):
    """Classify a resolved worker callback, including buttons on old messages."""
    mode = access.mode
    route = (route or "").removeprefix("hb:")
    if route in {"menu", "hub:main", "hub:main:notice", "profile", "hub:profile", "hub:back",
                 "hub:help", "hub:guide", "hub:personal"}:
        return True
    if route.startswith(("wc:", "hub:soft", "help:tiktok")):
        return mode.soft
    if route.startswith("fb:"):
        offer = re.match(r"fb:(?:links|target|choose|breakoffer):(\d+)(?:$|:)", route)
        if offer and not access.accepts(int(offer[1])):
            return False
        if route.startswith(("fb:offers", "fb:links", "fb:target:", "fb:use:", "fb:auto:", "fb:choose:")):
            return mode.funnels and mode.links
        if route == "fb:own" or route.startswith(("fb:own:", "fb:external:")):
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

