"""Keep the shared panel's return path as read-only routes."""

import json
import re
from contextvars import ContextVar
from dataclasses import dataclass

from db import get_setting, set_setting


_ROOTS = {"menu": "hub:main", "hub:main:notice": "hub:main", "admin": "hub:owner"}
_VIEWS = re.compile(
    r"(?:hub:(?:main|workspace|traffic(?:_admin)?|soft(?:_admin|:(?:attention|billing|analytics|subscription|account_list|proxies))?"
    r"|owner(?::[a-z_]+)?|profile|funds|preferences|access|worker(?:-access)?:[0-9]+(?::(?:pg|team):[0-9]+)?)"
    r"|hub:workspace:(?:all|problems|transition|reply|funnel):[0-9]{1,5}|hub:links(?::(?:work|available|archive):[0-9]+(?::refresh)?)?"
    r"|hub:n:(?:settings|(?:all|traffic|soft|mix|traffic-item|soft-item):[0-9:a-f]+)"
    r"|(?:adm_soft_controls|adm_soft_profile|offers|adm_offers|adm_workers|adm_w|adm_wr|adm_worker_profile|adm_worker_offers"
    r"|adm_worker_payments|adm_wll|adm_payments|adm_approvals|adm_link_requests|adm_link_permissions"
    r"|adm_transitions|adm_transition|adm_offer_detail|adm_offer_detail_page|adm_offer_stats"
    r"|adm_offer_quality|adm_offer_links_list|adm_offer_overlaps|adm_rated_workers|adm_team_payables"
    r"|adm_team_payables_worker|hist_offer"
    r"|adm_global|offer|offer_links|my_links|my_stats|history_ops|history_funds|payments|profile"
    r"|help)(?::[a-z0-9_]+)*"
    r"|offer_open:[0-9]+(?::(?:from:menu|(?:op|page):-?[0-9]+))?"
    r"|offer_links:[0-9]+:page:[0-9]+:op:-[0-9]+(?::a:[0-9]+)?"
    r"|transition:menu(?::(?:profile|traffic|(?:id|list):[0-9]+|[0-9]+:[0-9]+:-?[0-9]+))?"
    r"|fb:(?:home|stats|list:[0-9]+|compare:(?:1|7|30):[0-9]+|conversion:(?:1|7|30)"
    r"|days:(?:7|30)(?::[0-2])?|breakdown:[0-9]+|breakoffer:[0-9]+:[0-9]+:[0-9]+"
    r"|offers(?::[0-9]+)?|links:[0-9]+(?::[0-9]+)?)(?::b:[0-9]+)?"
    r"|afb:(?:home(?::[0-9]+)?|worker:[0-9]+(?::[0-9]+)?|analytics:(?:1|7|30):[0-9]+)"
    r"|ta:view:[0-9]+|ar:home|ts:list:[0-9]+:[0-9]+:[0-9]+"
    r"|wc:r:[0-9a-f]{32})\Z"
)
_INELIGIBLE = re.compile(r":(?:confirm|apply|save|toggle|delete|cancel|reset|set|grant|revoke|approve|reject|pay|block|unblock)(?::|$)")
_PAGING = re.compile(r":(?:pg|page|refresh):[0-9]+(?=:|$)")
_BACK_MARKS = "‹←↶⟵«"


def readable(route: str) -> str | None:
    if len(route.encode("utf-8")) > 64:
        return None
    _, separator, inner = route.removeprefix("ov:").partition(":")
    candidate = inner if route.startswith("ov:") and separator else route
    candidate = _ROOTS.get(candidate, candidate).removesuffix(":new")
    candidate = candidate.replace(":refresh:", ":pg:") if candidate.startswith("my_stats:") else candidate
    if _VIEWS.fullmatch(candidate) and not _INELIGIBLE.search(candidate):
        return route if route.startswith("ov:") else candidate
    return None


def family(route: str) -> str:
    if route.startswith("ov:"):
        route = route.split(":", 2)[-1]
    if re.match(r"^(adm_payments|adm_approvals|adm_link_requests):", route):
        return route.split(":")[0]
    if route.startswith("hub:n:") and not route.startswith(("hub:n:soft-item:", "hub:n:traffic-item:")):
        return "hub:n:list" if route != "hub:n:settings" else route
    if route.startswith(("fb:", "afb:")):
        view, marker, bot = route.partition(":b:")
        parts = view.split(":")
        if parts[1] in {"days", "conversion", "compare", "analytics", "list", "breakdown", "offers", "home"}:
            return ":".join(parts[:2]) + marker + bot
        if parts[1] in {"links", "breakoffer"}:
            return ":".join(parts[:3]) + marker + bot
    if route.startswith("hub:workspace:"):
        kind = route.split(":")[2]
        return "hub:workspace" if kind == "all" else f"hub:workspace:{kind}"
    if route.startswith(("hub:links:", "transition:menu:list:")):
        return ":".join(route.split(":")[:3])
    return _PAGING.sub("", route)


def is_back(label: str) -> bool:
    label = label.removeprefix("◇ ")
    clean = label.lstrip(_BACK_MARKS).strip().casefold()
    return (label.startswith(tuple(_BACK_MARKS)) and clean not in {"", "первая", "ранее", "отмена", "отменить"}
            or clean == "назад")


@dataclass(frozen=True)
class Trail:
    message_id: int = 0
    current: str | None = None
    previous: tuple[str, ...] = ()
    pending_update: int | None = None

    def next(self, destination: str | None, message_id: int, *, back: bool, reset: bool,
             pending_update: int | None = None) -> "Trail":
        previous = list(self.previous)
        if reset:
            previous.clear()
        elif back:
            for index in range(len(previous) - 1, -1, -1):
                if previous[index] == destination:
                    previous = previous[:index]
                    break
        elif self.current and destination and family(self.current) != family(destination):
            previous.append(self.current)
        return Trail(message_id, destination, tuple(previous[-24:]), pending_update)


def load(tg_id: int) -> Trail:
    try:
        message_id, current, previous, *extra = json.loads(get_setting(f"hub_nav:{tg_id}", "null") or "null")
        pending = extra[0] if extra and type(extra[0]) is int else None
        if pending is not None:
            delivery = get_setting(f"hub_nav_delivery:{tg_id}", "")
            confirmed, _, sent = (delivery or "").partition(":")
            if confirmed == str(pending) and sent.isascii() and sent.isdecimal():
                message_id, pending = int(sent), None
        if (type(message_id) is int and message_id > 0 and isinstance(previous, list)
                and (current is None or isinstance(current, str) and readable(current))):
            return Trail(message_id, current, tuple(route for route in previous[-24:]
                                                    if isinstance(route, str) and readable(route)), pending)
    except (TypeError, ValueError):
        pass
    return Trail()


def save(tg_id: int, trail: Trail) -> None:
    set_setting(f"hub_nav:{tg_id}", json.dumps([trail.message_id, trail.current, trail.previous, trail.pending_update]))


def acknowledge_delivery(tg_id: int, update_id: int, message_id: int) -> None:
    set_setting(f"hub_nav_delivery:{tg_id}", f"{update_id}:{message_id}")


@dataclass
class Visit:
    chat_id: int
    message_id: int = 0
    restored: bool = False
    pending_update: int | None = None


visit: ContextVar[Visit | None] = ContextVar("hub_navigation_visit", default=None)


def delivered(chat_id: int, message_id: int) -> None:
    current = visit.get()
    if current is not None and current.chat_id == chat_id and type(message_id) is int and message_id > 0:
        current.message_id = message_id
