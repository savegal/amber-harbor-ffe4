"""Opt-in, private offer dashboards. All scheduling state belongs to the event loop."""

import asyncio
from collections import OrderedDict
from contextvars import Context
from dataclasses import dataclass, replace
import logging
from time import monotonic

from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramNotFound, TelegramRetryAfter
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup


INTERVAL = 1.5
RECHECK = 30.0  # Corrections, price changes and Kyiv day rollover without a lead event.
MIN_GAP = 0.25  # Shared by all automatic reads/edits. Never queue a job per lead.


@dataclass(frozen=True)
class Screen:
    offer_id: int
    page: int
    counts: dict
    fingerprint: tuple
    links_from: int | None = None
    return_offer_page: int | None = None
    return_admin_page: int | None = None

    @property
    def admin(self):
        return self.links_from is None

    def button(self, enabled: bool):
        action = "off" if enabled else "on"
        kind = "admin" if self.admin else "links"
        return InlineKeyboardButton(
            text="🟢 Live ON" if enabled else "⚪ Live OFF",
            callback_data=f"stats_live:{action}:{kind}:{self.offer_id}",
        )

    def keyboard(self, markup, enabled: bool):
        rows = []
        for row in markup.inline_keyboard:
            if any((b.callback_data or "").startswith("stats_live:") for b in row):
                continue
            rows.append(row)
            if any((b.callback_data or "").startswith(("offer_links_refresh:", "adm_offer_stats_refresh:"))
                   for b in row):
                rows.append([self.button(enabled)])
        return InlineKeyboardMarkup(inline_keyboard=rows)


@dataclass
class View:
    chat_id: int
    worker_id: int
    message_id: int
    screen: Screen
    dirty: bool = True
    due: float = 0
    recheck: float = 0
    delay: float = INTERVAL


class LiveStats:
    def __init__(self, refresh, busy):
        self.refresh = refresh
        self.busy = busy
        self.latest = OrderedDict()
        self.visible: OrderedDict[int, View] = OrderedDict()
        self.active: dict[int, View] = {}
        self.pending: set[tuple[int, int | None]] = set()
        self.task = None
        self.pause_until = 0.0

    def leave(self, chat_id):
        self.visible.pop(chat_id, None)
        self.active.pop(chat_id, None)

    def observe(self, chat_id, message_id):
        """An edit to an older post cannot make it the last message again."""
        if not message_id or message_id <= self.latest.get(chat_id, 0):
            return
        self.latest[chat_id] = message_id
        self.latest.move_to_end(chat_id)
        if len(self.latest) > 10000:
            self.latest.popitem(last=False)
        view = self.visible.get(chat_id)
        if view and view.message_id < message_id:
            self.leave(chat_id)

    def navigate(self, chat_id, message_id, route):
        self.observe(chat_id, message_id)
        view = self.visible.get(chat_id)
        if not view or route.startswith("stats_live:"):
            return
        # A manual refresh or paging within the same report keeps this visit.
        heads = ("adm_offer_stats", "adm_offer_stats_refresh") if view.screen.admin else (
            "offer_links", "offer_links_refresh",
        )
        if (message_id != view.message_id or (":a:" in route and not view.screen.admin)
                or not route.startswith(tuple(f"{head}:{view.screen.offer_id}:" for head in heads))):
            self.leave(chat_id)

    def shown(self, view, enabled):
        self.observe(view.chat_id, view.message_id)
        if self.latest.get(view.chat_id) != view.message_id:
            return
        self.leave(view.chat_id)
        self.visible[view.chat_id] = view
        if enabled:
            self.enable(view)
        if len(self.visible) > 2000:
            for uid in self.visible:
                if uid not in self.active:
                    self.visible.pop(uid)
                    break

    def enable(self, view):
        # A new identity invalidates an outstanding read even for a rapid OFF/ON.
        view = replace(view, dirty=True, due=monotonic() + INTERVAL, delay=INTERVAL)
        self.visible[view.chat_id] = self.active[view.chat_id] = view
        if self.task is None or self.task.done():
            # Don't inherit a callback's access rights or navigation context.
            self.task = asyncio.create_task(self._run(), name="live_offer_stats", context=Context())

    def changed(self, offer_id, worker_id=None):
        if self.active:
            self.pending.add((offer_id, worker_id))

    def pause(self, seconds):
        self.pause_until = max(self.pause_until, monotonic() + seconds)

    def next_view(self, now):
        changed_offers = {oid for oid, _ in self.pending}
        ready = None
        for view in self.active.values():
            oid = view.screen.offer_id
            if oid in changed_offers and (view.screen.admin or (oid, view.worker_id) in self.pending):
                view.dirty = True
            if now >= view.due and (view.dirty or now >= view.recheck):
                if ready is None or view.due < ready.due:
                    ready = view
        self.pending.clear()
        return ready

    async def _run(self):
        while self.active:
            start = monotonic()
            view = self.next_view(start)
            if not view or start < self.pause_until:
                await asyncio.sleep(0.1)
                continue
            busy = self.busy()
            view.dirty = False
            view.recheck = start + RECHECK
            try:
                await self.refresh(view)
            except TelegramRetryAfter as exc:
                self.pause(exc.retry_after)
                view.dirty = True
            except (TelegramBadRequest, TelegramForbiddenError, TelegramNotFound):
                if self.active.get(view.chat_id) is view:
                    self.leave(view.chat_id)
            except Exception as exc:
                logging.warning("Live statistics refresh deferred (%s)", type(exc).__name__)
                view.dirty = True
            elapsed = monotonic() - start
            busy = busy or self.busy() or elapsed > 0.8
            if view.dirty or busy:
                view.delay = min(15.0, view.delay * 2)
            else:
                view.delay = max(INTERVAL, view.delay / 2)
            view.due = max(start + view.delay, monotonic() + 1.25)
            # Also reduce total work when many users are watching different offers.
            gap = MIN_GAP * 2 if busy else MIN_GAP
            await asyncio.sleep(max(0, gap - elapsed))
        self.pending.clear()

    async def close(self):
        self.active.clear()
        self.visible.clear()
        self.pending.clear()
        if self.task:
            self.task.cancel()
            await asyncio.gather(self.task, return_exceptions=True)
            self.task = None
