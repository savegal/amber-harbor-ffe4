"""Bounded, single-process delivery controls for the optional notification bot.

The application's existing distributed runtime lock owns the bot token. Durable
events live in SQL; these objects only pace requests and prevent concurrent sends
for the same worker. No network request holds a database transaction open.
"""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from functools import partial
from time import monotonic


class NotifierRuntime:
    def __init__(self, *, messages_per_second: int, chat_interval: float) -> None:
        self.loop = asyncio.get_running_loop()
        self.interval = 1.0 / max(1, min(int(messages_per_second), 25))
        self.chat_interval = max(1.05, float(chat_interval))
        self.next_global = 0.0
        self.blocked_until = 0.0
        self.next_chat: dict[int, float] = {}
        self.worker_locks: dict[int, tuple[asyncio.Lock, int]] = {}
        self.next_prune = 0.0
        # Do not exhaust the default executor used by lead attribution.
        self.db_pool = ThreadPoolExecutor(
            max_workers=4, thread_name_prefix="lead-notifier-db"
        )

    async def db(self, function, *args, **kwargs):
        return await self.loop.run_in_executor(
            self.db_pool, partial(function, *args, **kwargs)
        )

    def close(self, *, wait: bool = False) -> None:
        # An already executing commit must finish even during cancellation.
        # Runtime replacement must stay non-blocking, while tests and process
        # shutdown can explicitly wait until SQLite/PostgreSQL handles are gone.
        self.db_pool.shutdown(wait=wait, cancel_futures=False)

    def pause(self, seconds: float) -> None:
        # Bot API does not reliably identify the scope of a 429. Conservatively
        # pause the whole notifier, including status replies, not the main bot.
        self.blocked_until = max(
            self.blocked_until, monotonic() + max(1.0, seconds) + 0.1
        )

    async def wait_slot(self, chat_id: int, *, reserve: bool = True) -> None:
        while True:
            now = monotonic()
            if now >= self.next_prune:
                self.next_chat = {
                    key: due for key, due in self.next_chat.items() if due > now
                }
                self.next_prune = now + 60.0
            delay = (
                max(
                    self.next_global,
                    self.blocked_until,
                    self.next_chat.get(chat_id, 0.0),
                )
                - now
            )
            if delay <= 0:
                # No await between checking and reserving: atomic on this loop.
                if reserve:
                    # Pruning/GC or an OS scheduling pause may have consumed
                    # this slot's interval since the loop first read the clock.
                    # Anchor deadlines at the actual reservation, not that
                    # stale timestamp, so the next sender cannot catch up.
                    reserved_at = monotonic()
                    self.next_global = reserved_at + self.interval
                    self.next_chat[chat_id] = reserved_at + self.chat_interval
                return
            # Recheck after waking: a different request or a 429 may have moved
            # the deadline. Never reserve future slots that could later burst.
            await asyncio.sleep(delay)

    @asynccontextmanager
    async def worker_guard(self, worker_id: int):
        lock, users = self.worker_locks.get(worker_id, (asyncio.Lock(), 0))
        self.worker_locks[worker_id] = (lock, users + 1)
        try:
            async with lock:
                yield
        finally:
            _, users = self.worker_locks[worker_id]
            if users == 1:
                del self.worker_locks[worker_id]
            else:
                self.worker_locks[worker_id] = (lock, users - 1)
