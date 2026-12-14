"""One paced priority lane for Telegram mutations made by this bot process."""

from __future__ import annotations

import asyncio
import heapq
from itertools import count
from typing import Awaitable, Callable, TypeVar

from aiogram.exceptions import TelegramRetryAfter

from config import CFG


T = TypeVar("T")


class TelegramMutationGate:
    """Serialize link creation, invite-link revocations, and transition-post edits.

    A foreground/manual request uses priority 0.  Transition batches and
    background revocations use priority 10, so a manual request becomes
    the next operation after the one already in flight.  Telegram's retry_after
    blocks the entire lane because immediately trying another method would
    only extend flood control.
    """

    def __init__(self, delay_seconds: float) -> None:
        self._delay_seconds = max(float(delay_seconds), 0.0)
        self._condition = asyncio.Condition()
        self._waiters: list[tuple[int, int, object]] = []
        self._sequence = count()
        self._active = False
        self._active_task: asyncio.Task | None = None
        self._next_allowed_at = 0.0
        self._blocked_until = 0.0

    async def run(
        self,
        operation: Callable[[], Awaitable[T]],
        *,
        priority: int = 0,
    ) -> T:
        loop = asyncio.get_running_loop()
        current_task = asyncio.current_task()

        if self._active and self._active_task is not None and self._active_task is current_task:
            wait_seconds = max(self._next_allowed_at, self._blocked_until) - loop.time()
            if wait_seconds > 0:
                await asyncio.sleep(wait_seconds)
            try:
                return await operation()
            except TelegramRetryAfter as exc:
                retry_after = max(float(getattr(exc, "retry_after", 1) or 1), 1.0)
                self._blocked_until = max(self._blocked_until, loop.time() + retry_after)
                raise
            finally:
                self._next_allowed_at = max(
                    self._next_allowed_at,
                    loop.time() + self._delay_seconds,
                )

        marker = object()
        entry = (int(priority), next(self._sequence), marker)
        async with self._condition:
            heapq.heappush(self._waiters, entry)
            try:
                while self._active or not self._waiters or self._waiters[0][2] is not marker:
                    await self._condition.wait()
                heapq.heappop(self._waiters)
                self._active = True
                self._active_task = current_task
            except BaseException:
                try:
                    self._waiters.remove(entry)
                    heapq.heapify(self._waiters)
                except ValueError:
                    pass
                self._condition.notify_all()
                raise

        try:
            # Cancellation can happen while a queued operation is observing
            # the inter-request pause.  Keep the pause inside this try/finally
            # so the lane can never remain permanently marked as active.
            wait_seconds = max(self._next_allowed_at, self._blocked_until) - loop.time()
            if wait_seconds > 0:
                await asyncio.sleep(wait_seconds)
            try:
                return await operation()
            except TelegramRetryAfter as exc:
                retry_after = max(float(getattr(exc, "retry_after", 1) or 1), 1.0)
                self._blocked_until = max(self._blocked_until, loop.time() + retry_after)
                raise
        finally:
            async with self._condition:
                self._next_allowed_at = max(
                    self._next_allowed_at,
                    loop.time() + self._delay_seconds,
                )
                self._active = False
                self._active_task = None
                self._condition.notify_all()


telegram_mutation_gate = TelegramMutationGate(
    float(getattr(CFG, "TRANSITION_TELEGRAM_DELAY_MS", 1800)) / 1000.0
)
