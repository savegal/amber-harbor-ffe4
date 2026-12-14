"""Bounded optional SQL workers cannot starve main attribution executor slots."""
# ruff: noqa: E402 -- isolate credentials before application imports.
from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextvars import ContextVar
from pathlib import Path
import sys
import threading
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import check_autoresponder_regressions as fixture
from autoresponder_service import run_db, run_ingress_db


async def checks():
    asyncio.get_running_loop().set_default_executor(ThreadPoolExecutor(max_workers=4))
    release = threading.Event()
    entered = [threading.Event() for _ in range(4)]

    def busy(index):
        entered[index].set()
        assert release.wait(5)

    tasks = [asyncio.create_task(run_db(busy, i)) for i in range(4)]
    try:
        for _ in range(200):
            if all(event.is_set() for event in entered):
                break
            await asyncio.sleep(.01)
        assert all(event.is_set() for event in entered)
        # These are the exact executor APIs used by main-bot lead persistence
        # and attribution. They must remain usable while optional SQL is busy.
        assert await asyncio.wait_for(asyncio.to_thread(lambda: "lead persistence"), .5) == "lead persistence"
        assert await asyncio.wait_for(asyncio.get_running_loop().run_in_executor(
            None, lambda: "main statistics"), .5) == "main statistics"
        assert await asyncio.wait_for(run_ingress_db(lambda: "business inbox"), .5) == "business inbox"
    finally:
        release.set()
        await asyncio.gather(*tasks)

    active, peak = 0, 0
    guard = threading.Lock()

    def count_workers():
        nonlocal active, peak
        with guard:
            active += 1
            peak = max(peak, active)
        time.sleep(.02)
        with guard:
            active -= 1

    await asyncio.gather(*(run_db(count_workers) for _ in range(32)))
    assert peak <= 4, peak

    marker = ContextVar("request-marker")
    marker.set("exact update context")
    assert await run_db(marker.get) == "exact update context"
    assert await run_ingress_db(marker.get) == "exact update context"

    # Shutdown/reset must drain already running SQL even after repeated cancel.
    entered_one, release_one = threading.Event(), threading.Event()
    committed = []

    def delayed_commit():
        entered_one.set()
        assert release_one.wait(5)
        committed.append("committed once")

    task = asyncio.create_task(run_db(delayed_commit))
    try:
        for _ in range(200):
            if entered_one.is_set():
                break
            await asyncio.sleep(.01)
        assert entered_one.is_set()
        task.cancel()
        await asyncio.sleep(.02)
        task.cancel()
        await asyncio.sleep(.02)
        assert not task.done(), "Reset may proceed before the SQL commit finishes"
        release_one.set()
        try:
            await task
        except asyncio.CancelledError:
            pass
        else:
            raise AssertionError("Lost cancellation")
        assert committed == ["committed once"]
    finally:
        release_one.set()
        await asyncio.gather(task, return_exceptions=True)
    print("RESOURCE_ISOLATION_OK: main executor available, <=4 optional workers, context and cancellation drain")


if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    try:
        asyncio.run(checks())
    finally:
        fixture.db.engine.dispose()
        fixture.fixture.scratch.cleanup()
