"""Share one indexed readiness query across idle consumers of related queues."""

import asyncio
import logging

from sqlalchemy import bindparam, select

from db import session


def due(model, *criteria, at=None):
    deadline = model.available_at if at is None else at
    return select(1).where(*criteria, deadline <= bindparam("poll_time")).exists()


async def signal_due_queues(run_db, checks, *, clock, interval):
    """Only signal workers. Claims, locking and retries stay in each repository."""
    query = select(*checks.values())

    def ready():
        with session() as s:
            return s.execute(query, {"poll_time": clock()}).one()

    while True:
        # Workers drain existing jobs immediately on startup and after each claim.
        await asyncio.sleep(interval)
        try:
            flags = await run_db(ready)
        except Exception:
            logging.exception("Queue readiness check failed, waking all consumers")
            flags = [True] * len(checks)
        for wake, pending in zip(checks, flags, strict=True):
            if pending:
                wake.set()


async def wait_for_work(wake):
    # A bounded fallback rescan also covers a stalled poller or missed signal.
    try:
        await asyncio.wait_for(wake.wait(), timeout=10)
    except TimeoutError:
        pass
    wake.clear()
