"""Check PostgreSQL-safe ordering of pending offer stop notifications."""

from __future__ import annotations

import asyncio
import re
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from sqlalchemy import create_engine
from sqlalchemy.dialects import postgresql
from sqlalchemy.orm import Session as OrmSession, sessionmaker

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app
from db import Base, Offer, OfferWorkerFinal, Worker


def main() -> int:
    observed_queries = []

    class TrackedSession(OrmSession):
        def scalars(self, statement, *args, **kwargs):
            if statement.is_select and statement._distinct:
                observed_queries.append(statement)
            return super().scalars(statement, *args, **kwargs)

    with TemporaryDirectory() as temp_dir:
        engine = create_engine(f"sqlite:///{Path(temp_dir) / 'recovery.sqlite3'}")
        Session = sessionmaker(bind=engine, class_=TrackedSession, expire_on_commit=False)
        Base.metadata.create_all(engine)
        now = datetime.now(timezone.utc).replace(microsecond=0)

        with Session.begin() as s:
            workers = [
                Worker(tg_id=1001, display_name="First", is_approved=True),
                Worker(tg_id=1002, display_name="Second", is_approved=True),
            ]
            offers = [
                Offer(
                    title=f"Closed {index}",
                    channel_id=-1000 - index,
                    price_uah=100,
                    description="",
                    is_open=False,
                    auto_start_queued=False,
                    stop_reason="manual",
                    stop_at=now - timedelta(days=2 - index),
                )
                for index in range(2)
            ]
            s.add_all(workers + offers)
            s.flush()
            s.add_all(
                [
                    OfferWorkerFinal(offer_id=offers[0].id, worker_id=workers[0].id),
                    OfferWorkerFinal(offer_id=offers[0].id, worker_id=workers[1].id),
                    OfferWorkerFinal(offer_id=offers[1].id, worker_id=workers[0].id),
                ]
            )
            expected_ids = [offers[0].id, offers[1].id]

        queued_ids: list[int] = []
        original_session = app.session
        original_queue = app._queue_auto_stop_worker_notifications
        try:
            app.session = lambda: Session()

            async def record_queue(offer_id: int) -> None:
                queued_ids.append(offer_id)

            app._queue_auto_stop_worker_notifications = record_queue
            asyncio.run(app._queue_pending_auto_stop_worker_notifications())
        finally:
            app.session = original_session
            app._queue_auto_stop_worker_notifications = original_queue
            engine.dispose()

        assert queued_ids == expected_ids, queued_ids
        assert len(observed_queries) == 1
        postgres_sql = str(observed_queries[0].compile(dialect=postgresql.dialect()))
        assert re.search(
            r"SELECT DISTINCT offers\.id, offers\.stop_at\s+FROM",
            postgres_sql,
        ), postgres_sql

    print("OK: PostgreSQL auto-stop recovery query and ordering")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
