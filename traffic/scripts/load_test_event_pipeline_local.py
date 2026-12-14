"""Time real per-event inbox and lead projection on a disposable local DB.

No Telegram calls occur. This cannot replace a PostgreSQL/VPS benchmark.
"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter

from sqlalchemy import create_engine, func, insert, select
from sqlalchemy.orm import sessionmaker

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import app
import audience_collection
import db
from db import (AudienceAccount, AudienceCaptureInbox, AudienceCollectionConfig,
                Base, ChannelTrafficEvent, Lead, LeadIngestEvent, Offer, Worker, WorkerOfferLink)


def percentile(values: list[float], proportion: float) -> float:
    ordered = sorted(values)
    return ordered[min(int((len(ordered) - 1) * proportion), len(ordered) - 1)]


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--events", type=int, default=300)
    parser.add_argument("--backlog", type=int, default=0)
    parser.add_argument("--capture", action="store_true")
    args = parser.parse_args()
    total = int(args.events)
    if total < 1:
        raise SystemExit("--events must be positive")
    with TemporaryDirectory(prefix="event-pipeline-") as temporary:
        engine = create_engine(f"sqlite:///{Path(temporary) / 'events.sqlite3'}", future=True)
        Session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
        Base.metadata.create_all(engine)
        old_session, old_db_session = app.session, db.session
        old_audience_session = audience_collection.session
        app.session = Session
        db.session = Session
        audience_collection.session = Session
        try:
            channel_id = -100_000_303_030
            start = datetime.now(timezone.utc) - timedelta(hours=1)
            with Session.begin() as s:
                offer = Offer(title="Event pipeline", description="", channel_id=channel_id,
                              price_uah=500, is_open=True, start_at=start)
                workers = [Worker(tg_id=710_000 + i, display_name=f"Worker {i}",
                                  is_approved=True) for i in range(20)]
                s.add_all([offer, *workers])
                if args.capture:
                    s.add(AudienceCollectionConfig(
                        id=1, mode="all", last_active_mode="all",
                        enabled_since=start, changed_at=start,
                    ))
                s.flush()
                offer_id = int(offer.id)
                for i, worker in enumerate(workers):
                    s.add(WorkerOfferLink(
                        worker_id=int(worker.id), offer_id=offer_id,
                        invite_link=f"https://t.me/+PIPE{i}", invite_code=f"PIPE{i}",
                        link_name=f"Worker {i}",
                    ))

            enqueue_times: list[float] = []
            project_times: list[float] = []
            for index in range(total):
                actor = index % 70
                link = f"https://t.me/+PIPE{actor}" if actor < 20 else f"https://t.me/+ADMIN{actor}"
                code = f"PIPE{actor}" if actor < 20 else f"ADMIN{actor}"
                metadata = {"creator_tg_id": 810_000 + actor,
                            "creator_is_bot": False} if actor >= 20 else None
                user_id = 11_000_000 + index
                event_at = start + timedelta(seconds=index)
                began = perf_counter()
                event_id, created = app._enqueue_lead_ingest_once_sync(
                    channel_id, link, code, user_id, event_at, "ru",
                    100_000 + index, metadata,
                    username=f"visitor{index}", is_premium=bool(index % 5 == 0),
                    user_chat_id=user_id,
                )
                enqueue_times.append(perf_counter() - began)
                assert created
                began = perf_counter()
                claimed = app._claim_lead_ingest_batch_sync(1)
                assert len(claimed) == 1 and claimed[0]["id"] == event_id
                result = app._process_lead_sync(
                    channel_id, link, code, user_id, event_at, "ru",
                    raise_on_failure=True,
                )
                app._complete_lead_ingest_sync(event_id, result[0])
                project_times.append(perf_counter() - began)

            expected_tracked = sum(index % 70 < 20 for index in range(total))
            with Session() as s:
                assert int(s.scalar(select(func.count(Lead.id))) or 0) == expected_tracked
                assert int(s.scalar(select(func.count(LeadIngestEvent.id)).where(
                    LeadIngestEvent.status == "done")) or 0) == total
                assert int(s.scalar(select(func.count(ChannelTrafficEvent.id)).where(
                    ChannelTrafficEvent.offer_id == offer_id)) or 0) == total
                if args.capture:
                    assert int(s.scalar(select(func.count(AudienceCaptureInbox.id))) or 0) == total
            if args.capture:
                began = perf_counter()
                drained = audience_collection.drain_capture_batch(total)
                drain_seconds = perf_counter() - began
                assert drained == total
                with Session() as s:
                    assert int(s.scalar(select(func.count(AudienceAccount.user_tg_id))) or 0) == total
                print(f"audience_capture_drain={drain_seconds:.3f}s rows={drained}")
            if args.backlog:
                backlog_size = int(args.backlog)
                with engine.begin() as connection:
                    for offset in range(0, backlog_size, 2_000):
                        connection.execute(insert(LeadIngestEvent), [dict(
                            ingest_key=f"backlog:{index}", source_channel_id=channel_id,
                            user_tg_id=20_000_000 + index, invite_link="https://t.me/+PIPE0",
                            invite_code="PIPE0", event_at=start + timedelta(seconds=index),
                            status="pending", attempts=0,
                        ) for index in range(offset, min(offset + 2_000, backlog_size))])
                began = perf_counter()
                claimed = app._claim_lead_ingest_batch_sync(2)
                claim_seconds = perf_counter() - began
                assert len(claimed) == 2
                print(f"backlog={backlog_size} claim_two={claim_seconds:.4f}s")
            print(f"events={total} tracked={expected_tracked} external={total - expected_tracked}")
            print(f"enqueue_p50={median(enqueue_times):.4f}s p95={percentile(enqueue_times, .95):.4f}s")
            print(f"project_p50={median(project_times):.4f}s p95={percentile(project_times, .95):.4f}s")
            print(f"serial_total={sum(enqueue_times) + sum(project_times):.3f}s")
            print("OK: durable inbox, source report and lead totals match")
        finally:
            app.session, db.session = old_session, old_db_session
            audience_collection.session = old_audience_session
            engine.dispose()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
