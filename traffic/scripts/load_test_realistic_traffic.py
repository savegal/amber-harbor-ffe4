"""Disposable 50k/day reporting scenario with 20 workers and 50 external admins.

This measures database aggregation, not Telegram delivery or event ingestion.
"""

from __future__ import annotations

import argparse
import sys
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from sqlalchemy import create_engine, insert
from sqlalchemy.orm import sessionmaker

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import channel_admin_service
from db import Base, ChannelAdminChannel, ChannelTrafficEvent, Lead, Offer, Worker
from stats_service import build_admin_global_snapshot, build_worker_total_snapshot, get_effective_pricing_by_pair


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--events", type=int, default=50_000)
    args = parser.parse_args()
    event_count = int(args.events)
    if event_count < 100:
        raise SystemExit("--events must be at least 100")
    repeat_count = event_count // 10
    distinct_people = event_count - repeat_count
    start = datetime.now(timezone.utc) - timedelta(days=1)
    channel_id = -100_000_505_050
    with TemporaryDirectory(prefix="realistic-traffic-") as temporary:
        engine = create_engine(f"sqlite:///{Path(temporary) / 'traffic.sqlite3'}", future=True)
        Session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
        Base.metadata.create_all(engine)
        original_session = channel_admin_service.session
        channel_admin_service.session = Session
        try:
            with Session.begin() as s:
                offer = Offer(title="50k traffic", description="", channel_id=channel_id,
                              price_uah=500, billing_basis="join_request",
                              is_open=True, start_at=start)
                workers = [Worker(tg_id=700_000 + i, display_name=f"Worker {i}",
                                  is_approved=True) for i in range(20)]
                s.add_all([offer, *workers, ChannelAdminChannel(
                    channel_id=channel_id, title="Traffic channel", first_seen_at=start,
                )])
                s.flush()
                offer_id = int(offer.id)
                worker_ids = [int(worker.id) for worker in workers]

            insert_start = perf_counter()
            with engine.begin() as connection:
                for offset in range(0, event_count, 2_000):
                    end = min(offset + 2_000, event_count)
                    payload = []
                    for event_index in range(offset, end):
                        repeated = event_index >= distinct_people
                        person_index = event_index - distinct_people if repeated else event_index
                        actor = (person_index + 1) % 70 if repeated else person_index % 70
                        worker = actor < 20
                        payload.append(dict(
                            event_key=f"request:load:{event_index}", event_kind="request",
                            channel_id=channel_id, user_tg_id=10_000_000 + person_index,
                            event_at=start + timedelta(seconds=event_index),
                            received_at=start + timedelta(seconds=event_index),
                            offer_id=offer_id, admission="admitted",
                            source_kind="worker" if worker else "admin",
                            source_id=worker_ids[actor] if worker else 800_000 + actor,
                            invite_code=f"LOAD{actor}", invite_link=f"https://t.me/+LOAD{actor}",
                            link_quality="exact",
                        ))
                    connection.execute(insert(ChannelTrafficEvent), payload)

                expected_by_worker = Counter()
                for offset in range(0, distinct_people, 2_000):
                    payload = []
                    for person_index in range(offset, min(offset + 2_000, distinct_people)):
                        actor = ((person_index + 1) % 70
                                 if person_index < repeat_count else person_index % 70)
                        if actor >= 20:
                            continue
                        worker_id = worker_ids[actor]
                        expected_by_worker[worker_id] += 1
                        event_index = (distinct_people + person_index
                                       if person_index < repeat_count else person_index)
                        payload.append(dict(
                            offer_id=offer_id, worker_id=worker_id,
                            user_tg_id=10_000_000 + person_index,
                            source_channel_id=channel_id,
                            invited_by_link=f"https://t.me/+LOAD{actor}",
                            invited_by_code=f"LOAD{actor}",
                            worker_price_uah=500,
                            created_at=start + timedelta(seconds=event_index),
                        ))
                    if payload:
                        connection.execute(insert(Lead), payload)
            insert_seconds = perf_counter() - insert_start

            report_start = perf_counter()
            report = channel_admin_service.project_report(offer_id)
            report_seconds = perf_counter() - report_start
            assert report["events"] == event_count, report
            assert report["audience"] == distinct_people, report
            assert report["source_crossings"] == repeat_count, report
            assert report["link_crossings"] == repeat_count, report
            assert report["sources_total"] == 70, report
            assert report["unknown_events"] == 0, report

            lists_start = perf_counter()
            project_page = channel_admin_service.projects_page(0)
            channel_page = channel_admin_service.channels_page(0)
            channel_card = channel_admin_service.channel_card(channel_id)
            assert (project_page["rows"][0]["events"],
                    project_page["rows"][0]["audience"]) == (event_count, distinct_people)
            assert channel_page["rows"][0]["active_projects"] == 1
            assert channel_card["admitted_events"] == event_count
            lists_seconds = perf_counter() - lists_start

            stats_start = perf_counter()
            with Session() as s:
                global_snapshot = build_admin_global_snapshot(s)
                pricing = get_effective_pricing_by_pair(s, offer_ids=[offer_id])
                for worker_id in worker_ids:
                    expected = expected_by_worker[worker_id]
                    assert pricing[(worker_id, offer_id)]["leads"] == expected
                    assert pricing[(worker_id, offer_id)]["amount_cents"] == expected * 500
                    worker_snapshot = build_worker_total_snapshot(s, worker_id)
                    assert worker_snapshot["lead_count"] == expected
                assert global_snapshot["raw_leads"] == sum(expected_by_worker.values())
                assert global_snapshot["calculated_leads"] == sum(expected_by_worker.values())
            stats_seconds = perf_counter() - stats_start

            print(f"events={event_count} unique_people={distinct_people} overlaps={repeat_count}")
            print(f"workers=20 external_admins=50 attributed_leads={sum(expected_by_worker.values())}")
            print(f"bulk_insert={insert_seconds:.3f}s channel_admin_report={report_seconds:.3f}s")
            print(f"project_and_channel_lists={lists_seconds:.3f}s")
            print(f"global_and_20_worker_stats={stats_seconds:.3f}s")
            print("OK: report audience, intersections, 20 worker totals and pricing match the model")
        finally:
            channel_admin_service.session = original_session
            engine.dispose()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
