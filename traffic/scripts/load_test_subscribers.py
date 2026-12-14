"""Measure allocation on a populated offer in a disposable PostgreSQL database.

Uses RELEASE_POSTGRES_ADMIN_URL, never the application's DATABASE_URL.
This is a database benchmark, not a Telegram/VPS throughput guarantee.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sys
from time import perf_counter
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=50_000)
    parser.add_argument("--output", default="reports/subscriber-capacity.json")
    args = parser.parse_args()
    if args.rows < 2 or not os.environ.get("RELEASE_POSTGRES_ADMIN_URL"):
        raise SystemExit("Requires --rows >= 2 and RELEASE_POSTGRES_ADMIN_URL for a test server")
    import psycopg
    from psycopg import sql
    from sqlalchemy import insert, select
    from sqlalchemy.engine import make_url
    parsed = make_url(os.environ["RELEASE_POSTGRES_ADMIN_URL"]).set(drivername="postgresql")
    if parsed.get_backend_name() != "postgresql":
        raise SystemExit("A PostgreSQL test server is required")
    admin = parsed.render_as_string(hide_password=False)
    name = "adminbot_capacity_" + uuid4().hex[:16]
    with psycopg.connect(admin, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE DATABASE {} TEMPLATE template0 ENCODING 'UTF8'").format(sql.Identifier(name)))
    os.environ.update(DATABASE_URL=parsed.set(database=name).render_as_string(hide_password=False),
                      APP_ENV="production", BOT_TOKEN="123456789:" + "A" * 35,
                      ADMIN_IDS="999", NOTIFIER_BOT_TOKEN="", LEAD_NOTIFIER_BOT_TOKEN="")
    db = None
    try:
        import db
        from membership_service import recalculate_offer_allocations_tx
        db.ensure_schema()
        start = datetime.now(timezone.utc) - timedelta(days=2)
        with db.session() as s:
            worker = db.Worker(tg_id=70001, display_name="capacity", is_approved=True)
            s.add(worker)
            s.flush()
            offer = db.Offer(title="capacity", description="", channel_id=-1007771,
                             price_uah=1000, billing_basis="subscriber", join_mode="direct",
                             start_at=start, is_open=True)
            s.add(offer)
            s.flush()
            wid, oid = worker.id, offer.id
            s.commit()
        with db.engine.begin() as conn:
            for offset in range(0, args.rows, 2500):
                conn.execute(insert(db.SubscriberParticipation), [dict(
                    offer_id=oid, channel_id=-1007771, user_tg_id=i+100000,
                    first_episode_id=i+1, current_episode_id=i+1, latest_event_id=i+1,
                    source_confidence="verified_link", first_worker_id=wid, current_worker_id=wid,
                    current_joined_at=start+timedelta(seconds=i), is_present=True,
                    is_eligible=True, is_billable=True, rate_cents=1000,
                ) for i in range(offset, min(offset+2500, args.rows))])
        measurements = []
        for attempt in range(3):
            started = perf_counter()
            with db.session() as s:
                if attempt == 1:
                    row = s.scalar(select(db.SubscriberParticipation).where(
                        db.SubscriberParticipation.user_tg_id == 100000))
                    row.is_present = False
                    s.flush()
                if attempt == 2:
                    s.add(db.OfferWorkerUnitLimit(worker_id=wid, offer_id=oid,
                                                billing_basis="subscriber", max_units=10))
                    s.flush()
                result = recalculate_offer_allocations_tx(s, oid)
                s.commit()
            expected = (args.rows, args.rows-1, min(10, args.rows-1))[attempt]
            assert result["quantity"] == expected, result
            assert result["gross_cents"] == expected * 1000, result
            measurements.append(dict(scenario=("unchanged", "one_leave", "worker_limit")[attempt],
                                     seconds=round(perf_counter()-started, 3), quantity=expected))
            print(measurements[-1], flush=True)
        output = ROOT / args.output
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(dict(rows=args.rows, measurements=measurements), indent=2), encoding="utf-8")
    finally:
        if db is not None:
            db.engine.dispose()
        with psycopg.connect(admin, autocommit=True) as conn:
            conn.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))


if __name__ == "__main__":
    main()
