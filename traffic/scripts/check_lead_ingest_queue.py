"""Regression checks for the durable Telegram join-request inbox."""

from __future__ import annotations

import asyncio
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from concurrent.futures import ThreadPoolExecutor
import sqlite3
from unittest.mock import patch
from sqlalchemy import create_engine, event, select, update
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import sessionmaker

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app
from config import CFG
from db import Base, LeadIngestEvent, Setting
from scripts import healthcheck as healthcheck_module


def main() -> int:
    with TemporaryDirectory() as temp_dir:
        engine = create_engine(
            f"sqlite:///{Path(temp_dir) / 'lead_inbox.sqlite3'}",
            future=True,
        )
        Session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
        Base.metadata.create_all(engine)
        original_session = app.session
        app.session = lambda: Session()
        try:
            base_time = datetime(2026, 8, 25, 10, 0, tzinfo=timezone.utc)
            channel_id = -100_000_000_001

            first_id, first_created = app._enqueue_lead_ingest_once_sync(
                channel_id, "https://t.me/+A", "A", 101, base_time, "ru-RU"
            )
            duplicate_id, duplicate_created = app._enqueue_lead_ingest_once_sync(
                channel_id, "https://t.me/+A", "A", 101, base_time, "ru-RU"
            )
            assert first_created is True
            assert duplicate_created is False
            assert duplicate_id == first_id

            second_id, _ = app._enqueue_lead_ingest_once_sync(
                channel_id, "https://t.me/+B", "B", 101, base_time + timedelta(seconds=1)
            )
            third_id, _ = app._enqueue_lead_ingest_once_sync(
                channel_id, "https://t.me/+C", "C", 101, base_time + timedelta(seconds=2)
            )
            other_id, _ = app._enqueue_lead_ingest_once_sync(
                channel_id, "https://t.me/+D", "D", 202, base_time
            )

            original_drain_seconds = CFG.LEAD_INGEST_DRAIN_SECONDS
            try:
                CFG.LEAD_INGEST_DRAIN_SECONDS = 0.01
                drained, remaining = asyncio.run(
                    app._drain_lead_ingest_before_offer_change(channel_id)
                )
                assert drained is False and remaining == 4
            finally:
                CFG.LEAD_INGEST_DRAIN_SECONDS = original_drain_seconds

            claimed = app._claim_lead_ingest_batch_sync(20)
            claimed_ids = {int(item["id"]) for item in claimed}
            # Different users can run in parallel, but one user's attribution
            # is always applied in durable delivery order.
            assert claimed_ids == {first_id, other_id}, claimed_ids
            app._complete_lead_ingest_sync(first_id)
            app._complete_lead_ingest_sync(other_id)

            claimed = app._claim_lead_ingest_batch_sync(20)
            assert [int(item["id"]) for item in claimed] == [second_id]
            app._retry_lead_ingest_sync(second_id, 0, "temporary")
            assert app._claim_lead_ingest_batch_sync(20) == []

            with Session.begin() as s:
                s.execute(
                    update(LeadIngestEvent)
                    .where(LeadIngestEvent.id == second_id)
                    .values(next_attempt_at=base_time - timedelta(seconds=1))
                )
            claimed = app._claim_lead_ingest_batch_sync(20)
            assert [int(item["id"]) for item in claimed] == [second_id]

            recovered = app._reset_interrupted_lead_ingest_sync()
            assert recovered == 1
            claimed = app._claim_lead_ingest_batch_sync(20)
            assert [int(item["id"]) for item in claimed] == [second_id]
            app._complete_lead_ingest_sync(second_id)

            claimed = app._claim_lead_ingest_batch_sync(20)
            assert [int(item["id"]) for item in claimed] == [third_id]
            app._complete_lead_ingest_sync(third_id)
            assert app._unfinished_lead_ingest_for_channel_sync(channel_id) == 0

            poison_id, _ = app._enqueue_lead_ingest_once_sync(
                channel_id, "https://t.me/+POISON", "POISON", 404, base_time + timedelta(seconds=3)
            )
            follower_id, _ = app._enqueue_lead_ingest_once_sync(
                channel_id, "https://t.me/+FOLLOW", "FOLLOW", 404, base_time + timedelta(seconds=4)
            )
            poison_claim = app._claim_lead_ingest_batch_sync(20)
            assert [int(item["id"]) for item in poison_claim] == [poison_id]
            terminal = app._retry_lead_ingest_sync(
                poison_id,
                int(CFG.LEAD_INGEST_MAX_ATTEMPTS) - 1,
                "permanent malformed payload",
            )
            assert terminal is True
            # A quarantined row remains auditable but no longer starves the
            # next application from the same Telegram user/channel pair.
            follower_claim = app._claim_lead_ingest_batch_sync(20)
            assert [int(item["id"]) for item in follower_claim] == [follower_id]
            app._complete_lead_ingest_sync(follower_id)
            with Session() as s:
                poison = s.get(LeadIngestEvent, poison_id)
                assert poison is not None
                assert poison.status == "failed"
                assert poison.attempts == int(CFG.LEAD_INGEST_MAX_ATTEMPTS)
                assert poison.next_attempt_at is None
                assert poison.processed_at is not None
            assert app._unfinished_lead_ingest_for_channel_sync(channel_id) == 0

            with Session() as s:
                rows = s.scalars(select(LeadIngestEvent).order_by(LeadIngestEvent.id)).all()
                assert len(rows) == 6
                assert [row.status for row in rows].count("done") == 5
                assert [row.status for row in rows].count("failed") == 1
                assert rows[0].language_code == "ru-ru"
                assert rows[1].attempts == 1

            # Terminal diagnostic history is not runnable and must neither
            # block stopping an offer nor make Docker restart a healthy bot.
            with Session.begin() as s:
                s.add(LeadIngestEvent(
                    ingest_key="terminal-failed-history",
                    source_channel_id=channel_id,
                    user_tg_id=303,
                    invite_link="",
                    invite_code="",
                    language_code="uk",
                    event_at=base_time,
                    status="failed",
                    attempts=8,
                    last_error="exhausted legacy delivery",
                    created_at=base_time,
                ))
                s.add(Setting(key="prices_in_cents", value="1"))
            assert app._unfinished_lead_ingest_for_channel_sync(channel_id) == 0

            original_health_engine = healthcheck_module.engine
            original_heartbeat_path = healthcheck_module.RUNTIME_HEARTBEAT_PATH
            try:
                healthcheck_module.engine = engine
                heartbeat_path = Path(temp_dir) / "bot.heartbeat"
                app._write_runtime_heartbeat_sync(heartbeat_path)
                healthcheck_module.RUNTIME_HEARTBEAT_PATH = heartbeat_path
                assert healthcheck_module.main() == 0
            finally:
                healthcheck_module.engine = original_health_engine
                healthcheck_module.RUNTIME_HEARTBEAT_PATH = original_heartbeat_path

            # Concurrent SQLite WAL threads must serialize cleanly without
            # SHARED -> RESERVED snapshot deadlocks, and lock errors inside
            # finalize_request_tx must trigger a clean rollback + retry.
            wal_engine = create_engine(
                f"sqlite:///{Path(temp_dir) / 'lead_inbox_wal.sqlite3'}",
                connect_args={"timeout": 30.0, "check_same_thread": False},
                future=True,
            )

            @event.listens_for(wal_engine, "connect")
            def _wal_pragmas(dbapi_conn, _record):
                cur = dbapi_conn.cursor()
                cur.execute("PRAGMA journal_mode=WAL")
                cur.execute("PRAGMA synchronous=FULL")
                cur.execute("PRAGMA busy_timeout=30000")
                cur.close()

            WalSession = sessionmaker(bind=wal_engine, autoflush=False, expire_on_commit=False)
            Base.metadata.create_all(wal_engine)
            app.session = lambda: WalSession()
            try:
                def _ingest_and_complete(idx: int) -> None:
                    ev_id, created = app._enqueue_lead_ingest_once_sync(
                        channel_id, f"https://t.me/+W{idx}", f"W{idx}", 1000 + idx,
                        base_time + timedelta(seconds=idx), "ru",
                    )
                    assert created is True
                    with WalSession() as ws:
                        row = ws.get(LeadIngestEvent, ev_id)
                        row.status = "processing"
                        ws.commit()
                    app._complete_lead_ingest_sync(ev_id)

                with ThreadPoolExecutor(max_workers=4) as pool:
                    futures = [pool.submit(_ingest_and_complete, idx) for idx in range(12)]
                    for fut in futures:
                        fut.result()

                flaky_id, _ = app._enqueue_lead_ingest_once_sync(
                    channel_id, "https://t.me/+FLAKY", "FLAKY", 2001, base_time + timedelta(seconds=30), "ru"
                )
                with WalSession() as ws:
                    ws.get(LeadIngestEvent, flaky_id).status = "processing"
                    ws.commit()

                real_finalize = app._channel_admins.finalize_request_tx
                attempts = {"count": 0}

                def _flaky_finalize(s, ev_id, offer_id=None):
                    attempts["count"] += 1
                    if attempts["count"] == 1:
                        raise OperationalError(
                            "UPDATE channel_traffic_events", {},
                            sqlite3.OperationalError("database is locked"),
                        )
                    return real_finalize(s, ev_id, offer_id)

                with patch.object(app._channel_admins, "finalize_request_tx", side_effect=_flaky_finalize):
                    app._complete_lead_ingest_sync(flaky_id)
                assert attempts["count"] == 2
                with WalSession() as ws:
                    assert ws.get(LeadIngestEvent, flaky_id).status == "done"

                import db
                import hub_forward_store as receipts

                with WalSession.begin() as ws:
                    ws.add(db.HubPrivateUpdate(bot_id=1, update_id=2, chat_id=3,
                                               status="running", payload="encrypted"))
                begin_write = receipts.begin_sqlite_immediate
                begin_attempts = 0

                def begin_with_temporary_lock(s):
                    nonlocal begin_attempts
                    begin_attempts += 1
                    if begin_attempts == 1:
                        raise OperationalError(
                            "BEGIN IMMEDIATE", {}, sqlite3.OperationalError("database is locked"),
                        )
                    begin_write(s)

                with (
                    patch.object(receipts, "session", WalSession),
                    patch.object(receipts, "begin_sqlite_immediate", side_effect=begin_with_temporary_lock),
                ):
                    receipts.finish_private_update(1, 2)
                    assert begin_attempts == 2
                with WalSession() as ws:
                    receipt = ws.get(db.HubPrivateUpdate, (1, 2))
                    assert receipt.status == "done" and receipt.payload is None
            finally:
                wal_engine.dispose()
        finally:
            app.session = original_session
            engine.dispose()

    print("OK: durable lead-ingest queue checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
