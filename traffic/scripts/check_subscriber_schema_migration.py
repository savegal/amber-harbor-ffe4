"""SQLite migration/idempotence and billing-contract guard regression."""

from __future__ import annotations

import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

from sqlalchemy import inspect, select, text
from sqlalchemy.exc import IntegrityError


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def run() -> None:
    with TemporaryDirectory() as tmp:
        database_path = (Path(tmp) / "subscriber-migration.sqlite3").as_posix()
        os.environ["DATABASE_URL"] = f"sqlite:///{database_path}"
        os.environ["APP_ENV"] = "development"

        import db

        db.ensure_schema()
        # Reproduce an existing installation without the new idempotency hash.
        with db.engine.begin() as conn:
            conn.execute(text("ALTER TABLE subscriber_count_corrections DROP COLUMN request_hash"))
        db._SCHEMA_READY = False
        db.ensure_schema()
        assert "request_hash" in {
            c["name"] for c in inspect(db.engine).get_columns("subscriber_count_corrections")
        }
        with db.session() as s:
            legacy_rate_worker = db.Worker(
                tg_id=881000,
                username="legacy_rate",
                display_name="Legacy rate",
                is_approved=True,
            )
            s.add(legacy_rate_worker)
            s.flush()
            legacy_rate_worker_id = int(legacy_rate_worker.id)
            s.add(db.WorkerUnitRate(
                worker_id=legacy_rate_worker_id,
                billing_basis="subscriber",
                rate_cents=1234,
                revision=3,
            ))
            s.commit()
        db._SCHEMA_READY = False
        db.ensure_schema()

        with db.session() as s:
            rate_history = s.scalar(select(db.WorkerUnitRateHistory).where(
                db.WorkerUnitRateHistory.worker_id == legacy_rate_worker_id,
                db.WorkerUnitRateHistory.billing_basis == "subscriber",
            ))
            assert rate_history is not None
            assert rate_history.rate_cents == 1234 and rate_history.revision == 3

        with db.session() as s:
            worker = db.Worker(
                tg_id=881001,
                username="schema_guard",
                display_name="Schema guard",
                is_approved=True,
            )
            offer = db.Offer(
                title="Immutable subscriber",
                channel_id=-100881001,
                description="",
                price_uah=1000,
                billing_basis="subscriber",
                join_mode="direct",
                finalization_status="open",
                is_open=True,
            )
            s.add_all((worker, offer))
            s.flush()
            s.add(db.WorkerOfferLink(
                worker_id=int(worker.id),
                offer_id=int(offer.id),
                invite_link="https://t.me/+schemaGuard",
                invite_code="schemaGuard",
                link_name="Guard",
                expected_join_mode="direct",
                observed_join_mode="direct",
                mode_mismatch=False,
            ))
            s.commit()
            offer_id = int(offer.id)

        with db.session() as s:
            offer = s.get(db.Offer, offer_id)
            offer.billing_basis = "join_request"
            offer.join_mode = "approval_required"
            try:
                s.commit()
            except IntegrityError:
                s.rollback()
            else:
                raise AssertionError("live offer billing contract was changed")

        with db.session() as s:
            offer = s.scalar(select(db.Offer).where(db.Offer.id == offer_id))
            assert offer.billing_basis == "subscriber"
            assert offer.join_mode == "direct"

        db.engine.dispose()

    print("subscriber schema migration and guards: OK")


if __name__ == "__main__":
    run()
