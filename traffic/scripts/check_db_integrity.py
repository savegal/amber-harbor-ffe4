"""Focused regression checks for database integrity safeguards."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import json
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from sqlalchemy import create_engine, func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import sessionmaker

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import db
from db import (
    Base,
    FinancialAdjustment,
    InviteLinkRevocation,
    Offer,
    Payment,
    Setting,
    TrafferLeadNotification,
    TrafferNotifierSubscription,
    Worker,
    WorkerOfferLink,
)
from utils import valid_usdt_address


def _with_test_database(callback) -> None:
    with TemporaryDirectory() as temp_dir:
        test_engine = create_engine(f"sqlite:///{Path(temp_dir) / 'db_integrity.sqlite3'}", future=True)
        TestSession = sessionmaker(bind=test_engine, autoflush=False, autocommit=False, expire_on_commit=False)
        Base.metadata.create_all(test_engine)
        old_engine, old_session, old_ready = db.engine, db.SessionLocal, db._SCHEMA_READY
        try:
            db.engine = test_engine
            db.SessionLocal = TestSession
            db._SCHEMA_READY = False
            callback(TestSession)
        finally:
            db.engine, db.SessionLocal, db._SCHEMA_READY = old_engine, old_session, old_ready
            test_engine.dispose()


def _check_duplicate_cleanup(Session) -> None:
    with Session.begin() as s:
        worker = Worker(tg_id=1001, display_name="Worker", payout_method="TStoredWallet")
        offer = Offer(title="Offer", channel_id=-1001, price_uah=100, description="")
        s.add_all([worker, offer])
        s.flush()
        s.add_all([
            WorkerOfferLink(worker_id=worker.id, offer_id=offer.id, invite_link="https://t.me/+same", link_name="old"),
            WorkerOfferLink(worker_id=worker.id, offer_id=offer.id, invite_link="https://t.me/+same", link_name="new"),
            WorkerOfferLink(worker_id=worker.id, offer_id=offer.id, invite_link="", link_name="incomplete"),
            WorkerOfferLink(worker_id=worker.id, offer_id=offer.id, invite_link="   ", link_name="another-incomplete"),
        ])

    db._cleanup_worker_offer_links_duplicates()
    db._migrate_worker_offer_links_add_unique_invite_link()

    with Session() as s:
        rows = s.scalars(select(WorkerOfferLink).order_by(WorkerOfferLink.id)).all()
        assert len(rows) == 3
        assert {row.link_name for row in rows} == {"new", "incomplete", "another-incomplete"}
        assert db.get_profile(1001)["usdt_trc20"] == "TStoredWallet"


def _check_schema_fails_closed_on_ambiguous_channel(Session) -> None:
    with Session.begin() as s:
        s.add_all([
            Offer(title="First", channel_id=-2001, price_uah=100, description="", is_open=True),
            Offer(title="Second", channel_id=-2001, price_uah=100, description="", is_open=True),
        ])
    try:
        db.ensure_schema()
    except RuntimeError as exc:
        assert "offers_indexes" in str(exc)
    else:
        raise AssertionError("schema setup accepted two open offers in one channel")


def _check_legacy_profile_name_is_removed(_Session) -> None:
    with db.engine.begin() as con:
        con.exec_driver_sql("ALTER TABLE workers ADD COLUMN public_name VARCHAR(128)")
        before = {
            row[1]
            for row in con.exec_driver_sql("PRAGMA table_info(workers)").fetchall()
        }
        assert "public_name" in before

    db._remove_legacy_personal_payment_fields()

    with db.engine.begin() as con:
        after = {
            row[1]
            for row in con.exec_driver_sql("PRAGMA table_info(workers)").fetchall()
        }
    assert "public_name" not in after


def _check_invite_revocation_outbox(Session) -> None:
    with Session.begin() as s:
        queued = InviteLinkRevocation(
            chat_id=-4001,
            invite_link="https://t.me/+durable-cleanup",
            attempts=0,
            last_error="",
        )
        s.add(queued)
    with Session() as s:
        persisted = s.scalar(select(InviteLinkRevocation))
        assert persisted is not None
        assert persisted.chat_id == -4001
        assert persisted.invite_link == "https://t.me/+durable-cleanup"


def _check_trc20_storage_width(_Session) -> None:
    assert Worker.__table__.c.payout_method.type.length >= 34


def _check_multi_network_wallet_storage(Session) -> None:
    trc20 = "T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb"
    bep20 = "0x0000000000000000000000000000000000000001"
    ton = "EQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAM9c"
    raw_ton = "-1:" + ("a" * 64)
    assert valid_usdt_address("trc20", trc20)
    assert valid_usdt_address("bep20", bep20)
    assert valid_usdt_address("ton", ton)
    assert valid_usdt_address("ton", raw_ton)
    assert Payment.__table__.c.usdt_trc20.type.length >= len(raw_ton)
    with Session.begin() as s:
        worker = Worker(tg_id=5111, display_name="Wallet worker")
        s.add(worker)
    db.set_requisites(
        5111,
        usdt_trc20=trc20,
        usdt_bep20=bep20,
        usdt_ton=ton,
        preferred_usdt_network="ton",
    )
    profile = db.get_profile(5111)
    assert profile == {
        "usdt_trc20": trc20,
        "usdt_bep20": bep20,
        "usdt_ton": ton,
        "preferred_usdt_network": "ton",
    }
    with Session.begin() as s:
        worker = s.scalar(select(Worker).where(Worker.tg_id == 5111))
        payment = Payment(
            worker_id=worker.id,
            usdt_trc20="",
            payout_network="trc20",
            wallets_snapshot=json.dumps([
                {"network": "trc20", "address": trc20},
                {"network": "bep20", "address": bep20},
                {"network": "ton", "address": ton},
            ]),
            amount_uah=10_000,
            status="pending",
        )
        s.add(payment)
    with Session() as s:
        saved = s.scalar(select(Payment).where(Payment.worker_id == worker.id))
        assert saved is not None
        assert len(json.loads(saved.wallets_snapshot)) == 3


def _check_legacy_payment_wallet_migration(_Session) -> None:
    """An existing TRC20-only payments table gains a usable wallet snapshot."""
    trc20 = "T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb"
    with db.engine.begin() as connection:
        connection.exec_driver_sql("DROP TABLE payments")
        connection.exec_driver_sql("""
            CREATE TABLE payments (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                worker_id INTEGER NOT NULL,
                usdt_trc20 VARCHAR(64),
                amount_uah BIGINT,
                status VARCHAR(16)
            )
        """)
        connection.exec_driver_sql(
            "INSERT INTO payments(worker_id, usdt_trc20, amount_uah, status) VALUES (?, ?, ?, ?)",
            (1, trc20, 100, "pending"),
        )
    db._migrate_payments_add_wallet_network()
    with db.engine.begin() as connection:
        row = connection.exec_driver_sql(
            "SELECT payout_network, wallets_snapshot FROM payments WHERE id = 1"
        ).fetchone()
        assert row[0] == "trc20"
        assert json.loads(row[1]) == [{"network": "trc20", "address": trc20}]


def _check_wipe_order_respects_foreign_keys() -> None:
    """The production wipe must delete every child before its parent."""
    import app

    order = {name: position for position, name in enumerate(app._WIPE_DATA_TABLES)}
    for table_name in app._WIPE_DATA_TABLES:
        table = Base.metadata.tables.get(table_name)
        if table is None:
            continue
        for foreign_key in table.foreign_keys:
            parent_name = foreign_key.column.table.name
            if parent_name not in order:
                continue
            assert order[table_name] < order[parent_name], (
                f"wipe order deletes parent {parent_name} before child {table_name}"
            )


def _check_atomic_wipe(Session) -> None:
    import app

    with Session.begin() as s:
        worker = Worker(tg_id=5001, display_name="Wipe Worker")
        offer = Offer(title="Wipe Offer", channel_id=-5001, price_uah=100, description="")
        s.add_all([worker, offer])
        s.flush()
        payment = Payment(
            worker_id=worker.id,
            usdt_trc20="T" + ("1" * 33),
            amount_uah=100,
            status="pending",
        )
        s.add(payment)
        s.flush()
        s.add(TrafferNotifierSubscription(
            worker_id=int(worker.id),
            mode="every",
            notifier_chat_id=int(worker.tg_id),
        ))
        s.add(TrafferLeadNotification(
            ingest_event_id=1,
            worker_id=int(worker.id),
            offer_id=int(offer.id),
            recipient_tg_id=int(worker.tg_id),
            delivery_mode="every",
            offer_title=str(offer.title),
            event_at=datetime.now(timezone.utc),
            status="pending",
        ))
        s.add(FinancialAdjustment(
            worker_id=worker.id,
            offer_id=offer.id,
            payment_id=payment.id,
            kind="accounting_correction",
            amount_uah=100,
            note="wipe regression",
        ))
        s.add(Setting(key="wipe_preserved_setting", value="1"))

    assert asyncio.run(app._wipe_all_data()) is True
    with Session() as s:
        for model in (
            FinancialAdjustment,
            Payment,
            TrafferLeadNotification,
            TrafferNotifierSubscription,
            Offer,
            Worker,
        ):
            assert int(s.scalar(select(func.count()).select_from(model)) or 0) == 0
        assert s.scalar(select(Setting.value).where(Setting.key == "wipe_preserved_setting")) == "1"


def _check_legacy_not_null_repairs(_Session) -> None:
    with db.engine.begin() as connection:
        connection.exec_driver_sql("DROP TABLE worker_offer_links")
        connection.exec_driver_sql("""
            CREATE TABLE worker_offer_links (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                worker_id INTEGER,
                offer_id INTEGER,
                invite_link TEXT,
                link_name VARCHAR(128),
                invite_code TEXT DEFAULT '',
                created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(worker_id, offer_id)
            )
        """)
        connection.exec_driver_sql("DROP TABLE lead_attribution_events")
        connection.exec_driver_sql("""
            CREATE TABLE lead_attribution_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_tg_id BIGINT NOT NULL,
                source_channel_id BIGINT NOT NULL,
                previous_offer_id INTEGER,
                previous_worker_id INTEGER,
                previous_invite_link TEXT NOT NULL DEFAULT '',
                new_offer_id INTEGER,
                new_worker_id INTEGER,
                new_invite_link TEXT NOT NULL DEFAULT '',
                attribution_kind VARCHAR(24) NOT NULL DEFAULT 'tracked',
                occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP
            )
        """)
        connection.exec_driver_sql("DROP TABLE profiles")
        connection.exec_driver_sql("""
            CREATE TABLE profiles (
                tg_id BIGINT PRIMARY KEY,
                usdt_trc20 TEXT DEFAULT ''
            )
        """)

    db._migrate_worker_offer_links_remove_unique()
    db._migrate_lead_attribution_events_untracked()
    db._migrate_profiles_table()

    with db.engine.begin() as connection:
        link_columns = {
            str(row[1]): int(row[3] or 0)
            for row in connection.exec_driver_sql(
                "PRAGMA table_info(worker_offer_links)"
            ).fetchall()
        }
        for column_name in (
            "worker_id", "offer_id", "invite_link", "link_name", "invite_code", "created_at"
        ):
            assert link_columns[column_name] == 1

        attribution_columns = {
            str(row[1]): int(row[3] or 0)
            for row in connection.exec_driver_sql(
                "PRAGMA table_info(lead_attribution_events)"
            ).fetchall()
        }
        assert attribution_columns["occurred_at"] == 1
        assert attribution_columns["new_offer_id"] == 0
        assert attribution_columns["new_worker_id"] == 0

        profile_columns = {
            str(row[1]): int(row[3] or 0)
            for row in connection.exec_driver_sql("PRAGMA table_info(profiles)").fetchall()
        }
        assert profile_columns == {
            "tg_id": 1,
            "usdt_trc20": 1,
            "usdt_bep20": 1,
            "usdt_ton": 1,
            "preferred_usdt_network": 1,
        }


class _ScalarResult:
    def __init__(self, value) -> None:
        self.value = value

    def scalar_one_or_none(self):
        return self.value


class _RaceSession:
    def __init__(self, existing_worker: Worker) -> None:
        self.existing_worker = existing_worker
        self.execute_calls = 0
        self.rollback_called = False
        self.commit_calls = 0

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args) -> None:
        return None

    async def execute(self, _query):
        self.execute_calls += 1
        return _ScalarResult(None if self.execute_calls == 1 else self.existing_worker)

    def add(self, _model) -> None:
        return None

    async def commit(self) -> None:
        self.commit_calls += 1
        if self.commit_calls == 1:
            raise IntegrityError("INSERT workers", {}, Exception("unique tg_id"))

    async def rollback(self) -> None:
        self.rollback_called = True

    async def refresh(self, _model) -> None:
        return None


def _check_async_worker_race_recovery() -> None:
    existing = Worker(tg_id=3001, username="worker", display_name="Worker")
    fake_session = _RaceSession(existing)
    original_factory = db.AsyncSessionLocal
    try:
        db.AsyncSessionLocal = lambda: fake_session
        resolved = asyncio.run(db.async_get_or_create_worker(3001, "worker", "Worker"))
    finally:
        db.AsyncSessionLocal = original_factory
    assert resolved is existing
    assert fake_session.rollback_called
    assert fake_session.execute_calls == 2


def main() -> int:
    _with_test_database(_check_duplicate_cleanup)
    _with_test_database(_check_schema_fails_closed_on_ambiguous_channel)
    _with_test_database(_check_legacy_profile_name_is_removed)
    _with_test_database(_check_invite_revocation_outbox)
    _with_test_database(_check_trc20_storage_width)
    _with_test_database(_check_multi_network_wallet_storage)
    _with_test_database(_check_legacy_payment_wallet_migration)
    _check_wipe_order_respects_foreign_keys()
    _with_test_database(_check_atomic_wipe)
    _with_test_database(_check_legacy_not_null_repairs)
    _check_async_worker_race_recovery()
    print("OK: database integrity checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
