
from __future__ import annotations
from datetime import datetime, timezone
from typing import Optional

from sqlalchemy import false, select, func

from sqlalchemy import create_engine, Integer, String, Text, DateTime, Boolean, ForeignKey, BigInteger, UniqueConstraint, Index, CheckConstraint
from sqlalchemy import Column

from sqlalchemy.orm import DeclarativeBase, mapped_column, Mapped, relationship, sessionmaker
 
from sqlalchemy import event, inspect, text as _sql_text
from sqlalchemy.exc import IntegrityError, OperationalError

# Async SQLAlchemy imports
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession, async_sessionmaker
import asyncio
import time
import threading
import logging

from config import CFG


OFFER_LIFECYCLE_DB_LOCK = threading.RLock()


def _sync_database_url(raw_url: str) -> str:
    """Select an installed, modern PostgreSQL driver while retaining SQLite."""
    value = str(raw_url or "").strip()
    if value.startswith("postgres://"):
        return "postgresql+psycopg://" + value[len("postgres://"):]
    if value.startswith("postgresql://"):
        return "postgresql+psycopg://" + value[len("postgresql://"):]
    return value


SYNC_DATABASE_URL = _sync_database_url(CFG.DATABASE_URL)

# Sync engine (for migrations and legacy code)
# ÐÐ°ÑÑ‚Ñ€Ð¾Ð¹ÐºÐ¸ Ð´Ð»Ñ SQLite: timeout Ð´Ð»Ñ Ð¾Ð±Ñ€Ð°Ð±Ð¾Ñ‚ÐºÐ¸ Ð±Ð»Ð¾ÐºÐ¸Ñ€Ð¾Ð²Ð¾Ðº, WAL mode Ð´Ð»Ñ Ð»ÑƒÑ‡ÑˆÐµÐ¹ concurrent Ñ€Ð°Ð±Ð¾Ñ‚Ñ‹
# connect_args Ð´Ð»Ñ SQLite:
# - timeout: Ð²Ñ€ÐµÐ¼Ñ Ð¾Ð¶Ð¸Ð´Ð°Ð½Ð¸Ñ Ñ€Ð°Ð·Ð±Ð»Ð¾ÐºÐ¸Ñ€Ð¾Ð²ÐºÐ¸ Ð‘Ð” (Ð² ÑÐµÐºÑƒÐ½Ð´Ð°Ñ…)
# - check_same_thread: False Ð´Ð»Ñ Ñ€Ð°Ð±Ð¾Ñ‚Ñ‹ Ð² Ñ€Ð°Ð·Ð½Ñ‹Ñ… Ð¿Ð¾Ñ‚Ð¾ÐºÐ°Ñ…
connect_args = {}
is_sqlite_database = SYNC_DATABASE_URL.lower().startswith("sqlite")
if is_sqlite_database:
    connect_args = {
        "timeout": 30.0,  # 30 ÑÐµÐºÑƒÐ½Ð´ Ð¾Ð¶Ð¸Ð´Ð°Ð½Ð¸Ñ Ñ€Ð°Ð·Ð±Ð»Ð¾ÐºÐ¸Ñ€Ð¾Ð²ÐºÐ¸
        "check_same_thread": False,  # Ð Ð°Ð·Ñ€ÐµÑˆÐ¸Ñ‚ÑŒ Ð¸ÑÐ¿Ð¾Ð»ÑŒÐ·Ð¾Ð²Ð°Ð½Ð¸Ðµ Ð² Ñ€Ð°Ð·Ð½Ñ‹Ñ… Ð¿Ð¾Ñ‚Ð¾ÐºÐ°Ñ…
    }
    # Ð’ÐºÐ»ÑŽÑ‡Ð°ÐµÐ¼ WAL mode Ð´Ð»Ñ Ð»ÑƒÑ‡ÑˆÐµÐ¹ Ñ€Ð°Ð±Ð¾Ñ‚Ñ‹ Ñ concurrent access
    # Ð­Ñ‚Ð¾ Ð´ÐµÐ»Ð°ÐµÑ‚ÑÑ Ñ‡ÐµÑ€ÐµÐ· event listener Ð¿Ð¾ÑÐ»Ðµ ÑÐ¾Ð·Ð´Ð°Ð½Ð¸Ñ engine

engine_kwargs = {
    "echo": False,
    "future": True,
    "connect_args": connect_args,
    # SQLite connections do not need a network liveness ping on every checkout.
    "pool_pre_ping": not is_sqlite_database,
}
if not is_sqlite_database:
    engine_kwargs.update({
        "pool_size": int(CFG.DB_POOL_SIZE),
        "max_overflow": int(CFG.DB_MAX_OVERFLOW),
        "pool_timeout": int(CFG.DB_POOL_TIMEOUT_SECONDS),
        "pool_recycle": 1800,
    })

engine = create_engine(SYNC_DATABASE_URL, **engine_kwargs)

# Ð’ÐºÐ»ÑŽÑ‡Ð°ÐµÐ¼ WAL mode Ð´Ð»Ñ SQLite (ÐµÑÐ»Ð¸ Ð¸ÑÐ¿Ð¾Ð»ÑŒÐ·ÑƒÐµÑ‚ÑÑ SQLite)
if is_sqlite_database:
    @event.listens_for(engine, "connect")
    def set_sqlite_pragma(dbapi_conn, connection_record):
        """Ð’ÐºÐ»ÑŽÑ‡Ð°ÐµÑ‚ WAL mode Ð´Ð»Ñ SQLite Ð¿Ñ€Ð¸ Ð¿Ð¾Ð´ÐºÐ»ÑŽÑ‡ÐµÐ½Ð¸Ð¸.
        WAL (Write-Ahead Logging) Ð¿Ð¾Ð·Ð²Ð¾Ð»ÑÐµÑ‚ Ð»ÑƒÑ‡ÑˆÐµ Ñ€Ð°Ð±Ð¾Ñ‚Ð°Ñ‚ÑŒ Ñ concurrent access."""
        cursor = dbapi_conn.cursor()
        try:
            cursor.execute("PRAGMA foreign_keys=ON")
            cursor.execute("PRAGMA journal_mode=WAL")
            # FULL protects committed lead/payment data even on abrupt VPS
            # power loss. High-volume production must use PostgreSQL instead.
            cursor.execute("PRAGMA synchronous=FULL")
            cursor.execute("PRAGMA busy_timeout=30000")  # 30 ÑÐµÐºÑƒÐ½Ð´ Ð² Ð¼Ð¸Ð»Ð»Ð¸ÑÐµÐºÑƒÐ½Ð´Ð°Ñ…
            cursor.execute("PRAGMA wal_autocheckpoint=1000")
        except Exception:
            pass  # Ð˜Ð³Ð½Ð¾Ñ€Ð¸Ñ€ÑƒÐµÐ¼ Ð¾ÑˆÐ¸Ð±ÐºÐ¸ Ð¿Ñ€Ð¸ ÑƒÑÑ‚Ð°Ð½Ð¾Ð²ÐºÐµ PRAGMA
        finally:
            cursor.close()

SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False, expire_on_commit=False)

# One-time schema/migration guard (prevents expensive ensure_schema runs in hot paths)
_SCHEMA_READY = False
_SCHEMA_LOCK = threading.Lock()
_DISTRIBUTED_RUNTIME_LOCK_CONNECTION = None
_DISTRIBUTED_RUNTIME_LOCK_GUARD = threading.Lock()
_DISTRIBUTED_RUNTIME_LOCK_KEYS = (20260825, 100001)


def acquire_distributed_runtime_lock() -> bool:
    """Hold one PostgreSQL advisory lock for the lifetime of this bot."""
    global _DISTRIBUTED_RUNTIME_LOCK_CONNECTION
    if is_sqlite_database:
        return True
    with _DISTRIBUTED_RUNTIME_LOCK_GUARD:
        if _DISTRIBUTED_RUNTIME_LOCK_CONNECTION is not None:
            if verify_distributed_runtime_lock():
                return True
            try:
                _DISTRIBUTED_RUNTIME_LOCK_CONNECTION.close()
            except Exception:
                pass
            _DISTRIBUTED_RUNTIME_LOCK_CONNECTION = None

        connection = engine.connect()
        try:
            acquired = bool(connection.scalar(_sql_text(
                "SELECT pg_try_advisory_lock(:key1, :key2)"
            ), {"key1": _DISTRIBUTED_RUNTIME_LOCK_KEYS[0], "key2": _DISTRIBUTED_RUNTIME_LOCK_KEYS[1]}))
            if not acquired:
                connection.close()
                return False
            # pg_try_advisory_lock() is session-scoped, so committing does not
            # release it. End SQLAlchemy's implicit transaction to keep the
            # lifetime connection out of `idle in transaction` and safe from
            # idle_in_transaction_session_timeout policies.
            connection.commit()
            _DISTRIBUTED_RUNTIME_LOCK_CONNECTION = connection
            return True
        except Exception:
            connection.close()
            raise


def verify_distributed_runtime_lock() -> bool:
    """Prove that the lifetime PostgreSQL session still owns our advisory lock.

    A network reconnect creates a new PostgreSQL session and silently loses a
    session advisory lock.  Querying ``pg_locks`` on the retained connection
    detects that condition without re-acquiring (and recursively incrementing)
    the lock count.
    """
    global _DISTRIBUTED_RUNTIME_LOCK_CONNECTION
    if is_sqlite_database:
        return True
    connection = _DISTRIBUTED_RUNTIME_LOCK_CONNECTION
    if connection is None or bool(getattr(connection, "closed", False)):
        _DISTRIBUTED_RUNTIME_LOCK_CONNECTION = None
        return False
    try:
        held = bool(connection.scalar(
            _sql_text(
                """
                SELECT EXISTS (
                    SELECT 1
                    FROM pg_locks
                    WHERE locktype = 'advisory'
                      AND pid = pg_backend_pid()
                      AND classid = CAST(:key1 AS bigint)::oid
                      AND objid = CAST(:key2 AS bigint)::oid
                      AND objsubid = 2
                      AND granted
                )
                """
            ),
            {"key1": _DISTRIBUTED_RUNTIME_LOCK_KEYS[0], "key2": _DISTRIBUTED_RUNTIME_LOCK_KEYS[1]},
        ))
        connection.commit()
        return held
    except Exception:
        try:
            connection.rollback()
        except Exception:
            pass
        try:
            connection.close()
        except Exception:
            pass
        _DISTRIBUTED_RUNTIME_LOCK_CONNECTION = None
        logging.exception("PostgreSQL runtime-lock health check failed")
        return False


def release_distributed_runtime_lock() -> None:
    global _DISTRIBUTED_RUNTIME_LOCK_CONNECTION
    with _DISTRIBUTED_RUNTIME_LOCK_GUARD:
        connection = _DISTRIBUTED_RUNTIME_LOCK_CONNECTION
        _DISTRIBUTED_RUNTIME_LOCK_CONNECTION = None
        if connection is None:
            return
        try:
            connection.execute(
                _sql_text("SELECT pg_advisory_unlock(:key1, :key2)"),
                {"key1": _DISTRIBUTED_RUNTIME_LOCK_KEYS[0], "key2": _DISTRIBUTED_RUNTIME_LOCK_KEYS[1]},
            )
            connection.commit()
        except Exception:
            logging.exception("Could not explicitly release PostgreSQL runtime-lock")
        finally:
            connection.close()

# Async engine (for async operations)
# The psycopg SQLAlchemy dialect automatically selects its async
# implementation under create_async_engine; SQLite needs the aiosqlite
# dialect explicitly.
async_db_url = (
    SYNC_DATABASE_URL.replace("sqlite:///", "sqlite+aiosqlite:///")
    if is_sqlite_database
    else SYNC_DATABASE_URL
)
async_engine_kwargs = {"echo": False, "future": True, "pool_pre_ping": not is_sqlite_database}
if not is_sqlite_database:
    async_engine_kwargs.update({
        "pool_size": int(CFG.DB_POOL_SIZE),
        "max_overflow": int(CFG.DB_MAX_OVERFLOW),
        "pool_timeout": int(CFG.DB_POOL_TIMEOUT_SECONDS),
        "pool_recycle": 1800,
    })
async_engine = create_async_engine(async_db_url, **async_engine_kwargs)

# ÐšÐ Ð˜Ð¢Ð˜Ð§ÐÐž: Ð’ÐºÐ»ÑŽÑ‡Ð°ÐµÐ¼ WAL mode Ð´Ð»Ñ async engine Ð¿Ñ€Ð¸ Ð¿Ð¾Ð´ÐºÐ»ÑŽÑ‡ÐµÐ½Ð¸Ð¸
if is_sqlite_database:
    @event.listens_for(async_engine.sync_engine, "connect")
    def set_sqlite_pragma_async(dbapi_conn, connection_record):
        """Ð’ÐºÐ»ÑŽÑ‡Ð°ÐµÑ‚ WAL mode Ð´Ð»Ñ SQLite Ð¿Ñ€Ð¸ Ð¿Ð¾Ð´ÐºÐ»ÑŽÑ‡ÐµÐ½Ð¸Ð¸ Ñ‡ÐµÑ€ÐµÐ· async engine.
        WAL (Write-Ahead Logging) Ð¿Ð¾Ð·Ð²Ð¾Ð»ÑÐµÑ‚ Ð»ÑƒÑ‡ÑˆÐµ Ñ€Ð°Ð±Ð¾Ñ‚Ð°Ñ‚ÑŒ Ñ concurrent access."""
        cursor = dbapi_conn.cursor()
        try:
            cursor.execute("PRAGMA foreign_keys=ON")
            cursor.execute("PRAGMA journal_mode=WAL")
            cursor.execute("PRAGMA synchronous=FULL")
            cursor.execute("PRAGMA busy_timeout=30000")  # 30 ÑÐµÐºÑƒÐ½Ð´ Ð² Ð¼Ð¸Ð»Ð»Ð¸ÑÐµÐºÑƒÐ½Ð´Ð°Ñ…
            cursor.execute("PRAGMA wal_autocheckpoint=1000")
        except Exception:
            pass  # Ð˜Ð³Ð½Ð¾Ñ€Ð¸Ñ€ÑƒÐµÐ¼ Ð¾ÑˆÐ¸Ð±ÐºÐ¸ Ð¿Ñ€Ð¸ ÑƒÑÑ‚Ð°Ð½Ð¾Ð²ÐºÐµ PRAGMA
        finally:
            cursor.close()

AsyncSessionLocal = async_sessionmaker(async_engine, class_=AsyncSession, expire_on_commit=False)

class Base(DeclarativeBase): pass


# PostgreSQL ``INTEGER`` tops out at ~2.1 billion.  The high-volume ledgers
# can eventually exceed that even though SQLite's INTEGER is already 64-bit.
# The variant keeps SQLite autoincrement semantics (it requires the exact
# ``INTEGER PRIMARY KEY`` spelling) and creates BIGINT identities in Postgres.
EVENT_ID_TYPE = BigInteger().with_variant(Integer, "sqlite")

class Worker(Base):
    __tablename__ = "workers"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    tg_id: Mapped[int] = mapped_column(BigInteger, unique=True, index=True)
    username: Mapped[Optional[str]] = mapped_column(String(64))
    # Telegram first_name and last_name may each contain 64 characters; their
    # combined full_name additionally contains a separating space.
    display_name: Mapped[Optional[str]] = mapped_column(String(160))
    # A TRON/TRC20 address is 34 characters. Keep extra room for compatible
    # payout identifiers instead of making every valid production address fail
    # against PostgreSQL VARCHAR(32).
    payout_method: Mapped[Optional[str]] = mapped_column(String(64))
    # Personal fixed rate in cents for every new lead, regardless of an offer's default price.
    # NULL means that the worker uses the price set on each offer.
    fixed_price_uah: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    is_blocked: Mapped[bool] = mapped_column(Boolean, default=False)
    is_approved: Mapped[bool] = mapped_column(Boolean, default=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    approved_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    rejected_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    broadcast_fail_count: Mapped[int] = mapped_column(Integer, default=0)
    last_broadcast_error_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    approval_notified_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    last_started_bot_username: Mapped[Optional[str]] = mapped_column(String(64))
    last_started_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    soft_access: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=false(), nullable=False
    )
    soft_access_revision: Mapped[int] = mapped_column(
        BigInteger, default=0, server_default="0", nullable=False
    )
    last_section: Mapped[str] = mapped_column(
        String(16), default="traffic", server_default="traffic", nullable=False
    )


class HubPhotoForward(Base):
    __tablename__ = "hub_photo_forwards"

    update_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    actor: Mapped[int] = mapped_column(BigInteger, nullable=False)
    payload_json: Mapped[str] = mapped_column(Text, nullable=False)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, index=True)


class HubPrivateUpdate(Base):
    """Encrypted Telegram receipts awaiting per-chat dispatch."""
    __tablename__ = "hub_private_updates"

    bot_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    update_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    chat_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    payload: Mapped[str | None] = mapped_column(Text)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="pending")
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

    __table_args__ = (
        Index("ix_hub_private_updates_dispatch", "bot_id", "status", "chat_id", "update_id"),
    )


class HubForward(Base):
    __tablename__ = "hub_forwards"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    update_id: Mapped[Optional[int]] = mapped_column(BigInteger, unique=True, nullable=True)
    actor: Mapped[int] = mapped_column(BigInteger, nullable=False, index=True)
    ciphertext: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class TeamLeadRole(Base):
    """Delegated administrator role attached to an otherwise ordinary worker.

    The configured owner IDs deliberately do not live in this table.  Keeping
    delegation separate from ``workers`` prevents a team lead from silently
    inheriting owner-only accounting exemptions or irreversible controls.
    """

    __tablename__ = "team_lead_roles"

    worker_id: Mapped[int] = mapped_column(
        ForeignKey("workers.id", ondelete="CASCADE"), primary_key=True
    )
    is_active: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default="0", nullable=False, index=True
    )
    revision: Mapped[int] = mapped_column(
        Integer, default=1, server_default="1", nullable=False
    )
    appointed_by_tg_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    appointed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    updated_by_tg_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    revoked_by_tg_id: Mapped[Optional[int]] = mapped_column(BigInteger)
    revoked_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    __table_args__ = (
        CheckConstraint("revision >= 1", name="ck_team_lead_roles_revision"),
        Index("idx_team_lead_roles_updated", "updated_at", "worker_id"),
    )


class TeamLeadPermission(Base):
    """One explicitly granted capability for a delegated team lead."""

    __tablename__ = "team_lead_permissions"

    worker_id: Mapped[int] = mapped_column(
        ForeignKey("team_lead_roles.worker_id", ondelete="CASCADE"),
        primary_key=True,
    )
    permission_key: Mapped[str] = mapped_column(String(48), primary_key=True)
    granted_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    __table_args__ = (
        Index("idx_team_lead_permissions_key", "permission_key", "worker_id"),
    )


class WorkerNotification(Base):
    """Durable delivery queue for important worker-facing system messages."""
    __tablename__ = "worker_notifications"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    worker_id: Mapped[int] = mapped_column(ForeignKey("workers.id", ondelete="CASCADE"), index=True)
    tg_id: Mapped[int] = mapped_column(BigInteger, index=True)
    # Includes the entity IDs used to discard stale queued state updates.
    category: Mapped[str] = mapped_column(String(128), default="system")
    text: Mapped[str] = mapped_column(Text)
    parse_mode: Mapped[Optional[str]] = mapped_column(String(16), nullable=True)
    status: Mapped[str] = mapped_column(String(16), default="pending", index=True)
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    next_attempt_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), index=True)
    last_error: Mapped[str] = mapped_column(Text, default="")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    sent_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    __table_args__ = (
        Index("idx_worker_notifications_delivery", "status", "next_attempt_at", "id"),
    )


class TrafferNotifierSubscription(Base):
    """Per-traffer settings and private-chat binding for the separate notifier bot."""

    __tablename__ = "traffer_notifier_subscriptions"

    worker_id: Mapped[int] = mapped_column(
        ForeignKey("workers.id", ondelete="CASCADE"), primary_key=True
    )
    # off: no messages; every: every raw Telegram join request; first: only
    # the first raw request for this worker in each offer; all: owner-only feed
    # of their own requests and requests through all workers' links.
    # offer: owner-only feed of every request in currently open offer channels.
    mode: Mapped[str] = mapped_column(
        String(16), default="off", server_default="off", nullable=False
    )
    notifier_chat_id: Mapped[Optional[int]] = mapped_column(
        BigInteger, unique=True, nullable=True
    )
    started_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    last_seen_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    disconnected_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    __table_args__ = (
        CheckConstraint(
            "mode IN ('off', 'every', 'first', 'all', 'offer')",
            name="ck_traffer_notifier_subscription_mode",
        ),
        Index("idx_traffer_notifier_subscription_mode", "mode", "worker_id"),
    )


class TrafferLeadNotification(Base):
    """Durable outbox of raw join-request notifications for the second bot.

    ``(ingest_event_id, worker_id)`` prevents duplicate delivery of an update to
    each recipient, including the owner feed. ``first_scope_key`` is populated only for the ``first``
    mode and makes that mode race-safe across concurrent ingest workers.
    """

    __tablename__ = "traffer_lead_notifications"

    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    ingest_event_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    policy_epoch: Mapped[int] = mapped_column(Integer, default=0, server_default="0", nullable=False)
    worker_id: Mapped[int] = mapped_column(
        ForeignKey("workers.id", ondelete="CASCADE"), index=True, nullable=False
    )
    # Snapshot ID rather than a foreign key: deleting an offer must not erase
    # an already received notification before the second bot delivers it.
    offer_id: Mapped[int] = mapped_column(BigInteger, index=True, nullable=False)
    recipient_tg_id: Mapped[int] = mapped_column(BigInteger, index=True, nullable=False)
    # Author snapshots survive removal/renaming of the source worker. worker_id
    # above is the recipient, and differs from the author in owner feed mode.
    source_worker_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    source_tg_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    source_label: Mapped[str] = mapped_column(String(255), default="", server_default="", nullable=False)
    source_kind: Mapped[str] = mapped_column(String(12), default="", server_default="", nullable=False)
    delivery_mode: Mapped[str] = mapped_column(String(16), nullable=False)
    first_scope_key: Mapped[Optional[str]] = mapped_column(String(96), nullable=True)
    offer_title: Mapped[str] = mapped_column(String(128), nullable=False)
    event_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    status: Mapped[str] = mapped_column(
        String(24), default="pending", server_default="pending", nullable=False, index=True
    )
    attempts: Mapped[int] = mapped_column(
        Integer, default=0, server_default="0", nullable=False
    )
    next_attempt_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), index=True
    )
    last_error: Mapped[str] = mapped_column(
        Text, default="", server_default="", nullable=False
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    sent_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    __table_args__ = (
        UniqueConstraint(
            "ingest_event_id", "worker_id", name="uq_traffer_lead_notifications_event_recipient"
        ),
        UniqueConstraint(
            "first_scope_key", name="uq_traffer_lead_notifications_first_scope"
        ),
        CheckConstraint(
            "delivery_mode IN ('every', 'first', 'all', 'offer')",
            name="ck_traffer_lead_notifications_delivery_mode",
        ),
        CheckConstraint(
            "status IN ('pending', 'retry', 'waiting_start', 'sent', 'superseded')",
            name="ck_traffer_lead_notifications_status",
        ),
        Index(
            "idx_traffer_lead_notifications_delivery",
            "status",
            "next_attempt_at",
            "id",
        ),
        Index(
            "idx_traffer_lead_notifications_worker_status",
            "worker_id",
            "status",
            "id",
        ),
        Index(
            "idx_traffer_notifications_source_batch",
            "worker_id", "offer_id", "delivery_mode", "source_worker_id", "source_tg_id", "id",
            sqlite_where=_sql_text("status IN ('pending', 'retry') AND delivery_mode IN ('all', 'offer')"),
            postgresql_where=_sql_text("status IN ('pending', 'retry') AND delivery_mode IN ('all', 'offer')"),
        ),
        # Keep queue reads proportional to outstanding work, not to millions
        # of already delivered events retained for diagnostics.
        Index(
            "idx_traffer_notifications_ready_worker",
            "worker_id", "id",
            sqlite_where=_sql_text("status IN ('pending', 'retry')"),
            postgresql_where=_sql_text("status IN ('pending', 'retry')"),
        ),
        Index(
            "idx_traffer_notifications_ready_offer",
            "worker_id", "offer_id", "id",
            sqlite_where=_sql_text("status IN ('pending', 'retry')"),
            postgresql_where=_sql_text("status IN ('pending', 'retry')"),
        ),
        Index(
            "idx_traffer_notifications_retention",
            "delivery_mode", "created_at", "id",
            sqlite_where=_sql_text("status IN ('sent', 'superseded')"),
            postgresql_where=_sql_text("status IN ('sent', 'superseded')"),
        ),
        Index("idx_traffer_notifications_epoch_worker", "policy_epoch", "worker_id", "status", "id"),
    )


class NotifierControlNotice(Base):
    """Durable global-disable notices, sent by the separate bot itself."""
    __tablename__ = "notifier_control_notices"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    worker_id: Mapped[int] = mapped_column(ForeignKey("workers.id", ondelete="CASCADE"), nullable=False)
    chat_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    bot_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    policy_epoch: Mapped[int] = mapped_column(Integer, nullable=False)
    status: Mapped[str] = mapped_column(String(24), default="pending", server_default="pending", nullable=False)
    attempts: Mapped[int] = mapped_column(Integer, default=0, server_default="0", nullable=False)
    next_attempt_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    sent_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    __table_args__ = (
        UniqueConstraint("worker_id", "policy_epoch", name="uq_notifier_control_notice_epoch"),
        Index("idx_notifier_control_notice_due", "status", "next_attempt_at", "worker_id"),
    )


class AdminNotification(Base):
    """Durable outbox for important administrator-facing system messages."""

    __tablename__ = "admin_notifications"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    tg_id: Mapped[int] = mapped_column(BigInteger, index=True)
    category: Mapped[str] = mapped_column(String(160))
    text: Mapped[str] = mapped_column(Text)
    parse_mode: Mapped[Optional[str]] = mapped_column(String(16), nullable=True)
    buttons_json: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    status: Mapped[str] = mapped_column(String(16), default="pending", index=True)
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    next_attempt_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), index=True)
    last_error: Mapped[str] = mapped_column(Text, default="")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    sent_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    __table_args__ = (
        UniqueConstraint("tg_id", "category", name="uq_admin_notifications_recipient_category"),
        Index("idx_admin_notifications_delivery", "status", "next_attempt_at", "id"),
    )


class AdminAuditLog(Base):
    """Append-only, human-readable history of completed administrator actions.

    Actor and target captions are stored as snapshots on purpose: the journal
    must remain understandable after a Telegram username, worker, or offer is
    renamed or removed.  There are no foreign keys for the same reason.
    """

    __tablename__ = "admin_audit_logs"

    id: Mapped[int] = mapped_column(
        EVENT_ID_TYPE, primary_key=True, autoincrement=True
    )
    admin_tg_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    admin_username: Mapped[str] = mapped_column(
        String(64), default="", server_default="", nullable=False
    )
    admin_name: Mapped[str] = mapped_column(
        String(160), default="", server_default="", nullable=False
    )
    category: Mapped[str] = mapped_column(String(24), nullable=False)
    action_key: Mapped[str] = mapped_column(String(64), nullable=False)
    summary: Mapped[str] = mapped_column(String(320), nullable=False)
    target_type: Mapped[str] = mapped_column(
        String(32), default="", server_default="", nullable=False
    )
    target_id: Mapped[str] = mapped_column(
        String(96), default="", server_default="", nullable=False
    )
    target_label: Mapped[str] = mapped_column(
        String(240), default="", server_default="", nullable=False
    )
    details_json: Mapped[str] = mapped_column(
        Text, default="{}", server_default="{}", nullable=False
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    __table_args__ = (
        CheckConstraint(
            "category IN ('offers', 'workers', 'payments', 'links', 'settings', 'system')",
            name="ck_admin_audit_logs_category",
        ),
        Index("idx_admin_audit_logs_created", "created_at", "id"),
        Index("idx_admin_audit_logs_category_created", "category", "created_at", "id"),
        Index("idx_admin_audit_logs_actor_created", "admin_tg_id", "created_at", "id"),
    )


class Offer(Base):
    __tablename__ = "offers"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    title: Mapped[str] = mapped_column(String(128))
    channel_id: Mapped[int] = mapped_column(BigInteger)
    price_uah: Mapped[int] = mapped_column(Integer, default=0)
    # Private owner-side price per billable request/subscriber, in kopecks.
    # NULL means unknown for legacy offers; zero is an intentional free price.
    customer_rate_cents: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    # The financial unit is immutable after an offer starts.  Historical rows
    # are migrated to ``join_request``; subscriber offers use direct links and
    # are payable only from their frozen membership final.
    billing_basis: Mapped[str] = mapped_column(
        String(24), default="join_request", server_default="join_request", nullable=False
    )
    join_mode: Mapped[str] = mapped_column(
        String(24), default="approval_required", server_default="approval_required", nullable=False
    )
    billing_rule_version: Mapped[int] = mapped_column(
        Integer, default=1, server_default="1", nullable=False
    )
    # open/finalizing/ready/review_required.  Join-request offers keep the
    # legacy final tables and normally remain ``ready`` after they are closed.
    finalization_status: Mapped[str] = mapped_column(
        String(24), default="open", server_default="open", nullable=False
    )
    description: Mapped[str] = mapped_column(Text)
    payment_enabled: Mapped[bool] = mapped_column(Boolean, default=True)
    payment_delayed: Mapped[bool] = mapped_column(Boolean, default=False)  # Ð Ð°Ð·Ñ€ÐµÑˆÐ¸Ñ‚ÑŒ Ð¿Ð¾Ð´Ð°Ñ‡Ñƒ Ð½Ð° Ð¾Ð¿Ð»Ð°Ñ‚Ñƒ
    payment_enabled_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    start_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    stop_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    is_open: Mapped[bool] = mapped_column(Boolean, default=True)
    # Состояние доступа бота к каналу. Нужны, чтобы не остановить оффер из-за
    # единичного сетевого сбоя и сохранить объяснение автоматической остановки.
    channel_access_checked_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    channel_access_last_ok_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    channel_access_failure_count: Mapped[int] = mapped_column(Integer, default=0)
    channel_access_failure_reason: Mapped[str] = mapped_column(String(64), default="")
    channel_access_loss_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    channel_access_alert_sent_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    # manual / access_lost / lead_threshold. Пустое значение допускается для старых офферов.
    stop_reason: Mapped[Optional[str]] = mapped_column(String(32), nullable=True)
    # Токен идемпотентности для предотвращения двойного создания оффера
    create_token: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    # Optional one-shot unique-lead milestone. Depending on the action it only
    # alerts administrators or atomically finalizes the offer; attribution and
    # payout calculations always keep using the same de-duplicated lead count.
    lead_notification_threshold: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    lead_notification_reached_count: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    lead_notification_reached_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    lead_notification_completed_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    # notify: only alert administrators; stop: alert and finalize the offer.
    lead_notification_action: Mapped[str] = mapped_column(
        String(16), nullable=False, default="notify", server_default="notify"
    )
    # A queued offer is neither open nor closed: it must not enter history,
    # payouts or frozen statistics before the durable auto-start dispatcher
    # activates it.
    auto_start_queued: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default="false", index=True
    )
    # A team lead can prepare an offer, but only an owner can release it into
    # the auto-start lane after setting the private customer price.
    owner_approval_pending: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default="false"
    )
    auto_start_queued_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    auto_start_due_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True, index=True
    )
    auto_start_trigger_offer_id: Mapped[Optional[int]] = mapped_column(
        Integer, nullable=True
    )
    auto_start_attempts: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    auto_start_last_error: Mapped[str] = mapped_column(
        Text, nullable=False, default="", server_default=""
    )
    # Optional Telegram image shown on worker-facing screens for this exact
    # offer.  Keeping the visibility flag separate lets an administrator hide
    # the image without losing Telegram's reusable file_id.
    image_file_id: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    image_visible: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default="false"
    )
    __table_args__ = (
        CheckConstraint(
            "customer_rate_cents IS NULL OR customer_rate_cents >= 0",
            name="ck_offers_customer_rate_nonnegative",
        ),
        CheckConstraint(
            "billing_basis IN ('join_request', 'subscriber')",
            name="ck_offers_billing_basis",
        ),
        CheckConstraint(
            "join_mode IN ('approval_required', 'direct')",
            name="ck_offers_join_mode",
        ),
        CheckConstraint(
            "(billing_basis = 'join_request' AND join_mode = 'approval_required') OR "
            "(billing_basis = 'subscriber' AND join_mode = 'direct')",
            name="ck_offers_billing_join_mode_match",
        ),
        CheckConstraint(
            "finalization_status IN ('open', 'finalizing', 'ready', 'review_required')",
            name="ck_offers_finalization_status",
        ),
        Index(
            "idx_offers_auto_start_due",
            "auto_start_queued",
            "auto_start_due_at",
            "id",
        ),
    )


class OfferCustomerRateRevision(Base):
    """Owner-private audit trail; regular admin audit never stores secret rates."""

    __tablename__ = "offer_customer_rate_revisions"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    offer_id: Mapped[int] = mapped_column(
        ForeignKey("offers.id", ondelete="CASCADE"), nullable=False, index=True
    )
    actor_tg_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    old_rate_cents: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    new_rate_cents: Mapped[int] = mapped_column(Integer, nullable=False)
    changed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )


class OfferLeadNotificationDelivery(Base):
    """One successful lead-milestone notification per administrator and offer."""

    __tablename__ = "offer_lead_notification_deliveries"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    offer_id: Mapped[int] = mapped_column(
        ForeignKey("offers.id", ondelete="CASCADE"), index=True
    )
    admin_tg_id: Mapped[int] = mapped_column(BigInteger, index=True)
    sent_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    __table_args__ = (
        UniqueConstraint(
            "offer_id",
            "admin_tg_id",
            name="uq_offer_lead_notification_delivery",
        ),
        Index(
            "idx_offer_lead_notification_delivery_offer",
            "offer_id",
            "admin_tg_id",
        ),
    )


class OfferAccessAlertDelivery(Base):
    """One successful access-loss report delivery per administrator and offer."""
    __tablename__ = "offer_access_alert_deliveries"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    offer_id: Mapped[int] = mapped_column(ForeignKey("offers.id", ondelete="CASCADE"), index=True)
    admin_tg_id: Mapped[int] = mapped_column(BigInteger, index=True)
    sent_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    __table_args__ = (
        UniqueConstraint("offer_id", "admin_tg_id", name="uq_offer_access_alert_delivery"),
        Index("idx_offer_access_alert_delivery_offer", "offer_id", "admin_tg_id"),
    )

class OfferAccessWarning(Base):
    """Durable unresolved warning about access monitoring for one offer."""

    __tablename__ = "offer_access_warnings"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    offer_id: Mapped[int] = mapped_column(ForeignKey("offers.id", ondelete="CASCADE"), index=True)
    kind: Mapped[str] = mapped_column(String(32))
    reason: Mapped[str] = mapped_column(String(64), default="")
    details: Mapped[str] = mapped_column(Text, default="")
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    __table_args__ = (
        UniqueConstraint("offer_id", "kind", name="uq_offer_access_warning_offer_kind"),
        Index("idx_offer_access_warning_due", "kind", "started_at", "id"),
    )


class OfferAccessWarningDelivery(Base):
    """One successful warning delivery per administrator and warning episode."""

    __tablename__ = "offer_access_warning_deliveries"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    warning_id: Mapped[int] = mapped_column(
        ForeignKey("offer_access_warnings.id", ondelete="CASCADE"), index=True
    )
    admin_tg_id: Mapped[int] = mapped_column(BigInteger, index=True)
    sent_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    __table_args__ = (
        UniqueConstraint("warning_id", "admin_tg_id", name="uq_offer_access_warning_delivery"),
        Index("idx_offer_access_warning_delivery_warning", "warning_id", "admin_tg_id"),
    )


class WorkerOfferLink(Base):
    __tablename__ = "worker_offer_links"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    worker_id: Mapped[int] = mapped_column(ForeignKey("workers.id", ondelete="CASCADE"))
    offer_id: Mapped[int] = mapped_column(ForeignKey("offers.id", ondelete="CASCADE"))
    invite_link: Mapped[str] = mapped_column(Text)
    invite_code: Mapped[str] = mapped_column(Text, default="")
    link_name: Mapped[str] = mapped_column(String(128))
    expected_join_mode: Mapped[str] = mapped_column(
        String(24), default="approval_required", server_default="approval_required", nullable=False
    )
    observed_join_mode: Mapped[Optional[str]] = mapped_column(String(24), nullable=True)
    mode_verified_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    mode_mismatch: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default="false", nullable=False
    )
    # Telegram can replay the same callback after a process crash. Persisting
    # its stable callback-query ID makes additional-link creation idempotent.
    creation_request_key: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    # A revoked link remains stored for exact historical attribution, but is no
    # longer shown to a traffer or counted against active-link quotas.
    is_active: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    revoked_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    last_checked_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    last_check_error: Mapped[str] = mapped_column(String(128), default="", nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    __table_args__ = (
        CheckConstraint(
            "expected_join_mode IN ('approval_required', 'direct')",
            name="ck_wol_expected_join_mode",
        ),
        CheckConstraint(
            "observed_join_mode IS NULL OR observed_join_mode IN ('approval_required', 'direct')",
            name="ck_wol_observed_join_mode",
        ),
        Index("idx_wol_invite_link_lookup", "invite_link"),
        Index("idx_wol_invite_code_lookup", "invite_code"),
        Index("idx_wol_offer_worker", "offer_id", "worker_id"),
        Index("idx_wol_worker_offer", "worker_id", "offer_id"),
        Index("idx_wol_active_check", "is_active", "last_checked_at", "id"),
        Index(
            "idx_wol_creation_request_key_unique",
            "creation_request_key",
            unique=True,
        ),
    )


class TransitionLinkHistory(Base):
    """Permanent worker/link ownership used after an offer is fully deleted."""

    __tablename__ = "transition_link_history"

    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    worker_id: Mapped[int] = mapped_column(
        ForeignKey("workers.id", ondelete="CASCADE"), nullable=False, index=True
    )
    # These two values are intentionally not foreign keys.  The history must
    # continue identifying a traffer's old link after a destructive offer wipe.
    source_offer_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    source_worker_offer_link_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    invite_link: Mapped[str] = mapped_column(Text, nullable=False)
    link_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    first_seen_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    last_seen_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    __table_args__ = (
        UniqueConstraint(
            "worker_id", "link_fingerprint", name="uq_transition_link_worker_fingerprint"
        ),
        Index("idx_transition_link_fingerprint", "link_fingerprint", "worker_id"),
    )


class TransitionChannel(Base):
    """One channel and its tracked post. A worker may own several channels."""

    __tablename__ = "transition_channels"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    worker_id: Mapped[int] = mapped_column(
        ForeignKey("workers.id", ondelete="CASCADE"), nullable=False
    )
    channel_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    binding_pending: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default=false(), nullable=False
    )
    channel_title: Mapped[str] = mapped_column(String(255), default="", nullable=False)
    channel_username: Mapped[str] = mapped_column(String(64), default="", nullable=False)
    message_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    message_kind: Mapped[str] = mapped_column(String(16), default="text", nullable=False)
    snapshot_json: Mapped[str] = mapped_column(Text, default="{}", nullable=False)
    content_fingerprint: Mapped[str] = mapped_column(String(64), default="", nullable=False)
    auto_replace_enabled: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    status: Mapped[str] = mapped_column(String(32), default="active", nullable=False)
    status_reason: Mapped[str] = mapped_column(Text, default="", nullable=False)
    disabled_reason: Mapped[str] = mapped_column(String(64), default="", nullable=False)
    current_offer_id: Mapped[Optional[int]] = mapped_column(
        ForeignKey("offers.id", ondelete="SET NULL"), nullable=True
    )
    current_link_id: Mapped[Optional[int]] = mapped_column(
        ForeignKey("worker_offer_links.id", ondelete="SET NULL"), nullable=True
    )
    # Keep the exact last confirmed source independently of the live offer/link
    # rows.  Historical offers can be deleted while their URL is still present
    # in the traffer's bridge post.
    current_source_url: Mapped[str] = mapped_column(Text, default="", nullable=False)
    current_source_fingerprint: Mapped[str] = mapped_column(
        String(64), default="", nullable=False
    )
    # Ordered ingestion fence shared by direct Telegram handling and spool
    # replay.  An older durable event must never roll the post snapshot back.
    last_ingest_sequence: Mapped[int] = mapped_column(
        BigInteger, default=0, nullable=False
    )
    version: Mapped[int] = mapped_column(Integer, default=1, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    last_seen_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    last_checked_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    last_success_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    __table_args__ = (
        Index("idx_transition_worker_channel", "worker_id", "channel_id", unique=True),
        Index(
            "idx_transition_channel_confirmed_unique",
            "channel_id",
            unique=True,
            sqlite_where=_sql_text("binding_pending IS 0"),
            postgresql_where=_sql_text("binding_pending IS FALSE"),
        ),
        Index("idx_transition_channel_post_lookup", "channel_id", "message_id"),
        Index("idx_transition_channel_auto_status", "auto_replace_enabled", "status", "id"),
        Index(
            "idx_transition_channel_access_check",
            "auto_replace_enabled",
            "status",
            "last_checked_at",
            "id",
        ),
        {"sqlite_autoincrement": True},
    )


class TransitionCleanup(Base):
    """One explicit opt-in per confirmed channel. No row means off."""
    __tablename__ = "transition_cleanup"
    transition_id: Mapped[int] = mapped_column(ForeignKey("transition_channels.id", ondelete="CASCADE"), primary_key=True)
    channel_id: Mapped[int] = mapped_column(BigInteger)
    mode: Mapped[str] = mapped_column(String(8), default="off")
    generation: Mapped[str] = mapped_column(String(12))
    next_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), index=True)
    cooldown: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    cursor: Mapped[int] = mapped_column(BigInteger, default=0)
    ordinary: Mapped[int] = mapped_column(BigInteger, default=0)
    note: Mapped[str] = mapped_column(String(240), default="")


class TransitionSubscriber(Base):
    """A decision survives retries, stopping and restarting the same binding."""
    __tablename__ = "transition_subscribers"
    transition_id: Mapped[int] = mapped_column(ForeignKey("transition_cleanup.transition_id", ondelete="CASCADE"), primary_key=True)
    user_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    revision: Mapped[int] = mapped_column(Integer)
    premium: Mapped[Optional[bool]] = mapped_column(Boolean)
    outcome: Mapped[str] = mapped_column(String(12), default="seen")


class TransitionPostCandidate(Base):
    """A later channel post containing a known link of the connected traffer."""

    __tablename__ = "transition_post_candidates"

    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    transition_id: Mapped[int] = mapped_column(
        ForeignKey("transition_channels.id", ondelete="CASCADE"), nullable=False
    )
    message_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    message_kind: Mapped[str] = mapped_column(String(16), default="text", nullable=False)
    snapshot_json: Mapped[str] = mapped_column(Text, default="{}", nullable=False)
    content_fingerprint: Mapped[str] = mapped_column(String(64), default="", nullable=False)
    matched_link_fingerprints: Mapped[str] = mapped_column(Text, default="[]", nullable=False)
    is_valid: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    last_ingest_sequence: Mapped[int] = mapped_column(
        BigInteger, default=0, nullable=False
    )
    first_seen_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    last_seen_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    __table_args__ = (
        UniqueConstraint(
            "transition_id", "message_id", name="uq_transition_candidate_message"
        ),
        Index("idx_transition_candidate_recent", "transition_id", "last_seen_at", "id"),
    )


class TransitionJob(Base):
    """Durable, idempotent create-link-and-replace-post operation."""

    __tablename__ = "transition_jobs"

    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    transition_id: Mapped[int] = mapped_column(
        ForeignKey("transition_channels.id", ondelete="CASCADE"), nullable=False
    )
    worker_id: Mapped[int] = mapped_column(
        ForeignKey("workers.id", ondelete="CASCADE"), nullable=False
    )
    offer_id: Mapped[int] = mapped_column(
        ForeignKey("offers.id", ondelete="CASCADE"), nullable=False
    )
    job_key: Mapped[str] = mapped_column(String(128), nullable=False)
    priority: Mapped[int] = mapped_column(Integer, default=10, nullable=False)
    status: Mapped[str] = mapped_column(String(16), default="pending", nullable=False)
    attempts: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    next_attempt_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    last_error: Mapped[str] = mapped_column(Text, default="", nullable=False)
    target_link_id: Mapped[Optional[int]] = mapped_column(
        ForeignKey("worker_offer_links.id", ondelete="SET NULL"), nullable=True
    )
    # Durable bridge across createChatInviteLink and the business transaction.
    # A returned URL is checkpointed here immediately and can be reused or
    # revoked after a restart instead of being forgotten in process memory.
    remote_invite_url: Mapped[str] = mapped_column(Text, default="", nullable=False)
    remote_invite_code: Mapped[str] = mapped_column(Text, default="", nullable=False)
    remote_invite_state: Mapped[str] = mapped_column(
        String(16), default="", nullable=False
    )
    link_generation: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    started_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    finished_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    __table_args__ = (
        UniqueConstraint("job_key", name="uq_transition_job_key"),
        Index("idx_transition_job_due", "status", "next_attempt_at", "priority", "id"),
        Index("idx_transition_job_offer_worker", "offer_id", "worker_id"),
    )


class TransitionAlert(Base):
    """Durable administrator warning with content-based deduplication."""

    __tablename__ = "transition_alerts"

    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    transition_id: Mapped[int] = mapped_column(
        ForeignKey("transition_channels.id", ondelete="CASCADE"), nullable=False
    )
    worker_id: Mapped[int] = mapped_column(
        ForeignKey("workers.id", ondelete="CASCADE"), nullable=False
    )
    offer_id: Mapped[Optional[int]] = mapped_column(
        ForeignKey("offers.id", ondelete="SET NULL"), nullable=True
    )
    kind: Mapped[str] = mapped_column(String(32), nullable=False)
    dedupe_key: Mapped[str] = mapped_column(String(128), nullable=False)
    text: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    resolved_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    __table_args__ = (
        UniqueConstraint("dedupe_key", name="uq_transition_alert_dedupe"),
        Index("idx_transition_alert_pending", "resolved_at", "id"),
    )


class TransitionAlertDelivery(Base):
    __tablename__ = "transition_alert_deliveries"

    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    alert_id: Mapped[int] = mapped_column(
        ForeignKey("transition_alerts.id", ondelete="CASCADE"), nullable=False
    )
    admin_tg_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    sent_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    __table_args__ = (
        UniqueConstraint(
            "alert_id", "admin_tg_id", name="uq_transition_alert_delivery"
        ),
        Index("idx_transition_alert_delivery", "alert_id", "admin_tg_id"),
    )


class InviteLinkAlertDelivery(Base):
    """Durable per-admin delivery marker for a remotely revoked worker link."""

    __tablename__ = "invite_link_alert_deliveries"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    worker_offer_link_id: Mapped[int] = mapped_column(
        ForeignKey("worker_offer_links.id", ondelete="CASCADE"), index=True
    )
    admin_tg_id: Mapped[int] = mapped_column(BigInteger, index=True)
    sent_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    __table_args__ = (
        UniqueConstraint(
            "worker_offer_link_id",
            "admin_tg_id",
            name="uq_invite_link_alert_delivery",
        ),
        Index(
            "idx_invite_link_alert_delivery_link",
            "worker_offer_link_id",
            "admin_tg_id",
        ),
    )


class InviteLinkRevocation(Base):
    """Durable outbox for Telegram invite links removed with local data."""

    __tablename__ = "invite_link_revocations"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    chat_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    invite_link: Mapped[str] = mapped_column(Text, nullable=False)
    attempts: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    next_attempt_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True, index=True)
    last_error: Mapped[str] = mapped_column(Text, default="", nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    __table_args__ = (
        UniqueConstraint("chat_id", "invite_link", name="uq_invite_link_revocations_chat_link"),
        Index("idx_invite_link_revocations_due", "next_attempt_at", "id"),
    )

class LinkPermission(Base):
    __tablename__ = "link_permissions"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    worker_id: Mapped[int] = mapped_column(ForeignKey("workers.id", ondelete="CASCADE"))
    offer_id: Mapped[Optional[int]] = mapped_column(ForeignKey("offers.id", ondelete="CASCADE"), nullable=True)
    max_links: Mapped[int] = mapped_column(Integer, default=1)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    __table_args__ = (
        UniqueConstraint("worker_id", "offer_id", name="uq_link_permissions_worker_offer"),
    )


class WorkerLeadLimit(Base):
    """Current default lead limit applied to a worker's open and future offers."""

    __tablename__ = "worker_lead_limits"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    worker_id: Mapped[int] = mapped_column(
        ForeignKey("workers.id", ondelete="CASCADE"), nullable=False
    )
    max_leads: Mapped[int] = mapped_column(Integer, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    updated_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    __table_args__ = (
        UniqueConstraint("worker_id", name="uq_worker_lead_limits_worker"),
        CheckConstraint("max_leads >= 1", name="ck_worker_lead_limits_positive"),
        Index("idx_worker_lead_limits_worker", "worker_id"),
    )


class WorkerOfferLeadLimit(Base):
    """Per-offer lead limit that becomes immutable once the threshold is reached."""

    __tablename__ = "worker_offer_lead_limits"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    worker_id: Mapped[int] = mapped_column(
        ForeignKey("workers.id", ondelete="CASCADE"), nullable=False
    )
    offer_id: Mapped[int] = mapped_column(
        ForeignKey("offers.id", ondelete="CASCADE"), nullable=False
    )
    max_leads: Mapped[int] = mapped_column(Integer, nullable=False)
    reached_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    # The actual accepted total may already exceed a newly reduced limit. Keep
    # that exact latch-time count for the administrator audit.
    reached_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    notification_queued_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    updated_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    __table_args__ = (
        UniqueConstraint(
            "worker_id",
            "offer_id",
            name="uq_worker_offer_lead_limits_pair",
        ),
        CheckConstraint(
            "max_leads >= 1",
            name="ck_worker_offer_lead_limits_positive",
        ),
        CheckConstraint(
            "reached_count >= 0",
            name="ck_worker_offer_lead_limits_reached_count_nonnegative",
        ),
        Index("idx_worker_offer_lead_limits_worker", "worker_id", "reached_at"),
        Index("idx_worker_offer_lead_limits_offer", "offer_id", "worker_id"),
    )


class LinkRequest(Base):
    __tablename__ = "link_requests"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    worker_id: Mapped[int] = mapped_column(ForeignKey("workers.id", ondelete="CASCADE"))
    offer_id: Mapped[int] = mapped_column(ForeignKey("offers.id", ondelete="CASCADE"))
    requested_total: Mapped[int] = mapped_column(Integer)
    reason: Mapped[str] = mapped_column(String(32), default="")
    note: Mapped[str] = mapped_column(Text, default="")
    status: Mapped[str] = mapped_column(String(16), default="pending")  # pending/approved/rejected
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    processed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    processed_by: Mapped[Optional[int]] = mapped_column(BigInteger)
    __table_args__ = (
        Index("idx_link_requests_status_created", "status", "created_at"),
    )
    

class Lead(Base):
    __tablename__ = "leads"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    offer_id: Mapped[int] = mapped_column(ForeignKey("offers.id", ondelete="CASCADE"))
    worker_id: Mapped[int] = mapped_column(ForeignKey("workers.id", ondelete="CASCADE"))
    user_tg_id: Mapped[int] = mapped_column(BigInteger)
    # Keep the source chat for lookups. Uniqueness is per offer: a person may
    # submit a fresh request after a new offer opens on the same channel.
    source_channel_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    invited_by_link: Mapped[str] = mapped_column(Text)
    invited_by_code: Mapped[str] = mapped_column(Text, default="")
    # Telegram UI language reported with the join request. NULL/empty is not a
    # foreign language; only a large separate missing-language anomaly may
    # produce a recommendation for manual review.
    language_code: Mapped[Optional[str]] = mapped_column(String(16), nullable=True)
    # Original price snapshot. It protects historical earnings when an
    # administrator later changes an offer or worker-wide rate. A deliberate
    # post-stop per-worker correction is stored separately in
    # OfferWorkerRateOverride and has explicit precedence in calculations.
    worker_price_uah: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    # ``created_at`` is the immutable counted-at timestamp used by statistics
    # and the rate snapshot. A later request through the exact same link must
    # not move that date, but it still proves which source was newest when
    # Telegram delivers another update out of order.
    attribution_observed_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    __table_args__ = (
        UniqueConstraint("user_tg_id", "offer_id", name="uq_leads_user_offer"),
        Index("idx_leads_user_source_channel", "user_tg_id", "source_channel_id"),
        Index("idx_leads_offer_worker", "offer_id", "worker_id"),
        Index("idx_leads_offer_worker_created", "offer_id", "worker_id", "created_at"),
        Index("idx_leads_offer_worker_language", "offer_id", "worker_id", "language_code"),
        Index("idx_leads_quality_window", "offer_id", "worker_id", "created_at", "language_code"),
        Index(
            "idx_leads_quality_link_window",
            "offer_id",
            "worker_id",
            "invited_by_link",
            "created_at",
            "language_code",
        ),
        Index("idx_leads_offer_created", "offer_id", "created_at"),
        Index("idx_leads_worker_created", "worker_id", "created_at"),
        Index("idx_leads_created", "created_at"),
    )









class LeadAttributionEvent(Base):
    """Audit trail for a lead reassigned to a newer invite link in one chat."""
    __tablename__ = "lead_attribution_events"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    user_tg_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    source_channel_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    # Campaign that observed this transition, including external -> external
    # requests with no worker/offer at either endpoint. No FK: audit evidence
    # must survive deleting an offer. NULL identifies pre-migration records.
    context_offer_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    previous_offer_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    previous_worker_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    previous_invite_link: Mapped[str] = mapped_column(Text, default="")
    # NULL means that the newer join request used an invite link outside the
    # bot.  The old worker must lose attribution, but assigning the request to
    # a fictional worker or offer would corrupt statistics.
    new_offer_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    new_worker_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    new_invite_link: Mapped[str] = mapped_column(Text, default="")
    attribution_kind: Mapped[str] = mapped_column(
        String(24), nullable=False, default="tracked", server_default="tracked"
    )
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    __table_args__ = (
        Index("idx_lead_attribution_events_previous_offer", "previous_offer_id", "occurred_at"),
        Index("idx_lead_attribution_events_new_offer", "new_offer_id", "occurred_at"),
        Index("idx_lead_attribution_events_previous_worker", "previous_worker_id", "occurred_at"),
        Index("idx_lead_attribution_events_new_worker", "new_worker_id", "occurred_at"),
        Index(
            "idx_lead_attr_prev_offer_link_user",
            "previous_offer_id",
            "previous_invite_link",
            "user_tg_id",
        ),
        Index(
            "idx_lead_attr_new_offer_link_user",
            "new_offer_id",
            "new_invite_link",
            "user_tg_id",
        ),
        Index(
            "idx_lead_attr_worker_kind_offer_user",
            "new_worker_id",
            "attribution_kind",
            "new_offer_id",
            "user_tg_id",
        ),
        Index("idx_lead_attribution_events_user_channel", "user_tg_id", "source_channel_id", "occurred_at"),
        Index("idx_lead_attribution_events_occurred", "occurred_at"),
    )


class LeadIngestEvent(Base):
    """Durable inbox for Telegram join-request updates.

    Long polling confirms an update only after this row commits. Applying the
    row to ``Lead`` happens in background workers and is idempotent, so a
    process restart cannot lose a received application.
    """

    __tablename__ = "lead_ingest_events"

    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    ingest_key: Mapped[str] = mapped_column(String(64), unique=True, nullable=False)
    telegram_update_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    source_channel_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    user_tg_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    invite_link: Mapped[str] = mapped_column(Text, default="")
    invite_code: Mapped[str] = mapped_column(Text, default="")
    language_code: Mapped[Optional[str]] = mapped_column(String(16), nullable=True)
    event_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    status: Mapped[str] = mapped_column(String(16), default="pending", nullable=False)
    attempts: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    next_attempt_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    claimed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    processed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    last_error: Mapped[str] = mapped_column(Text, default="")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    __table_args__ = (
        Index("idx_lead_ingest_delivery", "status", "next_attempt_at", "id"),
        Index("idx_lead_ingest_link_lookup", "source_channel_id", "invite_code"),
        Index("idx_lead_ingest_code_lookup", "invite_code", "source_channel_id"),
        Index("idx_lead_ingest_url_lookup", "invite_link", "source_channel_id"),
        Index(
            "idx_lead_ingest_ordering",
            "source_channel_id",
            "user_tg_id",
            "status",
            "id",
        ),
        Index("idx_lead_ingest_processed", "status", "processed_at"),
    )


class LeadAttributionCursor(Base):
    """Last applied request order, retained independently of inbox cleanup."""

    __tablename__ = "lead_attribution_cursors"
    source_channel_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    user_tg_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    event_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    source_event_id: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0)
    telegram_update_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)


class GreetingConfig(Base):
    __tablename__ = "greeting_config"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, default=1)
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    enabled_until: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    # Kept for existing SQLite CHECK constraints; the active settings are the
    # batch fields below, populated from this column during migration.
    recipients_per_ten: Mapped[int] = mapped_column(Integer, nullable=False, default=5)
    recipients_per_batch: Mapped[int] = mapped_column(Integer, nullable=False, default=5, server_default="5")
    batch_size: Mapped[int] = mapped_column(Integer, nullable=False, default=10, server_default="10")
    selection_epoch: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    batch_number: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    batch_cursor: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    batch_cursor_v2: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
    batch_positions: Mapped[str] = mapped_column(Text, nullable=False, default="[]")
    variant_cursor: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    variant_order: Mapped[str] = mapped_column(Text, nullable=False, default="[]")
    revision: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    consecutive_errors: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    last_error: Mapped[str] = mapped_column(Text, nullable=False, default="")
    auto_disabled_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    updated_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    updated_by: Mapped[Optional[int]] = mapped_column(BigInteger)
    __table_args__ = (
        CheckConstraint("recipients_per_ten BETWEEN 0 AND 10", name="ck_greeting_quota"),
        CheckConstraint("batch_cursor BETWEEN 0 AND 9", name="ck_greeting_batch_cursor"),
        CheckConstraint("recipients_per_batch BETWEEN 0 AND batch_size", name="ck_greeting_batch_quota"),
        CheckConstraint("batch_size BETWEEN 1 AND 20", name="ck_greeting_batch_size"),
        CheckConstraint("batch_cursor_v2 BETWEEN 0 AND 19", name="ck_greeting_batch_cursor_v2"),
    )


class GreetingProject(Base):
    __tablename__ = "greeting_projects"
    offer_id: Mapped[int] = mapped_column(ForeignKey("offers.id", ondelete="CASCADE"), primary_key=True)
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    updated_by: Mapped[Optional[int]] = mapped_column(BigInteger)


class GreetingVariant(Base):
    __tablename__ = "greeting_variants"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    position: Mapped[int] = mapped_column(Integer, nullable=False)
    text: Mapped[str] = mapped_column(Text, nullable=False)
    photo_file_id: Mapped[str] = mapped_column(Text, nullable=False, default="")
    button_text: Mapped[str] = mapped_column(String(64), nullable=False, default="")
    button_url: Mapped[str] = mapped_column(Text, nullable=False, default="")
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    __table_args__ = (Index("idx_greeting_variants_position", "position", "id"),)


class GreetingBlacklistId(Base):
    __tablename__ = "greeting_blacklist_ids"
    user_tg_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    username: Mapped[Optional[str]] = mapped_column(String(64))
    display_name: Mapped[Optional[str]] = mapped_column(String(128))
    source: Mapped[str] = mapped_column(String(24), nullable=False, default="manual")
    added_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    added_by: Mapped[Optional[int]] = mapped_column(BigInteger)


class GreetingBlacklistUsername(Base):
    __tablename__ = "greeting_blacklist_usernames"
    username: Mapped[str] = mapped_column(String(32), primary_key=True)
    added_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    added_by: Mapped[Optional[int]] = mapped_column(BigInteger)


class GreetingAdminBlacklistExemption(Base):
    """Owner removals survive rescans and restarts, like the shared blacklist."""
    __tablename__ = "greeting_admin_blacklist_exemptions"
    user_tg_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    added_by: Mapped[int] = mapped_column(BigInteger, nullable=False)
    added_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())


class TeamGroupConfig(Base):
    """The single configured team group, independent of offers and channels."""

    __tablename__ = "team_group_config"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    chat_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    title: Mapped[str] = mapped_column(String(255), nullable=False, default="")
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    updated_by: Mapped[Optional[int]] = mapped_column(BigInteger)


class TeamGroupKnownChat(Base):
    """Past team chats remain excluded from offer accounting after a rebind."""

    __tablename__ = "team_group_known_chats"
    chat_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    added_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class TeamGroupExistingScan(Base):
    """Progress of checking known accounts already present when a group is linked."""

    __tablename__ = "team_group_existing_scans"
    group_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    status: Mapped[str] = mapped_column(String(24), nullable=False, default="pending")
    total_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    checked_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    present_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    removed_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    error_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    started_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))


class TeamGroupMemberOverride(Base):
    """Group-only exception; never removes the shared greeting blacklist entry."""

    __tablename__ = "team_group_member_overrides"
    group_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    user_tg_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    allowed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    allowed_by: Mapped[int] = mapped_column(BigInteger, nullable=False)


class TeamGroupJoinRequest(Base):
    __tablename__ = "team_group_join_requests"
    group_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    user_tg_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    status: Mapped[str] = mapped_column(String(24), nullable=False, default="pending")
    requested_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    changed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    request_username: Mapped[Optional[str]] = mapped_column(String(64))
    auto_state: Mapped[Optional[str]] = mapped_column(String(16))
    auto_retry_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    auto_attempts: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    __table_args__ = (
        Index("idx_team_group_requests_user", "user_tg_id", "status"),
        Index("idx_team_group_requests_auto", "group_id", "status", "auto_state", "requested_at"),
    )


class TeamGroupGuardEvent(Base):
    __tablename__ = "team_group_guard_events"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    event_key: Mapped[str] = mapped_column(String(80), nullable=False, unique=True)
    group_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    user_tg_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    username: Mapped[Optional[str]] = mapped_column(String(64))
    display_name: Mapped[Optional[str]] = mapped_column(String(255))
    matched_by: Mapped[str] = mapped_column(String(16), nullable=False)
    matched_value: Mapped[str] = mapped_column(String(64), nullable=False)
    source_kind: Mapped[str] = mapped_column(String(24), nullable=False)
    status: Mapped[str] = mapped_column(String(24), nullable=False, default="removed")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    acted_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    acted_by: Mapped[Optional[int]] = mapped_column(BigInteger)
    __table_args__ = (Index("idx_team_group_guard_person", "group_id", "user_tg_id", "id"),)


class TeamGroupStopWord(Base):
    """Literal rules belonging to a team group, never to an offer channel."""
    __tablename__ = "team_group_stop_words"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    group_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    text: Mapped[str] = mapped_column(Text, nullable=False)
    normalized: Mapped[str] = mapped_column(Text, nullable=False)
    # A fixed-size key also supports long phrases on PostgreSQL B-tree indexes.
    fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    added_by: Mapped[int] = mapped_column(BigInteger, nullable=False)
    added_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    __table_args__ = (
        UniqueConstraint("group_id", "fingerprint", name="uq_team_group_stop_word"),
        Index("idx_team_group_stop_words_group", "group_id", "id"),
    )


class TeamGroupMessageCase(Base):
    """Durable moderation intent, evidence and original member permissions."""
    __tablename__ = "team_group_message_cases"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    event_key: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    group_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    group_title: Mapped[str] = mapped_column(String(255), nullable=False, default="")
    user_tg_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    display_name: Mapped[str] = mapped_column(String(255), nullable=False, default="")
    username: Mapped[str] = mapped_column(String(64), nullable=False, default="")
    message_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    message_text: Mapped[str] = mapped_column(Text, nullable=False)
    matched_word: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[str] = mapped_column(String(24), nullable=False, default="review")
    deleted: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    delete_error: Mapped[str] = mapped_column(Text, nullable=False, default="")
    action_done: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    action_error: Mapped[str] = mapped_column(Text, nullable=False, default="")
    previous_permissions: Mapped[Optional[str]] = mapped_column(Text)
    previous_case_id: Mapped[Optional[int]] = mapped_column(BigInteger)
    previous_until: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    previous_restricted: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    restriction_attempted: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    applied_until: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    release_permissions: Mapped[Optional[str]] = mapped_column(Text)
    mute_until: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    # Restore a pre-existing, longer restriction after our 24-hour mute ends.
    restore_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    next_attempt_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    acted_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    acted_by: Mapped[Optional[int]] = mapped_column(BigInteger)
    __table_args__ = (
        Index("idx_team_group_message_person", "group_id", "user_tg_id", "status", "id"),
        Index("idx_team_group_message_due", "next_attempt_at", "id"),
        Index("idx_team_group_message_restore", "restore_at"),
    )


class TeamGroupLeave(Base):
    __tablename__ = "team_group_leaves"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    group_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    user_tg_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    left_update_id: Mapped[Optional[int]] = mapped_column(BigInteger, unique=True)
    left_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    reason: Mapped[Optional[str]] = mapped_column(String(40))
    # NULL: explanation is pending; empty string: explanation was skipped.
    reason_text: Mapped[Optional[str]] = mapped_column(Text)
    answered_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    notification_status: Mapped[str] = mapped_column(String(24), nullable=False, default="pending")
    __table_args__ = (
        Index("idx_team_group_leaves_user", "user_tg_id", "id"),
        Index("idx_team_group_leaves_group", "group_id", "id"),
    )


class TeamGroupInactivityAlert(Base):
    """One owner notification per continuous inactivity period in a team group."""

    __tablename__ = "team_group_inactivity_alerts"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    group_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    worker_id: Mapped[int] = mapped_column(ForeignKey("workers.id", ondelete="CASCADE"), nullable=False)
    owner_tg_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    activity_anchor_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    notified_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    bot_blocked_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    group_banned_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    __table_args__ = (
        UniqueConstraint("group_id", "worker_id", "owner_tg_id", "activity_anchor_at",
                         name="uq_team_group_inactivity_spell"),
        Index("idx_team_group_inactivity_worker", "worker_id", "group_id"),
    )


class GreetingObservedAdmin(Base):
    __tablename__ = "greeting_observed_admins"
    channel_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    user_tg_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    is_admin: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class GreetingEvent(Base):
    __tablename__ = "greeting_events"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    source_key: Mapped[str] = mapped_column(String(160), nullable=False, unique=True)
    source_kind: Mapped[str] = mapped_column(String(16), nullable=False)
    channel_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    offer_id: Mapped[Optional[int]] = mapped_column(ForeignKey("offers.id", ondelete="SET NULL"))
    user_tg_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    recipient_chat_id: Mapped[Optional[int]] = mapped_column(BigInteger)
    username: Mapped[Optional[str]] = mapped_column(String(64))
    display_name: Mapped[Optional[str]] = mapped_column(String(128))
    channel_title: Mapped[Optional[str]] = mapped_column(String(128))
    invite_link: Mapped[str] = mapped_column(Text, nullable=False, default="")
    invite_code: Mapped[str] = mapped_column(String(255), nullable=False, default="")
    event_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    deadline_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    selection_epoch: Mapped[Optional[int]] = mapped_column(Integer)
    batch_number: Mapped[Optional[int]] = mapped_column(Integer)
    batch_position: Mapped[Optional[int]] = mapped_column(Integer)
    variant_id: Mapped[Optional[int]] = mapped_column(Integer)
    text_snapshot: Mapped[Optional[str]] = mapped_column(Text)
    photo_snapshot: Mapped[Optional[str]] = mapped_column(Text)
    button_text_snapshot: Mapped[Optional[str]] = mapped_column(String(64))
    button_url_snapshot: Mapped[Optional[str]] = mapped_column(Text)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="pending")
    error_kind: Mapped[str] = mapped_column(String(48), nullable=False, default="")
    error_text: Mapped[str] = mapped_column(Text, nullable=False, default="")
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    next_attempt_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    sending_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    sent_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    telegram_message_id: Mapped[Optional[int]] = mapped_column(BigInteger)
    __table_args__ = (
        Index("idx_greeting_event_queue", "status", "next_attempt_at", "id"),
        Index("idx_greeting_event_deadline", "status", "deadline_at", "id"),
        Index("idx_greeting_event_received", "received_at", "id"),
        Index("idx_greeting_event_link_source", "invite_code", "status"),
        Index("idx_greeting_event_user_epoch", "user_tg_id", "selection_epoch"),
        Index("idx_greeting_event_offer", "offer_id", "id"),
        Index("idx_greeting_event_offer_status", "offer_id", "status", "id"),
        Index("idx_greeting_event_one_contact", "user_tg_id", unique=True,
              sqlite_where=_sql_text("status IN ('reserved','sending','sent','uncertain')"),
              postgresql_where=_sql_text("status IN ('reserved','sending','sent','uncertain')")),
    )


class GreetingContact(Base):
    __tablename__ = "greeting_contacts"
    user_tg_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    username: Mapped[Optional[str]] = mapped_column(String(64))
    first_interaction_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    last_interaction_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    interaction_count: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    can_message: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    last_error: Mapped[str] = mapped_column(String(48), nullable=False, default="")


class GreetingInteraction(Base):
    __tablename__ = "greeting_interactions"
    source_key: Mapped[str] = mapped_column(String(160), primary_key=True)
    user_tg_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    __table_args__ = (Index("idx_greeting_interaction_user", "user_tg_id", "occurred_at"),)


class GreetingCampaign(Base):
    __tablename__ = "greeting_campaigns"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    status: Mapped[str] = mapped_column(String(24), nullable=False, default="queued")
    active_slot: Mapped[Optional[int]] = mapped_column(Integer, nullable=True, unique=True)
    text: Mapped[str] = mapped_column(Text, nullable=False)
    photo_file_id: Mapped[str] = mapped_column(Text, nullable=False, default="")
    button_text: Mapped[str] = mapped_column(String(64), nullable=False, default="")
    button_url: Mapped[str] = mapped_column(Text, nullable=False, default="")
    created_by: Mapped[int] = mapped_column(BigInteger, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, server_default=func.now())
    finished_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    total_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    __table_args__ = (Index("idx_greeting_campaign_status", "status", "id"),)


class GreetingCampaignRecipient(Base):
    __tablename__ = "greeting_campaign_recipients"
    campaign_id: Mapped[int] = mapped_column(ForeignKey("greeting_campaigns.id", ondelete="CASCADE"), primary_key=True)
    user_tg_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    status: Mapped[str] = mapped_column(String(24), nullable=False, default="pending")
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    next_attempt_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    sending_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    error_kind: Mapped[str] = mapped_column(String(48), nullable=False, default="")
    sent_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    telegram_message_id: Mapped[Optional[int]] = mapped_column(BigInteger)
    __table_args__ = (Index("idx_greeting_campaign_recipient_queue", "campaign_id", "status", "next_attempt_at", "user_tg_id"),)


class AudienceCollectionConfig(Base):
    """Persistent capture policy. One row is locked when the policy changes."""

    __tablename__ = "audience_collection_config"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    mode: Mapped[str] = mapped_column(String(16), nullable=False, default="off")
    last_active_mode: Mapped[str] = mapped_column(String(16), nullable=False, default="all")
    enabled_since: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    last_cleared_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    changed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class AudienceCollectionModeChange(Base):
    __tablename__ = "audience_collection_mode_changes"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    old_mode: Mapped[str] = mapped_column(String(16), nullable=False)
    new_mode: Mapped[str] = mapped_column(String(16), nullable=False)
    old_filter: Mapped[str] = mapped_column(String(16), nullable=False)
    new_filter: Mapped[str] = mapped_column(String(16), nullable=False)
    changed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class AudienceCaptureInbox(Base):
    """Independent, durable consumer of request and actual-join facts."""

    __tablename__ = "audience_capture_inbox"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    event_key: Mapped[str] = mapped_column(String(160), unique=True, nullable=False)
    source_kind: Mapped[str] = mapped_column(String(16), nullable=False)
    channel_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    user_tg_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    username: Mapped[Optional[str]] = mapped_column(String(64))
    is_premium: Mapped[Optional[bool]] = mapped_column(Boolean)
    event_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    capture_mode: Mapped[str] = mapped_column(String(16), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="pending")
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    next_attempt_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    processed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    last_error: Mapped[str] = mapped_column(Text, nullable=False, default="")
    __table_args__ = (
        Index("idx_audience_capture_due", "status", "next_attempt_at", "id"),
        Index("idx_audience_capture_status_id", "status", "id"),
        Index("idx_audience_capture_user", "user_tg_id", "id"),
    )


class AudienceAccount(Base):
    """One exportable account per observed Telegram user."""

    __tablename__ = "audience_accounts"
    user_tg_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    username: Mapped[Optional[str]] = mapped_column(String(64))
    username_event_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    username_event_id: Mapped[Optional[int]] = mapped_column(BigInteger)
    premium_confirmed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    first_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    last_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    request_events: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    join_events: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    # NULL on databases created before provenance was recorded. The original
    # export can mark those IDs exactly without guessing from timestamps.
    legacy_imported: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    __table_args__ = (
        Index("idx_audience_account_premium", "premium_confirmed_at", "user_tg_id"),
        Index("idx_audience_account_username", "username", "user_tg_id"),
    )


class AudienceLegacyImport(Base):
    """Verified size of the old export; current accounts may exclude admins."""

    __tablename__ = "audience_legacy_import"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    source_name: Mapped[str] = mapped_column(String(180), nullable=False)
    source_total: Mapped[int] = mapped_column(BigInteger, nullable=False)
    source_named: Mapped[int] = mapped_column(BigInteger, nullable=False)
    # NULL on imports made before the source Premium flags were preserved.
    source_premium: Mapped[Optional[int]] = mapped_column(BigInteger)
    source_premium_known: Mapped[Optional[int]] = mapped_column(BigInteger)
    completed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class JoinRequestFact(Base):
    """Permanent minimal request evidence after the delivery inbox is pruned."""
    __tablename__ = "join_request_facts"
    ingest_key: Mapped[str] = mapped_column(String(64), primary_key=True)
    source_event_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    source_channel_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    user_tg_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    invite_link: Mapped[str] = mapped_column(Text, nullable=False, default="")
    invite_code: Mapped[str] = mapped_column(Text, nullable=False, default="")
    event_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    __table_args__ = (
        Index("idx_request_facts_channel_time", "source_channel_id", "event_at"),
        Index("idx_request_facts_link_lookup", "source_channel_id", "invite_code"),
        Index("idx_request_facts_code_lookup", "invite_code", "source_channel_id"),
        Index("idx_request_facts_url_lookup", "invite_link", "source_channel_id"),
        Index("idx_request_facts_person_time", "source_channel_id", "user_tg_id", "event_at"),
    )


class ObservedInviteLink(Base):
    """Shared catalog of exact Telegram invite links seen by the bot.

    The URL is deliberately retained as evidence.  A masked invite link is
    represented only on the membership event and never fabricated here.
    """

    __tablename__ = "observed_invite_links"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    channel_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    invite_link: Mapped[str] = mapped_column(Text, nullable=False)
    invite_code: Mapped[str] = mapped_column(String(255), nullable=False, default="", server_default="")
    creator_tg_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    creator_username: Mapped[str] = mapped_column(String(128), nullable=False, default="", server_default="")
    creator_name: Mapped[str] = mapped_column(String(128), nullable=False, default="", server_default="")
    creator_is_bot: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    channel_title: Mapped[str] = mapped_column(String(255), nullable=False, default="", server_default="")
    link_name: Mapped[str] = mapped_column(String(128), nullable=False, default="", server_default="")
    creates_join_request: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    is_revoked: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    link_state_observed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    link_created_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    link_expires_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    worker_offer_link_id: Mapped[Optional[int]] = mapped_column(
        ForeignKey("worker_offer_links.id", ondelete="SET NULL"), nullable=True
    )
    first_seen_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    last_seen_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    __table_args__ = (
        UniqueConstraint("channel_id", "invite_link", name="uq_observed_invite_link_channel_url"),
        Index("idx_observed_invite_links_code", "channel_id", "invite_code"),
        Index("idx_observed_invite_links_code_global", "invite_code", "channel_id"),
        Index("idx_observed_invite_links_creator", "channel_id", "creator_tg_id"),
        Index("idx_observed_invite_links_worker_link", "worker_offer_link_id"),
    )


class ChannelAdminPerson(Base):
    """Observed link creator or administrator; identity is always Telegram ID."""

    __tablename__ = "channel_admin_people"
    user_tg_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    username: Mapped[str] = mapped_column(String(64), default="", nullable=False)
    display_name: Mapped[str] = mapped_column(String(128), default="", nullable=False)
    is_bot: Mapped[Optional[bool]] = mapped_column(Boolean)
    confirmed_admin_ever: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    first_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    last_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class ChannelAdminChannel(Base):
    __tablename__ = "channel_admin_channels"
    channel_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    title: Mapped[str] = mapped_column(String(255), default="", nullable=False)
    first_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    last_scan_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    last_success_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    requested_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    last_error: Mapped[str] = mapped_column(Text, default="", nullable=False)
    scan_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)


class ChannelAdminOfferChannel(Base):
    __tablename__ = "channel_admin_offer_channels"
    channel_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)


class ChannelAdminAnalyticsConfig(Base):
    __tablename__ = "channel_admin_analytics_config"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    enabled: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    changed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    last_disabled_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))


class ChannelAdminBotAccess(Base):
    """Own bot's observed admin status; independent of offer billing stops."""

    __tablename__ = "channel_admin_bot_access"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    event_key: Mapped[str] = mapped_column(String(160), unique=True, nullable=False)
    channel_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    bot_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    is_admin: Mapped[bool] = mapped_column(Boolean, nullable=False)
    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    __table_args__ = (
        Index("idx_channel_admin_bot_access_time", "channel_id", "observed_at", "id"),
        Index("idx_channel_admin_bot_access_bot_time", "channel_id", "bot_id", "observed_at", "id"),
    )


class ChannelAdminRole(Base):
    __tablename__ = "channel_admin_roles"
    channel_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    user_tg_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    role: Mapped[str] = mapped_column(String(24), nullable=False)
    is_current: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    first_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    last_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    removed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    __table_args__ = (Index("idx_channel_admin_roles_person", "user_tg_id", "is_current"),)


class ChannelAdminRoleHistory(Base):
    __tablename__ = "channel_admin_role_history"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    channel_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    user_tg_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    old_role: Mapped[str] = mapped_column(String(24), default="", nullable=False)
    new_role: Mapped[str] = mapped_column(String(24), default="", nullable=False)
    changed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    __table_args__ = (Index("idx_channel_admin_history_person", "user_tg_id", "changed_at"),)


class ChannelAdminSourceAssignment(Base):
    """A deliberate external-source mapping, effective only for future events."""

    __tablename__ = "channel_admin_source_assignments"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    channel_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    source_kind: Mapped[str] = mapped_column(String(12), default="", nullable=False)
    source_id: Mapped[Optional[int]] = mapped_column(BigInteger)
    invite_code: Mapped[str] = mapped_column(String(255), default="", nullable=False)
    offer_id: Mapped[int] = mapped_column(Integer, nullable=False)
    effective_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    created_by_tg_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    __table_args__ = (
        Index("idx_channel_admin_assignment_link", "channel_id", "invite_code", "effective_at", "id"),
        Index("idx_channel_admin_assignment_actor", "channel_id", "source_kind", "source_id", "effective_at", "id"),
    )


class ChannelTrafficEvent(Base):
    """Immutable source observation with a separate project admission decision."""

    __tablename__ = "channel_traffic_events"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    event_key: Mapped[str] = mapped_column(String(180), unique=True, nullable=False)
    event_kind: Mapped[str] = mapped_column(String(12), nullable=False)
    channel_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    user_tg_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    event_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    offer_id: Mapped[Optional[int]] = mapped_column(Integer)
    admission: Mapped[str] = mapped_column(String(24), nullable=False)
    source_kind: Mapped[str] = mapped_column(String(12), nullable=False, default="unknown")
    source_id: Mapped[Optional[int]] = mapped_column(BigInteger)
    invite_code: Mapped[str] = mapped_column(String(255), default="", nullable=False)
    invite_link: Mapped[str] = mapped_column(Text, default="", nullable=False)
    link_quality: Mapped[str] = mapped_column(String(12), nullable=False, default="unknown")
    creator_tg_id: Mapped[Optional[int]] = mapped_column(BigInteger)
    worker_offer_link_id: Mapped[Optional[int]] = mapped_column(Integer)
    __table_args__ = (
        Index("idx_channel_traffic_project", "offer_id", "admission", "event_kind", "user_tg_id", "event_at", "id"),
        Index("idx_channel_traffic_channel", "channel_id", "event_at", "id"),
        Index("idx_channel_traffic_source", "offer_id", "source_kind", "source_id"),
        Index("idx_channel_traffic_link", "channel_id", "invite_code"),
    )


class ChannelAdminRequestWave(Base):
    """Bounded, anonymous history and the current notification latch per channel."""

    __tablename__ = "channel_admin_request_waves"
    channel_id: Mapped[int] = mapped_column(
        ForeignKey("channel_admin_channels.channel_id", ondelete="CASCADE"), primary_key=True
    )
    sampled_through: Mapped[int] = mapped_column(BigInteger, nullable=False)
    channel_wide: Mapped[Optional[bool]] = mapped_column(Boolean, default=True)
    recent_counts: Mapped[str] = mapped_column(Text, nullable=False)
    daily_peaks: Mapped[str] = mapped_column(Text, nullable=False)
    release_below: Mapped[Optional[int]] = mapped_column(Integer)
    episode_id: Mapped[Optional[int]] = mapped_column(ForeignKey("channel_admin_wave_episodes.id", ondelete="SET NULL"))


class ChannelAdminWaveEpisode(Base):
    __tablename__ = "channel_admin_wave_episodes"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    channel_id: Mapped[int] = mapped_column(
        ForeignKey("channel_admin_channels.channel_id", ondelete="CASCADE"), nullable=False
    )
    channel_title: Mapped[str] = mapped_column(String(255), nullable=False)
    started_bucket: Mapped[int] = mapped_column(BigInteger, nullable=False)
    through_bucket: Mapped[int] = mapped_column(BigInteger, nullable=False)
    finished_reason: Mapped[Optional[str]] = mapped_column(String(16))
    observed_buckets: Mapped[int] = mapped_column(Integer, nullable=False)
    confirmation_buckets: Mapped[Optional[int]] = mapped_column(Integer)
    # NULL alert_level identifies historical, external-admin-only episodes.
    alert_level: Mapped[Optional[int]] = mapped_column(Integer)
    last_alert_bucket: Mapped[Optional[int]] = mapped_column(BigInteger)
    last_alert_rate: Mapped[Optional[float]] = mapped_column()
    typical_peak: Mapped[Optional[float]] = mapped_column()
    usual: Mapped[float] = mapped_column(nullable=False)
    reference_minutes: Mapped[int] = mapped_column(Integer, nullable=False)
    seasonal: Mapped[float] = mapped_column(nullable=False)
    trained_days: Mapped[int] = mapped_column(Integer, nullable=False)
    threshold: Mapped[int] = mapped_column(Integer, nullable=False)
    first_count: Mapped[int] = mapped_column(BigInteger, nullable=False)
    second_count: Mapped[int] = mapped_column(BigInteger, nullable=False)
    peak_count: Mapped[int] = mapped_column(BigInteger, nullable=False)
    requests_count: Mapped[int] = mapped_column(BigInteger, nullable=False)
    sources: Mapped[str] = mapped_column(Text, nullable=False)
    __table_args__ = (
        UniqueConstraint("channel_id", "started_bucket", name="uq_channel_admin_wave_start"),
        Index("idx_channel_admin_wave_start", "started_bucket", "id"),
    )


class MembershipCoverage(Base):
    """Known observation quality for one channel."""

    __tablename__ = "membership_coverage"
    channel_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    status: Mapped[str] = mapped_column(
        String(24), default="healthy", server_default="healthy", nullable=False
    )
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    last_event_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    last_received_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    gap_started_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    gap_ended_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    reason: Mapped[str] = mapped_column(Text, default="", server_default="", nullable=False)
    revision: Mapped[int] = mapped_column(Integer, default=1, server_default="1", nullable=False)
    __table_args__ = (
        CheckConstraint(
            "status IN ('healthy', 'gap', 'no_rights', 'quarantine', 'unknown')",
            name="ck_membership_coverage_status",
        ),
        CheckConstraint("revision >= 1", name="ck_membership_coverage_revision"),
        Index("idx_membership_coverage_status", "status", "channel_id"),
    )


class MembershipCoverageGap(Base):
    """Immutable history interval where complete member updates were unavailable."""

    __tablename__ = "membership_coverage_gaps"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    channel_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    ended_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    reason: Mapped[str] = mapped_column(Text, default="", server_default="", nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    __table_args__ = (
        Index("idx_membership_coverage_gaps_open", "channel_id", "ended_at", "id"),
        Index("idx_membership_coverage_gaps_window", "channel_id", "started_at", "ended_at"),
    )


class MembershipReconcileJob(Base):
    """Durable, rate-limited getChatMember check for one known person."""

    __tablename__ = "membership_reconcile_jobs"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    job_key: Mapped[str] = mapped_column(String(160), nullable=False, unique=True)
    channel_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    user_tg_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    coverage_revision: Mapped[int] = mapped_column(Integer, nullable=False)
    status: Mapped[str] = mapped_column(
        String(24), default="pending", server_default="pending", nullable=False
    )
    requested_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    started_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    base_state_revision: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    observed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    observed_status: Mapped[str] = mapped_column(
        String(24), default="", server_default="", nullable=False
    )
    observed_is_member: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    observed_present: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    attempts: Mapped[int] = mapped_column(Integer, default=0, server_default="0", nullable=False)
    next_attempt_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    last_error: Mapped[str] = mapped_column(Text, default="", server_default="", nullable=False)
    completed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    __table_args__ = (
        CheckConstraint("coverage_revision >= 1", name="ck_membership_reconcile_coverage_revision"),
        CheckConstraint("attempts >= 0", name="ck_membership_reconcile_attempts"),
        CheckConstraint(
            "status IN ('pending', 'running', 'applied', 'stale', 'failed')",
            name="ck_membership_reconcile_status",
        ),
        Index(
            "idx_membership_reconcile_due",
            "status", "next_attempt_at", "requested_at", "id",
        ),
        Index(
            "idx_membership_reconcile_person",
            "channel_id", "user_tg_id", "coverage_revision", "id",
        ),
    )


class MembershipEvent(Base):
    """Append-only Telegram membership fact for the affected member."""

    __tablename__ = "membership_events"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    event_key: Mapped[str] = mapped_column(String(128), unique=True, nullable=False)
    bot_id: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0, server_default="0")
    update_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    channel_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    affected_user_tg_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    actor_tg_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    event_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    received_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    old_status: Mapped[str] = mapped_column(String(24), default="", server_default="", nullable=False)
    new_status: Mapped[str] = mapped_column(String(24), default="", server_default="", nullable=False)
    old_is_member: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    new_is_member: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    old_present: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    new_present: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    transition_kind: Mapped[str] = mapped_column(String(24), nullable=False)
    leave_reason: Mapped[str] = mapped_column(
        String(24), default="", server_default="", nullable=False
    )
    invite_link: Mapped[str] = mapped_column(Text, default="", server_default="", nullable=False)
    invite_code: Mapped[str] = mapped_column(String(255), default="", server_default="", nullable=False)
    invite_link_is_exact: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default="false", nullable=False
    )
    invite_creator_tg_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    observed_link_id: Mapped[Optional[int]] = mapped_column(
        ForeignKey("observed_invite_links.id", ondelete="SET NULL"), nullable=True
    )
    worker_offer_link_id: Mapped[Optional[int]] = mapped_column(
        ForeignKey("worker_offer_links.id", ondelete="SET NULL"), nullable=True
    )
    offer_id: Mapped[Optional[int]] = mapped_column(
        ForeignKey("offers.id", ondelete="SET NULL"), nullable=True
    )
    worker_id: Mapped[Optional[int]] = mapped_column(
        ForeignKey("workers.id", ondelete="SET NULL"), nullable=True
    )
    source_confidence: Mapped[str] = mapped_column(
        String(32), default="unknown", server_default="unknown", nullable=False
    )
    # The financial decision made for this exact join is persisted on the
    # append-only event. Person projections may be rebuilt later (for example
    # after a delayed old event), but a later worker status/rate change must
    # not silently re-price or revoke an already admitted episode.
    subscriber_rate_cents: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    subscriber_rate_version: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    subscriber_admission_eligible: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    subscriber_admission_reason: Mapped[Optional[str]] = mapped_column(String(48), nullable=True)
    subscriber_resolution_revision: Mapped[int] = mapped_column(
        Integer, default=0, server_default="0", nullable=False
    )
    via_join_request: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default="false", nullable=False
    )
    via_chat_folder_invite_link: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default="false", nullable=False
    )
    payload_json: Mapped[str] = mapped_column(Text, default="{}", server_default="{}", nullable=False)
    processed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    processing_attempts: Mapped[int] = mapped_column(
        Integer, default=0, server_default="0", nullable=False
    )
    last_processing_error: Mapped[str] = mapped_column(
        Text, default="", server_default="", nullable=False
    )
    next_processing_attempt_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    quarantined_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    __table_args__ = (
        CheckConstraint(
            "transition_kind IN ('join', 'leave', 'role_change', 'nonmember_change', 'unknown')",
            name="ck_membership_events_transition_kind",
        ),
        CheckConstraint(
            "leave_reason IN ('', 'voluntary', 'removed', 'unknown', 'reconciled_absent')",
            name="ck_membership_events_leave_reason",
        ),
        CheckConstraint(
            "subscriber_rate_cents IS NULL OR subscriber_rate_cents >= 0",
            name="ck_membership_events_subscriber_rate",
        ),
        CheckConstraint(
            "subscriber_rate_version IS NULL OR subscriber_rate_version >= 1",
            name="ck_membership_events_subscriber_rate_version",
        ),
        CheckConstraint(
            "subscriber_resolution_revision >= 0",
            name="ck_membership_events_subscriber_resolution_revision",
        ),
        CheckConstraint("processing_attempts >= 0", name="ck_membership_events_processing_attempts"),
        Index("idx_membership_events_person_order", "channel_id", "affected_user_tg_id", "event_at", "id"),
        Index("idx_membership_events_offer_time", "offer_id", "event_at", "id"),
        Index("idx_membership_events_worker_time", "worker_id", "event_at", "id"),
        Index("idx_membership_events_link", "worker_offer_link_id", "event_at", "id"),
        Index("idx_membership_events_update", "bot_id", "update_id"),
        Index(
            "idx_membership_events_pending",
            "processed_at", "quarantined_at", "next_processing_attempt_at", "received_at", "id",
        ),
    )


class MembershipState(Base):
    """Latest known membership state for one person in one channel."""

    __tablename__ = "membership_states"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    channel_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    user_tg_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    is_present: Mapped[Optional[bool]] = mapped_column(Boolean, nullable=True)
    status: Mapped[str] = mapped_column(String(24), default="", server_default="", nullable=False)
    confidence: Mapped[str] = mapped_column(
        String(24), default="event", server_default="event", nullable=False
    )
    last_event_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    last_event_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    last_received_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    unknown_since: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    revision: Mapped[int] = mapped_column(Integer, default=1, server_default="1", nullable=False)
    __table_args__ = (
        UniqueConstraint("channel_id", "user_tg_id", name="uq_membership_state_channel_user"),
        CheckConstraint("revision >= 1", name="ck_membership_state_revision"),
        Index("idx_membership_states_channel_present", "channel_id", "is_present", "user_tg_id"),
        Index("idx_membership_states_last_event", "last_event_at", "id"),
    )


class MembershipEpisode(Base):
    """One continuous observed presence interval."""

    __tablename__ = "membership_episodes"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    channel_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    user_tg_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    opening_event_id: Mapped[Optional[int]] = mapped_column(
        ForeignKey("membership_events.id", ondelete="SET NULL"), nullable=True, unique=True
    )
    closing_event_id: Mapped[Optional[int]] = mapped_column(
        ForeignKey("membership_events.id", ondelete="SET NULL"), nullable=True
    )
    joined_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    left_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    is_open: Mapped[bool] = mapped_column(Boolean, default=True, server_default="true", nullable=False)
    end_reason: Mapped[str] = mapped_column(String(24), default="", server_default="", nullable=False)
    observed_link_id: Mapped[Optional[int]] = mapped_column(
        ForeignKey("observed_invite_links.id", ondelete="SET NULL"), nullable=True
    )
    worker_offer_link_id: Mapped[Optional[int]] = mapped_column(
        ForeignKey("worker_offer_links.id", ondelete="SET NULL"), nullable=True
    )
    offer_id: Mapped[Optional[int]] = mapped_column(
        ForeignKey("offers.id", ondelete="SET NULL"), nullable=True
    )
    worker_id: Mapped[Optional[int]] = mapped_column(
        ForeignKey("workers.id", ondelete="SET NULL"), nullable=True
    )
    source_confidence: Mapped[str] = mapped_column(
        String(32), default="unknown", server_default="unknown", nullable=False
    )
    rate_cents: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    rate_version: Mapped[int] = mapped_column(Integer, default=1, server_default="1", nullable=False)
    admission_eligible: Mapped[bool] = mapped_column(Boolean, default=False, server_default="false", nullable=False)
    admission_reason: Mapped[str] = mapped_column(String(48), default="", server_default="", nullable=False)
    is_return: Mapped[bool] = mapped_column(Boolean, default=False, server_default="false", nullable=False)
    sequence_ambiguous: Mapped[bool] = mapped_column(Boolean, default=False, server_default="false", nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    __table_args__ = (
        Index("idx_membership_episodes_person", "channel_id", "user_tg_id", "joined_at", "id"),
        Index("idx_membership_episodes_offer", "offer_id", "joined_at", "id"),
        Index("idx_membership_episodes_worker_joined", "worker_id", "joined_at", "id"),
        Index("idx_membership_episodes_current", "channel_id", "user_tg_id", "is_open", "id"),
    )


class RequestMembershipLink(Base):
    """Evidence linking a recorded request to a concrete membership episode."""

    __tablename__ = "request_membership_links"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    lead_id: Mapped[int] = mapped_column(ForeignKey("leads.id", ondelete="CASCADE"), nullable=False)
    membership_episode_id: Mapped[int] = mapped_column(
        ForeignKey("membership_episodes.id", ondelete="CASCADE"), nullable=False
    )
    evidence_kind: Mapped[str] = mapped_column(String(32), nullable=False)
    confidence: Mapped[str] = mapped_column(String(24), nullable=False)
    confirmed_by_tg_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    __table_args__ = (
        UniqueConstraint("lead_id", "membership_episode_id", name="uq_request_membership_link_pair"),
        Index("idx_request_membership_links_episode", "membership_episode_id", "lead_id"),
    )


class ProjectSubscriberAcquisition(Base):
    """Immutable first-attraction cohort owner inside one project."""

    __tablename__ = "project_subscriber_acquisitions"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    offer_id: Mapped[int] = mapped_column(ForeignKey("offers.id", ondelete="CASCADE"), nullable=False)
    channel_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    user_tg_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    first_episode_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    first_worker_id: Mapped[Optional[int]] = mapped_column(ForeignKey("workers.id", ondelete="SET NULL"), nullable=True)
    first_worker_offer_link_id: Mapped[Optional[int]] = mapped_column(
        ForeignKey("worker_offer_links.id", ondelete="SET NULL"), nullable=True
    )
    source_confidence: Mapped[str] = mapped_column(String(32), nullable=False)
    acquired_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    __table_args__ = (
        UniqueConstraint("offer_id", "user_tg_id", name="uq_project_subscriber_acquisition_person"),
        Index("idx_project_subscriber_acquisition_worker", "offer_id", "first_worker_id"),
        Index("idx_project_subscriber_acquisition_link", "first_worker_offer_link_id"),
    )


class SubscriberAttributionResolution(Base):
    """Versioned source decision, including manual confirmation."""

    __tablename__ = "subscriber_attribution_resolutions"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    offer_id: Mapped[int] = mapped_column(ForeignKey("offers.id", ondelete="CASCADE"), nullable=False)
    user_tg_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    membership_episode_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    opening_event_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    worker_id: Mapped[Optional[int]] = mapped_column(ForeignKey("workers.id", ondelete="SET NULL"), nullable=True)
    worker_offer_link_id: Mapped[Optional[int]] = mapped_column(
        ForeignKey("worker_offer_links.id", ondelete="SET NULL"), nullable=True
    )
    evidence_kind: Mapped[str] = mapped_column(String(32), nullable=False)
    confidence: Mapped[str] = mapped_column(String(24), nullable=False)
    revision: Mapped[int] = mapped_column(Integer, nullable=False)
    decided_by_tg_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    comment: Mapped[str] = mapped_column(String(500), default="", server_default="", nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    __table_args__ = (
        UniqueConstraint("offer_id", "user_tg_id", "revision", name="uq_subscriber_resolution_revision"),
        Index("idx_subscriber_resolutions_opening_event", "opening_event_id", "revision"),
        Index("idx_subscriber_resolutions_current", "offer_id", "user_tg_id", "revision"),
    )


class SubscriberParticipation(Base):
    """One provisional subscriber unit candidate per offer and person."""

    __tablename__ = "subscriber_participations"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    offer_id: Mapped[int] = mapped_column(ForeignKey("offers.id", ondelete="CASCADE"), nullable=False)
    channel_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    user_tg_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    first_episode_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    current_episode_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    first_worker_id: Mapped[Optional[int]] = mapped_column(ForeignKey("workers.id", ondelete="SET NULL"), nullable=True)
    first_worker_offer_link_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    current_worker_id: Mapped[Optional[int]] = mapped_column(ForeignKey("workers.id", ondelete="SET NULL"), nullable=True)
    current_worker_offer_link_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    current_joined_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    source_confidence: Mapped[str] = mapped_column(String(32), nullable=False)
    is_present: Mapped[bool] = mapped_column(Boolean, default=True, server_default="true", nullable=False)
    is_eligible: Mapped[bool] = mapped_column(Boolean, default=False, server_default="false", nullable=False)
    is_billable: Mapped[bool] = mapped_column(Boolean, default=False, server_default="false", nullable=False)
    exclusion_reason: Mapped[str] = mapped_column(String(48), default="", server_default="", nullable=False)
    rate_cents: Mapped[int] = mapped_column(Integer, default=0, server_default="0", nullable=False)
    rate_version: Mapped[int] = mapped_column(Integer, default=1, server_default="1", nullable=False)
    latest_event_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    reentry_observed: Mapped[bool] = mapped_column(Boolean, default=False, server_default="false", nullable=False)
    revision: Mapped[int] = mapped_column(Integer, default=1, server_default="1", nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    __table_args__ = (
        UniqueConstraint("offer_id", "user_tg_id", name="uq_subscriber_participation_person"),
        CheckConstraint("rate_cents >= 0", name="ck_subscriber_participation_rate"),
        CheckConstraint("revision >= 1", name="ck_subscriber_participation_revision"),
        Index("idx_subscriber_participations_billable", "offer_id", "is_billable", "current_joined_at", "id"),
        Index("idx_subscriber_participations_worker", "offer_id", "current_worker_id", "is_billable"),
        Index("idx_subscriber_participations_link", "current_worker_offer_link_id", "is_billable"),
    )


class SubscriberProjectFinal(Base):
    """Header of the immutable remaining-at-stop subscriber set."""

    __tablename__ = "subscriber_project_finals"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    offer_id: Mapped[int] = mapped_column(ForeignKey("offers.id", ondelete="CASCADE"), nullable=False, unique=True)
    status: Mapped[str] = mapped_column(String(24), nullable=False)
    stop_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    barrier_event_id: Mapped[int] = mapped_column(BigInteger, default=0, server_default="0", nullable=False)
    financial_limit: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    quantity: Mapped[int] = mapped_column(BigInteger, default=0, server_default="0", nullable=False)
    gross_cents: Mapped[int] = mapped_column(BigInteger, default=0, server_default="0", nullable=False)
    version: Mapped[int] = mapped_column(Integer, default=1, server_default="1", nullable=False)
    correction_revision: Mapped[int] = mapped_column(Integer, default=0, server_default="0", nullable=False)
    membership_quality: Mapped[str] = mapped_column(
        String(32), default="complete_events", server_default="complete_events", nullable=False
    )
    blocking_reason: Mapped[str] = mapped_column(Text, default="", server_default="", nullable=False)
    finalized_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    stop_notification_queued_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    lifecycle_completed_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    __table_args__ = (
        CheckConstraint(
            "status IN ('finalizing', 'ready', 'review_required')",
            name="ck_subscriber_project_final_status",
        ),
        CheckConstraint("quantity >= 0", name="ck_subscriber_project_final_quantity"),
        CheckConstraint("gross_cents >= 0", name="ck_subscriber_project_final_gross"),
        CheckConstraint("version >= 1", name="ck_subscriber_project_final_version"),
        Index("idx_subscriber_project_finals_status", "status", "stop_at", "offer_id"),
    )


class SubscriberProjectFinalLine(Base):
    """Frozen person/source/rate row for a subscriber project final."""

    __tablename__ = "subscriber_project_final_lines"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    final_id: Mapped[int] = mapped_column(ForeignKey("subscriber_project_finals.id", ondelete="CASCADE"), nullable=False)
    offer_id: Mapped[int] = mapped_column(ForeignKey("offers.id", ondelete="CASCADE"), nullable=False)
    channel_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    user_tg_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    worker_id: Mapped[int] = mapped_column(ForeignKey("workers.id", ondelete="RESTRICT"), nullable=False)
    worker_offer_link_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    membership_episode_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    rate_cents: Mapped[int] = mapped_column(Integer, nullable=False)
    amount_cents: Mapped[int] = mapped_column(Integer, nullable=False)
    source_confidence: Mapped[str] = mapped_column(String(32), nullable=False)
    joined_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    final_version: Mapped[int] = mapped_column(Integer, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    __table_args__ = (
        UniqueConstraint("offer_id", "user_tg_id", name="uq_subscriber_final_line_person"),
        CheckConstraint("rate_cents >= 0", name="ck_subscriber_final_line_rate"),
        CheckConstraint("amount_cents >= 0", name="ck_subscriber_final_line_amount"),
        Index("idx_subscriber_final_lines_worker", "offer_id", "worker_id"),
        Index("idx_subscriber_final_lines_link", "offer_id", "worker_offer_link_id"),
        Index("idx_subscriber_final_lines_final", "final_id", "id"),
    )


class SubscriberCountCorrection(Base):
    """Append-only financial-only correction of a frozen subscriber result."""

    __tablename__ = "subscriber_count_corrections"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    operation_key: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    request_hash: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    offer_id: Mapped[int] = mapped_column(ForeignKey("offers.id", ondelete="CASCADE"), nullable=False)
    worker_id: Mapped[int] = mapped_column(ForeignKey("workers.id", ondelete="CASCADE"), nullable=False)
    worker_offer_link_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    baseline_count: Mapped[int] = mapped_column(BigInteger, nullable=False)
    previous_count: Mapped[int] = mapped_column(BigInteger, nullable=False)
    accepted_count: Mapped[int] = mapped_column(BigInteger, nullable=False)
    previous_amount_cents: Mapped[int] = mapped_column(BigInteger, nullable=False)
    accepted_amount_cents: Mapped[int] = mapped_column(BigInteger, nullable=False)
    correction_revision: Mapped[int] = mapped_column(Integer, nullable=False)
    reason_code: Mapped[str] = mapped_column(String(32), nullable=False)
    comment: Mapped[str] = mapped_column(String(500), default="", server_default="", nullable=False)
    admin_tg_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    __table_args__ = (
        CheckConstraint("baseline_count >= 0", name="ck_subscriber_correction_baseline"),
        CheckConstraint("accepted_count >= 0", name="ck_subscriber_correction_accepted"),
        CheckConstraint("accepted_count <= baseline_count", name="ck_subscriber_correction_within_baseline"),
        Index("idx_subscriber_corrections_scope", "offer_id", "worker_id", "worker_offer_link_id", "id"),
    )


class SubscriberFinalDiscrepancy(Base):
    """Late or ambiguous evidence that must not silently rewrite a ready final."""

    __tablename__ = "subscriber_final_discrepancies"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    offer_id: Mapped[int] = mapped_column(ForeignKey("offers.id", ondelete="CASCADE"), nullable=False)
    membership_event_id: Mapped[int] = mapped_column(
        ForeignKey("membership_events.id", ondelete="CASCADE"), nullable=False
    )
    user_tg_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    kind: Mapped[str] = mapped_column(String(32), nullable=False)
    details: Mapped[str] = mapped_column(Text, default="", server_default="", nullable=False)
    status: Mapped[str] = mapped_column(String(16), default="open", server_default="open", nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    resolved_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    resolved_by_tg_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    resolution_comment: Mapped[str] = mapped_column(Text, default="", server_default="", nullable=False)
    __table_args__ = (
        UniqueConstraint("offer_id", "membership_event_id", name="uq_subscriber_final_discrepancy_event"),
        CheckConstraint("status IN ('open', 'resolved', 'ignored')", name="ck_subscriber_final_discrepancy_status"),
        Index("idx_subscriber_final_discrepancies_open", "offer_id", "status", "id"),
    )


class WorkerUnitRate(Base):
    """Personal rate separated by financial unit."""

    __tablename__ = "worker_unit_rates"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    worker_id: Mapped[int] = mapped_column(ForeignKey("workers.id", ondelete="CASCADE"), nullable=False)
    billing_basis: Mapped[str] = mapped_column(String(24), nullable=False)
    rate_cents: Mapped[int] = mapped_column(Integer, nullable=False)
    revision: Mapped[int] = mapped_column(Integer, default=1, server_default="1", nullable=False)
    updated_by_tg_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    __table_args__ = (
        UniqueConstraint("worker_id", "billing_basis", name="uq_worker_unit_rate_basis"),
        CheckConstraint("billing_basis IN ('join_request', 'subscriber')", name="ck_worker_unit_rate_basis"),
        CheckConstraint("rate_cents >= 0", name="ck_worker_unit_rate_nonnegative"),
        Index("idx_worker_unit_rates_basis", "billing_basis", "worker_id"),
    )


class WorkerUnitRateHistory(Base):
    """Temporal worker rate rules used for delayed membership events.

    A NULL rate means that the worker returned to the offer's own price at
    ``effective_at``. The current compact setting remains in
    ``WorkerUnitRate`` for fast UI reads; this table is the immutable history.
    """

    __tablename__ = "worker_unit_rate_history"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    worker_id: Mapped[int] = mapped_column(
        ForeignKey("workers.id", ondelete="CASCADE"), nullable=False
    )
    billing_basis: Mapped[str] = mapped_column(String(24), nullable=False)
    rate_cents: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    revision: Mapped[int] = mapped_column(Integer, nullable=False)
    effective_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    updated_by_tg_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    __table_args__ = (
        UniqueConstraint(
            "worker_id", "billing_basis", "revision",
            name="uq_worker_unit_rate_history_revision",
        ),
        CheckConstraint(
            "billing_basis IN ('join_request', 'subscriber')",
            name="ck_worker_unit_rate_history_basis",
        ),
        CheckConstraint(
            "rate_cents IS NULL OR rate_cents >= 0",
            name="ck_worker_unit_rate_history_nonnegative",
        ),
        CheckConstraint("revision >= 1", name="ck_worker_unit_rate_history_revision"),
        Index(
            "idx_worker_unit_rate_history_effective",
            "worker_id", "billing_basis", "effective_at", "id",
        ),
    )


class WorkerUnitLimit(Base):
    """Optional worker-wide limit for one financial unit."""

    __tablename__ = "worker_unit_limits"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    worker_id: Mapped[int] = mapped_column(ForeignKey("workers.id", ondelete="CASCADE"), nullable=False)
    billing_basis: Mapped[str] = mapped_column(String(24), nullable=False)
    max_units: Mapped[int] = mapped_column(BigInteger, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    __table_args__ = (
        UniqueConstraint("worker_id", "billing_basis", name="uq_worker_unit_limit_basis"),
        CheckConstraint("billing_basis IN ('join_request', 'subscriber')", name="ck_worker_unit_limit_basis"),
        CheckConstraint("max_units >= 1", name="ck_worker_unit_limit_positive"),
    )


class OfferWorkerUnitLimit(Base):
    """Frozen per-offer limit for one worker and financial unit."""

    __tablename__ = "offer_worker_unit_limits"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    offer_id: Mapped[int] = mapped_column(ForeignKey("offers.id", ondelete="CASCADE"), nullable=False)
    worker_id: Mapped[int] = mapped_column(ForeignKey("workers.id", ondelete="CASCADE"), nullable=False)
    billing_basis: Mapped[str] = mapped_column(String(24), nullable=False)
    max_units: Mapped[int] = mapped_column(BigInteger, nullable=False)
    reached_count: Mapped[int] = mapped_column(BigInteger, default=0, server_default="0", nullable=False)
    reached_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    __table_args__ = (
        UniqueConstraint("offer_id", "worker_id", "billing_basis", name="uq_offer_worker_unit_limit_basis"),
        CheckConstraint("billing_basis IN ('join_request', 'subscriber')", name="ck_offer_worker_unit_limit_basis"),
        CheckConstraint("max_units >= 1", name="ck_offer_worker_unit_limit_positive"),
        Index("idx_offer_worker_unit_limits_offer", "offer_id", "billing_basis", "worker_id"),
    )


class OfferWorkerFinal(Base):
    __tablename__ = "offer_worker_finals"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    offer_id: Mapped[int] = mapped_column(ForeignKey("offers.id", ondelete="CASCADE"))
    worker_id: Mapped[int] = mapped_column(ForeignKey("workers.id", ondelete="CASCADE"))
    raw_leads: Mapped[int] = mapped_column(Integer, default=0)
    # Immutable total of the per-lead price snapshots at the exact moment the
    # offer was stopped. It is a recovery guard for older finalizations that
    # do not have their individual frozen lead rows yet.
    final_earned_cents: Mapped[int] = mapped_column(BigInteger, default=0)
    # True means immutable child rows were committed for the whole count.  It
    # avoids recounting a multi-million-row snapshot on every statistics view.
    snapshot_complete: Mapped[bool] = mapped_column(
        Boolean, default=False, server_default="false", nullable=False
    )
    # Marks that a durable "project finished" notification was created for
    # this worker after an automatic stop. It prevents duplicate pushes after
    # retries or a process restart.
    stop_notification_queued_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    __table_args__ = (
        UniqueConstraint("offer_id", "worker_id", name="uq_offer_worker_finals_offer_worker"),
        Index("idx_offer_worker_finals_offer", "offer_id"),
        Index("idx_offer_worker_finals_worker", "worker_id"),
    )


class OfferWorkerFinalLead(Base):
    """Immutable per-lead snapshot captured when an offer is stopped.

    ``Lead`` deliberately holds only the current attribution for a person in
    a channel. A later application in a new offer can therefore move that
    row. These snapshots retain the closed offer's exact count, price and
    event time for every statistics and payout screen.
    """
    __tablename__ = "offer_worker_final_leads"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    offer_id: Mapped[int] = mapped_column(ForeignKey("offers.id", ondelete="CASCADE"))
    worker_id: Mapped[int] = mapped_column(ForeignKey("workers.id", ondelete="CASCADE"))
    source_lead_id: Mapped[int] = mapped_column(BigInteger)
    user_tg_id: Mapped[int] = mapped_column(BigInteger)
    invited_by_link: Mapped[str] = mapped_column(Text, default="")
    invited_by_code: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    language_code: Mapped[Optional[str]] = mapped_column(String(16), nullable=True)
    worker_price_uah: Mapped[int] = mapped_column(Integer, default=0)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    attribution_observed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    funnel_conversion_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    __table_args__ = (
        UniqueConstraint("offer_id", "source_lead_id", name="uq_offer_worker_final_leads_offer_source"),
        Index("idx_offer_worker_final_leads_pair", "offer_id", "worker_id"),
        Index(
            "idx_final_leads_offer_worker_link",
            "offer_id",
            "worker_id",
            "invited_by_link",
        ),
        Index(
            "idx_offer_worker_final_leads_language",
            "offer_id",
            "worker_id",
            "language_code",
        ),
        Index("idx_offer_worker_final_leads_offer_created", "offer_id", "created_at"),
        Index("idx_offer_worker_final_leads_worker_created", "worker_id", "created_at"),
        Index("idx_offer_worker_final_leads_created", "created_at"),
    )


class TrafficQualityAlert(Base):
    """Durable anti-fraud alert cooldown for one offer/worker/invite link."""

    __tablename__ = "traffic_quality_alerts"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    offer_id: Mapped[int] = mapped_column(ForeignKey("offers.id", ondelete="CASCADE"), index=True)
    worker_id: Mapped[int] = mapped_column(ForeignKey("workers.id", ondelete="CASCADE"), index=True)
    link_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    invite_link: Mapped[str] = mapped_column(Text, default="")
    last_signal_type: Mapped[str] = mapped_column(
        String(24), nullable=False, default="nonstandard", server_default="nonstandard"
    )
    last_known_count: Mapped[int] = mapped_column(Integer, default=0)
    # Kept under the original column name for a non-destructive migration.  It
    # stores the count of whichever signal type was delivered most recently.
    last_nonstandard_count: Mapped[int] = mapped_column(Integer, default=0)
    last_share_bp: Mapped[int] = mapped_column(Integer, default=0)
    last_sent_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    __table_args__ = (
        UniqueConstraint(
            "offer_id",
            "worker_id",
            "link_fingerprint",
            name="uq_traffic_quality_alert_scope",
        ),
        Index("idx_traffic_quality_alert_recent", "last_sent_at", "offer_id"),
        Index(
            "idx_traffic_quality_alert_link_scope",
            "offer_id",
            "worker_id",
            "invite_link",
        ),
    )


class TrafficQualityAlertDelivery(Base):
    """One successful delivery of one anti-fraud signal version to one admin."""

    __tablename__ = "traffic_quality_alert_deliveries"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    offer_id: Mapped[int] = mapped_column(ForeignKey("offers.id", ondelete="CASCADE"), index=True)
    worker_id: Mapped[int] = mapped_column(ForeignKey("workers.id", ondelete="CASCADE"), index=True)
    link_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    signal_key: Mapped[str] = mapped_column(String(64), nullable=False)
    admin_tg_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    sent_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    __table_args__ = (
        UniqueConstraint(
            "offer_id",
            "worker_id",
            "link_fingerprint",
            "signal_key",
            "admin_tg_id",
            name="uq_traffic_quality_alert_delivery",
        ),
        Index(
            "idx_traffic_quality_alert_delivery_scope",
            "offer_id",
            "worker_id",
            "link_fingerprint",
            "signal_key",
        ),
    )


class OfferWorkerRateOverride(Base):
    """Final per-lead rate chosen for one worker after an offer is stopped.

    It is deliberately separate from the worker-wide rate and per-lead
    snapshots: this correction applies only to one closed offer and is used by
    every payout/statistics calculation for that worker and offer pair.
    """
    __tablename__ = "offer_worker_rate_overrides"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    offer_id: Mapped[int] = mapped_column(ForeignKey("offers.id", ondelete="CASCADE"))
    worker_id: Mapped[int] = mapped_column(ForeignKey("workers.id", ondelete="CASCADE"))
    rate_uah: Mapped[int] = mapped_column(Integer)
    updated_by_admin_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )
    __table_args__ = (
        UniqueConstraint("offer_id", "worker_id", name="uq_offer_worker_rate_overrides_offer_worker"),
        Index("idx_offer_worker_rate_overrides_offer", "offer_id"),
        Index("idx_offer_worker_rate_overrides_worker", "worker_id"),
    )


class OfferWorkerLinkLeadOverride(Base):
    """Current accepted-lead total for one immutable frozen invite link."""

    __tablename__ = "offer_worker_link_lead_overrides"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    offer_id: Mapped[int] = mapped_column(ForeignKey("offers.id", ondelete="CASCADE"), nullable=False)
    worker_id: Mapped[int] = mapped_column(ForeignKey("workers.id", ondelete="CASCADE"), nullable=False)
    link_key: Mapped[str] = mapped_column(String(64), nullable=False)
    worker_offer_link_id: Mapped[Optional[int]] = mapped_column(
        ForeignKey("worker_offer_links.id", ondelete="SET NULL"), nullable=True
    )
    link_url_snapshot: Mapped[str] = mapped_column(Text, default="", server_default="", nullable=False)
    link_name_snapshot: Mapped[str] = mapped_column(String(128), default="", server_default="", nullable=False)
    source_snapshot_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    final_snapshot_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    final_snapshot_created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    baseline_count: Mapped[int] = mapped_column(BigInteger, nullable=False)
    baseline_amount_cents: Mapped[int] = mapped_column(BigInteger, nullable=False)
    intrinsic_rate_cents: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    baseline_first_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    baseline_last_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True), nullable=True)
    accepted_count: Mapped[int] = mapped_column(BigInteger, nullable=False)
    revision: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1")
    updated_by_admin_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    last_correction_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False
    )
    __table_args__ = (
        UniqueConstraint(
            "offer_id", "worker_id", "link_key",
            name="uq_offer_worker_link_lead_override_scope",
        ),
        CheckConstraint("baseline_count >= 0", name="ck_link_lead_override_baseline_nonnegative"),
        CheckConstraint("baseline_amount_cents >= 0", name="ck_link_lead_override_amount_nonnegative"),
        CheckConstraint("accepted_count >= 0", name="ck_link_lead_override_accepted_nonnegative"),
        CheckConstraint("accepted_count <= baseline_count", name="ck_link_lead_override_within_baseline"),
        CheckConstraint("revision > 0", name="ck_link_lead_override_revision_positive"),
        Index("idx_link_lead_overrides_pair", "offer_id", "worker_id"),
        Index("idx_link_lead_overrides_worker", "worker_id", "offer_id"),
    )


class OfferWorkerLinkLeadSource(Base):
    """Exact frozen URL spellings replaced by one correction projection."""

    __tablename__ = "offer_worker_link_lead_sources"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    override_id: Mapped[int] = mapped_column(
        ForeignKey("offer_worker_link_lead_overrides.id", ondelete="CASCADE"), nullable=False
    )
    offer_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    worker_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    link_key: Mapped[str] = mapped_column(String(64), nullable=False)
    source_url: Mapped[str] = mapped_column(Text, nullable=False)
    __table_args__ = (
        UniqueConstraint("override_id", "source_url", name="uq_link_lead_source_url"),
        Index("idx_link_lead_sources_match", "offer_id", "worker_id", "source_url"),
        Index("idx_link_lead_sources_key", "offer_id", "worker_id", "link_key"),
    )


class OfferWorkerLinkLeadProjection(Base):
    """Stable time allocation of an accepted total over original UTC groups."""

    __tablename__ = "offer_worker_link_lead_projections"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    override_id: Mapped[int] = mapped_column(
        ForeignKey("offer_worker_link_lead_overrides.id", ondelete="CASCADE"), nullable=False
    )
    offer_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    worker_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    link_key: Mapped[str] = mapped_column(String(64), nullable=False)
    event_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    baseline_count: Mapped[int] = mapped_column(BigInteger, nullable=False)
    accepted_count: Mapped[int] = mapped_column(BigInteger, nullable=False)
    allocation_revision: Mapped[int] = mapped_column(Integer, nullable=False)
    __table_args__ = (
        UniqueConstraint("override_id", "event_at", name="uq_link_lead_projection_time"),
        CheckConstraint("baseline_count > 0", name="ck_link_lead_projection_baseline_positive"),
        CheckConstraint("accepted_count >= 0", name="ck_link_lead_projection_accepted_nonnegative"),
        CheckConstraint("allocation_revision > 0", name="ck_link_lead_projection_revision_positive"),
        Index("idx_link_lead_projection_worker_time", "worker_id", "event_at"),
        Index("idx_link_lead_projection_offer_time", "offer_id", "event_at"),
        Index("idx_link_lead_projection_scope", "offer_id", "worker_id", "link_key"),
    )


class OfferWorkerLinkLeadCorrection(Base):
    """Append-only audit history for financially significant lead corrections."""

    __tablename__ = "offer_worker_link_lead_corrections"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    operation_key: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    offer_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    worker_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    link_key: Mapped[str] = mapped_column(String(64), nullable=False)
    worker_offer_link_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    final_snapshot_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    correction_revision: Mapped[int] = mapped_column(Integer, nullable=False)
    baseline_count: Mapped[int] = mapped_column(BigInteger, nullable=False)
    previous_count: Mapped[int] = mapped_column(BigInteger, nullable=False)
    accepted_count: Mapped[int] = mapped_column(BigInteger, nullable=False)
    previous_link_amount_cents: Mapped[int] = mapped_column(BigInteger, nullable=False)
    accepted_link_amount_cents: Mapped[int] = mapped_column(BigInteger, nullable=False)
    previous_pair_count: Mapped[int] = mapped_column(BigInteger, nullable=False)
    accepted_pair_count: Mapped[int] = mapped_column(BigInteger, nullable=False)
    previous_pair_amount_cents: Mapped[int] = mapped_column(BigInteger, nullable=False)
    accepted_pair_amount_cents: Mapped[int] = mapped_column(BigInteger, nullable=False)
    rate_cents: Mapped[int] = mapped_column(Integer, nullable=False)
    rate_basis: Mapped[str] = mapped_column(String(24), nullable=False)
    reason_code: Mapped[str] = mapped_column(String(32), nullable=False)
    comment: Mapped[str] = mapped_column(String(500), default="", server_default="", nullable=False)
    admin_tg_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    admin_username: Mapped[str] = mapped_column(String(64), default="", server_default="", nullable=False)
    admin_name: Mapped[str] = mapped_column(String(160), default="", server_default="", nullable=False)
    offer_title_snapshot: Mapped[str] = mapped_column(String(128), nullable=False)
    worker_label_snapshot: Mapped[str] = mapped_column(String(160), nullable=False)
    link_url_snapshot: Mapped[str] = mapped_column(Text, default="", server_default="", nullable=False)
    link_name_snapshot: Mapped[str] = mapped_column(String(128), default="", server_default="", nullable=False)
    corrects_correction_id: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    __table_args__ = (
        CheckConstraint("baseline_count >= 0", name="ck_link_lead_correction_baseline_nonnegative"),
        CheckConstraint("previous_count >= 0", name="ck_link_lead_correction_previous_nonnegative"),
        CheckConstraint("accepted_count >= 0", name="ck_link_lead_correction_accepted_nonnegative"),
        CheckConstraint("accepted_count <= baseline_count", name="ck_link_lead_correction_within_baseline"),
        CheckConstraint("correction_revision > 0", name="ck_link_lead_correction_revision_positive"),
        Index("idx_link_lead_corrections_scope", "offer_id", "worker_id", "link_key", "id"),
        Index("idx_link_lead_corrections_pair", "offer_id", "worker_id", "id"),
        Index("idx_link_lead_corrections_admin", "admin_tg_id", "created_at"),
    )


class LeadCountCalculationRevision(Base):
    """Cross-process cache epoch for accepted-lead calculations."""

    __tablename__ = "lead_count_calculation_revision"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    revision: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0, server_default="0")
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False
    )
    __table_args__ = (
        CheckConstraint("revision >= 0", name="ck_lead_count_revision_nonnegative"),
    )


class AdminActionConfirmation(Base):
    """Short-lived, one-use authorization for destructive/financial actions."""

    __tablename__ = "admin_action_confirmations"
    token: Mapped[str] = mapped_column(String(24), primary_key=True)
    action_kind: Mapped[str] = mapped_column(String(48), nullable=False)
    admin_tg_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    subject_key: Mapped[str] = mapped_column(String(96), nullable=False)
    snapshot_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    context_json: Mapped[str] = mapped_column(Text, default="{}", nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    consumed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    __table_args__ = (
        Index(
            "idx_admin_action_confirmations_expiry",
            "consumed_at",
            "expires_at",
        ),
        Index(
            "idx_admin_action_confirmations_admin",
            "admin_tg_id",
            "action_kind",
            "created_at",
        ),
    )


class Payment(Base):
    __tablename__ = "payments"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    worker_id: Mapped[int] = mapped_column(ForeignKey("workers.id", ondelete="CASCADE"))
    # ``usdt_trc20`` is retained as the immutable address snapshot column for
    # backward compatibility; payout_network identifies how that address must
    # be used for every new and historical payment.
    # Keeps the selected immutable address.  Raw TON addresses can be 67
    # characters long ("-1:" + 64 hex chars), so TRC20's old 64-char limit
    # is not sufficient.
    usdt_trc20: Mapped[str] = mapped_column(String(128))
    payout_network: Mapped[str] = mapped_column(
        String(16), default="trc20", server_default="trc20", nullable=False
    )
    # All valid wallets available when the traffer sent the request.  The
    # administrator selects one of these immutable options immediately before
    # marking the payment as sent.
    wallets_snapshot: Mapped[str] = mapped_column(
        Text, default="[]", server_default="[]", nullable=False
    )
    amount_uah: Mapped[int] = mapped_column(BigInteger)
    status: Mapped[str] = mapped_column(String(16), default="pending")
    origin: Mapped[Optional[str]] = mapped_column(String(32), default="worker_request")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    processed_at: Mapped[Optional[datetime]] = mapped_column(DateTime(timezone=True))
    admin_id: Mapped[Optional[int]] = mapped_column(BigInteger)
    __table_args__ = (
        Index("idx_payments_status_created", "status", "created_at"),
        Index("idx_payments_status_processed", "status", "processed_at"),
        Index("idx_payments_worker_status", "worker_id", "status"),
    )

class PaymentLinkDelivery(Base):
    """Durable send reservation. Never persist the redeemable link itself."""
    __tablename__ = "payment_link_deliveries"

    payment_id: Mapped[int] = mapped_column(ForeignKey("payments.id", ondelete="CASCADE"), primary_key=True)
    url_hash: Mapped[str] = mapped_column(String(64), unique=True)
    admin_id: Mapped[int] = mapped_column(BigInteger)
    status: Mapped[str] = mapped_column(String(16))
    message_id: Mapped[Optional[int]] = mapped_column(BigInteger)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class PaymentItem(Base):
    __tablename__ = "payment_items"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    payment_id: Mapped[int] = mapped_column(ForeignKey("payments.id", ondelete="CASCADE"))
    offer_id: Mapped[int] = mapped_column(ForeignKey("offers.id", ondelete="CASCADE"))
    leads_count: Mapped[int] = mapped_column(BigInteger)
    price_uah: Mapped[int] = mapped_column(Integer)
    subtotal_uah: Mapped[int] = mapped_column(BigInteger)
    # Typed immutable snapshot for all new payment rows.  The legacy columns
    # remain populated so historical checks stay byte-for-byte compatible.
    billing_basis: Mapped[str] = mapped_column(
        String(24), default="join_request", server_default="join_request", nullable=False
    )
    quantity: Mapped[int] = mapped_column(BigInteger, default=0, server_default="0", nullable=False)
    unit_price_cents: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    subtotal_cents: Mapped[int] = mapped_column(BigInteger, default=0, server_default="0", nullable=False)
    final_version: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    correction_revision: Mapped[int] = mapped_column(Integer, default=0, server_default="0", nullable=False)
    __table_args__ = (
        CheckConstraint(
            "billing_basis IN ('join_request', 'subscriber')",
            name="ck_payment_items_billing_basis",
        ),
        CheckConstraint("quantity >= 0", name="ck_payment_items_quantity"),
        CheckConstraint("subtotal_cents >= 0", name="ck_payment_items_subtotal_cents"),
        UniqueConstraint("payment_id", "offer_id", name="uq_payment_items_payment_offer"),
        Index("idx_payment_items_payment_id", "payment_id"),
        Index("idx_payment_items_offer_id", "offer_id"),
    )

class PaymentProjectClaim(Base):
    __tablename__ = "payment_project_claims"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    payment_id: Mapped[int] = mapped_column(ForeignKey("payments.id", ondelete="CASCADE"))
    worker_id: Mapped[int] = mapped_column(ForeignKey("workers.id", ondelete="CASCADE"))
    offer_id: Mapped[int] = mapped_column(ForeignKey("offers.id", ondelete="CASCADE"))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    __table_args__ = (
        UniqueConstraint("worker_id", "offer_id", name="uq_payment_project_claim_worker_offer"),
        Index("idx_payment_project_claims_payment", "payment_id"),
        Index("idx_payment_project_claims_offer", "offer_id"),
    )

class FinancialAdjustment(Base):
    """Accounting-only correction; this is not a reward or gamification model."""

    __tablename__ = "adjustments"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    worker_id: Mapped[int] = mapped_column(ForeignKey("workers.id", ondelete="CASCADE"))
    offer_id: Mapped[Optional[int]] = mapped_column(ForeignKey("offers.id", ondelete="SET NULL"), nullable=True)
    kind: Mapped[str] = mapped_column(String(32))
    note: Mapped[str] = mapped_column(Text, default="")
    origin_unlinked: Mapped[int] = mapped_column(Integer, default=0)
    amount_uah: Mapped[int] = mapped_column(BigInteger)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    taken: Mapped[int] = mapped_column(Integer, default=0)
    payment_id: Mapped[Optional[int]] = mapped_column(ForeignKey("payments.id", ondelete="SET NULL"), nullable=True)
    # Immutable origin for system corrections created by a partial admin
    # deduction. `payment_id` may later point at the residual payout, while
    # this field keeps the original zero-check traceable and reversible.
    source_payment_id: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    __table_args__ = (
        Index("idx_adjustments_worker_open", "worker_id", "taken", "payment_id"),
        Index("idx_adjustments_offer_worker", "offer_id", "worker_id"),
        Index("idx_adjustments_source_payment", "source_payment_id"),
        CheckConstraint(
            "kind IN ('accounting_correction', 'admin_deduction', "
            "'admin_deduction_offset', 'admin_deduction_settled')",
            name="ck_adjustments_accounting_kind",
        ),
        CheckConstraint("amount_uah <> 0", name="ck_adjustments_nonzero"),
        CheckConstraint(
            "kind NOT IN ('admin_deduction', 'admin_deduction_offset') OR amount_uah < 0",
            name="ck_adjustments_deductions_negative",
        ),
        CheckConstraint(
            "kind <> 'admin_deduction_settled' OR amount_uah > 0",
            name="ck_adjustments_settled_positive",
        ),
    )

class AdminDeductionApplication(Base):
    __tablename__ = "admin_deduction_applications"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    payment_id: Mapped[int] = mapped_column(ForeignKey("payments.id", ondelete="CASCADE"))
    adjustment_id: Mapped[int] = mapped_column(ForeignKey("adjustments.id", ondelete="CASCADE"))
    amount_uah: Mapped[int] = mapped_column(BigInteger)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    __table_args__ = (
        UniqueConstraint("payment_id", "adjustment_id", name="uq_admin_deduction_app_payment_adjustment"),
        Index("idx_admin_deduction_app_payment", "payment_id"),
        Index("idx_admin_deduction_app_adjustment", "adjustment_id"),
    )

class UiState(Base):
    __tablename__ = "ui_state"
    worker_id: Mapped[int] = mapped_column(ForeignKey("workers.id", ondelete="CASCADE"), primary_key=True)
    chat_id: Mapped[int] = mapped_column(BigInteger)
    message_id: Mapped[int] = mapped_column(BigInteger)
    path: Mapped[str] = mapped_column(Text, default="[]")

def init_db():
    """Ð˜Ð½Ð¸Ñ†Ð¸Ð°Ð»Ð¸Ð·Ð¸Ñ€ÑƒÐµÑ‚ Ð±Ð°Ð·Ñƒ Ð´Ð°Ð½Ð½Ñ‹Ñ… Ð¸ Ð²ÐºÐ»ÑŽÑ‡Ð°ÐµÑ‚ WAL mode Ð´Ð»Ñ  SQLite."""
    # Register the isolated automation tables for CLI migrations as well as app startup.
    import autoresponder_models  # noqa: F401
    import recruitment_models  # noqa: F401
    import funnel_models  # noqa: F401
    Base.metadata.create_all(engine)
    # ÐšÐ Ð˜Ð¢Ð˜Ð§Ð Ðž: Ð£Ð±ÐµÐ¶Ð´Ð°ÐµÐ¼Ñ Ñ , Ñ‡Ñ‚Ð¾ WAL mode Ð²ÐºÐ»ÑŽÑ‡ÐµÐ½ Ð´Ð»Ñ  Ñ Ð¸Ð½Ñ…Ñ€Ð¾Ð½Ð½Ð¾Ð³Ð¾ engine
    if is_sqlite_database:
        try:
            with engine.begin() as conn:
                conn.execute(_sql_text("PRAGMA journal_mode=WAL"))
                conn.execute(_sql_text("PRAGMA synchronous=FULL"))
                conn.execute(_sql_text("PRAGMA busy_timeout=30000"))
                conn.execute(_sql_text("PRAGMA wal_autocheckpoint=1000"))
        except Exception:
            pass  # Ð˜Ð³Ð½Ð¾Ñ€Ð¸Ñ€ÑƒÐµÐ¼ Ð¾ÑˆÐ¸Ð±ÐºÐ¸, event listener ÑƒÐ¶Ðµ ÑƒÑÑ‚Ð°Ð½Ð¾Ð²Ð¸Ð» WAL mode

async def async_init_db():
    """Async version of init_db for async operations.
    
    ÐšÐ Ð˜Ð¢Ð˜Ð§ÐÐž: Ð¢Ð°ÐºÐ¶Ðµ Ð²ÐºÐ»ÑŽÑ‡Ð°ÐµÑ‚ WAL mode Ð´Ð»Ñ async engine Ð¿Ñ€Ð¸ Ð¸Ð½Ð¸Ñ†Ð¸Ð°Ð»Ð¸Ð·Ð°Ñ†Ð¸Ð¸.
    """
    import autoresponder_models  # noqa: F401
    import recruitment_models  # noqa: F401
    import funnel_models  # noqa: F401
    async with async_engine.begin() as conn:
        # Ð’ÐºÐ»ÑŽÑ‡Ð°ÐµÐ¼ WAL mode Ð´Ð»Ñ async engine
        if is_sqlite_database:
            await conn.execute(_sql_text("PRAGMA journal_mode=WAL"))
            await conn.execute(_sql_text("PRAGMA synchronous=FULL"))
            await conn.execute(_sql_text("PRAGMA busy_timeout=30000"))
            await conn.execute(_sql_text("PRAGMA wal_autocheckpoint=1000"))
        await conn.run_sync(Base.metadata.create_all)

def session():
    """Ð¡Ð¾Ð·Ð´Ð°ÐµÑ‚ Ð½Ð¾Ð²ÑƒÑŽ ÑÐµÑÑÐ¸ÑŽ Ð‘Ð”. 
    Ð’ÐÐ–ÐÐž: Ð’ÑÐµÐ³Ð´Ð° Ð¸ÑÐ¿Ð¾Ð»ÑŒÐ·ÑƒÐ¹Ñ‚Ðµ Ñ context manager: with session() as s:
    Ð­Ñ‚Ð¾ Ð³Ð°Ñ€Ð°Ð½Ñ‚Ð¸Ñ€ÑƒÐµÑ‚ Ð¿Ñ€Ð°Ð²Ð¸Ð»ÑŒÐ½Ð¾Ðµ Ð·Ð°ÐºÑ€Ñ‹Ñ‚Ð¸Ðµ ÑÐµÑÑÐ¸Ð¸ Ð´Ð°Ð¶Ðµ Ð¿Ñ€Ð¸ Ð¸ÑÐºÐ»ÑŽÑ‡ÐµÐ½Ð¸ÑÑ….
    
    Ð”Ð»Ñ Ð¾Ð±Ñ€Ð°Ð±Ð¾Ñ‚ÐºÐ¸ Ð¾ÑˆÐ¸Ð±Ð¾Ðº 'database is locked' Ð¸ÑÐ¿Ð¾Ð»ÑŒÐ·ÑƒÐ¹Ñ‚Ðµ safe_session() Ð²Ð¼ÐµÑÑ‚Ð¾ session().
    """
    return SessionLocal()

# ========== SAFE SESSION WITH RETRY LOGIC ==========

from contextlib import contextmanager

@contextmanager
def safe_session(max_retries: int = 3, delay: float = 0.1, backoff: float = 2.0):
    """Безопасный контекстный менеджер с rollback/close.

    Прозрачно ретраить произвольный блок `with ... as s:` небезопасно: к моменту
    повторной попытки часть побочных эффектов за пределами БД уже могла произойти.
    Поэтому helper гарантирует корректный rollback/close и честно пробрасывает
    ошибку наружу для явного повторного запуска на уровне вызывающего кода.
    """
    _ = (max_retries, delay, backoff)
    s = SessionLocal()
    try:
        yield s
    except OperationalError:
        try:
            s.rollback()
        except Exception:
            pass
        raise
    except Exception:
        try:
            s.rollback()
        except Exception:
            pass
        raise
    finally:
        try:
            s.close()
        except Exception:
            pass

from contextlib import asynccontextmanager

@asynccontextmanager
async def async_session():
    """Async session context manager.
    
    Usage:
        async with async_session() as s:
            result = await s.execute(select(Worker).where(Worker.tg_id == tg_id))
            worker = result.scalar_one_or_none()
            await s.commit()
    """
    async with AsyncSessionLocal() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise


def begin_sqlite_immediate(session_obj) -> None:
    """Reserve SQLite's writer lock before the first read in a mutating session."""
    bind = session_obj.get_bind() if hasattr(session_obj, "get_bind") else None
    if bind is None or str(getattr(bind.dialect, "name", "")).lower() != "sqlite":
        return
    connection = session_obj.connection()
    raw = getattr(connection, "connection", None)
    driver = getattr(raw, "driver_connection", None)
    if not bool(getattr(driver, "in_transaction", False)):
        connection.exec_driver_sql("BEGIN IMMEDIATE")


def is_db_lock_error(exc: Exception) -> bool:
    """Recognize transient lock/deadlock errors without retrying unrelated failures."""
    original = getattr(exc, "orig", None)
    sqlstate = getattr(original, "sqlstate", None) or getattr(original, "pgcode", None)
    if sqlstate:
        return str(sqlstate) in {"40P01", "40001", "55P03"}
    message = str(original or exc).lower()
    return any(phrase in message for phrase in (
        "database is locked", "database table is locked", "database schema is locked",
    ))


def run_with_db_lock_retry(operation, *, max_attempts: int = 6):
    """Retry a self-contained DB transaction on transient SQLite/PG lock conflicts."""
    attempts = max(int(max_attempts), 1)
    for attempt in range(1, attempts + 1):
        try:
            return operation()
        except OperationalError as exc:
            if attempt >= attempts or not is_db_lock_error(exc):
                raise
            time.sleep(min(1.0, 0.05 * (2 ** min(attempt - 1, 4))))


def _migrate_worker_offer_links_remove_unique():
    try:
        with engine.begin() as con:
            idx_list = con.exec_driver_sql("PRAGMA index_list(worker_offer_links)").fetchall()
            unique_idx_names = []
            for row in idx_list:
                name = row[1]; unique = row[2]
                if unique != 1: 
                    continue
                cols = con.exec_driver_sql(f"PRAGMA index_info({name})").fetchall()
                colnames = [c[2] for c in cols]
                if set(colnames) == {"worker_id","offer_id"}:
                    unique_idx_names.append(name)
            
            if not unique_idx_names:
                return

            # ÐŸÑ€Ð¾Ð²ÐµÑ€ÑÐµÐ¼, ÐµÑÑ‚ÑŒ Ð»Ð¸ invite_code Ð² Ñ‚ÐµÐºÑƒÑ‰ÐµÐ¹ Ñ‚Ð°Ð±Ð»Ð¸Ñ†Ðµ, Ñ‡Ñ‚Ð¾Ð±Ñ‹ ÑÐ¾Ñ…Ñ€Ð°Ð½Ð¸Ñ‚ÑŒ Ð´Ð°Ð½Ð½Ñ‹Ðµ
            cols_info = con.exec_driver_sql("PRAGMA table_info(worker_offer_links)").fetchall()
            col_names = [c[1] for c in cols_info]
            has_invite_code = 'invite_code' in col_names
            has_creation_request_key = 'creation_request_key' in col_names
            has_is_active = 'is_active' in col_names
            has_revoked_at = 'revoked_at' in col_names
            has_last_checked_at = 'last_checked_at' in col_names
            has_last_check_error = 'last_check_error' in col_names

            # Ð¡Ð¾Ð·Ð´Ð°ÐµÐ¼ Ñ‚Ð°Ð±Ð»Ð¸Ñ†Ñƒ ÑÑ€Ð°Ð·Ñƒ Ñ Ð½ÑƒÐ¶Ð½Ð¾Ð¹ ÑÑ‚Ñ€ÑƒÐºÑ‚ÑƒÑ€Ð¾Ð¹ (Ð²ÐºÐ»ÑŽÑ‡Ð°Ñ invite_code)
            con.exec_driver_sql("""
                CREATE TABLE IF NOT EXISTS worker_offer_links_new (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    worker_id INTEGER NOT NULL REFERENCES workers(id) ON DELETE CASCADE,
                    offer_id INTEGER NOT NULL REFERENCES offers(id) ON DELETE CASCADE,
                    invite_link TEXT NOT NULL,
                    link_name VARCHAR(128) NOT NULL,
                    invite_code TEXT NOT NULL DEFAULT '',
                    creation_request_key VARCHAR(128),
                    is_active INTEGER NOT NULL DEFAULT 1,
                    revoked_at DATETIME,
                    last_checked_at DATETIME,
                    last_check_error VARCHAR(128) NOT NULL DEFAULT '',
                    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
                )
            """)

            invite_code_expr = "invite_code" if has_invite_code else "''"
            request_key_expr = "creation_request_key" if has_creation_request_key else "NULL"
            is_active_expr = "COALESCE(is_active, 1)" if has_is_active else "1"
            revoked_at_expr = "revoked_at" if has_revoked_at else "NULL"
            last_checked_at_expr = "last_checked_at" if has_last_checked_at else "NULL"
            last_check_error_expr = "COALESCE(last_check_error, '')" if has_last_check_error else "''"
            con.exec_driver_sql(f"""
                INSERT INTO worker_offer_links_new(
                    id, worker_id, offer_id, invite_link, link_name,
                    invite_code, creation_request_key, is_active, revoked_at,
                    last_checked_at, last_check_error, created_at
                )
                SELECT
                    id, worker_id, offer_id, invite_link, link_name,
                    {invite_code_expr}, {request_key_expr}, {is_active_expr},
                    {revoked_at_expr}, {last_checked_at_expr},
                    {last_check_error_expr}, created_at
                FROM worker_offer_links
            """)

            con.exec_driver_sql("DROP TABLE worker_offer_links")
            con.exec_driver_sql("ALTER TABLE worker_offer_links_new RENAME TO worker_offer_links")
            con.exec_driver_sql("CREATE INDEX IF NOT EXISTS idx_wol_worker_offer ON worker_offer_links(worker_id, offer_id)")
    except Exception as e:
        logging.error(f"Migration error: {e}")
        raise


def _cleanup_worker_offer_links_duplicates():
    """Ð£Ð´Ð°Ð»ÑÐµÑ‚ Ð´ÑƒÐ±Ð»Ð¸ÐºÐ°Ñ‚Ñ‹ ÑÑÑ‹Ð»Ð¾Ðº, Ñ‡Ñ‚Ð¾Ð±Ñ‹ ÑÑ‚Ð°Ñ‚Ð¸ÑÑ‚Ð¸ÐºÐ° Ð½Ðµ Ð·Ð°Ð²Ñ‹ÑˆÐ°Ð»Ð°ÑÑŒ.
    
    ÐšÐ Ð˜Ð¢Ð˜Ð§ÐÐž:
    - Ð’ `app.py` Ð¸Ñ‚Ð¾Ð³ Ð¿Ð¾ ÑÑÑ‹Ð»ÐºÐ°Ð¼ Ñ€Ð°Ð½ÑŒÑˆÐµ ÑÑ‡Ð¸Ñ‚Ð°Ð»ÑÑ ÑÑƒÐ¼Ð¼Ð¾Ð¹ Ð¿Ð¾ ÑÑ‚Ñ€Ð¾ÐºÐ°Ð¼ worker_offer_links.
      Ð•ÑÐ»Ð¸ `invite_link` Ð´ÑƒÐ±Ð»Ð¸Ñ€ÑƒÐµÑ‚ÑÑ, Ð¸Ñ‚Ð¾Ð³ Ð¼Ð¾Ð¶ÐµÑ‚ Ð·Ð°Ð²Ñ‹ÑˆÐ°Ñ‚ÑŒÑÑ.
    - Ð’ `_process_lead_sync` Ð¿Ð¾Ð¸ÑÐº Ð²Ð»Ð°Ð´ÐµÐ»ÑŒÑ†Ð° ÑÑÑ‹Ð»ÐºÐ¸ Ð¸Ð´ÐµÑ‚ Ð¿Ð¾ invite_link, Ð¿Ð¾ÑÑ‚Ð¾Ð¼Ñƒ
      `invite_link` Ð´Ð¾Ð»Ð¶ÐµÐ½ Ð±Ñ‹Ñ‚ÑŒ ÑƒÐ½Ð¸ÐºÐ°Ð»ÑŒÐ½Ñ‹Ð¼.
    """
    import logging
    try:
        with engine.begin() as con:
            # ÐÐ¾Ñ€Ð¼Ð°Ð»Ð¸Ð·ÑƒÐµÐ¼ invite_link (ÑƒÐ±Ð¸Ñ€Ð°ÐµÐ¼ Ð¿Ñ€Ð¾Ð±ÐµÐ»Ñ‹), Ñ‡Ñ‚Ð¾Ð±Ñ‹ Ð´ÐµÐ´ÑƒÐ¿ Ð±Ñ‹Ð» ÐºÐ¾Ñ€Ñ€ÐµÐºÑ‚Ð½Ñ‹Ð¼
            try:
                con.exec_driver_sql("""
                    UPDATE worker_offer_links
                    SET invite_link = TRIM(invite_link)
                    WHERE invite_link IS NOT NULL AND invite_link <> TRIM(invite_link)
                """)
            except Exception:
                pass

            dup_cnt = con.exec_driver_sql("""
                SELECT COUNT(*) FROM (
                    SELECT offer_id, invite_link, COUNT(*) AS cnt
                    FROM worker_offer_links
                    WHERE invite_link IS NOT NULL AND TRIM(invite_link) <> ''
                    GROUP BY offer_id, invite_link
                    HAVING cnt > 1
                )
            """).fetchone()
            groups = dup_cnt[0] if dup_cnt else 0
            if groups <= 0:
                return

            logging.warning(f"[worker_offer_links] Найдено {groups} групп дублей invite_link, запускаю очистку.")
            res = con.exec_driver_sql("""
                DELETE FROM worker_offer_links
                WHERE invite_link IS NOT NULL
                  AND TRIM(invite_link) <> ''
                  AND id NOT IN (
                    SELECT MAX(id)
                    FROM worker_offer_links
                    WHERE invite_link IS NOT NULL AND TRIM(invite_link) <> ''
                    GROUP BY offer_id, invite_link
                )
            """)
            logging.info(f"[worker_offer_links] Удалено {res.rowcount} дублей для консистентной статистики.")
    except Exception as e:
        logging.error(f"[worker_offer_links] Ошибка при очистке дублей: {e}", exc_info=True)
        raise


def _migrate_worker_offer_links_add_unique_invite_link():
    """Ð”Ð¾Ð±Ð°Ð²Ð»ÑÐµÑ‚ ÑƒÐ½Ð¸ÐºÐ°Ð»ÑŒÐ½Ð¾ÑÑ‚ÑŒ (offer_id, invite_link) Ð² worker_offer_links.
    
    Ð­Ñ‚Ð¾ Ð¿Ñ€ÐµÐ´Ð¾Ñ‚Ð²Ñ€Ð°Ñ‰Ð°ÐµÑ‚:
    - Ð´Ð²Ð¾Ð¹Ð½Ð¾Ðµ Ð¾Ñ‚Ð¾Ð±Ñ€Ð°Ð¶ÐµÐ½Ð¸Ðµ Ð¸ Ð·Ð°Ð²Ñ‹ÑˆÐµÐ½Ð¸Ðµ ÑÑ‚Ð°Ñ‚Ð¸ÑÑ‚Ð¸ÐºÐ¸ Ð¿Ð¾ ÑÑÑ‹Ð»ÐºÐ°Ð¼
    - Ð½ÐµÐ¾Ð´Ð½Ð¾Ð·Ð½Ð°Ñ‡Ð½Ð¾Ðµ ÑÐ¾Ð¿Ð¾ÑÑ‚Ð°Ð²Ð»ÐµÐ½Ð¸Ðµ ÑÑÑ‹Ð»ÐºÐ¸ Ñ Ñ€Ð°Ð±Ð¾Ñ‚Ð½Ð¸ÐºÐ¾Ð¼ Ð² _process_lead_sync
    """
    import logging
    try:
        _cleanup_worker_offer_links_duplicates()
        with engine.begin() as con:
            idx_list = con.exec_driver_sql("PRAGMA index_list(worker_offer_links)").fetchall()
            idx_names = [row[1] for row in idx_list]

            # Ð•ÑÐ»Ð¸ Ñ€Ð°Ð½ÐµÐµ Ð±Ñ‹Ð» ÑÐ¾Ð·Ð´Ð°Ð½ Ð³Ð»Ð¾Ð±Ð°Ð»ÑŒÐ½Ñ‹Ð¹ unique Ð¿Ð¾ invite_link, ÑƒÐ±Ð¸Ñ€Ð°ÐµÐ¼ ÐµÐ³Ð¾:
            # Ð¾Ð½ Ð¼Ð¾Ð¶ÐµÑ‚ Ð»Ð¾Ð¼Ð°Ñ‚ÑŒ Ð¿Ð¾Ð´ÑÑ‡ÐµÑ‚ Ð»Ð¸Ð´Ð¾Ð², ÐµÑÐ»Ð¸ Ð² Ð±Ð°Ð·Ðµ ÐµÑÑ‚ÑŒ Ð½ÐµÑÐºÐ¾Ð»ÑŒÐºÐ¾ offer Ð½Ð° Ð¾Ð´Ð¸Ð½ channel_id.
            if "idx_wol_invite_link_unique" in idx_names:
                try:
                    con.exec_driver_sql("DROP INDEX IF EXISTS idx_wol_invite_link_unique")
                    logging.info("[worker_offer_links] Удален индекс idx_wol_invite_link_unique, заменяю его на offer_id+invite_link.")
                except Exception:
                    pass

            # Older releases used a regular unique index.  It also made empty
            # placeholder rows unique, although they have no attribution value.
            # Rebuild it once as a partial index: only real invite links must be
            # unique inside an offer.
            existing_index_sql_row = con.exec_driver_sql(
                "SELECT sql FROM sqlite_master "
                "WHERE type = 'index' AND name = 'idx_wol_offer_invite_link_unique'"
            ).fetchone()
            existing_index_sql = (
                str(existing_index_sql_row[0] or "").lower()
                if existing_index_sql_row
                else ""
            )
            needs_partial_index = (
                "idx_wol_offer_invite_link_unique" not in idx_names
                or "where invite_link is not null" not in existing_index_sql
            )
            if needs_partial_index:
                try:
                    con.exec_driver_sql(
                        "DROP INDEX IF EXISTS idx_wol_offer_invite_link_unique"
                    )
                    con.exec_driver_sql("""
                        CREATE UNIQUE INDEX idx_wol_offer_invite_link_unique
                        ON worker_offer_links(offer_id, invite_link)
                        WHERE invite_link IS NOT NULL AND TRIM(invite_link) <> ''
                    """)
                    logging.info(
                        "[worker_offer_links] Создан частичный уникальный индекс "
                        "idx_wol_offer_invite_link_unique."
                    )
                except Exception as e:
                    logging.error(f"[worker_offer_links] Не удалось создать уникальный индекс offer_id+invite_link: {e}", exc_info=True)
                    raise
    except Exception as e:
        logging.error(f"[worker_offer_links] Ошибка миграции уникального invite_link: {e}", exc_info=True)
        raise


    # Invite-code columns migration
    try:
        with engine.begin() as con:
            cols_wol = [r[1] for r in con.exec_driver_sql('PRAGMA table_info(worker_offer_links)').fetchall()]
            if 'invite_code' not in cols_wol:
                con.exec_driver_sql("ALTER TABLE worker_offer_links ADD COLUMN invite_code TEXT DEFAULT ''")
            con.exec_driver_sql(
                "CREATE INDEX IF NOT EXISTS idx_wol_invite_link_lookup "
                "ON worker_offer_links(invite_link)"
            )
            con.exec_driver_sql(
                "CREATE INDEX IF NOT EXISTS idx_wol_invite_code_lookup "
                "ON worker_offer_links(invite_code)"
            )
            cols_leads = [r[1] for r in con.exec_driver_sql('PRAGMA table_info(leads)').fetchall()]
            if 'invited_by_code' not in cols_leads:
                con.exec_driver_sql("ALTER TABLE leads ADD COLUMN invited_by_code TEXT DEFAULT ''")
    except Exception:
        pass

    ensure_schema_settings()

    with engine.begin() as con:
        con.exec_driver_sql("""
        CREATE TABLE IF NOT EXISTS profiles (
            tg_id BIGINT PRIMARY KEY
        )
        """)
        cols_p = [r[1] for r in con.exec_driver_sql('PRAGMA table_info(profiles)').fetchall()]
        if 'usdt_trc20' not in cols_p:
            con.exec_driver_sql("ALTER TABLE profiles ADD COLUMN usdt_trc20 TEXT DEFAULT ''")
        if 'usdt_bep20' not in cols_p:
            con.exec_driver_sql("ALTER TABLE profiles ADD COLUMN usdt_bep20 TEXT DEFAULT ''")
        if 'usdt_ton' not in cols_p:
            con.exec_driver_sql("ALTER TABLE profiles ADD COLUMN usdt_ton TEXT DEFAULT ''")
        if 'preferred_usdt_network' not in cols_p:
            con.exec_driver_sql(
                "ALTER TABLE profiles ADD COLUMN preferred_usdt_network VARCHAR(16) DEFAULT 'trc20'"
            )
        cols = [r[1] for r in con.exec_driver_sql('PRAGMA table_info(offers)').fetchall()]
        add_cols = {
            'payment_enabled': "INTEGER DEFAULT 1",  # Ð Ð°Ð·Ñ€ÐµÑˆÐ¸Ñ‚ÑŒ Ð¿Ð¾Ð´Ð°Ñ‡Ñƒ Ð½Ð° Ð¾Ð¿Ð»Ð°Ñ‚Ñƒ Ð¿Ð¾ ÑƒÐ¼Ð¾Ð»Ñ‡Ð°Ð½Ð¸ÑŽ
        }
        for col, ddl in add_cols.items():
            if col not in cols:
                con.exec_driver_sql(f"ALTER TABLE offers ADD COLUMN {col} {ddl}")

def get_profile(tg_id: int) -> dict:
    ensure_schema()
    with session() as s:
        profile = s.get(Profile, int(tg_id))
        if profile is not None:
            return {
                "usdt_trc20": str(profile.usdt_trc20 or ""),
                "usdt_bep20": str(profile.usdt_bep20 or ""),
                "usdt_ton": str(profile.usdt_ton or ""),
                "preferred_usdt_network": str(profile.preferred_usdt_network or "trc20"),
            }
        worker = s.scalar(select(Worker).where(Worker.tg_id == int(tg_id)))
        return {
            "usdt_trc20": str(getattr(worker, "payout_method", "") or ""),
            "usdt_bep20": "",
            "usdt_ton": "",
            "preferred_usdt_network": "trc20",
        }

    """ÐŸÐ¾Ð»ÑƒÑ‡Ð°ÐµÑ‚ Ð¿Ñ€Ð¾Ñ„Ð¸Ð»ÑŒ Ñ€Ð°Ð±Ð¾Ñ‚Ð½Ð¸ÐºÐ°. Ð¡Ð¾Ð·Ð´Ð°ÐµÑ‚ Ñ‚Ð°Ð±Ð»Ð¸Ñ†Ñƒ ÐµÑÐ»Ð¸ ÐµÑ‘ Ð½ÐµÑ‚."""
    try:
        _migrate_profiles_table()
        with engine.begin() as con:
            try:
                row = con.exec_driver_sql(
                    "SELECT usdt_trc20 FROM profiles WHERE tg_id = ?",
                    (tg_id,)
                ).fetchone()
                if row:
                    return {'usdt_trc20': row[0] or ''}
            except Exception:
                pass
    except Exception:
        pass
    # Fallback: retain the mirrored requisites stored on Worker when the
    # profile row is missing or the lightweight profile read fails.
    with session() as s:
        w = s.scalar(select(Worker).where(Worker.tg_id == tg_id))
        return {'usdt_trc20': str(getattr(w, "payout_method", "") or "")}

def set_requisites(
    tg_id: int,
    usdt_trc20: str | None = None,
    usdt_bep20: str | None = None,
    usdt_ton: str | None = None,
    preferred_usdt_network: str | None = None,
) -> None:
    ensure_schema()
    with session() as s:
        profile = s.get(Profile, int(tg_id))
        if profile is None:
            profile = Profile(
                tg_id=int(tg_id),
                usdt_trc20="",
                usdt_bep20="",
                usdt_ton="",
                preferred_usdt_network="trc20",
            )
        if usdt_trc20 is not None:
            profile.usdt_trc20 = str(usdt_trc20)
        if usdt_bep20 is not None:
            profile.usdt_bep20 = str(usdt_bep20)
        if usdt_ton is not None:
            profile.usdt_ton = str(usdt_ton)
        if preferred_usdt_network is not None:
            normalized_network = str(preferred_usdt_network or "").strip().lower()
            if normalized_network not in {"trc20", "bep20", "ton"}:
                raise ValueError("unsupported USDT payout network")
            profile.preferred_usdt_network = normalized_network
        s.add(profile)

        worker = s.scalar(select(Worker).where(Worker.tg_id == int(tg_id)))
        if worker is not None and usdt_trc20 is not None:
            worker.payout_method = str(usdt_trc20)
            s.add(worker)
        s.commit()
    return

    with engine.begin() as con:
        cols = [r[1] for r in con.exec_driver_sql('PRAGMA table_info(profiles)').fetchall()]
        if 'usdt_trc20' not in cols:
            con.exec_driver_sql("ALTER TABLE profiles ADD COLUMN usdt_trc20 TEXT DEFAULT ''")
        con.exec_driver_sql("INSERT OR IGNORE INTO profiles(tg_id) VALUES(?)", (tg_id,))
        if usdt_trc20 is not None:
            con.exec_driver_sql("UPDATE profiles SET usdt_trc20=? WHERE tg_id=?", (usdt_trc20, tg_id))
    try:
        with session() as s:
            worker = s.scalar(select(Worker).where(Worker.tg_id == tg_id))
            if worker:
                if usdt_trc20 is not None:
                    worker.payout_method = usdt_trc20
                s.add(worker)
                s.commit()
    except Exception:
        pass


def total_paid(tg_id: int) -> int:
    with session() as s:
        w = s.scalar(select(Worker).where(Worker.tg_id == tg_id))
        if not w:
            return 0
        total = s.scalar(select(func.coalesce(func.sum(Payment.amount_uah), 0)).where(Payment.worker_id == w.id, Payment.status == "paid"))
        return int((total or 0) // 100)


class Profile(Base):
    __tablename__ = "profiles"
    tg_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    usdt_trc20: Mapped[str] = mapped_column(Text, default="", nullable=False)
    usdt_bep20: Mapped[str] = mapped_column(Text, default="", nullable=False)
    usdt_ton: Mapped[str] = mapped_column(Text, default="", nullable=False)
    preferred_usdt_network: Mapped[str] = mapped_column(
        String(16), default="trc20", server_default="trc20", nullable=False
    )


class Setting(Base):
    __tablename__ = "settings"
    id = Column(Integer, primary_key=True)
    key = Column(String(64), unique=True, nullable=False)
    value = Column(Text, nullable=False, default="")

def ensure_schema_settings():
    Setting.__table__.create(engine, checkfirst=True)


def _migrate_prices_to_cents():
    import logging
    try:
        with engine.begin() as con:
            con.exec_driver_sql("CREATE TABLE IF NOT EXISTS settings (id INTEGER PRIMARY KEY AUTOINCREMENT, key TEXT UNIQUE, value TEXT)")
            flag = con.exec_driver_sql("SELECT value FROM settings WHERE key='prices_in_cents'").fetchone()
            if flag and flag[0] == '1':
                return

            # ÐŸÑ€Ð¾Ð²ÐµÑ€ÑÐµÐ¼ Ð½Ð°Ð»Ð¸Ñ‡Ð¸Ðµ Ñ‚Ð°Ð±Ð»Ð¸Ñ†, Ñ‡Ñ‚Ð¾Ð±Ñ‹ Ð½Ðµ Ð¿Ð°Ð´Ð°Ñ‚ÑŒ Ð½Ð° UPDATE
            table_names = {
                r[0] for r in con.exec_driver_sql(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            }

            # Ð£Ð¼Ð½Ð¾Ð¶Ð°ÐµÐ¼ Ñ†ÐµÐ½Ñ‹ Ð¸ ÑÑƒÐ¼Ð¼Ñ‹ Ð½Ð° 100, Ñ‡Ñ‚Ð¾Ð±Ñ‹ Ð¿ÐµÑ€ÐµÐ¹Ñ‚Ð¸ Ðº Ñ…Ñ€Ð°Ð½ÐµÐ½Ð¸ÑŽ Ð² ÐºÐ¾Ð¿ÐµÐ¹ÐºÐ°Ñ…
            if "offers" in table_names:
                con.exec_driver_sql("UPDATE offers SET price_uah = price_uah * 100")
            if "payment_items" in table_names:
                con.exec_driver_sql("UPDATE payment_items SET price_uah = price_uah * 100")
                con.exec_driver_sql("UPDATE payment_items SET subtotal_uah = subtotal_uah * 100")
            if "payments" in table_names:
                con.exec_driver_sql("UPDATE payments SET amount_uah = amount_uah * 100")
            if "adjustments" in table_names:
                con.exec_driver_sql("UPDATE adjustments SET amount_uah = amount_uah * 100")

            con.exec_driver_sql("INSERT OR REPLACE INTO settings(key,value) VALUES('prices_in_cents','1')")
    except Exception as e:
        logging.error(f"[money_migration] Ошибка миграции цен в копейки: {e}", exc_info=True)

def get_setting(key: str, default: str|None=None) -> str|None:
    ensure_schema()
    with session() as s:
        value = s.scalar(select(Setting.value).where(Setting.key == str(key)))
        return str(value) if value is not None else default

def set_setting(key: str, value: str) -> None:
    ensure_schema()
    if not is_sqlite_database:
        from sqlalchemy.dialects.postgresql import insert as pg_insert
        with session() as s:
            stmt = (
                pg_insert(Setting)
                .values(key=str(key), value=str(value))
                .on_conflict_do_update(
                    index_elements=[Setting.key],
                    set_={"value": str(value)},
                )
            )
            s.execute(stmt)
            s.commit()
        return
    ensure_schema_settings()  # Ð£Ð±ÐµÐ¶Ð´Ð°ÐµÐ¼ÑÑ, Ñ‡Ñ‚Ð¾ Ñ‚Ð°Ð±Ð»Ð¸Ñ†Ð° ÑÐ¾Ð·Ð´Ð°Ð½Ð°
    with engine.begin() as con:
        # ÐŸÑ€Ð¾Ð²ÐµÑ€ÑÐµÐ¼, ÑÑƒÑ‰ÐµÑÑ‚Ð²ÑƒÐµÑ‚ Ð»Ð¸ Ð·Ð°Ð¿Ð¸ÑÑŒ
        existing = con.exec_driver_sql("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
        if existing:
            # ÐžÐ±Ð½Ð¾Ð²Ð»ÑÐµÐ¼ ÑÑƒÑ‰ÐµÑÑ‚Ð²ÑƒÑŽÑ‰ÑƒÑŽ Ð·Ð°Ð¿Ð¸ÑÑŒ
            con.exec_driver_sql("UPDATE settings SET value=? WHERE key=?", (value, key))
        else:
            # Ð¡Ð¾Ð·Ð´Ð°ÐµÐ¼ Ð½Ð¾Ð²ÑƒÑŽ Ð·Ð°Ð¿Ð¸ÑÑŒ
            con.exec_driver_sql("INSERT INTO settings(key,value) VALUES (?, ?)", (key, value))





def _migrate_profiles_table():
    """Ð¡Ð¾Ð·Ð´Ð°ÐµÑ‚ Ñ‚Ð°Ð±Ð»Ð¸Ñ†Ñƒ profiles ÐµÑÐ»Ð¸ ÐµÑ‘ Ð½ÐµÑ‚."""
    try:
        with engine.begin() as con:
            con.exec_driver_sql("""
            CREATE TABLE IF NOT EXISTS profiles (
                tg_id BIGINT NOT NULL PRIMARY KEY
            )
            """)
            columns_info = con.exec_driver_sql('PRAGMA table_info(profiles)').fetchall()
            cols = [r[1] for r in columns_info]
            if 'usdt_trc20' not in cols:
                con.exec_driver_sql(
                    "ALTER TABLE profiles ADD COLUMN usdt_trc20 TEXT NOT NULL DEFAULT ''"
                )
            if 'usdt_bep20' not in cols:
                con.exec_driver_sql(
                    "ALTER TABLE profiles ADD COLUMN usdt_bep20 TEXT NOT NULL DEFAULT ''"
                )
            if 'usdt_ton' not in cols:
                con.exec_driver_sql(
                    "ALTER TABLE profiles ADD COLUMN usdt_ton TEXT NOT NULL DEFAULT ''"
                )
            if 'preferred_usdt_network' not in cols:
                con.exec_driver_sql(
                    "ALTER TABLE profiles ADD COLUMN preferred_usdt_network VARCHAR(16) NOT NULL DEFAULT 'trc20'"
                )
            con.exec_driver_sql(
                "UPDATE profiles SET preferred_usdt_network = 'trc20' "
                "WHERE preferred_usdt_network IS NULL "
                "OR lower(trim(preferred_usdt_network)) NOT IN ('trc20', 'bep20', 'ton')"
            )
            columns_info = con.exec_driver_sql('PRAGMA table_info(profiles)').fetchall()
            required_not_null = {
                "tg_id", "usdt_trc20", "usdt_bep20", "usdt_ton",
                "preferred_usdt_network",
            }
            nullable_required = {
                str(row[1]) for row in columns_info
                if str(row[1]) in required_not_null and int(row[3] or 0) == 0
            }
            if nullable_required:
                con.exec_driver_sql("DROP TABLE IF EXISTS profiles_new")
                con.exec_driver_sql("""
                    CREATE TABLE profiles_new (
                        tg_id BIGINT NOT NULL PRIMARY KEY,
                        usdt_trc20 TEXT NOT NULL DEFAULT '',
                        usdt_bep20 TEXT NOT NULL DEFAULT '',
                        usdt_ton TEXT NOT NULL DEFAULT '',
                        preferred_usdt_network VARCHAR(16) NOT NULL DEFAULT 'trc20'
                    )
                """)
                con.exec_driver_sql("""
                    INSERT INTO profiles_new(
                        tg_id, usdt_trc20, usdt_bep20, usdt_ton, preferred_usdt_network
                    )
                    SELECT
                        tg_id,
                        COALESCE(usdt_trc20, ''),
                        COALESCE(usdt_bep20, ''),
                        COALESCE(usdt_ton, ''),
                        CASE
                            WHEN lower(trim(COALESCE(preferred_usdt_network, ''))) IN ('trc20', 'bep20', 'ton')
                            THEN lower(trim(preferred_usdt_network))
                            ELSE 'trc20'
                        END
                    FROM profiles
                    WHERE tg_id IS NOT NULL
                """)
                con.exec_driver_sql("DROP TABLE profiles")
                con.exec_driver_sql("ALTER TABLE profiles_new RENAME TO profiles")
    except Exception:
        pass


def _verify_schema_complete() -> None:
    """Fail closed if a migration left the database without required fields."""
    inspector = inspect(engine)
    existing_tables = set(inspector.get_table_names())
    required_columns = {
        table.name: {column.name for column in table.columns}
        for table in Base.metadata.sorted_tables
    }
    required_indexes = {
        table.name: {index.name for index in table.indexes if index.name}
        for table in Base.metadata.sorted_tables
    }
    required_checks = {
        table.name: {
            constraint.name
            for constraint in table.constraints
            if isinstance(constraint, CheckConstraint) and constraint.name
        }
        for table in Base.metadata.sorted_tables
    }
    # These are created by data-aware migrations and are not represented by a
    # SQLAlchemy model constraint on older databases.
    required_indexes.setdefault("worker_offer_links", set()).add(
        "idx_wol_offer_invite_link_unique"
    )
    required_indexes.setdefault("offers", set()).add("idx_offers_create_token_unique")
    required_indexes.setdefault("offers", set()).add("idx_offers_open_channel_unique")
    required_indexes.setdefault("link_permissions", set()).add(
        "idx_link_permissions_worker_global_unique"
    )
    # These tables are maintained by explicit migrations rather than ORM models.
    required_columns["profiles"] = {
        "tg_id", "usdt_trc20", "usdt_bep20", "usdt_ton",
        "preferred_usdt_network",
    }
    required_columns["settings"] = {"id", "key", "value"}

    problems: list[str] = []
    for table_name, expected_columns in required_columns.items():
        if table_name not in existing_tables:
            problems.append(f"missing table {table_name}")
            continue
        actual_columns = {column["name"] for column in inspector.get_columns(table_name)}
        missing_columns = sorted(expected_columns - actual_columns)
        if missing_columns:
            problems.append(f"{table_name}: missing {', '.join(missing_columns)}")
    required_not_null = {
        "worker_offer_links": {
            "worker_id", "offer_id", "invite_link", "invite_code", "link_name",
            "is_active", "last_check_error", "created_at"
        },
        "worker_lead_limits": {"worker_id", "max_leads", "created_at"},
        "worker_offer_lead_limits": {
            "worker_id", "offer_id", "max_leads", "reached_count", "created_at"
        },
        "lead_attribution_events": {"occurred_at"},
        "traffer_notifier_subscriptions": {"worker_id", "mode", "updated_at"},
        "notifier_control_notices": {
            "id", "worker_id", "chat_id", "bot_id", "policy_epoch", "status",
            "attempts", "created_at",
        },
        "traffer_lead_notifications": {
            "id", "ingest_event_id", "worker_id", "offer_id", "recipient_tg_id", "policy_epoch",
            "delivery_mode", "offer_title", "event_at", "status", "attempts",
            "last_error", "created_at",
        },
        "profiles": {
            "tg_id", "usdt_trc20", "usdt_bep20", "usdt_ton",
            "preferred_usdt_network",
        },
        "workers": {"soft_access", "soft_access_revision", "last_section"},
        "payments": {"payout_network", "wallets_snapshot"},
        "membership_events": {
            "event_key", "bot_id", "channel_id", "affected_user_tg_id",
            "event_at", "received_at", "old_status", "new_status",
            "transition_kind", "leave_reason", "invite_link", "invite_code",
            "invite_link_is_exact", "source_confidence", "via_join_request",
            "via_chat_folder_invite_link", "payload_json",
            "subscriber_resolution_revision", "processing_attempts",
            "last_processing_error",
        },
        "membership_reconcile_jobs": {
            "job_key", "channel_id", "user_tg_id", "coverage_revision",
            "status", "requested_at", "observed_status", "attempts",
            "last_error",
        },
    }
    for table_name, expected_columns in required_not_null.items():
        if table_name not in existing_tables:
            continue
        nullable_by_column = {
            str(column["name"]): bool(column.get("nullable", True))
            for column in inspector.get_columns(table_name)
        }
        nullable_columns = sorted(
            column_name
            for column_name in expected_columns
            if nullable_by_column.get(column_name, True)
        )
        if nullable_columns:
            problems.append(
                f"{table_name}: nullable required columns {', '.join(nullable_columns)}"
            )
    for table_name, expected_indexes in required_indexes.items():
        if table_name not in existing_tables:
            continue
        actual_indexes = {index["name"] for index in inspector.get_indexes(table_name)}
        missing_indexes = sorted(expected_indexes - actual_indexes)
        if missing_indexes:
            problems.append(f"{table_name}: missing indexes {', '.join(missing_indexes)}")

    # create_all() does not add CHECK constraints to existing PostgreSQL tables.
    # Legacy schemas must not be accepted without the model's data guards.
    if engine.dialect.name == "postgresql":
        for table_name, expected_checks in required_checks.items():
            if table_name not in existing_tables or not expected_checks:
                continue
            actual_checks = {
                check["name"]
                for check in inspector.get_check_constraints(table_name)
                if check.get("name")
            }
            missing_checks = sorted(expected_checks - actual_checks)
            if missing_checks:
                problems.append(f"{table_name}: missing check constraints {', '.join(missing_checks)}")

    required_unique_sets = {
        "admin_notifications": {"tg_id", "category"},
        "lead_ingest_events": {"ingest_key"},
        "traffer_lead_notifications": {"ingest_event_id", "worker_id"},
        "notifier_control_notices": {"worker_id", "policy_epoch"},
        "offer_worker_finals": {"offer_id", "worker_id"},
        "offer_worker_rate_overrides": {"offer_id", "worker_id"},
        "offer_worker_link_lead_overrides": {"offer_id", "worker_id", "link_key"},
        "offer_worker_link_lead_sources": {"override_id", "source_url"},
        "offer_worker_link_lead_projections": {"override_id", "event_at"},
        "offer_worker_link_lead_corrections": {"operation_key"},
        "payment_items": {"payment_id", "offer_id"},
        "payment_project_claims": {"worker_id", "offer_id"},
        "admin_deduction_applications": {"payment_id", "adjustment_id"},
        "traffic_quality_alerts": {"offer_id", "worker_id", "link_fingerprint"},
        "traffic_quality_alert_deliveries": {
            "offer_id", "worker_id", "link_fingerprint", "signal_key", "admin_tg_id"
        },
        "offer_access_alert_deliveries": {"offer_id", "admin_tg_id"},
        "offer_lead_notification_deliveries": {"offer_id", "admin_tg_id"},
        "worker_lead_limits": {"worker_id"},
        "worker_offer_lead_limits": {"worker_id", "offer_id"},
        "offer_access_warnings": {"offer_id", "kind"},
        "offer_access_warning_deliveries": {"warning_id", "admin_tg_id"},
        "invite_link_alert_deliveries": {"worker_offer_link_id", "admin_tg_id"},
        "transition_link_history": {"worker_id", "link_fingerprint"},
        "transition_channels": {"worker_id", "channel_id"},
        "transition_post_candidates": {"transition_id", "message_id"},
        "transition_jobs": {"job_key"},
        "transition_alerts": {"dedupe_key"},
        "transition_alert_deliveries": {"alert_id", "admin_tg_id"},
        "observed_invite_links": {"channel_id", "invite_link"},
        "membership_events": {"event_key"},
        "membership_reconcile_jobs": {"job_key"},
        "membership_states": {"channel_id", "user_tg_id"},
        "request_membership_links": {"lead_id", "membership_episode_id"},
        "project_subscriber_acquisitions": {"offer_id", "user_tg_id"},
        "subscriber_attribution_resolutions": {"offer_id", "user_tg_id", "revision"},
        "subscriber_participations": {"offer_id", "user_tg_id"},
        "subscriber_project_finals": {"offer_id"},
        "subscriber_project_final_lines": {"offer_id", "user_tg_id"},
        "subscriber_count_corrections": {"operation_key"},
        "worker_unit_rates": {"worker_id", "billing_basis"},
        "worker_unit_rate_history": {"worker_id", "billing_basis", "revision"},
        "worker_unit_limits": {"worker_id", "billing_basis"},
        "offer_worker_unit_limits": {"worker_id", "offer_id", "billing_basis"},
    }
    for table_name, expected_columns in required_unique_sets.items():
        if table_name not in existing_tables:
            continue
        unique_sets = {
            frozenset(item.get("column_names") or [])
            for item in inspector.get_unique_constraints(table_name)
        }
        unique_sets.update(
            frozenset(item.get("column_names") or [])
            for item in inspector.get_indexes(table_name)
            if item.get("unique")
        )
        if frozenset(expected_columns) not in unique_sets:
            problems.append(
                f"{table_name}: missing unique constraint on {', '.join(sorted(expected_columns))}"
            )

    additional_unique_sets = (
        ("traffer_lead_notifications", {"first_scope_key"}),
        ("traffer_notifier_subscriptions", {"notifier_chat_id"}),
    )
    for table_name, expected_columns in additional_unique_sets:
        if table_name not in existing_tables:
            continue
        unique_sets = {
            frozenset(item.get("column_names") or [])
            for item in inspector.get_unique_constraints(table_name)
        }
        unique_sets.update(
            frozenset(item.get("column_names") or [])
            for item in inspector.get_indexes(table_name)
            if item.get("unique")
        )
        if frozenset(expected_columns) not in unique_sets:
            problems.append(
                f"{table_name}: missing unique constraint on "
                f"{', '.join(sorted(expected_columns))}"
            )

    if "settings" in existing_tables:
        with engine.begin() as con:
            price_flag = con.exec_driver_sql(
                "SELECT value FROM settings WHERE key='prices_in_cents'"
            ).fetchone()
        if not price_flag or str(price_flag[0]) != "1":
            problems.append("prices_in_cents migration is incomplete")

    if problems:
        raise RuntimeError("Database schema migration did not complete: " + "; ".join(problems))


def _migrate_worker_offer_links_action_key() -> None:
    """Add the callback idempotency key to an existing SQLite database."""
    with engine.begin() as con:
        columns = {
            str(row[1])
            for row in con.exec_driver_sql(
                "PRAGMA table_info(worker_offer_links)"
            ).fetchall()
        }
        if "creation_request_key" not in columns:
            con.exec_driver_sql(
                "ALTER TABLE worker_offer_links "
                "ADD COLUMN creation_request_key VARCHAR(128)"
            )
        con.exec_driver_sql(
            "CREATE UNIQUE INDEX IF NOT EXISTS "
            "idx_wol_creation_request_key_unique "
            "ON worker_offer_links(creation_request_key)"
        )


def _migrate_worker_offer_links_lifecycle() -> None:
    """Add durable active/revoked state to an existing database."""
    inspector = inspect(engine)
    columns = {
        str(column["name"])
        for column in inspector.get_columns("worker_offer_links")
    }
    timestamp_type = "TIMESTAMP WITH TIME ZONE" if engine.dialect.name == "postgresql" else "DATETIME"
    boolean_type = "BOOLEAN NOT NULL DEFAULT TRUE" if engine.dialect.name == "postgresql" else "INTEGER NOT NULL DEFAULT 1"
    false_boolean_type = "BOOLEAN NOT NULL DEFAULT FALSE" if engine.dialect.name == "postgresql" else "INTEGER NOT NULL DEFAULT 0"
    additions = {
        "is_active": boolean_type,
        "revoked_at": timestamp_type,
        "last_checked_at": timestamp_type,
        "last_check_error": "VARCHAR(128) NOT NULL DEFAULT ''",
        "expected_join_mode": "VARCHAR(24) NOT NULL DEFAULT 'approval_required'",
        "observed_join_mode": "VARCHAR(24)",
        "mode_verified_at": timestamp_type,
        "mode_mismatch": false_boolean_type,
    }
    with engine.begin() as con:
        for column_name, ddl in additions.items():
            if column_name not in columns:
                con.exec_driver_sql(
                    f"ALTER TABLE worker_offer_links ADD COLUMN {column_name} {ddl}"
                )
        active_literal = "TRUE" if engine.dialect.name == "postgresql" else "1"
        con.exec_driver_sql(
            f"UPDATE worker_offer_links SET is_active = {active_literal} "
            "WHERE is_active IS NULL"
        )
        con.exec_driver_sql(
            "UPDATE worker_offer_links SET expected_join_mode = 'approval_required' "
            "WHERE expected_join_mode IS NULL OR expected_join_mode NOT IN ('approval_required', 'direct')"
        )
        con.exec_driver_sql(
            "UPDATE worker_offer_links SET mode_mismatch = "
            + ("FALSE" if engine.dialect.name == "postgresql" else "0")
            + " WHERE mode_mismatch IS NULL"
        )
        con.exec_driver_sql(
            "CREATE INDEX IF NOT EXISTS idx_wol_worker_offer "
            "ON worker_offer_links(worker_id, offer_id)"
        )


def _migrate_subscriber_compat_columns() -> None:
    """Add typed subscriber columns to pre-existing SQLite/PostgreSQL tables."""

    dialect = engine.dialect.name
    additions = {
        "subscriber_count_corrections": {
            "request_hash": "VARCHAR(64)",
        },
        "offers": {
            "billing_basis": "VARCHAR(24) NOT NULL DEFAULT 'join_request'",
            "join_mode": "VARCHAR(24) NOT NULL DEFAULT 'approval_required'",
            "billing_rule_version": "INTEGER NOT NULL DEFAULT 1",
            "finalization_status": "VARCHAR(24) NOT NULL DEFAULT 'open'",
        },
        "payment_items": {
            "billing_basis": "VARCHAR(24) NOT NULL DEFAULT 'join_request'",
            "quantity": "BIGINT NOT NULL DEFAULT 0",
            "unit_price_cents": "INTEGER",
            "subtotal_cents": "BIGINT NOT NULL DEFAULT 0",
            "final_version": "INTEGER",
            "correction_revision": "INTEGER NOT NULL DEFAULT 0",
        },
        "subscriber_project_finals": {
            "stop_notification_queued_at": (
                "TIMESTAMP WITH TIME ZONE"
                if dialect == "postgresql" else "DATETIME"
            ),
            "lifecycle_completed_at": (
                "TIMESTAMP WITH TIME ZONE"
                if dialect == "postgresql" else "DATETIME"
            ),
        },
        "membership_events": {
            "subscriber_rate_cents": "INTEGER",
            "subscriber_rate_version": "INTEGER",
            "subscriber_admission_eligible": "BOOLEAN",
            "subscriber_admission_reason": "VARCHAR(48)",
            "subscriber_resolution_revision": "INTEGER NOT NULL DEFAULT 0",
            "processing_attempts": "INTEGER NOT NULL DEFAULT 0",
            "last_processing_error": "TEXT NOT NULL DEFAULT ''",
            "next_processing_attempt_at": (
                "TIMESTAMP WITH TIME ZONE"
                if dialect == "postgresql" else "DATETIME"
            ),
            "quarantined_at": (
                "TIMESTAMP WITH TIME ZONE"
                if dialect == "postgresql" else "DATETIME"
            ),
        },
    }
    with engine.begin() as con:
        existing_tables = set(inspect(con).get_table_names())
        for table_name, wanted in additions.items():
            if table_name not in existing_tables:
                continue
            columns = {str(column["name"]) for column in inspect(con).get_columns(table_name)}
            for column_name, ddl in wanted.items():
                if column_name not in columns:
                    con.exec_driver_sql(
                        f'ALTER TABLE "{table_name}" ADD COLUMN "{column_name}" {ddl}'
                    )

        if "offers" in existing_tables:
            con.exec_driver_sql(
                "UPDATE offers SET billing_basis = 'join_request' "
                "WHERE billing_basis IS NULL OR billing_basis NOT IN ('join_request', 'subscriber')"
            )
            con.exec_driver_sql(
                "UPDATE offers SET join_mode = CASE "
                "WHEN billing_basis = 'subscriber' THEN 'direct' ELSE 'approval_required' END "
                "WHERE join_mode IS NULL OR join_mode NOT IN ('approval_required', 'direct') "
                "OR (billing_basis = 'subscriber' AND join_mode <> 'direct') "
                "OR (billing_basis = 'join_request' AND join_mode <> 'approval_required')"
            )
            con.exec_driver_sql(
                "UPDATE offers SET billing_rule_version = 1 "
                "WHERE billing_rule_version IS NULL OR billing_rule_version < 1"
            )
            con.exec_driver_sql(
                "UPDATE offers SET finalization_status = CASE "
                "WHEN is_open = " + ("TRUE" if dialect == "postgresql" else "1") + " THEN 'open' ELSE 'ready' END "
                "WHERE finalization_status IS NULL OR finalization_status NOT IN "
                "('open', 'finalizing', 'ready', 'review_required') "
                "OR (billing_basis = 'join_request' AND is_open = "
                + ("FALSE" if dialect == "postgresql" else "0")
                + " AND finalization_status = 'open')"
            )

        if "worker_offer_links" in existing_tables and "offers" in existing_tables:
            con.exec_driver_sql(
                "UPDATE worker_offer_links SET expected_join_mode = COALESCE("
                "(SELECT offers.join_mode FROM offers WHERE offers.id = worker_offer_links.offer_id), "
                "'approval_required') "
                "WHERE expected_join_mode IS NULL OR expected_join_mode <> COALESCE("
                "(SELECT offers.join_mode FROM offers WHERE offers.id = worker_offer_links.offer_id), "
                "'approval_required')"
            )

        if "payment_items" in existing_tables:
            con.exec_driver_sql(
                "UPDATE payment_items SET billing_basis = 'join_request' "
                "WHERE billing_basis IS NULL OR billing_basis NOT IN ('join_request', 'subscriber')"
            )
            con.exec_driver_sql(
                "UPDATE payment_items SET quantity = COALESCE(leads_count, 0) "
                "WHERE quantity IS NULL OR (quantity = 0 AND COALESCE(leads_count, 0) <> 0)"
            )
            con.exec_driver_sql(
                "UPDATE payment_items SET unit_price_cents = price_uah "
                "WHERE unit_price_cents IS NULL"
            )
            con.exec_driver_sql(
                "UPDATE payment_items SET subtotal_cents = COALESCE(subtotal_uah, 0) "
                "WHERE subtotal_cents IS NULL OR (subtotal_cents = 0 AND COALESCE(subtotal_uah, 0) <> 0)"
            )
            con.exec_driver_sql(
                "UPDATE payment_items SET correction_revision = 0 "
                "WHERE correction_revision IS NULL"
            )

        if "membership_events" in existing_tables:
            con.exec_driver_sql(
                "UPDATE membership_events SET subscriber_resolution_revision = 0 "
                "WHERE subscriber_resolution_revision IS NULL"
            )
            con.exec_driver_sql(
                "UPDATE membership_events SET processing_attempts = 0 "
                "WHERE processing_attempts IS NULL"
            )
            con.exec_driver_sql(
                "UPDATE membership_events SET last_processing_error = '' "
                "WHERE last_processing_error IS NULL"
            )


def _backfill_worker_unit_rate_history() -> None:
    """Seed temporal history for typed rates created before history existed."""

    with engine.begin() as con:
        existing_tables = set(inspect(con).get_table_names())
        if not {"worker_unit_rates", "worker_unit_rate_history"}.issubset(existing_tables):
            return
        con.exec_driver_sql(
            "INSERT INTO worker_unit_rate_history ("
            "worker_id, billing_basis, rate_cents, revision, effective_at, "
            "updated_by_tg_id, created_at"
            ") "
            "SELECT r.worker_id, r.billing_basis, r.rate_cents, "
            "CASE WHEN r.revision < 1 THEN 1 ELSE r.revision END, "
            "r.updated_at, r.updated_by_tg_id, r.updated_at "
            "FROM worker_unit_rates r "
            "WHERE NOT EXISTS ("
            "SELECT 1 FROM worker_unit_rate_history h "
            "WHERE h.worker_id = r.worker_id "
            "AND h.billing_basis = r.billing_basis"
            ")"
        )


def _ensure_subscriber_schema_guards() -> None:
    """Enforce basis/mode consistency and prevent changing a live contract."""

    if engine.dialect.name == "postgresql":
        statements = (
            """
            CREATE OR REPLACE FUNCTION guard_offer_billing_contract()
            RETURNS trigger AS $$
            BEGIN
                IF NOT (
                    (NEW.billing_basis = 'join_request' AND NEW.join_mode = 'approval_required')
                    OR (NEW.billing_basis = 'subscriber' AND NEW.join_mode = 'direct')
                ) THEN
                    RAISE EXCEPTION 'offer billing_basis and join_mode mismatch';
                END IF;
                IF TG_OP = 'UPDATE'
                   AND (NEW.billing_basis, NEW.join_mode) IS DISTINCT FROM
                       (OLD.billing_basis, OLD.join_mode)
                   AND (
                       OLD.is_open IS TRUE
                       OR OLD.auto_start_queued IS TRUE
                       OR EXISTS (SELECT 1 FROM worker_offer_links l WHERE l.offer_id = OLD.id)
                       OR EXISTS (SELECT 1 FROM membership_events e WHERE e.offer_id = OLD.id)
                       OR EXISTS (SELECT 1 FROM subscriber_project_finals f WHERE f.offer_id = OLD.id)
                       OR EXISTS (SELECT 1 FROM payment_items p WHERE p.offer_id = OLD.id)
                   ) THEN
                    RAISE EXCEPTION 'offer billing contract is immutable after activation';
                END IF;
                RETURN NEW;
            END;
            $$ LANGUAGE plpgsql
            """,
            "DROP TRIGGER IF EXISTS trg_guard_offer_billing_contract ON offers",
            """
            CREATE TRIGGER trg_guard_offer_billing_contract
            BEFORE INSERT OR UPDATE OF billing_basis, join_mode ON offers
            FOR EACH ROW EXECUTE FUNCTION guard_offer_billing_contract()
            """,
        )
    else:
        statements = (
            "DROP TRIGGER IF EXISTS trg_offer_billing_contract_insert",
            """
            CREATE TRIGGER trg_offer_billing_contract_insert
            BEFORE INSERT ON offers
            WHEN NOT (
                (NEW.billing_basis = 'join_request' AND NEW.join_mode = 'approval_required')
                OR (NEW.billing_basis = 'subscriber' AND NEW.join_mode = 'direct')
            )
            BEGIN
                SELECT RAISE(ABORT, 'offer billing_basis and join_mode mismatch');
            END
            """,
            "DROP TRIGGER IF EXISTS trg_offer_billing_contract_update",
            """
            CREATE TRIGGER trg_offer_billing_contract_update
            BEFORE UPDATE OF billing_basis, join_mode ON offers
            WHEN
                NOT (
                    (NEW.billing_basis = 'join_request' AND NEW.join_mode = 'approval_required')
                    OR (NEW.billing_basis = 'subscriber' AND NEW.join_mode = 'direct')
                )
                OR (
                    (NEW.billing_basis <> OLD.billing_basis OR NEW.join_mode <> OLD.join_mode)
                    AND (
                        OLD.is_open = 1
                        OR OLD.auto_start_queued = 1
                        OR EXISTS (SELECT 1 FROM worker_offer_links l WHERE l.offer_id = OLD.id)
                        OR EXISTS (SELECT 1 FROM membership_events e WHERE e.offer_id = OLD.id)
                        OR EXISTS (SELECT 1 FROM subscriber_project_finals f WHERE f.offer_id = OLD.id)
                        OR EXISTS (SELECT 1 FROM payment_items p WHERE p.offer_id = OLD.id)
                    )
                )
            BEGIN
                SELECT RAISE(ABORT, 'offer billing contract is invalid or immutable');
            END
            """,
        )
    with engine.begin() as con:
        for statement in statements:
            con.exec_driver_sql(statement)


def _migrate_notifier_control_columns() -> None:
    with engine.begin() as con:
        columns = {column["name"] for column in inspect(con).get_columns("traffer_lead_notifications")}
        if "policy_epoch" not in columns:
            con.exec_driver_sql(
                "ALTER TABLE traffer_lead_notifications ADD COLUMN policy_epoch INTEGER NOT NULL DEFAULT 0"
            )


def _migrate_notifier_owner_feed() -> None:
    """Upgrade existing personal outboxes without losing queued/first-mode rows."""
    from sqlalchemy.schema import CreateTable

    with engine.begin() as con:
        if con.dialect.name == "sqlite" and not con.connection.driver_connection.in_transaction:
            con.exec_driver_sql("BEGIN IMMEDIATE")
        inspector = inspect(con)
        # Extend the existing partial batch index to the open-offer feed.
        if con.dialect.name == "postgresql":
            index_sql = con.exec_driver_sql(
                "SELECT indexdef FROM pg_indexes WHERE schemaname = current_schema() "
                "AND tablename = 'traffer_lead_notifications' "
                "AND indexname = 'idx_traffer_notifications_source_batch'"
            ).scalar()
        else:
            index_sql = con.exec_driver_sql(
                "SELECT sql FROM sqlite_master WHERE type='index' "
                "AND name='idx_traffer_notifications_source_batch'"
            ).scalar()
        if index_sql and ("'offer'" not in index_sql or "source_tg_id" not in index_sql):
            con.exec_driver_sql("DROP INDEX idx_traffer_notifications_source_batch")
        if con.dialect.name == "postgresql":
            columns = {column["name"] for column in inspector.get_columns("traffer_lead_notifications")}
            for name, definition in (
                ("source_worker_id", "BIGINT"), ("source_tg_id", "BIGINT"),
                ("source_label", "VARCHAR(255) NOT NULL DEFAULT ''"),
                ("source_kind", "VARCHAR(12) NOT NULL DEFAULT ''"),
            ):
                if name not in columns:
                    con.exec_driver_sql(f"ALTER TABLE traffer_lead_notifications ADD COLUMN {name} {definition}")
            for table, constraint, expression in (
                ("traffer_notifier_subscriptions", "ck_traffer_notifier_subscription_mode",
                 "mode IN ('off', 'every', 'first', 'all', 'offer')"),
                ("traffer_lead_notifications", "ck_traffer_lead_notifications_delivery_mode",
                 "delivery_mode IN ('every', 'first', 'all', 'offer')"),
            ):
                checks = {item["name"]: item["sqltext"] for item in inspector.get_check_constraints(table)}
                if "'offer'" not in checks.get(constraint, ""):
                    con.exec_driver_sql(f'ALTER TABLE {table} DROP CONSTRAINT IF EXISTS {constraint}')
                    con.exec_driver_sql(f'ALTER TABLE {table} ADD CONSTRAINT {constraint} CHECK ({expression})')
            uniques = inspector.get_unique_constraints("traffer_lead_notifications")
            if not any(set(item["column_names"]) == {"ingest_event_id", "worker_id"} for item in uniques):
                con.exec_driver_sql(
                    "ALTER TABLE traffer_lead_notifications ADD CONSTRAINT "
                    "uq_traffer_lead_notifications_event_recipient UNIQUE (ingest_event_id, worker_id)"
                )
            for item in uniques:
                if set(item["column_names"]) == {"ingest_event_id"}:
                    quoted_name = con.dialect.identifier_preparer.quote(item["name"])
                    con.exec_driver_sql(f"ALTER TABLE traffer_lead_notifications DROP CONSTRAINT {quoted_name}")
            return

        # SQLite cannot alter checks/autoindexes. Neither table has inbound FKs;
        # rebuild them in one explicit transaction, preserving all existing rows.
        for table in (TrafferNotifierSubscription.__table__, TrafferLeadNotification.__table__):
            checks = inspector.get_check_constraints(table.name)
            columns = {column["name"] for column in inspector.get_columns(table.name)}
            uniques = inspector.get_unique_constraints(table.name)
            checks_ready = any("'offer'" in item["sqltext"] for item in checks)
            unique_ready = table.name != "traffer_lead_notifications" or (
                any(set(item["column_names"]) == {"ingest_event_id", "worker_id"} for item in uniques)
                and not any(set(item["column_names"]) == {"ingest_event_id"} for item in uniques)
            )
            if checks_ready and unique_ready and all(column.name in columns for column in table.columns):
                continue
            indexes = con.exec_driver_sql(
                "SELECT sql FROM sqlite_master WHERE type='index' AND tbl_name=? AND sql IS NOT NULL",
                (table.name,),
            ).scalars().all()
            temp_name = table.name + "_owner_v2"
            ddl = str(CreateTable(table).compile(dialect=con.dialect))
            con.exec_driver_sql(ddl.replace(f"CREATE TABLE {table.name}", f"CREATE TABLE {temp_name}", 1))
            copied = ", ".join(column.name for column in table.columns if column.name in columns)
            con.exec_driver_sql(f"INSERT INTO {temp_name} ({copied}) SELECT {copied} FROM {table.name}")
            con.exec_driver_sql(f"DROP TABLE {table.name}")
            con.exec_driver_sql(f"ALTER TABLE {temp_name} RENAME TO {table.name}")
            for statement in indexes:
                con.exec_driver_sql(statement)
            for index in table.indexes:
                index.create(bind=con, checkfirst=True)


def _migrate_audience_account_origin_column() -> None:
    """Leave existing origins unknown until the original export marks them."""
    with engine.begin() as con:
        columns = {column["name"] for column in inspect(con).get_columns("audience_accounts")}
        if "legacy_imported" not in columns:
            con.exec_driver_sql("ALTER TABLE audience_accounts ADD COLUMN legacy_imported BOOLEAN")
        import_columns = {column["name"] for column in inspect(con).get_columns("audience_legacy_import")}
        for name in ("source_premium", "source_premium_known"):
            if name not in import_columns:
                con.exec_driver_sql(f"ALTER TABLE audience_legacy_import ADD COLUMN {name} BIGINT")


def _migrate_greeting_frequency_columns() -> None:
    """Preserve in-progress groups of ten while allowing groups up to twenty."""
    with engine.begin() as con:
        columns = {column["name"] for column in inspect(con).get_columns("greeting_config")}
        if "batch_size" not in columns:
            con.exec_driver_sql(
                "ALTER TABLE greeting_config ADD COLUMN batch_size INTEGER NOT NULL DEFAULT 10"
            )
        if "recipients_per_batch" not in columns:
            con.exec_driver_sql(
                "ALTER TABLE greeting_config ADD COLUMN recipients_per_batch INTEGER NOT NULL DEFAULT 5"
            )
            con.exec_driver_sql(
                "UPDATE greeting_config SET recipients_per_batch = recipients_per_ten"
            )
        if "batch_cursor_v2" not in columns:
            con.exec_driver_sql(
                "ALTER TABLE greeting_config ADD COLUMN batch_cursor_v2 INTEGER NOT NULL DEFAULT 0"
            )
            con.exec_driver_sql(
                "UPDATE greeting_config SET batch_cursor_v2 = batch_cursor"
            )


def _migrate_observed_invite_link_columns() -> None:
    """Add metadata captured from join requests to an existing catalog."""
    timestamp_type = "TIMESTAMP WITH TIME ZONE" if engine.dialect.name == "postgresql" else "DATETIME"
    wanted = {
        "creator_username": "VARCHAR(128) NOT NULL DEFAULT ''",
        "creator_name": "VARCHAR(128) NOT NULL DEFAULT ''",
        "creator_is_bot": "BOOLEAN",
        "channel_title": "VARCHAR(255) NOT NULL DEFAULT ''",
        "link_name": "VARCHAR(128) NOT NULL DEFAULT ''",
        "is_revoked": "BOOLEAN",
        "link_state_observed_at": timestamp_type,
        "link_created_at": timestamp_type,
        "link_expires_at": timestamp_type,
    }
    with engine.begin() as con:
        columns = {column["name"] for column in inspect(con).get_columns("observed_invite_links")}
        for name, ddl in wanted.items():
            if name not in columns:
                con.exec_driver_sql(f'ALTER TABLE observed_invite_links ADD COLUMN "{name}" {ddl}')


def _migrate_transition_safety_columns() -> None:
    """Add ordered-snapshot and durable invite state to existing databases."""
    inspector = inspect(engine)
    existing_tables = set(inspector.get_table_names())
    boolean_default = (
        "BOOLEAN NOT NULL DEFAULT TRUE"
        if engine.dialect.name == "postgresql"
        else "INTEGER NOT NULL DEFAULT 1"
    )
    additions = {
        "transition_channels": {
            "current_source_url": "TEXT NOT NULL DEFAULT ''",
            "current_source_fingerprint": "VARCHAR(64) NOT NULL DEFAULT ''",
            "last_ingest_sequence": "BIGINT NOT NULL DEFAULT 0",
        },
        "transition_post_candidates": {
            "is_valid": boolean_default,
            "last_ingest_sequence": "BIGINT NOT NULL DEFAULT 0",
        },
        "transition_jobs": {
            "remote_invite_url": "TEXT NOT NULL DEFAULT ''",
            "remote_invite_code": "TEXT NOT NULL DEFAULT ''",
            "remote_invite_state": "VARCHAR(16) NOT NULL DEFAULT ''",
            "link_generation": "INTEGER NOT NULL DEFAULT 0",
        },
    }
    with engine.begin() as con:
        for table_name, wanted in additions.items():
            if table_name not in existing_tables:
                continue
            columns = {
                str(column["name"])
                for column in inspect(con).get_columns(table_name)
            }
            for column_name, ddl in wanted.items():
                if column_name not in columns:
                    con.exec_driver_sql(
                        f'ALTER TABLE "{table_name}" '
                        f'ADD COLUMN "{column_name}" {ddl}'
                    )
        con.exec_driver_sql(
            "UPDATE worker_offer_links SET last_check_error = '' "
            "WHERE last_check_error IS NULL"
        )


def _migrate_transition_binding_claims() -> None:
    with engine.begin() as con:
        if con.dialect.name == "sqlite":
            con.exec_driver_sql("BEGIN IMMEDIATE")
        elif con.dialect.name == "postgresql":
            con.exec_driver_sql("LOCK TABLE transition_channels IN ACCESS EXCLUSIVE MODE")
        columns = {column["name"] for column in inspect(con).get_columns("transition_channels")}
        if "binding_pending" not in columns:
            con.exec_driver_sql(
                "ALTER TABLE transition_channels "
                "ADD COLUMN binding_pending BOOLEAN NOT NULL DEFAULT FALSE"
            )
            # Only release legacy reservations that still show their initial
            # setup state. A confirmed bridge can also await resynchronization.
            con.exec_driver_sql(
                "UPDATE transition_channels SET binding_pending = TRUE "
                "WHERE status = 'awaiting_link' "
                "OR (status = 'awaiting_sync' AND last_ingest_sequence = 0 "
                "AND last_success_at IS NULL AND current_source_url = '')"
            )
        for index in TransitionChannel.__table__.indexes:
            if index.name in {"idx_transition_channel_confirmed_unique", "idx_transition_channel_post_lookup"}:
                index.create(bind=con, checkfirst=True)
        con.exec_driver_sql("DROP INDEX IF EXISTS idx_transition_channel_chat_unique")


def _migrate_multiple_transitions() -> None:
    """Keep IDs and child rows intact while removing the old per-worker constraint."""
    from sqlalchemy.schema import CreateTable

    table = TransitionChannel.__table__
    with engine.connect() as con:
        legacy = [u for u in inspect(con).get_unique_constraints(table.name)
                  if u["column_names"] == ["worker_id"]]
        if not legacy:
            return
        con.commit()
        if con.dialect.name == "postgresql":
            with con.begin():
                for constraint in legacy:
                    name = con.dialect.identifier_preparer.quote(constraint["name"])
                    con.exec_driver_sql(f"ALTER TABLE transition_channels DROP CONSTRAINT IF EXISTS {name}")
                con.exec_driver_sql("CREATE UNIQUE INDEX IF NOT EXISTS idx_transition_worker_channel "
                                    "ON transition_channels(worker_id, channel_id)")
            return
        if con.dialect.name != "sqlite":
            raise RuntimeError("Unsupported transition_channels migration")
        con.exec_driver_sql("PRAGMA foreign_keys=OFF")
        try:
            con.exec_driver_sql("BEGIN IMMEDIATE")
            ddl = str(CreateTable(table).compile(con)).replace(
                "CREATE TABLE transition_channels", "CREATE TABLE transition_channels_new", 1
            )
            con.exec_driver_sql(ddl)
            columns = ", ".join(column.name for column in table.columns)
            con.exec_driver_sql(f"INSERT INTO transition_channels_new ({columns}) "
                                f"SELECT {columns} FROM transition_channels")
            con.exec_driver_sql("DROP TABLE transition_channels")
            con.exec_driver_sql("ALTER TABLE transition_channels_new RENAME TO transition_channels")
            for index in table.indexes:
                index.create(bind=con)
            if con.exec_driver_sql("PRAGMA foreign_key_check").first():
                raise RuntimeError("Foreign key violation during transition migration")
            con.commit()
        finally:
            con.rollback()
            con.exec_driver_sql("PRAGMA foreign_keys=ON")


def _backfill_transition_link_history() -> None:
    """Incrementally copy invite ownership into deletion-resistant history."""
    from transition_posts import link_fingerprint

    marker_key = "transition_history_backfill_last_link_id"
    batch_size = 2_000
    while True:
        with session() as s:
            marker = s.scalar(select(Setting).where(Setting.key == marker_key).limit(1))
            try:
                last_link_id = max(int(marker.value or 0), 0) if marker is not None else 0
            except (TypeError, ValueError):
                last_link_id = 0
            rows = s.execute(
                select(
                    WorkerOfferLink.id,
                    WorkerOfferLink.worker_id,
                    WorkerOfferLink.offer_id,
                    WorkerOfferLink.invite_link,
                    WorkerOfferLink.created_at,
                )
                .where(WorkerOfferLink.id > int(last_link_id))
                .order_by(WorkerOfferLink.id.asc())
                .limit(batch_size)
            ).all()
            if not rows:
                return

            prepared: list[tuple[int, int, int | None, str, object, str]] = []
            fingerprints: set[str] = set()
            for link_id, worker_id, offer_id, invite_link, created_at in rows:
                normalized_link = str(invite_link or "").strip()
                fingerprint = link_fingerprint(normalized_link)
                if not fingerprint:
                    continue
                prepared.append((
                    int(link_id),
                    int(worker_id),
                    int(offer_id) if offer_id is not None else None,
                    normalized_link,
                    created_at,
                    fingerprint,
                ))
                fingerprints.add(fingerprint)

            existing: set[tuple[int, str]] = set()
            if fingerprints:
                existing = {
                    (int(worker_id), str(fingerprint))
                    for worker_id, fingerprint in s.execute(
                        select(
                            TransitionLinkHistory.worker_id,
                            TransitionLinkHistory.link_fingerprint,
                        ).where(TransitionLinkHistory.link_fingerprint.in_(fingerprints))
                    ).all()
                }
            for link_id, worker_id, offer_id, normalized_link, created_at, fingerprint in prepared:
                key = (int(worker_id), str(fingerprint))
                if key in existing:
                    continue
                observed_at = created_at or datetime.now(timezone.utc)
                s.add(TransitionLinkHistory(
                    worker_id=int(worker_id),
                    source_offer_id=offer_id,
                    source_worker_offer_link_id=int(link_id),
                    invite_link=normalized_link,
                    link_fingerprint=fingerprint,
                    first_seen_at=observed_at,
                    last_seen_at=observed_at,
                ))
                existing.add(key)

            if marker is None:
                marker = Setting(key=marker_key, value=str(int(rows[-1][0])))
            else:
                marker.value = str(int(rows[-1][0]))
            s.add(marker)
            s.commit()


def _migrate_offer_customer_rate_column() -> None:
    """Add owner finance fields to existing SQLite and PostgreSQL offers."""
    with engine.begin() as con:
        if engine.dialect.name == "postgresql":
            con.exec_driver_sql(
                "ALTER TABLE offers ADD COLUMN IF NOT EXISTS customer_rate_cents INTEGER"
            )
            con.exec_driver_sql(
                "ALTER TABLE offers ADD COLUMN IF NOT EXISTS owner_approval_pending "
                "BOOLEAN NOT NULL DEFAULT FALSE"
            )
        else:
            columns = {column["name"] for column in inspect(con).get_columns("offers")}
            if "customer_rate_cents" not in columns:
                con.exec_driver_sql(
                    "ALTER TABLE offers ADD COLUMN customer_rate_cents INTEGER"
                )
            if "owner_approval_pending" not in columns:
                con.exec_driver_sql(
                    "ALTER TABLE offers ADD COLUMN owner_approval_pending "
                    "BOOLEAN NOT NULL DEFAULT 0"
                )


def _migrate_team_group_leave_reason_text() -> None:
    """Keep historical reasons while adding optional departure explanations."""
    with engine.begin() as con:
        columns = {column["name"] for column in inspect(con).get_columns("team_group_leaves")}
        if "reason_text" not in columns:
            con.exec_driver_sql("ALTER TABLE team_group_leaves ADD COLUMN reason_text TEXT")
            # Old 'other' answers were already complete and had no text form.
            con.exec_driver_sql("UPDATE team_group_leaves SET reason_text = '' WHERE reason = 'other'")


def _ensure_team_group_history_index() -> None:
    """Add the history index when team-group tables already existed before it."""
    with engine.begin() as con:
        con.exec_driver_sql(
            "CREATE INDEX IF NOT EXISTS idx_team_group_leaves_group "
            "ON team_group_leaves (group_id, id)"
        )


def ensure_schema():
    """Ensure tables/indices exist and apply one-time migrations atomically enough to fail closed."""
    global _SCHEMA_READY
    if _SCHEMA_READY:
        return
    with _SCHEMA_LOCK:
        if _SCHEMA_READY:
            return
        try:
            if (
                is_sqlite_database
                and str(CFG.APP_ENV).lower() == "production"
                and not bool(CFG.ALLOW_SQLITE_IN_PRODUCTION)
            ):
                raise RuntimeError(
                    "SQLite is disabled in APP_ENV=production. Configure PostgreSQL "
                    "or explicitly set ALLOW_SQLITE_IN_PRODUCTION=true for a reviewed exception."
                )

            init_db()  # also enables WAL for the sync engine
            _migrate_autoresponder_access_columns()
            _migrate_recruitment_funnel_columns()
            _migrate_funnel_columns()
            _migrate_team_group_leave_reason_text()
            _ensure_team_group_history_index()
            _ensure_lead_count_calculation_revision_row()
            # Base.create_all creates new tables but never adds columns to an
            # existing table. This migration must therefore run for SQLite and
            # PostgreSQL before either schema-verification branch.
            _migrate_workers_add_broadcast_fields()
            _migrate_workers_hub_columns()
            _migrate_admin_notification_buttons()
            _migrate_worker_offer_links_lifecycle()
            _migrate_subscriber_compat_columns()
            _migrate_offer_customer_rate_column()
            _backfill_worker_unit_rate_history()
            _ensure_subscriber_schema_guards()
            _migrate_observed_invite_link_columns()
            _migrate_transition_safety_columns()
            _migrate_transition_binding_claims()
            _migrate_multiple_transitions()
            _migrate_notifier_control_columns()
            _migrate_notifier_owner_feed()
            _migrate_audience_account_origin_column()
            _migrate_greeting_frequency_columns()
            _migrate_lead_ingest_order_column()
            _migrate_lead_attribution_context_column()
            _migrate_channel_admin_wave_confirmation()
            if not is_sqlite_database:
                _ensure_postgresql_wide_columns()
                _migrate_leads_offer_scoped_channel_index()
                _ensure_model_indexes()
                _ensure_postgresql_schema_guards()
                _initialize_postgresql_money_marker()
                _backfill_transition_link_history()
                _verify_schema_complete()
                _SCHEMA_READY = True
                return

            if is_sqlite_database:
                with engine.begin() as conn:
                    conn.execute(_sql_text("PRAGMA journal_mode=WAL"))
                    conn.execute(_sql_text("PRAGMA synchronous=FULL"))
                    conn.execute(_sql_text("PRAGMA busy_timeout=30000"))
                    conn.execute(_sql_text("PRAGMA wal_autocheckpoint=1000"))

            migrations = (
                ("profiles", _migrate_profiles_table),
                ("remove_legacy_personal_payment_fields", _remove_legacy_personal_payment_fields),
                ("worker_offer_links_remove_unique", _migrate_worker_offer_links_remove_unique),
                ("worker_offer_links_lifecycle", _migrate_worker_offer_links_lifecycle),
                ("transition_link_history", _backfill_transition_link_history),
                ("invite_code", lambda: _migrate_add_invite_code(engine)),
                ("worker_offer_links_action_key", _migrate_worker_offer_links_action_key),
                ("worker_offer_links_unique_invite_link", _migrate_worker_offer_links_add_unique_invite_link),
                ("offers_columns", _migrate_offers_add_columns),
                ("remove_legacy_client_price", _remove_legacy_client_price_column),
                ("link_permissions_global_unique", _migrate_link_permissions_global_unique),
                ("workers_broadcast_fields", _migrate_workers_add_broadcast_fields),
                ("workers_fixed_price", _migrate_workers_add_fixed_price),
                ("payments_origin", _migrate_payments_add_origin),
                ("payments_wallet_network", _migrate_payments_add_wallet_network),
                ("payment_statuses", _migrate_payment_statuses),
                ("settings", ensure_schema_settings),
                ("prices_to_cents", _migrate_prices_to_cents),
                ("adjustment_taken_payment", _migrate_adjustment_add_taken_payment),
                ("adjustments_note", _migrate_adjustments_add_note),
                ("adjustments_origin_unlinked", _migrate_adjustments_add_origin_unlinked),
                ("adjustments_source_payment", _migrate_adjustments_add_source_payment),
                # Freeze legacy closed offers before the channel-attribution
                # migration removes superseded live rows.
                ("offer_worker_finals", _migrate_offer_worker_finals),
                ("offer_worker_final_leads", _migrate_offer_worker_final_leads),
                ("traffic_quality_schema", _migrate_traffic_quality_schema),
                ("leads_worker_price", _migrate_leads_add_worker_price),
                ("leads_attribution_observed_at", _migrate_leads_add_attribution_observed_at),
                ("backfill_closed_offer_finals", _backfill_closed_offer_finals),
                ("offer_worker_finals_complete_marker", _mark_complete_offer_worker_final_snapshots),
                ("leads_source_channel", _migrate_leads_add_source_channel),
                ("leads_offer_scoped_channel_index", _migrate_leads_offer_scoped_channel_index),
                ("leads_indexes", _migrate_leads_add_indexes),
                ("lead_attribution_events_untracked", _migrate_lead_attribution_events_untracked),
                ("offers_indexes", _migrate_offers_add_indexes),
                ("payments_indexes", _migrate_payments_add_indexes),
                ("payment_items_indexes", _migrate_payment_items_add_indexes),
                ("payment_project_claims", _migrate_payment_project_claims),
                ("admin_deduction_applications", _migrate_admin_deduction_applications),
                ("offer_worker_rate_overrides", _migrate_offer_worker_rate_overrides),
                ("offer_access_alert_deliveries", _migrate_offer_access_alert_deliveries),
                ("link_requests_one_pending", _migrate_link_requests_one_pending),
                ("remove_legacy_offer_final_adjustments", _remove_legacy_offer_final_adjustments),
            )
            for migration_name, migration in migrations:
                try:
                    migration()
                except Exception as exc:
                    raise RuntimeError(f"Database migration '{migration_name}' failed") from exc
            _ensure_model_indexes()
            # SQLite table-rebuild migrations may drop triggers. Reinstall the
            # financial-contract guard only after every rebuild has completed.
            _ensure_subscriber_schema_guards()
            _verify_schema_complete()
        except Exception:
            logging.exception("Database schema setup failed; the bot will not continue with a partial schema")
            raise
        _SCHEMA_READY = True

def _migrate_autoresponder_access_columns() -> None:
    with engine.begin() as connection:
        for table, fields in (("ar_pairings", ("owner_approved",)),
                              ("ar_worker_access", ("pairing_allowed", "link_resume_required"))):
            columns = {column["name"] for column in inspect(connection).get_columns(table)}
            for field in fields:
                if field not in columns:
                    connection.exec_driver_sql(f"ALTER TABLE {table} ADD COLUMN {field} BOOLEAN NOT NULL DEFAULT FALSE")


def _migrate_admin_notification_buttons() -> None:
    with engine.begin() as con:
        columns = {column["name"] for column in inspect(con).get_columns("admin_notifications")}
        if "buttons_json" not in columns:
            con.exec_driver_sql("ALTER TABLE admin_notifications ADD COLUMN buttons_json TEXT")


def _migrate_channel_admin_wave_confirmation() -> None:
    with engine.begin() as con:
        for table, additions in (
            ("channel_admin_request_waves", {"channel_wide": "BOOLEAN"}),
            ("channel_admin_wave_episodes", {
                "confirmation_buckets": "INTEGER", "alert_level": "INTEGER",
                "last_alert_bucket": "BIGINT", "last_alert_rate": "FLOAT", "typical_peak": "FLOAT",
            }),
        ):
            columns = {column["name"] for column in inspect(con).get_columns(table)}
            for name, kind in additions.items():
                if name not in columns:
                    con.exec_driver_sql(f"ALTER TABLE {table} ADD COLUMN {name} {kind}")


def _migrate_recruitment_funnel_columns() -> None:
    """Keep recruitment history and queued jobs across schema upgrades."""
    columns = {
        "recruitment_progress": "latest_started_at",
        "recruitment_followup_rules": "enabled_at",
        "recruitment_members": "followup_updated_at",
    }
    with engine.begin() as connection:
        inspector = inspect(connection)
        timestamp_type = "TIMESTAMP WITH TIME ZONE" if connection.dialect.name == "postgresql" else "DATETIME"
        for table, name in columns.items():
            if any(column["name"] == name for column in inspector.get_columns(table)):
                continue
            connection.exec_driver_sql(f"ALTER TABLE {table} ADD COLUMN {name} {timestamp_type}")
            if table == "recruitment_followup_rules":
                connection.exec_driver_sql(
                    "UPDATE recruitment_followup_rules SET enabled_at = CURRENT_TIMESTAMP WHERE enabled"
                )
            elif table == "recruitment_progress":
                connection.exec_driver_sql("UPDATE recruitment_progress SET latest_started_at = started_at")
        if not any(column["name"] == "excluded" for column in inspector.get_columns("recruitment_sources")):
            connection.exec_driver_sql("ALTER TABLE recruitment_sources ADD COLUMN excluded BOOLEAN NOT NULL DEFAULT FALSE")
        approval_columns = {
            "recruitment_chats": {
                "last_incoming_message_id": "BIGINT",
                "second_trigger_id": "BIGINT",
                "second_result": "VARCHAR(8)",
                "approval_veto": "BOOLEAN NOT NULL DEFAULT FALSE",
            },
            "team_group_join_requests": {
                "request_username": "VARCHAR(64)",
                "auto_state": "VARCHAR(16)",
                "auto_retry_at": timestamp_type,
                "auto_attempts": "INTEGER NOT NULL DEFAULT 0",
            },
        }
        for table, definitions in approval_columns.items():
            existing = {column["name"] for column in inspector.get_columns(table)}
            for name, definition in definitions.items():
                if name not in existing:
                    connection.exec_driver_sql(f"ALTER TABLE {table} ADD COLUMN {name} {definition}")
        connection.exec_driver_sql(
            "CREATE INDEX IF NOT EXISTS idx_team_group_requests_auto "
            "ON team_group_join_requests (group_id, status, auto_state, requested_at)"
        )


def _migrate_funnel_columns() -> None:
    """Add funnel routing and delivery columns to existing databases."""
    timestamp_type = "TIMESTAMP WITH TIME ZONE" if engine.dialect.name == "postgresql" else "DATETIME"
    specifications = {
        "funnels": {"target_offer_id": "INTEGER REFERENCES offers(id) ON DELETE SET NULL"},
        "extra_funnels": {"target_offer_id": "INTEGER REFERENCES offers(id) ON DELETE SET NULL"},
        "funnel_viewers": {
            "offer_id": "BIGINT",
            "assigned_link_id": "BIGINT",
            "switch_gate_pending": "BOOLEAN NOT NULL DEFAULT FALSE",
            "reminder_kind": "VARCHAR(24) NOT NULL DEFAULT ''",
            "reminder_stage": "INTEGER NOT NULL DEFAULT -1",
            "reminder_media_sent": "BOOLEAN NOT NULL DEFAULT FALSE",
        },
        "funnel_broadcasts": {
            "run_id": "INTEGER NOT NULL DEFAULT 1",
        },
        "funnel_broadcast_deliveries": {
            "remaining_text": "TEXT",
        },
        "funnel_outbox": {
            "updated_at": timestamp_type,
        },
        "offer_worker_final_leads": {
            "invited_by_code": "TEXT",
            "attribution_observed_at": timestamp_type,
            "funnel_conversion_at": timestamp_type,
        },
    }
    with engine.begin() as connection:
        inspector = inspect(connection)
        for table, definitions in specifications.items():
            if not inspector.has_table(table):
                continue
            existing = {column["name"] for column in inspector.get_columns(table)}
            for name, definition in definitions.items():
                if name not in existing:
                    connection.exec_driver_sql(f"ALTER TABLE {table} ADD COLUMN {name} {definition}")


def _migrate_lead_ingest_order_column() -> None:
    """Keep Telegram order accessible on existing SQLite/PostgreSQL inboxes."""
    from sqlalchemy import inspect

    with engine.begin() as connection:
        columns = {column["name"] for column in inspect(connection).get_columns("lead_ingest_events")}
        if "telegram_update_id" not in columns:
            connection.exec_driver_sql(
                "ALTER TABLE lead_ingest_events ADD COLUMN telegram_update_id BIGINT"
            )


def _migrate_lead_attribution_context_column() -> None:
    """Add campaign provenance without guessing/relabeling historical facts."""
    with engine.begin() as connection:
        columns = {column["name"] for column in inspect(connection).get_columns("lead_attribution_events")}
        if "context_offer_id" not in columns:
            connection.exec_driver_sql(
                "ALTER TABLE lead_attribution_events ADD COLUMN context_offer_id INTEGER"
            )


def _cleanup_lead_duplicates():
    """Keep only the newest attribution for every person in each offer."""
    try:
        with engine.begin() as con:
            dedupe_column = "offer_id"
            null_filter = ""
            duplicates_count_result = con.exec_driver_sql(f"""
                SELECT COUNT(*) FROM (
                    SELECT user_tg_id, {dedupe_column}, COUNT(*) AS cnt
                    FROM leads
                    {null_filter}
                    GROUP BY user_tg_id, {dedupe_column}
                    HAVING cnt > 1
                )
            """).fetchone()
            duplicates_count = duplicates_count_result[0] if duplicates_count_result else 0

            if duplicates_count > 0:
                logging.warning("[leads] Found %s duplicate attribution groups; keeping the newest lead.", duplicates_count)
                result = con.exec_driver_sql(f"""
                    DELETE FROM leads AS candidate
                    {null_filter}
                    {'AND' if null_filter else 'WHERE'} EXISTS (
                        SELECT 1
                        FROM leads AS newer
                        WHERE newer.user_tg_id = candidate.user_tg_id
                          AND newer.{dedupe_column} = candidate.{dedupe_column}
                          AND (
                              (newer.created_at IS NOT NULL AND candidate.created_at IS NULL)
                              OR newer.created_at > candidate.created_at
                              OR (
                                  newer.created_at = candidate.created_at
                                  AND newer.id > candidate.id
                              )
                              OR (
                                  newer.created_at IS NULL
                                  AND candidate.created_at IS NULL
                                  AND newer.id > candidate.id
                              )
                          )
                    )
                """)
                deleted_count = result.rowcount
                logging.info("[leads] Removed %s superseded lead records.", deleted_count)
            else:
                logging.debug("[leads] No duplicate attributions found.")
    except Exception:
        logging.error("[leads] Failed to clean duplicate attributions", exc_info=True)


def _migrate_leads_add_source_channel():
    """Persist chat identity; offer-scoped uniqueness is migrated separately."""
    try:
        with engine.begin() as con:
            columns = {
                row[1]
                for row in con.exec_driver_sql("PRAGMA table_info(leads)").fetchall()
            }
            if "source_channel_id" not in columns:
                con.exec_driver_sql("ALTER TABLE leads ADD COLUMN source_channel_id BIGINT")

            # Backfill old records before adding the lookup index. The
            # correlated subquery works in SQLite and PostgreSQL alike.
            con.execute(_sql_text("""
                UPDATE leads
                SET source_channel_id = (
                    SELECT channel_id FROM offers WHERE offers.id = leads.offer_id
                )
                WHERE source_channel_id IS NULL
            """))

            unresolved_count = int(con.exec_driver_sql("""
                SELECT COUNT(*)
                FROM leads
                WHERE source_channel_id IS NULL
            """).scalar() or 0)
            if unresolved_count:
                raise RuntimeError(
                    "Cannot safely deduplicate leads with no source_channel_id; "
                    f"resolve {unresolved_count} orphaned lead row(s) first"
                )

        _cleanup_lead_duplicates()

    except Exception:
        logging.error("[leads] Failed to migrate source_channel_id", exc_info=True)
        raise


def _migrate_leads_offer_scoped_channel_index() -> None:
    """Permit a new offer on the same chat to count the same person again."""
    with engine.begin() as con:
        if con.dialect.name == "postgresql":
            con.exec_driver_sql(
                "ALTER TABLE leads ADD COLUMN IF NOT EXISTS source_channel_id BIGINT"
            )
            con.exec_driver_sql(
                "UPDATE leads SET source_channel_id = offers.channel_id "
                "FROM offers WHERE leads.offer_id = offers.id "
                "AND leads.source_channel_id IS NULL"
            )
        con.exec_driver_sql("DROP INDEX IF EXISTS idx_leads_user_source_channel_unique")
        con.exec_driver_sql(
            "CREATE INDEX IF NOT EXISTS idx_leads_user_source_channel "
            "ON leads(user_tg_id, source_channel_id)"
        )


def _migrate_lead_attribution_events_untracked() -> None:
    """Allow an attribution audit record to end at an external invite link.

    Older installations required a target offer and worker for every audit
    row.  That cannot truthfully represent a newer request through a link the
    bot did not create, so SQLite needs a small table rebuild to make those
    two target columns nullable.
    """
    try:
        with engine.begin() as con:
            tables = {
                row[0]
                for row in con.exec_driver_sql(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            }
            if "lead_attribution_events" not in tables:
                return

            columns_info = con.exec_driver_sql(
                "PRAGMA table_info(lead_attribution_events)"
            ).fetchall()
            columns = {row[1]: row for row in columns_info}
            target_is_required = bool(
                columns.get("new_offer_id", (None, None, None, 0))[3]
                or columns.get("new_worker_id", (None, None, None, 0))[3]
            )
            has_kind = "attribution_kind" in columns
            occurred_at_is_required = bool(
                columns.get("occurred_at", (None, None, None, 0))[3]
            )

            if target_is_required or not occurred_at_is_required:
                kind_expr = "COALESCE(attribution_kind, 'tracked')" if has_kind else "'tracked'"
                context_expr = "context_offer_id" if "context_offer_id" in columns else "NULL"
                con.exec_driver_sql("""
                    CREATE TABLE lead_attribution_events_new (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        user_tg_id BIGINT NOT NULL,
                        source_channel_id BIGINT NOT NULL,
                        context_offer_id INTEGER,
                        previous_offer_id INTEGER,
                        previous_worker_id INTEGER,
                        previous_invite_link TEXT NOT NULL DEFAULT '',
                        new_offer_id INTEGER,
                        new_worker_id INTEGER,
                        new_invite_link TEXT NOT NULL DEFAULT '',
                        attribution_kind VARCHAR(24) NOT NULL DEFAULT 'tracked',
                        occurred_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
                    )
                """)
                con.exec_driver_sql(f"""
                    INSERT INTO lead_attribution_events_new(
                        id, user_tg_id, source_channel_id,
                        context_offer_id,
                        previous_offer_id, previous_worker_id, previous_invite_link,
                        new_offer_id, new_worker_id, new_invite_link,
                        attribution_kind, occurred_at
                    )
                    SELECT
                        id, user_tg_id, source_channel_id,
                        {context_expr},
                        previous_offer_id, previous_worker_id, COALESCE(previous_invite_link, ''),
                        new_offer_id, new_worker_id, COALESCE(new_invite_link, ''),
                        {kind_expr}, COALESCE(occurred_at, CURRENT_TIMESTAMP)
                    FROM lead_attribution_events
                """)
                con.exec_driver_sql("DROP TABLE lead_attribution_events")
                con.exec_driver_sql(
                    "ALTER TABLE lead_attribution_events_new RENAME TO lead_attribution_events"
                )
            elif not has_kind:
                con.exec_driver_sql(
                    "ALTER TABLE lead_attribution_events "
                    "ADD COLUMN attribution_kind VARCHAR(24) NOT NULL DEFAULT 'tracked'"
                )

            con.exec_driver_sql(
                "CREATE INDEX IF NOT EXISTS idx_lead_attribution_events_previous_offer "
                "ON lead_attribution_events(previous_offer_id, occurred_at)"
            )
            con.exec_driver_sql(
                "CREATE INDEX IF NOT EXISTS idx_lead_attribution_events_new_offer "
                "ON lead_attribution_events(new_offer_id, occurred_at)"
            )
            con.exec_driver_sql(
                "CREATE INDEX IF NOT EXISTS idx_lead_attribution_events_previous_worker "
                "ON lead_attribution_events(previous_worker_id, occurred_at)"
            )
            con.exec_driver_sql(
                "CREATE INDEX IF NOT EXISTS idx_lead_attribution_events_new_worker "
                "ON lead_attribution_events(new_worker_id, occurred_at)"
            )
            con.exec_driver_sql(
                "CREATE INDEX IF NOT EXISTS idx_lead_attribution_events_user_channel "
                "ON lead_attribution_events(user_tg_id, source_channel_id, occurred_at)"
            )
    except Exception:
        logging.error("[leads] Failed to migrate untracked attribution events", exc_info=True)
        raise


def _migrate_leads_add_indexes():
    """Ð”Ð¾Ð±Ð°Ð²Ð»ÑÐµÑ‚ ÐºÑ€Ð¸Ñ‚Ð¸Ñ‡Ð½Ñ‹Ðµ Ð¸Ð½Ð´ÐµÐºÑÑ‹ Ð´Ð»Ñ Ñ‚Ð°Ð±Ð»Ð¸Ñ†Ñ‹ leads Ð´Ð»Ñ Ð±Ñ‹ÑÑ‚Ñ€Ð¾Ð³Ð¾ Ð¿Ð¾Ð´ÑÑ‡ÐµÑ‚Ð° Ð·Ð°ÑÐ²Ð¾Ðº.
    
    ÐšÐ Ð˜Ð¢Ð˜Ð§ÐÐž: Ð£Ð´Ð°Ð»ÑÐµÑ‚ Ð´ÑƒÐ±Ð»Ð¸ Ð¿Ñ€Ð¸ ÐºÐ°Ð¶Ð´Ð¾Ð¼ Ð·Ð°Ð¿ÑƒÑÐºÐµ Ð´Ð»Ñ Ñ‚Ð¾Ñ‡Ð½Ð¾Ð¹ ÑÑ‚Ð°Ñ‚Ð¸ÑÑ‚Ð¸ÐºÐ¸.
    """
    import logging
    
    # ÐšÐ Ð˜Ð¢Ð˜Ð§ÐÐž: Ð¡Ð½Ð°Ñ‡Ð°Ð»Ð° ÑƒÐ´Ð°Ð»ÑÐµÐ¼ Ð´ÑƒÐ±Ð»Ð¸ Ð¿Ñ€Ð¸ ÐšÐÐ–Ð”ÐžÐœ Ð·Ð°Ð¿ÑƒÑÐºÐµ
    _cleanup_lead_duplicates()
    
    try:
        with engine.begin() as con:
            # ÐŸÑ€Ð¾Ð²ÐµÑ€ÑÐµÐ¼ ÑÑƒÑ‰ÐµÑÑ‚Ð²ÑƒÑŽÑ‰Ð¸Ðµ Ð¸Ð½Ð´ÐµÐºÑÑ‹
            indexes = con.exec_driver_sql("PRAGMA index_list(leads)").fetchall()
            index_names = [row[1] for row in indexes]
            
            # Ð¡Ð¾ÑÑ‚Ð°Ð²Ð½Ð¾Ð¹ Ð¸Ð½Ð´ÐµÐºÑ Ð´Ð»Ñ Ð¿Ð¾Ð´ÑÑ‡ÐµÑ‚Ð° Ð·Ð°ÑÐ²Ð¾Ðº Ñ€Ð°Ð±Ð¾Ñ‚Ð½Ð¸ÐºÐ° Ð¿Ð¾ Ð¿Ñ€Ð¾ÐµÐºÑ‚Ñƒ Ð·Ð° Ð¿ÐµÑ€Ð¸Ð¾Ð´
            if 'idx_leads_worker_offer_created' not in index_names:
                con.exec_driver_sql("""
                    CREATE INDEX IF NOT EXISTS idx_leads_worker_offer_created 
                    ON leads(worker_id, offer_id, created_at)
                """)
            
            # Ð˜Ð½Ð´ÐµÐºÑ Ð´Ð»Ñ Ð¿Ð¾Ð´ÑÑ‡ÐµÑ‚Ð° Ð·Ð°ÑÐ²Ð¾Ðº Ñ€Ð°Ð±Ð¾Ñ‚Ð½Ð¸ÐºÐ° (Ð±ÐµÐ· Ñ„Ð¸Ð»ÑŒÑ‚Ñ€Ð° Ð¿Ð¾ Ð¿Ñ€Ð¾ÐµÐºÑ‚Ñƒ)
            if 'idx_leads_worker_created' not in index_names:
                con.exec_driver_sql("""
                    CREATE INDEX IF NOT EXISTS idx_leads_worker_created 
                    ON leads(worker_id, created_at)
                """)
            
            # Ð˜Ð½Ð´ÐµÐºÑ Ð´Ð»Ñ Ð±Ñ‹ÑÑ‚Ñ€Ð¾Ð³Ð¾ Ð¿Ð¾Ð¸ÑÐºÐ° Ð¿Ð¾ offer_id (Ð´Ð»Ñ ÑÑ‚Ð°Ñ‚Ð¸ÑÑ‚Ð¸ÐºÐ¸)
            if 'idx_leads_offer_id' not in index_names:
                con.exec_driver_sql("""
                    CREATE INDEX IF NOT EXISTS idx_leads_offer_id 
                    ON leads(offer_id)
                """)

            if 'idx_leads_created_offer' not in index_names:
                con.exec_driver_sql("""
                    CREATE INDEX IF NOT EXISTS idx_leads_created_offer
                    ON leads(created_at, offer_id)
                """)

            if 'idx_leads_created_at' not in index_names:
                con.exec_driver_sql("""
                    CREATE INDEX IF NOT EXISTS idx_leads_created_at
                    ON leads(created_at)
                """)
            
            # Ð˜Ð½Ð´ÐµÐºÑ Ð´Ð»Ñ Ñ‚Ð¾Ñ‡Ð½Ð¾Ð³Ð¾ Ð¿Ð¾Ð´ÑÑ‡ÐµÑ‚Ð° Ð¿Ð¾ ÑÑÑ‹Ð»ÐºÐµ
            if 'idx_leads_invited_by_link' not in index_names:
                con.exec_driver_sql("""
                    CREATE INDEX IF NOT EXISTS idx_leads_invited_by_link 
                    ON leads(invited_by_link, offer_id)
                """)
            
            # The ORM already owns uq_leads_user_offer.  Remove the old
            # hand-created duplicate index left by an earlier migration.
            con.exec_driver_sql("DROP INDEX IF EXISTS idx_leads_user_offer_unique")
            
            # Ð˜Ð½Ð´ÐµÐºÑ Ð´Ð»Ñ worker_offer_links
            con.exec_driver_sql("CREATE INDEX IF NOT EXISTS idx_wol_offer_worker ON worker_offer_links(offer_id, worker_id)")
            
    except Exception as e:
        logging.error(f"[leads] Ошибка при создании индексов: {e}", exc_info=True)
    
    # ÐŸÑ€Ð¾Ð²ÐµÑ€ÑÐµÐ¼ ÐºÐ¾Ð½ÑÐ¸ÑÑ‚ÐµÐ½Ñ‚Ð½Ð¾ÑÑ‚ÑŒ ÑÑ‚Ð°Ñ‚Ð¸ÑÑ‚Ð¸ÐºÐ¸
    _verify_stats_consistency()


def _verify_stats_consistency():
    """ÐŸÑ€Ð¾Ð²ÐµÑ€ÑÐµÑ‚ ÐºÐ¾Ð½ÑÐ¸ÑÑ‚ÐµÐ½Ñ‚Ð½Ð¾ÑÑ‚ÑŒ ÑÑ‚Ð°Ñ‚Ð¸ÑÑ‚Ð¸ÐºÐ¸."""
    import logging
    try:
        with engine.begin() as con:
            result = con.exec_driver_sql("""
                SELECT COUNT(*) FROM (
                    SELECT user_tg_id, offer_id, COUNT(*) as cnt 
                    FROM leads GROUP BY user_tg_id, offer_id HAVING cnt > 1
                )
            """).fetchone()
            if result and result[0] > 0:
                logging.error(f"[leads] КРИТИЧНО: осталось {result[0]} групп дублей.")
            total = con.exec_driver_sql("SELECT COUNT(*) FROM leads").fetchone()[0]
            logging.info(f"[leads] Лидов в базе: {total}")
    except Exception as e:
        logging.error(f"ÐžÑˆÐ¸Ð±ÐºÐ° Ð¿Ñ€Ð¾Ð²ÐµÑ€ÐºÐ¸: {e}")


def _migrate_offers_add_columns():
    """Idempotent migration: ensure 'offers' has required columns."""
    try:
        with engine.begin() as con:
            cols = {r[1] for r in con.exec_driver_sql('PRAGMA table_info(offers)').fetchall()}
            wanted = {
                'payment_enabled': "INTEGER DEFAULT 1",
                'payment_delayed': "INTEGER DEFAULT 0",  # Ð Ð°Ð·Ñ€ÐµÑˆÐ¸Ñ‚ÑŒ Ð¿Ð¾Ð´Ð°Ñ‡Ñƒ Ð½Ð° Ð¾Ð¿Ð»Ð°Ñ‚Ñƒ Ð¿Ð¾ ÑƒÐ¼Ð¾Ð»Ñ‡Ð°Ð½Ð¸ÑŽ
                'payment_enabled_at': "DATETIME",
                'channel_access_checked_at': "DATETIME",
                'channel_access_last_ok_at': "DATETIME",
                'channel_access_failure_count': "INTEGER NOT NULL DEFAULT 0",
                'channel_access_failure_reason': "VARCHAR(64) NOT NULL DEFAULT ''",
                'channel_access_loss_at': "DATETIME",
                'channel_access_alert_sent_at': "DATETIME",
                'stop_reason': "VARCHAR(32)",
                'create_token': "TEXT",
                'lead_notification_threshold': "BIGINT",
                'lead_notification_reached_count': "BIGINT",
                'lead_notification_reached_at': "DATETIME",
                'lead_notification_completed_at': "DATETIME",
                'lead_notification_action': "VARCHAR(16) NOT NULL DEFAULT 'notify'",
                'auto_start_queued': "INTEGER NOT NULL DEFAULT 0",
                'auto_start_queued_at': "DATETIME",
                'auto_start_due_at': "DATETIME",
                'auto_start_trigger_offer_id': "INTEGER",
                'auto_start_attempts': "INTEGER NOT NULL DEFAULT 0",
                'auto_start_last_error': "TEXT NOT NULL DEFAULT ''",
                'image_file_id': "TEXT",
                'image_visible': "INTEGER NOT NULL DEFAULT 0",
            }
            for col, ddl in wanted.items():
                if col not in cols:
                    con.exec_driver_sql(f"ALTER TABLE offers ADD COLUMN {col} {ddl}")
            try:
                con.exec_driver_sql("UPDATE offers SET payment_delayed = 0 WHERE payment_delayed IS NULL")
                con.exec_driver_sql(
                    "UPDATE offers "
                    "SET payment_delayed = CASE "
                    "WHEN lower(trim(CAST(payment_delayed AS TEXT))) IN ('1','true','yes','on') THEN 1 "
                    "ELSE 0 END "
                    "WHERE payment_delayed IS NOT CASE "
                    "WHEN lower(trim(CAST(payment_delayed AS TEXT))) IN ('1','true','yes','on') THEN 1 "
                    "ELSE 0 END"
                )
                con.exec_driver_sql(
                    "UPDATE offers "
                    "SET payment_enabled = CASE "
                    "WHEN lower(trim(CAST(payment_enabled AS TEXT))) IN ('1','true','yes','on') THEN 1 "
                    "ELSE 0 END "
                    "WHERE payment_enabled IS NOT NULL AND payment_enabled IS NOT CASE "
                    "WHEN lower(trim(CAST(payment_enabled AS TEXT))) IN ('1','true','yes','on') THEN 1 "
                    "ELSE 0 END"
                )
                con.exec_driver_sql(
                    "UPDATE offers "
                    "SET payment_enabled_at = CURRENT_TIMESTAMP "
                    "WHERE payment_enabled_at IS NULL "
                    "AND is_open = 0 "
                    "AND payment_enabled = 1 "
                    "AND (payment_delayed = 0 OR payment_delayed IS NULL)"
                )
                con.exec_driver_sql(
                    "UPDATE offers "
                    "SET payment_enabled_at = NULL "
                    "WHERE payment_enabled_at IS NOT NULL "
                    "AND (is_open = 1 OR payment_enabled = 0 OR payment_delayed = 1)"
                )
                con.exec_driver_sql(
                    "UPDATE offers SET lead_notification_action = 'notify' "
                    "WHERE lead_notification_action IS NULL "
                    "OR lower(trim(lead_notification_action)) NOT IN ('notify', 'stop')"
                )
                con.exec_driver_sql(
                    "UPDATE offers SET auto_start_queued = CASE "
                    "WHEN lower(trim(CAST(auto_start_queued AS TEXT))) IN ('1','true','yes','on') THEN 1 "
                    "ELSE 0 END "
                    "WHERE auto_start_queued IS NOT CASE "
                    "WHEN lower(trim(CAST(auto_start_queued AS TEXT))) IN ('1','true','yes','on') THEN 1 "
                    "ELSE 0 END"
                )
                con.exec_driver_sql(
                    "UPDATE offers SET auto_start_queued = 0, "
                    "auto_start_queued_at = NULL, auto_start_due_at = NULL, "
                    "auto_start_trigger_offer_id = NULL "
                    "WHERE is_open = 1 AND auto_start_queued = 1"
                )
                con.exec_driver_sql(
                    "UPDATE offers SET payment_enabled = 0, payment_delayed = 0, "
                    "payment_enabled_at = NULL, stop_at = NULL, stop_reason = NULL "
                    "WHERE auto_start_queued = 1 AND ("
                    "payment_enabled IS NOT 0 OR payment_delayed IS NOT 0 "
                    "OR payment_enabled_at IS NOT NULL OR stop_at IS NOT NULL "
                    "OR stop_reason IS NOT NULL)"
                )
                con.exec_driver_sql(
                    "UPDATE offers SET auto_start_attempts = 0 WHERE auto_start_attempts IS NULL"
                )
                con.exec_driver_sql(
                    "UPDATE offers SET auto_start_last_error = '' WHERE auto_start_last_error IS NULL"
                )
                con.exec_driver_sql(
                    "UPDATE offers SET image_visible = CASE "
                    "WHEN image_file_id IS NOT NULL AND trim(image_file_id) != '' "
                    "AND lower(trim(CAST(image_visible AS TEXT))) IN ('1','true','yes','on') THEN 1 "
                    "ELSE 0 END "
                    "WHERE image_visible IS NOT CASE "
                    "WHEN image_file_id IS NOT NULL AND trim(image_file_id) != '' "
                    "AND lower(trim(CAST(image_visible AS TEXT))) IN ('1','true','yes','on') THEN 1 "
                    "ELSE 0 END"
                )
            except Exception:
                pass
            # Уникальный индекс по create_token для идемпотентности
            try:
                idx_rows = con.exec_driver_sql("PRAGMA index_list(offers)").fetchall()
                idx_names = {row[1] for row in idx_rows}
                if 'idx_offers_create_token_unique' not in idx_names:
                    con.exec_driver_sql(
                        "CREATE UNIQUE INDEX IF NOT EXISTS idx_offers_create_token_unique ON offers(create_token)"
                    )
            except Exception:
                pass
    except Exception:
        pass


def _ensure_model_indexes() -> None:
    """Create newly declared non-destructive indexes on existing databases."""
    for table in Base.metadata.sorted_tables:
        for index in table.indexes:
            index.create(bind=engine, checkfirst=True)


def _ensure_lead_count_calculation_revision_row() -> None:
    """Create the cache-epoch singleton before any business transaction uses it."""
    with engine.begin() as connection:
        if connection.dialect.name == "postgresql":
            connection.exec_driver_sql(
                "INSERT INTO lead_count_calculation_revision (id, revision) "
                "VALUES (1, 0) ON CONFLICT (id) DO NOTHING"
            )
        else:
            connection.exec_driver_sql(
                "INSERT OR IGNORE INTO lead_count_calculation_revision (id, revision) "
                "VALUES (1, 0)"
            )


def _ensure_postgresql_wide_columns() -> None:
    """Widen append-only identifiers and accumulated money without data loss.

    These idempotent conversions run before the schema is accepted as ready,
    so an older INTEGER deployment cannot overflow under multi-million traffic.
    """
    bigint_columns = (
        ("leads", "id"),
        ("lead_attribution_events", "id"),
        ("lead_ingest_events", "id"),
        ("traffer_lead_notifications", "id"),
        ("traffer_lead_notifications", "ingest_event_id"),
        ("offer_worker_final_leads", "id"),
        ("offer_worker_final_leads", "source_lead_id"),
        ("offer_worker_finals", "final_earned_cents"),
        ("payments", "amount_uah"),
        ("payment_items", "leads_count"),
        ("payment_items", "subtotal_uah"),
        ("adjustments", "amount_uah"),
        ("admin_deduction_applications", "amount_uah"),
    )
    postgres_lead_columns = {
        column["name"] for column in inspect(engine).get_columns("leads")
    }
    lead_observation_column_was_missing = (
        "attribution_observed_at" not in postgres_lead_columns
    )
    with engine.begin() as connection:
        connection.execute(_sql_text(
            "ALTER TABLE leads ADD COLUMN IF NOT EXISTS attribution_observed_at TIMESTAMPTZ"
        ))
        if lead_observation_column_was_missing:
            connection.execute(_sql_text("""
                UPDATE leads
                SET attribution_observed_at = created_at
                WHERE attribution_observed_at IS NULL
            """))
        connection.execute(_sql_text(
            "ALTER TABLE offers ADD COLUMN IF NOT EXISTS lead_notification_threshold BIGINT"
        ))
        connection.execute(_sql_text(
            "ALTER TABLE offers ADD COLUMN IF NOT EXISTS lead_notification_reached_count BIGINT"
        ))
        connection.execute(_sql_text(
            "ALTER TABLE offers ADD COLUMN IF NOT EXISTS lead_notification_reached_at TIMESTAMPTZ"
        ))
        connection.execute(_sql_text(
            "ALTER TABLE offers ADD COLUMN IF NOT EXISTS lead_notification_completed_at TIMESTAMPTZ"
        ))
        connection.execute(_sql_text(
            "ALTER TABLE offers ADD COLUMN IF NOT EXISTS lead_notification_action VARCHAR(16) NOT NULL DEFAULT 'notify'"
        ))
        connection.execute(_sql_text(
            "ALTER TABLE offers ADD COLUMN IF NOT EXISTS auto_start_queued BOOLEAN NOT NULL DEFAULT FALSE"
        ))
        connection.execute(_sql_text(
            "ALTER TABLE offers ADD COLUMN IF NOT EXISTS auto_start_queued_at TIMESTAMPTZ"
        ))
        connection.execute(_sql_text(
            "ALTER TABLE offers ADD COLUMN IF NOT EXISTS auto_start_due_at TIMESTAMPTZ"
        ))
        connection.execute(_sql_text(
            "ALTER TABLE offers ADD COLUMN IF NOT EXISTS auto_start_trigger_offer_id INTEGER"
        ))
        connection.execute(_sql_text(
            "ALTER TABLE offers ADD COLUMN IF NOT EXISTS auto_start_attempts INTEGER NOT NULL DEFAULT 0"
        ))
        connection.execute(_sql_text(
            "ALTER TABLE offers ADD COLUMN IF NOT EXISTS auto_start_last_error TEXT NOT NULL DEFAULT ''"
        ))
        connection.execute(_sql_text(
            "ALTER TABLE offers ADD COLUMN IF NOT EXISTS image_file_id TEXT"
        ))
        connection.execute(_sql_text(
            "ALTER TABLE offers ADD COLUMN IF NOT EXISTS image_visible BOOLEAN NOT NULL DEFAULT FALSE"
        ))
        connection.execute(_sql_text(
            "UPDATE offers SET lead_notification_action = 'notify' "
            "WHERE lead_notification_action IS NULL "
            "OR lower(trim(lead_notification_action)) NOT IN ('notify', 'stop')"
        ))
        connection.execute(_sql_text(
            "UPDATE offers SET auto_start_queued = FALSE, "
            "auto_start_queued_at = NULL, auto_start_due_at = NULL, "
            "auto_start_trigger_offer_id = NULL "
            "WHERE is_open = TRUE AND auto_start_queued = TRUE"
        ))
        connection.execute(_sql_text(
            "UPDATE offers SET image_visible = FALSE "
            "WHERE image_visible IS TRUE "
            "AND (image_file_id IS NULL OR btrim(image_file_id) = '')"
        ))
        connection.execute(_sql_text(
            "UPDATE offers SET payment_enabled = FALSE, payment_delayed = FALSE, "
            "payment_enabled_at = NULL, stop_at = NULL, stop_reason = NULL "
            "WHERE auto_start_queued = TRUE AND ("
            "payment_enabled IS DISTINCT FROM FALSE "
            "OR payment_delayed IS DISTINCT FROM FALSE "
            "OR payment_enabled_at IS NOT NULL OR stop_at IS NOT NULL "
            "OR stop_reason IS NOT NULL)"
        ))
        connection.execute(_sql_text(
            "ALTER TABLE profiles ADD COLUMN IF NOT EXISTS usdt_bep20 TEXT NOT NULL DEFAULT ''"
        ))
        connection.execute(_sql_text(
            "ALTER TABLE profiles ADD COLUMN IF NOT EXISTS usdt_ton TEXT NOT NULL DEFAULT ''"
        ))
        connection.execute(_sql_text(
            "ALTER TABLE profiles ADD COLUMN IF NOT EXISTS "
            "preferred_usdt_network VARCHAR(16) NOT NULL DEFAULT 'trc20'"
        ))
        connection.execute(_sql_text(
            "UPDATE profiles SET preferred_usdt_network = 'trc20' "
            "WHERE preferred_usdt_network IS NULL "
            "OR lower(trim(preferred_usdt_network)) NOT IN ('trc20', 'bep20', 'ton')"
        ))
        connection.execute(_sql_text(
            "ALTER TABLE payments ADD COLUMN IF NOT EXISTS "
            "payout_network VARCHAR(16) NOT NULL DEFAULT 'trc20'"
        ))
        connection.execute(_sql_text(
            "ALTER TABLE payments ADD COLUMN IF NOT EXISTS "
            "wallets_snapshot TEXT NOT NULL DEFAULT '[]'"
        ))
        connection.execute(_sql_text(
            "UPDATE payments SET payout_network = 'trc20' "
            "WHERE payout_network IS NULL "
            "OR lower(trim(payout_network)) NOT IN ('trc20', 'bep20', 'ton', 'external', 'link')"
        ))
        connection.execute(_sql_text(
            "ALTER TABLE leads ADD COLUMN IF NOT EXISTS language_code VARCHAR(16)"
        ))
        connection.execute(_sql_text(
            "ALTER TABLE lead_ingest_events ADD COLUMN IF NOT EXISTS language_code VARCHAR(16)"
        ))
        connection.execute(_sql_text(
            "ALTER TABLE offer_worker_final_leads ADD COLUMN IF NOT EXISTS language_code VARCHAR(16)"
        ))
        connection.execute(_sql_text(
            "ALTER TABLE traffic_quality_alerts ADD COLUMN IF NOT EXISTS "
            "last_signal_type VARCHAR(24) NOT NULL DEFAULT 'nonstandard'"
        ))
        connection.execute(_sql_text(
            "ALTER TABLE offer_worker_finals ADD COLUMN IF NOT EXISTS "
            "snapshot_complete BOOLEAN NOT NULL DEFAULT FALSE"
        ))
        current_types = {
            (str(table_name), str(column_name)): (
                str(data_type), int(max_length) if max_length is not None else None
            )
            for table_name, column_name, data_type, max_length in connection.execute(_sql_text(
                "SELECT table_name, column_name, data_type, character_maximum_length "
                "FROM information_schema.columns "
                "WHERE table_schema = current_schema()"
            )).all()
        }
        # ALTER COLUMN TYPE takes a strong table lock in PostgreSQL.  Execute
        # it only for an actually old INTEGER deployment, never on every VPS
        # restart once a multi-million-row table is already BIGINT.
        for table_name, column_name in bigint_columns:
            if current_types.get((table_name, column_name), (None, None))[0] != "bigint":
                connection.execute(_sql_text(
                    f'ALTER TABLE "{table_name}" ALTER COLUMN "{column_name}" TYPE BIGINT'
                ))
            if column_name == "id":
                sequence_name = connection.scalar(
                    _sql_text("SELECT pg_get_serial_sequence(:table_name, 'id')"),
                    {"table_name": table_name},
                )
                if sequence_name:
                    # Widening a SERIAL column does not widen its owned
                    # sequence. Without this, nextval() still stops at the
                    # 32-bit boundary even though the column is BIGINT.
                    sequence_is_bigint = connection.scalar(
                        _sql_text(
                            "SELECT seqtypid = 'bigint'::regtype FROM pg_sequence "
                            "WHERE seqrelid = CAST(:sequence_name AS regclass)"
                        ),
                        {"sequence_name": sequence_name},
                    )
                    if not sequence_is_bigint:
                        connection.execute(
                            _sql_text(f"ALTER SEQUENCE {sequence_name} AS BIGINT")
                        )

        # Existing installations created this mirror as VARCHAR(32), while a
        # valid TRC20 address is 34 characters. This conversion is metadata-only
        # and preserves all existing requisites.
        for table_name, column_name, minimum_length in (
            ("workers", "payout_method", 64),
            ("payments", "usdt_trc20", 128),
            ("workers", "display_name", 160),
        ):
            data_type, max_length = current_types.get((table_name, column_name), (None, None))
            if data_type == "text" or (
                data_type == "character varying"
                and (max_length is None or max_length >= minimum_length)
            ):
                continue
            connection.execute(_sql_text(
                f'ALTER TABLE "{table_name}" ALTER COLUMN "{column_name}" '
                f'TYPE VARCHAR({minimum_length})'
            ))
        # PostgreSQL requests an exclusive table lock even with IF NOT EXISTS.
        if ("worker_offer_links", "creation_request_key") not in current_types:
            connection.execute(_sql_text(
                "ALTER TABLE worker_offer_links ADD COLUMN IF NOT EXISTS "
                "creation_request_key VARCHAR(128)"
            ))

        backfill_marker = connection.scalar(_sql_text(
            "SELECT value FROM settings WHERE key = 'snapshot_complete_backfill_v1'"
        ))
        if str(backfill_marker or "") != "1":
            connection.execute(_sql_text(
                "UPDATE offer_worker_finals AS final SET snapshot_complete = TRUE "
                "WHERE snapshot_complete IS FALSE AND raw_leads = ("
                "SELECT COUNT(*) FROM offer_worker_final_leads AS frozen "
                "WHERE frozen.offer_id = final.offer_id "
                "AND frozen.worker_id = final.worker_id)"
            ))
            connection.execute(_sql_text(
                "INSERT INTO settings (key, value) VALUES "
                "('snapshot_complete_backfill_v1', '1') "
                "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value"
            ))


def _ensure_postgresql_schema_guards() -> None:
    """Install the partial uniqueness rules used by the attribution flows."""
    statements = (
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_wol_offer_invite_link_unique "
        "ON worker_offer_links (offer_id, invite_link) "
        "WHERE invite_link IS NOT NULL AND btrim(invite_link) <> ''",
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_offers_create_token_unique "
        "ON offers (create_token) "
        "WHERE create_token IS NOT NULL AND btrim(create_token) <> ''",
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_offers_open_channel_unique "
        "ON offers (channel_id) WHERE is_open IS TRUE",
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_link_permissions_worker_global_unique "
        "ON link_permissions (worker_id) WHERE offer_id IS NULL",
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_link_requests_one_pending "
        "ON link_requests (worker_id, offer_id) WHERE status = 'pending'",
        "ALTER TABLE lead_ingest_events SET ("
        "fillfactor = 90, autovacuum_vacuum_scale_factor = 0.02, "
        "autovacuum_analyze_scale_factor = 0.01, autovacuum_vacuum_threshold = 10000)",
        "ALTER TABLE leads SET ("
        "autovacuum_vacuum_scale_factor = 0.05, autovacuum_analyze_scale_factor = 0.02)",
        "ALTER TABLE offer_worker_final_leads SET ("
        "autovacuum_vacuum_scale_factor = 0.05, autovacuum_analyze_scale_factor = 0.02)",
        "ALTER TABLE lead_attribution_events SET ("
        "autovacuum_vacuum_scale_factor = 0.05, autovacuum_analyze_scale_factor = 0.02)",
    )
    with engine.begin() as connection:
        for statement in statements:
            connection.execute(_sql_text(statement))


def _initialize_postgresql_money_marker() -> None:
    """Mark a fresh PostgreSQL schema as cents-based, fail closed otherwise."""
    with SessionLocal() as s:
        marker = s.scalar(select(Setting).where(Setting.key == "prices_in_cents"))
        if marker is not None:
            if str(marker.value) != "1":
                raise RuntimeError("PostgreSQL prices_in_cents marker is invalid")
            return

        has_money_data = any(
            int(s.scalar(select(func.count(model.id))) or 0) > 0
            for model in (Offer, Payment, PaymentItem, FinancialAdjustment)
        )
        if has_money_data:
            raise RuntimeError(
                "Existing PostgreSQL data has no prices_in_cents marker; "
                "run an explicit reviewed migration before starting the bot"
            )
        s.add(Setting(key="prices_in_cents", value="1"))
        s.commit()


def _remove_legacy_offer_final_adjustments() -> None:
    """Remove the retired percentage-adjustment field from frozen offer totals."""
    try:
        with engine.begin() as con:
            columns = {
                row[1]
                for row in con.exec_driver_sql("PRAGMA table_info(offer_worker_finals)").fetchall()
            }
            if "adjusted_leads" in columns:
                con.exec_driver_sql("ALTER TABLE offer_worker_finals DROP COLUMN adjusted_leads")
    except Exception:
        logging.error("[offers] Failed to remove legacy adjusted lead totals", exc_info=True)
        raise


def _remove_legacy_client_price_column() -> None:
    """Permanently remove the retired customer-price column from offers."""
    try:
        with engine.begin() as con:
            columns = {
                row[1]
                for row in con.exec_driver_sql("PRAGMA table_info(offers)").fetchall()
            }
            if "client_price_uah" in columns:
                con.exec_driver_sql("ALTER TABLE offers DROP COLUMN client_price_uah")
    except Exception:
        logging.error("[offers] Failed to remove retired customer-price data", exc_info=True)
        raise


def _migrate_link_permissions_global_unique() -> None:
    """Keep one default link limit per worker and enforce it at database level."""
    try:
        with engine.begin() as con:
            duplicate_workers = con.exec_driver_sql(
                "SELECT worker_id FROM link_permissions "
                "WHERE offer_id IS NULL GROUP BY worker_id HAVING COUNT(*) > 1"
            ).fetchall()
            for (worker_id,) in duplicate_workers:
                con.exec_driver_sql(
                    "DELETE FROM link_permissions "
                    "WHERE worker_id = ? AND offer_id IS NULL "
                    "AND id <> (SELECT MAX(id) FROM link_permissions "
                    "WHERE worker_id = ? AND offer_id IS NULL)",
                    (worker_id, worker_id),
                )
            con.exec_driver_sql(
                "CREATE UNIQUE INDEX IF NOT EXISTS "
                "idx_link_permissions_worker_global_unique "
                "ON link_permissions(worker_id) WHERE offer_id IS NULL"
            )
    except Exception:
        logging.error("[links] Failed to normalize default worker link limits", exc_info=True)
        raise


def _remove_legacy_personal_payment_fields() -> None:
    """Permanently remove retired card and editable-profile columns."""
    legacy_columns = {
        "workers": ("payout_card", "public_name"),
        "payments": ("card_number",),
        "profiles": ("display_name", "bio", "card_number"),
    }
    try:
        with engine.begin() as con:
            for table_name, columns_to_drop in legacy_columns.items():
                existing = {
                    row[1]
                    for row in con.exec_driver_sql(f"PRAGMA table_info({table_name})").fetchall()
                }
                for column_name in columns_to_drop:
                    if column_name in existing:
                        con.exec_driver_sql(
                            f"ALTER TABLE {table_name} DROP COLUMN {column_name}"
                        )
    except Exception:
        logging.error("[database] Failed to remove retired personal payment fields", exc_info=True)
        raise


def _migrate_offers_add_indexes():
    """Add indexes for offers hot-path queries."""
    try:
        with engine.begin() as con:
            idx_rows = con.exec_driver_sql("PRAGMA index_list(offers)").fetchall()
            idx_names = {row[1] for row in idx_rows}
            if 'idx_offers_channel_open' not in idx_names:
                con.exec_driver_sql(
                    "CREATE INDEX IF NOT EXISTS idx_offers_channel_open ON offers(channel_id, is_open)"
                )
            if 'idx_offers_channel_start' not in idx_names:
                con.exec_driver_sql(
                    "CREATE INDEX IF NOT EXISTS idx_offers_channel_start ON offers(channel_id, start_at)"
                )
            if 'idx_offers_is_open' not in idx_names:
                con.exec_driver_sql(
                    "CREATE INDEX IF NOT EXISTS idx_offers_is_open ON offers(is_open)"
                )
            if 'idx_offers_start_at' not in idx_names:
                con.exec_driver_sql(
                    "CREATE INDEX IF NOT EXISTS idx_offers_start_at ON offers(start_at)"
                )
            if 'idx_offers_open_channel_unique' not in idx_names:
                duplicate_open_channels = con.exec_driver_sql(
                    """
                    SELECT channel_id, COUNT(*) AS cnt
                    FROM offers
                    WHERE is_open = 1
                    GROUP BY channel_id
                    HAVING COUNT(*) > 1
                    LIMIT 5
                    """
                ).fetchall()
                if duplicate_open_channels:
                    raise RuntimeError(
                        "Cannot enforce one open offer per channel; "
                        "duplicate open offers exist for channels "
                        + str(
                            [
                                (int(row[0]), int(row[1]))
                                for row in duplicate_open_channels
                                if row and row[0] is not None
                            ]
                        )
                    )
                else:
                    con.exec_driver_sql(
                        """
                        CREATE UNIQUE INDEX IF NOT EXISTS idx_offers_open_channel_unique
                        ON offers(channel_id)
                        WHERE is_open = 1
                        """
                    )
    except Exception:
        logging.error("[offers] Failed to create required offer indexes", exc_info=True)
        raise



def _migrate_workers_add_broadcast_fields():
    """Add broadcast fields to existing SQLite and PostgreSQL databases."""
    with engine.begin() as con:
        existing = {column["name"] for column in inspect(con).get_columns("workers")}
        for name in (
            "broadcast_fail_count",
            "last_broadcast_error_at",
            "approval_notified_at",
            "rejected_at",
            "last_started_bot_username",
            "last_started_at",
        ):
            if name in existing:
                continue
            column_type = Worker.__table__.c[name].type.compile(dialect=con.dialect)
            default = " DEFAULT 0" if name == "broadcast_fail_count" else ""
            if_missing = " IF NOT EXISTS" if con.dialect.name == "postgresql" else ""
            con.exec_driver_sql(
                f"ALTER TABLE workers ADD COLUMN{if_missing} {name} {column_type}{default}"
            )
        con.exec_driver_sql(
            """
            UPDATE workers
            SET last_started_bot_username = LOWER(REPLACE(TRIM(last_started_bot_username), '@', ''))
            WHERE last_started_bot_username IS NOT NULL
              AND TRIM(last_started_bot_username) <> ''
              AND last_started_bot_username <> LOWER(REPLACE(TRIM(last_started_bot_username), '@', ''))
            """
        )


def _migrate_workers_add_fixed_price():
    """Add the optional personal per-lead rate without touching existing workers."""
    try:
        with engine.begin() as con:
            cols = {r[1] for r in con.exec_driver_sql("PRAGMA table_info(workers)").fetchall()}
            if "fixed_price_uah" not in cols:
                con.exec_driver_sql("ALTER TABLE workers ADD COLUMN fixed_price_uah INTEGER")
    except Exception:
        pass


def _migrate_workers_hub_columns() -> None:
    """Migrate Hub entitlement fields and invalidate decisions made from old cards."""
    with engine.begin() as con:
        existing = {column["name"] for column in inspect(con).get_columns("workers")}
        if "soft_access" not in existing:
            con.exec_driver_sql(
                "ALTER TABLE workers ADD COLUMN soft_access BOOLEAN NOT NULL DEFAULT FALSE"
            )
        elif con.dialect.name == 'sqlite':
            con.exec_driver_sql("UPDATE workers SET soft_access = 0 WHERE soft_access IS NULL OR lower(soft_access) = 'false'")
            # Existing tables created with the earlier quoted default keep that default.
            con.exec_driver_sql("""CREATE TRIGGER IF NOT EXISTS workers_hub_normalize_insert
                AFTER INSERT ON workers WHEN typeof(NEW.soft_access) = 'text'
                BEGIN UPDATE workers SET soft_access = 0 WHERE id = NEW.id; END""")
        if "soft_access_revision" not in existing:
            con.exec_driver_sql("ALTER TABLE workers ADD COLUMN soft_access_revision BIGINT NOT NULL DEFAULT 0")
        if con.dialect.name == 'sqlite':
            con.exec_driver_sql("""CREATE TRIGGER IF NOT EXISTS workers_hub_access_revision
                AFTER UPDATE OF soft_access, is_approved, is_blocked ON workers
                WHEN OLD.soft_access IS NOT NEW.soft_access OR OLD.is_approved IS NOT NEW.is_approved
                    OR OLD.is_blocked IS NOT NEW.is_blocked
                BEGIN UPDATE workers SET soft_access_revision = OLD.soft_access_revision + 1 WHERE id = NEW.id; END""")
        else:
            con.exec_driver_sql("""CREATE OR REPLACE FUNCTION hub_worker_access_revision() RETURNS trigger
                LANGUAGE plpgsql AS $$
                BEGIN
                    IF (NEW.soft_access, NEW.is_approved, NEW.is_blocked)
                        IS DISTINCT FROM (OLD.soft_access, OLD.is_approved, OLD.is_blocked) THEN
                        NEW.soft_access_revision := OLD.soft_access_revision + 1;
                    END IF;
                    RETURN NEW;
                END $$""")
            con.exec_driver_sql("DROP TRIGGER IF EXISTS workers_hub_access_revision ON workers")
            con.exec_driver_sql("""CREATE TRIGGER workers_hub_access_revision
                BEFORE UPDATE OF soft_access, is_approved, is_blocked ON workers
                FOR EACH ROW EXECUTE FUNCTION hub_worker_access_revision()""")
        if "last_section" not in existing:
            con.exec_driver_sql(
                "ALTER TABLE workers ADD COLUMN last_section VARCHAR(16) NOT NULL DEFAULT 'traffic'"
            )
        else:
            con.exec_driver_sql(
                "UPDATE workers SET last_section = 'traffic' "
                "WHERE last_section IS NULL OR lower(trim(last_section)) NOT IN ('traffic', 'soft')"
            )


def _migrate_leads_add_worker_price():
    """Add immutable rate snapshots; NULL safely falls back to the offer price for old leads."""
    try:
        with engine.begin() as con:
            cols = {r[1] for r in con.exec_driver_sql("PRAGMA table_info(leads)").fetchall()}
            if "worker_price_uah" not in cols:
                con.exec_driver_sql("ALTER TABLE leads ADD COLUMN worker_price_uah INTEGER")
    except Exception:
        pass


def _migrate_leads_add_attribution_observed_at() -> None:
    """Separate last-source ordering from the immutable counted lead date."""
    with engine.begin() as con:
        columns = {column["name"] for column in inspect(con).get_columns("leads")}
        column_was_missing = "attribution_observed_at" not in columns
        if column_was_missing:
            timestamp_type = (
                "TIMESTAMP WITH TIME ZONE"
                if con.dialect.name == "postgresql" else "DATETIME"
            )
            con.exec_driver_sql(
                "ALTER TABLE leads ADD COLUMN attribution_observed_at "
                f"{timestamp_type}"
            )
            con.execute(_sql_text("""
                UPDATE leads
                SET attribution_observed_at = created_at
                WHERE attribution_observed_at IS NULL
            """))


def _migrate_payments_add_origin():
    """Adds a stable origin marker to payments for safe admin-only rollbacks."""
    try:
        with engine.begin() as con:
            cols = {r[1] for r in con.exec_driver_sql("PRAGMA table_info(payments)").fetchall()}
            if "origin" not in cols:
                con.exec_driver_sql("ALTER TABLE payments ADD COLUMN origin VARCHAR(32) DEFAULT 'worker_request'")
            con.exec_driver_sql(
                "UPDATE payments SET origin = 'worker_request' "
                "WHERE origin IS NULL OR TRIM(CAST(origin AS TEXT)) = ''"
            )
    except Exception:
        pass


def _migrate_payments_add_wallet_network():
    """Tag legacy payments as TRC20 and add immutable available-wallet snapshots."""
    with engine.begin() as con:
        cols = {r[1] for r in con.exec_driver_sql("PRAGMA table_info(payments)").fetchall()}
        if "payout_network" not in cols:
            con.exec_driver_sql(
                "ALTER TABLE payments ADD COLUMN payout_network VARCHAR(16) NOT NULL DEFAULT 'trc20'"
            )
        if "wallets_snapshot" not in cols:
            con.exec_driver_sql(
                "ALTER TABLE payments ADD COLUMN wallets_snapshot TEXT NOT NULL DEFAULT '[]'"
            )
        con.exec_driver_sql(
            "UPDATE payments SET payout_network = 'trc20' "
            "WHERE payout_network IS NULL "
            "OR lower(trim(payout_network)) NOT IN ('trc20', 'bep20', 'ton', 'external', 'link')"
        )
        # Old checks had exactly one TRC20 wallet.  Preserve it as the only
        # selectable option, rather than making historical payment details
        # appear empty after the migration.
        con.exec_driver_sql(
            "UPDATE payments SET wallets_snapshot = "
            "CASE WHEN TRIM(COALESCE(usdt_trc20, '')) <> '' "
            "THEN '[{\"network\":\"trc20\",\"address\":\"' || "
            "replace(usdt_trc20, '\"', '') || '\"}]' ELSE '[]' END "
            "WHERE wallets_snapshot IS NULL OR TRIM(wallets_snapshot) = '' OR TRIM(wallets_snapshot) = '[]'"
        )


def _migrate_payment_statuses():
    """Normalize the retired rejected status to the current declined status."""
    try:
        with engine.begin() as con:
            con.exec_driver_sql(
                "UPDATE payments SET status = 'declined' "
                "WHERE lower(trim(CAST(status AS TEXT))) = 'rejected'"
            )
    except Exception:
        logging.warning("Failed to normalize payment statuses", exc_info=True)
        raise


def _migrate_link_requests_one_pending() -> None:
    """Allow only one active extra-link request per worker and offer.

    Telegram callbacks are retried and can arrive concurrently.  The database
    invariant is therefore required in addition to the handler's read/update
    logic.  Historical duplicate pending requests are retained as an audit
    trail but marked ``superseded``; the newest one remains actionable.
    """
    try:
        with engine.begin() as con:
            con.exec_driver_sql("""
                UPDATE link_requests
                SET status = lower(trim(COALESCE(status, 'pending')))
            """)
            con.exec_driver_sql("""
                UPDATE link_requests AS candidate
                SET status = 'superseded',
                    processed_at = COALESCE(processed_at, CURRENT_TIMESTAMP)
                WHERE candidate.status = 'pending'
                  AND EXISTS (
                      SELECT 1
                      FROM link_requests AS newer
                      WHERE newer.worker_id = candidate.worker_id
                        AND newer.offer_id = candidate.offer_id
                        AND newer.status = 'pending'
                        AND (
                            (newer.created_at IS NOT NULL AND candidate.created_at IS NULL)
                            OR newer.created_at > candidate.created_at
                            OR (
                                newer.created_at = candidate.created_at
                                AND newer.id > candidate.id
                            )
                            OR (
                                newer.created_at IS NULL
                                AND candidate.created_at IS NULL
                                AND newer.id > candidate.id
                            )
                        )
                  )
            """)
            con.exec_driver_sql("""
                CREATE UNIQUE INDEX IF NOT EXISTS idx_link_requests_one_pending
                ON link_requests(worker_id, offer_id)
                WHERE status = 'pending'
            """)
    except Exception:
        logging.error("[link_requests] Failed to enforce one pending request per worker and offer", exc_info=True)
        raise


def _migrate_offer_worker_finals():
    """Creates offer_worker_finals table used for frozen post-stop lead totals."""
    try:
        with engine.begin() as con:
            con.exec_driver_sql("""
                CREATE TABLE IF NOT EXISTS offer_worker_finals (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    offer_id INTEGER NOT NULL REFERENCES offers(id) ON DELETE CASCADE,
                    worker_id INTEGER NOT NULL REFERENCES workers(id) ON DELETE CASCADE,
                    raw_leads INTEGER NOT NULL DEFAULT 0,
                    final_earned_cents INTEGER NOT NULL DEFAULT 0,
                    snapshot_complete INTEGER NOT NULL DEFAULT 0,
                    stop_notification_queued_at DATETIME,
                    created_at DATETIME DEFAULT CURRENT_TIMESTAMP
                )
            """)
            cols = {r[1] for r in con.exec_driver_sql("PRAGMA table_info(offer_worker_finals)").fetchall()}
            if 'raw_leads' not in cols:
                con.exec_driver_sql("ALTER TABLE offer_worker_finals ADD COLUMN raw_leads INTEGER NOT NULL DEFAULT 0")
            if 'final_earned_cents' not in cols:
                con.exec_driver_sql(
                    "ALTER TABLE offer_worker_finals ADD COLUMN final_earned_cents INTEGER NOT NULL DEFAULT 0"
                )
            if 'snapshot_complete' not in cols:
                con.exec_driver_sql(
                    "ALTER TABLE offer_worker_finals "
                    "ADD COLUMN snapshot_complete INTEGER NOT NULL DEFAULT 0"
                )
            if 'stop_notification_queued_at' not in cols:
                con.exec_driver_sql("ALTER TABLE offer_worker_finals ADD COLUMN stop_notification_queued_at DATETIME")
            idx_rows = con.exec_driver_sql("PRAGMA index_list(offer_worker_finals)").fetchall()
            idx_names = {row[1] for row in idx_rows}
            has_unique_offer_worker = False
            for row in idx_rows:
                idx_name = row[1]
                is_unique = bool(row[2])
                if not is_unique:
                    continue
                idx_cols = [c[2] for c in con.exec_driver_sql(f"PRAGMA index_info({idx_name})").fetchall()]
                if idx_cols == ["offer_id", "worker_id"] or set(idx_cols) == {"offer_id", "worker_id"}:
                    has_unique_offer_worker = True
                    break
            if not has_unique_offer_worker:
                con.exec_driver_sql("""
                    CREATE UNIQUE INDEX IF NOT EXISTS idx_offer_worker_finals_offer_worker
                    ON offer_worker_finals(offer_id, worker_id)
                """)
            if 'idx_offer_worker_finals_offer' not in idx_names:
                con.exec_driver_sql("""
                    CREATE INDEX IF NOT EXISTS idx_offer_worker_finals_offer
                    ON offer_worker_finals(offer_id)
                """)
            if 'idx_offer_worker_finals_worker' not in idx_names:
                con.exec_driver_sql("""
                    CREATE INDEX IF NOT EXISTS idx_offer_worker_finals_worker
                    ON offer_worker_finals(worker_id)
                """)
    except Exception:
        logging.error("[offers] Failed to migrate frozen offer totals", exc_info=True)
        raise


def _migrate_offer_worker_final_leads() -> None:
    """Create the immutable per-lead snapshots for closed offers."""
    try:
        OfferWorkerFinalLead.__table__.create(bind=engine, checkfirst=True)
    except Exception:
        logging.error("[offers] Failed to create frozen lead snapshots", exc_info=True)
        raise


def _migrate_traffic_quality_schema() -> None:
    """Add Telegram language storage and durable anti-fraud alert state."""
    try:
        with engine.begin() as con:
            targets = (
                ("leads", "language_code", "VARCHAR(16)"),
                ("lead_ingest_events", "language_code", "VARCHAR(16)"),
                ("offer_worker_final_leads", "language_code", "VARCHAR(16)"),
            )
            for table_name, column_name, ddl in targets:
                columns = {
                    row[1]
                    for row in con.exec_driver_sql(
                        f"PRAGMA table_info({table_name})"
                    ).fetchall()
                }
                if column_name not in columns:
                    con.exec_driver_sql(
                        f"ALTER TABLE {table_name} ADD COLUMN {column_name} {ddl}"
                    )
        TrafficQualityAlert.__table__.create(bind=engine, checkfirst=True)
        TrafficQualityAlertDelivery.__table__.create(bind=engine, checkfirst=True)
        with engine.begin() as con:
            alert_columns = {
                row[1]
                for row in con.exec_driver_sql(
                    "PRAGMA table_info(traffic_quality_alerts)"
                ).fetchall()
            }
            if "last_signal_type" not in alert_columns:
                con.exec_driver_sql(
                    "ALTER TABLE traffic_quality_alerts ADD COLUMN "
                    "last_signal_type VARCHAR(24) NOT NULL DEFAULT 'nonstandard'"
                )
    except Exception:
        logging.error("[traffic-quality] Failed to migrate language schema", exc_info=True)
        raise


def _backfill_closed_offer_finals() -> None:
    """Freeze legacy closed offers before their live attributions can move.

    Older databases have closed offers whose result existed only in ``leads``.
    A later join request in the same channel legitimately reassigns that live
    row, but must never rewrite the closed offer's result.  The backfill runs
    before channel-wide deduplication and creates snapshots only for offers
    that have no final rows yet, so it is safe to run at every startup.
    """
    try:
        with engine.begin() as con:
            offer_rows = con.exec_driver_sql(
                """
                SELECT id, price_uah, stop_at
                FROM offers
                WHERE COALESCE(is_open, 1) = 0
                  AND COALESCE(auto_start_queued, 0) = 0
                  AND NOT EXISTS (
                      SELECT 1
                      FROM offer_worker_finals final
                      WHERE final.offer_id = offers.id
                  )
                ORDER BY id ASC
                """
            ).fetchall()
            finalized_count = 0
            for offer_id_raw, offer_rate_raw, stop_at in offer_rows:
                offer_id = int(offer_id_raw)
                offer_rate = max(int(offer_rate_raw or 0), 0)
                final_created_at = stop_at or datetime.now(timezone.utc)
                lead_rows = con.exec_driver_sql(
                    """
                    SELECT id, worker_id, user_tg_id, invited_by_link,
                           language_code, worker_price_uah, created_at
                    FROM leads
                    WHERE offer_id = :offer_id
                    ORDER BY created_at ASC, id ASC
                    """,
                    {"offer_id": offer_id},
                ).fetchall()
                participant_rows = con.exec_driver_sql(
                    """
                    SELECT DISTINCT worker_id
                    FROM worker_offer_links
                    WHERE offer_id = :offer_id AND worker_id IS NOT NULL
                    """,
                    {"offer_id": offer_id},
                ).fetchall()

                totals_by_worker: dict[int, list[int]] = {}
                valid_leads: list[tuple[int, int, int, str, str, int, object]] = []
                for lead_id, worker_id_raw, user_tg_id, invite_link, language_code, worker_rate_raw, created_at in lead_rows:
                    if worker_id_raw is None:
                        continue
                    worker_id = int(worker_id_raw)
                    rate = max(
                        int(worker_rate_raw)
                        if worker_rate_raw is not None
                        else offer_rate,
                        0,
                    )
                    total = totals_by_worker.setdefault(worker_id, [0, 0])
                    total[0] += 1
                    total[1] += rate
                    if lead_id is not None and user_tg_id is not None and created_at is not None:
                        valid_leads.append((
                            int(lead_id),
                            worker_id,
                            int(user_tg_id),
                            str(invite_link or "").strip(),
                            str(language_code or "").strip() or None,
                            rate,
                            created_at,
                        ))

                participant_ids = {
                    int(worker_id)
                    for (worker_id,) in participant_rows
                    if worker_id is not None
                }
                for worker_id in sorted(participant_ids | set(totals_by_worker)):
                    lead_count, earned_cents = totals_by_worker.get(worker_id, [0, 0])
                    con.exec_driver_sql(
                        """
                        INSERT INTO offer_worker_finals(
                            offer_id, worker_id, raw_leads,
                            final_earned_cents, created_at
                        ) VALUES (
                            :offer_id, :worker_id, :raw_leads,
                            :final_earned_cents, :created_at
                        )
                        """,
                        {
                            "offer_id": offer_id,
                            "worker_id": worker_id,
                            "raw_leads": int(lead_count),
                            "final_earned_cents": int(earned_cents),
                            "created_at": final_created_at,
                        },
                    )
                for lead_id, worker_id, user_tg_id, invite_link, language_code, rate, created_at in valid_leads:
                    con.exec_driver_sql(
                        """
                        INSERT INTO offer_worker_final_leads(
                            offer_id, worker_id, source_lead_id, user_tg_id,
                            invited_by_link, language_code, worker_price_uah, created_at
                        ) VALUES (
                            :offer_id, :worker_id, :source_lead_id, :user_tg_id,
                            :invited_by_link, :language_code, :worker_price_uah, :created_at
                        )
                        """,
                        {
                            "offer_id": offer_id,
                            "worker_id": worker_id,
                            "source_lead_id": lead_id,
                            "user_tg_id": user_tg_id,
                            "invited_by_link": invite_link,
                            "language_code": language_code,
                            "worker_price_uah": rate,
                            "created_at": created_at,
                        },
                    )
                finalized_count += 1
            if finalized_count:
                logging.info(
                    "[offers] Backfilled immutable results for %s legacy closed offer(s).",
                    finalized_count,
                )
    except Exception:
        logging.error("[offers] Failed to backfill legacy closed offer results", exc_info=True)
        raise


def _mark_complete_offer_worker_final_snapshots() -> None:
    """Persist completeness once instead of recounting frozen rows per screen."""
    with engine.begin() as con:
        con.exec_driver_sql(
            """
            UPDATE offer_worker_finals AS final
            SET snapshot_complete = 1
            WHERE COALESCE(snapshot_complete, 0) = 0
              AND raw_leads = (
                  SELECT COUNT(*)
                  FROM offer_worker_final_leads AS frozen
                  WHERE frozen.offer_id = final.offer_id
                    AND frozen.worker_id = final.worker_id
              )
            """
        )


def _migrate_offer_worker_rate_overrides() -> None:
    """Create the post-stop per-worker rate table for existing databases."""
    try:
        OfferWorkerRateOverride.__table__.create(bind=engine, checkfirst=True)
    except Exception:
        logging.error("[offers] Failed to create post-stop worker-rate overrides", exc_info=True)
        raise


def _migrate_offer_access_alert_deliveries() -> None:
    """Create durable per-admin delivery markers for automatic-stop reports."""
    try:
        OfferAccessAlertDelivery.__table__.create(bind=engine, checkfirst=True)
    except Exception:
        logging.error("[offers] Failed to create access-loss alert delivery table", exc_info=True)
        raise



def _migrate_add_invite_code(engine):
    from sqlalchemy import inspect, text
    insp = inspect(engine)
    try:
        cols = [c['name'] if isinstance(c, dict) else c.name for c in insp.get_columns('worker_offer_links')]
    except Exception:
        cols = []
    if 'invite_code' not in cols:
        try:
            with engine.begin() as conn:
                conn.execute(text("ALTER TABLE worker_offer_links ADD COLUMN invite_code VARCHAR(255)"))
        except Exception:
            pass




# Import-time migrations are intentionally disabled.
# They must run only from ensure_schema(), after Base.metadata.create_all()
# has created the base tables on a fresh database.

def mark_adjustments_taken(worker_id: int, payment_id: int | None = None) -> int:
    """Mark not yet taken adjustments for worker as taken=1 and set payment_id.
    Returns affected rows."""
    try:
        with SessionLocal() as session:
            if payment_id is None:
                res = session.execute(
                    _sql_text(
                        """
                        UPDATE adjustments
                        SET taken=1
                        WHERE (taken IS NULL OR taken=0)
                          AND worker_id=:wid
                          AND kind != 'admin_deduction'
                        """
                    ),
                    {"wid": int(worker_id)},
                )
            else:
                res = session.execute(
                    _sql_text(
                        """
                        UPDATE adjustments
                        SET taken=1, payment_id=:pid
                        WHERE (taken IS NULL OR taken=0)
                          AND worker_id=:wid
                          AND kind != 'admin_deduction'
                        """
                    ),
                    {"wid": int(worker_id), "pid": int(payment_id)},
                )
            session.commit()
            return res.rowcount if hasattr(res, 'rowcount') else 0
    except Exception:
        return 0

def _migrate_adjustment_add_taken_payment():
    """Ð”Ð¾Ð±Ð°Ð²Ð»ÑÐµÑ‚ Ð¿Ð¾Ð»Ñ taken Ð¸ payment_id Ð² Ñ‚Ð°Ð±Ð»Ð¸Ñ†Ñƒ adjustments, ÐµÑÐ»Ð¸ Ð¸Ñ… Ð½ÐµÑ‚."""
    try:
        with engine.begin() as con:
            cols = {r[1] for r in con.exec_driver_sql('PRAGMA table_info(adjustments)').fetchall()}
            if 'taken' not in cols:
                con.exec_driver_sql("ALTER TABLE adjustments ADD COLUMN taken INTEGER DEFAULT 0")
            if 'payment_id' not in cols:
                con.exec_driver_sql("ALTER TABLE adjustments ADD COLUMN payment_id INTEGER")
    except Exception:
        pass



def _migrate_adjustments_add_note():
    """Add note to adjustments table if missing."""
    try:
        with engine.begin() as con:
            cols = {r[1] for r in con.exec_driver_sql("PRAGMA table_info(adjustments)").fetchall()}
            if "note" not in cols:
                con.exec_driver_sql("ALTER TABLE adjustments ADD COLUMN note TEXT DEFAULT ''")
    except Exception:
        pass

def _migrate_adjustments_add_origin_unlinked():
    """Add origin_unlinked flag to adjustments table if missing."""
    try:
        with engine.begin() as con:
            cols = {r[1] for r in con.exec_driver_sql("PRAGMA table_info(adjustments)").fetchall()}
            if "origin_unlinked" not in cols:
                con.exec_driver_sql("ALTER TABLE adjustments ADD COLUMN origin_unlinked INTEGER DEFAULT 0")
            con.exec_driver_sql(
                "UPDATE adjustments SET origin_unlinked = 1 "
                "WHERE origin_unlinked = 0 AND offer_id IS NULL"
            )
    except Exception:
        pass


def _migrate_adjustments_add_source_payment():
    """Add immutable source-payment trace for partial-deduction corrections."""
    try:
        with engine.begin() as con:
            cols = {r[1] for r in con.exec_driver_sql("PRAGMA table_info(adjustments)").fetchall()}
            if "source_payment_id" not in cols:
                con.exec_driver_sql("ALTER TABLE adjustments ADD COLUMN source_payment_id INTEGER")
            con.exec_driver_sql(
                "CREATE INDEX IF NOT EXISTS idx_adjustments_source_payment "
                "ON adjustments(source_payment_id)"
            )
    except Exception:
        pass









def _migrate_payments_add_indexes():
    """Ð”Ð¾Ð±Ð°Ð²Ð»ÑÐµÑ‚ Ð¸Ð½Ð´ÐµÐºÑÑ‹ Ð´Ð»Ñ Ñ‚Ð°Ð±Ð»Ð¸Ñ†Ñ‹ payments Ð´Ð»Ñ Ð±Ñ‹ÑÑ‚Ñ€Ð¾Ð¹ Ñ„Ð¸Ð»ÑŒÑ‚Ñ€Ð°Ñ†Ð¸Ð¸ Ð¸ ÑÐ¾Ñ€Ñ‚Ð¸Ñ€Ð¾Ð²ÐºÐ¸.
    
    ÐšÑ€Ð¸Ñ‚Ð¸Ñ‡Ð½Ð¾ Ð´Ð»Ñ Ð¿Ñ€Ð¾Ð¸Ð·Ð²Ð¾Ð´Ð¸Ñ‚ÐµÐ»ÑŒÐ½Ð¾ÑÑ‚Ð¸ Ð¿Ñ€Ð¸ Ð±Ð¾Ð»ÑŒÑˆÐ¸Ñ… Ð¾Ð±ÑŠÐµÐ¼Ð°Ñ… Ñ‡ÐµÐºÐ¾Ð² (1000+).
    Ð˜Ð½Ð´ÐµÐºÑÑ‹ ÑƒÑÐºÐ¾Ñ€ÑÑŽÑ‚:
    - Ð¤Ð¸Ð»ÑŒÑ‚Ñ€Ð°Ñ†Ð¸ÑŽ Ð¿Ð¾ ÑÑ‚Ð°Ñ‚ÑƒÑÑƒ (WHERE status = 'pending')
    - Ð¡Ð¾Ñ€Ñ‚Ð¸Ñ€Ð¾Ð²ÐºÑƒ Ð¿Ð¾ Ð´Ð°Ñ‚Ðµ ÑÐ¾Ð·Ð´Ð°Ð½Ð¸Ñ (ORDER BY created_at DESC)
    - ÐŸÐ¾Ð¸ÑÐº Ð¿Ð¾ Ñ€Ð°Ð±Ð¾Ñ‚Ð½Ð¸ÐºÑƒ (WHERE worker_id = ...)
    """
    try:
        with engine.begin() as con:
            # ÐŸÑ€Ð¾Ð²ÐµÑ€ÑÐµÐ¼ ÑÑƒÑ‰ÐµÑÑ‚Ð²ÑƒÑŽÑ‰Ð¸Ðµ Ð¸Ð½Ð´ÐµÐºÑÑ‹
            indexes = con.exec_driver_sql("PRAGMA index_list(payments)").fetchall()
            index_names = [row[1] for row in indexes]
            
            # Ð˜Ð½Ð´ÐµÐºÑ Ð´Ð»Ñ Ñ„Ð¸Ð»ÑŒÑ‚Ñ€Ð°Ñ†Ð¸Ð¸ Ð¿Ð¾ ÑÑ‚Ð°Ñ‚ÑƒÑÑƒ Ð¸ ÑÐ¾Ñ€Ñ‚Ð¸Ñ€Ð¾Ð²ÐºÐ¸ Ð¿Ð¾ Ð´Ð°Ñ‚Ðµ
            # Ð˜ÑÐ¿Ð¾Ð»ÑŒÐ·ÑƒÐµÑ‚ÑÑ Ð²: adm_payments (Ñ„Ð¸Ð»ÑŒÑ‚Ñ€Ñ‹ Ð¸ ÑÐ¾Ñ€Ñ‚Ð¸Ñ€Ð¾Ð²ÐºÐ°)
            if 'idx_payments_status_created' not in index_names:
                con.exec_driver_sql("""
                    CREATE INDEX IF NOT EXISTS idx_payments_status_created 
                    ON payments(status, created_at DESC)
                """)
            
            # Ð˜Ð½Ð´ÐµÐºÑ Ð´Ð»Ñ Ð¿Ð¾Ð¸ÑÐºÐ° Ñ‡ÐµÐºÐ¾Ð² Ñ€Ð°Ð±Ð¾Ñ‚Ð½Ð¸ÐºÐ°
            # Ð˜ÑÐ¿Ð¾Ð»ÑŒÐ·ÑƒÐµÑ‚ÑÑ Ð²: ÑÑ‚Ð°Ñ‚Ð¸ÑÑ‚Ð¸ÐºÐµ Ñ€Ð°Ð±Ð¾Ñ‚Ð½Ð¸ÐºÐ°, Ð¸ÑÑ‚Ð¾Ñ€Ð¸Ð¸ Ð²Ñ‹Ð¿Ð»Ð°Ñ‚
            if 'idx_payments_worker_id' not in index_names:
                con.exec_driver_sql("""
                    CREATE INDEX IF NOT EXISTS idx_payments_worker_id 
                    ON payments(worker_id)
                """)
            
            # Ð˜Ð½Ð´ÐµÐºÑ Ð´Ð»Ñ ÑÐ¾Ñ€Ñ‚Ð¸Ñ€Ð¾Ð²ÐºÐ¸ Ð¿Ð¾ Ð´Ð°Ñ‚Ðµ ÑÐ¾Ð·Ð´Ð°Ð½Ð¸Ñ (ÐµÑÐ»Ð¸ Ð½ÐµÑ‚ ÑÐ¾ÑÑ‚Ð°Ð²Ð½Ð¾Ð³Ð¾)
            if 'idx_payments_created_at' not in index_names:
                con.exec_driver_sql("""
                    CREATE INDEX IF NOT EXISTS idx_payments_created_at 
                    ON payments(created_at DESC)
                """)
    except Exception as e:
        import logging
        logging.warning(f"Failed to add payment indexes: {e}")

def _migrate_payment_items_add_indexes():
    """Индексы и уникальность для payment_items (антидубли + производительность)."""
    try:
        with engine.begin() as con:
            indexes = con.exec_driver_sql("PRAGMA index_list(payment_items)").fetchall()
            index_names = [row[1] for row in indexes]

            # Защита от исторических дублей в одном чеке.
            # Оставляем первую запись по (payment_id, offer_id), лишнее удаляем.
            con.exec_driver_sql("""
                DELETE FROM payment_items
                WHERE id NOT IN (
                    SELECT MIN(id)
                    FROM payment_items
                    GROUP BY payment_id, offer_id
                )
            """)

            if "idx_payment_items_payment_offer_unique" not in index_names:
                con.exec_driver_sql("""
                    CREATE UNIQUE INDEX IF NOT EXISTS idx_payment_items_payment_offer_unique
                    ON payment_items(payment_id, offer_id)
                """)

            if "idx_payment_items_payment_id" not in index_names:
                con.exec_driver_sql("""
                    CREATE INDEX IF NOT EXISTS idx_payment_items_payment_id
                    ON payment_items(payment_id)
                """)

            if "idx_payment_items_offer_id" not in index_names:
                con.exec_driver_sql("""
                    CREATE INDEX IF NOT EXISTS idx_payment_items_offer_id
                    ON payment_items(offer_id)
                """)
    except Exception as e:
        import logging
        logging.warning(f"Failed to add payment_items indexes: {e}")
        raise


def _migrate_payment_project_claims():
    """Create and backfill project-level payment claims."""
    try:
        with engine.begin() as con:
            con.exec_driver_sql("""
                CREATE TABLE IF NOT EXISTS payment_project_claims (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    payment_id INTEGER NOT NULL REFERENCES payments(id) ON DELETE CASCADE,
                    worker_id INTEGER NOT NULL REFERENCES workers(id) ON DELETE CASCADE,
                    offer_id INTEGER NOT NULL REFERENCES offers(id) ON DELETE CASCADE,
                    created_at DATETIME DEFAULT CURRENT_TIMESTAMP
                )
            """)
            con.exec_driver_sql("""
                INSERT OR IGNORE INTO payment_project_claims(payment_id, worker_id, offer_id)
                SELECT MIN(p.id) AS payment_id, p.worker_id, pi.offer_id
                FROM payment_items pi
                JOIN payments p ON p.id = pi.payment_id
                WHERE p.status IN ('paid', 'pending')
                  AND pi.offer_id IS NOT NULL
                GROUP BY p.worker_id, pi.offer_id
            """)
            con.exec_driver_sql("""
                CREATE UNIQUE INDEX IF NOT EXISTS idx_payment_project_claim_worker_offer_unique
                ON payment_project_claims(worker_id, offer_id)
            """)
            con.exec_driver_sql("""
                CREATE INDEX IF NOT EXISTS idx_payment_project_claims_payment
                ON payment_project_claims(payment_id)
            """)
            con.exec_driver_sql("""
                CREATE INDEX IF NOT EXISTS idx_payment_project_claims_offer
                ON payment_project_claims(offer_id)
            """)
    except Exception as e:
        logging.warning(f"Failed to migrate payment_project_claims: {e}")
        raise


def _migrate_admin_deduction_applications():
    """Create deduction applications and normalize legacy deduction rows."""
    try:
        with engine.begin() as con:
            con.exec_driver_sql("""
                CREATE TABLE IF NOT EXISTS admin_deduction_applications (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    payment_id INTEGER NOT NULL REFERENCES payments(id) ON DELETE CASCADE,
                    adjustment_id INTEGER NOT NULL REFERENCES adjustments(id) ON DELETE CASCADE,
                    amount_uah INTEGER NOT NULL,
                    created_at DATETIME DEFAULT CURRENT_TIMESTAMP
                )
            """)
            con.exec_driver_sql("""
                CREATE UNIQUE INDEX IF NOT EXISTS idx_admin_deduction_app_payment_adjustment_unique
                ON admin_deduction_applications(payment_id, adjustment_id)
            """)
            con.exec_driver_sql("""
                CREATE INDEX IF NOT EXISTS idx_admin_deduction_app_payment
                ON admin_deduction_applications(payment_id)
            """)
            con.exec_driver_sql("""
                CREATE INDEX IF NOT EXISTS idx_admin_deduction_app_adjustment
                ON admin_deduction_applications(adjustment_id)
            """)
            con.exec_driver_sql("""
                INSERT OR IGNORE INTO admin_deduction_applications(payment_id, adjustment_id, amount_uah)
                SELECT payment_id, id, ABS(COALESCE(amount_uah, 0))
                FROM adjustments
                WHERE kind = 'admin_deduction'
                  AND payment_id IS NOT NULL
                  AND COALESCE(taken, 0) = 1
                  AND COALESCE(amount_uah, 0) < 0
            """)
            con.exec_driver_sql("""
                UPDATE adjustments
                SET offer_id = NULL
                WHERE kind = 'admin_deduction'
                  AND (taken IS NULL OR taken = 0)
                  AND offer_id IS NOT NULL
            """)
    except Exception as e:
        logging.warning(f"Failed to migrate admin_deduction_applications: {e}")
        raise



def ensure_worker(tg_id: int, display_name: str | None = None):
    """Return existing Worker by tg_id or create one safely."""
    with SessionLocal() as s:
        from sqlalchemy import select
        w = s.execute(select(Worker).where(Worker.tg_id == tg_id)).scalar_one_or_none() if hasattr(Worker, 'tg_id') else None
        if w is None:
            try:
                params = {}
                if hasattr(Worker, 'tg_id'): params['tg_id'] = tg_id
                if hasattr(Worker, 'display_name') and display_name is not None: params['display_name'] = display_name
                w = Worker(**params)
                s.add(w)
                s.commit()
            except IntegrityError:
                # Same recovery as the async path: another request won the
                # unique tg_id race between SELECT and INSERT.
                s.rollback()
                w = s.execute(
                    select(Worker).where(Worker.tg_id == tg_id)
                ).scalar_one_or_none()
                if w is None:
                    return None
            except Exception:
                s.rollback()
                # attempt minimal create with tg_id only
                try:
                    w = Worker(tg_id=tg_id) if hasattr(Worker, 'tg_id') else None
                    if w is not None:
                        s.add(w); s.commit()
                except Exception:
                    s.rollback()
                    return None
        return w


def unpaid_adjustment_sum(worker_id: int) -> int:
    """Return sum of adjustments not yet taken for the given worker.
    
    ÐšÐ Ð˜Ð¢Ð˜Ð§ÐÐž: Ð­Ñ‚Ð° Ñ„ÑƒÐ½ÐºÑ†Ð¸Ñ Ð²Ð¾Ð·Ð²Ñ€Ð°Ñ‰Ð°ÐµÑ‚ Ñ‚Ð¾Ð»ÑŒÐºÐ¾ Ð±Ð¾Ð½ÑƒÑÑ‹, Ñƒ ÐºÐ¾Ñ‚Ð¾Ñ€Ñ‹Ñ… taken IS NULL Ð¸Ð»Ð¸ taken = 0.
    Ð‘Ð¾Ð½ÑƒÑÑ‹ Ð¿Ð¾Ð¼ÐµÑ‡Ð°ÑŽÑ‚ÑÑ ÐºÐ°Ðº taken=1 Ð² Ñ„ÑƒÐ½ÐºÑ†Ð¸Ð¸ payout_send() Ð¿Ñ€Ð¸ ÑÐ¾Ð·Ð´Ð°Ð½Ð¸Ð¸ Payment Ð² Ð°Ñ‚Ð¾Ð¼Ð°Ñ€Ð½Ð¾Ð¹ Ñ‚Ñ€Ð°Ð½Ð·Ð°ÐºÑ†Ð¸Ð¸.
    Ð­Ñ‚Ð¾ Ð¿Ñ€ÐµÐ´Ð¾Ñ‚Ð²Ñ€Ð°Ñ‰Ð°ÐµÑ‚ "Ð²ÐµÑ‡Ð½Ñ‹Ð¹ Ð±Ð¾Ð½ÑƒÑ" - Ð¿Ð¾Ð²Ñ‚Ð¾Ñ€Ð½Ð¾Ðµ Ð¸ÑÐ¿Ð¾Ð»ÑŒÐ·Ð¾Ð²Ð°Ð½Ð¸Ðµ Ð¾Ð´Ð½Ð¸Ñ… Ð¸ Ñ‚ÐµÑ… Ð¶Ðµ Ð±Ð¾Ð½ÑƒÑÐ¾Ð².
    """
    try:
        with SessionLocal() as session:
            # Use ORM if FinancialAdjustment model is available
            try:
                total = session.execute(
                    select(func.coalesce(func.sum(FinancialAdjustment.amount_uah), 0))
                    .where(FinancialAdjustment.worker_id == worker_id)
                    .where((FinancialAdjustment.taken.is_(None)) | (FinancialAdjustment.taken == 0))
                ).scalar_one()
                return int(total or 0)
            except Exception:
                # Raw SQL fallback
                res = session.execute(
                    _sql_text(
                        "SELECT COALESCE(SUM(amount_uah),0) FROM adjustments "
                        "WHERE worker_id=:wid AND (taken IS NULL OR taken=0)"
                    ),
                    {"wid": worker_id},
                )
                val = res.scalar() if hasattr(res, 'scalar') else 0
                return int(val or 0)
    except Exception:
        return 0







# ========== ASYNC VERSIONS OF CRITICAL FUNCTIONS ==========

async def async_get_or_create_worker(tg_id: int, username: Optional[str], name: Optional[str]) -> Worker:
    """Async version of get_or_create_worker - doesn't block event loop."""
    from config import CFG
    async with AsyncSessionLocal() as s:
        result = await s.execute(select(Worker).where(Worker.tg_id==tg_id))
        w = result.scalar_one_or_none()
        if not w:
            w = Worker(tg_id=tg_id, username=username, display_name=name or username or str(tg_id))
            w.is_approved = False
            if tg_id in CFG.ADMIN_IDS:
                w.is_approved = True
                if w.approved_at is None:
                    w.approved_at = datetime.now(timezone.utc)
            s.add(w)
            try:
                await s.commit()
                await s.refresh(w)
            except IntegrityError:
                # Two Telegram updates can arrive before either request has
                # committed the first Worker row.  The unique tg_id constraint
                # decides the winner; the losing transaction must re-read it.
                await s.rollback()
                result = await s.execute(select(Worker).where(Worker.tg_id == tg_id))
                w = result.scalar_one_or_none()
                if w is None:
                    raise

        changed = False
        if tg_id in CFG.ADMIN_IDS:
            if not w.is_approved:
                w.is_approved = True
                if w.approved_at is None:
                    w.approved_at = datetime.now(timezone.utc)
                changed = True
            if w.is_blocked:
                w.is_blocked = False
                w.rejected_at = None
                changed = True
        if w.username != username:
            w.username = username
            changed = True
        if name and w.display_name != name:
            w.display_name = name
            changed = True
        if changed:
            s.add(w)
            await s.commit()
        return w

async def async_unpaid_adjustment_sum(worker_id: int) -> int:
    """Async version of unpaid_adjustment_sum."""
    try:
        async with AsyncSessionLocal() as session:
            result = await session.execute(
                select(func.coalesce(func.sum(FinancialAdjustment.amount_uah), 0))
                .where(FinancialAdjustment.worker_id == worker_id)
                .where((FinancialAdjustment.taken == None) | (FinancialAdjustment.taken == 0))
            )
            total = result.scalar_one()
            return int(total or 0)
    except Exception:
        return 0

def get_ui_state(worker_id: int) -> dict | None:
    """ÐŸÐ¾Ð»ÑƒÑ‡Ð°ÐµÑ‚ ÑÐ¾ÑÑ‚Ð¾ÑÐ½Ð¸Ðµ UI Ð´Ð»Ñ Ñ€Ð°Ð±Ð¾Ñ‚Ð½Ð¸ÐºÐ°."""
    with session() as s:
        ui = s.scalar(select(UiState).where(UiState.worker_id == worker_id))
        if ui:
            return {
                "chat_id": ui.chat_id,
                "last_message_id": ui.message_id,
                "path": ui.path
            }
    return None

def set_ui_state(worker_id: int, state: dict):
    """Устанавливает состояние UI для работника."""
    import json
    from sqlalchemy.exc import IntegrityError

    raw_path = state.get("path")
    path_str = (
        json.dumps(raw_path)
        if isinstance(raw_path, (list, dict))
        else (str(raw_path) if raw_path is not None else None)
    )

    with session() as s:
        ui = s.get(UiState, worker_id)
        if ui is not None:
            if "chat_id" in state:
                ui.chat_id = state["chat_id"]
            if "last_message_id" in state:
                ui.message_id = state["last_message_id"]
            if path_str is not None:
                ui.path = path_str
            s.commit()
            return

        ui = UiState(
            worker_id=worker_id,
            chat_id=state.get("chat_id", 0),
            message_id=state.get("last_message_id", 0),
            path=path_str if path_str is not None else "[]",
        )
        s.add(ui)
        try:
            s.commit()
        except IntegrityError:
            s.rollback()
            ui = s.get(UiState, worker_id)
            if ui is not None:
                if "chat_id" in state:
                    ui.chat_id = state["chat_id"]
                if "last_message_id" in state:
                    ui.message_id = state["last_message_id"]
                if path_str is not None:
                    ui.path = path_str
                s.commit()

def set_ui_path(worker_id: int, path: list):
    """Устанавливает путь UI для работника."""
    import json
    from sqlalchemy.exc import IntegrityError

    path_str = json.dumps(path) if isinstance(path, (list, dict)) else str(path)
    with session() as s:
        ui = s.get(UiState, worker_id)
        if ui is not None:
            ui.path = path_str
            s.commit()
            return

        ui = UiState(
            worker_id=worker_id,
            chat_id=0,
            message_id=0,
            path=path_str,
        )
        s.add(ui)
        try:
            s.commit()
        except IntegrityError:
            s.rollback()
            ui = s.get(UiState, worker_id)
            if ui is not None:
                ui.path = path_str
                s.commit()

# ========== WRAPPER FOR SYNC DB OPERATIONS ==========
# This allows us to run sync DB operations in a thread pool
# to avoid blocking the event loop

async def run_db_sync(func, *args, **kwargs):
    """Run a synchronous database operation in a thread pool to avoid blocking event loop."""
    loop = asyncio.get_event_loop()
    return await loop.run_in_executor(None, lambda: func(*args, **kwargs))
