"""Copy a reviewed SQLite database into an empty PostgreSQL database.

The destination copy is transactional and count-verified.  The script never
truncates a destination; it refuses to run if any application table is nonempty.
"""

from __future__ import annotations

import argparse
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from sqlalchemy import Boolean, DateTime, MetaData, create_engine, func, insert, inspect, select, text

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from db import Base


def _postgres_url(value: str) -> str:
    normalized = str(value or "").strip()
    if normalized.startswith("postgres://"):
        return "postgresql+psycopg://" + normalized[len("postgres://"):]
    if normalized.startswith("postgresql://"):
        return "postgresql+psycopg://" + normalized[len("postgresql://"):]
    return normalized


def _source_url(value: str) -> str:
    candidate = str(value or "").strip()
    if candidate.startswith("sqlite:"):
        return candidate
    path = Path(candidate).expanduser().resolve()
    if not path.is_file():
        raise ValueError(f"SQLite file does not exist: {path}")
    return "sqlite:///" + path.as_posix()


def _normalize_row(row: dict[str, object], target_table) -> dict[str, object]:
    result: dict[str, object] = {}
    for column in target_table.columns:
        if column.name not in row:
            continue
        value = row[column.name]
        if value is not None and isinstance(column.type, DateTime):
            if not isinstance(value, datetime):
                value = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            if value.tzinfo is None:
                value = value.replace(tzinfo=timezone.utc)
            else:
                value = value.astimezone(timezone.utc)
        elif value is not None and isinstance(column.type, Boolean):
            value = bool(value)
        result[column.name] = value
    return result


def _count_rows(connection, table) -> int:
    return int(connection.scalar(select(func.count()).select_from(table)) or 0)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", default=str(ROOT_DIR / "data.db"))
    parser.add_argument("--target", default=os.getenv("TARGET_DATABASE_URL", ""))
    parser.add_argument("--batch-size", type=int, default=5000)
    parser.add_argument(
        "--confirm-target-empty",
        required=True,
        help="Must be exactly COPY_TO_EMPTY_POSTGRES",
    )
    args = parser.parse_args()
    if args.confirm_target_empty != "COPY_TO_EMPTY_POSTGRES":
        raise SystemExit("Refusing migration: invalid --confirm-target-empty value")
    if not args.target:
        raise SystemExit("--target or TARGET_DATABASE_URL is required")
    batch_size = max(min(int(args.batch_size), 50_000), 100)

    source_engine = create_engine(_source_url(args.source), future=True)
    target_engine = create_engine(
        _postgres_url(args.target),
        future=True,
        pool_pre_ping=True,
    )
    if target_engine.dialect.name != "postgresql":
        raise SystemExit("Destination must be PostgreSQL")

    source_metadata = MetaData()
    source_metadata.reflect(bind=source_engine)

    source_settings = source_metadata.tables.get("settings")
    if source_settings is None:
        raise SystemExit("Source has no settings table; run the current bot migration first")
    with source_engine.connect() as source_connection:
        cents_marker = source_connection.execute(
            select(source_settings.c.value).where(source_settings.c.key == "prices_in_cents")
        ).scalar_one_or_none()
        if str(cents_marker or "") != "1":
            raise SystemExit("Source is not marked as cents-based; migration aborted")

    target_tables = list(Base.metadata.sorted_tables)
    tables = [
        table for table in Base.metadata.sorted_tables
        if table.name in source_metadata.tables
    ]
    try:
        with source_engine.connect() as source_connection, target_engine.begin() as target_connection:
            existing_tables = set(inspect(target_connection).get_table_names())
            nonempty = {}
            for table in target_tables:
                if table.name not in existing_tables:
                    continue
                count = _count_rows(target_connection, table)
                if count:
                    nonempty[table.name] = count
            if nonempty:
                raise RuntimeError(f"Destination is not empty: {nonempty}")

            # PostgreSQL DDL is transactional. A failed copy now rolls back
            # newly created tables together with the copied rows.
            Base.metadata.create_all(target_connection)

            copied_counts: dict[str, int] = {}
            for target_table in tables:
                source_table = source_metadata.tables[target_table.name]
                common_names = [
                    column.name for column in target_table.columns
                    if column.name in source_table.c
                ]
                query = select(*(source_table.c[name] for name in common_names))
                primary_names = [column.name for column in source_table.primary_key.columns]
                if primary_names:
                    query = query.order_by(*(source_table.c[name] for name in primary_names))

                result = source_connection.execution_options(stream_results=True).execute(query)
                copied = 0
                while True:
                    rows = result.mappings().fetchmany(batch_size)
                    if not rows:
                        break
                    payload = [
                        _normalize_row(dict(row), target_table)
                        for row in rows
                    ]
                    target_connection.execute(insert(target_table), payload)
                    copied += len(payload)
                expected = _count_rows(source_connection, source_table)
                actual = _count_rows(target_connection, target_table)
                if copied != expected or actual != expected:
                    raise RuntimeError(
                        f"Count mismatch for {target_table.name}: "
                        f"source={expected}, copied={copied}, target={actual}"
                    )
                copied_counts[target_table.name] = copied
                print(f"{target_table.name}: {copied}")

            # Explicit IDs do not advance PostgreSQL sequences. They must be
            # synchronized before any migration marker is inserted without an
            # explicit ID (notably settings.id), otherwise a normal source row
            # with id=1 collides with the first nextval().
            for table in tables:
                if "id" not in table.c:
                    continue
                sequence_name = target_connection.scalar(text(
                    "SELECT pg_get_serial_sequence(:table_name, 'id')"
                ), {"table_name": table.name})
                if not sequence_name:
                    continue
                max_id = int(target_connection.scalar(select(func.max(table.c.id))) or 0)
                target_connection.execute(
                    text("SELECT setval(CAST(:sequence_name AS regclass), :value, :is_called)"),
                    {
                        "sequence_name": str(sequence_name),
                        "value": max(max_id, 1),
                        "is_called": max_id > 0,
                    },
                )

            # Convert verified old snapshots to the O(1) completeness marker.
            target_connection.execute(text(
                "UPDATE offer_worker_finals AS final SET snapshot_complete = TRUE "
                "WHERE raw_leads = (SELECT COUNT(*) FROM offer_worker_final_leads AS frozen "
                "WHERE frozen.offer_id = final.offer_id AND frozen.worker_id = final.worker_id)"
            ))
            target_connection.execute(text(
                "INSERT INTO settings (key, value) VALUES "
                "('snapshot_complete_backfill_v1', '1') "
                "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value"
            ))

            guards = (
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_wol_offer_invite_link_unique "
                "ON worker_offer_links (offer_id, invite_link) "
                "WHERE invite_link IS NOT NULL AND btrim(invite_link) <> ''",
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_offers_create_token_unique "
                "ON offers (create_token) WHERE create_token IS NOT NULL AND btrim(create_token) <> ''",
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_offers_open_channel_unique "
                "ON offers (channel_id) WHERE is_open IS TRUE",
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_link_permissions_worker_global_unique "
                "ON link_permissions (worker_id) WHERE offer_id IS NULL",
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_link_requests_one_pending "
                "ON link_requests (worker_id, offer_id) WHERE status = 'pending'",
            )
            for statement in guards:
                target_connection.execute(text(statement))

            print(f"Verified transactional copy of {sum(copied_counts.values())} rows")
    finally:
        source_engine.dispose()
        target_engine.dispose()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
