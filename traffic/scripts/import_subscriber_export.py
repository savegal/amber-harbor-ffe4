"""Load old Telegram IDs/usernames/Premium and mark their origin in PostgreSQL.

The command is safe to rerun after the new bot starts: it keeps live usernames
and event counters, and marks overlapping IDs as belonging to both bases.
"""

from __future__ import annotations

import argparse
from contextlib import contextmanager
import gzip
import json
import re
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from sqlalchemy import case, func, or_, select, update
from sqlalchemy.dialects.postgresql import insert


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

EXPORT_PREFIX = "join_accounts_all_jsonl_gz_20260927_200409_sprdsuaz"
EXPORT_NAME = re.compile(r"join_accounts_all_jsonl_gz_\d{8}_\d{6}_[^/\\]+_part(\d{3})_json\.gz$")


def export_files(directory: Path, prefix: str) -> list[Path]:
    if not re.fullmatch(r"join_accounts_all_jsonl_gz_\d{8}_\d{6}_[A-Za-z0-9_-]+", prefix):
        raise ValueError("Некорректный префикс выгрузки")
    files = sorted(directory.glob(f"{prefix}_part*_json.gz"))
    if not files:
        raise ValueError(f"Выгрузки не найдены: {directory}")
    match_parts = [EXPORT_NAME.fullmatch(path.name) for path in files]
    if any(match is None for match in match_parts):
        raise ValueError("Неожиданное имя файла выгрузки")
    parts = [int(match.group(1)) for match in match_parts if match is not None]
    if parts != list(range(1, len(parts) + 1)):
        raise ValueError("Части выгрузки отсутствуют или повторяются")
    prefixes = {path.name.rsplit("_part", 1)[0] for path in files}
    if len(prefixes) != 1:
        raise ValueError("Части относятся к разным выгрузкам")
    return files


def read_accounts(files: list[Path]):
    previous_id = 0
    for path in files:
        with gzip.open(path, "rt", encoding="utf-8-sig") as source:
            for line_number, line in enumerate(source, 1):
                try:
                    item = json.loads(line)
                    raw_id = item["telegram_id"]
                    if isinstance(raw_id, bool) or not str(raw_id).isdigit():
                        raise ValueError("некорректный Telegram ID")
                    user_id = int(raw_id)
                    if user_id <= previous_id or user_id > 9_223_372_036_854_775_807:
                        raise ValueError("ID не возрастают строго или выходят за пределы BIGINT")
                    raw_username = item.get("username")
                    if raw_username is not None and not isinstance(raw_username, str):
                        raise ValueError("некорректный username")
                    username = raw_username.strip().lstrip("@").lower() if raw_username else None
                    username = username or None
                    if username is not None and len(username) > 64:
                        raise ValueError("username длиннее 64 символов")
                    premium = item.get("is_premium")
                    if premium is not None and not isinstance(premium, bool):
                        raise ValueError("is_premium должен быть true, false или null")
                except (ValueError, KeyError, TypeError, json.JSONDecodeError) as exc:
                    raise ValueError(f"Ошибка в {path.name}, строка {line_number}: {exc}") from exc
                previous_id = user_id
                yield user_id, username, premium


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-dir", type=Path, required=True)
    parser.add_argument("--export-prefix", default=EXPORT_PREFIX)
    parser.add_argument("--expected-total", type=int, required=True)
    parser.add_argument("--validate-only", action="store_true")
    parser.add_argument("--batch-size", type=int, default=1000)
    args = parser.parse_args()
    if args.expected_total <= 0 or not 100 <= args.batch_size <= 3000:
        parser.error("Ожидаемое число должно быть положительным, batch-size — от 100 до 3000")

    files = export_files(args.source_dir, args.export_prefix)
    if args.validate_only:
        return _process_export(args, files)
    # Validate and import the same private compressed copy. Replacing a source
    # archive (e.g. via WinSCP) between passes cannot change the imported IDs.
    # Only compressed files occupy temporary disk; rows remain streamed.
    with TemporaryDirectory(prefix="audience_import_snapshot_") as directory:
        copies = [Path(shutil.copyfile(path, Path(directory) / path.name)) for path in files]
        return _process_export(args, copies)


@contextmanager
def _import_lock(engine):
    # A session lock must be explicitly released before returning this
    # connection to the pool. AUTOCOMMIT avoids a long idle transaction.
    key = func.hashtext("statbot.audience_legacy_import")
    with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as connection:
        if not connection.scalar(select(func.pg_try_advisory_lock(key))):
            raise RuntimeError("Сверка старой базы уже выполняется; дождитесь завершения")
        try:
            yield
        finally:
            connection.execute(select(func.pg_advisory_unlock(key)))


def _process_export(args: argparse.Namespace, files: list[Path]) -> int:
    total = named = premium_count = premium_known = 0
    for _, username, premium in read_accounts(files):
        total += 1
        named += username is not None
        premium_count += premium is True
        premium_known += premium is not None
    if total != args.expected_total:
        raise ValueError(f"Ожидалось {args.expected_total} записей, найдено {total}")
    if args.validate_only:
        print(f"VALIDATION_OK parts={len(files)} total={total} with_username={named} "
              f"without_username={total - named} premium={premium_count} "
              f"premium_unknown={total - premium_known}")
        return 0

    from db import engine, ensure_schema

    if engine.dialect.name != "postgresql":
        raise RuntimeError("Импорт разрешён только в PostgreSQL нового бота")
    with _import_lock(engine):
        ensure_schema()
        return _apply_export(args, files, (total, named, premium_count, premium_known))


def _apply_export(args: argparse.Namespace, files: list[Path], counts: tuple[int, int, int, int]) -> int:
    from db import (AudienceAccount, AudienceLegacyImport, ChannelAdminPerson,
                    GreetingBlacklistId, engine)

    total, named, premium_count, premium_known = counts
    table = AudienceAccount.__table__
    with engine.connect() as connection:
        before_total = int(connection.scalar(select(func.count()).select_from(table)) or 0)
        previous = connection.execute(select(AudienceLegacyImport.source_name).where(
            AudienceLegacyImport.id == 1)).scalar_one_or_none()
        if previous is not None and previous != args.export_prefix:
            raise ValueError("Уже размечена другая старая выгрузка; объединять происхождение нельзя")
    observed_at = datetime.now(timezone.utc)
    processed = excluded_count = 0
    batch: list[dict] = []

    def flush() -> None:
        nonlocal excluded_count
        if not batch:
            return
        with engine.begin() as connection:
            ids = [item["user_tg_id"] for item in batch]
            excluded = set(connection.scalars(select(ChannelAdminPerson.user_tg_id).where(
                ChannelAdminPerson.user_tg_id.in_(ids),
                ChannelAdminPerson.confirmed_admin_ever.is_(True))))
            excluded.update(connection.scalars(select(GreetingBlacklistId.user_tg_id).where(
                GreetingBlacklistId.user_tg_id.in_(ids),
                GreetingBlacklistId.source == "channel_admin")))
            kept = [item for item in batch if item["user_tg_id"] not in excluded]
            excluded_count += len(batch) - len(kept)
            if kept:
                statement = insert(table).values(kept)
                incoming = statement.excluded
                # A live observation (including an explicitly absent username)
                # wins over the old export. Repair names lost by an old import
                # only when no live username observation has replaced it.
                repair_username = (
                    table.c.username.is_(None) & incoming.username.is_not(None)
                    & or_(table.c.username_event_id.is_(None), table.c.username_event_id == 0)
                )
                repair_premium = table.c.premium_confirmed_at.is_(None) & incoming.premium_confirmed_at.is_not(None)
                statement = statement.on_conflict_do_update(
                    index_elements=[table.c.user_tg_id],
                    set_={
                        "legacy_imported": True,
                        "username": case((repair_username, incoming.username), else_=table.c.username),
                        "premium_confirmed_at": func.coalesce(
                            table.c.premium_confirmed_at, incoming.premium_confirmed_at,
                        ),
                    },
                    where=or_(table.c.legacy_imported.is_distinct_from(True), repair_username, repair_premium),
                )
                connection.execute(statement)
        batch.clear()

    imported_named = imported_premium = imported_premium_known = 0
    for user_id, username, premium in read_accounts(files):
        processed += 1
        imported_named += username is not None
        imported_premium += premium is True
        imported_premium_known += premium is not None
        batch.append({
            "user_tg_id": user_id,
            "username": username,
            # The export contains no username observation timestamp. Import
            # time must not outrank a genuine Telegram event delivered later.
            "username_event_at": None,
            "username_event_id": 0,
            "premium_confirmed_at": observed_at if premium is True else None,
            "first_seen_at": observed_at,
            "last_seen_at": observed_at,
            "request_events": 0,
            "join_events": 0,
            "legacy_imported": True,
        })
        if len(batch) >= args.batch_size:
            flush()
            if processed % 100_000 == 0:
                print(f"processed={processed}", flush=True)
    flush()
    if (processed, imported_named, imported_premium, imported_premium_known) != (
        total, named, premium_count, premium_known,
    ):
        raise RuntimeError("Выгрузка изменилась между проверкой и импортом")
    with engine.begin() as connection:
        connection.execute(update(table).where(table.c.legacy_imported.is_(None)).values(
            legacy_imported=False))
        connection.execute(insert(AudienceLegacyImport.__table__).values(
            id=1, source_name=args.export_prefix, source_total=total,
            source_named=named, source_premium=premium_count,
            source_premium_known=premium_known, completed_at=observed_at,
        ).on_conflict_do_update(index_elements=[AudienceLegacyImport.id], set_={
            "source_total": total, "source_named": named, "source_premium": premium_count,
            "source_premium_known": premium_known, "completed_at": observed_at,
        }))
        db_total = int(connection.scalar(select(func.count()).select_from(table)) or 0)
        db_named = int(connection.scalar(select(func.count()).select_from(table).where(table.c.username.is_not(None))) or 0)
        old_present = int(connection.scalar(select(func.count()).select_from(table).where(
            table.c.legacy_imported.is_(True))) or 0)
    inserted = db_total - before_total
    print(f"IMPORT_OK source={total} with_username={named} without_username={total - named} "
          f"premium={premium_count} premium_unknown={total - premium_known} "
          f"inserted={inserted} excluded_admin={excluded_count} old_present={old_present} "
          f"database_total={db_total} database_with_username={db_named}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
