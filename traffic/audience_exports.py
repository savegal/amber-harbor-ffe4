"""Bounded, streaming exports of passively collected Telegram accounts."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import shutil
import tempfile
import threading
import time
import zlib
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from sqlalchemy import select

from audience_collection import legacy_import_complete_tx, visible_accounts_condition
from db import AudienceAccount, is_sqlite_database, session
from hub_features import HUB_FEATURES, disabled_action_message


# The cloud Bot API accepts documents up to 50 MB. Leave upload headroom;
# split by the actual delivered bytes, including the gzip trailer.
PART_FILE_LIMIT = 48_000_000
JSON_BUFFER_LIMIT = 256 * 1024
EXPORT_ROOT = Path(tempfile.gettempdir()) / "statbot_audience_exports"


class ExportCancelled(Exception):
    """The owning Telegram task stopped before the files were ready."""


def _check_cancel(cancel_event: threading.Event | None) -> None:
    if cancel_event is not None and cancel_event.is_set():
        raise ExportCancelled()


@dataclass(frozen=True)
class ExportBundle:
    directory: Path
    files: tuple[Path, ...]
    accounts: int
    usernames: int
    manifest: dict | None = None
    part_stats: tuple[dict[str, int], ...] = ()


def cleanup_old_exports(max_age_seconds: int = 24 * 3600) -> None:
    EXPORT_ROOT.mkdir(parents=True, exist_ok=True)
    if EXPORT_ROOT.is_symlink():
        raise RuntimeError("Unexpected export directory link")
    root = EXPORT_ROOT.resolve()
    cutoff = time.time() - max_age_seconds
    for path in root.iterdir():
        try:
            if (path.name.startswith("audience_export_") and not path.is_symlink()
                    and path.is_dir() and root in path.resolve().parents
                    and path.stat().st_mtime < cutoff):
                shutil.rmtree(path)
        except OSError:
            logging.warning("[audience-export] Could not remove stale %s", path, exc_info=True)


async def cleanup_dispatcher() -> None:
    while True:
        try:
            await asyncio.to_thread(cleanup_old_exports)
        except asyncio.CancelledError:
            raise
        except Exception:
            logging.warning("[audience-export] Periodic cleanup failed", exc_info=True)
        await asyncio.sleep(15 * 60)


def cleanup_bundle(bundle: ExportBundle | None) -> None:
    if bundle is not None:
        root = EXPORT_ROOT.resolve()
        if (bundle.directory.is_symlink() or root not in bundle.directory.resolve().parents
                or not bundle.directory.name.startswith("audience_export_")):
            raise RuntimeError("Unexpected export bundle path")
        shutil.rmtree(bundle.directory, ignore_errors=True)


def _account_rows(s, selection: str, origin: str = "all"):
    stmt = select(
        AudienceAccount.user_tg_id,
        AudienceAccount.username,
        AudienceAccount.premium_confirmed_at,
    ).where(visible_accounts_condition()).order_by(AudienceAccount.user_tg_id)
    if selection == "premium":
        stmt = stmt.where(AudienceAccount.premium_confirmed_at.is_not(None))
    if origin == "old":
        stmt = stmt.where(AudienceAccount.legacy_imported.is_(True))
    elif origin == "new":
        stmt = stmt.where((AudienceAccount.request_events > 0) | (AudienceAccount.join_events > 0))
    return s.execute(stmt.execution_options(yield_per=1000))


def _sha256_file(path: Path, cancel_event: threading.Event | None = None) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            _check_cancel(cancel_event)
            digest.update(block)
    return digest.hexdigest()


def _json_record(user_tg_id: int, username: str | None, is_premium: bool) -> bytes:
    return (json.dumps({
        "telegram_id": str(int(user_tg_id)),
        "username": username or None,
        "is_premium": bool(is_premium),
    }, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")


def _write_jsonl_parts(
    rows, folder: Path, selection: str, cancel_event: threading.Event | None = None,
    *, part_stats: list[dict[str, int]] | None = None,
) -> tuple[list[Path], int, int, list[int]]:
    paths: list[Path] = []
    part_counts: list[int] = []
    count = names = buffered_size = written = 0
    stream = None
    compressor = zlib.compressobj(level=6, wbits=31)
    buffered: list[tuple[bytes, bool, bool]] = []

    def finish_part() -> None:
        nonlocal stream, compressor, written
        if stream is not None:
            try:
                stream.write(compressor.flush())
            finally:
                stream.close()
                stream = None
        compressor = zlib.compressobj(level=6, wbits=31)
        written = 0

    def append_records(records: list[tuple[bytes, bool, bool]]) -> None:
        nonlocal stream, compressor, written
        _check_cancel(cancel_event)
        candidate = compressor.copy()
        output = candidate.compress(b"".join(record[0] for record in records))
        trailer = candidate.copy().flush()
        if written + len(output) + len(trailer) <= PART_FILE_LIMIT:
            if stream is None:
                path = folder / f"audience_{selection}_part{len(paths) + 1:03d}.jsonl.gz"
                paths.append(path)
                part_counts.append(0)
                if part_stats is not None:
                    part_stats.append({"accounts": 0, "usernames": 0, "premium": 0})
                stream = path.open("wb")
            stream.write(output)
            written += len(output)
            compressor = candidate
            part_counts[-1] += len(records)
            if part_stats is not None:
                part_stats[-1]["accounts"] += len(records)
                part_stats[-1]["usernames"] += sum(record[1] for record in records)
                part_stats[-1]["premium"] += sum(record[2] for record in records)
            return
        # Most batches fit as a whole. At a file boundary, refine down to
        # complete records so the remaining space is used without losing IDs.
        if len(records) > 1:
            middle = len(records) // 2
            append_records(records[:middle])
            append_records(records[middle:])
        elif stream is not None:
            finish_part()
            append_records(records)
        else:
            raise ValueError("Одна запись превышает допустимый размер файла")

    try:
        for user_tg_id, username, premium_at in rows:
            _check_cancel(cancel_event)
            payload = _json_record(user_tg_id, username, premium_at is not None)
            buffered.append((payload, bool(username), premium_at is not None))
            buffered_size += len(payload)
            count += 1
            if username:
                names += 1
            if buffered_size >= JSON_BUFFER_LIMIT:
                append_records(buffered)
                buffered.clear()
                buffered_size = 0
        if buffered:
            append_records(buffered)
    finally:
        finish_part()
    return paths, count, names, part_counts


def _write_username_parts(
    rows, folder: Path, selection: str, cancel_event: threading.Event | None = None,
    *, part_stats: list[dict[str, int]] | None = None,
) -> tuple[list[Path], int, int]:
    paths: list[Path] = []
    count = names = size = 0
    stream = None
    try:
        for _user_tg_id, username, premium_at in rows:
            _check_cancel(cancel_event)
            count += 1
            if not username:
                continue
            token = ("," if size else "") + "@" + username
            encoded = token.encode("utf-8")
            if stream is None or (size and size + len(encoded) + 1 > PART_FILE_LIMIT):
                if stream is not None:
                    stream.write("\n")
                    stream.close()
                path = folder / f"audience_{selection}_part{len(paths) + 1:03d}.txt"
                paths.append(path)
                if part_stats is not None:
                    part_stats.append({"accounts": 0, "usernames": 0, "premium": 0})
                stream = path.open("w", encoding="utf-8", newline="\n")
                size = 0
                token = "@" + username
                encoded = token.encode("utf-8")
            if len(encoded) + 1 > PART_FILE_LIMIT:
                raise ValueError("Один username превышает допустимый размер файла")
            stream.write(token)
            size += len(encoded)
            names += 1
            if part_stats is not None:
                part_stats[-1]["accounts"] += 1
                part_stats[-1]["usernames"] += 1
                part_stats[-1]["premium"] += int(premium_at is not None)
    finally:
        if stream is not None:
            stream.write("\n")
            stream.close()
    return paths, count, names


def build_export(
    kind: str, selection: str, cancel_event: threading.Event | None = None,
    *, origin: str = "all",
) -> ExportBundle:
    """Read one database snapshot and never materialize the account set."""
    if not HUB_FEATURES.audience_collection:
        raise ValueError(disabled_action_message("audience_collection"))
    if kind not in {"jsonl_gz", "usernames"}:
        raise ValueError("Неизвестный формат выгрузки")
    if selection not in {"all", "premium"}:
        raise ValueError("Неизвестная выборка")
    if origin not in {"all", "old", "new"}:
        raise ValueError("Неизвестная база")
    _check_cancel(cancel_event)
    cleanup_old_exports()
    folder = Path(tempfile.mkdtemp(prefix="audience_export_", dir=EXPORT_ROOT))
    try:
        with session() as s:
            if is_sqlite_database:
                s.connection().exec_driver_sql("BEGIN")
            else:
                s.connection(execution_options={"isolation_level": "REPEATABLE READ"})
            if origin == "old" and not legacy_import_complete_tx(s):
                raise ValueError("Старая база ещё не сверена с исходными файлами")
            snapshot_at = datetime.now(timezone.utc)
            file_scope = f"{origin}_{selection}_{snapshot_at:%Y%m%d_%H%M%S}"
            rows = _account_rows(s, selection, origin)
            part_stats: list[dict[str, int]] = []
            if kind == "jsonl_gz":
                parts, count, names, part_counts = _write_jsonl_parts(
                    rows, folder, file_scope, cancel_event, part_stats=part_stats,
                )
            else:
                parts, count, names = _write_username_parts(
                    rows, folder, file_scope, cancel_event, part_stats=part_stats,
                )
            rows.close()
        _check_cancel(cancel_event)
        if len(parts) == 1:
            path = parts[0]
            renamed = path.with_name(path.name.replace("_part001", ""))
            path.rename(renamed)
            parts[0] = renamed
        manifest = None
        if kind == "jsonl_gz" and parts:
            manifest_parts = []
            for index, path in enumerate(parts):
                _check_cancel(cancel_event)
                manifest_parts.append({
                    "file": path.name,
                    "rows": part_counts[index],
                    "with_username": part_stats[index]["usernames"],
                    "premium_confirmed": part_stats[index]["premium"],
                    "bytes": path.stat().st_size,
                    "sha256": _sha256_file(path, cancel_event),
                })
            manifest = {
                "format": "jsonl.gz",
                "schema": 1,
                "selection": selection,
                "origin": origin,
                "snapshot_at": snapshot_at.isoformat(),
                "accounts": count,
                "with_username": names,
                "premium_meaning": "ever_confirmed_in_collected_event",
                "parts": manifest_parts,
            }
        _check_cancel(cancel_event)
        return ExportBundle(folder, tuple(parts), count, names, manifest, tuple(part_stats))
    except Exception:
        shutil.rmtree(folder, ignore_errors=True)
        raise
