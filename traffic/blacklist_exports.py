"""Full, streaming exports of the shared ID and username blacklist."""
from __future__ import annotations

import csv
import io
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from sqlalchemy import func, select, union

from db import (
    AudienceAccount, ChannelAdminPerson, GreetingBlacklistId,
    GreetingBlacklistUsername, GreetingContact, Worker, session,
)

MAX_FILE_BYTES = 48_000_000
_HEADER = ("telegram_id", "username", "rule_type")
_BOM = b"\xef\xbb\xbf"


@dataclass(frozen=True)
class BlacklistExport:
    files: tuple[Path, ...]
    ids: int
    ids_with_username: int
    username_rules: int
    unique_usernames: int = 0
    id_files: tuple[Path, ...] = ()
    username_files: tuple[Path, ...] = ()


def _csv_bytes(fields) -> bytes:
    buffer = io.StringIO(newline="")
    csv.writer(buffer, delimiter=";", lineterminator="\r\n").writerow(fields)
    return buffer.getvalue().encode("utf-8")


def _username(value) -> str:
    return str(value or "").strip().lstrip("@")


def _id_statement():
    # Every lookup is a join by the unique Telegram ID. No Telegram requests,
    # per-person queries or loading the audience database into memory.
    name = func.coalesce(*(func.nullif(func.trim(column), "") for column in (
        GreetingBlacklistId.username, ChannelAdminPerson.username,
        Worker.username, AudienceAccount.username, GreetingContact.username,
    )))
    return (select(GreetingBlacklistId.user_tg_id, name.label("username"))
        .select_from(GreetingBlacklistId)
        .outerjoin(ChannelAdminPerson, ChannelAdminPerson.user_tg_id == GreetingBlacklistId.user_tg_id)
        .outerjoin(Worker, Worker.tg_id == GreetingBlacklistId.user_tg_id)
        .outerjoin(AudienceAccount, AudienceAccount.user_tg_id == GreetingBlacklistId.user_tg_id)
        .outerjoin(GreetingContact, GreetingContact.user_tg_id == GreetingBlacklistId.user_tg_id)
        .order_by(GreetingBlacklistId.user_tg_id))


def _id_rows(s):
    return s.execute(_id_statement().execution_options(yield_per=1000))


@contextmanager
def _snapshot():
    with session() as s:
        if s.get_bind().dialect.name == "sqlite":
            s.connection().exec_driver_sql("BEGIN")
        else:
            s.connection(execution_options={"isolation_level": "REPEATABLE READ"})
        yield s


class _TextParts:
    """Plain UTF-8 lines, bounded by actual bytes and with no header/BOM."""

    def __init__(self, root: Path, label: str, stamp: str, max_bytes: int):
        self.root, self.label, self.stamp, self.max_bytes = root, label, stamp, max_bytes
        self.files: list[Path] = []
        self.stream = None
        self.size = 0

    def write(self, value: str):
        encoded = (value + "\n").encode("utf-8")
        if len(encoded) > self.max_bytes:
            raise ValueError("Одна запись чёрного списка превышает лимит файла")
        if self.stream is None or self.size + len(encoded) > self.max_bytes:
            if self.stream is not None:
                self.stream.close()
            path = self.root / f"blacklist_{self.label}_{self.stamp}_part{len(self.files)+1:03d}.txt"
            self.files.append(path)
            self.stream = path.open("wb")
            self.size = 0
        self.stream.write(encoded)
        self.size += len(encoded)

    def finish(self) -> tuple[Path, ...]:
        self.close()
        if len(self.files) == 1:
            renamed = self.files[0].with_name(self.files[0].name.replace("_part001", ""))
            self.files[0].rename(renamed)
            self.files[0] = renamed
        return tuple(self.files)

    def close(self):
        if self.stream is not None:
            self.stream.close()

    def discard(self):
        self.close()
        for path in self.files:
            path.unlink(missing_ok=True)


def export_blacklist_txt(directory: str | Path, *, max_bytes: int = MAX_FILE_BYTES) -> BlacklistExport:
    """Flat import lists: exact IDs and all known usernames, once per token.

    Deduplicate usernames in SQL, including case differences between ID rows
    and username-only rules. Memory consumption does not grow with the list.
    """
    if max_bytes <= 0:
        raise ValueError("Лимит файла должен быть положительным")
    root = Path(directory)
    root.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    id_parts = _TextParts(root, "ids", stamp, max_bytes)
    name_parts = _TextParts(root, "usernames", stamp, max_bytes)
    ids = names = unique_names = 0
    try:
        with _snapshot() as s:
            with _id_rows(s) as rows:
                for user_id, value in rows:
                    id_parts.write(str(user_id))
                    ids += 1
                    names += bool(_username(value))
            username_rules = int(s.scalar(select(func.count()).select_from(GreetingBlacklistUsername)) or 0)
            known = _id_statement().order_by(None).subquery()

            def canonical(column):
                return func.lower(func.ltrim(func.trim(column), "@"))

            tokens = union(
                select(canonical(known.c.username).label("username")),
                select(canonical(GreetingBlacklistUsername.username).label("username")),
            ).subquery()
            with s.execute(select(tokens.c.username)
                .where(tokens.c.username.is_not(None), tokens.c.username != "")
                .order_by(tokens.c.username).execution_options(yield_per=1000)) as rows:
                for (name,) in rows:
                    name_parts.write("@" + name)
                    unique_names += 1
        id_files, username_files = id_parts.finish(), name_parts.finish()
        return BlacklistExport(id_files + username_files, ids, names, username_rules,
                               unique_names, id_files, username_files)
    except BaseException:
        id_parts.discard()
        name_parts.discard()
        raise
    finally:
        id_parts.close()
        name_parts.close()


def export_blacklist_csv(directory: str | Path, *, max_bytes: int = MAX_FILE_BYTES) -> BlacklistExport:
    """Export both complete rule tables from a single consistent snapshot.

    An ID row carries its known username. A standalone username rule is a
    separate row with an empty ID, even if the same name appears in an ID row:
    these are distinct blacklist rules and must survive a future reimport.
    """
    header = _BOM + _csv_bytes(_HEADER)
    if max_bytes <= len(header):
        raise ValueError("Лимит файла слишком мал для CSV")
    root = Path(directory)
    root.mkdir(parents=True, exist_ok=True)
    paths = []
    stream = None
    size = 0
    part_rows = 0
    ids = names = username_rules = 0
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")

    def write(fields):
        nonlocal stream, size, part_rows
        encoded = _csv_bytes(fields)
        if len(header) + len(encoded) > max_bytes:
            raise ValueError("Одна запись чёрного списка превышает лимит файла")
        if stream is None or (part_rows and size + len(encoded) > max_bytes):
            if stream is not None:
                stream.close()
            path = root / f"blacklist_{stamp}_part{len(paths) + 1:03d}.csv"
            paths.append(path)
            stream = path.open("wb")
            stream.write(header)
            size, part_rows = len(header), 0
        stream.write(encoded)
        size += len(encoded)
        part_rows += 1

    try:
        with _snapshot() as s:
            with _id_rows(s) as rows:
                for user_id, value in rows:
                    username = _username(value)
                    write((str(user_id), "@" + username if username else "", "id"))
                    ids += 1
                    names += bool(username)
            with s.execute(select(GreetingBlacklistUsername.username)
                .order_by(GreetingBlacklistUsername.username)
                .execution_options(yield_per=1000)) as rows:
                for (value,) in rows:
                    username = _username(value)
                    write(("", "@" + username if username else "", "username"))
                    username_rules += 1
        if stream is not None:
            stream.close()
        else:
            path = root / f"blacklist_{stamp}.csv"
            path.write_bytes(header)
            paths.append(path)
        if len(paths) == 1 and "_part001" in paths[0].name:
            renamed = paths[0].with_name(paths[0].name.replace("_part001", ""))
            paths[0].rename(renamed)
            paths[0] = renamed
        return BlacklistExport(tuple(paths), ids, names, username_rules)
    except BaseException:
        if stream is not None:
            stream.close()
        for path in paths:
            path.unlink(missing_ok=True)
        raise
    finally:
        if stream is not None:
            stream.close()
