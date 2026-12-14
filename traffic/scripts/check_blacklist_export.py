"""Offline blacklist CSV acceptance checks on a disposable database."""
from __future__ import annotations

import asyncio
import csv
import io
import os
import sys
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
scratch = TemporaryDirectory(prefix="blacklist_export_check_")
os.environ.update(DATABASE_URL=os.environ.get("BLACKLIST_EXPORT_TEST_DATABASE_URL")
    or "sqlite:///" + (Path(scratch.name) / "check.db").as_posix(),
    APP_ENV="development", ADMIN_IDS="123", BOT_TOKEN="123456:TESTTOKEN")

import db  # noqa: E402
import blacklist_exports as exports  # noqa: E402
import greeting_ui as ui  # noqa: E402
import greeting_service as greetings  # noqa: E402
from sqlalchemy import func, select  # noqa: E402
from aiogram.exceptions import TelegramRetryAfter  # noqa: E402
from aiogram.methods import SendDocument  # noqa: E402

NOW = datetime.now(timezone.utc)


def read_files(files):
    rows = []
    for path in files:
        assert path.read_bytes().startswith(b"\xef\xbb\xbf")
        with path.open(encoding="utf-8-sig", newline="") as stream:
            reader = csv.DictReader(stream, delimiter=";")
            assert reader.fieldnames == ["telegram_id", "username", "rule_type"]
            rows.extend(reader)
    return rows


class Bot:
    def __init__(self):
        self.documents = []
        self.messages = []
        self.retry = False
        self.fail = False
        self.attempts = 0

    async def send_document(self, user_id, document, **kwargs):
        assert user_id == 123
        self.attempts += 1
        if self.retry and self.attempts == 1:
            raise TelegramRetryAfter(method=SendDocument(chat_id=user_id, document="test"),
                message="retry", retry_after=0)
        if self.fail:
            raise OSError("simulated upload failure")
        path = Path(document.path)
        self.documents.append((path.name, path.read_bytes(), kwargs))

    async def send_message(self, user_id, text, **kwargs):
        assert user_id == 123
        self.messages.append(text)


def callback(bot, user_id=123, data="gr:black:export:csv"):
    return SimpleNamespace(from_user=SimpleNamespace(id=user_id), bot=bot,
        data=data, answer=AsyncMock())


async def checks():
    db.ensure_schema()
    folder = Path(scratch.name)
    empty = exports.export_blacklist_csv(folder / "empty")
    assert (empty.ids, empty.ids_with_username, empty.username_rules) == (0, 0, 0)
    assert read_files(empty.files) == []
    bot = Bot()
    with patch.object(ui, "_EXPORT_ROOT", folder / "deliveries"):
        await ui._deliver_export(bot, 123, blacklist=True)
    assert bot.documents == [] and bot.messages == ["Чёрный список пуст."]
    assert exports.export_blacklist_txt(folder / "empty_txt").files == ()
    with db.session() as s, s.begin():
        s.add(db.GreetingBlacklistUsername(username="only_username"))
    only_names = exports.export_blacklist_txt(folder / "only_names")
    assert len(only_names.files) == 1 and not only_names.id_files
    assert only_names.files[0].read_text(encoding="utf-8") == "@only_username\n"
    with db.session() as s, s.begin():
        s.delete(s.get(db.GreetingBlacklistUsername, "only_username"))
        s.add(db.GreetingBlacklistId(user_tg_id=42))
    only_ids = exports.export_blacklist_txt(folder / "only_ids")
    assert len(only_ids.files) == 1 and not only_ids.username_files
    assert only_ids.files[0].read_text(encoding="utf-8") == "42\n"
    with db.session() as s, s.begin():
        s.delete(s.get(db.GreetingBlacklistId, 42))

    count = 5000
    expected = []
    with db.session() as s, s.begin():
        for i in range(count):
            name = f"person_{i}" if i % 2 else None
            if i == 1:
                name = "PERSON_1"
            s.add(db.GreetingBlacklistId(user_tg_id=100000+i, username=name,
                source=("manual", "legacy_import", "channel_admin")[i % 3]))
            expected.append({"telegram_id": str(100000+i), "username": "@"+name if name else "", "rule_type": "id"})
        known = {600001: "admin_name", 600002: "worker_name", 600003: "audience_name",
                 600004: "contact_name", 600005: "stored_name", 600006: "", (1 << 52)-1: "big_id"}
        for uid, name in known.items():
            s.add(db.GreetingBlacklistId(user_tg_id=uid,
                username=" @stored_name " if uid == 600005 else "big_id" if uid == (1 << 52)-1 else None))
            expected.append({"telegram_id": str(uid), "username": "@"+name if name else "", "rule_type": "id"})
        s.add(db.ChannelAdminPerson(user_tg_id=600001, username="admin_name", first_seen_at=NOW, last_seen_at=NOW))
        s.add(db.Worker(tg_id=600002, username="@worker_name"))
        s.add(db.AudienceAccount(user_tg_id=600003, username="audience_name", first_seen_at=NOW, last_seen_at=NOW))
        s.add(db.GreetingContact(user_tg_id=600004, username="contact_name", first_interaction_at=NOW, last_interaction_at=NOW))
        # Stored blacklist names are preserved; unrelated people never leak in.
        s.add(db.Worker(tg_id=600005, username="different_name"))
        s.add(db.Worker(tg_id=900001, username="not_blacklisted"))
        for name in ("standalone", "person_1", "MixedCase"):
            s.add(db.GreetingBlacklistUsername(username=name))
            expected.append({"telegram_id": "", "username": "@"+name, "rule_type": "username"})

    result = exports.export_blacklist_csv(folder / "full")
    assert len(result.files) == 1 and "_part001" not in result.files[0].name
    assert result.ids == count+len(known) and result.username_rules == 3
    assert result.ids_with_username == count//2+6
    screen = SimpleNamespace(answer=AsyncMock())
    await ui._blacklist(screen)
    markup = screen.answer.call_args.kwargs["reply_markup"]
    assert any(button.callback_data == "gr:black:export" for row in markup.inline_keyboard for button in row)
    def normalize(rows):
        return sorted(tuple(row[key] for key in exports._HEADER) for row in rows)
    assert normalize(read_files(result.files)) == normalize(expected)
    small = exports.export_blacklist_csv(folder / "split", max_bytes=4096)
    assert len(small.files) > 1
    assert all(path.stat().st_size <= 4096 for path in small.files)
    assert normalize(read_files(small.files)) == normalize(expected), "No lost rows at part boundaries"

    def read_lines(files):
        lines = []
        for path in files:
            data = path.read_bytes()
            assert not data.startswith(exports._BOM)
            lines.extend(data.decode("utf-8").splitlines())
        assert all(line and line.strip() == line for line in lines)
        return lines

    def check_txt(result, records):
        ids = read_lines(result.id_files)
        names = read_lines(result.username_files)
        wanted_ids = sorted(int(r["telegram_id"]) for r in records if r["telegram_id"])
        wanted_names = sorted({r["username"].lower() for r in records if r["username"]})
        assert list(map(int, ids)) == wanted_ids and len(set(ids)) == len(ids)
        assert names == wanted_names and len(set(names)) == len(names)
        assert result.unique_usernames == len(wanted_names)
        parsed_ids, parsed_names, errors = greetings.parse_blacklist("\n".join(ids + names))
        assert parsed_ids == wanted_ids and parsed_names == [name[1:] for name in wanted_names]
        assert errors == [], "Ready to import without headers or editing"

    txt = exports.export_blacklist_txt(folder / "txt")
    assert len(txt.files) == 2 and all("_part001" not in path.name for path in txt.files)
    assert (txt.ids, txt.ids_with_username, txt.username_rules) == (result.ids, result.ids_with_username, result.username_rules)
    check_txt(txt, expected)
    split_txt = exports.export_blacklist_txt(folder / "txt_split", max_bytes=4096)
    assert len(split_txt.id_files) > 1 and len(split_txt.username_files) > 1
    assert all(path.stat().st_size <= 4096 for path in split_txt.files)
    check_txt(split_txt, expected)
    for limit in (0, 3):
        try:
            exports.export_blacklist_txt(folder / f"txt_invalid{limit}", max_bytes=limit)
            raise AssertionError("Expected an impossible TXT file limit to fail")
        except ValueError:
            pass
        assert not list((folder / f"txt_invalid{limit}").glob("*.txt"))
    for limit in (1, len(exports._BOM + exports._csv_bytes(exports._HEADER))+1):
        try:
            exports.export_blacklist_csv(folder / f"invalid{limit}", max_bytes=limit)
            raise AssertionError("Expected an impossible file limit to fail")
        except ValueError:
            pass
        assert not list((folder / f"invalid{limit}").glob("*.csv"))

    # Both rule tables must reflect one instant even if an addition commits
    # after the ID cursor closes and before username rules are queried.
    original_rows = exports._id_rows

    @contextmanager
    def concurrent_add(s):
        with original_rows(s) as rows:
            yield rows
        with db.session() as writer, writer.begin():
            writer.add(db.GreetingBlacklistUsername(username="added_during_export"))

    with patch.object(exports, "_id_rows", concurrent_add):
        snapshot = exports.export_blacklist_csv(folder / "snapshot")
    assert snapshot.username_rules == 3
    assert normalize(read_files(snapshot.files)) == normalize(expected)
    expected.append({"telegram_id": "", "username": "@added_during_export", "rule_type": "username"})

    @contextmanager
    def concurrent_txt_add(s):
        with original_rows(s) as rows:
            yield rows
        with db.session() as writer, writer.begin():
            writer.add(db.GreetingBlacklistUsername(username="added_during_txt_export"))

    with patch.object(exports, "_id_rows", concurrent_txt_add):
        txt_snapshot = exports.export_blacklist_txt(folder / "txt_snapshot")
    assert txt_snapshot.username_rules == 4
    check_txt(txt_snapshot, expected)
    expected.append({"telegram_id": "", "username": "@added_during_txt_export", "rule_type": "username"})

    with patch.object(ui, "_EXPORT_ROOT", folder / "deliveries"):
        # The real callback sends the entire file privately to its owner.
        bot = Bot()
        c = callback(bot)
        await ui.greeting_callback(c, SimpleNamespace())
        task = ui._EXPORT_TASKS[123]
        await task
        assert len(bot.documents) == 1 and 123 not in ui._EXPORT_TASKS
        name, data, kwargs = bot.documents[0]
        assert name.endswith(".csv") and "ID: 5 007" in kwargs["caption"]
        assert len(list(csv.DictReader(io.StringIO(data.decode("utf-8-sig")), delimiter=";"))) == len(expected)
        assert not list((folder / "deliveries").glob("greeting_csv_*"))
        bot = Bot()
        await ui.greeting_callback(callback(bot, data="gr:black:export"), SimpleNamespace())
        await ui._EXPORT_TASKS[123]
        assert len(bot.documents) == 2, "Default export consists of the two TXT import lists"
        id_doc, name_doc = bot.documents
        assert id_doc[0].startswith("blacklist_ids_") and name_doc[0].startswith("blacklist_usernames_")
        assert list(map(int, id_doc[1].decode("utf-8").splitlines())) == sorted(int(r["telegram_id"]) for r in expected if r["telegram_id"])
        assert name_doc[1].decode("utf-8").splitlines() == sorted({r["username"].lower() for r in expected if r["username"]})
        assert "ID для импорта" in id_doc[2]["caption"] and "Username для импорта" in name_doc[2]["caption"]
        assert all("Часть" not in item[2]["caption"] for item in bot.documents)
        denied = callback(bot, 999)
        await ui.greeting_callback(denied, SimpleNamespace())
        assert "только владельцу" in denied.answer.call_args.args[0]
        assert 999 not in ui._EXPORT_TASKS
        sentinel = asyncio.create_task(asyncio.Event().wait())
        ui._EXPORT_TASKS[123] = sentinel
        await ui.greeting_callback(c, SimpleNamespace())
        assert "уже готовится" in c.answer.call_args.args[0]
        sentinel.cancel()
        await asyncio.gather(sentinel, return_exceptions=True)
        ui._EXPORT_TASKS.clear()
        # Rate limits retry delivery and a failed upload still clears its files.
        bot = Bot()
        bot.retry = True
        with patch.object(ui.asyncio, "sleep", AsyncMock()):
            await ui._deliver_export(bot, 123, blacklist=True)
        assert bot.attempts == 2 and len(bot.documents) == 1
        bot = Bot()
        bot.fail = True
        with patch.object(ui.logging, "exception"):
            await ui._deliver_export(bot, 123, blacklist=True)
        assert len(bot.messages) == 1 and "не удалось" in bot.messages[0].lower()
        assert not list((folder / "deliveries").glob("greeting_csv_*"))
        # Keep the journal export route functional as well.
        bot = Bot()
        await ui.greeting_callback(callback(bot, data="gr:stats:csv"), SimpleNamespace())
        await ui._EXPORT_TASKS[123]
        assert len(bot.documents) == 1 and "Журнал приветствий" in bot.documents[0][2]["caption"]

        # Shutdown must await the writer before removing its working directory.
        started, release = threading.Event(), threading.Event()
        directories = []
        original_export = ui.export_blacklist_txt

        def blocked_export(directory):
            directories.append(Path(directory))
            started.set()
            assert release.wait(5)
            return original_export(directory)

        bot = Bot()
        with patch.object(ui, "export_blacklist_txt", blocked_export):
            c = callback(bot, data="gr:black:export")
            await ui.greeting_callback(c, SimpleNamespace())
            assert await asyncio.to_thread(started.wait, 3)
            stopping = asyncio.create_task(ui.cancel_exports())
            await asyncio.sleep(0)
            assert directories[0].exists()
            release.set()
            await asyncio.wait_for(stopping, 5)
        assert not directories[0].exists() and not bot.documents and not ui._EXPORT_TASKS

    with db.session() as s:
        assert s.scalar(select(func.count()).select_from(db.GreetingBlacklistId)) == count+len(known)
        assert s.scalar(select(func.count()).select_from(db.GreetingBlacklistUsername)) == 5
    print(f"OK: 5007 IDs; CSV and TXT imports, deduplication, split exports, snapshot, permissions, retries and cancellation; {db.engine.dialect.name}")


try:
    asyncio.run(checks())
finally:
    db.engine.dispose()
    asyncio.run(db.async_engine.dispose())
    scratch.cleanup()
