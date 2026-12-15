"""Disposable SQLite/PostgreSQL checks for audience collection and exports."""

from __future__ import annotations

import gzip
import hashlib
import json
import asyncio
import logging
import os
import shutil
import sys
import tempfile
import threading
import time
from unittest.mock import patch
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
scratch = Path(tempfile.mkdtemp(prefix="statbot_audience_check_"))
os.environ["DATABASE_URL"] = os.environ.get("AUDIENCE_TEST_DATABASE_URL") or (
    "sqlite:///" + (scratch / "check.db").as_posix()
)
os.environ["APP_ENV"] = "development"
os.environ.setdefault("BOT_TOKEN", "123456:TESTTOKEN")

from dataclasses import replace
import hub_features
# Exercise the original feature in this isolated process.
hub_features.HUB_FEATURES = replace(hub_features.HUB_FEATURES, audience_collection=True)

import db  # noqa: E402
import audience_collection as collection  # noqa: E402
import audience_exports as exports  # noqa: E402
from sqlalchemy import func, insert, inspect, select  # noqa: E402

exports.EXPORT_ROOT = scratch / "exports"


def record(key: str, user_id: int, username: str | None, premium: bool | None,
           when: datetime, kind: str = "request") -> None:
    with db.session() as s:
        assert collection.record_capture_tx(
            s, event_key=key, source_kind=kind, channel_id=-100987,
            user_tg_id=user_id, username=username, is_premium=premium,
            event_at=when,
        )
        s.commit()


try:
    db.ensure_schema()
    assert "idx_audience_capture_status_id" in {
        row["name"] for row in inspect(db.engine).get_indexes("audience_capture_inbox")
    }
    now = datetime.now(timezone.utc)
    with db.session() as s:
        assert collection.record_capture_tx(
            s, event_key="off", source_kind="request", channel_id=-100987,
            user_tg_id=999, username="Off", is_premium=None, event_at=now,
        ) is False
    assert collection.get_config()["mode"] == "off"
    empty = exports.build_export("jsonl_gz", "all")
    assert empty.files == () and empty.accounts == 0
    exports.cleanup_bundle(empty)

    collection.set_mode("all")
    assert collection.get_config()["mode"] == "off"
    collection.set_mode("resume")
    big_id = 9_000_000_000_000_001
    # A previously imported ID can acquire new request events without losing
    # its old origin or overwriting a newer Telegram username. Import time is
    # not the username observation time and must not hide earlier live events.
    with db.session() as s:
        s.add(db.AudienceAccount(
            user_tg_id=big_id, username="oldimport", username_event_at=now + timedelta(days=1),
            username_event_id=0, first_seen_at=now - timedelta(days=1),
            last_seen_at=now - timedelta(days=1), request_events=0, join_events=0,
            legacy_imported=True,
        ))
        s.add(db.AudienceLegacyImport(
            id=1, source_name="test_export", source_total=1, source_named=1, completed_at=now,
        ))
        s.commit()
    record("first", big_id, "OldName", None, now)
    record("join", big_id, "NewName", True, now + timedelta(seconds=2), "join")
    record("late", big_id, "StaleName", False, now - timedelta(seconds=2))
    assert collection.drain_capture_batch() == 3
    with db.session() as s:
        account = s.get(db.AudienceAccount, big_id)
        assert account.username == "newname"
        assert account.premium_confirmed_at is not None
        assert account.request_events == 2 and account.join_events == 1
        assert account.legacy_imported is True

    collection.set_mode("premium")
    record("unknown-premium", 111, "Unknown", None, now)
    record("premium", 222, None, True, now)
    assert collection.drain_capture_batch() == 2
    with db.session() as s:
        assert s.get(db.AudienceAccount, 111) is None
        assert s.get(db.AudienceAccount, 222) is not None

    collection.set_mode("off")
    with db.session() as s:
        assert collection.record_capture_tx(
            s, event_key="disabled", source_kind="join", channel_id=-100987,
            user_tg_id=333, username="Disabled", is_premium=True, event_at=now,
        ) is False
    assert collection.get_config()["last_active_mode"] == "premium"
    collection.set_mode("all")
    assert collection.get_config()["mode"] == "off"
    collection.set_mode("premium")
    collection.set_mode("resume")
    assert collection.get_config()["mode"] == "premium"

    # A real membership fact adds the affected member, never the actor.
    from membership_service import accept_membership_event  # noqa: E402
    result = accept_membership_event(
        db.session, bot_id=9876, update_id=12345, channel_id=-100987,
        affected_user_tg_id=444, affected_username="NewMember",
        affected_is_premium=True, actor_tg_id=555,
        old_status="left", new_status="member", event_at=now,
    )
    assert result["duplicate"] is False
    assert collection.drain_capture_batch() == 1
    with db.session() as s:
        assert s.get(db.AudienceAccount, 444).username == "newmember"
        assert s.get(db.AudienceAccount, 555) is None

    # The existing durable request ingress must capture without an offer.
    import app  # noqa: E402
    event_id, created = app._enqueue_lead_ingest_once_sync(
        -100987, "", "", 666, now, telegram_update_id=54321,
        username="Applicant", is_premium=True,
    )
    assert created and event_id > 0
    duplicate_id, duplicate_created = app._enqueue_lead_ingest_once_sync(
        -100987, "", "", 666, now, telegram_update_id=54321,
        username="Applicant", is_premium=True,
    )
    assert duplicate_id == event_id and not duplicate_created
    assert collection.drain_capture_batch() == 1
    with db.session() as s:
        assert s.get(db.AudienceAccount, 666).username == "applicant"
        assert int(s.scalar(select(func.count()).select_from(db.AudienceCaptureInbox).where(
            db.AudienceCaptureInbox.user_tg_id == 666,
        )) or 0) == 1

    # A broken optional capture must not roll back either durable core inbox.
    previous_log_disable = logging.root.manager.disable
    logging.disable(logging.CRITICAL)
    try:
        with patch.object(app, "_record_audience_capture_tx", side_effect=RuntimeError("capture failed")):
            isolated_id, created = app._enqueue_lead_ingest_once_sync(
                -100987, "", "", 667, now, telegram_update_id=54323,
                username="CoreRequester", is_premium=True,
            )
        import membership_service as membership_module  # noqa: E402
        with patch.object(membership_module, "record_capture_tx", side_effect=RuntimeError("capture failed")):
            membership_module.accept_membership_event(
                db.session, bot_id=9876, update_id=12346, channel_id=-100987,
                affected_user_tg_id=445, affected_username="CoreMember",
                affected_is_premium=True, actor_tg_id=555,
                old_status="left", new_status="member", event_at=now,
            )
    finally:
        logging.disable(previous_log_disable)
    assert created and isolated_id > 0
    with db.session() as s:
        assert s.get(db.LeadIngestEvent, isolated_id) is not None
        assert s.scalar(select(db.MembershipEvent.id).where(
            db.MembershipEvent.affected_user_tg_id == 445)) is not None
        assert s.scalar(select(db.AudienceCaptureInbox.id).where(
            db.AudienceCaptureInbox.user_tg_id.in_((667, 445)))) is None
    collection.set_mode("off")
    previous_log_disable = logging.root.manager.disable
    logging.disable(logging.CRITICAL)
    try:
        with patch.object(app, "observe_join_request_link_tx", side_effect=RuntimeError("catalog failed")):
            catalog_failure_id, created = app._enqueue_lead_ingest_once_sync(
                -100987, "", "", 668, now, telegram_update_id=54324,
                username="CatalogFailure", is_premium=True,
            )
    finally:
        logging.disable(previous_log_disable)
        collection.set_mode("resume")
    assert created
    with db.session() as s:
        assert s.get(db.LeadIngestEvent, catalog_failure_id) is not None

    json_bundle = exports.build_export("jsonl_gz", "all")
    try:
        data = []
        for path in json_bundle.files:
            if path.suffix == ".gz":
                with gzip.open(path, "rt", encoding="utf-8") as source:
                    data.extend(json.loads(line) for line in source)
        assert len(data) == json_bundle.accounts == 4
        assert all(set(row) == {"telegram_id", "username", "is_premium"} for row in data)
        assert next(row for row in data if row["telegram_id"] == str(big_id)) == {
            "telegram_id": str(big_id), "username": "newname", "is_premium": True,
        }
        assert len(json_bundle.files) == 1
        assert "_part001" not in json_bundle.files[0].name
        assert set(json_bundle.directory.iterdir()) == set(json_bundle.files)
        manifest = json_bundle.manifest
        assert manifest["accounts"] == 4 and len(manifest["parts"]) == 1
        assert manifest["parts"][0]["sha256"] == hashlib.sha256(json_bundle.files[0].read_bytes()).hexdigest()
    finally:
        exports.cleanup_bundle(json_bundle)

    summary = collection.collection_summary()
    assert summary["total"] == 4
    assert (summary["old_total"], summary["new_total"], summary["old_new_overlap"],
            summary["new_only"], summary["unknown_origin"]) == (1, 4, 1, 3, 0)
    assert (summary["request_events"], summary["request_people"],
            summary["join_events"], summary["join_people"]) == (4, 3, 2, 2)
    assert summary["old_premium"] == 1 and summary["new_premium"] == 4
    assert collection.legacy_import_complete() is True
    with db.session() as s:
        s.add(db.AudienceAccount(
            user_tg_id=789, username=None, username_event_at=now,
            username_event_id=0, first_seen_at=now, last_seen_at=now,
            request_events=0, join_events=0, legacy_imported=False,
        ))
        s.commit()
    assert collection.collection_summary()["unknown_origin"] == 1
    assert collection.collection_summary()["legacy_source_available"] is True
    assert collection.collection_summary()["legacy_import_complete"] is False
    assert collection.legacy_import_complete() is False
    assert collection.collection_summary()["new_only"] == 3
    for kind in ("jsonl_gz", "usernames"):
        try:
            exports.build_export(kind, "all", origin="old")
        except ValueError as exc:
            assert "ещё не сверена" in str(exc)
        else:
            raise AssertionError("Incomplete old-base export was permitted")
    with db.session() as s:
        s.delete(s.get(db.AudienceAccount, 789))
        s.commit()
    for origin, expected in (("old", {str(big_id)}),
                             ("new", {str(big_id), "222", "444", "666"})):
        bundle = exports.build_export("jsonl_gz", "all", origin=origin)
        try:
            ids = {json.loads(line)["telegram_id"] for path in bundle.files if path.suffix == ".gz"
                   for line in gzip.decompress(path.read_bytes()).decode("utf-8").splitlines()}
            assert ids == expected
            assert len(bundle.files) == 1
            assert bundle.files[0].name.startswith(f"audience_{origin}_all_")
            manifest = bundle.manifest
            assert manifest["origin"] == origin
        finally:
            exports.cleanup_bundle(bundle)
        usernames = exports.build_export("usernames", "all", origin=origin)
        try:
            actual_names = {token for path in usernames.files
                            for token in path.read_text(encoding="utf-8").strip().split(",")}
            expected_names = {"@newname"} if origin == "old" else {"@newname", "@newmember", "@applicant"}
            assert actual_names == expected_names
        finally:
            exports.cleanup_bundle(usernames)

    txt_bundle = exports.build_export("usernames", "premium")
    try:
        names = "".join(path.read_text(encoding="utf-8") for path in txt_bundle.files)
        assert set(names.strip().split(",")) == {"@newmember", "@newname", "@applicant"}
        assert txt_bundle.accounts == 4 and txt_bundle.usernames == 3
    finally:
        exports.cleanup_bundle(txt_bundle)

    original_limit = exports.PART_FILE_LIMIT
    exports.PART_FILE_LIMIT = 100
    try:
        split = exports.build_export("jsonl_gz", "all")
        try:
            parts = [path for path in split.files if path.suffix == ".gz"]
            assert len(parts) > 1
            split_data = [json.loads(line) for path in parts
                          for line in gzip.decompress(path.read_bytes()).splitlines()]
            assert split_data == data
            assert all(path.stat().st_size <= exports.PART_FILE_LIMIT for path in parts)
            split_manifest = split.manifest
            assert len(split_manifest["parts"]) == len(parts)
            assert [part["rows"] for part in split_manifest["parts"]] == [
                len(gzip.decompress(path.read_bytes()).splitlines()) for path in parts
            ]
        finally:
            exports.cleanup_bundle(split)
    finally:
        exports.PART_FILE_LIMIT = original_limit

    # TXT uses the delivered UTF-8 byte count, including commas and final newline.
    exports.PART_FILE_LIMIT = 20
    try:
        small_txt = exports.build_export("usernames", "all", origin="new")
        try:
            assert len(small_txt.files) == 2
            tokens = [token for path in small_txt.files
                      for token in path.read_text(encoding="utf-8").strip().split(",")]
            assert tokens == ["@newmember", "@applicant", "@newname"]
            assert all(path.stat().st_size <= 20 for path in small_txt.files)
            assert small_txt.accounts == 4 and small_txt.usernames == 3
        finally:
            exports.cleanup_bundle(small_txt)
    finally:
        exports.PART_FILE_LIMIT = original_limit

    # Raw JSON exceeding the old 4 MiB split threshold still produces one
    # compressed file; writing crosses many bounded memory buffers.
    packing_folder = scratch / "packing"
    packing_folder.mkdir()
    raw_bytes = [0]
    def large_rows():
        for user_id in range(70_000):
            username = f"subscriber{user_id:024d}"
            raw_bytes[0] += len(exports._json_record(user_id, username, False))
            yield user_id, username, None
    paths, account_count, name_count, part_counts = exports._write_jsonl_parts(
        large_rows(), packing_folder, "packing",
    )
    assert raw_bytes[0] > 4 * 1024 * 1024
    assert len(paths) == 1 and account_count == name_count == part_counts[0] == 70_000
    with gzip.open(paths[0], "rt", encoding="utf-8") as source:
        for user_id, line in enumerate(source):
            assert json.loads(line)["telegram_id"] == str(user_id)
    assert user_id == 69_999

    assert collection.collection_summary()["skipped"] == 1
    text, markup = app._audience_admin_view(collection.collection_summary())
    callbacks = {
        button.callback_data
        for row in markup.inline_keyboard for button in row
    }
    assert "Сбор заявок" in text
    assert "adm_audience:export_menu" in callbacks
    assert "● Включён · Только Premium" in text
    assert "Уже были в старой: <b>1</b>" in text
    assert "Не было в старой: <b>3</b>" in text
    assert "<b>Старая база · прежний бот</b>" in text and "<b>Новая база · этот бот</b>" in text
    assert "Premium старой выгрузки не восстановлен" in text
    assert len(text.encode("utf-16-le")) // 2 < 4096
    unfinished_text, unfinished_markup = app._audience_admin_view({
        **collection.collection_summary(), "legacy_import_complete": False,
        "unknown_origin": 2,
    })
    assert "Пересечение со старой ещё не сверено" in unfinished_text
    assert "Не было в старой" not in unfinished_text
    assert any(button.callback_data == "adm_audience:export_menu"
               for row in unfinished_markup.inline_keyboard for button in row)
    details_text, _ = app._render_audience_details(collection.collection_summary())
    assert "Не прошли фильтр / исключены" in details_text
    assert "Людей с заявками" in details_text
    assert all(len(row) <= 2 for row in markup.inline_keyboard)
    assert all(len(row) == 1 for row in markup.inline_keyboard if any(
        button.callback_data.startswith("adm_audience:export") for button in row))
    assert all(button.style == "primary" for row in markup.inline_keyboard for button in row
        if button.callback_data.startswith("adm_audience:export"))
    assert "adm_audience:help" in callbacks
    off_text, off_markup = app._audience_admin_view({**collection.collection_summary(),
        "mode": "off", "last_active_mode": "premium"})
    assert "○ Выключен · Только Premium" in off_text
    assert any(button.callback_data == "adm_audience:resume"
        for row in off_markup.inline_keyboard for button in row)
    help_text, help_markup = app._audience_help_view()
    assert "Группа команды не учитывается" in help_text
    assert "Выключение не удаляет базу" in help_text
    assert len(help_text.encode("utf-16-le")) // 2 < 4096
    assert help_markup.inline_keyboard[0][0].callback_data == "adm_audience"
    config = collection.get_config()
    menu_text, menu_markup = app._audience_export_view(config)
    assert {button.callback_data for row in menu_markup.inline_keyboard for button in row} >= {
        "adm_audience:export_menu:old", "adm_audience:export_menu:new", "adm_audience:export_menu:all",
    }
    for origin in ("old", "new", "all"):
        export_text, export_markup = app._audience_export_view(config, origin)
        export_callbacks = {button.callback_data for row in export_markup.inline_keyboard for button in row}
        assert {f"adm_audience:export:jsonl_gz:{origin}",
                f"adm_audience:export:usernames:{origin}"} <= export_callbacks
        assert "Только подтверждённый Premium" in export_text if origin == "all" else "Все аккаунты" in export_text
        assert all(len(row) == 1 for row in export_markup.inline_keyboard)
        assert len(export_text.encode("utf-16-le")) // 2 < 4096
    from teamlead_access import OWNER_ONLY, required_permission_for_callback  # noqa: E402
    assert required_permission_for_callback("adm_audience:export:jsonl_gz") == OWNER_ONLY
    assert required_permission_for_callback("adm_audience:export:jsonl_gz:old") == OWNER_ONLY
    with db.session() as s:
        assert int(s.scalar(select(func.count()).select_from(db.AudienceAccount))) == 4
    collection.set_mode("all")
    record("frozen-all", 777, "Ordinary", False, now)
    collection.set_mode("premium")
    assert collection.drain_capture_batch() == 1
    with db.session() as s:
        assert s.get(db.AudienceAccount, 777) is not None
    record("frozen-premium", 888, "Skipped", False, now)
    collection.set_mode("all")
    assert collection.drain_capture_batch() == 1
    with db.session() as s:
        assert s.get(db.AudienceAccount, 888) is None
    assert collection.collection_summary()["skipped"] == 2

    # More rows than one SQL fetch batch; each part remains a standalone gzip.
    with db.session() as s:
        for start in range(1000, 6000, 1000):
            s.execute(insert(db.AudienceAccount), [{
                "user_tg_id": user_id,
                "username": f"bulk{user_id}",
                "username_event_at": now,
                "username_event_id": user_id,
                "first_seen_at": now,
                "last_seen_at": now,
                "request_events": 1,
                "join_events": 0,
            } for user_id in range(start, start + 1000)])
        s.commit()
    exports.PART_FILE_LIMIT = 8192
    try:
        large = exports.build_export("jsonl_gz", "all")
        try:
            packed_parts = [path for path in large.files if path.suffix == ".gz"]
            assert len(packed_parts) > 1 and large.accounts == 5005
            assert sum(len(gzip.decompress(path.read_bytes()).splitlines()) for path in packed_parts) == 5005
            assert all(path.stat().st_size <= 8192 for path in packed_parts)
            large_manifest = large.manifest
            assert sum(part["rows"] for part in large_manifest["parts"]) == 5005
        finally:
            exports.cleanup_bundle(large)
    finally:
        exports.PART_FILE_LIMIT = original_limit

    # Delivery sends every file, journals success and removes its temp folder.
    original_bot = app.bot
    class DeliveryBot:
        def __init__(self):
            self.sent_paths = []
            self.captions = []
            self.messages = []
        async def send_message(self, *_args, **_kwargs):
            self.messages.append(_args[1])
            return None
        async def send_document(self, *, document, **_kwargs):
            path = Path(document.path)
            assert path.exists()
            self.sent_paths.append(path)
            self.captions.append(_kwargs.get("caption"))
    delivery_bot = DeliveryBot()
    app.bot = delivery_bot
    try:
        asyncio.run(app._run_audience_export(123, 123, "jsonl_gz", "all"))
    finally:
        app.bot = original_bot
    assert len(delivery_bot.sent_paths) == 1
    assert "Общая база" in delivery_bot.captions[0] and "Один файл" in delivery_bot.captions[0]
    assert "Отправлено файлов: <b>1</b>" in delivery_bot.messages[-1]
    assert all(not path.exists() for path in delivery_bot.sent_paths)
    with db.session() as s:
        assert int(s.scalar(select(func.count()).select_from(db.AdminAuditLog).where(
            db.AdminAuditLog.action_key == "audience_exported",
        )) or 0) == 1

    # Cancelled generation must remove partially written files immediately.
    stop = threading.Event()
    original_record = exports._json_record
    original_buffer_limit = exports.JSON_BUFFER_LIMIT
    generated = [0]
    partial_file_seen = [False]
    def cancel_after_ten(*args):
        generated[0] += 1
        if generated[0] == 10:
            partial_file_seen[0] = any(exports.EXPORT_ROOT.glob("audience_export_*/*.gz"))
            stop.set()
        return original_record(*args)
    previous_dirs = set(exports.EXPORT_ROOT.glob("audience_export_*"))
    exports._json_record = cancel_after_ten
    exports.JSON_BUFFER_LIMIT = 128
    try:
        try:
            exports.build_export("jsonl_gz", "all", stop)
        except exports.ExportCancelled:
            pass
        else:
            raise AssertionError("generation ignored cancellation")
    finally:
        exports._json_record = original_record
        exports.JSON_BUFFER_LIMIT = original_buffer_limit
    assert partial_file_seen[0]
    assert set(exports.EXPORT_ROOT.glob("audience_export_*")) == previous_dirs

    # Cancelled Telegram job waits for its worker and releases the job slot.
    original_bot, original_builder = app.bot, app._build_audience_export
    class FakeBot:
        async def send_message(self, *_args, **_kwargs):
            return None
    def wait_for_cancel(_kind, _selection, cancel_event, *, origin):
        while not cancel_event.is_set():
            time.sleep(0.005)
        raise exports.ExportCancelled()
    app.bot = FakeBot()
    app._build_audience_export = wait_for_cancel
    async def cancel_export_job():
        app._AUDIENCE_EXPORT_JOBS.add(987654)
        task = asyncio.create_task(app._run_audience_export(987654, 987654, "jsonl_gz", "all"))
        await asyncio.sleep(0.03)
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        else:
            raise AssertionError("cancelled export task completed normally")
        assert 987654 not in app._AUDIENCE_EXPORT_JOBS
    try:
        asyncio.run(cancel_export_job())
    finally:
        app.bot, app._build_audience_export = original_bot, original_builder

    # A failed collector projection leaves the core request fact untouched.
    source_id, source_created = app._enqueue_lead_ingest_once_sync(
        -100987, "", "", 9999, now, telegram_update_id=54322,
        username="RetryUser", is_premium=False,
    )
    assert source_created
    original_apply = collection._apply_one
    def reject_projection(_session, _row):
        raise RuntimeError("simulated collector failure")
    collection._apply_one = reject_projection
    previous_log_disable = logging.root.manager.disable
    logging.disable(logging.CRITICAL)
    try:
        assert collection.drain_capture_batch(1) == 0
    finally:
        logging.disable(previous_log_disable)
        collection._apply_one = original_apply
    with db.session() as s:
        source = s.get(db.LeadIngestEvent, source_id)
        failed = s.scalar(select(db.AudienceCaptureInbox).where(
            db.AudienceCaptureInbox.user_tg_id == 9999,
        ))
        assert source is not None and source.status == "pending"
        assert failed.status == "pending" and failed.attempts == 1
        assert s.get(db.AudienceAccount, 9999) is None
        failed.next_attempt_at = None
        s.commit()
    assert collection.drain_capture_batch(1) == 1
    with db.session() as s:
        assert s.get(db.AudienceAccount, 9999).username == "retryuser"
        assert s.get(db.LeadIngestEvent, source_id).status == "pending"

    # Two callbacks racing through a slow DB read may start only one export.
    original_owner = app.is_owner
    original_config_reader = app._audience_get_config
    original_job_runner = app._run_audience_export
    app.is_owner = lambda _id: True
    def slow_config():
        time.sleep(0.05)
        return {"mode": "all", "last_active_mode": "all"}
    async def fake_job(user_id, _chat_id, _kind, _selection, _origin):
        try:
            await asyncio.sleep(0.02)
        finally:
            app._AUDIENCE_EXPORT_JOBS.discard(user_id)
    class FakeCallback:
        data = "adm_audience:export:jsonl_gz"
        from_user = SimpleNamespace(id=12345)
        message = SimpleNamespace(chat=SimpleNamespace(id=12345))
        def __init__(self):
            self.answers = []
        async def answer(self, text=None, **_kwargs):
            self.answers.append(text)
    app._audience_get_config = slow_config
    app._run_audience_export = fake_job
    async def race_callbacks():
        first, second = FakeCallback(), FakeCallback()
        await asyncio.gather(app.adm_audience(first), app.adm_audience(second))
        assert sorted([first.answers[0], second.answers[0]]) == sorted([
            "Готовлю выгрузку", "Выгрузка уже готовится",
        ])
        await asyncio.sleep(0.04)
        assert 12345 not in app._AUDIENCE_EXPORT_JOBS
        group = FakeCallback()
        group.message = SimpleNamespace(chat=SimpleNamespace(id=-10012345))
        await app.adm_audience(group)
        assert "личном чате" in group.answers[0]
    try:
        asyncio.run(race_callbacks())
    finally:
        app.is_owner = original_owner
        app._audience_get_config = original_config_reader
        app._run_audience_export = original_job_runner

    # Scope menus reach both formats. New-base exports work before legacy
    # import; a forged old-base callback still cannot export a partial import.
    async def check_scope_callbacks():
        started_jobs = []
        panels = []
        async def scoped_job(user_id, _chat_id, kind, selection, origin):
            started_jobs.append((kind, selection, origin))
            app._AUDIENCE_EXPORT_JOBS.discard(user_id)
        async def capture_panel(_bot, _worker, text, markup, **_kwargs):
            panels.append((text, markup))
        def callback(data):
            result = FakeCallback()
            result.data = data
            result.from_user = SimpleNamespace(id=12345, username="owner", full_name="Owner")
            return result
        with patch.object(app, "is_owner", return_value=True), \
             patch.object(app, "_audience_get_config", return_value={"mode": "premium", "last_active_mode": "premium"}), \
             patch.object(app, "_audience_legacy_import_complete", return_value=False), \
             patch.object(app, "get_or_create_worker", return_value=SimpleNamespace()), \
             patch.object(app, "edit_panel", side_effect=capture_panel), \
             patch.object(app, "_run_audience_export", side_effect=scoped_job):
            await app.adm_audience(callback("adm_audience:export_menu"))
            assert "Новая база" in panels[-1][0] and "Старая база" in panels[-1][0]
            await app.adm_audience(callback("adm_audience:export_menu:new"))
            assert "JSONL.GZ" in panels[-1][0] and "TXT" in panels[-1][0]
            await app.adm_audience(callback("adm_audience:export_menu:old"))
            assert "Выполните сверку" in panels[-1][0]
            for kind, origin in (("jsonl_gz", "new"), ("usernames", "new"), ("jsonl_gz", "all")):
                c = callback(f"adm_audience:export:{kind}:{origin}")
                await app.adm_audience(c)
                assert c.answers == ["Готовлю выгрузку"]
                await asyncio.gather(*tuple(app._AUDIENCE_EXPORT_TASKS))
            assert started_jobs == [("jsonl_gz", "all", "new"), ("usernames", "all", "new"),
                                    ("jsonl_gz", "premium", "all")]
            c = callback("adm_audience:export:jsonl_gz:old")
            await app.adm_audience(c)
            assert c.answers == ["Сначала сверьте старую базу с исходными файлами"]
            assert 12345 not in app._AUDIENCE_EXPORT_JOBS
            with patch.object(app, "_audience_legacy_import_complete", return_value=True):
                for kind in ("jsonl_gz", "usernames"):
                    await app.adm_audience(callback(f"adm_audience:export:{kind}:old"))
                    await asyncio.gather(*tuple(app._AUDIENCE_EXPORT_TASKS))
            assert started_jobs[-2:] == [("jsonl_gz", "all", "old"), ("usernames", "all", "old")]
            with patch.object(app, "is_owner", return_value=False):
                c = callback("adm_audience:export:usernames:old")
                await app.adm_audience(c)
                assert c.answers == ["× Нет доступа"]
    asyncio.run(check_scope_callbacks())

    async def wipe_cancels_export():
        started = asyncio.Event()
        cancelled = asyncio.Event()
        async def pending_export():
            started.set()
            try:
                await asyncio.sleep(3600)
            except asyncio.CancelledError:
                cancelled.set()
                raise
        task = asyncio.create_task(pending_export())
        app._AUDIENCE_EXPORT_TASKS.add(task)
        try:
            await started.wait()
            assert await app._wipe_all_data() is True
            assert cancelled.is_set() and task.done()
        finally:
            app._AUDIENCE_EXPORT_TASKS.discard(task)
    asyncio.run(wipe_cancels_export())
    assert collection.collection_summary()["total"] == 0
    assert collection.collection_summary()["legacy_import_complete"] is False
    assert collection.get_config()["mode"] == "all"
    assert collection.get_config()["last_cleared_at"] is not None
    collection.set_mode("off", SimpleNamespace(id=123, username="owner", full_name="Owner"))
    with db.session() as s:
        assert int(s.scalar(select(func.count()).select_from(db.AdminAuditLog).where(
            db.AdminAuditLog.action_key == "audience_collection_mode_changed",
        )) or 0) == 1
    print("audience collection: OK")
finally:
    db.engine.dispose()
    shutil.rmtree(scratch, ignore_errors=True)
