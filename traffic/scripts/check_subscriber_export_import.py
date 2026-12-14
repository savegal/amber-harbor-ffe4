"""Check legacy Premium repair, username precedence and import reruns.

Set AUDIENCE_TEST_DATABASE_URL to a disposable PostgreSQL database to exercise
the real importer. The default disposable SQLite run checks parsing/migration
and username updates without touching a working database or Telegram.
"""

from __future__ import annotations

import gzip
import io
import json
import os
import sys
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from sqlalchemy import BigInteger, Column, DateTime, Integer, MetaData, String, Table, inspect

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def write_records(path: Path, records: list[dict]) -> None:
    with gzip.open(path, "wt", encoding="utf-8") as target:
        for record in records:
            target.write(json.dumps(record) + "\n")


def main() -> None:
    with TemporaryDirectory(prefix="subscriber_import_check_") as directory:
        scratch = Path(directory)
        os.environ["DATABASE_URL"] = os.environ.get("AUDIENCE_TEST_DATABASE_URL") or (
            "sqlite:///" + (scratch / "check.db").as_posix()
        )
        os.environ["APP_ENV"] = "development"
        os.environ["BOT_TOKEN"] = "123456:TESTTOKEN"
        import db
        import audience_collection as collection
        import audience_exports as exports
        from scripts import import_subscriber_export as importer

        try:
            now = datetime.now(timezone.utc)
            prefix = "join_accounts_all_jsonl_gz_20260927_200409_importcheck"
            source_dir = scratch / "source"
            source_dir.mkdir()
            records = [
                {"telegram_id": str(user_id), "username": username, "is_premium": premium}
                for user_id, username, premium in (
                    (100, "@LegacyMissing", True), (200, "OlderName", True),
                    (300, "OldRemoved", False), (400, None, True),
                    (500, "OldKnown", True), (700, "Admin", True),
                )
            ]
            first = source_dir / f"{prefix}_part001_json.gz"
            second = source_dir / f"{prefix}_part002_json.gz"
            write_records(first, records[:3])
            write_records(second, records[3:])
            paths = importer.export_files(source_dir, prefix)
            parsed = list(importer.read_accounts(paths))
            assert parsed == [(100, "legacymissing", True), (200, "oldername", True),
                              (300, "oldremoved", False), (400, None, True),
                              (500, "oldknown", True), (700, "admin", True)]
            malformed = scratch / "bad.gz"
            for bad_flag in ("false", "true", 0, 1, [], {}):
                write_records(malformed, [{"telegram_id": "1", "username": None, "is_premium": bad_flag}])
                try:
                    list(importer.read_accounts([malformed]))
                except ValueError:
                    pass
                else:
                    raise AssertionError("Invalid Premium value was accepted")
            write_records(malformed, [{"telegram_id": "1", "username": "@Unknown"}])
            assert list(importer.read_accounts([malformed])) == [(1, "unknown", None)]

            # Start with the real old table layout. The schema upgrade must
            # keep its row and distinguish not-yet-checked Premium from zero.
            old_import = Table(
                "audience_legacy_import", MetaData(),
                Column("id", Integer, primary_key=True),
                Column("source_name", String(180), nullable=False),
                Column("source_total", BigInteger, nullable=False),
                Column("source_named", BigInteger, nullable=False),
                Column("completed_at", DateTime(timezone=True), nullable=False),
            )
            old_import.create(db.engine)
            with db.engine.begin() as connection:
                connection.execute(old_import.insert().values(
                    id=1, source_name=prefix, source_total=6, source_named=5, completed_at=now,
                ))
            db.ensure_schema()
            assert {"source_premium", "source_premium_known"} <= {
                column["name"] for column in inspect(db.engine).get_columns("audience_legacy_import")
            }
            with db.session() as s:
                marker = s.get(db.AudienceLegacyImport, 1)
                assert marker.source_premium is None and marker.source_named == 5

            def account(user_id, username, event_id=0, requests=0, premium_at=None, legacy=None):
                return db.AudienceAccount(
                    user_tg_id=user_id, username=username, username_event_id=event_id,
                    username_event_at=now + timedelta(days=1) if event_id == 0 else now,
                    first_seen_at=now - timedelta(days=3), last_seen_at=now,
                    request_events=requests, join_events=0, legacy_imported=legacy,
                    premium_confirmed_at=premium_at,
                )

            if db.engine.dialect.name == "postgresql":
                with db.session() as s, s.begin():
                    s.add_all([
                        account(100, None), account(200, "freshname", 42, 3),
                        account(300, None, 43, 1, now - timedelta(days=1)),
                        account(500, "oldknown", legacy=True), account(900, "newonly", 44, 1),
                    ])
                    s.add(db.ChannelAdminPerson(
                        user_tg_id=700, display_name="Admin", username="admin", is_bot=False,
                        confirmed_admin_ever=True, first_seen_at=now, last_seen_at=now,
                    ))

                # The old import predates origin/Premium columns. Existing
                # NULL-origin IDs must stay visible in the union and must not
                # be shown as a verified zero-size legacy database.
                import audience_ui
                before_repair = collection.collection_summary()
                before_text, _ = audience_ui.render_collection(before_repair)
                assert before_repair["unknown_origin"] == 4
                assert before_repair["legacy_source_available"] is True
                assert before_repair["legacy_import_complete"] is False
                assert collection.legacy_import_complete() is False
                assert "Размечено людей: <b>1</b>" in before_text
                assert "Telegram Premium: <b>не менее 1</b>" in before_text

                def run_import() -> str:
                    args = ["import_subscriber_export.py", "--source-dir", str(source_dir),
                            "--export-prefix", prefix, "--expected-total", "6", "--batch-size", "100"]
                    output = io.StringIO()
                    with patch.object(sys, "argv", args), redirect_stdout(output):
                        assert importer.main() == 0
                    return output.getvalue()

                # A second importer must fail before changing accounts, rather
                # than interleaving two source sets. Use two real DB sessions.
                with importer._import_lock(db.engine):
                    try:
                        run_import()
                    except RuntimeError as exc:
                        assert "уже выполняется" in str(exc)
                    else:
                        raise AssertionError("Concurrent import was permitted")
                assert collection.collection_summary()["total"] == before_repair["total"]

                # Replace the user's original archive after the validation
                # pass, with the same row/username/Premium totals but other ID
                # and username values. The import must keep its validated copy.
                original_reader = importer.read_accounts
                read_calls = 0
                def replace_original(paths):
                    nonlocal read_calls
                    assert all(path.parent != source_dir for path in paths)
                    yield from original_reader(paths)
                    read_calls += 1
                    if read_calls == 1:
                        write_records(first, [
                            {**records[0], "telegram_id": "101", "username": "WrongSource"},
                            *records[1:3],
                        ])
                try:
                    with patch.object(importer, "read_accounts", side_effect=replace_original):
                        output = run_import()
                    assert read_calls == 2
                    assert "IMPORT_OK" in output
                    with db.session() as s:
                        assert s.get(db.AudienceAccount, 101) is None
                        assert s.get(db.AudienceAccount, 100).username == "legacymissing"
                finally:
                    write_records(first, records[:3])

                for _ in range(2):
                    output = run_import()
                    assert "premium=5 premium_unknown=0" in output and "excluded_admin=1" in output
                    with db.session() as s:
                        assert s.get(db.AudienceAccount, 100).username == "legacymissing"
                        assert s.get(db.AudienceAccount, 200).username == "freshname"
                        assert s.get(db.AudienceAccount, 200).request_events == 3
                        assert s.get(db.AudienceAccount, 200).username_event_id == 42
                        assert s.get(db.AudienceAccount, 300).username is None
                        assert s.get(db.AudienceAccount, 300).premium_confirmed_at is not None
                        assert s.get(db.AudienceAccount, 400).username_event_at is None
                        assert s.get(db.AudienceAccount, 500).premium_confirmed_at is not None
                        assert s.get(db.AudienceAccount, 700) is None
                        assert s.get(db.AudienceAccount, 900).legacy_imported is False
                    summary = collection.collection_summary()
                    assert (summary["total"], summary["named"], summary["premium"]) == (6, 4, 5)
                    assert (summary["old_total"], summary["new_total"], summary["old_new_overlap"],
                            summary["new_only"], summary["unknown_origin"]) == (5, 3, 2, 1, 0)
                    assert (summary["legacy_source_premium"], summary["legacy_source_premium_known"]) == (5, 6)
                    assert summary["legacy_import_complete"] is True
                    assert collection.legacy_import_complete() is True
                    repaired_text, _ = audience_ui.render_collection(summary)
                    assert "не менее" not in repaired_text and "Размечено людей" not in repaired_text
                exports.EXPORT_ROOT = scratch / "exports"
                bundle = exports.build_export("jsonl_gz", "premium", origin="old")
                try:
                    data = [json.loads(line) for path in bundle.files
                            for line in gzip.decompress(path.read_bytes()).splitlines()]
                    assert {row["telegram_id"] for row in data} == {"100", "200", "300", "400", "500"}
                    assert all(row["is_premium"] for row in data)
                    assert next(row for row in data if row["telegram_id"] == "200")["username"] == "freshname"
                finally:
                    exports.cleanup_bundle(bundle)
                import app
                text, _markup = app._audience_admin_view(summary)
                assert "ещё не восстановлен" not in text and "пока неизвестно" not in text
                old_section = text.split("▣ <b>Старая база · прежний бот</b>", 1)[1].split("▣ <b>Новая база · этот бот</b>", 1)[0]
                new_section = text.split("▣ <b>Новая база · этот бот</b>", 1)[1]
                assert "С username: <b>3</b>" in old_section and "Telegram Premium: <b>5</b>" in old_section
                assert "С username: <b>2</b>" in new_section and "Telegram Premium: <b>2</b>" in new_section

            # A username may appear later; an old imported timestamp and late
            # delivery may never erase the most recent live observation.
            with db.session() as s, s.begin():
                s.add(account(888, "oldimport", legacy=True))
            def observe(key, username, when):
                with db.session() as s, s.begin():
                    row = db.AudienceCaptureInbox(
                        event_key=key, source_kind="request", channel_id=-100987,
                        user_tg_id=888, username=username, is_premium=None,
                        event_at=when, received_at=now, capture_mode="all", status="pending",
                    )
                    s.add(row)
                    s.flush()
                    collection._apply_one(s, row)
            observe("first-without-name", None, now - timedelta(days=1))
            with db.session() as s:
                assert s.get(db.AudienceAccount, 888).username is None
            observe("name-appeared", "available_name", now)
            observe("late-without-name", None, now - timedelta(hours=1))
            with db.session() as s:
                assert s.get(db.AudienceAccount, 888).username == "available_name"
                assert s.get(db.AudienceAccount, 888).request_events == 3
            print(f"subscriber import/username checks: OK ({db.engine.dialect.name})")
        finally:
            db.engine.dispose()


if __name__ == "__main__":
    main()
