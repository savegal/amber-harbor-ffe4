"""Real audience merge, phone panels, refresh deltas and per-file captions.

Disposable SQLite/PostgreSQL only; no polling or Telegram requests.
"""
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import gzip
import html
import json
import os
from pathlib import Path
import re
import socket
import sys
import time
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def _check(url: str, scratch: Path):
    os.environ.update(DATABASE_URL=url, APP_ENV="development", ADMIN_IDS="999", BOT_TOKEN="123456:TESTTOKEN",
                      NOTIFIER_BOT_TOKEN="", LEAD_NOTIFIER_BOT_TOKEN="")
    from dataclasses import replace
    import hub_features
    # Exercise the original feature in this isolated process.
    hub_features.HUB_FEATURES = replace(hub_features.HUB_FEATURES, audience_collection=True)

    import db
    db.ensure_schema()
    import app
    import audience_collection as collection
    import audience_exports as exports
    import audience_ui as ui
    from sqlalchemy import func, select

    exports.EXPORT_ROOT = scratch / "exports"
    now = datetime.now(timezone.utc)
    with db.session() as s:
        for uid, username, premium in ((101, "old_a", True), (102, None, False), (103, "old_c", False)):
            s.add(db.AudienceAccount(user_tg_id=uid, username=username,
                username_event_at=now, username_event_id=0, legacy_imported=True,
                premium_confirmed_at=now if premium else None, first_seen_at=now, last_seen_at=now))
        s.add(db.AudienceLegacyImport(id=1, source_name="old", source_total=3, source_named=2,
                                      source_premium=1, source_premium_known=3, completed_at=now))
        s.commit()
    collection.set_mode("all")
    collection.set_mode("resume")
    before = collection.collection_summary()
    previous_text, previous_markup = ui.render_collection(before)
    assert ui.displayed_snapshot(previous_text) == {"total": 3, "new_total": 0}
    assert ui.displayed_snapshot("Общая база\nЛюдей: —\nНовая база\nСобрано людей: —") == {}

    def capture(key, uid, username, premium, seconds, kind="request"):
        with db.session() as s:
            assert collection.record_capture_tx(s, event_key=key, source_kind=kind, channel_id=-100900001,
                user_tg_id=uid, username=username, is_premium=premium, event_at=now+timedelta(seconds=seconds))
            s.commit()
        assert collection.drain_capture_batch() == 1

    capture("old-new-name", 101, "@NewestOld", None, 1)
    capture("new-201", 201, "Alpha", True, 2)
    capture("new-202", 202, None, False, 3)
    capture("repeat-201", 201, "AlphaNew", True, 4)
    capture("join-201", 201, "AlphaNew", None, 5, "join")
    info = collection.collection_summary()
    assert (info["total"], info["old_total"], info["new_total"], info["new_only"], info["old_new_overlap"]) == (5, 3, 3, 2, 1)
    assert (info["named"], info["old_named"], info["new_named"]) == (3, 2, 2)
    assert (info["premium"], info["old_premium"], info["new_premium"]) == (2, 1, 2)
    assert (info["request_events"], info["request_people"], info["join_events"], info["join_people"]) == (4, 3, 1, 1)
    with db.session() as s:
        assert s.get(db.AudienceAccount, 101).username == "newestold"
        assert s.get(db.AudienceAccount, 101).legacy_imported is True
        assert s.scalar(select(func.count()).select_from(db.AudienceAccount)) == 5

    panels = []
    async def show_panel(_bot, _worker, text, markup, **_kwargs):
        panels.append((text, markup))
        assert len(text.encode("utf-16-le")) // 2 <= 4096
        for row in markup.inline_keyboard:
            assert len(row) <= 2
            for button in row:
                assert len(str(button.callback_data or "").encode()) <= 64
                assert button.model_dump(exclude_none=True).get("style") in {None, "primary", "success", "danger"}
        return 1

    class Callback:
        def __init__(self, text, markup, *, photo=False, data="adm_audience"):
            self.data = data
            self.from_user = SimpleNamespace(id=999, username="owner", full_name="Owner")
            self.message = SimpleNamespace(chat=SimpleNamespace(id=999, type="private"), message_id=1,
                text=None if photo else text, caption=text if photo else None, photo=[object()] if photo else None,
                reply_markup=markup)
            self.answers = []

        async def answer(self, *args, **kwargs):
            self.answers.append((args, kwargs))

    plain = html.unescape(re.sub(r"<[^>]+>", "", previous_text))
    assert ui.displayed_snapshot(plain) == {"total": 3, "new_total": 0}
    with patch.object(app, "edit_panel", show_panel):
        asyncio.run(app.adm_audience(Callback(plain, previous_markup, photo=True)))
        fresh_text, fresh_markup = panels[-1]
        assert "В общей базе: <b>+2</b> человек" in fresh_text
        assert "В новом сборе:" not in fresh_text
        assert ui.displayed_snapshot(fresh_text) == {"total": 5, "new_total": 3}
        asyncio.run(app.adm_audience(Callback(fresh_text, fresh_markup)))
        assert "Число людей не изменилось." in panels[-1][0]
        details = ui.render_details(info)
        asyncio.run(app.adm_audience(Callback(details[0], details[1], data="adm_audience:details")))
        assert "Заявки: <b>4</b>" in panels[-1][0]
        assert "Людей с заявками: <b>3</b>" in panels[-1][0]
        # Going back to the database is navigation, not a fake refresh delta.
        asyncio.run(app.adm_audience(Callback(details[0], details[1])))
        assert "С последнего обновления" not in panels[-1][0]

    # Premium mode still updates an existing old ID, without adding an
    # ineligible person/event or allowing delayed names to overwrite fresh ones.
    collection.set_mode("premium")
    capture("old-filtered-profile", 103, "RenamedC", False, 6)
    capture("old-filtered-late", 103, "StaleC", None, 0)
    capture("old-name-removed", 103, None, None, 7)
    capture("new-filtered", 301, "NotPremium", False, 8)
    with db.session() as s:
        record = s.get(db.AudienceAccount, 103)
        assert record.username is None and record.legacy_imported is True
        assert record.request_events == 0
        assert s.get(db.AudienceAccount, 301) is None
        assert s.scalar(select(func.count()).select_from(db.AudienceAccount)) == 5
    after = collection.collection_summary()
    assert (after["total"], after["new_total"], after["named"], after["old_named"]) == (5, 3, 2, 1)
    assert after["old_premium"] == 1 and after["new_premium"] == 2

    for kind in ("jsonl_gz", "usernames"):
        for origin, expected_ids in (("all", {101, 102, 103, 201, 202}),
                                     ("old", {101, 102, 103}), ("new", {101, 201, 202})):
            for limit in (exports.PART_FILE_LIMIT, 125 if kind == "jsonl_gz" else 15):
                with patch.object(exports, "PART_FILE_LIMIT", limit):
                    bundle = exports.build_export(kind, "all", origin=origin)
                try:
                    assert bundle.accounts == len(expected_ids)
                    assert len(bundle.files) == len(bundle.part_stats)
                    for index, path in enumerate(bundle.files):
                        stats = bundle.part_stats[index]
                        caption = ui.render_export_caption(bundle, index, kind, "all", origin)
                        assert len(caption.encode("utf-16-le")) // 2 <= 1024
                        assert path.stat().st_size <= limit
                        if kind == "jsonl_gz":
                            records = [json.loads(line) for line in gzip.decompress(path.read_bytes()).splitlines()]
                            assert stats == {"accounts": len(records), "usernames": sum(bool(row["username"]) for row in records),
                                             "premium": sum(row["is_premium"] for row in records)}
                            assert f"Уникальных людей: <b>{len(records)}</b>" in caption
                        else:
                            names = path.read_text(encoding="utf-8").strip().split(",")
                            assert stats["accounts"] == stats["usernames"] == len(names)
                            assert f"Уникальных людей с username: <b>{len(names)}</b>" in caption
                    if kind == "jsonl_gz":
                        records = [json.loads(line) for path in bundle.files
                                   for line in gzip.decompress(path.read_bytes()).splitlines()]
                        assert {int(row["telegram_id"]) for row in records} == expected_ids
                        if 101 in expected_ids:
                            assert next(row for row in records if row["telegram_id"] == "101")["username"] == "newestold"
                        if 103 in expected_ids:
                            assert next(row for row in records if row["telegram_id"] == "103")["username"] is None
                    assert sum(part["accounts"] for part in bundle.part_stats) == (
                        bundle.accounts if kind == "jsonl_gz" else bundle.usernames)
                finally:
                    exports.cleanup_bundle(bundle)

    big = {**after, "total": 1_722_647, "named": 1_348_003, "premium": 190_000,
           "old_total": 1_686_172, "old_named": 1_318_921, "old_premium": 183_147,
           "new_total": 47_326, "new_named": 37_936, "new_premium": 9_168,
           "new_only": 36_475, "old_new_overlap": 10_851, "pending": 0, "errors": 0}
    for mode in ("all", "off", "premium"):
        text, markup = ui.render_collection({**big, "mode": mode})
        visible = html.unescape(re.sub(r"<[^>]+>", "", text))
        assert len(visible.splitlines()) <= 29
        assert max(map(len, visible.splitlines())) <= 55
        assert all(len(row) <= 2 for row in markup.inline_keyboard)
    negative, _ = ui.render_collection(after, previous={"total": 10, "new_total": 10})
    assert "В общей базе: <b>−5</b> человек" in negative
    partial, _ = ui.render_collection({**after, "legacy_import_complete": False, "unknown_origin": 3})
    assert "Не было в старой" not in partial and "не сверено" in partial
    assert "Старая база" in partial  # known old rows must not disappear.
    assert "Размечено людей: <b>3</b>" in partial
    # The production panel can contain the full old export before its origin
    # marker exists. Unknown provenance/Premium must not become an empty base.
    unsynced = {**big, "total": 1_822_162, "named": 1_421_937, "premium": 20_397,
                "old_total": 0, "old_named": 0, "old_premium": 0,
                "new_total": 170_245, "new_named": 130_375, "new_premium": 20_397,
                "legacy_import_complete": False, "legacy_source_available": False, "legacy_source_total": None,
                "legacy_source_premium": None, "legacy_source_premium_known": None,
                "unknown_origin": 1_686_196}
    text, _ = ui.render_collection(unsynced, previous={"total": 1_822_144, "new_total": 170_224})
    old_section = text.split("▣ <b>Старая база · прежний бот</b>", 1)[1].split("▣ <b>Новая база", 1)[0]
    assert "<b>0</b>" not in old_section and "ещё не сверено" in old_section
    assert "Telegram Premium: <b>не менее 20\xa0397</b>" in text
    assert "В общей базе: <b>+18</b> человек" in text
    assert "+21" not in text and "В новом сборе:" not in text
    assert ui.displayed_snapshot(text) == {"total": 1_822_162, "new_total": 170_245}
    details, _ = ui.render_details(unsynced)
    assert "Людей: <b>1\xa0651\xa0917</b>" in details
    assert "не размер старой базы" in details
    # A fully reconciled empty old cohort really can be displayed as zero.
    empty_old, _ = ui.render_collection({**after, "old_total": 0, "old_named": 0,
                                        "old_premium": 0})
    assert "Старая база · прежний бот</b>\nВсего людей: <b>0</b>" in empty_old
    print(f"OK: unique-ID username merges/Premium filter/phone panels/refresh/part captions/all-old-new exports; {db.engine.dialect.name}; no Telegram")


def check(url: str, scratch: Path):
    try:
        _check(url, scratch)
    finally:
        db = sys.modules.get("db")
        if db is not None:
            db.engine.dispose()
            asyncio.run(db.async_engine.dispose())


def main():
    with TemporaryDirectory(prefix="audience_mobile_") as directory:
        scratch = Path(directory)
        if "--postgres" not in sys.argv:
            check("sqlite:///" + (scratch / "check.db").as_posix(), scratch)
            return
        from benchmark_channel_admins import run_pg
        pg = Path("C:/Program Files/PostgreSQL/16/bin")
        data = scratch / "pgdata"
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        run_pg(pg/"initdb.exe", "-D", str(data), "-U", "bench", "-A", "trust", "--no-locale", "-E", "UTF8")
        run_pg(pg/"pg_ctl.exe", "-D", str(data), "-l", str(scratch/"pg.log"), "-o", f"-h 127.0.0.1 -p {port}", "-w", "start")
        try:
            check(f"postgresql+psycopg://bench@127.0.0.1:{port}/postgres", scratch)
        finally:
            run_pg(pg/"pg_ctl.exe", "-D", str(data), "-m", "fast", "-w", "stop")
            if os.name == "nt":
                # The Windows log collector can hold pg.log briefly after
                # pg_ctl reports shutdown. Let it close before temp cleanup.
                time.sleep(0.5)


if __name__ == "__main__":
    main()
