"""Administrator ID exports share the channel list's team-group exclusions."""
from __future__ import annotations

import os
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
scratch = tempfile.TemporaryDirectory(prefix="statbot_admin_export_scope_")
os.environ["DATABASE_URL"] = (os.environ.get("CHANNEL_ADMIN_TEST_DATABASE_URL") or
    "sqlite:///" + (Path(scratch.name) / "check.db").as_posix())
os.environ["APP_ENV"] = "development"
os.environ["BOT_TOKEN"] = "123456:TESTTOKEN"

import channel_admin_service as service  # noqa: E402
import channel_admin_ui as ui  # noqa: E402
import db  # noqa: E402

CHANNEL, TEAM, OLD_TEAM = -100810001, -100810002, -100810003
at = datetime.now(timezone.utc)

try:
    db.ensure_schema()
    with db.session() as s, s.begin():
        s.add(db.TeamGroupConfig(id=1, chat_id=TEAM, title="Team",
            enabled=True, updated_at=at, updated_by=1))
        s.add(db.TeamGroupKnownChat(chat_id=OLD_TEAM, added_at=at))
        s.add(db.Offer(title="Offer channel", description="", channel_id=CHANNEL, start_at=at))
        for user_id in range(880001, 880009):
            s.add(db.ChannelAdminPerson(user_tg_id=user_id,
                display_name=str(user_id), is_bot=user_id == 880006,
                confirmed_admin_ever=user_id != 880007,
                first_seen_at=at, last_seen_at=at))
        for user_id, channel_id, current in (
            (880001, CHANNEL, True), (880002, CHANNEL, False),
            (880003, TEAM, True), (880004, OLD_TEAM, False),
            (880005, CHANNEL, True), (880005, TEAM, True),
            (880006, CHANNEL, True),
        ):
            s.add(db.ChannelAdminRole(channel_id=channel_id, user_tg_id=user_id,
                role="administrator", is_current=current,
                first_seen_at=at, last_seen_at=at,
                removed_at=None if current else at))
    expected = {880001, 880002, 880005}
    assert {row["id"] for row in service.people_page(size=20)["rows"]} == expected
    assert service.dashboard()["people"] == len(expected)
    folder = Path(scratch.name) / "exports"
    folder.mkdir()
    files, count = ui._write_export(folder, "ids", None)
    exported = {int(line) for path in files
                for line in path.read_text(encoding="utf-8-sig").splitlines()}
    assert exported == expected, exported
    assert count == len(expected)
    print("Channel administrator ID export scope: OK", flush=True)
finally:
    db.engine.dispose()
    scratch.cleanup()
