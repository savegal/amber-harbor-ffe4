"""Disposable acceptance check for the greeting blacklist text list import."""

from __future__ import annotations

import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

from sqlalchemy import func, select


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

SYNTHETIC_ADMINS = (
    (9100001, "Synthetic Admin One", "synth_admin_one"),
    (9100002, "Synthetic Admin Two", ""),
)
SYNTHETIC_ID_TEXT = "\n".join([
    "9100001",
    "9100002 synth_admin_two",
    "9200001",
    "9200002 synth_meta_user",
    "9200003",
])
SYNTHETIC_USERNAME_TEXT = "synth_blocked_name\nsynth_blocked_two"


def main() -> int:
    with TemporaryDirectory(prefix="legacy_greeting_blacklist_") as temp:
        os.environ["DATABASE_URL"] = "sqlite:///" + (Path(temp) / "test.db").as_posix()
        os.environ["APP_ENV"] = "development"
        os.environ.setdefault("BOT_TOKEN", "123456:TESTTOKEN")

        import db
        import greeting_service as greetings
        import legacy_channel_admins as old_admins
        import legacy_greeting_blacklist as old_blacklist

        assert old_blacklist.ID_TEXT == ""
        assert old_blacklist.USERNAME_TEXT == ""
        db.ensure_schema()
        assert old_blacklist.import_once() == (0, 0)

        old_admins.HISTORICAL_ADMINS = SYNTHETIC_ADMINS
        old_blacklist.ID_TEXT = SYNTHETIC_ID_TEXT
        old_blacklist.USERNAME_TEXT = SYNTHETIC_USERNAME_TEXT
        try:
            assert old_admins.import_once() == 2
            with db.session() as s, s.begin():
                s.add(db.GreetingBlacklistId(
                    user_tg_id=9200001, username="old_name", source="username_match",
                ))
                # A confirmed admin without username must keep the permanent rule
                # even if an older database tagged the ID as a username match.
                s.get(db.GreetingBlacklistId, 9100002).source = "username_match"
                s.add_all([
                    db.GreetingEvent(
                        source_key="old-blacklist-id", source_kind="request",
                        channel_id=-1001, user_tg_id=9200001,
                        event_at=old_admins.SNAPSHOT_AT, status="pending",
                    ),
                    db.GreetingEvent(
                        source_key="old-blacklist-name", source_kind="request",
                        channel_id=-1001, user_tg_id=999001, username="SYNTH_BLOCKED_NAME",
                        event_at=old_admins.SNAPSHOT_AT, status="reserved",
                    ),
                ])

            assert old_blacklist.import_once() == (2, 2)
            assert old_blacklist.import_once() == (0, 0)
            with db.session() as s:
                sources = {source: int(count) for source, count in s.execute(select(
                    db.GreetingBlacklistId.source, func.count()
                ).group_by(db.GreetingBlacklistId.source)).all()}
                assert sources == {"channel_admin": 2, "legacy_import": 3}
                assert s.scalar(select(func.count()).select_from(db.GreetingBlacklistUsername)) == 2
                assert s.scalar(select(func.count()).select_from(db.ChannelAdminPerson)) == 2
                assert s.get(db.GreetingBlacklistId, 9200001).source == "legacy_import"
                assert s.get(db.GreetingBlacklistId, 9200002).username == "synth_meta_user"
                assert s.get(db.GreetingBlacklistUsername, "synth_meta_user") is None
                assert s.get(db.GreetingBlacklistId, 9100002).source == "channel_admin"
                assert s.get(db.ChannelAdminPerson, 9100002).username == "synth_admin_two"
                assert s.scalar(select(db.GreetingEvent.status).where(
                    db.GreetingEvent.source_key == "old-blacklist-id")) == "skipped_blacklist"
                assert s.scalar(select(db.GreetingEvent.status).where(
                    db.GreetingEvent.source_key == "old-blacklist-name")) == "skipped_blacklist"
                assert greetings._exclusion_tx(
                    s, db.GreetingEvent(user_tg_id=9200001)
                ) == "skipped_blacklist"
                assert greetings._exclusion_tx(
                    s, db.GreetingEvent(user_tg_id=9100001)
                ) == "skipped_admin"
                assert greetings._exclusion_tx(
                    s, db.GreetingEvent(user_tg_id=999002, username="SYNTH_BLOCKED_NAME")
                ) == "skipped_blacklist"
            assert not greetings.remove_blacklist("id", "9100001")
            assert greetings.remove_blacklist("id", "9200001")
            assert greetings.clear_blacklist() == 4  # 2 remaining IDs + 2 names
            with db.session() as s:
                assert s.scalar(select(func.count()).select_from(db.GreetingBlacklistId)) == 2
                assert s.scalar(select(func.count()).select_from(db.GreetingBlacklistUsername)) == 0
            assert old_blacklist.import_once() == (0, 0)  # intentional clear survives restart
        finally:
            old_admins.HISTORICAL_ADMINS = ()
            old_blacklist.ID_TEXT = ""
            old_blacklist.USERNAME_TEXT = ""
            db.engine.dispose()
    print("PASS: empty default blacklist and synthetic merge checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
