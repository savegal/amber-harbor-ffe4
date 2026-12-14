"""Check that the second ID list upgrades an already imported blacklist."""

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
    "9200001",
    "9200002",
])
SYNTHETIC_USERNAME_TEXT = "synth_blocked_name"
SYNTHETIC_ADDITIONAL_ID_TEXT = "\n".join(
    ["9100001", "9200001"] + [str(9300000 + i) for i in range(605)]
)


def main() -> int:
    with TemporaryDirectory(prefix="additional_greeting_blacklist_") as temp:
        os.environ["DATABASE_URL"] = "sqlite:///" + (Path(temp) / "test.db").as_posix()
        os.environ["APP_ENV"] = "development"
        os.environ.setdefault("BOT_TOKEN", "123456:TESTTOKEN")

        import db
        import greeting_service as greetings
        import legacy_channel_admins as old_admins
        import legacy_greeting_blacklist as old_blacklist

        assert old_blacklist.ADDITIONAL_ID_TEXT == ""
        db.ensure_schema()
        assert old_blacklist.import_additional_ids_once() == 0

        old_admins.HISTORICAL_ADMINS = SYNTHETIC_ADMINS
        old_blacklist.ID_TEXT = SYNTHETIC_ID_TEXT
        old_blacklist.USERNAME_TEXT = SYNTHETIC_USERNAME_TEXT
        old_blacklist.ADDITIONAL_ID_TEXT = SYNTHETIC_ADDITIONAL_ID_TEXT
        try:
            assert old_admins.import_once() == 2
            assert old_blacklist.import_once() == (2, 1)
            with db.session() as s, s.begin():
                s.add(db.GreetingEvent(
                    source_key="additional-id-pending", source_kind="request",
                    channel_id=-1001, user_tg_id=9300010,
                    event_at=old_admins.SNAPSHOT_AT, status="pending",
                ))

            assert old_blacklist.import_additional_ids_once() == 605
            assert old_blacklist.import_additional_ids_once() == 0
            with db.session() as s:
                sources = {source: int(count) for source, count in s.execute(select(
                    db.GreetingBlacklistId.source, func.count()
                ).group_by(db.GreetingBlacklistId.source)).all()}
                assert sources == {"channel_admin": 2, "legacy_import": 607}
                assert s.scalar(select(func.count()).select_from(db.GreetingBlacklistUsername)) == 1
                assert s.scalar(select(func.count()).select_from(db.ChannelAdminPerson)) == 2
                assert s.get(db.ChannelAdminPerson, 9300010) is None
                assert s.get(db.GreetingBlacklistId, 9300010).source == "legacy_import"
                assert s.scalar(select(db.GreetingEvent.status).where(
                    db.GreetingEvent.source_key == "additional-id-pending")) == "skipped_blacklist"
                assert greetings._exclusion_tx(
                    s, db.GreetingEvent(user_tg_id=9300010)
                ) == "skipped_blacklist"
                assert greetings._exclusion_tx(
                    s, db.GreetingEvent(user_tg_id=9100001)
                ) == "skipped_admin"
            assert not greetings.remove_blacklist("id", "9100001")
            assert greetings.remove_blacklist("id", "9300010")
            assert greetings.clear_blacklist() == 607  # 606 IDs + 1 username
            with db.session() as s:
                assert s.scalar(select(func.count()).select_from(db.GreetingBlacklistId)) == 2
            assert old_blacklist.import_additional_ids_once() == 0
        finally:
            old_admins.HISTORICAL_ADMINS = ()
            old_blacklist.ID_TEXT = ""
            old_blacklist.USERNAME_TEXT = ""
            old_blacklist.ADDITIONAL_ID_TEXT = ""
            db.engine.dispose()
    print("PASS: empty default additional list and synthetic batch merge passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
