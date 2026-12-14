"""Disposable acceptance check for historical administrator ID import."""

from __future__ import annotations

import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

from sqlalchemy import func, select


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

SYNTHETIC_ADMINS = (
    (9100001, "Synthetic Admin One", ""),
    (9100002, "Synthetic Admin Two", "synth_admin_two"),
    (9100003, "Synthetic Admin Three", ""),
)


def main() -> int:
    with TemporaryDirectory(prefix="legacy_admin_import_") as temp:
        os.environ["DATABASE_URL"] = "sqlite:///" + (Path(temp) / "test.db").as_posix()
        os.environ["APP_ENV"] = "development"
        os.environ.setdefault("BOT_TOKEN", "123456:TESTTOKEN")

        import db
        import channel_admin_service as admins
        import greeting_service as greetings
        import greeting_campaigns as campaigns
        import legacy_channel_admins as legacy
        import audience_collection as audience
        from audience_exports import _account_rows

        assert legacy.HISTORICAL_ADMINS == ()
        db.ensure_schema()
        assert legacy.import_once() == 0

        legacy.HISTORICAL_ADMINS = SYNTHETIC_ADMINS
        try:
            with db.session() as s, s.begin():
                s.add(db.ChannelAdminPerson(
                    user_tg_id=9100001, display_name="Fresh name", username="fresh_name",
                    is_bot=False, confirmed_admin_ever=False,
                    first_seen_at=legacy.SNAPSHOT_AT, last_seen_at=legacy.SNAPSHOT_AT,
                ))
                s.add(db.GreetingBlacklistId(user_tg_id=9100001, source="manual"))
                s.add(db.AudienceAccount(
                    user_tg_id=9100001, username="fresh_name",
                    first_seen_at=legacy.SNAPSHOT_AT, last_seen_at=legacy.SNAPSHOT_AT,
                    request_events=1, join_events=0,
                ))
                s.add(db.GreetingEvent(
                    source_key="legacy-admin-pending", source_kind="request",
                    channel_id=-1001, user_tg_id=9100001,
                    event_at=legacy.SNAPSHOT_AT, status="pending",
                ))

            assert legacy.import_once() == 2
            assert legacy.import_once() == 0
            with db.session() as s:
                assert s.scalar(select(func.count()).select_from(db.ChannelAdminPerson)) == 3
                assert s.scalar(select(func.count()).select_from(db.GreetingBlacklistId)) == 3
                assert s.scalar(select(func.count()).select_from(db.ChannelAdminRole)) == 0
                assert s.scalar(select(func.count()).select_from(db.ChannelAdminChannel)) == 0
                assert s.scalar(select(func.count()).select_from(db.ChannelAdminPerson).where(
                    db.ChannelAdminPerson.username != "")) == 2
                assert s.get(db.ChannelAdminPerson, 9100001).username == "fresh_name"
                assert s.get(db.ChannelAdminPerson, 9100001).display_name == "Fresh name"
                assert s.get(db.ChannelAdminPerson, 9100001).confirmed_admin_ever
                assert s.get(db.GreetingBlacklistId, 9100001).source == "channel_admin"
                assert s.get(db.GreetingBlacklistId, 9100003).source == "channel_admin"
                assert s.get(db.AudienceAccount, 9100001) is None
                assert s.scalar(select(db.GreetingEvent.status).where(
                    db.GreetingEvent.source_key == "legacy-admin-pending")) == "skipped_admin"
                event = db.GreetingEvent(user_tg_id=9100003, username=None)
                assert greetings._exclusion_tx(s, event) == "skipped_admin"
                assert list(_account_rows(s, "all")) == []
            assert not greetings.remove_blacklist("id", "9100003")
            assert greetings.clear_blacklist() == 0
            with db.session() as s, s.begin():
                s.add(db.GreetingContact(
                    user_tg_id=9100003, can_message=True,
                    first_interaction_at=legacy.SNAPSHOT_AT,
                    last_interaction_at=legacy.SNAPSHOT_AT, interaction_count=1,
                ))
            with db.session() as s:
                assert not campaigns._eligible_recipient_tx(s, 9100003)
            # Historical IDs remain excluded, but without channel evidence they
            # must not acquire invented roles in channel-scoped reports.
            assert admins.dashboard()["people"] == 0
            assert admins.people_page(mode="current")["total"] == 0
            assert admins.people_page(mode="former")["total"] == 0

            # Newly discovered admins override old manual rules in the same role
            # transaction, even when they have no username.
            with db.session() as s, s.begin():
                s.add(db.GreetingBlacklistId(user_tg_id=999001, source="manual"))
                s.add(db.AudienceAccount(
                    user_tg_id=999001, first_seen_at=legacy.SNAPSHOT_AT,
                    last_seen_at=legacy.SNAPSHOT_AT, request_events=1, join_events=0,
                ))
            with db.session() as s, s.begin():
                s.add(db.Offer(title="Offer channel", description="", channel_id=-1001, start_at=legacy.SNAPSHOT_AT))
                s.flush()
                admins.note_role_update_tx(
                    s, channel_id=-1001, user_tg_id=999001,
                    is_admin=True, role_name="administrator", is_bot=False,
                    name="New admin", event_at=legacy.SNAPSHOT_AT,
                )
            with db.session() as s, s.begin():
                config = s.get(db.AudienceCollectionConfig, 1)
                if config is None:
                    s.add(db.AudienceCollectionConfig(
                        id=1, mode="all", last_active_mode="all",
                        changed_at=legacy.SNAPSHOT_AT,
                    ))
                else:
                    config.mode = "all"
            with db.session() as s:
                assert s.get(db.GreetingBlacklistId, 999001).source == "channel_admin"
                assert s.get(db.AudienceAccount, 999001) is None
                assert greetings._exclusion_tx(s, db.GreetingEvent(user_tg_id=999001)) == "skipped_admin"
                assert not audience.record_capture_tx(
                    s, event_key="blocked", source_kind="request", channel_id=-1001,
                    user_tg_id=999001, username=None, is_premium=False,
                    event_at=legacy.SNAPSHOT_AT,
                )
                assert not audience.record_capture_tx(
                    s, event_key="legacy-blocked", source_kind="request", channel_id=-1001,
                    user_tg_id=9100003, username=None, is_premium=False,
                    event_at=legacy.SNAPSHOT_AT,
                )
        finally:
            legacy.HISTORICAL_ADMINS = ()
            db.engine.dispose()
    print("PASS: empty default snapshot and synthetic admin import exclusions passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
