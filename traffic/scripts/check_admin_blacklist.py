"""Check automatic exact-ID admin exclusions on disposable databases only."""
from __future__ import annotations

import logging
import os
from pathlib import Path
import socket
import sys
from tempfile import TemporaryDirectory
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def check(url: str) -> None:
    os.environ.update(DATABASE_URL=url, APP_ENV="development",
                      BOT_TOKEN="123456:TESTTOKEN", ADMIN_IDS="999")
    import db
    import channel_admin_service as admins
    import greeting_service as greetings
    import greeting_campaigns as campaigns
    import group_guard
    import membership_service as membership
    from sqlalchemy import delete, select, func

    db.ensure_schema()
    now = datetime.now(timezone.utc)
    channel, team_group = -100700001, -100700002
    with db.session() as s, s.begin():
        s.add(db.TeamGroupConfig(id=1, chat_id=team_group, enabled=True, updated_at=now))
        s.add(db.Offer(title="Остановленный проект", description="", channel_id=channel,
                       price_uah=0, is_open=False, start_at=now - timedelta(days=1),
                       stop_at=now - timedelta(hours=1)))
        for user_id in (101, 102, 103, 104):
            s.add(db.AudienceAccount(user_tg_id=user_id, username=f"user{user_id}",
                                    first_seen_at=now, last_seen_at=now))
            s.add(db.GreetingContact(user_tg_id=user_id, username=f"user{user_id}",
                                    first_interaction_at=now, last_interaction_at=now,
                                    interaction_count=1, can_message=True))
    admins.set_analytics_enabled(False)

    # Both creators and administrators, with or without usernames, enter by ID.
    admins.scan_result(channel, [
        {"id": 101, "username": "admin101", "name": "Создатель", "role": "creator"},
        {"id": 102, "name": "Без username", "role": "administrator"},
        {"id": 150, "username": "helper_bot", "is_bot": True, "role": "administrator"},
    ])
    with db.session() as s:
        for user_id in (101, 102, 150):
            assert s.get(db.GreetingBlacklistId, user_id).source == "channel_admin"
        assert s.get(db.GreetingBlacklistId, 101).username == "admin101"
        assert s.get(db.GreetingBlacklistId, 102).username is None
        assert s.get(db.AudienceAccount, 101) is None
        assert s.get(db.AudienceAccount, 102) is None
        assert not campaigns._eligible_recipient_tx(s, 101)
    # Restart refresh bypasses the normal throttle for a recently scanned channel.
    assert admins.request_all_scans() == 0
    assert admins.request_all_scans(force=True) == 1
    assert channel in admins.due_channels()

    # A new promotion is protected before background membership projection.
    def accept(update_id: int, user_id: int, *, old: str = "member", new: str = "administrator",
               at: datetime = now, chat_id: int = channel):
        return membership.accept_membership_event(
            db.session, bot_id=123456, update_id=update_id, channel_id=chat_id,
            affected_user_tg_id=user_id, affected_username=f"new{user_id}",
            affected_display_name=f"Админ {user_id}", affected_is_bot=False,
            actor_tg_id=999, old_status=old, new_status=new, event_at=at,
        )

    accepted = accept(1, 103)
    with db.session() as s:
        assert s.get(db.MembershipEvent, accepted["event_id"]).processed_at is None
        assert s.get(db.GreetingBlacklistId, 103).source == "channel_admin"
        assert s.get(db.AudienceAccount, 103) is None
        assert greetings._exclusion_tx(s, SimpleNamespace(user_tg_id=103, username="changed")) == "skipped_admin"
    assert accept(1, 103)["duplicate"]
    assert group_guard._decision(team_group, 103, "changed", "new-admin-request")[1] == "id"

    # An optional statistics failure must not undo blacklist protection.
    previous_disable = logging.root.manager.disable
    logging.disable(logging.CRITICAL)
    try:
        with patch.object(membership, "note_role_update_tx", side_effect=RuntimeError("optional report failed")):
            accepted = accept(2, 104)
    finally:
        logging.disable(previous_disable)
    with db.session() as s:
        assert s.get(db.GreetingBlacklistId, 104).source == "channel_admin"
        assert s.get(db.AudienceAccount, 104) is None

    # A blacklist write failure must roll back the inbox, allowing a safe retry.
    with patch.object(membership, "confirm_admin_tx", side_effect=RuntimeError("blacklist unavailable")):
        try:
            accept(3, 105)
        except RuntimeError:
            pass
        else:
            raise AssertionError("The admin update was acknowledged without blacklist protection")
    with db.session() as s:
        assert s.scalar(select(func.count()).select_from(db.MembershipEvent).where(
            db.MembershipEvent.update_id == 3)) == 0
    accept(3, 105)
    with db.session() as s:
        assert s.get(db.GreetingBlacklistId, 105).source == "channel_admin"

    # Greeting setup used to remember roles without adding blacklist IDs.
    greetings.remember_admins(channel, [106, 107])
    greetings.remember_admins(channel, [107])
    with db.session() as s:
        for user_id in (106, 107):
            assert s.get(db.GreetingBlacklistId, user_id).source == "channel_admin"
        assert not s.get(db.GreetingObservedAdmin, (channel, 106)).is_admin
    assert not greetings.remove_blacklist("id", "106")

    # Team-group roles and ordinary members are never channel-admin evidence.
    greetings.remember_admins(team_group, [201])
    accept(4, 202, chat_id=team_group)
    accept(5, 203, old="left", new="member")
    with db.session() as s:
        for user_id in (201, 202, 203):
            assert s.get(db.GreetingBlacklistId, user_id) is None
        assert s.get(db.GreetingObservedAdmin, (team_group, 201)) is None
    assert group_guard._decision(team_group, 999, "owner", "owner-request")[1] == "owner"

    # Demotion and a stale scan preserve permanent exclusion and newer roles.
    later = now + timedelta(minutes=1)
    accept(6, 103, old="administrator", new="member", at=later)
    with db.session() as s, s.begin():
        s.execute(delete(db.GreetingBlacklistId).where(db.GreetingBlacklistId.user_tg_id == 103))
    admins.scan_result(channel, [{"id": 103, "role": "administrator"}], scan_started_at=now)
    with db.session() as s:
        assert not s.get(db.ChannelAdminRole, (channel, 103)).is_current
        assert s.get(db.GreetingBlacklistId, 103).source == "channel_admin"
    admins.scan_result(channel, None, error="Telegram temporarily unavailable")
    with db.session() as s:
        assert s.get(db.GreetingBlacklistId, 103) is not None
    # The old status proves a former administrator even if this is their first event.
    accept(7, 108, old="administrator", new="member")
    with db.session() as s:
        assert s.get(db.GreetingBlacklistId, 108).source == "channel_admin"

    # Repair old databases from confirmed people, roles, and greeting observations.
    with db.session() as s, s.begin():
        s.add(db.ChannelAdminPerson(user_tg_id=301, username="old301", display_name="Старый",
                                   confirmed_admin_ever=True, first_seen_at=now, last_seen_at=now))
        s.add(db.GreetingBlacklistId(user_tg_id=301, source="manual"))
        s.add(db.GreetingObservedAdmin(channel_id=channel, user_tg_id=302, is_admin=True, observed_at=now))
        s.add(db.ChannelAdminRole(channel_id=channel, user_tg_id=303, role="administrator",
                                 is_current=False, first_seen_at=now, last_seen_at=now, removed_at=now))
        s.add(db.GreetingObservedAdmin(channel_id=team_group, user_tg_id=304, is_admin=True, observed_at=now))
        s.add(db.ChannelAdminRole(channel_id=team_group, user_tg_id=305, role="administrator",
                                 is_current=True, first_seen_at=now, last_seen_at=now))
    assert admins.restore_admin_blacklist() == 3
    assert admins.restore_admin_blacklist() == 0
    with db.session() as s:
        for user_id in (301, 302, 303):
            assert s.get(db.GreetingBlacklistId, user_id).source == "channel_admin"
        for user_id in (304, 305):
            assert s.get(db.GreetingBlacklistId, user_id) is None

    # Manual deletion and clear repair old unprotected rows before deleting.
    with db.session() as s, s.begin():
        s.get(db.GreetingBlacklistId, 301).source = "manual"
        s.get(db.GreetingBlacklistId, 302).source = "username_match"
    assert not greetings.remove_blacklist("id", "301")
    greetings.add_blacklist([901], ["manualname"], 999)
    with db.session() as s, s.begin():
        rule = s.get(db.GreetingBlacklistId, 303)
        rule.source, rule.username = "username_match", "manualname"
    assert greetings.remove_blacklist("username", "manualname")
    with db.session() as s:
        assert s.get(db.GreetingBlacklistId, 303).source == "channel_admin"
    greetings.add_blacklist([], ["manualname"], 999)
    assert greetings.clear_blacklist() == 2
    with db.session() as s:
        for user_id in (101, 102, 103, 104, 105, 106, 107, 108, 150, 301, 302, 303):
            assert s.get(db.GreetingBlacklistId, user_id).source == "channel_admin"
        assert s.get(db.GreetingBlacklistId, 901) is None

    # An explicit owner removal persists by ID, including after username
    # changes, a new role observation, bulk repair and a fresh session.
    assert not greetings.remove_blacklist("id", "101", actor_id=123)
    assert greetings.remove_blacklist("id", "101", actor_id=999)
    assert not greetings.remove_blacklist("id", "101", actor_id=999)
    admins.restore_admin_blacklist()
    admins.scan_result(channel, [{"id": 101, "username": "renamed_admin", "role": "administrator"}])
    greetings.remember_admins(channel, [101, 102])
    greetings.clear_blacklist()
    with db.session() as s:
        assert s.get(db.GreetingBlacklistId, 101) is None
        assert s.get(db.GreetingAdminBlacklistExemption, 101).added_by == 999
        assert s.get(db.ChannelAdminPerson, 101).confirmed_admin_ever
        assert s.get(db.GreetingBlacklistId, 102).source == "channel_admin"

    # Explicitly adding the ID back revokes the exception and restores the
    # default automatic rule. A non-owner cannot revoke an owner exception.
    try:
        greetings.add_blacklist([101], [], 123)
    except ValueError:
        pass
    else:
        raise AssertionError("A non-owner revoked the owner exception")
    assert greetings.add_blacklist([101], [], 999)[0] == 1
    admins.restore_admin_blacklist()
    with db.session() as s:
        assert s.get(db.GreetingAdminBlacklistExemption, 101) is None
        assert s.get(db.GreetingBlacklistId, 101).source == "channel_admin"

    # Both the owner ID and the deleted account ID may exceed int32.
    with patch.object(greetings.CFG, "ADMIN_IDS", [7322846895]):
        with db.session() as s, s.begin():
            admins.confirm_admin_tx(s, 8925268999, username="big_admin")
        assert greetings.remove_blacklist("id", "8925268999", actor_id=7322846895)
        admins.restore_admin_blacklist()
        with db.session() as s:
            assert s.get(db.GreetingBlacklistId, 8925268999) is None
            assert s.get(db.GreetingAdminBlacklistExemption, 8925268999).added_by == 7322846895

    # Older automatic rows can have no person evidence until the next scan.
    with db.session() as s, s.begin():
        s.add(db.GreetingBlacklistId(user_tg_id=902, source="channel_admin"))
    assert greetings.remove_blacklist("id", "902", actor_id=999)
    with db.session() as s, s.begin():
        admins.confirm_admin_tx(s, 902)
    with db.session() as s:
        assert s.get(db.GreetingBlacklistId, 902) is None

    if db.engine.dialect.name == "postgresql":
        from concurrent.futures import ThreadPoolExecutor
        import threading

        removed, scan_started, release = threading.Event(), threading.Event(), threading.Event()

        def remove_transaction():
            with db.session() as s, s.begin():
                s.scalar(select(db.ChannelAdminPerson.user_tg_id).where(
                    db.ChannelAdminPerson.user_tg_id == 101).with_for_update())
                s.add(db.GreetingAdminBlacklistExemption(user_tg_id=101, added_by=999))
                s.execute(delete(db.GreetingBlacklistId).where(db.GreetingBlacklistId.user_tg_id == 101))
                s.flush()
                removed.set()
                assert release.wait(5), "Owner transaction was not released"

        def concurrent_scan():
            assert removed.wait(5)
            scan_started.set()
            with db.session() as s, s.begin():
                admins.confirm_admin_tx(s, 101)

        with ThreadPoolExecutor(max_workers=2) as pool:
            deleting = pool.submit(remove_transaction)
            scanning = pool.submit(concurrent_scan)
            try:
                assert scan_started.wait(5), "Concurrent scan did not start"
            finally:
                release.set()
            deleting.result(timeout=10)
            scanning.result(timeout=10)
        with db.session() as s:
            assert s.get(db.GreetingBlacklistId, 101) is None
            assert s.get(db.GreetingAdminBlacklistExemption, 101) is not None
    db.engine.dispose()
    print(f"OK: automatic admin blacklist, immediate updates, recovery, cleanup and group separation; {url.split(':', 1)[0]}; no Telegram calls")


def main() -> None:
    with TemporaryDirectory(prefix="admin_blacklist_", ignore_cleanup_errors=True) as tmp:
        if "--postgres" not in sys.argv:
            check("sqlite:///" + (Path(tmp) / "check.db").as_posix())
            return
        from benchmark_channel_admins import run_pg
        pg = Path("C:/Program Files/PostgreSQL/16/bin")
        data = Path(tmp) / "pgdata"
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        run_pg(pg / "initdb.exe", "-D", str(data), "-U", "bench", "-A", "trust", "--no-locale", "-E", "UTF8")
        run_pg(pg / "pg_ctl.exe", "-D", str(data), "-l", str(Path(tmp) / "pg.log"),
               "-o", f"-h 127.0.0.1 -p {port}", "-w", "start")
        try:
            check(f"postgresql+psycopg://bench@127.0.0.1:{port}/postgres")
        finally:
            run_pg(pg / "pg_ctl.exe", "-D", str(data), "-m", "fast", "-w", "stop")


if __name__ == "__main__":
    main()
