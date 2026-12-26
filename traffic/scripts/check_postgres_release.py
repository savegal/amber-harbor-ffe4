"""Real PostgreSQL schema and concurrent finance checks in a disposable database.

Set RELEASE_POSTGRES_ADMIN_URL to a test server whose role can CREATE DATABASE.
Only a fresh database with a random adminbot_release_ name is created/dropped.
"""
from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import sys
import subprocess
from tempfile import TemporaryDirectory
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def main() -> int:
    admin_url = os.environ.get("RELEASE_POSTGRES_ADMIN_URL", "")
    if not admin_url:
        print("SKIP: RELEASE_POSTGRES_ADMIN_URL is required for real PostgreSQL checks")
        return 0
    import psycopg
    from psycopg import sql
    from sqlalchemy import event, inspect, select, text
    from sqlalchemy.engine import make_url

    parsed = make_url(admin_url)
    if parsed.get_backend_name() != "postgresql":
        raise ValueError("A PostgreSQL test server is required")
    name = "adminbot_release_" + uuid4().hex[:16]
    target = parsed.set(database=name, drivername="postgresql+psycopg")
    os.environ.update({
        "DATABASE_URL": target.render_as_string(hide_password=False),
        "APP_ENV": "production", "ALLOW_SQLITE_IN_PRODUCTION": "false",
        "BOT_TOKEN": "123456789:" + "A" * 35, "ADMIN_IDS": "999",
        "NOTIFIER_BOT_TOKEN": "", "LEAD_NOTIFIER_BOT_TOKEN": "",
    })
    admin_dsn = parsed.set(drivername="postgresql").render_as_string(hide_password=False)
    with psycopg.connect(admin_dsn, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {} TEMPLATE template0 ENCODING 'UTF8'").format(sql.Identifier(name)))
    db = None
    try:
        import db
        import membership_service as membership
        from billable_units_service import get_billable_summary
        from stats_service import build_worker_total_snapshot, build_admin_global_snapshot

        db.ensure_schema()
        # Exercise startup with an older schema that lacks worker fields and
        # the callback idempotency key.
        with db.engine.begin() as connection:
            connection.exec_driver_sql(
                "ALTER TABLE worker_offer_links DROP COLUMN creation_request_key"
            )
            connection.exec_driver_sql(
                "ALTER TABLE workers DROP COLUMN last_started_at, DROP COLUMN broadcast_fail_count"
            )
            connection.exec_driver_sql("ALTER TABLE funnels DROP COLUMN target_offer_id")
            connection.exec_driver_sql("ALTER TABLE extra_funnels DROP COLUMN target_offer_id")

        def reject_sqlite_pragma(_conn, _cursor, statement, _parameters, _context, _executemany):
            assert not statement.lstrip().upper().startswith("PRAGMA"), statement

        event.listen(db.engine, "before_cursor_execute", reject_sqlite_pragma)
        db._SCHEMA_READY = False
        try:
            db.ensure_schema()
        finally:
            event.remove(db.engine, "before_cursor_execute", reject_sqlite_pragma)
        columns = {column["name"]: column for column in inspect(db.engine).get_columns("workers")}
        assert columns["last_started_at"]["type"].timezone
        assert columns["broadcast_fail_count"]["default"] == "0"
        for table in ("funnels", "extra_funnels"):
            assert any(key["constrained_columns"] == ["target_offer_id"] and key["referred_table"] == "offers"
                       for key in inspect(db.engine).get_foreign_keys(table))

        # A reader of an already migrated table must not block schema setup.
        def set_short_lock_timeout(connection):
            connection.exec_driver_sql("SET LOCAL lock_timeout = '2s'")

        with db.engine.begin() as reader:
            reader.exec_driver_sql("LOCK TABLE worker_offer_links IN ACCESS SHARE MODE")
            event.listen(db.engine, "begin", set_short_lock_timeout)
            try:
                db._SCHEMA_READY = False
                db.ensure_schema()
            finally:
                event.remove(db.engine, "begin", set_short_lock_timeout)
        with db.engine.connect() as conn:
            print("PostgreSQL schema/idempotence OK:", conn.scalar(text("SHOW server_version")), flush=True)
        with db.engine.begin() as conn:
            uid = 808006
            conn.execute(text("INSERT INTO workers (tg_id,is_approved,is_blocked,broadcast_fail_count) VALUES (:uid,TRUE,FALSE,0)"),
                         {"uid": uid})
            stmt = text("SELECT soft_access,soft_access_revision FROM workers WHERE tg_id=:uid")
            assert tuple(conn.execute(stmt, {"uid": uid}).one()) == (False, 0)
            conn.execute(text("UPDATE workers SET soft_access=TRUE WHERE tg_id=:uid"), {"uid": uid})
            assert tuple(conn.execute(stmt, {"uid": uid}).one()) == (True, 1)
            conn.execute(text("UPDATE workers SET is_blocked=TRUE WHERE tg_id=:uid"), {"uid": uid})
            assert tuple(conn.execute(stmt, {"uid": uid}).one()) == (True, 2)
            conn.execute(text("DELETE FROM workers WHERE tg_id=:uid"), {"uid": uid})
        start = datetime.now(timezone.utc) - timedelta(minutes=5)
        with db.session() as s:
            w = db.Worker(tg_id=80101, display_name="PG review", is_approved=True)
            s.add(w)
            s.flush()
            o = db.Offer(title="PG subscribers", channel_id=-1008123, price_uah=1000,
                         billing_basis="subscriber", join_mode="direct", is_open=True,
                         start_at=start, description="", finalization_status="open")
            s.add(o)
            s.flush()
            link = db.WorkerOfferLink(worker_id=w.id, offer_id=o.id, link_name="PG",
                invite_link="https://t.me/+ReleasePG", invite_code="ReleasePG",
                expected_join_mode="direct", observed_join_mode="direct", mode_verified_at=start)
            s.add(link)
            s.flush()
            wid, oid, lid = int(w.id), int(o.id), int(link.id)
            s.commit()

        def ingest(index: int):
            return membership.ingest_membership_event(db.session, event_key=f"pg-{index}",
                bot_id=77, channel_id=-1008123, affected_user_tg_id=90000+index,
                actor_tg_id=90000+index, event_at=start+timedelta(seconds=index+1),
                old_status="left", new_status="member", invite_link="https://t.me/+ReleasePG",
                invite_creates_join_request=False)

        # First exercise serial writes, then concurrency between different users.
        ingest(0)
        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(ingest, range(1, 9)))
        ingest(0)
        with db.session() as s:
            assert get_billable_summary(s, wid, oid)["quantity"] == 9
        # Two consumers may claim different rows of the same person's stream.
        event_ids = []
        for index, new_status in enumerate(("administrator", "member")):
            accepted = membership.accept_membership_event(db.session,
                event_key=f"same-person-{index}", bot_id=77, channel_id=-1008123,
                affected_user_tg_id=90001, actor_tg_id=90001,
                event_at=start+timedelta(seconds=20+index),
                old_status="member" if index == 0 else "administrator", new_status=new_status)
            event_ids.append(accepted["event_id"])
        def project(eid):
            with db.session() as s:
                with s.begin():
                    return membership._apply_membership_event_tx(s, eid)
        with ThreadPoolExecutor(max_workers=2) as pool:
            list(pool.map(project, event_ids))
        membership.ingest_membership_event(db.session, event_key="pg-leave", bot_id=77,
            channel_id=-1008123, affected_user_tg_id=90000, actor_tg_id=90000,
            event_at=start+timedelta(minutes=1), old_status="member", new_status="left")
        with db.session() as s:
            o = s.scalar(select(db.Offer).where(db.Offer.id == oid).with_for_update())
            o.is_open = False
            o.stop_at = start+timedelta(minutes=2)
            s.flush()
            result = membership.finalize_subscriber_offer_tx(s, o)
            assert (result["status"], result["quantity"], result["gross_cents"]) == ("ready", 8, 8000), result
            s.commit()
        with db.session() as s:
            assert build_worker_total_snapshot(s, wid)["subscriber_earned_cents"] == 8000
            assert build_admin_global_snapshot(s)["subscriber_final_quantity"] == 8
        from billable_units_service import apply_subscriber_count_correction_tx
        for expected_duplicate in (False, True):
            with db.session() as s:
                with s.begin():
                    _, _, duplicate = apply_subscriber_count_correction_tx(s,
                        operation_key="pg-correction", offer_id=oid, worker_id=wid,
                        worker_offer_link_id=lid, accepted_count=6, reason_code="bad_audience",
                        comment="release test", admin_tg_id=999)
                    assert duplicate == expected_duplicate
        with db.session() as s:
            assert get_billable_summary(s, wid, oid)["amount_cents"] == 6000
            assert build_admin_global_snapshot(s)["subscriber_final_quantity"] == 6
            assert build_worker_total_snapshot(s, wid)["subscriber_earned_cents"] == 6000
        from request_history import archive_request_events_tx, request_facts
        with db.session() as s:
            with s.begin():
                event = db.LeadIngestEvent(ingest_key="pg-request-history", source_channel_id=-1008123,
                    user_tg_id=90001, event_at=start, status="done")
                s.add(event)
                s.flush()
                archive_request_events_tx(s, [event.id])
                s.delete(event)
            assert len(s.execute(select(request_facts())).all()) == 1
        print("PASS: PostgreSQL concurrent users/same-person events, deduplication, leave, stop, corrections, statistics, request archive", flush=True)
        pg_bin = os.environ.get("POSTGRES_TEST_BIN", "")
        if pg_bin:
            executable_suffix = ".exe" if os.name == "nt" else ""
            restore_name = name + "_restore"
            command_env = dict(os.environ)
            command_env.update(PGHOST=parsed.host or "127.0.0.1", PGPORT=str(parsed.port or 5432),
                PGUSER=parsed.username or "", PGPASSWORD=parsed.password or "")
            with psycopg.connect(admin_dsn, autocommit=True) as admin:
                admin.execute(sql.SQL("CREATE DATABASE {} TEMPLATE template0 ENCODING 'UTF8'").format(sql.Identifier(restore_name)))
            try:
                with TemporaryDirectory(prefix="adminbot-pg-backup-") as tmp:
                    dump = str(Path(tmp) / "release.dump")
                    for command in (
                        [str(Path(pg_bin) / ("pg_dump" + executable_suffix)), "-Fc", "-f", dump, "-d", name],
                        [str(Path(pg_bin) / ("pg_restore" + executable_suffix)), "--exit-on-error", "--no-owner", "--no-acl", "-d", restore_name, dump],
                    ):
                        subprocess.run(command, env=command_env, check=True, capture_output=True, timeout=60)
                with psycopg.connect(parsed.set(drivername="postgresql", database=restore_name).render_as_string(hide_password=False)) as restored:
                    for table, expected in (("subscriber_project_final_lines", 8),
                                            ("subscriber_count_corrections", 1), ("join_request_facts", 1)):
                        actual = restored.execute(sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(table))).fetchone()[0]
                        assert actual == expected, (table, actual, expected)
                    assert restored.execute("SELECT accepted_amount_cents FROM subscriber_count_corrections").fetchone()[0] == 6000
                print("PASS: real pg_dump/pg_restore retains frozen membership, correction and request evidence", flush=True)
            finally:
                with psycopg.connect(admin_dsn, autocommit=True) as admin:
                    admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(restore_name)))
        return 0
    finally:
        if db is not None:
            db.engine.dispose()
            if getattr(db, "async_engine", None) is not None:
                asyncio.run(db.async_engine.dispose())
        with psycopg.connect(admin_dsn, autocommit=True) as admin:
            admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))


if __name__ == "__main__":
    raise SystemExit(main())
