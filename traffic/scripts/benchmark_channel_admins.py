"""Measure channel-admin screens on a disposable DB, without starting the bot.

--postgres uses an isolated local PostgreSQL 16 cluster in a temporary folder.
No existing database or Telegram connection is used.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
from time import perf_counter
from datetime import datetime, timedelta, timezone

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def run_pg(binary: Path, *args: str) -> None:
    subprocess.run([str(binary), *args], check=True, stdout=subprocess.DEVNULL,
                   stderr=subprocess.DEVNULL, creationflags=subprocess.CREATE_NO_WINDOW)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=int, default=5000)
    parser.add_argument("--access-facts", type=int, default=200)
    parser.add_argument("--postgres", action="store_true")
    parser.add_argument("--acceptance", action="store_true")
    parser.add_argument("--acceptance-script", help="Run one of the built-in acceptance scripts")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.events < 100 or args.access_facts < 1:
        parser.error("Use at least 100 events and one access fact")
    with tempfile.TemporaryDirectory(prefix="channel_admin_bench_", ignore_cleanup_errors=True) as temporary:
        folder = Path(temporary)
        pg_bin = Path("C:/Program Files/PostgreSQL/16/bin")
        pg_started = False
        engine = None
        try:
            if args.postgres:
                with socket.socket() as sock:
                    sock.bind(("127.0.0.1", 0))
                    port = sock.getsockname()[1]
                run_pg(pg_bin / "initdb.exe", "-D", str(folder / "pgdata"),
                       "-U", "bench", "-A", "trust", "--no-locale", "-E", "UTF8")
                run_pg(pg_bin / "pg_ctl.exe", "-D", str(folder / "pgdata"), "-l", str(folder / "pg.log"),
                       "-o", f"-h 127.0.0.1 -p {port} -c work_mem=4MB -c max_parallel_workers_per_gather=0 -c statement_timeout=60000", "-w", "start")
                pg_started = True
                url = f"postgresql+psycopg://bench@127.0.0.1:{port}/postgres"
            else:
                url = "sqlite:///" + (folder / "check.db").as_posix()
            os.environ.update(DATABASE_URL=url, APP_ENV="development",
                              BOT_TOKEN="123456:TESTTOKEN", ADMIN_IDS="999")
            import db
            import channel_admin_service as svc
            from sqlalchemy import event, insert
            engine = db.engine
            if args.acceptance:
                if not args.postgres:
                    parser.error("--acceptance requires --postgres")
                from sqlalchemy import create_engine
                acceptance_cases = (
                    ("check_channel_admins.py", "acceptance"),
                    ("check_channel_observation_lifecycle.py", "lifecycle"),
                    ("check_admin_worker_attribution.py", "admin_worker"),
                    ("check_channel_admin_export_scope.py", "export_scope"),
                    ("check_channel_admin_source_history.py", "source_history"),
                )
                if args.acceptance_script:
                    acceptance_cases = tuple(case for case in acceptance_cases
                                             if case[0] == args.acceptance_script)
                    if not acceptance_cases:
                        parser.error("Unknown built-in acceptance script")
                setup = create_engine(url, isolation_level="AUTOCOMMIT")
                try:
                    with setup.connect() as conn:
                        for _, database in acceptance_cases:
                            conn.exec_driver_sql(f"CREATE DATABASE {database}")
                finally:
                    setup.dispose()
                for script, database in acceptance_cases:
                    env = {**os.environ, "CHANNEL_ADMIN_TEST_DATABASE_URL": url.rsplit("/", 1)[0] + "/" + database}
                    acceptance = subprocess.run([sys.executable, str(ROOT / "scripts" / script)], env=env,
                        check=False, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                        creationflags=subprocess.CREATE_NO_WINDOW)
                    print(acceptance.stdout.decode("utf-8", errors="replace")[-6000:], flush=True)
                    acceptance.check_returncode()
            db.Base.metadata.create_all(engine)
            now = datetime(2026, 9, 1, tzinfo=timezone.utc)
            cid = -1001234567890
            with db.session() as s, s.begin():
                s.add(db.ChannelAdminChannel(channel_id=cid, title="Benchmark", first_seen_at=now))
                s.add(db.Offer(id=1, title="Benchmark", description="", channel_id=cid,
                               price_uah=0, is_open=True, start_at=now))
                for actor in range(12):
                    s.add(db.ChannelAdminPerson(user_tg_id=700000 + actor, username=f"actor{actor}",
                        display_name=f"Actor {actor}", is_bot=False, confirmed_admin_ever=True,
                        first_seen_at=now, last_seen_at=now))
                    s.add(db.ChannelAdminRole(channel_id=cid, user_tg_id=700000 + actor,
                        role="administrator", is_current=True, first_seen_at=now, last_seen_at=now))
                s.add(db.Worker(id=1, tg_id=700000, display_name="Actor 0"))
                for link in range(3):
                    s.add(db.WorkerOfferLink(worker_id=1, offer_id=1, invite_code=f"L0_{link}",
                        invite_link=f"https://t.me/+L0_{link}", link_name=f"Link {link}"))
                s.add_all([db.ChannelAdminBotAccess(event_key=f"access:{i}", channel_id=cid,
                    bot_id=123456, is_admin=True, observed_at=now + timedelta(minutes=i * 15))
                    for i in range(args.access_facts)])
            # 80% unique people, repeated requests can move to another creator.
            with engine.begin() as conn:
                for start in range(0, args.events, 1000):
                    batch = []
                    for i in range(start, min(start + 1000, args.events)):
                        actor = i % 12
                        exact = i % 10 == 0
                        code = f"L{actor}_{i % 3}" if exact else ""
                        batch.append(dict(event_key=f"request:bench:{i}", event_kind="request",
                            channel_id=cid, user_tg_id=8000000 + i % (args.events * 4 // 5),
                            event_at=now + timedelta(seconds=i), received_at=now + timedelta(seconds=i),
                            offer_id=1, admission="included", source_kind="admin", source_id=700000 + actor,
                            invite_code=code, invite_link=f"https://t.me/+{code}" if exact else "https://t.me/+…",
                            link_quality="exact" if exact else "hidden", creator_tg_id=700000 + actor))
                    conn.execute(insert(db.ChannelTrafficEvent), batch)
                if args.postgres:
                    conn.exec_driver_sql("ANALYZE")

            queries = []
            @event.listens_for(engine, "before_cursor_execute")
            def before(_conn, _cursor, statement, parameters, context, _many):
                context.bench_start = perf_counter()

            @event.listens_for(engine, "after_cursor_execute")
            def after(_conn, _cursor, statement, parameters, context, _many):
                queries.append((perf_counter() - context.bench_start, statement, parameters))

            metrics = []
            cases = [
                ("home", svc.dashboard, (), {}),
                ("projects", svc.projects_page, (), {}),
                ("channel", svc.channel_card, (cid,), {}),
                ("people", svc.people_page, (), {}),
                ("person", svc.person_card, (700001,), {}),
                ("project", svc.project_report, (cid,), {"include_links": False, "include_link_crossings": False}),
                ("source", svc.source_details, (cid, "admin", 700001), {"include_credited": False}),
                ("links", svc.project_report, (cid,), {"link_page": 0, "include_sources": False,
                    "include_source_crossings": False, "include_link_crossings": False, "include_current_unknown": False}),
                ("link", svc.link_details, (cid, "L0_0"), {}),
                ("cross_sources", svc.crossings_page, (cid, "sources"), {}),
                ("cross_links", svc.crossings_page, (cid, "links"), {}),
                ("quality", svc.project_report, (cid,), {"include_sources": False, "include_links": False,
                    "include_source_crossings": False, "include_link_crossings": False, "include_current_unknown": False}),
            ]
            for name, fn, positional, keywords in cases:
                queries.clear()
                began = perf_counter()
                fn(*positional, **keywords)
                elapsed = perf_counter() - began
                captured = list(queries)
                top = [{"seconds": seconds, "sql": statement}
                       for seconds, statement, _params in sorted(captured, reverse=True, key=lambda x: x[0])[:3]]
                if args.postgres:
                    with engine.connect() as conn:
                        for seconds, statement, params in sorted(captured, reverse=True, key=lambda x: x[0])[:3]:
                            if (statement.lstrip().startswith(("SELECT", "WITH"))
                                    and "ca_report_observations_" not in statement):
                                plan = conn.exec_driver_sql("EXPLAIN (FORMAT JSON) " + statement, params).scalar()
                                next(item for item in top if item["sql"] == statement)["plan"] = plan
                metrics.append({"screen": name, "seconds": elapsed,
                    "queries": len(captured), "sql_seconds": sum(q[0] for q in captured), "slow_queries": top})
                print(f"{name}: seconds={elapsed:.3f} queries={len(captured)} sql={sum(q[0] for q in captured):.3f}", flush=True)
            result = {"dialect": engine.dialect.name, "events": args.events,
                      "access_facts": args.access_facts, "metrics": metrics}
            if args.output:
                args.output.write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding="utf-8")
        finally:
            if engine is not None:
                engine.dispose()
            if pg_started:
                run_pg(pg_bin / "pg_ctl.exe", "-D", str(folder / "pgdata"), "-m", "fast", "-w", "stop")


if __name__ == "__main__":
    main()
