"""Telegram ID widths in primary-account checks, including real PostgreSQL."""
from __future__ import annotations

import argparse
from datetime import timedelta
import os
from pathlib import Path
import socket
import sys
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

SMALL_ACCOUNT, LARGE_OWNER = 912407669, 7322846895
LARGE_ACCOUNT, MAX_ACCOUNT = 8925268999, (1 << 52) - 1


def check(url: str) -> None:
    os.environ.update(
        DATABASE_URL=url, APP_ENV="development", ADMIN_IDS=str(LARGE_OWNER),
        BOT_TOKEN="123456789:" + "A" * 35,
        NOTIFIER_BOT_TOKEN="", LEAD_NOTIFIER_BOT_TOKEN="",
    )
    from aiogram.types import BusinessConnection, User
    from sqlalchemy import select
    from sqlalchemy.dialects.postgresql import psycopg

    import db
    import autoresponder_service as service
    from autoresponder_models import ReplyAccount

    try:
        db.ensure_schema()
        # This is the exact failing parameter shape from production. SQLite
        # accepts it, but psycopg rejects the owner ID if it is cast to INTEGER.
        with db.session() as s:
            assert service._primary(s, SMALL_ACCOUNT) is False
            assert service._primary(s, LARGE_OWNER) is True

        statements = []

        class Capture:
            def scalar(self, statement):
                statements.append(statement)
                return False

        service._primary(Capture(), SMALL_ACCOUNT)
        compiled = statements[-1].compile(
            dialect=psycopg.dialect(), compile_kwargs={"render_postcompile": True},
        )
        assert "::INTEGER" not in str(compiled), str(compiled)
        assert "::BIGINT" in str(compiled), str(compiled)

        primary, former, blocked, pending = 871001, 871002, 871003, 871004
        with db.session() as s, s.begin():
            s.add_all([
                db.Worker(tg_id=primary, is_approved=True),
                db.Worker(tg_id=former, is_approved=False, is_blocked=True,
                          approved_at=service.now() - timedelta(days=1), rejected_at=service.now()),
                db.Worker(tg_id=blocked, is_approved=False, is_blocked=True),
                db.Worker(tg_id=pending, is_approved=False),
                *(db.Worker(tg_id=uid, is_approved=False, is_blocked=True, rejected_at=service.now())
                  for uid in (SMALL_ACCOUNT, LARGE_ACCOUNT, MAX_ACCOUNT)),
            ])
            account_ids = {primary, former, blocked, pending, SMALL_ACCOUNT,
                           LARGE_ACCOUNT, MAX_ACCOUNT, LARGE_OWNER, 123}
            s.add_all(ReplyAccount(tg_id=uid, name="Test account") for uid in account_ids)

        # Parameter widths must not depend on the first owner/account value.
        for owners in ([LARGE_OWNER], [123, LARGE_OWNER], [LARGE_OWNER, 123], []):
            service.CFG.ADMIN_IDS = owners
            expected = {primary, former, blocked} | set(owners)
            with db.session() as s:
                for uid in account_ids:
                    assert service._primary(s, uid) == (uid in expected), (owners, uid)
                actual = set(s.scalars(select(ReplyAccount.tg_id).where(
                    service._primary_expression(ReplyAccount.tg_id))))
                assert actual == expected, (owners, actual, expected)

        service.CFG.ADMIN_IDS = [LARGE_OWNER]
        repo = service.Repository()
        assert repo.request_pairing(primary) == "requested"
        with db.session() as s:
            request_id = s.scalar(select(service.ReplyPairing.id).where(service.ReplyPairing.status == "approval_pending"))
        repo.decide_pairing(LARGE_OWNER, request_id, True)
        raw = repo.new_pairing(primary)
        user = User(id=SMALL_ACCOUNT, first_name="Rejected helper", is_bot=False)
        ticket = repo.claim_pairing(raw, user)
        event = BusinessConnection(id="bigint-pairing", user=user, user_chat_id=user.id,
            date=service.now(), is_enabled=True,
            rights=dict(can_reply=True, can_read_messages=True))
        repo.observe_connection(event, 100)
        repo.confirm(primary, ticket, event.id)
        from traffic_link_policy import store_subscriptions
        store_subscriptions({str(primary): int(service.now().timestamp()) + 3600})
        repo.change(primary, "button_url", "https://t.me/+TestBigint")
        repo.change(primary, "enabled", True)
        assert repo.snapshot(primary)["active_account_id"] == SMALL_ACCOUNT
        assert repo.snapshot(primary)["enabled"]
        print(f"OK: 32/64-bit Telegram IDs, large owner, mixed owner lists, scalar/bulk checks and pairing; {db.engine.dialect.name}; no Telegram calls")
    finally:
        db.engine.dispose()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--postgres", action="store_true")
    args = parser.parse_args()
    with TemporaryDirectory(prefix="autoresponder_primary_ids_", ignore_cleanup_errors=True) as temporary:
        root = Path(temporary).resolve()
        if not args.postgres:
            check("sqlite:///" + (root / "check.db").as_posix())
            return
        from scripts.benchmark_channel_admins import run_pg

        binaries = Path("C:/Program Files/PostgreSQL/16/bin")
        data = (root / "pgdata").resolve()
        assert data.parent == root
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        run_pg(binaries / "initdb.exe", "-D", str(data), "-U", "bench", "-A", "trust",
               "--no-locale", "-E", "UTF8")
        run_pg(binaries / "pg_ctl.exe", "-D", str(data), "-l", str(root / "postgres.log"),
               "-o", f"-h 127.0.0.1 -p {port} -c statement_timeout=15000", "-w", "start")
        try:
            check(f"postgresql+psycopg://bench@127.0.0.1:{port}/postgres")
        finally:
            run_pg(binaries / "pg_ctl.exe", "-D", str(data), "-m", "fast", "-w", "stop")


if __name__ == "__main__":
    main()
