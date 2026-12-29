"""Exercise the lightweight funnel probe and Traffic's membership inbox checks."""
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from pathlib import Path
import runpy
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker
from db import Base, MembershipEvent
from membership_service import accept_membership_event
import healthcheck


def check_funnel_probe(heartbeat):
    # Load the probe afresh so a new module-level import also fails this test.
    blocked = dict.fromkeys(("db", "sqlalchemy", "utils", "aiogram", "pydantic", "psycopg", "config"))
    with (
        patch("runtime_env.FUNNEL_RUNTIME_HEARTBEAT_PATH", heartbeat),
        patch.dict(sys.modules, blocked),
    ):
        probe = runpy.run_path(healthcheck.__file__)
        assert probe["main"](funnel=True) == 1
        heartbeat.touch()
        assert probe["main"](funnel=True) == 0


def run():
    with TemporaryDirectory() as tmp, ExitStack() as cleanup:
        check_funnel_probe(Path(tmp) / "funnel.heartbeat")
        utc = datetime(2026, 1, 5, 12)
        assert healthcheck._database_timestamp("2026-01-05T14:00:00+02:00") == utc
        assert healthcheck._database_timestamp(utc) == utc
        assert healthcheck._database_timestamp(None) is None
        engine = create_engine(f"sqlite:///{Path(tmp) / 'health.db'}")
        cleanup.callback(engine.dispose)
        Base.metadata.create_all(engine)
        Session = sessionmaker(bind=engine, expire_on_commit=False)
        now = datetime.now(timezone.utc)
        heartbeat = Path(tmp) / 'heartbeat'
        heartbeat.write_text('healthy', encoding='utf-8')
        with engine.begin() as conn:
            conn.execute(text("INSERT INTO settings (key, value) VALUES ('prices_in_cents', '1')"))
        with (
            patch.object(healthcheck.CFG, "DATABASE_URL", str(engine.url)),
            patch("db.engine", engine),
            patch.object(healthcheck, "RUNTIME_HEARTBEAT_PATH", heartbeat),
        ):
            assert healthcheck.main() == 0
            accepted = accept_membership_event(Session, channel_id=-100933,
                affected_user_tg_id=1, event_key='health-pending', event_at=now,
                old_status='left', new_status='member', received_at=now-timedelta(days=2))
            assert healthcheck.main() == 1
            with Session.begin() as s:
                e = s.get(MembershipEvent, accepted['event_id'])
                e.received_at = now
                e.quarantined_at = now
            assert healthcheck.main() == 1
            with Session.begin() as s:
                s.get(MembershipEvent, accepted['event_id']).processed_at = now
            assert healthcheck.main() == 0
    print('PASS: lightweight funnel probe, delayed membership processing and quarantine')


if __name__ == '__main__':
    run()
