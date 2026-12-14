"""A live process with a stale/quarantined membership inbox must be unhealthy."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker
from db import Base, MembershipEvent
from membership_service import accept_membership_event
import healthcheck


def run():
    with TemporaryDirectory() as tmp:
        engine = create_engine(f"sqlite:///{Path(tmp) / 'health.db'}")
        Base.metadata.create_all(engine)
        Session = sessionmaker(bind=engine, expire_on_commit=False)
        now = datetime.now(timezone.utc)
        heartbeat = Path(tmp) / 'heartbeat'
        heartbeat.write_text('healthy', encoding='utf-8')
        with engine.begin() as conn:
            conn.execute(text("INSERT INTO settings (key, value) VALUES ('prices_in_cents', '1')"))
        old_engine, old_path = healthcheck.engine, healthcheck.RUNTIME_HEARTBEAT_PATH
        healthcheck.engine, healthcheck.RUNTIME_HEARTBEAT_PATH = engine, heartbeat
        try:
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
        finally:
            healthcheck.engine, healthcheck.RUNTIME_HEARTBEAT_PATH = old_engine, old_path
            engine.dispose()
    print('PASS: healthcheck detects delayed membership processing and quarantine')


if __name__ == '__main__':
    run()
