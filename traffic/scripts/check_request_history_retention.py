"""Request totals/conversion and delivery dedup survive permanent inbox cleanup."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from sqlalchemy import create_engine, select, func
from sqlalchemy.orm import sessionmaker
import app
from db import Base, Worker, LeadIngestEvent, JoinRequestFact
from check_subscriber_review_regressions import START, _event, _offer_and_links
from subscriber_stats import get_project_subscriber_stats


def run():
    with TemporaryDirectory() as tmp:
        engine = create_engine(f"sqlite:///{Path(tmp) / 'history.db'}")
        Base.metadata.create_all(engine)
        Session = sessionmaker(bind=engine, expire_on_commit=False)
        original_session = app.session
        app.session = Session
        try:
            with Session.begin() as s:
                w = Worker(tg_id=801, display_name="test", is_approved=True)
                s.add(w)
                s.flush()
                wid = int(w.id)
            oid, _, links = _offer_and_links(Session, channel=-1007002,
                basis="join_request", workers=[wid], suffix="retention")
            def enqueue(minute):
                return app._enqueue_lead_ingest_once_sync(-1007002, links[0],
                    "retention0", 1, START+timedelta(minutes=minute))
            assert enqueue(1)[1] and enqueue(2)[1]
            _event(Session, key="conversion", channel=-1007002, user=1,
                   minute=3, old="left", new="member", link=links[0])
            def snapshot():
                with Session() as s:
                    result = get_project_subscriber_stats(s, oid)
                    return tuple(result[k] for k in ("request_events", "request_users", "converted_requesters", "request_conversion_pct"))
            assert snapshot() == (2, 1, 1, 100.0), snapshot()
            with Session.begin() as s:
                for e in s.scalars(select(LeadIngestEvent)):
                    e.status = "done"
                    e.processed_at = datetime.now(timezone.utc)-timedelta(days=40)
            assert app._cleanup_processed_lead_ingest_sync() == 2
            assert snapshot() == (2, 1, 1, 100.0), snapshot()
            assert enqueue(1)[1] is False
            assert app._cleanup_processed_lead_ingest_sync() == 0
            with Session() as s:
                assert s.scalar(select(func.count()).select_from(JoinRequestFact)) == 2
                assert s.scalar(select(func.count()).select_from(LeadIngestEvent)) == 0
            # A late non-join update rebuilds episodes, preserving conversion.
            _event(Session, key="role", channel=-1007002, user=1,
                   minute=4, old="member", new="administrator")
            assert snapshot() == (2, 1, 1, 100.0), snapshot()
        finally:
            app.session = original_session
            engine.dispose()
    print("PASS: permanent request evidence, conversion, cleanup and duplicate delivery")


if __name__ == "__main__":
    run()
