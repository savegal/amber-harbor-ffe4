"""Delayed facts must not erase reconciled absence or fabricate a paid return."""
from datetime import timedelta
from pathlib import Path
import csv
import io
import sys
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker
from db import Base, Worker, MembershipState, Offer
from membership_service import (queue_known_membership_reconciliations,
    claim_membership_reconcile_jobs, apply_membership_reconcile_result,
    finalize_subscriber_offer_tx)
from billable_units_service import get_billable_summary
from subscriber_stats import get_project_subscriber_stats, export_project_subscriber_csv
from check_subscriber_review_regressions import START, _event, _offer_and_links


def run():
    with TemporaryDirectory() as tmp:
        engine = create_engine(f"sqlite:///{Path(tmp) / 'observations.db'}")
        Base.metadata.create_all(engine)
        Session = sessionmaker(bind=engine, expire_on_commit=False)
        with Session.begin() as s:
            w = Worker(tg_id=9001, display_name="test", is_approved=True)
            s.add(w)
            s.flush()
            wid = int(w.id)
        oid, _, links = _offer_and_links(Session, channel=-1007001,
            basis="subscriber", workers=[wid], suffix="obs")
        _event(Session, key="join", channel=-1007001, user=1, minute=1,
               old="left", new="member", link=links[0])

        def reconcile(status, minute):
            queue_known_membership_reconciliations(Session, channel_id=-1007001)
            job = claim_membership_reconcile_jobs(Session, limit=1)[0]
            assert apply_membership_reconcile_result(Session, job_id=job["job_id"],
                observed_status=status, observed_at=START+timedelta(minutes=minute))["status"] == "applied"

        reconcile("left", 3)
        _event(Session, key="late-role", channel=-1007001, user=1, minute=2,
               old="member", new="administrator")
        with Session() as s:
            assert s.scalar(select(MembershipState)).is_present is False
            assert get_billable_summary(s, wid, oid)["quantity"] == 0
            assert get_project_subscriber_stats(s, oid, as_of=START+timedelta(minutes=4))["retention"]["present"] == 0
        # Present-time reconciliation cannot recover an unobserved return's source.
        reconcile("member", 5)
        _event(Session, key="late-role-2", channel=-1007001, user=1, minute=2,
               old="administrator", new="member")
        with Session.begin() as s:
            assert get_billable_summary(s, wid, oid)["quantity"] == 0
            assert get_project_subscriber_stats(s, oid, as_of=START+timedelta(minutes=4))["retention"]["present"] == 0
            assert get_project_subscriber_stats(s, oid, as_of=START+timedelta(minutes=5))["retention"]["present"] == 1
            o = s.get(Offer, oid)
            o.is_open = False
            o.stop_at = START+timedelta(minutes=4)
            final = finalize_subscriber_offer_tx(s, o)
            assert final["status"] == "ready" and final["quantity"] == 0, final
        _, payload = export_project_subscriber_csv(Session, oid)
        row = list(csv.DictReader(io.StringIO(payload.decode("utf-8-sig")), delimiter=";"))[0]
        assert row["present_at_stop"] == "no", row
        # A genuine observed return to the new project is payable, once.
        oid2, _, links2 = _offer_and_links(Session, channel=-1007001,
            basis="subscriber", workers=[wid], suffix="obs2")
        _event(Session, key="real-return", channel=-1007001, user=1, minute=6,
               old="left", new="member", link=links2[0])
        with Session() as s:
            assert get_billable_summary(s, wid, oid2)["quantity"] == 1
            assert get_billable_summary(s, wid, oid)["quantity"] == 0
        engine.dispose()
    print("PASS: reconciliation survives replay, unknown return is unpaid, cutoff/export agree, real return counts")


if __name__ == "__main__":
    run()
