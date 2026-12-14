"""Earliest-present allocation remains exact with combined limits and departures."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker
import db
from membership_service import recalculate_offer_allocations_tx


def main():
    with TemporaryDirectory() as tmp:
        engine = create_engine("sqlite:///" + (Path(tmp) / "allocation.db").as_posix())
        db.Base.metadata.create_all(engine)
        Session = sessionmaker(bind=engine, expire_on_commit=False)
        now = datetime.now(timezone.utc)
        with Session.begin() as s:
            workers = [db.Worker(tg_id=100+i, display_name=str(i), is_approved=True) for i in range(2)]
            s.add_all(workers)
            s.flush()
            w1, w2 = [w.id for w in workers]
            offer = db.Offer(title="limits", description="", channel_id=-1009,
                             price_uah=100, billing_basis="subscriber", join_mode="direct",
                             is_open=True, lead_notification_threshold=3, lead_notification_action="stop")
            s.add(offer)
            s.flush()
            oid = offer.id
            s.add(db.OfferWorkerUnitLimit(offer_id=oid, worker_id=w1,
                                        billing_basis="subscriber", max_units=1))
            for i in range(1, 7):
                s.add(db.SubscriberParticipation(
                    offer_id=oid, channel_id=-1009, user_tg_id=i,
                    first_episode_id=i, current_episode_id=i, latest_event_id=i,
                    current_worker_id=w1 if i % 2 else w2,
                    current_joined_at=now+timedelta(seconds=i), source_confidence="telegram_link_exact",
                    is_present=True, is_eligible=True, rate_cents=i*100,
                ))

        def verify(expected, amount, reasons):
            with Session.begin() as s:
                summary = recalculate_offer_allocations_tx(s, oid)
                assert summary["quantity"] == len(expected), summary
                assert summary["gross_cents"] == amount, summary
                assert summary["auto_stop_blocked"] == (len(expected) >= 3), summary
            with Session() as s:
                rows = s.scalars(select(db.SubscriberParticipation)).all()
                assert sorted(r.user_tg_id for r in rows if r.is_billable) == expected
                for user, reason in reasons.items():
                    assert next(r.exclusion_reason for r in rows if r.user_tg_id == user) == reason

        verify([1, 2, 4], 700, {3: "worker_limit", 5: "worker_limit", 6: "offer_limit"})
        with Session.begin() as s:
            s.scalar(select(db.SubscriberParticipation).where(db.SubscriberParticipation.user_tg_id == 1)).is_present = False
        verify([2, 3, 4], 900, {1: "not_present", 5: "worker_limit", 6: "offer_limit"})
        with Session.begin() as s:
            s.add(db.OfferWorkerUnitLimit(offer_id=oid, worker_id=w2,
                                        billing_basis="subscriber", max_units=1))
        verify([2, 3], 500, {1: "not_present", 4: "worker_limit", 5: "worker_limit", 6: "worker_limit"})
        engine.dispose()
    print("PASS: combined subscriber limits, earliest selection, departure replacement and exact amounts")


if __name__ == "__main__":
    main()
