"""Executable acceptance sample from section 11.1 of the subscriber spec."""

from __future__ import annotations

import csv
from datetime import datetime, timedelta, timezone
import io
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import sessionmaker


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from db import (
    Base,
    MembershipEvent,
    Offer,
    SubscriberProjectFinal,
    SubscriberProjectFinalLine,
    Worker,
    WorkerOfferLink,
)
from membership_service import finalize_subscriber_offer_tx, ingest_membership_event
from subscriber_stats import (
    export_project_subscriber_csv,
    get_project_source_stats,
    get_project_subscriber_stats,
)


def _membership(
    Session,
    *,
    key: str,
    channel_id: int,
    user_id: int,
    at: datetime,
    old: str,
    new: str,
    link: str = "",
    actor_id: int | None = None,
) -> None:
    ingest_membership_event(
        Session,
        event_key=key,
        bot_id=4242,
        channel_id=channel_id,
        affected_user_tg_id=user_id,
        actor_tg_id=user_id if actor_id is None else actor_id,
        event_at=at,
        received_at=at + timedelta(seconds=1),
        old_status=old,
        new_status=new,
        invite_link=link,
        invite_creates_join_request=False if link else None,
    )


def run() -> None:
    with TemporaryDirectory() as tmp:
        engine = create_engine(f"sqlite:///{Path(tmp) / 'subscriber-acceptance.sqlite3'}")
        Base.metadata.create_all(engine)
        Session = sessionmaker(bind=engine, expire_on_commit=False)
        start = datetime(2026, 9, 14, 12, 0, tzinfo=timezone.utc)
        channel_id = -1004242001

        with Session.begin() as s:
            worker_a = Worker(
                tg_id=4201,
                username="acceptance_a",
                display_name="A",
                is_approved=True,
                approved_at=start - timedelta(days=1),
            )
            worker_b = Worker(
                tg_id=4202,
                username="acceptance_b",
                display_name="B",
                is_approved=True,
                approved_at=start - timedelta(days=1),
            )
            s.add_all((worker_a, worker_b))
            s.flush()
            offer = Offer(
                title="Section 11.1",
                channel_id=channel_id,
                price_uah=1000,
                billing_basis="subscriber",
                join_mode="direct",
                finalization_status="open",
                description="",
                is_open=True,
                start_at=start,
            )
            s.add(offer)
            s.flush()
            links = {}
            for owner, name, code in (
                (worker_a, "A1", "acceptA1"),
                (worker_a, "A2", "acceptA2"),
                (worker_b, "B1", "acceptB1"),
            ):
                row = WorkerOfferLink(
                    worker_id=int(owner.id),
                    offer_id=int(offer.id),
                    invite_link=f"https://t.me/+{code}",
                    invite_code=code,
                    link_name=name,
                    expected_join_mode="direct",
                    observed_join_mode="direct",
                    mode_verified_at=start,
                    mode_mismatch=False,
                    created_at=start,
                )
                s.add(row)
                s.flush()
                links[name] = row
            offer_id = int(offer.id)
            worker_a_id = int(worker_a.id)
            worker_b_id = int(worker_b.id)

        a1 = "https://t.me/+acceptA1"
        a2 = "https://t.me/+acceptA2"
        b1 = "https://t.me/+acceptB1"
        # u1: A1 -> voluntary leave -> A2.
        _membership(Session, key="u1-a1", channel_id=channel_id, user_id=1,
                    at=start + timedelta(minutes=1), old="left", new="member", link=a1)
        _membership(Session, key="u1-left", channel_id=channel_id, user_id=1,
                    at=start + timedelta(minutes=2), old="member", new="left")
        _membership(Session, key="u1-a2", channel_id=channel_id, user_id=1,
                    at=start + timedelta(minutes=3), old="left", new="member", link=a2)
        # u2: A1 -> voluntary leave -> B1.
        _membership(Session, key="u2-a1", channel_id=channel_id, user_id=2,
                    at=start + timedelta(minutes=4), old="left", new="member", link=a1)
        _membership(Session, key="u2-left", channel_id=channel_id, user_id=2,
                    at=start + timedelta(minutes=5), old="member", new="left")
        _membership(Session, key="u2-b1", channel_id=channel_id, user_id=2,
                    at=start + timedelta(minutes=6), old="left", new="member", link=b1)
        # u3 is removed by an administrator; u4 stays via A1.
        _membership(Session, key="u3-b1", channel_id=channel_id, user_id=3,
                    at=start + timedelta(minutes=7), old="left", new="member", link=b1)
        _membership(Session, key="u3-kick", channel_id=channel_id, user_id=3,
                    at=start + timedelta(minutes=8), old="member", new="kicked", actor_id=9000)
        _membership(Session, key="u4-a1", channel_id=channel_id, user_id=4,
                    at=start + timedelta(minutes=9), old="left", new="member", link=a1)

        stop_at = start + timedelta(minutes=10)
        with Session.begin() as s:
            offer = s.get(Offer, offer_id)
            offer.is_open = False
            offer.stop_at = stop_at
            offer.stop_reason = "manual"
            offer.finalization_status = "finalizing"
            result = finalize_subscriber_offer_tx(s, offer)
            assert result["status"] == "ready", result
            assert result["quantity"] == 3, result
            assert result["gross_cents"] == 3000, result
            assert result["worker_counts"] == {worker_a_id: 2, worker_b_id: 1}, result

        with Session() as s:
            stats = get_project_subscriber_stats(s, offer_id, as_of=stop_at)
            retention = stats["retention"]
            assert (stats["request_events"], stats["request_users"]) == (0, 0)
            assert (stats["join_events"], stats["join_users"]) == (6, 4)
            assert stats["return_events"] == 2
            assert stats["direct_without_request"] == 4
            assert stats["request_conversion_pct"] is None
            assert stats["final_quantity"] == 3 and stats["final_cents"] == 3000
            assert retention["cohort"] == 4
            assert retention["present"] == 3
            assert retention["removed_absent"] == 1
            assert retention["voluntary_absent"] == 0
            assert retention["unknown_absent"] == 0
            assert retention["unknown_state"] == 0
            assert retention["present_pct"] == 75.0
            assert retention["removed_absent_pct"] == 25.0
            assert retention["ever_voluntary"] == 2
            assert retention["ever_voluntary_pct"] == 50.0
            assert retention["returned_after_exit"] == 2
            assert stats["link_intersection_users"] == 2
            assert stats["worker_intersection_users"] == 1

            sources = get_project_source_stats(s, offer_id)
            assert sources["first"]["workers"] == {worker_a_id: 3, worker_b_id: 1}
            assert sources["current"]["workers"] == {worker_a_id: 2, worker_b_id: 1}
            assert sources["final"]["workers"] == {worker_a_id: 2, worker_b_id: 1}
            assert sources["final"]["links"] == {
                int(links["A1"].id): 1,
                int(links["A2"].id): 1,
                int(links["B1"].id): 1,
            }
            assert s.scalar(select(func.count(SubscriberProjectFinalLine.id))) == 3
            assert s.scalar(select(func.count(MembershipEvent.id)).where(
                MembershipEvent.transition_kind == "join"
            )) == 6

        filename, payload = export_project_subscriber_csv(Session, offer_id)
        assert filename.startswith(f"offer_{offer_id}_") and filename.endswith(".csv")
        export_rows = list(csv.DictReader(
            io.StringIO(payload.decode("utf-8-sig")), delimiter=";"
        ))
        assert len(export_rows) == 4
        assert sum(row["final_billable"] == "yes" for row in export_rows) == 3
        assert sum(row["present_at_stop"] == "yes" for row in export_rows) == 3
        assert sum(int(row["final_amount_cents"] or 0) for row in export_rows) == 3000
        assert sorted(int(row["join_events"]) for row in export_rows) == [1, 1, 2, 2]

        # A later exit updates the live cohort, never the frozen stop result.
        _membership(Session, key="u2-after-stop", channel_id=channel_id, user_id=2,
                    at=stop_at + timedelta(minutes=1), old="member", new="left")
        with Session() as s:
            current = get_project_subscriber_stats(s, offer_id)
            frozen = get_project_subscriber_stats(s, offer_id, as_of=stop_at)
            assert current["retention"]["present"] == 2
            assert frozen["retention"]["present"] == 3
            final = s.scalar(select(SubscriberProjectFinal).where(
                SubscriberProjectFinal.offer_id == offer_id
            ))
            assert final.quantity == 3 and final.gross_cents == 3000

        engine.dispose()

    print("subscriber section 11.1 acceptance matrix: OK")


if __name__ == "__main__":
    run()
