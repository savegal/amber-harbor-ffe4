"""Regression checks for immutable per-worker/per-offer lead limits."""

from __future__ import annotations

import sys
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import sessionmaker

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app
import db as db_module
from db import (
    Base,
    Lead,
    LeadAttributionEvent,
    Offer,
    Worker,
    WorkerLeadLimit,
    WorkerNotification,
    WorkerOfferLeadLimit,
    WorkerOfferLink,
)


def _accepted_count(s, worker_id: int, offer_id: int) -> int:
    return int(s.scalar(
        select(func.count(Lead.id)).where(
            Lead.worker_id == int(worker_id),
            Lead.offer_id == int(offer_id),
        )
    ) or 0)


def _overflow_count(s, worker_id: int, offer_id: int) -> tuple[int, int]:
    row = s.execute(
        select(
            func.count(func.distinct(LeadAttributionEvent.user_tg_id)),
            func.count(LeadAttributionEvent.id),
        ).where(
            LeadAttributionEvent.new_worker_id == int(worker_id),
            LeadAttributionEvent.new_offer_id == int(offer_id),
            LeadAttributionEvent.attribution_kind == "limit_exceeded",
        )
    ).one()
    return int(row[0] or 0), int(row[1] or 0)


def main() -> int:
    assert "worker_offer_lead_limits" in app._WIPE_DATA_TABLES
    assert "worker_lead_limits" in app._WIPE_DATA_TABLES
    assert app._WIPE_DATA_TABLES.index(
        "worker_offer_lead_limits"
    ) < app._WIPE_DATA_TABLES.index("offers")
    assert app._WIPE_DATA_TABLES.index(
        "worker_lead_limits"
    ) < app._WIPE_DATA_TABLES.index("workers")
    with TemporaryDirectory() as temp_dir:
        engine = create_engine(
            f"sqlite:///{Path(temp_dir) / 'worker_lead_limits.sqlite3'}",
            future=True,
        )
        Session = sessionmaker(
            bind=engine,
            autoflush=False,
            expire_on_commit=False,
        )
        Base.metadata.create_all(engine)

        with Session.begin() as s:
            target = Worker(
                tg_id=81001,
                username="limited",
                display_name="Limited worker",
                is_approved=True,
                is_blocked=False,
            )
            source = Worker(
                tg_id=81002,
                username="source",
                display_name="Source worker",
                is_approved=True,
                is_blocked=False,
            )
            offer_a = Offer(
                title="Reached project",
                channel_id=-10081001,
                price_uah=10_00,
                description="",
                is_open=True,
            )
            offer_b = Offer(
                title="Current project",
                channel_id=-10081002,
                price_uah=10_00,
                description="",
                is_open=True,
            )
            s.add_all([target, source, offer_a, offer_b])
            s.flush()
            target_id = int(target.id)
            source_id = int(source.id)
            offer_a_id = int(offer_a.id)
            offer_b_id = int(offer_b.id)
            links = {
                "a1": "https://t.me/+LimitTargetA1",
                "a2": "https://t.me/+LimitTargetA2",
                "source": "https://t.me/+LimitSource",
                "b": "https://t.me/+LimitTargetB",
            }
            s.add_all([
                WorkerOfferLink(
                    worker_id=target_id,
                    offer_id=offer_a_id,
                    invite_link=links["a1"],
                    invite_code="LimitTargetA1",
                    link_name="Target A1",
                ),
                WorkerOfferLink(
                    worker_id=target_id,
                    offer_id=offer_a_id,
                    invite_link=links["a2"],
                    invite_code="LimitTargetA2",
                    link_name="Target A2",
                ),
                WorkerOfferLink(
                    worker_id=source_id,
                    offer_id=offer_a_id,
                    invite_link=links["source"],
                    invite_code="LimitSource",
                    link_name="Source",
                ),
                WorkerOfferLink(
                    worker_id=target_id,
                    offer_id=offer_b_id,
                    invite_link=links["b"],
                    invite_code="LimitTargetB",
                    link_name="Target B",
                ),
            ])

        original_app_session = app.session
        original_db_session = db_module.session
        app.session = Session
        db_module.session = Session
        try:
            base_time = datetime(2026, 8, 20, 10, 0, tzinfo=timezone.utc)

            # Missing global row means unlimited. Two users are accepted and a
            # separate worker can own another user in the same Telegram channel.
            assert app._process_lead_sync(
                -10081001, links["a1"], "LimitTargetA1", 101, base_time
            )[:2] == (offer_a_id, target_id)
            assert app._process_lead_sync(
                -10081001, links["a1"], "LimitTargetA1", 102,
                base_time + timedelta(seconds=1),
            )[:2] == (offer_a_id, target_id)
            assert app._process_lead_sync(
                -10081001, links["source"], "LimitSource", 150,
                base_time + timedelta(seconds=2),
            )[:2] == (offer_a_id, source_id)
            with Session() as s:
                assert s.scalar(select(WorkerLeadLimit)) is None
                assert s.scalar(select(WorkerOfferLeadLimit)) is None
                assert _accepted_count(s, target_id, offer_a_id) == 2

            # The current project follows the new global default until it
            # reaches it. Existing accepted leads count toward the threshold.
            with Session.begin() as s:
                result = app._set_worker_global_lead_limit_tx(s, target_id, 3)
            assert result["newly_reached"] == 0
            with Session() as s:
                state_a = s.scalar(select(WorkerOfferLeadLimit).where(
                    WorkerOfferLeadLimit.worker_id == target_id,
                    WorkerOfferLeadLimit.offer_id == offer_a_id,
                ))
                state_b = s.scalar(select(WorkerOfferLeadLimit).where(
                    WorkerOfferLeadLimit.worker_id == target_id,
                    WorkerOfferLeadLimit.offer_id == offer_b_id,
                ))
                assert state_a is not None and state_a.max_leads == 3
                assert state_a.reached_at is None
                assert state_b is not None and state_b.max_leads == 3

            reached_result = app._process_lead_sync(
                -10081001, links["a1"], "LimitTargetA1", 103,
                base_time + timedelta(seconds=3),
            )
            assert reached_result[:2] == (offer_a_id, target_id)
            assert len(reached_result) == 5 and reached_result[4] is not None
            with Session() as s:
                state_a = s.scalar(select(WorkerOfferLeadLimit).where(
                    WorkerOfferLeadLimit.worker_id == target_id,
                    WorkerOfferLeadLimit.offer_id == offer_a_id,
                ))
                notification = s.get(WorkerNotification, int(reached_result[4]))
                assert state_a is not None and state_a.max_leads == 3
                assert state_a.reached_at is not None and state_a.reached_count == 3
                assert notification is not None
                assert "Лимит заявок исчерпан" in notification.text
                assert "3" not in notification.text
                assert _accepted_count(s, target_id, offer_a_id) == 3

            # Moving the same already-counted person between this traffer's
            # links does not create a fourth lead and remains allowed.
            moved_same_person = app._process_lead_sync(
                -10081001, links["a2"], "LimitTargetA2", 101,
                base_time + timedelta(seconds=4),
            )
            assert moved_same_person[:2] == (offer_a_id, target_id)
            with Session() as s:
                assert _accepted_count(s, target_id, offer_a_id) == 3
                lead_101 = s.scalar(select(Lead).where(
                    Lead.user_tg_id == 101,
                    Lead.source_channel_id == -10081001,
                ))
                assert lead_101 is not None
                assert lead_101.invited_by_link == links["a2"]

            # Every later request is audit-only. An exact duplicate event is
            # idempotent, while a later retry is visible as another arrival.
            overflow_time = base_time + timedelta(seconds=5)
            assert app._process_lead_sync(
                -10081001, links["a1"], "LimitTargetA1", 104, overflow_time
            )[:2] == (None, None)
            app._process_lead_sync(
                -10081001, links["a1"], "LimitTargetA1", 104, overflow_time
            )
            app._process_lead_sync(
                -10081001, links["a1"], "LimitTargetA1", 104,
                overflow_time + timedelta(seconds=1),
            )
            with Session() as s:
                assert _accepted_count(s, target_id, offer_a_id) == 3
                assert _overflow_count(s, target_id, offer_a_id) == (1, 2)

            # If the same user most recently applies through a full target,
            # the old open attribution is removed but no target lead is added.
            app._process_lead_sync(
                -10081001, links["a1"], "LimitTargetA1", 150,
                overflow_time + timedelta(seconds=2),
            )
            with Session() as s:
                assert _accepted_count(s, source_id, offer_a_id) == 0
                assert _accepted_count(s, target_id, offer_a_id) == 3
                assert _overflow_count(s, target_id, offer_a_id) == (2, 3)

            # Increasing the global limit cannot reopen A, but does update B
            # because B has not reached its limit.
            with Session.begin() as s:
                raised = app._set_worker_global_lead_limit_tx(s, target_id, 10)
            assert raised["preserved_reached"] == 1
            app._process_lead_sync(
                -10081001, links["a1"], "LimitTargetA1", 105,
                overflow_time + timedelta(seconds=3),
            )
            with Session() as s:
                state_a = s.scalar(select(WorkerOfferLeadLimit).where(
                    WorkerOfferLeadLimit.worker_id == target_id,
                    WorkerOfferLeadLimit.offer_id == offer_a_id,
                ))
                state_b = s.scalar(select(WorkerOfferLeadLimit).where(
                    WorkerOfferLeadLimit.worker_id == target_id,
                    WorkerOfferLeadLimit.offer_id == offer_b_id,
                ))
                assert state_a is not None and state_a.max_leads == 3
                assert state_a.reached_at is not None
                assert state_b is not None and state_b.max_leads == 10
                assert state_b.reached_at is None
                assert _accepted_count(s, target_id, offer_a_id) == 3

            # A project created after the global setting inherits it lazily on
            # its first request.
            with Session.begin() as s:
                offer_c = Offer(
                    title="Future project",
                    channel_id=-10081003,
                    price_uah=10_00,
                    description="",
                    is_open=True,
                )
                s.add(offer_c)
                s.flush()
                offer_c_id = int(offer_c.id)
                link_c = "https://t.me/+LimitFutureC"
                s.add(WorkerOfferLink(
                    worker_id=target_id,
                    offer_id=offer_c_id,
                    invite_link=link_c,
                    invite_code="LimitFutureC",
                    link_name="Target C",
                ))
            app._process_lead_sync(
                -10081003, link_c, "LimitFutureC", 301,
                overflow_time + timedelta(seconds=4),
            )
            with Session() as s:
                state_c = s.scalar(select(WorkerOfferLeadLimit).where(
                    WorkerOfferLeadLimit.worker_id == target_id,
                    WorkerOfferLeadLimit.offer_id == offer_c_id,
                ))
                assert state_c is not None and state_c.max_leads == 10
                assert state_c.reached_at is None

            # Raising an unreached project is allowed; lowering below its
            # existing total latches it immediately. A later raise still does
            # not reopen either latched project.
            app._process_lead_sync(
                -10081002, links["b"], "LimitTargetB", 201,
                overflow_time + timedelta(seconds=5),
            )
            app._process_lead_sync(
                -10081002, links["b"], "LimitTargetB", 202,
                overflow_time + timedelta(seconds=6),
            )
            with Session.begin() as s:
                app._set_worker_global_lead_limit_tx(s, target_id, 12)
            with Session() as s:
                state_b = s.scalar(select(WorkerOfferLeadLimit).where(
                    WorkerOfferLeadLimit.worker_id == target_id,
                    WorkerOfferLeadLimit.offer_id == offer_b_id,
                ))
                assert state_b is not None and state_b.max_leads == 12
                assert state_b.reached_at is None
            with Session.begin() as s:
                lowered = app._set_worker_global_lead_limit_tx(s, target_id, 1)
            assert lowered["newly_reached"] >= 2
            with Session.begin() as s:
                app._set_worker_global_lead_limit_tx(s, target_id, 20)
            with Session() as s:
                state_a = s.scalar(select(WorkerOfferLeadLimit).where(
                    WorkerOfferLeadLimit.worker_id == target_id,
                    WorkerOfferLeadLimit.offer_id == offer_a_id,
                ))
                state_b = s.scalar(select(WorkerOfferLeadLimit).where(
                    WorkerOfferLeadLimit.worker_id == target_id,
                    WorkerOfferLeadLimit.offer_id == offer_b_id,
                ))
                state_c = s.scalar(select(WorkerOfferLeadLimit).where(
                    WorkerOfferLeadLimit.worker_id == target_id,
                    WorkerOfferLeadLimit.offer_id == offer_c_id,
                ))
                assert state_a is not None and state_a.max_leads == 3
                assert state_b is not None and state_b.max_leads == 1
                assert state_b.reached_count == 2 and state_b.reached_at is not None
                assert state_c is not None and state_c.max_leads == 1
                assert state_c.reached_count == 1 and state_c.reached_at is not None

            app._process_lead_sync(
                -10081002, links["b"], "LimitTargetB", 203,
                overflow_time + timedelta(seconds=7),
            )
            with Session() as s:
                assert _accepted_count(s, target_id, offer_b_id) == 2
                assert _overflow_count(s, target_id, offer_b_id) == (1, 1)

            # Removing the global rule deletes only unreached states. Reached
            # projects keep their frozen limits and remain blocked.
            with Session.begin() as s:
                cleared = app._set_worker_global_lead_limit_tx(s, target_id, None)
            assert cleared["preserved_reached"] >= 3
            with Session() as s:
                assert s.scalar(select(WorkerLeadLimit).where(
                    WorkerLeadLimit.worker_id == target_id
                )) is None
                assert s.scalar(select(func.count(WorkerOfferLeadLimit.id)).where(
                    WorkerOfferLeadLimit.worker_id == target_id,
                    WorkerOfferLeadLimit.reached_at.is_not(None),
                )) >= 3

                snapshot = app._get_worker_lead_limit_project_rows(
                    s, target_id, page=0, per_page=10
                )
                row_a = next(
                    row for row in snapshot["rows"]
                    if int(row["offer_id"]) == offer_a_id
                )
                assert row_a["limit"] == 3 and row_a["reached"] is True
                assert row_a["overflow_users"] == 3
                assert row_a["overflow_events"] == 4

            view_text, view_markup = app._build_admin_worker_lead_limits_view(
                target_id, page=0, source_page=2
            )
            assert "Свыше лимита поступило" in view_text
            assert "Reached project" in view_text
            assert "заявок от" in view_text
            callbacks = {
                button.callback_data
                for row in view_markup.inline_keyboard
                for button in row
            }
            assert f"adm_wll_s:{target_id}:page:0:pg:2" in callbacks
            assert f"adm_w:{target_id}:pg:2" in callbacks

            # Four requests arriving together cannot cross a limit of three.
            # The per-offer row is the serialization point on PostgreSQL; the
            # SQLite retry path must preserve the same invariant in tests.
            with Session.begin() as s:
                race_worker = Worker(
                    tg_id=81003,
                    username="race",
                    display_name="Race worker",
                    is_approved=True,
                    is_blocked=False,
                )
                race_offer = Offer(
                    title="Concurrent project",
                    channel_id=-10081004,
                    price_uah=10_00,
                    description="",
                    is_open=True,
                )
                s.add_all([race_worker, race_offer])
                s.flush()
                race_worker_id = int(race_worker.id)
                race_offer_id = int(race_offer.id)
                race_link = "https://t.me/+LimitConcurrent"
                s.add(WorkerOfferLink(
                    worker_id=race_worker_id,
                    offer_id=race_offer_id,
                    invite_link=race_link,
                    invite_code="LimitConcurrent",
                    link_name="Concurrent",
                ))
            with Session.begin() as s:
                app._set_worker_global_lead_limit_tx(s, race_worker_id, 3)

            gate = Barrier(5)

            def _concurrent_request(user_id: int, seconds: int):
                gate.wait()
                return app._process_lead_sync(
                    -10081004,
                    race_link,
                    "LimitConcurrent",
                    user_id,
                    overflow_time + timedelta(seconds=seconds),
                    raise_on_failure=True,
                )

            with ThreadPoolExecutor(max_workers=4) as executor:
                futures = [
                    executor.submit(_concurrent_request, user_id, seconds)
                    for user_id, seconds in (
                        (401, 20),
                        (402, 21),
                        (403, 22),
                        (404, 23),
                    )
                ]
                gate.wait()
                concurrent_results = [future.result() for future in futures]
            accepted_concurrent = sum(
                1
                for row in concurrent_results
                if row[:2] == (race_offer_id, race_worker_id)
            )
            assert accepted_concurrent == 3, concurrent_results
            with Session() as s:
                assert _accepted_count(s, race_worker_id, race_offer_id) == 3
                assert _overflow_count(s, race_worker_id, race_offer_id) == (1, 1)
                assert int(s.scalar(select(func.count(WorkerNotification.id)).where(
                    WorkerNotification.worker_id == race_worker_id,
                    WorkerNotification.category.like("lead_limit_reached:%"),
                )) or 0) == 1

            # Full offer deletion includes the per-offer limit state in its
            # destructive snapshot and removes it explicitly.
            with Session.begin() as s:
                deletion = app._delete_offer_fully_tx(s, race_offer_id)
            assert deletion["stats"]["worker_offer_lead_limits"] == 1
            with Session() as s:
                assert s.get(Offer, race_offer_id) is None
                assert s.scalar(select(WorkerOfferLeadLimit).where(
                    WorkerOfferLeadLimit.offer_id == race_offer_id
                )) is None
        finally:
            app.session = original_app_session
            db_module.session = original_db_session
            engine.dispose()

    print("OK: worker lead-limit checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
