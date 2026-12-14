"""Regression checks for join-request lead attribution.

Uses a disposable SQLite database.  It verifies that a request is counted by
Telegram's event timestamp, not the moment the bot happens to process it.
"""

from __future__ import annotations

import asyncio
import inspect
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from sqlalchemy import create_engine, event, func, select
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
    OfferWorkerFinal,
    OfferWorkerFinalLead,
    Worker,
    WorkerOfferLink,
)
from stats_service import build_worker_total_snapshot
from utils import normalize_datetime_for_db


WORKER_HIDDEN_TECHNICAL_TERMS = (
    "пересеч",
    "атрибуц",
    "разбивк",
    "последней ссылк",
    "финальн",
)


def _assert_worker_view_has_no_attribution_terms(text: str) -> None:
    normalized = (text or "").casefold()
    assert all(term not in normalized for term in WORKER_HIDDEN_TECHNICAL_TERMS)


class FakeBot:
    def __init__(self) -> None:
        self.revoked: list[tuple[int, str]] = []

    async def revoke_chat_invite_link(self, *, chat_id: int, invite_link: str):
        self.revoked.append((chat_id, invite_link))


def _check_untracked_event_migration(temp_dir: str) -> None:
    """Verify the migration can preserve old audit rows and add external ones."""
    legacy_engine = create_engine(
        f"sqlite:///{Path(temp_dir) / 'legacy_attribution_events.sqlite3'}",
        future=True,
    )
    try:
        with legacy_engine.begin() as connection:
            connection.exec_driver_sql("""
                CREATE TABLE lead_attribution_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_tg_id BIGINT NOT NULL,
                    source_channel_id BIGINT NOT NULL,
                    previous_offer_id INTEGER,
                    previous_worker_id INTEGER,
                    previous_invite_link TEXT NOT NULL DEFAULT '',
                    new_offer_id INTEGER NOT NULL,
                    new_worker_id INTEGER NOT NULL,
                    new_invite_link TEXT NOT NULL DEFAULT '',
                    occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP
                )
            """)
            connection.exec_driver_sql("""
                INSERT INTO lead_attribution_events(
                    user_tg_id, source_channel_id,
                    previous_offer_id, previous_worker_id, previous_invite_link,
                    new_offer_id, new_worker_id, new_invite_link
                ) VALUES (1, -1001, 10, 20, 'old-link', 11, 21, 'new-link')
            """)

        original_engine = db_module.engine
        try:
            db_module.engine = legacy_engine
            db_module._migrate_lead_attribution_events_untracked()
        finally:
            db_module.engine = original_engine

        with legacy_engine.begin() as connection:
            columns = {
                row[1]: row
                for row in connection.exec_driver_sql(
                    "PRAGMA table_info(lead_attribution_events)"
                ).fetchall()
            }
            assert columns["new_offer_id"][3] == 0
            assert columns["new_worker_id"][3] == 0
            assert "attribution_kind" in columns
            connection.exec_driver_sql("""
                INSERT INTO lead_attribution_events(
                    user_tg_id, source_channel_id,
                    new_offer_id, new_worker_id, new_invite_link, attribution_kind
                ) VALUES (2, -1001, NULL, NULL, 'external-link', 'untracked')
            """)
            rows = connection.exec_driver_sql("""
                SELECT previous_offer_id, new_offer_id, new_worker_id, attribution_kind
                FROM lead_attribution_events ORDER BY id
            """).fetchall()
            assert rows == [(10, 11, 21, "tracked"), (None, None, None, "untracked")]
    finally:
        legacy_engine.dispose()


def _check_lead_observation_migration(temp_dir: str) -> None:
    """Existing leads receive a safe ordering timestamp without moving dates."""
    legacy_engine = create_engine(
        f"sqlite:///{Path(temp_dir) / 'legacy_lead_observation.sqlite3'}",
        future=True,
    )
    try:
        with legacy_engine.begin() as connection:
            connection.exec_driver_sql("""
                CREATE TABLE leads (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    created_at DATETIME
                )
            """)
            connection.exec_driver_sql(
                "INSERT INTO leads(created_at) VALUES ('2026-07-20 10:15:00')"
            )
        original_engine = db_module.engine
        try:
            db_module.engine = legacy_engine
            db_module._migrate_leads_add_attribution_observed_at()
            db_module._migrate_leads_add_attribution_observed_at()
        finally:
            db_module.engine = original_engine
        with legacy_engine.begin() as connection:
            columns = {
                row[1]
                for row in connection.exec_driver_sql("PRAGMA table_info(leads)").fetchall()
            }
            assert "attribution_observed_at" in columns
            created_at, observed_at = connection.exec_driver_sql(
                "SELECT created_at, attribution_observed_at FROM leads"
            ).one()
            assert str(created_at) == str(observed_at)
    finally:
        legacy_engine.dispose()


def main() -> int:
    postgres_migration_source = inspect.getsource(
        db_module._ensure_postgresql_wide_columns
    )
    assert "ADD COLUMN IF NOT EXISTS attribution_observed_at TIMESTAMPTZ" in postgres_migration_source
    assert "SET attribution_observed_at = created_at" in postgres_migration_source
    with TemporaryDirectory() as temp_dir:
        engine = create_engine(f"sqlite:///{Path(temp_dir) / 'join_request_check.sqlite3'}", future=True)
        Session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
        Base.metadata.create_all(engine)
        _check_untracked_event_migration(temp_dir)
        _check_lead_observation_migration(temp_dir)

        request_at = datetime(2026, 7, 22, 10, 0, tzinfo=timezone.utc)
        stop_at = request_at + timedelta(minutes=1)
        invite_link = "https://t.me/+JoinRequestCheck"
        overlap_links = [
            "https://t.me/+OverlapFirst",
            "https://t.me/+OverlapSecond",
            "https://t.me/+OverlapThird",
        ]
        own_links = [
            "https://t.me/+OwnLinkA",
            "https://t.me/+OwnLinkB",
            "https://t.me/+OwnLinkC",
        ]
        inactive_link = "https://t.me/+InactiveWorker"

        with Session.begin() as s:
            worker = Worker(
                tg_id=501,
                username="worker",
                display_name="Worker",
                is_approved=True,
                is_blocked=False,
            )
            offer = Offer(
                title="Hard stop cutoff",
                channel_id=-100501,
                price_uah=10_000,
                description="",
                is_open=True,
            )
            s.add_all([worker, offer])
            s.flush()
            s.add(WorkerOfferLink(
                worker_id=worker.id,
                offer_id=offer.id,
                invite_link=invite_link,
                invite_code="JoinRequestCheck",
                link_name="Worker 1",
            ))

            overlap_offer = Offer(
                title="Audience overlap",
                channel_id=-100502,
                price_uah=10_000,
                description="",
                is_open=True,
            )
            overlap_workers = [
                Worker(
                    tg_id=510 + index,
                    username=f"overlap{index}",
                    display_name=f"Overlap {index}",
                    is_approved=True,
                    is_blocked=False,
                )
                for index in range(1, 4)
            ]
            s.add_all([overlap_offer, *overlap_workers])
            s.flush()
            for index, overlap_worker in enumerate(overlap_workers, start=1):
                s.add(WorkerOfferLink(
                    worker_id=overlap_worker.id,
                    offer_id=overlap_offer.id,
                    invite_link=overlap_links[index - 1],
                    invite_code=f"Overlap{index}",
                    link_name=f"Worker {index}",
                ))
            inactive_worker = Worker(
                tg_id=515,
                username="inactive_worker",
                display_name="Inactive worker",
                is_approved=True,
                is_blocked=True,
            )
            s.add(inactive_worker)
            s.flush()
            s.add(WorkerOfferLink(
                worker_id=inactive_worker.id,
                offer_id=overlap_offer.id,
                invite_link=inactive_link,
                invite_code="InactiveWorker",
                link_name="Inactive worker",
            ))
            cross_offer_worker = Worker(
                tg_id=514,
                username="cross_offer",
                display_name="Cross offer",
                is_approved=True,
                is_blocked=False,
            )
            cross_offer = Offer(
                title="Audience overlap destination",
                channel_id=-100502,
                price_uah=10_000,
                description="",
                is_open=True,
            )
            s.add_all([cross_offer_worker, cross_offer])
            s.flush()
            s.add(WorkerOfferLink(
                worker_id=cross_offer_worker.id,
                offer_id=cross_offer.id,
                invite_link="https://t.me/+CrossOffer",
                invite_code="CrossOffer",
                link_name="Cross offer worker",
            ))

            own_worker = Worker(
                tg_id=517,
                username="own_links",
                display_name="Own links worker",
                is_approved=True,
                is_blocked=False,
            )
            own_offer = Offer(
                title="One worker multiple links",
                channel_id=-100503,
                price_uah=12_000,
                description="",
                is_open=True,
            )
            s.add_all([own_worker, own_offer])
            s.flush()
            for index, own_link in enumerate(own_links, start=1):
                s.add(WorkerOfferLink(
                    worker_id=own_worker.id,
                    offer_id=own_offer.id,
                    invite_link=own_link,
                    invite_code=f"OwnLink{index}",
                    link_name=f"Own link {index}",
                ))

            idempotent_worker = Worker(
                tg_id=518,
                username="idempotent_worker",
                display_name="Idempotent worker",
                is_approved=True,
                is_blocked=False,
            )
            idempotent_offer = Offer(
                title="Idempotent attribution",
                channel_id=-100504,
                price_uah=100,
                description="",
                is_open=True,
            )
            s.add_all([idempotent_worker, idempotent_offer])
            s.flush()
            idempotent_link = "https://t.me/+IdempotentLink"
            s.add(WorkerOfferLink(
                worker_id=idempotent_worker.id,
                offer_id=idempotent_offer.id,
                invite_link=idempotent_link,
                invite_code="IdempotentLink",
                link_name="Idempotent link",
            ))

            ordering_offer = Offer(
                title="Out-of-order attribution",
                channel_id=-100506,
                price_uah=100,
                description="",
                is_open=True,
            )
            ordering_workers = [
                Worker(
                    tg_id=520,
                    username="ordering_a",
                    display_name="Ordering A",
                    is_approved=True,
                    is_blocked=False,
                    fixed_price_uah=200,
                ),
                Worker(
                    tg_id=521,
                    username="ordering_b",
                    display_name="Ordering B",
                    is_approved=True,
                    is_blocked=False,
                    fixed_price_uah=400,
                ),
            ]
            s.add_all([ordering_offer, *ordering_workers])
            s.flush()
            ordering_links = [
                "https://t.me/+OrderingA",
                "https://t.me/+OrderingASecond",
                "https://t.me/+OrderingB",
            ]
            s.add_all([
                WorkerOfferLink(
                    worker_id=ordering_workers[0].id,
                    offer_id=ordering_offer.id,
                    invite_link=ordering_links[0],
                    invite_code="OrderingA",
                    link_name="Ordering A first",
                ),
                WorkerOfferLink(
                    worker_id=ordering_workers[0].id,
                    offer_id=ordering_offer.id,
                    invite_link=ordering_links[1],
                    invite_code="OrderingASecond",
                    link_name="Ordering A second",
                ),
                WorkerOfferLink(
                    worker_id=ordering_workers[1].id,
                    offer_id=ordering_offer.id,
                    invite_link=ordering_links[2],
                    invite_code="OrderingB",
                    link_name="Ordering B",
                ),
            ])

            legacy_worker = Worker(
                tg_id=519,
                username="legacy_worker",
                display_name="Legacy worker",
                is_approved=True,
                is_blocked=False,
            )
            legacy_old_offer = Offer(
                title="Legacy incomplete final",
                channel_id=-100505,
                price_uah=100,
                description="",
                is_open=False,
                stop_at=request_at - timedelta(minutes=1),
            )
            legacy_new_offer = Offer(
                title="Legacy destination",
                channel_id=-100505,
                price_uah=100,
                description="",
                is_open=True,
            )
            s.add_all([legacy_worker, legacy_old_offer, legacy_new_offer])
            s.flush()
            legacy_old_link = "https://t.me/+LegacyOld"
            legacy_new_link = "https://t.me/+LegacyNew"
            s.add_all([
                WorkerOfferLink(
                    worker_id=legacy_worker.id,
                    offer_id=legacy_old_offer.id,
                    invite_link=legacy_old_link,
                    invite_code="LegacyOld",
                    link_name="Legacy old",
                ),
                WorkerOfferLink(
                    worker_id=legacy_worker.id,
                    offer_id=legacy_new_offer.id,
                    invite_link=legacy_new_link,
                    invite_code="LegacyNew",
                    link_name="Legacy new",
                ),
                Lead(
                    offer_id=legacy_old_offer.id,
                    worker_id=legacy_worker.id,
                    user_tg_id=9050,
                    source_channel_id=legacy_old_offer.channel_id,
                    invited_by_link=legacy_old_link,
                    invited_by_code="LegacyOld",
                    worker_price_uah=100,
                    created_at=request_at - timedelta(minutes=2),
                ),
                OfferWorkerFinal(
                    offer_id=legacy_old_offer.id,
                    worker_id=legacy_worker.id,
                    raw_leads=3,
                    final_earned_cents=300,
                    snapshot_complete=False,
                ),
            ])

        original_session = app.session
        original_db_session = db_module.session
        app.session = lambda: Session()
        db_module.session = lambda: Session()
        try:
            # A repeated source is still the newest observed source even though
            # its immutable counted date/rate stay unchanged. Delayed events
            # must therefore lose both across links of one worker and across
            # different workers.
            ordering_start = request_at + timedelta(hours=2)
            for user_id, delayed_link, delayed_code in (
                (9060, ordering_links[1], "OrderingASecond"),
                (9061, ordering_links[2], "OrderingB"),
            ):
                assert app._process_lead_sync(
                    -100506, ordering_links[0], "OrderingA", user_id, ordering_start
                )[:2] == (ordering_offer.id, ordering_workers[0].id)
                assert app._process_lead_sync(
                    -100506,
                    ordering_links[0],
                    "OrderingA",
                    user_id,
                    ordering_start + timedelta(minutes=20),
                ) == (None, None)
                assert app._process_lead_sync(
                    -100506,
                    delayed_link,
                    delayed_code,
                    user_id,
                    ordering_start + timedelta(minutes=10),
                ) == (None, None)
            with Session() as s:
                ordered_leads = list(s.scalars(
                    select(Lead)
                    .where(Lead.offer_id == ordering_offer.id)
                    .order_by(Lead.user_tg_id.asc())
                ).all())
                assert len(ordered_leads) == 2
                assert all(row.worker_id == ordering_workers[0].id for row in ordered_leads)
                assert all(row.invited_by_link == ordering_links[0] for row in ordered_leads)
                assert all(row.worker_price_uah == 200 for row in ordered_leads)
                assert all(
                    normalize_datetime_for_db(row.created_at)
                    == normalize_datetime_for_db(ordering_start)
                    for row in ordered_leads
                )
                assert all(
                    normalize_datetime_for_db(row.attribution_observed_at)
                    == normalize_datetime_for_db(ordering_start + timedelta(minutes=20))
                    for row in ordered_leads
                )
                assert app._get_worker_effective_pricing_by_offer(
                    s,
                    ordering_workers[0].id,
                    offer_ids=[ordering_offer.id],
                )[ordering_offer.id]["amount_cents"] == 400
                assert int(s.scalar(select(func.count(LeadAttributionEvent.id)).where(
                    LeadAttributionEvent.user_tg_id.in_((9060, 9061)),
                )) or 0) == 0

            # Reapplying the same attribution is idempotent even if the
            # current rate or wall-clock day changed after the first event.
            idempotent_at = request_at + timedelta(minutes=20)
            assert app._process_lead_sync(
                -100504,
                idempotent_link,
                "IdempotentLink",
                9051,
                idempotent_at,
                "uk",
            )[:2] == (idempotent_offer.id, idempotent_worker.id)
            with Session.begin() as s:
                s.get(Offer, idempotent_offer.id).price_uah = 200
            duplicate_result = app._process_lead_sync(
                -100504,
                idempotent_link,
                "IdempotentLink",
                9051,
                idempotent_at + timedelta(days=1),
                "en",
            )
            assert duplicate_result == (None, None)
            with Session() as s:
                immutable_lead = s.scalar(select(Lead).where(
                    Lead.user_tg_id == 9051,
                    Lead.source_channel_id == -100504,
                ))
                assert immutable_lead is not None
                assert immutable_lead.worker_price_uah == 100
                assert immutable_lead.language_code == "uk"
                assert normalize_datetime_for_db(
                    immutable_lead.created_at
                ) == normalize_datetime_for_db(idempotent_at)
                assert normalize_datetime_for_db(
                    immutable_lead.attribution_observed_at
                ) == normalize_datetime_for_db(idempotent_at + timedelta(days=1))
                assert int(s.scalar(select(func.count(LeadAttributionEvent.id)).where(
                    LeadAttributionEvent.user_tg_id == 9051,
                )) or 0) == 0

            # external -> tracked in the same Telegram second is one real
            # transition. A technical replay of the tracked event must not
            # create a second intersection row.
            equal_second_at = idempotent_at + timedelta(minutes=1)
            assert app._process_lead_sync(
                -100504,
                "https://t.me/+IdempotentExternal",
                "IdempotentExternal",
                9052,
                equal_second_at,
            )[:2] == (None, None)
            assert app._process_lead_sync(
                -100504,
                idempotent_link,
                "IdempotentLink",
                9052,
                equal_second_at,
            )[:2] == (idempotent_offer.id, idempotent_worker.id)
            assert app._process_lead_sync(
                -100504,
                idempotent_link,
                "IdempotentLink",
                9052,
                equal_second_at,
            ) == (None, None)
            with Session() as s:
                equal_second_events = list(s.scalars(
                    select(LeadAttributionEvent)
                    .where(LeadAttributionEvent.user_tg_id == 9052)
                    .order_by(LeadAttributionEvent.id.asc())
                ).all())
                assert [row.attribution_kind for row in equal_second_events] == [
                    "untracked", "tracked",
                ]

            # An incomplete legacy final wins over the remaining live rows.
            # Moving its last materialized row to a new project must preserve
            # the old project's saved 3 leads / 300 cents.
            assert app._process_lead_sync(
                -100505,
                legacy_new_link,
                "LegacyNew",
                9050,
                request_at,
                "uk",
            )[:2] == (legacy_new_offer.id, legacy_worker.id)
            with Session() as s:
                legacy_final = s.scalar(select(OfferWorkerFinal).where(
                    OfferWorkerFinal.offer_id == legacy_old_offer.id,
                    OfferWorkerFinal.worker_id == legacy_worker.id,
                ))
                assert legacy_final is not None
                assert legacy_final.raw_leads == 3
                assert legacy_final.final_earned_cents == 300
                assert legacy_final.snapshot_complete is False
                assert int(s.scalar(select(func.count(OfferWorkerFinalLead.id)).where(
                    OfferWorkerFinalLead.offer_id == legacy_old_offer.id,
                )) or 0) == 0
                assert app._get_effective_worker_leads(
                    s, legacy_old_offer.id, legacy_worker.id
                ) == 3
                assert app._get_worker_effective_pricing_by_offer(
                    s, legacy_worker.id, offer_ids=[legacy_old_offer.id]
                )[legacy_old_offer.id]["amount_cents"] == 300

            # A request received while the offer is open becomes a lead.
            result = app._process_lead_sync(
                -100501,
                invite_link,
                "JoinRequestCheck",
                9001,
                request_at,
                "de-DE",
            )
            assert result[0] is not None and result[1] is not None

            # Stopping the offer freezes the already recorded lead. From this
            # point on, receiving a Telegram update must never change it.
            with Session.begin() as s:
                closed_offer = s.get(Offer, offer.id)
                closed_offer.is_open = False
                closed_offer.stop_at = stop_at
                app._freeze_offer_worker_finals(s, offer.id)

            with Session() as s:
                lead = s.scalar(select(Lead).where(Lead.user_tg_id == 9001))
                assert lead is not None
                assert lead.language_code == "de-de"
                assert normalize_datetime_for_db(lead.created_at) == normalize_datetime_for_db(request_at)
                assert app._get_effective_worker_leads(s, offer.id, worker.id) == 1
                frozen = s.scalar(select(OfferWorkerFinalLead).where(
                    OfferWorkerFinalLead.offer_id == offer.id,
                    OfferWorkerFinalLead.user_tg_id == 9001,
                ))
                assert frozen is not None and frozen.language_code == "de-de"

            # Even a Telegram event dated before stop_at is ignored if it is
            # delivered after the offer was closed: closed is a hard cutoff.
            delayed_result = app._process_lead_sync(
                -100501,
                invite_link,
                "JoinRequestCheck",
                9002,
                request_at + timedelta(seconds=30),
            )
            assert delayed_result == (None, None)

            # Naturally, events dated after stop_at are ignored as well.
            late_result = app._process_lead_sync(
                -100501,
                invite_link,
                "JoinRequestCheck",
                9005,
                stop_at + timedelta(seconds=1),
            )
            assert late_result == (None, None)

            # The same person can use several links in one channel.  Only the
            # last request remains a lead; each genuine reassignment is kept
            # in the audit history for the administrator card.
            overlap_times = [request_at + timedelta(minutes=index) for index in range(3)]
            for index, overlap_link in enumerate(overlap_links):
                result = app._process_lead_sync(
                    -100502,
                    overlap_link,
                    f"Overlap{index + 1}",
                    9003,
                    overlap_times[index],
                )
                assert result[0] is not None and result[1] is not None

            stale_result = app._process_lead_sync(
                -100502,
                overlap_links[0],
                "Overlap1",
                9003,
                overlap_times[0],
            )
            assert stale_result == (None, None)

            # The audit also distinguishes a transfer between different
            # offers that use the same Telegram channel.
            app._process_lead_sync(
                -100502, overlap_links[0], "Overlap1", 9004, overlap_times[0]
            )
            app._process_lead_sync(
                -100502, "https://t.me/+CrossOffer", "CrossOffer", 9004, overlap_times[1]
            )

            # A newer request via an invite link that is not owned by the bot
            # removes the former worker attribution instead of leaving a
            # phantom lead in the statistics.
            external_link = "https://t.me/+ExternalAdminLink"
            app._process_lead_sync(
                -100502, overlap_links[0], "Overlap1", 9006, overlap_times[0]
            )
            removed_result = app._process_lead_sync(
                -100502, external_link, "ExternalAdminLink", 9006, overlap_times[2]
            )
            assert removed_result == (None, None, overlap_offer.id, overlap_workers[0].id)

            # Telegram can omit invite_link for a newer public/manual request.
            # It is still untracked and must clear the old worker ownership.
            app._process_lead_sync(
                -100502, overlap_links[1], "Overlap2", 9008, overlap_times[0]
            )
            no_link_result = app._process_lead_sync(
                -100502, "", "", 9008, overlap_times[2]
            )
            assert no_link_result == (None, None, overlap_offer.id, overlap_workers[1].id)

            # An external request can arrive before an older tracked update.
            # Its audit barrier prevents the stale update from being added
            # later, while a genuinely newer tracked request is allowed.
            app._process_lead_sync(
                -100502, external_link, "ExternalAdminLink", 9007, overlap_times[2]
            )
            stale_tracked_result = app._process_lead_sync(
                -100502, overlap_links[0], "Overlap1", 9007, overlap_times[1]
            )
            assert stale_tracked_result == (None, None)
            fresh_tracked_result = app._process_lead_sync(
                -100502,
                overlap_links[0],
                "Overlap1",
                9007,
                overlap_times[2] + timedelta(minutes=1),
            )
            assert fresh_tracked_result[0] == overlap_offer.id
            assert fresh_tracked_result[1] == overlap_workers[0].id

            # A blocked traffer's old link must not receive the lead.  It is
            # nevertheless retained as the latest audit source for the admin,
            # while removing the older active attribution from worker totals.
            app._process_lead_sync(
                -100502, overlap_links[0], "Overlap1", 9009, overlap_times[0]
            )
            inactive_result = app._process_lead_sync(
                -100502, inactive_link, "InactiveWorker", 9009, overlap_times[2]
            )
            assert inactive_result == (
                None,
                None,
                overlap_offer.id,
                overlap_workers[0].id,
            )

            # Several links of one traffer must still compete for one current
            # attribution per Telegram user.  The link-to-link audit remains
            # exact and keeps unique users separate from transfer events.
            own_times = [request_at + timedelta(minutes=10 + index) for index in range(4)]
            app._process_lead_sync(-100503, own_links[0], "OwnLink1", 9020, own_times[0])
            app._process_lead_sync(-100503, own_links[1], "OwnLink2", 9020, own_times[1])
            app._process_lead_sync(-100503, own_links[0], "OwnLink1", 9020, own_times[2])
            app._process_lead_sync(-100503, own_links[0], "OwnLink1", 9021, own_times[0])
            app._process_lead_sync(-100503, own_links[1], "OwnLink2", 9021, own_times[1])
            app._process_lead_sync(-100503, own_links[0], "OwnLink1", 9022, own_times[0])
            app._process_lead_sync(-100503, own_links[2], "OwnLink3", 9022, own_times[3])

            # A first-ever request through a blocked traffer's link is not an
            # audience transfer: there is no previous owner to intersect with.
            # The source can remain in the audit watermark, but it must not
            # change administrator overlap summaries or directed pairs.
            with Session() as s:
                summary_before_first_inactive = app._get_offer_audience_overlap_summary(
                    s, overlap_offer.id, overlap_offer.channel_id
                )
                pairs_before_first_inactive = app._get_offer_audience_overlap_pairs(
                    s, overlap_offer.id, page=0, per_page=10
                )
            first_inactive_result = app._process_lead_sync(
                -100502,
                inactive_link,
                "InactiveWorker",
                9010,
                overlap_times[2] + timedelta(minutes=2),
            )
            assert first_inactive_result == (None, None, None, None)
            with Session() as s:
                first_inactive_event = s.scalar(
                    select(LeadAttributionEvent)
                    .where(LeadAttributionEvent.user_tg_id == 9010)
                    .order_by(LeadAttributionEvent.id.desc())
                )
                assert first_inactive_event is not None
                assert first_inactive_event.attribution_kind == "inactive_owner"
                assert first_inactive_event.previous_offer_id is None
                assert first_inactive_event.previous_worker_id is None
                assert first_inactive_event.new_offer_id == overlap_offer.id
                assert first_inactive_event.new_worker_id == inactive_worker.id
                assert s.scalar(select(Lead.id).where(Lead.user_tg_id == 9010)) is None
                assert app._get_offer_audience_overlap_summary(
                    s, overlap_offer.id, overlap_offer.channel_id
                ) == summary_before_first_inactive
                pairs_after_first_inactive = app._get_offer_audience_overlap_pairs(
                    s, overlap_offer.id, page=0, per_page=10
                )
                assert (
                    pairs_after_first_inactive["total_pairs"]
                    == pairs_before_first_inactive["total_pairs"]
                )
                assert pairs_after_first_inactive["rows"] == pairs_before_first_inactive["rows"]

            # The frozen old project can still own the live Lead row. If a
            # newer external request is observed before a tracked link of a
            # new project, the admin audit must show external -> new rather
            # than inventing a direct closed-project -> new-project transfer.
            with Session.begin() as s:
                chain_worker = Worker(
                    tg_id=516,
                    username="chain_worker",
                    display_name="Chain worker",
                    is_approved=True,
                    is_blocked=False,
                )
                chain_offer = Offer(
                    title="After external",
                    channel_id=-100501,
                    price_uah=11_000,
                    description="",
                    is_open=True,
                )
                s.add_all([chain_worker, chain_offer])
                s.flush()
                chain_link = "https://t.me/+AfterExternal"
                s.add(WorkerOfferLink(
                    worker_id=chain_worker.id,
                    offer_id=chain_offer.id,
                    invite_link=chain_link,
                    invite_code="AfterExternal",
                    link_name="After external",
                ))

            chain_external_link = "https://t.me/+ChainExternal"
            chain_external_at = stop_at + timedelta(minutes=1)
            chain_external_result = app._process_lead_sync(
                -100501,
                chain_external_link,
                "ChainExternal",
                9001,
                chain_external_at,
            )
            assert chain_external_result == (None, None, None, None)
            chain_tracked_result = app._process_lead_sync(
                -100501,
                chain_link,
                "AfterExternal",
                9001,
                chain_external_at + timedelta(minutes=1),
            )
            assert chain_tracked_result[0] == chain_offer.id
            assert chain_tracked_result[1] == chain_worker.id
            assert chain_tracked_result[2] is None
            assert chain_tracked_result[3] is None
            with Session() as s:
                chain_events = s.scalars(
                    select(LeadAttributionEvent)
                    .where(LeadAttributionEvent.user_tg_id == 9001)
                    .order_by(LeadAttributionEvent.id.asc())
                ).all()
                assert len(chain_events) == 2
                assert chain_events[0].attribution_kind == "untracked"
                assert chain_events[0].previous_offer_id is None
                assert chain_events[0].new_offer_id is None
                assert chain_events[1].attribution_kind == "tracked"
                assert chain_events[1].previous_offer_id is None
                assert chain_events[1].previous_worker_id is None
                assert chain_events[1].previous_invite_link == chain_external_link
                assert chain_events[1].new_offer_id == chain_offer.id
                assert chain_events[1].new_worker_id == chain_worker.id
                assert not any(
                    event_row.previous_offer_id == offer.id
                    and event_row.new_offer_id == chain_offer.id
                    for event_row in chain_events
                )
                assert app._get_effective_worker_leads(s, offer.id, worker.id) == 1
                chain_summary = app._get_offer_audience_overlap_summary(
                    s, chain_offer.id, chain_offer.channel_id
                )
                assert chain_summary["incoming_users"] == 1
                assert chain_summary["incoming_events"] == 1
                chain_pairs = app._get_offer_audience_overlap_pairs(
                    s, chain_offer.id, page=0, per_page=10
                )
                assert chain_pairs["total_pairs"] == 1
                assert chain_pairs["rows"][0]["direction"] == "incoming"
                assert chain_pairs["rows"][0]["previous_offer_id"] is None
                assert chain_pairs["rows"][0]["previous_worker_id"] is None
                assert chain_pairs["rows"][0]["new_worker_id"] == chain_worker.id

            with Session() as s:
                current_leads = s.scalars(
                    select(Lead).where(Lead.offer_id == overlap_offer.id, Lead.user_tg_id == 9003)
                ).all()
                assert len(current_leads) == 1
                assert current_leads[0].worker_id == overlap_workers[2].id
                assert current_leads[0].invited_by_link == overlap_links[2]
                assert s.scalar(select(Lead).where(Lead.user_tg_id == 9006)) is None
                assert s.scalar(select(Lead).where(Lead.user_tg_id == 9008)) is None
                assert s.scalar(select(Lead).where(Lead.user_tg_id == 9007)) is not None
                assert s.scalar(select(Lead).where(Lead.user_tg_id == 9009)) is None

                events = s.scalars(
                    select(LeadAttributionEvent).where(LeadAttributionEvent.user_tg_id == 9003)
                ).all()
                assert len(events) == 2
                external_event = s.scalar(
                    select(LeadAttributionEvent)
                    .where(LeadAttributionEvent.user_tg_id == 9006)
                    .order_by(LeadAttributionEvent.id.desc())
                )
                assert external_event is not None
                assert external_event.attribution_kind == "untracked"
                assert external_event.previous_offer_id == overlap_offer.id
                assert external_event.previous_worker_id == overlap_workers[0].id
                assert external_event.new_offer_id is None
                assert external_event.new_worker_id is None
                external_to_tracked = s.scalar(
                    select(LeadAttributionEvent)
                    .where(
                        LeadAttributionEvent.user_tg_id == 9007,
                        LeadAttributionEvent.attribution_kind == "tracked",
                    )
                    .order_by(LeadAttributionEvent.id.desc())
                )
                assert external_to_tracked is not None
                assert external_to_tracked.previous_offer_id is None
                assert external_to_tracked.previous_worker_id is None
                assert external_to_tracked.previous_invite_link == external_link
                assert external_to_tracked.new_offer_id == overlap_offer.id
                assert external_to_tracked.new_worker_id == overlap_workers[0].id
                inactive_event = s.scalar(
                    select(LeadAttributionEvent)
                    .where(LeadAttributionEvent.user_tg_id == 9009)
                    .order_by(LeadAttributionEvent.id.desc())
                )
                assert inactive_event is not None
                assert inactive_event.attribution_kind == "inactive_owner"
                assert inactive_event.previous_offer_id == overlap_offer.id
                assert inactive_event.previous_worker_id == overlap_workers[0].id
                assert inactive_event.new_offer_id == overlap_offer.id
                assert inactive_event.new_worker_id == inactive_worker.id
                materialized_event_ids: list[int] = []

                def _remember_materialized_event(target, _context) -> None:
                    materialized_event_ids.append(int(target.id))

                event.listen(LeadAttributionEvent, "load", _remember_materialized_event)
                try:
                    summary = app._get_offer_audience_overlap_summary(
                        s, overlap_offer.id, overlap_offer.channel_id
                    )
                finally:
                    event.remove(LeadAttributionEvent, "load", _remember_materialized_event)
                # The administrator card must receive aggregate counters from
                # SQL without constructing one ORM object per history event.
                assert materialized_event_ids == []
                assert summary == {
                    "unique_users": 6,
                    "reassignments": 7,
                    "inside_users": 1,
                    "inside_events": 2,
                    "incoming_users": 1,
                    "incoming_events": 1,
                    "outgoing_users": 4,
                    "outgoing_events": 4,
                    "external_users": 2,
                    "external_events": 2,
                    "inactive_owner_users": 1,
                    "inactive_owner_events": 1,
                    "limit_exceeded_users": 0,
                    "limit_exceeded_events": 0,
                }
                pairs = app._get_offer_audience_overlap_pairs(
                    s,
                    overlap_offer.id,
                    page=0,
                    per_page=10,
                )
                assert pairs["total_pairs"] == 7
                observed_pairs = {
                    (
                        row["direction"],
                        row["previous_worker_id"],
                        row["new_worker_id"],
                        row["users"],
                        row["events"],
                    )
                    for row in pairs["rows"]
                }
                assert observed_pairs == {
                    ("inside", overlap_workers[0].id, overlap_workers[1].id, 1, 1),
                    ("inside", overlap_workers[1].id, overlap_workers[2].id, 1, 1),
                    ("outgoing", overlap_workers[0].id, cross_offer_worker.id, 1, 1),
                    ("external", overlap_workers[0].id, None, 1, 1),
                    ("external", overlap_workers[1].id, None, 1, 1),
                    ("incoming", None, overlap_workers[0].id, 1, 1),
                    ("inactive", overlap_workers[0].id, inactive_worker.id, 1, 1),
                }
                cross_summary = app._get_offer_audience_overlap_summary(
                    s, cross_offer.id, cross_offer.channel_id
                )
                assert cross_summary["incoming_users"] == 1
                assert cross_summary["incoming_events"] == 1
                counts = app._get_effective_offer_worker_counts(s, overlap_offer.id)
                assert counts.get(overlap_workers[0].id, 0) == 1
                assert counts.get(overlap_workers[1].id, 0) == 0
                assert counts.get(overlap_workers[2].id, 0) == 1
                # The same effective owners must be shown in «Моя статистика».
                for overlap_worker, expected in zip(overlap_workers, (1, 0, 1)):
                    own_stats = build_worker_total_snapshot(s, overlap_worker.id)
                    assert own_stats["lead_count"] == expected
                    assert own_stats["lead_earned_cents"] == expected * 10_000
                cross_stats = build_worker_total_snapshot(s, cross_offer_worker.id)
                assert cross_stats["lead_count"] == 1
                assert cross_stats["lead_earned_cents"] == 10_000

                worker_three_links = s.scalars(
                    select(WorkerOfferLink).where(
                        WorkerOfferLink.offer_id == overlap_offer.id,
                        WorkerOfferLink.worker_id == overlap_workers[2].id,
                    )
                ).all()
                attribution = app._build_offer_link_attribution_snapshot(
                    s,
                    offer_id=overlap_offer.id,
                    worker_id=overlap_workers[2].id,
                    links_all=worker_three_links,
                )
                assert attribution["current_total"] == 1
                assert attribution["rows_total"] == 1
                assert attribution["breakdown_is_exact"] is True
                links_view = app._render_offer_links(
                    None,
                    overlap_workers[2],
                    overlap_offer.id,
                    force_refresh=True,
                )
                worker_links_text = links_view["text"]
                assert worker_links_text.splitlines().count("Заявок: *1*") == 2
                assert f"`{overlap_links[2]}`" in worker_links_text
                assert f"`{overlap_links[2]}`\nЗаявок: *1*" in worker_links_text
                assert f"`{overlap_links[2]}` —" not in worker_links_text
                _assert_worker_view_has_no_attribution_terms(worker_links_text)

            offer_view = app._build_admin_offer_detail_view(overlap_offer.id)
            assert offer_view is not None
            assert "↻ *Пересечения аудитории*" in offer_view[0]
            assert "├ Из них по неотслеживаемым ссылкам: *2* человек / *2 снятия*" in offer_view[0]
            assert "└ По ссылкам отключённых трафферов: *1* человек / *1 снятие*" in offer_view[0]
            offer_callbacks = {
                button.callback_data
                for row in offer_view[1].inline_keyboard
                for button in row
            }
            assert f"adm_offer_overlaps:{overlap_offer.id}:page:0:r:a:0" in offer_callbacks

            overlap_view = app._build_admin_offer_overlap_view(overlap_offer.id)
            assert overlap_view is not None
            overlap_text = overlap_view[0]
            assert "↻ *Пересечения по трафферам*" in overlap_text
            assert "▤ *Показатели по трафферам*" in overlap_text
            assert "Overlap 1" in overlap_text
            assert "Overlap 2" in overlap_text
            assert "Overlap 3" in overlap_text
            assert "Inactive worker" in overlap_text
            assert "В истории ушло:" in overlap_text
            assert "В истории пришло:" in overlap_text
            assert "Неизвестные и внешние ссылки здесь не учитываются" not in overlap_text
            assert "Неизвестный источник →" not in overlap_text
            overlap_callbacks = {
                button.callback_data
                for row in overlap_view[1].inline_keyboard
                for button in row
            }
            assert f"adm_offer_link_overlaps:{overlap_offer.id}:page:0" in overlap_callbacks

            with Session() as s:
                worker_overlaps = app._get_offer_worker_overlap_rows(
                    s,
                    overlap_offer.id,
                    page=0,
                    per_page=10,
                )
            assert worker_overlaps["total_workers"] == 4
            overlaps_by_worker = {
                int(row["worker_id"]): row
                for row in worker_overlaps["rows"]
            }
            assert overlaps_by_worker[overlap_workers[0].id]["current_leads"] == 1
            assert overlaps_by_worker[overlap_workers[0].id]["outgoing_users"] == 4
            assert overlaps_by_worker[overlap_workers[0].id]["incoming_users"] == 1
            assert overlaps_by_worker[overlap_workers[1].id]["outgoing_users"] == 2
            assert overlaps_by_worker[overlap_workers[1].id]["incoming_users"] == 1
            assert overlaps_by_worker[overlap_workers[2].id]["outgoing_users"] == 0
            assert overlaps_by_worker[overlap_workers[2].id]["incoming_users"] == 1
            assert overlaps_by_worker[inactive_worker.id]["outgoing_users"] == 0
            assert overlaps_by_worker[inactive_worker.id]["incoming_users"] == 0

            with Session() as s:
                own_current_leads = s.scalars(
                    select(Lead)
                    .where(Lead.offer_id == own_offer.id)
                    .order_by(Lead.user_tg_id.asc())
                ).all()
                assert len(own_current_leads) == 3
                assert len({int(lead.user_tg_id) for lead in own_current_leads}) == 3
                assert {
                    int(lead.user_tg_id): str(lead.invited_by_link)
                    for lead in own_current_leads
                } == {
                    9020: own_links[0],
                    9021: own_links[1],
                    9022: own_links[2],
                }
                assert app._get_effective_offer_total_leads(s, own_offer.id) == 3

                own_pairs = app._get_offer_audience_overlap_pairs(
                    s, own_offer.id, page=0, per_page=10
                )
                assert own_pairs["total_pairs"] == 3
                own_pairs_by_links = {
                    (row["previous_invite_link"], row["new_invite_link"]): (
                        row["users"], row["events"]
                    )
                    for row in own_pairs["rows"]
                }
                assert own_pairs_by_links == {
                    (own_links[0], own_links[1]): (2, 2),
                    (own_links[1], own_links[0]): (1, 1),
                    (own_links[0], own_links[2]): (1, 1),
                }

                own_worker_overlaps = app._get_offer_worker_overlap_rows(
                    s, own_offer.id, page=0, per_page=10
                )
                assert own_worker_overlaps["total_workers"] == 1
                own_worker_row = own_worker_overlaps["rows"][0]
                assert own_worker_row["current_leads"] == 3
                assert own_worker_row["outgoing_users"] == 0
                assert own_worker_row["incoming_users"] == 0
                assert own_worker_row["internal_link_users"] == 3
                assert own_worker_row["internal_link_events"] == 4

                own_link_overlaps = app._get_offer_link_overlap_rows(
                    s, own_offer.id, page=0, per_page=10
                )
                assert own_link_overlaps["breakdown_is_exact"] is True
                assert own_link_overlaps["breakdown_source"] == "live"
                assert own_link_overlaps["current_total"] == 3
                assert own_link_overlaps["links_current_total"] == 3
                assert own_link_overlaps["total_links"] == 3
                own_rows_by_link = {
                    str(row["invite_link"]): row
                    for row in own_link_overlaps["rows"]
                }
                assert own_rows_by_link[own_links[0]]["current_leads"] == 1
                assert own_rows_by_link[own_links[0]]["outgoing_users"] == 3
                assert own_rows_by_link[own_links[0]]["outgoing_events"] == 3
                assert own_rows_by_link[own_links[0]]["incoming_users"] == 1
                assert own_rows_by_link[own_links[0]]["incoming_events"] == 1
                assert own_rows_by_link[own_links[1]]["current_leads"] == 1
                assert own_rows_by_link[own_links[1]]["outgoing_users"] == 1
                assert own_rows_by_link[own_links[1]]["incoming_users"] == 2
                assert own_rows_by_link[own_links[2]]["current_leads"] == 1
                assert own_rows_by_link[own_links[2]]["outgoing_users"] == 0
                assert own_rows_by_link[own_links[2]]["incoming_users"] == 1
                assert all(
                    int(row["internal_outgoing_users"]) == int(row["outgoing_users"])
                    and int(row["internal_incoming_users"]) == int(row["incoming_users"])
                    for row in own_rows_by_link.values()
                )
                own_link_pages = [
                    app._get_offer_link_overlap_rows(
                        s, own_offer.id, page=page_number, per_page=2
                    )
                    for page_number in range(2)
                ]
                assert [page_result["page"] for page_result in own_link_pages] == [0, 1]
                assert all(page_result["total_pages"] == 2 for page_result in own_link_pages)
                assert [len(page_result["rows"]) for page_result in own_link_pages] == [2, 1]
                assert {
                    str(row["invite_link"])
                    for page_result in own_link_pages
                    for row in page_result["rows"]
                } == set(own_links)

                # A known link's history includes transfers to external and
                # inactive owners, and arrivals from external administrator links.
                overlap_link_rows = app._get_offer_link_overlap_rows(
                    s, overlap_offer.id, page=0, per_page=10
                )
                overlap_rows_by_link = {
                    str(row["invite_link"]): row
                    for row in overlap_link_rows["rows"]
                }
                assert overlap_rows_by_link[overlap_links[0]]["outgoing_users"] == 4
                assert overlap_rows_by_link[overlap_links[0]]["outgoing_events"] == 4
                assert overlap_rows_by_link[overlap_links[0]]["incoming_users"] == 1
                assert overlap_rows_by_link[overlap_links[0]]["incoming_events"] == 1
                assert overlap_rows_by_link[overlap_links[1]]["outgoing_users"] == 2
                assert overlap_rows_by_link[overlap_links[1]]["outgoing_events"] == 2
                assert external_link not in overlap_rows_by_link

            own_overlap_view = app._build_admin_offer_overlap_view(own_offer.id)
            assert own_overlap_view is not None
            assert "Между собственными ссылками: *3* человек / *4* переходов" in own_overlap_view[0]
            own_link_view = app._build_admin_offer_link_overlap_view(own_offer.id)
            assert own_link_view is not None
            assert "→ *Пересечения по ссылкам*" in own_link_view[0]
            assert "Заявок сейчас учтено: *3*" in own_link_view[0]
            assert all(own_link in own_link_view[0] for own_link in own_links)
            assert "Один человек в открытом проекте учитывается только по последней" in own_link_view[0]

            # A closed offer must use the immutable per-lead link snapshot. A
            # later live-row mutation cannot rewrite its historical split.
            with Session.begin() as s:
                own_offer_to_close = s.get(Offer, own_offer.id)
                own_offer_to_close.is_open = False
                own_offer_to_close.stop_at = own_times[-1] + timedelta(minutes=1)
                app._freeze_offer_worker_finals(s, own_offer.id)
            with Session.begin() as s:
                live_row = s.scalar(
                    select(Lead).where(
                        Lead.offer_id == own_offer.id,
                        Lead.user_tg_id == 9020,
                    )
                )
                assert live_row is not None
                live_row.invited_by_link = own_links[2]
            with Session() as s:
                frozen_link_overlaps = app._get_offer_link_overlap_rows(
                    s, own_offer.id, page=0, per_page=10
                )
                assert frozen_link_overlaps["breakdown_is_exact"] is True
                assert frozen_link_overlaps["breakdown_source"] == "frozen"
                assert frozen_link_overlaps["current_total"] == 3
                assert frozen_link_overlaps["links_current_total"] == 3
                assert {
                    str(row["invite_link"]): int(row["current_leads"])
                    for row in frozen_link_overlaps["rows"]
                } == {own_links[0]: 1, own_links[1]: 1, own_links[2]: 1}
            with Session.begin() as s:
                final_row = s.scalar(
                    select(OfferWorkerFinal).where(
                        OfferWorkerFinal.offer_id == own_offer.id,
                        OfferWorkerFinal.worker_id == own_worker.id,
                    )
                )
                assert final_row is not None
                final_row.snapshot_complete = False
            with Session() as s:
                guarded_link_overlaps = app._get_offer_link_overlap_rows(
                    s, own_offer.id, page=0, per_page=10
                )
                assert guarded_link_overlaps["breakdown_is_exact"] is False
                assert guarded_link_overlaps["breakdown_source"] == "unavailable"
                assert all(
                    row["current_leads"] is None
                    for row in guarded_link_overlaps["rows"]
                )

            chain_overlap_view = app._build_admin_offer_overlap_view(chain_offer.id)
            assert chain_overlap_view is not None
            assert "Chain worker" in chain_overlap_view[0]
            assert "В истории ушло: *0* человек" in chain_overlap_view[0]
            assert "В истории пришло: *1* человек" in chain_overlap_view[0]
            assert "Неизвестный источник →" not in chain_overlap_view[0]

            # Pagination uses one event-id watermark for counts and rows. With
            # the same watermark every page must form one stable, gap-free
            # snapshot even if a newer audit event is committed afterwards.
            with Session() as s:
                watermark = int(s.scalar(select(func.max(LeadAttributionEvent.id))) or 0)
                paged = [
                    app._get_offer_audience_overlap_pairs(
                        s,
                        overlap_offer.id,
                        page=page_number,
                        per_page=3,
                        max_event_id=watermark,
                    )
                    for page_number in range(3)
                ]
                assert all(page_result["total_pairs"] == 7 for page_result in paged)
                assert all(page_result["total_pages"] == 3 for page_result in paged)
                assert [page_result["page"] for page_result in paged] == [0, 1, 2]
                assert [len(page_result["rows"]) for page_result in paged] == [3, 3, 1]
                paged_keys = {
                    (
                        row["attribution_kind"],
                        row["previous_offer_id"],
                        row["previous_worker_id"],
                        row["previous_invite_link"],
                        row["new_offer_id"],
                        row["new_worker_id"],
                        row["new_invite_link"],
                    )
                    for page_result in paged
                    for row in page_result["rows"]
                }
                assert len(paged_keys) == 7

            paged_view = app._build_admin_offer_overlap_view(
                overlap_offer.id,
                page=0,
                per_page=3,
            )
            assert paged_view is not None
            assert "страница *1 из 2*" in paged_view[0]
            paged_callbacks = {
                button.callback_data
                for row in paged_view[1].inline_keyboard
                for button in row
            }
            assert f"adm_offer_overlaps:{overlap_offer.id}:page:1" in paged_callbacks

            with Session.begin() as s:
                s.add(LeadAttributionEvent(
                    user_tg_id=9011,
                    source_channel_id=overlap_offer.channel_id,
                    previous_offer_id=overlap_offer.id,
                    previous_worker_id=overlap_workers[2].id,
                    previous_invite_link=overlap_links[2],
                    new_offer_id=overlap_offer.id,
                    new_worker_id=overlap_workers[0].id,
                    new_invite_link=overlap_links[0],
                    attribution_kind="tracked",
                    occurred_at=overlap_times[2] + timedelta(minutes=5),
                ))
            with Session() as s:
                frozen_pairs = app._get_offer_audience_overlap_pairs(
                    s,
                    overlap_offer.id,
                    page=0,
                    per_page=10,
                    max_event_id=watermark,
                )
                live_pairs = app._get_offer_audience_overlap_pairs(
                    s, overlap_offer.id, page=0, per_page=10
                )
                assert frozen_pairs["total_pairs"] == 7
                assert live_pairs["total_pairs"] == 8

            # Telegram limits invite-link names to 32 characters.
            name = app._build_telegram_invite_link_name("A" * 100, 501, 17)
            assert len(name) <= 32 and name.endswith(" 17")

            fake_bot = FakeBot()
            assert asyncio.run(
                app._revoke_chat_invite_link_safe(fake_bot, -100501, invite_link)
            )
            assert fake_bot.revoked == [(-100501, invite_link)]
        finally:
            app.session = original_session
            db_module.session = original_db_session
            engine.dispose()

    print("OK: join-request flow checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
