"""Focused SQLite regression checks for the admin invite-link lookup."""

import asyncio
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace

from sqlalchemy import create_engine, delete, func, select
from sqlalchemy.orm import sessionmaker

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import app
import db as db_module
from db import Base, JoinRequestFact, LeadIngestEvent, ObservedInviteLink, Offer, Worker, WorkerOfferLink
from invite_catalog import (
    lookup_invite_rows_tx, observe_join_request_link_tx,
    parse_invite, request_counts_tx,
)
from membership_service import _upsert_observed_link_tx
from request_history import archive_request_events_tx


def run():
    assert parse_invite("https://T.ME/+AbCd89").code == "AbCd89"
    assert parse_invite("t.me/joinchat/AbCd89").code == "AbCd89"
    assert parse_invite("tg://join?invite=AbCd89").code == "AbCd89"
    assert parse_invite("https://t.me/%2BAbCd89").code == "AbCd89"
    assert parse_invite("https://t.me/+abcd89").code != "AbCd89"
    assert parse_invite("https://evil.example/+AbCd89").kind == "invalid"
    assert parse_invite("https://t.me/+AbCd89/extra").kind == "invalid"
    assert parse_invite("https://t.me/+AbCd89///").kind == "invalid"
    assert parse_invite("https://t.me/+…").kind == "masked"
    assert parse_invite("https://t.me/public_channel").kind == "public"

    with TemporaryDirectory() as temp_dir:
        old_engine = create_engine(f"sqlite:///{Path(temp_dir) / 'old_catalog.db'}", future=True)
        with old_engine.begin() as connection:
            connection.exec_driver_sql("""
                CREATE TABLE observed_invite_links (
                    id INTEGER PRIMARY KEY, channel_id BIGINT NOT NULL,
                    invite_link TEXT NOT NULL, invite_code VARCHAR(255) NOT NULL,
                    creator_tg_id BIGINT, creates_join_request BOOLEAN,
                    worker_offer_link_id INTEGER, first_seen_at DATETIME NOT NULL,
                    last_seen_at DATETIME NOT NULL
                )
            """)
        original_engine = db_module.engine
        try:
            db_module.engine = old_engine
            db_module._migrate_observed_invite_link_columns()
            db_module._migrate_observed_invite_link_columns()
            with old_engine.connect() as connection:
                columns = {row[1] for row in connection.exec_driver_sql(
                    "PRAGMA table_info(observed_invite_links)")}
                assert {"channel_title", "link_name", "creator_is_bot", "is_revoked"} <= columns
        finally:
            db_module.engine = original_engine
            old_engine.dispose()

    with TemporaryDirectory() as temp_dir:
        engine = create_engine(f"sqlite:///{Path(temp_dir) / 'lookup.db'}", future=True)
        Session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
        Base.metadata.create_all(engine)
        with engine.connect() as connection:
            plan = " ".join(str(row) for row in connection.exec_driver_sql(
                "EXPLAIN QUERY PLAN SELECT source_channel_id, invite_link "
                "FROM join_request_facts "
                "WHERE invite_code = 'AbCd89' OR invite_link IN ('https://t.me/+AbCd89') "
                "GROUP BY source_channel_id, invite_link"
            ).fetchall())
            assert "idx_request_facts_code_lookup" in plan, plan
            assert "idx_request_facts_url_lookup" in plan, plan
        original_session = app.session
        original_session_factory = db_module.SessionLocal
        original_enqueue = app._enqueue_lead_ingest_durably
        app.session = lambda: Session()
        db_module.SessionLocal = Session
        try:
            at = datetime(2026, 9, 23, 10, 0, tzinfo=timezone.utc)
            channel = -100_987_654_321
            captured = []

            async def capture_enqueue(*args):
                captured.append(args)
                return 1, True

            app._enqueue_lead_ingest_durably = capture_enqueue
            original_permission = app.has_permission
            original_get_or_create_worker = app.get_or_create_worker
            try:
                app.has_permission = lambda _uid, key: key == "links.manage"
                app.get_or_create_worker = lambda *_args: (_ for _ in ()).throw(
                    AssertionError("Lookup must not create a worker")
                )
                prompts = []

                async def record_prompt(text, **_kwargs):
                    prompts.append(text)

                async def no_op(*_args, **_kwargs):
                    return None

                asyncio.run(app.adm_link_lookup(
                    SimpleNamespace(
                        from_user=SimpleNamespace(id=1),
                        message=SimpleNamespace(photo=None, edit_text=record_prompt),
                        answer=no_op,
                    ),
                    SimpleNamespace(clear=no_op, set_state=no_op),
                ))
                assert len(prompts) == 1 and "Поиск ссылки" in prompts[0]
            finally:
                app.has_permission = original_permission
                app.get_or_create_worker = original_get_or_create_worker
            asyncio.run(app.on_join_req(SimpleNamespace(
                from_user=SimpleNamespace(id=111, language_code="ru"),
                chat=SimpleNamespace(id=channel, title="Тестовый канал"),
                invite_link=SimpleNamespace(
                    invite_link="https://t.me/+AbCd89", name="Внешняя ссылка",
                    creator=SimpleNamespace(id=7654321, username="creator",
                                            full_name="Создатель", is_bot=False),
                    creates_join_request=True, is_revoked=False, expire_date=None,
                ), date=at,
            ), SimpleNamespace(update_id=501)))
            assert captured[0][7]["creator_tg_id"] == 7654321
            assert captured[0][7]["link_name"] == "Внешняя ссылка"
            asyncio.run(app.on_join_req(SimpleNamespace(
                from_user=SimpleNamespace(id=222, language_code=None),
                chat=SimpleNamespace(id=channel, title="Тестовый канал"),
                invite_link=None, date=at,
            ), SimpleNamespace(update_id=504)))
            assert captured[1][1] == "" and captured[1][7] is None
            app._enqueue_lead_ingest_durably = original_enqueue
            metadata = dict(
                channel_title="Тестовый канал", link_name="Внешняя ссылка",
                creator_tg_id=7654321, creator_name="Создатель",
                creator_username="creator", creator_is_bot=False,
                creates_join_request=True, is_revoked=False,
                link_expires_at=int((at + timedelta(days=1)).timestamp()),
            )
            args = (channel, "https://t.me/+AbCd89", "AbCd89", 111, at, "ru", 501, metadata)
            event_id, created = app._enqueue_lead_ingest_once_sync(*args)
            assert created
            assert app._enqueue_lead_ingest_once_sync(*args) == (event_id, False)
            app._enqueue_lead_ingest_once_sync(
                channel, "https://t.me/joinchat/AbCd89", "", 111,
                at + timedelta(minutes=1), "ru", 502, metadata,
            )
            app._enqueue_lead_ingest_once_sync(
                channel, "https://t.me/+…", "…", 222,
                at + timedelta(minutes=2), "ru", 503, metadata,
            )
            with Session() as s:
                assert s.scalar(select(func.count(ObservedInviteLink.id))) == 1
                observed = s.scalar(select(ObservedInviteLink))
                assert observed.creator_tg_id == 7654321
                assert observed.link_name == "Внешняя ссылка"
                assert observed.link_expires_at.date() == (at + timedelta(days=1)).date()
                workers, groups = lookup_invite_rows_tx(s, "t.me/joinchat/AbCd89")
                assert not workers and len(groups) == 1
                count = request_counts_tx(
                    s, channel_id=channel, code="AbCd89",
                    known_urls=["https://t.me/+AbCd89", "https://t.me/joinchat/AbCd89"],
                )
                assert count[0:2] == (2, 1), count
            with Session.begin() as s:
                observe_join_request_link_tx(
                    s, channel_id=channel, invite_link="https://t.me/+AbCd89",
                    observed_at=at - timedelta(days=1),
                    metadata={"link_name": "Устаревшее имя", "is_revoked": True},
                )
                _upsert_observed_link_tx(
                    s, channel_id=channel,
                    invite_link="https://T.ME/joinchat/AbCd89",
                    creator_tg_id=7654321, creates_join_request=True,
                    worker_offer_link_id=None, observed_at=at + timedelta(minutes=2),
                )
                observe_join_request_link_tx(
                    s, channel_id=channel, invite_link="https://t.me/+AbCd89",
                    observed_at=at + timedelta(minutes=3),
                    metadata={"creator_tg_id": 9999999, "creator_name": "Другой",
                              "link_name": "Новое название"},
                )
            with Session() as s:
                assert s.scalar(select(func.count(ObservedInviteLink.id))) == 1
                observed = s.scalar(select(ObservedInviteLink))
                assert observed.link_name == "Новое название"
                assert observed.is_revoked is False
                assert observed.creator_tg_id == 7654321
                assert observed.creator_name == "Создатель"
                assert observed.first_seen_at.date() == (at - timedelta(days=1)).date()
            view = app._build_admin_link_lookup_results_view("AbCd89")
            assert view is not None and "Создатель" in view[0]
            assert "Заявки: *2*" in view[0], view[0]
            assert "Срок ссылки: до" in view[0]

            with Session.begin() as s:
                ids = list(s.scalars(select(LeadIngestEvent.id)).all())
                archive_request_events_tx(s, ids)
                s.execute(delete(LeadIngestEvent).where(LeadIngestEvent.id.in_(ids)))
            assert app._enqueue_lead_ingest_once_sync(*args) == (event_id, False)
            with Session() as s:
                count = request_counts_tx(s, channel_id=channel, code="AbCd89",
                                          known_urls=["https://t.me/+AbCd89", "https://t.me/joinchat/AbCd89"])
                assert count[0:2] == (2, 1), count
                assert s.scalar(select(func.count(ObservedInviteLink.id))) == 1

            with Session.begin() as s:
                worker = Worker(tg_id=987654, display_name="Трафер", is_approved=True)
                old = Offer(title="Старый", channel_id=channel, description="",
                            price_uah=100, is_open=False, start_at=at - timedelta(days=2),
                            stop_at=at - timedelta(days=1))
                new = Offer(title="Новый", channel_id=channel, description="",
                            price_uah=100, is_open=True, start_at=at)
                s.add_all([worker, old, new])
                s.flush()
                s.add_all([
                    WorkerOfferLink(worker_id=worker.id, offer_id=old.id,
                                    invite_link="https://t.me/+AbCd89", invite_code="AbCd89",
                                    link_name="Первое использование", is_active=False),
                    WorkerOfferLink(worker_id=worker.id, offer_id=new.id,
                                    invite_link="https://t.me/joinchat/AbCd89", invite_code="",
                                    link_name="Второе использование", is_active=True),
                ])
            with Session() as s:
                workers, groups = lookup_invite_rows_tx(s, "tg://join?invite=AbCd89")
                assert len(workers) == 2 and len(groups) == 1
            view = app._build_admin_link_lookup_results_view("AbCd89")
            assert view is not None
            assert "Новый" in view[0] and "Старый" not in view[0]
            next_view = app._build_admin_link_lookup_results_view("AbCd89", page=1)
            assert next_view is not None and "Старый" in next_view[0]
            assert "Ссылка, замеченная ботом" not in view[0]
            labels = [button.text for row in view[1].inline_keyboard for button in row]
            assert "↻ Обновить" in labels and "⌕ Новый поиск" in labels
            original_has_permission = app.has_permission
            original_correction_snapshot = app._lead_count_load_pair_snapshot
            try:
                app.has_permission = lambda _uid, key: key in {
                    "offers.view", "workers.view", "offers.leads_adjust",
                }
                app._lead_count_load_pair_snapshot = lambda _s, _offer_id, _worker_id: SimpleNamespace(
                    links=[SimpleNamespace(
                        worker_offer_link_id=None,
                        source_urls=("https://t.me/+AbCd89",),
                        link_key_prefix="abcd1234",
                    )],
                )
                active_view = app._build_admin_link_lookup_results_view(
                    "AbCd89", page=0, viewer_tg_id=1,
                )
                active_buttons = [button for row in active_view[1].inline_keyboard for button in row]
                assert any(button.callback_data.startswith("adm_offer_overlaps:")
                           for button in active_buttons)
                closed_view = app._build_admin_link_lookup_results_view(
                    "AbCd89", page=1, viewer_tg_id=1,
                )
                closed_buttons = [button for row in closed_view[1].inline_keyboard for button in row]
                assert any(button.callback_data.startswith("lcc:") for button in closed_buttons)
            finally:
                app.has_permission = original_has_permission
                app._lead_count_load_pair_snapshot = original_correction_snapshot

            with Session.begin() as s:
                s.add(JoinRequestFact(
                    ingest_key="historical-only", source_event_id=9999,
                    source_channel_id=-100_222, user_tg_id=333,
                    invite_link="t.me/joinchat/Past77", invite_code="", event_at=at,
                ))
            with Session() as s:
                workers, groups = lookup_invite_rows_tx(s, "Past77")
                assert not workers and len(groups) == 1
                assert groups[0][0].channel_id == -100_222
                count = request_counts_tx(s, channel_id=-100_222, code="Past77",
                                          known_urls=[groups[0][0].invite_link])
                assert count[0:2] == (1, 1)

            with Session.begin() as s:
                s.add_all([
                    ObservedInviteLink(
                        channel_id=channel, invite_link="https://t.me/+abcd89",
                        invite_code="abcd89", first_seen_at=at, last_seen_at=at,
                    ),
                    ObservedInviteLink(
                        channel_id=-100_333, invite_link="https://t.me/+AbCd89",
                        invite_code="AbCd89", first_seen_at=at, last_seen_at=at,
                    ),
                ])
            with Session() as s:
                workers, groups = lookup_invite_rows_tx(s, "AbCd89")
                assert len(workers) == 2 and len(groups) == 2
                workers, groups = lookup_invite_rows_tx(s, "abcd89")
                assert not workers and len(groups) == 1
                assert groups[0][0].channel_id == channel

            long_code = "_" * 255
            with Session.begin() as s:
                worker = s.scalar(select(Worker).where(Worker.tg_id == 987654))
                offer = s.scalar(select(Offer).where(Offer.title == "Новый"))
                worker.display_name = "_" * 160
                offer.title = "_" * 128
                s.add(WorkerOfferLink(
                    worker_id=worker.id, offer_id=offer.id,
                    invite_link=f"https://t.me/+{long_code}", invite_code=long_code,
                    link_name="_" * 128, is_active=True,
                ))
                s.add(ObservedInviteLink(
                    channel_id=channel, invite_link=f"https://t.me/+{long_code}",
                    invite_code=long_code, channel_title="_" * 255,
                    link_name="_" * 128, creator_name="_" * 128,
                    first_seen_at=at, last_seen_at=at,
                ))
            long_view = app._build_admin_link_lookup_results_view(long_code)
            assert long_view is not None
            assert len(long_view[0].encode("utf-16-le")) // 2 < 4096
        finally:
            app.session = original_session
            db_module.SessionLocal = original_session_factory
            app._enqueue_lead_ingest_durably = original_enqueue
            engine.dispose()
    print("OK: exact parsing, durable catalog, archived counts, project uses, historical fallback")


if __name__ == "__main__":
    run()
