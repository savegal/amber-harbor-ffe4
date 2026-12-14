"""Campaign intersections stay separate from lifetime channel observations.

Runs on a temporary SQLite DB, or an isolated CHANNEL_ADMIN_TEST_DATABASE_URL.
Uses the real durable inbox and attribution code without polling/Telegram calls.
"""
from __future__ import annotations

import sys
from datetime import timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import check_admin_worker_attribution as fixture
from sqlalchemy import create_engine, select
from stats_service import get_effective_worker_leads

app, db = fixture.app, fixture.db
EXTERNAL = "https://t.me/+PreviousCampaignAdmin"


def relaunch(case, seconds=86400):
    with db.session() as s, s.begin():
        old = s.get(db.Offer, case[1])
        old.is_open = False
        old.stop_at = fixture.BASE + timedelta(seconds=max(seconds - 1, 0))
        app._freeze_offer_worker_finals(s, old.id)
        new = db.Offer(title="New campaign", description="", channel_id=case[0],
                       is_open=True, price_uah=200,
                       start_at=fixture.BASE + timedelta(seconds=seconds))
        s.add(new)
        s.flush()
        code = f"CampaignScope{new.id}"
        s.add(db.WorkerOfferLink(offer_id=new.id, worker_id=case[2],
                                invite_link="https://t.me/+" + code,
                                invite_code=code, link_name="New campaign link"))
        return case[0], int(new.id), case[2], "https://t.me/+" + code, code


def frozen(case):
    with db.session() as s:
        return tuple(s.execute(select(
            db.OfferWorkerFinal.id, db.OfferWorkerFinal.worker_id,
            db.OfferWorkerFinal.raw_leads, db.OfferWorkerFinal.final_earned_cents,
        ).where(db.OfferWorkerFinal.offer_id == case[1]).order_by(db.OfferWorkerFinal.id)))


def assert_campaign(case, *, credited, incoming=0, outgoing=0):
    fixture.assert_screen_summaries(case, credited=credited, incoming=incoming, outgoing=outgoing)
    with db.session() as s:
        assert get_effective_worker_leads(s, case[1], case[2]) == credited
        links = app._get_offer_link_overlap_rows(s, case[1], per_page=10)
        link = next(row for row in links["rows"] if row["invite_link"] == case[3])
        assert (link["current_leads"], link["incoming_users"], link["outgoing_users"]) == (
            credited, incoming, outgoing), link
        issued = list(s.scalars(select(db.WorkerOfferLink).where(
            db.WorkerOfferLink.offer_id == case[1], db.WorkerOfferLink.worker_id == case[2])))
        snapshot = app._build_offer_link_attribution_snapshot(
            s, offer_id=case[1], worker_id=case[2], links_all=issued)
        assert snapshot["current_total"] == credited
        worker = s.get(db.Worker, case[2])
    screen = app._render_offer_links(None, worker, case[1], force_refresh=True)
    assert f"Заявок: *{credited}*" in screen["text"], screen


def prior_campaign_external_and_frozen_result():
    old = fixture.scene()
    fixture.receive(old, 100, EXTERNAL, "PreviousCampaignAdmin", 0, fixture.ADMIN_ID)
    # Another person's counted result must remain frozen in the old launch.
    fixture.receive(old, 101, old[3], old[4], 1)
    new = relaunch(old)
    old_final = frozen(old)
    assert old_final and old_final[0][2:] == (1, 100), old_final
    fixture.receive(new, 100, new[3], new[4], 86401)
    assert_campaign(new, credited=1)
    # The same person can count again in a fresh campaign.
    fixture.receive(new, 101, new[3], new[4], 86402)
    assert_campaign(new, credited=2)
    with db.session() as s:
        assert get_effective_worker_leads(s, old[1], old[2]) == 1
    assert frozen(old) == old_final
    report = fixture.admins.project_report(new[1])
    assert report["audience"] == 2 and report["events"] == 4, report
    assert fixture.current(report, "worker", old[2]) == 2
    assert report["source_crossings"] == 1, report  # Lifetime history is retained.


def campaign_boundary_same_second():
    old = fixture.scene()
    fixture.receive(old, 200, EXTERNAL, "PreviousCampaignAdmin", 0, fixture.ADMIN_ID)
    new = relaunch(old, 0)
    fixture.receive(new, 200, new[3], new[4], 0)
    assert_campaign(new, credited=1)
    with db.session() as s:
        event = s.scalar(select(db.LeadAttributionEvent).where(
            db.LeadAttributionEvent.source_channel_id == old[0]))
        assert event.context_offer_id == old[1]
    assert fixture.admins.project_report(new[1])["source_crossings"] == 1


def external_chain_starts_fresh_but_current_crossings_count():
    old = fixture.scene()
    fixture.receive(old, 300, EXTERNAL, "PreviousCampaignAdmin", 0, fixture.ADMIN_ID)
    new = relaunch(old)
    current_url = "https://t.me/+CurrentCampaignAdmin"
    fixture.receive(new, 300, current_url, "CurrentCampaignAdmin", 86401, fixture.ADMIN_ID)
    with db.session() as s:
        event = s.scalar(select(db.LeadAttributionEvent).where(
            db.LeadAttributionEvent.context_offer_id == new[1]))
        assert event.previous_invite_link == "", event.previous_invite_link
    fixture.receive(new, 300, new[3], new[4], 86402)
    assert_campaign(new, credited=1, incoming=1)
    fixture.receive(new, 300, current_url, "CurrentCampaignAdmin", 86403, fixture.ADMIN_ID)
    assert_campaign(new, credited=0, incoming=1, outgoing=1)
    fixture.receive(new, 300, new[3], new[4], 86404)
    assert_campaign(new, credited=1, incoming=1, outgoing=1)
    with db.session() as s:
        overlap = app._get_offer_audience_overlap_summary(s, new[1], new[0])
        assert overlap["incoming_events"] == 2 and overlap["outgoing_events"] == 1, overlap


def legacy_current_source_still_counts():
    case = fixture.scene()
    with db.session() as s, s.begin():
        s.add(db.LeadAttributionEvent(user_tg_id=400, source_channel_id=case[0],
              context_offer_id=None, new_invite_link=EXTERNAL,
              attribution_kind="untracked", occurred_at=fixture.BASE))
    fixture.receive(case, 400, case[3], case[4], 1)
    assert_campaign(case, credited=1, incoming=1)


def legacy_known_other_campaign_same_second():
    for kind in ("inactive_owner", "limit_exceeded"):
        old = fixture.scene()
        with db.session() as s, s.begin():
            s.add(db.LeadAttributionEvent(user_tg_id=500, source_channel_id=old[0],
                  context_offer_id=None, new_offer_id=old[1], new_worker_id=old[2],
                  new_invite_link=old[3], attribution_kind=kind, occurred_at=fixture.BASE))
        new = relaunch(old, 0)
        fixture.receive(new, 500, new[3], new[4], 0)
        assert_campaign(new, credited=1)


def existing_schema_migration_preserves_history():
    old = fixture.scene()
    fixture.receive(old, 600, EXTERNAL, "PreviousCampaignAdmin", 0, fixture.ADMIN_ID)
    before = fixture.core_projection(old)
    with db.engine.begin() as connection:
        connection.exec_driver_sql("ALTER TABLE lead_attribution_events DROP COLUMN context_offer_id")
    db._SCHEMA_READY = False
    db.ensure_schema()
    assert fixture.core_projection(old) == before
    with db.session() as s:
        assert s.scalar(select(db.LeadAttributionEvent.context_offer_id).where(
            db.LeadAttributionEvent.source_channel_id == old[0])) is None
    new = relaunch(old)
    fixture.receive(new, 600, new[3], new[4], 86401)
    assert_campaign(new, credited=1)
    assert fixture.admins.project_report(new[1])["events"] == 2


def sqlite_legacy_rebuild_keeps_context():
    if db.engine.dialect.name != "sqlite":
        return
    engine = create_engine("sqlite://")
    original = db.engine
    try:
        with engine.begin() as connection:
            connection.exec_driver_sql("""CREATE TABLE lead_attribution_events (
                id INTEGER PRIMARY KEY, user_tg_id BIGINT NOT NULL,
                source_channel_id BIGINT NOT NULL, context_offer_id INTEGER,
                previous_offer_id INTEGER, previous_worker_id INTEGER,
                previous_invite_link TEXT, new_offer_id INTEGER NOT NULL,
                new_worker_id INTEGER NOT NULL, new_invite_link TEXT,
                attribution_kind VARCHAR(24), occurred_at DATETIME)""")
            connection.exec_driver_sql("""INSERT INTO lead_attribution_events VALUES
                (1, 42, -10042, 7, NULL, NULL, '', 7, 9, 'test', 'tracked', '2026-09-29 10:00:00')""")
        db.engine = engine
        db._migrate_lead_attribution_events_untracked()
        with engine.connect() as connection:
            assert connection.exec_driver_sql(
                "SELECT context_offer_id FROM lead_attribution_events").scalar_one() == 7
    finally:
        db.engine = original
        engine.dispose()


def main():
    db.ensure_schema()
    checks = [prior_campaign_external_and_frozen_result, campaign_boundary_same_second,
              external_chain_starts_fresh_but_current_crossings_count,
              legacy_current_source_still_counts, legacy_known_other_campaign_same_second,
              existing_schema_migration_preserves_history, sqlite_legacy_rebuild_keeps_context]
    for check in checks:
        check()
        print(f"OK {check.__name__}", flush=True)
    db.engine.dispose()
    fixture.scratch.cleanup()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
