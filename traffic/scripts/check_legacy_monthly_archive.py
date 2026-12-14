"""Verify the old-bot archive defaults to empty and stays separate from live ledgers."""

from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import app
import legacy_monthly_archive
from db import Base, Lead, Offer, Worker
from legacy_monthly_archive import LegacyMonth, legacy_month, oldest_legacy_month


SYNTHETIC_MONTHS: tuple[LegacyMonth, ...] = (
    LegacyMonth(2025, 12, 120, 10_000, Decimal("1.800000"), True),
    LegacyMonth(2026, 8, 80, 25_000, Decimal("1.850000")),
    LegacyMonth(2026, 9, 170, 50_000, Decimal("1.900000"), True),
)


def main() -> int:
    # 1. Default copy has zero historical totals and safe empty-archive helpers.
    assert legacy_monthly_archive.LEGACY_MONTHS == ()
    assert oldest_legacy_month() is None
    assert legacy_month(2026, 9) is None
    now = datetime(2026, 9, 26, 12, tzinfo=timezone.utc)
    tz = app.get_ukraine_tz()
    assert app._global_stats_total_pages("months", {}, {}, now, tz) == 1
    assert app._legacy_archive_leads_for_period("all", None, tz) == 0

    with TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        engine = create_engine(f"sqlite:///{Path(tmp) / 'empty_archive.sqlite3'}")
        Base.metadata.create_all(engine)
        Session = sessionmaker(bind=engine, expire_on_commit=False)
        original_session = app.session
        try:
            app.session = Session
            empty_overview = app._build_global_statistics_view_sync(
                page="overview", scope="all", offset=0, list_page=0,
                force_quality_refresh=False, owner_view=True,
            )
            assert empty_overview["snapshot"]["calculated_leads"] == 0
            assert empty_overview["snapshot"]["archive_leads"] == 0
            assert "Старый бот · архив" not in empty_overview["fallback_html"]
            empty_economy = app._build_global_statistics_view_sync(
                page="economics", scope="all", offset=0, list_page=0,
                force_quality_refresh=False, owner_view=True,
            )
            assert "Архив старого бота" not in empty_economy["fallback_html"]
        finally:
            app.session = original_session
            engine.dispose()

    # 2. Isolated synthetic fixture verifies archive conversion and separation.
    legacy_monthly_archive.LEGACY_MONTHS = SYNTHETIC_MONTHS
    app.LEGACY_MONTHS = SYNTHETIC_MONTHS
    try:
        assert oldest_legacy_month() == SYNTHETIC_MONTHS[0]
        assert sum(row.leads for row in legacy_monthly_archive.LEGACY_MONTHS) == 370
        assert legacy_month(2026, 8).net_profit_rub_kopeks == 46_250
        assert legacy_month(2026, 9).net_profit_rub_kopeks == 95_000
        assert app._legacy_archive_money(legacy_month(2026, 8)) == app._global_stats_money(46_250, signed=True)
        assert app._legacy_archive_money(legacy_month(2026, 9)) == "≈ " + app._global_stats_money(95_000, signed=True)

        assert app._global_stats_total_pages("months", {}, {}, now, tz) >= 1
        september_start, _ = app._calendar_month_window_utc(now, tz)
        august_start, _ = app._calendar_month_window_utc(now, tz, offset_months=-1)
        assert app._legacy_archive_leads_for_period("all", None, tz) == 370
        assert app._legacy_archive_leads_for_period("month", september_start, tz) == 170
        assert app._legacy_archive_leads_for_period("month", august_start, tz) == 80
        assert app._legacy_archive_leads_for_period("week", september_start, tz) == 0

        new_month_snapshot = {
            "calculated_leads": 11,
            "calculated_leads_exact": True,
            "archive_leads": 170,
            "subscriber_join_events": 0,
            "subscriber_leave_events": 0,
            "subscriber_final_quantity": 0,
            "subscriber_final_cents": 0,
            "active_workers": 1,
            "active_subscriber_workers": 0,
            "projects_with_leads": 1,
            "projects_with_subscribers": 0,
            "workers_created": 1,
            "workers_approved": 1,
            "offers_started": 1,
            "offers_stopped": 0,
            "offers_active_total": 1,
            "workers_approved_total": 1,
            "pending_now_count": 0,
            "subscriber_provisional_quantity": 0,
        }
        _rich, month_overview = app._global_stats_overview_content(
            new_month_snapshot, "Сентябрь 2026", "Обновлено"
        )
        assert f"Всего заявок: <b>{app.fmt_count(181)}</b>" in month_overview
        assert f"Старый бот · архив: <b>{app.fmt_count(170)}</b>" in month_overview

        _rich, all_economy = app._global_stats_economics_content(
            [], "За всё время", "Обновлено", list_page=0, total_pages=1,
            show_archive_all=True,
        )
        assert all_economy.count("<b>Архив старого бота · чистый итог</b>") == 1
        archive_total = sum(row.net_profit_rub_kopeks for row in SYNTHETIC_MONTHS)
        assert f"Итого архив: ≈ {app._global_stats_money(archive_total, signed=True)}" in all_economy

        with TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
            engine = create_engine(f"sqlite:///{Path(tmp) / 'archive.sqlite3'}")
            Base.metadata.create_all(engine)
            Session = sessionmaker(bind=engine, expire_on_commit=False)
            original_session = app.session
            live_event_time = datetime.now(timezone.utc) - timedelta(minutes=2)
            try:
                app.session = Session
                with Session.begin() as s:
                    worker = Worker(tg_id=901, display_name="Archive audit worker")
                    s.add(worker)
                    s.flush()
                    offer = Offer(
                        title="New bot", channel_id=-100901, price_uah=100,
                        description="", is_open=True, start_at=now,
                    )
                    s.add(offer)
                    s.flush()
                    s.add(Lead(
                        worker_id=worker.id, offer_id=offer.id, user_tg_id=902,
                        invited_by_link="new", created_at=live_event_time,
                    ))
                view = app._build_global_statistics_view_sync(
                    page="overview", scope="all", offset=0, list_page=0,
                    force_quality_refresh=False, owner_view=True,
                )
                assert view["snapshot"]["calculated_leads"] == 1
                assert view["snapshot"]["archive_leads"] == 370
                assert app.fmt_count(371) in view["fallback_html"]
                assert "Старый бот · архив" in view["fallback_html"]
                assert "Новый бот" in view["fallback_html"]
                delegated = app._build_global_statistics_view_sync(
                    page="economics", scope="all", offset=0, list_page=0,
                    force_quality_refresh=False, owner_view=False,
                )
                assert delegated["page"] == "overview"
                assert "Чистый итог по месяцам" not in delegated["fallback_html"]
                with Session() as s:
                    assert s.query(Lead).count() == 1
            finally:
                app.session = original_session
                engine.dispose()
    finally:
        legacy_monthly_archive.LEGACY_MONTHS = ()
        app.LEGACY_MONTHS = ()

    print("OK: empty default archive and synthetic RUB conversion passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
