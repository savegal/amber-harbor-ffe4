"""Regression checks for global-statistics pagination and callback routes."""

from __future__ import annotations

import asyncio
import sys
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app
from owner_economics import EconomicsRow


def _callbacks(markup) -> set[str]:
    return {
        button.callback_data
        for row in markup.inline_keyboard
        for button in row
        if button.callback_data
    }


def main() -> int:
    projects = [
        {
            "offer_title": f"Project {index:02}",
            "is_open": True,
            "calculated_leads": 100 - index,
            "price_cents": 250,
            "owed_cents": (100 - index) * 250,
        }
        for index in range(1, 26)
    ]
    workers = [
        {
            "worker_id": index,
            "worker": SimpleNamespace(display_name=f"Worker {index:02}"),
            "calculated_leads": 100 - index,
        }
        for index in range(1, 26)
    ]
    snapshot = {"project_rows": projects, "worker_rows": workers}
    quality_rows = [
        {
            "worker_id": index,
            "worker": SimpleNamespace(display_name=f"Quality {index:02}"),
            "known": 100,
            "nonstandard": 30,
            "unknown": 0,
            "share_bp": 3000,
            "sample_ready": True,
        }
        for index in range(1, 26)
    ]
    quality_snapshot = {
        "quality_rows": quality_rows,
        "quality_totals": {
            "known": 2500,
            "nonstandard": 750,
            "unknown": 0,
            "share_bp": 3000,
        },
    }

    project_rich, project_plain = app._global_stats_projects_content(
        snapshot, "За всё время", "Обновлено", list_page=1, total_pages=3
    )
    assert "Базовая" in project_rich and "За заявки" in project_rich
    assert "Страница 2 из 3" in project_plain
    assert "Project 13" in project_plain and "Project 24" in project_plain
    assert "Project 01" not in project_plain and "Project 25" not in project_plain
    assert "Базовая ставка: 2,5 руб." in project_plain
    assert "За заявки:" in project_plain

    _rich, team_plain = app._global_stats_team_content(
        snapshot, "За всё время", "Обновлено", list_page=2, total_pages=3
    )
    assert "Страница 3 из 3" in team_plain
    assert "Worker 25" in team_plain and "Worker 13" not in team_plain

    _rich, quality_plain = app._global_stats_quality_content(
        quality_snapshot, "Обновлено", list_page=1, total_pages=3
    )
    assert "Quality 13" in quality_plain and "Quality 24" in quality_plain
    assert "Quality 01" not in quality_plain and "Quality 25" not in quality_plain
    quality_callbacks = _callbacks(
        app._global_stats_keyboard("quality", "all", 0, list_page=1, total_pages=3)
    )
    assert "adm_global:quality:all:0:pg:0" in quality_callbacks
    assert "adm_global:quality:all:0:pg:2" in quality_callbacks
    assert "adm_global_quality_refresh" in quality_callbacks

    project_callbacks = _callbacks(
        app._global_stats_keyboard("projects", "all", 0, list_page=1, total_pages=3)
    )
    assert "adm_global:projects:all:0:pg:0" in project_callbacks
    assert "adm_global:projects:all:0:pg:2" in project_callbacks
    assert "adm_global:projects:all:0:pg:info" in project_callbacks
    assert "adm_global:projects:all:0:pg:1" in project_callbacks
    assert all(not callback.startswith("my_stats") for callback in project_callbacks)

    now = datetime(2026, 8, 24, 12, tzinfo=timezone.utc)
    ledger = {
        "effective": {
            "offers": [SimpleNamespace(start_at=now - timedelta(weeks=20), stop_at=None)],
            "lead_events": [],
        },
        "raw_lead_events": [],
        "workers": [],
        "payments": [],
    }
    weeks_pages = app._global_stats_total_pages("weeks", snapshot, ledger, now, timezone.utc)
    assert weeks_pages == 3
    _rich, weeks_plain = app._global_stats_weeks_content(
        ledger, now, timezone.utc, "Обновлено", list_page=1, total_pages=weeks_pages
    )
    assert "Страница 2 из 3" in weeks_plain
    week_callbacks = _callbacks(
        app._global_stats_keyboard("weeks", "all", 0, list_page=1, total_pages=weeks_pages)
    )
    assert "adm_global:weeks:all:0:pg:2" in week_callbacks
    assert "adm_global:weeks:all:0:pg:0" in week_callbacks
    newest_week_callbacks = _callbacks(
        app._global_stats_keyboard("weeks", "all", 0, list_page=0, total_pages=weeks_pages)
    )
    assert "adm_global:weeks:all:0:pg:last" in newest_week_callbacks

    # Kyiv moved to summer time between these local Mondays.  In UTC the
    # eight-week distance is 55d23h, so timedelta.days used to undercount the
    # nine visible calendar weeks as eight and hide page 2.
    dst_now = datetime(2026, 3, 30, 12, tzinfo=timezone.utc)
    dst_tz = app.get_ukraine_tz()
    dst_oldest, _ = app._stats_calendar_week_window_utc(
        dst_now, dst_tz, offset_weeks=-8
    )
    dst_ledger = {
        "oldest_timestamp": dst_oldest,
        "effective": {"offers": [], "lead_events": []},
        "raw_lead_events": [],
        "workers": [],
        "payments": [],
    }
    assert app._global_stats_total_pages(
        "weeks", snapshot, dst_ledger, dst_now, dst_tz
    ) == 2
    distant_month = datetime(2028, 3, 1, 12, tzinfo=timezone.utc)
    assert app._global_stats_total_pages(
        "months", snapshot, {}, distant_month, app.get_ukraine_tz()
    ) == 1
    month_ledger = {
        "oldest_timestamp": datetime(2025, 1, 1, 12, tzinfo=timezone.utc),
    }
    month_pages = app._global_stats_total_pages(
        "months", snapshot, month_ledger, distant_month, app.get_ukraine_tz()
    )
    assert month_pages > 2
    assert "adm_global:months:all:0:pg:last" in _callbacks(
        app._global_stats_keyboard("months", "all", 0, total_pages=month_pages)
    )

    # Short lists stay on one page, with no dead "1 из 1" pager.
    short_team_windows = app._global_stats_list_page_windows(
        "team", snapshot, "За всё время", "Обновлено"
    )
    assert short_team_windows == [(0, len(workers))]
    one_page_labels = [
        button.text for row in app._global_stats_keyboard(
            "team", "all", 0, total_pages=1
        ).inline_keyboard for button in row
    ]
    assert "1 из 1" not in one_page_labels
    assert "В конец »" not in one_page_labels
    _rich, one_page_economy = app._global_stats_economics_content(
        [], "За всё время", "Обновлено", list_page=0, total_pages=1
    )
    assert "Страница 1 из 1" not in one_page_economy

    long_projects = [
        {
            "offer_title": f"{index}: Длинное название проекта " * 3,
            "is_open": True,
            "calculated_leads": 9_999_999_999,
            "price_cents": 999_999_999_999,
            "owed_cents": 999_999_999_999,
            "subscriber_join_events": 9_999_999_999,
            "subscriber_leave_events": 9_999_999_999,
            "subscriber_final_quantity": 9_999_999_999,
            "subscriber_final_cents": 999_999_999_999,
        }
        for index in range(60)
    ]
    project_snapshot = {"project_rows": long_projects}
    project_windows = app._global_stats_list_page_windows(
        "projects", project_snapshot, "За всё время", "Обновлено"
    )
    assert len(project_windows) > 2
    assert project_windows[0][0] == 0 and project_windows[-1][1] == len(long_projects)
    assert all(left[1] == right[0] for left, right in zip(project_windows, project_windows[1:]))
    for index, window in enumerate(project_windows):
        content = app._global_stats_projects_content(
            project_snapshot, "За всё время", "Обновлено",
            list_page=index, total_pages=len(project_windows), row_window=window,
        )
        assert app._global_stats_page_fits(*content)
    first_callbacks = _callbacks(app._global_stats_keyboard(
        "projects", "all", 0, list_page=0, total_pages=len(project_windows)
    ))
    last_callbacks = _callbacks(app._global_stats_keyboard(
        "projects", "all", 0,
        list_page=len(project_windows) - 1, total_pages=len(project_windows),
    ))
    assert "adm_global:projects:all:0:pg:last" in first_callbacks
    assert "adm_global:projects:all:0:pg:0" in last_callbacks
    assert app._global_stats_normalize_page(-1, len(project_windows)) == len(project_windows) - 1

    long_quality = {
        "quality_rows": [
            {
                "worker_id": index,
                "worker": SimpleNamespace(display_name=f"Длинное имя траффера {index} " * 3),
                "known": 9_999_999_999,
                "total": 9_999_999_999,
                "nonstandard": 9_999_999_999,
                "unknown": 9_999_999_999,
                "share_bp": 9999,
                "unknown_share_bp": 9999,
                "sample_ready": False,
                "unknown_sample_ready": False,
            }
            for index in range(60)
        ],
        "quality_totals": quality_snapshot["quality_totals"],
    }
    quality_windows = app._global_stats_list_page_windows(
        "quality", long_quality, "За всё время", "Обновлено"
    )
    assert len(quality_windows) > 1
    for index, window in enumerate(quality_windows):
        content = app._global_stats_quality_content(
            long_quality, "Обновлено",
            list_page=index, total_pages=len(quality_windows), row_window=window,
        )
        assert app._global_stats_page_fits(*content)

    economy_rows = [
        EconomicsRow(
            offer_id=index, title=f"Длинное название проекта {index} " * 3,
            basis="subscriber", status="final", quantity=9_999_999_999,
            worker_cost_cents=999_999_999_999,
            customer_rate_cents=999_999_999_999,
            revenue_cents=999_999_999_999,
            profit_cents=999_999_999_999, exact=False,
        )
        for index in range(60)
    ]
    economy_snapshot = {"economics_rows": economy_rows}
    from decimal import Decimal
    from legacy_monthly_archive import LegacyMonth
    original_legacy_months = app.LEGACY_MONTHS
    app.LEGACY_MONTHS = (LegacyMonth(2026, 9, 100, 10_000, Decimal("1.9"), True),)
    try:
        economy_windows = app._global_stats_list_page_windows(
            "economics", economy_snapshot, "За всё время", "Обновлено", scope="all"
        )
        assert len(economy_windows) > 1
        for index, window in enumerate(economy_windows):
            rich, plain = app._global_stats_economics_content(
                economy_rows, "За всё время", "Обновлено",
                list_page=index, total_pages=len(economy_windows), row_window=window,
                show_archive_all=(index == 0),
            )
            assert app._global_stats_page_fits(rich, plain)
            assert ("Архив старого бота" in plain) == (index == 0)
    finally:
        app.LEGACY_MONTHS = original_legacy_months

    # The callback's "last" marker must be resolved against the latest data,
    # after page boundaries have been recalculated for this refresh.
    original_session = app.session
    original_report_snapshot = app._channel_admins.begin_report_snapshot
    original_oldest = app._stats_get_admin_global_oldest_timestamp
    original_snapshot = app._stats_build_admin_global_snapshot
    original_economics = app._owner_economics_from_global_snapshot
    original_owner_snapshot = app._owner_build_global_snapshot
    try:
        app.session = lambda: nullcontext(object())
        app._channel_admins.begin_report_snapshot = lambda *_args, **_kwargs: None
        app._stats_get_admin_global_oldest_timestamp = lambda *_args, **_kwargs: None
        app._stats_build_admin_global_snapshot = lambda *_args, **_kwargs: project_snapshot
        final_project_view = app._build_global_statistics_view_sync(
            page="projects", scope="all", offset=0, list_page=-1,
            force_quality_refresh=False, owner_view=False,
        )
        assert final_project_view["total_pages"] == len(project_windows)
        assert final_project_view["list_page"] == len(project_windows) - 1
        assert "59: Длинное" in final_project_view["fallback_html"]

        app._stats_build_admin_global_snapshot = lambda *_args, **_kwargs: {}
        app._owner_economics_from_global_snapshot = lambda *_args, **_kwargs: economy_rows
        app._owner_build_global_snapshot = lambda *_args, **_kwargs: {"economics_rows": economy_rows}
        final_economy_view = app._build_global_statistics_view_sync(
            page="economics", scope="all", offset=0, list_page=-1,
            force_quality_refresh=False, owner_view=True,
        )
        assert final_economy_view["total_pages"] == len(economy_windows)
        assert final_economy_view["list_page"] == len(economy_windows) - 1
        assert "Архив старого бота" not in final_economy_view["fallback_html"]
    finally:
        app.session = original_session
        app._channel_admins.begin_report_snapshot = original_report_snapshot
        app._stats_get_admin_global_oldest_timestamp = original_oldest
        app._stats_build_admin_global_snapshot = original_snapshot
        app._owner_economics_from_global_snapshot = original_economics
        app._owner_build_global_snapshot = original_owner_snapshot

    original_render = app._render_global_statistics
    captured: dict[str, object] = {}
    try:
        async def capture_render(_callback, **kwargs):
            captured.update(kwargs)

        app._render_global_statistics = capture_render
        asyncio.run(app.adm_global_statistics_navigation(SimpleNamespace(
            data="adm_global:projects:all:0:pg:last"
        )))
        assert captured["list_page"] == -1
    finally:
        app._render_global_statistics = original_render

    print("OK: global-statistics pagination checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
