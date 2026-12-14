"""Regression checks for the worker Rich statistics pages and navigation."""

from __future__ import annotations

import asyncio
from contextlib import nullcontext
from datetime import date, datetime, timezone
from pathlib import Path
from types import SimpleNamespace
import sys

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app
import db


WORKER_HIDDEN_TECHNICAL_TERMS = (
    "пересеч",
    "атрибуц",
    "последней ссылк",
    "синтетическ",
)


def _assert_worker_view_has_no_attribution_terms(text: str) -> None:
    normalized = (text or "").casefold()
    assert all(term not in normalized for term in WORKER_HIDDEN_TECHNICAL_TERMS)


class FakeMessage:
    message_id = 1
    chat = SimpleNamespace(id=1)

    def __init__(self, reply_markup=None):
        self.reply_markup = reply_markup
        self.text = None


class FakeUser:
    id = 1001
    username = "worker"
    full_name = "Worker"


class FakeCallback:
    def __init__(self, data: str = "my_stats", *, reply_markup=None) -> None:
        self.from_user = FakeUser()
        self.message = FakeMessage(reply_markup)
        self.data = data
        self.bot = object()
        self.answers: list[tuple[tuple, dict]] = []

    async def answer(self, *args, **kwargs) -> None:
        self.answers.append((args, kwargs))


def _snapshot(*, total_leads: int = 12) -> dict:
    return {
        "today": {"lead_count": 5, "lead_earned_cents": 12_500, "adjustment_cents": 0, "total_earned_cents": 12_500},
        "yesterday": {"lead_count": 2, "lead_earned_cents": 5_000, "adjustment_cents": 0, "total_earned_cents": 5_000},
        "week": {"lead_count": 5, "lead_earned_cents": 12_500, "adjustment_cents": 0, "total_earned_cents": 12_500},
        "month30": {"lead_count": 9, "lead_earned_cents": 22_500, "adjustment_cents": 0, "total_earned_cents": 22_500},
        "current_week": {"lead_count": 7, "lead_earned_cents": 17_500, "adjustment_cents": 0, "total_earned_cents": 17_500},
        "prev_week": {"lead_count": 4, "lead_earned_cents": 10_000, "adjustment_cents": 0, "total_earned_cents": 10_000},
        "current_month": {"lead_count": 8, "lead_earned_cents": 20_000, "adjustment_cents": 0, "total_earned_cents": 20_000},
        "prev_month": {"lead_count": 4, "lead_earned_cents": 10_000, "adjustment_cents": 0, "total_earned_cents": 10_000},
        "three_months": {"lead_count": 12, "lead_earned_cents": 30_000, "adjustment_cents": 0, "total_earned_cents": 30_000},
        "total": {
            "lead_count": total_leads,
            "lead_earned_cents": 30_000,
            "adjustment_cents": 1_250,
            "total_earned_cents": 31_250,
        },
        "daily": [],
    }


def _callbacks(markup) -> set[str]:
    return {
        button.callback_data
        for row in markup.inline_keyboard
        for button in row
        if button.callback_data
    }


def main() -> int:
    assert "my_stats:days:pg:5" in _callbacks(
        app._worker_my_stats_keyboard("days", list_page=0, total_pages=6)
    )
    assert {"my_stats:days:pg:0", "my_stats:days:pg:5"} <= _callbacks(
        app._worker_my_stats_keyboard("days", list_page=3, total_pages=6)
    )
    assert "my_stats:days:pg:5" not in _callbacks(
        app._worker_my_stats_keyboard("days", list_page=0, total_pages=1)
    )
    rendered: list[tuple[str, str, object]] = []
    original_session = app.session
    original_report_snapshot = app._channel_admins.begin_report_snapshot
    original_worker = app.get_or_create_worker
    original_snapshot = app._build_worker_my_stats_snapshot
    original_offer_rows = app._stats_build_worker_offer_stats_rows
    original_periods = app._build_worker_period_snapshots
    original_total = app._build_worker_total_snapshot
    original_oldest = app._get_worker_stats_oldest_timestamp
    original_rich_editor = app._edit_worker_statistics_panel
    original_edit_panel = app.edit_panel
    original_set_ui_state = db.set_ui_state
    original_panels = dict(app._active_panels)
    try:
        app._active_panels.clear()
        app.session = lambda: nullcontext(object())
        app._channel_admins.begin_report_snapshot = lambda *_args, **_kwargs: None
        app.get_or_create_worker = lambda *_args, **_kwargs: SimpleNamespace(
            id=77, is_approved=True, is_blocked=False
        )
        app._get_worker_stats_oldest_timestamp = lambda *_args: datetime(
            2026, 5, 1, tzinfo=timezone.utc
        )
        app._build_worker_my_stats_snapshot = lambda *_args: _snapshot()
        app._stats_build_worker_offer_stats_rows = lambda *_args: [
            {
                "offer_id": index + 1,
                "offer_title": f"Офер {index + 1}",
                "is_open": index == 0,
                "lead_count": index + 1,
                "lead_earned_cents": (index + 1) * 2_500,
                "adjustment_cents": 0,
                "total_earned_cents": (index + 1) * 2_500,
            }
            for index in range(10)
        ]
        app._build_worker_total_snapshot = lambda *_args: dict(_snapshot()["total"])

        def fake_periods(_s, _worker_id, windows):
            return {
                key: {
                    "lead_count": index + 1,
                    "lead_earned_cents": (index + 1) * 2_500,
                    "adjustment_cents": 0,
                    "total_earned_cents": (index + 1) * 2_500,
                }
                for index, key in enumerate(windows)
            }

        app._build_worker_period_snapshots = fake_periods

        async def capture_rich(_c, _worker, rich_html, fallback_html, markup):
            rendered.append((rich_html, fallback_html, markup))
            return _c.message.message_id

        app._edit_worker_statistics_panel = capture_rich
        db.set_ui_state = lambda *_args, **_kwargs: None

        overview_callback = FakeCallback()
        asyncio.run(app.cb_my_stats(overview_callback))
        rich, plain, markup = rendered[-1]
        assert "<h2>▤ Моя статистика</h2>" in rich
        assert '<table bordered striped compact>' in rich
        assert "Текущие периоды" in rich and "За всё время" in rich
        assert "Средства" in rich and "Начислено" not in rich
        assert "Сегодня" in rich and "Эта неделя" in rich and "Прошлый месяц" in rich
        assert "12" in rich and "312,5 руб." in rich
        assert "Изменения баланса" in rich and "+12,5 руб." in rich
        assert "Периоды — по времени Киева" in rich
        assert "Заявок: <b>12</b>" in plain
        _assert_worker_view_has_no_attribution_terms(rich + plain)

        live_subscriber_snapshot = _snapshot()
        live_subscriber_snapshot["total"]["provisional_subscriber_count"] = 3
        live_rich, live_plain = app._worker_my_stats_overview_content(
            live_subscriber_snapshot,
            datetime.now(timezone.utc),
            app.get_ukraine_tz(),
        )
        assert "В открытых офферах · предварительно" in live_rich
        assert "В открытых офферах (предварительно): <b>3</b>" in live_plain
        assert "Предварительные подписчики в сумму не входят" in live_rich
        assert "Средства всего" in live_rich and "312,5 руб." in live_rich

        approximate = _snapshot()
        approximate["yesterday"]["period_exact"] = False
        approximate_rich, approximate_plain = app._worker_my_stats_overview_content(
            approximate,
            datetime.now(timezone.utc),
            app.get_ukraine_tz(),
        )
        assert "Точные данные на момент просмотра" not in approximate_rich
        assert "≈ Вчера" in approximate_rich
        assert "Периоды с отметкой ≈ примерные" in approximate_rich
        assert "Общий итог сохранён" in approximate_plain

        history_rich, history_plain = app._worker_my_stats_history_content(
            "days",
            [{
                "label": "Вчера",
                "lead_count": 3,
                "total_earned_cents": 300,
                "period_exact": False,
            }],
            datetime.now(timezone.utc),
            app.get_ukraine_tz(),
            list_page=0,
            total_pages=1,
            total_leads=3,
        )
        assert "≈ Вчера" in history_rich
        assert "Периоды с отметкой ≈ примерные" in history_plain
        assert "по времени Киева" in history_rich
        callbacks = _callbacks(markup)
        assert {
            "my_stats:overview:pg:0",
            "my_stats:days:pg:0",
            "my_stats:weeks:pg:0",
            "my_stats:months:pg:0",
            "my_stats:offers:pg:0",
            "menu",
        }.issubset(callbacks)

        days_callback = FakeCallback("my_stats_daily")
        asyncio.run(app.cb_my_stats_daily(days_callback))
        days_rich, days_plain, days_markup = rendered[-1]
        assert "▦ Статистика по дням" in days_rich
        assert "Средства по периодам" in days_rich
        assert "Сегодня" in days_rich and "Вчера" in days_rich
        assert "Страница <b>1 из " in days_rich
        assert "my_stats:days:pg:1" in _callbacks(days_markup)
        _assert_worker_view_has_no_attribution_terms(days_rich + days_plain)

        weeks_callback = FakeCallback("my_stats:weeks:pg:0")
        asyncio.run(app.cb_my_stats_navigation(weeks_callback))
        weeks_rich, _weeks_plain, _weeks_markup = rendered[-1]
        assert "▦ Статистика по неделям" in weeks_rich
        assert "–" in weeks_rich

        months_callback = FakeCallback("my_stats:months:pg:0")
        asyncio.run(app.cb_my_stats_navigation(months_callback))
        months_rich, _months_plain, _months_markup = rendered[-1]
        assert "▦ Статистика по месяцам" in months_rich
        assert "Август 2026" in months_rich

        offers_callback = FakeCallback(
            "my_stats:offers:pg:0",
            reply_markup=markup,
        )
        asyncio.run(app.cb_my_stats_navigation(offers_callback))
        offers_rich, offers_plain, offers_markup = rendered[-1]
        assert "▣ Статистика по офферам" in offers_rich
        assert "Офферы за всё время" in offers_rich
        assert "Офер 1" in offers_rich and "Офер 8" in offers_rich
        assert "Офер 9" not in offers_rich
        assert "Заявки" in offers_rich and "Сумма" in offers_rich
        assert "1 375 руб." in offers_rich.replace("\u00a0", " ")
        offer_callbacks = _callbacks(offers_markup)
        assert "my_stats:offers:pg:1" in offer_callbacks
        assert "offers" in offer_callbacks
        assert "my_stats:overview:pg:0" in offer_callbacks
        _assert_worker_view_has_no_attribution_terms(offers_rich + offers_plain)

        # Rich messages don't expose a dependable plain text field.  The
        # active-panel snapshot therefore supplies the exact refresh delta.
        asyncio.run(app.cb_my_stats(FakeCallback()))
        _overview_rich, _overview_plain, markup = rendered[-1]
        app._build_worker_my_stats_snapshot = lambda *_args: _snapshot(total_leads=27)
        refresh_callback = FakeCallback(
            "my_stats:overview:pg:0",
            reply_markup=markup,
        )
        asyncio.run(app.cb_my_stats_navigation(refresh_callback))
        refreshed_rich, refreshed_plain, _ = rendered[-1]
        assert "(+15 заявок)" in refreshed_rich
        assert "(+15 заявок)" in refreshed_plain
        assert refresh_callback.answers[-1][0] == ("Данные обновлены",)

        class CaptureBot:
            def __init__(self, *, fail: bool = False):
                self.fail = fail
                self.method = None
                self.methods = []

            async def __call__(self, method):
                self.methods.append(method)
                if self.fail and isinstance(method, app._EditRichMessageText):
                    raise RuntimeError("simulated old Bot API")
                self.method = method
                return SimpleNamespace(message_id=42) if isinstance(method, app._SendRichMessage) else None

            async def delete_message(self, _chat_id, _message_id):
                return True

        app._active_panels.clear()
        first_open_bot = CaptureBot()
        first_open_callback = FakeCallback()
        first_open_callback.bot = first_open_bot
        first_message_id = asyncio.run(original_rich_editor(
            first_open_callback,
            SimpleNamespace(id=77),
            "<h2>Rich</h2>",
            "<b>Fallback</b>",
            markup,
        ))
        assert first_message_id == 42
        assert len(first_open_bot.methods) == 1
        assert isinstance(first_open_bot.method, app._SendRichMessage)
        assert first_open_bot.method.rich_message["html"] == "<h2>Rich</h2>"

        app._active_panels[FakeUser.id] = {
            "my_stats": app.PanelInfo(1, 1, {"native_rich": True})
        }
        native_bot = CaptureBot()
        native_callback = FakeCallback()
        native_callback.bot = native_bot
        asyncio.run(original_rich_editor(
            native_callback, SimpleNamespace(id=77), "<h2>Rich</h2>",
            "<b>Fallback</b>", markup,
        ))
        assert native_bot.method is not None
        assert isinstance(native_bot.method, app._EditRichMessageText)
        assert native_bot.method.rich_message == {
            "html": "<h2>Rich</h2>",
            "skip_entity_detection": True,
        }

        fallback_calls: list[tuple[str, dict]] = []

        async def capture_fallback(_bot, _worker, text, _markup, **kwargs):
            fallback_calls.append((text, kwargs))

        app.edit_panel = capture_fallback
        fallback_callback = FakeCallback()
        fallback_callback.bot = CaptureBot(fail=True)
        replacement_id = asyncio.run(original_rich_editor(
            fallback_callback,
            SimpleNamespace(id=77),
            "<h2>Rich</h2>",
            "<b>Fallback</b>",
            markup,
        ))
        assert replacement_id == 42
        assert isinstance(fallback_callback.bot.method, app._SendRichMessage)
        assert fallback_callback.bot.method.rich_message["html"] == "<h2>Rich</h2>"
        assert not fallback_calls

        photo_callback = FakeCallback()
        photo_callback.message.photo = [object()]
        photo_callback.bot = CaptureBot()
        photo_id = asyncio.run(original_rich_editor(
            photo_callback, SimpleNamespace(id=77), "<h2>Rich</h2>",
            "<b>Fallback</b>", markup,
        ))
        assert photo_id == 42
        assert len(photo_callback.bot.methods) == 1
        assert isinstance(photo_callback.bot.method, app._SendRichMessage)
        assert not fallback_calls
        app._active_panels.clear()

        app._edit_worker_statistics_panel = original_rich_editor
        whole_flow_bot = CaptureBot()
        opening_callback = FakeCallback()
        opening_callback.bot = whole_flow_bot
        asyncio.run(app.cb_my_stats(opening_callback))
        assert isinstance(whole_flow_bot.methods[-1], app._SendRichMessage)
        assert app._active_panels[FakeUser.id]["my_stats"].message_id == 42
        assert app._active_panels[FakeUser.id]["my_stats"].payload["native_rich"] is True
        page_callback = FakeCallback("my_stats:days:pg:0")
        page_callback.message.message_id = 42
        page_callback.bot = whole_flow_bot
        asyncio.run(app.cb_my_stats_navigation(page_callback))
        assert isinstance(whole_flow_bot.methods[-1], app._EditRichMessageText)
        app._edit_worker_statistics_panel = capture_rich

        empty = _snapshot(total_leads=0)
        for value in empty.values():
            if isinstance(value, dict):
                value["lead_count"] = 0
                value["lead_earned_cents"] = 0
                value["adjustment_cents"] = 0
                value["total_earned_cents"] = 0
        app._build_worker_my_stats_snapshot = lambda *_args: empty
        app._active_panels.clear()
        asyncio.run(app.cb_my_stats(FakeCallback()))
        empty_rich, empty_plain, _ = rendered[-1]
        assert "Пока нет учтённых заявок" in empty_rich
        assert "Открой раздел «Офферы»" in empty_plain
        _assert_worker_view_has_no_attribution_terms(empty_rich + empty_plain)

        # Demo-data preview helpers stay compatible with the richer screen.
        preview = app._worker_my_stats_summary_text(_snapshot(), datetime.now(timezone.utc))
        assert "Моя статистика" in preview and "За всё время" in preview
        daily_preview_snapshot = _snapshot()
        daily_preview_snapshot["daily"] = [{
            "day_local": date(2026, 8, 30),
            "day_offset": 0,
            "lead_count": 3,
            "total_earned_cents": 7_500,
        }]
        assert "Сегодня" in app._worker_my_stats_daily_text(
            daily_preview_snapshot, datetime.now(timezone.utc)
        )
        assert app._format_recent_day_label(
            datetime(2026, 9, 27, tzinfo=timezone.utc), 2
        ).startswith("вс,")
    finally:
        app.session = original_session
        app._channel_admins.begin_report_snapshot = original_report_snapshot
        app.get_or_create_worker = original_worker
        app._build_worker_my_stats_snapshot = original_snapshot
        app._stats_build_worker_offer_stats_rows = original_offer_rows
        app._build_worker_period_snapshots = original_periods
        app._build_worker_total_snapshot = original_total
        app._get_worker_stats_oldest_timestamp = original_oldest
        app._edit_worker_statistics_panel = original_rich_editor
        app.edit_panel = original_edit_panel
        db.set_ui_state = original_set_ui_state
        app._active_panels.clear()
        app._active_panels.update(original_panels)

    print("OK: worker Rich statistics UI and navigation checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
