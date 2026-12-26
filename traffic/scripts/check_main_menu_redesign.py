"""Regression checks for the worker main-menu layout and dynamic state."""

from __future__ import annotations

import sys
from unittest.mock import MagicMock, patch
from pathlib import Path
from types import SimpleNamespace


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app
from keyboards import kb_main


def _rows(markup) -> list[list[tuple[str, str | None]]]:
    return [
        [(button.text, button.callback_data) for button in row]
        for row in markup.inline_keyboard
    ]


def main() -> int:
    zero_rows = _rows(
        kb_main(
            is_admin=False,
            show_project_top=False,
            active_offers_count=0,
        )
    )
    assert zero_rows[0] == [("▣ Офферы", "offers")]
    assert zero_rows[1] == [("▤ Общая статистика", "my_stats")]
    assert zero_rows[2] == [("≡ История", "history"), ("₽ Выплата", "payout:traffic")]
    assert zero_rows[3] == [("◎ Профиль", "profile")]

    one_rows = _rows(
        kb_main(
            is_admin=True,
            show_project_top=True,
            active_offers_count=1,
            active_offer_id=47,
            active_offer_title="Alpha",
        )
    )
    assert one_rows[0] == [("→ Alpha", "offer_open:47:from:menu")]
    assert one_rows[3] == [("◎ Профиль", "profile"), ("✦ Топ", "project_top")]
    assert one_rows[4] == [("◈ Бот-воронка", "fb:home")]
    assert one_rows[5] == [("≋ Админ-панель", "admin")]

    many_rows = _rows(
        kb_main(
            is_admin=False,
            show_project_top=True,
            active_offers_count=12,
        )
    )
    assert many_rows[0] == [("▣ Выбрать оффер · 12", "offers")]

    original_offer_state = app._main_menu_offer_state
    original_top_setting = app._project_top_is_enabled
    try:
        app._main_menu_offer_state = lambda: (1, 47)
        app._project_top_is_enabled = lambda: True
        worker = SimpleNamespace(tg_id=987654321, display_name="Тест_Трафер", username="tester")
        database = MagicMock()
        database.__enter__.return_value.get.return_value = SimpleNamespace(
            title="Alpha", is_open=True, billing_basis="join_request",
        )
        with patch.object(app, "session", return_value=database), \
                patch.object(app, "_worker_offer_display_rate_cents", return_value=250):
            text, markup = app._main_menu_view(worker)
    finally:
        app._main_menu_offer_state = original_offer_state
        app._project_top_is_enabled = original_top_setting

    assert text.startswith("*💼 Офферы и доход*\n\n")
    assert "Тест" not in text
    assert "2.5 ₽ за заявку" in text
    assert "▣ Открытых офферов: *1*" in text
    assert "Выбери раздел ниже." in text
    assert hasattr(text, "rich_html") and "<table bordered striped compact>" in text.rich_html
    assert "<caption>Сводка раздела</caption>" in text.rich_html
    assert _rows(markup)[0] == [("→ Alpha", "offer_open:47:from:menu")]

    # Zero-offer state renders table + helpful history blockquote cleanly
    try:
        app._main_menu_offer_state = lambda: (0, None)
        zero_text, _ = app._main_menu_view(SimpleNamespace(tg_id=987654321))
    finally:
        app._main_menu_offer_state = original_offer_state
    assert "Нет открытых" in zero_text and "Нет открытых" in zero_text.rich_html
    assert "<blockquote>" in zero_text.rich_html

    print("OK: main-menu redesign checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
