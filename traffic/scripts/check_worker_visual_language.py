"""Focused checks for worker-facing navigation, pagination and Russian copy."""

from __future__ import annotations

import os
from pathlib import Path
import sys
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
os.environ["DATABASE_URL"] = "sqlite:///:memory:"
os.environ["APP_ENV"] = "development"
os.environ.setdefault("BOT_TOKEN", "123456:TESTTOKEN")

import app  # noqa: E402
import db  # noqa: E402
from keyboards import build_pagination_row, kb_back, kb_main, kb_paginated  # noqa: E402
from texts import OFFERS_EMPTY, HISTORY_EMPTY, HISTORY_OPS_EMPTY  # noqa: E402


def rows(markup):
    return [[(button.text, button.callback_data) for button in row] for row in markup.inline_keyboard]


def main() -> int:
    db.init_db()
    with db.session() as s, s.begin():
        worker = db.Worker(tg_id=123, display_name="Траффер_1", username="traffer1", is_approved=True)
        offer = db.Offer(title="Тестовый оффер", channel_id=-1004700000000, description="")
        s.add_all((worker, offer))
        s.flush()
        offer_id = offer.id
    with patch.object(app, "_project_top_is_enabled", return_value=True), \
            patch.object(app, "is_owner", return_value=False), \
            patch.object(app, "load_teamlead_access", return_value=None):
        text, markup = app._main_menu_view(worker)
    assert text.startswith(f"*{app.BTN_HUB_OFFERS}*")
    assert "Выбери раздел ниже." in text
    assert rows(markup)[0] == [("→ Тестовый оффер", f"offer_open:{offer_id}:from:menu")]
    assert any(("◈ Бот-воронка", "fb:home") in row for row in rows(markup))
    assert rows(kb_main(is_admin=False, active_offers_count=0))[2] == [
        ("≡ История", "history"), ("₽ Выплата", "payout:traffic"),
    ]

    items = list(range(13))
    def callback(item):
        return f"item:{item}"

    first = rows(kb_paginated(
        items, page=0, per_page=6, callback_prefix="workers:page:",
        button_text_func=lambda item: f"Проект {item}", callback_data_func=callback,
        back_callback="menu", worker_navigation=True,
    ))
    assert len(first) == 8
    assert first[6] == [
        ("1 из 3", "workers:page:info"),
        ("Далее →", "workers:page:1"),
    ]
    assert first[-1] == [("← Назад", "menu")]
    last = rows(kb_paginated(
        items, page=99, per_page=6, callback_prefix="workers:page:",
        button_text_func=lambda item: f"Проект {item}", callback_data_func=callback,
        worker_navigation=True,
    ))
    assert last[1] == [
        ("← Назад", "workers:page:1"),
        ("3 из 3", "workers:page:info"),
    ]
    worker_pages = rows(kb_paginated(
        items, page=1, per_page=6, callback_prefix="offers:page:",
        back_callback="menu", worker_navigation=True, muted_navigation=True,
    ))
    assert worker_pages[-2] == [
        ("‹ Назад", "offers:page:0"),
        ("2 из 3", "offers:page:info"),
        ("Далее ›", "offers:page:2"),
    ]
    assert worker_pages[-1] == [("⌂ Главное меню", "menu")]
    assert rows(kb_back("history", muted=True))[0] == [("‹ Назад", "history"), ("⌂ Главное меню", "menu")]
    assert rows(kb_back("admin", home=False))[0] == [("← Назад", "admin")]
    assert app._infer_inline_button_style("■ Выключить", "gr:off") == app.INLINE_BUTTON_STYLE_DANGER
    assert app._infer_inline_button_style("✓ Включить", "gr:on") == app.INLINE_BUTTON_STYLE_SUCCESS
    admin_default = rows(kb_paginated(items, page=0, per_page=6, callback_prefix="admin:page:"))
    assert admin_default[6][1] == ("1/3", "admin:page:info")
    pager = build_pagination_row(
        page=0, total_pages=3, prev_callback="item:info",
        info_callback="item:info", next_callback="item:1",
        prev_text="← Назад", next_text="Далее →", worker_navigation=True,
    )
    assert [(button.text, button.callback_data) for button in pager] == [
        ("1 из 3", "item:info"), ("Далее →", "item:1"),
    ]

    stats = rows(app._worker_my_stats_keyboard("offers", list_page=1, total_pages=3))
    assert ("2 из 3", "my_stats:offers:info:1") in stats[2]
    assert ("‹ К статистике", "my_stats:overview:pg:0") in stats[-1]
    assert app._extract_offer_links_total_from_text("▤ Заявок: *12* · ₽ Средства") == 12
    assert "Можно привязать переходник заранее" in app._transition_setup_text()
    assert "Адрес TRON" in app._payout_wallet_prompt("trc20")
    for message in (OFFERS_EMPTY, HISTORY_EMPTY, HISTORY_OPS_EMPTY):
        assert "пока" in message.lower() and "Офери" not in message and "Історія" not in message
    print("Worker visual language: OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
