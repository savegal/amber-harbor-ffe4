"""Focused checks for reusable worker texts, actions, and pagination."""

from __future__ import annotations

import sys
from pathlib import Path


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from keyboards import (  # noqa: E402
    build_page_jump_row,
    kb_offer_card,
    kb_paginated,
    kb_preview_actions,
    kb_requisites_confirm,
    kb_select_offers,
)
from texts import HISTORY_OPS_EMPTY, HISTORY_TITLE, OFFERS_LIST_TITLE  # noqa: E402


def _buttons(markup):
    return [(button.text, button.callback_data) for row in markup.inline_keyboard for button in row]


def main() -> int:
    worker_card = _buttons(kb_offer_card(42))
    assert ("→ Мои ссылки", "offer_links:42") in worker_card
    assert ("→ Ссылки", "offer_links:42") in _buttons(kb_offer_card(42, is_admin=True))

    payout_preview = kb_preview_actions()
    assert all(len(row) == 1 for row in payout_preview.inline_keyboard)
    assert ("✓ Отправить заявку на выплату", "pyt_send") in _buttons(payout_preview)
    assert all(len(row) == 1 for row in kb_requisites_confirm().inline_keyboard)
    assert ("✓ Продолжить к выплате", "pyt_done:page:0") in _buttons(
        kb_select_offers([(42, "Проект", True)])
    )

    # Equal labels still need different callbacks; page and size are clamped.
    repeated = _buttons(kb_paginated(["Одинаковое", "Одинаковое"], page=1, per_page=1, callback_prefix="list:"))
    assert ("Одинаковое", "list:item:1") in repeated
    assert ("Одинаковое", "list:item:0") not in repeated
    assert ("Одинаковое", "list:item:0") in _buttons(
        kb_paginated(["Одинаковое"], page=-4, per_page=0, callback_prefix="list:")
    )
    one_page = _buttons(kb_paginated(["A"], per_page=10, callback_prefix="list:"))
    assert all("list:info" != callback for _text, callback in one_page)
    long_list = list(range(40))
    first_page = _buttons(kb_paginated(long_list, page=0, per_page=10, callback_prefix="list:", worker_navigation=True))
    middle_page = _buttons(kb_paginated(long_list, page=2, per_page=10, callback_prefix="list:", worker_navigation=True))
    last_page = _buttons(kb_paginated(long_list, page=3, per_page=10, callback_prefix="list:", worker_navigation=True))
    assert any(callback == "list:3" for _text, callback in first_page)
    assert {callback for _text, callback in middle_page} >= {"list:0", "list:3"}
    assert any(callback == "list:0" for _text, callback in last_page)
    assert not build_page_jump_row(
        page=0, total_pages=3, first_callback="list:0", last_callback="list:2"
    )

    assert "посмотреть условия и получить ссылку" in OFFERS_LIST_TITLE
    assert "посмотреть результаты и выплаты" in HISTORY_TITLE
    assert "корректировки баланса" in HISTORY_OPS_EMPTY
    print("OK: shared worker UI checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
