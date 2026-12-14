"""Regression checks for large-number and Telegram text-limit formatting."""

from __future__ import annotations

import sys
from decimal import Decimal
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from keyboards import _button_text, build_pagination_row, kb_paginated
from utils import TELEGRAM_MESSAGE_MAX_UTF16_UNITS, fit_telegram_text, fmt_count, fmt_price


def _utf16_units(value: str) -> int:
    return len(value.encode("utf-16-le")) // 2


def main() -> int:
    assert fmt_count(1_234_567_890) == "1\u00a0234\u00a0567\u00a0890"
    assert fmt_price(Decimal("1234567890.25")) == "1\u00a0234\u00a0567\u00a0890.25"

    huge_price = fmt_price(Decimal("1e100"))
    assert huge_price.replace("\u00a0", "") == "1" + ("0" * 100)

    assert fit_telegram_text(0) == "0"
    fitted = fit_telegram_text("😀" * 3_000)
    assert _utf16_units(fitted) <= TELEGRAM_MESSAGE_MAX_UTF16_UNITS
    assert fitted.endswith("… Текст сокращён.")

    assert _button_text(0) == "0"
    button_label = _button_text("😀" * 100)
    assert _utf16_units(button_label) <= 64
    assert button_label.endswith("…")

    pagination = build_pagination_row(
        page=1_234_567,
        total_pages=9_876_543,
        prev_callback="prev",
        info_callback="info",
        next_callback="next",
        prev_text="‹" * 100,
        next_text="›" * 100,
    )
    assert pagination[1].text == "1\u00a0234\u00a0568/9\u00a0876\u00a0543"
    assert all(_utf16_units(button.text) <= 64 for button in pagination)

    markup = kb_paginated(
        [f"Проект {index}: " + ("Очень длинное название " * 5) for index in range(25)],
        page=1,
        per_page=10,
        callback_prefix="large_ui:",
        back_callback="menu",
    )
    assert len(markup.inline_keyboard) == 12
    assert all(
        _utf16_units(button.text) <= 64
        for row in markup.inline_keyboard
        for button in row
    )

    # Production IDs and nested return contexts must still fit Telegram's
    # 64-byte callback_data limit.
    large_callbacks = [
        "padc:9999999999:9999999999:wh:9999999999:999:pg:999:dpg:999",
        "pmuc:9999999999:wh:9999999999:999:pg:999:dpg:999",
        "tmpa:9999999999:9999999999:page:999:pg:999",
    ]
    assert all(len(value.encode("utf-8")) <= 64 for value in large_callbacks)

    print("OK: large-number and Telegram UI-limit checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
