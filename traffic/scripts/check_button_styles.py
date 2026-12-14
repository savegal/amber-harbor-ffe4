"""Regression checks for semantic inline button colors and Telegram payloads."""

from __future__ import annotations

import os
from pathlib import Path
import sys


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
os.environ["DATABASE_URL"] = "sqlite:///:memory:"
os.environ["APP_ENV"] = "development"
os.environ.setdefault("BOT_TOKEN", "123456:TESTTOKEN")

import app  # noqa: E402
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup  # noqa: E402
from aiogram.utils.keyboard import InlineKeyboardBuilder  # noqa: E402
from group_ui import _menu_markup  # noqa: E402
from keyboards import kb_main  # noqa: E402


def _styles(markup):
    return {button.text: button.style for row in markup.inline_keyboard for button in row}


def _assert_clean_payload(markup):
    payload = markup.model_dump(exclude_none=True)
    for row in payload["inline_keyboard"]:
        for button in row:
            assert button.get("style") in {None, "primary", "success", "danger"}, button


def main() -> int:
    cases = (
        ("→ Открыть текущий оффер", "offer_open:47:from:menu", app.INLINE_BUTTON_STYLE_NEUTRAL),
        ("× Отменить", "adm_offer_cancel", app.INLINE_BUTTON_STYLE_NEUTRAL),
        ("× Снять выбор", "pyt_clear:page:1", app.INLINE_BUTTON_STYLE_NEUTRAL),
        ("✓ Оплачено", "adm_payments:paid:0", app.INLINE_BUTTON_STYLE_NEUTRAL),
        ("× Отклонено", "adm_payments:declined:0", app.INLINE_BUTTON_STYLE_NEUTRAL),
        ("Случаи блокировки", "tg:list:incidents:0", app.INLINE_BUTTON_STYLE_NEUTRAL),
        ("+ Создать оффер", "adm_offer_create", app.INLINE_BUTTON_STYLE_PRIMARY),
        ("✓ Создать оффер", "adm_offer_confirm", app.INLINE_BUTTON_STYLE_SUCCESS),
        ("✓ Разблокировать", "adm_unblock:10", app.INLINE_BUTTON_STYLE_SUCCESS),
        ("₽ Отметить оплаченным", "pay_approve:10", app.INLINE_BUTTON_STYLE_SUCCESS),
        ("■ Выключить", "gr:off", app.INLINE_BUTTON_STYLE_DANGER),
        ("Отменить разрешение", "tg:revoke:1:2:0", app.INLINE_BUTTON_STYLE_DANGER),
        ("Повторить блокировку", "team_guard:retry:4:0", app.INLINE_BUTTON_STYLE_DANGER),
        ("⌕ Проверить прежних участников", "tg:scan", app.INLINE_BUTTON_STYLE_PRIMARY),
    )
    for label, callback, expected in cases:
        assert app._infer_inline_button_style(label, callback) == expected, (label, callback)

    main_menu = kb_main(is_admin=True, active_offers_count=1, active_offer_id=47)
    main_styles = _styles(main_menu)
    assert main_styles["→ Открыть текущий оффер"] == "primary"
    assert main_styles["≡ История"] is None
    assert main_styles["◎ Профиль"] is None
    _assert_clean_payload(main_menu)

    group_styles = _styles(_menu_markup(configured=True))
    assert group_styles["+ Выбрать группу"] == "primary"
    assert group_styles["Ⅱ Отключить группу"] == "danger"
    assert group_styles["↻ Обновить"] is None
    assert group_styles["≡ Случаи блокировки"] is None

    builder = InlineKeyboardBuilder()
    builder.button(text="× Отменить", callback_data="adm_offer_cancel")
    builder.button(text="✓ Сохранить", callback_data="save:1")
    builder.button(text="← Назад", callback_data="menu", style="default")
    built = builder.as_markup()
    assert _styles(built) == {"× Отменить": None, "✓ Сохранить": "success", "← Назад": None}
    _assert_clean_payload(built)

    direct = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="Удалить", callback_data="delete:1", style="primary")],
        [InlineKeyboardButton(text="← Назад", callback_data="menu")],
    ])
    assert _styles(direct) == {"Удалить": "primary", "← Назад": None}
    _assert_clean_payload(direct)

    # History inserts its refresh row after as_markup(). Such buttons must be
    # safe immediately, without another pass through the markup constructor.
    direct.inline_keyboard.insert(0, [
        InlineKeyboardButton(text="↻ Обновить", callback_data="history:page:0"),
    ])
    _assert_clean_payload(direct)
    assert "__neutral__" not in direct.model_dump_json(exclude_none=True)

    neutral = InlineKeyboardButton(text="Удалить", callback_data="delete:2", style="default")
    assert neutral.style is None
    builder = InlineKeyboardBuilder()
    builder.row(neutral)
    explicit_neutral = builder.as_markup()
    assert _styles(explicit_neutral)["Удалить"] is None
    for _ in range(3):
        app._apply_inline_button_styles_to_markup(explicit_neutral)
        _assert_clean_payload(explicit_neutral)
        assert _styles(explicit_neutral)["Удалить"] is None

    for unsupported in ("__neutral__", "default", "blue", "link", ""):
        button = InlineKeyboardButton(text="Удалить", callback_data="delete:3", style=unsupported)
        assert button.style is None, unsupported
        _assert_clean_payload(InlineKeyboardMarkup(inline_keyboard=[[button]]))
    print("Inline button styles: OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
