"""Focused regressions for the final bot-wide cosmetic consistency pass."""

from __future__ import annotations

import ast
import asyncio
import inspect
import os
import sys
from pathlib import Path
from types import SimpleNamespace

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

os.environ.update(DATABASE_URL="sqlite:///:memory:", APP_ENV="development", PROXIMA_DISABLE_DOTENV="true")

import app
import db
import features_ext
from keyboards import kb_approval, kb_paginated
from texts import (
    APPROVAL_ACTION_APPROVE,
    APPROVAL_ACTION_RATE,
    APPROVAL_ACTION_REJECT,
    ASK_OFFER_DESC,
)


def _buttons(markup) -> list[tuple[str, str]]:
    return [
        (str(button.text or ""), str(button.callback_data or ""))
        for row in markup.inline_keyboard
        for button in row
    ]


def _callback_handlers_without_direct_answer(source_path: Path) -> set[str]:
    tree = ast.parse(source_path.read_text(encoding="utf-8"))
    missing: set[str] = set()
    for node in tree.body:
        if not isinstance(node, (ast.AsyncFunctionDef, ast.FunctionDef)):
            continue
        decorators = " ".join(ast.unparse(item) for item in node.decorator_list)
        if "callback_query" not in decorators or not node.args.args:
            continue
        callback_arg = node.args.args[0].arg
        has_direct_answer = any(
            isinstance(item, ast.Call)
            and isinstance(item.func, ast.Attribute)
            and isinstance(item.func.value, ast.Name)
            and item.func.value.id == callback_arg
            and item.func.attr == "answer"
            for item in ast.walk(node)
        )
        if not has_direct_answer:
            missing.add(node.name)
    return missing


def main() -> int:
    db.init_db()
    # One formatter must cover small, teen, large and signed Russian counters.
    cases = {
        0: "0 заявок",
        1: "1 заявка",
        2: "2 заявки",
        5: "5 заявок",
        11: "11 заявок",
        21: "21 заявка",
        22: "22 заявки",
        25: "25 заявок",
        101: "101 заявка",
        111: "111 заявок",
        1_000_001: "1\u00a0000\u00a0001 заявка",
    }
    for value, expected in cases.items():
        assert app._fmt_count_with_word(value, "заявка", "заявки", "заявок") == expected
    assert app._fmt_signed_count_with_word(-21, "заявка", "заявки", "заявок") == "−21 заявка"

    # Boundary arrows must never request an edit of the current page.
    first_page = _buttons(kb_paginated([1, 2, 3], page=0, per_page=1, callback_prefix="test:"))
    last_page = _buttons(kb_paginated([1, 2, 3], page=2, per_page=1, callback_prefix="test:"))
    assert ("←", "test:info") in first_page
    assert ("→", "test:info") in last_page
    assert ("←", "test:0") not in first_page
    assert ("→", "test:2") not in last_page

    # Approval copy and labels stay identical between notification and card flows.
    assert ("₽ Задать ставку и одобрить", "approve_rate:123:e:p") in _buttons(kb_approval(123))
    assert APPROVAL_ACTION_APPROVE and APPROVAL_ACTION_RATE and APPROVAL_ACTION_REJECT
    start_source = inspect.getsource(app.on_start)
    moderation_source = inspect.getsource(app.adm_approval_worker_card)
    for constant_name in (
        "APPROVAL_ACTION_APPROVE",
        "APPROVAL_ACTION_RATE",
        "APPROVAL_ACTION_REJECT",
    ):
        assert constant_name in start_source
        assert constant_name in moderation_source

    # Both the button and documented dash shortcut really create an empty description.
    assert "Пропустить" in ASK_OFFER_DESC and "«-»" in ASK_OFFER_DESC
    description_source = inspect.getsource(app.adm_finish_offer)
    assert 'if description in {"-", "–", "—"}' in description_source
    assert 'description = ""' in description_source

    class _FakeState:
        def __init__(self):
            self.data = {}
            self.current_state = None

        async def update_data(self, **kwargs):
            self.data.update(kwargs)

        async def get_data(self):
            return dict(self.data)

        async def set_state(self, value):
            self.current_state = value

        async def get_state(self):
            return getattr(self.current_state, "state", self.current_state)

        async def clear(self):
            self.data.clear()

    class _FakeMessage:
        text = "-"
        from_user = SimpleNamespace(id=777)
        answers = []

        async def answer(self, text, **kwargs):
            self.answers.append((text, kwargs))

    class _FakeCallback:
        from_user = SimpleNamespace(id=777)
        message = _FakeMessage()

        async def answer(self, *_args, **_kwargs):
            return None

    fake_state = _FakeState()
    original_is_admin = app.is_admin

    try:
        app.is_admin = lambda _tg_id: True
        asyncio.run(app.adm_finish_offer(_FakeMessage(), fake_state))
        assert fake_state.data["description"] == ""
        assert fake_state.current_state == app.CreateOffer.image
        assert "*Изображение оффера*" in _FakeMessage.answers[-1][0]
        asyncio.run(app.adm_offer_create_image_skip(_FakeCallback(), fake_state))
    finally:
        app.is_admin = original_is_admin
    assert fake_state.data["offer_image_file_id"] is None
    assert fake_state.current_state == app.CreateOffer.lead_notification
    assert "При каком количестве *учтённых уникальных заявок*" in _FakeMessage.answers[-1][0]
    assert "только уведомить" in _FakeMessage.answers[-1][0]
    assert "автоматически остановить" in _FakeMessage.answers[-1][0]

    project_snapshot = {
        "project_rows": [
            {"offer_title": "Один", "is_open": True, "calculated_leads": 1, "price_cents": 100, "owed_cents": 100, "exact": True},
            {"offer_title": "Два", "is_open": True, "calculated_leads": 2, "price_cents": 200, "owed_cents": 400, "exact": True},
            {"offer_title": "Пять", "is_open": False, "calculated_leads": 5, "price_cents": 300, "owed_cents": 1500, "exact": True},
        ]
    }
    _rich, project_plain = app._global_stats_projects_content(
        project_snapshot, "За весь час", "Оновлено"
    )
    assert "1 заявка" in project_plain
    assert "2 заявки" in project_plain
    assert "5 заявок" in project_plain
    assert "Базовая ставка:" in project_plain and "За заявки:" in project_plain
    assert "Итого за заявки: <b>8</b> · <b>20 руб.</b>" in project_plain

    payment_snapshot = {
        "payment_created_count": 1,
        "payment_created_cents": 100,
        "paid_count": 2,
        "paid_cents": 200,
        "rejected_count": 5,
        "rejected_cents": 500,
        "pending_now_count": 21,
        "pending_now_cents": 2100,
    }
    _rich, payment_plain = app._global_stats_payments_content(
        payment_snapshot, "За весь час", "Оновлено"
    )
    for expected in ("1 чек", "2 чеки", "5 чеков", "21 чек"):
        assert expected in payment_plain

    # The profile uses the same complete Markdown escaping as the main bot.
    sample_name = r"Имя\_с*символами[тест]`"
    assert features_ext._md_escape(sample_name) == app._md_escape(sample_name)

    source = Path(app.__file__).read_text(encoding="utf-8")
    assert "_AutoAckMiddleware" not in source
    assert "Чек на оплату" not in source
    assert "Чеки на оплату" not in source
    assert "подачу на оплату" not in source
    assert "Используйте цей вариант" not in source
    assert "Вы уверены, що хотите" not in source
    assert '"Офер не видалено; повторите' not in source
    assert "Исправь ID каналу" not in source
    assert "Ця посилання вже була створено" not in source
    assert "змінюваті" not in source
    assert "Ціна та схвалити" not in source
    assert "Позначити оплату" not in source
    assert "не доступний для виплат" not in source
    assert "перерахунок не було завершено" not in source

    # No user-facing literal should accidentally start its body with three blank lines.
    tree = ast.parse(source)
    triple_blank_literals = [
        (getattr(node, "lineno", 0), node.value[:80])
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant)
        and isinstance(node.value, str)
        and "\n\n\n" in node.value
    ]
    assert not triple_blank_literals, triple_blank_literals

    # Every callback either answers directly or is one of the audited aliases/delegates.
    expected_delegates = {
        "cb_offer_take",
        "cb_hub_switch",
        "cb_my_stats",
        "cb_my_stats_daily",
        "adm_global",
        "adm_total_earn",
        "cb_payout_select",
        "_admin_alias",
        "adm_global_quality_refresh",
        "offer_newlink",
        "adm_offer_newlink",
        "menu_links",
        "payout_skip_usdt",
    }
    assert "await payout_without_wallet(c, state)" in inspect.getsource(app.payout_skip_usdt)
    assert "await c.answer()" in inspect.getsource(app.payout_without_wallet)
    assert _callback_handlers_without_direct_answer(Path(app.__file__)) == expected_delegates
    assert _callback_handlers_without_direct_answer(Path(features_ext.__file__)) == {"prof_req_menu"}

    print("OK: final UI consistency checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
