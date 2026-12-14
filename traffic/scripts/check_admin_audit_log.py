"""Focused regression checks for the administrator action journal."""

from __future__ import annotations

import inspect
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app
from admin_audit import (
    AUDIT_PAGE_SIZE,
    add_admin_audit_tx,
    load_admin_audit_page,
    render_admin_audit_detail,
    render_admin_audit_list,
)
from db import AdminAuditLog, Base, Worker
from keyboards import kb_admin


def _buttons(markup) -> list[tuple[str, str]]:
    return [
        (str(button.text or ""), str(button.callback_data or ""))
        for row in getattr(markup, "inline_keyboard", [])
        for button in row
    ]


def main() -> int:
    assert AdminAuditLog.__tablename__ == "admin_audit_logs"
    assert "admin_audit_logs" not in app._WIPE_DATA_TABLES
    assert ("◇ Журнал действий", "alog:all:0:a") in _buttons(kb_admin())

    with TemporaryDirectory(prefix="admin_audit_") as temp_dir:
        engine = create_engine(
            f"sqlite:///{Path(temp_dir) / 'audit.sqlite3'}",
            future=True,
        )
        Session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
        Base.metadata.create_all(engine)
        actor = SimpleNamespace(
            id=70001,
            username="admin_<one>",
            full_name="Адмін <Один>",
        )
        other_actor = SimpleNamespace(
            id=70002,
            username=None,
            full_name="Другий адміністратор",
        )

        with Session.begin() as s:
            s.add(Worker(
                tg_id=70003,
                username="system_admin",
                display_name="Системний адміністратор",
                is_approved=True,
            ))
            s.flush()
            for index in range(10):
                record = add_admin_audit_tx(
                    s,
                    actor if index != 8 else other_actor,
                    category="offers" if index % 2 == 0 else "payments",
                    action_key=f"test_action_{index}",
                    summary=f"Змінив <офер> №{index}",
                    target_type="Офер",
                    target_id=index,
                    target_label=f"Тест {index}",
                    details={
                        "status": "Готово",
                        "count": index,
                        "bot_token": "must-not-be-stored",
                        "wallet_address": "must-not-be-stored",
                    },
                )
                record.created_at = datetime.now(timezone.utc) - timedelta(minutes=index)
            add_admin_audit_tx(
                s,
                70003,
                category="system",
                action_key="integer_actor",
                summary="Системна дія",
                details={f"field_{index}": "<&>" * 200 for index in range(12)},
            )

        with Session() as s:
            first_page = load_admin_audit_page(
                s, filter_key="all", page=0
            )
            assert first_page["total"] == 11
            assert first_page["recent_24h"] == 11
            assert first_page["pages"] == 2
            assert first_page["page_size"] == AUDIT_PAGE_SIZE
            assert len(first_page["rows"]) == AUDIT_PAGE_SIZE
            assert first_page["rows"][0].action_key == "test_action_0"

            offers_page = load_admin_audit_page(
                s, filter_key="offers", page=0
            )
            assert offers_page["total"] == 5
            assert all(row.category == "offers" for row in offers_page["rows"])

            mine_page = load_admin_audit_page(
                s, filter_key="all", page=0, actor_tg_id=70001
            )
            assert mine_page["total"] == 9
            assert all(row.admin_tg_id == 70001 for row in mine_page["rows"])

            stored = s.scalar(
                select(AdminAuditLog).where(AdminAuditLog.action_key == "test_action_0")
            )
            assert stored is not None
            details = json.loads(stored.details_json)
            assert details["status"] == "Готово"
            assert details["count"] == "0"
            assert "bot_token" not in details
            assert "wallet_address" not in details

            list_text = render_admin_audit_list(first_page, mine_only=False)
            detail_text = render_admin_audit_detail(stored)
            assert "Журнал действий администраторов" in list_text
            assert "За 24 часа: <b>11</b>" in list_text
            assert "&lt;офер&gt;" in list_text
            assert "admin_&lt;one&gt;" in list_text
            assert "must-not-be-stored" not in detail_text
            assert "Telegram ID:" in detail_text

            system_record = s.scalar(
                select(AdminAuditLog).where(AdminAuditLog.action_key == "integer_actor")
            )
            assert system_record is not None
            assert system_record.admin_username == "system_admin"
            assert system_record.admin_name == "Системний адміністратор"
            system_details = json.loads(system_record.details_json)
            assert len(system_details) == 8
            assert all(len(value) <= 160 for value in system_details.values())
            system_detail_text = render_admin_audit_detail(system_record)
            assert len(list_text.encode("utf-16-le")) // 2 <= 4096
            assert len(system_detail_text.encode("utf-16-le")) // 2 <= 4096

            custom_page = load_admin_audit_page(
                s, filter_key="all", page=1, page_size=3
            )
            custom_text = render_admin_audit_list(custom_page, mine_only=False)
            assert "<b>4.</b>" in custom_text

            for invalid_kwargs in (
                {"category": "unknown", "action_key": "valid", "summary": "valid"},
                {"category": "system", "action_key": " ", "summary": "valid"},
                {"category": "system", "action_key": "valid", "summary": " \n "},
            ):
                try:
                    add_admin_audit_tx(s, actor, **invalid_kwargs)
                except ValueError:
                    pass
                else:
                    raise AssertionError(f"Invalid audit payload accepted: {invalid_kwargs!r}")

        original_session = app.session
        try:
            app.session = lambda: Session()
            panel_text, panel_markup = app._admin_audit_view(
                filter_key="offers",
                page=0,
                viewer_tg_id=70001,
                mine_only=True,
            )
        finally:
            app.session = original_session
            engine.dispose()

        callbacks = [callback for _label, callback in _buttons(panel_markup)]
        assert "Фильтр: <b>Офферы</b> · только мои действия" in panel_text
        assert any(callback.startswith("alogv:") for callback in callbacks)
        assert "alog:all:0:m" in callbacks
        assert "alog:offers:0:a" in callbacks
        assert "admin" in callbacks
        assert all(len(callback.encode("utf-8")) <= 64 for callback in callbacks)

    # Critical mutations must append their entry inside the same transaction.
    for handler in (
        app.cb_approve,
        app.cb_deny,
        app.adm_link_limit_apply,
        app.cb_pay_ok,
        app.cb_pay_decline,
        app.adm_block_confirm,
        app.adm_unblock_confirm,
    ):
        assert "add_admin_audit_tx(" in inspect.getsource(handler)

    print("Admin audit log checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
