"""Small regression checks for the configurable project-top entry point."""

from __future__ import annotations

import inspect
import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app
from keyboards import kb_main


def _callbacks(markup) -> set[str]:
    return {
        button.callback_data
        for row in markup.inline_keyboard
        for button in row
        if button.callback_data
    }


def main() -> int:
    assert "project_top" not in _callbacks(kb_main(is_admin=False, show_project_top=False))
    assert "project_top" in _callbacks(kb_main(is_admin=False, show_project_top=True))
    assert "project_top" in _callbacks(kb_main(is_admin=True, show_project_top=True))
    # Team leads remain ordinary traffers in public ranking. Only configured
    # owners are excluded from it.
    top_source = inspect.getsource(app.cb_project_top_offer)
    assert "if not is_owner(candidate.tg_id)" in top_source

    original_get_setting = app.get_setting
    try:
        app.get_setting = lambda _key, _default=None: "1"
        assert app._project_top_is_enabled()
        app.get_setting = lambda _key, _default=None: "off"
        assert not app._project_top_is_enabled()
    finally:
        app.get_setting = original_get_setting

    print("OK: project-top visibility checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
