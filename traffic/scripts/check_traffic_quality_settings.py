"""Regression checks for the global traffic-quality alert switch and admin UI."""

from __future__ import annotations

import asyncio
import inspect
import sys
from pathlib import Path
from types import SimpleNamespace


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app


def main() -> int:
    original_get_setting = app.get_setting
    original_set_setting = app.set_setting
    original_enabled = app._traffic_quality_notifications_are_enabled
    original_builder = app._build_traffic_quality_alert_sync
    store: dict[str, str] = {}
    try:
        app.get_setting = lambda key, default=None: store.get(str(key), default)
        app.set_setting = lambda key, value: store.__setitem__(str(key), str(value))
        app._TRAFFIC_QUALITY_NOTIFICATIONS_CACHE.update(value=None, checked_at=0.0)

        # The backwards-compatible default is enabled.
        assert app._traffic_quality_notifications_are_enabled(force_refresh=True)
        app._set_traffic_quality_notifications_enabled(False)
        assert store[app._TRAFFIC_QUALITY_NOTIFICATIONS_SETTING_KEY] == "0"
        assert not app._traffic_quality_notifications_are_enabled()

        # Disabled alerts must not even create a delayed evaluation task.
        before_keys = set(app._TRAFFIC_QUALITY_TASK_BY_KEY)
        app._schedule_traffic_quality_check(1, 2, "https://t.me/+OFF", "de")
        assert set(app._TRAFFIC_QUALITY_TASK_BY_KEY) == before_keys

        build_calls = 0

        def _count_builder(*_args, **_kwargs):
            nonlocal build_calls
            build_calls += 1
            return None

        app._build_traffic_quality_alert_sync = _count_builder
        asyncio.run(app._check_and_notify_traffic_quality(1, 2, "https://t.me/+OFF"))
        assert build_calls == 0

        app._set_traffic_quality_notifications_enabled(True)
        assert store[app._TRAFFIC_QUALITY_NOTIFICATIONS_SETTING_KEY] == "1"
        assert app._traffic_quality_notifications_are_enabled()
    finally:
        app.get_setting = original_get_setting
        app.set_setting = original_set_setting
        app._traffic_quality_notifications_are_enabled = original_enabled
        app._build_traffic_quality_alert_sync = original_builder
        app._TRAFFIC_QUALITY_NOTIFICATIONS_CACHE.update(value=None, checked_at=0.0)

    settings_source = inspect.getsource(app._show_adm_settings)
    toggle_source = inspect.getsource(app.cb_adm_settings_traffic_quality_toggle)
    check_source = inspect.getsource(app._check_and_notify_traffic_quality)
    schedule_source = inspect.getsource(app._schedule_traffic_quality_check)
    offer_quality_source = inspect.getsource(app.adm_offer_quality)
    assert "Уведомление о качестве аудитории" in settings_source
    assert "traffic_quality_set" in settings_source
    assert "не останавливает статистику и рейтинги" in settings_source
    assert "_set_traffic_quality_notifications_enabled" in toggle_source
    assert "_traffic_quality_notifications_are_enabled" in check_source
    assert "_traffic_quality_notifications_are_enabled" in schedule_source
    assert "Зафиксирована аудитория до ручной проверки" in offer_quality_source
    assert "Итог после ручной проверки" in offer_quality_source
    assert "Рейтинг трафферов по языковому риску" in offer_quality_source
    assert 'callback_data="adm_settings"' in offer_quality_source

    snapshot = {
        "quality_notifications_enabled": False,
        "quality_rows": [
            {
                "worker_id": 7,
                "worker": SimpleNamespace(display_name="Risk source"),
                "total": 30,
                "known": 20,
                "standard": 8,
                "nonstandard": 12,
                "unknown": 10,
                "share_bp": 6000,
                "unknown_share_bp": 3333,
                "sample_ready": True,
                "unknown_sample_ready": False,
            }
        ],
        "quality_totals": {
            "total": 30,
            "known": 20,
            "standard": 8,
            "nonstandard": 12,
            "unknown": 10,
            "share_bp": 6000,
            "unknown_share_bp": 3333,
        },
    }
    rich, plain = app._global_stats_quality_content(snapshot, "Оновлено")
    for text in (rich, plain):
        assert "отключены" in text
        assert "Рейтинг по языковому риску" in text
        assert "12/20" in text
        assert "10/30" in text
    assert "Нестандартные языки" in plain
    assert "Сигнал не является доказательством накрутки" in plain

    print("OK: traffic-quality setting and UI checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
