"""Regression checks for contextual Back navigation in Telegram panels."""

from __future__ import annotations

import inspect
import sys
from pathlib import Path


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app
from keyboards import kb_offer_card


def _buttons(markup) -> list[tuple[str, str]]:
    return [
        (str(button.text or ""), str(button.callback_data or ""))
        for row in getattr(markup, "inline_keyboard", [])
        for button in row
    ]


def main() -> int:
    from unittest.mock import patch
    import hub_navigation
    from hub_navigation import Trail, is_back, readable

    root = Trail().next("hub:main", 42, back=False, reset=True)
    first = root.next("offers:page:2", 42, back=False, reset=False)
    paged = first.next("offers:page:3", 42, back=False, reset=False)
    switched = paged.next("hub:soft", 43, back=False, reset=False)
    assert switched.previous == ("hub:main", "offers:page:3")
    assert switched.next(switched.previous[-1], 43, back=True, reset=False).previous == ("hub:main",)
    assert switched.next("hub:main", 43, back=False, reset=True).previous == ()
    workspace = root.next(readable("hub:workspace"), 42, back=False, reset=False)
    for route in ("hub:soft:account_list", "hub:soft:proxies", "ar:home", "fb:home", "ts:list:7:3:0"):
        section = workspace.next(readable(route), 42, back=False, reset=False)
        assert section.previous[-1] == "hub:workspace"
        assert section.next("hub:workspace", 42, back=True, reset=False) == workspace
    assert readable("hub:soft:accounts") is None  # Starts an import draft.
    assert readable("ts:offer:7:3:5") is None  # May schedule a replacement immediately.
    assert readable("ts:pick:7:3:5") is None
    assert readable("adm_payments:pending:3") == "adm_payments:pending:3"
    assert readable("payout:confirm:3") is None
    assert readable("adm_payments:approve:3") is None
    assert readable("adm_soft_toggle:5:0:2:confirm") is None
    assert readable("adm_link_perm_edit:5") is None
    assert is_back("◇ ‹ К списку") and not is_back("← Ранее")
    settings = {}
    with (patch.object(hub_navigation, "get_setting", side_effect=settings.get),
          patch.object(hub_navigation, "set_setting", side_effect=settings.__setitem__)):
        awaiting = switched.next("wc:r:" + "a" * 32, 43, back=False, reset=False, pending_update=80)
        hub_navigation.acknowledge_delivery(100, 79, 45)
        hub_navigation.save(100, awaiting)
        assert hub_navigation.load(100) == awaiting
        hub_navigation.acknowledge_delivery(100, 80, 46)
        restored = hub_navigation.load(100)
        assert restored.message_id == 46 and restored.previous == awaiting.previous
    offer_id = 731

    # An admin using the ordinary offer catalogue must remain in that
    # catalogue; being an admin alone must not switch the Back destination.
    ordinary_stats = app._admin_offer_subview_callback(
        "adm_offer_stats",
        offer_id,
        page=0,
        return_offer_page=7,
    )
    ordinary_buttons = _buttons(kb_offer_card(
        offer_id,
        is_admin=True,
        back_callback="offers:page:7",
        links_callback=f"offer_links:{offer_id}:page:0:op:7",
        stats_callback=ordinary_stats,
        stop_callback=f"offer_stop:{offer_id}:r:o:7",
    ))
    assert ("← Назад", "offers:page:7") in ordinary_buttons
    assert ("▤ Статистика", ordinary_stats) in ordinary_buttons
    assert ("⊘ Остановить", f"offer_stop:{offer_id}:r:o:7") in ordinary_buttons
    assert app._admin_offer_subview_back_callback(offer_id, 7) == (
        f"offer_open:{offer_id}:page:7"
    )
    assert app._offer_return_card_callback(offer_id, "o", 7) == (
        f"offer_open:{offer_id}:page:7"
    )
    assert app._offer_return_list_callback("o", 7) == "offers:page:7"

    # Administrator catalogue pages are preserved through the card,
    # analytics screens and destructive confirmations.
    admin_stats = app._admin_offer_subview_callback(
        "adm_offer_stats",
        offer_id,
        page=3,
        return_admin_page=11,
    )
    assert app._parse_admin_offer_subview_admin_page(admin_stats) == 11
    assert app._admin_offer_subview_back_callback(offer_id, None, 11) == (
        f"adm_offer_detail:{offer_id}:sp:11"
    )
    assert app._offer_return_card_callback(offer_id, "a", 11) == (
        f"adm_offer_detail:{offer_id}:sp:11"
    )
    assert app._offer_return_list_callback("a", 11) == "adm_offers:page:11"
    assert app._parse_offer_return_context(
        f"offer_stop_confirm:{offer_id}:r:a:11"
    ) == ("a", 11)

    # The payments panel remembers whether it was opened from the global
    # payment list or from the traffer card, including nested confirmations.
    from_card = app._team_payables_worker_callback(
        912,
        5,
        from_worker_card=True,
        suffix="refresh:details:2",
    )
    from_list = app._team_payables_worker_callback(
        912,
        5,
        from_worker_card=False,
        suffix="refresh:details:2",
    )
    assert app._payables_from_worker_card(from_card)
    assert not app._payables_from_worker_card(from_list)
    assert from_card.endswith(":src:w")
    assert not from_list.endswith(":src:w")
    nested = app._with_payables_origin(
        "adm_team_payables_mark_bundle_confirm:912:normal:pg:5",
        True,
    )
    assert app._payables_from_worker_card(nested)
    assert app._extract_source_page(nested) == 5

    worker_card_source = inspect.getsource(app.adm_worker_card)
    payables_source = inspect.getsource(app._render_admin_team_payables_worker_panel)
    assert "from_worker_card=True" in worker_card_source
    assert 'text="← К карточке траффера"' in payables_source
    assert 'text="← К списку выплат"' in payables_source

    # Transition channels preserve both entry points: Settings returns to
    # Settings, while a detail opened from a traffer card returns to that card.
    assert app._admin_transition_list_callback(4, "admin") == "adm_transitions:page:4"
    assert app._admin_transition_list_callback(4, "settings") == (
        "adm_transitions:page:4:src:settings"
    )
    settings_buttons = _buttons(app._admin_transition_list_markup(
        {
            "page": 0,
            "total_pages": 1,
            "items": [],
        },
        source="settings",
    ))
    assert ("← Назад", "adm_settings") in settings_buttons
    transition_detail_source = inspect.getsource(app.adm_transition_detail)
    assert 'source_kind == "worker"' in transition_detail_source
    assert 'back_text = "← К карточке траффера"' in transition_detail_source

    # Representative production IDs and pages must remain valid Telegram
    # callback payloads (Telegram accepts at most 64 UTF-8 bytes).
    representative_callbacks = (
        app._admin_offer_subview_callback(
            "adm_offer_quality_refresh",
            9_999_999,
            page=999,
            return_admin_page=999,
        ),
        app._team_payables_worker_callback(
            9_999_999,
            999,
            from_worker_card=True,
            suffix="refresh:details:999",
        ),
        "adm_transition:9999999:worker:9999999:page:999",
        app._admin_transition_list_callback(999, "settings"),
    )
    for callback in representative_callbacks:
        assert len(callback.encode("utf-8")) <= 64, callback

    print("OK: contextual Back navigation checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
