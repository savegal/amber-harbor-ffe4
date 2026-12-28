"""Restore the forms that have enough context to resume from a fresh screen."""
import json

from db import get_setting, set_setting


OFFER_STATES = {
    "CreateOffer:title", "CreateOffer:channel", "CreateOffer:billing_basis",
    "CreateOffer:worker_price", "CreateOffer:customer_price", "CreateOffer:desc",
    "CreateOffer:image", "CreateOffer:lead_notification", "CreateOffer:lead_notification_action",
    "CreateOffer:preview", "EditOffer:title", "EditOffer:description",
}
_OFFER_FIELDS = {
    "title", "channel", "billing_basis", "worker_price", "customer_price", "description",
    "copy_offer_id", "copy_channel_title",
    "lead_notification_threshold", "lead_notification_action", "create_token", "platform_group",
    "offer_id", "offer_edit_return_mode", "offer_edit_return_page",
    "offer_image_file_id", "offer_image_visible", "offer_image_source_offer_id", "offer_image_source_title",
}
_PAYOUT_FIELDS = {
    "sel", "allow_adjustment_only", "payout_page", "payout_return_callback",
    "payout_entry_offer_id", "payout_without_wallet",
}


def _key(tg_id: int, kind: str) -> str:
    return f"hub_{kind}_draft:{tg_id}"


def save_draft(tg_id: int, state: str, data: dict) -> None:
    if state in OFFER_STATES:
        retained = {key: value for key, value in data.items() if key in _OFFER_FIELDS}
        if not retained:
            return
        saved = {"state": state, "data": retained}
        set_setting(_key(tg_id, "offer"), json.dumps(saved))
    elif state.startswith("PayForm:"):
        # Retain the selection and method. Wallets and amounts are rebuilt on review.
        retained = {key: value for key, value in data.items() if key in _PAYOUT_FIELDS}
        if retained.get("sel") or retained.get("allow_adjustment_only"):
            retained["resume_review"] = state == "PayForm:preview"
            set_setting(_key(tg_id, "payout"), json.dumps(retained))


def read_draft(tg_id: int, kind: str) -> dict | None:
    raw = get_setting(_key(tg_id, kind))
    if raw:
        value = json.loads(raw)
        if isinstance(value, dict) and (
            kind != "payout" or value.get("sel") or value.get("allow_adjustment_only")
        ):
            return value
    return None


def clear_draft(tg_id: int, kind: str) -> None:
    set_setting(_key(tg_id, kind), "")
