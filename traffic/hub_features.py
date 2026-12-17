"""Central feature policy for Proxima Hub integration in Traffic.

In Proxima Hub, greetings, audience collection, and delegated team-lead
permissions are disabled by default (even for the owner) and ignore any
pre-existing database configuration flags or role rows.
"""
from __future__ import annotations

from collections.abc import Collection
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True, slots=True)
class HubFeatures:
    """Immutable feature toggles enforced across Traffic handlers and tasks."""

    greetings: bool = False
    audience_collection: bool = False
    teamleads: bool = False
    lead_notifier_ui: bool = False


HUB_FEATURES = HubFeatures()


def disabled_feature_for_callback(
    callback_data: str | None,
    features: HubFeatures = HUB_FEATURES,
) -> str | None:
    """Return the disabled feature key matching a Telegram callback payload."""
    data = str(callback_data or "").strip()
    if not data:
        return None
    if not features.greetings and data.startswith("gr:"):
        return "greetings"
    if not features.audience_collection and data.startswith("adm_audience"):
        return "audience_collection"
    if not features.teamleads and data.startswith("tl:"):
        return "teamleads"
    if not features.lead_notifier_ui and data.startswith(("adm_notifier", "adm_wln")):
        return "lead_notifier_ui"
    return None


def disabled_feature_for_state(
    raw_state: str | None,
    features: HubFeatures = HUB_FEATURES,
) -> str | None:
    """Return the disabled feature key matching an Aiogram FSM state name."""
    state_name = str(raw_state or "").strip()
    if not state_name:
        return None
    state_group = state_name.split(":", 1)[0]
    if not features.lead_notifier_ui and state_group.rsplit(".", 1)[-1] == "AdminNotifierTokenFlow":
        return "lead_notifier_ui"
    if not features.greetings and (
        state_group == "GreetingInput" or state_group.endswith(".GreetingInput")
    ):
        return "greetings"
    if not features.teamleads and (
        state_group == "TeamLeadEditorFlow"
        or state_group.endswith(".TeamLeadEditorFlow")
    ):
        return "teamleads"
    return None


def disabled_action_message(feature_key: str) -> str:
    """Return a concise Russian alert/message for a disabled Traffic feature."""
    if feature_key == "greetings":
        return "⊘ Раздел «Приветствия» отключён в Proxima Hub."
    if feature_key == "audience_collection":
        return "⊘ Раздел «Сбор заявок и подписчиков» отключён в Proxima Hub."
    if feature_key == "teamleads":
        return "⊘ Делегирование прав тимлидам отключено в Proxima Hub."
    return "⊘ Этот раздел отключён в Proxima Hub."


def worker_can_enter(
    worker: Any,
    section: str = "traffic",
    *,
    owner_ids: Collection[int] = (),
) -> bool:
    """Return whether ``worker`` is permitted to enter ``section`` ('traffic' or 'soft').

    Fail-closed: unapproved or blocked workers cannot enter either section, and
    Soft additionally requires explicit ``soft_access=True`` (owners excepted).
    """
    normalized_section = str(section or "traffic").strip().lower()
    if normalized_section not in {"traffic", "soft"}:
        return False
    if worker is None:
        return False
    try:
        tg_id = int(getattr(worker, "tg_id", 0) or 0)
    except (TypeError, ValueError):
        return False
    if tg_id <= 0:
        return False
    normalized_owners = {int(x) for x in owner_ids}
    if tg_id in normalized_owners:
        return True
    if not bool(getattr(worker, "is_approved", False)) or bool(getattr(worker, "is_blocked", False)):
        return False
    if normalized_section == "traffic":
        return True
    return bool(getattr(worker, "soft_access", False))


def resolve_worker_section(
    worker: Any,
    *,
    owner_ids: Collection[int] = (),
) -> str:
    """Resolve the active Hub section ('traffic', 'soft', or 'denied') fail-closed."""
    if not worker_can_enter(worker, "traffic", owner_ids=owner_ids):
        return "denied"
    preferred = str(getattr(worker, "last_section", "traffic") or "traffic").strip().lower()
    if preferred == "soft" and worker_can_enter(worker, "soft", owner_ids=owner_ids):
        return "soft"
    return "traffic"


def disabled_action(
    data: Any,
    features: HubFeatures = HUB_FEATURES,
) -> str | None:
    """Inspect callback text, Aiogram event, or mapping and return disabled reason.

    Returns a Russian message when the action belongs to a disabled feature,
    or ``None`` when permitted by the Hub feature policy.
    """
    if data is None:
        return None
    if isinstance(data, str):
        feature = disabled_feature_for_callback(data, features)
        return disabled_action_message(feature) if feature else None
    if isinstance(data, dict):
        cb = data.get("callback_data") or data.get("data")
        state_name = data.get("state")
        feature = disabled_feature_for_callback(cb, features) or disabled_feature_for_state(
            state_name, features
        )
        return disabled_action_message(feature) if feature else None
    cb_data = getattr(data, "data", None)
    feature = disabled_feature_for_callback(cb_data, features)
    if feature:
        return disabled_action_message(feature)
    state_attr = getattr(data, "state", None)
    if isinstance(state_attr, str):
        feature = disabled_feature_for_state(state_attr, features)
        if feature:
            return disabled_action_message(feature)
    return None
