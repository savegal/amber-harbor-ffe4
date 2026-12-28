"""Fail-closed delegated access policy for the bot's team-lead role."""

from __future__ import annotations

from contextvars import ContextVar, Token
from dataclasses import dataclass
from datetime import datetime
from typing import Iterable

from sqlalchemy import select

from config import CFG
from db import TeamLeadPermission, TeamLeadRole, Worker, session
from hub_features import HUB_FEATURES


OWNER_ONLY = "__owner_only__"

_CURRENT_TEAMLEAD_TG_ID: ContextVar[int | None] = ContextVar(
    "current_teamlead_tg_id", default=None
)
_CURRENT_TEAMLEAD_PERMISSION: ContextVar[str | None] = ContextVar(
    "current_teamlead_permission", default=None
)


def bind_teamlead_action_context(
    tg_id: int,
    permission_key: str | None,
) -> tuple[Token, Token]:
    """Bind the delegated actor snapshot to this asynchronous handler task."""
    return (
        _CURRENT_TEAMLEAD_TG_ID.set(int(tg_id)),
        _CURRENT_TEAMLEAD_PERMISSION.set(permission_key),
    )


def reset_teamlead_action_context(tokens: tuple[Token, Token]) -> None:
    _CURRENT_TEAMLEAD_PERMISSION.reset(tokens[1])
    _CURRENT_TEAMLEAD_TG_ID.reset(tokens[0])


def current_teamlead_action_context() -> tuple[int | None, str | None]:
    """Return the team lead and right captured when processing began."""
    return _CURRENT_TEAMLEAD_TG_ID.get(), _CURRENT_TEAMLEAD_PERMISSION.get()


@dataclass(frozen=True)
class PermissionSpec:
    key: str
    label: str
    description: str
    group: str


PERMISSION_GROUPS: tuple[tuple[str, str, str], ...] = (
    ("offers", "▣ Офферы", "Создание, статус, ставки и заявки на выплату"),
    ("workers", "◎ Трафферы", "Карточки, модерация, ставки, лимиты и уведомления"),
    ("traffic", "→ Ссылки", "Запросы, лимиты, поиск и переходники"),
    ("money", "₽ Статистика и финансы", "Аналитика, чеки, выплаты и списания"),
    ("system", "◇ Система", "Журнал, рассылка и рабочие настройки"),
)


PERMISSION_SPECS: tuple[PermissionSpec, ...] = (
    PermissionSpec("offers.view", "Просмотр и статистика", "Карточки, ссылки, качество и пересечения", "offers"),
    PermissionSpec("offers.create", "Создание офферов", "Полный мастер создания и автозапуск", "offers"),
    PermissionSpec("offers.edit", "Редактирование офферов", "Название, описание, изображение и отзыв", "offers"),
    PermissionSpec("offers.stop", "Остановка офферов", "Ручная остановка с финальным снимком", "offers"),
    PermissionSpec("offers.delete", "Удаление офферов", "Необратимое удаление выбранного оффера", "offers"),
    PermissionSpec("offers.rates", "Ставки в оффере", "Персональные ставки завершённого оффера", "offers"),
    PermissionSpec("offers.leads_adjust", "Коррекция заявок", "Проверенное уменьшение или восстановление итога отдельной ссылки", "offers"),
    PermissionSpec("offers.payments", "Заявки по офферу", "Разрешить, заблокировать или задержать", "offers"),
    PermissionSpec("workers.view", "Просмотр трафферов", "Список, карточки, профили и проекты", "workers"),
    PermissionSpec("workers.moderate", "Модерация", "Одобрение и отклонение новых трафферов", "workers"),
    PermissionSpec("workers.block", "Блокировка", "Блокировка и разблокировка профилей", "workers"),
    PermissionSpec("workers.rates", "Персональные ставки", "Глобальная персональная ставка траффера", "workers"),
    PermissionSpec("workers.limits", "Лимиты заявок", "Глобальные и проектные лимиты", "workers"),
    PermissionSpec("workers.notifier", "Уведомления траффера", "Персональный режим уведомлений о заявках", "workers"),
    PermissionSpec("links.manage", "Ссылки", "Запросы, лимиты, поиск и дополнительные ссылки", "traffic"),
    PermissionSpec("channel_admins.view", "Админы каналов", "Роли, проекты, источники и пересечения", "traffic"),
    PermissionSpec("channel_admins.manage", "Проверка админов", "Ручное обновление списка администраторов", "traffic"),
    PermissionSpec("channel_admins.export", "Выгрузка аудитории", "ID и подробные данные из аналитики каналов", "traffic"),
    PermissionSpec("transitions.view", "Переходники", "Статус, ошибки и диагностика автозамены", "traffic"),
    PermissionSpec("stats.global", "Глобальная статистика", "Все периоды, офферы и качество аудитории", "money"),
    PermissionSpec("finance.view", "Просмотр финансов", "Балансы, чеки, проекты и история оплат", "money"),
    PermissionSpec("payments.manage", "Управление выплатами", "Проверка чеков и ручные отметки оплаты", "money"),
    PermissionSpec("deductions.manage", "Списания и взаимозачёт", "Создание и закрытие списаний", "money"),
    PermissionSpec("audit.view", "Журнал действий", "Просмотр своих и всех административных изменений", "system"),
    PermissionSpec("broadcast.send", "Рассылка", "Массовое сообщение выбранному сегменту", "system"),
    PermissionSpec("settings.manage", "Настройки", "Рабочие глобальные переключатели бота", "system"),
)

PERMISSIONS = {spec.key: spec for spec in PERMISSION_SPECS}
ALL_PERMISSIONS = frozenset(PERMISSIONS)
GROUP_PERMISSION_KEYS = {
    group_key: tuple(spec.key for spec in PERMISSION_SPECS if spec.group == group_key)
    for group_key, _label, _description in PERMISSION_GROUPS
}

PERMISSION_DEPENDENCIES: dict[str, frozenset[str]] = {
    "offers.create": frozenset({"offers.view"}),
    "offers.edit": frozenset({"offers.view"}),
    "offers.stop": frozenset({"offers.view"}),
    "offers.delete": frozenset({"offers.view"}),
    "offers.rates": frozenset({"offers.view"}),
    "offers.leads_adjust": frozenset({"offers.view", "workers.view", "finance.view"}),
    "offers.payments": frozenset({"offers.view"}),
    "workers.block": frozenset({"workers.view"}),
    "workers.rates": frozenset({"workers.view"}),
    "workers.limits": frozenset({"workers.view"}),
    "workers.notifier": frozenset({"workers.view"}),
    "payments.manage": frozenset({"finance.view"}),
    "deductions.manage": frozenset({"finance.view", "workers.view"}),
    "channel_admins.manage": frozenset({"channel_admins.view"}),
    "channel_admins.export": frozenset({"channel_admins.view"}),
}

PERMISSION_PRESETS: dict[str, tuple[str, str, frozenset[str]]] = {
    "operations": (
        "✦ Операционный",
        "Безопасный набор для ежедневного замещения владельца",
        frozenset({
            "offers.view", "offers.create", "offers.edit", "offers.stop",
            "workers.view", "workers.moderate", "workers.limits",
            "workers.notifier", "links.manage", "transitions.view",
            "stats.global", "audit.view",
        }),
    ),
    "full": (
        "◇ Полный заместитель",
        "Все делегированные права, включая финансовые",
        ALL_PERMISSIONS,
    ),
    "readonly": (
        "◉ Только просмотр",
        "Аналитика и карточки без изменений",
        frozenset({
            "offers.view", "workers.view", "transitions.view",
            "stats.global", "finance.view", "audit.view",
        }),
    ),
}


@dataclass(frozen=True)
class TeamLeadAccess:
    worker_id: int
    tg_id: int
    permissions: frozenset[str]
    revision: int
    appointed_by_tg_id: int
    appointed_at: datetime | None
    updated_by_tg_id: int
    updated_at: datetime | None


def is_owner(tg_id: int | str | None) -> bool:
    try:
        return int(tg_id) in {int(value) for value in CFG.ADMIN_IDS}
    except (TypeError, ValueError):
        return False


def is_delegated_self_target(
    actor_tg_id: int | str | None,
    target_tg_id: int | str | None,
) -> bool:
    """Prevent a delegated administrator from changing their own conditions."""
    try:
        actor_id = int(actor_tg_id)
        target_id = int(target_tg_id)
    except (TypeError, ValueError):
        return False
    return actor_id == target_id and not is_owner(actor_id)


def normalize_permissions(values: Iterable[object]) -> frozenset[str]:
    return frozenset(
        str(value)
        for value in values
        if str(value) in ALL_PERMISSIONS
    )


def coherent_permission_selection(values: Iterable[object]) -> frozenset[str]:
    """Add navigation prerequisites to a draft until it is logically usable."""
    selected = set(normalize_permissions(values))
    changed = True
    while changed:
        changed = False
        for permission_key in tuple(selected):
            for dependency in PERMISSION_DEPENDENCIES.get(permission_key, frozenset()):
                if dependency not in selected:
                    selected.add(dependency)
                    changed = True
    return frozenset(selected)


def change_permission_selection(
    values: Iterable[object],
    permission_key: str,
    *,
    enabled: bool,
) -> frozenset[str]:
    """Toggle a right while preserving all navigation dependencies."""
    if permission_key not in ALL_PERMISSIONS:
        return coherent_permission_selection(values)
    selected = set(coherent_permission_selection(values))
    if enabled:
        selected.add(permission_key)
        return coherent_permission_selection(selected)

    selected.discard(permission_key)
    # A disabled prerequisite must also disable every right that requires it,
    # including transitive dependants.
    changed = True
    while changed:
        changed = False
        for candidate in tuple(selected):
            if any(
                dependency not in selected
                for dependency in PERMISSION_DEPENDENCIES.get(candidate, frozenset())
            ):
                selected.remove(candidate)
                changed = True
    return frozenset(selected)


def _load_teamlead_access_in_session(db_session, tg_id: int) -> TeamLeadAccess | None:
    if is_owner(tg_id):
        return None
    row = db_session.execute(
        select(Worker, TeamLeadRole)
        .join(TeamLeadRole, TeamLeadRole.worker_id == Worker.id)
        .where(
            Worker.tg_id == int(tg_id),
            Worker.is_approved.is_(True),
            Worker.is_blocked.is_(False),
            TeamLeadRole.is_active.is_(True),
        )
        .limit(1)
    ).first()
    if row is None:
        return None
    worker, role = row
    granted = normalize_permissions(db_session.scalars(
        select(TeamLeadPermission.permission_key).where(
            TeamLeadPermission.worker_id == int(worker.id)
        )
    ).all())
    return TeamLeadAccess(
        worker_id=int(worker.id),
        tg_id=int(worker.tg_id),
        permissions=granted,
        revision=max(int(role.revision or 1), 1),
        appointed_by_tg_id=int(role.appointed_by_tg_id),
        appointed_at=role.appointed_at,
        updated_by_tg_id=int(role.updated_by_tg_id),
        updated_at=role.updated_at,
    )


def load_teamlead_access(
    tg_id: int | str | None,
    *,
    db_session=None,
) -> TeamLeadAccess | None:
    if not HUB_FEATURES.teamleads:
        return None
    try:
        normalized_tg_id = int(tg_id)
    except (TypeError, ValueError):
        return None
    try:
        if db_session is not None:
            return _load_teamlead_access_in_session(db_session, normalized_tg_id)
        with session() as local_session:
            return _load_teamlead_access_in_session(local_session, normalized_tg_id)
    except Exception:
        # Access failures are fail-closed. The caller may log the database
        # exception, but a partial schema must never grant delegated access.
        return None


def load_worker_teamlead_access(worker_id: int, *, db_session=None) -> TeamLeadAccess | None:
    if not HUB_FEATURES.teamleads:
        return None
    try:
        normalized_worker_id = int(worker_id)
    except (TypeError, ValueError):
        return None
    try:
        if db_session is None:
            with session() as local_session:
                worker = local_session.get(Worker, normalized_worker_id)
                return (
                    _load_teamlead_access_in_session(local_session, int(worker.tg_id))
                    if worker is not None else None
                )
        worker = db_session.get(Worker, normalized_worker_id)
        return (
            _load_teamlead_access_in_session(db_session, int(worker.tg_id))
            if worker is not None else None
        )
    except Exception:
        return None


def has_admin_access(tg_id: int | str | None) -> bool:
    if not HUB_FEATURES.teamleads:
        return is_owner(tg_id)
    return is_owner(tg_id) or load_teamlead_access(tg_id) is not None


def permissions_for(tg_id: int | str | None) -> frozenset[str]:
    if is_owner(tg_id):
        return ALL_PERMISSIONS
    if not HUB_FEATURES.teamleads:
        return frozenset()
    access = load_teamlead_access(tg_id)
    return access.permissions if access is not None else frozenset()


def has_permission(tg_id: int | str | None, permission_key: str) -> bool:
    if permission_key not in ALL_PERMISSIONS:
        return False
    if not HUB_FEATURES.teamleads:
        return is_owner(tg_id)
    return is_owner(tg_id) or permission_key in permissions_for(tg_id)


# Callback heads are matched after the first colon. Unknown ``adm_*`` actions
# are owner-only so a newly added handler cannot accidentally become delegated.
_CALLBACK_PERMISSION_BY_HEAD: dict[str, str] = {
    "ca": "channel_admins.view",
    "approve": "workers.moderate",
    "approve_soft": "workers.moderate",
    "approve_funnel": "workers.moderate",
    "approve_rate": "workers.moderate",
    "approve_rate_cancel": "workers.moderate",
    "deny": "workers.moderate",
    "reject": "workers.moderate",
    "plk": "payments.manage",
    "plc": "payments.manage",
    "pls": "payments.manage",
    "pay_approve": "payments.manage",
    "pay_ok": "payments.manage",
    "pay_wallet": "payments.manage",
    "pay_confirm": "payments.manage",
    "pcf": "payments.manage",
    "pay_reject": "payments.manage",
    "pay_decline": "payments.manage",
    "pay_chat": "finance.view",
    "pay_chat_ping": "payments.manage",
    "alog": "audit.view",
    "alogv": "audit.view",
    "offer_edit_title": "offers.edit",
    "offer_edit_desc": "offers.edit",
    "offer_edit_price": "offers.rates",
    "offer_toggle_payment": "offers.payments",
    "offer_stop": "offers.stop",
    "offer_stop_confirm": "offers.stop",
    "offer_stop_summary": "offers.view",
    "odc": "offers.delete",
    "pmuc": "payments.manage",
    "pmua": "payments.manage",
    "padc": "payments.manage",
    "pada": "payments.manage",
    "awpa": "payments.manage",
    "tdca": "deductions.manage",
    "tmpa": "payments.manage",
    "tbpa": "payments.manage",
    "topa": "payments.manage",
    "adm_create_offer": "offers.create",
    "adm_create_offer_new": "offers.create",
    "adm_create_offer_copy": "offers.create",
    "adm_create_offer_copy_channel": "offers.create",
    "adm_offer_create_description_previous": "offers.create",
    "adm_offer_create_image_upload": "offers.create",
    "adm_offer_create_image_back": "offers.create",
    "adm_offer_create_image_previous": "offers.create",
    "adm_offer_create_image_keep": "offers.create",
    "adm_offer_create_image_skip": "offers.create",
    "adm_offer_lead_action": "offers.create",
    "adm_offer_skip_lead_notification": "offers.create",
    "adm_offer_confirm_multiple": "offers.create",
    "adm_offer_confirm_queued": "offers.create",
    "adm_offer_multiple_back": "offers.create",
    "adm_offer_skip_description": "offers.create",
    "adm_offer_cancel": "offers.create",
    "adm_offer_confirm_create": "offers.create",
    "adm_offer_create_image_edit": "offers.create",
    "adm_offer_edit": "offers.create",
    "adm_offers": "offers.view",
    "adm_offer_detail": "offers.view",
    "adm_offer_detail_page": "offers.view",
    "adm_offer_stats_refresh": "offers.view",
    "adm_offer_stats": "offers.view",
    "adm_offer_quality_refresh": "offers.view",
    "adm_offer_quality": "offers.view",
    "adm_offer_overlaps": "offers.view",
    "adm_offer_link_overlaps": "offers.view",
    "adm_offer_links_list": "offers.view",
    "adm_offer_links": "offers.view",
    "adm_offer_links_refresh": "offers.view",
    "adm_offer_rename": "offers.edit",
    "adm_offer_rename_cancel": "offers.edit",
    "adm_offer_image": "offers.edit",
    "adm_offer_image_upload": "offers.edit",
    "adm_offer_image_cancel": "offers.edit",
    "adm_offer_image_visibility": "offers.edit",
    "adm_offer_revoke_links": "offers.edit",
    "adm_offer_delete": "offers.delete",
    "adm_offer_delete_confirm": "offers.delete",
    "adm_offer_rates": "offers.rates",
    "adm_offer_rate_toggle": "offers.rates",
    "adm_offer_rate_selectall": "offers.rates",
    "adm_offer_rate_clear": "offers.rates",
    "adm_offer_rate_set": "offers.rates",
    "adm_offer_rate_apply": "offers.rates",
    "lcc": "offers.leads_adjust",
    "lcl": "offers.leads_adjust",
    "lch": "offers.leads_adjust",
    "lci": "offers.leads_adjust",
    "lcr": "offers.leads_adjust",
    "lcs": "offers.leads_adjust",
    "lcn": "offers.leads_adjust",
    "lcap": "offers.leads_adjust",
    "scl": "offers.leads_adjust",
    "sci": "offers.leads_adjust",
    "scr": "offers.leads_adjust",
    "sca": "offers.leads_adjust",
    "asu": "offers.leads_adjust",
    "asup": "offers.leads_adjust",
    "asul": "offers.leads_adjust",
    "asur": "offers.leads_adjust",
    "asuf": "offers.leads_adjust",
    "asufc": "offers.leads_adjust",
    "asud": "offers.leads_adjust",
    "asudp": "offers.leads_adjust",
    "asuex": "offers.view",
    "lcpd": "payments.manage",
    "adm_offer_set_payment": "offers.payments",
    "adm_offer_toggle_payment": "offers.payments",
    "adm_offer_set_delay": "offers.payments",
    "adm_offer_toggle_delay": "offers.payments",
    "adm_approvals": "workers.moderate",
    "adm_approval_worker": "workers.moderate",
    "adm_workers": "workers.view",
    "adm_rated_workers": "workers.rates",
    "adm_worker_find": "workers.view",
    "adm_worker_find_cancel": "workers.view",
    "adm_w": "workers.view",
    "adm_wr": "workers.view",
    "adm_worker_profile_open": "workers.view",
    "adm_worker_profile": "workers.view",
    "adm_worker_profile_by_tg": "workers.view",
    "adm_worker_profile_contact_unavailable": "workers.view",
    "adm_worker_offers": "workers.view",
    "adm_wln": "workers.notifier",
    "adm_wln_m": "workers.notifier",
    "adm_wll": "workers.limits",
    "adm_wll_s": "workers.limits",
    "adm_wll_x": "workers.limits",
    "adm_wll_c": "workers.limits",
    "adm_wll_cc": "workers.limits",
    "adm_worker_rate": "workers.rates",
    "adm_worker_rate_reset": "workers.rates",
    "adm_worker_rate_cancel": "workers.rates",
    "adm_worker_sub_rate": "workers.rates",
    "adm_worker_sub_rate_reset": "workers.rates",
    "adm_worker_sub_rate_cancel": "workers.rates",
    "adm_worker_sub_limit": "workers.limits",
    "adm_worker_sub_limit_reset": "workers.limits",
    "adm_worker_sub_limit_cancel": "workers.limits",
    "adm_block": "workers.block",
    "adm_block_confirm": "workers.block",
    "adm_unblock": "workers.block",
    "adm_unblock_confirm": "workers.block",
    "adm_link_requests": "links.manage",
    "adm_link_request": "links.manage",
    "adm_link_permissions": "links.manage",
    "adm_link_perm_edit": "links.manage",
    "adm_link_perm_revoke": "links.manage",
    "link_req_approve": "links.manage",
    "link_req_reject": "links.manage",
    "link_req_reject_apply": "links.manage",
    "adm_link_limit_cancel": "links.manage",
    "adm_link_limit_reenter": "links.manage",
    "adm_link_limit_apply": "links.manage",
    "adm_link_lookup": "links.manage",
    "adm_link_lookup_results": "links.manage",
    "adm_offer_newlink": "links.manage",
    "adm_transitions": "transitions.view",
    "adm_transition": "transitions.view",
    "adm_trv": "transitions.view",
    "adm_global": "stats.global",
    "adm_global_quality_refresh": "stats.global",
    "adm_total_earn": "stats.global",
    "adm_team_payables": "finance.view",
    "adm_team_payables_worker": "finance.view",
    "adm_worker_payments": "finance.view",
    "adm_payments": "finance.view",
    "adm_payment_detail": "finance.view",
    "adm_payment_detail_reject": "payments.manage",
    "adm_payment_manual_unpay_confirm": "payments.manage",
    "adm_payment_manual_unpay_apply": "payments.manage",
    "adm_payment_adjustment_del_confirm": "payments.manage",
    "adm_payment_adjustment_del_apply": "payments.manage",
    "adm_worker_mark_paid": "payments.manage",
    "adm_worker_mark_paid_pick": "payments.manage",
    "adm_worker_mark_paid_apply": "payments.manage",
    "adm_payment_control": "offers.payments",
    "adm_payment_set": "offers.payments",
    "adm_payment_toggle": "offers.payments",
    "adm_payment_enable_all": "offers.payments",
    "adm_worker_deduct": "deductions.manage",
    "adm_worker_deduct_cancel": "deductions.manage",
    "adm_worker_deduct_confirm": "deductions.manage",
    "adm_team_payables_deduct_close_confirm": "deductions.manage",
    "adm_team_payables_deduct_close_apply": "deductions.manage",
    "adm_team_payables_mark_projects": "payments.manage",
    "adm_team_payables_mark_pick": "payments.manage",
    "adm_team_payables_mark_pick_apply": "payments.manage",
    "adm_team_payables_mark_bundle_confirm": "payments.manage",
    "adm_team_payables_mark_bundle_apply": "payments.manage",
    "adm_team_payables_mark_other_confirm": "payments.manage",
    "adm_team_payables_mark_other_apply": "payments.manage",
    "adm_broadcast": "broadcast.send",
    "adm_broadcast_segment": "broadcast.send",
    "adm_broadcast_confirm": "broadcast.send",
    "adm_settings": "settings.manage",
}

_OWNER_ONLY_CALLBACK_HEADS = frozenset({
    "adm_notifier", "adm_notifier_token", "adm_notifier_save",
    "adm_notifier_toggle", "adm_notifier_apply", "adm_notifier_test",
    "adm_images", "adm_memory", "adm_memory_wipe_confirm",
    "adm_memory_wipe_execute", "wexec", "tl",
})

_STATE_PERMISSION_BY_GROUP = {
    "PaymentLinkForm": "payments.manage",
    "AdminApprovalRateFlow": "workers.moderate",
    "EditOffer": "offers.edit",
    "CreateOffer": "offers.create",
    "AdminOfferRateOverrideFlow": "offers.rates",
    "AdminLeadCountCorrectionFlow": "offers.leads_adjust",
    "AdminSubscriberCountCorrectionFlow": "offers.leads_adjust",
    "AdminSubscriberSourceFlow": "offers.leads_adjust",
    "AdminSubscriberDiscrepancyFlow": "offers.leads_adjust",
    "AdminWorkerSearchFlow": "workers.view",
    "AdminWorkerLeadLimitFlow": "workers.limits",
    "AdminWorkerSubscriberLimitFlow": "workers.limits",
    "AdminWorkerRateFlow": "workers.rates",
    "AdminLinkLimitFlow": "links.manage",
    "AdminLinkSearchFlow": "links.manage",
    "AdminWorkerDeductionFlow": "deductions.manage",
    "BroadcastState": "broadcast.send",
}

_OWNER_ONLY_STATE_GROUPS = frozenset({
    "AdminInterfaceImageFlow", "AdminNotifierTokenFlow", "TeamLeadEditorFlow",
    "EditOfferCustomerPrice",
})


def required_permission_for_callback(callback_data: str | None) -> str | None:
    value = str(callback_data or "").strip()
    if not value:
        return None
    if value in {"admin", "admin:refresh", "menu:admin"}:
        return None
    head = value.split(":", 1)[0]
    if head in _OWNER_ONLY_CALLBACK_HEADS:
        return OWNER_ONLY
    permission = _CALLBACK_PERMISSION_BY_HEAD.get(head)
    if permission is not None:
        return permission
    if head.startswith("adm_"):
        return OWNER_ONLY
    return None


def required_permission_for_state(raw_state: str | None) -> str | None:
    value = str(raw_state or "").strip()
    if not value:
        return None
    group = value.split(":", 1)[0].rsplit(".", 1)[-1]
    if group in _OWNER_ONLY_STATE_GROUPS:
        return OWNER_ONLY
    permission = _STATE_PERMISSION_BY_GROUP.get(group)
    if permission is not None:
        return permission
    if group.startswith("Admin"):
        return OWNER_ONLY
    return None


def permission_label(permission_key: str) -> str:
    spec = PERMISSIONS.get(str(permission_key))
    return spec.label if spec is not None else "это действие"


def permission_group_audit_details(values: Iterable[object]) -> dict[str, str]:
    """Return an exact, human-readable permission snapshot for the audit log."""
    selected = normalize_permissions(values)
    result: dict[str, str] = {}
    for group_key, _group_label, _description in PERMISSION_GROUPS:
        labels = [
            PERMISSIONS[permission_key].label
            for permission_key in GROUP_PERMISSION_KEYS[group_key]
            if permission_key in selected
        ]
        result[f"rights_{group_key}"] = ", ".join(labels) if labels else "—"
    return result
