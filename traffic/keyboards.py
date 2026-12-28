import re

from aiogram.utils.keyboard import InlineKeyboardBuilder
from aiogram.types import (
    ChatAdministratorRights,
    InlineKeyboardMarkup,
    InlineKeyboardButton,
    KeyboardButton,
    KeyboardButtonRequestChat,
    ReplyKeyboardMarkup,
)
from hub_features import HUB_FEATURES, HubFeatures
from texts import (
    BTN_ADMIN,
    BTN_BROADCAST,
    BTN_CANCEL,
    BTN_CREATE_OFFER,
    BTN_HISTORY,
    BTN_HUB_OFFERS,
    BTN_HUB_TIKTOK,
    BTN_MAIN_MENU,
    BTN_MY_STATS,
    BTN_OFFERS,
    BTN_OFFERS_OVERVIEW,
    BTN_TRAFFIC_STATUS,
    BTN_WORKERS,
)


def _button_text(value: object, max_units: int = 64) -> str:
    """Fits dynamic inline-button labels into Telegram's 64-character limit."""
    text = "" if value is None else str(value)
    limit = max(int(max_units or 0), 1)
    if len(text.encode("utf-16-le")) // 2 <= limit:
        return text
    suffix = "…"
    available = max(limit - 1, 0)
    result: list[str] = []
    used = 0
    for char in text:
        char_units = len(char.encode("utf-16-le")) // 2
        if used + char_units > available:
            break
        result.append(char)
        used += char_units
    return "".join(result) + suffix


def _button_text_with_count(
    label: str,
    count: int | None,
    *,
    show_zero: bool = False,
) -> str:
    """Append a compact live counter without making an empty badge noisy."""
    if count is None:
        return label
    try:
        normalized = max(int(count), 0)
    except (TypeError, ValueError):
        return label
    if normalized == 0 and not show_zero:
        return label
    formatted = f"{normalized:,}".replace(",", "\u00a0")
    return _button_text(f"{label} · {formatted}")


def kb_bottom_main_menu(
    *,
    show_soft: bool = False,
    in_soft: bool = False,
    mode=None,
) -> ReplyKeyboardMarkup:
    """Persistent bottom navigation shared by both Hub sections."""
    from platform_access import current
    mode = mode or current.get().mode
    menu = KeyboardButton(text="⌂ Главная" if mode.compact else "🏠 Меню")
    offers = KeyboardButton(text="▣ Офферы и доход" if mode.compact else BTN_HUB_OFFERS)
    tiktok = KeyboardButton(text="◇ Кабинет TikTok" if mode.compact else BTN_HUB_TIKTOK)
    rows = [[menu, offers]]
    if show_soft and mode.soft:
        rows = [[menu], [offers, tiktok]]
    if not mode.offers:
        rows = [[menu]]
        if show_soft and mode.soft:
            rows[0].append(tiktok)
    placeholder = "Выбери раздел или отправь сообщение"
    return ReplyKeyboardMarkup(
        keyboard=rows,
        resize_keyboard=True,
        is_persistent=True,
        input_field_placeholder=placeholder,
    )


OFFER_CHANNEL_CANCEL_TEXT = "× Отменить создание"


def _offer_channel_required_rights() -> ChatAdministratorRights:
    """Minimal rights required to create and track offer invite links."""
    return ChatAdministratorRights(
        is_anonymous=False,
        can_manage_chat=True,
        can_delete_messages=False,
        can_manage_video_chats=False,
        can_restrict_members=False,
        can_promote_members=False,
        can_change_info=False,
        can_invite_users=True,
        can_post_stories=False,
        can_edit_stories=False,
        can_delete_stories=False,
        can_post_messages=False,
        can_edit_messages=False,
        can_pin_messages=False,
        can_manage_topics=False,
        can_manage_direct_messages=False,
        can_manage_tags=False,
        can_send_welcome_messages=False,
    )


def kb_offer_channel_request(request_id: int) -> ReplyKeyboardMarkup:
    """Temporary keyboard for selecting an offer channel without copying its ID."""
    required_rights = _offer_channel_required_rights()
    return ReplyKeyboardMarkup(
        keyboard=[
            [
                KeyboardButton(
                    text="≡ Выбрать канал",
                    request_chat=KeyboardButtonRequestChat(
                        request_id=int(request_id),
                        chat_is_channel=True,
                        user_administrator_rights=required_rights,
                        bot_administrator_rights=required_rights,
                        request_title=True,
                        request_username=True,
                    ),
                )
            ],
            [KeyboardButton(text=OFFER_CHANNEL_CANCEL_TEXT)],
        ],
        resize_keyboard=True,
        one_time_keyboard=True,
        input_field_placeholder="Выбери канал, перешли пост или введи ID",
    )

def kb_main(
    is_admin: bool,
    *,
    show_project_top: bool = False,
    active_offers_count: int | None = None,
    active_offer_id: int | None = None,
    active_offer_title: str | None = None,
    admin_label: str | None = None,
    show_recruitment: bool = False,
    show_request_waves: bool = False,
    show_soft: bool = False,
    show_funnel: bool = True,
    show_transition: bool = False,
    show_reply: bool = False,
    show_links: bool = False,
    show_traffic_status: bool = False,
):
    """Build the worker main navigation with the primary actions first."""
    b = InlineKeyboardBuilder()

    offer_count = max(int(active_offers_count or 0), 0) if active_offers_count is not None else None
    if offer_count == 1 and active_offer_id is not None:
        offer_text = _button_text(f"→ {active_offer_title}") if active_offer_title else "→ Открыть текущий оффер"
        offer_callback = f"offer_open:{int(active_offer_id)}:from:menu"
    elif offer_count is not None and offer_count > 1:
        offer_text = _button_text(f"▣ Выбрать оффер · {offer_count}")
        offer_callback = "offers"
    else:
        offer_text = BTN_OFFERS
        offer_callback = "offers"

    b.row(InlineKeyboardButton(text=offer_text, callback_data=offer_callback, style="primary"))
    if show_traffic_status:
        b.row(InlineKeyboardButton(text=BTN_TRAFFIC_STATUS, callback_data="hub:workspace"))
    summary = [InlineKeyboardButton(text="▤ Статистика" if show_links else BTN_MY_STATS, callback_data="my_stats")]
    if show_links:
        summary.append(InlineKeyboardButton(text="⧉ Мои ссылки", callback_data="hub:links"))
    b.row(*summary)
    b.row(
        InlineKeyboardButton(text=BTN_HISTORY, callback_data="history"),
        InlineKeyboardButton(text="₽ Мои средства", callback_data="hub:funds"),
    )

    secondary_row = [InlineKeyboardButton(text="◎ Профиль", callback_data="profile")]
    if show_project_top:
        secondary_row.append(InlineKeyboardButton(text="✦ Топ", callback_data="project_top"))
    b.row(*secondary_row)
    tools = []
    if show_funnel:
        tools.append(InlineKeyboardButton(text="◈ Бот-воронка", callback_data="fb:home"))
    if show_transition:
        tools.append(InlineKeyboardButton(text="≋ Переходник", callback_data="transition:menu:traffic"))
    if tools:
        b.row(*tools)
    if show_reply:
        b.row(InlineKeyboardButton(text="◎ Автоответчик", callback_data="ar:home"))

    if show_soft:
        b.row(InlineKeyboardButton(text=BTN_HUB_TIKTOK, callback_data="hub:soft"))
    if show_request_waves:
        b.row(InlineKeyboardButton(text="📈 Волны заявок", callback_data="ca:wstart"))
    if show_recruitment:
        b.row(InlineKeyboardButton(text="◎ Набор в команду", callback_data="recruit:home", style="primary"))
    if is_admin:
        b.row(InlineKeyboardButton(text=admin_label or BTN_ADMIN, callback_data="admin"))
    b.row(InlineKeyboardButton(text="‹ Назад", callback_data="hub:back"),
          InlineKeyboardButton(text="⌂ Главная", callback_data="hub:main"))
    return b.as_markup()



def kb_back(to: str = "menu", home: bool = True, *, muted: bool = False) -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    if to == "menu":
        b.button(text=BTN_MAIN_MENU, callback_data="menu")
        b.adjust(1)
        return b.as_markup()
    b.button(text="‹ Назад" if muted else "← Назад", callback_data=to)
    if home:
        b.button(text=BTN_MAIN_MENU, callback_data="menu")
    b.adjust(2 if home else 1)
    return b.as_markup()

def kb_cancel_offer(
    *,
    allow_skip_description: bool = False,
    previous_description_title: str | None = None,
) -> InlineKeyboardMarkup:
    """Cancel button, with optional description reuse and skip actions."""
    b = InlineKeyboardBuilder()
    if allow_skip_description:
        if previous_description_title:
            b.button(
                text=_button_text(f"· Взять описание из «{previous_description_title}»"),
                callback_data="adm_offer_create_description_previous",
            )
        b.button(text="» Пропустить описание", callback_data="adm_offer_skip_description")
    b.button(text="× Отменить", callback_data="adm_offer_cancel")
    b.adjust(1)
    return b.as_markup()


def kb_offer_lead_notification() -> InlineKeyboardMarkup:
    """Optional application-count notification during offer creation."""
    b = InlineKeyboardBuilder()
    b.button(text="» Пропустить", callback_data="adm_offer_skip_lead_notification")
    b.button(text="× Отменить", callback_data="adm_offer_cancel")
    b.adjust(1, 1)
    return b.as_markup()


def kb_offer_lead_notification_action() -> InlineKeyboardMarkup:
    """Choose what the bot must do when the application milestone is reached."""
    b = InlineKeyboardBuilder()
    b.button(text="◎ Только уведомить", callback_data="adm_offer_lead_action:notify")
    b.button(text="⊘ Уведомить и остановить", callback_data="adm_offer_lead_action:stop")
    b.button(text="× Отменить", callback_data="adm_offer_cancel")
    b.adjust(1)
    return b.as_markup()


def kb_profile_edit(
    *,
    has_usdt: bool = False,
    has_transition: bool = False,
    transition_available: bool = True,
    autoresponder_available: bool = True,
    notifier_url: str | None = None,
    notifier_connected: bool = False,
    funnel_available: bool = True,
) -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    b.button(
        text="◇ Управлять USDT-кошельками" if has_usdt else "◇ Добавить USDT-кошелёк",
        callback_data="profile:edit_usdt",
    )
    if transition_available or has_transition:
        b.button(
            text=(
                "→ Настроить переходник"
                if has_transition
                else "+ Добавить переходник"
            ),
            callback_data="transition:menu:profile",
        )
    if HUB_FEATURES.lead_notifier_ui and notifier_url:
        b.button(
            text=(
                "◎ Открыть бота уведомлений"
                if notifier_connected
                else "◎ Подключить бота уведомлений"
            ),
            url=str(notifier_url),
        )
    if autoresponder_available:
        b.button(text="◎ Автоответчик", callback_data="ar:home")
    if funnel_available:
        b.button(text="◈ Бот-воронка", callback_data="fb:home")
    b.button(text="▣ Купить трафик", callback_data="traffic_inquiry:start")
    b.button(text="◇ Уведомления", callback_data="hub:notifications")
    b.button(text="⚙ Экран при запуске", callback_data="hub:preferences")
    b.button(text=BTN_MAIN_MENU, callback_data="menu")
    b.adjust(1)
    return b.as_markup()


def kb_profile_usdt_wallets(wallets: dict[str, str]) -> InlineKeyboardMarkup:
    """Choose one independently stored USDT network to add or update."""
    b = InlineKeyboardBuilder()
    labels = (
        ("trc20", "USDT TRC20"),
        ("bep20", "USDT BEP20 · BNB Smart Chain"),
        ("ton", "USDT TON"),
    )
    for network, label in labels:
        marker = "✓" if str(wallets.get(network, "") or "").strip() else "+"
        b.button(
            text=f"{marker} {label}",
            callback_data=f"profile:edit_usdt:{network}",
        )
    b.button(text="‹ К профилю", callback_data="menu:profile")
    b.adjust(1)
    return b.as_markup()


def kb_requisites_confirm(*, cancel_callback: str = "menu") -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    b.button(text="✓ Использовать адрес", callback_data="pyt_use_saved")
    b.button(text="✎ Изменить адрес", callback_data="pyt_change_req")
    b.button(text="◇ Оплата в личке", callback_data="pyt_without_wallet")
    b.button(text="‹ К выбору проектов", callback_data="pyt_back_selection")
    b.button(text=BTN_CANCEL, callback_data=cancel_callback)
    b.adjust(1)
    return b.as_markup()


def kb_payout_wallet_networks(
    wallets: dict[str, str],
    *,
    cancel_callback: str = "menu",
) -> InlineKeyboardMarkup:
    """Select the exact USDT network/address snapshot for a payout request."""
    b = InlineKeyboardBuilder()
    labels = (
        ("trc20", "USDT TRC20"),
        ("bep20", "USDT BEP20 · BNB Smart Chain"),
        ("ton", "USDT TON"),
    )
    for network, label in labels:
        marker = "✓" if str(wallets.get(network, "") or "").strip() else "+"
        b.button(text=f"{marker} {label}", callback_data=f"pyt_wallet:{network}")
    b.button(text="◇ Оплата в личке", callback_data="pyt_without_wallet")
    b.button(text="‹ К выбору проектов", callback_data="pyt_back_selection")
    b.button(text="× Отменить", callback_data=cancel_callback)
    b.adjust(1)
    return b.as_markup()


def kb_payout_usdt(*, cancel_callback: str = "menu") -> InlineKeyboardMarkup:
    """Navigation while the worker is entering payout requisites."""
    b = InlineKeyboardBuilder()
    b.button(text="◇ Оплата в личке", callback_data="pyt_without_wallet")
    b.button(text="‹ К выбору проектов", callback_data="pyt_back_selection")
    b.button(text="× Отменить", callback_data=cancel_callback)
    b.adjust(1)
    return b.as_markup()


def kb_offer_card(
    offer_id: int,
    is_admin: bool = False,
    *,
    back_callback: str = "offers",
    links_callback: str | None = None,
    top_callback: str | None = None,
    stats_callback: str | None = None,
    stop_callback: str | None = None,
    show_admin_stats: bool | None = None,
    show_stop: bool | None = None,
) -> InlineKeyboardMarkup:
    if show_admin_stats is None:
        show_admin_stats = bool(is_admin)
    if show_stop is None:
        show_stop = bool(is_admin)
    b = InlineKeyboardBuilder()
    links_route = links_callback or f"offer_links:{offer_id}"
    b.button(
        text="→ Ссылки" if is_admin or show_admin_stats or show_stop else "→ Мои ссылки",
        callback_data=links_route,
    )
    if top_callback:
        b.button(text="✦ Топ", callback_data=top_callback)
    if show_admin_stats:
        b.button(
            text="▤ Статистика",
            callback_data=stats_callback or f"adm_offer_stats:{offer_id}:page:0",
        )
    if show_stop:
        b.button(
            text="⊘ Остановить",
            callback_data=stop_callback or f"offer_stop:{offer_id}",
        )
    if back_callback != links_route:
        b.button(text="← Назад" if is_admin or show_admin_stats or show_stop else "‹ Назад", callback_data=back_callback)
    if top_callback:
        b.adjust(2, 2, 1)
    elif show_admin_stats or show_stop:
        b.adjust(2, 1)
    else:
        b.adjust(1, 1)
    return b.as_markup()

def kb_admin(
    *,
    active_offers_count: int | None = None,
    pending_approvals_count: int | None = None,
    pending_link_requests_count: int | None = None,
    pending_payments_count: int | None = None,
    permissions: set[str] | frozenset[str] | None = None,
    features: HubFeatures = HUB_FEATURES,
    show_soft_admin: bool = False,
) -> InlineKeyboardMarkup:
    """Build the owner dashboard or a permission-filtered team-lead panel."""
    b = InlineKeyboardBuilder()

    def allowed(permission: str) -> bool:
        return permissions is None or permission in permissions

    def add_row(*items: tuple[str, str]) -> None:
        if items:
            b.row(*(InlineKeyboardButton(text=text, callback_data=callback) for text, callback in items))

    offer_row = []
    if allowed("offers.create"):
        offer_row.append((BTN_CREATE_OFFER, "adm_create_offer"))
    if allowed("offers.view"):
        offer_row.append((
            _button_text_with_count(BTN_OFFERS_OVERVIEW, active_offers_count, show_zero=True),
            "adm_offers",
        ))
    add_row(*offer_row)

    worker_row = []
    if allowed("workers.view"):
        worker_row.append((BTN_WORKERS, "adm_workers"))
    if allowed("workers.moderate"):
        worker_row.append((
            _button_text_with_count("✓ Модерация трафферов", pending_approvals_count),
            "adm_approvals:page:0",
        ))
    add_row(*worker_row)
    if allowed("workers.view") and allowed("workers.rates"):
        add_row(("₽ Трафферы со ставками", "adm_rated_workers:page:0"))

    link_row = []
    if allowed("links.manage"):
        link_row.extend((
            (_button_text_with_count("→ Запросы на ссылки", pending_link_requests_count), "adm_link_requests:page:0"),
            ("# Лимиты ссылок", "adm_link_permissions:page:0"),
        ))
    add_row(*link_row)
    traffic_row = []
    if allowed("links.manage"):
        traffic_row.append(("⌕ Поиск ссылок", "adm_link_lookup"))
    if allowed("transitions.view"):
        traffic_row.append(("→ Переходники", "adm_transitions:page:0"))
    add_row(*traffic_row)
    if allowed("channel_admins.view"):
        add_row(("◎ Админы каналов", "ca:home"))

    finance_row = []
    if allowed("finance.view"):
        finance_row.extend((
            (_button_text_with_count("≡ Чеки на выплату", pending_payments_count), "adm_payments:page:0"),
            ("₽ К выплате", "adm_team_payables"),
        ))
    add_row(*finance_row)
    policy_row = []
    if allowed("offers.payments"):
        policy_row.append(("◇ Подача чеков на выплату", "adm_payment_control"))
    if allowed("stats.global"):
        policy_row.append(("▤ Глобальная статистика", "adm_global"))
    add_row(*policy_row)

    if allowed("audit.view"):
        add_row(("◇ Журнал действий", "alog:all:0:a"))

    # Tokens, global artwork and complete data removal never become delegated.
    if permissions is None:
        if features.audience_collection:
            add_row(("↓ Сбор заявок и подписчиков", "adm_audience"))
        if features.greetings:
            add_row(("◇ Приветствия", "gr:menu"))
        else:
            add_row(("⊘ Чёрный список", "bl:menu"))
        add_row(("◎ Группа", "tg:menu"))
        add_row(("▨ Изображения", "adm_images"),
                *([("◎ Бот уведомлений", "adm_notifier")] if features.lead_notifier_ui else []))
        add_row(("◈ Боты-воронки", "afb:home"))

    system_row = []
    if allowed("settings.manage"):
        system_row.append(("≋ Настройки", "adm_settings"))
    if allowed("broadcast.send"):
        system_row.append((BTN_BROADCAST, "adm_broadcast"))
    add_row(*system_row)
    if permissions is None:
        add_row(("⌫ Очистка данных", "adm_memory"))
        if show_soft_admin:
            add_row(("◈ Панель владельца Soft", "hub:soft_admin"))
    add_row(("↻ Обновить", "admin:refresh"), (BTN_MAIN_MENU, "menu"))
    return b.as_markup()


def kb_select_offers(
    items,
    *,
    page: int = 0,
    per_page: int = 8,
) -> InlineKeyboardMarkup:
    """
    Создает клавиатуру для выбора офферов для оплаты.
    items: список кортежей (offer_id, offer_title, is_selected)
    """
    b = InlineKeyboardBuilder()
    per_page = max(int(per_page), 1)
    total_pages = max((len(items) + per_page - 1) // per_page, 1)
    page = max(0, min(int(page or 0), total_pages - 1))
    page_items = items[page * per_page:(page + 1) * per_page]
    for oid, title, selected in page_items:
        prefix = "✓" if selected else "☐"
        b.row(InlineKeyboardButton(
            text=_button_text(f"{prefix} {title}"),
            callback_data=f"pyt_toggle:{oid}:page:{page}",
        ))
    if total_pages > 1:
        b.row(*build_pagination_row(
            page=page,
            total_pages=total_pages,
            prev_callback=f"pyt_page:{page - 1}" if page > 0 else "pyt_page:info",
            info_callback="pyt_page:info",
            next_callback=f"pyt_page:{page + 1}" if page < total_pages - 1 else "pyt_page:info",
            prev_text="‹ Назад",
            next_text="Далее ›",
        ))
    b.row(InlineKeyboardButton(text="✓ Продолжить к выплате", callback_data=f"pyt_done:page:{page}"))
    b.row(InlineKeyboardButton(text=BTN_MAIN_MENU, callback_data="menu"))
    return b.as_markup()

def kb_approval(tg_id: int, *, show_soft: bool = True, origin: str = "", rejected: bool = False) -> InlineKeyboardMarkup:
    suffix = f"{tg_id}{origin}:e:{'r' if rejected else 'p'}"
    b = InlineKeyboardBuilder()
    b.button(text="◈ Только боты-воронки", callback_data=f"approve_funnel:{suffix}", style="primary")
    b.button(text="▣ Офферы и заработок", callback_data=f"approve:{suffix}")
    if show_soft:
        b.button(text="▣ Офферы и заработок + TikTok Soft", callback_data=f"approve_soft:{suffix}")
    if origin:
        b.button(text="₽ Офферы с личной ставкой", callback_data=f"approve_rate:{suffix}")
    if not rejected:
        b.button(text="× Отклонить", callback_data=f"reject:{suffix}", style="danger")
    b.adjust(1)
    return b.as_markup()


def kb_preview_actions(*, cancel_callback: str = "menu", preview_id: str | None = None) -> InlineKeyboardMarkup:
    """Клавиатура для предпросмотра чека на оплату."""
    b = InlineKeyboardBuilder()
    b.button(text="Отправить заявку на выплату", callback_data=f"pyt_send:{preview_id}" if preview_id else "pyt_send", style="success")
    if preview_id:
        b.button(text="Детали", callback_data=f"pyt_details:{preview_id}:0")
    b.button(text="◇ Оплата в личке", callback_data="pyt_without_wallet")
    b.button(text="◇ USDT-реквизиты", callback_data="pyt_choose_wallet")
    b.button(text="‹ Изменить выбор", callback_data="pyt_edit")
    b.button(text="× Отменить", callback_data=cancel_callback)
    b.adjust(1)
    return b.as_markup()

_TG_USERNAME_RE = re.compile(r"^[A-Za-z0-9_]{1,64}$")


def build_payment_chat_button(
    payment_id: int,
    worker_tg_id: int | None,
    worker_username: str | None = None,
    *,
    callback_data: str | None = None,
    force_fallback: bool = False,
) -> InlineKeyboardButton:
    """Build a direct chat button for a payment receipt with privacy fallback."""
    clean_username = str(worker_username or "").strip().lstrip("@")
    if clean_username and _TG_USERNAME_RE.fullmatch(clean_username) and not force_fallback:
        return InlineKeyboardButton(
            text="◎ Перейти в чат",
            url=f"https://t.me/{clean_username}",
        )
    tg_id = int(worker_tg_id or 0)
    if tg_id > 0 and not force_fallback:
        return InlineKeyboardButton(
            text="◎ Перейти в чат",
            url=f"tg://user?id={tg_id}",
        )
    return InlineKeyboardButton(
        text="◎ Перейти в чат",
        callback_data=callback_data or f"pay_chat:{int(payment_id)}",
    )


def kb_payment_actions(
    payment_id: int,
    worker_tg_id: int,
    worker_username: str | None = None,
    *,
    force_chat_fallback: bool = False,
    allow_link: bool = True,
) -> InlineKeyboardMarkup:
    """Safe first-step actions for a newly received payment request."""
    b = InlineKeyboardBuilder()
    b.row(
        InlineKeyboardButton(text="₽ Отметить оплаченным", callback_data=f"pay_approve:{payment_id}"),
        InlineKeyboardButton(text="× Отклонить", callback_data=f"pay_reject:{payment_id}"),
    )
    if allow_link:
        b.row(InlineKeyboardButton(text="↗ Отправить ссылку", callback_data=f"plk:{payment_id}"))
    b.row(
        build_payment_chat_button(
            payment_id,
            worker_tg_id,
            worker_username,
            callback_data=f"pay_chat:{int(payment_id)}:n",
            force_fallback=force_chat_fallback,
        )
    )
    b.row(
        InlineKeyboardButton(
            text="◎ Профиль траффера",
            callback_data=f"adm_worker_profile_by_tg:{worker_tg_id}",
        )
    )
    return b.as_markup()


def kb_payment_wallet_select(
    payment_id: int,
    wallets: list[dict[str, str]],
    *,
    back_callback: str,
) -> InlineKeyboardMarkup:
    """Let an administrator explicitly choose a saved network for a check."""
    b = InlineKeyboardBuilder()
    labels = {
        "trc20": "USDT TRC20",
        "bep20": "USDT BEP20 · BNB Smart Chain",
        "ton": "USDT TON",
    }
    for wallet in wallets:
        network = str(wallet.get("network") or "")
        if network in labels:
            b.button(text=f"◇ {labels[network]}", callback_data=f"pay_wallet:{int(payment_id)}:{network}")
    b.button(text="✓ Оплачено другим способом", callback_data=f"pay_wallet:{int(payment_id)}:external")
    b.button(text="← Назад к чеку", callback_data=back_callback)
    b.adjust(1)
    return b.as_markup()

def kb_paginated(
    items: list,
    page: int = 0,
    per_page: int = 10,
    callback_prefix: str = "page:",
    button_text_func: callable = None,
    callback_data_func: callable = None,
    back_callback: str = None,
    worker_navigation: bool = False,
    muted_navigation: bool = False,
) -> InlineKeyboardMarkup:
    """
    Универсальная функция для создания клавиатуры с пагинацией.
    
    Args:
        items: Полный список объектов для отображения
        page: Текущая страница (начинается с 0)
        per_page: Количество элементов на странице (по умолчанию 10)
        callback_prefix: Префикс для колбэков пагинации (например, "adm_workers:page:")
        button_text_func: Функция для создания текста кнопки (принимает объект, возвращает str)
        callback_data_func: Функция для создания callback_data (принимает объект, возвращает str)
        back_callback: Колбэк для кнопки "Назад" (опционально)
        muted_navigation: Спокойные подписи навигации на экранах траффера.
    
    Returns:
        InlineKeyboardMarkup с кнопками объектов + пагинация [←] [3/12] [→]
    """
    b = InlineKeyboardBuilder()
    
    # Вычисляем общее количество страниц
    per_page = max(int(per_page), 1)
    total_items = len(items)
    total_pages = (total_items + per_page - 1) // per_page if total_items > 0 else 1
    
    # Ограничиваем page в допустимых пределах
    page = max(0, min(int(page or 0), total_pages - 1))
    
    # Получаем элементы для текущей страницы
    start_idx = page * per_page
    end_idx = start_idx + per_page
    page_items = items[start_idx:end_idx]
    
    # Добавляем кнопки для элементов текущей страницы
    for absolute_index, item in enumerate(page_items, start=start_idx):
        if button_text_func and callback_data_func:
            text = button_text_func(item)
            callback_data = callback_data_func(item)
            b.button(text=_button_text(text), callback_data=callback_data)
        else:
            # По умолчанию используем str(item) для текста и индекса для callback
            b.button(text=_button_text(item), callback_data=f"{callback_prefix}item:{absolute_index}")
    
    # Навигация нужна только когда список действительно вышел за первую страницу.
    jump_row = []
    if total_pages > 1:
        pagination_row = []
        if muted_navigation:
            previous_label, next_label = "‹ Назад", "Далее ›"
        elif worker_navigation:
            previous_label, next_label = "← Назад", "Далее →"
        else:
            previous_label, next_label = "←", "→"
        
        # Кнопка "Назад" (предыдущая страница)
        if page > 0:
            pagination_row.append((previous_label, f"{callback_prefix}{page - 1}"))
        elif not worker_navigation:
            # Граничная стрелка ведёт в информационный callback и не пытается
            # повторно отредактировать сообщение тем же содержимым.
            pagination_row.append((previous_label, f"{callback_prefix}info"))
        
        # Информация о странице: [3/12] (неактивная кнопка)
        page_label = (
            f"{page + 1:,} из {total_pages:,}"
            if worker_navigation else f"{page + 1:,}/{total_pages:,}"
        ).replace(",", "\u00a0")
        pagination_row.append((page_label, f"{callback_prefix}info"))
        
        # Кнопка "Вперед" (следующая страница)
        if page < total_pages - 1:
            pagination_row.append((next_label, f"{callback_prefix}{page + 1}"))
        elif not worker_navigation:
            # Граничная стрелка неактивна и только закрывает индикатор нажатия.
            pagination_row.append((next_label, f"{callback_prefix}info"))
        
        # Добавляем кнопки пагинации
        for text, callback in pagination_row:
            b.button(text=text, callback_data=callback)
        if total_pages > 3:
            jump_row = build_page_jump_row(
                page=page,
                total_pages=total_pages,
                first_callback=f"{callback_prefix}0",
                last_callback=f"{callback_prefix}{total_pages - 1}",
                first_text="« В начало" if muted_navigation else "« В начало",
                last_text="В конец »" if muted_navigation else "В конец »",
            )
            for button in jump_row:
                b.button(text=button.text, callback_data=button.callback_data)
    
    # Добавляем кнопку "Назад" если указана
    if back_callback:
        back_text = (
            BTN_MAIN_MENU if muted_navigation and back_callback == "menu"
            else "‹ Назад" if muted_navigation else "← Назад"
        )
        b.button(text=back_text, callback_data=back_callback)
    
    # Каждый элемент — отдельной строкой; строка навигации и «Назад» не
    # смешиваются с элементами списка.
    layout = [1] * len(page_items)
    if total_pages > 1:
        layout.append(len(pagination_row))
    if jump_row:
        layout.append(len(jump_row))
    if back_callback:
        layout.append(1)
    if layout:
        b.adjust(*layout)
    
    return b.as_markup()


def build_pagination_row(
    *,
    page: int,
    total_pages: int,
    prev_callback: str,
    info_callback: str,
    next_callback: str,
    style: str | None = None,
    prev_text: str = "←",
    next_text: str = "→",
    worker_navigation: bool = False,
) -> list[InlineKeyboardButton]:
    if int(total_pages or 1) <= 1:
        return []
    kwargs = {}
    if style is not None:
        kwargs["style"] = style
    row = []
    if page > 0 or not worker_navigation:
        row.append(InlineKeyboardButton(text=_button_text(prev_text), callback_data=prev_callback, **kwargs))
    page_label = (
        f"{page + 1:,} из {total_pages:,}" if worker_navigation
        else f"{page + 1:,}/{total_pages:,}"
    ).replace(",", "\u00a0")
    row.append(InlineKeyboardButton(text=_button_text(page_label), callback_data=info_callback, **kwargs))
    if page < total_pages - 1 or not worker_navigation:
        row.append(InlineKeyboardButton(text=_button_text(next_text), callback_data=next_callback, **kwargs))
    return row


def build_page_jump_row(
    *,
    page: int,
    total_pages: int,
    first_callback: str,
    last_callback: str,
    first_text: str = "« В начало",
    last_text: str = "В конец »",
) -> list[InlineKeyboardButton]:
    """Direct jumps for lists where walking page by page is cumbersome."""
    total_pages = max(int(total_pages or 1), 1)
    page = max(0, min(int(page or 0), total_pages - 1))
    if total_pages <= 3:
        return []
    row = []
    if page > 0:
        row.append(InlineKeyboardButton(text=_button_text(first_text), callback_data=first_callback))
    if page < total_pages - 1:
        row.append(InlineKeyboardButton(text=_button_text(last_text), callback_data=last_callback))
    return row
