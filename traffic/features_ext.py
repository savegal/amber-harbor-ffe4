import json
import logging

from aiogram import Router, F
from aiogram.types import Message, CallbackQuery, InlineKeyboardButton
from aiogram.filters import Command, StateFilter
from aiogram.fsm.state import StatesGroup, State
from aiogram.fsm.context import FSMContext

from keyboards import kb_back, kb_profile_edit, kb_profile_usdt_wallets
from config import CFG
from funnel_hub_ui import profile_status as _funnel_profile_status
from hub_features import HUB_FEATURES
from notifier_control import read_control_tx
from db import (
    Worker,
    TrafferNotifierSubscription,
    get_profile,
    get_setting,
    session,
    set_requisites,
)
from utils import (
    USDT_NETWORKS,
    USDT_PROFILE_FIELDS,
    normalize_usdt_network,
    preferred_profile_usdt_wallet,
    profile_usdt_wallets,
    usdt_network_label,
    valid_usdt_address,
)
from autoresponder_service import traffer_autoresponder_feature_enabled_tx
from transition_runtime import automation_enabled, worker_transition_summary
from texts import ACCESS_DENIED, BRAND_NAME, PENDING

router = Router()
_router_registered = False  # Флаг для отслеживания регистрации


def _profile_photo_file_id() -> str | None:
    """Read the optional profile image without allowing a bad setting to break it."""
    try:
        payload = json.loads(get_setting("interface_image:profile", "") or "{}")
        if not isinstance(payload, dict) or payload.get("visible") is not True:
            return None
        return str(payload.get("file_id") or "").strip() or None
    except Exception:
        logging.warning("Could not load the configured profile image", exc_info=True)
        return None

@router.message(Command("version"))
async def version(m: Message, state: FSMContext):
    await state.clear()
    w = get_or_create_worker(m.from_user.id, m.from_user.username, m.from_user.full_name)
    if not w.is_approved:
        return await m.answer(PENDING)
    if w.is_blocked:
        return await m.answer(ACCESS_DENIED)
    await m.answer(
        f"ⓘ *Версия {BRAND_NAME}*\n\nТекущая сборка: рабочая.",
        reply_markup=kb_back("menu", muted=True),
    )

from utils import get_or_create_worker, edit_panel
def _get_worker_telegram_name(worker: Worker | None) -> str:
    if not worker:
        return "—"
    display_name = (getattr(worker, "display_name", "") or "").strip()
    if display_name:
        return display_name
    username = (getattr(worker, "username", "") or "").strip()
    if username:
        return f"@{username}"
    return f"ID{getattr(worker, 'tg_id', '—')}"


def _worker_notifier_snapshot(worker_id: int) -> tuple[str, bool, str | None]:
    """Return mode, connection state and the automatically discovered bot link."""
    mode = "off"
    connected = False
    with session() as s:
        control = read_control_tx(s)
        subscription = s.get(TrafferNotifierSubscription, int(worker_id))
        if subscription is not None:
            candidate = str(subscription.mode or "off").strip().lower()
            mode = candidate if candidate in {"off", "every", "first", "all", "offer"} else "off"
            connected = subscription.notifier_chat_id is not None
    username = str(control.get("username") or get_setting("lead_notifier_bot_username", "") or "").strip().lstrip("@")
    notifier_url = (
        f"https://t.me/{username}?start=notify"
        if (bool(control.get("token")) or bool(CFG.NOTIFIER_BOT_TOKEN)) and username
        else None
    )
    return mode, connected, notifier_url

async def open_profile(
    c: CallbackQuery,
    state: FSMContext | None = None,
    *,
    photo: str | None = None,
):
    """Открывает профиль пользователя."""
    return await cb_profile_menu(c, state, photo=photo)

class _ReqState(StatesGroup):
    usdt = State()


def _wallet_input_text(network: str, current_address: str = "") -> str:
    network = normalize_usdt_network(network)
    hints = {
        "trc20": "Адрес TRON начинается с `T`.",
        "bep20": "Адрес BNB Smart Chain начинается с `0x` и содержит 40 hex-символов.",
        "ton": "Поддерживаются обычные адреса TON (`EQ…`/`UQ…`) и raw-формат.",
    }
    current_line = (
        f"Текущий адрес: `{current_address.replace('`', '\\`')}`\n\n"
        if current_address else "Сейчас адрес не указан.\n\n"
    )
    return (
        f"◇ *{usdt_network_label(network)}*\n\n"
        f"{current_line}"
        f"Отправь адрес для выплаты именно в сети *{usdt_network_label(network)}*.\n"
        f"{hints[network]}\n\n"
        "! Внимательно проверь сеть: перевод в другую сеть может привести к потере средств."
    )

@router.callback_query(F.data == "menu:profile")
async def cb_profile_menu(
    c: CallbackQuery,
    state: FSMContext | None = None,
    *,
    photo: str | None = None,
):
    """Показывает меню профиля."""
    photo = photo or _profile_photo_file_id()
    if state is not None:
        await state.clear()
    w = get_or_create_worker(c.from_user.id, c.from_user.username, c.from_user.full_name)
    if not w.is_approved:
        return await c.answer(PENDING, show_alert=True)
    if w.is_blocked:
        return await c.answer(ACCESS_DENIED, show_alert=True)
    await c.answer()
    
    profile = get_profile(w.tg_id)
    wallets = profile_usdt_wallets(profile)
    preferred_network, preferred_address = preferred_profile_usdt_wallet(profile)
    display_name = _get_worker_telegram_name(w)
    
    display_name_md = _md_escape(display_name)
    username_md = _md_escape(f"@{w.username}" if w.username else "—")
    wallet_lines: list[str] = []
    for index, network in enumerate(USDT_NETWORKS):
        address = str(wallets.get(network, "") or "").strip()
        branch = "└" if index == len(USDT_NETWORKS) - 1 else "├"
        value = f"`{address.replace('`', '\\`')}`" if address else "не указан"
        preferred_mark = " ✦" if address and network == preferred_network else ""
        wallet_lines.append(f"{branch} {usdt_network_label(network)}{preferred_mark}: {value}")
    transition_available = automation_enabled()
    transition = worker_transition_summary(int(w.id))
    notifier_mode, notifier_connected, notifier_url = (
        _worker_notifier_snapshot(int(w.id)) if HUB_FEATURES.lead_notifier_ui else ("off", False, None)
    )
    with session() as s:
        notifier_globally_enabled = HUB_FEATURES.lead_notifier_ui and read_control_tx(s)["enabled"]
        autoresponder_available = traffer_autoresponder_feature_enabled_tx(s, w.tg_id)
        funnel_status = _funnel_profile_status(s, w.id)
    notifier_mode_label = {
        "off": "выключены",
        "every": "каждая заявка",
        "first": "только первая заявка в каждом оффере",
        "all": "мои заявки и заявки всех трафферов",
        "offer": "все заявки открытых офферов",
    }[notifier_mode]
    notifier_connection_label = (
        "подключён"
        if notifier_connected else (
            "ожидает /start" if notifier_url else "ещё не настроен"
        )
    )
    transition_section = ""
    if transition_available or transition:
        if transition and transition.get("total", 1) > 1:
            transition_line = f"• Подключено каналов: *{transition['total']}*\nОткрой список, чтобы проверить каждый."
        elif transition:
            transition_name = transition.get("channel_username") or transition.get("channel_title") or transition.get("channel_id")
            transition_state = (
                "Отключена администратором"
                if not transition_available else (
                    "Включена" if transition.get("auto_enabled") else "Выключена"
                )
            )
            transition_line = (
                f"• Канал: *{_md_escape(str(transition_name))}*\n"
                f"• Пост: [открыть переходник]({transition['post_url']})\n"
                f"• Автозамена: {transition_state}"
            )
        else:
            transition_line = "Переходник пока не подключён."
        transition_section = (
            "\n\n*Переходник*\n"
            f"{transition_line}"
        )

    notifier_section = (
        "◎ *Уведомления о заявках*\n"
        + ("• Администратор отключил уведомления. Самостоятельно включить их пока нельзя.\n" if not notifier_globally_enabled else "")
        + f"• Режим: {notifier_mode_label}\n"
        f"• Отдельный бот: {notifier_connection_label}\n\n"
        if HUB_FEATURES.lead_notifier_ui else ""
    )
    funnel_section = f"◈ *Бот-воронка* · {funnel_status}\n\n" if funnel_status else ""
    text = (
        f"◎ *Профиль · {BRAND_NAME}*\n\n"
        "*Аккаунт*\n"
        f"• Имя: *{display_name_md}*\n"
        f"• Username: {username_md}\n"
        f"• ID: `{w.tg_id}`\n\n"
        "◇ *USDT-кошельки*\n"
        f"{'\n'.join(wallet_lines)}"
        f"{transition_section}\n\n"
        f"{notifier_section}{funnel_section}"
        "✦ Звездой отмечена сеть, которую бот предложит первой при выплате.\n"
        "Имя и username берутся из Telegram."
    )
    await edit_panel(
        c.bot,
        w,
        text,
        kb_profile_edit(
            has_usdt=bool(preferred_address),
            has_transition=bool(transition),
            transition_available=transition_available,
            autoresponder_available=autoresponder_available,
            notifier_url=notifier_url,
            notifier_connected=notifier_connected,
            funnel_available=funnel_status is not None,
        ),
        parse_mode="Markdown",
        message=c.message,
        photo=photo,
    )

@router.message(
    Command("cancel"),
    StateFilter(_ReqState.usdt),
)
async def profile_edit_cancel(m: Message, state: FSMContext):
    """Cancel any profile edit before generic state handlers can save /cancel."""
    await state.clear()
    await m.answer("Изменения отменены.", reply_markup=kb_back("menu:profile", muted=True))


def setup_features(dp):
    global _router_registered
    
    # Если роутер уже зарегистрирован, пропускаем
    if _router_registered:
        return
    
    # Регистрируем роутер, игнорируем ошибку если он уже зарегистрирован
    try:
        # Проверяем, не зарегистрирован ли роутер уже
        if hasattr(dp, 'sub_routers') and router in dp.sub_routers:
            _router_registered = True
            return
        dp.include_router(router)
        _router_registered = True
    except (ValueError, RuntimeError, AttributeError) as e:
        # Роутер уже зарегистрирован или другая ошибка - это нормально при перезагрузке модулей
        error_msg = str(e).lower()
        if "already attached" in error_msg or "already registered" in error_msg:
            _router_registered = True
            pass  # Игнорируем
        else:
            # Другие ошибки логируем, но не прерываем выполнение
            import logging
            logging.warning(f"Warning in setup_features: {e}")

@router.callback_query(F.data == "profile:edit_reqv")
async def prof_req_menu(c: CallbackQuery, state: FSMContext):
    """Совместимость со старыми сообщениями: возвращает в актуальный профиль."""
    return await cb_profile_menu(c, state)

@router.callback_query(F.data == "profile:edit_usdt")
async def prof_edit_usdt(c: CallbackQuery, state: FSMContext):
    w = get_or_create_worker(c.from_user.id, c.from_user.username, c.from_user.full_name)
    if not w.is_approved:
        return await c.answer(PENDING, show_alert=True)
    if w.is_blocked:
        return await c.answer(ACCESS_DENIED, show_alert=True)
    await c.answer()
    await state.clear()
    profile = get_profile(w.tg_id)
    wallets = profile_usdt_wallets(profile)
    await edit_panel(
        c.bot,
        w,
        "◇ *USDT-кошельки*\n\n"
        "Каждая сеть сохраняется отдельно. Выбери кошелёк, который нужно добавить или изменить.\n\n"
        "! Адреса разных сетей нельзя использовать взаимозаменяемо.",
        kb_profile_usdt_wallets(wallets),
        parse_mode="Markdown",
        message=c.message,
    )


@router.callback_query(F.data.startswith("profile:edit_usdt:"))
async def prof_edit_usdt_network(c: CallbackQuery, state: FSMContext):
    w = get_or_create_worker(c.from_user.id, c.from_user.username, c.from_user.full_name)
    if not w.is_approved:
        return await c.answer(PENDING, show_alert=True)
    if w.is_blocked:
        return await c.answer(ACCESS_DENIED, show_alert=True)
    network = normalize_usdt_network(str(c.data or "").rsplit(":", 1)[-1], default="")
    if network not in USDT_NETWORKS:
        return await c.answer("× Неизвестная сеть USDT.", show_alert=True)
    profile = get_profile(w.tg_id)
    wallets = profile_usdt_wallets(profile)
    await state.clear()
    await state.update_data(wallet_network=network)
    await state.set_state(_ReqState.usdt)
    await edit_panel(
        c.bot,
        w,
        _wallet_input_text(network, wallets.get(network, "")),
        kb_back("profile:edit_usdt", home=False, muted=True),
        parse_mode="Markdown",
        message=c.message,
    )
    await c.answer()


@router.message(_ReqState.usdt)
async def save_usdt(m: Message, state: FSMContext):
    w = get_or_create_worker(m.from_user.id, m.from_user.username, m.from_user.full_name)
    if not w.is_approved:
        await state.clear()
        return await m.answer(PENDING)
    if w.is_blocked:
        await state.clear()
        return await m.answer(ACCESS_DENIED)
    data = await state.get_data()
    network = normalize_usdt_network(data.get("wallet_network"), default="")
    if network not in USDT_NETWORKS:
        await state.clear()
        return await m.answer("! Этот шаг выбора сети устарел. Открой профиль и повтори действие.")
    new_usdt = (m.text or "").strip()
    if not valid_usdt_address(network, new_usdt):
        return await m.answer(
            f"× Некорректный адрес {usdt_network_label(network)}. "
            "Проверь адрес и сеть, затем отправь его ещё раз или введи /cancel."
        )
    set_requisites(
        m.from_user.id,
        **{
            USDT_PROFILE_FIELDS[network]: new_usdt,
            "preferred_usdt_network": network,
        },
    )
    await state.clear()
    await m.answer(f"✓ Адрес {usdt_network_label(network)} сохранён.")
    async def _fake_answer(*a, **kw): pass
    fake_cb = type('FakeCallback', (), {
        'from_user': m.from_user,
        'bot': m.bot,
        'message': m,
        'answer': _fake_answer
    })()
    await cb_profile_menu(fake_cb)

def _md_escape(x: str) -> str:
    if not x:
        return ""
    escaped = str(x).replace("\\", "\\\\")
    return escaped.translate(str.maketrans({'_': r'\_', '*': r'\*', '`': r'\`', '[': r'\[', ']': r'\]'}))
