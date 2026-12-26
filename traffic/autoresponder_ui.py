"""The worker's account automation section, accessed only through Profile."""

from __future__ import annotations

import asyncio
import html
import logging
import re
from traffic_link_policy import manual_url as normalize_url, message_link_targets
from zoneinfo import ZoneInfo

from aiogram import BaseMiddleware, F, Router
from aiogram.exceptions import TelegramAPIError
from aiogram.filters import Command, StateFilter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import (
    BusinessMessagesDeleted,
    CallbackQuery,
    CopyTextButton,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    LinkPreviewOptions,
    Message,
    Update,
)

from autoresponder_service import (
    AUTOMATION,
    GLOBAL_DISABLED_TEXT,
    HELPER_GLOBAL_DISABLED_TEXT,
    ReplyError,
    _worker,
    run_db,
    run_ingress_db,
    traffer_autoresponder_feature_enabled,
    traffer_autoresponder_feature_enabled_tx,
    traffers_autoresponder_enabled,
    traffers_autoresponder_enabled_tx,
)
from db import session
from utils import edit_panel, fmt_price, price_from_cents
from rich_ui import RichPanel, details, disabled_button
from help_posts import post as help_post, structured_html_post
from autoresponder_presentation import autolink_label, worker_home, responder_state, rich_article
from recruitment_service import RECRUITMENT

router = Router(name="profile_autoresponder")
LOG = logging.getLogger(__name__)


class ReplyInput(StatesGroup):
    value = State()


def keyboard(rows):
    def button(label, data, limit):
        label = shorten(" ".join(str(label).split()), limit)
        if data.startswith("disabled:"):
            return disabled_button(label)
        if data.startswith("url:"):
            return InlineKeyboardButton(text=label, url=data[4:])
        if data.startswith("copy:"):
            return InlineKeyboardButton(
                text=label, copy_text=CopyTextButton(text=data[5:])
            )
        return InlineKeyboardButton(text=label, callback_data=data)

    return InlineKeyboardMarkup(
        inline_keyboard=[
            [button(label, data, 46 if len(row) == 1 else 24) for label, data in row]
            for row in rows
        ]
    )


def shorten(text, limit):
    text = str(text or "")
    if len(text.encode("utf-16-le")) // 2 <= limit:
        return text
    result, used = [], 0
    for char in text:
        units = len(char.encode("utf-16-le")) // 2
        if used + units > max(0, limit - 1):
            break
        result.append(char)
        used += units
    return "".join(result) + "…"


def number(value):
    return f"{int(value or 0):,}".replace(",", " ")


def source_label(source):
    return {
        "auto": "Автоответ",
        "broadcast": "Рассылка",
        "request": "Пост по условию",
    }.get(source, "Сообщение")


def dashboard(data):
    return worker_home(data)[0]


def dashboard_keyboard(data):
    return keyboard(worker_home(data)[1])


def settings_panel(data):
    lines = [
        "⚙ <b>Настройки автоответа</b>", "",
        "<b>Формат:</b> " + ("текст и кнопка со ссылкой" if data["use_button"] else "текст, затем ссылка отдельным сообщением"),
        f"<b>Задержка:</b> {data['delay_seconds']} сек. после входящего",
        "<b>Автозамена ссылки:</b> " + autolink_label(data),
        "", "Текст и ссылку собеседник получает от рабочего аккаунта. Предпросмотр отправляется только вам.",
        "Изменения действуют для новых ответов. Чтобы остановить текущую очередь, приостановите автоответ.",
    ]
    rows = [
        [("≡ Текст ответа", "ar:edit:reply_text"), ("→ Ссылка вручную", "ar:edit:button_url")],
        [("→ Выбрать мою ссылку", "ar:links:0")],
        [("▣ Формат ответа", "ar:format"), ("◷ Задержка", "ar:edit:delay_seconds")],
    ]
    if data["use_button"]:
        rows += [[("≡ Текст кнопки", "ar:edit:button_text")]]
    rows += [
        [("↻ Автозамена ссылки", "ar:autolink")],
        [("▤ Пример ответа", "ar:preview"), ("ⓘ Как настроить", "ar:guide")],
        [("← Автоответчик", "ar:home")],
    ]
    return rich_article("\n".join(lines)), keyboard(rows)


def account_panel(data):
    connected = bool(data.get("active_account_id"))
    state, reason = responder_state(data)
    name = data.get("account_name") or "Рабочий аккаунт не подключён"
    text = "◎ <b>Рабочий аккаунт</b>\n\n<b>" + html.escape(shorten(name, 80)) + "</b>"
    if data.get("account_username"):
        text += "\n@" + html.escape(data["account_username"])
    if connected:
        text += (
            "\n\nПодключение: " + ("активно" if data["connection_enabled"] else "отключено")
            + "\nПраво ответа: " + ("разрешено" if data["can_reply"] else "не выдано")
        )
        if state == "attention":
            text += "\n\n! " + reason
        text += "\n\nПри замене потребуется подтвердить новый аккаунт. Отключение останавливает автоответы; история сохраняется."
        rows = [[("↻ Проверить подключение", "ar:refresh")],
                [("Заменить аккаунт", "ar:connect"), ("Отключить", "ar:disconnect")]]
    else:
        text += "\n\nПодключите отдельный рабочий аккаунт через одноразовую ссылку. Основной аккаунт траффера для этого не подходит."
        rows = [[("Подключить аккаунт", "ar:connect")], [("Инструкция", "ar:help")]]
    rows += [[("← Автоответчик", "ar:home")]]
    panel = rich_article(text)
    if connected:
        code = f"ID рабочего аккаунта: <code>{int(data['active_account_id'])}</code>"
        panel = RichPanel(str(panel) + "\n\n" + code, panel.rich_html + details("Данные аккаунта", "<p>" + code + "</p>"))
    return panel, keyboard(rows)


async def show(message, user_id, text=None, markup=None):
    data = None
    if text is None or markup is None:
        try:
            data = await run_db(AUTOMATION.repo.snapshot, user_id, text is None)
        except ReplyError:
            access = await run_db(AUTOMATION.repo.access_state, user_id)
            if not access["denied"]:
                raise
            text, markup = restricted_panel()

    def actor():
        with session() as s:
            return _worker(s, tg_id=user_id, lock=False, allow_denied=True)

    w = await run_ingress_db(actor)
    if text is None:
        text = rich_dashboard(data)
    elif not isinstance(text, RichPanel):
        text = rich_article(text)
    await edit_panel(
        message.bot,
        w,
        text,
        markup if markup is not None else dashboard_keyboard(data),
        parse_mode="HTML",
        message=(
            message if not message.from_user or message.from_user.is_bot else None
        ),
    )


def restricted_panel():
    text = (
        "⊘ <b>Автоответчик недоступен</b>\n\n"
        "Администратор запретил вам пользоваться автоответчиком. "
        "Автоответ остановлен, ожидающие ответы отменены.\n\n"
        "Настройки сохранены. Включить автоответ можно будет после разрешения администратора. "
        "Когда доступ вернут, запуск останется ручным."
    )
    markup = keyboard([[("↻ Проверить доступ", "ar:home")], [("← Профиль", "profile")]])
    markup.inline_keyboard.insert(0, [disabled_button("Включение запрещено администратором")])
    return RichPanel(text, "<h2>Автоответчик недоступен</h2>" + text.split("\n\n", 1)[1].replace("\n\n", "<br><br>"), markup=markup), markup


def rich_dashboard(data):
    text, rows = worker_home(data)
    panel = rich_article(text)
    panel.rich_markup = keyboard(rows)
    if data.get("active_account_id"):
        panel.rich_html += details(
            "Правила работы",
            "<p>Автоответ приходит после входящего сообщения. Окно Telegram для ответа — 24 часа. "
            "Повторный ответ со ссылкой — по новому сообщению спустя больше 72 часов. "
            "Удаление чата этот срок не сбрасывает.</p>",
        )
    return panel


def helper_text():
    text = (
        "ⓘ <b>Как подключить автоответчик</b>\n\n"
        "Он отвечает людям от имени отдельного рабочего аккаунта: отправляет настроенный текст и ссылку. "
        "Управление остаётся в вашем основном профиле траффера.\n\n"
        "<b>1. Получите разрешение и ссылку</b>\n"
        "В основном аккаунте: <b>Профиль → Автоответчик → Подключить аккаунт</b>. "
        "Запросите разрешение владельца. После одобрения здесь можно создавать ссылки для подключения и замены.\n\n"
        "<b>2. Выберите рабочий аккаунт</b>\n"
        "Переключитесь в Telegram на отдельный рабочий аккаунт. Откройте скопированную ссылку и нажмите «Старт». "
        "Обычный запуск бота без этой ссылки не связывает аккаунты.\n\n"
        "<b>3. Разрешите ответы</b>\n"
        "На рабочем аккаунте откройте <b>Настройки Telegram → Автоматизация чатов</b>, "
        "подключите этого бота и разрешите ответы. Для новых диалогов выберите «Только новые чаты».\n\n"
        "<b>4. Подтвердите привязку</b>\n"
        "Вернитесь в основной аккаунт: нажмите «Проверить подключение», затем «Подтвердить аккаунт».\n\n"
        "<b>5. Настройте и включите</b>\n"
        "Добавьте текст и ссылку, откройте «Пример ответа» и включите автоответ. После привязки он остаётся на паузе.\n\n"
        "Основной аккаунт траффера подключать нельзя. Ссылка действует 10 минут; истекла — создайте новую."
    )
    return structured_html_post(text)


class AutomationIngressMiddleware(BaseMiddleware):
    """Handle pairing before /start registration, greeting/access middleware.

    Market accounts are connection helpers, not new Workers. Business messages
    use separate observers and never pass through the ordinary registration flow.
    """

    async def __call__(self, handler, event: Update, data):
        message = event.message
        callback = event.callback_query
        user = (
            message.from_user if message else callback.from_user if callback else None
        )
        if user and (message or callback):
            from autoresponder_stats_ui import invalidate

            invalidate(user.id)
        chat = (
            message.chat
            if message
            else callback.message.chat
            if callback and callback.message
            else None
        )
        if not user or not chat or chat.type != "private":
            return await handler(event, data)
        text = (message.text or "").strip() if message else ""
        parts = text.split(maxsplit=1)
        start = bool(parts and parts[0].split("@")[0] == "/start")
        payload = parts[1] if start and len(parts) > 1 else ""
        if payload.startswith("ar_"):
            raw = payload[3:]
            try:
                if not re.fullmatch(r"[A-Za-z0-9_-]{32}", raw):
                    raise ReplyError("Ссылка подключения недействительна.")
                ticket = await run_db(AUTOMATION.repo.claim_pairing, raw, user)
                target = await run_db(AUTOMATION.repo.pairing_target, ticket, user.id)
                await message.answer(
                    "✓ <b>Рабочий аккаунт выбран</b>\n\n"
                    f"Профиль траффера: <b>{html.escape(target['name'])}</b>\n"
                    f"Основной ID: <code>{target['tg_id']}</code>\n\n"
                    "<b>Следующий шаг:</b> подключите этого бота в <b>Настройки Telegram → Автоматизация чатов</b> и разрешите ответы. "
                    "Затем вернитесь в основной аккаунт траффера и подтвердите привязку.\n\n"
                    "Если подключение уже включено, подтверждение появится в основном профиле.",
                    parse_mode="HTML",
                )
            except ReplyError as exc:
                blocked_text = None
                try:
                    if await run_ingress_db(
                        AUTOMATION.repo.helper_globally_blocked, user.id
                    ):
                        blocked_text = HELPER_GLOBAL_DISABLED_TEXT
                except Exception:
                    LOG.warning(
                        "[autoresponder] Helper block check failed during pairing link",
                        exc_info=True,
                    )
                await message.answer(blocked_text or str(exc), parse_mode=None)
            return None
        try:
            helper = await run_ingress_db(AUTOMATION.repo.helper_account, user.id)
            helper_blocked = bool(
                helper
                and await run_ingress_db(
                    AUTOMATION.repo.helper_globally_blocked, user.id
                )
            )
        except Exception:
            # The main bot keeps its own access checks. A failure of this
            # optional routing hint must not consume ordinary main updates.
            LOG.warning(
                "[autoresponder] Helper lookup unavailable; using main routing",
                exc_info=True,
            )
            return await handler(event, data)
        if helper:
            if helper_blocked:
                if message:
                    await message.answer(HELPER_GLOBAL_DISABLED_TEXT, parse_mode=None)
                elif callback:
                    await callback.answer(HELPER_GLOBAL_DISABLED_TEXT, show_alert=True)
                return None
            if message:
                await message.answer(helper_text(), parse_mode="HTML")
            elif callback:
                await callback.answer(
                    "Настраивайте автоответчик из основного профиля траффера.",
                    show_alert=True,
                )
            return None
        return await handler(event, data)


@router.business_connection()
async def connected(event, event_update: Update):
    if not await RECRUITMENT.connection_event(event, event_update.update_id):
        await run_ingress_db(AUTOMATION.repo.observe_connection, event, event_update.update_id)
        RECRUITMENT.remember_traffic_connection(event.id)


@router.business_message()
async def incoming(message: Message, event_update: Update):
    if not await RECRUITMENT.capture(message, event_update.update_id):
        await run_ingress_db(AUTOMATION.repo.capture, message, event_update.update_id)


@router.edited_business_message()
async def edited(message: Message, event_update: Update):
    if not await RECRUITMENT.capture(message, event_update.update_id, edited=True):
        await run_ingress_db(AUTOMATION.repo.capture, message, event_update.update_id, True)


@router.deleted_business_messages()
async def deleted_business_messages(event: BusinessMessagesDeleted, event_update: Update):
    await RECRUITMENT.capture_deletion(event, event_update.update_id)


@router.callback_query(F.data.startswith("ar:"))
async def action(c: CallbackQuery, state: FSMContext):
    if not c.message or c.message.chat.type != "private":
        return await c.answer("Откройте раздел в личном чате.", show_alert=True)
    try:
        profile = await run_db(AUTOMATION.repo.snapshot, c.from_user.id, False)
    except ReplyError as exc:
        try:
            access = await run_db(AUTOMATION.repo.access_state, c.from_user.id)
        except ReplyError:
            await state.clear()
            return await c.answer(str(exc), show_alert=True)
        if access["denied"]:
            await state.clear()
            text, markup = restricted_panel()
            await show(c.message, c.from_user.id, text, markup)
            return await c.answer(str(exc))
        return await c.answer(str(exc), show_alert=True)
    await c.answer()
    data = c.data.split(":")
    command = data[1]
    try:
        if command == "edit" and len(data) == 3:
            prompts = {
                "reply_text": "Отправьте текст автоответа — до 4096 знаков.",
                "button_text": "Отправьте текст кнопки — до 64 знаков.",
                "button_url": (
                    "Отправьте свою ссылку из оффера. Любые ссылки HTTP/HTTPS доступны с подпиской TikTok Soft."
                ),
                "delay_seconds": "Отправьте задержку от 0 до 60 секунд целым числом.",
            }
            if data[2] not in prompts:
                raise ReplyError("Неизвестная настройка.")
            await state.set_state(ReplyInput.value)
            await state.set_data({"ar_field": data[2]})
            return await show(
                c.message,
                c.from_user.id,
                "≡ <b>Настройка автоответа</b>\n\n"
                + prompts[data[2]]
                + "\n\nИзменение применяется к новым ответам. Для остановки текущей очереди выключите автоответ.",
                keyboard([[("× Отмена", "ar:home")]]),
            )
        await state.clear()
        if command == "settings":
            text, markup = settings_panel(profile)
            return await show(c.message, c.from_user.id, text, markup)
        if command == "format":
            return await show(c.message, c.from_user.id,
                "▣ <b>Формат автоответа</b>\n\n"
                "<b>Текст и кнопка</b> — одно сообщение, ссылка открывается кнопкой под текстом.\n\n"
                "<b>Текст, затем ссылка</b> — два сообщения: сначала ваш текст, затем сама ссылка.\n\n"
                "Галочкой отмечен текущий формат. Выберите нужный и проверьте пример ответа.",
                keyboard([
                    [(("✓ " if profile["use_button"] else "○ ") + "Текст и кнопка", "ar:setmode:1")],
                    [(("○ " if profile["use_button"] else "✓ ") + "Текст, затем ссылка", "ar:setmode:0")],
                    [("← Настройки", "ar:settings")],
                ]))
        if command == "setmode":
            if len(data) != 3 or data[2] not in {"0", "1"}:
                raise ReplyError("Кнопка устарела. Выберите формат заново.")
            await run_db(AUTOMATION.repo.change, c.from_user.id, "use_button", data[2] == "1")
            profile = await run_db(AUTOMATION.repo.snapshot, c.from_user.id, False)
            text, markup = settings_panel(profile)
            return await show(c.message, c.from_user.id, text, markup)
        if command in {"guide", "rules"}:
            key = "reply_setup" if command == "guide" else "reply_rules"
            return await show(
                c.message, c.from_user.id, help_post(key),
                keyboard([
                    [("Настройки ответа", "ar:settings"), ("История", "ar:history:0")],
                    [("Инструкция подключения", "ar:help")],
                    [("Автоответчик", "ar:home")],
                ]),
            )
        if command == "help":
            return await show(
                c.message,
                c.from_user.id,
                helper_text(),
                keyboard(
                    [
                        [("+ Подключить аккаунт", "ar:connect")],
                        [("≡ Настроить первый ответ", "ar:guide")],
                        [("ⓘ Правила и вопросы", "ar:rules")],
                        [("← Автоответчик", "ar:home")],
                    ]
                ),
            )
        elif command == "account":
            text, markup = account_panel(profile)
            return await show(c.message, c.from_user.id, text, markup)
        elif command == "autolink":
            return await show(
                c.message,
                c.from_user.id,
                "↻ <b>Автозамена личной ссылки</b>\n\n"
                + ("Ⅱ " if profile.get("auto_link_status") == "access_paused"
                   else "● " if profile["auto_link_enabled"] else "○ ") + autolink_label(profile).capitalize()
                + "\n\n"
                "Ручной выбор сохраняется, пока ссылка действует. Если ссылка перестанет работать, "
                "бот проверит другие ссылки того же оффера и при необходимости создаст ссылку в пределах лимита.\n\n"
                "Меняется поле «Ссылка» и копии прежней ссылки в тексте. Другие адреса, текст, режим и задержка сохраняются.\n\n"
                "Когда оффер завершится, бот переключится на единственный доступный оффер и сообщит об этом. "
                "При нескольких вариантах выберите ссылку в профиле.\n\n"
                "Автоответы с недействительной ссылкой оффера ждут обновления.",
                keyboard(
                    [
                        [
                            (
                                "Ⅱ Выключить"
                                if profile["auto_link_enabled"]
                                else "▷ Включить",
                                f"ar:autolink_set:{int(not profile['auto_link_enabled'])}:{profile['auto_link_version']}",
                            )
                        ],
                        [("← Автоответчик", "ar:home")],
                    ]
                ),
            )
        elif command == "autolink_set" and len(data) == 4:
            if data[2] not in {"0", "1"}:
                raise ReplyError("Кнопка устарела.")
            from autoresponder_links import set_enabled

            await run_db(set_enabled, c.from_user.id, data[2] == "1", int(data[3]))
        elif command in {"run", "toggle"}:
            if command == "run":
                if len(data) != 4 or data[2] not in {"0", "1"} or not data[3].isdigit():
                    raise ReplyError("Кнопка устарела. Обновите экран автоответчика.")
                enabled, revision = data[2] == "1", int(data[3])
            else:
                # Keep old Telegram messages usable; new screens send explicit
                # desired states and a revision instead of a toggle.
                enabled, revision = not profile["enabled"], None
            if enabled and not profile["enabled"] and profile["connection_id"]:
                remote = await AUTOMATION.refresh(c.bot, profile["connection_id"])
                if remote.user.id != profile["active_account_id"]:
                    raise ReplyError("Подключение принадлежит другому аккаунту.")
            await run_db(
                AUTOMATION.repo.change,
                c.from_user.id,
                "enabled",
                enabled,
                expected_revision=revision,
            )
        elif command == "mode":
            await run_db(
                AUTOMATION.repo.change,
                c.from_user.id,
                "use_button",
                not profile["use_button"],
            )
        elif command == "refresh":
            if profile["connection_id"]:
                await AUTOMATION.refresh(c.bot, profile["connection_id"])
        elif command in {"connect", "pair_status"}:
            if command == "connect":
                me = await c.bot.get_me(request_timeout=8)
                if not me.can_connect_to_business:
                    raise ReplyError(
                        "У бота ещё не включён режим подключения аккаунтов. Владелец должен включить Secretary Mode в @BotFather."
                    )
                if not me.username:
                    raise ReplyError("Telegram не вернул username бота. Попробуйте позже.")
            approval = await run_db(AUTOMATION.repo.request_pairing, c.from_user.id, submit=command == "connect")
            if command == "pair_status" and approval in {"allowed", "required"}:
                allowed = approval == "allowed"
                pending = await run_db(AUTOMATION.repo.pending_pairing, c.from_user.id) if allowed else None
                if pending:
                    label, route = "↻ Проверить подключение", "ar:paircheck"
                elif allowed:
                    label, route = "+ Создать ссылку", "ar:connect"
                else:
                    label, route = "+ Запросить разрешение", "ar:connect"
                return await show(
                    c.message, c.from_user.id,
                    "✓ <b>Привязка разрешена</b>" if allowed else "○ <b>Нужно разрешение владельца</b>",
                    keyboard([[(label, route)], [("← Автоответчик", "ar:home")]]),
                )
            if approval != "allowed":
                return await show(
                    c.message, c.from_user.id,
                    "◷ <b>Ждём разрешения владельца</b>\n\n"
                    + ("Запрос отправлен. " if approval == "requested" else "")
                    + "После одобрения здесь можно будет создать ссылку. Бот сообщит о решении.",
                    keyboard([[("↻ Проверить статус", "ar:pair_status")], [("← Автоответчик", "ar:home")]]),
                )
            raw = await run_db(AUTOMATION.repo.new_pairing, c.from_user.id)
            url = f"https://t.me/{me.username}?start=ar_{raw}"
            text = (
                "◎ <b>Подключить рабочий аккаунт</b>\n\n"
                "1. Скопируйте ссылку ниже и откройте её с рабочего аккаунта.\n"
                "Основной аккаунт траффера подключать нельзя — нужен отдельный рабочий аккаунт.\n"
                "2. На рабочем аккаунте подключите <b>@"
                + html.escape(me.username)
                + "</b> в <b>Настройки → Автоматизация чатов</b>. Разрешите ответы; для новых диалогов выберите «Только новые чаты».\n"
                "3. Вернитесь сюда и подтвердите аккаунт.\n\n"
                f"<code>{html.escape(url)}</code>\n\n"
                "Ссылка действует 10 минут и предназначена для одного аккаунта.\n"
                "<i>Прежний аккаунт работает до подтверждения нового. Настройки и история сохранятся.</i>"
            )
            return await show(
                c.message,
                c.from_user.id,
                text,
                keyboard(
                    [
                        [("▤ Скопировать ссылку", "copy:" + url)],
                        [("↻ Проверить подключение", "ar:paircheck")],
                        [("← Автоответчик", "ar:home")],
                    ]
                ),
            )
        elif command == "paircheck":
            pending = await run_db(AUTOMATION.repo.pending_pairing, c.from_user.id)
            if pending and pending["connection_id"]:
                await AUTOMATION.refresh(c.bot, pending["connection_id"])
                pending = await run_db(AUTOMATION.repo.pending_pairing, c.from_user.id)
            if pending and pending["status"] == "ready":
                return await show(
                    c.message,
                    c.from_user.id,
                    "◎ <b>Подтвердите рабочий аккаунт</b>\n\n"
                    + html.escape(pending["name"])
                    + f"\nID: <code>{pending['account_id']}</code>\n\n"
                    + ("Подтверждение заменит прежний рабочий аккаунт. " if profile["active_account_id"] else "")
                    + "После подтверждения настройте текст и ссылку. Автоответ останется выключенным до вашего включения.",
                    keyboard(
                        [
                            [("✓ Подтвердить аккаунт", "ar:confirm:" + pending["id"])],
                            [("← Назад", "ar:home")],
                        ]
                    ),
                )
            return await show(
                c.message,
                c.from_user.id,
                "◷ <b>Ожидается подключение</b>\n\n"
                + ("✓ Рабочий аккаунт выбран: <b>" + html.escape(shorten(pending["name"] or "Без имени", 80))
                   + f"</b> · <code>{pending['account_id']}</code>\n\n"
                   "Теперь на нём откройте <b>Настройки Telegram → Автоматизация чатов</b>, "
                   "подключите этого бота и разрешите ответы. Затем вернитесь сюда и проверьте подключение."
                   if pending and pending["account_id"] else
                   "Откройте одноразовую ссылку с отдельного рабочего аккаунта и нажмите «Старт». "
                   "Затем подключите бота в настройках автоматизации чатов. "
                   "Если ссылки нет или прошло 10 минут, нажмите «Новая ссылка»."),
                keyboard(
                    [
                        [("↻ Проверить ещё раз", "ar:paircheck")],
                        [("+ Новая ссылка", "ar:connect")],
                        [("← Назад", "ar:home")],
                    ]
                ),
            )
        elif command == "confirm" and len(data) == 3:
            candidate = await run_db(AUTOMATION.repo.candidate, c.from_user.id, data[2])
            remote = await AUTOMATION.refresh(c.bot, candidate["connection_id"])
            if remote.user.id != candidate["account_id"]:
                raise ReplyError("Telegram вернул другой аккаунт.")
            await run_db(AUTOMATION.repo.confirm, c.from_user.id, data[2], remote.id)
        elif command == "disconnect":
            return await show(
                c.message,
                c.from_user.id,
                "× <b>Отключить рабочий аккаунт?</b>\n\nАвтоответы и очередь этого траффера остановятся. "
                "Аккаунт можно будет привязать к другому трафферу. Настройки, история и статистика офферов сохранятся.\n\n"
                "Доступ Telegram можно отдельно отозвать в настройках рабочего аккаунта.",
                keyboard(
                    [
                        [
                            (
                                "× Да, отключить",
                                f"ar:disconnect_yes:{profile['binding_revision']}",
                            )
                        ],
                        [("← Оставить подключённым", "ar:home")],
                    ]
                ),
            )
        elif command == "disconnect_yes":
            if len(data) != 3:
                raise ReplyError(
                    "Подтверждение устарело. Откройте отключение аккаунта заново."
                )
            await run_db(AUTOMATION.repo.disconnect, c.from_user.id, int(data[2]))
        elif command == "preview":
            if not profile["button_url"]:
                raise ReplyError("Сначала укажите ссылку.")
            markup = (
                keyboard([[(profile["button_text"], "url:" + profile["button_url"])]])
                if profile["use_button"]
                else None
            )
            await c.message.answer(
                profile["reply_text"],
                parse_mode=None,
                reply_markup=markup,
                link_preview_options=LinkPreviewOptions(is_disabled=True),
            )
            if not profile["use_button"]:
                await c.message.answer(
                    profile["button_url"],
                    parse_mode=None,
                    link_preview_options=LinkPreviewOptions(is_disabled=True),
                )
            return
        elif command == "history" and len(data) == 3:
            page = int(data[2])
            rows, page, total = await run_db(
                AUTOMATION.repo.history, c.from_user.id, page
            )
            lines = [
                "≡ <b>История автоответов</b>",
                "",
                "Подтверждение Telegram означает отправку, а не прочтение.",
            ]
            statuses = {
                "sent": "✓ Отправлено",
                "failed": "× Отклонено Telegram",
                "unknown": "? Результат неизвестен",
                "sending": "◷ Отправляется",
                "rate_limited": "◷ Ограничение Telegram",
            }
            for row in rows:
                name = (
                    "@" + row["username"] if row["username"] else f"ID {row['peer_id']}"
                )
                stamp = (
                    row["at"]
                    .astimezone(ZoneInfo("Asia/Jerusalem"))
                    .strftime("%d.%m %H:%M")
                )
                lines += [
                    "",
                    f"<b>{html.escape(name)}</b> · {stamp}",
                    f"{statuses.get(row['status'], row['status'])} · { {'text': 'текст', 'url': 'ссылка', 'button': 'ответ с кнопкой'}.get(row['part'], row['part']) }",
                    f"Аккаунт: <code>{row['account_id']}</code>",
                ]
                if row["error"]:
                    lines.append(html.escape(shorten(row["error"], 140)))
            if not rows:
                lines += ["", "Отправок пока нет."]
            buttons = []
            if page:
                buttons += [("‹", f"ar:history:{page - 1}")]
            if (page + 1) * 6 < total:
                buttons += [("›", f"ar:history:{page + 1}")]
            lines += [
                "",
                f"Страница {page + 1}/{max(1, (total + 5) // 6)} · время Израиля",
            ]
            return await show(
                c.message,
                c.from_user.id,
                "\n".join(lines),
                keyboard(
                    ([buttons] if buttons else [])
                    + [[("↻ Обновить", f"ar:history:{page}")], [("← Назад", "ar:home")]]
                ),
            )
        elif (command == "links" and len(data) == 3) or (command == "offer" and len(data) == 4):
            from billable_units_service import unit_label

            offer_id = int(data[2]) if command == "offer" else None
            result = await run_db(AUTOMATION.repo.offer_link_picker, c.from_user.id, offer_id, int(data[-1]))
            page, total = result["page"], result["total"]
            title = "↻ <b>Смена ссылки</b>"
            if "offers" in result:
                title += "\n\nВыберите открытый оффер." if total else "\n\nОткрытых офферов пока нет."
                buttons = [[(shorten(("✓ " if current else "") + name, 32)
                             + f" · {fmt_price(price_from_cents(rate))} ₽ · {count} ссыл.", f"ar:offer:{oid}:0")]
                           for oid, name, rate, count, current in result["offers"]]
                route = "ar:links:"
            else:
                oid = result["offer_id"]
                if command == "offer" and total == 1:
                    await run_db(AUTOMATION.repo.choose_link, c.from_user.id, result["links"][0][0])
                    return await show(c.message, c.from_user.id)
                title += ("\n\nОффер · <b>" + html.escape(result["title"]) + "</b>\nСейчас используется · "
                          + html.escape(result["current"] or "—"))
                if not total:
                    title += "\n\nПригодных личных ссылок пока нет."
                basis = "subscriber" if result["subscribers"] else "join_request"
                buttons = [[(shorten(("✓ " if current else "") + name, 36)
                             + f" · {number(count)} {unit_label(basis, count)}", f"ar:link:{lid}")]
                           for lid, name, count, current in result["links"]]
                route = f"ar:offer:{oid}:"
            pages = []
            if page:
                pages += [("‹", f"{route}{page - 1}")]
            if (page + 1) * 6 < total:
                pages += [("›", f"{route}{page + 1}")]
            if pages:
                buttons.append(pages)
            if result.get("can_create"):
                buttons.append([("+ Получить ссылку", f"offer_newlink:{oid}:page:0:op:0")])
            elif result.get("can_request"):
                buttons.append([("+ Запросить лимит", f"offer_request_links:{oid}:page:0:op:0")])
            buttons.append([("Ввести вручную", "ar:edit:button_url")])
            buttons.append([("‹ К офферам", "ar:links:0")] if result.get("multiple") else [("‹ Назад", "ar:home")])
            return await show(c.message, c.from_user.id, title, keyboard(buttons))
        elif command == "link" and len(data) == 3:
            await run_db(AUTOMATION.repo.choose_link, c.from_user.id, int(data[2]))
        elif command != "home":
            raise ReplyError("Кнопка недействительна. Откройте автоответчик заново.")
        await show(c.message, c.from_user.id)
    except (ReplyError, ValueError) as exc:
        if not await run_ingress_db(traffer_autoresponder_feature_enabled, c.from_user.id):
            await state.clear()
            await c.message.answer(GLOBAL_DISABLED_TEXT, parse_mode=None)
            return
        await show(
            c.message,
            c.from_user.id,
            "! " + html.escape(str(exc)),
            keyboard([[("← Автоответчик", "ar:home")]]),
        )
    except (TelegramAPIError, OSError, asyncio.TimeoutError):
        await show(
            c.message,
            c.from_user.id,
            "! Telegram не подтвердил подключение. Попробуйте обновить через некоторое время.",
            keyboard([[("↻ Обновить", "ar:refresh")], [("← Назад", "ar:home")]]),
        )


@router.message(StateFilter(ReplyInput.value), Command("cancel"))
async def cancel_input(message: Message, state: FSMContext):
    await state.clear()
    if message.from_user and not await run_ingress_db(
        traffer_autoresponder_feature_enabled, message.from_user.id
    ):
        await message.answer(GLOBAL_DISABLED_TEXT, parse_mode=None)
        return
    await show(message, message.from_user.id)


@router.message(StateFilter(ReplyInput.value))
async def save_input(message: Message, state: FSMContext):
    if message.chat.type != "private" or not message.from_user:
        return
    if not await run_ingress_db(
        traffer_autoresponder_feature_enabled, message.from_user.id
    ):
        await state.clear()
        await message.answer(GLOBAL_DISABLED_TEXT, parse_mode=None)
        return
    field = (await state.get_data()).get("ar_field")
    value = (message.text or "").strip()
    targets = list(message_link_targets(message))
    try:
        if field == "button_url":
            value = normalize_url(targets[0] if len(targets) == 1 else value)
            if value is None:
                raise ReplyError("Отправьте корректную ссылку HTTP/HTTPS без пробелов.")
        elif field == "delay_seconds":
            if (
                not value.isascii()
                or not value.isdecimal()
                or len(value) > 2
                or not 0 <= int(value) <= 60
            ):
                raise ReplyError("Задержка — целое число от 0 до 60 секунд.")
            value = int(value)
        elif field in {"reply_text", "button_text"}:
            if targets:
                value = "\n".join([value, *dict.fromkeys(targets)])
            limit = 4096 if field == "reply_text" else 64
            if not value or len(value.encode("utf-16-le")) // 2 > limit:
                raise ReplyError(f"Отправьте непустой текст до {limit} знаков.")
        else:
            raise ReplyError("Форма устарела. Откройте настройку заново.")
        await run_db(AUTOMATION.repo.change, message.from_user.id, field, value)
    except ReplyError as exc:
        if not await run_ingress_db(
            traffer_autoresponder_feature_enabled, message.from_user.id
        ):
            await state.clear()
            await message.answer(GLOBAL_DISABLED_TEXT, parse_mode=None)
            return
        await message.answer(
            str(exc),
            parse_mode=None,
            reply_markup=keyboard([[("× Отмена", "ar:home")]]),
        )
        return
    await state.clear()
    await show(message, message.from_user.id)
