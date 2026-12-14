"""Private owner controls for account messages after a channel join request."""

from __future__ import annotations

import html
import logging
import secrets
import asyncio

from aiogram import F, Router
from aiogram.exceptions import TelegramAPIError
from aiogram.filters import Command, StateFilter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import CallbackQuery, Message
from sqlalchemy.exc import SQLAlchemyError

from autoresponder_admin import authorize, send_post
from autoresponder_content import TYPE_LABELS, make_piece
from autoresponder_owner_views import owner_keyboard as keyboard
from autoresponder_requests import MODES, REQUEST_STORE, validate_post
from autoresponder_service import ReplyError, run_db, run_ui_db
from autoresponder_ui import number, shorten, show

LOG = logging.getLogger(__name__)
router = Router(name="account_request_message_owner")


class RequestMessageInput(StatesGroup):
    post = State()
    confirm = State()


def panel(config):
    post = config["content"]
    counts = config["counts"]
    mode = config.get("condition", "request")
    explanation = {
        "request": "Человек получает полный автоответ со ссылкой и подаёт заявку по этой ссылке. Тогда рабочий аккаунт отправляет ему ваш пост.",
        "both": "После полного автоответа со ссылкой нужны два события: заявка по этой ссылке и картинка спустя 10 секунд или позже. Заявка и подходящая картинка могут прийти в любом порядке.",
        "photo": "После полного автоответа со ссылкой ждём картинку, присланную спустя 10 секунд или позже. Заявка в канал не требуется.",
    }
    lines = [
        "◇ <b>Пост по условию</b>",
        "● Включено" if config["enabled"] else "○ Выключено",
        "",
        "<b>◷ Когда отправится · " + MODES[mode] + "</b>",
        explanation[mode],
        *([] if mode == "request" else [
            "Ранняя картинка игнорируется: ожидание 10 секунд само по себе пост не запускает.",
            "После доставленной админской авторассылки этот пост не отправляется."]),
        "",
        "<b>▤ Пост для отправки</b>",
    ]
    if post:
        piece = post[0]
        text = piece["kwargs"].get("text") or piece["kwargs"].get("caption")
        lines += [
            TYPE_LABELS[piece["kind"]]
            + (" + текст" if text and piece["kind"] != "message" else "")
        ]
        if text:
            lines += [
                "<blockquote>" + html.escape(shorten(text, 180)) + "</blockquote>"
            ]
    else:
        lines += [
            "Ещё не добавлен. Поддерживаются текст, фото и видео с подписью или без неё.",
            "", "<b>Первый запуск</b>",
            "1. Добавьте пост и сохраните его после предпросмотра.",
            "2. Выберите условие отправки.",
            "3. Включите функцию и подтвердите запуск.",
        ]
    lines += [
        "",
        "<b>≡ Отправки за всё время</b>",
        f"Отправлено: <b>{number(counts.get('sent'))}</b> · ожидают: <b>{number(counts.get('pending'))}</b>",
        f"Пропущено: <b>{number(counts.get('skipped'))}</b> · отказы: <b>{number(counts.get('failed'))}</b>",
    ]
    if counts.get("sending"):
        lines += [f"→ Выполняются: <b>{number(counts['sending'])}</b>"]
    if counts.get("cancelled"):
        lines += [f"Ⅱ Отменено: <b>{number(counts['cancelled'])}</b>"]
    if counts.get("unknown"):
        lines += [
            f"? Исход не подтверждён: <b>{number(counts['unknown'])}</b> · автоматического повтора нет"
        ]
    lines += [
        "",
        "<i>Только новые события после включения или смены условия. "
        "Ответ — в течение 24 часов после входящего.</i>",
    ]
    return "\n".join(lines)


async def home(message, actor, notice=""):
    config = await run_ui_db(REQUEST_STORE.snapshot, actor)
    revision = config["revision"]
    rows = [
        [("≡ Изменить пост" if config["content"] else "+ Добавить пост", "arq:edit")],
        [("☑ Условие: " + MODES[config["condition"]], "arq:conditions")],
    ]
    if config["content"]:
        rows[0].append(("▤ Предпросмотр", "arq:preview"))
        rows = [
            [
                (
                    "Ⅱ Выключить" if config["enabled"] else "▷ Включить",
                    f"arq:toggle:{revision}:{int(not config['enabled'])}",
                )
            ]
        ] + rows
    rows += [
        [("≡ История по условию", "arh:list:request:0:0:all")],
        [("↻ Обновить", "arq:home"), ("ⓘ Правила", "arq:help")],
        [("← Автоответчик", "ar:home"), ("← Управление", "ara:home")],
    ]
    text = panel(config)
    if notice:
        text = html.escape(notice) + "\n\n" + text
    await show(message, actor, text, keyboard(rows))


@router.callback_query(F.data.startswith("arq:"))
async def callback(c: CallbackQuery, state: FSMContext):
    if not c.message or c.message.chat.type != "private":
        await c.answer("Откройте раздел в личном чате.", show_alert=True)
        return
    try:
        actor = c.from_user.id
        await authorize(actor)
    except ReplyError as exc:
        await c.answer(shorten(str(exc), 180), show_alert=True)
        return
    except SQLAlchemyError:
        LOG.exception("[autoresponder] Request-message access check failed")
        await c.answer(
            "Настройки временно недоступны. Попробуйте позже.", show_alert=True
        )
        return
    # Preview media or a busy SQL query can outlive a callback's lifetime.
    # Acknowledge once before starting that work; show later errors in the chat.
    await c.answer()
    try:
        parts = c.data.split(":")
        action = parts[1]
        if action == "save":
            draft = await state.get_data()
            if (
                len(parts) != 3
                or await state.get_state() != RequestMessageInput.confirm.state
                or not secrets.compare_digest(parts[2], draft.get("arq_token", ""))
            ):
                raise ReplyError("Предпросмотр устарел. Добавьте пост заново.")
            await run_db(
                REQUEST_STORE.save, actor, draft["arq_post"], draft["arq_revision"]
            )
            await state.clear()
            await home(c.message, actor, "✓ Пост сохранён")
            return
        await state.clear()
        if action == "help":
            await show(c.message, actor, "ⓘ <b>Правила поста по условию</b>\n\n"
                "Пост отправляется от подключённого рабочего аккаунта, которому написал человек.\n\n"
                "<b>Только заявка / заявка + картинка:</b> одна отправка на человека в канале от этого аккаунта.\n"
                "<b>Только картинка:</b> одна отправка на человека от этого аккаунта.\n\n"
                "Подходят фото и изображения, отправленные файлом.\n\n"
                "<b>В режимах с картинкой:</b> сначала должен быть полностью доставлен автоответ со ссылкой. "
                "Картинка подходит через 10 секунд и позже. Ранние картинки игнорируются; нужна новая картинка после этого срока.\n\n"
                "Если в этот диалог уже доставлена админская авторассылка, пост по картинке не отправляется.\n\n"
                "Смена условия отменяет ожидающие отправки. Новые настройки учитывают только новые события.\n\n"
                "Выключение также отменяет ожидающие посты. После включения прошлые события не запускаются заново. "
                "Уже выполняющийся запрос может завершиться.\n\n"
                "Человек должен написать за последние 24 часа и отсутствовать в чёрном списке. "
                "Исходящие сообщения окно не продлевают.\n\n"
                "При неподтверждённом результате Telegram автоматического повтора нет — чтобы не дублировать пост.",
                keyboard([[("← К посту по условию", "arq:home")]]))
        elif action == "conditions":
            config = await run_ui_db(REQUEST_STORE.snapshot, actor)
            rows = [
                [
                    (
                        ("☑ " if config["condition"] == mode else "☐ ") + label,
                        f"arq:mode:{config['revision']}:{mode}",
                    )
                ]
                for mode, label in MODES.items()
            ]
            rows += [[("← Назад", "arq:home")]]
            await show(
                c.message,
                actor,
                "☑ <b>Когда отправлять пост</b>\n\n"
                "• <b>Только заявка</b> — заявка по ссылке из автоответа.\n"
                "• <b>Заявка + картинка</b> — заявка по ссылке и подходящая картинка; порядок этих событий не важен.\n"
                "• <b>Только картинка</b> — подходящая картинка, без заявки.\n\n"
                "<b>Какая картинка подходит:</b> прислана через 10 секунд или позже после полностью доставленного автоответа со ссылкой. "
                "Раннюю картинку пропускаем: таймер не запустит по ней пост. Нужна новая картинка после этого срока.\n\n"
                "После доставленной админской авторассылки пост по картинке не отправляется.\n\n"
                "Подходят фото и изображения, отправленные файлом. Видео и стикеры не учитываются.\n\n"
                "Смена условия отменяет ожидающие отправки и начинает ждать новые события. "
                "Уже выполняющийся запрос может завершиться.",
                keyboard(rows),
            )
        elif action == "mode":
            if len(parts) != 4:
                raise ReplyError("Некорректная команда. Обновите раздел.")
            await run_db(REQUEST_STORE.set_condition, actor, parts[3], int(parts[2]))
            await home(c.message, actor, "✓ Условие сохранено")
        elif action == "edit":
            config = await run_ui_db(REQUEST_STORE.snapshot, actor)
            await state.set_state(RequestMessageInput.post)
            await state.update_data(arq_revision=config["revision"])
            await show(
                c.message,
                actor,
                "≡ <b>Пост по условию</b>\n\n"
                "Пришлите одним сообщением:\n• текст;\n• фото с подписью или без;\n• видео с подписью или без.\n\n"
                "Форматирование и URL-кнопки сохранятся. После предпросмотра нажмите «Сохранить». "
                "Новый пост будет использоваться для новых записей в очереди. "
                "Уже ожидающие записи сохранят прежний пост; выключение функции отменяет их.",
                keyboard([[("← Отмена", "arq:home")]]),
            )
        elif action == "preview":
            config = await run_ui_db(REQUEST_STORE.snapshot, actor)
            validate_post(config["content"])
            await send_post(c.bot, actor, config["content"])
            await home(c.message, actor)
        elif action in {"toggle", "apply"}:
            if len(parts) != 4 or parts[3] not in {"0", "1"}:
                raise ReplyError("Некорректная команда. Обновите раздел.")
            revision, enabled = int(parts[2]), parts[3] == "1"
            config = await run_ui_db(REQUEST_STORE.snapshot, actor)
            if revision != config["revision"]:
                raise ReplyError("Экран устарел. Обновите раздел.")
            if enabled and action == "toggle":
                validate_post(config["content"])
                await show(
                    c.message,
                    actor,
                    "▷ <b>Включить отправку поста?</b>\n\n"
                    f"Условие: <b>{MODES[config['condition']]}</b>\n\n"
                    "Сохранённый пост будет отправляться от рабочих аккаунтов всех трафферов "
                    "при выполнении выбранного условия. Учитываются новые события после включения.\n\n"
                    "Проверьте пост через предпросмотр. Управление доступно только владельцу.",
                    keyboard(
                        [
                            [("✓ Включить", f"arq:apply:{revision}:1")],
                            [
                                ("▤ Предпросмотр", "arq:preview"),
                                ("← Назад", "arq:home"),
                            ],
                        ]
                    ),
                )
            else:
                await run_db(REQUEST_STORE.set_enabled, actor, enabled, revision)
                await home(
                    c.message,
                    actor,
                    "✓ Отправка включена"
                    if enabled
                    else "Ⅱ Отправка выключена, ожидающие посты отменены. Уже выполняющийся запрос может завершиться.",
                )
        else:
            await home(c.message, actor)
    except (ReplyError, ValueError, KeyError) as exc:
        await c.message.answer(
            "ⓘ " + html.escape(shorten(str(exc), 500)),
            reply_markup=keyboard([[("↻ Открыть раздел", "arq:home")]]),
        )
    except SQLAlchemyError:
        LOG.exception("[autoresponder] Request-message settings unavailable")
        await c.message.answer(
            "Настройки временно недоступны. Попробуйте ещё раз.",
            reply_markup=keyboard([[("↻ Повторить", "arq:home")]]),
        )
    except (TelegramAPIError, OSError, asyncio.TimeoutError):
        LOG.exception("[autoresponder] Request-message panel failed")
        await c.message.answer(
            "Не удалось показать сообщение. Обновите раздел, чтобы проверить настройки.",
            reply_markup=keyboard([[("↻ Открыть раздел", "arq:home")]]),
        )


@router.message(
    StateFilter(RequestMessageInput.post, RequestMessageInput.confirm),
    Command("cancel"),
)
async def cancel(message: Message, state: FSMContext):
    if message.chat.type != "private":
        return
    try:
        await authorize(message.from_user.id)
        await state.clear()
        await home(message, message.from_user.id)
    except ReplyError as exc:
        await state.clear()
        await message.answer(str(exc))
    except SQLAlchemyError:
        LOG.exception("[autoresponder] Request-message editor unavailable")
        await message.answer("Настройки временно недоступны. Попробуйте позже.")


@router.message(StateFilter(RequestMessageInput.post, RequestMessageInput.confirm))
async def post(message: Message, state: FSMContext):
    if message.chat.type != "private":
        return
    try:
        actor = message.from_user.id
        await authorize(actor)
        piece = make_piece(message)
        content = [piece]
        validate_post(content)
        draft = await state.get_data()
        if "arq_revision" not in draft:
            raise ReplyError("Редактор устарел. Откройте его заново.")
        # Store a draft only after its exact preview was accepted by Telegram.
        await send_post(message.bot, actor, content)
        token = secrets.token_hex(6)
        await state.update_data(arq_post=content, arq_token=token)
        await state.set_state(RequestMessageInput.confirm)
        await message.answer(
            "▤ <b>Предпросмотр поста выше</b>\n\n"
            "Сохраните его или пришлите другое сообщение, чтобы заменить.",
            reply_markup=keyboard(
                [[("✓ Сохранить", "arq:save:" + token)], [("← Отмена", "arq:home")]]
            ),
        )
    except (ReplyError, ValueError) as exc:
        await message.answer(html.escape(str(exc)))
    except SQLAlchemyError:
        LOG.exception("[autoresponder] Request-message editor unavailable")
        await message.answer("Настройки временно недоступны. Попробуйте позже.")
    except (TelegramAPIError, OSError, asyncio.TimeoutError):
        LOG.exception("[autoresponder] Request-message preview failed")
        await message.answer(
            "Не удалось показать пост. Пришлите его ещё раз; настройки пока не изменены."
        )
