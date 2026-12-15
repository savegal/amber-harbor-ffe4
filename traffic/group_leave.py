"""Private feedback after a member voluntarily leaves the configured team group."""

from __future__ import annotations

import logging
import html
from datetime import datetime, timezone

from aiogram import F, Router
from aiogram.exceptions import TelegramAPIError, TelegramBadRequest, TelegramForbiddenError
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import CallbackQuery, ChatMemberUpdated, InlineKeyboardButton, InlineKeyboardMarkup, Message, Update
from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError

from config import CFG
from db import TeamGroupLeave, async_session
from group_guard import get_config
from hub_features import HUB_FEATURES

router = Router(name="team_group_leave")

REASONS: tuple[tuple[str, str], ...] = (
    ("not_interested", "Неинтересно"),
    ("not_relevant", "Неактуально"),
    ("too_difficult", "Сложно"),
    ("not_enough_time", "Нет времени"),
    ("other", "Другая причина"),
    ("skip", "Не хочу отвечать"),
)
_REASON_LABELS = dict(REASONS)
MAX_REASON_TEXT_LENGTH = 1000


class LeaveReasonInput(StatesGroup):
    text = State()


def _status(member: object) -> str:
    raw = getattr(member, "status", "")
    return str(getattr(raw, "value", raw)).split(".")[-1].lower()


def _was_member(member: object) -> bool:
    status = _status(member)
    if status in {"member", "administrator", "creator", "owner"}:
        return True
    return status == "restricted" and bool(getattr(member, "is_member", False))


def _is_voluntary_exit(updated: ChatMemberUpdated) -> bool:
    old = getattr(updated, "old_chat_member", None)
    new = getattr(updated, "new_chat_member", None)
    user = getattr(new, "user", None)
    actor = getattr(updated, "from_user", None)
    if not _was_member(old) or _status(new) != "left":
        return False
    if user is None or actor is None or getattr(user, "is_bot", False):
        return False
    # Admin removals and bans are not requests for departure feedback.
    return getattr(actor, "id", None) == getattr(user, "id", None)


def _reason_keyboard(leave_id: int) -> InlineKeyboardMarkup:
    rows = [
        [InlineKeyboardButton(text=f"○ {label}", callback_data=f"tgl:{leave_id}:{code}")]
        for code, label in REASONS
    ]
    return InlineKeyboardMarkup(inline_keyboard=rows)


async def _record_exit(
    group_id: int, user_tg_id: int, update_id: int | None, left_at: datetime
) -> int | None:
    try:
        async with async_session() as s:
            if update_id is not None:
                existing = await s.scalar(
                    select(TeamGroupLeave.id).where(
                        TeamGroupLeave.left_update_id == update_id
                    )
                )
            else:
                existing = await s.scalar(
                    select(TeamGroupLeave.id).where(
                        TeamGroupLeave.group_id == group_id,
                        TeamGroupLeave.user_tg_id == user_tg_id,
                        TeamGroupLeave.left_at == left_at,
                    )
                )
            if existing is not None:
                return None
            row = TeamGroupLeave(
                group_id=group_id,
                user_tg_id=user_tg_id,
                left_update_id=update_id,
                left_at=left_at,
                notification_status="pending",
            )
            s.add(row)
            await s.flush()
            return int(row.id)
    except IntegrityError:
        # Another copy of this Telegram update won the unique-key race.
        return None


async def _set_delivery_status(leave_id: int, status: str) -> None:
    try:
        async with async_session() as s:
            await s.execute(
                update(TeamGroupLeave)
                .where(TeamGroupLeave.id == leave_id)
                .values(notification_status=status)
            )
    except Exception:
        logging.exception("Could not record team group departure delivery status")


async def handle_leave_event(
    updated: ChatMemberUpdated, event_update: Update | None = None, *, bot=None
) -> bool:
    """Return True for any configured-group event so channel statistics skip it."""
    try:
        chat_type = getattr(getattr(updated, "chat", None), "type", None)
        chat_type = str(getattr(chat_type, "value", chat_type or "")).lower()
        if chat_type == "channel":
            return False
        group_id = int(updated.chat.id)
        config = get_config()
        if not config or int(config["chat_id"]) != group_id:
            return False
        if not config["enabled"]:
            return True
    except Exception:
        logging.exception("Could not check team group for departure event")
        raise
    if not _is_voluntary_exit(updated):
        return True
    try:
        user_tg_id = int(updated.new_chat_member.user.id)
        left_at = getattr(updated, "date", None) or datetime.now(timezone.utc)
        if left_at.tzinfo is None:
            left_at = left_at.replace(tzinfo=timezone.utc)
        update_id = getattr(event_update, "update_id", None)
        leave_id = await _record_exit(
            group_id, user_tg_id,
            int(update_id) if update_id is not None else None,
            left_at,
        )
        if leave_id is None:
            return True
    except Exception:
        logging.exception("Could not record team group departure")
        raise

    sender = bot or getattr(updated, "bot", None)
    if sender is None:
        logging.error("No bot available to send team group departure feedback")
        await _set_delivery_status(leave_id, "failed")
        return True
    try:
        await sender.send_message(
            user_tg_id,
            "Вы вышли из группы команды.\n\n"
            "Если удобно, подскажите причину — ваш ответ поможет нам сделать команду лучше. "
            "Отвечать необязательно.",
            reply_markup=_reason_keyboard(leave_id),
            parse_mode=None,
        )
    except (TelegramForbiddenError, TelegramBadRequest):
        # A user who never started the bot, or blocked it, cannot receive a DM.
        await _set_delivery_status(leave_id, "unavailable")
    except TelegramAPIError:
        logging.exception("Could not send team group departure feedback")
        await _set_delivery_status(leave_id, "failed")
    except Exception:
        logging.exception("Unexpected error sending team group departure feedback")
        await _set_delivery_status(leave_id, "failed")
    else:
        await _set_delivery_status(leave_id, "sent")
    return True


async def _notify_reason(bot, user, group_id: int, reason: str, reason_text: str | None = None) -> None:
    username = str(getattr(user, "username", "") or "")
    name = str(getattr(user, "full_name", "") or "без имени")
    notice = (
        "◎ <b>Причина выхода из команды</b>\n\n"
        f"Участник: {html.escape(name)}\n"
        f"Username: {html.escape('@' + username if username else 'нет')}\n"
        f"ID: <code>{int(user.id)}</code>\n"
        f"Группа: <code>{group_id}</code>\n"
        f"Причина: <b>{html.escape(_REASON_LABELS[reason])}</b>"
    )
    if reason == "other":
        notice += "\n\nПояснение:\n" + html.escape(reason_text or "Не указано")
    for admin_id in sorted({int(value) for value in CFG.ADMIN_IDS}):
        try:
            await bot.send_message(
                admin_id, notice, parse_mode="HTML",
                reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                    [InlineKeyboardButton(text="◎ Открыть чат", url=f"tg://user?id={int(user.id)}")],
                    [InlineKeyboardButton(text="◎ Группа", callback_data="tg:menu")],
                ]),
            )
        except Exception:
            logging.exception("Could not notify admin %s about departure reason", admin_id)


async def _edit_feedback(callback: CallbackQuery, text: str, markup=None) -> None:
    if not callback.message:
        return
    try:
        await callback.message.edit_text(text, parse_mode=None, reply_markup=markup)
    except TelegramAPIError as exc:
        if isinstance(exc, TelegramBadRequest) and "message is not modified" in str(exc).lower():
            return
        try:
            await callback.message.answer(text, parse_mode=None, reply_markup=markup)
        except TelegramAPIError:
            logging.warning("Could not show team group departure feedback", exc_info=True)


async def _clear_matching_input(state: FSMContext | None, leave_id: int) -> None:
    if (state is not None and await state.get_state() == LeaveReasonInput.text.state
            and (await state.get_data()).get("team_group_leave_id") == leave_id):
        await state.clear()


async def _save_other_text(leave_id: int, user_id: int, text: str) -> int | None:
    """One explanation per owned departure, including concurrent retries."""
    async with async_session() as s:
        result = await s.execute(update(TeamGroupLeave).where(
            TeamGroupLeave.id == leave_id,
            TeamGroupLeave.user_tg_id == user_id,
            TeamGroupLeave.reason == "other",
            TeamGroupLeave.reason_text.is_(None),
        ).values(reason_text=text))
        if not result.rowcount:
            return None
        row = await s.get(TeamGroupLeave, leave_id)
        return int(row.group_id)


@router.callback_query(F.data.startswith("tgl:"))
async def choose_leave_reason(callback: CallbackQuery, state: FSMContext | None = None) -> None:
    data = str(callback.data or "").split(":")
    if (len(data) != 3 or not data[1].isdigit()
            or data[2] not in {*_REASON_LABELS, "skip_text"}):
        await callback.answer("Кнопка недействительна.", show_alert=True)
        return
    leave_id, reason = int(data[1]), data[2]
    if reason == "skip_text":
        try:
            group_id = await _save_other_text(leave_id, int(callback.from_user.id), "")
        except Exception:
            logging.exception("Could not skip team group departure explanation")
            await callback.answer("Не удалось сохранить ответ. Попробуйте ещё раз.", show_alert=True)
            return
        if group_id is None:
            await _clear_matching_input(state, leave_id)
            await callback.answer("Ответ уже сохранён или недоступен.")
            return
        await _clear_matching_input(state, leave_id)
        await callback.answer("Причина сохранена.")
        await _edit_feedback(callback, "Причина «Другая причина» сохранена без пояснения. Спасибо за ответ.")
        await _notify_reason(callback.bot, callback.from_user, group_id, "other", "")
        return
    if reason == "other" and state is None:
        await callback.answer("Не удалось открыть ввод ответа. Попробуйте ещё раз.", show_alert=True)
        return
    group_id = None
    try:
        async with async_session() as s:
            result = await s.execute(
                update(TeamGroupLeave)
                .where(
                    TeamGroupLeave.id == leave_id,
                    TeamGroupLeave.user_tg_id == int(callback.from_user.id),
                    TeamGroupLeave.reason.is_(None),
                )
                .values(reason=reason, answered_at=datetime.now(timezone.utc))
            )
            accepted = bool(result.rowcount)
            row = await s.get(TeamGroupLeave, leave_id)
            if row is None or int(row.user_tg_id) != int(callback.from_user.id):
                await callback.answer("Ответ недоступен.", show_alert=True)
                return
            group_id = int(row.group_id)
            awaiting_text = row.reason == "other" and row.reason_text is None
    except Exception:
        logging.exception("Could not save team group departure reason")
        await callback.answer("Не удалось сохранить ответ. Попробуйте ещё раз.", show_alert=True)
        return
    if reason == "other" and awaiting_text:
        await state.clear()
        await state.set_state(LeaveReasonInput.text)
        await state.update_data(team_group_leave_id=leave_id)
        await callback.answer("Напишите свою причину.")
        await _edit_feedback(callback,
            "Вы выбрали: Другая причина.\n\n"
            "Напишите следующим сообщением, почему вы вышли из группы команды. "
            f"Можно до {MAX_REASON_TEXT_LENGTH} символов.\n\n"
            "Если не хотите пояснять, нажмите «Пропустить пояснение».",
            InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="✎ Написать причину", callback_data=f"tgl:{leave_id}:other")],
                [InlineKeyboardButton(text="» Пропустить пояснение", callback_data=f"tgl:{leave_id}:skip_text")],
            ]))
        return
    if not accepted:
        await callback.answer("Ваш ответ уже сохранён.")
        return
    text = ("Ответ не требуется. Спасибо, что были с нами."
            if reason == "skip" else f"Спасибо за ответ. Вы выбрали: {_REASON_LABELS[reason]}.")
    if reason == "too_difficult":
        contact_label = "тимлиду" if HUB_FEATURES.teamleads else "администратору"
        text += (
            f"\n\nОбратитесь к {contact_label} команды — он поможет разобраться и научиться лить больше. "
            "В его интересах помочь вам получать больше заявок."
        )
    await callback.answer("Готово." if reason == "skip" else "Спасибо за ответ.")
    await _edit_feedback(callback, text)
    if reason != "skip" and group_id is not None:
        await _notify_reason(callback.bot, callback.from_user, group_id, reason)


@router.message(LeaveReasonInput.text, F.chat.type == "private")
async def enter_leave_reason(message: Message, state: FSMContext) -> None:
    if not message.from_user:
        return
    leave_id = (await state.get_data()).get("team_group_leave_id")
    if not isinstance(leave_id, int):
        await state.clear()
        await message.answer("Опрос недоступен. Нажмите «Другая причина» в сообщении о выходе.")
        return
    text = str(message.text or "").strip()
    if not text:
        await message.answer("Напишите причину текстом или нажмите «Пропустить пояснение».")
        return
    skip = text.casefold() in {"отмена", "пропустить", "/cancel"}
    if not skip and text.startswith("/"):
        await message.answer("Напишите причину текстом. Для отмены отправьте /cancel.")
        return
    if not skip and len(text) > MAX_REASON_TEXT_LENGTH:
        await message.answer(f"Ответ слишком длинный. Можно до {MAX_REASON_TEXT_LENGTH} символов.")
        return
    try:
        group_id = await _save_other_text(leave_id, int(message.from_user.id), "" if skip else text)
    except Exception:
        logging.exception("Could not save team group departure explanation")
        await message.answer("Не удалось сохранить ответ. Отправьте его ещё раз.")
        return
    await _clear_matching_input(state, leave_id)
    if group_id is None:
        await message.answer("Ответ уже сохранён или недоступен.")
        return
    try:
        await message.answer("Спасибо за ответ. Причина выхода сохранена."
                             if not skip else "Причина сохранена без пояснения.", parse_mode=None)
    except TelegramAPIError:
        logging.warning("Could not confirm team group departure explanation", exc_info=True)
    await _notify_reason(message.bot, message.from_user, group_id, "other", "" if skip else text)
