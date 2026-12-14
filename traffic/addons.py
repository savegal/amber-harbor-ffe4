"""Shared Telegram message helpers.

This module contains only the shared Telegram message editing helper.
"""

from aiogram.exceptions import TelegramBadRequest
from utils import fit_telegram_text


async def safe_edit(
    bot,
    chat_id: int,
    message_id: int,
    text: str,
    reply_markup=None,
    parse_mode: str = "Markdown",
    **kwargs,
):
    """Edit a message while treating harmless Telegram edit errors as no-ops."""
    safe_text = fit_telegram_text(text)
    try:
        await bot.edit_message_text(
            safe_text,
            chat_id=chat_id,
            message_id=message_id,
            reply_markup=reply_markup,
            parse_mode=parse_mode,
            disable_web_page_preview=kwargs.get("disable_web_page_preview", True),
        )
        return True
    except TelegramBadRequest as exc:
        message = str(exc).lower()
        if "can't parse entities" in message and parse_mode:
            try:
                await bot.edit_message_text(
                    safe_text,
                    chat_id=chat_id,
                    message_id=message_id,
                    reply_markup=reply_markup,
                    parse_mode=None,
                    disable_web_page_preview=kwargs.get("disable_web_page_preview", True),
                )
                return True
            except TelegramBadRequest as fallback_exc:
                message = str(fallback_exc).lower()
        if "message is not modified" in message:
            return False
        if "message to edit not found" in message or "chat not found" in message:
            return False
        raise
