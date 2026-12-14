"""Backward compatible photo/GIF references for saved interface attachments.

Existing photo IDs remain unchanged. Animation IDs carry a type marker so all
copies, drafts and greeting snapshots retain their Telegram media type without
changing the database schema. Strip the marker before every Telegram request.
"""

from __future__ import annotations

from aiogram.types import InputMediaAnimation, InputMediaPhoto

ANIMATION_PREFIX = "tg-animation:"


def upload_reference(message) -> str | None:
    animation = getattr(message, "animation", None)
    if animation and (file_id := str(animation.file_id or "").strip()):
        return ANIMATION_PREFIX + file_id
    photos = getattr(message, "photo", None)
    if photos:
        return str(photos[-1].file_id or "").strip() or None
    return None


def split_reference(reference: str) -> tuple[str, str]:
    value = str(reference or "").strip()
    if value.startswith(ANIMATION_PREFIX):
        file_id = value[len(ANIMATION_PREFIX) :]
        if not file_id:
            raise ValueError("Empty Telegram animation file_id")
        return "animation", file_id
    return "photo", value


def has_visual(message) -> bool:
    return bool(getattr(message, "photo", None) or getattr(message, "animation", None))


def input_media(reference: str, *, caption: str, parse_mode=None):
    kind, file_id = split_reference(reference)
    media_type = InputMediaAnimation if kind == "animation" else InputMediaPhoto
    return media_type(media=file_id, caption=caption, parse_mode=parse_mode)


async def send_visual(bot, chat_id, reference: str, *, caption: str, **kwargs):
    kind, file_id = split_reference(reference)
    return await getattr(bot, "send_" + kind)(
        chat_id=chat_id, caption=caption, **{kind: file_id}, **kwargs
    )
