from __future__ import annotations

from aiogram.types import (
    InputMediaAudio,
    InputMediaDocument,
    InputMediaPhoto,
    InputMediaVideo,
    Message,
)
from utils import dump_telegram_json

MEDIA_MODELS = {
    "photo": InputMediaPhoto,
    "video": InputMediaVideo,
    "audio": InputMediaAudio,
    "document": InputMediaDocument,
}
TYPE_LABELS = {
    "message": "Текст",
    "photo": "Фото",
    "video": "Видео",
    "animation": "GIF",
    "audio": "Аудио",
    "document": "Файл",
    "voice": "Голосовое",
    "video_note": "Кружок",
    "sticker": "Стикер",
    "contact": "Контакт",
    "location": "Геопозиция",
    "venue": "Место",
}


def make_piece(message: Message) -> dict:
    """Only save fields that we can faithfully reproduce with business send methods."""
    if (
        message.has_protected_content
        or message.paid_media
        or message.model_extra.get("rich_message")
    ):
        raise ValueError("Защищённые, платные и rich-сообщения пока не поддерживаются.")
    data = dump_telegram_json(message, by_alias=False)
    kind = ""
    kwargs = {}
    if message.text is not None:
        kind = "message"
        kwargs = {"text": message.text, "entities": data.get("entities", [])}
        if message.link_preview_options:
            kwargs["link_preview_options"] = data["link_preview_options"]
    elif message.photo:
        kind, kwargs = "photo", {"photo": message.photo[-1].file_id}
    else:
        # Animation can also have a document field. Pick its original type first.
        for candidate in (
            "animation",
            "video",
            "audio",
            "voice",
            "video_note",
            "sticker",
            "document",
        ):
            media = getattr(message, candidate, None)
            if media:
                kind, kwargs = candidate, {candidate: media.file_id}
                break
        if not kind:
            if message.venue:
                kind = "venue"
                kwargs = {
                    key: value
                    for key, value in data["venue"].items()
                    if key != "location"
                }
                kwargs.update(
                    latitude=message.venue.location.latitude,
                    longitude=message.venue.location.longitude,
                )
            elif message.location:
                kind = "location"
                kwargs = {
                    "latitude": message.location.latitude,
                    "longitude": message.location.longitude,
                }
            elif message.contact:
                kind = "contact"
                kwargs = {
                    key: value
                    for key, value in data["contact"].items()
                    if key != "user_id"
                }
    if not kind:
        raise ValueError(
            "Этот тип сообщения нельзя отправить через автоматизацию. Пришлите текст, медиа, кружок или голосовое."
        )
    if kind in {"photo", "video", "animation", "audio", "voice", "document"}:
        kwargs.update(
            caption=message.caption, caption_entities=data.get("caption_entities", [])
        )
    if kind in {"photo", "video", "animation"}:
        kwargs.update(has_spoiler=bool(message.has_media_spoiler))
        if message.show_caption_above_media is not None:
            kwargs["show_caption_above_media"] = message.show_caption_above_media
    if message.reply_markup:
        # Callback buttons belong to the source bot and cannot be reproduced.
        buttons = data["reply_markup"].get("inline_keyboard", [])
        if any(not button.get("url") for row in buttons for button in row):
            raise ValueError(
                "В посте есть кнопки другого бота. Пришлите пост без них или только с URL-кнопками."
            )
        kwargs["reply_markup"] = data["reply_markup"]
    return {
        "kind": kind,
        "kwargs": kwargs,
        "message_id": message.message_id,
        "group": message.media_group_id,
    }


def build_request(pieces: list[dict]) -> tuple[str, dict]:
    if not pieces:
        raise ValueError("Пост ещё не добавлен.")
    if len(pieces) == 1:
        return "send_" + pieces[0]["kind"], dict(pieces[0]["kwargs"])
    if not 2 <= len(pieces) <= 10 or not pieces[0].get("group"):
        raise ValueError("Пост должен быть одним сообщением или альбомом до 10 файлов.")
    kinds = {p["kind"] for p in pieces}
    if not (kinds <= {"photo", "video"} or kinds == {"audio"} or kinds == {"document"}):
        raise ValueError("Этот состав альбома не поддерживается Telegram.")
    media = []
    for piece in pieces:
        if piece.get("group") != pieces[0]["group"]:
            raise ValueError("У альбома разные идентификаторы.")
        kind, kwargs = piece["kind"], dict(piece["kwargs"])
        if kwargs.pop("reply_markup", None):
            raise ValueError("Кнопки в альбомах не поддерживаются Telegram.")
        kwargs["media"] = kwargs.pop(kind)
        media.append(MEDIA_MODELS[kind](**kwargs, parse_mode=None))
    return "send_media_group", {"media": media}


def request_kwargs(method: str, kwargs: dict) -> dict:
    # Override the bot's global HTML default: original Telegram entities are exact.
    if method in {
        "send_message",
        "send_photo",
        "send_video",
        "send_animation",
        "send_audio",
        "send_voice",
        "send_document",
    }:
        return {**kwargs, "parse_mode": None}
    return kwargs
