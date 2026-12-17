"""Backward compatible photo/video/GIF references for saved interface attachments.

Existing photo IDs remain unchanged. Video and animation IDs carry a type marker
so all copies, drafts and greeting snapshots retain their Telegram media type
without changing the database schema. Strip the marker before every Telegram
request.
"""

from __future__ import annotations

from io import BytesIO
import logging

from aiogram.exceptions import TelegramAPIError
from aiogram.types import (
    BufferedInputFile,
    InputMediaAnimation,
    InputMediaPhoto,
    InputMediaVideo,
)

ANIMATION_PREFIX = "tg-animation:"
VIDEO_PREFIX = "tg-video:"
MAX_VISUAL_BYTES = 20 * 1024 * 1024
LOG = logging.getLogger(__name__)


def upload_reference(message) -> str | None:
    animation = getattr(message, "animation", None)
    if animation and (file_id := str(getattr(animation, "file_id", None) or "").strip()):
        return ANIMATION_PREFIX + file_id
    video = getattr(message, "video", None)
    if video and (file_id := str(getattr(video, "file_id", None) or "").strip()):
        return VIDEO_PREFIX + file_id
    photos = getattr(message, "photo", None)
    if photos:
        return str(getattr(photos[-1], "file_id", None) or "").strip() or None
    return None


def split_reference(reference: str) -> tuple[str, str]:
    value = str(reference or "").strip()
    if value.startswith(ANIMATION_PREFIX):
        file_id = value[len(ANIMATION_PREFIX) :]
        if not file_id:
            raise ValueError("Empty Telegram animation file_id")
        return "animation", file_id
    if value.startswith(VIDEO_PREFIX):
        file_id = value[len(VIDEO_PREFIX) :]
        if not file_id:
            raise ValueError("Empty Telegram video file_id")
        return "video", file_id
    return "photo", value


def visual_label(reference: str) -> str:
    kind, _ = split_reference(reference)
    return {"animation": "GIF", "video": "Видео", "photo": "Фото"}.get(kind, "Фото")


def has_visual(message) -> bool:
    return bool(
        getattr(message, "photo", None)
        or getattr(message, "animation", None)
        or getattr(message, "video", None)
    )


def input_media(reference: str, *, caption: str, parse_mode=None):
    kind, file_id = split_reference(reference)
    media_type = {
        "animation": InputMediaAnimation,
        "video": InputMediaVideo,
    }.get(kind, InputMediaPhoto)
    return media_type(media=file_id, caption=caption, parse_mode=parse_mode)


async def send_visual(bot, chat_id, reference: str, *, caption: str, **kwargs):
    kind, file_id = split_reference(reference)
    return await getattr(bot, "send_" + kind)(
        chat_id=chat_id, caption=caption, **{kind: file_id}, **kwargs
    )


def _classify_document(document) -> tuple[str, str] | None:
    filename = str(getattr(document, "file_name", None) or "").lower()
    mime = str(getattr(document, "mime_type", None) or "").lower()
    if filename.endswith(".gif") or mime == "image/gif":
        return "animation", "cover.gif"
    if filename.endswith(".mp4") or mime == "video/mp4":
        return "video", "cover.mp4"
    if filename.endswith((".jpg", ".jpeg")) or mime == "image/jpeg":
        return "photo", "cover.jpg"
    if filename.endswith(".png") or mime == "image/png":
        return "photo", "cover.png"
    if filename.endswith(".webp") or mime == "image/webp":
        return "photo", "cover.webp"
    return None


def _normalize_document_bytes(kind: str, upload_name: str, content: bytes) -> tuple[bytes, str] | None:
    if not content or len(content) > MAX_VISUAL_BYTES:
        return None
    if kind == "animation":
        return (content, upload_name) if content.startswith((b"GIF87a", b"GIF89a")) else None
    if kind == "video":
        return (content, upload_name) if len(content) >= 12 and content[4:8] == b"ftyp" else None
    is_jpeg = content.startswith(b"\xff\xd8\xff")
    is_png = content.startswith(b"\x89PNG\r\n\x1a\n")
    is_webp = len(content) >= 12 and content[:4] == b"RIFF" and content[8:12] == b"WEBP"
    if not (is_jpeg or is_png or is_webp):
        return None
    try:
        from PIL import Image, ImageOps
    except ImportError:
        return (content, upload_name)
    try:
        with Image.open(BytesIO(content), formats=("JPEG", "PNG", "WEBP")) as source:
            if source.width * source.height > 36_000_000 or max(source.size) > 20 * min(source.size):
                return None
            photo = ImageOps.exif_transpose(source)
            photo.thumbnail((2560, 2560), Image.Resampling.LANCZOS)
            rgba = photo.convert("RGBA")
            background = Image.new("RGB", rgba.size, "#20262f")
            background.paste(rgba, mask=rgba.getchannel("A"))
            with BytesIO() as output:
                background.save(output, format="JPEG", quality=88)
                return output.getvalue(), "cover.jpg"
    except Exception:
        return None


async def resolve_upload_reference(bot, message) -> str | None:
    """Resolve photo/video/GIF from native media or an image/MP4/GIF document."""
    direct = upload_reference(message)
    if direct:
        return direct
    doc = getattr(message, "document", None)
    if doc is None:
        return None
    classified = _classify_document(doc)
    if classified is None:
        return None
    kind, upload_name = classified
    doc_file_id = str(getattr(doc, "file_id", None) or "").strip()
    doc_size = int(getattr(doc, "file_size", None) or 0)
    chat_id = getattr(getattr(message, "chat", None), "id", None)
    if not doc_file_id or doc_size > MAX_VISUAL_BYTES or bot is None or chat_id is None:
        return None
    try:
        tg_file = await bot.get_file(doc_file_id)
        if int(getattr(tg_file, "file_size", None) or 0) > MAX_VISUAL_BYTES:
            return None
        file_path = str(getattr(tg_file, "file_path", None) or "").strip()
        if not file_path:
            return None
        buffer = BytesIO()
        await bot.download_file(file_path, destination=buffer)
        normalized = _normalize_document_bytes(kind, upload_name, buffer.getvalue())
        if normalized is None:
            return None
        content, final_name = normalized
        send_kwargs = {"supports_streaming": True} if kind == "video" else {}
        sent = await getattr(bot, "send_" + kind)(
            chat_id=chat_id,
            **{kind: BufferedInputFile(content, filename=final_name)},
            disable_notification=True,
            **send_kwargs,
        )
        try:
            return upload_reference(sent)
        finally:
            sent_id = getattr(sent, "message_id", None)
            if sent_id is not None:
                try:
                    await bot.delete_message(chat_id=chat_id, message_id=sent_id)
                except Exception:
                    pass
    except (TelegramAPIError, OSError, ValueError):
        LOG.warning("Could not import uploaded document as %s", kind, exc_info=True)
        return None
