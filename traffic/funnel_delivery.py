"""Deliver reusable funnel media, durable viewer outbox messages and confirmed broadcasts."""

import asyncio
from datetime import timedelta
from io import BytesIO
import logging
from pathlib import PurePath
import re
from uuid import uuid4

from aiogram.exceptions import (
    TelegramBadRequest, TelegramForbiddenError, TelegramNetworkError, TelegramNotFound, TelegramRetryAfter, TelegramServerError,
)
from aiogram.types import BufferedInputFile, InlineKeyboardButton, InlineKeyboardMarkup
from sqlalchemy import exists, func, select, update

from db import Worker, WorkerOfferLink, begin_sqlite_immediate, session
from funnel_models import bot_funnel
from funnel_models import (
    FunnelBot, FunnelBroadcast, FunnelBroadcastDelivery, FunnelExposure, FunnelMedia, FunnelOutbox, FunnelViewer,
)
from funnel_service import available, destination, route, utcnow, viewer_route
from platform_access import DESTINATION, policy
from funnel_metrics import reachable, record_buttons
from traffic_link_policy import funnel_permission, clean_text, is_allowed, funnel_known as known_urls
from transition_posts import utf16_length


LOG = logging.getLogger("funnels")
MEDIA = {"photo": ".jpg", "animation": ".gif", "video": ".mp4", "audio": ".mp3", "document": ""}
MAX_MEDIA = 10 * 1024 * 1024
MAX_PHRASES_BYTES = 256 * 1024
MAX_CAPTION_UTF16 = 1024
MAX_MESSAGE_UTF16 = 4096
CLAIMED_TTL = timedelta(minutes=5)
_BOLD_RE = re.compile(r"\*\*([^*\n]+)\*\*")
_UNREACHABLE_RECIPIENT_MARKERS = (
    "chat not found",
    "user is deactivated",
    "peer_id_invalid",
    "bot was blocked",
    "user is blocked",
    "bot can't initiate conversation",
    "chat_write_forbidden",
    "have no rights to send a message",
)
_TRANSIENT_ERRORS = (TimeoutError, TelegramNetworkError, TelegramServerError)


def _error_text(exc: BaseException) -> str:
    return str(exc).lower()


def _is_unreachable_recipient(exc: BaseException) -> bool:
    if isinstance(exc, TelegramForbiddenError):
        return True
    message = _error_text(exc)
    return any(marker in message for marker in _UNREACHABLE_RECIPIENT_MARKERS)


def _is_caption_too_long(exc: BaseException) -> bool:
    message = _error_text(exc)
    return "caption" in message and "long" in message


def _fits_html(text: str, limit: int, display_fn) -> bool:
    return utf16_length(text) <= limit and utf16_length(display_fn(text)) <= limit


def fits_message(text: str) -> bool:
    from funnel_dialog import display_text

    return _fits_html(text, MAX_MESSAGE_UTF16, display_text)


def _split_line_safely(line: str, limit: int, display_fn) -> list[str]:
    if not line or _fits_html(line, limit, display_fn):
        return [line] if line else []
    segments: list[tuple[bool, str]] = []
    pos = 0
    for match in _BOLD_RE.finditer(line):
        if match.start() > pos:
            segments.append((False, line[pos:match.start()]))
        segments.append((True, match.group(1)))
        pos = match.end()
    if pos < len(line):
        segments.append((False, line[pos:]))

    chunks: list[str] = []
    current = ""
    current_bold = False

    def flush() -> None:
        nonlocal current, current_bold
        trimmed = current.strip()
        if trimmed:
            chunks.append(trimmed)
        current = ""
        current_bold = False

    def append_piece(piece: str, *, is_bold: bool) -> None:
        nonlocal current, current_bold
        wrapped = f"**{piece.strip()}**" if (is_bold and piece.strip()) else piece
        if is_bold and current_bold and current.endswith("**") and piece:
            merged = current[:-2] + piece + "**"
            if _fits_html(merged, limit, display_fn):
                current = merged
                return
        if _fits_html(current + wrapped, limit, display_fn):
            current += wrapped
            current_bold = is_bold and bool(wrapped.strip())
            return
        flush()
        if _fits_html(wrapped, limit, display_fn):
            current = wrapped.lstrip()
            current_bold = is_bold and bool(current)
            return
        # Single indivisible token exceeds limit (e.g., unbroken string without spaces): split by codepoints.
        part = ""
        for ch in piece:
            probe = f"**{part + ch}**" if is_bold else (part + ch)
            if part and not _fits_html(probe, limit, display_fn):
                chunks.append((f"**{part.strip()}**" if is_bold else part).strip())
                part = "" if ch.isspace() else ch
            else:
                part += ch
        if part.strip():
            current = f"**{part.strip()}**" if is_bold else part.strip()
            current_bold = is_bold

    for is_bold, seg_text in segments:
        tokens = re.findall(r"\S+|\s+", seg_text)
        for token in tokens:
            if token.isspace() and not current:
                continue
            append_piece(token, is_bold=is_bold)
    flush()
    return chunks or [line]


def split_text_chunks(raw_text: str, *, max_utf16: int = MAX_MESSAGE_UTF16) -> list[str]:
    from funnel_dialog import display_text

    text = str(raw_text or "")
    if not text.strip():
        return []
    if _fits_html(text, max_utf16, display_text):
        return [text]

    chunks: list[str] = []
    current = ""
    for paragraph in text.split("\n\n"):
        if not paragraph.strip():
            continue
        candidate = f"{current}\n\n{paragraph}" if current else paragraph
        if _fits_html(candidate, max_utf16, display_text):
            current = candidate
            continue
        if current:
            chunks.append(current)
            current = ""
        if _fits_html(paragraph, max_utf16, display_text):
            current = paragraph
            continue
        for line in paragraph.split("\n"):
            if not line.strip():
                continue
            line_candidate = f"{current}\n{line}" if current else line
            if _fits_html(line_candidate, max_utf16, display_text):
                current = line_candidate
                continue
            if current:
                chunks.append(current)
                current = ""
            if _fits_html(line, max_utf16, display_text):
                current = line
            else:
                parts = _split_line_safely(line, max_utf16, display_text)
                chunks.extend(parts[:-1])
                current = parts[-1] if parts else ""
    if current:
        chunks.append(current)
    return chunks


def serialize_markup(markup: InlineKeyboardMarkup | None) -> dict | None:
    if markup is None:
        return None
    rows = []
    for row in markup.inline_keyboard:
        serialized_row = []
        for button in row:
            item = {"text": button.text}
            if button.url:
                item["url"] = button.url
            elif button.callback_data is not None:
                item["callback_data"] = button.callback_data
            if getattr(button, "style", None):
                item["style"] = button.style
            serialized_row.append(item)
        if serialized_row:
            rows.append(serialized_row)
    return {"inline_keyboard": rows} if rows else None


def deserialize_markup(data: dict | None) -> InlineKeyboardMarkup | None:
    if not data or not data.get("inline_keyboard"):
        return None
    rows = [
        [InlineKeyboardButton(**button) for button in row]
        for row in data["inline_keyboard"]
        if row
    ]
    return InlineKeyboardMarkup(inline_keyboard=rows) if rows else None


class _PhraseBuffer(BytesIO):
    def write(self, data):
        if self.tell() + len(data) > MAX_PHRASES_BYTES:
            raise ValueError("Пришлите TXT размером до 256 КБ.")
        return super().write(data)


async def download_phrases(bot, document):
    if not (document.file_name or "").lower().endswith(".txt"):
        raise ValueError("Пришлите файл с расширением .txt в кодировке UTF-8.")
    if (document.file_size or 0) > MAX_PHRASES_BYTES:
        raise ValueError("Пришлите TXT размером до 256 КБ.")
    try:
        with _PhraseBuffer() as stream:
            await bot.download(document.file_id, destination=stream)
            value = stream.getvalue().decode("utf-8-sig").strip()
    except UnicodeDecodeError as exc:
        raise ValueError("Не удалось прочитать TXT. Сохраните файл в UTF-8 и отправьте заново.") from exc
    except (TelegramBadRequest, TelegramNotFound, *_TRANSIENT_ERRORS) as exc:
        raise ValueError("Не удалось скачать TXT. Список не изменён. Повторите отправку.") from exc
    if not value or value == "-" or "\x00" in value:
        raise ValueError("Пришлите непустой TXT в UTF-8, по одной фразе на строку.")
    return value


async def download_attachment(bot, message):
    for kind, extension in MEDIA.items():
        upload = getattr(message, kind, None)
        if not upload:
            continue
        if kind == "photo":
            upload = upload[-1]
        if (upload.file_size or 0) > MAX_MEDIA:
            raise ValueError("Пришлите файл до 10 МБ.")
        stream = BytesIO()
        await bot.download(upload.file_id, destination=stream)
        data = stream.getvalue()
        if not data or len(data) > MAX_MEDIA:
            raise ValueError("Пришлите файл до 10 МБ.")
        name = PurePath(getattr(upload, "file_name", None) or ("funnel" + extension)).name[:160]
        return dict(id=uuid4().hex, kind=kind, filename=name, content=data, file_id=upload.file_id)
    raise ValueError("Пришлите фото, GIF, видео, аудио, файл или «-».")


def _attachment(asset_id, bot_id):
    with session() as s:
        asset = s.get(FunnelMedia, asset_id)
        identity = s.get(FunnelBot, bot_id)
        if not asset or not identity or identity.worker_id != asset.worker_id:
            return None
        file_id = asset.file_id if asset.file_bot_id == bot_id else None
        return asset.kind, file_id, asset.filename


def _attachment_content(asset_id):
    with session() as s:
        asset = s.get(FunnelMedia, asset_id)
        return asset.content if asset else None


def _cache_attachment(asset_id, bot_id, file_id):
    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        asset = s.get(FunnelMedia, asset_id)
        if asset:
            asset.file_bot_id, asset.file_id = bot_id, file_id


async def send_payload(bot, chat_id, screen, *, media_sent: bool = False):
    from funnel_dialog import display_text

    raw_text = str(screen.text or "")
    has_text = bool(raw_text.strip())
    html_full = display_text(raw_text) if has_text else ""
    already_sent_media = media_sent
    if screen.media_id and not already_sent_media:
        bot_id = getattr(bot, "id", None)
        attachment = await asyncio.to_thread(_attachment, screen.media_id, bot_id) if bot_id is not None else None
        if attachment:
            kind, cached, filename = attachment
            use_caption = (not has_text) or _fits_html(raw_text, MAX_CAPTION_UTF16, display_text)
            send = getattr(bot, f"send_{kind}", None)
            if send is not None:
                async def _attempt_send(file_value, *, with_caption: bool):
                    args = {"chat_id": chat_id}
                    if with_caption:
                        if has_text:
                            args.update(caption=html_full, parse_mode="HTML")
                        if screen.markup is not None:
                            args["reply_markup"] = screen.markup
                    return await send(**args, **{kind: file_value})

                message = None
                attachment_rejected = False
                if cached:
                    try:
                        message = await _attempt_send(cached, with_caption=use_caption)
                    except TelegramBadRequest as exc:
                        if _is_unreachable_recipient(exc):
                            raise
                        if use_caption and _is_caption_too_long(exc):
                            use_caption = False
                            try:
                                message = await _attempt_send(cached, with_caption=False)
                            except TelegramBadRequest as inner_exc:
                                if _is_unreachable_recipient(inner_exc):
                                    raise
                                if not any(m in _error_text(inner_exc) for m in ("file identifier", "file_id", "wrong file")):
                                    attachment_rejected = True
                        elif not any(m in _error_text(exc) for m in ("file identifier", "file_id", "wrong file")):
                            attachment_rejected = True
                    except _TRANSIENT_ERRORS as exc:
                        exc.media_sent = False
                        raise
                    except TelegramRetryAfter as exc:
                        exc.media_sent = False
                        raise
                if message is None and not attachment_rejected:
                    data = await asyncio.to_thread(_attachment_content, screen.media_id)
                    if data:
                        try:
                            message = await _attempt_send(
                                BufferedInputFile(data, filename=filename), with_caption=use_caption,
                            )
                        except TelegramBadRequest as exc:
                            if _is_unreachable_recipient(exc):
                                raise
                            if use_caption and _is_caption_too_long(exc):
                                use_caption = False
                                try:
                                    message = await _attempt_send(
                                        BufferedInputFile(data, filename=filename), with_caption=False,
                                    )
                                except TelegramBadRequest as inner_exc:
                                    if _is_unreachable_recipient(inner_exc):
                                        raise
                                    LOG.warning("Funnel attachment %s rejected by Telegram (%s)", screen.media_id, inner_exc)
                            else:
                                LOG.warning("Funnel attachment %s rejected by Telegram (%s)", screen.media_id, exc)
                        except _TRANSIENT_ERRORS as exc:
                            exc.media_sent = False
                            raise
                        except TelegramRetryAfter as exc:
                            exc.media_sent = False
                            raise
                        if message is not None:
                            uploaded = getattr(message, kind, None)
                            if kind == "photo" and uploaded:
                                uploaded = uploaded[-1]
                            if uploaded:
                                await asyncio.to_thread(_cache_attachment, screen.media_id, bot_id, uploaded.file_id)
                if message is not None and use_caption:
                    return True
                already_sent_media = message is not None
    if has_text:
        chunks = split_text_chunks(raw_text, max_utf16=MAX_MESSAGE_UTF16)
        for index, chunk in enumerate(chunks):
            is_last = index == len(chunks) - 1
            try:
                await bot.send_message(
                    chat_id,
                    display_text(chunk),
                    reply_markup=screen.markup if is_last else None,
                    parse_mode="HTML",
                    link_preview_options={"is_disabled": True},
                )
            except TelegramRetryAfter as exc:
                exc.media_sent = already_sent_media
                if index > 0:
                    exc.remaining_text = "\n\n".join(chunks[index:])
                raise
            except _TRANSIENT_ERRORS as exc:
                exc.media_sent = already_sent_media
                raise
        return True
    return already_sent_media


def _clean_funnel_text(value: str, known: set[str]) -> str:
    cleaned = clean_text(value, known)
    if cleaned != value:
        cleaned = re.sub(r"\*\*\s*\*\*", "", cleaned).strip()
    return cleaned


def _clean_markup_json(markup_json: dict | None, known: set[str]) -> dict | None:
    if not markup_json or not markup_json.get("inline_keyboard"):
        return markup_json
    cleaned_rows = []
    for row in markup_json["inline_keyboard"]:
        kept_row = []
        for button in row:
            url = button.get("url")
            if url and not is_allowed(url, known):
                continue
            kept_row.append(button)
        if kept_row:
            cleaned_rows.append(kept_row)
    return {"inline_keyboard": cleaned_rows} if cleaned_rows else None


def _expire_stale_broadcast_claims(s, bot_id: int, run_id: int, now, claim_ttl: timedelta) -> None:
    stale_cutoff = now - claim_ttl
    s.execute(
        update(FunnelBroadcastDelivery)
        .where(
            FunnelBroadcastDelivery.bot_id == bot_id,
            FunnelBroadcastDelivery.run_id == run_id,
            FunnelBroadcastDelivery.status == "claimed",
            FunnelBroadcastDelivery.updated_at <= stale_cutoff,
        )
        .values(
            status="uncertain",
            retry_at=None,
            last_error="claim_expired_after_restart",
            updated_at=now,
        )
        .execution_options(synchronize_session="fetch")
    )
    s.flush()


def _claim_broadcast(bot_id, generation, *, claim_ttl=CLAIMED_TTL):
    from funnel_dialog import Screen, render_offer

    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        identity = s.get(FunnelBot, bot_id)
        funnel = bot_funnel(s, identity)
        if not available(s, funnel, identity) or funnel.generation != generation or funnel.paused:
            return None
        job = s.get(FunnelBroadcast, bot_id, with_for_update=True)
        if not job or job.generation != generation or job.status != "queued":
            return None
        if not policy(s, funnel.worker_id).mode.broadcast:
            job.status = "cancelled"
            return None
        run_id = job.run_id or 1
        now = utcnow()
        _expire_stale_broadcast_claims(s, bot_id, run_id, now, claim_ttl)
        worker = s.get(Worker, funnel.worker_id)
        restricted = worker and not funnel_permission(s, worker).existing_allowed
        known = known_urls(s, worker.id) if restricted else set()

        for _ in range(50):
            retry_delivery = s.scalar(
                select(FunnelBroadcastDelivery)
                .where(
                    FunnelBroadcastDelivery.bot_id == bot_id,
                    FunnelBroadcastDelivery.run_id == run_id,
                    FunnelBroadcastDelivery.status == "retry",
                    (FunnelBroadcastDelivery.retry_at.is_(None)) | (FunnelBroadcastDelivery.retry_at <= now),
                )
                .order_by(FunnelBroadcastDelivery.retry_at, FunnelBroadcastDelivery.user_id)
                .limit(1)
                .with_for_update(skip_locked=True)
            )
            if retry_delivery is not None:
                user_id = retry_delivery.user_id
                viewer = s.get(FunnelViewer, (bot_id, user_id, False))
                if not viewer or viewer.started_at > job.started_at or not s.scalar(
                        select(FunnelViewer.user_id).where(FunnelViewer.bot_id == bot_id, FunnelViewer.user_id == user_id,
                                                           FunnelViewer.test.is_(False), reachable())):
                    retry_delivery.status = "skipped"
                    retry_delivery.retry_at = None
                    retry_delivery.last_error = "ineligible_viewer"
                    retry_delivery.updated_at = now
                    s.flush()
                    continue
                delivery = retry_delivery
            else:
                delivered_exists = exists(
                    select(FunnelBroadcastDelivery.user_id).where(
                        FunnelBroadcastDelivery.bot_id == bot_id,
                        FunnelBroadcastDelivery.run_id == run_id,
                        FunnelBroadcastDelivery.user_id == FunnelViewer.user_id,
                    )
                )
                user_id = s.scalar(
                    select(FunnelViewer.user_id)
                    .where(
                        FunnelViewer.bot_id == bot_id,
                        FunnelViewer.test.is_(False),
                        FunnelViewer.started_at <= job.started_at, reachable(),
                        ~delivered_exists,
                    )
                    .order_by(FunnelViewer.user_id)
                    .limit(1)
                )
                if user_id is None:
                    pending_retries = s.scalar(
                        select(exists(select(FunnelBroadcastDelivery.user_id).where(
                            FunnelBroadcastDelivery.bot_id == bot_id,
                            FunnelBroadcastDelivery.run_id == run_id,
                            FunnelBroadcastDelivery.status.in_(("retry", "claimed")),
                        )))
                    )
                    if not pending_retries:
                        job.status = "done"
                    return None
                delivery = FunnelBroadcastDelivery(
                    bot_id=bot_id,
                    run_id=run_id,
                    user_id=user_id,
                    status="claimed",
                    media_sent=False,
                    remaining_text=None,
                    attempts=0,
                    last_error="",
                    updated_at=now,
                )
                s.add(delivery)

            delivery.status = "claimed"
            delivery.retry_at = None
            delivery.attempts += 1
            delivery.updated_at = now
            job.cursor = max(job.cursor or 0, user_id)

            resuming_chunks = delivery.remaining_text is not None
            content = delivery.remaining_text if resuming_chunks else (job.text or "")
            if restricted:
                content = _clean_funnel_text(content, known)
            offer, link = destination(s, funnel)
            if offer and link:
                content = render_offer(content, offer, link, "")
            else:
                content = content.replace("{offer_link}", "").replace("{offer_action}", "").strip()

            asset_valid = False
            skip_media = bool(delivery.media_sent or resuming_chunks)
            if job.media_id and not skip_media:
                asset_row = s.execute(
                    select(
                        FunnelMedia.worker_id,
                        FunnelMedia.file_bot_id,
                        FunnelMedia.file_id,
                        func.length(FunnelMedia.content),
                    ).where(FunnelMedia.id == job.media_id)
                ).first()
                if asset_row and asset_row[0] == funnel.worker_id and (
                    (asset_row[3] or 0) > 0 or (asset_row[1] == bot_id and asset_row[2])
                ):
                    asset_valid = True
            if not content.strip() and (resuming_chunks or (not asset_valid and not delivery.media_sent)):
                delivery.status = "error"
                delivery.remaining_text = None
                delivery.last_error = "missing_media_and_text"
                delivery.updated_at = now
                s.flush()
                continue
            return (
                run_id,
                user_id,
                Screen(content, media_id=job.media_id if asset_valid else None),
                skip_media,
            )
        return None


def _broadcast_result(
    bot_id, generation, run_id, user_id, *, status, retry_seconds=0, media_sent=False,
    remaining_text=None, error="", claim_ttl=CLAIMED_TTL,
):
    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        job = s.get(FunnelBroadcast, bot_id, with_for_update=True)
        delivery = s.get(FunnelBroadcastDelivery, (bot_id, run_id, user_id), with_for_update=True)
        now = utcnow()
        if delivery and delivery.status == "claimed":
            delivery.status = status
            delivery.media_sent = bool(delivery.media_sent or media_sent)
            if status == "retry":
                if remaining_text is not None:
                    delivery.remaining_text = remaining_text
                delivery.retry_at = now + timedelta(seconds=max(retry_seconds, 1))
            else:
                delivery.retry_at = None
                if status in {"sent", "skipped", "error", "uncertain"}:
                    delivery.remaining_text = None
            delivery.last_error = str(error or "")[:160]
            delivery.updated_at = now
        if job and job.generation == generation and (job.run_id or 1) == run_id:
            if status == "sent":
                job.sent += 1
            if job.status == "queued":
                _expire_stale_broadcast_claims(s, bot_id, run_id, now, claim_ttl)
                has_more = s.scalar(
                    select(exists(select(FunnelViewer.user_id).where(
                        FunnelViewer.bot_id == bot_id,
                        FunnelViewer.test.is_(False),
                        FunnelViewer.started_at <= job.started_at, reachable(),
                        ~exists(select(FunnelBroadcastDelivery.user_id).where(
                            FunnelBroadcastDelivery.bot_id == bot_id,
                            FunnelBroadcastDelivery.run_id == run_id,
                            FunnelBroadcastDelivery.user_id == FunnelViewer.user_id,
                        )),
                    )))
                )
                has_pending = s.scalar(
                    select(exists(select(FunnelBroadcastDelivery.user_id).where(
                        FunnelBroadcastDelivery.bot_id == bot_id,
                        FunnelBroadcastDelivery.run_id == run_id,
                        FunnelBroadcastDelivery.status.in_(("retry", "claimed")),
                    )))
                )
                if not has_more and not has_pending:
                    job.status = "done"


async def deliver_broadcast(bot, bot_id, generation, db, limit=5, *, claim_ttl=CLAIMED_TTL):
    for _ in range(limit):
        item = await db(_claim_broadcast, bot_id, generation, claim_ttl=claim_ttl)
        if not item:
            return
        run_id, user_id, screen, already_media = item
        try:
            sent_ok = await send_payload(bot, user_id, screen, media_sent=already_media)
        except TelegramRetryAfter as exc:
            await db(
                _broadcast_result,
                bot_id,
                generation,
                run_id,
                user_id,
                status="retry",
                retry_seconds=exc.retry_after,
                media_sent=bool(getattr(exc, "media_sent", False)),
                remaining_text=getattr(exc, "remaining_text", None),
                error=f"retry_after:{exc.retry_after}",
                claim_ttl=claim_ttl,
            )
            raise
        except _TRANSIENT_ERRORS as exc:
            await db(
                _broadcast_result,
                bot_id,
                generation,
                run_id,
                user_id,
                status="uncertain",
                media_sent=bool(getattr(exc, "media_sent", False)),
                error=f"{type(exc).__name__}:{exc}",
                claim_ttl=claim_ttl,
            )
            return
        except (TelegramForbiddenError, TelegramBadRequest) as exc:
            await db(
                _broadcast_result,
                bot_id,
                generation,
                run_id,
                user_id,
                status="skipped",
                error=f"{type(exc).__name__}:{exc}",
                claim_ttl=claim_ttl,
            )
            continue
        if sent_ok:
            await db(_broadcast_result, bot_id, generation, run_id, user_id, status="sent", claim_ttl=claim_ttl)
        else:
            await db(
                _broadcast_result,
                bot_id,
                generation,
                run_id,
                user_id,
                status="error",
                error="empty_or_rejected_media",
                claim_ttl=claim_ttl,
            )


def _claim_outbox(bot_id, generation, *, claim_ttl=CLAIMED_TTL):
    from funnel_dialog import Screen, _viewer_config, offer_screen, render_offer, switch_gate_screen, transition_url

    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        identity = s.get(FunnelBot, bot_id)
        funnel = bot_funnel(s, identity)
        if not available(s, funnel, identity) or funnel.generation != generation or funnel.paused:
            return None
        now = utcnow()
        stale_cutoff = now - claim_ttl
        s.execute(
            update(FunnelOutbox)
            .where(
                FunnelOutbox.bot_id == bot_id,
                FunnelOutbox.generation == generation,
                FunnelOutbox.status == "claimed",
                func.coalesce(FunnelOutbox.updated_at, FunnelOutbox.created_at) <= stale_cutoff,
            )
            .values(
                status="uncertain",
                retry_at=None,
                last_error="claim_expired_after_restart",
                updated_at=now,
            )
            .execution_options(synchronize_session="fetch")
        )
        s.flush()
        entry = s.scalar(
            select(FunnelOutbox)
            .where(
                FunnelOutbox.bot_id == bot_id,
                FunnelOutbox.generation == generation,
                FunnelOutbox.status == "retry",
                (FunnelOutbox.retry_at.is_(None)) | (FunnelOutbox.retry_at <= now),
            )
            .order_by(FunnelOutbox.retry_at, FunnelOutbox.id)
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        if not entry:
            return None
        viewer = s.get(FunnelViewer, (bot_id, entry.user_id, entry.test))
        rights = policy(s, funnel.worker_id)
        personal = (viewer.config or {}).get(DESTINATION) if viewer else None
        stale = (
            not viewer
            or (personal and not rights.mode.own)
            or (not personal and (not rights.mode.links or viewer.offer_id and not rights.accepts(viewer.offer_id)))
            or (viewer.switch_gate_pending and entry.screen_kind in {"stage", "final"})
            or (entry.screen_kind == "switch_gate" and not viewer.switch_gate_pending)
            or (entry.screen_kind == "intro" and (viewer.stage >= 0 or viewer.finished_at is not None))
            or (entry.screen_kind == "stage" and (viewer.finished_at is not None or viewer.stage != entry.stage))
            or (entry.screen_kind == "final" and viewer.finished_at is None)
        )
        if stale:
            entry.status = "superseded"
            entry.retry_at = None
            entry.updated_at = now
            return None

        worker = s.get(Worker, funnel.worker_id)
        permission = funnel_permission(s, worker)
        known = known_urls(s, worker.id) if not permission.existing_allowed else set()
        cfg = _viewer_config(s, funnel, viewer, permission, known if not permission.existing_allowed else None)

        text = entry.text
        markup_json = entry.markup_json
        link_id = entry.link_id
        offer = link = None
        if entry.screen_kind in {"intro", "final", "switch_gate"} and link_id is not None:
            original = s.get(WorkerOfferLink, link_id)
            if original and viewer.offer_id is None:
                viewer.offer_id = original.offer_id
            offer, link = viewer_route(s, funnel, viewer)
            if not original or not offer or offer.id != original.offer_id or not offer.is_open:
                entry.status = "superseded"
                entry.retry_at = None
                entry.updated_at = now
                return None
            if not link:
                entry.retry_at = now + timedelta(seconds=5)
                entry.updated_at = now
                return None
            if link.id != link_id:
                transit = transition_url(cfg)
                if entry.screen_kind == "switch_gate":
                    rebuilt = switch_gate_screen(offer, link, cfg)
                elif entry.screen_kind == "final":
                    rebuilt = offer_screen(
                        render_offer(cfg["final"], offer, link, transit),
                        offer,
                        link,
                        cfg=cfg,
                        custom_url=cfg.get("custom_url", ""),
                        media_id=cfg.get("media", {}).get("final"),
                    )
                else:
                    extra = []
                    if cfg.get("stages") and cfg.get("intro_button"):
                        extra.append(((cfg["intro_button"], f"fv:next:{link.id}"),))
                    prefix = "Предпросмотр\n\n" if viewer.test else ""
                    rebuilt = offer_screen(
                        prefix + render_offer(cfg["intro"], offer, link, transit, tasks=bool(cfg.get("stages")),
                                              tasks_button=cfg["intro_button"]),
                        offer,
                        link,
                        cfg=cfg,
                        extra=extra,
                        check=not cfg.get("stages"),
                        custom_url=cfg.get("custom_url", ""),
                        media_id=cfg.get("media", {}).get("intro"),
                    )
                text = rebuilt.text
                markup_json = serialize_markup(rebuilt.markup)
                link_id = link.id
                viewer.assigned_link_id = link_id
                entry.link_id = link_id
                entry.media_id = rebuilt.media_id
                entry.media_sent = False

        if not permission.existing_allowed:
            if personal:
                from traffic_link_policy import reference_key
                known.add(reference_key(personal))
            text = _clean_funnel_text(text, known)
            markup_json = _clean_markup_json(markup_json, known)
            if not text.strip():
                if entry.screen_kind == "stage":
                    text = "Выполните этап."
                elif entry.screen_kind == "verify":
                    text = "✓ Готово! Спасибо."
                elif link is not None:
                    text = f"{'Подпишитесь на канал' if offer.billing_basis == 'subscriber' else 'Подайте заявку в канал'}: {link.invite_link}"
                else:
                    text = "Ссылка временно недоступна."

        entry.text = text
        entry.markup_json = markup_json
        entry.status = "claimed"
        entry.retry_at = None
        entry.attempts += 1
        entry.updated_at = now
        markup = deserialize_markup(markup_json)
        screen = Screen(
            text,
            markup,
            invitation=(link_id, now) if link_id is not None else None,
            media_id=None if entry.media_sent else entry.media_id,
            outbox_id=entry.id,
        )
        return entry.id, entry.user_id, entry.test, entry.media_sent, screen


def update_outbox_result(
    outbox_id, *, status, retry_seconds=0, media_sent=False, remaining_text=None, error="",
    record_link=False, bot_id=0, user_id=0, link_id=None, shown_at=None, test=False,
):
    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        entry = s.get(FunnelOutbox, outbox_id, with_for_update=True)
        now = utcnow()
        if entry:
            entry.status = status
            entry.media_sent = bool(entry.media_sent or media_sent)
            if remaining_text is not None:
                entry.text = remaining_text
            entry.last_error = str(error or "")[:160]
            entry.updated_at = now
            if status == "sent":
                if entry.sent_at is None:
                    record_buttons(s, entry, now)
                entry.sent_at = now
                entry.retry_at = None
                if not entry.test and entry.link_id is None and entry.screen_kind in {"intro", "final"}:
                    viewer = s.get(FunnelViewer, (entry.bot_id, entry.user_id, False), with_for_update=True)
                    if viewer and viewer.config.get(DESTINATION) and not viewer.config.get("_external_shown"):
                        viewer.config = {**viewer.config, "_external_shown": True}
            elif status == "retry":
                entry.retry_at = now + timedelta(seconds=max(retry_seconds, 1))
            else:
                entry.retry_at = None
        if record_link and link_id is not None and not test:
            identity = s.get(FunnelBot, bot_id)
            link = s.get(WorkerOfferLink, link_id)
            if (identity and link and identity.worker_id == link.worker_id
                    and not s.get(FunnelExposure, (bot_id, user_id, link_id))):
                s.add(FunnelExposure(bot_id=bot_id, user_id=user_id, link_id=link_id,
                                     shown_at=(shown_at or now).replace(microsecond=0)))
            if identity and link:
                funnel = bot_funnel(s, identity, lock=True)
                if funnel and funnel.auto and funnel.bot_id == bot_id:
                    _, current = route(s, funnel)
                    if current and current.id == link_id:
                        funnel.auto_link_id = link_id


async def deliver_outbox(bot, bot_id, generation, db, limit=5):
    from funnel_dialog import keyboard

    for _ in range(limit):
        claimed = await db(_claim_outbox, bot_id, generation)
        if not claimed:
            return
        outbox_id, user_id, is_test, already_media, screen = claimed
        if is_test:
            rows = list(screen.markup.inline_keyboard) if screen.markup else []
            has_preview = any(btn.callback_data == "fa:preview" for row in rows for btn in row)
            if not has_preview:
                rows.append(keyboard((("‹ К предпросмотру", "fa:preview"),)).inline_keyboard[0])
                screen.markup = InlineKeyboardMarkup(inline_keyboard=rows)
        try:
            sent_ok = await send_payload(bot, user_id, screen, media_sent=already_media)
        except TelegramRetryAfter as exc:
            await db(
                update_outbox_result,
                outbox_id,
                status="retry",
                retry_seconds=exc.retry_after,
                media_sent=bool(getattr(exc, "media_sent", False)),
                remaining_text=getattr(exc, "remaining_text", None),
                error=f"retry_after:{exc.retry_after}",
            )
            raise
        except _TRANSIENT_ERRORS as exc:
            await db(
                update_outbox_result,
                outbox_id,
                status="uncertain",
                media_sent=bool(getattr(exc, "media_sent", False)),
                error=f"{type(exc).__name__}:{exc}",
            )
            return
        except (TelegramForbiddenError, TelegramBadRequest) as exc:
            await db(
                update_outbox_result,
                outbox_id,
                status="failed",
                error=f"{type(exc).__name__}:{exc}",
            )
            continue
        if sent_ok:
            await db(
                update_outbox_result,
                outbox_id,
                status="sent",
                record_link=bool(screen.invitation and not is_test),
                bot_id=bot_id,
                user_id=user_id,
                link_id=screen.invitation[0] if screen.invitation else None,
                shown_at=screen.invitation[1] if screen.invitation else None,
                test=is_test,
            )
        else:
            await db(update_outbox_result, outbox_id, status="failed", error="empty_payload")
