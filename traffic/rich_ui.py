"""Native Telegram Rich panels with complete ordinary-message fallbacks.

Only presentation lives here: embedded buttons reuse existing callback handlers.
"""
from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum, auto
import html
import logging
import re
from typing import Any

from aiogram.exceptions import TelegramAPIError, TelegramBadRequest, TelegramNotFound
from aiogram.methods import TelegramMethod
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup, Message

from hub_navigation import is_back, readable

LOG = logging.getLogger(__name__)
_USE_FALLBACK_MARKUP = object()


class RichDelivery(Enum):
    SENT = auto()
    REJECTED = auto()
    UNSUPPORTED = auto()

    def __bool__(self) -> bool:
        return self is RichDelivery.SENT

    @classmethod
    def rejection(cls, reason: str) -> RichDelivery:
        unavailable = ("rich messages are not supported", "rich formatting unavailable",
                       "unknown method", "method not found")
        return cls.UNSUPPORTED if any(value in reason.lower() for value in unavailable) else cls.REJECTED


class EditRichMessage(TelegramMethod[Message]):
    __returning__ = Message
    __api_method__ = "editMessageText"
    chat_id: int | str
    message_id: int
    rich_message: dict[str, Any]
    reply_markup: InlineKeyboardMarkup | None = None


class SendRichMessage(TelegramMethod[Message]):
    __returning__ = Message
    __api_method__ = "sendRichMessage"
    chat_id: int | str
    rich_message: dict[str, Any]
    reply_markup: InlineKeyboardMarkup | None = None


class RichPanel(str):
    """The string remains a complete fallback in its original parse mode."""

    def __new__(cls, fallback: str, rich_html: str, *, markup=_USE_FALLBACK_MARKUP):
        value = super().__new__(cls, fallback)
        value.rich_html = rich_html
        value.rich_markup = markup
        return value


def local_time(value: datetime | None, label: str, *, relative=False) -> str:
    """Display an event in the reader's timezone; never change accounting dates."""
    if value is None:
        return html.escape(label)
    value = value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value
    return (
        f'<tg-time unix="{int(value.timestamp())}" format="{"r" if relative else "dt"}">'
        f"{html.escape(label)}</tg-time>"
    )


def disabled_button(label: str) -> InlineKeyboardButton:
    # Bot API 10.3; aiogram preserves fields not yet included in its models.
    return InlineKeyboardButton(text=label, disabled={})


def panel_text(message) -> str:
    """Read counter labels from either ordinary or native Rich callbacks."""
    plain = getattr(message, "text", None) or getattr(message, "caption", None)
    if plain:
        return plain

    def flatten(value):
        if isinstance(value, str):
            return value
        if isinstance(value, list):
            return "".join(flatten(item) for item in value)
        if hasattr(value, "model_dump"):
            value = value.model_dump()
        if not isinstance(value, dict):
            return ""
        if value.get("type") in {"button", "buttons"}:
            return ""
        return "\n".join(
            flatten(value[key]) for key in ("summary", "text", "blocks", "cells", "caption")
            if value.get(key) is not None
        ) + ("\n" if value.get("type") in {"paragraph", "details", "table"} else "")

    return flatten(getattr(message, "rich_message", None))


def embedded_button(button: InlineKeyboardButton) -> str:
    """Serialize only known button types; all values are attribute-escaped."""
    def esc(value):
        return html.escape(str(value), quote=True)

    style = getattr(button, "style", None)
    attrs = f' style="{esc(style)}"' if style in {"primary", "success", "danger"} else ""
    if getattr(button, "disabled", None) is not None:
        attrs += ' type="disabled"'
    elif button.callback_data:
        route = button.callback_data
        length = len(route.encode("utf-8"))
        if length > 64:
            raise ValueError("Callback exceeds Telegram's 64-byte limit")
        if length <= 61 and is_back(button.text) and readable(route):
            route = "hb:" + route
        attrs += f' type="callback_data" data="{esc(route)}"'
    elif button.url and button.url.startswith(("https://", "http://", "tg://")):
        attrs += f' type="url" url="{esc(button.url)}"'
    elif button.copy_text:
        attrs += f' type="copy_text" text="{esc(button.copy_text.text)}"'
    else:
        return ""
    return f"<tg-button{attrs}>{html.escape(button.text)}</tg-button>"


def button_rows(buttons) -> str:
    rendered = [embedded_button(button) for button in buttons]
    rendered = [button for button in rendered if button]
    return "".join(
        '<tg-button-row>' + "".join(rendered[i:i + 2]) + '</tg-button-row>'
        for i in range(0, len(rendered), 2)
    )


def move_actions(markup, groups: dict[str, set[str]]):
    """Move existing authorized buttons into content; retain all other buttons."""
    moved = {name: [] for name in groups}
    remaining = []
    for row in markup.inline_keyboard if markup else []:
        kept = []
        for button in row:
            head = str(button.callback_data or "").split(":", 1)[0]
            group = next((name for name, heads in groups.items() if head in heads), None)
            if group is not None and embedded_button(button):
                moved[group].append(button)
            else:
                kept.append(button)
        if kept:
            remaining.append(kept)
    return moved, InlineKeyboardMarkup(inline_keyboard=remaining) if remaining else None


def _closing(text: str, delimiter: str, start: int) -> int:
    while start < len(text):
        if text[start] == "\\":
            start += 2
        elif text.startswith(delimiter, start):
            return start
        else:
            start += 1
    return -1


def legacy_html(text: str) -> str:
    """Convert the bot's escaped legacy Markdown subset without trusting HTML."""
    result, i = [], 0
    while i < len(text):
        char = text[i]
        if char == "\\" and i + 1 < len(text):
            result.append(html.escape(text[i + 1]))
            i += 2
            continue
        if char in "*_`":
            end = _closing(text, char, i + 1)
            if end > i + 1:
                body = text[i + 1:end]
                tag = {"*": "b", "_": "i", "`": "code"}[char]
                body = html.escape(re.sub(r"\\(.)", r"\1", body)) if char == "`" else legacy_html(body)
                result.append(f"<{tag}>{body}</{tag}>")
                i = end + 1
                continue
        if char == "[":
            end = _closing(text, "](", i + 1)
            close = _closing(text, ")", end + 2) if end >= 0 else -1
            if close >= 0:
                url = text[end + 2:close]
                if url.startswith(("https://", "http://", "tg://")):
                    result.append(f'<a href="{html.escape(url, quote=True)}">{legacy_html(text[i + 1:end])}</a>')
                    i = close + 1
                    continue
        result.append("<br>" if char == "\n" else html.escape(char))
        i += 1
    return "".join(result)


def details(title: str, content: str, actions=()) -> str:
    return (
        f"<details><summary>{html.escape(title)}</summary>"
        f"{content}{button_rows(actions)}</details>"
    )


def _split_heading(content: str) -> tuple[str, str]:
    """Split on a line break outside formatting, preserving balanced tags.

    Titles can contain newlines inside bold text. A plain partition at <br>
    would place the closing bold tag in the paragraph instead of the heading.
    """
    depth = 0
    for match in re.finditer(r"</?(?:b|i|code|a)(?:\s[^>]*)?>|<br>", content):
        tag = match.group()
        if tag == "<br>":
            if depth == 0:
                return content[:match.start()].replace("<br>", " "), content[match.end():]
        elif tag.startswith("</"):
            depth -= 1
        else:
            depth += 1
    return content.replace("<br>", " "), ""


def markdown_card(text, markup, *, sections: dict[str, str], actions=None, times=()):
    """Fold explicitly named application sections, preserving the full fallback."""
    actions = actions or {}
    moved, rich_markup = move_actions(markup, actions)
    headings = {heading: name for heading, name in sections.items()}
    chunks, current, lines = [], None, []
    for line in str(text).splitlines():
        if line in headings:
            chunks.append((current, lines))
            current, lines = headings[line], []
        else:
            lines.append(line)
    chunks.append((current, lines))
    parts, used = [], set()
    for name, lines in chunks:
        content = legacy_html("\n".join(lines).strip())
        if name is None:
            first, rest = _split_heading(content)
            while rest.startswith("<br>"):
                rest = rest[4:]
            parts += [f"<h2>{first}</h2>", f"<p>{rest}</p>" if rest else "", button_rows(moved.get("main", []))]
            used.add("main")
        else:
            parts.append(details(name, f"<p>{content}</p>", moved.get(name, [])))
            used.add(name)
    for name, buttons in moved.items():
        if name not in used and buttons:
            parts.append(details(name, "", buttons))
    rich = "".join(parts)
    replacements = {html.escape(label): local_time(value, label) for value, label in times if value and label}
    if replacements:
        # Replace text nodes once; never rewrite link/button attributes or nest times.
        pattern = re.compile("|".join(re.escape(label) for label in sorted(replacements, key=len, reverse=True)))
        rich = "".join(
            part if index % 2 else pattern.sub(lambda match: replacements[match.group()], part)
            for index, part in enumerate(re.split(r"(<[^>]*>)", rich))
        )
        rich += "<footer>Время событий показано в вашем часовом поясе.</footer>"
    return RichPanel(str(text), rich, markup=rich_markup)


def is_video_cover(reference: str | None) -> bool:
    """Return True when a saved visual reference represents a video or GIF animation."""
    if not reference:
        return False
    from visual_media import split_reference

    try:
        kind, _ = split_reference(reference)
    except ValueError:
        return False
    return kind in {"video", "animation"}


def rich_cover_panel(
    text,
    markup=None,
    *,
    photo: str | None = None,
    parse_mode: str | None = "Markdown",
):
    """Wrap Markdown screens with a video/GIF cover in RichPanel for inline Rich playback."""
    if isinstance(text, RichPanel) or not is_video_cover(photo):
        return text
    if parse_mode in {None, "Markdown", "MARKDOWN"}:
        return markdown_card(str(text), markup, sections={})
    return text


async def render(
    bot,
    worker,
    panel: RichPanel,
    markup,
    *,
    message=None,
    photo=None,
    new_message=False,
    chat_id: int | None = None,
    replace_message: tuple[int, int] | None = None,
) -> bool:
    return bool(await render_delivery(
        bot, worker, panel, markup, message=message, photo=photo, new_message=new_message,
        chat_id=chat_id, replace_message=replace_message,
    ))


async def render_delivery(
    bot,
    worker,
    panel: RichPanel,
    markup,
    *,
    message=None,
    photo=None,
    new_message=False,
    chat_id: int | None = None,
    replace_message: tuple[int, int] | None = None,
) -> RichDelivery:
    """Report whether a rich panel was delivered, rejected, or unsupported.

    Network/time-out errors propagate: an uncertain send must not be duplicated.
    The previous panel is removed only after Telegram confirms the replacement.
    """
    from visual_media import has_visual, split_reference
    from db import get_ui_state, set_ui_state

    if not callable(bot):
        return RichDelivery.REJECTED

    # Preserve clickable plain URLs/usernames in offer descriptions and help.
    # Application IDs are already explicitly marked as code in the content.
    payload = {"html": panel.rich_html, "skip_entity_detection": False}
    rich_markup = markup if panel.rich_markup is _USE_FALLBACK_MARKUP else panel.rich_markup
    if photo:
        try:
            kind, file_id = split_reference(photo)
        except ValueError:
            LOG.info("Invalid interface cover reference; rendering without a cover")
        else:
            tag, media_kind = ("video", "video") if kind in {"animation", "video"} else ("img", "photo")
            cover = f'<{tag} src="tg://{media_kind}?id=panel_cover"' + ("/>" if tag == "img" else "></video>")
            payload["html"] = cover + payload["html"]
            payload["media"] = [{"id": "panel_cover", "media": {"type": kind, "media": file_id}}]
    if len(payload["html"].encode("utf-16-le")) // 2 > 32768:
        LOG.warning("Rich panel exceeds Telegram's size limit; using ordinary view")
        return RichDelivery.REJECTED
    target = None
    if not new_message:
        if message is not None:
            target = (message.chat.id, message.message_id)
        else:
            state = get_ui_state(worker.id)
            if state and state.get("chat_id") and state.get("last_message_id"):
                target = (state["chat_id"], state["last_message_id"])
    if target and not (message is not None and has_visual(message)):
        try:
            await bot(EditRichMessage(
                chat_id=target[0], message_id=target[1], rich_message=payload,
                reply_markup=rich_markup,
            ))
            set_ui_state(worker.id, {"chat_id": target[0], "last_message_id": target[1]})
            return RichDelivery.SENT
        except (TelegramBadRequest, TelegramNotFound) as exc:
            reason = str(exc).lower()
            if "message is not modified" in reason:
                set_ui_state(worker.id, {"chat_id": target[0], "last_message_id": target[1]})
                return RichDelivery.SENT
            rejection = RichDelivery.rejection(reason)
            if rejection is RichDelivery.UNSUPPORTED or not any(word in reason for word in (
                "not a rich", "no text", "can't be edited", "not found", "message_id_invalid", "media",
            )):
                LOG.info("Rich edit rejected; using ordinary view: %s", exc)
                return rejection
    try:
        target_chat_id = target[0] if target else (chat_id if chat_id is not None else worker.tg_id)
        sent = await bot(SendRichMessage(
            chat_id=target_chat_id,
            rich_message=payload, reply_markup=rich_markup,
        ))
    except (TelegramBadRequest, TelegramNotFound) as exc:
        LOG.info("Rich send rejected; using ordinary view: %s", exc)
        return RichDelivery.rejection(str(exc))
    if getattr(sent, "chat", None) is not None and getattr(sent, "message_id", None) is not None:
        set_ui_state(worker.id, {"chat_id": sent.chat.id, "last_message_id": sent.message_id})
        previous = target or replace_message
        if previous and previous != (sent.chat.id, sent.message_id):
            try:
                await bot.delete_message(chat_id=previous[0], message_id=previous[1])
            except (TelegramAPIError, OSError, TimeoutError):
                # Delivery and the new panel pointer are already confirmed. A
                # cleanup failure must not turn success into an apparent send error.
                LOG.debug("Previous panel could not be removed")
    return RichDelivery.SENT
