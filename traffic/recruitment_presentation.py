"""Native Telegram composition for the owner recruitment section."""

from __future__ import annotations

import html
from collections.abc import Sequence
from dataclasses import dataclass
from zoneinfo import ZoneInfo

from aiogram.types import CopyTextButton, InlineKeyboardButton, InlineKeyboardMarkup

from autoresponder_service import utc
from rich_ui import RichPanel, local_time


Rows = Sequence[Sequence[InlineKeyboardButton]]
OWNER_TIMEZONE = ZoneInfo("Asia/Jerusalem")


def action(text: str, callback: str, style: str | None = None) -> InlineKeyboardButton:
    return InlineKeyboardButton(text=text, callback_data=callback, style=style)


def copy_id(value: int, title: str | None = None) -> InlineKeyboardButton:
    text = f"⧉ ID · {label(title, 20)}" if title else "⧉ Скопировать ID"
    return InlineKeyboardButton(text=text, copy_text=CopyTextButton(text=str(value)))


def clipped(value, limit: int = 80) -> str:
    text = str(value or "")
    return text if len(text) <= limit else text[:limit - 1].rstrip() + "…"


def label(value, limit: int = 42) -> str:
    return clipped(" ".join(str(value or "").split()), limit)


def duration(seconds: int) -> str:
    hours, remaining = divmod(seconds, 3600)
    minutes, seconds = divmod(remaining, 60)
    parts = [f"{value} {unit}" for value, unit in ((hours, "ч"), (minutes, "мин"), (seconds, "сек.")) if value]
    return " ".join(parts) or "сразу"


def number(value: int) -> str:
    return f"{int(value):,}".replace(",", " ")


def event_time(value) -> tuple[str, str]:
    fallback = utc(value).astimezone(OWNER_TIMEZONE).strftime("%d.%m %H:%M")
    return fallback, local_time(value, fallback)


def paragraph(content: str) -> str:
    return f"<p>{content.replace(chr(10), '<br>')}</p>" if content else ""


def quotation(content: str) -> str:
    return f"<blockquote>{content.replace(chr(10), '<br>')}</blockquote>"


def compact_table(headers: Sequence[str], rows: Sequence[Sequence[str]]) -> str:
    head = "".join(f"<th>{html.escape(cell)}</th>" for cell in headers)
    body = "".join(
        "<tr>" + f"<td>{html.escape(row[0])}</td>" +
        "".join(f'<td align="right">{html.escape(cell)}</td>' for cell in row[1:]) + "</tr>"
        for row in rows
    )
    return f"<table compact bordered striped><tr>{head}</tr>{body}</table>"


@dataclass(frozen=True)
class Section:
    title: str = ""
    body: str = ""
    rich: str | None = None
    actions: Rows = ()


def _keyboard(rows: Rows) -> InlineKeyboardMarkup | None:
    return InlineKeyboardMarkup(inline_keyboard=[list(row) for row in rows]) if rows else None


def panel(
    title: str,
    symbol: str,
    *,
    intro: str = "",
    sections: Sequence[Section] = (),
    actions: Rows = (),
    footer: str = "",
    rich_footer: str | None = None,
) -> tuple[RichPanel, InlineKeyboardMarkup | None]:
    """Build equivalent Rich and ordinary HTML screens from the same sections."""
    safe_title = html.escape(title)
    fallback = [f"{symbol} <b>{safe_title}</b>", intro]
    rich = [f"<h2>{symbol} {safe_title}</h2>", paragraph(intro)]
    fallback_rows = []
    for section in sections:
        heading = html.escape(section.title)
        fallback_rows.extend(section.actions)
        contents = section.rich if section.rich is not None else paragraph(section.body)
        if section.body:
            fallback.append("\n".join(value for value in (
                f"<b>{heading}</b>" if heading else "", section.body,
            ) if value))
        if contents:
            rich.append((f"<h3>{heading}</h3>" if heading else "") + contents)
    if footer:
        fallback.append(f"<i>{footer}</i>")
    if rich_footer or footer:
        rich.append(f"<footer>{rich_footer or footer}</footer>")
    fallback_rows.extend(actions)
    keyboard = _keyboard(fallback_rows)
    return (
        RichPanel("\n\n".join(filter(None, fallback)), "".join(rich), markup=keyboard),
        keyboard,
    )


def pages(prefix: str, page: int, total: int, size: int) -> list[list[InlineKeyboardButton]]:
    last = (max(1, total) - 1) // size + 1
    buttons = []
    if page > 1:
        buttons.append(action("« 1", f"{prefix}:0"))
    if page > 0:
        buttons.append(action("‹ Назад", f"{prefix}:{page - 1}"))
    if (page + 1) * size < total:
        buttons.append(action("Дальше ›", f"{prefix}:{page + 1}"))
    if page < last - 2:
        buttons.append(action(f"{last} »", f"{prefix}:{last - 1}"))
    return [buttons] if buttons else []


def page_label(page: int, total: int, size: int) -> str:
    last = (max(1, total) - 1) // size + 1
    return f"Страница {page + 1} из {last}" if last > 1 else ""


def back(destination: str = "home", *, text: str | None = None) -> list[InlineKeyboardButton]:
    return [action(text or ("← Набор в команду" if destination == "home" else "← Назад"), f"recruit:{destination}")]
