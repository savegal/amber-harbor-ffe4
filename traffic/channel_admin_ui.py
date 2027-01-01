"""Russian, permission-gated channel administrator and source analytics screens."""
from __future__ import annotations

import asyncio
from contextvars import ContextVar
import csv
import html
import logging
import shutil
import tempfile
import threading
import time
from pathlib import Path

from aiogram import F, Router
from aiogram.exceptions import TelegramBadRequest, TelegramNotFound, TelegramRetryAfter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import CallbackQuery, FSInputFile, InlineKeyboardMarkup, Message
from aiogram.utils.keyboard import InlineKeyboardBuilder
from sqlalchemy import String, and_, cast, func, select

import channel_admin_service as svc
import channel_admin_waves as waves
from admin_audit import write_admin_audit
from db import ChannelAdminPerson, ChannelAdminRole, ChannelAdminRoleHistory, Worker, session
from rich_ui import EditRichMessage, RichPanel, SendRichMessage, button_rows, details, local_time
from teamlead_access import has_permission, is_owner
from utils import TRAFFIC_NOTICE_PREFIX, traffic_notice


router = Router(name="channel_admin_ui")
_WAVE_ACTIONS = {"wstart", "wlist", "warchive", "wnow", "waves", "wave", "wconfig", "wmode", "waveset"}
_EXPORT_TASKS: dict[int, asyncio.Task] = {}
_EXPORT_LIMIT = asyncio.Semaphore(1)
_EXPORT_ROOT = Path(tempfile.gettempdir()) / "statbot_channel_admin_exports"
_CALLBACK_ACKED: ContextVar[bool] = ContextVar("channel_admin_callback_acked", default=False)
_STAT_KIND: ContextVar[str] = ContextVar("channel_admin_stat_kind", default="request")
_SCREEN_JOBS: set[int] = set()
PAGE = 6
SOURCE_PAGE = 4


def cleanup_old_exports(max_age_seconds: int = 24 * 3600) -> int:
    _EXPORT_ROOT.mkdir(parents=True, exist_ok=True)
    if _EXPORT_ROOT.is_symlink():
        raise RuntimeError("Unexpected export directory link")
    root = _EXPORT_ROOT.resolve()
    removed = 0
    for path in _EXPORT_ROOT.iterdir():
        if path.is_symlink() or not path.is_dir() or not path.name.startswith("channel_admin_"):
            continue
        resolved = path.resolve()
        if root not in resolved.parents or time.time() - path.stat().st_mtime < max_age_seconds:
            continue
        shutil.rmtree(resolved)
        removed += 1
    return removed


class AdminSearch(StatesGroup):
    waiting = State()


def h(value) -> str:
    return html.escape(str(value or ""))


def short(value, limit: int = 60) -> str:
    raw = str(value or "")
    return h(raw[:limit] + ("…" if len(raw) > limit else ""))


def short_code(value, limit: int = 34) -> str:
    raw = str(value or "")
    if len(raw) <= limit:
        return h(raw)
    return h(raw[:limit - 9] + "…" + raw[-8:])


def date(value) -> str:
    return svc.utc(value).strftime("%d.%m.%Y %H:%M UTC") if value else "—"


def number(value: int) -> str:
    return f"{int(value):,}".replace(",", " ")


def count_word(value: int, one: str, few: str, many: str) -> str:
    n = abs(int(value))
    return one if n % 10 == 1 and n % 100 != 11 else (
        few if 2 <= n % 10 <= 4 and not 12 <= n % 100 <= 14 else many)


def can(target: CallbackQuery | Message, permission: str) -> bool:
    actor = getattr(target, "from_user", None)
    return bool(actor and has_permission(int(actor.id), permission))


def kb(*rows):
    builder = InlineKeyboardBuilder()
    for row in rows:
        items = row if isinstance(row, list) else [row]
        buttons = InlineKeyboardBuilder()
        for caption, callback in items:
            if (_STAT_KIND.get() == "join" and not callback.endswith((":j", ":r"))
                    and callback.split(":")[0] == "ca"
                    and callback.split(":")[1] in {"project", "source", "activity", "links", "sl", "link", "cross", "flows", "quality", "export"}):
                callback += ":j"
            buttons.button(text=str(caption)[:32], callback_data=callback)
        row_buttons = list(buttons.buttons)
        pending = []
        for button in row_buttons:
            if pending and (len(pending[0].text) + len(button.text) > 30
                            or len(pending[0].text) > 16 or len(button.text) > 16):
                builder.row(*pending)
                pending = []
            pending.append(button)
            if len(pending) == 2:
                builder.row(*pending)
                pending = []
        if pending:
            builder.row(*pending)
    return builder.as_markup()


async def _send_wave_rich(bot, chat_id: int, rich_html: str, markup) -> bool:
    if not callable(bot):
        return False
    try:
        await bot(SendRichMessage(chat_id=chat_id, rich_message={"html": rich_html}, reply_markup=markup))
    except (TelegramBadRequest, TelegramNotFound) as exc:
        logging.info("[channel-admin] Rich wave message rejected: %s", exc.message)
        return False
    return True


async def _show_wave_rich(target, panel: RichPanel) -> bool:
    bot = getattr(target, "bot", None)
    if not callable(bot):
        return False
    if isinstance(target, CallbackQuery):
        message = target.message
        try:
            await bot(EditRichMessage(chat_id=message.chat.id, message_id=message.message_id,
                                      rich_message={"html": panel.rich_html}, reply_markup=panel.rich_markup))
        except (TelegramBadRequest, TelegramNotFound) as exc:
            reason = str(exc).lower()
            if "message is not modified" in reason:
                return True
            if not any(word in reason for word in ("not a rich", "no text", "can't be edited", "message to edit not found",
                                                   "message_id_invalid")):
                logging.info("[channel-admin] Rich wave edit rejected: %s", exc.message)
                return False
            return await _send_wave_rich(bot, message.chat.id, panel.rich_html, panel.rich_markup)
        return True
    return await _send_wave_rich(bot, target.chat.id, panel.rich_html, panel.rich_markup)


async def show(target: CallbackQuery | Message, body: str, markup) -> None:
    if isinstance(body, RichPanel) and await _show_wave_rich(target, body):
        if isinstance(target, CallbackQuery) and not _CALLBACK_ACKED.get():
            await target.answer()
        return
    body = str(body)
    if len(body.encode("utf-16-le")) // 2 > 3900:
        kept = []
        for line in body.splitlines():
            candidate = "\n".join([*kept, line])
            if len(candidate.encode("utf-16-le")) // 2 > 3700:
                break
            kept.append(line)
        body = "\n".join(kept) + "\n\nЧасть текста не поместилась. Откройте отдельную запись кнопкой ниже."
    if isinstance(target, CallbackQuery):
        try:
            await target.message.edit_text(body, reply_markup=markup,
                                           parse_mode="HTML", disable_web_page_preview=True)
        except TelegramBadRequest as exc:
            if "message is not modified" not in str(exc).lower():
                await target.message.answer(body, reply_markup=markup,
                                            parse_mode="HTML", disable_web_page_preview=True)
        if not _CALLBACK_ACKED.get():
            await target.answer()
    else:
        await target.answer(body, reply_markup=markup,
                            parse_mode="HTML", disable_web_page_preview=True)


def pages(prefix: str, page: int, total: int, size: int = PAGE):
    total_pages = max(1, (total + size - 1) // size)
    if total_pages == 1:
        return []
    page = max(0, min(int(page), total_pages - 1))
    result = []
    if page > 1:
        result.append(("« В начало", f"{prefix}:0"))
    if page > 0:
        result.append(("‹", f"{prefix}:{page - 1}"))
    result.append((f"{page + 1} из {total_pages}", f"{prefix}:{page}"))
    if page + 1 < total_pages:
        result.append(("›", f"{prefix}:{page + 1}"))
    if page + 2 < total_pages:
        result.append(("В конец »", f"{prefix}:{total_pages - 1}"))
    return result


async def home(target, note: str = "") -> None:
    data = await asyncio.to_thread(svc.dashboard)
    enabled = await asyncio.to_thread(svc.analytics_enabled)
    body = (
        "◎ <b>Админы каналов</b>\n\n"
        f"Сбор: {'● включён' if enabled else '○ выключен'}\n\n"
        "<b>Администраторы</b>\n"
        f"Сейчас с ролью: <b>{number(data['current'])}</b>\n"
        f"За всё время: <b>{number(data['people'])}</b> человек\n"
        f"Ботов: <b>{number(data['bots'])}</b>\n"
        f"Каналов: <b>{number(data['channels'])}</b>\n\n"
        "<b>Проверки</b>\n"
        f"Успешная: {date(data['last_scan'])}\n"
        f"Каналов с ошибкой: <b>{number(data['errors'])}</b>\n"
        f"Наблюдения с: {date(data['first_seen'])}\n\n"
        "<b>Учёт заявок</b>\n"
        "Сбор работает при наличии админки и включённом разделе. "
        "Остановка или смена оффера не сбрасывает историю.\n"
        "Заявки и вступления считаются отдельно. "
        "Аудитория — уникальные Telegram ID.\n\n"
        "ID подтверждённых администраторов исключены из приветствий и сбора аудитории."
    )
    if note:
        body = h(note) + "\n\n" + body
    actions = [
        [("▤ Статистика каналов", "ca:projects:0"), ("◎ Администраторы", "ca:people:all:0")],
        ("▸ Каналы", "ca:channels:0"),
    ]
    if is_owner(getattr(getattr(target, "from_user", None), "id", None)):
        actions.append(("📈 Волны заявок", "ca:wstart"))
    if can(target, "channel_admins.manage"):
        actions.append(("Ⅱ Выключить сбор" if enabled else "▷ Включить сбор", f"ca:collect:{0 if enabled else 1}"))
        actions.append(("↻ Проверить сейчас", "ca:scan"))
    if can(target, "channel_admins.export"):
        actions.append(("↑ Выгрузить ID", "ca:export:ids"))
    actions.extend([("↻ Обновить", "ca:home"), ("← Админ-панель", "admin")])
    await show(target, body, kb(*actions))


def _wave_window(raw: str) -> int:
    minutes = int(raw)
    if minutes in (7, 30):  # Buttons from the old day-based screen.
        return waves.DEFAULT_WINDOW
    if minutes not in waves.WINDOWS:
        raise ValueError("Выберите период в минутах или часах")
    return minutes


def _wave_stamp(stamp):
    return svc.utc(stamp).astimezone(waves.OWNER_TZ)


def _wave_paragraphs(lines) -> str:
    return "".join(f"<p>{line}</p>" for line in lines if line)


def _wave_controls(markup: InlineKeyboardMarkup, move):
    embedded, remaining = [], []
    for row in markup.inline_keyboard:
        inside, outside = [], []
        for button in row:
            (inside if move(button) else outside).append(button)
        if inside:
            embedded.append(button_rows(inside))
        if outside:
            remaining.append(outside)
    return "".join(embedded), InlineKeyboardMarkup(inline_keyboard=remaining) if remaining else None


async def send_wave_notice(bot, chat_id: int, body: str, markup: InlineKeyboardMarkup) -> None:
    title, _, rest = body.partition("\n")
    overview, sources_heading, sources = rest.strip().partition("\n\n<b>Источники на старте</b>\n")
    rich = f"<h2>{title}</h2><p>{TRAFFIC_NOTICE_PREFIX.strip()}</p>" + _wave_paragraphs(overview.splitlines())
    if sources_heading:
        rows, _, hint = sources.partition("\n\n")
        rows = "".join(f"<li>{line.removeprefix('• ')}</li>" for line in rows.splitlines() if line)
        rich += f"<h3>Источники на старте</h3><ul>{rows}</ul>"
        if hint:
            rich += f"<footer>{hint}</footer>"
    if not await _send_wave_rich(bot, chat_id, rich, markup):
        await bot.send_message(chat_id, traffic_notice(body), parse_mode="HTML", reply_markup=markup)


async def wave_channels(target, page: int, *, archived: bool = False, open_single: bool = False) -> None:
    data = await asyncio.to_thread(waves.channels, page, PAGE, archived=archived)
    if open_single and not archived and data["total"] == 1:
        await wave_history(target, data["rows"][0][0], waves.DEFAULT_WINDOW, 0)
        return
    if archived:
        body = ("<b>Архив волн</b>\n\nДоступные данные по трём последним закрытым каналам."
                if data["total"] else "<b>Архив волн</b>\n\nДанных по последним закрытым каналам пока нет.")
        buttons = [(str(title or channel_id), f"ca:waves:{channel_id}:{waves.DEFAULT_WINDOW}:0")
                   for channel_id, title, _ in data["rows"]]
        buttons.append(("← Открытые каналы", "ca:wlist:0"))
    else:
        body = ("📈 <b>Волны заявок</b>\n\nВыбери канал, чтобы увидеть заявки и волны за 24 часа.")
        if not data["total"]:
            body += "\n\nОткрытых каналов сейчас нет."
        buttons = [(str(title or channel_id), f"ca:waves:{channel_id}:{waves.DEFAULT_WINDOW}:0")
                   for channel_id, title in data["rows"]]
        buttons.append(pages("ca:wlist", data["page"], data["total"]))
        buttons.append(("⚙ Чувствительность", f"ca:wconfig:0:{waves.DEFAULT_WINDOW}"))
        if data["has_archive"]:
            buttons.append(("Архив закрытых каналов", "ca:warchive"))
        buttons.append(("← Главное меню", "menu"))
    markup = kb(*buttons)
    if data["total"] == 1:
        markup.inline_keyboard[0][0].style = "primary"
    title, _, intro = body.partition("\n\n")
    channels, navigation = _wave_controls(markup, lambda button: button.callback_data.startswith(("ca:wnow:", "ca:waves:")))
    rich = f"<h2>{title}</h2>" + _wave_paragraphs(intro.splitlines()) + channels
    await show(target, RichPanel(body, rich, markup=navigation), markup)


async def wave_settings(target, channel_id: int, minutes: int) -> None:
    channel = await asyncio.to_thread(waves.overview, channel_id, include_sources=False) if channel_id else None
    if channel is None:
        enabled, mode = await asyncio.to_thread(waves.preferences)
    else:
        enabled, mode = channel["enabled"], channel["mode"]
    lines = ["⚙ <b>Настройки волн</b>", "",
             f"Выбрана <b>{waves.SENSITIVITY[mode].label.lower()}</b> · поиск волн {'включён' if enabled else 'выключен'}.",
             "Уровень общий для всех открытых каналов. Обычный темп бот считает отдельно для каждого.", "",
             "<b>Пример</b> при ровном темпе 2 человека за 2 минуты. Числа показывают пороги на каждые 2 минуты для быстрого сигнала и суммарно за 10 минут для устойчивого."]
    modes = []
    examples = []
    for key, profile in waves.SENSITIVITY.items():
        example = waves._forecast([2] * waves.MIN_REFERENCE_BUCKETS, {}, 0, profile)
        lines.append(f"• {profile.label} — <b>{example['quick']}</b> / <b>{example['sustained']}</b>")
        examples.append(f"<tr><td>{profile.label}</td><td align=\"right\">{example['quick']}</td>"
                        f"<td align=\"right\">{example['sustained']}</td></tr>")
        modes.append((f"{'✓ ' if key == mode else ''}{profile.label}", f"ca:wmode:{key}:{channel_id}:{minutes}"))
    help_start = len(lines)
    lines.extend(("", "Быстрый сигнал требует двух двухминуток подряд. Для устойчивого сигнала за 10 минут "
                  "темп должен быть выше обычного хотя бы три двухминутки. Последняя и ещё три должны быть на уровне обычного темпа или выше.",
                  "Бот берёт типичный темп за предыдущие 24–90 минут и повышает порог, если заявки часто скачут. "
                  "После трёх дней с замерами в похожее время учитывает и обычный пик за последние 7 дней.",
                  "С 6 минут наблюдений возможен быстрый сигнал, но порог выше. После 24 минут доступны также устойчивый рост и резкий всплеск за 2 минуты.",
                  "Считаем заявки всего канала, включая трафферов, админов, владельцев и прочие ссылки. "
                  "Обычные вступления не считаем. В общем объёме видны повторы, для сигналов считаем людей.",
                  "При новом скачке бот напишет повторно, но не раньше чем через 4 мин. "
                  "Если темп остаётся хотя бы вдвое выше обычного, напоминания приходят через 20, 14 или 10 мин "
                  "в зависимости от силы волны. После спада напоминания прекращаются.",
                  "Когда за неделю есть хотя бы три завершённые волны, бот сравнивает темп с их типичным пиком. "
                  "Сами заявки не подтверждают источник в TikTok."))
    forecast = channel["forecast"] if channel else None
    if forecast:
        quick = number(forecast["quick"])
        current = f"Ориентир для этого канала · <b>{quick}</b> человек в каждой из двух двухминуток."
        if forecast["sustained"] is not None:
            current += f" Устойчивый рост · от <b>{number(forecast['sustained'])}</b> человек за 10 мин."
        lines.extend(("", current))
    navigation = [("Выключить поиск волн" if enabled else "Включить поиск волн",
                     f"ca:waveset:{int(not enabled)}:{channel_id}:{minutes}:0:c"),
                  ("← К волнам", f"ca:waves:{channel_id}:{minutes}:0") if channel_id else ("← К каналам", "ca:wlist:0")]
    markup = kb(modes[:2], modes[2:], *navigation)
    for row in markup.inline_keyboard:
        for button in row:
            if button.callback_data.startswith("ca:wmode:") and button.text.startswith("✓"):
                button.style = "primary"
    controls, rich_markup = _wave_controls(markup, lambda button: button.callback_data.startswith("ca:wmode:"))
    example_table = ("<table compact striped><tr><th>Уровень</th><th>За каждые 2 мин</th><th>За 10 мин</th></tr>"
                     + "".join(examples) + "</table>")
    guide = _wave_paragraphs(lines[help_start:])
    rich = (f"<h2>{lines[0]}</h2>" + _wave_paragraphs(lines[2:4]) + controls +
            details("Как считается порог", "<p>Пример при ровном темпе 2 человека за 2 минуты.</p>" + example_table + guide))
    await show(target, RichPanel("\n".join(lines), rich, markup=rich_markup), markup)


async def wave_now(target, channel_id: int) -> None:
    data = await asyncio.to_thread(waves.overview, channel_id)
    if data is None:
        await wave_history(target, channel_id, waves.DEFAULT_WINDOW, 0)
        return
    title = short(data["title"] or channel_id, 56)
    current, usual = data["current"], data["usual"]
    advice = ""
    if not data["collecting"]:
        status = "Сбор заявок на паузе"
    elif data["access_lost"]:
        status = "У бота нет доступа к заявкам"
        advice = "Проверь право бота приглашать пользователей в канал."
    elif not data["enabled"]:
        status = "Поиск волн выключен"
    elif data["active"]:
        if current > usual:
            status, advice = "⚡ Волна подтверждена", "Есть повод проверить TikTok."
        else:
            status = "↘ После волны темп снизился"
    elif usual is None:
        if data["live"] == 0 and not data["partial"]:
            status = "Свежих заявок нет"
        else:
            status, advice = "Темп пока не оценён", "Для сравнения нужны свежие замеры."
    elif current > usual:
        status, advice = "↗ Темп выше обычного", "Бот ещё проверяет, держится ли рост."
    else:
        status = "Волны сейчас нет"

    lines = [f"<b>{title}</b>", f"<b>{status}</b>"]
    rich = f"<h2>{title}</h2><h3>{status}</h3>"
    if advice:
        lines.append(advice)
        rich += f"<p>{advice}</p>"
    if current is not None:
        pace = f"<b>{number(current)}</b> уникальных за 2 мин"
        if usual is not None:
            pace += f" · обычно <b>{waves._label(usual)}</b>"
            if 0 < usual < current:
                ratio = waves._label(current / usual)
                if ratio != "1":
                    pace += f" · <b>×{ratio}</b>"
        stamp = _wave_stamp(data["latest_sample"]).strftime("%H:%M")
        lines.extend((pace, f"Замер на {stamp} · Израиль"))
        age = local_time(data["latest_sample"], stamp, relative=True)
        rich += f"<p>{pace}</p><footer>Последний замер {age}</footer>"

    if data["live"] is not None:
        live = data["live"]
        request_word = count_word(live, "заявка", "заявки", "заявок")
        period = (waves.clock_range(data["since"], data["until"]) + " · Израиль"
                  if data["partial"] else "за последние 15 мин")
        header = f"<b>{number(live)}</b> {request_word} по каналу {period}"
        lines.extend(("", header))
        rich += f"<hr/><p>{header}</p>"
        if data["sources"]:
            rows = [(short(" ".join(label.split()), 36), count) for label, count in data["sources"]]
            if data["others"]:
                rows.append(("Другие источники", data["others"]))
            lines.extend(f"{name} · <b>{number(count)}</b>" for name, count in rows)
            rich += '<table compact striped><tr><th>По чьим ссылкам</th><th>Заявки</th></tr>' + "".join(
                f'<tr><td>{name}</td><td align="right"><b>{number(count)}</b></td></tr>' for name, count in rows
            ) + "</table>"
            lines.append("Числа включают повторные заявки.")
            rich += "<footer>Числа включают повторные заявки.</footer>"
    elif data["collecting"] and not data["access_lost"]:
        lines.extend(("", "Заявки за последние 15 минут пока недоступны."))
        rich += "<hr/><p>Заявки за последние 15 минут пока недоступны.</p>"

    actions = [("📈 Волны за 24 часа", f"ca:waves:{channel_id}:{waves.DEFAULT_WINDOW}:0")]
    last = data["last_wave"]
    if last is not None:
        confirmed_at = _wave_stamp(waves._time(last.started_bucket + waves.signal_windows(last)))
        actions.append((f"Последняя волна · {confirmed_at:%d.%m %H:%M}", f"ca:wave:{last.id}:{channel_id}:0:0"))
    actions.extend(([("↻ Обновить", f"ca:wnow:{channel_id}"),
                     ("⚙ Настройки", f"ca:wconfig:{channel_id}:{waves.DEFAULT_WINDOW}")],
                    ("← К каналам", "ca:wlist:0")))
    markup = kb(*actions)
    for row in markup.inline_keyboard:
        for button in row:
            if button.text.startswith("↻"):
                button.style = "primary"
    await show(target, RichPanel("\n".join(lines), rich, markup=markup), markup)


async def wave_history(target, channel_id: int, minutes: int, page: int) -> None:
    if not channel_id:
        await wave_channels(target, 0)
        return
    data = await asyncio.to_thread(waves.history, channel_id, minutes, page, PAGE, include_live=False)
    page = data["page"]
    title = short(data['title'] or channel_id, 56)
    heading = "Архив волн" if data["archived"] else "📈 Волны заявок"
    lines = [f"<b>{heading}</b>", f"<b>{title}</b>", ""]
    current, usual = data["latest_unique"], data["usual"]
    if not data["archived"]:
        if not data["collecting"] or not data["enabled"]:
            lines.append("○ Сбор на паузе" if not data["collecting"] else "○ Поиск волн выключен")
        elif not data["available"]:
            lines.append("○ Нет свежих данных · проверь доступ к заявкам")
        elif current is not None:
            active = data["active"] and usual is not None and current > usual
            status = "⚡ Волна идёт" if active else "↘ Темп снизился" if data["active"] else "Сейчас"
            pace = f"<b>{status}</b> · {number(current)} чел. за 2 мин"
            if usual is not None:
                pace += f" · обычно {waves._label(usual)}"
                if usual and current > usual:
                    pace += f" · <b>×{waves._label(current / usual)}</b>"
            lines.append(pace)
        else:
            lines.append("○ Пока нет свежего замера")
    period = waves.clock_range(data["period_start"], data["period_end"])
    if data["trend"] and not data["archived"] and data["collecting"] and data["available"]:
        previous, latest, two_hours = data["trend"]
        lines.append(f"Заявки за 10 мин · {number(previous)} → <b>{number(latest)}</b>  ·  за 2 ч <b>{number(two_hours)}</b>")
    lines.extend(("", f"<b>Сводка за {waves.WINDOWS[minutes]}</b> · {period} (Израиль)"))
    total = data["period_requests"]
    if total is not None:
        volume = data["requests"]
        share = f" · {volume * 100 / total:.0f}%" if total else ""
        lines.extend((f"Заявки · <b>{number(total)}</b>  /  во время волн · <b>{number(volume)}</b>{share}",
                      waves.split_text(data["split"]),
                      f"Пик за 2 мин · <b>{number(data['peak'])}</b> чел."))
        lines.append("В заявках учтены повторы. Темп и пик считаются по людям.")
    else:
        lines.append("Итог за период недоступен.")
    summary_end = len(lines)
    lines.extend(("", f"<b>Волны за выбранное время</b> · {number(data['total'])}"))
    periods = [(f"{'✓ ' if value == minutes else ''}{label}", f"ca:waves:{channel_id}:{value}:0")
               for value, label in waves.WINDOWS.items()]
    buttons = [periods[-1:], periods[:2], periods[2:4]]
    if not data["archived"]:
        buttons.append([("◉ Сейчас", f"ca:wnow:{channel_id}"), ("⚙ Настройки", f"ca:wconfig:{channel_id}:{minutes}")])
    for item in data["rows"]:
        stamp = _wave_stamp(waves._time(item.started_bucket))
        ended = _wave_stamp(waves._time(item.through_bucket))
        marker = "⚡" if item.id == data["active_id"] else "›"
        volume = data["volumes"].get(item.id)
        amount = number(volume) if volume is not None else "—"
        word = count_word(volume or 0, "заявка", "заявки", "заявок")
        end_label = ended.strftime("%H:%M" if stamp.date() == ended.date() else "%d.%m %H:%M")
        lines.append(f"{marker} {stamp:%d.%m %H:%M}–{end_label} · <b>{amount}</b> {word}")
        buttons.append((f"{marker} {stamp:%d.%m %H:%M} · {amount} {word}", f"ca:wave:{item.id}:{channel_id}:{minutes}:{page}"))
    if any(waves._time(item.started_bucket) < data["period_start"] for item in data["rows"]):
        lines.append("Здесь учтена только часть волны в выбранном периоде. Полный итог — в её карточке.")
    if any(item.alert_level is None for item in data["rows"]):
        lines.append("Старые волны определялись по другим админам. Итоги периода включают весь канал.")
    buttons.append(pages(f"ca:waves:{channel_id}:{minutes}", page, data["total"]))
    timeline = data["timeline"]
    waves_end = len(lines)
    chart = ""
    if any(point.requests or point.peak for point in timeline):
        largest = max(point.requests or 0 for point in timeline)
        lines.extend(("", "<b>Динамика</b> · заявки / пик людей за 2 мин"))
        if largest:
            lines.append("Полная полоса — максимум заявок за один интервал в этом периоде.")
        chart_rows = ["<tr><th>Время</th><th>Заявки</th><th>Пик за 2 мин</th></tr>"]
        for point in timeline:
            start, end = _wave_stamp(point.start), _wave_stamp(point.end)
            requests = number(point.requests) if point.requests is not None else "—"
            peak = number(point.peak) if point.peak is not None else "—"
            interval, bar = f"{start:%H:%M}–{end:%H:%M}", ""
            if largest and point.requests is not None:
                width = 6
                filled = (point.requests * width + largest - 1) // largest
                bar = "▰" * filled + "▱" * (width - filled)
            display_bar = f"  {bar}" if bar else ""
            lines.append(f"<code>{interval}{display_bar}</code>  <b>{requests}</b> / {peak}")
            rich_bar = f"<code>{bar}</code>&nbsp;" if bar else ""
            chart_rows.append(f'<tr><td>{interval}</td><td align="right">{rich_bar}<b>{requests}</b></td>'
                              f'<td align="right">{peak}</td></tr>')
        chart = "<table compact striped>" + "".join(chart_rows) + "</table>"
        if largest:
            chart += "<footer>Полная полоса — максимум за один интервал в этом периоде.</footer>"
        if any(point.peak is None or point.requests is None for point in timeline):
            lines.append("«—» · нет данных")
            chart += "<footer>«—» · нет данных</footer>"
    buttons.append([("↻ Обновить", f"ca:waves:{channel_id}:{minutes}:{page}"),
                    ("← К архиву", "ca:warchive") if data["archived"] else ("← К каналам", "ca:wlist:0")])
    markup = kb(*buttons)
    for row in markup.inline_keyboard:
        for button in row:
            if button.callback_data == f"ca:waves:{channel_id}:{minutes}:0" and button.text.startswith("✓"):
                button.style = "primary"
    period_captions = {caption for caption, _ in periods}
    controls, rich_markup = _wave_controls(markup, lambda button: button.text in period_captions)
    rich = f"<h2>{heading}</h2>" + _wave_paragraphs(lines[1:summary_end]) + controls
    if chart:
        rich += ("<h3>Динамика</h3>" + chart if len(timeline) <= 10 else details("Динамика по времени", chart))
    rich += _wave_paragraphs(lines[summary_end:waves_end])
    await show(target, RichPanel("\n".join(lines), rich, markup=rich_markup), markup)


async def wave_details(target, wave_id: int, channel_id: int, minutes: int, page: int) -> None:
    item = await asyncio.to_thread(waves.episode, wave_id)
    if item.channel_id != channel_id:
        raise ValueError("Волна не найдена")
    status = {"quiet": "✓ Затихла", "settled": "✓ Темп стабилизировался", "disabled": "○ Мониторинг выключен",
              "coverage": "○ Сбор прервался", "scope": "○ Изменился учёт источников", "closed": "○ Канал закрыт"}.get(item.finished_reason, "● Активна")
    duration = (item.through_bucket - item.started_bucket) * 2
    observed = item.observed_buckets * 2
    text = (waves.episode_text(item) + f"\n\n<b>{status}</b> · окно наблюдения {duration} мин\n"
            f"▤ Получено заявок · <b>{number(item.requests_count)}</b>\n"
            f"↑ Пик · <b>{number(item.peak_count)}</b> уникальных за 2 мин")
    if observed < duration:
        text += f"\n◌ Данные есть за {observed} из {duration} мин"
    back = ("← К истории", f"ca:waves:{channel_id}:{minutes}:{page}") if minutes else ("← Сейчас", f"ca:wnow:{channel_id}")
    markup = kb(("↻ Обновить", f"ca:wave:{wave_id}:{channel_id}:{minutes}:{page}"), back)
    title, _, body = text.partition("\n")
    rich = f"<h2>{title}</h2>" + _wave_paragraphs(body.splitlines())
    await show(target, RichPanel(text, rich, markup=markup), markup)


async def projects(target, page: int) -> None:
    data = await asyncio.to_thread(svc.projects_page, page)
    page = data["page"]
    total_pages = max(1, (data["total"] + PAGE - 1) // PAGE)
    header = ("▤ <b>Статистика каналов</b>\n"
              f"Каналов: <b>{data['total']}</b>"
              + (f" · страница {page + 1}/{total_pages}" if total_pages > 1 else "") + "\n"
              "Каналы офферов · заявки и вступления считаются отдельно.")
    cards = []
    buttons = []
    for item in data["rows"]:
        cards.append(f"<b>{short(item['title'], 38)}</b>\n"
                     f"Заявителей: <b>{number(item['audience'])}</b>\n"
                     f"Вступивших: <b>{number(item['join_audience'])}</b>\n"
                     f"{_observation_label(item)}")
        buttons.append((str(item['title'])[:30], f"ca:project:{item['id']}"))
    if not cards:
        cards.append("Каналов пока нет. Добавь канал при создании оффера.")
    buttons.extend([pages("ca:projects", page, data["total"]),
                    [("↻ Обновить", f"ca:projects:{page}"), ("← К разделу", "ca:home")]])
    await show(target, header + "\n\n" + "\n\n".join(cards), kb(*buttons))


def _quality(report: dict) -> str:
    items = []
    if not report["events"] and not report["pending"]:
        items.append("Наблюдаемых событий канала пока нет")
    if report["pending"]:
        items.append(f"◌ Обрабатываем {report['pending']} событий")
    if report["unknown_events"]:
        items.append(f"Источник не определён: {report['unknown_events']} событий")
    if report["hidden_events"]:
        items.append(f"Есть скрытые ссылки: {report['hidden_events']} событий")
    unknown_links = report["missing_link_events"] - report["hidden_events"]
    if unknown_links:
        items.append(f"Ссылка не установлена: {unknown_links} событий")
    if report["incomplete_history"]:
        items.append(f"История неполная: наблюдения с {date(report['coverage_started_at'])}")
    if not items:
        items.append("✓ Источники и ссылки определены для учтённых событий")
    return "\n".join(items)


def _cross(value: int, uncertain: bool) -> str:
    if uncertain and not value:
        return "не выявлены · данные неполные"
    return f"не менее {number(value)}" if uncertain else number(value)


def _source_role(source: dict) -> str:
    return ("Траффер · создатель ссылки" if source.get("mixed_roles") else
            {"admin": "Создатель ссылки", "worker": "Траффер", "bot": "Бот"}.get(source["kind"], "Источник"))


def _allocation_note(report: dict) -> str:
    notes = []
    if report["current_unknown"]:
        notes.append(f"! Без текущего источника: <b>{number(report['current_unknown'])}</b> чел.")
    if report["unknown_events"]:
        notes.append("! Часть источников неизвестна: показаны подтверждённые пересечения.")
    if report["pending"]:
        notes.append(f"◌ В обработке: {number(report['pending'])} событий; итог может измениться.")
    if report["incomplete_history"]:
        notes.append("! Наблюдение началось после запуска: учтена доступная история.")
    if report.get("collection_was_paused") or report.get("had_access_gaps"):
        notes.append("! Были перерывы сбора. Показаны полученные события.")
    return "\n".join(notes)


def _observation_label(report: dict) -> str:
    status = report.get("observation_status", "unknown")
    return {"collecting": "● Сбор статистики продолжается",
            "no_rights": "⊘ Сбор приостановлен: нет админки",
            "disabled": "○ Сбор статистики выключен",
            "unknown": "◌ Права бота ещё не подтверждены"}[status]


async def project(target, offer_id: int, page: int = 0) -> None:
    report = await asyncio.to_thread(svc.project_report, offer_id, source_page=page, source_size=SOURCE_PAGE,
                                   event_kind=_STAT_KIND.get(), include_links=False,
                                   include_link_crossings=False)
    offer_id = report["channel_id"]
    page = report["source_page"]
    sources = report["sources"]
    subscriber = report["billing_basis"] == "subscriber"
    heading = "Уникальных вступивших" if subscriber else "Уникальных заявителей"
    body = (
        f"▤ <b>{'Вступления' if subscriber else 'Заявки'} по админам</b>\n"
        f"{short(report['title'], 55)}\n"
        f"{_observation_label(report)}\n\n"
        f"{heading}: <b>{number(report['audience'])}</b>\n"
        f"Без текущего источника: <b>{number(report['current_unknown'])}</b>\n"
        f"Пересекались между источниками: <b>{_cross(report['source_crossings'], report['unknown_events'] > 0)}</b>\n\n"
        f"<b>Админы и источники"
        + (f" · {page + 1}/{(report['sources_total'] + SOURCE_PAGE - 1) // SOURCE_PAGE}" if report["sources_total"] > SOURCE_PAGE else "")
        + "</b>\n"
    )
    buttons = [[("Заявки" if subscriber else "✓ Заявки", f"ca:project:{offer_id}:0:r"),
                ("✓ Вступления" if subscriber else "Вступления", f"ca:project:{offer_id}:0:j")]]
    labels = await asyncio.to_thread(svc.source_names, sources)
    for source in sources:
        label = labels[(source["kind"], source["id"])]
        body += (f"\n<b>{short(label, 32)}</b>\n"
                 f"Сейчас: <b>{number(source['current'])}</b> уникальных\n"
                 f"← Пришло: <b>{number(source['incoming'])}</b>\n"
                 f"→ Ушло: <b>{number(source['outgoing'])}</b>\n")
        if source["unattributed"]:
            body += f"? Текущий источник неизвестен: {number(source['unattributed'])}\n"
        buttons.append((f"{str(label)[:22]} · {number(source['current'])}",
                        f"ca:source:{offer_id}:{source['kind']}:{source['id']}"))
    if not sources:
        body += "\nОпределённых источников пока нет.\n"
    body += ("\nПришедшие от других уже входят в «Сейчас».\n"
             f"Источник — по {'последнему вступлению' if subscriber else 'последней заявке'}.\n")
    notes = _allocation_note(report)
    if notes:
        body += f"\n{notes}\n"
    body += f"\nПоследнее событие: {date(report['last_event_at'])}"
    if subscriber:
        body += ("\nВступившие — за период наблюдения; это не число участников канала сейчас. "
                 "Финансовый зачёт — в основной статистике.")
    if not report["is_open"] and report["pending"]:
        body += "\n\nФинальный отчёт формируется; очередь ещё не обработана."
    buttons.extend([
        pages(f"ca:project:{offer_id}", page, report["sources_total"], SOURCE_PAGE),
        [("▤ Активность", f"ca:activity:{offer_id}:today"),
         ("→ Ссылки", f"ca:links:{offer_id}:0")],
        [("⇄ Пересечения", f"ca:cross:{offer_id}:sources:0"),
         ("ⓘ Как считаем", f"ca:quality:{offer_id}")],
        [("↻ Обновить", f"ca:project:{offer_id}:{page}"), ("← Каналы", "ca:projects:0")],
    ])
    if can(target, "channel_admins.export"):
        buttons.insert(-1, ("↑ CSV событий", f"ca:export:project:{offer_id}"))
    await show(target, body, kb(*buttons))


async def activity(target, offer_id: int, period: str) -> None:
    report = await asyncio.to_thread(svc.activity_report, offer_id, period, event_kind=_STAT_KIND.get())
    offer_id = report["channel_id"]
    unit = "вступлений" if report["billing_basis"] == "subscriber" else "заявок"
    body = (
        f"▤ <b>Активность · {h(report['period_label'])}</b>\n"
        f"{short(report['title'], 38)}\nКанал <code>{offer_id}</code>\n"
        f"С: {report['period_start_local']:%d.%m.%Y %H:%M}\n"
        f"По: {report['period_end_local']:%d.%m.%Y %H:%M}\n"
        f"Время: {h(report['period_timezone'])}\n\n"
        f"Уникальных людей: <b>{number(report['audience'])}</b>\n"
        f"Событий {unit}: <b>{report['events']}</b>\n"
        f"Между источниками: {_cross(report['source_crossings'], report['unknown_events'] > 0)}\n"
        f"Между ссылками: {_cross(report['link_crossings'], report['missing_link_events'] > 0)}\n\n"
        "Последний источник здесь определяется только среди событий выбранного периода. "
        "Итог канала смотрите в основной карточке.\n\n"
        f"{_quality(report)}"
    )
    if report["sources"]:
        body += "\n\n<b>Источники</b>\n"
        labels = await asyncio.to_thread(svc.source_names, report["sources"])
        for row in report["sources"]:
            label = labels[(row["kind"], row["id"])]
            role = " · траффер и создатель" if row.get("mixed_roles") else ""
            body += (f"\n{short(label, 36)}{role}\n"
                     f"Сейчас: {number(row['current'])} · событий: {number(row['events'])}\n")
    if report["sources_total"] > len(report["sources"]):
        body += f"Ещё источников: {report['sources_total'] - len(report['sources'])}. Полный список — в карточке канала."
    await show(target, body, kb(
        [("✓ Сегодня" if period == "today" else "Сегодня", f"ca:activity:{offer_id}:today"),
         ("✓ Неделя" if period == "week" else "Неделя", f"ca:activity:{offer_id}:week"),
         ("✓ Месяц" if period == "month" else "Месяц", f"ca:activity:{offer_id}:month")],
        [("↻ Обновить", f"ca:activity:{offer_id}:{period}"),
         ("← К статистике", f"ca:project:{offer_id}:0")],
    ))


async def source(target, offer_id: int, kind: str, source_id: int) -> None:
    detail = await asyncio.to_thread(svc.source_details, offer_id, kind, source_id,
                                   event_kind=_STAT_KIND.get(), include_credited=False)
    kind, source_id = detail["kind"], int(detail["id"])
    report = detail["report"]
    offer_id = report["channel_id"]
    label = await asyncio.to_thread(svc.source_label, kind, source_id)
    subscriber = report["billing_basis"] == "subscriber"
    unit = "вступлений" if subscriber else "заявок"
    body = (
        f"◎ <b>{short(label, 38)}</b>\n{_source_role(detail)}\n"
        f"{short(report['title'], 45)}\n"
        f"{_observation_label(report)}\n\n"
        f"<b>Сейчас: {number(detail['current'])} уникальных</b>\n"
        f"├ Без известных пересечений: <b>{number(detail['exclusive_current'])}</b>\n"
        f"└ Пришло от других: <b>{number(detail['incoming'])}</b>\n\n"
        f"→ Ушло к другим: <b>{number(detail['outgoing'])}</b>\n"
        f"? Текущий источник неизвестен: <b>{number(detail['unattributed'])}</b>\n\n"
        "<b>Проверка итога</b>\n"
        f"Всего обращались к источнику: <b>{number(detail['audience'])}</b>\n"
        f"Сейчас: {number(detail['current'])}\n"
        f"У других: {number(detail['outgoing'])}\n"
        f"Без источника: {number(detail['unattributed'])}\n"
        f"Итого: <b>{number(detail['audience'])}</b>\n\n"
        "<b>Как понимать переходы</b>\n"
        "Пришло — сейчас здесь, раньше были у другого источника; вернувшиеся тоже входят. "
        "Ушло — раньше были здесь, сейчас у другого. В каждой цифре человек считается один раз.\n\n"
        f"<b>История {unit}</b>\n"
        f"Получено событий: {number(detail['events'])}\n"
        f"Повторных: {number(detail['events'] - detail['audience'])}\n"
        f"С другими источниками: {_cross(detail['external_crossings'], report['unknown_events'] > 0)}\n"
        f"Между своими ссылками: {_cross(detail['inside_crossings'], detail['missing_link_events'] > 0)}\n"
        f"Полных ссылок: {number(detail['links'])}\n"
    )
    if detail["missing_link_events"]:
        body += ("Часть ссылок скрыта или отсутствует. При известном создателе "
                 "это не мешает считать уникальных людей по источникам.\n")
    notes = _allocation_note(report)
    if notes:
        body += f"\n{notes}\n"
    body += f"\nПоследнее событие канала: {date(report['last_event_at'])}"
    if subscriber:
        body += "\nЗдесь учтены вступления за период наблюдения, а не участники канала сейчас."
    actions = [("⇄ От кого пришли · к кому ушли", f"ca:flows:{offer_id}:{kind}:{source_id}:0"),
               [("→ Ссылки источника", f"ca:sl:{offer_id}:{kind}:{source_id}:0"),
                ("⇄ Свои ссылки", f"ca:cross:{offer_id}:inside:0:{kind}:{source_id}")],
               ("⇄ Между источниками", f"ca:cross:{offer_id}:sources:0")]
    if kind == "admin":
        actions.append(("◎ Каналы и роли", f"ca:person:{source_id}"))
    actions.extend([[("↻ Обновить", f"ca:source:{offer_id}:{kind}:{source_id}"),
                     ("← К статистике", f"ca:project:{offer_id}:0")]])
    await show(target, body, kb(*actions))


async def transfers(target, offer_id: int, kind: str, source_id: int, page: int) -> None:
    report = await asyncio.to_thread(svc.project_report, offer_id, event_kind=_STAT_KIND.get(),
        source_filter=(kind, source_id), pairs_kind="transfers", pairs_page=page, include_links=False,
        include_source_crossings=False, include_link_crossings=False, include_current_unknown=False)
    offer_id = report["channel_id"]
    detail = next(iter(report["sources"]), None)
    if detail is None:
        raise ValueError("Источник не найден в канале")
    kind, source_id, page = detail["kind"], detail["id"], report["transfers_page"]
    label = await asyncio.to_thread(svc.source_label, kind, source_id)
    labels = await asyncio.to_thread(svc.source_labels, [row["key"] for row in report["transfers"]])
    body = (f"⇄ <b>Переходы между источниками</b>\n{short(label, 38)}\nКанал <code>{offer_id}</code>\n\n"
            f"Сейчас: <b>{number(detail['current'])}</b>\n"
            f"← Пришло от других: <b>{number(detail['incoming'])}</b>\n"
            f"→ Ушло к другим: <b>{number(detail['outgoing'])}</b>\n\n")
    for row in report["transfers"]:
        body += (f"<b>{short(labels.get(row['key'], row['key']), 38)}</b>\n"
                 f"← От него, сейчас здесь: <b>{number(row['incoming'])}</b>\n"
                 f"→ К нему, сейчас у него: <b>{number(row['outgoing'])}</b>\n")
        if row["elsewhere"]:
            body += f"Уже у третьих источников: {number(row['elsewhere'])}\n"
        if row["unknown"]:
            body += f"Текущий источник неизвестен: {number(row['unknown'])}\n"
        body += "\n"
    if not report["transfers"]:
        body += "Подтверждённых пересечений с другими источниками нет.\n\n"
    body += ("Показано текущее распределение общих людей. Промежуточные переходы и возвраты "
             "не увеличивают итог. Один человек мог побывать у нескольких источников: "
             "строки по именам не складываются, общий итог сверху уже без дублей.")
    if report["unknown_events"]:
        body += "\n\n! Часть источников неизвестна; показаны только подтверждённые пересечения."
    await show(target, body, kb(
        pages(f"ca:flows:{offer_id}:{kind}:{source_id}", page, report["transfers_total"]),
        [("↻ Обновить", f"ca:flows:{offer_id}:{kind}:{source_id}:{page}"),
         ("← К источнику", f"ca:source:{offer_id}:{kind}:{source_id}")]))


async def people(target, state: FSMContext, mode: str, page: int) -> None:
    query = str((await state.get_data()).get("ca_query") or "")
    data = await asyncio.to_thread(svc.people_page, page, query=query, mode=mode)
    page = data["page"]
    label = {"all": "Все", "current": "Действующие", "former": "Без текущей роли",
             "creator": "Создатели без подтверждённой роли", "bots": "Боты"}.get(mode, "Все")
    body = f"◎ <b>Администраторы · {label}</b>\n"
    if query:
        body += f"Поиск: <code>{short(query, 34)}</code>\n"
    body += f"Найдено: <b>{data['total']}</b>"
    if data["total"] > PAGE:
        body += f" · страница {page + 1} из {(data['total'] + PAGE - 1) // PAGE}"
    body += "\n\n"
    buttons = []
    for person in data["rows"]:
        name = person["name"] or ("@" + person["username"] if person["username"] else str(person["id"]))
        body += (f"{'✓' if person['current'] else '○'} {short(name, 36)}\n"
                 f"ID <code>{person['id']}</code>\n\n")
        buttons.append((str(name)[:24], f"ca:person:{person['id']}"))
    if not data["rows"]:
        body += "Нет записей для выбранного фильтра."
    buttons.extend([
        pages(f"ca:people:{mode}", page, data["total"]),
        [("✓ Все" if mode == "all" else "○ Все", "ca:people:all:0"),
         ("✓ Действующие" if mode == "current" else "○ Действующие", "ca:people:current:0")],
        [("✓ Без текущей роли" if mode == "former" else "○ Без текущей роли", "ca:people:former:0"),
         ("✓ Создатели" if mode == "creator" else "○ Создатели", "ca:people:creator:0")],
        ("✓ Боты" if mode == "bots" else "○ Боты", "ca:people:bots:0"),
        [("⌕ Поиск", "ca:search"), ("× Сбросить поиск", "ca:search_clear")],
        ("← К разделу", "ca:home"),
    ])
    await show(target, body, kb(*buttons))


async def person(target, user_id: int, page: int = 0) -> None:
    data = await asyncio.to_thread(svc.person_card, user_id, page)
    page = data["project_page"]
    name = data["name"] or ("@" + data["username"] if data["username"] else f"ID {user_id}")
    body = (f"◎ <b>{short(name, 38)}</b>\n"
            f"ID: <code>{user_id}</code>\n"
            f"Username: {('@' + h(data['username'])) if data['username'] else '—'}\n"
            f"Тип: {'бот' if data['is_bot'] else 'пользователь' if data['is_bot'] is False else 'не определён'}\n"
            f"Первое наблюдение: {date(data['first_seen'])}\n"
            f"Последнее наблюдение: {date(data['last_seen'])}\n")
    activity = data["activity"]
    body += "\n📊 <b>По всем каналам · за всё время</b>\n"
    if activity is None:
        body += "Статистика временно недоступна. Нажмите «Обновить карточку».\n"
    else:
        body += (f"Заявок: <b>{number(activity['requests'])}</b> · людей: {number(activity['request_people'])}\n"
                 f"Вступлений: <b>{number(activity['joins'])}</b> · людей: {number(activity['join_people'])}\n")
        if activity["first"]:
            body += f"Первое событие: {date(activity['first'])}\nПоследнее: {date(activity['last'])}\n"
        else:
            body += "По данным бота событий пока нет.\n"
    body += ("Каталог ссылок временно недоступен.\n" if data["known_links"] is None else
             f"Полных ссылок в каталоге: <b>{number(data['known_links'])}</b>\n")
    body += "\n▸ <b>Каналы и роли</b>\n"
    for role in data["roles"]:
        body += _person_role_text(role) + "\n"
    if data["roles_total"] is None:
        body += "Сведения о ролях временно недоступны.\n"
    elif data["roles_total"] > len(data["roles"]):
        body += f"Ещё каналов с ролью: {data['roles_total'] - len(data['roles'])}.\n"
    elif not data["roles"]:
        body += (
            "Исторический статус подтверждён; канал и текущая роль в этой базе пока неизвестны.\n"
            if data["confirmed"] else
            "Права администратора пока не подтверждены.\n"
        )
    if data["projects"]:
        body += f"\n<b>Каналы с событиями · {data['projects_total']}</b>"
        if data["projects_total"] > data["project_size"]:
            body += f" · {page + 1}/{(data['projects_total'] + data['project_size'] - 1) // data['project_size']}"
        body += "\nОбщая история заявок и вступлений.\n"
        for item in data["projects"]:
            body += (f"{_person_channel_label(item['title'], item['offer_id'])}\n"
                     f"Людей: {number(item['audience'])} · событий: {number(item['events'])}\n"
                     f"Заявок: {number(item['request_events'])} · вступлений: {number(item['join_events'])}\n")
    buttons = [(f"▤ {r['title'] or r['offer_id']}",
                f"ca:source:{r['offer_id']}:{r['kind']}:{r['source_id']}:{'r' if r['event_kind'] == 'request' else 'j'}")
               for r in data["projects"]]
    buttons.extend([pages(f"ca:person:{user_id}", page, data["projects_total"]),
                    [("▸ Все каналы и роли", f"ca:roles:{user_id}:0"),
                     ("≡ История прав", f"ca:history:{user_id}:0")]])
    if data["known_links"]:
        buttons.append(("↗ Где замечены ссылки", f"ca:personlinks:{user_id}:0"))
    buttons.append([("↻ Обновить карточку", f"ca:person:{user_id}:{page}"),
                    ("← К списку", "ca:people:all:0")])
    await show(target, body, kb(*buttons))


def _person_channel_label(title, channel_id: int) -> str:
    return f"{short(title, 38) or 'Канал'} · <code>{channel_id}</code>"


def _role_name(value: str) -> str:
    return short({"creator": "Владелец", "administrator": "Администратор"}.get(value, value), 25)


def _person_role_text(role: dict) -> str:
    before = f"Впервые замечен с ролью: {date(role['first_seen'])}"
    after = (f"Последнее подтверждение: {date(role['last_seen'])}" if role["current"] else
             f"Снятие замечено: {date(role['removed_at'])}")
    return (f"{'✓' if role['current'] else '○'} {_person_channel_label(role['title'], role['channel_id'])}\n"
            f"{_role_name(role['role'])} · {'действует' if role['current'] else 'бывшая роль'}\n"
            f"{before}\n{after}\n")


async def person_roles(target, user_id: int, page: int = 0) -> None:
    data = await asyncio.to_thread(svc.person_roles_page, user_id, page)
    page = data["page"]
    body = f"▸ <b>Каналы и роли</b> · ID <code>{user_id}</code>\nВсего: <b>{data['total']}</b>\n\n"
    buttons = []
    for role in data["rows"]:
        body += _person_role_text(role) + "\n"
        buttons.append((f"▸ {role['channel_id']}", f"ca:channel:{role['channel_id']}:0"))
    if not data["rows"]:
        body += "Каналов с подтверждённой ролью пока нет."
    buttons.extend([pages(f"ca:roles:{user_id}", page, data["total"]),
                    ("← К карточке", f"ca:person:{user_id}:0")])
    await show(target, body, kb(*buttons))


async def person_links(target, user_id: int, page: int = 0) -> None:
    data = await asyncio.to_thread(svc.person_link_channels, user_id, page)
    body = f"↗ <b>Где замечены ссылки</b> · ID <code>{user_id}</code>\nКаналов: <b>{data['total']}</b>\n\n"
    buttons = []
    for item in data["rows"]:
        cid = item["channel_id"]
        body += (f"{_person_channel_label(item['title'], cid)}\n"
                 f"Ссылок: <b>{number(item['links'])}</b>\n"
                 f"Впервые: {date(item['first_seen'])}\nПоследний раз: {date(item['last_seen'])}\n\n")
        if item["has_card"]:
            buttons.append((f"▸ {item['title'] or cid}", f"ca:channel:{cid}:0"))
    if not data["rows"]:
        body += "В каталоге пока нет ссылок этого человека."
    buttons.extend([pages(f"ca:personlinks:{user_id}", data["page"], data["total"]),
                    ("← К карточке", f"ca:person:{user_id}:0")])
    await show(target, body, kb(*buttons))


async def channels(target, page: int) -> None:
    data = await asyncio.to_thread(svc.channels_page, page)
    page = data["page"]
    body = f"▸ <b>Каналы</b>\n\nКаналов: <b>{data['total']}</b>"
    if data["total"] > PAGE:
        body += f" · страница {page + 1} из {(data['total'] + PAGE - 1) // PAGE}"
    body += "\n\n"
    buttons = []
    for row in data["rows"]:
        status = "!" if row["error"] else "●" if row["observation_status"] == "collecting" else "○"
        body += (f"{status} <b>{short(row['title'] or row['id'], 38)}</b>\n"
                 f"Заявителей: <b>{number(row['applicants'])}</b>\n"
                 f"Вступивших: <b>{number(row['joined_people'])}</b>\n"
                 f"Ролей: {number(row['admins'])}\n"
                 f"Проверка: {date(row['last_scan'])}\n\n")
        buttons.append((str(row["title"] or row["id"])[:24], f"ca:channel:{row['id']}"))
    if not data["rows"]:
        body += "Каналы пока не наблюдались."
    buttons.extend([pages("ca:channels", page, data["total"]),
                    [("↻ Обновить", f"ca:channels:{page}"), ("← К разделу", "ca:home")]])
    await show(target, body, kb(*buttons))


async def channel(target, channel_id: int, page: int = 0, *, note: str = "") -> None:
    data = await asyncio.to_thread(svc.channel_card, channel_id, page)
    page = data["page"]
    body = ((f"◌ {h(note)}\n\n" if note else "") +
            f"▸ <b>{short(data['title'] or channel_id, 38)}</b>\n"
            f"ID: <code>{channel_id}</code>\n"
            f"{_observation_label(data)}\n\n"
            f"<b>Заявки за время наблюдения</b>\n"
            f"Уникальных заявителей: <b>{number(data['applicants'])}</b>\n"
            f"Получено заявок: {number(data['requests'])}\n\n"
            f"<b>Вступления за время наблюдения</b>\n"
            f"Уникальных вступивших: <b>{number(data['joined_people'])}</b>\n"
            f"Получено событий: {number(data['joins'])}\n\n"
            f"<b>Проверка администраторов</b>\n"
            f"Последняя попытка: {date(data['last_scan'])}\n"
            f"Последняя успешная: {date(data['last_success'])}\n"
            f"Наблюдение с: {date(data['first_seen'])}\n"
            f"Людей: <b>{data['human_admins']}</b>\n"
            f"Ботов: <b>{data['bot_admins']}</b>\n")
    if data.get("collection_was_paused") or data.get("had_access_gaps"):
        body += "\n! Были перерывы сбора. Показаны полученные события.\n"
    if data["error"]:
        body += f"\n! Последняя проверка не удалась: {h(data['error'][:180])}\nПодтверждённые ранее роли сохранены.\n"
    body += f"\n<b>Администраторы по последним наблюдениям · {data['roles_total']}</b>\n"
    if data["roles_total"] > PAGE:
        body += f"Страница {page + 1} из {(data['roles_total'] + PAGE - 1) // PAGE}\n"
    buttons = []
    for item in data["roles"]:
        name = item["name"] or item["username"] or str(item["id"])
        body += (f"{'◎ ' if item['is_bot'] else ''}{short(name, 36)}\n"
                 f"{short(item['role'], 32)} · ID <code>{item['id']}</code>\n\n")
        buttons.append((str(name)[:24], f"ca:person:{item['id']}"))
    if not data["roles"]:
        body += "Пока нет подтверждённого списка."
    buttons.append(pages(f"ca:channel:{channel_id}", page, data["roles_total"]))
    buttons.append(("▤ Статистика заявок и вступлений", f"ca:project:{channel_id}:0"))
    if is_owner(getattr(getattr(target, "from_user", None), "id", None)):
        buttons.append(("📈 Волны заявок", f"ca:waves:{channel_id}:{waves.DEFAULT_WINDOW}:0"))
    if can(target, "channel_admins.manage"):
        buttons.append(("↻ Проверить канал", f"ca:scan:{channel_id}"))
        if data["unresolved_events"]:
            buttons.append(("→ Назначить внешние источники", f"ca:unresolved:{channel_id}:0"))
    buttons.append([("↻ Обновить", f"ca:channel:{channel_id}:{page}"),
                    ("← К каналам", "ca:channels:0")])
    await show(target, body, kb(*buttons))


async def unresolved(target, channel_id: int, page: int) -> None:
    data = await asyncio.to_thread(svc.unresolved_source_page, channel_id, page)
    page = data["page"]
    body = (f"→ <b>Источники без проекта</b> · канал {channel_id}\n\n"
            "При нескольких активных проектах бот не угадывает назначение. "
            "Выбранная связь действует только для будущих событий.\n\n")
    buttons = []
    for row in data["rows"]:
        actor = (await asyncio.to_thread(svc.source_label, row["kind"], row["source_id"])
                 if row["source_id"] is not None else "Источник не определён")
        code = f" · <code>{h(row['code'][:30])}</code>" if row["code"] else ""
        quality_caption = {"exact": "полная", "hidden": "скрыта",
                           "unknown": "неизвестна"}.get(row["quality"], "неизвестна")
        body += (f"{short(actor, 36)}{code}\n"
                 f"Событий: {number(row['events'])}\n"
                 f"Ссылка: {quality_caption}\n\n")
        if row["code"] or (row["kind"] in {"admin", "bot"} and row["source_id"] is not None):
            buttons.append((f"Назначить · {str(actor)[:20]}", f"ca:assign:{row['event_id']}:0"))
    if not data["rows"]:
        body += "Неоднозначных источников сейчас нет."
    buttons.extend([pages(f"ca:unresolved:{channel_id}", page, data["total"]),
                    ("← К каналу", f"ca:channel:{channel_id}:0")])
    await show(target, body, kb(*buttons))


async def assign(target, event_id: int, page: int) -> None:
    data = await asyncio.to_thread(svc.assignment_choices, event_id, page)
    page = data["page"]
    actor = (await asyncio.to_thread(svc.source_label, data["kind"], data["source_id"])
             if data["source_id"] is not None else "Источник не определён")
    body = (f"→ <b>Назначить внешний источник</b>\n"
            f"Канал <code>{data['channel_id']}</code>\n{short(actor, 38)}\n"
            f"Код ссылки: {('<code>' + short_code(data['code']) + '</code>') if data['code'] else 'неизвестен'}\n\n"
            "Выберите проект и область назначения. Ссылка относится только к этому коду; "
            "создатель — ко всем его ссылкам без отдельного назначения. "
            "Ранее полученные события и закрытые итоги не меняются.\n\n")
    buttons = []
    for offer in data["offers"]:
        body += (f"#{offer['id']} · {short(offer['title'], 36)}\n"
                 f"Учёт: {'подписчики' if offer['billing_basis'] == 'subscriber' else 'заявки'}\n")
        row = []
        if data["code"] and data["quality"] == "exact":
            row.append((f"→ Ссылку → #{offer['id']}",
                        f"ca:asave:{event_id}:link:{offer['id']}"))
        if data["kind"] in {"admin", "bot"} and data["source_id"] is not None:
            row.append((f"◎ Создателя → #{offer['id']}",
                        f"ca:asave:{event_id}:source:{offer['id']}"))
        if row:
            buttons.append(row)
    if not data["offers"]:
        body += "Сейчас нет действующих проектов этого канала."
    buttons.extend([pages(f"ca:assign:{event_id}", page, data["total"]),
                    ("← К источникам", f"ca:unresolved:{data['channel_id']}:0")])
    await show(target, body, kb(*buttons))


async def history(target, user_id: int, page: int) -> None:
    def load():
        with session() as s:
            row, channel = ChannelAdminRoleHistory, svc.ChannelAdminChannel
            filters = (row.user_tg_id == int(user_id), svc.channel_in_admin_scope(row.channel_id))
            total = int(s.scalar(select(func.count()).select_from(row).where(*filters)) or 0)
            actual_page = max(0, min(int(page), max(0, (total - 1) // PAGE)))
            rows = s.execute(select(row.channel_id, channel.title, row.old_role, row.new_role, row.changed_at)
                .outerjoin(channel, channel.channel_id == row.channel_id).where(*filters)
                .order_by(row.changed_at.desc(), row.id.desc()).limit(PAGE).offset(actual_page * PAGE)).all()
            return total, actual_page, rows
    total, page, rows = await asyncio.to_thread(load)
    body = f"≡ <b>История прав</b> · ID {user_id}\nЗаписей: <b>{total}</b>"
    if total > PAGE:
        body += f" · страница {page + 1} из {(total + PAGE - 1) // PAGE}"
    body += "\n\n"
    for cid, title, before, after, when in rows:
        body += (f"{_person_channel_label(title, cid)}\n{date(when)}\n"
                 f"{_role_name(before or '—')} → {_role_name(after or 'снят')}\n\n")
    if not rows:
        body += "Изменений пока нет."
    await show(target, body, kb(pages(f"ca:history:{user_id}", page, total),
                                ("← К карточке", f"ca:person:{user_id}")))


async def links(target, offer_id: int, page: int, *, source_kind: str = "",
                source_id: int | None = None) -> None:
    report = await asyncio.to_thread(svc.project_report, offer_id, link_page=page, event_kind=_STAT_KIND.get(),
        include_sources=False, include_source_crossings=False, include_link_crossings=False,
        include_current_unknown=False,
        link_source_filter=(source_kind, int(source_id)) if source_id is not None else None)
    offer_id = report["channel_id"]
    page = report["link_page"]
    chosen = report["links"]
    identities = await asyncio.to_thread(svc.link_identities, offer_id,
                                         [item["code"] for item in chosen])
    body = (f"→ <b>Полные ссылки {'источника' if source_id is not None else 'канала'}"
            f" · канал {offer_id}</b>\n")
    if report["links_total"] > PAGE:
        body += f"Страница {page + 1} из {(report['links_total'] + PAGE - 1) // PAGE}\n"
    body += "\n"
    buttons = []
    for item in chosen:
        identity = identities.get(item["code"], {})
        code = item["code"]
        body += (f"<code>{short_code(code)}</code>\n"
                 f"Сейчас: {number(item['current'])}\n"
                 f"Аудитория: {number(item['audience'])}\n"
                 f"Событий: {number(item['events'])}\n\n")
        if identity.get("ref"):
            buttons.append((f"→ {code[-18:]}", f"ca:link:{offer_id}:{identity['ref']}"))
    if not chosen:
        body += "Полных ссылок с событиями пока нет.\n"
    if report["source_missing_link_events"]:
        body += (f"\n! Ссылка не установлена для {report['source_missing_link_events']} "
                 "событий этой области. Их нельзя отнести к конкретному URL.")
    if source_id is not None:
        body += "\nПоказатели здесь относятся к выбранному источнику; карточка ссылки показывает весь канал."
    if source_id is None:
        prefix = f"ca:links:{offer_id}"
        back = f"ca:project:{offer_id}:0"
    else:
        prefix = f"ca:sl:{offer_id}:{source_kind}:{source_id}"
        back = f"ca:source:{offer_id}:{source_kind}:{source_id}"
    buttons.extend([pages(prefix, page, report["links_total"]), ("← Назад", back)])
    await show(target, body, kb(*buttons))


async def link(target, offer_id: int, ref: str) -> None:
    code = await asyncio.to_thread(svc.code_from_ref, offer_id, ref)
    detail = await asyncio.to_thread(svc.link_details, offer_id, code, event_kind=_STAT_KIND.get())
    report = detail["report"]
    offer_id = report["channel_id"]
    identity = detail["identity"]
    url = str(identity["url"] or "")
    link_text = (f'<a href="{h(url)}">Открыть ссылку</a>\n'
                 if url.startswith(("https://t.me/", "http://t.me/")) else "")
    body = (
        f"→ <b>{short(identity['name'] or 'Ссылка', 38)}</b>\n"
        f"Канал <code>{offer_id}</code>\n"
        f"{link_text}<code>{short_code(url, 42)}</code>\n\n"
        f"<b>Сейчас закреплено: {number(detail['current'])}</b>\n"
        f"Аудитория ссылки: <b>{detail['audience']}</b> человек\n"
        f"Событий: <b>{detail['events']}</b>\n"
        f"Людей с пересечениями других полных ссылок: <b>{detail['crossing_people']}</b>\n"
    )
    for other, count in detail["pairs"][:3]:
        body += f"⇄ <code>{short_code(other)}</code>\n{number(count)} человек\n"
    body += (f"\nСостояние: {'отозвана' if identity['revoked'] else 'действует' if identity['revoked'] is False else 'неизвестно'}"
             f"\nСрез: {date(report['last_event_at'])}")
    if report["missing_link_events"]:
        body += "\n! Часть ссылок скрыта или отсутствует; все пересечения установить нельзя."
    buttons = []
    if identity["creator_id"]:
        buttons.append(("◎ Создатель", f"ca:person:{identity['creator_id']}"))
    buttons.extend([[("⇄ Пересечения", f"ca:cross:{offer_id}:links:0"),
                     ("▤ Статистика", f"ca:project:{offer_id}:0")],
                    [("↻ Обновить", f"ca:link:{offer_id}:{ref}"),
                     ("← Ссылки", f"ca:links:{offer_id}:0")]])
    await show(target, body, kb(*buttons))


async def crossings(target, offer_id: int, mode: str, page: int,
                    source_kind: str = "", source_id: int | None = None) -> None:
    inside = (source_kind, int(source_id)) if mode == "inside" and source_id is not None else None
    report = await asyncio.to_thread(
        svc.crossings_page, offer_id, mode, page,
        event_kind=_STAT_KIND.get(), inside_source=inside,
    )
    offer_id = report["channel_id"]
    pairs = report["pairs"]
    shown = pairs[:PAGE]
    title = "источниками" if mode == "sources" else "своими ссылками" if mode == "inside" else "ссылками"
    if mode == "inside" and inside:
        source_caption = await asyncio.to_thread(svc.source_label, source_kind, int(source_id))
    else:
        source_caption = ""
    count = report["crossings"]
    uncertain = report["uncertain_events"]
    body = (f"⇄ <b>Пересечения между {title}</b>\nКанал <code>{offer_id}</code>\n"
            + (f"Источник: {short(source_caption, 38)}\n" if source_caption else "") + "\n"
            f"Людей с доказанным пересечением: <b>{_cross(count, uncertain > 0)}</b>\n\n")
    labels = (await asyncio.to_thread(svc.source_labels,
              [key for pair in shown for key in (pair["left"], pair["right"])])) if mode == "sources" else {}
    for pair in shown:
        if mode == "sources":
            body += (f"{short(labels.get(pair['left'], pair['left']), 38)}\n"
                     f"⇄ {short(labels.get(pair['right'], pair['right']), 38)}\n"
                     f"{number(pair['people'])} человек\n\n")
        else:
            body += (f"<code>{short_code(pair['left'])}</code>\n"
                     f"⇄ <code>{short_code(pair['right'])}</code>\n"
                     f"{number(pair['people'])} человек\n\n")
    if not shown:
        body += "Доказанных пар пока нет.\n\n"
    if uncertain:
        body += "! Некоторые источники или ссылки неизвестны; полный итог установить нельзя.\n\n"
    body += "Один человек может входить в несколько пар. Числа пар не складываются."
    navigation = []
    suffix = f":{source_kind}:{source_id}" if inside else ""
    if page > 1:
        navigation.append(("« В начало", f"ca:cross:{offer_id}:{mode}:0{suffix}"))
    if page:
        navigation.append(("‹", f"ca:cross:{offer_id}:{mode}:{page - 1}{suffix}"))
    if page or len(pairs) > PAGE:
        navigation.append((f"Страница {page + 1}", f"ca:cross:{offer_id}:{mode}:{page}{suffix}"))
    if len(pairs) > PAGE:
        navigation.append(("›", f"ca:cross:{offer_id}:{mode}:{page + 1}{suffix}"))
    actions = [
        [("Между источниками", f"ca:cross:{offer_id}:sources:0"),
         ("Между ссылками", f"ca:cross:{offer_id}:links:0")],
        navigation,
    ]
    if can(target, "channel_admins.export") and not inside:
        actions.append(("↑ CSV пар", f"ca:export:pairs:{offer_id}:{mode}"))
    actions.append(("← К источнику" if inside else "← К статистике",
                    f"ca:source:{offer_id}:{source_kind}:{source_id}" if inside else f"ca:project:{offer_id}:0"))
    await show(target, body, kb(*actions))


async def quality(target, offer_id: int) -> None:
    r = await asyncio.to_thread(svc.project_report, offer_id, event_kind=_STAT_KIND.get(),
                              include_sources=False, include_links=False, include_source_crossings=False,
                              include_link_crossings=False, include_current_unknown=False)
    offer_id = r["channel_id"]
    health = await asyncio.to_thread(svc.observation_health, r["channel_id"])
    body = (f"ⓘ <b>О данных канала</b>\n"
            f"Канал <code>{offer_id}</code>\n"
            f"{_observation_label(r)}\n\n"
            "<b>Сбор</b>\n"
            "Бот записывает события при наличии админки и включённом разделе. "
            "После потери прав сбор прерывается, после возврата — продолжается.\n"
            "Наличие, остановка и смена оффера не влияют на историю.\n\n"
            "<b>Учтённые события</b>\n"
            f"Тип: {'вступления' if r['billing_basis'] == 'subscriber' else 'заявки'}\n"
            f"Первый учтённый факт: {date(r['first_event_at'])}\n"
            f"Наблюдение канала с: {date(r['coverage_started_at'])}\n"
            f"Последний факт: {date(r['last_event_at'])}\n"
            f"Всего событий: {number(r['events'])}\n"
            f"Повторных: {number(r['events'] - r['audience'])}\n\n"
            "<b>Полнота</b>\n"
            f"Источник неизвестен: {number(r['unknown_events'])}\n"
            f"Скрытых ссылок: {number(r['hidden_events'])}\n"
            f"Ссылка неизвестна: {number(r['missing_link_events'])}\n\n"
            "<b>Сверка с журналом</b>\n"
            f"В журнале без наблюдения — "
            f"{health['requests']} {count_word(health['requests'], 'заявка', 'заявки', 'заявок')} и "
            f"{health['joins']} {count_word(health['joins'], 'вступление', 'вступления', 'вступлений')}.\n"
            "Сюда входят доступные факты за время перерыва сбора или без админки "
            "и возможные ошибки записи.\n\n"
            "<b>Уникальность и переходы</b>\n"
            "Один Telegram ID — один человек в канале. Разные ссылки одного создателя "
            "не создают нового источника. Роли траффера и создателя с одним ID объединяются.\n"
            "Текущий источник выбирается по последнему событию. «Пришло» включает возвраты, "
            "«Ушло» — людей, чей последний источник уже другой.\n"
            "Числа разных источников не складываются: один человек мог быть у нескольких. "
            "Сумма текущих людей и людей без источника равна уникальной аудитории.\n\n"
            "<b>Скрытые ссылки</b>\n"
            "Известный создатель позволяет считать пересечения источников. "
            "Пересечения скрытых ссылок восстановить нельзя.\n\n"
            "Здесь показана история наблюдений, а не очередь ожидания Telegram. "
            "Зачёт трафферов и выплаты — в основной статистике.")
    if not r["is_open"] and r["pending"]:
        body += "\n\n◌ Финальный отчёт ещё формируется."
    await show(target, body, kb(("↻ Обновить", f"ca:quality:{offer_id}"),
                                ("← К статистике", f"ca:project:{offer_id}:0")))


def _write_export(folder: Path, kind: str, offer_id: int | None,
                  cancelled: threading.Event | None = None,
                  *, event_kind: str = "request", max_part_bytes: int = 35 * 1024 * 1024) -> tuple[list[Path], int]:
    count, files, part_rows = 0, [], 0
    out = None
    header = (["left", "right", "telegram_id"] if kind.startswith("pairs_") else
              ["event_id", "telegram_id", "event_at_utc", "event_kind",
               "source_kind", "source_id", "actor_kind", "actor_tg_id",
               "link_quality", "invite_code", "invite_url"])

    def next_part():
        nonlocal out, part_rows
        if out is not None:
            out.close()
        path = folder / (f"channel_admin_ids_{len(files) + 1:03}.txt" if kind == "ids"
                         else f"channel_{offer_id}_{event_kind}_{kind}_{len(files) + 1:03}.csv")
        out = path.open("w", encoding="utf-8-sig", newline="")
        files.append(path)
        part_rows = 0
        writer = csv.writer(out)
        if kind != "ids":
            writer.writerow(header)
        return writer

    try:
        with session() as s:
            svc.begin_report_snapshot(s)
            writer = next_part()
            if kind == "ids":
                eligible_role = select(ChannelAdminRole.user_tg_id).where(
                    ChannelAdminRole.user_tg_id == ChannelAdminPerson.user_tg_id,
                    svc.channel_in_admin_scope(ChannelAdminRole.channel_id)).exists()
                rows = s.execute(select(ChannelAdminPerson.user_tg_id).where(
                    ChannelAdminPerson.confirmed_admin_ever.is_(True),
                    eligible_role,
                    ChannelAdminPerson.is_bot.is_(False))
                    .order_by(ChannelAdminPerson.user_tg_id)
                    .execution_options(yield_per=1000))
                for (user_id,) in rows:
                    if cancelled and cancelled.is_set():
                        raise RuntimeError("Выгрузка отменена")
                    out.write(f"{int(user_id)}\n")
                    count += 1
                    part_rows += 1
                    if out.tell() >= max_part_bytes:
                        writer = next_part()
            else:
                offer = svc.report_target_tx(s, int(offer_id)) if offer_id is not None else None
                if offer is None:
                    raise ValueError("Проект не найден")
                offer_id = int(offer.channel_id)
                events = (svc.report_events_tx(s, offer_id, event_kind).c
                          if kind.startswith("pairs_") else svc.observation_events(offer_id).c)
                unit = event_kind
                highwater = int(s.scalar(select(func.max(events.id)).where(
                    events.offer_id == int(offer_id))) or 0)
                conditions = (events.offer_id == int(offer_id),
                    events.event_kind == unit,
                    events.id <= highwater)
                if kind.startswith("pairs_"):
                    if kind == "pairs_sources":
                        actor_kind, actor_id = svc.actor_columns(events)
                        points = (select(events.user_tg_id.label("user_id"),
                            (actor_kind + ":" + cast(actor_id, String)).label("key"))
                            .outerjoin(Worker, and_(events.source_kind == "worker",
                                                    Worker.id == events.source_id))
                            .where(*conditions, actor_id.is_not(None)).distinct().cte("export_pair_points"))
                    elif kind == "pairs_links":
                        points = (select(events.user_tg_id.label("user_id"),
                            events.invite_code.label("key"))
                            .where(*conditions, events.link_quality == "exact",
                                   events.invite_code != "").distinct().cte("export_pair_points"))
                    else:
                        raise ValueError("Неизвестная выгрузка")
                    a, b = points.alias("a"), points.alias("b")
                    rows = s.execute(select(a.c.key, b.c.key, a.c.user_id)
                        .join(b, and_(a.c.user_id == b.c.user_id, a.c.key < b.c.key))
                        .order_by(a.c.user_id, a.c.key, b.c.key)
                        .execution_options(yield_per=1000))
                    for left, right, user_id in rows:
                        if cancelled and cancelled.is_set():
                            raise RuntimeError("Выгрузка отменена")
                        writer.writerow([left, right, user_id])
                        count += 1
                        part_rows += 1
                        if out.tell() >= max_part_bytes:
                            writer = next_part()
                else:
                    actor_kind, actor_id = svc.actor_columns(events)
                    rows = s.execute(select(
                        events.id, events.user_tg_id,
                        events.event_at, events.event_kind,
                        events.source_kind, events.source_id,
                        actor_kind.label("actor_kind"), actor_id.label("actor_tg_id"),
                        events.link_quality, events.invite_code,
                        events.invite_link,
                    ).outerjoin(Worker, and_(events.source_kind == "worker",
                                             Worker.id == events.source_id))
                        .where(*conditions)
                        .order_by(events.id).execution_options(yield_per=1000))
                    for row in rows:
                        if cancelled and cancelled.is_set():
                            raise RuntimeError("Выгрузка отменена")
                        writer.writerow([row.id, row.user_tg_id,
                                         svc.utc(row.event_at).isoformat(), row.event_kind,
                                         row.source_kind, row.source_id or "",
                                         row.actor_kind, row.actor_tg_id or "", row.link_quality,
                                         row.invite_code, row.invite_link])
                        count += 1
                        part_rows += 1
                        if out.tell() >= max_part_bytes:
                            writer = next_part()
    finally:
        if out is not None:
            out.close()
    if len(files) > 1 and part_rows == 0:
        files[-1].unlink()
        files.pop()
    return files, count


async def _export(c: CallbackQuery, kind: str, offer_id: int | None) -> None:
    user_id = int(c.from_user.id)
    folder: Path | None = None
    cancelled = threading.Event()
    generation: asyncio.Task | None = None
    try:
        _EXPORT_ROOT.mkdir(parents=True, exist_ok=True)
        if _EXPORT_ROOT.is_symlink():
            raise RuntimeError("Unexpected export directory link")
        folder = Path(tempfile.mkdtemp(prefix="channel_admin_", dir=_EXPORT_ROOT))
        async with _EXPORT_LIMIT:
            if not has_permission(user_id, "channel_admins.export"):
                return
            generation = asyncio.create_task(asyncio.to_thread(
                _write_export, folder, kind, offer_id, cancelled, event_kind=_STAT_KIND.get()))
            files, count = await asyncio.shield(generation)
            if not has_permission(user_id, "channel_admins.export"):
                return
            for index, path in enumerate(files, 1):
                if not has_permission(user_id, "channel_admins.export"):
                    return
                for attempt in range(3):
                    try:
                        await c.message.answer_document(
                            FSInputFile(path),
                            caption=(f"↑ {'ID администраторов' if kind == 'ids' else 'Статистика канала · ' + ('вступления' if _STAT_KIND.get() == 'join' else 'заявки')}"
                                     f" · {count} строк · часть {index}/{len(files)}"),
                        )
                        break
                    except TelegramRetryAfter as exc:
                        if attempt >= 2:
                            raise
                        await asyncio.sleep(min(float(exc.retry_after), 60) + 0.5)
                if index < len(files):
                    await asyncio.sleep(0.5)
            await asyncio.to_thread(write_admin_audit, session, c.from_user,
                category="links", action_key="channel_admin_export",
                summary="Выгрузил данные администраторов каналов",
                target_type="Проект" if kind != "ids" else "Администраторы",
                target_id=str(offer_id or "all"), target_label=f"{kind}: {count} строк",
                details={"kind": kind, "rows": count})
    except asyncio.CancelledError:
        cancelled.set()
        if generation is not None:
            try:
                await asyncio.shield(generation)
            except Exception:
                pass
        raise
    except Exception:
        logging.exception("[channel-admin] Export failed")
        await c.message.answer("Не удалось подготовить выгрузку. Попробуйте ещё раз.")
    finally:
        if folder is not None:
            shutil.rmtree(folder, ignore_errors=True)
        if _EXPORT_TASKS.get(user_id) is asyncio.current_task():
            _EXPORT_TASKS.pop(user_id, None)


async def cancel_exports() -> None:
    tasks = list(_EXPORT_TASKS.values())
    for task in tasks:
        task.cancel()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)


@router.callback_query(F.data.startswith("ca:"))
async def callback(c: CallbackQuery, state: FSMContext) -> None:
    started = time.monotonic()
    chat = getattr(getattr(c, "message", None), "chat", None)
    chat_type = getattr(chat, "type", "")
    if str(getattr(chat_type, "value", chat_type)) != "private":
        await c.answer("Откройте раздел в личном чате с ботом.", show_alert=True)
        return
    if not has_permission(c.from_user.id, "channel_admins.view"):
        await c.answer("Нет доступа к разделу администраторов каналов.", show_alert=True)
        return
    parts = str(c.data or "").split(":")
    metric = parts.pop() if parts and parts[-1] in {"j", "r"} else "r"
    action = parts[1] if len(parts) > 1 else ""
    user_id = int(c.from_user.id)
    if action in _WAVE_ACTIONS and not is_owner(user_id):
        await c.answer("Волны заявок доступны только владельцу.", show_alert=True)
        return
    metric_token = _STAT_KIND.set("join" if metric == "j" else "request")
    navigation = action != "export"
    if navigation and user_id in _SCREEN_JOBS:
        try:
            await c.answer("Данные уже загружаются. Дождитесь обновления экрана.")
        finally:
            _STAT_KIND.reset(metric_token)
        return
    if navigation:
        _SCREEN_JOBS.add(user_id)
    ack_token = _CALLBACK_ACKED.set(False)
    try:
        if action in {"home", "projects", "project", "activity", "source", "flows",
                      "people", "person", "personlinks", "roles", "history", "channels", "channel",
                      "links", "sl", "link", "cross", "quality", "search_clear"} or action in _WAVE_ACTIONS or (
                action in {"collect", "scan", "unresolved", "assign", "asave"}
                and has_permission(c.from_user.id, "channel_admins.manage")):
            # Confirm navigation before database work; every screen can be slow
            # when the channel has a long observation history.
            if action in {"project", "activity", "source", "flows", "links", "sl",
                          "link", "cross", "quality"}:
                await c.answer("Открываю данные…")
            else:
                await c.answer()
            _CALLBACK_ACKED.set(True)
        if action != "search" and await state.get_state() == AdminSearch.waiting.state:
            await state.set_state(None)
        if action == "home":
            await home(c)
        elif action == "collect" and parts[2] in {"0", "1"}:
            if not has_permission(c.from_user.id, "channel_admins.manage"):
                await c.answer("Нет права на управление сбором.", show_alert=True)
                return
            enabled = parts[2] == "1"
            async with waves.SCAN_GATE:
                await asyncio.to_thread(svc.set_analytics_enabled, enabled)
            await asyncio.to_thread(write_admin_audit, session, c.from_user,
                category="settings", action_key="channel_admin_collection_changed",
                summary="Включил сбор статистики каналов" if enabled else "Выключил сбор статистики каналов",
                target_type="Настройки", target_id="channel_admins", target_label="Админы каналов")
            await home(c, "Сбор включён. Новые события будут сохраняться." if enabled else
                       "Сбор выключен. Сохранённая история доступна.")
        elif action == "projects":
            await projects(c, int(parts[2]))
        elif action == "wstart":
            await wave_channels(c, 0, open_single=True)
        elif action == "wlist":
            await wave_channels(c, int(parts[2]))
        elif action == "warchive":
            await wave_channels(c, 0, archived=True)
        elif action == "wnow":
            await wave_now(c, int(parts[2]))
        elif action == "waves":
            await wave_history(c, int(parts[2]), _wave_window(parts[3]), int(parts[4]))
        elif action == "wave":
            await wave_details(c, int(parts[2]), int(parts[3]), 0 if parts[4] == "0" else _wave_window(parts[4]), int(parts[5]))
        elif action == "wconfig":
            await wave_settings(c, int(parts[2]), _wave_window(parts[3]))
        elif action == "wmode":
            mode, channel_id, minutes = parts[2], int(parts[3]), _wave_window(parts[4])
            async with waves.SCAN_GATE:
                changed = await asyncio.to_thread(waves.set_sensitivity, mode)
            if changed:
                await asyncio.to_thread(write_admin_audit, session, c.from_user,
                    category="settings", action_key="channel_admin_wave_sensitivity_changed",
                    summary=f"Чувствительность волн: {waves.SENSITIVITY[mode].label.lower()}",
                    target_type="Настройки", target_id="channel_admin_waves", target_label="Волны заявок")
            await wave_settings(c, channel_id, minutes)
        elif action == "waveset" and parts[2] in {"0", "1"}:
            enabled = parts[2] == "1"
            minutes = _wave_window(parts[4])
            async with waves.SCAN_GATE:
                await asyncio.to_thread(waves.set_enabled, enabled)
            await asyncio.to_thread(write_admin_audit, session, c.from_user,
                category="settings", action_key="channel_admin_waves_changed",
                summary="Включил мониторинг волн" if enabled else "Выключил мониторинг волн",
                target_type="Настройки", target_id="channel_admin_waves", target_label="Админы каналов")
            if len(parts) > 6 and parts[6] == "c":
                await wave_settings(c, int(parts[3]), minutes)
            else:
                await wave_history(c, int(parts[3]), minutes, int(parts[5]))
        elif action == "project":
            await project(c, int(parts[2]), int(parts[3]) if len(parts) > 3 else 0)
        elif action == "activity" and parts[3] in {"today", "week", "month"}:
            await activity(c, int(parts[2]), parts[3])
        elif action == "source" and parts[3] in {"admin", "worker", "bot"}:
            await source(c, int(parts[2]), parts[3], int(parts[4]))
        elif action == "people" and parts[2] in {"all", "current", "former", "creator", "bots"}:
            await people(c, state, parts[2], int(parts[3]))
        elif action == "person":
            await person(c, int(parts[2]), int(parts[3]) if len(parts) > 3 else 0)
        elif action == "personlinks":
            await person_links(c, int(parts[2]), int(parts[3]))
        elif action == "roles":
            await person_roles(c, int(parts[2]), int(parts[3]))
        elif action == "history":
            await history(c, int(parts[2]), int(parts[3]))
        elif action == "channels":
            await channels(c, int(parts[2]))
        elif action == "channel":
            await channel(c, int(parts[2]), int(parts[3]) if len(parts) > 3 else 0)
        elif action in {"unresolved", "assign", "asave"}:
            if not has_permission(c.from_user.id, "channel_admins.manage"):
                await c.answer("Нет права на назначение источников.", show_alert=True)
                return
            if action == "unresolved":
                await unresolved(c, int(parts[2]), int(parts[3]))
            elif action == "assign":
                await assign(c, int(parts[2]), int(parts[3]))
            elif len(parts) > 4 and parts[3] in {"link", "source"}:
                result = await asyncio.to_thread(svc.save_assignment,
                    int(parts[2]), parts[3], int(parts[4]), int(c.from_user.id))
                try:
                    await asyncio.to_thread(write_admin_audit, session, c.from_user,
                        category="links", action_key="channel_admin_source_assigned",
                        summary="Назначил внешний источник на проект",
                        target_type="Проект", target_id=str(result["offer_id"]),
                        target_label=f"Канал {result['channel_id']}",
                        details={"event_id": int(parts[2]), "mode": parts[3],
                                 "effective_at": svc.utc(result["effective_at"]).isoformat()})
                except Exception:
                    logging.exception("[channel-admin] Assignment audit failed")
                await show(c, ("✓ <b>Назначение сохранено</b>\n\n"
                    f"Проект #{result['offer_id']} · канал {result['channel_id']}\n"
                    f"Действует с {date(result['effective_at'])} только для новых событий. "
                    "Старые неоднозначные наблюдения остаются в истории."),
                    kb(("← К источникам", f"ca:unresolved:{result['channel_id']}:0"),
                       ("▸ Канал", f"ca:channel:{result['channel_id']}:0")))
            else:
                raise ValueError("Некорректное назначение")
        elif action == "links":
            await links(c, int(parts[2]), int(parts[3]))
        elif action == "sl" and parts[3] in {"admin", "worker", "bot"}:
            await links(c, int(parts[2]), int(parts[5]), source_kind=parts[3], source_id=int(parts[4]))
        elif action == "flows" and parts[3] in {"admin", "worker", "bot"}:
            await transfers(c, int(parts[2]), parts[3], int(parts[4]), int(parts[5]))
        elif action == "link":
            await link(c, int(parts[2]), parts[3])
        elif action == "cross" and parts[3] in {"sources", "links", "inside"}:
            await crossings(c, int(parts[2]), parts[3], int(parts[4]),
                            parts[5] if len(parts) > 5 else "",
                            int(parts[6]) if len(parts) > 6 else None)
        elif action == "quality":
            await quality(c, int(parts[2]))
        elif action == "search":
            await state.set_state(AdminSearch.waiting)
            await show(c, "⌕ <b>Поиск администратора</b>\n\nОтправьте Telegram ID, username или часть имени.",
                       kb(("← К списку", "ca:people:all:0")))
        elif action == "search_clear":
            await state.update_data(ca_query="")
            await state.set_state(None)
            await people(c, state, "all", 0)
        elif action == "scan":
            if not has_permission(c.from_user.id, "channel_admins.manage"):
                await c.answer("Нет права на проверку каналов.", show_alert=True)
                return
            if len(parts) > 2:
                channel_id = int(parts[2])
                queued = int(await asyncio.to_thread(svc.request_scan, channel_id))
                await channel(c, channel_id, note=(
                    "Проверка поставлена в очередь. Нажмите «Обновить» через минуту."
                    if queued else "Канал недавно проверен. Повторите проверку позже."
                ))
            else:
                queued = await asyncio.to_thread(svc.request_all_scans)
                await home(c, "Проверка поставлена в очередь. Обновите экран через минуту."
                           if queued else "Каналы недавно проверены. Повторите позже.")
        elif action == "export" and parts[2] in {"ids", "project", "pairs"}:
            if not has_permission(c.from_user.id, "channel_admins.export"):
                await c.answer("Нет права на выгрузку.", show_alert=True)
                return
            old = _EXPORT_TASKS.get(int(c.from_user.id))
            if old and not old.done():
                await c.answer("Выгрузка уже готовится.", show_alert=True)
                return
            offer_id = int(parts[3]) if parts[2] != "ids" else None
            export_kind = ("pairs_" + parts[4]) if parts[2] == "pairs" and parts[4] in {"sources", "links"} else parts[2]
            task = asyncio.create_task(_export(c, export_kind, offer_id), name="channel_admin_export")
            _EXPORT_TASKS[int(c.from_user.id)] = task
            await c.answer("Готовлю файл. Он придёт в этот чат.")
        else:
            await c.answer("Экран устарел. Откройте раздел заново.", show_alert=True)
    except (ValueError, IndexError) as exc:
        if action in _WAVE_ACTIONS and _CALLBACK_ACKED.get():
            await show(c, h(str(exc) or "Эта кнопка устарела."), kb(("← К каналам", "ca:wlist:0")))
        elif _CALLBACK_ACKED.get():
            await c.message.answer(str(exc) or "Некорректная кнопка.")
        else:
            await c.answer(str(exc) or "Некорректная кнопка.", show_alert=True)
    except Exception as exc:
        logging.exception("[channel-admin] UI action failed: %s", action)
        timed_out = str(getattr(getattr(exc, "orig", None), "sqlstate", "")) == "57014"
        message = ("Расчёт занял слишком много времени. Повторите открытие позже."
                   if timed_out else "Не удалось обновить данные. Попробуйте ещё раз.")
        if _CALLBACK_ACKED.get():
            await c.message.answer(message)
        else:
            await c.answer(message, show_alert=True)
    finally:
        if navigation:
            _SCREEN_JOBS.discard(user_id)
        elapsed = time.monotonic() - started
        if elapsed >= 2.0:
            logging.warning("[channel-admin] Screen action=%s total=%.3fs", action, elapsed)
        _CALLBACK_ACKED.reset(ack_token)
        _STAT_KIND.reset(metric_token)


@router.message(AdminSearch.waiting)
async def search_message(m: Message, state: FSMContext) -> None:
    chat_type = getattr(getattr(m, "chat", None), "type", "")
    if str(getattr(chat_type, "value", chat_type)) != "private":
        return
    if not has_permission(m.from_user.id, "channel_admins.view"):
        await state.clear()
        return
    query = str(m.text or "").strip().lstrip("@")[:80]
    if not query:
        await m.answer("Введите ID, username или часть имени.")
        return
    await state.update_data(ca_query=query)
    await state.set_state(None)
    await people(m, state, "all", 0)
