"""Compact phone panels for the audience database and export file captions."""
from __future__ import annotations

from datetime import datetime, timezone
import html
import re

from aiogram.types import InlineKeyboardButton
from aiogram.utils.keyboard import InlineKeyboardBuilder

from utils import fmt_count, fmt_dt_short


ORIGINS = {"all": "Общая база", "old": "Старая база", "new": "Новая база"}


def _count(info: dict, name: str) -> int:
    return int(info.get(name) or 0)


def displayed_snapshot(text: str | None) -> dict[str, int]:
    """Read only labelled person totals, including a panel sent before restart.

    Events, Premium, file counts and previous refresh deltas cannot become the
    old person count. Telegram returns plain text; test/legacy HTML is accepted.
    """
    text = html.unescape(re.sub(r"<[^>]+>", "", str(text or "")))
    result = {}
    patterns = {
        "total": r"(?:Всего людей|Людей):\s*(\d[\d\s\u00a0\u202f]*)",
        "new_total": r"(?:Собрано людей|Собрано новым ботом):\s*(\d[\d\s\u00a0\u202f]*)",
    }
    if "Общая база" not in text or "Новая база" not in text:
        return result
    for key, pattern in patterns.items():
        match = re.search(pattern, text)
        if match:
            result[key] = int(re.sub(r"\D", "", match.group(1)))
    return result


def _delta_lines(info: dict, previous: dict[str, int] | None) -> list[str]:
    if not previous or "total" not in previous:
        return []
    delta = _count(info, "total") - previous["total"]
    change = (
        f"В общей базе: <b>{'+' if delta > 0 else '−'}{fmt_count(abs(delta))}</b> человек"
        if delta else "Число людей не изменилось."
    )
    return [
        "↻ <b>С последнего обновления</b>",
        change,
        "",
    ]


def _database_lines(title: str, total: int, named: int, premium: int, *, new: bool = False,
                    partial: bool = False, premium_incomplete: bool = False) -> list[str]:
    label = "Размечено людей" if partial else "Собрано людей" if new else "Всего людей"
    premium_value = ("не менее " if premium_incomplete else "") + fmt_count(premium)
    return [
        f"{title}",
        f"{label}: <b>{fmt_count(total)}</b>",
        f"├ С username: <b>{fmt_count(named)}</b>",
        f"├ Только ID: <b>{fmt_count(max(total - named, 0))}</b>",
        f"└ Telegram Premium: <b>{premium_value}</b>",
    ]


def render_collection(info: dict, *, previous: dict[str, int] | None = None):
    mode = str(info.get("mode") or "off")
    chosen = mode if mode != "off" else str(info.get("last_active_mode") or "all")
    filter_name = "Все аккаунты" if chosen == "all" else "Только Premium"
    snapshot_at = info.get("snapshot_at") or datetime.now(timezone.utc)
    origin_ready = bool(info.get("legacy_import_complete")) and not _count(info, "unknown_origin")
    premium_incomplete = (
        not origin_ready or info.get("legacy_source_premium") is None
        or info.get("legacy_source_premium_known") is None
        or _count(info, "legacy_source_premium_known") < _count(info, "legacy_source_total")
    )
    lines = [
        "↓ <b>Сбор заявок</b>",
        f"{'● Включён' if mode != 'off' else '○ Выключен'} · {filter_name}",
        f"Обновлено: {fmt_dt_short(snapshot_at)}",
        "",
        *_delta_lines(info, previous),
        *_database_lines("▤ <b>Общая база · без повторов</b>", _count(info, "total"),
                         _count(info, "named"), _count(info, "premium"),
                         premium_incomplete=premium_incomplete),
        "",
    ]
    old_title = "▣ <b>Старая база · прежний бот</b>"
    if origin_ready or _count(info, "old_total"):
        lines.extend(_database_lines(old_title, _count(info, "old_total"),
            _count(info, "old_named"), _count(info, "old_premium"),
            partial=not origin_ready, premium_incomplete=premium_incomplete))
    else:
        # A missing provenance marker is not an empty legacy database. Older
        # deployments already hold its IDs in the union, with a NULL origin.
        lines.extend([old_title, "Количество: <b>ещё не сверено</b>"])
    if not origin_ready:
        lines.append("ⓘ Нужна сверка с исходными файлами.")
    elif premium_incomplete:
        lines.append("ⓘ Premium старой выгрузки не восстановлен.")
    lines.extend([
        "",
        *_database_lines("▣ <b>Новая база · этот бот</b>", _count(info, "new_total"),
                         _count(info, "new_named"), _count(info, "new_premium"), new=True),
    ])
    if origin_ready:
        lines.extend([
            f"+ Не было в старой: <b>{fmt_count(_count(info, 'new_only'))}</b>",
            f"↔ Уже были в старой: <b>{fmt_count(_count(info, 'old_new_overlap'))}</b>",
        ])
    else:
        lines.append("↔ Пересечение со старой ещё не сверено.")
    lines.extend(["", "<i>Один ID — один человек.</i>",
                  "<i>Premium подтверждался хотя бы раз.</i>"])
    if _count(info, "pending") or _count(info, "errors"):
        lines.append(f"◌ В очереди: <b>{fmt_count(_count(info, 'pending'))}</b> · повтор: {fmt_count(_count(info, 'errors'))}")
    kb = InlineKeyboardBuilder()
    kb.row(InlineKeyboardButton(text="↑ Выгрузить базу", callback_data="adm_audience:export_menu", style="primary"))
    kb.row(InlineKeyboardButton(text="↻ Обновить", callback_data="adm_audience"),
           InlineKeyboardButton(text="≡ Подробности", callback_data="adm_audience:details"))
    kb.row(InlineKeyboardButton(text=("✓ " if chosen == "all" else "○ ") + "Все аккаунты", callback_data="adm_audience:all"),
           InlineKeyboardButton(text=("✓ " if chosen == "premium" else "○ ") + "Только Premium", callback_data="adm_audience:premium"))
    kb.row(InlineKeyboardButton(text="▷ Включить сбор" if mode == "off" else "Ⅱ Выключить сбор",
        callback_data="adm_audience:resume" if mode == "off" else "adm_audience:off",
        style="success" if mode == "off" else "danger"))
    kb.row(InlineKeyboardButton(text="ⓘ Как считаем", callback_data="adm_audience:help"),
           InlineKeyboardButton(text="← Админ-панель", callback_data="admin"))
    return "\n".join(lines), kb.as_markup()


def render_details(info: dict):
    lines = [
        "≡ <b>Подробности сбора</b>", "",
        "▤ <b>Сохранённые события нового бота</b>",
        f"├ Заявки: <b>{fmt_count(_count(info, 'request_events'))}</b>",
        f"└ Людей с заявками: <b>{fmt_count(_count(info, 'request_people'))}</b>",
        f"├ Вступления: <b>{fmt_count(_count(info, 'join_events'))}</b>",
        f"└ Людей со вступлениями: <b>{fmt_count(_count(info, 'join_people'))}</b>",
        "<i>Повтор увеличивает события. ID остаётся один.</i>", "",
        "◌ <b>Обработка</b>",
        f"├ В очереди: <b>{fmt_count(_count(info, 'pending'))}</b>",
        f"├ С повторной попыткой: <b>{fmt_count(_count(info, 'errors'))}</b>",
        f"└ Не прошли фильтр / исключены: <b>{fmt_count(_count(info, 'skipped'))}</b>",
    ]
    if info.get("latest_error_kind"):
        lines.append(f"! Последняя ошибка: {html.escape(str(info['latest_error_kind']))}")
    lines.extend(["", "▣ <b>Исходная старая выгрузка</b>"])
    if info.get("legacy_source_available", info.get("legacy_import_complete")):
        source_total = _count(info, "legacy_source_total")
        lines.extend([
            f"├ Людей в исходных файлах: <b>{fmt_count(source_total)}</b>",
            f"├ С username: <b>{fmt_count(_count(info, 'legacy_source_named'))}</b>",
            "└ Telegram Premium: <b>" + (fmt_count(_count(info, "legacy_source_premium"))
                if info.get("legacy_source_premium") is not None else "не восстановлен") + "</b>",
            "<i>Это исходные числа до исключений и обновлений.</i>",
        ])
        known = info.get("legacy_source_premium_known")
        if known is not None and int(known) < source_total:
            lines.append(f"ⓘ В исходных файлах Premium не указан у {fmt_count(source_total - int(known))} людей.")
    else:
        lines.extend(["ⓘ Старая база ещё не сверена с файлами.",
                      "<i>Её ID могут уже находиться в общей базе.</i>"])
    if _count(info, "unknown_origin"):
        lines.append(f"ⓘ Происхождение не сверено: <b>{fmt_count(_count(info, 'unknown_origin'))}</b> ID.")
    lines.extend(["", "▤ <b>Без событий нового бота</b>",
                  f"Людей: <b>{fmt_count(max(_count(info, 'total') - _count(info, 'new_total'), 0))}</b>",
                  "<i>Это не размер старой базы: её ID могут</i>",
                  "<i>встречаться и в новом сборе.</i>"])
    lines.extend(["", "<i>Сбор действует и после остановки оффера.</i>"])
    kb = InlineKeyboardBuilder()
    kb.row(InlineKeyboardButton(text="↻ Обновить", callback_data="adm_audience:details"))
    kb.row(InlineKeyboardButton(text="ⓘ Как считаем", callback_data="adm_audience:help"),
           InlineKeyboardButton(text="← К базе", callback_data="adm_audience"))
    return "\n".join(lines), kb.as_markup()


def render_export_caption(bundle, index: int, kind: str, selection: str, origin: str) -> str:
    part = bundle.part_stats[index]
    lines = [f"↑ <b>{ORIGINS[origin]}</b>", "ID + username · JSONL.GZ" if kind == "jsonl_gz" else "Username · TXT",
             f"Часть {index + 1} из {len(bundle.files)}" if len(bundle.files) > 1 else "Один файл"]
    if kind == "jsonl_gz":
        lines.extend([
            f"Уникальных людей: <b>{fmt_count(part['accounts'])}</b>",
            f"├ С username: <b>{fmt_count(part['usernames'])}</b>",
            f"└ Только ID: <b>{fmt_count(part['accounts'] - part['usernames'])}</b>",
        ])
    else:
        lines.append(f"Уникальных людей с username: <b>{fmt_count(part['accounts'])}</b>")
        lines.append(f"Только ID не включены: {fmt_count(bundle.accounts - bundle.usernames)}")
    lines.append(f"Telegram Premium · подтверждён: <b>{fmt_count(part['premium'])}</b>")
    if len(bundle.files) > 1 or kind == "usernames":
        lines.append(f"Всего людей в выборке: <b>{fmt_count(bundle.accounts)}</b>")
    if selection == "premium":
        lines.append("Фильтр: только подтверждённый Premium")
    lines.append("<i>Одна запись на ID; username — последний известный.</i>"
                 if kind == "jsonl_gz" else "<i>Только @username; Telegram ID в TXT не включены.</i>")
    return "\n".join(lines)
