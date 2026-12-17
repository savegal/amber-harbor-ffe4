"""Russian owner-only administration screens for greetings and contact campaigns."""
from __future__ import annotations

import asyncio
import hashlib
import html
import json
import logging
import re
import secrets
import shutil
import tempfile
import time
from pathlib import Path

from aiogram import F, Router
from aiogram.exceptions import TelegramAPIError, TelegramBadRequest, TelegramRetryAfter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import FSInputFile, CallbackQuery, Message
from aiogram.utils.keyboard import InlineKeyboardBuilder

import greeting_campaigns as campaigns
import greeting_service as greetings
from blacklist_exports import export_blacklist_csv, export_blacklist_txt
from teamlead_access import is_owner
from visual_media import resolve_upload_reference, send_visual, upload_reference, visual_label

router = Router(name="greeting_admin")
_EXPORT_TASKS: dict[int, asyncio.Task] = {}
_EXPORT_SEMAPHORE = asyncio.Semaphore(1)
_CAMPAIGN_START_TASKS: dict[int, asyncio.Task] = {}
_EXPORT_ROOT = Path(tempfile.gettempdir()) / "statbot_greeting_exports"
_STATUS_RU = {
    "pending": "◌ В очереди", "reserved": "· Выбрано", "sending": "↑ Отправляется",
    "sent": "✓ Отправлено", "failed": "× Ошибка", "uncertain": "? Исход неизвестен",
    "expired": "◌ Срок истёк", "cancelled": "■ Отменено",
    "cancelled_project": "■ Проект выключен",
    "skipped_admin": "Администратор канала", "skipped_ambiguous": "Несколько проектов",
    "skipped_blacklist": "Чёрный список", "skipped_contacted": "Уже получал приветствие",
    "skipped_no_chat": "Нет личного чата", "skipped_no_project": "Нет проекта",
    "skipped_no_template": "Нет текста", "skipped_project": "Проект выключен",
    "skipped_quota": "Не выбран по частоте", "skipped_repeat": "Повторное событие",
    "skipped_team": "Сотрудник", "queued": "В очереди", "running": "Выполняется",
    "completed": "Завершено", "skipped": "Пропущено",
}
_ERROR_RU = {
    "forbidden": "Личный чат недоступен", "chat_not_found": "Чат не найден",
    "bad_request": "Telegram отклонил сообщение", "network_or_server": "Сеть или сервер Telegram",
    "rate_limit": "Ограничение Telegram", "rate_limit_exhausted": "Лимит повторов",
    "interrupted": "Перезапуск бота", "stale_sending": "Исход не подтверждён",
    "unexpected_api_result": "Неожиданный ответ Telegram",
}
_SOURCE_RU = {"request": "Заявка", "join": "Вступление"}
_BLACKLIST_SOURCE_RU = {"manual": "вручную", "username_match": "по username",
                        "legacy_import": "из старой базы",
                        "channel_admin": "администратор канала"}


def cleanup_old_exports(max_age_seconds: int = 24 * 3600) -> int:
    _EXPORT_ROOT.mkdir(parents=True, exist_ok=True)
    if _EXPORT_ROOT.is_symlink():
        raise RuntimeError("Unexpected export directory link")
    root = _EXPORT_ROOT.resolve()
    removed = 0
    for path in _EXPORT_ROOT.iterdir():
        if path.is_symlink() or not path.is_dir() or not path.name.startswith("greeting_csv_"):
            continue
        resolved = path.resolve()
        if root not in resolved.parents:
            continue
        if time.time() - path.stat().st_mtime < max_age_seconds:
            continue
        shutil.rmtree(resolved)
        removed += 1
    return removed


class GreetingInput(StatesGroup):
    waiting = State()


def _h(value) -> str:
    return html.escape(str(value or ""))


def _status(value) -> str:
    return _h(_STATUS_RU.get(str(value), value))


def _error(value) -> str:
    return _h(_ERROR_RU.get(str(value), value))


def _source(value) -> str:
    return _h(_SOURCE_RU.get(str(value), value))


def _report_text(title: str, lines: list[str]) -> str:
    """Keep complete HTML lines within Telegram's message length limit."""
    body = title + "\n\n"
    shown = 0
    for line in lines:
        candidate = line + "\n"
        if greetings.units(body + candidate) > 3600:
            break
        body += candidate
        shown += 1
    if shown < len(lines):
        body += "\nПоказана часть отчёта. Полный журнал доступен в CSV."
    return body.rstrip()


def _date(value) -> str:
    if not value:
        return "до ручной остановки"
    value = greetings.aware(value)
    return value.strftime("%d.%m.%Y %H:%M UTC")


def _campaign_digest(data: dict) -> str:
    content = [str(data.get(key) or "") for key in ("text", "photo", "button_text", "button_url")]
    return hashlib.sha256(json.dumps(content, ensure_ascii=False).encode("utf-8")).hexdigest()[:12]


def _kb(*rows):
    builder = InlineKeyboardBuilder()
    for row in rows:
        buttons = row if isinstance(row, list) else [row]
        child = InlineKeyboardBuilder()
        for label, callback in buttons:
            child.button(text=label, callback_data=callback)
        builder.row(*child.buttons)
    return builder.as_markup()


async def _show(target, text: str, markup) -> None:
    if isinstance(target, CallbackQuery):
        try:
            await target.message.edit_text(text, reply_markup=markup, parse_mode="HTML")
        except TelegramBadRequest as exc:
            if "message is not modified" not in str(exc).lower():
                await target.message.answer(text, reply_markup=markup, parse_mode="HTML")
        await target.answer()
    else:
        await target.answer(text, reply_markup=markup, parse_mode="HTML")


def _page_controls(prefix: str, page: int, total: int, size: int) -> list[tuple[str, str]]:
    pages = max(1, (total + size - 1) // size)
    page = max(0, min(page, pages - 1))
    if pages == 1:
        return []
    controls = []
    if page > 1:
        controls.append(("« В начало", f"{prefix}:0"))
    if page:
        controls.append(("‹", f"{prefix}:{page - 1}"))
    controls.append((f"{page + 1} из {pages}", f"{prefix}:{page}"))
    if page + 1 < pages:
        controls.append(("›", f"{prefix}:{page + 1}"))
    if page + 2 < pages:
        controls.append(("В конец »", f"{prefix}:{pages - 1}"))
    return controls


async def menu(target, notice: str = "") -> None:
    data, outcomes = await asyncio.gather(
        asyncio.to_thread(greetings.snapshot),
        asyncio.to_thread(greetings.outcome_summary),
    )
    active = [p for p in data["projects"] if p["enabled"]]
    body = (
        "◇ <b>Приветствия</b>\n\n"
        f"Состояние: <b>{'✓ включены' if data['enabled'] else '● выключены'}</b>\n"
        f"Частота: <b>{data['quota']} из {data['batch_size']}</b> кандидатов\n"
        f"Проекты: <b>{len(active)}</b> включено\n"
        f"Варианты: <b>{len(data['variants'])} из 5</b>\n"
        f"Остановка: <b>{_date(data['until']) if data['enabled'] else '—'}</b>\n"
        f"Ошибки подряд: <b>{data['errors']} из 10</b>"
    )
    if data["last_error"]:
        body += f"\nПоследняя ошибка: {_error(data['last_error'])}"
    body += (
        "\n\n▤ <b>Результат за 24 часа</b>\n"
        f"Событий: <b>{outcomes['total']}</b> · отправлено: <b>{outcomes['sent']}</b>\n"
        f"Ошибок: <b>{outcomes['failed']}</b> · пропущено: <b>{outcomes['skipped']}</b>\n"
        f"В очереди: <b>{outcomes['pending']}</b> · исход неизвестен: <b>{outcomes['uncertain']}</b>"
    )
    if notice:
        body = f"{_h(notice)}\n\n" + body
    body += "\n\nЗаявки и вступления обрабатываются отдельно от финансовой статистики. "
    body += "Сообщение подписчику Telegram доставит, если личный чат с ботом доступен."
    rows = [
        [("■ Выключить", "gr:off") if data["enabled"] else ("▷ Включить", "gr:on")],
        [("◎ Частота", "gr:freq"), ("▣ Проекты", "gr:projects")],
        [("→ Варианты", "gr:variants"), ("◉ Предпросмотр", "gr:preview:all")],
        [("⊘ Чёрный список", "gr:black:0"), ("▤ Статистика", "gr:stats")],
        [("▸ Рассылки по контактам", "gr:campaigns")],
        [("↻ Обновить", "gr:menu"), ("← Админ-панель", "admin")],
    ]
    await _show(target, body, _kb(*rows))


def _preview_text(variant: dict) -> str:
    return greetings.render(variant["text"], name="Александр", username="example",
                            channel="Название канала", offer="Название проекта",
                            photo=bool(variant["photo"]))


async def _preview(bot, chat_id: int, variant: dict) -> None:
    from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup
    markup = None
    if variant["button_text"] and variant["button_url"]:
        markup = InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text=variant["button_text"], url=variant["button_url"])
        ]])
    text = _preview_text(variant)
    if variant["photo"]:
        await send_visual(bot, chat_id, variant["photo"], caption=text,
                          reply_markup=markup, parse_mode=None)
    else:
        await bot.send_message(chat_id, text=text, reply_markup=markup, parse_mode=None)


async def _projects(target, page: int = 0) -> None:
    data = await asyncio.to_thread(greetings.snapshot)
    size = 8
    projects = data["projects"]
    page = max(0, min(page, max(0, (len(projects) - 1) // size)))
    rows = []
    lines = ["▣ <b>Приветствия по проектам</b>", "",
             f"Открытых проектов: <b>{len(projects)}</b> · страница {page + 1} из {max(1, (len(projects) + size - 1) // size)}",
             "Включение настраивается отдельно для каждого проекта.", ""]
    for project in projects[page * size:(page + 1) * size]:
        status = "✓" if project["enabled"] else "○"
        lines.append(f"{status} <b>#{project['id']} {_h(str(project['title'])[:55])}</b>")
        rows.append((f"{status} #{project['id']} {str(project['title'])[:30]}",
                     f"gr:project:{project['id']}:{0 if project['enabled'] else 1}"))
    if not rows:
        lines.append("Открытых проектов нет.")
    if len(projects) > size:
        rows.append(_page_controls("gr:projects", page, len(projects), size))
    rows.extend([[ ("↻ Обновить", f"gr:projects:{page}"), ("← К приветствиям", "gr:menu") ]])
    await _show(target, "\n".join(lines), _kb(*rows))


async def _variants(target) -> None:
    data = await asyncio.to_thread(greetings.snapshot)
    lines = ["→ <b>Варианты приветствия</b>", "",
             "Каждый вариант хранит собственное фото, видео или GIF и URL-кнопку. Выбор идёт равномерным циклом."]
    rows = []
    for number, variant in enumerate(data["variants"], 1):
        extras = (" ▨" if variant["photo"] else "") + (" →" if variant["button_url"] else "")
        lines.append(f"{number}. {_h(variant['text'][:75])}{extras}")
        rows.append((f"≋ Вариант {number}{extras}", f"gr:variant:{variant['id']}"))
    if len(data["variants"]) < greetings.MAX_VARIANTS:
        rows.append(("+ Добавить вариант", "gr:variant:add"))
    rows.append(("← Назад", "gr:menu"))
    await _show(target, "\n".join(lines), _kb(*rows))


async def _variant_detail(target, variant_id: int) -> None:
    data = await asyncio.to_thread(greetings.snapshot)
    variant = next((v for v in data["variants"] if v["id"] == variant_id), None)
    if not variant:
        await _variants(target)
        return
    text = (f"→ <b>Вариант #{variant_id}</b>\n\n{_h(variant['text'])}\n\n"
            f"Медиа: {visual_label(variant['photo']) if variant['photo'] else '—'}\n"
            f"Кнопка: {_h(variant['button_text']) if variant['button_text'] else '—'}\n"
            f"URL: {_h(variant['button_url']) if variant['button_url'] else '—'}")
    await _show(target, text, _kb(
        [("◉ Предпросмотр", f"gr:preview:{variant_id}"), ("≡ Текст", f"gr:edit:text:{variant_id}")],
        [("▨ Фото / GIF", f"gr:edit:photo:{variant_id}"), ("→ Кнопка", f"gr:edit:button:{variant_id}")],
        [("⌫ Удалить", f"gr:delete:confirm:{variant_id}"), ("← Варианты", "gr:variants")],
    ))


async def _frequency(target, size: int | None = None) -> None:
    data = await asyncio.to_thread(greetings.snapshot)
    size = int(size or data["batch_size"])
    if size not in {10, 20}:
        size = 20
    choices = [[(str(n), f"gr:quota:{n}:{size}") for n in range(start, min(start + 4, size + 1))]
               for start in range(0, size + 1, 4)]
    await _show(target, f"◎ <b>Частота приветствий</b>\n\n"
                f"Сейчас: <b>{data['quota']} из {data['batch_size']}</b> кандидатов.\n"
                f"Выберите число получателей в группе из {size} или введите свой формат N из M (до 20).\n"
                "Позиции выбираются случайно для каждой группы. Неуспешная доставка не заменяется следующим человеком.",
                _kb([("Из 10", "gr:freq:10"), ("Из 20", "gr:freq:20")],
                    *choices, ("≡ Свой формат N из M", "gr:quota:custom"),
                    ("← Назад", "gr:menu")))


async def _enable(target) -> None:
    data = await asyncio.to_thread(greetings.snapshot)
    active = [p for p in data["projects"] if p["enabled"]]
    lines = ["▷ <b>Включить приветствия</b>", "",
             f"Частота: <b>{data['quota']} из {data['batch_size']}</b>",
             f"Проекты: <b>{len(active)}</b>",
             f"Варианты: <b>{len(data['variants'])}</b>", "",
             "Выберите срок. Перед включением увидите подтверждение."]
    revision = data["revision"]
    durations = [("15 мин", 15), ("30 мин", 30), ("1 час", 60),
                 ("2 часа", 120), ("6 часов", 360), ("12 часов", 720),
                 ("24 часа", 1440), ("Без срока", 0)]
    rows = [[(durations[i][0], f"gr:enable:{revision}:{durations[i][1]}"),
             (durations[i + 1][0], f"gr:enable:{revision}:{durations[i + 1][1]}")]
            for i in range(0, len(durations), 2)]
    rows.extend([("≡ Свой срок", "gr:enable:custom"),
                 ("◉ Предпросмотр вариантов", "gr:preview:all"),
                 ("← Назад", "gr:menu")])
    await _show(target, "\n".join(lines), _kb(*rows))


async def _blacklist(target, page: int = 0, *, notice: str = "") -> None:
    page = max(0, page)
    data = await asyncio.to_thread(greetings.blacklist_page, page)
    total_pages = max(1, (max(data["id_count"], data["name_count"]) + 9) // 10)
    if page >= total_pages:
        page = total_pages - 1
        data = await asyncio.to_thread(greetings.blacklist_page, page)
    lines = ["⊘ <b>Чёрный список</b>", "",
             f"ID: <b>{data['id_count']}</b> · Username: <b>{data['name_count']}</b>",
             f"Страница {page + 1} из {total_pages}",
             "Удаление автоматической записи сохранит исключение для этого ID.", ""]
    if notice:
        lines[:0] = [_h(notice), ""]
    rows = []
    for user_id, username, source in data["ids"]:
        lines.append(f"• <code>{user_id}</code> {_h('@' + username) if username else ''} "
                     f"({_h(_BLACKLIST_SOURCE_RU.get(source, source))})")
        rows.append((f"× Убрать ID {user_id}", f"gr:black:remove:id:{user_id}:{page}"))
    for username in data["names"]:
        lines.append(f"• @{_h(username)}")
        rows.append((f"× @{username}", f"gr:black:remove:username:{username}:{page}"))
    rows.append(("⌕ Найти по ID / username", "gr:black:search"))
    rows.append(("+ Добавить ID / username", "gr:black:add"))
    rows.append(("↓ Выгрузить весь список", "gr:black:export"))
    rows.append(("▤ Таблица ID и username · CSV", "gr:black:export:csv"))
    if total_pages > 1:
        rows.append(_page_controls("gr:black", page, max(data["id_count"], data["name_count"]), 10))
    rows.append(("⌫ Очистить ручные и импортированные правила", "gr:black:clear:confirm"))
    rows.append(("← К приветствиям", "gr:menu"))
    await _show(target, "\n".join(lines), _kb(*rows))


async def _blacklist_search_context(state: FSMContext, token: str) -> dict:
    saved = await state.get_data()
    if (not saved.get("blacklist_search_query")
        or not token or token != saved.get("blacklist_search_token")):
        raise ValueError("Этот поиск устарел. Откройте чёрный список и начните новый поиск.")
    return saved


async def _blacklist_search(
    target, state: FSMContext, page: int = 0, *, notice: str = "", data: dict | None = None,
) -> None:
    saved = await state.get_data()
    token = str(saved["blacklist_search_token"])
    if data is None:
        data = await asyncio.to_thread(greetings.search_blacklist,
            str(saved["blacklist_search_query"]), page,
            known_usernames=tuple(saved.get("blacklist_search_names") or ()))
    await state.update_data(blacklist_search_names=data["usernames"])
    page = data["page"]
    lines = [
        "⌕ <b>Поиск в чёрном списке</b>", "",
        f"Запрос: <code>{_h(data['query'])}</code>",
        f"Найдено правил: ID — <b>{data['id_count']}</b>, username — <b>{data['name_count']}</b>.",
    ]
    if notice:
        lines[:0] = [_h(notice), ""]
    rows = []
    if not data["id_count"] and not data["name_count"]:
        lines.extend(["", "Совпадений в чёрном списке нет."])
    else:
        lines.append("")
        for user_id, username, source in data["ids"]:
            lines.append(f"• <code>{user_id}</code> {_h('@' + username) if username else ''} "
                         f"({_h(_BLACKLIST_SOURCE_RU.get(source, source))})")
            rows.append((f"× Убрать ID {user_id}", f"gr:br:{token}:i:{user_id}:{page}"))
        for username in data["names"]:
            lines.append(f"• @{_h(username)} · правило по username")
            rows.append((f"× Убрать @{username}", f"gr:br:{token}:u:{username}:{page}"))
        if data["id_count"] and data["name_count"]:
            lines.extend(["", "ID и username — отдельные правила. Для полного снятия блокировки удалите оба."])
        if any(source == "channel_admin" for _, _, source in data["ids"]):
            lines.extend(["", "Удаление автоматической записи сохранит исключение: "
                          "повторная проверка администраторов не добавит этот ID обратно."])
    if data["pages"] > 1:
        lines.append(f"\nСтраница {page + 1} из {data['pages']}")
        rows.append(_page_controls(f"gr:bs:{token}", page, max(data["id_count"], data["name_count"]), 10))
    rows.extend([("⌕ Новый поиск", "gr:black:search"),
                 ("← Весь чёрный список", "gr:black:0"),
                 ("← К приветствиям", "gr:menu")])
    await _show(target, "\n".join(lines), _kb(*rows))


async def _stats(target) -> None:
    report = await asyncio.to_thread(greetings.report)
    lines = ["▤ <b>Статистика приветствий</b>"]
    for key, title in (("today", "Сегодня UTC"), ("week", "7 дней"), ("all", "Всё время")):
        counts = report["buckets"][key]
        total = sum(int(value) for value in counts.values())
        skipped = sum(int(value) for status, value in counts.items() if status.startswith("skipped_"))
        pending = sum(int(counts.get(status, 0)) for status in ("pending", "reserved", "sending"))
        lines.extend([
            "", f"<b>{title}</b> · событий: {total}",
            f"✓ Отправлено: {counts.get('sent', 0)} · × ошибок: {counts.get('failed', 0)}",
            f"» Пропущено: {skipped} · · в очереди: {pending}",
            f"? Исход неизвестен: {counts.get('uncertain', 0)}",
        ])
        complete = int(counts.get("sent", 0)) + int(counts.get("failed", 0))
        if complete:
            lines.append(f"Успех среди завершённых попыток: {100 * counts.get('sent', 0) / complete:.1f}%")
    lines.extend(["", "<b>Частые причины за 7 дней</b>"])
    for status, count in report["skips"][:3]:
        lines.append(f"» {_status(status)}: {count}")
    for kind, count in report["errors"][:3]:
        lines.append(f"× {_error(kind)}: {count}")
    if not report["skips"] and not report["errors"]:
        lines.append("Пропусков и ошибок нет.")
    lines.extend(["", "<b>Последние события</b>"])
    for event_id, status, user_id, kind, offer_id, error in report["recent"][:5]:
        lines.append(f"#{event_id} · {_source(kind)} · {_status(status)} · ID {user_id} · проект {offer_id or '—'}"
                     + (f" · {_error(error)}" if error else ""))
    if not report["recent"]:
        lines.append("Событий пока нет.")
    await _show(target, "\n".join(lines), _kb(
        [("▦ По дням", "gr:stats:days"), ("→ По проектам", "gr:stats:projects")],
        [("· По часам", "gr:stats:hours"), ("⌕ Причины пропусков и ошибок", "gr:stats:reasons")],
        [("→ Источники и ссылки", "gr:stats:errors")],
        [("▤ CSV журнала", "gr:stats:csv"), ("↻ Обновить", "gr:stats")],
        ("← Назад", "gr:menu")))


async def _campaigns(target, page: int = 0) -> None:
    size = 6
    data = await asyncio.to_thread(campaigns.dashboard, page, size)
    page = int(data["page"])
    audience = data["audience"]
    lines = ["▸ <b>Рассылки по контактам</b>", "",
             f"Ответили боту: <b>{audience['interacted']}</b>",
             f"Доступно сейчас: <b>{audience['available']}</b>",
             f"Недоступно: <b>{audience['blocked']}</b>", "",
             "Подача заявки или вступление сами по себе не добавляют контакт."]
    rows = []
    lines.append(f"История рассылок: <b>{data['total']}</b>.")
    if data["total"] > size:
        lines.append(f"Страница {page + 1} из {(data['total'] + size - 1) // size}.")
    for item in data["campaigns"]:
        counts = item["counts"]
        lines.append(f"\n#{item['id']} · {_status(item['status'])} · "
                     f"✓ {counts.get('sent', 0)} / {item['total']} · "
                     f"? {counts.get('uncertain', 0)} · × {counts.get('failed', 0)}")
        if item["status"] in {"queued", "running"}:
            rows.append((f"■ Остановить #{item['id']}", f"gr:campaign:stop:confirm:{item['id']}"))
    if not data["campaigns"]:
        lines.append("Рассылок пока нет.")
    if data["total"] > size:
        rows.append(_page_controls("gr:campaigns", page, int(data["total"]), size))
    rows.extend([("+ Создать рассылку", "gr:campaign:new"),
                 ("↻ Обновить", f"gr:campaigns:{page}"), ("← Назад", "gr:menu")])
    await _show(target, "\n".join(lines), _kb(*rows))


async def _deliver_export(bot, user_id: int, *, blacklist: bool = False, blacklist_format: str = "csv") -> None:
    subject = "чёрного списка" if blacklist else "журнала"
    try:
        async with _EXPORT_SEMAPHORE:
            if not is_owner(user_id):
                return
            _EXPORT_ROOT.mkdir(parents=True, exist_ok=True)
            if _EXPORT_ROOT.is_symlink():
                raise RuntimeError("Unexpected export directory link")
            with tempfile.TemporaryDirectory(prefix="greeting_csv_", dir=_EXPORT_ROOT) as directory:
                builder = greetings.export_csv_parts
                if blacklist:
                    if blacklist_format not in {"csv", "txt"}:
                        raise ValueError("Неизвестный формат выгрузки")
                    builder = export_blacklist_txt if blacklist_format == "txt" else export_blacklist_csv
                generation = asyncio.create_task(asyncio.to_thread(
                    builder, directory))
                try:
                    result = await asyncio.shield(generation)
                except asyncio.CancelledError:
                    # The thread may still hold a database cursor and write a
                    # CSV part. Let it finish before deleting its directory.
                    await asyncio.gather(generation, return_exceptions=True)
                    raise
                if blacklist:
                    if not result.ids and not result.username_rules:
                        await bot.send_message(user_id, "Чёрный список пуст.", parse_mode=None)
                        return
                    paths = result.files
                    caption = (
                        "⊘ Чёрный список · полностью\n"
                        f"ID: {result.ids:,} · с username: {result.ids_with_username:,}\n"
                        f"Отдельных правил по username: {result.username_rules:,}\n"
                        "CSV: ID и известный username.\n"
                        "Для правил по username без ID поле ID пустое."
                    ).replace(",", " ")
                else:
                    paths = result
                    caption = "Журнал приветствий"
                for number, path in enumerate(paths, 1):
                    if not is_owner(user_id):
                        return
                    file_caption = caption
                    group = paths
                    if blacklist and blacklist_format == "txt":
                        if path in result.id_files:
                            group = result.id_files
                            file_caption = (
                                f"⊘ ID для импорта: {result.ids:,}\n"
                                "Только числа — один ID на строку. Без заголовка."
                            ).replace(",", " ")
                        else:
                            group = result.username_files
                            file_caption = (
                                f"⊘ Username для импорта: {result.unique_usernames:,}\n"
                                "@username — один на строку. Без повторов и заголовка.\n"
                                "Включены известные имена из ID и отдельные правила по username."
                            ).replace(",", " ")
                    if len(group) > 1:
                        file_caption += f"\nЧасть {group.index(path)+1}/{len(group)}"
                    for attempt in range(5):
                        try:
                            await bot.send_document(user_id, FSInputFile(path),
                                caption=file_caption,
                                parse_mode=None)
                            break
                        except TelegramRetryAfter as exc:
                            if attempt == 4:
                                raise
                            await asyncio.sleep(max(float(exc.retry_after), 1))
                    if number < len(paths):
                        await asyncio.sleep(0.3)
    except asyncio.CancelledError:
        raise
    except Exception:
        logging.exception("[greeting-ui] Export failed: %s", subject)
        try:
            await bot.send_message(user_id, f"Не удалось завершить выгрузку {subject}. Повторите позже.",
                                   parse_mode=None)
        except Exception:
            pass
    finally:
        if _EXPORT_TASKS.get(user_id) is asyncio.current_task():
            _EXPORT_TASKS.pop(user_id, None)


async def _start_export(c: CallbackQuery, *, blacklist: bool = False, blacklist_format: str = "csv") -> None:
    user_id = int(c.from_user.id)
    if not is_owner(user_id):
        await c.answer("Раздел доступен только владельцу.", show_alert=True)
        return
    existing = _EXPORT_TASKS.get(user_id)
    if existing and not existing.done():
        await c.answer("Выгрузка уже готовится.", show_alert=True)
        return
    task = asyncio.create_task(_deliver_export(c.bot, user_id, blacklist=blacklist,
                              blacklist_format=blacklist_format),
                              name=f"greeting_csv_{user_id}")
    _EXPORT_TASKS[user_id] = task
    await c.answer(f"Формирую весь чёрный список; {blacklist_format.upper()} придёт в личные сообщения."
                   if blacklist else "Формирую журнал; файл придёт отдельным сообщением.")


async def cancel_exports() -> None:
    tasks = list(_EXPORT_TASKS.values())
    for task in tasks:
        task.cancel()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)
    # A SQL INSERT...SELECT may already be running in a worker thread. Wait
    # for its transaction before a data wipe or shutdown can close the engine.
    active_starts = list(_CAMPAIGN_START_TASKS.values())
    if active_starts:
        await asyncio.gather(*active_starts, return_exceptions=True)


async def _launch_campaign(bot, user_id: int, payload: dict, audience: int) -> None:
    try:
        campaign_id = await asyncio.to_thread(campaigns.create_campaign,
            text=payload.get("text", ""), photo=payload.get("photo", ""),
            button_text=payload.get("button_text", ""), button_url=payload.get("button_url", ""),
            actor_id=user_id, expected_audience=audience)
        await bot.send_message(user_id, f"✓ Рассылка #{campaign_id} создана. Прогресс виден в разделе «Рассылки по контактам».",
                               parse_mode=None)
    except ValueError as exc:
        await bot.send_message(user_id, f"Рассылка не запущена: {exc}", parse_mode=None)
    except Exception:
        logging.exception("[greeting-ui] Campaign start failed")
        try:
            await bot.send_message(user_id, "Не удалось создать рассылку. Проверьте раздел и повторите позже.",
                                   parse_mode=None)
        except Exception:
            pass
    finally:
        _CAMPAIGN_START_TASKS.pop(user_id, None)


@router.callback_query(F.data.startswith("gr:"))
async def greeting_callback(c: CallbackQuery, state: FSMContext) -> None:
    if not is_owner(c.from_user.id):
        await c.answer("Раздел доступен только владельцу.", show_alert=True)
        return
    parts = str(c.data or "").split(":")
    try:
        action = parts[1]
        if action == "menu":
            await state.clear()
            await menu(c)
        elif action == "off":
            await asyncio.to_thread(greetings.set_enabled, False, c.from_user.id)
            await menu(c, "■ Приветствия выключены. Уже начатый запрос Telegram отменить нельзя.")
        elif action == "on":
            await _enable(c)
        elif action == "enable":
            if parts[2] == "custom":
                await state.set_state(GreetingInput.waiting)
                await state.update_data(action="duration")
                await _show(c, "Введите срок в минутах (1–525600).",
                            _kb(("← Назад", "gr:on")))
            else:
                revision, minutes = int(parts[2]), int(parts[3])
                data = await asyncio.to_thread(greetings.snapshot)
                if revision != data["revision"]:
                    raise ValueError("Настройки изменились. Откройте включение повторно.")
                projects = ", ".join(_h(p["title"]) for p in data["projects"] if p["enabled"])
                await _show(c, "✓ <b>Подтвердите включение</b>\n\n"
                            f"Проекты: {projects or '—'}\n"
                            f"Частота: {data['quota']} из {data['batch_size']}\n"
                            f"Вариантов: {len(data['variants'])}\n"
                            f"Срок: {'до ручной остановки' if minutes == 0 else str(minutes) + ' мин'}\n\n"
                            "Настройки связаны с этой версией экрана.",
                            _kb(("▷ Подтвердить", f"gr:apply:{revision}:{minutes}"),
                                ("◉ Предпросмотр", "gr:preview:all"),
                                ("← Назад", "gr:on")))
        elif action == "apply":
            await asyncio.to_thread(greetings.set_enabled, True, c.from_user.id,
                                    minutes=int(parts[3]) or None,
                                    expected_revision=int(parts[2]))
            await menu(c, "✓ Приветствия включены.")
        elif action == "freq":
            await _frequency(c, int(parts[2]) if len(parts) > 2 else None)
        elif action == "quota":
            if parts[2] == "custom":
                await state.set_state(GreetingInput.waiting)
                await state.update_data(action="quota")
                await _show(c, "Введите частоту в формате «1 из 20» или «1/20». "
                            "Размер группы — от 1 до 20.", _kb(("← Назад", "gr:freq")))
            else:
                size = int(parts[3]) if len(parts) > 3 else 10
                await asyncio.to_thread(greetings.set_quota, int(parts[2]), c.from_user.id, size)
                await _frequency(c, size)
        elif action == "projects":
            await _projects(c, int(parts[2]) if len(parts) > 2 else 0)
        elif action == "project":
            offer_id, enabled = int(parts[2]), bool(int(parts[3]))
            if enabled:
                from db import Offer, session
                with session() as s:
                    offer = s.get(Offer, offer_id)
                    channel_id = int(offer.channel_id) if offer else None
                if channel_id is None:
                    raise ValueError("Проект не найден.")
                admins = await c.bot.get_chat_administrators(channel_id)
                await asyncio.to_thread(greetings.remember_admins, channel_id,
                                        [int(member.user.id) for member in admins])
            await asyncio.to_thread(greetings.set_project, offer_id, enabled, c.from_user.id)
            await _projects(c)
        elif action == "variants":
            await _variants(c)
        elif action == "variant":
            if parts[2] == "add":
                await state.clear()
                await state.set_state(GreetingInput.waiting)
                await state.update_data(action="variant_text", variant_id=0)
                await _show(c, "Отправьте текст нового варианта. Доступны {name}, {username}, {channel}, {offer}.",
                            _kb(("← Назад", "gr:variants")))
            else:
                await _variant_detail(c, int(parts[2]))
        elif action == "edit":
            kind, variant_id = parts[2], int(parts[3])
            if kind not in {"text", "photo", "button"}:
                raise ValueError("Неизвестное действие.")
            await state.set_state(GreetingInput.waiting)
            await state.update_data(action=f"variant_{kind}", variant_id=variant_id)
            prompt = {"text": "Отправьте новый текст варианта.",
                      "photo": "Отправьте фото, видео MP4 или GIF-анимацию (можно файлом до 20 МБ). Для удаления напишите /remove.",
                      "button": "Отправьте: Название | https://ссылка. Для удаления напишите /remove."}[kind]
            await _show(c, prompt, _kb(("← Вариант", f"gr:variant:{variant_id}")))
        elif action == "delete":
            variant_id = int(parts[3])
            if parts[2] == "confirm":
                await _show(c, f"Удалить вариант #{variant_id}? Уже выбранные сообщения сохранят снимок текста и вложений.",
                            _kb(("⌫ Да, удалить", f"gr:delete:apply:{variant_id}"),
                                ("← Отмена", f"gr:variant:{variant_id}")))
            else:
                await asyncio.to_thread(greetings.remove_variant, variant_id, c.from_user.id)
                await _variants(c)
        elif action == "preview":
            data = await asyncio.to_thread(greetings.snapshot)
            variants = data["variants"] if parts[2] == "all" else [v for v in data["variants"] if v["id"] == int(parts[2])]
            for variant in variants:
                await _preview(c.bot, c.from_user.id, variant)
            await c.answer("Предпросмотр отправлен лично вам.")
        elif action in {"bs", "br"}:
            await _blacklist_search_context(state, parts[2])
            if action == "bs":
                await _blacklist_search(c, state, int(parts[3]))
            else:
                page = int(parts[5])
                kind = {"i": "id", "u": "username"}.get(parts[3])
                if kind is None:
                    raise ValueError("Неизвестный тип правила чёрного списка.")
                removed = await asyncio.to_thread(greetings.remove_blacklist, kind, parts[4],
                                                  actor_id=c.from_user.id)
                await _blacklist_search(c, state, page, notice=(
                    "✓ Правило удалено из чёрного списка." if removed
                    else "Правило уже отсутствует."))
        elif action == "black":
            if len(parts) == 3 and parts[2].isdigit():
                await state.clear()
                await _blacklist(c, int(parts[2]))
            elif parts[2] == "search":
                await state.clear()
                await state.set_state(GreetingInput.waiting)
                await state.update_data(action="blacklist_search")
                await _show(c, "⌕ <b>Поиск в чёрном списке</b>\n\n"
                            "Отправьте один Telegram ID или @username. "
                            "Username можно вводить без @, регистр не важен.\n\n"
                            "Например: <code>123456789</code> или <code>@example</code>.",
                            _kb(("← Отмена поиска", "gr:black:0")))
            elif parts[2] == "export":
                blacklist_format = parts[3] if len(parts) > 3 else "txt"
                if blacklist_format not in {"csv", "txt"}:
                    raise ValueError("Неизвестный формат выгрузки")
                await _start_export(c, blacklist=True, blacklist_format=blacklist_format)
            elif parts[2] == "add":
                await state.set_state(GreetingInput.waiting)
                await state.update_data(action="blacklist")
                await _show(c, "Отправьте один или несколько Telegram ID / @username через пробел, "
                            "либо перешлите сообщение пользователя с доступным ID.",
                            _kb(("← Назад", "gr:black:0")))
            elif parts[2] == "remove":
                removed = await asyncio.to_thread(greetings.remove_blacklist, parts[3], parts[4],
                                                  actor_id=c.from_user.id)
                await _blacklist(c, int(parts[5]), notice=(
                    "✓ Правило удалено из чёрного списка." if removed
                    else "Правило уже отсутствует."))
            elif parts[2] == "clear":
                if parts[3] == "confirm":
                    await _show(c, "Удалить ручные и импортированные правила? Администраторы каналов останутся исключены по ID.",
                                _kb(("⌫ Подтвердить", "gr:black:clear:apply"),
                                    ("← Отмена", "gr:black:0")))
                else:
                    count = await asyncio.to_thread(greetings.clear_blacklist)
                    await menu(c, f"Удалено правил: {count}.")
        elif action == "stats":
            if len(parts) == 2:
                await _stats(c)
            elif parts[2] == "csv":
                await _start_export(c)
            else:
                report = await asyncio.to_thread(greetings.report)
                if parts[2] == "days":
                    lines = [f"{_h(day)} · {_status(status)}: {count}" for day, status, count in report["days"]]
                    title = "▦ <b>Динамика за 7 дней</b>"
                elif parts[2] == "projects":
                    lines = [f"Проект {offer_id or '—'} · {_status(status)}: {count}"
                             for offer_id, status, count in report["offers"]]
                    title = "→ <b>По проектам и статусам</b>"
                elif parts[2] == "hours":
                    lines = [f"{_h(day)} {int(hour):02d}:00 · {_status(status)}: {count}"
                             for day, hour, status, count in report["hours"]]
                    title = "· <b>Последние 24 часа UTC</b>"
                elif parts[2] == "reasons":
                    lines = [f"» {_status(status)}: {count}" for status, count in report["skips"]]
                    lines.extend(f"× {_error(kind)}: {count}" for kind, count in report["errors"])
                    title = "⌕ <b>Причины пропусков и ошибок за 7 дней</b>"
                else:
                    lines = [f"{_source(source)} · {_status(status)}: {count}"
                             for source, status, count in report["sources"]]
                    lines.extend([f"Ссылка +{_h(str(code)[:40])} · {_source(source)} · {_status(status)}: {count}"
                                  for code, source, status, count in report["links"]])
                    title = "→ <b>Источники и ссылки</b>"
                size = 16
                page = int(parts[3]) if len(parts) > 3 else 0
                page = max(0, min(page, max(0, (len(lines) - 1) // size)))
                total_pages = max(1, (len(lines) + size - 1) // size)
                body = _report_text(
                    title + f"\nСтраница {page + 1} из {total_pages}",
                    lines[page * size:(page + 1) * size] or ["Данных нет."],
                )
                rows = []
                if total_pages > 1:
                    rows.append(_page_controls(f"gr:stats:{parts[2]}", page, len(lines), size))
                rows.append(("← К статистике", "gr:stats"))
                await _show(c, body, _kb(*rows))
        elif action == "campaigns":
            await _campaigns(c, int(parts[2]) if len(parts) > 2 else 0)
        elif action == "campaign":
            if parts[2] == "new":
                await state.clear()
                await state.set_state(GreetingInput.waiting)
                await state.update_data(action="campaign_text")
                await _show(c, "Отправьте текст рассылки. Затем можно добавить фото, видео MP4 или GIF и URL-кнопку.",
                            _kb(("← Назад", "gr:campaigns")))
            elif parts[2] == "photo":
                await state.set_state(GreetingInput.waiting)
                await state.update_data(action="campaign_photo")
                await _show(c, "Отправьте фото, видео MP4 или GIF-анимацию (можно файлом до 20 МБ), либо напишите /skip.",
                            _kb(("← Назад", "gr:campaigns")))
            elif parts[2] == "button":
                await state.set_state(GreetingInput.waiting)
                await state.update_data(action="campaign_button")
                await _show(c, "Отправьте: Название | https://ссылка или /skip.",
                            _kb(("← Назад", "gr:campaigns")))
            elif parts[2] == "preview":
                saved = await state.get_data()
                text, photo, button_text, button_url = campaigns.validate_content(
                    saved.get("text", ""), saved.get("photo", ""),
                    saved.get("button_text", ""), saved.get("button_url", ""))
                audience = await asyncio.to_thread(campaigns.audience_summary)
                await _preview(c.bot, c.from_user.id, {
                    "text": text.replace("{", "{{").replace("}", "}}"),
                    "photo": photo, "button_text": button_text, "button_url": button_url,
                })
                token = _campaign_digest(saved)
                await state.update_data(audience=audience["available"], preview_token=token)
                await _show(c, f"▸ <b>Подтвердите рассылку</b>\n\n"
                            f"Получателей сейчас: <b>{audience['available']}</b>\n"
                            "Сообщение выше — точный предпросмотр.",
                            _kb(("✓ Запустить", f"gr:campaign:apply:{audience['available']}:{token}"),
                                [("▨ Фото / GIF", "gr:campaign:photo"), ("→ Кнопка", "gr:campaign:button")],
                                ("← Назад", "gr:campaigns")))
            elif parts[2] == "apply":
                saved = await state.get_data()
                if (int(saved.get("audience", -1)) != int(parts[3])
                    or str(saved.get("preview_token") or "") != str(parts[4])
                    or _campaign_digest(saved) != str(parts[4])):
                    raise ValueError("Предпросмотр устарел.")
                existing = _CAMPAIGN_START_TASKS.get(int(c.from_user.id))
                if existing and not existing.done():
                    await c.answer("Создание рассылки уже выполняется.", show_alert=True)
                    return
                task = asyncio.create_task(_launch_campaign(c.bot, int(c.from_user.id),
                                           dict(saved), int(parts[3])),
                                           name=f"greeting_campaign_create_{int(c.from_user.id)}")
                _CAMPAIGN_START_TASKS[int(c.from_user.id)] = task
                await state.clear()
                await menu(c, "◌ Создаю рассылку; подтверждение придёт отдельно.")
            elif parts[2] == "stop":
                campaign_id = int(parts[4])
                if parts[3] == "confirm":
                    await _show(c, f"Остановить рассылку #{campaign_id}? Уже отправленные сообщения останутся у получателей.",
                                _kb(("■ Остановить", f"gr:campaign:stop:apply:{campaign_id}"),
                                    ("← Отмена", "gr:campaigns")))
                else:
                    await asyncio.to_thread(campaigns.stop_campaign, campaign_id)
                    await _campaigns(c)
        else:
            await c.answer("Экран устарел.", show_alert=True)
    except (ValueError, IndexError, TypeError) as exc:
        await c.answer(str(exc)[:180] or "Некорректные данные.", show_alert=True)
    except TelegramAPIError:
        await c.answer("Telegram не подтвердил действие. Проверьте права бота и повторите.", show_alert=True)
    except Exception:
        logging.exception("[greeting-ui] Callback failed")
        await c.answer("Не удалось выполнить действие. Повторите позже.", show_alert=True)


@router.message(GreetingInput.waiting)
async def greeting_input(m: Message, state: FSMContext) -> None:
    if not m.from_user or not is_owner(m.from_user.id):
        return
    saved = await state.get_data()
    action = saved.get("action")
    raw = str(m.text or m.caption or "").strip()
    try:
        if action == "quota":
            match = re.fullmatch(r"\s*(\d+)\s*(?:/|из)\s*(\d+)\s*", raw, flags=re.IGNORECASE)
            if not match:
                raise ValueError("Введите частоту, например «1 из 20» или «3/10».")
            await asyncio.to_thread(greetings.set_quota,
                                    int(match.group(1)), m.from_user.id, int(match.group(2)))
            await state.clear()
            await menu(m, "Частота сохранена.")
        elif action == "duration":
            minutes = int(raw)
            if not 1 <= minutes <= 525600:
                raise ValueError("Введите срок от 1 минуты до 1 года.")
            data = await asyncio.to_thread(greetings.snapshot)
            await state.clear()
            await _show(m, f"Включить приветствия на {minutes} минут при частоте "
                           f"{data['quota']} из {data['batch_size']}?",
                        _kb(("▷ Подтвердить", f"gr:apply:{data['revision']}:{minutes}"),
                            ("← Назад", "gr:on")))
        elif action == "blacklist_search":
            origin = getattr(m, "forward_origin", None)
            forwarded = getattr(origin, "sender_user", None)
            if not raw and forwarded is not None:
                raw = str(forwarded.id)
            result = await asyncio.to_thread(greetings.search_blacklist, raw)
            await state.clear()
            await state.update_data(blacklist_search_query=result["query"],
                                    blacklist_search_names=result["usernames"],
                                    blacklist_search_token=secrets.token_hex(4))
            await _blacklist_search(m, state, data=result)
        elif action == "blacklist":
            ids, names, errors = greetings.parse_blacklist(raw)
            origin = getattr(m, "forward_origin", None)
            forwarded = getattr(origin, "sender_user", None)
            if forwarded is not None:
                ids.append(int(forwarded.id))
            if not ids and not names:
                raise ValueError("Не найдено корректных ID или username.")
            count_ids, count_names = await asyncio.to_thread(greetings.add_blacklist,
                ids, names, m.from_user.id)
            await state.clear()
            await _show(m, f"Добавлено ID: {count_ids}, username: {count_names}."
                        + (f" Пропущено: {_h(', '.join(errors))}" if errors else ""),
                        _kb(("⊘ Открыть список", "gr:black:0")))
        elif str(action).startswith("variant_"):
            variant_id = int(saved.get("variant_id") or 0)
            data = await asyncio.to_thread(greetings.snapshot)
            existing = next((v for v in data["variants"] if v["id"] == variant_id), None)
            if variant_id and existing is None:
                raise ValueError("Вариант больше не существует.")
            variant = dict(existing or {"text": "", "photo": "", "button_text": "", "button_url": ""})
            if action == "variant_text":
                variant["text"] = raw
            elif action == "variant_photo":
                variant["photo"] = "" if raw == "/remove" else (await resolve_upload_reference(getattr(m, "bot", None), m) or "")
                if not variant["photo"] and raw != "/remove":
                    raise ValueError("Отправьте фото, видео MP4 или GIF-анимацию (можно файлом до 20 МБ), либо /remove.")
            elif action == "variant_button":
                if raw == "/remove":
                    variant["button_text"], variant["button_url"] = "", ""
                else:
                    if "|" not in raw:
                        raise ValueError("Формат: Название | https://ссылка")
                    variant["button_text"], variant["button_url"] = [x.strip() for x in raw.split("|", 1)]
            new_id = await asyncio.to_thread(greetings.save_variant, variant_id or None,
                text=variant["text"], photo=variant["photo"],
                button_text=variant["button_text"], button_url=variant["button_url"],
                actor_id=m.from_user.id)
            await state.clear()
            await _show(m, f"✓ Вариант #{new_id} сохранён.",
                        _kb(("→ Открыть вариант", f"gr:variant:{new_id}"),
                            ("← Все варианты", "gr:variants")))
        elif action == "campaign_text":
            campaigns.validate_content(raw)
            await state.update_data(action="campaign_photo", text=raw, photo="", button_text="", button_url="",
                                    audience=None, preview_token=None)
            await _show(m, "Теперь отправьте фото, видео MP4 или GIF-анимацию (можно файлом до 20 МБ), либо /skip.",
                        _kb(("→ Без вложения", "gr:campaign:button")))
        elif action == "campaign_photo":
            photo = "" if raw == "/skip" else (await resolve_upload_reference(getattr(m, "bot", None), m) or "")
            if not photo and raw != "/skip":
                raise ValueError("Отправьте фото, видео MP4 или GIF-анимацию (можно файлом до 20 МБ), либо /skip.")
            campaigns.validate_content(saved.get("text", ""), photo)
            await state.update_data(action="campaign_button", photo=photo, audience=None, preview_token=None)
            await _show(m, "Теперь отправьте URL-кнопку: Название | https://ссылка или /skip.",
                        _kb(("→ Без кнопки", "gr:campaign:preview")))
        elif action == "campaign_button":
            if raw == "/skip":
                button_text = button_url = ""
            else:
                if "|" not in raw:
                    raise ValueError("Формат: Название | https://ссылка")
                button_text, button_url = [x.strip() for x in raw.split("|", 1)]
            campaigns.validate_content(saved.get("text", ""), saved.get("photo", ""), button_text, button_url)
            await state.update_data(action="campaign_ready", button_text=button_text, button_url=button_url,
                                    audience=None, preview_token=None)
            await _show(m, "Содержание сохранено. Откройте предпросмотр и подтвердите аудиторию.",
                        _kb(("◉ Предпросмотр", "gr:campaign:preview")))
        else:
            await state.clear()
            await menu(m)
    except (ValueError, TypeError) as exc:
        await m.answer(f"× {_h(exc)}", parse_mode="HTML")
    except Exception:
        logging.exception("[greeting-ui] Input failed")
        await m.answer("Не удалось сохранить данные. Повторите позже.")
