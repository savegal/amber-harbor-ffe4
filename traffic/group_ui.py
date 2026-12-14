"""Owner-only setup screen for the team chat.

This is deliberately separate from offer channels and their accounting.
"""
from __future__ import annotations

import asyncio
import html
import logging
import secrets
from datetime import datetime, timezone

from aiogram import F, Router
from aiogram.exceptions import TelegramBadRequest
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import (
    CallbackQuery, ChatAdministratorRights, InlineKeyboardButton,
    InlineKeyboardMarkup, KeyboardButton, KeyboardButtonRequestChat, Message,
    ReplyKeyboardMarkup,
)
from sqlalchemy import case, delete, func, select

from config import CFG
from group_guard import (
    bot_permissions_ok, disable_group, get_config, set_group,
    validate_group, worker_membership_label,
)
from group_existing import request_scan, scan_status
from keyboards import kb_bottom_main_menu
from texts import BTN_CANCEL
from teamlead_access import is_owner
from db import (
    TeamGroupGuardEvent, TeamGroupInactivityAlert, TeamGroupLeave,
    TeamGroupMemberOverride, Worker, session,
)
from stats_service import build_worker_effective_activity_snapshot


router = Router(name="team_group_ui")
_PAGE_SIZE = 8
_REASON_NAMES = {
    "not_interested": "Неинтересно", "not_relevant": "Неактуально",
    "too_difficult": "Сложно", "not_enough_time": "Нет времени",
    "other": "Другая причина", "skip": "Без ответа",
}
_STATUS_NAMES = {
    "removed": "заблокирован", "acknowledged": "заблокирован · просмотрено",
    "failed": "ошибка блокировки", "allowed": "разрешён владельцем",
}


class GroupSetup(StatesGroup):
    waiting_chat = State()


def _menu_markup(configured: bool, enabled: bool = True) -> InlineKeyboardMarkup:
    rows = [
        [InlineKeyboardButton(text="+ Выбрать группу", callback_data="tg:choose")],
        [InlineKeyboardButton(text="↻ Обновить", callback_data="tg:menu")],
    ]
    if configured and enabled:
        rows.insert(1, [InlineKeyboardButton(text="Ⅱ Отключить группу", callback_data="tg:disable:confirm")])
    elif configured:
        rows.insert(1, [InlineKeyboardButton(text="▷ Включить контроль", callback_data="tg:enable")])
    if configured:
        rows.extend([
            [InlineKeyboardButton(text="⊘ Стоп-слова", callback_data="gsw:menu:0")],
            [InlineKeyboardButton(text="◎ Состав команды", callback_data="tg:roster:0")],
            *([[InlineKeyboardButton(text="⌕ Проверить прежних участников",
                                    callback_data="tg:scan")]] if enabled else []),
            [InlineKeyboardButton(text="≡ Случаи блокировки", callback_data="tg:list:incidents:0"),
             InlineKeyboardButton(text="→ Выходы", callback_data="tg:list:departures:0")],
            [InlineKeyboardButton(text="▤ Причины выхода", callback_data="tg:departure_stats")],
            [InlineKeyboardButton(text="✓ Разрешённые в группе", callback_data="tg:list:exceptions:0")],
        ])
    rows.append([InlineKeyboardButton(text="← Админ-панель", callback_data="admin")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def _departure_metrics_tx(s, group_id: int) -> dict:
    # One statement gives all counters the same snapshot while replies arrive.
    people = select(func.count(func.distinct(TeamGroupLeave.user_tg_id))).where(
        TeamGroupLeave.group_id == group_id).correlate(None).scalar_subquery()
    rows = s.execute(select(TeamGroupLeave.reason, func.count(),
        func.sum(case(((TeamGroupLeave.reason == "other") &
            (func.length(func.trim(func.coalesce(TeamGroupLeave.reason_text, ""))) > 0), 1), else_=0)),
        people,
    ).where(TeamGroupLeave.group_id == group_id).group_by(TeamGroupLeave.reason)).all()
    reasons = {str(reason): int(count) for reason, count, _comments, _people in rows if reason is not None}
    departures = sum(int(row[1]) for row in rows)
    other_comments = sum(int(row[2] or 0) for row in rows)
    return {"reasons": reasons, "departures": departures, "participants": int(rows[0][3]) if rows else 0,
            "answered": sum(count for reason, count in reasons.items() if reason != "skip"),
            "skipped": reasons.get("skip", 0),
            "unanswered": int(departures) - sum(reasons.values()), "other_comments": other_comments}


def _reason_ranking(metrics: dict) -> list[tuple[str, int]]:
    order = {key: index for index, key in enumerate(_REASON_NAMES)}
    return sorted(((key, int(count)) for key, count in metrics.get("reasons", {}).items()
                   if key != "skip" and count), key=lambda item: (-item[1], order.get(item[0], 99), item[0]))


def _departure_statistics(group_id: int) -> tuple[str, InlineKeyboardMarkup]:
    with session() as s:
        metrics = _departure_metrics_tx(s, group_id)
    lines = ["▤ <b>Причины выхода из команды</b>", "За всё время учёта",
             f"\nВсего выходов: <b>{metrics['departures']}</b>",
             f"Разных участников: <b>{metrics['participants']}</b>",
             f"Выбрали причину: <b>{metrics['answered']}</b>",
             f"Не захотели отвечать: <b>{metrics['skipped']}</b>",
             f"Не выбрали ответ: <b>{metrics['unanswered']}</b>"]
    ranking = _reason_ranking(metrics)
    if ranking:
        top = [html.escape(_REASON_NAMES.get(key, key)) for key, count in ranking if count == ranking[0][1]]
        lines.append("\n<b>Чаще всего" + (" · поровну" if len(top) > 1 else "") + "</b>\n" + " · ".join(top))
        lines.append("\n<b>Причины по частоте</b>")
        for index, (key, count) in enumerate(ranking, 1):
            percent = f"{100 * count / metrics['answered']:.1f}".rstrip("0").rstrip(".").replace(".", ",")
            lines.append(f"{index}. {html.escape(_REASON_NAMES.get(key, key))} — <b>{count}</b> · {percent}%")
        other_count = metrics["reasons"].get("other", 0)
        if other_count:
            lines.append(f"\nДругую причину описали: <b>{metrics['other_comments']}/{other_count}</b>")
    else:
        lines.append("\nПричины пока не указаны.")
    lines.append("\nⓘ Доли рассчитаны среди выбравших причину. Повторный выход человека — отдельный случай.")
    markup = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="↻ Обновить", callback_data="tg:departure_stats")],
        [InlineKeyboardButton(text="≡ История выходов", callback_data="tg:list:departures:0")],
        [InlineKeyboardButton(text="← Группа", callback_data="tg:menu")],
    ])
    return "\n".join(lines), markup


def _metrics(config: dict | None) -> dict:
    if not config:
        return {"removed": 0, "failed": 0, "reasons": {}, "departures": 0,
                "answered": 0, "exceptions": 0, "undelivered": 0}
    group_id = int(config["chat_id"])
    with session() as s:
        guard = dict(s.execute(select(TeamGroupGuardEvent.status, func.count())
            .where(TeamGroupGuardEvent.group_id == group_id)
            .group_by(TeamGroupGuardEvent.status)).all())
        departure_metrics = _departure_metrics_tx(s, group_id)
        exceptions = int(s.scalar(select(func.count()).select_from(TeamGroupMemberOverride)
            .where(TeamGroupMemberOverride.group_id == group_id)) or 0)
        undelivered = int(s.scalar(select(func.count()).select_from(TeamGroupLeave)
            .where(TeamGroupLeave.group_id == group_id,
                   TeamGroupLeave.notification_status.in_(("failed", "unavailable")))) or 0)
        inactive_alerts = int(s.scalar(select(func.count()).select_from(TeamGroupInactivityAlert)
            .where(TeamGroupInactivityAlert.group_id == group_id,
                   TeamGroupInactivityAlert.notified_at.is_not(None))) or 0)
    return {"removed": int(guard.get("removed", 0)) + int(guard.get("acknowledged", 0))
            + int(guard.get("allowed", 0)),
            "failed": int(guard.get("failed", 0)), **departure_metrics,
            "exceptions": exceptions, "undelivered": undelivered,
            "inactive_alerts": inactive_alerts}


def _screen(config: dict | None, note: str = "", metrics: dict | None = None,
            rights_warning: str = "", existing_scan: dict | None = None) -> str:
    prefix = f"{html.escape(note)}\n\n" if note else ""
    if config:
        status = (f"<b>{html.escape(str(config.get('title') or 'Командная группа'))}</b>\n"
                  f"ID: <code>{int(config['chat_id'])}</code>\n"
                  f"Статус: {'включено' if config.get('enabled') else 'контроль выключен'}")
    else:
        status = "Группа пока не подключена."
    summary = ""
    if metrics and config:
        summary = (f"\n\nСовпадений с чёрным списком: <b>{metrics['removed'] + metrics['failed']}</b>"
                   + (f" · ошибок удаления: <b>{metrics['failed']}</b>" if metrics['failed'] else "")
                   + f"\nРазрешены владельцем: <b>{metrics['exceptions']}</b>"
                   + f"\nВыходов: <b>{metrics['departures']}</b> · причин указано: <b>{metrics['answered']}</b>")
        summary += f"\nУведомлений о 30 днях без трафика: <b>{metrics['inactive_alerts']}</b>"
        if metrics["undelivered"]:
            summary += f"\nНе удалось спросить причину: <b>{metrics['undelivered']}</b>"
        ranking = _reason_ranking(metrics)
        if ranking:
            top = ranking[0]
            summary += f"\nЧастая причина: {html.escape(_REASON_NAMES.get(top[0], top[0]))} — {top[1]}"
    warning = f"\n\n! {html.escape(rights_warning)}" if rights_warning else ""
    if config:
        if existing_scan:
            scan_label = {
                "running": "идёт", "complete": "завершена", "partial": "завершена с ошибками",
                "failed": "не удалась", "stopped": "остановлена",
            }.get(existing_scan["status"], "ещё не запускалась")
            scan_line = (f"\nПроверка прежних участников: <b>{scan_label}</b> · "
                         f"{existing_scan['checked']}/{existing_scan['total']} известных ID"
                         f" · удалено: {existing_scan['removed']}")
            if existing_scan["errors"]:
                scan_line += f" · ошибок: {existing_scan['errors']}"
        else:
            scan_line = "\nПроверка прежних участников: <b>ещё не запускалась</b>"
    else:
        scan_line = ""
    return (prefix + "◎ <b>Группа команды</b>\n\n" + status + warning + summary
            + scan_line + "\n\n"
            "Бот проверяет новых участников по чёрному списку приветствий. "
            "Запрещённые аккаунты удаляются, а владельцу приходит уведомление с кнопкой разблокировки.\n\n"
            "Чтобы человек из чёрного списка не увидел сообщения, включите в Telegram "
            "вступление только по заявке, используйте ссылки с одобрением и отключите "
            "старые ссылки с прямым входом. Не добавляйте участников напрямую: при таком "
            "входе бот блокирует их сразу после события Telegram, но вход уже произошёл.\n\n"
            "После подключения бот проверяет по ID уже известных ему людей. "
            "Telegram не предоставляет боту полный список прежних участников группы.\n\n"
            "Каждый час бот проверяет одобренных трафферов в группе и сообщает владельцу, "
            "если за 30 дней не было заявок или подписок. Решение о блокировке остаётся за владельцем.\n\n"
            "Команда может вызвать /top в чате, когда топ включён в настройках бота.\n\n"
            "После выхода участнику предлагается указать причину. "
            "Стоп-слова настраиваются отдельно: бот удаляет сообщение, накладывает мут и ждёт решения владельца.\n\n"
            "Для контроля бот должен быть администратором группы с правами удалять сообщения, блокировать участников и приглашать пользователей.")


async def show(target: CallbackQuery | Message, note: str = "") -> None:
    config = await asyncio.to_thread(get_config)
    metrics = await asyncio.to_thread(_metrics, config)
    existing_scan = (
        await asyncio.to_thread(scan_status, int(config["chat_id"])) if config else None
    )
    rights_warning = ""
    if config and config.get("enabled"):
        try:
            if not await asyncio.wait_for(
                bot_permissions_ok(target.bot, int(config["chat_id"])), timeout=5.0
            ):
                rights_warning = "У бота недостаточно прав для удаления участников и обработки заявок."
        except Exception:
            logging.warning("Could not verify team group permissions", exc_info=True)
            rights_warning = "Не удалось проверить права бота в группе."
    text = _screen(config, note, metrics, rights_warning, existing_scan)
    markup = _menu_markup(bool(config), bool(config and config.get("enabled")))
    if isinstance(target, CallbackQuery):
        try:
            await target.message.edit_text(text, reply_markup=markup, parse_mode="HTML")
        except TelegramBadRequest as exc:
            if "message is not modified" not in str(exc).lower():
                await target.message.answer(text, reply_markup=markup, parse_mode="HTML")
        await target.answer()
    else:
        await target.answer(text, reply_markup=markup, parse_mode="HTML")


def _history_page(group_id: int, kind: str, requested_page: int) -> tuple[str, InlineKeyboardMarkup]:
    model = {"incidents": TeamGroupGuardEvent, "departures": TeamGroupLeave,
             "exceptions": TeamGroupMemberOverride}[kind]
    heading = {"incidents": "Случаи блокировки", "departures": "Выходы из команды",
               "exceptions": "Разрешённые в группе"}[kind]
    order_column = (TeamGroupMemberOverride.allowed_at if kind == "exceptions" else model.id)
    with session() as s:
        total = int(s.scalar(select(func.count()).select_from(model)
            .where(model.group_id == group_id)) or 0)
        pages = max(1, (total + _PAGE_SIZE - 1) // _PAGE_SIZE)
        page = max(0, min(int(requested_page), pages - 1))
        rows = list(s.scalars(select(model).where(model.group_id == group_id)
            .order_by(order_column.desc()).offset(page * _PAGE_SIZE).limit(_PAGE_SIZE)))
        symbol = {"incidents": "≡", "departures": "→", "exceptions": "✓"}[kind]
        lines = [f"{symbol} <b>{heading}</b>", f"Всего: <b>{total}</b>"]
        buttons: list[list[InlineKeyboardButton]] = []
        for row in rows:
            if kind == "incidents":
                name = html.escape(str(row.display_name or row.username or row.user_tg_id))
                status = _STATUS_NAMES.get(row.status, row.status)
                lines.append(f"\n• {name} · <code>{row.user_tg_id}</code>\n  {status}")
                buttons.append([InlineKeyboardButton(
                    text=f"≡ Открыть случай #{row.id}", callback_data=f"tg:case:{row.id}:{page}")])
            elif kind == "departures":
                if row.reason is not None:
                    reason = _REASON_NAMES.get(row.reason, row.reason)
                elif row.notification_status == "unavailable":
                    reason = "личное сообщение недоступно"
                elif row.notification_status == "failed":
                    reason = "ошибка отправки вопроса"
                else:
                    reason = "ожидает ответа"
                stamp = row.left_at.strftime("%d.%m %H:%M") if row.left_at else "—"
                lines.append(f"\n• <a href=\"tg://user?id={row.user_tg_id}\">{row.user_tg_id}</a>"
                             f" · {stamp} UTC\n  {html.escape(reason)}")
                if row.reason == "other":
                    if row.reason_text:
                        excerpt = row.reason_text[:140] + ("…" if len(row.reason_text) > 140 else "")
                        lines.append("  " + html.escape(excerpt))
                        buttons.append([InlineKeyboardButton(text=f"▤ Ответ #{row.id}",
                            callback_data=f"tg:departure:{row.id}:{page}")])
                    elif row.reason_text is None:
                        lines.append("  пояснение пока не получено")
            else:
                stamp = row.allowed_at.strftime("%d.%m.%Y") if row.allowed_at else "—"
                lines.append(f"\n• <a href=\"tg://user?id={row.user_tg_id}\">{row.user_tg_id}</a>"
                             f" · разрешён {stamp}")
                buttons.append([InlineKeyboardButton(
                    text=f"≋ Управлять {row.user_tg_id}",
                    callback_data=f"tg:exception:{group_id}:{row.user_tg_id}:{page}")])
    if not rows:
        lines.append("\nПока нет записей.")
    if kind == "departures":
        buttons.insert(0, [InlineKeyboardButton(text="▤ Статистика причин", callback_data="tg:departure_stats")])
    if pages > 1:
        lines.append(f"\nСтраница {page + 1}/{pages}")
        nav: list[InlineKeyboardButton] = []
        if page > 0:
            nav.extend([
                InlineKeyboardButton(text="«", callback_data=f"tg:list:{kind}:0"),
                InlineKeyboardButton(text="‹", callback_data=f"tg:list:{kind}:{page - 1}"),
            ])
        if page < pages - 1:
            nav.extend([
                InlineKeyboardButton(text="›", callback_data=f"tg:list:{kind}:{page + 1}"),
                InlineKeyboardButton(text="»", callback_data=f"tg:list:{kind}:{pages - 1}"),
            ])
        buttons.append(nav)
    buttons.append([InlineKeyboardButton(text="← Группа", callback_data="tg:menu")])
    return "\n".join(lines), InlineKeyboardMarkup(inline_keyboard=buttons)


def _departure_detail(group_id: int, leave_id: int, page: int) -> tuple[str, InlineKeyboardMarkup] | None:
    with session() as s:
        row = s.get(TeamGroupLeave, leave_id)
        if row is None or int(row.group_id) != group_id:
            return None
        stamp = row.left_at.strftime("%d.%m.%Y %H:%M") if row.left_at else "—"
        reason = _REASON_NAMES.get(row.reason, row.reason or "Не выбран")
        text = (f"▤ <b>Выход #{row.id}</b>\n\nУчастник: <code>{row.user_tg_id}</code>\n"
                f"Когда: {stamp} UTC\nПричина: <b>{html.escape(reason)}</b>")
        if row.reason == "other":
            text += "\n\n<b>Пояснение</b>\n" + html.escape(row.reason_text or "Не указано")
    return text, InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="← Выходы", callback_data=f"tg:list:departures:{page}")],
        [InlineKeyboardButton(text="▤ Статистика причин", callback_data="tg:departure_stats")],
    ])


async def _edit_screen(c: CallbackQuery, text: str, markup: InlineKeyboardMarkup) -> None:
    try:
        await c.message.edit_text(text, reply_markup=markup, parse_mode="HTML")
    except TelegramBadRequest as exc:
        if "message is not modified" not in str(exc).lower():
            await c.message.answer(text, reply_markup=markup, parse_mode="HTML")
    await c.answer()


def _roster_snapshot(requested_page: int) -> tuple[int, int, int, list[dict]]:
    """Page known approved traffers; Telegram membership is checked separately."""
    with session() as s:
        eligible = (Worker.is_approved.is_(True),)
        owner_ids = [int(value) for value in CFG.ADMIN_IDS]
        if owner_ids:
            eligible += (Worker.tg_id.notin_(owner_ids),)
        total = int(s.scalar(select(func.count()).select_from(Worker)
            .where(*eligible)) or 0)
        pages = max(1, (total + _PAGE_SIZE - 1) // _PAGE_SIZE)
        page = max(0, min(int(requested_page), pages - 1))
        workers = s.scalars(select(Worker).where(*eligible)
            .order_by(Worker.id.desc()).offset(page * _PAGE_SIZE).limit(_PAGE_SIZE)).all()
        rows: list[dict] = []
        now_utc = datetime.now(timezone.utc)
        for worker in workers:
            latest = build_worker_effective_activity_snapshot(
                s, int(worker.id), now_utc
            ).get("last_lead_at")
            rows.append({
                "id": int(worker.id), "tg_id": int(worker.tg_id),
                "name": str(worker.display_name or worker.username or worker.tg_id),
                "username": str(worker.username or ""), "blocked": bool(worker.is_blocked),
                "last_lead_at": latest, "approved_at": worker.approved_at,
                "created_at": worker.created_at,
            })
    return page, pages, total, rows


def _days_without_leads_short(row: dict, now_utc: datetime) -> str:
    value = row["last_lead_at"] or row["approved_at"] or row["created_at"]
    if value is None:
        return "нет данных"
    value_utc = value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
    days = max(0, int((now_utc - value_utc).total_seconds() // 86400))
    return f"{days} д." + (" · заявок ещё не было" if row["last_lead_at"] is None else "")


async def _roster_page(bot, config: dict, requested_page: int) -> tuple[str, InlineKeyboardMarkup]:
    page, pages, total, rows = await asyncio.to_thread(_roster_snapshot, requested_page)
    semaphore = asyncio.Semaphore(4)

    async def status_for(row: dict) -> str:
        async with semaphore:
            return await worker_membership_label(bot, row["tg_id"], config=config)

    statuses = await asyncio.gather(*(status_for(row) for row in rows))
    lines = ["◎ <b>Состав команды</b>",
             "Одобренные трафферы бота · статус группы проверяется при открытии.",
             f"Всего: <b>{total}</b>"]
    buttons: list[list[InlineKeyboardButton]] = []
    now = datetime.now(timezone.utc)
    for index, (row, membership) in enumerate(zip(rows, statuses), start=page * _PAGE_SIZE + 1):
        name = html.escape(row["name"])
        username = html.escape("@" + row["username"] if row["username"] else "без username")
        access = "заблокирован" if row["blocked"] else "одобрен"
        lines.append(
            f"\n{index}. <b>{name}</b> · {username}\n"
            f"   Группа: {membership} · Бот: {access}\n"
            f"   Без заявок: {_days_without_leads_short(row, now)}"
        )
        buttons.append([InlineKeyboardButton(
            text=f"◎ Карточка · {row['name'][:24]}",
            callback_data=f"adm_w:{row['id']}:team:{page}",
        )])
    if not rows:
        lines.append("\nОдобренных трафферов пока нет.")
    if pages > 1:
        lines.append(f"\nСтраница {page + 1}/{pages}")
        nav: list[InlineKeyboardButton] = []
        if page > 0:
            nav.extend([
                InlineKeyboardButton(text="«", callback_data="tg:roster:0"),
                InlineKeyboardButton(text="‹", callback_data=f"tg:roster:{page - 1}"),
            ])
        if page < pages - 1:
            nav.extend([
                InlineKeyboardButton(text="›", callback_data=f"tg:roster:{page + 1}"),
                InlineKeyboardButton(text="»", callback_data=f"tg:roster:{pages - 1}"),
            ])
        buttons.append(nav)
    buttons.append([InlineKeyboardButton(text="↻ Обновить", callback_data=f"tg:roster:{page}")])
    buttons.append([InlineKeyboardButton(text="← Группа", callback_data="tg:menu")])
    return "\n".join(lines), InlineKeyboardMarkup(inline_keyboard=buttons)


def _case_detail(group_id: int, event_id: int, page: int = 0) -> tuple[str, InlineKeyboardMarkup] | None:
    with session() as s:
        row = s.get(TeamGroupGuardEvent, event_id)
        if row is None or int(row.group_id) != group_id:
            return None
        name = html.escape(str(row.display_name or "без имени"))
        username = html.escape("@" + row.username if row.username else "нет")
        status = html.escape(_STATUS_NAMES.get(row.status, row.status))
        when = row.created_at.strftime("%d.%m.%Y %H:%M") if row.created_at else "—"
        text = (f"◎ <b>Случай #{row.id}</b>\n\n"
                f"Имя: {name}\nUsername: {username}\n"
                f"ID: <code>{row.user_tg_id}</code>\n"
                f"Когда: {when} UTC\n"
                f"Событие: {'заявка на вступление' if row.source_kind == 'request' else 'проверка прежних участников' if row.source_kind == 'existing' else 'вступление'}\n"
                f"Совпадение: {html.escape(row.matched_by)} — {html.escape(row.matched_value)}\n"
                f"Результат: <b>{status}</b>")
        buttons = [[InlineKeyboardButton(text="◎ Открыть чат", url=f"tg://user?id={row.user_tg_id}")]]
        if row.status == "failed":
            buttons.append([InlineKeyboardButton(text="↻ Повторить блокировку",
                         callback_data=f"team_guard:retry:{row.id}:{page}")])
        if row.status != "allowed":
            buttons.append([InlineKeyboardButton(text="✓ Разрешить в группе",
                         callback_data=f"team_guard:allow:{row.id}:{page}")])
        buttons.append([InlineKeyboardButton(text="← Случаи",
                         callback_data=f"tg:list:incidents:{max(0, page)}")])
        return text, InlineKeyboardMarkup(inline_keyboard=buttons)


def _exception_detail(group_id: int, user_id: int, page: int = 0) -> tuple[str, InlineKeyboardMarkup] | None:
    with session() as s:
        row = s.get(TeamGroupMemberOverride, (group_id, user_id))
        if row is None:
            return None
        when = row.allowed_at.strftime("%d.%m.%Y %H:%M") if row.allowed_at else "—"
    text = ("◎ <b>Исключение для группы</b>\n\n"
            f"ID: <code>{user_id}</code>\nРазрешён: {when} UTC\n\n"
            "Человек может вступить в эту группу, хотя остаётся в чёрном списке приветствий.")
    markup = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="◎ Открыть чат", url=f"tg://user?id={user_id}")],
        [InlineKeyboardButton(text="⊘ Отменить разрешение",
                              callback_data=f"tg:revoke:{group_id}:{user_id}:{page}")],
        [InlineKeyboardButton(text="← Разрешённые", callback_data=f"tg:list:exceptions:{page}")],
    ])
    return text, markup


def _remove_exception(group_id: int, user_id: int) -> None:
    with session() as s, s.begin():
        s.execute(delete(TeamGroupMemberOverride).where(
            TeamGroupMemberOverride.group_id == group_id,
            TeamGroupMemberOverride.user_tg_id == user_id,
        ))


def _item_and_page(parts: list[str]) -> tuple[int, int] | None:
    if len(parts) not in {3, 4} or not parts[2].isdigit():
        return None
    if len(parts) == 4 and not parts[3].isdigit():
        return None
    try:
        return int(parts[2]), int(parts[3]) if len(parts) == 4 else 0
    except ValueError:
        return None


def _group_item_and_page(parts: list[str], current_group_id: int) -> tuple[int, int] | None:
    if len(parts) != 5 or not parts[3].isdigit() or not parts[4].isdigit():
        return None
    try:
        group_id = int(parts[2])
        user_id = int(parts[3])
        page = int(parts[4])
    except ValueError:
        return None
    if group_id != current_group_id:
        return None
    return user_id, page


def _request_markup(request_id: int) -> ReplyKeyboardMarkup:
    rights = ChatAdministratorRights(
        is_anonymous=False,
        can_manage_chat=True,
        can_delete_messages=True,
        can_manage_video_chats=False,
        can_restrict_members=True,
        can_promote_members=False,
        can_change_info=False,
        can_invite_users=True,
        can_post_stories=False,
        can_edit_stories=False,
        can_delete_stories=False,
        can_post_messages=False,
        can_edit_messages=False,
        can_pin_messages=False,
        can_manage_topics=False,
        can_manage_direct_messages=False,
        can_manage_tags=False,
        can_send_welcome_messages=False,
    )
    return ReplyKeyboardMarkup(
        keyboard=[
            [KeyboardButton(text="◎ Выбрать группу", request_chat=KeyboardButtonRequestChat(
                request_id=request_id, chat_is_channel=False,
                user_administrator_rights=rights, bot_administrator_rights=rights,
                request_title=True))],
            [KeyboardButton(text=BTN_CANCEL)],
        ], resize_keyboard=True, one_time_keyboard=True,
    )


@router.callback_query(F.data.startswith("tg:"))
async def callback(c: CallbackQuery, state: FSMContext) -> None:
    if not c.from_user or not is_owner(c.from_user.id):
        await c.answer("Доступно только владельцу бота.", show_alert=True)
        return
    if not c.message or str(getattr(c.message.chat.type, "value", c.message.chat.type)) != "private":
        await c.answer("Откройте раздел в личном чате с ботом.", show_alert=True)
        return
    action = str(c.data or "").split(":")
    if len(action) < 2:
        await c.answer("Экран устарел.", show_alert=True)
        return
    if action[1] == "menu":
        choosing = bool((await state.get_data()).get("team_group_request_id"))
        await state.clear()
        if choosing:
            await c.message.answer("Выбор группы закрыт.", reply_markup=kb_bottom_main_menu())
        await show(c)
    elif action[1] == "scan":
        config = await asyncio.to_thread(get_config)
        if not config or not config["enabled"]:
            await c.answer("Сначала включите контроль группы.", show_alert=True)
            return
        request_scan()
        await show(c, "Проверка известных боту прежних участников запрошена. Обновите экран позже.")
    elif action[1] == "roster":
        if len(action) != 3 or not action[2].isdigit():
            await c.answer("Страница недоступна.", show_alert=True)
            return
        config = await asyncio.to_thread(get_config)
        if not config:
            await show(c)
            return
        await c.answer()
        text, markup = await _roster_page(c.bot, config, int(action[2]))
        try:
            await c.message.edit_text(text, reply_markup=markup, parse_mode="HTML")
        except TelegramBadRequest as exc:
            if "message is not modified" not in str(exc).lower():
                await c.message.answer(text, reply_markup=markup, parse_mode="HTML")
    elif action[1] == "list":
        if len(action) != 4 or action[2] not in {"incidents", "departures", "exceptions"}:
            await c.answer("Экран устарел.", show_alert=True)
            return
        config = await asyncio.to_thread(get_config)
        if not config:
            await show(c)
            return
        try:
            page = int(action[3])
        except ValueError:
            await c.answer("Страница недоступна.", show_alert=True)
            return
        text, markup = await asyncio.to_thread(_history_page, int(config["chat_id"]), action[2], page)
        await _edit_screen(c, text, markup)
    elif action[1] == "departure_stats":
        config = await asyncio.to_thread(get_config)
        if not config:
            await show(c)
            return
        await _edit_screen(c, *await asyncio.to_thread(_departure_statistics, int(config["chat_id"])))
    elif action[1] == "departure":
        config = await asyncio.to_thread(get_config)
        item = _item_and_page(action)
        if not config or item is None:
            await c.answer("Выход не найден.", show_alert=True)
            return
        leave_id, page = item
        detail = await asyncio.to_thread(_departure_detail, int(config["chat_id"]), leave_id, page)
        if detail is None:
            await c.answer("Выход не найден в текущей группе.", show_alert=True)
            return
        await _edit_screen(c, *detail)
    elif action[1] == "case":
        config = await asyncio.to_thread(get_config)
        item = _item_and_page(action)
        if not config or item is None:
            await c.answer("Случай не найден.", show_alert=True)
            return
        event_id, page = item
        detail = await asyncio.to_thread(_case_detail, int(config["chat_id"]), event_id, page)
        if detail is None:
            await c.answer("Случай не найден в текущей группе.", show_alert=True)
            return
        await _edit_screen(c, *detail)
    elif action[1] == "exception":
        config = await asyncio.to_thread(get_config)
        item = _group_item_and_page(action, int(config["chat_id"])) if config else None
        if not config or item is None:
            await c.answer("Исключение не найдено.", show_alert=True)
            return
        user_id, page = item
        detail = await asyncio.to_thread(_exception_detail, int(config["chat_id"]), user_id, page)
        if detail is None:
            await c.answer("Исключение уже удалено.", show_alert=True)
            return
        await _edit_screen(c, *detail)
    elif action[1] == "revoke":
        config = await asyncio.to_thread(get_config)
        item = _group_item_and_page(action, int(config["chat_id"])) if config else None
        if not config or item is None:
            await c.answer("Исключение не найдено.", show_alert=True)
            return
        user_id, page = item
        detail = await asyncio.to_thread(_exception_detail, int(config["chat_id"]), user_id, page)
        if detail is None:
            await c.answer("Исключение уже удалено.", show_alert=True)
            return
        await _edit_screen(c,
            "⊘ <b>Отменить разрешение?</b>\n\n"
            f"Аккаунт <code>{user_id}</code> будет заблокирован в группе и больше не сможет войти. "
            "Чёрный список приветствий при этом не изменится.",
            InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="⊘ Заблокировать в группе",
                                      callback_data=f"tg:revoke_apply:{config['chat_id']}:{user_id}:{page}")],
                [InlineKeyboardButton(text=BTN_CANCEL,
                                      callback_data=f"tg:exception:{config['chat_id']}:{user_id}:{page}")],
            ]))
    elif action[1] == "revoke_apply":
        config = await asyncio.to_thread(get_config)
        item = _group_item_and_page(action, int(config["chat_id"])) if config else None
        if not config or item is None:
            await c.answer("Исключение не найдено.", show_alert=True)
            return
        user_id, page = item
        if await asyncio.to_thread(_exception_detail, int(config["chat_id"]), user_id) is None:
            await c.answer("Исключение уже удалено.", show_alert=True)
            return
        try:
            already_banned = False
            try:
                member = await c.bot.get_chat_member(int(config["chat_id"]), user_id)
                raw_status = getattr(member, "status", "")
                already_banned = str(getattr(raw_status, "value", raw_status)).lower() == "kicked"
            except Exception:
                pass  # A missing member still needs a ban to prevent the next entry.
            if not already_banned:
                await c.bot.ban_chat_member(int(config["chat_id"]), user_id,
                                            revoke_messages=True)
        except Exception:
            logging.exception("Could not revoke team group exception for %s", user_id)
            await c.answer("Не удалось заблокировать аккаунт. Проверьте права бота.", show_alert=True)
            return
        try:
            await asyncio.to_thread(_remove_exception, int(config["chat_id"]), user_id)
        except Exception:
            logging.exception("Account %s was banned, but group exception was not removed", user_id)
            await c.answer("Аккаунт заблокирован, но не удалось сохранить отмену. Повторите действие.",
                           show_alert=True)
            return
        await _edit_screen(c, "Аккаунт заблокирован в группе; разрешение отменено.",
            InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="← Разрешённые",
                                      callback_data=f"tg:list:exceptions:{page}")],
            ]))
    elif action[1] == "choose":
        request_id = secrets.randbelow(2_147_483_647) + 1
        await state.set_state(GroupSetup.waiting_chat)
        await state.update_data(team_group_request_id=request_id)
        await c.answer()
        await c.message.answer(
            "◎ <b>Подключение группы команды</b>\n\n"
            "Добавьте бота администратором группы с правами удалять участников и приглашать пользователей. "
            "Затем нажмите «Выбрать группу». Можно также отправить числовой ID группы.",
            reply_markup=_request_markup(request_id), parse_mode="HTML",
        )
    elif action[1] == "enable":
        config = await asyncio.to_thread(get_config)
        if not config:
            await c.answer("Сначала выберите группу.", show_alert=True)
            return
        try:
            await set_group(c.bot, int(config["chat_id"]), int(c.from_user.id))
        except ValueError as exc:
            await c.answer(str(exc), show_alert=True)
            return
        except Exception:
            logging.exception("Could not re-enable team group %s", config["chat_id"])
            await c.answer("Не удалось проверить права бота. Повторите позже.", show_alert=True)
            return
        request_scan()
        await show(c, "Контроль группы включён.")
    elif action[1] == "replace_apply":
        data = await state.get_data()
        chat_id = data.get("team_group_pending_chat_id")
        if not chat_id or len(action) != 3 or action[2] != str(chat_id):
            await c.answer("Выбор группы устарел. Начните заново.", show_alert=True)
            return
        try:
            await set_group(c.bot, int(chat_id), int(c.from_user.id))
        except ValueError as exc:
            await c.answer(str(exc), show_alert=True)
            return
        except Exception:
            logging.exception("Could not replace team group %s", chat_id)
            await c.answer("Не удалось подключить группу. Проверьте права бота.", show_alert=True)
            return
        request_scan()
        await state.clear()
        await c.message.answer("Группа команды изменена.", reply_markup=kb_bottom_main_menu())
        await show(c, "Новая группа подключена. Контроль прежней группы прекращён.")
    elif action[1] == "replace_cancel":
        await state.clear()
        await c.message.answer("Замена группы отменена.", reply_markup=kb_bottom_main_menu())
        await show(c)
    elif action[1] == "disable":
        if len(action) > 2 and action[2] == "confirm":
            await c.message.edit_text(
                "Отключить контроль группы? Уже удалённые Telegram аккаунты останутся заблокированы в группе, "
                "пока вы не разблокируете их вручную или кнопкой из уведомления.",
                reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                    [InlineKeyboardButton(text="Ⅱ Отключить", callback_data="tg:disable:apply")],
                    [InlineKeyboardButton(text="← Назад", callback_data="tg:menu")],
                ]), parse_mode="HTML",
            )
            await c.answer()
        elif len(action) > 2 and action[2] == "apply":
            await asyncio.to_thread(disable_group, int(c.from_user.id))
            await show(c, "Контроль группы отключён.")
        else:
            await c.answer("Экран устарел.", show_alert=True)
    else:
        await c.answer("Экран устарел.", show_alert=True)


@router.message(GroupSetup.waiting_chat)
async def choose_group(m: Message, state: FSMContext) -> None:
    if not m.from_user or not is_owner(m.from_user.id) or m.chat.type != "private":
        return
    if (m.text or "").strip().casefold() in {"отмена", "отменить", "/cancel", BTN_CANCEL.casefold()}:
        await state.clear()
        await m.answer("Выбор группы отменён.", reply_markup=kb_bottom_main_menu())
        await show(m)
        return
    data = await state.get_data()
    shared = getattr(m, "chat_shared", None)
    try:
        if shared is not None:
            if int(shared.request_id) != int(data.get("team_group_request_id") or 0):
                raise ValueError("Это выбор из старой формы. Нажмите актуальную кнопку.")
            chat_id = int(shared.chat_id)
        else:
            chat_id = int((m.text or "").strip())
        if chat_id >= 0:
            raise ValueError("Нужен ID группы или супергруппы, он обычно начинается с минуса.")
    except (TypeError, ValueError) as exc:
        message = str(exc) if str(exc) and "invalid literal" not in str(exc) else "Выберите группу кнопкой или отправьте её числовой ID."
        await m.answer(message, reply_markup=_request_markup(int(data["team_group_request_id"])))
        return
    current = await asyncio.to_thread(get_config)
    if current and int(current["chat_id"]) != chat_id:
        try:
            new_title = await validate_group(m.bot, chat_id)
        except ValueError as exc:
            await m.answer(html.escape(str(exc)), parse_mode="HTML",
                           reply_markup=_request_markup(int(data["team_group_request_id"])))
            return
        except Exception:
            logging.exception("Could not validate replacement team group %s", chat_id)
            await m.answer("Не удалось проверить новую группу. Проверьте права бота и повторите.",
                           reply_markup=_request_markup(int(data["team_group_request_id"])))
            return
        await state.update_data(team_group_pending_chat_id=chat_id)
        await m.answer("Группа выбрана. Подтвердите замену ниже.",
                       reply_markup=kb_bottom_main_menu())
        await m.answer(
            "! <b>Заменить группу команды?</b>\n\n"
            f"Сейчас подключена: {html.escape(str(current.get('title') or current['chat_id']))}.\n"
            f"Новая группа: {html.escape(new_title)} · <code>{chat_id}</code>.\n\n"
            "После замены бот перестанет проверять новых участников прежней группы. "
            "Её старые события не попадут в статистику офферов.",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="✓ Подключить новую группу",
                                      callback_data=f"tg:replace_apply:{chat_id}")],
                [InlineKeyboardButton(text="← Оставить прежнюю", callback_data="tg:replace_cancel")],
            ]), parse_mode="HTML",
        )
        return
    try:
        await set_group(m.bot, chat_id, int(m.from_user.id))
    except ValueError as exc:
        await m.answer(html.escape(str(exc)), parse_mode="HTML",
                       reply_markup=_request_markup(int(data["team_group_request_id"])))
        return
    except Exception:
        logging.exception("Could not connect team group %s", chat_id)
        await m.answer("Не удалось проверить группу. Проверьте права бота и повторите.",
                       reply_markup=_request_markup(int(data["team_group_request_id"])))
        return
    request_scan()
    await state.clear()
    await m.answer("Группа подключена.", reply_markup=kb_bottom_main_menu())
    await show(m)
