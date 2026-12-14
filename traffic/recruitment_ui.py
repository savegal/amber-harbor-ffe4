"""Private owner controls for recruitment replies."""

from __future__ import annotations

import html
import logging

from aiogram import F, Router
from aiogram.exceptions import TelegramAPIError, TelegramBadRequest
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import CallbackQuery, Message
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError

from autoresponder_service import ReplyError
from db import Worker, session
from recruitment_approval import MAX_DELAY as MAX_APPROVAL_DELAY, approval_panel, change_approval
from recruitment_funnel import PERIODS, change_followup, followup_panel, run_report
from recruitment_funnel_ui import (
    funnel_help, funnel_view, followup_history_view, followup_senders_view, followup_view, sources_view,
)
from recruitment_presentation import (
    Section, action as button, back, clipped, compact_table, duration, event_time, label, number,
    page_label, pages, panel, paragraph, quotation,
)
from recruitment_service import PAGE_SIZE, RECRUITMENT, RecruitmentSetupRequired, owner_id, run_db, word_ref
from utils import edit_panel


router = Router(name="owner_recruitment")
LOG = logging.getLogger(__name__)
EDIT_FIELDS = {
    "delay_seconds": ("Задержка первого ответа", "Введи число секунд от 0 до 3600."),
    "first_text": ("Первый ответ", "Отправь текст со ссылкой одним сообщением."),
    "yes_text": ("Ответ при наличии опыта", "Отправь новый текст."),
    "no_text": ("Ответ при отсутствии опыта", "Отправь новый текст."),
    "yes_keys": ("Фразы при наличии опыта", "Введи все нужные слова и фразы. По одной на строку."),
    "no_keys": ("Фразы при отсутствии опыта", "Введи все нужные слова и фразы. По одной на строку."),
    "follow_text": ("Текст напоминания", "Отправь сообщение, которое получит кандидат."),
    "follow_delay": ("Задержка напоминания", "Введи время в минутах от 1 до 43200. 10 часов — 600 минут."),
    "approval_delay": ("Задержка автоприёма", "Введи число минут от 0 до 1440. Ноль — приём сразу после проверки."),
}
STATUS = {
    "new": "Ожидает решения", "first_pending": "Первый ответ в очереди",
    "first_sending": "Первый ответ отправляется", "wait_second": "Первый ответ отправлен",
    "second_pending": "Второй ответ в очереди", "second_sending": "Второй ответ отправляется",
    "done": "Цепочка завершена", "silent": "Без автоответа",
}
PREVIEWS = {
    "first_text": ("Первый ответ", "replies"),
    "yes_text": ("Ответ с опытом", "replies"),
    "no_text": ("Ответ без опыта", "replies"),
    "follow_text": ("Текст напоминания", "follow"),
}


class RecruitmentInput(StatesGroup):
    value = State()


def _allowed(user, chat):
    return user and int(user.id) == owner_id() and chat and chat.type == "private"


def _worker_for_panel(actor):
    with session() as s:
        return s.scalar(select(Worker).where(Worker.tg_id == actor))


async def _show(target, text, markup):
    worker = await run_db(_worker_for_panel, target.from_user.id)
    if worker is not None:
        await edit_panel(
            target.bot, worker, text, markup, parse_mode="HTML",
            message=target.message if isinstance(target, CallbackQuery) else None,
        )
        return
    if isinstance(target, Message):
        await target.answer(str(text), reply_markup=markup, parse_mode="HTML")
        return
    try:
        await target.message.edit_text(str(text), reply_markup=markup, parse_mode="HTML")
    except TelegramBadRequest as exc:
        if "message is not modified" not in str(exc).lower():
            await target.message.answer(str(text), reply_markup=markup, parse_mode="HTML")


async def _home(target, actor):
    p = await run_db(RECRUITMENT.repo.panel, actor)
    ready = p["activation_issue"] is None
    if ready:
        connection = "готово"
    elif p["connected"]:
        connection = "нужна проверка"
    else:
        connection = "отключено"
    selected = (f"{number(p['sources'])} из {number(p['sources_connected'])}"
                if p["sources_connected"] else "пока нет")
    second_status = "включён" if p["second_enabled"] else "выключен"
    status_line = f"{'●' if p['enabled'] else '○'} <b>Автоответы {'включены' if p['enabled'] else 'выключены'}</b>"
    hint = (
        "Бот отвечает кандидатам от твоего имени в новых чатах."
        if p["enabled"] else
        (html.escape(p["activation_issue"]) if p["activation_issue"] else "Подключение готово. Можно включить ответы.")
    )
    summary_rows = [
        ("↔ Личный аккаунт", connection),
        ("◇ Подключённые трафферы", selected),
        ("◷ Первый ответ", duration(p["delay"])),
        (f"{'●' if p['second_enabled'] else '○'} Второй ответ", second_status),
    ]
    summary_body = (
        f"↔ Личный аккаунт · <b>{connection}</b>\n"
        f"◇ Подключённые трафферы · <b>{selected}</b>\n"
        f"◷ Первый ответ · <b>{duration(p['delay'])}</b>\n"
        f"{'●' if p['second_enabled'] else '○'} Второй ответ · <b>{second_status}</b>"
    )
    connection_button = button("↔ Подключение", "recruit:connection", "primary" if not ready else None)
    top_row = []
    if p["enabled"]:
        top_row.append(button("Ⅱ Выключить ответы", "recruit:enabled:0", "danger"))
    elif ready:
        top_row.append(button("▶ Включить ответы", "recruit:enabled:1", "success"))
    top_row.append(connection_button)
    actions = [
        top_row,
        [button("◇ Трафферы", "recruit:sources:0:connected"), button("◷ Ответы", "recruit:replies")],
        [button("⊘ Стоп-слова", "recruit:words:0"), button("▤ Журнал", "recruit:history:0")],
        [button("▥ Воронка", "recruit:funnel:30:all", "primary"), button("✉ Напоминания", "recruit:follow")],
        [button("✓ Автоприём заявок", "recruit:approval")],
        [button("← Главное меню", "menu")],
    ]
    sections = [
        Section("◇ Сводка настроек", summary_body, rich=compact_table(("Параметр", "Статус"), summary_rows)),
    ]
    await _show(target, *panel("Набор в команду", "◎", intro=f"{status_line}\n{hint}",
                               sections=sections, actions=actions))


async def _connection(target, actor, *, refresh_failed=False):
    p = await run_db(RECRUITMENT.repo.panel, actor)
    checks = [
        (p["connected"], "↔ Подключение", "есть", "нет"),
        (p["can_reply"], "✎ Право ответа", "есть", "не выдано"),
        (p["confirmed"], "✉ Новые чаты", "подтверждены", "ждут подтверждения"),
        (p["manual_seen"], "✓ Ручной ответ", "проверен", "по желанию"),
    ]
    body = "\n".join(f"{'✓' if ok else '○'} {name}: <b>{yes if ok else no}</b>" for ok, name, yes, no in checks)
    table_rows = [(name, f"{'✓' if ok else '○'} {yes if ok else no}") for ok, name, yes, no in checks]
    next_step = p["activation_issue"]
    if not next_step:
        next_step = "Подключение готово. " + ("Автоответы включены." if p["enabled"] else "Можно включить ответы.")
    elif not p["connected"]:
        next_step += "\nЕсли бот уже подключён, переподключи его или попроси тестовый аккаунт написать в новый чат."
    if refresh_failed:
        next_step = "Не удалось проверить сохранённое подключение в Telegram.\n\n" + next_step
    rows = [[button("↻ Обновить статус", "recruit:connection:refresh")]]
    if p["connected"] and p["can_reply"] and not p["confirmed"]:
        rows.insert(0, [button("✓ Подтвердить новые чаты", f"recruit:confirm:{p['scope_token']}", "success")])
    elif not p["activation_issue"] and not p["enabled"]:
        rows.insert(0, [button("▶ Включить ответы", "recruit:enabled:1", "success")])
    rows.append(back())
    guide = ("✓ Бот уже получил ручное сообщение от твоего аккаунта." if p["manual_seen"] else
             "По желанию проверь ручной ответ в новом тестовом чате и обнови статус.")
    guide += "\nДля отметки о прочтении разреши боту читать сообщения в «Автоматизации чатов»."
    guide += "\nЧтобы остановить автоматизацию в отдельном чате, поставь бота на паузу в самом чате Telegram."
    await _show(target, *panel("Подключение личного аккаунта", "↔",
                               sections=[
                                   Section("◎ Статус доступа", body, rich=compact_table(("Проверка", "Статус"), table_rows)),
                                   Section("⇢ Следующий шаг", next_step),
                                   Section("ⓘ Проверка ручного ответа", guide),
                               ],
                               actions=rows))


async def _replies(target, actor):
    p = await run_db(RECRUITMENT.repo.panel, actor)
    on = p["second_enabled"]
    first = html.escape(clipped(p["first_text"], 290))
    sections = [
        Section("✉ Первый ответ", f"<blockquote>{first}</blockquote>", rich=quotation(first)),
    ]
    for key, heading in (("yes", "✓ Если есть опыт"), ("no", "○ Если опыта нет")):
        phrases = html.escape(clipped(p[f"{key}_keys"].replace("\n", " · "), 160))
        text = html.escape(clipped(p[f"{key}_text"], 240))
        trigger = f"◈ Фразы · <b>{phrases}</b>"
        sections.append(Section(heading, f"{trigger}\n<blockquote>{text}</blockquote>",
                                rich=paragraph(trigger) + quotation(text)))
    intro = (f"◷ Задержка первого ответа · <b>{duration(p['delay'])}</b>\n"
             f"{'●' if on else '○'} Второй ответ · <b>{'включён' if on else 'выключен'}</b>")
    actions = [
        [button("✎ Текст 1-го", "recruit:edit:first_text"), button("◷ Задержка", "recruit:edit:delay_seconds")],
        [button("▤ Весь первый ответ", "recruit:preview:first_text:0"),
         button("Ⅱ Выкл. 2-й ответ" if on else "▶ Вкл. 2-й ответ", f"recruit:second:{int(not on)}",
                "danger" if on else "success")],
        [button("✎ Фразы (есть опыт)", "recruit:edit:yes_keys"), button("✎ Текст (есть опыт)", "recruit:edit:yes_text")],
        [button("✎ Фразы (нет опыта)", "recruit:edit:no_keys"), button("✎ Текст (нет опыта)", "recruit:edit:no_text")],
        [button("▤ Весь ответ (да)", "recruit:preview:yes_text:0"),
         button("▤ Весь ответ (нет)", "recruit:preview:no_text:0")],
        back(),
    ]
    await _show(target, *panel("Ответы и задержка", "◷", intro=intro, sections=sections, actions=actions))


async def _approval(target, actor):
    data = await run_db(approval_panel, actor)
    active, delay, counts = data["active"], data["delay"], data["counts"]
    group = html.escape(data["group"] or "не подключена")
    intro = (f"<b>{'● Автоприём включён' if active else '○ Автоприём выключен'}</b>\n"
             f"◎ Группа · {group}\n◷ После подачи заявки · <b>{duration(delay * 60)}</b>")
    if active and not data["observing"]:
        intro += "\n⚠ Приём приостановлен. Проверь подключение личного аккаунта."
    guidance = (
        "Бот принимает новые заявки после однозначного ответа об отсутствии опыта и доставки второго сообщения. "
        "Ответы об опыте и спорные случаи остаются на ручное рассмотрение. "
        "Перед приёмом бот проверяет чёрный список и наличие заявки."
    )
    sections = [
        Section("◈ Как работает", guidance),
        Section("▤ Заявки",
                f"Готовы к проверке · <b>{number(counts.get('ready', 0))}</b>\n"
                f"Автоматически принято · <b>{number(counts.get('accepted', 0))}</b>"),
    ]
    statuses = {"accepted": "✓ Принят", "review": "◈ На ручную проверку", "closed": "○ Заявка закрыта",
                "unknown": "? Telegram не подтвердил результат", "blocked": "⊘ Чёрный список"}
    if data["recent"]:
        recent = [
            f"{statuses[state]} · <code>{peer}</code>" + (f" · @{html.escape(username)}" if username else "")
            for peer, username, state in data["recent"]
        ]
        sections.append(Section("◎ Последние результаты", "\n".join(recent)))
    actions = [
        [button("Ⅱ Выключить" if active else "▶ Включить", f"recruit:approve_on:{int(not active)}",
                "danger" if active else "success"),
         button("◷ Задержка", "recruit:edit:approval_delay")],
        [button("↻ Обновить", "recruit:approval")],
        back(),
    ]
    await _show(target, *panel("Автоприём заявок", "✓", intro=intro, sections=sections, actions=actions))


async def _preview(target, actor, field, page):
    title, destination = PREVIEWS[field]
    if field == "follow_text":
        text = (await run_report(followup_panel, actor))["text"]
    else:
        text = (await run_db(RECRUITMENT.repo.panel, actor))[field]
    # 1700 code points stay below 4096 UTF-16 units even with astral emoji.
    size = 1700
    page = max(0, min(page, (len(text) - 1) // size))
    chunk = html.escape(text[page * size:(page + 1) * size])
    buttons = pages(f"recruit:preview:{field}", page, len(text), size)
    buttons += [[button("✎ Изменить текст", f"recruit:edit:{field}", "primary")], back(destination)]
    await _show(target, *panel(title, "▤", intro=page_label(page, len(text), size),
                               sections=[Section(body=f"<blockquote>{chunk}</blockquote>", rich=quotation(chunk))],
                               actions=buttons))


async def _sources(target, actor, state, page):
    data = await state.get_data()
    query = data.get("recruit_query", "")
    connected = data.get("recruit_connected_only", True)
    rows, page, total = await run_db(RECRUITMENT.repo.sources, actor, page, query, connected_only=connected)
    intro = (f"<b>{'С подключённым автоответчиком' if connected else 'Все трафферы'}</b>"
             f" · {number(total)}")
    if query:
        intro += f"\nПоиск · <b>{html.escape(label(query))}</b>"
    buttons = [[button("◇ С автоответчиком", "recruit:sources:0:connected", "primary" if connected else None),
                button("◎ Все трафферы", "recruit:sources:0:all", None if connected else "primary")]]
    entries = []
    body_lines = []
    table_rows = []
    for row in rows:
        name = row["display_name"] or row["username"] or row["tg_id"]
        status = "✓" if row["enabled"] else "○"
        conn_label = "● подключён" if row["connected"] else "○ без подключения"
        suffix = " · без подключения" if not connected and not row["connected"] else ""
        body_lines.append(f"{status} <b>{html.escape(label(name, 32))}</b> · {conn_label}")
        table_rows.append((f"◇ {label(name, 22)}", "● Подключён" if row["connected"] else "○ Нет",
                           "✓ Разрешён" if row["enabled"] else "○ Исключён"))
        entries.append(button(f"{status} {label(name, 20)}{suffix}",
                              f"recruit:source:{row['id']}:{int(not row['enabled'])}:{page}"))
    entry_rows = [entries[i:i + 2] for i in range(0, len(entries), 2)]
    search = [button("⌕ Поиск", "recruit:find")]
    if query:
        search.append(button("× Сбросить", "recruit:clear"))
    if entries:
        sections = [Section(
            "◇ Разрешение на ответы", "\n".join(body_lines),
            rich=compact_table(("Траффер", "Автоответчик", "Набор"), table_rows),
        )]
    else:
        sections = [Section(
            body="По этому фильтру трафферов нет." if query or connected else "Пока нет доступных трафферов."
        )]
    footer = "✓ Разрешено · ○ Исключён. Новые трафферы разрешены автоматически."
    if page_text := page_label(page, total, PAGE_SIZE):
        footer = page_text + "\n" + footer
    all_actions = buttons + entry_rows + [search] + pages("recruit:sources", page, total, PAGE_SIZE) + [back()]
    await _show(target, *panel("Трафферы для набора", "◇", intro=intro, sections=sections,
                               actions=all_actions, footer=footer))


async def _words(target, actor, page):
    rows, page, total = await run_db(RECRUITMENT.repo.words, actor, page)
    lines = []
    table_rows = []
    delete_buttons = []
    for index, row in enumerate(rows, start=page * PAGE_SIZE + 1):
        lines.append(f"{index}. {html.escape(row['label'])}")
        table_rows.append((str(index), f"⊘ {row['label']}"))
        delete_buttons.append(
            button(f"× {index}. {label(row['label'], 20)}", f"recruit:remove:{word_ref(row['key'])}:{page}", "danger")
        )
    delete_rows = [delete_buttons[i:i + 2] for i in range(0, len(delete_buttons), 2)]
    if lines:
        sections = [Section(
            "⊘ Список на странице", "\n".join(lines),
            rich=compact_table(("№", "Стоп-слово или фраза"), table_rows),
        )]
    else:
        sections = [Section(body="Список пуст. Можно добавить слово или целую фразу.")]
    intro = f"<b>{number(total)} в списке</b>\nСовпадение во время задержки отменяет первый ответ."
    actions = (
        delete_rows
        + [[button("+ Добавить списком", "recruit:edit:words", "primary")]]
        + pages("recruit:words", page, total, PAGE_SIZE)
        + [back()]
    )
    await _show(target, *panel("Стоп-слова", "⊘", intro=intro, sections=sections,
                               actions=actions, footer=page_label(page, total, PAGE_SIZE)))


async def _history(target, actor, page):
    rows, page, total = await run_db(RECRUITMENT.repo.history, actor, page)
    sections = []
    for index, row in enumerate(rows, start=page * PAGE_SIZE + 1):
        name = label(row["name"] or "Без имени", 38)
        user_tag = f"@{html.escape(row['username'])}" if row["username"] else "без @username"
        when, rich_when = event_time(row["changed_at"])
        status = STATUS.get(row["status"], "Статус неизвестен")
        icon = "✓" if row["status"] == "done" else "⊘" if row["status"] == "silent" else "◷"
        candidate_line = f"✉ Юзернейм: <b>{user_tag}</b> · ID <code>{row['peer_id']}</code>"
        if row["source_worker"] or row["source_account_id"]:
            worker = html.escape(label(row["source_worker"] or f"ID {row['source_worker_id']}", 32))
            worker_tag = f" (@{html.escape(row['source_worker_username'])})" if row["source_worker_username"] else ""
            account = html.escape(label(row["source_account"] or "Рабочий аккаунт", 28))
            account_id = f" · <code>{row['source_account_id']}</code>" if row["source_account_id"] else ""
            source_line = f"◇ Траффер: <b>{worker}</b>{worker_tag}\n↔ Аккаунт: <b>{account}</b>{account_id}"
        else:
            source_line = "◇ Траффер: <i>без автоответчика (прямое обращение)</i>"
        plain_lines = [candidate_line, source_line, f"{icon} Статус: <b>{status}</b> · ◷ {when}"]
        rich_lines = [candidate_line, source_line, f"{icon} Статус: <b>{status}</b> · ◷ {rich_when}"]
        if row["reason"]:
            reason = f"ⓘ {html.escape(clipped(row['reason'], 150))}"
            plain_lines.append(reason)
            rich_lines.append(reason)
        sections.append(Section(
            f"◎ {index}. {name}", "\n".join(plain_lines), rich=paragraph("\n".join(rich_lines))
        ))
    if not sections:
        sections.append(Section(body="Здесь появятся новые диалоги с кандидатами."))
    page_info = page_label(page, total, PAGE_SIZE)
    intro = f"Всего диалогов: <b>{number(total)}</b>" + (f" · {page_info}" if page_info else "")
    actions = pages("recruit:history", page, total, PAGE_SIZE) + [
        [button("↻ Обновить", f"recruit:history:{page}")],
        back(),
    ]
    await _show(target, *panel("Журнал набора", "▤", intro=intro, sections=sections,
                               actions=actions, footer=page_info))


async def _ask(c, state, field):
    if field == "words":
        title, prompt, target = "Добавить стоп-слова", "По одному слову или фразе на строку.", "words:0"
    elif field == "query":
        title, prompt, target = "Поиск траффера", "Введи имя, username или Telegram ID.", "sources:0"
    else:
        title, prompt = EDIT_FIELDS[field]
        target = {"follow_delay": "follow", "follow_text": "follow", "approval_delay": "approval"}.get(field, "replies")
    await state.update_data(recruit_field=field)
    await state.set_state(RecruitmentInput.value)
    await _show(c, *panel(title, "✎", intro=prompt, actions=[back(target, text="← Отменить")]))


@router.callback_query(F.data.startswith("recruit:"))
async def action(c: CallbackQuery, state: FSMContext):
    if not c.message or not _allowed(c.from_user, c.message.chat):
        await c.answer("Раздел доступен только владельцу набора.", show_alert=True)
        return
    if not RECRUITMENT.accepting_updates:
        await c.answer("Раздел временно недоступен.", show_alert=True)
        return
    actor = c.from_user.id
    parts = c.data.split(":")
    command = parts[1]
    try:
        await state.set_state(None)
        if command == "home":
            await _home(c, actor)
        elif command == "connection":
            refresh_failed = False
            if parts[2:] == ["refresh"]:
                try:
                    await RECRUITMENT.restore_connection(c.bot, actor)
                except (TelegramAPIError, ReplyError):
                    refresh_failed = True
            await _connection(c, actor, refresh_failed=refresh_failed)
        elif command == "confirm":
            await run_db(RECRUITMENT.repo.change, actor, "confirm", parts[2])
            await _connection(c, actor)
        elif command == "enabled" and parts[2] in ("0", "1"):
            try:
                await run_db(RECRUITMENT.repo.change, actor, "enabled", parts[2] == "1")
            except RecruitmentSetupRequired:
                await _connection(c, actor)
            else:
                await _home(c, actor)
        elif command == "replies":
            await _replies(c, actor)
        elif command == "approval":
            await _approval(c, actor)
        elif command == "approve_on" and parts[2] in ("0", "1"):
            await run_db(change_approval, actor, "enabled", parts[2] == "1")
            await _approval(c, actor)
        elif command == "preview" and parts[2] in PREVIEWS:
            await _preview(c, actor, parts[2], int(parts[3]))
        elif command in ("funnel", "funnel_sources", "funnel_help"):
            days = int(parts[2])
            if days not in PERIODS:
                raise ReplyError("Неизвестный период.")
            if command == "funnel_sources":
                await _show(c, *await sources_view(actor, days, int(parts[3])))
            else:
                source = None if parts[3] == "all" else int(parts[3])
                if source is not None and not 0 <= source <= 2_147_483_647:
                    raise ReplyError("Неизвестный источник.")
                if command == "funnel_help":
                    await _show(c, *funnel_help(days, parts[3]))
                else:
                    await _show(c, *await funnel_view(actor, days, source))
        elif command == "follow":
            await _show(c, *await followup_view(actor))
        elif command == "follow_senders":
            await _show(c, *await followup_senders_view(actor))
        elif command == "follow_history":
            await _show(c, *await followup_history_view(actor, int(parts[2])))
        elif command == "follow_set":
            field, raw = parts[2:4]
            if field == "sender":
                value = raw
            elif field in ("enabled", "skip_messaged", "skip_started", "skip_lead") and raw in ("0", "1"):
                value = raw == "1"
            else:
                raise ReplyError("Неизвестная настройка.")
            await run_report(change_followup, actor, field, value)
            await _show(c, *await followup_view(actor))
        elif command == "second" and parts[2] in ("0", "1"):
            await run_db(RECRUITMENT.repo.change, actor, "second_enabled", parts[2] == "1")
            await _replies(c, actor)
        elif command == "sources":
            if len(parts) > 3:
                if parts[3] not in ("connected", "all"):
                    raise ReplyError("Неизвестный фильтр.")
                await state.update_data(recruit_connected_only=parts[3] == "connected")
            await _sources(c, actor, state, int(parts[2]))
        elif command == "source" and parts[3] in ("0", "1"):
            worker_id = int(parts[2])
            if not 0 < worker_id <= 2_147_483_647:
                raise ReplyError("Некорректный ID траффера.")
            await run_db(RECRUITMENT.repo.set_source, actor, worker_id, parts[3] == "1")
            await _sources(c, actor, state, int(parts[4]))
        elif command == "find":
            await _ask(c, state, "query")
        elif command == "clear":
            await state.update_data(recruit_query="")
            await _sources(c, actor, state, 0)
        elif command == "words":
            await _words(c, actor, int(parts[2]))
        elif command == "remove":
            await run_db(RECRUITMENT.repo.remove_word, actor, parts[2])
            await _words(c, actor, int(parts[3]))
        elif command == "edit" and parts[2] in (*EDIT_FIELDS, "words"):
            await _ask(c, state, parts[2])
        elif command == "history":
            await _history(c, actor, int(parts[2]))
        else:
            raise ReplyError("Кнопка устарела. Открой раздел заново.")
    except ReplyError as exc:
        await c.answer(str(exc), show_alert=True)
    except (IndexError, ValueError):
        await c.answer("Некорректная кнопка.", show_alert=True)
    except SQLAlchemyError:
        LOG.exception("[recruitment] Owner screen unavailable")
        await c.answer("Раздел временно недоступен.", show_alert=True)
    else:
        await c.answer()


@router.message(RecruitmentInput.value, F.chat.type == "private")
async def enter(message: Message, state: FSMContext):
    if not _allowed(message.from_user, message.chat):
        await state.clear()
        return
    if not RECRUITMENT.accepting_updates:
        await message.answer("Раздел временно недоступен.", parse_mode=None)
        return
    actor = message.from_user.id
    field = (await state.get_data()).get("recruit_field")
    text = message.text
    if not text:
        await message.answer("Отправь настройку обычным текстом.", parse_mode=None)
        return
    try:
        if field == "query":
            await state.update_data(recruit_query=text.strip()[:100])
            await state.set_state(None)
            await _sources(message, actor, state, 0)
        elif field == "words":
            await run_db(RECRUITMENT.repo.add_words, actor, text)
            await state.set_state(None)
            await _words(message, actor, 0)
        elif field in ("follow_delay", "follow_text"):
            if field == "follow_delay":
                raw = text.strip()
                if not raw.isascii() or not raw.isdecimal() or len(raw) > 5:
                    raise ReplyError("Укажи количество минут от 1 до 43200.")
                await run_report(change_followup, actor, "delay_minutes", int(raw))
            else:
                await run_report(change_followup, actor, "text", text)
            await state.set_state(None)
            await _show(message, *await followup_view(actor))
        elif field == "approval_delay":
            raw = text.strip()
            if not raw.isascii() or not raw.isdecimal() or len(raw) > len(str(MAX_APPROVAL_DELAY)):
                raise ReplyError("Укажи количество минут от 0 до 1440.")
            await run_db(change_approval, actor, "delay", int(raw))
            await state.set_state(None)
            await _approval(message, actor)
        elif field in EDIT_FIELDS:
            value = text
            if field == "delay_seconds":
                if not text.strip().isascii() or not text.strip().isdecimal() or len(text.strip()) > 4:
                    raise ReplyError("Введи число секунд от 0 до 3600.")
                value = int(text)
            await run_db(RECRUITMENT.repo.change, actor, field, value)
            await state.set_state(None)
            await _replies(message, actor)
        else:
            await state.set_state(None)
            await _home(message, actor)
    except ReplyError as exc:
        await message.answer(str(exc), parse_mode=None)
    except SQLAlchemyError:
        LOG.exception("[recruitment] Owner input unavailable")
        await message.answer("Раздел временно недоступен.", parse_mode=None)
