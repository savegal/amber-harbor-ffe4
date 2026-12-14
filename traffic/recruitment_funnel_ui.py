"""Mobile Telegram views for recruitment conversion and follow-ups."""

from __future__ import annotations

import html

from recruitment_funnel import ACTIVE_DAYS, PERIODS, followup_history, followup_panel, funnel, run_report
from recruitment_presentation import (
    Section, action as button, back, clipped, compact_table, duration, event_time,
    label, number, page_label, pages, panel, paragraph, quotation,
)


PERIOD_LABELS = {7: "7 дней", 30: "30 дней", 90: "90 дней", 0: "Всё время"}
SENDER_LABELS = {"auto": "Личка → бот", "owner": "Личка владельца", "bot": "Основной бот"}
OUTCOMES = {
    "off": "выключено", "group": "группа изменилась", "left": "вышел из группы",
    "outside": "вне набора", "blacklist": "чёрный список", "already": "уже обработано",
    "stopword": "сработало стоп-слово",
    "started": "уже открыл бота", "lead": "уже есть заявка", "messaged": "написал тебе в личку",
    "pending": "личное сообщение в обработке", "unreachable": "личка недоступна",
    "unknown_silence": "история лички после вступления недоступна",
    "membership": "не удалось проверить группу", "bot": "бот недоступен", "rate": "лимит Telegram",
    "interrupted": "Telegram не подтвердил доставку", "owner": "из твоей лички", "bot_sent": "из бота",
}
def _share(numerator, denominator):
    return (f"{100 * numerator / denominator:.1f}%".replace(".", ",")) if denominator else "—"


def _source_name(source, name):
    return label(name or f"Траффер {source}") if source else "Без источника"


def _period_buttons(days, source):
    return [
        button("◷ Всё" if not value else f"◷ {value} д.",
               f"recruit:funnel:{value}:{source if source is not None else 'all'}")
        for value in PERIODS if value != days
    ]


def _metric_section(title, items, note):
    rows = [(name, number(amount), _share(amount, base)) for name, amount, base in items]
    body = "\n".join(f"{name} · <b>{count}</b> · {share}" for name, count, share in rows)
    if note:
        body += f"\n<i>{note}</i>"
    return Section(title, body, compact_table(("Этап", "Люди", "Доля"), rows) + paragraph(note))


def _conversion(name, result, base):
    filled = round(8 * result / base) if base else 0
    meter = "■" * filled + "□" * (8 - filled)
    return f"<b>{name}</b> · {_share(result, base)}\n<code>{meter}</code>  {number(result)} из {number(base)}"


async def funnel_view(actor, days, source):
    data = await run_report(funnel, actor, days, source)
    count, joined, started = data["written"], data["joined"], data["started"]
    lead, active = data["first_lead"], data["active"]
    tag = "Все источники" if source is None else _source_name(source, data["name"])
    group = html.escape(label(data["group"])) if data["group"] else "не подключена"
    when, rich_when = event_time(data["at"])
    source_key = "all" if source is None else source
    sections = [
        _metric_section("◇ От обращения к работе", [
            ("✉ Написали тебе", count, count), ("◎ Вступили", joined, count), ("▶ Запустили бота", started, count),
            ("↗ Первая заявка", lead, count), (f"● Льют за {ACTIVE_DAYS} д.", active, count),
        ], "Доли от написавших."),
    ]
    conversions = [
        _conversion("Группа → бот", data["joined_started"], joined),
        _conversion("Бот → заявка", data["started_lead"], started),
        _conversion("Заявка → льют", active, lead),
    ]
    sections.append(Section("↗ Конверсия", "\n\n".join(conversions), rich="".join(map(paragraph, conversions))))
    sections += [
        _metric_section(f"≋ Инструменты · {number(data['either'])} выбрали", [
            ("◷ Автоответчик", data["auto"], count), ("↔ Переходник", data["bridge"], count),
            ("✦ Оба инструмента", data["both"], count), ("○ Без инструментов", count - data["either"], count),
        ], f"Из запустивших бота · автоответчик {_share(data['started_auto'], started)}"
           f" · переходник {_share(data['started_bridge'], started)}"),
        _metric_section(f"◎ Группа · {number(data['present'])} сейчас", [
            ("● Сейчас в группе", data["present"], joined), ("⊘ Выбывали", data["left"], joined),
        ], "Доли от вступивших. Учитываем выходы, удаления и повторный вход."),
    ]
    rows = [
        _period_buttons(days, source),
        [button("◇ По трафферам", f"recruit:funnel_sources:{days}:0", "primary")],
        [button("ⓘ Как считаем", f"recruit:funnel_help:{days}:{source_key}"),
         button("↻ Обновить", f"recruit:funnel:{days}:{source_key}")],
        back(),
    ]
    return panel("Воронка набора", "▥",
                 intro=f"<b>{PERIOD_LABELS[days]}</b> · {html.escape(tag)}\n◎ Группа · {group}",
                 sections=sections, actions=rows, footer=f"↻ {when} · Иерусалим", rich_footer=f"↻ {rich_when}")


async def sources_view(actor, days, page):
    data = sorted(await run_report(funnel, actor, days, by_source=True),
                  key=lambda row: (-row["active"], -row["first_lead"], -row["written"], row["source"]))
    page = max(0, min(page, (len(data) - 1) // 5))
    body_blocks = []
    source_buttons = []
    table_rows = []
    for row in data[page * 5:(page + 1) * 5]:
        name = _source_name(row["source"], row["name"])
        body_blocks.append(
            f"<b>◇ {html.escape(name)}</b>\n"
            f"✉ {number(row['written'])} написали · ◎ {number(row['joined'])} вступили\n"
            f"↗ {number(row['first_lead'])} с заявкой · ● <b>{number(row['active'])}</b> льют "
            f"({_share(row['active'], row['written'])})"
        )
        table_rows.append((
            f"◇ {label(name, 18)}",
            f"{number(row['written'])} → {number(row['joined'])} → {number(row['first_lead'])}",
            f"● {number(row['active'])} ({_share(row['active'], row['written'])})",
        ))
        source_buttons.append(button(f"▥ {label(name, 22)}", f"recruit:funnel:{days}:{row['source']}"))
    source_rows = [source_buttons[i:i + 2] for i in range(0, len(source_buttons), 2)]
    if table_rows:
        note = f"Этапы: написали → вступили → заявка. Активность — за {ACTIVE_DAYS} д."
        sections = [Section(
            "▤ Результаты по трафферам",
            "\n\n".join(body_blocks),
            rich=compact_table(("Траффер", "Этапы", "Льют"), table_rows) + paragraph(note),
        )]
    else:
        sections = [Section(body="За этот период обращений пока нет.")]
    rows = source_rows + pages(f"recruit:funnel_sources:{days}", page, len(data), 5)
    rows.append(back(f"funnel:{days}:all", text="← Вся воронка"))
    return panel("Конверсия по трафферам", "◇", intro=f"<b>{PERIOD_LABELS[days]}</b> · по активным",
                 sections=sections, actions=rows, footer=page_label(page, len(data), 5))


def funnel_help(days, source):
    sections = [
        Section("✉ Люди и период", "Один кандидат — один Telegram ID. Период отсчитывается от первого "
                "сообщения тебе. Вступления, запуски, заявки и инструменты учитываем после него."),
        Section("↗ Переходы", "Для «Группа → бот» считаем запуски после вступления, включая повторные. "
                "Для «Бот → заявка» считаем заявки после запуска."),
        Section("◇ Источники", "Источник определяется по подтверждённому автоответу рабочего аккаунта "
                "и сохраняется в журнале набора."),
        Section("● Активность и инструменты", f"Активный траффер — одобренный и доступный профиль "
                f"с учтённой заявкой за {ACTIVE_DAYS} суток. Учитываем текущие заявки и снимки закрытых офферов. "
                "Автоответчик считаем по включению или отправке, переходник — по привязке. Можно выбрать оба."),
        Section("◎ Группа", "Учитываем события вступления, выхода и удаления, а также сохранённую историю. "
                "Старые вступления без сохранённых событий могут отсутствовать."),
    ]
    return panel("Как считаем воронку", "ⓘ", sections=sections,
                 actions=[back(f"funnel:{days}:{source}", text="← Воронка")])


async def followup_view(actor):
    rule = await run_report(followup_panel, actor)
    counts = rule["counts"]
    delay = duration(rule["delay_minutes"] * 60)
    status = "● Включено" if rule["enabled"] else "○ Выключено"
    intro = (f"<b>{status}</b>\n◎ Группа · {html.escape(label(rule['group'] or 'не подключена'))}\n"
             f"◷ Через <b>{delay}</b> после вступления")
    conditions = [
        ("skip_messaged", "Написал тебе в личку"),
        ("skip_started", "Уже запустил бота"),
        ("skip_lead", "Уже получил заявку"),
    ]
    enabled = rule["enabled"]
    queue = sum(counts.get(key, 0) for key in ("queued", "checking", "sending"))
    figures = [("◷ В очереди", queue), ("✓ Отправлено", counts.get("sent", 0)),
               ("⊘ Пропущено", counts.get("skipped", 0)), ("! Ошибка", counts.get("failed", 0)),
               ("? Не подтверждено", counts.get("unknown", 0))]
    text = html.escape(clipped(rule["text"], 240))
    cond_lines = [
        f"{'✓' if rule[field] else '○'} {title}" for field, title in conditions
    ] + ["<i>При выходе из группы напоминание отменяется.</i>"]
    cond_table = compact_table(
        ("Условие пропуска", "Статус"),
        [(title, "✓ Вкл." if rule[field] else "○ Выкл.") for field, title in conditions],
    ) + paragraph("При выходе из группы напоминание отменяется.")
    sections = [
        Section("✎ Сообщение", f"<blockquote>{text}</blockquote>", rich=quotation(text)),
        Section("↔ Отправитель", f"<b>{SENDER_LABELS[rule['sender']]}</b>"),
        Section(
            f"⊘ Условия пропуска · {sum(rule[field] for field, _ in conditions)} из {len(conditions)}",
            "\n".join(cond_lines),
            cond_table,
        ),
        Section(
            f"▤ Очередь и результаты · {number(queue)} ждут",
            "\n".join(f"{name} · <b>{number(value)}</b>" for name, value in figures),
            compact_table(("Статус", "Люди"), [(name, number(value)) for name, value in figures]),
        ),
    ]
    cond_buttons = [
        button(f"{'✓' if rule[field] else '○'} {title}",
               f"recruit:follow_set:{field}:{int(not rule[field])}")
        for field, title in conditions
    ]
    cond_rows = [cond_buttons[i:i + 2] for i in range(0, len(cond_buttons), 2)]
    actions = [
        [button("Ⅱ Выключить" if enabled else "▶ Включить",
                f"recruit:follow_set:enabled:{int(not enabled)}", "danger" if enabled else "success"),
         button("◷ Задержка", "recruit:edit:follow_delay")],
        [button("✎ Изменить", "recruit:edit:follow_text"), button("▤ Весь текст", "recruit:preview:follow_text:0")],
        [button("↔ Отправитель", "recruit:follow_senders"),
         button("▤ История отправок", "recruit:follow_history:0", "primary")],
        *cond_rows,
        back(),
    ]
    return panel("Напоминание после вступления", "✉", intro=intro, sections=sections, actions=actions)


async def followup_senders_view(actor):
    current = (await run_report(followup_panel, actor))["sender"]
    descriptions = {
        "auto": "Сначала от твоего аккаунта. Если он недоступен для отправки, бот попробует свой личный чат с кандидатом.",
        "owner": "Из твоего аккаунта, пока Telegram разрешает ответить этому человеку.",
        "bot": "В личный чат с основным ботом, если кандидат его уже запускал.",
    }
    sections = [
        Section(f"↔ {SENDER_LABELS[mode]}", detail)
        for mode, detail in descriptions.items()
    ]
    actions = [
        [button(("✓ " if current == mode else "○ ") + SENDER_LABELS[mode],
                f"recruit:follow_set:sender:{mode}", "primary" if current == mode else None)]
        for mode in descriptions
    ] + [back("follow", text="← Напоминания")]
    return panel("Отправитель напоминания", "↔", sections=sections, actions=actions)


async def followup_history_view(actor, page):
    items, page, total = await run_report(followup_history, actor, page)
    sections = []
    statuses = {"queued": "◷ В очереди", "checking": "◷ Проверка", "sending": "⇢ Отправка",
                "sent": "✓ Отправлено", "skipped": "⊘ Пропущено", "failed": "! Ошибка",
                "unknown": "? Доставка не подтверждена"}
    for index, item in enumerate(items, start=page * 5 + 1):
        name = label(item["name"] or str(item["peer_id"]), 38)
        user_tag = f"@{html.escape(item['username'])}" if item["username"] else "без @username"
        queued = item["status"] in ("queued", "checking", "sending")
        when = (item["due_at"] if queued else item["sent_at"]) or item["updated_at"]
        outcome = item["outcome"]
        if item["status"] == "sent" and outcome == "bot":
            outcome = "bot_sent"
        reason = OUTCOMES.get(outcome, "")
        status = statuses.get(item["status"], "Статус неизвестен")
        candidate_line = f"✉ Юзернейм: <b>{user_tag}</b> · ID <code>{item['peer_id']}</code>"
        if item["source_worker"] or item["source_account_id"]:
            worker = html.escape(label(item["source_worker"] or f"ID {item['source_worker_id']}", 32))
            worker_tag = f" (@{html.escape(item['source_worker_username'])})" if item["source_worker_username"] else ""
            source_line = f"◇ Траффер: <b>{worker}</b>{worker_tag}"
        else:
            source_line = "◇ Траффер: <i>без автоответчика</i>"
        plain_status = f"<b>{status}</b>"
        rich_status = plain_status
        if when:
            local, native = event_time(when)
            prefix = "◷ По плану · " if queued else "◷ "
            plain_status += f" · {prefix}{local}"
            rich_status += f" · {prefix}{native}"
        plain_lines = [candidate_line, source_line, plain_status]
        rich_lines = [candidate_line, source_line, rich_status]
        if reason:
            safe_reason = f"ⓘ {html.escape(reason)}"
            plain_lines.append(safe_reason)
            rich_lines.append(safe_reason)
        sections.append(Section(
            f"◎ {index}. {name}", "\n".join(plain_lines), paragraph("\n".join(rich_lines))
        ))
    if not sections:
        sections.append(Section(body="История появится после новых вступлений."))
    page_info = page_label(page, total, 5)
    intro = f"Всего записей: <b>{number(total)}</b>" + (f" · {page_info}" if page_info else "")
    actions = pages("recruit:follow_history", page, total, 5) + [
        [button("↻ Обновить", f"recruit:follow_history:{page}")],
        back("follow", text="← Напоминания"),
    ]
    return panel("История напоминаний", "▤", intro=intro, sections=sections,
                 actions=actions, footer=page_info)
