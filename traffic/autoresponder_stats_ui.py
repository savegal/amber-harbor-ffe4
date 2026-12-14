"""Phone-sized conversion screens; SQL runs outside the update handler."""

from __future__ import annotations

import asyncio
import html
import logging
from uuid import uuid4
from zoneinfo import ZoneInfo

from aiogram import F, Router
from aiogram.fsm.context import FSMContext
from aiogram.types import CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup
from sqlalchemy.exc import SQLAlchemyError

from autoresponder_analytics import (
    CONVERSION_PAGE_SIZE,
    CONVERSION_THRESHOLD,
    access,
    conversion_percent,
    snapshot,
)
from autoresponder_service import ReplyError, run_db, utc
from autoresponder_owner_views import owner_keyboard
from autoresponder_ui import keyboard, number as num, shorten
from db import session

router = Router(name="account_automation_statistics")
LOG = logging.getLogger(__name__)
versions = {}
slots = asyncio.Semaphore(2)
CONVERSION_TITLE = "Конверсия трафферов"
CONVERSION_WINDOW = "Учитываются автоответы со ссылкой, отправленные больше 24 часов назад."


def invalidate(actor):
    if actor in versions:
        versions[actor] += 1


def callback(kind, value=0, page=0):
    return f"ars:{kind}:{value}:{page}"


def render(d):
    kind, value, page = d["kind"], d["value"], d["page"]
    if kind in {"conversion", "ranked"}:
        return render_conversion(d)
    title = d.get("title") or (
        "Мои автоответчики"
        if kind == "my"
        else {
            "all": "Автоответчики · вся команда",
            "offers": "Автоответчики · проекты",
            "workers": "Автоответчики · трафферы",
            "posts": "Использованные посты",
        }.get(kind, "Автоответчики")
    )
    lines = [
        "◎ <b>" + html.escape(title) + "</b>",
        "Данные на "
        + utc(d["at"]).astimezone(ZoneInfo("Asia/Jerusalem")).strftime("%d.%m %H:%M"),
        "",
    ]
    if "summary" in d:
        s = d["summary"]
        lines += [
            "<b>Подключения</b>",
            f"Готовы отвечать: <b>{num(s['connected'])}</b> · работают: <b>{num(s['running'])}</b>",
            "",
        ]
    if "full_people" in d:
        o = d["outgoing"]
        lines += [
            "<b>Ответы · за всё время</b>",
            f"Написали: <b>{num(d['incoming_people'])}</b> · получили ответ: <b>{num(d['full_people'])}</b> чел.",
            f"Полных автоответов: <b>{num(d['full_replies'])}</b>",
            f"Сообщений автоответа: <b>{num(d['auto_sent'])}</b> · других отправок: <b>{num(max(0, o.get('sent', 0) - d['auto_sent']))}</b>",
            f"В очереди: <b>{num(d['reply_pending'])}</b> · отказов: <b>{num(o.get('failed', 0))}</b>",
            f"Исход не подтверждён: <b>{num(o.get('unknown', 0))}</b>",
            "",
        ]
    m = d["metrics"]
    if kind == "post":
        counts = d["counts"]
        lines += [
            "<b>Отправки этого поста</b>",
            f"Отправлено сообщений: <b>{num(counts.get('sent', 0))}</b>",
            f"Отказов: <b>{num(counts.get('failed', 0))}</b> · исход неизвестен: <b>{num(counts.get('unknown', 0))}</b>",
            "",
        ]

    def percent(n):
        return f"{n * 100 / m['people']:.1f}%".replace(".", ",") if m["people"] else "—"

    lines += [
        "<b>Конверсия · заявка в течение 24 часов</b>",
        f"Получили отслеживаемую ссылку: <b>{num(m['people'])}</b> чел.",
        f"✓ Подали заявку: <b>{num(m['converted'])}</b> · <b>{percent(m['converted'])}</b>",
        f"○ Не подали за сутки: <b>{num(m['expired'])}</b> · {percent(m['expired'])}",
        f"◷ Ещё могут подать: <b>{num(m['waiting'])}</b> · {percent(m['waiting'])}",
        f"Без точных данных для конверсии: <b>{num(d['untracked'])}</b> чел.",
        "",
    ]
    if d.get("backfill_pending"):
        lines += [f"◷ Проверяется история: {num(d['backfill_pending'])} отправок.", ""]
    if kind == "my" and not d.get("incoming_people"):
        lines += ["Пока входящих нет. После подключения настройте и включите автоответ, "
                  "затем дождитесь сообщения на рабочий аккаунт.", ""]
    lines += [
        "<i>Один человек учитывается один раз в этом срезе. "
        "Для конверсии нужны та же ссылка и заявка после её отправки.</i>"
    ]
    rows = []
    if kind in {"offers", "workers", "posts"}:
        target = {"offers": "offer", "workers": "worker", "posts": "post"}[kind]
        if d["rows"]:
            lines += ["", f"Страница {page + 1}/{max(1, (d['total'] + 5) // 6)}"]
        else:
            lines += ["", "Сохранённых данных пока нет."]
        rows += [[(str(r["title"])[:52], callback(target, r["id"]))] for r in d["rows"]]
        nav = []
        if page:
            nav.append(("←", callback(kind, value, page - 1)))
        if (page + 1) * 6 < d["total"]:
            nav.append(("→", callback(kind, value, page + 1)))
        if nav:
            rows.append(nav)
    if kind == "worker":
        rows += [
            [("≡ Посты работника", callback("posts", value))],
            [("◎ Управлять работником", f"ara:card:{value}")],
        ]
    elif kind == "post":
        rows += [
            [("▤ Посмотреть этот пост", callback("view", value))],
            [("≡ Посты работника", callback("posts", d["post_worker_id"]))],
        ]
    if kind == "posts" and value and d["admin"]:
        rows += [[("← Конверсия траффера", callback("ranked", value))]]
    if d["admin"]:
        rows += [
            [("◎ Вся команда", callback("all")), ("◎ Трафферы", callback("workers"))],
            [("▣ Проекты", callback("offers")), ("≡ Посты", callback("posts"))],
            [("▣ Управление", "ara:home"), ("▤ Глобальная стата", "adm_global")],
        ]
    else:
        rows += [
            [
                ("▤ Мои итоги", callback("my")),
                ("≡ Мои посты", callback("posts", d["worker_id"])),
            ]
        ]
        if kind == "my" and not d.get("incoming_people"):
            rows += [[("ⓘ Как начать работу", "ar:help")]]
    rows += [
        [("↻ Обновить", callback(kind, value, page))],
        [("← Автоответчик", "ar:home")],
    ]
    return "\n".join(lines), (owner_keyboard if d["admin"] else keyboard)(rows)


def render_conversion(d):
    kind, value, page = d["kind"], d["value"], d["page"]
    lines = [f"<b>{CONVERSION_TITLE}</b>"]
    rows = []
    if kind == "ranked":
        worker = d["worker"]
        name = " ".join((worker["display_name"] or "").split()) or str(worker["tg_id"])
        lines += ["", f"<b>{html.escape(shorten(name, 80))}</b>"]
        if worker["username"]:
            lines.append(f"@{html.escape(worker['username'])}")
        lines.append(f"Telegram ID: <code>{worker['tg_id']}</code>")
        people, converted = worker["people"], worker["converted"]
        if people:
            lines += [
                "",
                f"Конверсия: <b>{conversion_percent(converted, people)}</b>",
                f"Получили ссылку: <b>{num(people)}</b> чел.",
                f"Подали заявку за сутки: <b>{num(converted)}</b>",
                f"Не подали за сутки: <b>{num(people - converted)}</b>",
            ]
            if converted * 100 < people * CONVERSION_THRESHOLD:
                lines.append(f"Ниже порога уведомлений ({CONVERSION_THRESHOLD}%).")
        else:
            lines += ["", "Пока нет отправок, по которым можно посчитать конверсию за полные сутки."]
        lines += ["", CONVERSION_WINDOW, "Каждый получатель учитывается один раз. Заявка должна быть подана по той же ссылке."]
        rows += [
            [("Использованные посты", callback("posts", value))],
            [("Вся статистика автоответчика", callback("worker", value))],
            [("↻ Обновить", callback(kind, value, page))],
            [("← К рейтингу", callback("conversion", 0, page))],
        ]
    else:
        lines += [
            "Заявки за сутки после автоответа · за всё время",
            "",
            CONVERSION_WINDOW,
            f"Ниже {CONVERSION_THRESHOLD}% бот уведомляет владельца.",
        ]
        if not d["rows"]:
            lines += ["", "Трафферов с настроенным автоответчиком пока нет."]
        else:
            lines += ["", "Выберите траффера, чтобы посмотреть его посты и статистику."]
            pages = (d["total"] + CONVERSION_PAGE_SIZE - 1) // CONVERSION_PAGE_SIZE
            lines.append(f"Страница {page + 1}/{pages}")
        for index, worker in enumerate(d["rows"], start=page * CONVERSION_PAGE_SIZE + 1):
            identity = f"@{worker['username']}" if worker["username"] else (
                " ".join((worker["display_name"] or "").split()) or str(worker["tg_id"])
            )
            percent = conversion_percent(worker["converted"], worker["people"])
            rate = percent if worker["people"] else "нет данных"
            label = f"{index}. {rate} · {shorten(identity, 23)}"
            rows.append([(label, callback("ranked", worker["id"], page))])
        nav = []
        if page:
            nav.append(("‹ Назад", callback(kind, 0, page - 1)))
        if (page + 1) * CONVERSION_PAGE_SIZE < d["total"]:
            nav.append(("Далее ›", callback(kind, 0, page + 1)))
        if nav:
            rows.append(nav)
        rows += [
            [("↻ Обновить", callback(kind, 0, page))],
            [("← Панель управления", "ara:home")],
        ]
    return "\n".join(lines), owner_keyboard(rows)


def authorize(actor, kind, value):
    with session() as s:
        access(s, actor, kind, value)


async def prepare(message, actor, kind, value, page, version):
    try:
        async with slots:
            if versions.get(actor) != version:
                return
            d = await run_db(snapshot, actor, kind, value, page)
        if versions.get(actor) != version:
            return
        await run_db(authorize, actor, kind, value)
        if versions.get(actor) != version:
            return
        text, markup = render(d)
        await message.edit_text(text, reply_markup=markup, parse_mode="HTML")
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        if not isinstance(exc, (ReplyError, SQLAlchemyError)):
            LOG.exception("[autoresponder] Statistics screen failed")
        if versions.get(actor) == version:
            try:
                await message.edit_text(
                    "! "
                    + (
                        str(exc)
                        if isinstance(exc, ReplyError)
                        else "Статистика временно недоступна. Повторите обновление."
                    ),
                    reply_markup=keyboard(
                        [
                            [("↻ Повторить", callback(kind, value, page))],
                            [("← Назад", "ar:home")],
                        ]
                    ),
                    parse_mode=None,
                )
            except Exception:
                LOG.warning("[autoresponder] Could not display statistics error")


@router.callback_query(F.data.startswith("ars:"))
async def action(c: CallbackQuery, state: FSMContext):
    if not c.message or c.message.chat.type != "private":
        return await c.answer("Откройте личный чат с ботом.", show_alert=True)
    try:
        parts = c.data.split(":")
        if len(parts) != 4:
            raise ReplyError("Кнопка устарела.")
        kind, value, page = parts[1], int(parts[2]), int(parts[3])
        await run_db(
            authorize, c.from_user.id, "post" if kind == "view" else kind, value
        )
    except (ReplyError, ValueError) as exc:
        return await c.answer(str(exc), show_alert=True)
    await state.clear()
    await c.answer()
    if kind == "view":
        d = await run_db(snapshot, c.from_user.id, "post", value)
        p = d["post"]
        markup = (
            InlineKeyboardMarkup(
                inline_keyboard=[
                    [InlineKeyboardButton(text=p["button_text"], url=p["button_url"])]
                ]
            )
            if p["use_button"]
            else None
        )
        await c.message.answer(p["reply_text"], reply_markup=markup, parse_mode=None)
        if not p["use_button"]:
            await c.message.answer(p["button_url"], parse_mode=None)
        return
    from autoresponder_admin import ADMIN_ENGINE

    if sum(k.startswith("stats:") for k in ADMIN_ENGINE.tasks) >= 32:
        return await c.message.answer(
            "◷ Очередь статистики занята. Повторите чуть позже."
        )

    if sum(k.startswith(f"stats:{c.from_user.id}:") for k in ADMIN_ENGINE.tasks) >= 2:
        return await c.message.answer(
            "◷ Предыдущий расчёт ещё завершается. Повторите чуть позже."
        )
    # A dedicated message avoids overwriting rich/photo screens and lets the
    # main polling continue while the optional statistics query runs.
    loading = "◷ Подготовка статистики автоответчиков…"
    markup = keyboard([[("← Автоответчик", "ar:home")]])
    current_text = c.message.text or ""
    if "Заявка в течение 24 часов" in current_text or current_text.startswith(
        (loading, CONVERSION_TITLE)
    ):
        await c.message.edit_text(loading, reply_markup=markup)
        message = c.message
    else:
        message = await c.message.answer(loading, reply_markup=markup)
    actor = c.from_user.id
    versions[actor] = versions.get(actor, 0) + 1
    key = f"stats:{actor}:{uuid4().hex}"
    task = asyncio.create_task(
        prepare(message, actor, kind, value, page, versions[actor]),
        name="autoresponder_statistics",
    )
    ADMIN_ENGINE.tasks[key] = task
    task.add_done_callback(lambda done: ADMIN_ENGINE.tasks.pop(key, None))
