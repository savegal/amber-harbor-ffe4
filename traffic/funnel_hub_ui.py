"""Manage connected funnels from the Hub's worker and owner screens."""

import asyncio
from contextvars import Context
from dataclasses import dataclass
import logging
from hashlib import sha256
import json
import secrets
import re
from urllib.parse import urlsplit
from contextlib import suppress
from html import escape

from aiogram import F
from aiogram.exceptions import (
    TelegramAPIError, TelegramBadRequest, TelegramNetworkError, TelegramNotFound,
    TelegramRetryAfter, TelegramServerError, TelegramUnauthorizedError,
)
from aiogram.filters import StateFilter
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError, SQLAlchemyError

from config import CFG
from db import Offer, Setting, Worker, WorkerOfferLink, begin_sqlite_immediate, session
from funnel_editor import comment_issues
from funnel_metrics import activity, button_report, period_rows
from funnel_models import ExtraFunnel, Funnel, FunnelBot, FunnelTemplate, worker_funnels
from funnel_service import apply_template, default_config, load_template, remove_bot, save_template, template_payload
from funnel_service import FunnelCohort, PERIODS, cohort_metrics, period_buttons, settings
from funnel_service import cancel_reminders, offer_breakdown, open_offers, report, report_days, report_offers, route, save_identity
from notifier_control import TOKEN_RE, encrypt_token
from offer_tool_links import (
    GLOBAL_KEY, REPLY, TRANSITION, active_links, active_slots, assignment, funnel_slot, known_offer_link,
    globally_enabled, live_bot, slot_kind, valid_link, worker_enabled,
)
from platform_access import DESTINATION, callback_allowed, policy
from traffic_link_policy import manual_url
from recruitment_presentation import compact_table
from rich_ui import RichPanel
from telegram_client import create_telegram_bot
from utils import edit_panel, fmt_count, fmt_price, price_from_cents

WARNING = (
    "⚠️ <b>СОЗДАВАЙТЕ БОТА В @BotFather С ОТДЕЛЬНОГО ТЕХНИЧЕСКОГО АККАУНТА.</b>\n"
    "<b>УЧИТЫВАЙТЕ РИСК ОГРАНИЧЕНИЙ TELEGRAM ДЛЯ АККАУНТА СОЗДАТЕЛЯ.</b>\n\n"
    "Админка воронки откроется по команде /admin с вашего аккаунта траффера в Proxima Hub."
)


class FunnelToken(StatesGroup):
    waiting = State()


class FunnelDestination(StatesGroup):
    waiting = State()


def personal_url(value):
    if re.fullmatch(r"@[A-Za-z][A-Za-z0-9_]{3,31}", value):
        value = "https://t.me/" + value[1:]
    url = manual_url(value)
    if not url or not url.startswith("https://") or any(c in url for c in '<>"\\') or len(url) > 1024:
        return None
    try:
        parts = urlsplit(url)
        host = (parts.hostname or "").encode("idna").decode("ascii")
        if host in {"t.me", "telegram.me", "www.t.me", "www.telegram.me"} and not parts.path.strip("/+"):
            return None
    except (ValueError, UnicodeError):
        return None
    if len(host) > 253 or "." not in host or any(
            not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label, re.I) for label in host.split(".")):
        return None
    return url


def personal_links(text):
    """First line is the primary URL. The remaining buttons keep their input order."""
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    if not lines or len(text) > 3000:
        raise ValueError("Пришли ссылки одним сообщением до 3000 символов.")
    url = personal_url(lines[0])
    if not url or "|" in lines[0]:
        raise ValueError("В первой строке нужна ссылка HTTPS, t.me или @имя.")
    extras = []
    for index, raw in enumerate(lines[1:], 2):
        parts = [p.strip() for p in raw.split("|")]
        if len(parts) == 1:
            parts.insert(0, f"Ссылка {index}")
        if len(parts) == 2:
            parts.append("оба")
        if len(parts) != 3 or not 1 <= len(parts[0]) <= 50:
            raise ValueError(f"Строка {index} · укажи название до 50 символов и ссылку через |.")
        label, raw_url, where = parts
        address = personal_url(raw_url)
        where = where.casefold()
        if not address or not re.fullmatch(r"старт|финал|оба|[1-9][0-9]?", where):
            raise ValueError(f"Строка {index} · проверь ссылку и место кнопки (старт, финал, оба или номер этапа).")
        extras.append({"label": label, "url": address, "where": where})
    check_buttons(url, extras)
    return url, extras


def check_buttons(url, extras):
    seen = {url}
    for item in extras:
        if item["url"] in seen:
            raise ValueError("Эта ссылка уже есть. Пришли другую.")
        seen.add(item["url"])
        if (not 1 <= len(item["label"].strip()) <= 50 or not re.fullmatch(r"старт|финал|оба|[1-9][0-9]?", item["where"])
                or personal_url(item["url"]) != item["url"]):
            raise ValueError("Проверь название, ссылку и место кнопки.")
    # Leave room for the built-in URL and action buttons on each Telegram keyboard.
    destinations = {item["where"] for item in extras} | {"старт", "финал"}
    for where in destinations:
        slots = {where, "оба"} if where in {"старт", "финал"} else {where}
        if sum(item["where"] in slots for item in extras) > 98:
            raise ValueError("Слишком много кнопок на одном экране. Распредели их по этапам.")


def personal_target(tg_id, bot_id, *, expected=None, url=None, extras=None, read=False):
    with session() as s, s.begin():
        if url is not None:
            begin_sqlite_immediate(s)
        worker = s.scalar(select(Worker).where(Worker.tg_id == tg_id).with_for_update())
        if not worker_enabled(worker) or not globally_enabled(s):
            return None
        profiles = worker_funnels(s, worker.id, lock=True)
        funnel = _connected(profiles, bot_id)
        mode = policy(s, worker.id).mode
        if not funnel or not profiles[0].enabled or not funnel.enabled or not mode.funnels or not mode.own:
            return None
        revision = [funnel.generation, funnel.config_version]
        if read:
            identity = live_bot(s, funnel)
            if not identity:
                return None
            cfg = settings(funnel)
            return {"target": bot_id, "revision": revision, "url": cfg.get(DESTINATION, ""),
                    "extras": cfg.get("_buttons", []), "stages": len(cfg["stages"]),
                    "username": identity.username, "direct": not mode.links}
        if url is None:
            return revision
        if expected != revision or personal_url(url) != url:
            return None
        extras = extras or []
        try:
            check_buttons(url, extras)
        except ValueError:
            return None
        if any(item["where"].isdigit() and int(item["where"]) > len(settings(funnel)["stages"]) for item in extras):
            return "stage"
        if any(known_offer_link(s, worker.id, value)[0] for value in [url, *(item["url"] for item in extras)]):
            return "offer"
        cfg = {**(funnel.config or {}), DESTINATION: url}
        cfg.pop("_buttons", None)
        if extras:
            cfg["_buttons"] = extras
        funnel.config = cfg
        funnel.config_version += 1
        funnel.auto = False
        funnel.target_offer_id = funnel.manual_link_id = funnel.auto_link_id = funnel.restored_link_id = None
        funnel.route_status = "external"
        return "saved"


def buttons(*rows):
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text=label, url=route) if route.startswith("https://") else
        InlineKeyboardButton(text=label, callback_data=route, style=style[0] if style else None)
        for label, route, *style in row
    ] for row in rows if row])


def _status(funnel, identity):
    if not funnel or not identity:
        return "не подключён"
    if not funnel.enabled:
        return "доступ закрыт"
    if identity.status == "invalid":
        return "токен недействителен"
    if identity.status == "conflict":
        return "занят другим сервисом"
    if funnel.paused:
        return "на паузе"
    return {"online": "на связи", "network": "временный сбой связи"}.get(identity.status, "подключается")


def profile_status(s, worker_id: int | None):
    if not globally_enabled(s) or not policy(s, worker_id).mode.funnels:
        return None
    funnel = s.get(Funnel, worker_id) if worker_id is not None else None
    if funnel and not funnel.enabled:
        return None
    connected = [row for row in worker_funnels(s, worker_id) if row.bot_id] if funnel else []
    if len(connected) > 1:
        return f"подключено · {len(connected)}"
    funnel = connected[0] if connected else funnel
    return _status(funnel, live_bot(s, funnel))


def funnel_stats_panel(metrics, username=None):
    title = "▤ Статистика воронки" + (f" · @{escape(username)}" if username else "")
    periods = ("Сегодня", "7 дней", "Всё время")
    activity = [(label, *map(fmt_count, metrics[label])) for label in (
        "Запустили", "Продолжили", "Завершили этапы", "Получили напоминание",
    )]
    results = [("Заявки", *map(fmt_count, metrics["Заявки по показанной ссылке"]))]
    results.extend((label, *map(fmt_count, values)) for label, values in metrics.items()
                   if label.startswith("Подписчики") and any(values))
    period_note = "Каждое действие относится к дате, когда оно произошло, по времени Киева."
    note = ("Заявки учитываем после показа той же ссылки. В «Конверсии» можно посмотреть, "
            "как прошли воронку те, кто впервые запустил бота за период.")
    fallback = [f"<b>{title}</b>", f"{' / '.join(periods)} · по дате действия, Киев"]
    rich = [f"<h2>{title}</h2>", f"<p>{period_note}</p>"]
    for heading, rows in (("Действия в воронке", activity), ("Результаты по показанным ссылкам", results)):
        fallback.extend(("", f"<b>{heading}</b>", *(
            f"{label} · <b>{' / '.join(values)}</b>" for label, *values in rows
        )))
        rich.extend((f"<h3>{heading}</h3>", compact_table(("Показатель", *periods), rows)))
    fallback.extend(("", note))
    rich.append(f"<footer>{note}</footer>")
    return RichPanel("\n".join(fallback), "".join(rich))


def _table_panel(title, note, columns, rows):
    fallback = [f"<b>{escape(title)}</b>", escape(note), "", " · ".join(columns)]
    fallback.extend(escape(" · ".join(row)) for row in rows)
    rich = f"<h2>{escape(title)}</h2><p>{escape(note)}</p>" + compact_table(columns, rows)
    return RichPanel("\n".join(fallback), rich)


def _comparison(s, value, worker_id=None):
    days, page = map(int, value.split(":"))
    owner = worker_id is None
    prefix = "afb:analytics" if owner else "fb:compare"
    query = select(FunnelBot.bot_id, FunnelBot.username, FunnelBot.worker_id).where(FunnelBot.status != "archived")
    if not owner:
        query = query.where(FunnelBot.worker_id == worker_id)
    total = s.scalar(select(func.count()).select_from(query.subquery()))
    page = min(page, max(0, (total - 1) // 8))
    bots = s.execute(query.order_by(FunnelBot.worker_id, FunnelBot.bot_id).limit(8).offset(page * 8)).all()
    metrics = cohort_metrics(s, worker_id, [bot.bot_id for bot in bots], days)
    by_completion = any(item.external for item in metrics.values()) or (not owner and policy(s, worker_id).mode.own)
    rows, actions = [], []
    for i, (bot_id, username, wid) in enumerate(bots, page * 8 + 1):
        data = metrics.get(bot_id, FunnelCohort())
        rows.append((str(i), fmt_count(data.starts), fmt_count(data.shown),
                     data.share(data.finished if by_completion else data.confirmed)))
        target = f"afb:worker:{wid}:{bot_id}" if owner else f"fb:conversion:{days}:b:{bot_id}"
        actions.append(((f"{i} · @{username}", target),))
    title = f"▤ Сравнение ботов · {PERIODS[days]}"
    note = "Первые запуски по Киеву. Ссылка — число получивших, проверка — доля прошедших от всех запустивших."
    if by_completion:
        note = "Первые запуски по Киеву. Ссылка — число получивших, финал — доля завершивших задания."
    columns = ("№", "Старты", "Ссылка", "Финал" if by_completion else "Проверка")
    text = _table_panel(title, note, columns, rows) if rows else "Подключённых ботов пока нет."
    paging = tuple((label, f"{prefix}:{days}:{idx}") for label, idx in
                   (("‹ Ранее", page - 1), ("Далее ›", page + 1)) if 0 <= idx * 8 < total)
    return text, buttons(period_buttons(prefix, days, f":{page}"), *actions, paging,
                         (("↻ Обновить", f"{prefix}:{days}:{page}"),),
                         (("‹ Реестр ботов", f"afb:home:{page}"),) if owner else (("‹ Все боты", "fb:list:0"),))


def _bot_action(action):
    kind, marker, raw_id = action.partition(":b:")
    return kind, int(raw_id) if marker else None


def _connected(rows, bot_id):
    active = [item for item in rows if item.bot_id]
    if bot_id is not None:
        return next((item for item in active if item.bot_id == bot_id), None)
    return active[0] if len(active) == 1 else None


def _bot_list(s, worker, connected, action):
    mode = policy(s, worker.id).mode
    if action.startswith("choose:"):
        _, oid, page = action.split(":")
        action, page = "links:" + oid, int(page)
    else:
        page = int(action.split(":")[1]) if action.startswith("list:") else 0
    choose = action.startswith("links:")
    page = min(page, max(0, (len(connected) - 1) // 8))
    rows = []
    allocations = {}
    for item in connected[page * 8:(page + 1) * 8]:
        identity = live_bot(s, item)
        if not identity:
            continue
        offer, link = route(s, item, allocations=allocations)
        status = _status(item, identity)
        if status == "на связи":
            if (item.config or {}).get(DESTINATION):
                status = "своя ссылка" if mode.own else "выберите источник"
            elif not mode.links:
                status = "нужна ссылка"
            elif offer:
                status = offer.title[:26] if link else f"{offer.title[:23]} · ждёт ссылку"
            else:
                status = "нужен оффер"
        target = action if choose else "home"
        rows.append(((f"@{identity.username} · {status}", f"fb:{target}:b:{identity.bot_id}"),))
    prefix = f"fb:choose:{action.split(':')[1]}" if choose else "fb:list"
    paging = tuple((label, f"{prefix}:{index}") for label, index in
                   (("‹ Ранее", page - 1), ("Далее ›", page + 1)) if 0 <= index * 8 < len(connected))
    text = f"<b>◈ Боты-воронки · {len(connected)}</b>\n\n"
    text += "Выберите бота для этой ссылки." if choose else "Выберите бота, чтобы настроить ссылку или открыть статистику."
    return worker, text, buttons(*rows, paging,
                                  (("▤ Сравнить ботов", "fb:compare:7:0"),) if not choose else (),
                                  (("+ Добавить бота", "fb:add"),) if not mode.limit or len(connected) < mode.limit else (),
                                  (("‹ Главная", "hub:main"),))


def _confirmation(funnel, saved, op):
    payload = [funnel.worker_id, funnel.bot_id, funnel.generation, funnel.config_version,
               saved.config if saved else None, op]
    return sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()[:16]


def launch_steps(mode, cfg=None, *, linked=False, prompt_link=False):
    """Same launch instructions in the Hub guide and in the selected bot's card."""
    if linked:
        first = "✓ Ссылка добавлена. Проверь все кнопки."
    elif mode.own and mode.links:
        first = "Добавь свои ссылки или выбери оффер."
    elif mode.own:
        first = "Добавь одну или несколько ссылок."
        if prompt_link:
            first += " <b>Пришли сюда ссылку или @имя.</b> Каждую с новой строки."
    else:
        first = "Выбери оффер и ссылку в карточке бота."
    problems = comment_issues(cfg) if cfg is not None else {}
    if cfg is None or problems:
        third = "❗ <b>Обязательно задай свои варианты комментариев для каждого этапа.</b>"
        if cfg is None or "stock" in problems.values():
            third += " Замени все примеры по умолчанию."
        if "hidden" in problems.values():
            third += " Вставь списки в тексты заданий."
        if problems:
            third += "\nОсталось настроить этапы · " + ", ".join(str(i + 1) for i in problems)
    elif any("{comment}" in stage["text"] for stage in cfg["stages"]):
        third = "✓ Свои комментарии заданы. Проверь подстановку на каждом этапе."
    else:
        third = "В этом шаблоне нет заданий с подстановкой комментариев."
    return (
        "<b>Перед запуском</b>\n\n"
        f"1. {first}\n\n"
        "2. Проверь весь шаблон в «Предпросмотре». Если он не подходит, "
        "отредактируй его или собери свой в настройках подключённого бота.\n\n"
        f"3. {third}\n\n"
        "4. <b>Пройди всю воронку с другого аккаунта Telegram</b>, который ещё не запускал бота. "
        "Проверь ссылки, задания и финал.\n\n"
        "<b>Запускай трафик только после успешной проверки.</b>"
    )


def _scenario(cfg):
    stages = cfg["stages"]
    label = "Комментарии" if stages == default_config()["stages"] else "Свои настройки"
    return f"{label} · этапов {len(stages)} · скриншотов {sum(step['photos'] for step in stages)}"


def _template_card(s, funnel, identity, action, markup, back):
    saved = s.get(FunnelTemplate, funnel.worker_id)
    cfg = settings(funnel)
    title = f"<b>◈ Шаблон · @{escape(identity.username)}</b>"
    op = action.partition(":")[2]
    if op in {"apply", "forget"} and not saved:
        return "Шаблон уже недоступен.", markup(back)
    if op:
        description, label = {
            "save": ("Сохранить текущие тексты, этапы, медиа и напоминания для новых ботов? "
                     "Остальные боты не изменятся." + (" Предыдущий шаблон заменится." if saved else ""),
                     "Сохранить шаблон"),
            "apply": ("Заменить сценарий этого бота личным шаблоном? Ссылки и статистика сохранятся.", "Применить"),
            "base": ("Вернуть «Комментарии» с тремя этапами и напоминаниями? Ссылки, статистика "
                     "и личный шаблон сохранятся.", "Вернуть «Комментарии»"),
            "forget": ("Удалить личный шаблон? Новые боты получат шаблон «Комментарии». Подключённые боты не изменятся.",
                       "Удалить шаблон"),
            "erase": ("Удалить бота из Proxima Hub? Он перестанет отвечать через Hub. Освободится место.\n\n"
                      "Токен, настройки, аудитория, статистика и рассылки этого бота удалятся безвозвратно. "
                      "Сам бот в @BotFather и сохранённый личный шаблон останутся.", "Удалить из Hub"),
        }[op]
        route = f"fb:confirm:{op}:{_confirmation(funnel, saved, op)}"
        return (f"<b>Удаление · @{escape(identity.username)}</b>" if op == "erase" else title) + "\n\n" + description, markup(
            ((label, route, "danger" if op in {"erase", "forget"} else "success"),),
            (("◈ К шаблону", "fb:tpl"),) if op == "erase" else (),
            (("× Отменить", "fb:home" if op == "erase" else "fb:tpl"),))
    status = "Комментарии" if not saved else "мой шаблон"
    if saved and template_payload(cfg) != saved.config:
        status += " · отличается от текущего"
    return (f"{title}\n\nСейчас · {_scenario(cfg)}\nДля новых ботов · {status}\n\n"
            "Измени сценарий в /admin своего бота и сохрани его здесь. "
            "Ссылки и рассылки на других ботов не переносятся. Изменения видят новые посетители."), markup(
        (("⚙ Изменить в своём боте", f"https://t.me/{identity.username}?start=admin"),),
        (("✓ Сохранить для новых ботов", "fb:tpl:save", "primary"),),
        (("Применить мой шаблон", "fb:tpl:apply"),) if saved else (),
        (("↻ Вернуть «Комментарии»", "fb:tpl:base"),),
        (("Удалить личный шаблон", "fb:tpl:forget"),) if saved else (), back)


@dataclass
class _ConnectionCard:
    bot_id: int = 0
    worker_id: int = 0
    generation: int = 0
    status: str = ""
    prompt_link: bool = False
    timed_out: bool = False


def _connection_label(funnel, identity, card):
    if funnel.paused or not funnel.enabled:
        return "Статус · " + _status(funnel, identity)
    if card is not None:
        card.bot_id, card.worker_id = identity.bot_id, funnel.worker_id
        card.generation, card.status = funnel.generation, identity.status
    if identity.status == "starting" and card and card.timed_out:
        return "◷ Подключение пока не подтверждено. Нажми «Обновить» через минуту."
    return {
        "starting": "◷ Подключаем бота…",
        "online": "✓ Бот подключён",
        "conflict": "⚠ Бот занят другим сервисом. Останови вторую копию бота.",
        "invalid": "⚠ Токен недействителен. Замени его через @BotFather.",
        "network": "⚠ Временный сбой связи с Telegram. Повторим подключение автоматически.",
    }.get(identity.status, "Статус · " + _status(funnel, identity))


def worker_card(tg_id, action, *, connection=None):
    action, target_id = _bot_action(action)
    with session() as s:
        worker = s.scalar(select(Worker).where(Worker.tg_id == tg_id))
        if not worker_enabled(worker):
            return worker, "Пока недоступно.", buttons((("‹ Главная", "hub:main"),))
        profiles = worker_funnels(s, worker.id)
        connected = [row for row in profiles if row.bot_id]
        funnel = _connected(profiles, target_id)
        identity = live_bot(s, funnel)
        rights = policy(s, worker.id)
        mode = rights.mode
        back = (("‹ Офферы и доход", "hub:traffic"),) if mode.offers else (("‹ Главная", "hub:main"),)
        title = "<b>◈ Бот-воронка</b>"
        if (not globally_enabled(s) or profiles and not profiles[0].enabled or not mode.funnels
                or not callback_allowed("fb:" + action, rights)):
            return worker, title + "\n\nРаздел сейчас отключён владельцем.", buttons(back)
        if action in {"add", "addtoken"}:
            if mode.limit and len(connected) >= mode.limit:
                return worker, f"Лимит ботов · {mode.limit}.", buttons((("‹ К ботам", "fb:home"),))
            if action == "add":
                return worker, title + " · новый бот\n\n" + WARNING, buttons(
                    (("✓ Понятно, ввести токен", "fb:addtoken", "primary"),), (("× Отменить", "fb:home"),))
            return worker, title + "\n\nОтправьте токен нового бота. Остальные боты продолжат работу.", buttons(
                (("× Отменить", "fb:home"),))
        if action.startswith("compare:"):
            return worker, *_comparison(s, action.partition(":")[2], worker.id)
        if target_id and not identity:
            return worker, "Бот уже отвязан.", buttons((("‹ К ботам", "fb:home"),))
        if action.startswith(("list:", "choose:")) or len(connected) > 1 and not target_id:
            return _bot_list(s, worker, connected, action)
        if len(connected) > 1:
            back = (("‹ Все боты", "fb:list:0"),)

        def card_buttons(*rows):
            markup = buttons(*rows)
            if identity:
                for row in markup.inline_keyboard:
                    for button in row:
                        data = button.callback_data or ""
                        if data.startswith("fb:") and not data.startswith(("fb:add", "fb:list")):
                            button.callback_data += f":b:{identity.bot_id}"
            return markup

        card_back = (("‹ К воронке", "fb:home"),)
        personal = (funnel.config or {}).get(DESTINATION) if funnel else None
        own_stats = bool(personal or not mode.links)
        scope = {"bot_id": identity.bot_id} if identity else {}
        if action == "warning" or not identity and action != "token":
            text = title + "\n\n" + WARNING
            if identity:
                text += f"\n\nЗамена @{escape(identity.username)}. Сохраним настройки и историю. Если у нового бота другой @username, обновите входящие ссылки на него."
            return worker, text, card_buttons((("✓ Понятно, ввести токен", "fb:token", "primary"),), card_back if identity else back)
        if action == "token":
            label = f" · замена @{escape(identity.username)}" if identity else ""
            return worker, title + label + "\n\nОтправьте токен одним сообщением в этот личный чат.", card_buttons(
                (("× Отменить", "fb:home"),),
            )
        if action in {"tpl", "unlink"} or action.startswith("tpl:"):
            return worker, *_template_card(s, funnel, identity, "tpl:erase" if action == "unlink" else action,
                                           card_buttons, card_back)
        if action.startswith("activity:"):
            key = action.split(":")[1]
            return worker, escape(activity(s, identity.bot_id, key)), card_buttons(
                *period_rows("fb:activity", key), (("⧉ Показы кнопок", f"fb:views:{key}:0"),),
                (("‹ Статистика", "fb:stats"),), card_back)
        if action.startswith("views:"):
            _, key, index = action.split(":")
            page = int(index)
            text, more = button_report(s, identity.bot_id, key, page, include_offers=mode.links, include_own=mode.own)
            paging = tuple((title, f"fb:views:{key}:{next_page}") for title, next_page, valid in (
                ("‹ Назад", page - 1, page > 0), ("Далее ›", page + 1, more)) if valid)
            return worker, escape(text), card_buttons(paging, (("‹ Активность", f"fb:activity:{key}"),))
        if action == "stats" and own_stats:
            action = "conversion:7"
        if action == "stats":
            return worker, funnel_stats_panel(report(s, worker.id, **scope), identity.username), card_buttons(
                (("◎ Конверсия", "fb:conversion:7"), ("↻ Обновить", "fb:stats")),
                (("▤ Активность и блокировки", "fb:activity:7"),),
                (("По дням", "fb:days:7"),) + ((("По офферам", "fb:breakdown:0"),) if mode.offers else ()),
                (("₽ Выплаты и начисления", "my_stats"),) if mode.offers else (), card_back)
        if action.startswith("conversion:"):
            days = int(action.split(":")[1])
            data = cohort_metrics(s, worker.id, [identity.bot_id], days).get(identity.bot_id, FunnelCohort())
            heading = f"◎ Конверсия · @{identity.username} · {PERIODS[days]}"
            note = ("Доли от первых запусков за период по Киеву. Ссылка может быть уже на первом экране. "
                    "Проверка в боте не означает начисление.")
            rows = [(label, fmt_count(count), share) for label, count, share in data.rows()]
            if own_stats or data.external == data.starts:
                rows = rows[:-1]
                note = "Доли от всех новых посетителей бота по Киеву. Показ ссылки не означает переход. Подписки не проверяются."
            if mode.links and 0 < data.external < data.starts:
                note = (f"Первые запуски по Киеву. Своя ссылка · {data.external}. Оффер · {data.starts - data.external}. "
                        "Показы и задания общие. Проверка возможна только для оффера.")
                if not own_stats:
                    rows[-1] = ("Прошли проверку", fmt_count(data.confirmed), "—")
            text = _table_panel(heading, note, ("Действие", "Люди", "Доля"), rows) if data.starts else (
                f"<b>{escape(heading)}</b>\n\nНовых посетителей пока нет. Тестовые запуски исключены.")
            return worker, text, card_buttons(period_buttons("fb:conversion", days),
                (("▤ Активность", f"fb:activity:{days}"), ("⧉ Показы кнопок", f"fb:views:{days}:0")),
                (("↻ Обновить", f"fb:conversion:{days}"), ("По дням", "fb:days:7") if own_stats else ("‹ Статистика", "fb:stats")), card_back)
        if action.startswith("days:"):
            _, period, *trail = action.split(":")
            length = int(period)
            page = min(int(trail[0]) if trail else 0, (length - 1) // 10)
            rows = [(f"{day:%d.%m}", fmt_count(starts), fmt_count(requests)) for day, starts, requests in
                    report_days(s, worker.id, min(length, 10), offset=page * 10, **scope)]
            text = _table_panel(f"▤ По дням · @{identity.username} · {PERIODS[length]}",
                                "По дате события, время Киева. Заявки — по показанным ссылкам.",
                                ("Дата", "Запуски", "Заявки"), rows)
            if own_stats:
                text = _table_panel(f"▤ По дням · @{identity.username} · {PERIODS[length]}",
                                    "Время Киева. Тесты исключены.", ("Дата", "Запуски"), [row[:2] for row in rows])
            pages = tuple((label, f"fb:days:30:{i}") for label, i in
                          (("‹ Новее", page - 1), ("Старше ›", page + 1)) if 0 <= i * 10 < length)
            return worker, text, card_buttons(
                period_buttons("fb:days", length)[1:], pages, (("‹ Статистика", "fb:stats"),))
        if action.startswith("breakdown:"):
            page = int(action.split(":")[1])
            offers = report_offers(s, worker.id, page, **scope)
            rows = [((offer.title[:36] + (" · подписчики" if offer.billing_basis == "subscriber" else " · заявки"),
                       f"fb:breakoffer:{offer.id}:{page}:0"),) for offer in offers[:8]]
            paging = tuple((label, f"fb:breakdown:{index}") for label, index in
                           (("‹ Ранее", page - 1), ("Далее ›", page + 1))
                           if (0 <= index < page) or (index > page and len(offers) > 8))
            title = "<b>▤ Результаты по офферам</b>"
            if not offers:
                title += "\n\nПоказы ссылок в воронке пока не зарегистрированы."
            return worker, title, card_buttons(*rows, paging, (("‹ Статистика", "fb:stats"),))
        if action.startswith("breakoffer:"):
            from app import _worker_offer_rate_cents

            _, offer_id, back_page, page = action.split(":")
            offer = next(iter(report_offers(s, worker.id, offer_id=int(offer_id), **scope)), None)
            back_to = (("‹ К офферам", f"fb:breakdown:{back_page}"),)
            if not offer:
                return worker, "Оффер больше недоступен.", card_buttons(back_to)
            rows = offer_breakdown(s, worker.id, offer, **scope)
            page = min(int(page), max(0, (len(rows) - 1) // 8))
            unit = "Подписчики" if offer.billing_basis == "subscriber" else "Заявки"
            unit_rate = "подписчика" if offer.billing_basis == "subscriber" else "заявку"
            title = "▤ " + offer.title[:100]
            rate = fmt_price(price_from_cents(_worker_offer_rate_cents(worker, offer)))
            status = f"{'🟢 Открыт' if offer.is_open else 'Завершён'} · {rate} ₽ за {unit_rate}"
            total_cents = sum(row[2] for row in rows)
            totals = f"Учтено · {fmt_count(sum(row[1] for row in rows))} · Начислено по сверке · {fmt_price(price_from_cents(total_cents))} ₽"
            visible = [(name[:80], fmt_count(count), f"{fmt_price(price_from_cents(amount))} ₽")
                       for name, count, amount in rows[page * 8:(page + 1) * 8]]
            fallback = "\n".join(f"{escape(name)} · <b>{count}</b> · {amount}" for name, count, amount in visible)
            fallback = f"<b>{escape(title)}</b>\n{escape(status)}\n\n{fallback or 'Результатов пока нет.'}\n\n{totals}"
            rich = f"<h2>{escape(title)}</h2><p>{escape(status)}</p>"
            rich += compact_table(("Ссылка", unit, "Начислено"), visible) if visible else "<p>Результатов пока нет.</p>"
            rich += f"<footer>{totals}</footer>"
            paging = tuple((label, f"fb:breakoffer:{offer_id}:{back_page}:{index}") for label, index in
                           (("‹ Ранее", page - 1), ("Далее ›", page + 1)) if 0 <= index and index * 8 < len(rows))
            return worker, RichPanel(fallback, rich), card_buttons(paging, back_to)
        if action == "offers":
            available = [item for item in open_offers(s, worker.id) if item.channel_id]
            if len(available) == 1:
                action = f"links:{available[0].id}"
        if action.startswith("offers"):
            page = int(action.partition(":")[2] or 0)
            offers = sorted((item for item in open_offers(s, worker.id) if item.channel_id), key=lambda o: (o.billing_basis == "subscriber", o.id))
            page = min(page, max((len(offers) - 1) // 8, 0))
            rows = [((offer.title[:35] + (" · подписчики" if offer.billing_basis == "subscriber" else " · заявки"),
                      f"fb:links:{offer.id}"),) for offer in offers[page * 8:page * 8 + 8]]
            if page or len(offers) > (page + 1) * 8:
                rows.append(tuple((label, f"fb:offers:{index}") for label, index in
                                  (("‹ Ранее", page - 1), ("Далее ›", page + 1))
                                  if 0 <= index <= (len(offers) - 1) // 8))
            return worker, f"<b>Выберите оффер · @{escape(identity.username)}</b>" + ("\n\nСейчас открытых офферов нет." if not rows else ""), card_buttons(*rows, card_back)
        if action.startswith("links:"):
            _, _, trail = action.partition(":")
            offer_id, _, raw_page = trail.partition(":")
            offer = s.get(Offer, int(offer_id))
            if not offer or not offer.is_open or not offer.channel_id or not rights.accepts(offer.id):
                return worker, "<b>Оффер недоступен</b>", card_buttons((("Выбрать другой оффер", "fb:offers"),), card_back)
            links = [row for row in active_links(s, worker.id, offer) if valid_link(row, worker.id, offer)]
            maximum = max((len(links) - 1) // 8, 0)
            page = min(int(raw_page or 0), maximum)
            text = f"<b>{escape(offer.title)} · выбор ссылки</b>\nДля @{escape(identity.username)}"
            shown = links[page * 8:page * 8 + 8]
            _, current = route(s, funnel)
            rows = []
            for row in shown:
                selected = current and current.id == row.id
                name = (row.link_name or f"Ссылка #{row.id}")[:40]
                rows.append(((("✓ " if selected else "") + name + " · …" + row.invite_link[-5:],
                             f"fb:use:{row.id}", "success" if selected else "primary"),))
            if links:
                text += "\n\nВыбери личную ссылку для новых посетителей."
            elif funnel.auto or mode.own or personal or not mode.offers:
                text += "\n\nЛичной ссылки пока нет. Назначь оффер, и бот подберёт или запросит ссылку."
            else:
                text += "\n\nЛичной ссылки пока нет. Получи её в оффере или включи автозамену."
                rows.append((("→ Мои ссылки оффера", f"offer_links:{offer.id}"),))
            if funnel.auto or mode.own or personal or not mode.offers:
                rows.append((("↻ Назначить оффер · подобрать ссылку", f"fb:target:{offer.id}"),))
            if maximum:
                rows.append(tuple((label, f"fb:links:{offer.id}:{index}") for label, index in
                                  (("‹ Ранее", page - 1), ("Далее ›", page + 1)) if 0 <= index <= maximum))
            back_to_offers = (("‹ К офферам", "fb:offers:0"),) if len(open_offers(s, worker.id)) > 1 else ()
            return worker, text, card_buttons(*rows, back_to_offers, card_back)
        offer, link = route(s, funnel)
        text = f"{title} · <b>@{escape(identity.username)}</b>\n\n{_connection_label(funnel, identity, connection)}"
        cfg = settings(funnel)
        text += f"\nШаблон · {_scenario(cfg)}"
        if personal and mode.own:
            text += f"\nОсновная ссылка · <code>{escape(personal)}</code>"
            extras = funnel.config.get("_buttons", [])
            if extras:
                text += f"\nДополнительных кнопок · {len(extras)}"
        elif personal:
            text += "\nСвоя ссылка отключена владельцем. Выберите оффер."
        elif mode.own and mode.links and not offer and not funnel.auto:
            text += ("\nСвоя ссылка · запуски, показы и прохождение заданий."
                     "\nСсылка оффера · дополнительно учитываются заявки или подписчики.")
        elif offer and link:
            model = "подписчики" if offer.billing_basis == "subscriber" else "заявки"
            text += f"\nОффер · <b>{escape(offer.title)}</b> · {model}\nСсылка оффера · <code>{escape(link.invite_link)}</code>"
            if funnel.auto:
                slots, _ = active_slots(s, worker.id)
                distributed, _, _, _ = assignment(s, worker.id, offer, slots)
                shared = any(slot != funnel_slot(funnel) and row.id == link.id for slot, row in distributed.items())
                pending = set()
                for slot, row in distributed.items():
                    if slot == REPLY and slots[slot][1].button_url != row.invite_link:
                        pending.add("автоответчик")
                    if slot_kind(slot) == TRANSITION and slots[slot].current_link_id != row.id:
                        pending.add("переходники")
                if shared:
                    text += "\nЭту ссылку используют несколько инструментов. Статистика по ней общая."
                if pending:
                    text += "\nОбновление ссылок ещё не подтверждено · " + ", ".join(sorted(pending))
        elif mode.links:
            text += "\nОффер · " + (f"<b>{escape(offer.title)}</b> · {'ждём ссылку' if funnel.auto else 'назначьте ссылку'}" if offer else
                                      "выберите оффер и ссылку" if open_offers(s, worker.id) else "пока нет открытых офферов")
        if mode.links and not personal:
            text += f"\nАвтозамена · {'включена' if funnel.auto else 'выключена'}"
        buttons_rows = []
        linked = bool(link or personal and mode.own)
        pending = comment_issues(cfg)
        if identity.status not in {"invalid", "conflict"}:
            text += "\n\n" + launch_steps(mode, cfg, linked=linked, prompt_link=bool(connection and connection.prompt_link))
        if linked and identity.status == "online" and not funnel.paused and funnel.enabled:
            public_url = f"https://t.me/{identity.username}"
            label = "Для проверки" if pending else "Для трафика после проверки"
            text += f"\n\n{label} · <code>{escape(public_url)}</code>"
        if mode.own:
            buttons_rows.append((("⧉ Мои ссылки" if personal else "＋ Добавить ссылку", "fb:own",
                                  "primary" if not link and not personal else None),))
        if cfg["stages"] == [{"text": "Ознакомься с материалами и нажми «Готово».", "photos": 0, "phrases": []}]:
            buttons_rows.append((("↻ Включить «Комментарии» · 3 этапа", "fb:tpl:base"),))
        if identity.status != "invalid":
            bot_url = f"https://t.me/{identity.username}?start=admin"
            buttons_rows.append((("▶ Предпросмотр", bot_url + "_preview"), ("⚙ Настройки", bot_url)))
            if pending or any("{comment}" in stage["text"] for stage in cfg["stages"]):
                label = "❗ Настроить комментарии" if pending else "✓ Мои комментарии"
                buttons_rows.append(((label, bot_url + "_comments"),))
        buttons_rows.append((("◈ Шаблон", "fb:tpl"),))
        if offer and not link and mode.offers:
            buttons_rows.append((("⧉ Мои ссылки оффера", f"offer_links:{offer.id}"),))
        if mode.links:
            buttons_rows.append((("→ Выбрать оффер / ссылку", "fb:offers"),))
        auto = ((f"Автозамена · {'Вкл' if funnel.auto else 'Выкл'}", f"fb:auto:{int(not funnel.auto)}"),) if mode.links and not personal else ()
        buttons_rows.extend([
            auto + (("▶ Возобновить" if funnel.paused else "‖ Пауза", f"fb:pause:{int(not funnel.paused)}"),),
            (("▤ Статистика", "fb:stats"),) + (() if own_stats else (("◎ Конверсия", "fb:conversion:7"),)),
            (("↻ Обновить", "fb:home"), ("Заменить токен", "fb:warning")),
        ])
        if len(connected) == 1 and (not mode.limit or len(connected) < mode.limit):
            buttons_rows.append((("+ Добавить ещё бота", "fb:add"),))
        buttons_rows.append((("Удалить бота из Hub", "fb:unlink"),))
        return worker, text, card_buttons(*buttons_rows, back)


def mutate_worker(tg_id, action):
    action, target_id = _bot_action(action)
    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        worker = s.scalar(select(Worker).where(Worker.tg_id == tg_id).with_for_update())
        if not worker_enabled(worker):
            return False
        profiles = worker_funnels(s, worker.id, lock=True)
        funnel = _connected(profiles, target_id)
        if not funnel or not profiles[0].enabled or not funnel.enabled or not globally_enabled(s):
            return False
        kind, _, value = action.partition(":")
        rights = policy(s, worker.id)
        if not rights.mode.funnels or not callback_allowed("fb:" + action, rights):
            return False
        personal = bool((funnel.config or {}).get(DESTINATION))
        if kind == "confirm":
            op, _, signature = value.partition(":")
            saved = s.get(FunnelTemplate, worker.id, with_for_update=True)
            if not target_id or signature != _confirmation(funnel, saved, op):
                return False
            if op == "erase":
                return remove_bot(s, funnel)
            if op == "save":
                save_template(s, funnel)
            elif op == "forget" and saved:
                s.delete(saved)
            elif op == "base" or op == "apply" and saved:
                cfg = load_template(s, worker, saved if op == "apply" else None)
                return True if apply_template(funnel, cfg) else "stage"
            else:
                return False
            return True
        if kind == "pause":
            funnel.paused = value == "1"
        elif kind == "auto":
            if personal:
                return False
            if value == "0" and funnel.auto:
                _, link = route(s, funnel)
                funnel.manual_link_id = link.id if link else None
            funnel.auto = value == "1"
            funnel.restored_link_id = None
        elif kind == "use":
            link = s.get(WorkerOfferLink, int(value))
            offer = s.get(Offer, link.offer_id) if link else None
            if not valid_link(link, worker.id, offer) or not rights.accepts(offer.id):
                return False
            funnel.target_offer_id = offer.id
            funnel.manual_link_id = link.id
            if funnel.auto:
                funnel.auto_link_id = link.id
            funnel.restored_link_id = None
        elif kind == "target":
            offer = s.get(Offer, int(value))
            if (not offer or not offer.is_open or not offer.channel_id or not rights.accepts(offer.id)
                    or not (funnel.auto or rights.mode.own or personal or not rights.mode.offers)):
                return False
            funnel.auto = True
            funnel.target_offer_id = offer.id
            funnel.manual_link_id = None
            funnel.restored_link_id = None
            current = s.get(WorkerOfferLink, funnel.auto_link_id) if funnel.auto_link_id else None
            if not valid_link(current, worker.id, offer):
                funnel.auto_link_id = None
        elif kind == "detach":
            if funnel.generation != int(value):
                return False
            _detach(s, funnel)
        else:
            return False
        if kind in {"target", "use", "auto"}:
            if personal:
                funnel.config = {k: v for k, v in funnel.config.items() if k not in {DESTINATION, "_buttons"}}
            funnel.config_version += 1
        return True


def _detach(s, funnel):
    identity = live_bot(s, funnel)
    if identity:
        identity.status, identity.ciphertext = "archived", ""
        cancel_reminders(s, funnel.bot_id)
        funnel.bot_id = None
        funnel.generation += 1


def owner_view(action):
    with session() as s:
        group, _, value = action.partition(":")
        if group == "analytics":
            return _comparison(s, value)
        if group == "confirm":
            return ("<b>Отключить все воронки?</b>\n\nВыдача остановится для всей команды. Запланированные напоминания отменятся.",
                    buttons((("Отключить для всех", "afb:global:0", "danger"),), (("‹ Отмена", "afb:home"),)))
        if group in {"worker", "unlink"}:
            worker_id, _, raw_target = value.partition(":")
            worker = s.get(Worker, int(worker_id))
            if not worker:
                return "Траффер не найден.", buttons((("‹ Реестр ботов", "afb:home"),))
            profiles = worker_funnels(s, worker.id)
            connected = [item for item in profiles if item.bot_id]
            funnel = _connected(profiles, int(raw_target) if raw_target else None)
            identity = live_bot(s, funnel)
            suffix = f":{identity.bot_id}" if identity else ""
            enabled = not profiles or profiles[0].enabled
            title = f"<b>◈ Бот-воронка · {escape(worker.display_name or worker.username or str(worker.tg_id))}</b>"
            if group == "unlink" and identity:
                return title + f"\n\nОтвязать @{escape(identity.username)}? Шаблон и статистика сохранятся.", buttons(
                    (("Отвязать бота", f"afb:detach:{worker.id}:{funnel.generation}{suffix}", "danger"),),
                    (("‹ К карточке", f"afb:worker:{worker.id}{suffix}"),),
                )
            text = f"{title}\n\nДоступ · {'разрешён' if enabled else 'запрещён'}\nСтатус · {_status(funnel, identity)}"
            if not globally_enabled(s):
                text += "\nДоступ команде · закрыт"
            if identity:
                metrics = report(s, worker.id, bot_id=identity.bot_id)
                text += f"\nБот · @{escape(identity.username)}\nЗапуски · {metrics['Запустили'][-1]}"
                if (funnel.config or {}).get(DESTINATION):
                    text += "\nСвоя ссылка · без проверки подписки"
                    cohort = cohort_metrics(s, worker.id, [identity.bot_id], 7).get(identity.bot_id, FunnelCohort())
                    text += f"\nЗа 7 дней · новых {cohort.starts} · получили ссылку {cohort.shown} · завершили {cohort.finished}"
                else:
                    text += f"\nЗаявки по показанной ссылке · {metrics['Заявки по показанной ссылке'][-1]}"
            if not policy(s, worker.id).mode.funnels:
                text += "\n⊘ Воронки отключены в режиме платформы."
            if len(connected) > 1:
                text += f"\nВсего ботов · {len(connected)}. Доступ меняется для всех."
            return text, buttons(
                *[((f"@{live_bot(s, item).username}", f"afb:worker:{worker.id}:{item.bot_id}"),)
                  for item in connected[:8] if not identity and live_bot(s, item)],
                ((("⊘ Закрыть доступ" if enabled else "✓ Разрешить доступ"), f"afb:access:{worker.id}:{int(not enabled)}{suffix}"),),
                (("Отвязать бота", f"afb:unlink:{worker.id}{suffix}"),) if identity else (),
                (("◈ Тип доступа", f"pa:view:u{worker.id}", "primary"),) if worker.tg_id not in CFG.ADMIN_IDS else (),
                (("‹ Доступы и лимиты", f"adm_wr:{worker.id}"), ("Реестр ботов", "afb:home")),
            )
        page = int(value or 0)
        enabled = globally_enabled(s)
        total = s.scalar(select(func.count()).select_from(FunnelBot).where(FunnelBot.status != "archived"))
        page = min(page, max((total - 1) // 8, 0))
        entries = s.execute(select(FunnelBot, Funnel, ExtraFunnel)
                            .outerjoin(Funnel, Funnel.bot_id == FunnelBot.bot_id)
                            .outerjoin(ExtraFunnel, ExtraFunnel.bot_id == FunnelBot.bot_id)
                            .where(FunnelBot.status != "archived")
                            .order_by(FunnelBot.worker_id, FunnelBot.bot_id).limit(8).offset(page * 8))
        rows = []
        for identity, primary, extra in entries:
            funnel = primary or extra
            rows.append(((f"@{identity.username} · {_status(funnel, identity)}",
                          f"afb:worker:{identity.worker_id}:{identity.bot_id}"),))
        if total > 8:
            rows.append(tuple((label, f"afb:home:{index}") for label, index in
                              (("‹ Ранее", page - 1), ("Далее ›", page + 1))
                              if 0 <= index <= (total - 1) // 8))
        return f"<b>◈ Боты-воронки</b>\n\nПодключено · {total}\nДоступ команде · {'открыт' if enabled else 'закрыт'}", buttons(
            *rows, (("▤ Сравнить ботов", f"afb:analytics:7:{page}"),),
            (("Выключить для команды", "afb:confirm"),) if enabled else (("Включить для команды", "afb:global:1"),),
            (("‹ Офферы и ссылки", "hub:owner:offers"),),
        )


def owner_mutate(action):
    with session() as s, s.begin():
        parts = action.split(":")
        if parts[0] == "global":
            key = s.scalar(select(Setting).where(Setting.key == GLOBAL_KEY).with_for_update())
            if not key:
                key = Setting(key=GLOBAL_KEY)
                s.add(key)
            key.value = parts[1]
            if parts[1] == "0":
                for bot_id in s.scalars(select(FunnelBot.bot_id).where(FunnelBot.status != "archived")):
                    cancel_reminders(s, bot_id)
            return "home"
        worker_id = int(parts[1])
        worker = s.get(Worker, worker_id, with_for_update=True)
        if not worker:
            return "home"
        profiles = worker_funnels(s, worker_id, lock=True)
        if parts[0] == "detach":
            funnel = _connected(profiles, int(parts[3]) if len(parts) > 3 else None)
            if funnel and funnel.generation == int(parts[2]):
                _detach(s, funnel)
            return f"worker:{worker_id}"
        if not profiles:
            profiles = [Funnel(worker_id=worker_id)]
            s.add(profiles[0])
        for funnel in profiles:
            funnel.enabled = parts[2] == "1"
            if not funnel.enabled:
                cancel_reminders(s, funnel.bot_id)
        return f"worker:{worker_id}" + (f":{parts[3]}" if len(parts) > 3 else "")


# Poll a single column only while the user has a pending connection card open.
_CONNECTION_DELAYS = (0.5, 0.75, 1, 1, 1, 2, 2, 3, 4) + (5,) * 9
_PENDING = {"starting", "network", "conflict"}


def _connection_status(card):
    with session() as s:
        return s.scalar(select(FunnelBot.status).where(
            FunnelBot.bot_id == card.bot_id, FunnelBot.worker_id == card.worker_id))


async def _edit_connection(bot, tg_id, message_id, text, markup=None):
    # Retry a transient failed edit once, always targeting the same message.
    for attempt in range(2):
        try:
            return await bot.edit_message_text(text, chat_id=tg_id, message_id=message_id, reply_markup=markup,
                                               parse_mode="HTML", disable_web_page_preview=True, request_timeout=5)
        except TelegramBadRequest as exc:
            if "message is not modified" in str(exc).lower():
                return
            raise
        except (TelegramNetworkError, TelegramServerError, TelegramRetryAfter, TimeoutError) as exc:
            delay = getattr(exc, "retry_after", 0.5)
            if attempt or delay > 3:
                raise
            await asyncio.sleep(delay)


async def _refresh_connection(bot, tg_id, message_id, card, lock):
    for attempt, delay in enumerate(_CONNECTION_DELAYS, 1):
        await asyncio.sleep(delay)
        expired = attempt == len(_CONNECTION_DELAYS)
        try:
            status = await asyncio.to_thread(_connection_status, card)
        except SQLAlchemyError:
            if expired:
                raise
            continue
        if not status or status == "archived":
            return
        if status == card.status and not (expired and status == "starting"):
            continue
        async with lock:
            # Re-read access and routing only when rendering a new state. Do not edit
            # a removed, paused or reconnected bot's card from an old task.
            current = _ConnectionCard(prompt_link=card.prompt_link, timed_out=expired)
            _, text, markup = await asyncio.to_thread(
                worker_card, tg_id, f"home:b:{card.bot_id}", connection=current)
            if (current.worker_id, current.bot_id, current.generation) != (
                    card.worker_id, card.bot_id, card.generation):
                return
            if current.status == card.status and not expired:
                continue
            try:
                await _edit_connection(bot, tg_id, message_id, text, markup)
            except (TelegramBadRequest, TelegramNotFound):
                return  # Never replace a missing panel with a new message.
            card = current
            if card.status not in _PENDING:
                return


async def open_card(event, action="home", *, prompt_link=False, progress_id=None, watch=None):
    connection = _ConnectionCard(prompt_link=prompt_link)
    worker, text, markup = await asyncio.to_thread(worker_card, event.from_user.id, action, connection=connection)
    if not worker:
        return
    if hasattr(event, "data"):
        await edit_panel(event.bot, worker, text, markup, parse_mode="HTML", message=event.message)
        message_id = event.message.message_id
    elif progress_id:
        await _edit_connection(event.bot, worker.tg_id, progress_id, text, markup)
        message_id = progress_id
    else:
        sent = await event.answer(text, reply_markup=markup, parse_mode="HTML")
        message_id = getattr(sent, "message_id", None)
    if watch and message_id and connection.status in _PENDING:
        watch(event.bot, worker.tg_id, message_id, connection)


def _position(where):
    return "этап " + where if where.isdigit() else "старт и финал" if where == "оба" else where


async def _link_panel(message, state, data, step, *, index=0, proposal=None):
    """Give every panel its own allowed actions. An old keyboard cannot edit another bot."""
    nonce = secrets.token_hex(6)
    actions = []

    def button(label, action):
        actions.append(action)
        return label, f"fb:link:{action}:{nonce}"

    url, extras = data["url"], data["extras"]
    title = f"<b>⧉ Ссылки · @{escape(data['username'])}</b>\n\n"
    back = (("‹ К боту", f"fb:home:b:{data['target']}"),)
    rows = []
    if proposal:
        text = proposal[0]
        text += "\n\nИзменения увидят новые посетители."
        rows.append((("✓ Сохранить", f"fb:external:{nonce}", "success"),))
        if url:
            rows.append((button("× Отменить", "list:0"),))
    elif step == "list":
        text = f"Основная ссылка\n<code>{escape(url)}</code>\n\nДополнительных кнопок · {len(extras)}"
        rows.append((button("✎ Основная ссылка", "main"),))
        rows.append((button("＋ Добавить кнопку", "add"),))
        for i in range(index, min(index + 6, len(extras))):
            item = extras[i]
            rows.append((button(f"{item['label']} · {_position(item['where'])}", f"edit:{i}"),))
        rows.append(tuple(button(label, f"list:{offset}") for label, offset in
                          (("‹ Ранее", index - 6), ("Далее ›", index + 6)) if 0 <= offset < len(extras)))
        rows.append((button("Заменить списком", "bulk"),))
    elif step in {"edit", "where"}:
        item = extras[index]
        text = f"<b>{escape(item['label'])}</b> · {_position(item['where'])}\n<code>{escape(item['url'])}</code>"
        if step == "edit":
            rows.extend([
                (button("✎ Ссылка", "address"), button("✎ Название", "label")),
                (button("Где показывать", "where"),),
                (button("Удалить кнопку", "drop"),),
            ])
        else:
            text += "\n\nГде показывать кнопку?"
            rows.append(tuple(button(label, f"place:{i}") for i, label in enumerate(("Старт", "Финал", "Оба"))))
            choices = tuple(button(f"Этап {n}", f"place:{n + 2}") for n in range(1, data["stages"] + 1))
            rows.extend(choices[i:i + 3] for i in range(0, len(choices), 3))
        rows.append((button("‹ Мои ссылки", f"list:{index // 6 * 6}"),))
    else:
        text = {
            "first": "Пришли ссылку на канал или бота. Например, <code>@channel_name</code> или "
                     "<code>t.me/+код</code>.\n\nМожно отправить несколько ссылок, каждую с новой строки. "
                     "Первая станет основной, остальные появятся кнопками.",
            "bulk": "Пришли новый список. Первая строка — основная ссылка, остальные — кнопки.\n\n"
                    "<code>@channel_name\nНовости | @news_channel | старт\nПомощь | t.me/help_bot | 1</code>\n\n"
                    "Место кнопки · старт, финал, оба или номер этапа. Можно прислать просто ссылки.",
            "main": "Пришли новую основную ссылку или @имя. Дополнительные кнопки сохранятся.",
            "add": "Пришли ссылку или @имя. Чтобы сразу назвать кнопку, напиши, например, "
                   "<code>Новости | @news_channel</code>. Поменять название и место можно позже.",
            "address": "Пришли новый адрес кнопки или @имя. Название и место сохранятся.",
            "label": "Пришли название кнопки одной строкой до 50 символов.",
        }[step]
        if url:
            rows.append((button("‹ Мои ссылки", f"list:{index // 6 * 6}"),))
    await state.set_state(FunnelDestination.waiting)
    await state.set_data({**data, "step": step, "index": index, "nonce": nonce, "actions": actions,
                          "proposal": list(proposal[1:]) if proposal else None})
    options = dict(parse_mode="HTML", disable_web_page_preview=True, reply_markup=buttons(*rows, back))
    if message.from_user and message.from_user.is_bot and message.text:
        with suppress(TelegramBadRequest):
            return await message.edit_text(title + text, **options)
    await message.answer(title + text, **options)


async def _link_change(message, state, data, step, raw=""):
    url, extras = data["url"], [dict(item) for item in data["extras"]]
    index = data["index"]
    if step in {"first", "bulk"}:
        url, extras = personal_links(raw)
        lines = [f"{escape(b['label'])} · {_position(b['where'])} · {escape(b['url'])}" for b in extras]
        summary = ("Заменить весь список?" if data["url"] else "Сохранить ссылки?") + f"\n<code>{escape(url)}</code>"
        if lines:
            summary += "\n" + "\n".join(lines)
        if len(summary.encode("utf-16-le")) > 7400:
            raise ValueError("Список слишком длинный для предпросмотра. Добавь часть кнопок отдельно.")
    elif step == "main":
        url = personal_url(raw)
        if not url:
            raise ValueError("Пришли одну ссылку HTTPS, t.me или @имя.")
        summary = f"Изменить основную ссылку?\n<code>{escape(url)}</code>\nОстальные кнопки сохранятся."
    elif step == "drop":
        item = extras.pop(index)
        summary = f"Удалить кнопку «{escape(item['label'])}»?\n<code>{escape(item['url'])}</code>"
    else:
        if step == "add":
            if "\n" in raw or not raw:
                raise ValueError("Пришли одну ссылку или название и ссылку через |.")
            if "|" not in raw:
                raw = f"Ссылка {len(extras) + 2} | {raw}"
            _, added = personal_links(url + "\n" + raw)
            item = added[0]
            extras.append(item)
        else:
            item = extras[index]
            if step == "label":
                if not 1 <= len(raw) <= 50 or "\n" in raw:
                    raise ValueError("Название должно занимать одну строку до 50 символов.")
                item["label"] = raw
            elif step == "address":
                if not (address := personal_url(raw)):
                    raise ValueError("Пришли одну ссылку HTTPS, t.me или @имя.")
                item["url"] = address
            elif step == "place":
                item["where"] = ("старт", "финал", "оба")[int(raw)] if int(raw) < 3 else str(int(raw) - 2)
        summary = (f"Сохранить кнопку «{escape(item['label'])}»?\n<code>{escape(item['url'])}</code>"
                   f"\nПоказывать · {_position(item['where'])}")
    check_buttons(url, extras)
    if any(b["where"].isdigit() and int(b["where"]) > data["stages"] for b in extras):
        raise ValueError(f"Проверь место кнопки. Этапов в этой воронке · {data['stages']}.")
    await _link_panel(message, state, data, step, index=index, proposal=(summary, url, extras))


def register(dp, is_owner, *, refresh_tasks=None, chat_locks=None):
    # Hub cancels the active refresh on navigation and drains it on shutdown.
    refresh_tasks = {} if refresh_tasks is None else refresh_tasks

    def watch(bot, tg_id, message_id, card):
        if previous := refresh_tasks.get(tg_id):
            previous.cancel()
        lock = chat_locks.setdefault(tg_id, asyncio.Lock()) if chat_locks is not None else asyncio.Lock()

        async def refresh():
            try:
                await _refresh_connection(bot, tg_id, message_id, card, lock)
            except (TelegramAPIError, SQLAlchemyError, TimeoutError) as exc:
                logging.warning("Funnel connection refresh failed (%s)", type(exc).__name__)
            finally:
                if refresh_tasks.get(tg_id) is asyncio.current_task():
                    refresh_tasks.pop(tg_id, None)

        refresh_tasks[tg_id] = asyncio.create_task(refresh(), name="funnel_connection", context=Context())


    @dp.callback_query(F.data.regexp(r"^fb:own:b:\d{1,18}$"))
    async def request_destination(c, state):
        if not c.message or c.message.chat.type != "private":
            return await c.answer("Откройте личный чат.", show_alert=True)
        data = await asyncio.to_thread(personal_target, c.from_user.id, int(c.data.split(":")[-1]), read=True)
        if not data:
            return await c.answer("Пока недоступно.", show_alert=True)
        await c.answer()
        await _link_panel(c.message, state, data, "list" if data["url"] else "first")

    @dp.callback_query(F.data.startswith("fb:link:"))
    async def manage_link(c, state):
        data = await state.get_data()
        action, _, nonce = c.data.removeprefix("fb:link:").rpartition(":")
        if (not c.message or c.message.chat.type != "private" or await state.get_state() != FunnelDestination.waiting.state
                or nonce != data.get("nonce") or action not in data.get("actions", ())):
            return await c.answer("Кнопка устарела. Открой «Мои ссылки».", show_alert=True)
        if await asyncio.to_thread(personal_target, c.from_user.id, data["target"]) != data["revision"]:
            await state.clear()
            return await c.answer("Настройки изменились. Открой карточку заново.", show_alert=True)
        step, _, arg = action.partition(":")
        await c.answer()
        if step in {"drop", "place"}:
            try:
                return await _link_change(c.message, state, data, step, arg)
            except ValueError as exc:
                return await c.message.answer(str(exc))
        await _link_panel(c.message, state, data, step, index=int(arg) if arg else data["index"])

    @dp.message(StateFilter(FunnelDestination.waiting), F.chat.type == "private", ~F.text.startswith("/"))
    async def destination_received(message, state):
        data = await state.get_data()
        if data.get("step") not in {"first", "bulk", "main", "add", "address", "label"}:
            return await message.answer("Выбери действие кнопкой в разделе «Мои ссылки».")
        if any(e.type in {"text_link", "text_mention"} for e in message.entities or ()):
            return await message.answer("Пришли адреса открытым текстом.")
        try:
            await _link_change(message, state, data, data["step"], (message.text or "").strip())
        except ValueError as exc:
            await message.answer(str(exc))

    @dp.callback_query(F.data.regexp(r"^fb:external:[a-f0-9]{12}$"))
    async def confirm_destination(c, state):
        data = await state.get_data()
        if (not c.message or c.message.chat.type != "private" or await state.get_state() != FunnelDestination.waiting.state
                or not data.get("proposal") or data.get("nonce") != c.data.split(":")[-1]):
            return await c.answer("Подтверждение устарело.", show_alert=True)
        result = await asyncio.to_thread(personal_target, c.from_user.id, data["target"],
                                         expected=data["revision"], url=data["proposal"][0], extras=data["proposal"][1])
        if result == "stage":
            return await c.answer("Такого этапа нет. Проверь номер и пришли список заново.", show_alert=True)
        if result == "offer":
            return await c.answer("Эта ссылка уже используется в Hub. Пришли другой адрес.", show_alert=True)
        await state.clear()
        if result != "saved":
            return await c.answer("Доступ или настройки изменились. Откройте карточку заново.", show_alert=True)
        await c.answer("Ссылки сохранены.")
        await open_card(c, f"home:b:{data['target']}", watch=watch)

    @dp.callback_query(F.data.regexp(r"^fb:(?:home|add|addtoken|list:\d{1,5}|choose:\d+:\d{1,5}|notice|stats|activity:(?:1|y|7|30|all)|views:(?:1|y|7|30|all):\d{1,6}|days:(?:7|30)(?::[0-2])?|conversion:(?:1|7|30)|compare:(?:1|7|30):\d{1,5}|breakdown:\d{1,3}|breakoffer:\d{1,18}:\d{1,3}:\d{1,3}|warning|token|unlink|tpl(?::(?:save|apply|base|forget))?|confirm:(?:save|apply|base|forget|erase):[a-f0-9]{16}|detach:\d+|offers(?::\d{1,3})?|links:\d+(?::\d{1,3})?|(?:target|use):\d{1,10}|auto:[01]|pause:[01])(?::b:\d{1,18})?$"))
    async def worker_callback(c, state):
        if not c.message or c.message.chat.type != "private":
            return await c.answer("Откройте личный чат с ботом.", show_alert=True)
        raw = c.data.removeprefix("fb:")
        action, target = _bot_action(raw)
        if await state.get_state() in {FunnelToken.waiting.state, FunnelDestination.waiting.state}:
            await state.clear()
        if action == "notice":
            action = "warning"
        if action in {"token", "addtoken"}:
            def get_generation():
                with session() as s:
                    worker = s.scalar(select(Worker).where(Worker.tg_id == c.from_user.id))
                    profiles = worker_funnels(s, worker.id) if worker else []
                    if not worker_enabled(worker) or not globally_enabled(s) or profiles and not profiles[0].enabled:
                        return None
                    mode = policy(s, worker.id).mode
                    if not mode.funnels or (action == "addtoken" and mode.limit and
                                            sum(bool(row.bot_id) for row in profiles) >= mode.limit):
                        return None
                    if action == "addtoken":
                        return 0, None
                    funnel = _connected(profiles, target)
                    if not funnel and (target or any(row.bot_id for row in profiles)):
                        return None
                    funnel = funnel or (profiles[0] if profiles else None)
                    return (funnel.generation, funnel.bot_id) if funnel else (0, None)

            result = await asyncio.to_thread(get_generation)
            if result is None:
                return await c.answer("Откройте карточку бота заново.", show_alert=True)
            await state.set_state(FunnelToken.waiting)
            await state.set_data({"funnel_generation": result[0], "target": result[1], "add": action == "addtoken"})
        notice = None
        if action.startswith(("confirm:", "detach:", "target:", "use:", "auto:", "pause:")):
            result = await asyncio.to_thread(mutate_worker, c.from_user.id, raw)
            if result == "stage":
                return await c.answer("В новом шаблоне меньше этапов. Сначала перенеси кнопки с лишних этапов.", show_alert=True)
            if not result:
                return await c.answer("Настройки изменились. Откройте карточку заново.", show_alert=True)
            if action.startswith("confirm:"):
                notice = {"erase": "Бот удалён из Hub. Место свободно.", "save": "Шаблон сохранён.",
                          "forget": "Личный шаблон удалён.", "base": "Включены «Комментарии».",
                          "apply": "Личный шаблон применён."}[action.split(":")[1]]
            if action.startswith(("detach:", "confirm:erase:")):
                target = None
            action = "home"
        await c.answer(notice)
        await open_card(c, action + (f":b:{target}" if target else ""), watch=watch)

    @dp.message(StateFilter(FunnelToken.waiting), F.chat.type == "private", ~F.text.startswith("/"))
    async def token_received(message, state):
        data = await state.get_data()
        if "funnel_generation" not in data:
            if TOKEN_RE.fullmatch((message.text or "").strip()):
                with suppress(TelegramAPIError):
                    await message.delete()
            return await message.answer("Сначала подтвердите предупреждение кнопкой под ним.")
        token = (message.text or "").strip()
        if not TOKEN_RE.fullmatch(token):
            return await message.answer("Нужен токен Telegram-бота из @BotFather.")
        with suppress(TelegramAPIError):
            await message.delete()
        token_id = int(token.split(":", 1)[0])
        protected = {int(value.split(":", 1)[0]) for value in (CFG.BOT_TOKEN, CFG.NOTIFIER_BOT_TOKEN)
                     if value and value.split(":", 1)[0].isdigit()}
        if token_id in protected:
            return await message.answer("Этот бот уже используется в Proxima Hub.")
        progress = await message.answer("◷ <b>Подключаем бота…</b>\n\nПроверяем токен и связь с Telegram.", parse_mode="HTML")
        progress_id = getattr(progress, "message_id", None)

        async def failed(text):
            if progress_id:
                return await _edit_connection(message.bot, message.from_user.id, progress_id, escape(text))
            return await message.answer(text)

        try:
            async with create_telegram_bot(token).context() as candidate:
                me = await candidate.get_me(request_timeout=10)
                webhook = await candidate.get_webhook_info(request_timeout=10)
            if not me.username or webhook.url:
                return await failed("У бота включён webhook другого сервиса. Отключите его там перед подключением.")
            error = await asyncio.to_thread(
                save_identity, message.from_user.id, me.id, me.username, encrypt_token(token, CFG.BOT_TOKEN),
                int(data["funnel_generation"]), target_bot_id=data.get("target"), add=data.get("add", False),
            )
        except (TelegramUnauthorizedError, TelegramNotFound):
            return await failed("Telegram отклонил токен. Получите действующий токен в @BotFather.")
        except IntegrityError:
            return await failed("Этот бот уже подключён или карточка изменилась. Откройте её заново.")
        except SQLAlchemyError:
            return await failed("Не удалось подтвердить сохранение. Открой список ботов и проверь подключение.")
        except (TelegramAPIError, TimeoutError, ValueError):
            return await failed("Сейчас не удалось проверить токен. Попробуйте ещё раз.")
        if error:
            return await failed(error)
        await state.clear()
        target = None
        if not data.get("target"):
            target = await asyncio.to_thread(personal_target, message.from_user.id, me.id, read=True)
        prompt_link = bool(target and target["direct"] and not target["url"])
        if prompt_link:
            await state.set_state(FunnelDestination.waiting)
            await state.set_data({**target, "step": "first", "index": 0})
        await open_card(message, f"home:b:{me.id}", prompt_link=prompt_link, progress_id=progress_id, watch=watch)

    @dp.callback_query(F.data.regexp(r"^afb:(?:confirm|analytics:(?:1|7|30):\d{1,5}|home(?::\d{1,4})?|(?:worker|unlink):\d+(?::\d+)?|detach:\d+:\d+(?::\d+)?|access:\d+:[01](?::\d+)?|global:[01])$"))
    async def owner_callback(c):
        if not c.message or c.message.chat.type != "private" or not is_owner(c.from_user.id):
            return await c.answer("Доступ владельца.", show_alert=True)
        action = c.data.removeprefix("afb:")
        if action.startswith(("access:", "global:", "detach:")):
            action = await asyncio.to_thread(owner_mutate, action)
        with session() as s:
            worker = s.scalar(select(Worker).where(Worker.tg_id == c.from_user.id))
        text, markup = await asyncio.to_thread(owner_view, action)
        await c.answer()
        await edit_panel(c.bot, worker, text, markup, parse_mode="HTML", message=c.message)
