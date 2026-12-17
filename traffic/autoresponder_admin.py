"""Owner panel, broadcast runner and delivery history for profile automation."""

from __future__ import annotations

import asyncio
import html
import logging
import re
from decimal import Decimal, ROUND_HALF_UP
from zoneinfo import ZoneInfo

from aiogram import F, Router
from aiogram.exceptions import (
    TelegramAPIError,
    TelegramBadRequest,
    TelegramForbiddenError,
    TelegramNotFound,
    TelegramRetryAfter,
)
from aiogram.filters import StateFilter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import BufferedInputFile, CallbackQuery, Message
from sqlalchemy.exc import SQLAlchemyError

from autoresponder_admin_store import (
    BROADCAST_DELAY_MIN_SECONDS,
    BROADCAST_DELAY_MAX_SECONDS,
    MASS_DELAY_MIN_SECONDS,
    MASS_DELAY_MAX_SECONDS,
    AUTO_DELAY_MIN_SECONDS,
    AUTO_DELAY_MAX_SECONDS,
    MASS_LIMIT_MAX,
    STORE,
    history_csv,
    owner,
    same_sender_binding,
)
from autoresponder_content import build_request, make_piece, request_kwargs
from autoresponder_owner_views import (
    campaign_panel, control_panel, owner_keyboard as keyboard, post_preview,
    post_title, worker_card_panel,
)
from autoresponder_presentation import STATE_ICONS, LIST_LABELS, rich_article
from teamlead_access import is_owner
from autoresponder_service import AUTOMATION, ReplyError, _notice, now, utc, run_db, run_ingress_db
from autoresponder_ui import show, shorten, number, source_label
from db import session

LOG = logging.getLogger(__name__)
_EDITOR_LOCKS = {}
router = Router(name="account_automation_owner")
STATUS = {
    "draft": "≡ Черновик",
    "running": "▷ Отправляется",
    "automatic": "◷ Авторассылка включена",
    "paused": "Ⅱ Пауза",
    "completed": "✓ Завершена",
    "cancelled": "× Отменена",
    "deleted": "× Удалена из списка",
    "pending": "◷ Ожидает",
    "sending": "→ Запрос выполняется",
    "sent": "✓ Отправлено",
    "failed": "! Ошибка",
    "unknown": "? Нет подтверждения",
    "skipped": "↷ Пропущено",
    "rate_limited": "◷ Лимит Telegram",
}


class AdminInput(StatesGroup):
    value = State()


def esc(value):
    return html.escape(str(value if value is not None else "—"))


def date(value, precise=False):
    return (
        utc(value).astimezone(ZoneInfo("Asia/Jerusalem")).strftime("%d.%m.%Y %H:%M:%S" if precise else "%d.%m.%Y %H:%M")
        if value
        else "не сохранено"
    )


def parse_auto_hours(raw):
    if not re.fullmatch(r"\d{1,3}(?:[.,]\d{1,4})?", raw):
        raise ReplyError("Введите часы числом, например 6 или 1,5.")
    seconds = int(
        (Decimal(raw.replace(",", ".")) * 3600).to_integral_value(
            rounding=ROUND_HALF_UP
        )
    )
    if not AUTO_DELAY_MIN_SECONDS <= seconds <= AUTO_DELAY_MAX_SECONDS:
        raise ReplyError(
            "Задержка — от 1 минуты до 23 часов 55 минут; 24 часа уже нельзя."
        )
    return seconds


async def authorize(actor):
    def check():
        with session() as s:
            owner(s, actor)

    await run_ingress_db(check)


async def tell(actor, text, callback="ara:home"):
    def enqueue():
        with session() as s, s.begin():
            _notice(s, actor, text, callback)

    await run_db(enqueue)


class AdminEngine:
    def __init__(self, store=None):
        self.tasks = {}
        self.store = store or STORE

    def launch(self, bot, actor, key, revision, resume=False):
        if key in self.tasks:
            return
        task = asyncio.create_task(
            self.prepare(bot, actor, key, revision, resume),
            name="automation_launch_" + key,
        )
        self.tasks[key] = task
        task.add_done_callback(lambda done: self.tasks.pop(key, None))

    async def prepare(self, bot, actor, key, revision, resume):
        try:
            c = await run_db(STORE.get, actor, key)
            confirmed_senders = set() if resume and c["auto_delay_seconds"] is not None else None
            # A paused mass campaign already has a frozen queue. The sender
            # checks each binding at send time, so one broken account never
            # prevents the remaining accounts from resuming.
            if not (resume and c["mass"]):
                senders = await run_db(STORE.senders, actor)
                selected = [r for r in senders if r["account_id"] in c["senders"]]
                if confirmed_senders is None and (len(selected) != len(c["senders"]) or not selected):
                    raise ReplyError(
                        "Один из выбранных аккаунтов недоступен. Проверьте список аккаунтов."
                    )
                for r in selected:
                    aid = r["account_id"]
                    if confirmed_senders is not None and not same_sender_binding(
                        r, c["bindings"].get(str(aid)), require_ready=False,
                    ):
                        continue
                    await AUTOMATION.pacer.wait()
                    try:
                        remote = await AUTOMATION.refresh(bot, r["connection_id"])
                    except (TelegramBadRequest, TelegramForbiddenError, TelegramNotFound) as exc:
                        if confirmed_senders is not None:
                            # The store permits resume only when this account
                            # has also become ineligible in the saved state.
                            continue
                        raise ReplyError(f"Аккаунт {aid} · Telegram отклонил проверку подключения. {exc}") from exc
                    if remote.user.id != aid:
                        raise ReplyError(f"Аккаунт {aid} · Telegram вернул другого владельца подключения.")
                    can_reply = getattr(getattr(remote, "rights", None), "can_reply",
                                        getattr(remote, "can_reply", False))
                    if remote.is_enabled and can_reply:
                        if confirmed_senders is not None:
                            confirmed_senders.add(aid)
                    elif confirmed_senders is None:
                        reason = "подключение отключено" if not remote.is_enabled else "нет права ответа"
                        raise ReplyError(f"Аккаунт {aid} · {reason}. Проверьте автоматизацию чатов в Telegram.")
            note = ""
            if resume:
                unavailable = await run_db(STORE.status, actor, key, "running", expected_revision=revision,
                                           confirmed_senders=confirmed_senders)
                if unavailable:
                    accounts = shorten(", ".join(map(str, unavailable)), 240)
                    note = ("\n\n⚠ Аккаунты без подтверждённого подключения · "
                            f"{esc(accounts)}. Проверьте их в списке аккаунтов рассылки.")
            else:
                await run_db(STORE.start, actor, key, revision)
            await tell(
                actor,
                "▷ Рассылка <code>"
                + key
                + ("</code> продолжена." if resume else "</code> запущена.")
                + note,
                "arc:view:" + key,
            )
        except asyncio.CancelledError:
            raise
        except (
            ReplyError,
            ValueError,
            TelegramAPIError,
            OSError,
            asyncio.TimeoutError,
        ) as exc:
            await tell(actor, "! Рассылка не запущена: " + esc(shorten(str(exc), 500)), "arc:view:" + key)
        except Exception:
            LOG.exception("[autoresponder] Campaign launch failed")
            await tell(
                actor,
                "! Не удалось запустить рассылку. Черновик сохранён; подробности в журнале.",
            )

    async def finish_outcome(self, key, status, error="", *, messages=None, retry_after=0, retry=True):
        delay, attempt = .1, 0
        while True:
            try:
                await run_db(self.store.finish, key, status, error,
                             messages=messages, retry_after=retry_after)
                return
            except SQLAlchemyError as exc:
                if not retry:
                    raise
                attempt += 1
                LOG.warning("[autoresponder] Outcome %s persistence delayed (%s), retry %s",
                            key, type(exc).__name__, attempt)
                # Retry only the idempotent journal update. Replaying a
                # Telegram request here could duplicate an accepted message.
                await asyncio.sleep(delay)
                delay = min(5, delay * 2)

    async def process(self, bot, key):
        await AUTOMATION.pacer.wait()
        r = await run_db(self.store.begin, key)
        if not r:
            return
        try:
            method, kwargs = build_request(r["content"])
            result = await getattr(bot, method)(
                chat_id=r["peer_id"],
                business_connection_id=r["connection_id"],
                request_timeout=15,
                **request_kwargs(method, kwargs),
            )
        except TelegramRetryAfter as exc:
            AUTOMATION.pacer.postpone(exc.retry_after)
            await self.finish_outcome(key, "pending", str(exc), retry_after=exc.retry_after)
        except (TelegramBadRequest, TelegramForbiddenError) as exc:
            await self.finish_outcome(key, "failed", str(exc))
            await AUTOMATION.recheck_rejected_send(
                bot, r["connection_id"], r["connection_stamp"], exc
            )
        except (Exception, asyncio.CancelledError) as exc:
            if isinstance(exc, asyncio.CancelledError):
                try:
                    await self.finish_outcome(key, "unknown", str(exc) or "Запрос прерван.", retry=False)
                except SQLAlchemyError:
                    LOG.exception("[autoresponder] Shutdown outcome will be recovered as unknown")
                raise
            await self.finish_outcome(key, "unknown", str(exc) or "Запрос прерван.")
        else:
            await self.finish_outcome(
                key, "sent",
                messages=result if isinstance(result, list) else [result],
            )

    async def run(self, bot):
        while True:
            try:
                key = await run_db(self.store.next_id)
                if key:
                    await self.process(bot, key)
                else:
                    await run_db(self.store.complete)
                    await asyncio.sleep(0.5)
            except asyncio.CancelledError:
                raise
            except Exception:
                LOG.exception(
                    "[autoresponder] Outgoing worker failed (%s)",
                    type(self.store).__name__,
                )
                await asyncio.sleep(1)

    async def close(self):
        tasks = list(self.tasks.values())
        for task in tasks:
            if not task.done() and not task.cancelling():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


ADMIN_ENGINE = AdminEngine()


async def home(message, actor):
    snapshot = await run_db(STORE.summary, actor)
    text, rows = control_panel(snapshot)
    await show(message, actor, text, keyboard(rows))


async def user_filters(message, actor, context=None):
    snapshot = await run_db(STORE.summary, actor)
    counts = snapshot["states"]
    context = context or {"section": "configured", "page": 0}
    def option(key, label):
        return (f"{label} · {number(counts.get(key, 0))}", f"ara:users:{key}:0")
    rows = [
        [option("running", "Работают"), option("paused", "На паузе")],
        [option("attention", "Внимание"), option("denied", "Запрещены")],
        [option("setup", "Настройка"), ("Участники", "ara:users:configured:0")],
        [("Все трафферы", "ara:users:all:0")],
        [("← К списку", f"ara:found:{context['page']}" if context.get("query") else f"ara:users:{context['section']}:{context['page']}")],
    ]
    text = (
        "☑ <b>Состояния автоответчиков</b>\n\n"
        "<b>Работают</b> — включены и подключение исправно.\n"
        "<b>На паузе</b> — готовы к запуску, но выключены.\n"
        "<b>Требуют внимания</b> — проблема подключения или доступа к боту.\n"
        "<b>Запрещены</b> — персональный запрет администратора.\n"
        "<b>Настройка</b> — не хватает аккаунта, текста или ссылки.\n\n"
        "В «Участниках» показаны те, кто начал настройку автоответчика или сейчас имеет персональный запрет. "
        "«Все трафферы» также включает людей, которые его ещё не настраивали."
    )
    await show(message, actor, rich_article(text), keyboard(rows))


async def users(message, actor, section, page, query="", state=None):
    records, page, total = await run_db(STORE.users, actor, section, page, query)
    short_states = {"running": "работает", "paused": "пауза", "attention": "проверьте", "denied": "запрещён", "setup": "настройка"}
    rows = []
    for worker in records:
        status = worker["responder_state"]
        reason = worker["responder_reason"]
        label = short_states[status]
        if status == "attention":
            label = "нет права ответа" if reason.startswith("Нет права") else "отключён" if "отключён от" in reason else "проверьте доступ"
        if worker.get("username"):
            identity = "@" + shorten(worker["username"], 23)
        else:
            tg_id = str(worker["tg_id"])
            name_budget = max(4, 22 - len(tg_id))
            identity = shorten(worker['display_name'] or tg_id, name_budget) + " · " + tg_id
        rows += [[(f"{STATE_ICONS[status]} {identity} · {label}", f"ara:card:{worker['id']}")]]
    nav = []
    if page:
        nav += [("‹ Назад", f"ara:found:{page - 1}" if query else f"ara:users:{section}:{page - 1}")]
    if (page + 1) * 6 < total:
        nav += [("Далее ›", f"ara:found:{page + 1}" if query else f"ara:users:{section}:{page + 1}")]
    if nav:
        rows += [nav]
    if state is not None:
        await state.update_data(ar_team_context={"section": section, "page": page, "query": query})
    rows += [[("Состояния / фильтр", "ara:filters"), ("⌕ Траффер", "ara:search")],
             [("⌕ Рабочий аккаунт", "ara:account_search")]]
    if section == "configured" and not query:
        rows += [[("Все трафферы", "ara:users:all:0")]]
    rows += [[("← Управление", "ara:home")]]
    text = (
        "◎ <b>Трафферы и автоответчики</b>\n"
        + ("Поиск по всем: " + esc(shorten(query, 40)) if query else LIST_LABELS.get(section, "Трафферы"))
        + f"\n\nНайдено: <b>{number(total)}</b> · страница {page + 1} из {max(1, (total + 5) // 6)}\n\n"
        + ("Состояние указано рядом с именем. Откройте карточку для проверки, паузы или запрета." if records else
           "По этому фильтру никого нет. Выберите другое состояние или найдите траффера по имени / ID.")
    )
    await show(message, actor, rich_article(text), keyboard(rows))


async def account_results(message, actor, query, page, state):
    records, page, total = await run_db(STORE.find_bound_accounts, actor, query, page)
    await state.update_data(ar_account_context={"query": query, "page": page})
    lines = ["⌕ <b>Рабочие аккаунты</b>", f"Запрос · {esc(shorten(query, 48))}",
             f"Найдено <b>{number(total)}</b> · {page + 1} из {max(1, (total + 5) // 6)}"]
    rows = []
    for item in records:
        account = "@" + item["username"] if item["username"] else item["name"] or str(item["account_id"])
        worker = "@" + item["worker_username"] if item["worker_username"] else item["worker_name"] or str(item["worker_tg_id"])
        lines.append(f"\n🔌 <b>{esc(shorten(account, 44))}</b> · <code>{item['account_id']}</code>\n"
                     f"↳ Траффер · {esc(shorten(worker, 44))}")
        rows.append([(f"› {shorten(account, 23)} → {shorten(worker, 18)}", f"ara:account_card:{item['account_id']}")])
    if not records:
        lines.append("\nПодключённых аккаунтов по этому запросу нет.")
    nav = []
    if page:
        nav.append(("‹ Назад", f"ara:account_found:{page - 1}"))
    if (page + 1) * 6 < total:
        nav.append(("Далее ›", f"ara:account_found:{page + 1}"))
    if nav:
        rows.append(nav)
    rows.extend([[('⌕ Новый поиск', 'ara:account_search')], [('← Управление', 'ara:home')]])
    await show(message, actor, "\n".join(lines), keyboard(rows))


async def card(message, actor, wid, context=None, *, expected_account_id=None):
    info = await run_db(STORE.card, actor, wid, expected_account_id=expected_account_id)
    text, rows = worker_card_panel(info, owner_target=is_owner(info["worker"]["tg_id"]), date_label=date)
    context = context or {"section": "configured", "page": 0}
    back = context.get("return") or (f"ara:found:{context['page']}" if context.get("query") else f"ara:users:{context['section']}:{context['page']}")
    back_label = context.get("return_label") or ("← К аккаунтам рассылки" if context.get("return") else "← К списку трафферов")
    rows += [[("↻ Обновить", f"ara:card:{wid}")],
             [(back_label, back)]]
    await show(message, actor, text, keyboard(rows))


async def campaign_home(message, actor, page=0):
    recent, page, total = await run_db(STORE.campaigns, actor, page)
    rows = [[("📣 Рассылка по всем", "arc:mass_new")],
            [("◷ Создать авторассылку", "arc:auto_new")], [("+ Создать разовую", "arc:new")]]
    labels = {"automatic": "● Авто", "running": "● Разовая", "paused": "Ⅱ Пауза",
              "draft": "≡ Черновик", "completed": "✓ Готово", "cancelled": "× Отменена"}
    for c in recent:
        created_at = utc(c["created_at"]).astimezone(ZoneInfo("Asia/Jerusalem"))
        created = created_at.strftime("%H:%M" if created_at.date() == now().astimezone(ZoneInfo("Asia/Jerusalem")).date() else "%d.%m")
        title = (f"Свои посты · {c['own_post_count']}" if c.get("own_post_count") else
                 post_title(c["content"], 16) if c["content"] else "Пост не добавлен")
        status = "📣 " + labels[c['status']] if c["mass"] else labels[c['status']]
        rows += [[(f"{status} · {created} · {title}", "arc:view:" + c["id"])]]
    nav = []
    if page:
        nav += [("‹ Назад", f"arc:home:{page - 1}")]
    if (page + 1) * 5 < total:
        nav += [("Далее ›", f"arc:home:{page + 1}")]
    if nav:
        rows += [nav]
    rows += [[("ⓘ Как это работает", "arc:help")], [("≡ История отправок", "arh:home")],
             [("← Центр управления", "ara:home")]]
    text = (
        "📨 <b>Рассылки</b>\nЧерез рабочие аккаунты трафферов\n\n"
        "<b>📣 По всем</b> — разовый пост по доступным диалогам, включая людей, которые уже получали рассылки.\n"
        "<b>◷ Авторассылка</b> — один раз включаете пост и таймер. Новые подходящие контакты добавляются сами.\n\n"
        "<b>→ Разовая</b> — один запуск, до 100 отправок.\n\n"
        "У каждого аккаунта может быть свой пост. Общий пост используется там, где отдельный не задан.\n\n"
        "<b>Интервал 72 часа</b> действует для разовой и автоматической рассылок.\n\n"
        + (f"<b>Ваши рассылки · {number(total)}</b>\nСтраница {page + 1} из {max(1, (total + 4) // 5)}\n"
           "Работающие рассылки — в начале списка." if recent else
           "<b>Пока нет рассылок</b>\nВыберите тип выше. Сначала создаётся черновик — без отправки людям.")
    )
    await show(message, actor, rich_article(text), keyboard(rows))


async def campaign(message, actor, key, preview=False):
    c = await run_db(STORE.get, actor, key)
    audience = await run_db(STORE.audience, actor, key) if preview and (
        c["status"] == "draft" or c["status"] == "paused" and not c["mass"]
    ) else None
    counts = await run_db(STORE.report, actor, key) if c["status"] != "draft" else None
    text, rows = campaign_panel(c, STATUS, audience=audience, counts=counts, preview=preview)
    await show(message, actor, rich_article(text, folds=("<b>Посты для отправки</b>",) if counts is not None else ()), keyboard(rows))


async def mass_results(message, actor, draft, page):
    key = draft["id"]
    if draft["status"] == "draft":
        raise ReplyError("Отчёт появится после запуска рассылки.")
    totals, accounts, issues = await run_db(STORE.mass_report, actor, key)
    total = sum(totals.values())
    remaining = totals.get("pending", 0) + totals.get("sending", 0)
    lines = [
        "📊 <b>Отчёт · Рассылка по всем</b>",
        STATUS[draft["status"]], "",
        f"Обработано: <b>{number(total - remaining)} из {number(total)}</b>",
        f"✓ Отправлено: <b>{number(totals.get('sent'))}</b>",
        f"◷ Ждут: <b>{number(totals.get('pending'))}</b> · отправляются: <b>{number(totals.get('sending'))}</b>",
        f"! Ошибки: <b>{number(totals.get('failed'))}</b> · пропущено: <b>{number(totals.get('skipped'))}</b>",
        f"? Без подтверждения: <b>{number(totals.get('unknown'))}</b> · отменено: <b>{number(totals.get('cancelled'))}</b>",
    ]
    if issues:
        lines += ["", "<b>Частые причины</b>"]
        for status, error, count in issues:
            reason = esc(shorten(" ".join((error or "Причина не сохранена").split()), 95))
            lines.append(f"{STATUS[status]} · {number(count)} — {reason}")
    pages = max(1, (len(accounts) + 3) // 4)
    page = min(max(page, 0), pages - 1)
    if accounts:
        lines += ["", f"<b>Рабочие аккаунты · {page + 1}/{pages}</b>"]
    for account in accounts[page * 4:(page + 1) * 4]:
        counts = account["counts"]
        name = esc(shorten(account["name"] or "Рабочий аккаунт", 35))
        lines += [
            f"<b>{name}</b> · <code>{account['id']}</code>",
            f"✓ {number(counts.get('sent'))}/{number(sum(counts.values()))} · "
            f"◷ {number(counts.get('pending', 0) + counts.get('sending', 0))} ждут · "
            f"! ошибки: {number(counts.get('failed'))}",
        ]
        other = [(status, label) for status, label in (("skipped", "пропущено"),
                 ("unknown", "без подтверждения"), ("cancelled", "отменено")) if counts.get(status)]
        if other:
            lines.append(" · ".join(f"{label} {number(counts[status])}" for status, label in other))
    lines += ["", "<i>«Отправлено» означает, что Telegram подтвердил отправку.</i>"]
    nav = []
    if page:
        nav.append(("‹ Назад", f"arc:results:{key}:{page - 1}"))
    if page + 1 < pages:
        nav.append(("Далее ›", f"arc:results:{key}:{page + 1}"))
    rows = [nav] if nav else []
    rows += [
        [("! Ошибки", f"arh:list:{key}:0:0:failed"), ("↷ Пропущено", f"arh:list:{key}:0:0:skipped")],
        [("? Без подтверждения", f"arh:list:{key}:0:0:unknown")],
        [("≡ Все отправки", f"arh:list:{key}:0:0:all"), ("↓ CSV", f"arh:csv:{key}:0")],
        [("↻ Обновить", f"arc:results:{key}:{page}"), ("← К рассылке", f"arc:view:{key}")],
    ]
    await show(message, actor, rich_article("\n".join(lines)), keyboard(rows))


async def campaign_posts(message, actor, key, page=0):
    c = await run_db(STORE.get, actor, key)
    names = {r["account_id"]: r["name"] for r in await run_db(STORE.senders, actor)}
    selected = c["senders"]
    own = c.get("account_posts") or {}
    page = min(max(0, page), max(0, (len(selected) - 1) // 6))
    rows = []
    for aid in selected[page * 6:(page + 1) * 6]:
        label = "свой пост" if own.get(str(aid)) else "общий" if c["content"] else "не задан"
        rows += [[(shorten(names.get(aid, "Аккаунт"), 16) + f" · {aid} · " + label, f"arc:ap:{key}:{aid}")]]
    nav = []
    if page:
        nav += [("‹ Назад", f"arc:posts:{key}:{page - 1}")]
    if (page + 1) * 6 < len(selected):
        nav += [("Далее ›", f"arc:posts:{key}:{page + 1}")]
    if nav:
        rows += [nav]
    editable = c["status"] in {"draft", "paused"}
    if editable:
        rows += [[("≡ Настроить общий пост", f"arc:content:{key}")]]
        if not selected:
            rows += [[("◎ Выбрать аккаунты", f"arc:senders:{key}:0")]]
    rows += [[("← К рассылке", f"arc:view:{key}")]]
    await show(message, actor,
        "▤ <b>Посты аккаунтов</b>\n\n"
        "Выберите аккаунт, чтобы увидеть его пост. Можно оставить общий или задать отдельный: текст, фото, видео либо альбом.\n\n"
        + (f"Аккаунтов: <b>{len(selected)}</b> · страница {page + 1} из {max(1, (len(selected) + 5) // 6)}.\n"
           "Изменение общего поста не заменяет отдельные посты."
           if selected else "Сначала выберите аккаунты в настройках рассылки.")
        + ("\n\nДля изменений работающей рассылки сначала нажмите «Приостановить»." if not editable else ""),
        keyboard(rows))


async def campaign_account_post(message, actor, key, account_id):
    c = await run_db(STORE.get, actor, key)
    if account_id not in c["senders"]:
        raise ReplyError("Этот аккаунт не выбран в рассылке. Откройте список аккаунтов заново.")
    names = {r["account_id"]: r["name"] for r in await run_db(STORE.senders, actor)}
    own = (c.get("account_posts") or {}).get(str(account_id))
    content = own or c["content"]
    page = c["senders"].index(account_id) // 6
    rows = []
    if content:
        rows += [[("▤ Показать пост", f"arc:av:{key}:{account_id}")]]
    if c["status"] in {"draft", "paused"}:
        rows += [[("≡ Изменить свой пост" if own else "+ Задать свой пост", f"arc:ac:{key}:{account_id}")]]
        if own:
            rows += [[("↶ Использовать общий", f"arc:reset:{key}:{account_id}")]]
    rows += [[("← Посты аккаунтов", f"arc:posts:{key}:{page}")]]
    await show(message, actor,
        "▤ <b>Пост аккаунта</b>\n" + esc(shorten(names.get(account_id, "Рабочий аккаунт"), 70))
        + f" · <code>{account_id}</code>\n\n"
        + ("<b>Используется свой пост</b>\n" if own else "<b>Используется общий пост</b>\n" if content else "<b>Пост пока не задан</b>\n")
        + post_preview(content)
        + ("\n\nИзменения применятся после запуска или продолжения. Уже обработанным людям пост повторно не отправится."
           if c["status"] in {"draft", "paused"} else "\n\nЧтобы изменить пост, приостановите рассылку."),
        keyboard(rows))


async def send_post(bot, actor, content):
    method, kwargs = build_request(content)
    # Preview is sent to the owner's main account, never via a work account.
    await getattr(bot, method)(
        chat_id=actor, request_timeout=15, **request_kwargs(method, kwargs)
    )


async def history(message, actor, scope="-", peer=0, page=0, status="all", state=None):
    rows, page, total = await run_db(
        STORE.history,
        actor,
        campaign=None if scope in {"-", "request"} else scope,
        source="request" if scope == "request" else None,
        peer=peer or None,
        page=page,
        status=status,
    )
    text = (
        "≡ <b>"
        + ("История постов по условию" if scope == "request" else "История отправок")
        + "</b>\nСообщения всех рабочих аккаунтов\n"
    )
    if peer:
        text += f"Получатель: <code>{peer}</code>\n"
    elif scope not in {"-", "request"}:
        text += f"Рассылка: <code>{scope}</code>\n"
    text += "Фильтр: " + ("все результаты" if status == "all" else STATUS.get(status, status)) + "\n"
    if state is not None:
        await state.update_data(ar_history_context={"scope": scope, "peer": peer, "page": page, "status": status})
    text += f"\nЗаписей: <b>{number(total)}</b> · страница {page + 1} из {max(1, (total + 5) // 6)}\n\n"
    buttons = []
    for r in rows:
        text += (
            f"{STATUS.get(r['status'], r['status'])} · <code>{r['peer_id']}</code>\n"
        )
        text += f"{source_label(r['source'])} · от <code>{r['account_id']}</code>\n{date(r['created_at'])}\n\n"
        buttons += [
            [
                (
                    f"{STATUS.get(r['status'], '▤').split()[0]} {r['peer_id']} · {date(r['created_at'])[:5]}",
                    f"arh:entry:{r['id']}",
                )
            ]
        ]
    nav = []
    if page:
        nav += [("←", f"arh:list:{scope}:{peer}:{page - 1}:{status}")]
    if (page + 1) * 6 < total:
        nav += [("→", f"arh:list:{scope}:{peer}:{page + 1}:{status}")]
    if nav:
        buttons.append(nav)
    if not rows:
        text += "Здесь пока нет отправок по выбранному фильтру.\n\n"
    text += "<i>Время — Израиль. Отправлено означает подтверждение Telegram, а не прочтение.</i>"
    buttons += [
        [("☑ Фильтр результатов", f"arh:filters:{scope}:{peer}:{status}")],
        [("⌕ Найти ID / username", "arh:search")],
        [("↓ CSV · текущий фильтр", f"arh:csv:{scope}:{peer}:{status}")],
        [("← Управление", "ara:home")],
    ]
    if scope == "request":
        buttons.insert(-1, [("← Пост по условию", "arq:home")])
    elif scope != "-":
        buttons.insert(-1, [("← К рассылке", "arc:view:" + scope)])
    await show(message, actor, rich_article(text), keyboard(buttons))


@router.callback_query(
    F.data.startswith("ara:") | F.data.startswith("arc:") | F.data.startswith("arh:")
)
async def action(c: CallbackQuery, state: FSMContext):
    if not c.message or c.message.chat.type != "private":
        return await c.answer("Откройте личный чат с ботом.", show_alert=True)
    try:
        await authorize(c.from_user.id)
    except ReplyError as exc:
        return await c.answer(str(exc), show_alert=True)
    except SQLAlchemyError:
        return await c.answer("Управление временно недоступно. Попробуйте позже.", show_alert=True)
    await c.answer()
    actor, parts = c.from_user.id, c.data.split(":")
    form_data = await state.get_data()
    namespace, command = parts[:2]
    campaign_key = None
    if not (namespace == "arc" and command == "done"):
        await state.clear()
        await state.update_data(**{k: v for k, v in form_data.items()
            if k in {"ar_team_context", "ar_search", "ar_account_context", "ar_history_context"}})
    try:
        if namespace == "ara":
            if command == "home":
                return await home(c.message, actor)
            if command == "pair" and len(parts) == 3:
                request_id = parts[2]
                wid, tg_id, name, account_id = await run_db(AUTOMATION.repo.pairing_request, request_id)
                detail = f"Замена рабочего аккаунта · <code>{account_id}</code>" if account_id else "Первое подключение"
                return await show(
                    c.message, actor,
                    f"◎ <b>Разрешение на привязку</b>\n\n{html.escape(name or str(tg_id))} · <code>{tg_id}</code>\n"
                    f"{detail}\n\nРазрешение действует и для следующих замен аккаунта.",
                    keyboard([
                        [("✓ Разрешить", f"ara:pair_decide:{request_id}:1"),
                         ("⊘ Отклонить", f"ara:pair_decide:{request_id}:0")],
                        [("← Карточка траффера", f"ara:card:{wid}")],
                    ]),
                )
            if command == "pair_decide" and len(parts) == 4 and parts[3] in ("0", "1"):
                wid = await run_db(AUTOMATION.repo.decide_pairing, actor, parts[2], parts[3] == "1")
                return await card(c.message, actor, wid)
            if command == "pair_revoke" and len(parts) == 4:
                wid = int(parts[2])
                await run_db(AUTOMATION.repo.revoke_pairing, actor, wid, int(parts[3]))
                return await card(c.message, actor, wid)
            if command == "filters":
                return await user_filters(c.message, actor, form_data.get("ar_team_context"))
            if command == "help":
                traffers_enabled = STORE.summary(actor).get("traffers_enabled", True)
                toggle_button = (
                    ("Ⅱ Отключить у трафферов", "ara:traffers_confirm:0")
                    if traffers_enabled
                    else ("▷ Включить у трафферов", "ara:traffers_set:1")
                )
                return await show(c.message, actor,
                    "ⓘ <b>Управление автоответчиками</b>\n\n"
                    "<b>1. Подключите команду</b>\nТраффер запрашивает разрешение в профиле → Автоответчик. "
                    "После одобрения он может привязать отдельный рабочий аккаунт и менять его самостоятельно.\n\n"
                    "<b>2. Проверьте автоответ</b>\nВ карточке траффера видны подключение, право ответа, текст, ссылка и статистика.\n\n"
                    "<b>3. Настройте следующий пост</b>\n«Рассылки» отправляют пост по таймеру или разовым запуском. "
                    "«Пост по условию» ждёт заявку, картинку либо оба события.\n\n"
                    "<b>4. Следите за результатом</b>\nВ истории есть получатели, результат каждой попытки и CSV. "
                    "«Нет подтверждения» означает, что пост мог дойти; автоматического повтора нет.\n\n"
                    "Эти инструменты управления доступны только владельцу.",
                    keyboard([[toggle_button],
                              [("◎ Трафферы", "ara:users:all:0"), ("▷ Рассылки", "arc:home")],
                              [("← Управление", "ara:home")]]))
            if command == "traffers_confirm" and len(parts) == 3 and parts[2] == "0":
                if not STORE.summary(actor).get("traffers_enabled", True):
                    return await home(c.message, actor)
                return await show(
                    c.message,
                    actor,
                    "Ⅱ <b>Отключить автоответчик для трафферов?</b>\n\n"
                    "Разделы и инструкции автоответчика полностью скроются у всех трафферов, "
                    "подключённые аккаунты трафферов остановятся и будут заблокированы для работы с ботом.\n\n"
                    "У владельца автоответчик и центр управления продолжат работать.",
                    keyboard([
                        [("Ⅱ Да, отключить", "ara:traffers_set:0")],
                        [("← Управление", "ara:home")],
                    ]),
                )
            if command == "traffers_set" and len(parts) == 3 and parts[2] in {"0", "1"}:
                await run_db(
                    AUTOMATION.repo.set_traffers_autoresponder_enabled,
                    actor,
                    parts[2] == "1",
                )
                return await home(c.message, actor)
            if command == "users":
                return await users(c.message, actor, parts[2], int(parts[3]), state=state)
            if command == "found":
                query = form_data.get("ar_search")
                if not query:
                    raise ReplyError("Поиск устарел. Введите запрос заново.")
                await state.update_data(ar_search=query)
                return await users(c.message, actor, "all", int(parts[2]), query, state)
            if command == "search":
                await state.set_state(AdminInput.value)
                await state.update_data(ar_admin="user_search")
                context = form_data.get("ar_team_context") or {"section": "configured", "page": 0}
                back = f"ara:found:{context['page']}" if context.get("query") else f"ara:users:{context['section']}:{context['page']}"
                return await show(
                    c.message,
                    actor,
                    "⌕ Отправьте ID, @username или часть имени траффера.",
                    keyboard([[("← Отмена", back)]]),
                )
            if command == "account_search":
                await state.set_state(AdminInput.value)
                await state.update_data(ar_admin="account_search")
                return await show(c.message, actor,
                    "⌕ <b>Найти рабочий аккаунт</b>\n\n"
                    "Отправьте @username, Telegram ID, ссылку t.me или часть имени подключённого аккаунта.",
                    keyboard([[("← Управление", "ara:home")]]))
            if command == "account_found" and len(parts) == 3:
                search = form_data.get("ar_account_context")
                if not search:
                    raise ReplyError("Поиск устарел. Введите запрос заново.")
                return await account_results(c.message, actor, search["query"], int(parts[2]), state)
            if command == "account_card" and len(parts) == 3:
                account_id = int(parts[2])
                binding = await run_db(STORE.account_binding, actor, account_id)
                search = form_data.get("ar_account_context")
                context = {"return": f"ara:account_found:{search['page']}" if search else "ara:account_search",
                           "return_label": "← К поиску аккаунтов"}
                await state.update_data(ar_team_context=context)
                return await card(c.message, actor, binding["worker_id"], context, expected_account_id=account_id)
            wid = int(parts[2])
            if command in {"detach", "detach_ok"} and len(parts) == 5:
                account_id, revision = int(parts[3]), int(parts[4])
                if command == "detach":
                    binding = await run_db(STORE.account_binding, actor, account_id)
                    if binding["worker_id"] != wid or binding["binding_revision"] != revision:
                        raise ReplyError("Привязка изменилась. Обновите карточку траффера.")
                    label = "@" + binding["username"] if binding["username"] else binding["name"] or str(account_id)
                    return await show(c.message, actor,
                        "⛓ <b>Отвязать рабочий аккаунт?</b>\n\n"
                        f"Аккаунт · <b>{esc(shorten(label, 65))}</b> · <code>{account_id}</code>\n"
                        f"Траффер · {esc(shorten(binding['worker_name'] or str(binding['worker_tg_id']), 65))}\n\n"
                        "Ожидающие автоответы и ссылки привязки отменятся. После отвязки аккаунт можно "
                        "подключить другому трафферу. Уже начатая отправка в Telegram может завершиться.",
                        keyboard([[("⊘ Подтвердить отвязку", f"ara:detach_ok:{wid}:{account_id}:{revision}")],
                                  [("← Отмена", f"ara:card:{wid}")]]))
                await run_db(AUTOMATION.repo.disconnect_by_owner, actor, wid, account_id, revision)
            elif command == "access":
                if len(parts) != 5 or parts[3] not in {"0", "1"}:
                    raise ReplyError("Кнопка доступа устарела. Обновите карточку.")
                await run_db(AUTOMATION.repo.set_worker_access, actor, wid, parts[3] == "1", int(parts[4]))
            elif command == "pause":
                await run_db(STORE.pause, actor, wid)
            elif command in {"text", "link", "refresh"}:
                info = await run_db(STORE.card, actor, wid)
                if command == "refresh":
                    if not info["connection"]:
                        raise ReplyError("Рабочий аккаунт не подключён.")
                    await AUTOMATION.refresh(c.bot, info["connection"]["id"])
                else:
                    value = (info["profile"] or {}).get(
                        "reply_text" if command == "text" else "button_url"
                    ) or "Не задано."
                    await c.message.answer(value, parse_mode=None)
                    return
            elif command != "card":
                raise ReplyError("Кнопка устарела.")
            return await card(c.message, actor, wid, form_data.get("ar_team_context"))
        if namespace == "arc":
            if command == "home":
                return await campaign_home(c.message, actor, int(parts[2]) if len(parts) > 2 else 0)
            if command == "help":
                return await show(c.message, actor,
                    "ⓘ <b>Как работают рассылки</b>\n\n"
                    "<b>Авторассылка</b> ждёт заданное время после последнего входящего. "
                    "Новое сообщение переносит срок. Один пост человеку от каждого выбранного аккаунта.\n\n"
                    "<b>Разовая</b> фиксирует аудиторию при запуске: до 100 отправок на все аккаунты.\n\n"
                    "<b>Рассылка по всем</b> включает доступные личные диалоги за последние 24 часа, "
                    "даже если посты уже отправлялись. Внутри одного запуска пост приходит человеку один раз.\n\n"
                    "<b>Как настроить</b>\n1. Выберите рабочие аккаунты.\n2. Добавьте общий пост или свой для каждого аккаунта.\n"
                    "3. Настройте таймер либо лимит.\n4. Проверьте настройки и подтвердите запуск.\n\n"
                    "<b>Посты аккаунтов</b>\nОтдельный пост имеет приоритет. Если он не задан, используется общий. "
                    "Изменение общего поста не затрагивает отдельные.\n\n"
                    "<b>Защита от повторов</b>\nВ одной рассылке человек получает пост от одного аккаунта только раз. "
                    "В другой разовой или авторассылке — не раньше чем через 72 часа от последней доставки. "
                    "Пауза, продолжение и удаление этот срок не сбрасывают.\n\n"
                    "<b>Кому можно отправить</b>\nЧеловек сам написал за последние 24 часа и его нет в чёрном списке. "
                    "Для разовой и автоматической рассылок также нужен полный автоответ.\n\n"
                    "<b>Редактирование</b> — приостановите рассылку, измените пост, аккаунты, таймер или фильтр. "
                    "Проверьте настройки и нажмите «Продолжить». Уже обработанные люди не получат пост повторно.\n\n"
                    "<b>Нет подтверждения</b> — ответ Telegram потерялся, сообщение могло дойти. "
                    "Автоповтора нет, чтобы не отправлять дубликаты.\n\n"
                    "<b>Удаление</b> убирает рассылку из списка и отменяет очередь. История отправок сохраняется. "
                    "Уже начатый запрос может завершиться.\n\n"
                    f"Пауза между попытками «Рассылки по всем» — {MASS_DELAY_MIN_SECONDS}–{MASS_DELAY_MAX_SECONDS} секунд. "
                    f"Для разовой и автоматической — {BROADCAST_DELAY_MIN_SECONDS}–{BROADCAST_DELAY_MAX_SECONDS} секунд.",
                    keyboard([[("← Все рассылки", "arc:home")]]))
            if command in {"new", "auto_new", "mass_new"}:
                draft = await run_db(STORE.create, actor, command == "auto_new", mass=command == "mass_new")
                return await campaign(c.message, actor, draft["id"])
            key = parts[2]
            draft = await run_db(STORE.get, actor, key)
            campaign_key = key
            if command == "results":
                return await mass_results(c.message, actor, draft, int(parts[3]) if len(parts) > 3 else 0)
            if command == "posts":
                return await campaign_posts(c.message, actor, key, int(parts[3]) if len(parts) > 3 else 0)
            if command == "ap":
                return await campaign_account_post(c.message, actor, key, int(parts[3]))
            if command in {"av", "reset", "rp"}:
                aid = int(parts[3])
                if aid not in draft["senders"]:
                    raise ReplyError("Аккаунт больше не выбран в рассылке.")
                if command == "av":
                    return await send_post(c.bot, actor, (draft.get("account_posts") or {}).get(str(aid)) or draft["content"])
                if draft["status"] not in {"draft", "paused"}:
                    raise ReplyError("Сначала приостановите рассылку.")
                if command == "reset":
                    return await show(c.message, actor,
                        "↶ <b>Использовать общий пост?</b>\n\nОтдельный пост этого аккаунта будет удалён из настроек. "
                        + ("Вместо него будет использоваться общий пост." if draft["content"] else
                           "Общий пост пока не задан — перед запуском потребуется добавить пост."),
                        keyboard([[("✓ Использовать общий", f"arc:rp:{key}:{aid}:{draft['revision']}")],
                                  [("← Оставить свой", f"arc:ap:{key}:{aid}")]]))
                await run_db(STORE.clear_account_content, actor, key, aid, int(parts[4]))
                return await campaign_account_post(c.message, actor, key, aid)
            if command == "post":
                return await send_post(c.bot, actor, draft["content"])
            if command == "audience":
                a = await run_db(STORE.audience, actor, key)
                if draft["mass"]:
                    return await show(c.message, actor,
                        "👥 <b>Аудитория рассылки по всем</b>\n\n"
                        f"Подходят сейчас: <b>{number(a['fresh_count'])}</b> чел.\n"
                        f"Недоступных выбранных аккаунтов: <b>{number(a['unavailable'])}</b>\n\n"
                        "Считаются уникальные люди, которые писали на выбранные аккаунты за последние 24 часа. "
                        "Учитываются чёрный список и выбранный фильтр Premium.",
                        keyboard([[('◎ Выбрать аккаунты', f'arc:senders:{key}:0')],
                                  [('← К рассылке', f'arc:view:{key}')]]))
                return await show(c.message, actor,
                    "◎ <b>Кому отправим</b>\n\n"
                    f"Подходят сейчас: <b>{number(a['fresh_count'])}</b> отправок\n"
                    f"Аккаунтов недоступно: <b>{number(a['unavailable'])}</b>\n\n"
                    "<b>Почему часть людей не подходит</b>\n"
                    f"Чёрный список: {number(a['blacklisted'])}\n"
                    f"Нет полного автоответа: {number(a['unanswered'])}\n"
                    f"Прошло 24 часа: {number(a['expired'])}\n"
                    f"Нет даты входящего: {number(a['unknown_date'])}\n"
                    f"Premium не подтверждён: {number(a['premium_unknown'])}\n\n"
                    f"За последние 72 часа уже была рассылка: {number(a.get('cooldown', 0))}\n\n"
                    "Если включён таймер, учитываются только контакты, для которых он уже истёк. "
                    "Один человек может получить пост от каждого выбранного аккаунта.",
                    keyboard([[("◎ Выбрать аккаунты", f"arc:senders:{key}:0")],
                              [("← К рассылке", f"arc:view:{key}")]]))
            if command == "delete":
                if draft["status"] == "deleted":
                    return await campaign_home(c.message, actor)
                return await show(c.message, actor,
                    "× <b>Удалить рассылку?</b>\n\nОна исчезнет из списка, ожидающие отправки будут отменены. "
                    "История и защита от повторов сохранятся. Уже начатый запрос может завершиться.",
                    keyboard([[("× Удалить рассылку", f"arc:delete_apply:{key}:{draft['revision']}")],
                              [("← Оставить", f"arc:view:{key}")]]))
            if command in {"discard", "cancel"}:
                if draft["status"] != ("draft" if command == "discard" else "paused"):
                    raise ReplyError("Состояние рассылки изменилось. Обновите её карточку.")
                return await show(c.message, actor,
                    "× <b>Удалить черновик?</b>\n\nПост и настройки этого черновика больше нельзя будет использовать."
                    if command == "discard" else "× <b>Завершить рассылку?</b>\n\n"
                    "Оставшиеся отправки будут отменены. Продолжить эту рассылку уже не получится.",
                    keyboard([[("× Подтвердить удаление" if command == "discard" else "× Завершить окончательно",
                                f"arc:{command}_apply:{key}:{draft['revision']}")],
                              [("← Оставить как есть", f"arc:view:{key}")]]))
            if command in {"launch", "resume"}:
                if draft["mass"] and len(parts) != 4:
                    raise ReplyError("Откройте карточку и подтвердите действие ещё раз.")
                ADMIN_ENGINE.launch(c.bot, actor, key,
                    int(parts[3]) if len(parts) > 3 else draft["revision"], command == "resume")
                return await show(
                    c.message,
                    actor,
                    "◷ Проверяю подключения и запускаю рассылку. Результат придёт отдельным сообщением.",
                    keyboard([[("↻ Открыть сводку", "arc:view:" + key)]]),
                )
            if command == "pause":
                await run_db(STORE.status, actor, key, "paused")
            elif command == "cancel_apply":
                await run_db(STORE.status, actor, key, "cancelled", expected_revision=int(parts[3]))
            elif command == "discard_apply":
                await run_db(discard, actor, key, int(parts[3]))
                return await campaign_home(c.message, actor)
            elif command == "delete_apply":
                await run_db(STORE.delete, actor, key, int(parts[3]))
                return await campaign_home(c.message, actor)
            elif command in {"senders", "sender", "all", "none"}:
                senders = await run_db(STORE.senders, actor)
                readonly = draft["status"] not in {"draft", "paused"} or draft["mass"] and draft["status"] != "draft"
                if readonly and command != "senders":
                    raise ReplyError("Сначала приостановите рассылку, чтобы изменить аккаунты.")
                if not readonly:
                    known = {r["account_id"] for r in senders}
                    senders += [{**draft["bindings"].get(str(aid), {}), "account_id": aid,
                        "worker_id": draft["bindings"].get(str(aid), {}).get("worker_id", 0),
                        "name": "Недоступный аккаунт", "ready": False}
                        for aid in draft["senders"] if aid not in known]
                if readonly:
                    current = {r["account_id"]: r for r in senders}
                    selected = []
                    for aid in draft["senders"]:
                        saved = draft["bindings"].get(str(aid))
                        row = current.get(aid) or saved
                        if row:
                            selected.append({**row, "ready": same_sender_binding(current.get(aid), saved)
                                             if draft["auto_delay_seconds"] is not None else row["ready"]})
                    senders = selected
                page = (
                    int(parts[3])
                    if command == "senders" and len(parts) > 3
                    else int(parts[4])
                    if command == "sender"
                    else 0
                )
                if command == "sender":
                    if int(parts[3]) not in {r["account_id"] for r in senders}:
                        raise ReplyError("Аккаунт недоступен.")
                    await run_db(STORE.toggle_sender, actor, key, int(parts[3]))
                elif command in {"all", "none"}:
                    await run_db(
                        STORE.configure,
                        actor,
                        key,
                        "senders",
                        [r["account_id"] for r in senders if r["ready"]] if command == "all" else [],
                    )
                draft = await run_db(STORE.get, actor, key)
                if draft["status"] == "paused" and draft["auto_delay_seconds"] is not None:
                    for r in senders:
                        aid = r["account_id"]
                        if aid in draft["senders"]:
                            r["ready"] = same_sender_binding(r, draft["bindings"].get(str(aid)))
                page = min(max(0, page), max(0, (len(senders) - 1) // 6))
                rows = [
                    [
                        (
                            (("● " if r["ready"] else "! ") if readonly else ("✓ " if r["account_id"] in draft["senders"] else "○ "))
                            + shorten(r["name"], 22)
                            + f" · {r['account_id']}"
                            + (" !" if not r["ready"] else ""),
                            f"ara:card:{r['worker_id']}" if readonly else f"arc:sender:{key}:{r['account_id']}:{page}",
                        )
                    ]
                    for r in senders[page * 6 : (page + 1) * 6]
                ]
                if page:
                    rows += [[("← Предыдущие", f"arc:senders:{key}:{page - 1}")]]
                if (page + 1) * 6 < len(senders):
                    rows += [[("Следующие →", f"arc:senders:{key}:{page + 1}")]]
                if not readonly:
                    rows += [[
                        ("✓ Выбрать все", f"arc:all:{key}"),
                        ("○ Снять все", f"arc:none:{key}"),
                    ]]
                else:
                    await state.update_data(ar_team_context={"section": "all", "page": 0,
                        "return": f"arc:senders:{key}:{page}"})
                rows += [[("← К рассылке", f"arc:view:{key}")]]
                return await show(
                    c.message,
                    actor,
                    "◎ <b>Аккаунты рассылки</b>\n\n"
                    f"Выбрано: <b>{len(draft['senders'])}</b> · на странице: {page + 1}\n\n"
                    "На кнопке — траффер и ID рабочего аккаунта. ! — подключение или привязка требуют проверки."
                    + ("\nНедоступны: " + ", ".join(str(aid) for aid in draft["senders"]
                        if aid not in {r["account_id"] for r in senders}) if readonly and len(senders) < len(draft["senders"]) else "")
                    + ("\n\nСостав зафиксирован при запуске. Нажмите на аккаунт, чтобы проверить его."
                       + ("" if draft["mass"] else " Для изменений сначала приостановите рассылку.") if readonly
                       else "\n\nОтметьте нужные аккаунты. При изменении привязки снимите галочку и выберите аккаунт заново. "
                       "Изменения начнут действовать после продолжения."),
                    keyboard(rows),
                )
            elif command == "unknown":
                raise ReplyError(
                    "Рассылки без подтверждённого входящего за 24 часа и полного автоответа запрещены."
                )
            elif command == "filter":
                await run_db(
                    STORE.configure,
                    actor,
                    key,
                    "premium_only",
                    not draft["premium_only"],
                )
            elif command == "unlimited" and draft["mass"]:
                await run_db(STORE.configure, actor, key, "recipient_limit", 0)
            elif command in {"content", "ac", "limit", "hours"}:
                if draft["status"] not in {"draft", "paused"}:
                    raise ReplyError("Сначала приостановите рассылку.")
                aid = int(parts[3]) if command == "ac" else None
                if aid is not None and aid not in draft["senders"]:
                    raise ReplyError("Аккаунт больше не выбран в рассылке.")
                back = f"arc:ap:{key}:{aid}" if aid is not None else f"arc:view:{key}"
                await state.set_state(AdminInput.value)
                await state.update_data(ar_admin="content" if command == "ac" else command, campaign=key,
                    ar_content=[], ar_content_revision=draft["revision"], ar_content_received=0,
                    ar_content_account=aid, ar_content_back=back, ar_mass_limit=draft["mass"])
                return await show(
                    c.message,
                    actor,
                    (f"≡ <b>Пост аккаунта {aid}</b>\n\n" if aid is not None else "≡ <b>Общий пост</b>\n\n")
                    + "Пришлите текст, медиа или альбом до 10 файлов. "
                    "Форматирование, подписи и URL-кнопки сохранятся.\n\n"
                    "Затем нажмите «Сохранить пост». До сохранения прежний пост остаётся в рассылке."
                    if command in {"content", "ac"}
                    else "◷ Через сколько часов после последнего входящего отправлять пост? "
                    "Например: 1, 6, 12 или 1,5. От 1 минуты до 23 ч 55 мин. "
                    "Исходящие сообщения не продлевают окно Telegram."
                    if command == "hours"
                    else "# <b>Лимит получателей</b>\n\nПришлите число от 1 до 100 000 или выберите всех доступных."
                    if draft["mass"] else "# Отправьте лимит от 1 до 100 на всю рассылку.",
                    keyboard(
                        (
                            [[("✓ Сохранить пост", f"arc:done:{key}")]]
                            if command in {"content", "ac"}
                            else [[("✓ Все доступные", f"arc:unlimited:{key}")]]
                            if command == "limit" and draft["mass"] else []
                        )
                        + [[("← Отмена", back)]]
                    ),
                )
            elif command == "done":
                async with _EDITOR_LOCKS.setdefault(actor, asyncio.Lock()):
                    editor = await state.get_data()
                    if (await state.get_state() != AdminInput.value.state
                        or editor.get("ar_admin") != "content" or editor.get("campaign") != key):
                        raise ReplyError("Редактор поста уже закрыт. Откройте его заново.")
                    pieces = editor.get("ar_content") or []
                    build_request(pieces)
                    if pieces[0].get("group") and now().timestamp() - editor.get("ar_content_received", 0) < 1.5:
                        raise ReplyError("Альбом ещё загружается. Подождите пару секунд и нажмите снова.")
                    aid = editor.get("ar_content_account")
                    if aid is None:
                        await run_db(STORE.replace_content, actor, key, pieces, editor["ar_content_revision"])
                    else:
                        await run_db(STORE.replace_account_content, actor, key, aid, pieces, editor["ar_content_revision"])
                    await state.clear()
                if aid is not None:
                    return await campaign_account_post(c.message, actor, key, aid)
                return await campaign(c.message, actor, key)
            elif command == "preview":
                if draft["status"] not in {"draft", "paused"}:
                    raise ReplyError("Рассылка уже запущена или закрыта.")
                if (
                    draft["content"] and draft["content"][0].get("group")
                    and
                    draft["content_updated_at"]
                    and (now() - utc(draft["content_updated_at"])).total_seconds() < 1.5
                ):
                    raise ReplyError(
                        "Альбом ещё загружается. Подождите пару секунд и нажмите снова."
                    )
                if not draft["senders"]:
                    raise ReplyError("Сначала выберите рабочие аккаунты.")
                posts = draft.get("account_posts") or {}
                for aid in draft["senders"]:
                    if not (posts.get(str(aid)) or draft["content"]):
                        raise ReplyError(f"Аккаунту {aid} не задан пост. Добавьте общий либо свой пост.")
                    build_request(posts.get(str(aid)) or draft["content"])
                await state.clear()
                if draft["content"] and not any(posts.get(str(aid)) for aid in draft["senders"]):
                    await send_post(c.bot, actor, draft["content"])
                return await campaign(c.message, actor, key, True)
            elif command != "view":
                raise ReplyError("Кнопка устарела.")
            return await campaign(c.message, actor, key)
        if command == "home":
            return await history(c.message, actor, state=state)
        if command == "filters":
            scope, peer, selected = parts[2], int(parts[3]), parts[4]
            filters = [("all", "Все результаты"), ("sent", "Отправлено"), ("pending", "В очереди"),
                       ("sending", "Отправляется"), ("failed", "Ошибки"), ("unknown", "Нет подтверждения"),
                       ("skipped", "Пропущено"), ("cancelled", "Отменено")]
            options = [(('☑ ' if value == selected else '☐ ') + label,
                        f"arh:list:{scope}:{peer}:0:{value}") for value, label in filters]
            return await show(c.message, actor, "☑ <b>Какие результаты показать</b>\n\n"
                "«Нет подтверждения» означает, что Telegram не подтвердил результат. "
                "Автоматического повтора нет: пост мог быть доставлен.",
                keyboard([[option] for option in options] +
                         [[("← К истории", f"arh:list:{scope}:{peer}:0:{selected}")]]))
        if command == "search":
            await state.set_state(AdminInput.value)
            await state.update_data(ar_admin="peer_search")
            context = form_data.get("ar_history_context") or {"scope": "-", "peer": 0, "page": 0, "status": "all"}
            return await show(
                c.message,
                actor,
                "⌕ Пришлите ID, @username или t.me/username получателя. Поиск учитывает прежние username и не объединяет разные ID.",
                keyboard([[("← Отмена", f"arh:list:{context['scope']}:{context['peer']}:{context['page']}:{context['status']}")]]),
            )
        if command == "list":
            return await history(
                c.message, actor, parts[2], int(parts[3]), int(parts[4]), parts[5], state
            )
        if command == "csv":
            rows, _, total = await run_db(
                STORE.history,
                actor,
                campaign=None if parts[2] in {"-", "request"} else parts[2],
                source="request" if parts[2] == "request" else None,
                peer=int(parts[3]) or None,
                status=parts[4] if len(parts) > 4 else "all",
                export=True,
            )
            payload = await run_db(history_csv, rows)
            await c.message.answer_document(
                BufferedInputFile(payload, filename="automation_history.csv"),
                caption=f"История отправок · {total} записей. UTF-8, разделитель ;. Время UTC.",
                parse_mode=None,
            )
            return
        r = await run_db(STORE.entry, actor, parts[2])
        if command == "post":
            return await send_post(c.bot, actor, r["content"])
        if command not in {"entry", "details"}:
            raise ReplyError("Кнопка устарела.")
        contact, account = r["contact"] or {}, r["account"] or {}
        context = f"Рассылка: {esc(r['campaign_id'])}\n" if r["campaign_id"] else ""
        if r.get("request"):
            proof = r["request"]
            context += f"Канал заявки: <code>{proof['channel_id']}</code>\nЗаявка: {date(proof['request_at'])}\n"
        if r.get("image"):
            from autoresponder_requests import MODES

            context += f"Условие: {MODES[r['condition']]}\nКартинка: {date(r['image']['sent_at'])}\n"
        text = (
            f"▤ <b>Запись отправки</b>\n{STATUS.get(r['status'], r['status'])}\n\n"
            f"<b>Получатель</b>\n{esc(shorten(contact.get('name'), 80))} · {esc(contact.get('username'))}\n"
            f"ID: <code>{r['peer_id']}</code>\n\n"
            f"<b>Рабочий аккаунт</b>\n{esc(shorten(account.get('name'), 80))} · {esc(account.get('username'))}\n"
            f"ID: <code>{r['account_id']}</code>\n\n"
            f"Источник: {source_label(r['source'])}\n{context}\n"
            f"Создано: {date(r['created_at'])}\nОтправлено: {date(r['telegram_date'])}\n\n"
            f"Причина: {esc(shorten(r['error'] or '—', 280))}\n\nВремя — Израиль."
        )
        if command == "details":
            text += (f"\n\n<b>Технические сведения</b>\nUsername при отправке: {esc(r['username_at_send'])}\n"
                     f"Последний запрос: {date(r['attempted_at'], True)}\nОтвет Telegram: {date(r['finished_at'], True)}\n"
                     f"Попыток: {r['attempts']}\nID сообщений: {esc(', '.join(map(str, r['message_ids'])) or 'не сохранены')}")
        if r["status"] == "unknown":
            text += "\nРезультат неизвестен; автоматический повтор отключён."
        back = form_data.get("ar_history_context") or {
            "scope": "request" if r["source"] == "request" else r["campaign_id"] or "-",
            "peer": 0, "page": 0, "status": "all"}
        await state.update_data(ar_history_context=back)
        await show(
            c.message,
            actor,
            text,
            keyboard(
                [
                    [("▤ Показать пост", f"arh:post:{r['id']}")],
                    [("ⓘ Подробнее", f"arh:details:{r['id']}")] if command == "entry" else [("← Краткая карточка", f"arh:entry:{r['id']}")],
                    *([[("▷ Открыть рассылку", f"arc:view:{r['campaign_id']}")]] if r["campaign_id"] else []),
                    [("≡ Вся история этого ID", f"arh:list:-:{r['peer_id']}:0:all")],
                    [
                        (
                            "← История",
                            f"arh:list:{back['scope']}:{back['peer']}:{back['page']}:{back['status']}",
                        )
                    ],
                ]
            ),
        )
    except (ReplyError, ValueError, IndexError, KeyError, TypeError) as exc:
        await show(
            c.message,
            actor,
            "! " + esc(str(exc)),
            keyboard(
                (
                    [[("✓ Сохранить пост", f"arc:done:{parts[2]}")],
                     [("← Отмена", form_data.get("ar_content_back") or f"arc:view:{parts[2]}")]]
                    if namespace == "arc" and command == "done" and len(parts) > 2
                    else [[("← К рассылке", f"arc:view:{campaign_key}")]] if campaign_key
                    else []
                )
                + [[("← Управление", "ara:home")]]
            ),
        )
    except SQLAlchemyError:
        LOG.exception("[autoresponder] Owner settings unavailable")
        await c.message.answer("Настройки временно недоступны. Попробуйте ещё раз.",
            reply_markup=keyboard([[("↻ Повторить", c.data)]]), parse_mode=None)
    except (TelegramAPIError, OSError, asyncio.TimeoutError):
        await show(
            c.message,
            actor,
            "! Telegram не подтвердил действие. Обновите раздел, чтобы проверить результат.",
            keyboard([[("← Управление", "ara:home")]]),
        )


def discard(actor, key, revision=None):
    if revision is None:
        revision = STORE.get(actor, key)["revision"]
    STORE.delete(actor, key, revision, draft_only=True)


@router.message(StateFilter(AdminInput.value))
async def input_value(message: Message, state: FSMContext):
    if message.chat.type != "private" or not message.from_user:
        return
    actor = message.from_user.id
    params = {}
    try:
        await authorize(actor)
        params = await state.get_data()
        kind = params.get("ar_admin")
        raw = (message.text or "").strip()
        if raw == "/cancel":
            await state.clear()
            if params.get("campaign"):
                if params.get("ar_content_account") is not None:
                    return await campaign_account_post(message, actor, params["campaign"], params["ar_content_account"])
                return await campaign(message, actor, params["campaign"])
            return await home(message, actor)
        if kind == "content":
            piece = make_piece(message)
            async with _EDITOR_LOCKS.setdefault(actor, asyncio.Lock()):
                params = await state.get_data()
                if params.get("ar_admin") != "content" or not params.get("campaign"):
                    raise ReplyError("Редактор уже закрыт. Откройте его заново.")
                pieces = params.get("ar_content") or []
                if not piece.get("group") or pieces and pieces[0].get("group") != piece["group"]:
                    pieces = []
                if not any(p["message_id"] == piece["message_id"] for p in pieces):
                    pieces = sorted([*pieces, piece], key=lambda p: p["message_id"])
                build_request(pieces)
                await state.update_data(ar_content=pieces, ar_content_received=now().timestamp())
            if not message.media_group_id or len(pieces) == 1:
                await message.answer(
                    "◷ Получаю альбом. После загрузки всех файлов нажмите «Сохранить пост»."
                    if message.media_group_id else "✓ Пост подготовлен. Сохраните его или пришлите другое сообщение.",
                    parse_mode=None,
                    reply_markup=keyboard([[("✓ Сохранить пост", f"arc:done:{params['campaign']}")],
                                           [("← Отмена", params.get("ar_content_back") or f"arc:view:{params['campaign']}")]]),
                )
            return
        if kind == "limit":
            maximum = MASS_LIMIT_MAX if params.get("ar_mass_limit") else 100
            if (
                not raw.isascii()
                or not raw.isdecimal()
                or len(raw) > len(str(maximum))
                or not 1 <= int(raw) <= maximum
            ):
                raise ReplyError(f"Лимит — целое число от 1 до {number(maximum)}.")
            await run_db(
                STORE.configure, actor, params["campaign"], "recipient_limit", int(raw)
            )
            await state.clear()
            return await campaign(message, actor, params["campaign"])
        if kind == "hours":
            await run_db(
                STORE.configure,
                actor,
                params["campaign"],
                "auto_delay_seconds",
                parse_auto_hours(raw),
            )
            await state.clear()
            return await campaign(message, actor, params["campaign"])
        if not raw or len(raw) > 160:
            raise ReplyError("Отправьте ID, username или имя до 160 знаков.")
        await state.clear()
        if kind == "user_search":
            await state.update_data(ar_search=raw)
            return await users(message, actor, "all", 0, raw, state)
        if kind == "account_search":
            return await account_results(message, actor, raw, 0, state)
        if kind == "peer_search":
            context = params.get("ar_history_context") or {"scope": "-", "page": 0, "peer": 0, "status": "all"}
            scope, status = context["scope"], context["status"]
            await state.update_data(ar_history_context=context)
            matches = await run_db(STORE.find_peer, actor, raw)
            if len(matches) == 1:
                return await history(message, actor, scope=scope, peer=matches[0], status=status, state=state)
            await show(
                message,
                actor,
                "⌕ Этот username наблюдался у нескольких ID. Выберите человека."
                if matches
                else "По этому username записей нет. Попробуйте Telegram ID.",
                keyboard(
                    [[(str(peer), f"arh:list:{scope}:{peer}:0:{status}")] for peer in matches[:30]]
                    + [[("⌕ Искать снова", "arh:search")],
                       [("← К истории", f"arh:list:{scope}:{context['peer']}:{context['page']}:{status}")]]
                ),
            )
            return
        raise ReplyError("Форма устарела. Откройте раздел заново.")
    except (ReplyError, ValueError) as exc:
        await message.answer(
            "! " + str(exc),
            parse_mode=None,
            reply_markup=keyboard([[("← Вернуться", params.get("ar_content_back") or f"arc:view:{params['campaign']}")]]
                if params.get("campaign") else [[("← Управление", "ara:home")]]),
        )
    except SQLAlchemyError:
        LOG.exception("[autoresponder] Owner input unavailable")
        await message.answer("Настройки временно недоступны. Попробуйте ещё раз.", parse_mode=None)
    except (TelegramAPIError, OSError, asyncio.TimeoutError):
        LOG.exception("[autoresponder] Owner input response failed")
        await message.answer("Не удалось показать результат. Обновите раздел, чтобы проверить сохранённые настройки.",
            reply_markup=keyboard([[("← Управление", "ara:home")]]), parse_mode=None)
