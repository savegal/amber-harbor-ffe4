"""Manage a single connected funnel from the Hub's worker and owner screens."""

import asyncio
from contextlib import suppress
from html import escape

from aiogram import F
from aiogram.exceptions import TelegramAPIError, TelegramNotFound, TelegramUnauthorizedError
from aiogram.filters import StateFilter
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError

from config import CFG
from db import Offer, Setting, Worker, WorkerOfferLink, session
from funnel_models import Funnel, FunnelBot
from funnel_service import cancel_reminders, offer_breakdown, open_offers, report, report_days, report_offers, route, save_identity
from notifier_control import TOKEN_RE, encrypt_token
from offer_tool_links import (
    FUNNEL, GLOBAL_KEY, REPLY, TRANSITION, active_links, active_slots, assignment,
    globally_enabled, link_permissions, live_bot, valid_link, worker_enabled,
)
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
    if not globally_enabled(s):
        return None
    funnel = s.get(Funnel, worker_id) if worker_id is not None else None
    if funnel and not funnel.enabled:
        return None
    return _status(funnel, live_bot(s, funnel))


def funnel_stats_panel(metrics):
    title = "▤ Статистика воронки"
    periods = ("Сегодня", "7 дней", "Всё время")
    activity = [(label, *map(fmt_count, metrics[label])) for label in (
        "Запустили", "Продолжили", "Завершили этапы", "Получили напоминание",
    )]
    results = [("Заявки", *map(fmt_count, metrics["Заявки по показанной ссылке"]))]
    results.extend((label, *map(fmt_count, values)) for label, values in metrics.items()
                   if label.startswith("Подписчики") and any(values))
    period_note = "Периоды считаются по времени Киева."
    note = "Учитываем заявки, поданные по той же ссылке после её показа в воронке."
    fallback = [f"<b>{title}</b>", f"{' / '.join(periods)} · время Киева"]
    rich = [f"<h2>{title}</h2>", f"<p>{period_note}</p>"]
    for heading, rows in (("Действия в воронке", activity), ("Результаты по показанным ссылкам", results)):
        fallback.extend(("", f"<b>{heading}</b>", *(
            f"{label} · <b>{' / '.join(values)}</b>" for label, *values in rows
        )))
        rich.extend((f"<h3>{heading}</h3>", compact_table(("Показатель", *periods), rows)))
    fallback.extend(("", note))
    rich.append(f"<footer>{note}</footer>")
    return RichPanel("\n".join(fallback), "".join(rich))


def worker_card(tg_id, action):
    with session() as s:
        worker = s.scalar(select(Worker).where(Worker.tg_id == tg_id))
        if not worker_enabled(worker):
            return worker, "Доступ к воронке закрыт.", buttons((("‹ Офферы и доход", "hub:traffic"),))
        funnel = s.get(Funnel, worker.id)
        identity = live_bot(s, funnel)
        back = (("‹ Офферы и доход", "hub:traffic"),)
        card_back = (("‹ К воронке", "fb:home"),)
        title = "<b>◈ Бот-воронка</b>"
        if not globally_enabled(s) or funnel and not funnel.enabled:
            return worker, title + "\n\nРаздел сейчас отключён владельцем.", buttons(back)
        if action == "warning" or not identity and action != "token":
            text = title + "\n\n" + WARNING
            if identity:
                text += "\n\nСохраним настройки и историю. Если у нового бота другой @username, обновите входящие ссылки на него."
            return worker, text, buttons((("✓ Понятно, ввести токен", "fb:token", "primary"),), card_back if identity else back)
        if action == "token":
            return worker, title + "\n\nОтправьте токен одним сообщением в этот личный чат.", buttons(
                (("× Отменить", "fb:home"),),
            )
        if action == "unlink":
            return worker, title + "\n\nОтвязать бота? Тексты, этапы и статистика сохранятся.", buttons(
                (("Отвязать", f"fb:detach:{funnel.generation}", "danger"),), card_back,
            )
        if action == "stats":
            return worker, funnel_stats_panel(report(s, worker.id)), buttons(
                (("По дням", "fb:days:7"), ("По офферам", "fb:breakdown:0")),
                (("₽ Выплаты и начисления", "my_stats"),), card_back)
        if action.startswith("days:"):
            length = int(action.split(":")[1])
            rows = ["<b>▤ По дням · время Киева</b>", "", "Дата · запуски / заявки", ""]
            rows += [f"{day:%d.%m} · {starts} / {requests}" for day, starts, requests in report_days(s, worker.id, length)]
            return worker, "\n".join(rows), buttons(
                (("7 дней", "fb:days:7"), ("30 дней", "fb:days:30")), (("‹ Статистика", "fb:stats"),))
        if action.startswith("breakdown:"):
            page = int(action.split(":")[1])
            offers = report_offers(s, worker.id, page)
            rows = [((offer.title[:36] + (" · подписчики" if offer.billing_basis == "subscriber" else " · заявки"),
                       f"fb:breakoffer:{offer.id}:{page}:0"),) for offer in offers[:8]]
            paging = tuple((label, f"fb:breakdown:{index}") for label, index in
                           (("‹ Ранее", page - 1), ("Далее ›", page + 1))
                           if (0 <= index < page) or (index > page and len(offers) > 8))
            title = "<b>▤ Результаты по офферам</b>"
            if not offers:
                title += "\n\nПоказы ссылок в воронке пока не зарегистрированы."
            return worker, title, buttons(*rows, paging, (("‹ Статистика", "fb:stats"),))
        if action.startswith("breakoffer:"):
            from app import _worker_offer_rate_cents

            _, offer_id, back_page, page = action.split(":")
            offer = next(iter(report_offers(s, worker.id, offer_id=int(offer_id))), None)
            back_to = (("‹ К офферам", f"fb:breakdown:{back_page}"),)
            if not offer:
                return worker, "Оффер больше недоступен.", buttons(back_to)
            rows = offer_breakdown(s, worker.id, offer)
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
            return worker, RichPanel(fallback, rich), buttons(paging, back_to)
        if action.startswith("offers"):
            page = int(action.partition(":")[2] or 0)
            offers = sorted(open_offers(s), key=lambda o: (o.billing_basis == "subscriber", o.id))
            page = min(page, max((len(offers) - 1) // 8, 0))
            rows = [((offer.title[:48], f"fb:links:{offer.id}"),) for offer in offers[page * 8:page * 8 + 8]]
            if page or len(offers) > (page + 1) * 8:
                rows.append(tuple((label, f"fb:offers:{index}") for label, index in
                                  (("‹ Ранее", page - 1), ("Далее ›", page + 1))
                                  if 0 <= index <= (len(offers) - 1) // 8))
            return worker, "<b>Выберите оффер</b>" + ("\n\nСейчас открытых офферов нет." if not rows else ""), buttons(*rows, card_back)
        if action.startswith("links:"):
            _, _, trail = action.partition(":")
            offer_id, _, raw_page = trail.partition(":")
            offer = s.get(Offer, int(offer_id))
            if not offer or not offer.is_open:
                return worker, "<b>Оффер закрыт</b>", buttons((("Выбрать другой оффер", "fb:offers"),), card_back)
            links = [row for row in active_links(s, worker.id, offer) if valid_link(row, worker.id, offer)]
            limit, _ = link_permissions(s, worker.id, offer.id)
            maximum = max((len(links) - 1) // 8, 0)
            page = min(int(raw_page or 0), maximum)
            text = f"<b>{escape(offer.title)} · выбор ссылки</b>"
            shown = links[:1] if limit == 1 else links[page * 8:page * 8 + 8]
            rows = [((row.link_name[:48], f"fb:use:{row.id}", "primary"),) for row in shown]
            if not links:
                text += "\n\nПолучите личную ссылку в карточке оффера."
                rows.append((("→ Мои ссылки", f"offer_links:{offer.id}"),))
            if limit > 1 and maximum:
                rows.append(tuple((label, f"fb:links:{offer.id}:{index}") for label, index in
                                  (("‹ Ранее", page - 1), ("Далее ›", page + 1)) if 0 <= index <= maximum))
            return worker, text, buttons(*rows, (("‹ К офферам", "fb:offers"),), card_back)
        offer, link = route(s, funnel)
        text = f"{title} · <b>@{escape(identity.username)}</b>\n\nСтатус · {_status(funnel, identity)}"
        if offer and link:
            model = "подписчики" if offer.billing_basis == "subscriber" else "заявки"
            text += f"\nОффер · <b>{escape(offer.title)}</b> · {model}\nСсылка · {escape(link.invite_link)}"
            if funnel.auto:
                slots, _ = active_slots(s, worker.id)
                distributed, _, _, _ = assignment(s, worker.id, offer, slots)
                if distributed:
                    labels = {FUNNEL: "Бот", REPLY: "Автоответчик", TRANSITION: "Переходник"}
                    pending = [labels[slot] for slot, row in distributed.items()
                               if (slot == REPLY and slots[slot][1].button_url != row.invite_link)
                               or (slot == TRANSITION and slots[slot].current_link_id != row.id)]
                    if pending:
                        text += "\n\nОбновление ссылок ещё не подтверждено · " + ", ".join(pending)
        else:
            text += "\nОффер · " + ("ожидаем автоматическую ссылку" if offer else "ожидает выбора открытого оффера")
        text += f"\nАвтозамена · {'включена' if funnel.auto else 'выключена'}"
        buttons_rows = [
            (("⚙ Открыть настройки в своём боте", f"https://t.me/{identity.username}?start=admin"),),
            (("→ Выбрать оффер / ссылку", "fb:offers"),),
            ((f"Автозамена · {'Вкл' if funnel.auto else 'Выкл'}", f"fb:auto:{int(not funnel.auto)}"),
             ("▶ Возобновить" if funnel.paused else "‖ Пауза", f"fb:pause:{int(not funnel.paused)}")),
            (("▤ Статистика", "fb:stats"), ("↻ Заменить токен", "fb:warning")),
            (("Отвязать", "fb:unlink"), ("↻ Обновить", "fb:home")),
        ]
        if identity.status == "invalid":
            buttons_rows = [(("↻ Заменить токен", "fb:warning", "primary"),),
                            *[row for row in buttons_rows[1:] if row[0][1] != "fb:stats"],
                            (("▤ Статистика", "fb:stats"),)]
        return worker, text, buttons(*buttons_rows, back)


def mutate_worker(tg_id, action):
    with session() as s, s.begin():
        worker = s.scalar(select(Worker).where(Worker.tg_id == tg_id).with_for_update())
        if not worker_enabled(worker):
            return False
        funnel = s.get(Funnel, worker.id, with_for_update=True)
        if not funnel or not funnel.bot_id or not funnel.enabled or not globally_enabled(s):
            return False
        kind, _, value = action.partition(":")
        if kind == "pause":
            funnel.paused = value == "1"
        elif kind == "auto":
            if value == "0" and funnel.auto:
                _, link = route(s, funnel)
                funnel.manual_link_id = link.id if link else None
            funnel.auto = value == "1"
            funnel.restored_link_id = None
        elif kind == "use":
            link = s.get(WorkerOfferLink, int(value))
            offer = s.get(Offer, link.offer_id) if link else None
            if not valid_link(link, worker.id, offer):
                return False
            funnel.manual_link_id = link.id
            if funnel.auto:
                funnel.auto_link_id = link.id
            funnel.restored_link_id = None
        elif kind == "detach":
            if funnel.generation != int(value):
                return False
            _detach(s, funnel)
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
        if group in {"worker", "unlink"}:
            worker = s.get(Worker, int(value))
            if not worker:
                return "Траффер не найден.", buttons((("‹ Реестр ботов", "afb:home"),))
            funnel = s.get(Funnel, worker.id)
            identity = live_bot(s, funnel)
            enabled = not funnel or funnel.enabled
            title = f"<b>◈ Бот-воронка · {escape(worker.display_name or worker.username or str(worker.tg_id))}</b>"
            if group == "unlink" and identity:
                return title + f"\n\nОтвязать @{escape(identity.username)}? Шаблон и статистика сохранятся.", buttons(
                    (("Отвязать бота", f"afb:detach:{worker.id}:{funnel.generation}", "danger"),),
                    (("‹ К карточке", f"afb:worker:{worker.id}"),),
                )
            text = f"{title}\n\nДоступ · {'разрешён' if enabled else 'запрещён'}\nСтатус · {_status(funnel, identity)}"
            if not globally_enabled(s):
                text += "\nДоступ команде · закрыт"
            if identity:
                metrics = report(s, worker.id)
                text += f"\nБот · @{escape(identity.username)}\nЗапуски · {metrics['Запустили'][-1]}"
                text += f"\nЗаявки по показанной ссылке · {metrics['Заявки по показанной ссылке'][-1]}"
            return text, buttons(
                ((("⊘ Закрыть доступ" if enabled else "✓ Разрешить доступ"), f"afb:access:{worker.id}:{int(not enabled)}"),),
                (("Отвязать бота", f"afb:unlink:{worker.id}"),) if identity else (),
                (("‹ Доступы и лимиты", f"adm_wr:{worker.id}"), ("Реестр ботов", "afb:home")),
            )
        page = int(value or 0)
        enabled = globally_enabled(s)
        total = s.scalar(select(func.count()).select_from(Funnel).where(Funnel.bot_id.is_not(None)))
        page = min(page, max((total - 1) // 8, 0))
        entries = s.execute(select(Funnel, FunnelBot).join(FunnelBot, Funnel.bot_id == FunnelBot.bot_id)
                            .order_by(Funnel.worker_id).limit(8).offset(page * 8))
        rows = [((f"@{identity.username} · {_status(funnel, identity)}", f"afb:worker:{funnel.worker_id}"),)
                for funnel, identity in entries]
        if total > 8:
            rows.append(tuple((label, f"afb:home:{index}") for label, index in
                              (("‹ Ранее", page - 1), ("Далее ›", page + 1))
                              if 0 <= index <= (total - 1) // 8))
        return f"<b>◈ Боты-воронки</b>\n\nПодключено · {total}\nДоступ команде · {'открыт' if enabled else 'закрыт'}", buttons(
            *rows, ((f"{'Выключить' if enabled else 'Включить'} для команды", f"afb:global:{int(not enabled)}"),),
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
                for bot_id in s.scalars(select(Funnel.bot_id).where(Funnel.bot_id.is_not(None))):
                    cancel_reminders(s, bot_id)
            return "home"
        worker_id = int(parts[1])
        worker = s.get(Worker, worker_id, with_for_update=True)
        if not worker:
            return "home"
        funnel = s.get(Funnel, worker_id, with_for_update=True)
        if not funnel:
            funnel = Funnel(worker_id=worker_id)
            s.add(funnel)
        if parts[0] == "detach":
            if funnel.generation == int(parts[2]):
                _detach(s, funnel)
            return f"worker:{worker_id}"
        funnel.enabled = parts[2] == "1"
        if not funnel.enabled:
            cancel_reminders(s, funnel.bot_id)
        return f"worker:{worker_id}"


async def open_card(event, action="home"):
    worker, text, markup = await asyncio.to_thread(worker_card, event.from_user.id, action)
    if not worker:
        return
    if hasattr(event, "data"):
        await edit_panel(event.bot, worker, text, markup, parse_mode="HTML", message=event.message)
    else:
        await event.answer(text, reply_markup=markup, parse_mode="HTML")


def register(dp, is_owner):
    @dp.callback_query(F.data.regexp(r"^fb:(?:home|notice|stats|days:(?:7|30)|breakdown:\d{1,3}|breakoffer:\d{1,18}:\d{1,3}:\d{1,3}|warning|token|unlink|detach:\d+|offers(?::\d{1,3})?|links:\d+(?::\d{1,3})?|use:\d+|auto:[01]|pause:[01])$"))
    async def worker_callback(c, state):
        if not c.message or c.message.chat.type != "private":
            return await c.answer("Откройте личный чат с ботом.", show_alert=True)
        action = c.data.removeprefix("fb:")
        if await state.get_state() == FunnelToken.waiting.state:
            await state.clear()
        if action == "notice":
            action = "warning"
        if action == "token":
            def get_generation():
                with session() as s:
                    worker = s.scalar(select(Worker).where(Worker.tg_id == c.from_user.id))
                    funnel = s.get(Funnel, worker.id) if worker else None
                    if not worker_enabled(worker) or not globally_enabled(s) or funnel and not funnel.enabled:
                        return None
                    return funnel.generation if funnel else 0

            generation = await asyncio.to_thread(get_generation)
            if generation is not None:
                await state.set_state(FunnelToken.waiting)
                await state.set_data({"funnel_generation": generation})
        if action.startswith(("detach:", "use:", "auto:", "pause:")):
            if not await asyncio.to_thread(mutate_worker, c.from_user.id, action):
                return await c.answer("Настройки изменились. Откройте карточку заново.", show_alert=True)
            action = "home"
        await c.answer()
        await open_card(c, action)

    @dp.message(StateFilter(FunnelToken.waiting), F.chat.type == "private")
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
        try:
            async with create_telegram_bot(token).context() as candidate:
                me = await candidate.get_me(request_timeout=10)
                webhook = await candidate.get_webhook_info(request_timeout=10)
            if not me.username or webhook.url:
                return await message.answer("У бота включён webhook другого сервиса. Отключите его там перед подключением.")
            error = await asyncio.to_thread(
                save_identity, message.from_user.id, me.id, me.username, encrypt_token(token, CFG.BOT_TOKEN),
                int(data["funnel_generation"]),
            )
        except (TelegramUnauthorizedError, TelegramNotFound):
            return await message.answer("Telegram отклонил токен. Получите действующий токен в @BotFather.")
        except IntegrityError:
            return await message.answer("Этот бот уже подключён или карточка изменилась. Откройте её заново.")
        except (TelegramAPIError, TimeoutError, ValueError):
            return await message.answer("Сейчас не удалось проверить токен. Попробуйте ещё раз.")
        if error:
            return await message.answer(error)
        await state.clear()
        await open_card(message)

    @dp.callback_query(F.data.regexp(r"^afb:(?:home(?::\d{1,4})?|worker:\d+|unlink:\d+|detach:\d+:\d+|access:\d+:[01]|global:[01])$"))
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
