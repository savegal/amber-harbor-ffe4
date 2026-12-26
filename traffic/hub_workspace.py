"""Worker-facing overview of the tools already connected to Proxima Hub."""

from html import escape

from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup

from autoresponder_models import ReplyProfile
from autoresponder_presentation import responder_state
from autoresponder_service import Repository, ReplyError, _access_denied, traffer_autoresponder_feature_enabled_tx
from sqlalchemy import select
from db import Offer, TransitionChannel, session
from funnel_hub_ui import profile_status
from funnel_models import worker_funnels
from funnel_service import route
from offer_tool_links import known_offer_link, live_bot, valid_link
from recruitment_presentation import compact_table
from rich_ui import RichPanel
from transition_runtime import (
    OFFER_SELECTION_REQUIRED, automation_enabled_tx, transition_choice_tx, transition_offer,
)
from utils import fmt_count, fmt_price, price_from_cents


def tool_statuses(worker):
    """Read only the worker's own tool connections."""
    with session() as s:
        reply_allowed = traffer_autoresponder_feature_enabled_tx(s, worker.tg_id)
        denied = reply_allowed and _access_denied(s, worker.id)
        reply_configured = reply_allowed and not denied and s.get(ReplyProfile, worker.id) is not None
        funnel_status = profile_status(s, worker.id)
        connected = [item for item in worker_funnels(s, worker.id) if item.bot_id]
        group_state = None
        if funnel_status and len(connected) > 1:
            allocations = {}
            ready = sum(1 for item in connected
                        if not item.paused and (bot := live_bot(s, item)) and bot.status == "online"
                        and route(s, item, allocations=allocations)[1])
            funnel_status = f"работают · {ready} из {len(connected)}"
            group_state = "ready" if ready == len(connected) else "warning"
        elif funnel_status == "на связи" and connected:
            offer, link = route(s, connected[0])
            funnel_status = "работает" if link else "ждёт ссылку" if offer else "ждёт оффер"
        channels = list(s.scalars(select(TransitionChannel).where(TransitionChannel.worker_id == worker.id)))
        channel = channels[0] if channels else None
        if not automation_enabled_tx(s):
            transition = ("neutral", "автозамена недоступна", "")
        elif not channel:
            transition = ("neutral", "не подключён", "transition:menu")
        elif len(channels) > 1:
            ready = 0
            for item in channels:
                if item.binding_pending or item.status != "active" or not item.auto_replace_enabled or item.status_reason:
                    continue
                target = transition_offer(s, item)
                _, link, _ = known_offer_link(s, worker.id, item.current_source_url)
                ready += int(valid_link(link, worker.id, target))
            transition = ("ready" if ready == len(channels) else "warning",
                          f"работают · {ready} из {len(channels)}", "transition:menu")
        elif channel.binding_pending or channel.status != "active":
            transition = ("warning", "проверьте привязку и доступ", "transition:menu")
        elif not channel.auto_replace_enabled:
            transition = ("neutral", "автозамена на паузе", "transition:menu")
        elif transition_choice_tx(s, worker.id):
            transition = ("warning", "выберите новый оффер", f"ts:list:{channel.id}:{channel.version}:0")
        else:
            target = transition_offer(s, channel)
            _, current, offer_id = known_offer_link(s, worker.id, channel.current_source_url)
            reason = channel.status_reason if channel.status_reason != OFFER_SELECTION_REQUIRED else ""
            if not target or reason or not valid_link(current, worker.id, s.get(Offer, offer_id) if offer_id else None):
                transition = ("warning", reason or ("ждёт обновления ссылки" if target else "ждёт оффер"), "transition:menu")
            else:
                transition = ("ready", "работает", "transition:menu")

    if not reply_allowed or denied:
        reply = ("neutral", "доступ закрыт", "")
    elif not reply_configured:
        reply = ("neutral", "не подключён", "ar:home")
    else:
        try:
            profile = Repository().snapshot(worker.tg_id, stats=False)
            state, reason = responder_state(profile)
            if state == "attention":
                reply = ("error", "проверьте текст и ссылку" if profile.get("reply_links_invalid") else reason, "ar:home")
            elif state == "running":
                reply = ("ready", "работает", "ar:home")
            else:
                reply = ("neutral", "на паузе" if state == "paused" else "нужна настройка", "ar:home")
        except ReplyError:
            reply = ("neutral", "доступ закрыт", "")
    funnel_state = {"работает": "ready", "токен недействителен": "error", "занят другим сервисом": "error",
                    "временный сбой связи": "warning", "ждёт ссылку": "warning", "ждёт оффер": "warning"}
    return [
        ("Автоответчик", *reply),
        ("Бот-воронка", group_state or funnel_state.get(funnel_status, "neutral"), funnel_status or "доступ закрыт",
         "fb:home" if funnel_status else ""),
        ("Переходник", *transition),
    ]


def workspace_panel(tools, summary, today, *, has_soft, owner_view=False):
    """Sort attention items first and keep the same order in their buttons."""
    tools = list(tools)
    if has_soft and summary and summary.get("is_active"):
        proxy = summary.get("workspace_proxy") or {}
        tools.append(("Прокси", proxy.get("state", "warning"), proxy.get("text", "сводка недоступна"), "hub:soft:proxies"))
        total = summary.get("account_count")
        ready = summary.get("available_accounts")
        if not total:
            accounts = ("warning", "пул пуст", "hub:soft:account_list") if total == 0 else (
                "warning", "сводка недоступна", "hub:soft:account_list")
        elif ready is None:
            accounts = ("warning", f"{fmt_count(total)} в пуле · статус уточняется", "hub:soft:account_list")
        else:
            accounts = ("ready" if ready == total else "warning", f"{fmt_count(ready)} из {fmt_count(total)} активны",
                        "hub:soft:account_list")
        tools.append(("Аккаунты", *accounts))
    elif has_soft:
        tools.append(("Кабинет TikTok", "warning", "сводка недоступна" if not summary else "подписка не активна",
                      "hub:soft" if not summary or summary.get("is_blocked") else "hub:soft:subscription"))

    severity = {"error": 0, "warning": 1, "ready": 2, "neutral": 3}
    icon = {"error": "🔴", "warning": "🟡", "ready": "🟢", "neutral": "⚪"}
    tools.sort(key=lambda row: severity.get(row[1], 3))
    state_rows = [(name, f"{icon.get(level, '⚪')} {status}") for name, level, status, _ in tools]
    approx = "≈ " if today and today.get("period_exact") is False else ""
    results = [
        ("Заявки", approx + fmt_count(today.get("lead_count", 0)) if today is not None else "Уточняется"),
        ("Заработок", approx + fmt_price(price_from_cents(today.get("total_earned_cents", 0))) + " ₽"
         if today is not None else "Уточняется"),
    ]
    if has_soft:
        running = summary.get("running_orders") if summary else None
        results.append(("Активные заказы · сейчас", fmt_count(running) if running is not None else "Уточняется"))
        if summary and summary.get("paused_orders"):
            results.append(("Заказы на паузе", fmt_count(summary["paused_orders"])))
    title = "◈ Мой рабочий кабинет"
    rich = f"<h2>{title}</h2>" + compact_table(("Раздел", "Состояние"), state_rows)
    rich += "<h3>Сегодня · время Киева</h3>" + compact_table(("Показатель", "Значение"), results)
    plain = f"<b>{title}</b>\n\n" + "\n".join(f"{escape(name)} · {escape(value)}" for name, value in state_rows)
    plain += "\n\n<b>Сегодня · время Киева</b>\n" + "\n".join(f"{escape(name)} · <b>{escape(value)}</b>" for name, value in results)
    if owner_view and today is not None:
        note = "Начисления по цене заказчика."
        rich += f"<footer>{note}</footer>"
        plain += f"\n\n{note}"
    buttons = [[InlineKeyboardButton(text=f"{icon.get(level, '⚪')} {name}", callback_data=target,
                                    style="primary" if level in {"error", "warning"} else None)]
               for name, level, _, target in tools if target]
    buttons.append([InlineKeyboardButton(text="↻ Обновить", callback_data="hub:workspace"),
                    InlineKeyboardButton(text="⌂ Главная", callback_data="hub:main")])
    return RichPanel(plain, rich), InlineKeyboardMarkup(inline_keyboard=buttons)
