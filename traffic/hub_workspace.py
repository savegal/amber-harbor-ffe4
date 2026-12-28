"""Traffic-only status dashboard and alerts for failures missing a dedicated notice."""

from dataclasses import dataclass
from html import escape
import json
import logging

from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup
from sqlalchemy import String, cast, or_, select

from autoresponder_models import ReplyProfile
from autoresponder_presentation import autolink_label, clip, responder_state
from autoresponder_service import _access_denied, profile_status_tx, traffer_autoresponder_feature_enabled_tx
from db import (
    Offer, Setting, TransitionChannel, TransitionJob, Worker, WorkerNotification, WorkerOfferLink,
    begin_sqlite_immediate, session,
)
from funnel_models import ExtraFunnel, Funnel, FunnelBot, worker_funnels
from funnel_service import route, runner_status_tx
from offer_tool_links import channel_routes, globally_enabled, valid_link, worker_enabled
from rich_ui import RichPanel, button_rows
from texts import BTN_TRAFFIC_STATUS
from transition_runtime import (
    OFFER_REPLACEMENT_QUEUED, OFFER_SELECTION_REQUIRED, automation_enabled_tx, transition_job_key,
)
from utils import fmt_count, fmt_dt_short


STATUS_ROUTE = "hub:workspace"
ALERT_CATEGORY = "traffic_tools_status"
_TOOL_KINDS = {"transition": "Переходник", "reply": "Автоответчик", "funnel": "Воронка"}
_ATTENTION = {"error", "warning"}
_ICONS = {"error": "🔴", "warning": "🟡", "wait": "◌", "ready": "🟢", "paused": "Ⅱ", "empty": "○"}
_PRIORITY = {level: index for index, level in enumerate(_ICONS)}
_PAGE_SIZE = 3
_ALERT_KEY_PREFIX = "traffic_panel_alert:"


@dataclass(frozen=True)
class ToolStatus:
    kind: str
    name: str
    level: str
    status: str
    target: str = ""
    offer: str = ""
    automation: str = ""
    hint: str = ""
    incident: str = ""

    @property
    def alert_key(self):
        if self.incident == "runner":
            return "funnel:runner"
        return f"{self.target}:{self.incident}" if self.incident else ""


def _clip(value, length=100):
    return clip(" ".join(str(value or "").split()), length)


def _offer_label(offer):
    return _clip(offer.title) + ("" if offer.is_open else " · закрыт") if offer else ""


def _transition_status(worker_id, channel, routing, offers, *, enabled, open_count, job_status):
    target, pin, (known, current, current_id) = routing
    installed = offers.get(current_id) if known else None
    valid = valid_link(current, worker_id, installed)
    name = channel.channel_title or (f"@{channel.channel_username}" if channel.channel_username else f"Канал {channel.channel_id}")
    action = f"transition:menu:id:{channel.id}"
    label = _offer_label(installed) or ("Ссылка вне офферов" if channel.current_source_url and not known else "")
    if target and (installed is None or installed.id != target.id):
        label = f"{label} → {_clip(target.title, 75)}" if label else f"К установке · {_clip(target.title, 75)}"
    def row(level, status, hint="", incident=""):
        return ToolStatus("transition", _clip(name), level, status, action, label, hint=hint, incident=incident)

    if channel.binding_pending:
        if channel.status == "awaiting_link":
            return row("warning", "Нужна личная ссылка", "Добавь её в привязанную публикацию.")
        return row("wait", "Привязка не завершена", "Открой карточку, чтобы завершить привязку публикации.")
    if not enabled:
        return row("paused", "Автозамена отключена владельцем")
    if channel.disabled_reason == "worker_disabled":
        return row("paused", "Автозамена на паузе", "Включи её в карточке переходника.")
    problems = {
        "no_rights": ("Нет прав на изменение", "Разреши боту редактировать сообщения в канале."),
        "missing": ("Публикация недоступна", "Выбери другую публикацию в этом канале."),
        "foreign_link": ("Чужая ссылка в публикации", "Вставь свою личную ссылку."),
        "ambiguous": ("Несколько разных ссылок", "Оставь в публикации одну личную ссылку для замены."),
        "needs_link": ("Личная ссылка не найдена", "Вставь свою действующую ссылку в публикацию."),
        "content_error": ("Telegram не сохранил публикацию", "Проверь формат или замени публикацию."),
        "error": ("Автозамена остановилась", "Открой карточку и проверь права бота."),
    }
    if channel.status in problems:
        status, hint = problems[channel.status]
        return row("error", status, hint, channel.status)
    if channel.status != "active":
        return row("warning", "Нужна проверка привязки", "Открой карточку переходника.")
    if not channel.auto_replace_enabled:
        return row("paused", "Автозамена на паузе", "Включи её в карточке переходника.")
    if target and (not valid or target.id != installed.id or (pin and current.id != pin)):
        if job_status in {"pending", "processing", "retry"}:
            return row("wait", "Замена ссылки в очереди")
        if job_status == "failed":
            return row("error", "Замена ссылки не удалась", "Открой переходник и проверь ссылку и права.", "job_failed")
        return row("warning", "Новая ссылка ещё не установлена", "Проверь выбранный оффер в карточке.", "no_job")
    if channel.status_reason and channel.status_reason not in {OFFER_SELECTION_REQUIRED, OFFER_REPLACEMENT_QUEUED}:
        return row("warning", "Проверь автозамену", "В карточке переходника указана причина.", "reason")
    if valid and target:
        hint = f"Права проверены · {fmt_dt_short(channel.last_checked_at)}" if channel.last_checked_at else ""
        return row("ready", "Автозамена готова", hint)
    if not open_count:
        return row("wait", "Нет открытых офферов")
    if known and open_count > 1:
        return row("warning", "Выбери оффер", "Назначь оффер и ссылку в карточке.",
                   "" if channel.status_reason == OFFER_SELECTION_REQUIRED else "offer")
    return row("warning", "Нужна личная ссылка", "Проверь ссылку в привязанной публикации.", "link")


def _funnel_status(s, funnel, identity, enabled, open_count, allocations, runtime):
    from platform_access import DESTINATION, policy

    access = policy(s, funnel.worker_id)
    personal = (funnel.config or {}).get(DESTINATION)
    name = f"@{identity.username}" if identity else "Неизвестный бот"
    action = f"fb:home:b:{identity.bot_id}" if identity and enabled and funnel.enabled else ""
    auto = "Автозамена включена" if funnel.auto else "Ссылка назначается вручную"
    offer, link = route(s, funnel, allocations=allocations) if enabled and funnel.enabled and identity else (None, None)
    previous_id = funnel.manual_link_id or funnel.auto_link_id
    previous = s.get(WorkerOfferLink, previous_id) if not offer and previous_id else None
    last_offer = s.get(Offer, previous.offer_id) if previous and previous.worker_id == funnel.worker_id else None
    if last_offer and not access.accepts(last_offer.id):
        last_offer = None
    if personal:
        auto = "Своя ссылка · без проверки подписки"

    def row(level, status, hint="", incident=""):
        return ToolStatus("funnel", name, level, status, action, _offer_label(offer or last_offer), auto, hint, incident)

    if not enabled or not funnel.enabled:
        return row("paused", "Доступ закрыт владельцем")
    if funnel.paused:
        return row("paused", "Выдача на паузе", "Возобнови выдачу в карточке бота.")
    if not identity or identity.status == "invalid":
        return row("error", "Токен недействителен", "Обнови токен в карточке бота.")
    if identity.status == "conflict":
        return row("error", "Бот занят другим сервисом", "Отключи другое подключение этого бота.", "conflict")
    if runtime == "offline":
        return row("error", "Сервис воронок не отвечает", "Выдача ссылки может быть недоступна.", "runner")
    if identity.status == "network":
        return row("warning", "Связь с ботом нестабильна", "Открой карточку, чтобы проверить выдачу.", "network")
    if runtime == "unknown":
        return row("warning", "Нет сигнала от сервиса воронок", "Статус обновится после запуска сервиса.", "runner")
    if identity.status != "online":
        return row("wait", "Подключается")
    if personal:
        return row("ready", "Выдаёт свою ссылку") if access.mode.own else row("paused", "Выбери оффер")
    if not access.mode.links:
        return row("warning", "Укажи свою ссылку в карточке бота")
    if link:
        return row("ready", "Выдаёт ссылку")
    if offer:
        return row("warning", "Ждёт ссылку", "Проверь личную ссылку в карточке оффера.")
    if not open_count:
        return row("wait", "Нет открытых офферов")
    return row("warning", "Выбери оффер и ссылку", "Назначь оффер в карточке бота.")


def _reply_status(s, worker):
    name = "Автоответчик"
    if not traffer_autoresponder_feature_enabled_tx(s, worker.tg_id) or _access_denied(s, worker.id):
        return ToolStatus("reply", name, "paused", "Доступ закрыт владельцем")
    profile = s.get(ReplyProfile, worker.id)
    if not profile or not profile.active_account_id:
        return ToolStatus("reply", name, "empty", "Аккаунт не подключён", "ar:home",
                          hint="Открой настройки, чтобы подключить рабочий аккаунт.")

    data = profile_status_tx(s, worker, profile)
    state, reason = responder_state(data)
    status, level = {
        "attention": ("Ответы остановлены", "error"),
        "running": ("Отвечает", "ready"),
        "paused": ("Ответы на паузе", "paused"),
        "setup": ("Нужна настройка", "warning"),
        "denied": ("Доступ закрыт владельцем", "paused"),
    }[state]
    if data["binding_valid"]:
        name = f"@{data['account_username']}" if data["account_username"] else (_clip(data["account_name"]) or name)
    offer = _clip(data["offer_title"])
    if offer and data["offer_closed"]:
        offer += " · закрыт"
    if not offer and data["button_url"]:
        offer = "Личная ссылка недоступна" if data["link_invalid"] else "Ссылка вне офферов"
    next_offer = _clip(data["auto_link_offer_title"], 75)
    if next_offer and data["auto_link_offer_id"] != data["offer_id"]:
        offer = f"{offer} → {next_offer}" if offer else f"К установке · {next_offer}"
    auto_status = data["auto_link_status"]
    auto = "Автозамена · " + {
        "pending": "замена в очереди", "waiting": "ждёт оффер", "choose_offer": "нужно выбрать оффер",
        "error": "замена не выполнена",
    }.get(auto_status, autolink_label(data))
    incident = ""
    if state == "attention" and profile.enabled:
        if data["link_invalid"]:
            incident = "link"
        elif data["reply_links_invalid"]:
            incident = "text_link"
    if state == "running":
        reason = ""
        if auto_status == "error":
            level = "warning"
            reason = "Проверь замену ссылки в настройках автоответчика."
        elif auto_status in {"waiting", "choose_offer", "pending"}:
            level = "wait" if auto_status == "pending" else "warning"
            reason = "Автоответ использует текущую ссылку."
    return ToolStatus("reply", name, level, status, "ar:home", offer, auto, reason, incident)


def tool_statuses_tx(s, worker):
    """Resolve configured sources from the worker's own settings without creating rows."""
    from platform_access import policy

    if not worker_enabled(worker):
        return []
    worker_id = worker.id
    access = policy(s, worker_id)
    open_count = len(s.scalars(select(Offer.id).where(
        Offer.is_open.is_(True), Offer.channel_id.is_not(None), access.condition(Offer.id)).limit(2)).all())
    channels = list(s.scalars(select(TransitionChannel).where(
        TransitionChannel.worker_id == worker_id).order_by(TransitionChannel.id)))
    routes = channel_routes(s, channels)
    current_ids = {routing[2][2] for routing in routes.values() if routing[2][2]}
    offers = {offer.id: offer for offer in s.scalars(select(Offer).where(Offer.id.in_(current_ids)))} if current_ids else {}
    transition_enabled = automation_enabled_tx(s)
    job_keys = {
        channel.id: transition_job_key(channel, target.id) for channel in channels
        if transition_enabled and channel.auto_replace_enabled and (target := routes[channel.id][0])
    }
    keys = list(job_keys.values())
    job_states = {}
    for start in range(0, len(keys), 400):
        job_states.update(s.execute(select(TransitionJob.job_key, TransitionJob.status).where(
            TransitionJob.worker_id == worker_id, TransitionJob.job_key.in_(keys[start:start + 400])
        )).all())
    transitions = [_transition_status(worker_id, channel, routes[channel.id], offers,
                                      enabled=transition_enabled, open_count=open_count,
                                      job_status=job_states.get(job_keys.get(channel.id))) for channel in channels]
    if not channels:
        transitions = [ToolStatus(
            "transition", "Переходники", "empty",
            "Канал не подключён" if transition_enabled else "Автозамена отключена владельцем",
            "transition:menu:traffic" if transition_enabled else "",
        )]

    profiles = worker_funnels(s, worker_id)
    connected = [item for item in profiles if item.bot_id]
    funnels_enabled = globally_enabled(s) and (not profiles or profiles[0].enabled)
    identities = {identity.bot_id: identity for identity in s.scalars(select(FunnelBot).where(
        FunnelBot.worker_id == worker_id, FunnelBot.bot_id.in_([item.bot_id for item in connected]))
    )} if connected else {}
    allocations = {}
    runtime = runner_status_tx(s) if connected and funnels_enabled else "unknown"
    funnels = [_funnel_status(s, item, identities.get(item.bot_id), funnels_enabled, open_count, allocations, runtime)
               for item in connected]
    if not connected:
        funnels = [ToolStatus(
            "funnel", "Воронки", "empty", "Бот не подключён" if funnels_enabled else "Доступ закрыт владельцем",
            "fb:home" if funnels_enabled else "",
        )]
    return ((transitions if access.mode.transitions else []) +
            ([_reply_status(s, worker)] if access.mode.replies else []) +
            (funnels if access.mode.funnels else []))


def tool_statuses(worker):
    with session() as s:
        return tool_statuses_tx(s, s.get(Worker, worker.id))


def _workspace_route(kind, page=0):
    return STATUS_ROUTE if kind == "all" and not page else f"{STATUS_ROUTE}:{kind}:{page}"


def _tool_name(tool):
    label = _TOOL_KINDS[tool.kind]
    return f"{label} · {tool.name}" if tool.level != "empty" and label != tool.name else tool.name


def workspace_panel(tools, *, kind="all", page=0):
    tools = sorted(tools, key=lambda item: _PRIORITY[item.level])
    counts = {level: sum(tool.level == level for tool in tools) for level in _ICONS}
    problems = [tool for tool in tools if tool.level in _ATTENTION]
    summary = " · ".join(
        f"{label} {fmt_count(count)}" for label, count in (
            ("⚠ Проверить", len(problems)), ("🟢 В работе", counts["ready"]),
            ("◌ Ожидание", counts["wait"]), ("Ⅱ Пауза", counts["paused"]),
        ) if count
    )
    if not tools:
        summary = "Статусы временно недоступны. Попробуй обновить."
    elif not summary:
        summary = "Подключи источник, чтобы видеть его состояние."
    if kind == "problems":
        selected = problems
        if tools and not problems:
            summary = "Сбоев нет. Паузы и ожидание видны во всех источниках."
    else:
        selected = [tool for tool in tools if kind == "all" or tool.kind == kind]
    pages = max(1, (len(selected) + _PAGE_SIZE - 1) // _PAGE_SIZE)
    page = min(max(0, page), pages - 1)
    visible = selected[page * _PAGE_SIZE:(page + 1) * _PAGE_SIZE]
    plain = [f"<b>{BTN_TRAFFIC_STATUS}</b>", escape(summary)]
    rich = [f"<h2>{BTN_TRAFFIC_STATUS}</h2><p>{escape(summary)}</p>"]
    if pages > 1:
        plain.append(f"Страница {page + 1} из {pages}")
        rich.append(f"<p>Страница {page + 1} из {pages}</p>")

    quick_filters = [
        InlineKeyboardButton(text="Все источники", callback_data=STATUS_ROUTE, style="primary" if kind == "all" else None)
    ]
    if problems or kind == "problems":
        quick_filters.append(InlineKeyboardButton(
            text=f"Проблемы · {fmt_count(len(problems))}", callback_data=_workspace_route("problems"),
            style="primary" if kind == "problems" else None))
    if tools and len(quick_filters) > 1:
        rich.append(button_rows(quick_filters))
    rows = []
    for tool in visible:
        heading = f"{_ICONS[tool.level]} {_clip(tool.name, 48)}"
        details = [escape(tool.status)]
        if tool.offer:
            details.append(f"Оффер · {escape(tool.offer)}")
        if tool.automation:
            details.append(escape(tool.automation))
        if tool.hint:
            details.append(escape(tool.hint))
        label = _TOOL_KINDS[tool.kind]
        if tool.name != label and tool.level != "empty":
            details[0] = f"{label} · <b>{details[0]}</b>"
        plain.extend(("", f"<b>{escape(heading)}</b>", *details))
        rich.append(f"<h3>{escape(heading)}</h3><p>" + "<br>".join(details) + "</p>")
        if tool.target:
            text = f"→ {_clip(tool.name, 38)}"
            style = "primary" if tool.level in _ATTENTION else None
            rows.append([InlineKeyboardButton(text=text, callback_data=tool.target, style=style)])
            action = {"transition": "Открыть переходник", "reply": "Открыть автоответчик", "funnel": "Открыть воронку"}[tool.kind]
            action_button = InlineKeyboardButton(text=action, callback_data=tool.target, style=style)
            rich.append(button_rows([action_button]))

    controls = []
    if tools:
        tool_filters = [InlineKeyboardButton(
            text=label, callback_data=_workspace_route(name), style="primary" if name == kind else None,
        ) for name, label in (("transition", "Переходники"), ("reply", "Автоответчик"), ("funnel", "Воронки"))]
        controls.extend([tool_filters[:2], tool_filters[2:]])
    if pages > 1:
        controls.append([InlineKeyboardButton(text=label, callback_data=_workspace_route(kind, index))
                         for label, index in (("‹ Ранее", page - 1), ("Далее ›", page + 1)) if 0 <= index < pages])
    controls.extend([
        [InlineKeyboardButton(text="↻ Обновить", callback_data=_workspace_route(kind, page)),
         InlineKeyboardButton(text="🔔 Уведомления", callback_data="hub:n:settings")],
        [InlineKeyboardButton(text="‹ Офферы и доход", callback_data="hub:traffic"),
         InlineKeyboardButton(text="⌂ Главная", callback_data="hub:main")],
    ])
    rich_keyboard = InlineKeyboardMarkup(inline_keyboard=controls)
    if tools and len(quick_filters) == 1 and kind != "all":
        rich_keyboard = InlineKeyboardMarkup(inline_keyboard=[quick_filters, *controls])
    show_filters = tools and (len(quick_filters) > 1 or kind != "all")
    fallback = InlineKeyboardMarkup(inline_keyboard=[*rows, *([quick_filters] if show_filters else []), *controls])
    return RichPanel("\n".join(plain), "".join(rich), markup=rich_keyboard), fallback


def _alert_text(issues):
    lines = ["⚠ Проверь состояние трафика", ""]
    for tool in issues[:5]:
        name = "Воронки" if tool.incident == "runner" else _tool_name(tool)
        lines.append(f"• {name} · {tool.status}")
    if len(issues) > 5:
        lines.append(f"Ещё источников · {fmt_count(len(issues) - 5)}")
    return "\n".join(lines)


def _read_alert_state(row):
    try:
        value = json.loads(row.value) if row else {}
    except (TypeError, ValueError):
        return {}
    if not isinstance(value, dict):
        return {}
    state = {field: [item for item in value[field] if isinstance(item, str)]
             for field in ("observed", "reported") if isinstance(value.get(field), list)}
    saved = value.get("pending")
    if isinstance(saved, dict):
        state["pending"] = {
            int(notification_id): {key for key in keys if isinstance(key, str)}
            for notification_id, keys in saved.items()
            if 1 <= len(notification_id) <= 10 and notification_id.isascii() and notification_id.isdecimal()
            and 0 < int(notification_id) < 2**31 and isinstance(keys, list)
        }
    return state


def _alert_setting(s, worker_id):
    return s.scalar(select(Setting).where(Setting.key == _ALERT_KEY_PREFIX + str(worker_id)))


def _scan_worker(worker_id):
    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        worker = s.get(Worker, worker_id, with_for_update=True)
        if not worker_enabled(worker):
            return
        issues = {tool.alert_key: tool for tool in tool_statuses_tx(s, worker) if tool.alert_key}
        row = _alert_setting(s, worker_id)
        previous = _read_alert_state(row)
        if not issues:
            if row:
                s.delete(row)
            return
        observed = set(issues)
        reported = observed.intersection(previous.get("reported", ()))
        new = observed.intersection(previous.get("observed", ())) - reported
        outstanding = previous.get("pending", {})
        pending = {}
        if outstanding:
            active_ids = s.scalars(select(WorkerNotification.id).where(
                WorkerNotification.id.in_(outstanding), WorkerNotification.worker_id == worker.id,
                WorkerNotification.status.in_(("pending", "retry")),
            ))
            pending = {notice_id: sorted(outstanding[notice_id] & observed) for notice_id in active_ids
                       if outstanding[notice_id] & observed}
        if new:
            # A notification remains pending while Telegram is processing it.
            # A different incident must have its own row to avoid losing that alert.
            notice = WorkerNotification(worker_id=worker.id, tg_id=worker.tg_id, category=ALERT_CATEGORY,
                                        text=_alert_text([item for key, item in issues.items() if key in new]),
                                        parse_mode=None, status="pending")
            s.add(notice)
            s.flush()
            pending[notice.id] = sorted(new)
        state = json.dumps({"observed": sorted(observed), "reported": sorted(reported | new), "pending": pending})
        if row is None:
            s.add(Setting(key=_ALERT_KEY_PREFIX + str(worker_id), value=state))
        elif row.value != state:
            row.value = state


def scan_status_alerts(cursor, *, limit=24):
    """Visit configured workers in bounded batches, leaving delivery to the shared outbox."""
    connected = or_(
        select(TransitionChannel.id).where(TransitionChannel.worker_id == Worker.id).exists(),
        select(Funnel.worker_id).where(Funnel.worker_id == Worker.id, Funnel.bot_id.is_not(None)).exists(),
        select(ExtraFunnel.id).where(ExtraFunnel.worker_id == Worker.id, ExtraFunnel.bot_id.is_not(None)).exists(),
        select(ReplyProfile.worker_id).where(
            ReplyProfile.worker_id == Worker.id, ReplyProfile.active_account_id.is_not(None)).exists(),
        select(Setting.id).where(Setting.key == _ALERT_KEY_PREFIX + cast(Worker.id, String)).exists(),
    )
    with session() as s:
        ids = list(s.scalars(select(Worker.id).where(
            Worker.id > cursor, Worker.tg_id > 0, Worker.is_approved.is_(True), Worker.is_blocked.is_(False),
            connected,
        ).order_by(Worker.id).limit(limit + 1)))
    for worker_id in ids[:limit]:
        try:
            _scan_worker(worker_id)
        except Exception:
            logging.exception("Could not scan traffic status for worker %s", worker_id)
    return ids[limit - 1] if len(ids) > limit else 0


def current_alert_text(s, notification):
    """Recheck queued warnings that may have been held for quiet hours or retries."""
    worker = s.get(Worker, notification.worker_id)
    if not worker_enabled(worker) or worker.tg_id != notification.tg_id:
        return None
    saved = _read_alert_state(_alert_setting(s, worker.id))
    keys = saved.get("pending", {}).get(notification.id)
    if not keys:
        return None
    remaining = {tool.alert_key: tool for tool in tool_statuses_tx(s, worker) if tool.alert_key in keys}
    return _alert_text(list(remaining.values())) if remaining else None
