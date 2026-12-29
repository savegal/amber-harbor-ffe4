"""Read-only owner inspection of a worker's actual tool bindings.

Keep this independent of the worker-facing menus: owners must see saved
configuration even after a worker is blocked or loses access to a section.
"""
import re
from dataclasses import dataclass

from sqlalchemy import func, select, union
from sqlalchemy.orm import load_only

from autoresponder_models import ReplyAccount, ReplyProfile, ReplyWorkerAccess
from autoresponder_presentation import STATE_LABELS, autolink_label, responder_state
from autoresponder_service import (
    profile_status_tx,
    traffer_autoresponder_feature_enabled_tx,
)
from db import (
    Offer,
    TransitionChannel,
    TransitionCleanup,
    Worker,
    WorkerOfferLink,
    session,
)
from funnel_dialog import _display_config
from funnel_editor import comment_issues
from funnel_models import ExtraFunnel, Funnel, FunnelBot, FunnelTemplate, bot_funnel
from funnel_service import (
    FunnelCohort,
    cohort_metrics,
    destination,
    runner_status_tx,
    settings,
    template_payload,
)
from offer_tool_links import globally_enabled, transition_selection, worker_enabled
from platform_access import DESTINATION, policy
from platform_ui import keyboard
from teamlead_access import is_owner
from transition_cleanup import totals
from transition_runtime import automation_enabled_tx, transition_post_url
from utils import fmt_dt_short

PAGE = 6
RE = re.compile(r"adm_wt:([0-9]{1,10}):(t|td|tu|f|fd|fs|ft|fc|fu|r|rt):([0-9]{1,19}):([0-9]{1,9}):([npt][0-9]{0,10})")
TEXTS = (
    ("Приветствие", "intro"), ("Финальное сообщение", "final"),
    ("Напоминание до начала", "start_reminder"),
    ("Напоминание о скриншотах", "screenshots_reminder"),
    ("Напоминание о ссылке", "reminder"), ("Успешное завершение", "success"),
    ("Черновик рассылки", "broadcast"),
)
ISSUE = {"stock": "стандартные комментарии", "empty": "нет комментариев", "hidden": "нет поля для подстановки"}


def clip(value, limit=100):
    value = str(value or "—").strip() or "—"
    return value if len(value) <= limit else value[:limit - 1] + "…"


def yes(value):
    return "да" if value else "нет"


def on(value):
    return "вкл." if value else "выкл."


def date(value):
    return fmt_dt_short(value) if value else "—"


def origin_for(card):
    match = re.search(r":(pg|team):([0-9]+)$", card)
    return ("p" if match[1] == "pg" else "t") + match[2] if match else "n"


def valid_origin(origin):
    return bool(re.fullmatch(r"n|[pt][0-9]{1,10}", origin or ""))


def card(wid, origin):
    return f"adm_w:{wid}" + (f":pg:{origin[1:]}" if origin.startswith("p") else
                            f":team:{origin[1:]}" if origin.startswith("t") else "")


def callback(wid, kind, obj=0, pos=0, origin="n"):
    return f"adm_wt:{wid}:{kind}:{obj}:{pos}:{origin}"


def _parse(data):
    m = RE.fullmatch(data or "")
    if not m or len(data.encode()) > 64:
        return None
    wid, kind, obj, pos, origin = m.groups()
    wid, obj, pos = int(wid), int(obj), int(pos)
    if not 0 < wid <= 2_147_483_647 or obj > 2**63 - 1 or not valid_origin(origin):
        return None
    if (kind in ("t", "f", "r", "rt")) != (obj == 0):
        return None
    return wid, kind, obj, pos, origin


def _bots_query(wid):
    ids = union(select(Funnel.bot_id).where(Funnel.worker_id == wid),
                select(ExtraFunnel.bot_id).where(ExtraFunnel.worker_id == wid))
    return select(FunnelBot.bot_id, FunnelBot.username, FunnelBot.status).where(
        FunnelBot.worker_id == wid, FunnelBot.bot_id.in_(ids), FunnelBot.status != "archived")


def _transition_query(wid):
    return select(TransitionChannel).where(TransitionChannel.worker_id == wid)


def _count(s, query):
    return int(s.scalar(select(func.count()).select_from(query.order_by(None).subquery())) or 0)


def _name(row):
    return "@" + row.channel_username.lstrip("@") if row.channel_username else clip(row.channel_title or row.channel_id, 52)


def summary_tx(s, wid):
    transitions = select(TransitionChannel.channel_username, TransitionChannel.channel_title,
                         TransitionChannel.channel_id).where(TransitionChannel.worker_id == wid)
    bots = _bots_query(wid)
    names = [_name(r) for r in s.execute(transitions.order_by(TransitionChannel.id).limit(2))]
    usernames = ["@" + r.username.lstrip("@") for r in s.execute(bots.order_by(FunnelBot.bot_id).limit(2))]
    profile = s.get(ReplyProfile, wid)
    return {
        "transitions": _count(s, transitions), "funnels": _count(s, bots),
        "transition_names": names, "funnel_names": usernames,
        "reply": ("включён в настройках" if profile.enabled else "настроен / на паузе") if profile else "не настроен",
    }


@dataclass
class Screen:
    text: str
    markup: object


def _page(total, pos, size=PAGE):
    last = max((total - 1) // size, 0)
    return min(pos, last), last


def _nav(pos, last, key):
    return [(label, key(page)) for label, page in (("‹", pos - 1), ("›", pos + 1))
            if 0 <= page <= last]


def _parts(text, length=1500):
    # Plain text, including legacy long templates. Bound UTF-16 length even for emoji.
    text = str(text or "Не задано")
    return [text[i:i + length] for i in range(0, len(text), length)]


def _text_page(title, value, pos, key):
    parts = _parts(value)
    pos, last = _page(len(parts), pos, 1)
    return f"{title} · {pos + 1}/{last + 1}\n\n{parts[pos]}", _nav(pos, last, key)


def _bot(s, wid, bid):
    identity = s.scalar(select(FunnelBot).options(load_only(FunnelBot.bot_id, FunnelBot.worker_id,
                                FunnelBot.username, FunnelBot.status)).where(
        FunnelBot.bot_id == bid, FunnelBot.worker_id == wid, FunnelBot.status != "archived"))
    funnel = bot_funnel(s, identity)
    return (identity, funnel) if funnel and funnel.worker_id == wid and funnel.bot_id == bid else (None, None)


def _link(s, wid, lid):
    row = s.get(WorkerOfferLink, lid) if lid else None
    return row if row and row.worker_id == wid else None


def _offer(s, oid):
    row = s.get(Offer, oid) if oid else None
    return f"{clip(row.title, 65)}{' · закрыт' if not row.is_open else ''}" if row else "не выбран"


def _flow_settings(s, funnel):
    cfg = settings(funnel)
    saved = s.get(FunnelTemplate, funnel.worker_id)
    if saved and template_payload(cfg) == saved.config:
        template = "совпадает с сохранённым шаблоном"
    elif saved:
        template = "есть сохранённый шаблон, текущий отличается"
    else:
        template = "без личного сохранённого шаблона"
    return cfg, template


def _status(s, worker, funnel, identity, mode):
    if not worker_enabled(worker):
        return "доступ траффера закрыт"
    if not mode.funnels or not globally_enabled(s) or not funnel.enabled:
        return "доступ к воронке закрыт"
    if funnel.paused:
        return "на паузе"
    if runner_status_tx(s) != "online":
        return "нет свежего сигнала обработчика"
    return {"online": "на связи", "invalid": "токен недействителен",
            "conflict": "конфликт подключения", "network": "сбой связи",
            "starting": "подключается"}.get(identity.status, clip(identity.status, 25))


def _funnel(s, w, mode, kind, bid, pos, key):
    identity, funnel = _bot(s, w.id, bid)
    if not funnel:
        return None
    cfg, template = _flow_settings(s, funnel)
    stages = cfg["stages"]
    own = bool(cfg.get(DESTINATION))
    cfg = _display_config(cfg, personal=own)
    offer, link = destination(s, funnel)
    saved_link = next((row for lid in (funnel.manual_link_id, funnel.auto_link_id, funnel.restored_link_id)
                       if (row := _link(s, w.id, lid))), None)
    url = cfg.get(DESTINATION) or (link.invite_link if link else saved_link.invite_link if saved_link else "")
    heading = f"◈ @{clip(identity.username, 64).lstrip('@')}"
    back = [("‹ К воронке", key("fd", bid, pos // PAGE if kind == "fs" else 0))]
    if kind == "fd":
        metrics = cohort_metrics(s, w.id, [bid], 7).get(bid, FunnelCohort())
        issues = comment_issues(cfg)
        runner = {"online": "на связи", "offline": "нет связи", "unknown": "нет данных"}[runner_status_tx(s)]
        gate = {"off": "без проверки", "offer": "по офферу"}.get(cfg["gate"], clip(cfg["gate"], 30))
        target = "своя ссылка" if own else _offer(s, offer.id if offer else funnel.target_offer_id or (saved_link.offer_id if saved_link else None))
        text = (f"{heading}\n\nСтатус · {_status(s, w, funnel, identity, mode)}\n"
                f"Обработчик · {runner}\nBot ID · {bid}\n"
                f"Источник · {target}\nСсылка · {clip(url, 110) if url else 'не добавлена'}"
                f"{' (сохранена, маршрут недоступен)' if url and not link else ''}\n"
                f"Автозамена оффера · {'не применяется' if own else on(funnel.auto)}\n"
                f"Включён · {yes(funnel.enabled)} · пауза · {yes(funnel.paused)}\n\n"
                f"▤ За 7 календарных дней · без тестовых запусков\n"
                f"Запустили · {metrics.starts} · продолжили · {metrics.entered}\n"
                f"Завершили этапы · {metrics.finished}\n"
                f"Получили ссылку · {metrics.shown} (не клики)\n"
                + ("" if own else f"Подтверждено по офферу · {metrics.confirmed}\n")
                + f"\n⚙ Сценарий\nЭтапов · {len(stages)} · фото всего · {sum(st.get('photos', 0) for st in stages)}\n"
                f"Вариантов комментариев · {sum(len(st.get('phrases', [])) for st in stages)}\n"
                f"Шаблон · {template}\nПроверка · {gate}\n"
                f"Уникальность фото · {on(cfg['unique_photos'])} · интервал · {cfg['photo_delay']} сек.\n"
                f"Напоминания (мин.) · старт {cfg['start_delay']} / скриншоты {cfg['screenshots_delay']} / ссылка {cfg['delay']}\n"
                f"Рассылка разрешена режимом · {yes(mode.broadcast)}\n"
                + ("! Проверьте комментарии · этапы " + ", ".join(str(i + 1) for i in issues) if issues else "✓ Нет замечаний к спискам комментариев"))
        page, last = _page(len(stages), pos)
        rows = [[("→ Ссылки", key("fu", bid)), ("≡ Тексты и кнопки", key("ft", bid))]]
        for i in range(page * PAGE, min((page + 1) * PAGE, len(stages))):
            stage = stages[i]
            rows.append([(f"{'! ' if i in issues else ''}Этап {i + 1} · {stage.get('photos', 0)} фото · {len(stage.get('phrases', []))} фраз", key("fs", bid, i))])
        rows.append(_nav(page, last, lambda p: key("fd", bid, p)))
        return text, rows, [("‹ К списку воронок", key("f", 0, _count(s, _bots_query(w.id).where(FunnelBot.bot_id < bid)) // PAGE))]
    if kind == "fs":
        if pos >= len(stages):
            return None
        stage = stages[pos]
        text = (f"{heading} · Этап {pos + 1}\n\nСкриншотов · {stage.get('photos', 0)}\n"
                f"Вариантов · {len(stage.get('phrases', []))}\n"
                f"{ISSUE.get(comment_issues(cfg).get(pos), 'Настройки сохранены')}\n"
                f"Медиа · {yes(bool(stage.get('media_id')))}\n\n"
                f"{clip(stage.get('text'), 1600)}")
        return text, [[("≡ Все варианты комментариев", key("fc", bid, pos * 1000))]], back
    if kind == "fc":
        index, page = divmod(pos, 1000)
        if index >= len(stages):
            return None
        phrases = [part for i, phrase in enumerate(stages[index].get("phrases", []), 1)
                   for part in _parts(f"{i}. {phrase}", 220)]
        page, last = _page(len(phrases), page)
        text = (f"{heading} · Комментарии этапа {index + 1}\n"
                f"Страница {page + 1}/{last + 1}\n\n"
                + ("\n\n".join(phrases[page * PAGE:(page + 1) * PAGE]) or "Нет вариантов."))
        return text, [_nav(page, last, lambda p: key("fc", bid, index * 1000 + p))], [("‹ К этапу", key("fs", bid, index))]
    if kind == "ft":
        index, page = divmod(pos, 1000)
        if index >= len(TEXTS):
            return None
        label, field = TEXTS[index]
        value = cfg.get(field)
        if cfg.get("media", {}).get(field):
            value = f"Медиа прикреплено\n\n{value or ''}"
        if field == "intro":
            value = f"Кнопка начала · {cfg['intro_button']}\nКнопка ссылки · {cfg['offer_button'] or 'по умолчанию'}\nКнопка проверки · {cfg['verify_button'] or 'по умолчанию'}\n\n{value}"
        text, nav = _text_page(f"{heading} · {label}", value, page, lambda p: key("ft", bid, index * 1000 + p))
        rows = [[(name, key("ft", bid, i * 1000))] for i, (name, _) in enumerate(TEXTS) if i != index]
        return text, [nav, *rows], back
    if kind == "fu":
        items = [("Основная ссылка", url or "Не задана")]
        if cfg.get("custom_url"):
            items.append(("Дополнительная ссылка (оффер)", cfg["custom_url"]))
        items += [(f"{clip(item.get('label'), 65)} · экран {clip(item.get('where'), 25)}", item.get("url"))
                  for item in cfg.get("_buttons", []) if isinstance(item, dict)]
        pages = [(label, part) for label, value in items for part in _parts(value)]
        page, last = _page(len(pages), pos, 1)
        label, value = pages[page]
        text = f"{heading} · Ссылки\n{page + 1}/{last + 1}\n\n{label}\n{value}"
        if page == 0 and url and not link:
            text += "\nСохранённое значение, не действующий маршрут."
        return text, [_nav(page, last, lambda p: key("fu", bid, p))], back


def _transition(s, w, mode, kind, tid, pos, key):
    row = s.scalar(_transition_query(w.id).where(TransitionChannel.id == tid))
    if not row:
        return None
    if kind == "tu":
        text, nav = _text_page(f"→ {_name(row)} · Последняя установленная ссылка",
                               row.current_source_url, pos, lambda p: key("tu", tid, p))
        return text, [nav], [("‹ К переходнику", key("td", tid))]
    clean = s.get(TransitionCleanup, tid)
    if clean and clean.channel_id != row.channel_id:
        clean = None
    cleanup_mode = {"on": "включена", "scan": "наблюдение", "off": "выключена"}.get(clean.mode if clean else "off", "неизвестно")
    selected, pin = transition_selection(s, row)
    assigned = _link(s, w.id, row.current_link_id)
    status_labels = {"active": "активен", "disabled": "отключён", "error": "ошибка",
                     "missing": "пост недоступен", "awaiting_sync": "ожидает синхронизации",
                     "awaiting_link": "ждёт личную ссылку", "no_rights": "нет права редактирования",
                     "binding_conflict": "канал уже занят"}
    status = "ожидает привязки" if row.binding_pending else status_labels.get(row.status, clip(row.status, 40))
    text = (f"→ {_name(row)}\n\n"
            f"Канал · {clip(row.channel_title, 80)}\nID · {row.channel_id}\nПост · {row.message_id}\n"
            f"Состояние записи · {status}\n"
            f"Причина · {clip(row.status_reason or row.disabled_reason, 150)}\n"
            f"Автозамена · {on(row.auto_replace_enabled)}\n"
            f"Автоматизация глобально · {on(automation_enabled_tx(s))}\n"
            f"Доступ траффера к переходникам · {yes(mode.transitions and worker_enabled(w))}\n\n"
            f"▣ Маршрут\nПоследний установленный оффер · {_offer(s, row.current_offer_id)}\n"
            f"Ссылка · {clip(row.current_source_url or (assigned.invite_link if assigned else ''), 110)}\n"
            f"Ручной выбор (действующий) · {_offer(s, selected.id) if selected else 'нет'}"
            f"{f' · ссылка #{pin}' if selected and pin else ''}\n\n"
            f"▤ Premium-фильтр · {cleanup_mode}\n")
    if clean and not row.binding_pending:
        premium, regular, unchecked, removed, uncertain = totals(tid, row.channel_id)
        text += (f"Наблюдаемые участники · Premium {premium} / обычные {regular} / не проверены {unchecked}\n"
                 f"Удалено фильтром · {removed} · результат не подтверждён · {uncertain}\n"
                 f"{clip(clean.note, 150)}\n")
    text += (f"\nПоследнее событие · {date(row.last_seen_at)}\n"
             f"Проверка · {date(row.last_checked_at)}\nУспешная замена · {date(row.last_success_at)}\n"
             f"Публикация · {transition_post_url(row.channel_id, row.channel_username, row.message_id)}")
    rows = [[("→ Полная ссылка", key("tu", tid))]] if row.current_source_url else []
    return text, rows, [("‹ К списку переходников", key("t", 0, _count(s, _transition_query(w.id).where(TransitionChannel.id < tid)) // PAGE))]


def _reply(s, w, kind, pos, key):
    p = s.get(ReplyProfile, w.id)
    access = s.get(ReplyWorkerAccess, w.id)
    enabled = traffer_autoresponder_feature_enabled_tx(s, w.tg_id) and worker_enabled(w)
    if not p:
        return "◎ Автоответчик\n\nПрофиль не создан.", [], None
    if kind == "rt":
        index, page = divmod(pos, 1000)
        if index not in (0, 1):
            return None
        label, value = ("Текст автоответа", p.reply_text) if index == 0 else ("Рабочая ссылка", p.button_url)
        text, nav = _text_page(label, value, page, lambda p: key("rt", 0, index * 1000 + p))
        return text, [nav], [("‹ К автоответчику", key("r"))]
    account = s.get(ReplyAccount, p.active_account_id) if p.active_account_id else None
    if account and account.worker_id != w.id:
        return "◎ Автоответчик\n\n! Привязка рабочего аккаунта некорректна.", [], None
    data = profile_status_tx(s, w, p)
    data.update(access_denied=bool(access and access.denied), worker_access=enabled)
    state, reason = responder_state(data)
    username = ("@" + account.username.lstrip("@") if account.username else clip(account.name, 75)) if account else "не подключён"
    text = (f"◎ Автоответчик\n\n{STATE_LABELS[state]}\n{reason}\n"
            f"Доступ · {yes(enabled and not data['access_denied'])}\n"
            f"Аккаунт · {username}\nСоединение · {yes(data['connection_enabled'])}\n"
            f"Разрешены ответы · {yes(data['can_reply'])} · чтение · {yes(data['can_read'])}\n\n"
            f"Оффер · {clip(data.get('offer_title') or 'своя ссылка / не выбран', 70)}\n"
            f"Рабочая ссылка · {clip(p.button_url, 120)}\nАвтозамена · {autolink_label(data)}\n"
            f"Задержка · {p.delay_seconds} сек.\n"
            f"Кнопка · {on(p.use_button)} · {clip(p.button_text, 65)}\n\n"
            f"Текст ответа\n{clip(p.reply_text, 180)}")
    return text, [[("≡ Полный текст", key("rt")), ("→ Рабочая ссылка", key("rt", 0, 1000))],
                  [("⚙ Управление автоответчиком", f"ara:card:{w.id}")]], None


def view(actor, data):
    request = _parse(data)
    if not is_owner(actor) or not request:
        return None
    wid, kind, obj, pos, origin = request

    def key(k, target=0, page=0):
        return callback(wid, k, target, page, origin)

    with session() as s:
        w = s.get(Worker, wid)
        if not w:
            return None
        mode = policy(s, wid, tg_id=w.tg_id).mode
        status = "доступ закрыт" if not worker_enabled(w) else "доступ открыт"
        name = clip(w.display_name or w.username or w.tg_id, 70)
        if kind in ("t", "f"):
            q = _transition_query(wid) if kind == "t" else _bots_query(wid)
            order = TransitionChannel.id if kind == "t" else FunnelBot.bot_id
            total = _count(s, q)
            pos, last = _page(total, pos)
            title = "→ Переходники" if kind == "t" else "◈ Боты-воронки"
            allowed = mode.transitions if kind == "t" else mode.funnels
            text = (f"{title} · {total}\n{name} · {status}\n"
                    f"Раздел траффера · {'открыт' if allowed else 'закрыт'}\n"
                    + (f"Лимит ботов · {mode.limit or 'без лимита'}\n" if kind == "f" else "")
                    + f"\nСтраница {pos + 1}/{last + 1}")
            rows = []
            q = q.order_by(order).offset(pos * PAGE).limit(PAGE)
            if kind == "t":
                for row in s.scalars(q):
                    label = "ожидает привязки" if row.binding_pending else "авто" if row.auto_replace_enabled else "ручной"
                    rows.append([(f"{clip(_name(row), 38)} · {label}", key("td", row.id))])
            else:
                for bid, username, _ in s.execute(q):
                    identity, funnel = _bot(s, wid, bid)
                    if funnel:
                        rows.append([(f"@{clip(username, 32)} · {_status(s, w, funnel, identity, mode)}", key("fd", bid))])
            if not total:
                text += "\n\nНет подключений."
            rows.append(_nav(pos, last, lambda p: key(kind, 0, p)))
            result = text, rows, None
        elif kind.startswith("f"):
            result = _funnel(s, w, mode, kind, obj, pos, key)
        elif kind.startswith("t"):
            result = _transition(s, w, mode, kind, obj, pos, key)
            if result and kind == "td":
                result[1].append([("⌕ Диагностика и проверка", f"adm_transition:{obj}:tools:{wid}:{origin}")])
        else:
            result = _reply(s, w, kind, pos, key)
        if not result:
            return None
        text, rows, back = result
        rows += [[("↻ Обновить", key(kind, obj, pos))], back or [],
                 [("◎ Карточка траффера", card(wid, origin))]]
        return Screen(text, keyboard(*rows))
