"""First starts, stage progression, confirmed Telegram deliveries and chat status."""
from datetime import timedelta, timezone
from sqlalchemy import case, distinct, func, select

from platform_access import DESTINATION
from db import Worker, begin_sqlite_immediate, session
from funnel_models import FunnelBot, FunnelContact, FunnelEvent, FunnelViewer, bot_funnel
from funnel_service import _today_kyiv, available

PERIODS = {"1": "Сегодня", "y": "Вчера", "7": "7 дней", "30": "30 дней", "all": "Всё время"}


def period_rows(prefix, key):
    items = [(("✓ " if period == key else "") + label, f"{prefix}:{period}") for period, label in PERIODS.items()]
    return (tuple(items[:2]), tuple(items[2:]))


def bounds(key):
    today = _today_kyiv()
    end = today if key == "y" else today + timedelta(days=1)
    start = None if key == "all" else end - timedelta(days=1 if key == "y" else int(key))
    return start, end


def window(column, key):
    start, end = bounds(key)
    return (column < end,) if start is None else (column >= start, column < end)


def reachable():
    return ~select(FunnelContact.user_id).where(
        FunnelContact.bot_id == FunnelViewer.bot_id, FunnelContact.user_id == FunnelViewer.user_id,
        FunnelContact.blocked.is_(True)).correlate(FunnelViewer).exists()


def membership(bot_id, generation, user_id, update_id, at, blocked):
    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        identity = s.get(FunnelBot, bot_id)
        funnel = bot_funnel(s, identity)
        if not available(s, funnel, identity) or funnel.generation != generation:
            return
        viewer = s.get(FunnelViewer, (bot_id, user_id, False), with_for_update=True)
        if not viewer:
            return
        contact = s.get(FunnelContact, (bot_id, user_id))
        if contact:
            previous = contact.changed_at
            if previous.tzinfo is None:
                previous = previous.replace(tzinfo=timezone.utc)
            if (at, update_id) <= (previous, contact.update_id):
                return
        else:
            contact = FunnelContact(bot_id=bot_id, user_id=user_id)
            s.add(contact)
        changed = contact.blocked != blocked
        contact.changed_at, contact.update_id, contact.blocked = at, update_id, blocked
        if blocked:
            viewer.reminder_at = None
        if changed:
            s.add(FunnelEvent(bot_id=bot_id, user_id=user_id, at=at, sequence=update_id,
                              kind="block" if blocked else "unblock"))


def record_action(s, viewer, current, update_id, restart):
    if viewer.test:
        return
    if restart:
        s.add(FunnelEvent(bot_id=viewer.bot_id, user_id=viewer.user_id,
                          kind="restart", sequence=update_id, at=current))
    if viewer.reminder_sent_at:
        sent = viewer.reminder_sent_at
        if sent.tzinfo is None:
            sent = sent.replace(tzinfo=timezone.utc)
        marker = int(sent.timestamp() * 1_000_000)
        if viewer.config.get("_responded") != marker and current >= sent:
            viewer.config = {**viewer.config, "_responded": marker}
            s.add(FunnelEvent(bot_id=viewer.bot_id, user_id=viewer.user_id,
                              kind="return", sequence=marker, at=current))


def record_buttons(s, entry, at):
    if entry.test:
        return
    viewer = s.get(FunnelViewer, (entry.bot_id, entry.user_id, False))
    if not viewer:
        return
    kind = "button" if viewer.config.get(DESTINATION) else "offer_button"
    slot = 0
    for row in (entry.markup_json or {}).get("inline_keyboard", []):
        for button in row:
            if button.get("url"):
                s.add(FunnelEvent(bot_id=entry.bot_id, user_id=entry.user_id, kind=kind,
                                  at=at, sequence=entry.id, slot=slot, label=button["text"][:80], url=button["url"]))
                slot += 1


def activity(s, bot_id, key):
    """Scope is the already-authorized connected bot, never an ID from an analytics callback."""
    v, e = FunnelViewer, FunnelEvent
    span = v.finished_at - v.started_at
    duration = (func.extract("epoch", span) if s.get_bind().dialect.name == "postgresql"
                else (func.julianday(v.finished_at) - func.julianday(v.started_at)) * 86400)
    conditions = (v.bot_id == bot_id, v.test.is_(False), *window(v.started_at, key))
    starts, entered, finished, seconds = s.execute(select(
        func.count(), func.count(v.entered_at), func.count(v.finished_at), func.avg(duration),
    ).select_from(v).where(*conditions)).one()
    events = {kind: (total, people) for kind, total, people in s.execute(
        select(e.kind, func.count(), func.count(distinct(e.user_id))).where(
            e.bot_id == bot_id, *window(e.at, key)).group_by(e.kind))}
    repeats, returning = events.get("restart", (0, 0))
    blocked = events.get("block", (0, 0))[1]
    unblocked = events.get("unblock", (0, 0))[1]
    reached = s.scalar(select(func.count(distinct(e.user_id))).where(
        e.bot_id == bot_id, e.kind.in_(("button", "offer_button")), *window(e.at, key)))
    completed = f"{100*finished/starts:.1f}%" if starts else "—"
    duration_text = f"{round(seconds)//60} мин {round(seconds)%60} с" if seconds is not None else "—"
    lines = [f"▤ Активность · {PERIODS[key]}", "", "Впервые запустили · " + str(starts),
             f"Открыли задания · {entered}", f"Завершили · {finished}  /  {completed}",
             f"До финала в среднем · {duration_text}"]
    positions = s.execute(select(v.stage, v.finished_at.is_not(None), func.count())
                          .where(*conditions, v.stage >= 0).group_by(v.stage, v.finished_at.is_not(None))).all()
    if positions:
        lines.extend(("", "Этап · дошли / прошли"))
        for step in range(min(20, max(row[0] for row in positions) + 1)):
            passed = sum(n for pos, _, n in positions if pos > step)
            current = sum(n for pos, done, n in positions if pos == step and not done)
            if current or passed:
                lines.append(f"{step+1} · {current+passed} / {passed}")
    lines.extend(("", "События за период · Киев", f"Повторно открыли /start · {returning} чел. ({repeats} раз)",
                  f"Получили кнопки со ссылками · {reached}", f"Заблокировали · {blocked}   Разблокировали · {unblocked}",
                  f"Получили напоминание · {events.get('reminder', (0, 0))[1]}",
                  f"Вернулись после напоминания · {events.get('return', (0, 0))[1]}",
                  "", "Этапы считаются по первому запуску, события — по дате действия. Тесты исключены."))
    return "\n".join(lines)


def button_report(s, bot_id, key, page, *, include_offers=False, include_own=True):
    e = FunnelEvent
    kinds = [name for name, active in (("offer_button", include_offers), ("button", include_own)) if active]
    rows = s.execute(select(e.url, e.label, func.count(), func.count(distinct(e.user_id))).where(
        e.bot_id == bot_id, e.kind.in_(kinds), *window(e.at, key)).group_by(e.url, e.label)
        .order_by(func.count().desc(), e.url, e.label).limit(9).offset(page*8)).all()
    lines = [f"⧉ Кнопки · {PERIODS[key]}", "", "Доставлено · уникальных получателей"]
    for url, label, total, unique in rows[:8]:
        address = url if len(url) <= 72 else url[:46] + "…" + url[-20:]
        lines.extend(("", f"{label} · {total} / {unique}", address))
    if not rows:
        lines.append("Показов пока нет.")
    lines.extend(("", "Учитываются успешные отправки в воронке. Telegram не сообщает о кликах по прямым ссылкам."))
    return "\n".join(lines), len(rows) > 8


def owner_summary():
    from config import CFG
    with session() as s:
        workers = Worker.tg_id.not_in(CFG.ADMIN_IDS)
        total, approved, pending = s.execute(select(func.count(), func.count(case((
            Worker.is_approved.is_(True) & Worker.is_blocked.is_(False), 1))),
            func.count(case((Worker.is_approved.is_(False) & Worker.is_blocked.is_(False), 1))))
            .select_from(Worker).where(workers)).one()
        bot_filter = (workers, FunnelBot.status != "archived")
        bots, creators, online = s.execute(select(func.count(), func.count(distinct(FunnelBot.worker_id)),
            func.count(case((FunnelBot.status == "online", 1)))).select_from(FunnelBot)
            .join(Worker, Worker.id == FunnelBot.worker_id).where(*bot_filter)).one()
        lines = ["<b>▤ Активность платформы</b>", "", f"Зарегистрировано · {total}",
                 f"Одобрено · {approved}   Ждут решения · {pending}", f"Подключили ботов · {creators}",
                 f"Ботов · {bots}   На связи · {online}"]
        for key in ("1", "7", "30"):
            active, starts, visitors, finished = s.execute(select(func.count(distinct(FunnelBot.worker_id)),
                func.count(), func.count(distinct(FunnelViewer.user_id)), func.count(FunnelViewer.finished_at))
                .select_from(FunnelViewer).join(FunnelBot, FunnelBot.bot_id == FunnelViewer.bot_id)
                .join(Worker, Worker.id == FunnelBot.worker_id).where(workers, FunnelViewer.test.is_(False),
                    *window(FunnelViewer.started_at, key))).one()
            lines.extend(("", f"<b>{PERIODS[key]}</b> · трафферов с новыми запусками {active}",
                          f"Первые запуски · {starts}   Людей · {visitors}   Завершили · {finished}"))
        lines.extend(("", "По Киеву, без тестов. Человек может запустить несколько разных ботов."))
        return "\n".join(lines)
