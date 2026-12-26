"""Opt-in, paced moderation of confirmed public transition channels only."""
import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from html import escape
import logging
from random import randint
from secrets import token_hex

from aiogram import F
from aiogram.exceptions import TelegramAPIError, TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup
from sqlalchemy import and_, case, func, or_, select

from db import (
    MembershipState as Member, Offer, TransitionChannel as Channel, TransitionCleanup as Cleanup,
    TransitionSubscriber as Subscriber, Worker, begin_sqlite_immediate, session,
)
from telegram_mutations import telegram_mutation_gate
from transition_runtime import automation_enabled_tx
from utils import edit_panel, fmt_count

NOTE = ("Это лишь идея, как вывести переходник в топ поиска Telegram. Эффект не подтверждён. "
        "Подписчиков станет меньше, и позиции могут снизиться.")
RIGHTS = "Тебе и боту нужны права на блокировку участников в публичном канале."
STALE = "Привязка или настройки изменились. Открой переходник заново."
UNCERTAIN = "Telegram не подтвердил удаление. Повтор для этого участника заблокирован."


def now():
    return datetime.now(timezone.utc)


def _binding(s, tid, actor):
    return s.scalar(select(Channel).join(Worker, Worker.id == Channel.worker_id).where(
        Channel.id == tid, Channel.binding_pending.is_(False), Worker.tg_id == actor,
        Worker.is_approved.is_(True), Worker.is_blocked.is_(False)))


def _allowed(s, channel):
    return (channel.status == "active" and automation_enabled_tx(s)
            and not s.scalar(select(Offer.id).where(Offer.channel_id == channel.channel_id).limit(1)))


def _reset(cfg, mode, note=""):
    cfg.generation, cfg.mode, cfg.note = token_hex(6), mode, note
    ready = cfg.cooldown.replace(tzinfo=timezone.utc) if cfg.cooldown and not cfg.cooldown.tzinfo else cfg.cooldown
    cfg.next_at, cfg.cursor = (None if mode == "off" else max(now(), ready or now())), 0


def configure(tid, actor, action="view", generation=None):
    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        ch = _binding(s, tid, actor)
        if not ch:
            raise ValueError(STALE)
        s.refresh(ch, with_for_update=True)
        cfg = s.get(Cleanup, tid, with_for_update=True)
        if not cfg and action == "view":
            cfg = Cleanup(transition_id=tid, channel_id=ch.channel_id)
            _reset(cfg, "off")
            s.add(cfg)
            s.flush()
        if not cfg or cfg.channel_id != ch.channel_id or (action != "view" and generation != cfg.generation):
            raise ValueError(STALE)
        if action != "view":
            if action != "off" and (cfg.mode != "off" or not _allowed(s, ch)):
                raise ValueError("Нужен действующий переходник, не связанный с каналом оффера.")
            if action in {"scan", "off", "on"}:
                _reset(cfg, action)
        return ch, cfg


def _members(channel_id):
    return (Member.channel_id == channel_id, Member.is_present.is_(True), Member.status == "member")


def _join(tid):
    return and_(Subscriber.transition_id == tid, Subscriber.user_id == Member.user_tg_id)


def totals(tid, channel_id):
    def count(expr):
        return func.count(case((expr, 1)))

    with session() as s:
        premium, regular, unchecked = s.execute(select(
            count(Subscriber.premium.is_(True)), count(Subscriber.premium.is_(False)),
            count(Subscriber.user_id.is_(None)),
        ).select_from(Member).outerjoin(Subscriber, and_(_join(tid), Subscriber.revision == Member.revision))
            .where(*_members(channel_id))).one()
        removed, uncertain = s.execute(select(
            count(Subscriber.outcome == "removed"), count(Subscriber.outcome.in_(("sending", "unknown"))),
        ).where(Subscriber.transition_id == tid)).one()
        return premium, regular, unchecked, removed, uncertain


def _admin(member):
    return (member.status == "creator" or
            member.status == "administrator" and getattr(member, "can_restrict_members", False))


async def _rights(bot, cid, actor):
    chat = await bot.get_chat(cid)
    if chat.type != "channel" or not chat.username or chat.id != cid:
        return False
    return (_admin(await bot.get_chat_member(cid, bot.id))
            and _admin(await bot.get_chat_member(cid, actor)))


@dataclass(frozen=True)
class Job:
    tid: int
    cid: int
    actor: int
    generation: str
    uid: int
    revision: int
    clean: bool


def claim():
    # One indexed cursor per channel. Existing membership projections supply
    # historical IDs and absorb bursts without per-join Telegram requests.
    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        cfg = s.scalar(select(Cleanup).where(Cleanup.next_at <= now()).order_by(
            Cleanup.next_at, Cleanup.transition_id).limit(1).with_for_update(skip_locked=True))
        if not cfg:
            return None
        ch = s.get(Channel, cfg.transition_id)
        worker = s.get(Worker, ch.worker_id) if ch else None
        if (not worker or not worker.is_approved or worker.is_blocked or ch.binding_pending
                or cfg.channel_id != ch.channel_id or not _allowed(s, ch)):
            _reset(cfg, "off", "Работа остановлена. Проверь привязку и доступ к переходнику.")
            return None
        query = select(Member.user_tg_id, Member.revision).where(
            *_members(ch.channel_id), Member.user_tg_id > cfg.cursor, Member.user_tg_id != worker.tg_id)
        if cfg.mode == "on":
            query = query.outerjoin(Subscriber, _join(ch.id)).where(or_(
                Subscriber.user_id.is_(None), Subscriber.revision != Member.revision,
                and_(Subscriber.outcome.in_(("seen", "retry")), Subscriber.premium.is_(False)),
            ))
        row = s.execute(query.order_by(Member.user_tg_id).limit(1)).first()
        if not row:
            if cfg.mode == "scan":
                _reset(cfg, "off", "Сверка завершена. Никого не удаляли.")
            else:
                cfg.cursor, cfg.next_at = 0, now() + timedelta(seconds=60)
            return None
        cfg.next_at = now() + timedelta(minutes=5)
        return Job(ch.id, ch.channel_id, worker.tg_id, cfg.generation, *row, cfg.mode == "on")


def _current(s, job):
    cfg = s.get(Cleanup, job.tid, with_for_update=True)
    if not cfg or cfg.generation != job.generation or cfg.channel_id != job.cid:
        return None
    ch = _binding(s, job.tid, job.actor)
    if not ch or ch.channel_id != job.cid or not _allowed(s, ch):
        _reset(cfg, "off", "Работа остановлена. Проверь привязку и доступ к переходнику.")
        return None
    return cfg


def observe(job, premium):
    """Commit a one-use reservation before sending. One of each ten stays."""
    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        cfg = _current(s, job)
        if not cfg:
            return False
        cfg.next_at = now() + timedelta(seconds=randint(3, 7))
        cfg.cursor, cfg.note = job.uid, ""
        if not s.scalar(select(Member.id).where(*_members(job.cid), Member.user_tg_id == job.uid,
                                               Member.revision == job.revision)):
            return False
        person = s.get(Subscriber, (job.tid, job.uid))
        if not person:
            person = Subscriber(transition_id=job.tid, user_id=job.uid, outcome="seen")
            s.add(person)
        person.revision, person.premium = job.revision, premium
        if (not job.clean or cfg.mode != "on" or premium is not False
                or person.outcome not in {"seen", "retry"}):
            return False
        if person.outcome == "seen":
            cfg.ordinary += 1
            if cfg.ordinary % 10 == 1:
                person.outcome = "keep"
                return False
        person.outcome = "sending"
        cfg.cooldown = cfg.next_at = now() + timedelta(minutes=5)
        return True


def finish(job, outcome=None, *, wait=0, note="", stop=False):
    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        cfg = s.get(Cleanup, job.tid, with_for_update=True)
        if not cfg or cfg.channel_id != job.cid:
            return
        if outcome:
            person = s.get(Subscriber, (job.tid, job.uid))
            if person and person.outcome == "sending":
                person.outcome = outcome
                if outcome == "removed":
                    person.premium = None
        until = now() + timedelta(seconds=wait or randint(90, 180))
        if outcome or wait:
            cfg.cooldown = until
        if cfg.generation != job.generation:
            if cfg.next_at and outcome:
                cfg.next_at = until
            return
        if stop:
            _reset(cfg, "off", note)
        else:
            cfg.next_at = until
            cfg.note = note
            if outcome in (None, "retry"):
                cfg.cursor = job.uid - 1


async def process(bot, job):
    reserved = False

    async def remove():
        nonlocal reserved
        # Check again after waiting in the shared Telegram priority lane.
        member = await bot.get_chat_member(job.cid, job.uid)
        reserved = await asyncio.to_thread(observe, job, _premium(member, job))
        if reserved:
            # Telegram removes a current member and allows them to rejoin in
            # one call. Never apply this to a user who is already banned.
            ok = await bot.unban_chat_member(job.cid, job.uid, only_if_banned=False)
            await asyncio.to_thread(finish, job, "removed" if ok else "unknown", note="" if ok else UNCERTAIN)

    try:
        member = await bot.get_chat_member(job.cid, job.uid)
        premium = _premium(member, job)
        if not job.clean or premium is not False:
            await asyncio.to_thread(observe, job, premium)
        elif not await _rights(bot, job.cid, job.actor):
            await asyncio.to_thread(finish, job, stop=True, note=RIGHTS)
        else:
            await telegram_mutation_gate.run(remove, priority=20)
    except TelegramRetryAfter as exc:
        await asyncio.to_thread(finish, job, "retry" if reserved else None,
                                wait=max(int(exc.retry_after) + 5, 90), note="Пауза по запросу Telegram.")
    except (TelegramBadRequest, TelegramForbiddenError) as exc:
        # A deleted historical account must not strand everyone behind it.
        if (not reserved and isinstance(exc, TelegramBadRequest)
                and "user not found" in str(exc).lower() and getattr(exc.method, "user_id", None) == job.uid):
            await asyncio.to_thread(observe, job, None)
            return
        await asyncio.to_thread(finish, job, "retry" if reserved else None, stop=True,
                                note="Telegram отклонил запрос. Проверь канал и права администратора.")
    except Exception:
        logging.exception("Transition audience check failed for binding %s", job.tid)
        await asyncio.to_thread(finish, job, "unknown" if reserved else None,
                                wait=180, note=UNCERTAIN if reserved else "Сбой проверки. Попробуем позже.")


def _premium(member, job):
    user = member.user
    if member.status != "member" or user.id != job.uid or user.is_bot or job.uid == job.actor:
        return None
    # Bot API User.is_premium is an optional True flag. Only use a fresh
    # getChatMember result, never infer eligibility from a missing database flag.
    return bool(user.is_premium)


async def run(bot):
    while True:
        try:
            job = await asyncio.to_thread(claim)
            if job:
                await process(bot, job)
            await asyncio.sleep(2 if job else 10)
        except Exception:
            logging.exception("Transition cleanup worker failed")
            await asyncio.sleep(30)


def panel(ch, cfg, metrics, total=None, *, confirm=False):
    premium, regular, unchecked, removed, uncertain = metrics
    name = escape(ch.channel_title or ch.channel_username or str(ch.channel_id))
    policy = ("Бот удаляет <b>9 из 10</b> подписчиков без Premium. "
              "Между удалениями проходит 1,5–3 минуты или больше. Вернуться можно по ссылке.")
    if confirm:
        lines = [f"<b>Включить чистку для «{name}»?</b>", "", policy, "",
                 "Чистку можно остановить в любой момент. Уже удалённые подписчики "
                 "автоматически не вернутся.", "", f"<i>{NOTE}</i>"]
    else:
        state = {"on": "Чистка включена", "scan": "Идёт сверка без удаления", "off": "Чистка выключена"}[cfg.mode]
        lines = [f"<b>≋ Аудитория · {name}</b>", f"<b>{state}</b>"]
        if total is not None:
            lines.append(f"Всего в канале · <b>{fmt_count(total)}</b>")
        checked = premium + regular
        lines.extend(("", f"<b>По данным бота · проверено {fmt_count(checked)}</b>"))
        if checked:
            share = f"{100 * premium / checked:.1f}".replace(".", ",")
            lines.extend((f"├ Premium · <b>{fmt_count(premium)}</b> ({share}%)",
                          f"├ Без Premium · <b>{fmt_count(regular)}</b>",
                          f"└ Осталось проверить · {fmt_count(unchecked)}"))
        elif unchecked:
            lines.append(f"Ожидают проверки · {fmt_count(unchecked)}")
        else:
            lines.append("Бот пока не видел подписок на этот канал.")
        lines.append(f"Удалено за всё время · <b>{fmt_count(removed)}</b>")
        if uncertain:
            lines.append(f"⚠ Без подтверждения · {fmt_count(uncertain)}. Повтор отключён.")
        if cfg.note:
            lines.extend(("", escape(cfg.note)))
        lines.extend(("", "<i>Telegram не передаёт весь список. Доля Premium рассчитана "
                      "только среди проверенных подписчиков.</i>"))
        if cfg.mode == "off":
            lines.extend(("", "<b>Как работает чистка</b>", policy, RIGHTS))
        lines.extend(("", f"<i>{NOTE}</i>"))
    rows = []

    def add(label, action, style=None):
        rows.append([InlineKeyboardButton(text=label, callback_data=f"ta:{action}:{ch.id}:{cfg.generation}", style=style)])

    if confirm:
        add("Включить чистку · 90% без Premium", "on", "danger")
    elif cfg.mode != "off":
        add("Ⅱ Выключить чистку" if cfg.mode == "on" else "Остановить сверку", "off")
    else:
        add("▤ Сверить без удаления", "scan", "primary")
        add("Включить чистку…", "ask")
    rows.append([InlineKeyboardButton(text="‹ Отмена" if confirm else "↻ Обновить", callback_data=f"ta:view:{ch.id}")])
    if not confirm:
        rows[-1].append(InlineKeyboardButton(text="‹ К переходнику", callback_data=f"transition:menu:id:{ch.id}"))
    return "\n".join(lines), InlineKeyboardMarkup(inline_keyboard=rows)


def register(dp):
    @dp.callback_query(F.data.regexp(r"^ta:(?:view:\d{1,18}|(?:ask|on|scan|off):\d{1,18}:[a-f0-9]{12})$"))
    async def audience(c):
        if not c.message or c.message.chat.type != "private":
            return await c.answer("Открой личный чат с ботом.", show_alert=True)
        _, action, raw_id, *suffix = c.data.split(":")
        tid, actor = int(raw_id), c.from_user.id
        token = suffix[0] if suffix else None
        try:
            ch, cfg = await asyncio.to_thread(configure, tid, actor, "ask" if action == "on" else action, token)
            if action in {"ask", "on"}:
                if not await _rights(c.bot, ch.channel_id, actor):
                    raise ValueError(RIGHTS)
                if action == "on":
                    ch, cfg = await asyncio.to_thread(configure, tid, actor, action, token)
        except ValueError as exc:
            return await c.answer(str(exc), show_alert=True)
        except TelegramAPIError:
            return await c.answer("Не удалось проверить доступ. Попробуй позже.", show_alert=True)
        await c.answer()
        total = None
        try:
            total = await c.bot.get_chat_member_count(ch.channel_id)
        except TelegramAPIError:
            pass

        def render():
            with session() as s:
                worker = s.get(Worker, ch.worker_id)
                current = _binding(s, tid, actor)
                if not worker or worker.tg_id != actor or not current or current.channel_id != ch.channel_id:
                    return None
            return worker, *panel(ch, cfg, totals(tid, ch.channel_id), total, confirm=action == "ask")

        result = await asyncio.to_thread(render)
        if result:
            await edit_panel(c.bot, *result, parse_mode="HTML", message=c.message)
