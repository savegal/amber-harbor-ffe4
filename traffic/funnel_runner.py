"""Independent polling service for connected funnels."""

import asyncio
from collections import Counter
from contextlib import contextmanager, suppress
import logging
import owner_alerts
import signal

from datetime import timedelta

from aiogram.exceptions import (
    TelegramBadRequest, TelegramConflictError, TelegramForbiddenError, TelegramNetworkError, TelegramNotFound,
    TelegramRetryAfter, TelegramServerError, TelegramUnauthorizedError,
)
from aiogram.types import BotCommand
from sqlalchemy import inspect as sa_inspect, select, text

from config import CFG, FUNNEL_RUNTIME_HEARTBEAT_PATH
from db import Base, Worker, begin_sqlite_immediate, engine, session
from funnel_dialog import (
    Screen, admin_action, admin_prompt, due_reminders, duplicate_notice, is_post, keyboard,
    record_exposure, reminder_result, send_screen, viewer_action,
)
from funnel_editor import telegram_post
from funnel_models import ExtraFunnel, bot_funnel
from funnel_metrics import membership
from funnel_outages import PollingOutages
from funnel_models import Funnel, FunnelBot, FunnelOutbox, FunnelViewer
from funnel_delivery import (
    deliver_broadcast, deliver_outbox, download_attachment, download_phrases, send_payload, update_outbox_result,
)
from funnel_service import check_worker_routes, change_status, publish_runner_heartbeat, utcnow
from notifier_control import decrypt_token
from offer_tool_links import FUNNEL, active_slots, globally_enabled, provision, reconcile_tools, recover_created_invites
from platform_access import policy
from telegram_client import create_telegram_bot
from traffic_link_policy import message_link_targets

LOG = logging.getLogger("funnels")


@contextmanager
def leader():
    if engine.dialect.name != "postgresql":
        yield None
        return
    with engine.connect() as connection:
        if not connection.scalar(text("SELECT pg_try_advisory_lock(20260825, 100004)")):
            raise RuntimeError("Another funnel runner owns the database lock")
        connection.commit()
        try:
            yield connection
        finally:
            with suppress(Exception):
                connection.execute(text("SELECT pg_advisory_unlock(20260825, 100004)"))
                connection.commit()


def desired_bots():
    with session() as s:
        if not globally_enabled(s):
            return {}
        result = {}
        for model in (Funnel, ExtraFunnel):
            rows = s.execute(select(FunnelBot, model.generation, Worker.tg_id).join(
                model, model.bot_id == FunnelBot.bot_id,
            ).join(Worker, Worker.id == model.worker_id).where(
                model.enabled.is_(True), Worker.is_approved.is_(True), Worker.is_blocked.is_(False),
                FunnelBot.status.not_in(("archived", "invalid")),
            ))
            result.update({row.bot_id: (generation, tg_id, row.ciphertext, row.offset)
                           for row, generation, tg_id in rows if policy(s, row.worker_id, tg_id=tg_id).mode.funnels})
        return result


def persist_offset(bot_id, generation, offset):
    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        identity = s.get(FunnelBot, bot_id)
        funnel = bot_funnel(s, identity)
        if not funnel or funnel.generation != generation or funnel.bot_id != bot_id:
            return False
        identity.offset = offset
        return True


def clear_test(bot_id, user_id):
    with session() as s, s.begin():
        viewer = s.get(FunnelViewer, (bot_id, user_id, True))
        if viewer:
            s.delete(viewer)


def reminder_link_current(bot_id, generation, link_id, user_id=None, test=False):
    from funnel_service import available, destination

    with session() as s:
        identity = s.get(FunnelBot, bot_id)
        funnel = bot_funnel(s, identity)
        if not available(s, funnel, identity) or funnel.generation != generation or funnel.paused:
            return False
        viewer = s.get(FunnelViewer, (bot_id, user_id, test)) if user_id is not None else None
        if user_id is not None and viewer is None:
            return False
        _, link = destination(s, funnel, viewer)
        return bool(link and link.id == link_id)


def next_poll_timeout(bot_id, generation):
    now = utcnow()
    soon = now + timedelta(seconds=10)
    with session() as s:
        next_outbox = s.scalar(
            select(FunnelOutbox.retry_at)
            .where(
                FunnelOutbox.bot_id == bot_id,
                FunnelOutbox.generation == generation,
                FunnelOutbox.status == "retry",
                FunnelOutbox.retry_at <= soon,
            )
            .order_by(FunnelOutbox.retry_at)
            .limit(1)
        )
        next_reminder = s.scalar(
            select(FunnelViewer.reminder_at)
            .where(
                FunnelViewer.bot_id == bot_id,
                FunnelViewer.test.is_(False),
                FunnelViewer.reminder_at <= soon,
            )
            .order_by(FunnelViewer.reminder_at)
            .limit(1)
        )
    nearest = min((t for t in (next_outbox, next_reminder) if t is not None), default=None)
    if nearest is None:
        return 10
    if nearest.tzinfo is None:
        nearest = nearest.replace(tzinfo=now.tzinfo)
    seconds = int((nearest - now).total_seconds())
    return max(1, min(10, seconds))


async def poll_bot(bot_id, generation, owner_id, ciphertext, offset, db, hub_url=None, *, outages=None):
    key = (bot_id, generation)
    try:
        token = decrypt_token(ciphertext, CFG.BOT_TOKEN)
    except ValueError:
        await db(change_status, bot_id, generation, "invalid")
        return
    prompts = {}

    def append_button(screen, label, target):
        row = keyboard(((label, target),)).inline_keyboard[0]
        if screen.markup is None:
            screen.markup = keyboard()
        screen.markup.inline_keyboard.append(row)

    async def handle(bot, update):
        member = getattr(update, "my_chat_member", None)
        if member:
            old, new = member.old_chat_member.status, member.new_chat_member.status
            if (member.chat.type == "private" and member.chat.id != owner_id
                    and (old == "kicked") != (new == "kicked")):
                await db(membership, bot_id, generation, member.chat.id, update.update_id, member.date, new == "kicked")
            return
        query = update.callback_query
        message = update.message or (query.message if query else None)
        if not message or message.chat.type != "private":
            return
        sender = query.from_user if query else message.from_user
        if not sender:
            return
        uid = sender.id
        content = (getattr(message, "text", None) or "").strip()
        command, _, payload = content.partition(" ")
        command = command.split("@", 1)[0]
        data = query.data or "" if query else ""
        admin_page = {"admin": "home", "admin_preview": "preview", "admin_comments": "comments"}.get(payload.strip())
        if data.startswith("fa:") or (not query and (command == "/admin" or command == "/start" and admin_page)):
            if uid != owner_id:
                if query:
                    await bot.answer_callback_query(query.id, "Пока недоступно.", show_alert=True)
                else:
                    await bot.send_message(uid, "Пока недоступно.")
                return
            args = data.split(":")[1:] if query else [admin_page if command == "/start" else "home"]
            version = None
            if len(args) >= 3 and args[-2] == "v":
                raw = args.pop()
                args.pop()
                if not raw.isascii() or not raw.isdecimal() or len(raw) > 10:
                    await bot.answer_callback_query(query.id, "Кнопка устарела. Откройте /admin.", show_alert=True)
                    return
                version = int(raw)
            if args == ["test"]:
                await db(clear_test, bot_id, uid)
                screen = await db(viewer_action, bot_id, generation, uid, update.update_id, "start", test=True)
                if screen:
                    if screen.invitation and not await db(reminder_link_current, bot_id, generation, screen.invitation[0], uid, True):
                        screen = Screen("Ссылка обновилась. Запустите тест ещё раз.")
                    append_button(screen, "‹ К предпросмотру", "fa:preview")
                    if await send_screen(bot, update, screen, fresh=True):
                        prompts.pop(uid, None)
                return
            prompt = await db(admin_prompt, bot_id, generation, uid, args, expected=version)
            if prompt:
                version, screen = prompt
            else:
                screen = await db(admin_action, bot_id, generation, uid, args, expected=version)
                if args == ["home"] and hub_url and not screen.alert:
                    append_button(screen, "‹ Proxima Hub", hub_url)
            if await send_screen(bot, update, screen):
                if screen.next_prompt:
                    prompts[uid] = screen.next_prompt
                elif prompt:
                    prompts[uid] = args, version
                else:
                    prompts.pop(uid, None)
        elif not query and uid in prompts and not command.startswith("/"):
            args, version = prompts[uid]
            phrases = args[0] == "field" and args[2:3] == ["phrases"]
            if phrases and message.document:
                try:
                    content = await download_phrases(bot, message.document)
                except ValueError as exc:
                    await send_screen(bot, update, Screen(str(exc)))
                    return
            elif args[0] == "media":
                try:
                    content = "-" if content == "-" else await download_attachment(bot, message)
                except ValueError as exc:
                    await send_screen(bot, update, Screen(str(exc)))
                    return
            elif not content:
                await send_screen(bot, update, Screen("Отправьте новое значение текстом или нажмите «Отменить»."))
                return
            elif is_post(args):
                content = telegram_post(message)
            targets = list(dict.fromkeys(message_link_targets(message)))
            if len(targets) == 1 and args[0] == "custom_url":
                content = targets[0]
            elif targets and (phrases or args[0] == "variant" or args[2:3] == ["words"]):
                await send_screen(bot, update, Screen("Пришлите варианты обычным текстом без скрытых ссылок."))
                return
            elif targets and args[0] != "media":
                content = "\n".join([content, *targets])
            screen = await db(admin_action, bot_id, generation, uid, args, expected=version, value=content)
            if screen.next_prompt:
                prompts[uid] = screen.next_prompt
            elif not screen.retry_input:
                prompts.pop(uid, None)
            await send_screen(bot, update, screen)
        elif data.startswith("fv:") or not query:
            photo_items = getattr(message, "photo", None)
            document = getattr(message, "document", None)
            image = photo_items[-1] if photo_items else (
                document if document and (document.mime_type or "").startswith("image/") else None
            )
            if not query and command == "/start":
                prompts.pop(uid, None)
            action = data.removeprefix("fv:") if query else ("start" if command == "/start" else "photo")
            result = await db(viewer_action, bot_id, generation, uid, update.update_id, action,
                              photo=image.file_unique_id if image else "", album=getattr(message, "media_group_id", "") or "",
                              test=uid == owner_id, outbox=True)
            if result is None and query:
                result = Screen("Действие уже выполнено.", alert=True)
            if result and result.duplicate and getattr(message, "media_group_id", None):
                return message.media_group_id
            invitation = result.invitation if result else None
            if invitation and not await db(reminder_link_current, bot_id, generation, invitation[0], uid, uid == owner_id):
                if result and result.outbox_id:
                    await db(update_outbox_result, result.outbox_id, status="superseded", error="link_changed")
                result = Screen("Ссылка обновилась. Откройте /start.", alert=bool(query))
                invitation = None
            if uid == owner_id and result and not result.alert and not result.duplicate:
                append_button(result, "‹ К предпросмотру", "fa:preview")
            if result and result.outbox_id:
                try:
                    sent_ok = await send_screen(bot, update, result)
                except TelegramRetryAfter as exc:
                    await db(
                        update_outbox_result,
                        result.outbox_id,
                        status="retry",
                        retry_seconds=exc.retry_after,
                        media_sent=bool(getattr(exc, "media_sent", False)),
                        remaining_text=getattr(exc, "remaining_text", None),
                        error=f"retry_after:{exc.retry_after}",
                    )
                    return None
                except (TimeoutError, TelegramNetworkError, TelegramServerError) as exc:
                    await db(
                        update_outbox_result,
                        result.outbox_id,
                        status="uncertain",
                        media_sent=bool(getattr(exc, "media_sent", False)),
                        error=f"{type(exc).__name__}:{exc}",
                    )
                    return None
                except (TelegramForbiddenError, TelegramBadRequest) as exc:
                    await db(update_outbox_result, result.outbox_id, status="failed", error=f"{type(exc).__name__}:{exc}")
                    raise
                if sent_ok:
                    await db(
                        update_outbox_result,
                        result.outbox_id,
                        status="sent",
                        record_link=bool(invitation and uid != owner_id),
                        bot_id=bot_id,
                        user_id=uid,
                        link_id=invitation[0] if invitation else None,
                        shown_at=invitation[1] if invitation else None,
                        test=uid == owner_id,
                    )
                else:
                    await db(update_outbox_result, result.outbox_id, status="failed", error="empty_payload")
            elif await send_screen(bot, update, result) and invitation and uid != owner_id:
                await db(record_exposure, bot_id, uid, *invitation)
        elif query:
            await bot.answer_callback_query(query.id)

    async def send_reminders(bot):
        for _ in range(10):
            items = await db(due_reminders, bot_id, generation, limit=1)
            if not items:
                return
            uid, link_id, screen = items[0]
            if not await db(reminder_link_current, bot_id, generation, link_id, uid):
                await db(reminder_result, bot_id, uid, False, 1)
                continue
            try:
                sent_ok = await send_payload(bot, uid, screen)
            except TelegramRetryAfter as exc:
                await db(
                    reminder_result,
                    bot_id,
                    uid,
                    False,
                    exc.retry_after,
                    media_sent=bool(getattr(exc, "media_sent", False)),
                )
                raise
            except (TimeoutError, TelegramNetworkError, TelegramServerError):
                return
            except (TelegramBadRequest, TelegramForbiddenError):
                continue
            if sent_ok:
                await db(reminder_result, bot_id, uid, True)
                if screen.invitation:
                    await db(record_exposure, bot_id, uid, *screen.invitation)

    async with create_telegram_bot(token).context() as bot:
        if owner_alerts.active:
            bot.session.middleware(owner_alerts.observe_request)
        configured = False
        connected = False
        while True:
            try:
                # Confirm startup through this runner's first real poll, then resume long polling.
                poll_timeout = await db(next_poll_timeout, bot_id, generation) if connected else 1
                try:
                    if not configured:
                        await bot.set_my_commands([BotCommand(command="start", description="Начать")])
                        configured = True
                    updates = await bot.get_updates(offset=offset, timeout=poll_timeout, request_timeout=poll_timeout + 8,
                                                    allowed_updates=["message", "callback_query", "my_chat_member"])
                except (TelegramNetworkError, TelegramServerError, TimeoutError) as exc:
                    if outages is None:
                        raise
                    outages.failed(key)
                    LOG.info("Funnel %s polling interrupted (%s), retrying in 5s", bot_id, type(exc).__name__)
                    connected = False
                    if await db(change_status, bot_id, generation, "network") is False:
                        return
                    await asyncio.sleep(5)
                    continue
                if await db(change_status, bot_id, generation, "online") is False:
                    return  # Removed or replaced while getUpdates was in flight.
                if outages is not None:
                    outages.resolved(key, confirmed=True)
                connected = True
                groups = {}
                for update in updates:
                    message = update.message or (update.callback_query.message if update.callback_query else None)
                    origin = message or getattr(update, "my_chat_member", None)
                    groups.setdefault(origin.chat.id if origin else 0, []).append(update)
                concurrency = asyncio.Semaphore(12)

                async def handle_group(items):
                    async with concurrency:
                        duplicates = Counter()
                        for update in items:
                            try:
                                query = update.callback_query
                                with owner_alerts.watch(query.id if query else None,
                                                        query.from_user.id if query else None,
                                                        query.data if query else None, update.update_id):
                                    duplicate_album = await handle(bot, update)
                                if duplicate_album:
                                    duplicates[(update.message.chat.id, duplicate_album)] += 1
                            except TelegramBadRequest as exc:
                                if update.callback_query and "message is not modified" not in str(exc).lower():
                                    LOG.warning("[PH-%s] Funnel %s callback failed · Telegram 400",
                                                update.update_id, bot_id, exc_info=True)
                            except TelegramForbiddenError:
                                continue
                        for (chat_id, _), count in duplicates.items():
                            with suppress(TelegramBadRequest, TelegramForbiddenError):
                                await bot.send_message(chat_id, duplicate_notice(count))

                if groups:
                    results = await asyncio.gather(*(handle_group(items) for items in groups.values()),
                                                   return_exceptions=True)
                    for result in results:
                        if isinstance(result, BaseException):
                            raise result
                    offset = updates[-1].update_id + 1
                    if not await db(persist_offset, bot_id, generation, offset):
                        return
                await deliver_outbox(bot, bot_id, generation, db)
                await send_reminders(bot)
                await deliver_broadcast(bot, bot_id, generation, db)
            except (TelegramUnauthorizedError, TelegramNotFound):
                if outages is not None:
                    outages.resolved(key, confirmed=False)
                LOG.exception("Funnel %s authentication failed", bot_id)
                await db(change_status, bot_id, generation, "invalid")
                return
            except TelegramConflictError:
                if outages is not None:
                    outages.resolved(key, confirmed=False)
                LOG.exception("Funnel %s polling conflict · Telegram 409", bot_id)
                connected = False
                await db(change_status, bot_id, generation, "conflict")
                await asyncio.sleep(30)
            except TelegramRetryAfter as exc:
                await asyncio.sleep(max(exc.retry_after, 1))
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if outages is not None:
                    outages.resolved(key, confirmed=False)
                LOG.warning("Bot %s request failed (%s)", bot_id, type(exc).__name__, exc_info=True)
                connected = False
                await db(change_status, bot_id, generation, "network")
                await asyncio.sleep(5)


def allocation_work():
    from autoresponder_models import ReplyLinkAutomation
    from db import TransitionChannel
    from offer_tool_links import slot_offers

    with session() as s:
        funnels = [(wid, bid) for model in (Funnel, ExtraFunnel)
                   for wid, bid in s.execute(select(model.worker_id, model.bot_id).where(model.bot_id.is_not(None)))]
        workers = {wid for wid, _ in funnels}
        workers.update(s.scalars(select(ReplyLinkAutomation.worker_id).where(ReplyLinkAutomation.enabled.is_(True))))
        workers.update(s.scalars(select(TransitionChannel.worker_id).where(TransitionChannel.auto_replace_enabled.is_(True))))
        eligible = []
        for worker_id in sorted(workers):
            slots, _ = active_slots(s, worker_id)
            by_offer = {}
            for slot, offer in slot_offers(s, slots).items():
                by_offer.setdefault(offer.id, set()).add(slot)
            eligible.extend((worker_id, offer_id, any(k.startswith(FUNNEL) for k in current) or len(current) > 1)
                            for offer_id, current in by_offer.items())
        return eligible, funnels


async def allocation_cycle(primary, db, failures):
    from offer_tool_links import notify_allocation_delay
    from time import monotonic

    await db(recover_created_invites)
    work, funnels = await db(allocation_work)
    active = {(worker_id, offer) for worker_id, offer, _ in work}
    for key in failures.keys() - active:
        failures.pop(key)
    for worker_id, offer, create_missing in work:
        key = worker_id, offer
        try:
            if create_missing:
                await provision(primary, worker_id, offer, db)
            pending = await db(reconcile_tools, worker_id, offer)
        except Exception as exc:
            LOG.warning("Allocation for worker %s failed (%s)", worker_id, type(exc).__name__)
            pending = True
        if pending:
            started = failures.setdefault(key, monotonic())
            if started is not None and monotonic() - started >= 300:
                await db(notify_allocation_delay, worker_id)
                failures[key] = None
        else:
            failures.pop(key, None)
    for worker_id in sorted({wid for wid, _ in funnels}):
        try:
            await db(check_worker_routes, worker_id)
        except Exception as exc:
            LOG.warning("Funnel status for worker %s failed (%s)", worker_id, type(exc).__name__)


async def manage_links(primary, db, stop):
    failures = {}
    while not stop.is_set():
        try:
            await allocation_cycle(primary, db, failures)
        except Exception as exc:
            LOG.warning("Funnel allocation scan failed (%s)", type(exc).__name__)
        await asyncio.sleep(3)


def _publish_heartbeat():
    publish_runner_heartbeat()
    FUNNEL_RUNTIME_HEARTBEAT_PATH.parent.mkdir(parents=True, exist_ok=True)
    FUNNEL_RUNTIME_HEARTBEAT_PATH.touch()


async def run(lock):
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop.set)
    slots = asyncio.Semaphore(4)

    async def db(fn, *args, **kwargs):
        async with slots:
            return await asyncio.to_thread(fn, *args, **kwargs)

    tasks = {}
    outages = PollingOutages(owner_alerts.active.enqueue) if owner_alerts.active else None
    next_heartbeat = 0.0
    async with create_telegram_bot(CFG.BOT_TOKEN).context() as primary:
        hub_url = None
        with suppress(Exception):
            hub_url = f"https://t.me/{(await primary.get_me(request_timeout=8)).username}?start=funnel"
        planner = asyncio.create_task(manage_links(primary, db, stop))
        try:
            while not stop.is_set():
                if lock is not None:
                    lock.execute(text("SELECT 1"))
                    lock.commit()
                try:
                    desired = await db(desired_bots)
                except Exception as exc:
                    LOG.warning("Funnel status scan failed (%s)", type(exc).__name__)
                    await asyncio.sleep(3)
                    continue
                for bot_id, (generation, task) in list(tasks.items()):
                    if bot_id not in desired or desired[bot_id][0] != generation or task.done():
                        task.cancel()
                        await asyncio.gather(task, return_exceptions=True)
                        del tasks[bot_id]
                if outages is not None:
                    outages.tick(desired)
                for bot_id, config in desired.items():
                    if bot_id not in tasks:
                        task = asyncio.create_task(poll_bot(bot_id, *config, db, hub_url, outages=outages))
                        tasks[bot_id] = (config[0], task)
                if loop.time() >= next_heartbeat:
                    next_heartbeat = loop.time() + 20
                    try:
                        await db(_publish_heartbeat)
                    except Exception as exc:
                        LOG.warning("Could not publish funnel heartbeat (%s)", type(exc).__name__)
                await asyncio.sleep(2)
        finally:
            planner.cancel()
            for _, task in tasks.values():
                task.cancel()
            await asyncio.gather(planner, *(task for _, task in tasks.values()), return_exceptions=True)


def missing_schema_items(target_engine=None) -> list[str]:
    import autoresponder_models
    import db as _db
    import funnel_models

    checked_engine = target_engine or engine
    inspector = sa_inspect(checked_engine)
    existing_tables = set(inspector.get_table_names())
    required = {
        funnel_models.Funnel.__tablename__, funnel_models.ExtraFunnel.__tablename__,
        funnel_models.FunnelTemplate.__tablename__,
        funnel_models.FunnelBot.__tablename__,
        funnel_models.FunnelViewer.__tablename__,
        funnel_models.FunnelExposure.__tablename__,
        funnel_models.FunnelContact.__tablename__,
        funnel_models.FunnelEvent.__tablename__,
        funnel_models.FunnelMedia.__tablename__,
        funnel_models.FunnelBroadcast.__tablename__,
        funnel_models.FunnelBroadcastDelivery.__tablename__,
        funnel_models.FunnelOutbox.__tablename__,
        funnel_models.ToolInviteAttempt.__tablename__,
        autoresponder_models.ReplyAccount.__tablename__,
        autoresponder_models.ReplyProfile.__tablename__,
        autoresponder_models.ReplyWorkerAccess.__tablename__,
        autoresponder_models.ReplyLinkAutomation.__tablename__,
        autoresponder_models.ReplyLinkJob.__tablename__,
        _db.Worker.__tablename__,
        _db.Offer.__tablename__,
        _db.WorkerOfferLink.__tablename__,
        _db.LinkPermission.__tablename__,
        _db.TransitionChannel.__tablename__,
        _db.TransitionJob.__tablename__,
        _db.WorkerNotification.__tablename__,
        _db.Lead.__tablename__,
        _db.LeadIngestEvent.__tablename__,
        _db.SubscriberParticipation.__tablename__,
        "settings",
    }
    missing: list[str] = []
    for table_name in sorted(required):
        if table_name not in existing_tables:
            missing.append(table_name)
            continue
        table = Base.metadata.tables.get(table_name)
        if table is not None:
            actual_cols = {column["name"] for column in inspector.get_columns(table_name)}
            expected_cols = {column.name for column in table.columns}
            missing_cols = sorted(expected_cols - actual_cols)
            if missing_cols:
                missing.append(f"{table_name} ({', '.join(missing_cols)})")
    return missing


def wait_for_schema(timeout_seconds: int = 60, *, target_engine=None, sleep_fn=None) -> None:
    import time

    sleeper = sleep_fn or time.sleep
    attempts = max(1, int(timeout_seconds))
    missing: list[str] = []
    for attempt in range(attempts):
        try:
            missing = missing_schema_items(target_engine)
        except Exception as exc:
            missing = [f"schema inspection failed ({type(exc).__name__}: {exc})"]
        if not missing:
            return
        if attempt + 1 < attempts:
            sleeper(1)
    summary = ", ".join(missing)
    LOG.error("Traffic schema is unavailable after waiting %ss; missing: %s", attempts, summary)
    raise RuntimeError(f"Traffic schema is unavailable: {summary}")


def main():
    # A restarted container must produce a fresh heartbeat before reporting ready.
    FUNNEL_RUNTIME_HEARTBEAT_PATH.unlink(missing_ok=True)
    # Traffic owns migrations. The runner may be started concurrently by the
    # local launcher, so it waits for Traffic to finish creating these tables.
    wait_for_schema(60)
    with leader() as lock:
        asyncio.run(run(lock))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    owner_alerts.install("Боты-воронки", CFG.BOT_TOKEN, CFG.ADMIN_IDS)
    try:
        main()
    except Exception:
        LOG.exception("Funnel runner stopped")
        raise
    finally:
        owner_alerts.shutdown()
