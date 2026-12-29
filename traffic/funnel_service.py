"""Funnel lifecycle, offer verification and reporting through the Hub ledger."""

from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from html import escape
import unicodedata
from types import SimpleNamespace
from zoneinfo import ZoneInfo

from sqlalchemy import case, exists, func, literal, or_, select, union_all, update

from db import (
    JoinRequestFact, Lead, LeadIngestEvent, Offer, OfferWorkerFinal, OfferWorkerFinalLead,
    OfferWorkerLinkLeadSource, OfferWorkerRateOverride, SubscriberParticipation, SubscriberProjectFinalLine,
    Setting, Worker, WorkerNotification, WorkerOfferLink, begin_sqlite_immediate, session,
)
from funnel_models import ExtraFunnel, bot_funnel, worker_funnels, Funnel, FunnelBot, FunnelExposure, FunnelOutbox, FunnelTemplate, FunnelViewer
from offer_tool_links import assignment, globally_enabled, live_bot, valid_link, worker_enabled
from platform_access import DESTINATION, policy


MAX_STAGE_PHRASES = 200
MAX_PHRASE_LENGTH = 200
STAGE_VARIANTS = 10
_RUNNER_HEARTBEAT_KEY = "funnel_runner_heartbeat"
_RUNNER_HEARTBEAT_TTL = 120


def unique_phrases(lines):
    """Keep the first spelling, ignoring blank lines, case and extra spaces."""
    seen = set()
    for raw in lines:
        phrase = raw.strip()
        key = unicodedata.normalize("NFC", " ".join(phrase.split())).casefold()
        if key and key not in seen:
            seen.add(key)
            yield phrase


def parse_phrases(value, previous=()):
    """Validate a whole batch before changing a stage, including appended batches."""
    lines = []
    for number, raw in enumerate(value.lstrip("\ufeff").splitlines(), 1):
        phrase = raw.strip()
        if not phrase:
            continue
        if len(phrase) > MAX_PHRASE_LENGTH:
            raise ValueError(f"Строка {number} · {len(phrase)} символов. Допустимо до {MAX_PHRASE_LENGTH}.")
        if any(ord(c) < 32 and c != "\t" for c in phrase):
            raise ValueError(f"В строке {number} есть служебные символы. Проверьте текст.")
        lines.append(phrase)
    if not lines:
        raise ValueError("Список пуст. Пришлите хотя бы одну фразу.")
    phrases = list(unique_phrases([*previous, *lines]))
    if len(phrases) > MAX_STAGE_PHRASES:
        raise ValueError(f"Получилось {len(phrases)} разных фраз. На этапе может быть до {MAX_STAGE_PHRASES}.")
    return phrases, len(previous) + len(lines) - len(phrases)


def stage_variants(bot_id, user_id, index, lines):
    # Stable across restarts and idempotent for an already shortened viewer snapshot.
    seed = f"{bot_id}:{user_id}:{index}:".encode()
    return sorted(unique_phrases(lines), key=lambda p: sha256(seed + p.encode()).digest())[:STAGE_VARIANTS]


def default_config():
    return {
        "intro": (
            "🎁 **Получение бесплатного видео**\n\n"
            "1️⃣ {offer_action} по ссылке ниже.\n{offer_link}{tasks_hint}"
        ),
        "intro_button": "🚀 К заданиям",
        "offer_button": "",
        "verify_button": "",
        "gate": "off",
        "stages": [
            {"text": (
                "Поставь лайк на комментарий, из которого узнал о канале, и напиши ответ:\n"
                "{comment}\n\n📸 Пришли один скриншот комментария. На нём должны быть видны твой ответ и лайк."
            ), "photos": 1, "phrases": ["скинули в шапке"]},
            {"text": (
                "Напиши 10 комментариев под видео в TikTok и поставь лайк на каждый свой комментарий.\n\n"
                "🔎 Что искать в TikTok:\n• «актау 2012 видео»\n• «пантераа»\n• «2брата и 2 сест»\n• «три подруги»\n\n"
                "📝 Варианты комментариев\n{comment}\n\n"
                "📸 Пришли 10 скриншотов. Можно одним альбомом. На каждом должен быть виден лайк."
            ), "photos": 10, "phrases": ["есть на что посмотреть в профиле"]},
            {"text": (
                "Найди 5 комментариев со словами «где найти?», «где посмотреть» или «скиньте». "
                "Ответь на них и лайкни свои ответы.\n\n"
                "📝 Варианты ответа\n{comment}\n\n"
                "📸 Пришли 5 скриншотов. На каждом должны быть видны ответ и лайк."
            ), "photos": 5, "phrases": ["не хуже, ищи в профиле"]},
        ],
        "final": (
            "🎉 **Все задания выполнены!**\n\n"
            "⏳ Проверка займет 1–2 часа.\n"
            "После проверки бот автоматически добавит тебя в канал."
        ),
        "reminder": "🔔 **Проверка доступа**\n\n{offer_action} по ссылке:\n{offer_link}",
        "success": "✓ Готово! Спасибо.",
        "delay": 60,
        "start_reminder": "⏳ **Доступ ещё открыт**\n\nНажми «{tasks_button}», чтобы начать.",
        "start_delay": 20,
        "screenshots_reminder": "⏳ **Осталось загрузить скриншоты**\n\nДоступ ещё открыт. Пришли скриншоты в этот чат.",
        "screenshots_delay": 30,
        "broadcast": "",
        "unique_photos": True,
        "photo_delay": 1,
    }


def template_payload(cfg):
    """Only the scenario is reusable. Destinations and broadcast drafts belong to one bot."""
    result = default_config()
    for key in result:
        if key != "broadcast" and key in cfg:
            result[key] = deepcopy(cfg[key])
    media = {k: v for k, v in cfg.get("media", {}).items() if k != "broadcast"}
    if media:
        result["media"] = media
    return result


def save_template(s, funnel):
    saved = s.get(FunnelTemplate, funnel.worker_id, with_for_update=True)
    if saved is None:
        saved = FunnelTemplate(worker_id=funnel.worker_id)
        s.add(saved)
    saved.config = template_payload(settings(funnel))
    s.flush()


def load_template(s, worker, saved):
    from traffic_link_policy import clean_funnel_config, funnel_known, funnel_permission

    if not saved:
        return default_config()
    cfg = template_payload(settings(saved))
    if not funnel_permission(s, worker).existing_allowed:
        cfg = clean_funnel_config(cfg, funnel_known(s, worker.id))
    return cfg


def apply_template(funnel, cfg):
    """Keep this bot's routing, draft, and per-screen buttons, or refuse an incompatible scenario."""
    current = funnel.config or {}
    if any(b["where"].isdigit() and int(b["where"]) > len(cfg["stages"]) for b in current.get("_buttons", [])):
        return False
    for key in (DESTINATION, "_buttons", "_external_links_removed_at", "custom_url", "broadcast"):
        if key in current:
            cfg[key] = current[key]
    if draft := current.get("media", {}).get("broadcast"):
        cfg.setdefault("media", {})["broadcast"] = draft
    funnel.config = cfg
    funnel.config_version += 1
    return True


def utcnow():
    return datetime.now(timezone.utc)


def publish_runner_heartbeat():
    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        row = s.scalar(select(Setting).where(Setting.key == _RUNNER_HEARTBEAT_KEY))
        value = str(int(utcnow().timestamp()))
        if row:
            row.value = value
        else:
            s.add(Setting(key=_RUNNER_HEARTBEAT_KEY, value=value))


def runner_status_tx(s):
    value = s.scalar(select(Setting.value).where(Setting.key == _RUNNER_HEARTBEAT_KEY))
    if not value or not value.isascii() or not value.isdecimal() or len(value) > 12:
        return "unknown"
    age = utcnow().timestamp() - int(value)
    return "online" if -10 <= age <= _RUNNER_HEARTBEAT_TTL else "offline"


def open_offers(s, worker_id=None):
    visible = policy(s, worker_id).condition(Offer.id)
    return list(s.scalars(select(Offer).where(Offer.is_open.is_(True), visible).order_by(Offer.id)))


def settings(funnel):
    cfg = {**default_config(), **deepcopy(funnel.config or {})}
    if cfg["success"] == "✓ Telegram подтвердил действие.":
        cfg["success"] = default_config()["success"]
    return cfg


def route(s, funnel, *, allocations=None):
    from offer_tool_links import funnel_offer, funnel_slot

    access = policy(s, funnel.worker_id)
    if not access.mode.links or not access.mode.funnels or (funnel.config or {}).get(DESTINATION):
        return None, None
    if funnel.auto:
        offer = funnel_offer(s, funnel)
        if not offer:
            return None, None
        if allocations is None:
            allocations = {}
        key = (funnel.worker_id, offer.id)
        if key not in allocations:
            allocations[key] = assignment(s, funnel.worker_id, offer)[0]
        link = allocations[key].get(funnel_slot(funnel))
        if not link:
            link = next((row for key in (funnel.manual_link_id, funnel.auto_link_id, funnel.restored_link_id)
                         if key and valid_link(row := s.get(WorkerOfferLink, key), funnel.worker_id, offer)), None)
        return offer, link
    link = s.get(WorkerOfferLink, funnel.manual_link_id) if funnel.manual_link_id else None
    offer = s.get(Offer, link.offer_id) if link else None
    if valid_link(link, funnel.worker_id, offer) and access.accepts(offer.id):
        return offer, link
    selected = s.get(Offer, funnel.target_offer_id) if funnel.target_offer_id else None
    return (selected, None) if selected and selected.is_open and selected.channel_id and access.accepts(selected.id) else (None, None)


def destination(s, funnel, viewer=None):
    """A personal URL never has an offer or invite ID in the ledger."""
    cfg = (viewer.config if viewer else funnel.config) or {}
    url = cfg.get(DESTINATION)
    if url:
        rights = policy(s, funnel.worker_id).mode
        if not rights.own or not rights.funnels:
            return None, None
        return (SimpleNamespace(id=None, title="Своя ссылка", billing_basis="external"),
                SimpleNamespace(id=None, invite_link=url))
    return viewer_route(s, funnel, viewer) if viewer else route(s, funnel)


def available(s, funnel, identity):
    return bool(
        funnel and identity and funnel.bot_id == identity.bot_id and funnel.enabled
        and identity.status in {"starting", "online", "network"}
        and worker_enabled(s.get(Worker, funnel.worker_id)) and globally_enabled(s)
        and policy(s, funnel.worker_id).mode.funnels
    )


def viewer_offer_id(s, viewer):
    if viewer.offer_id is not None:
        return viewer.offer_id
    link = s.get(WorkerOfferLink, viewer.reminder_link_id) if viewer.reminder_link_id else None
    if link:
        return link.offer_id
    return s.scalar(select(WorkerOfferLink.offer_id).join(FunnelExposure, FunnelExposure.link_id == WorkerOfferLink.id)
                    .where(FunnelExposure.bot_id == viewer.bot_id, FunnelExposure.user_id == viewer.user_id)
                    .order_by(FunnelExposure.shown_at, FunnelExposure.link_id).limit(1))


def viewer_route(s, funnel, viewer):
    from offer_tool_links import active_links

    source = viewer_offer_id(s, viewer)
    access = policy(s, funnel.worker_id)
    if not access.mode.links or source is not None and not access.accepts(source):
        return None, None
    if source is None:
        return route(s, funnel)
    offer = s.get(Offer, source)
    previous_id = viewer.assigned_link_id or viewer.reminder_link_id
    previous = s.get(WorkerOfferLink, previous_id) if previous_id else None
    if valid_link(previous, funnel.worker_id, offer):
        return offer, previous
    if offer and offer.is_open:
        if viewer.assigned_link_id is None:
            exposed = s.scalars(select(WorkerOfferLink).join(FunnelExposure).where(
                FunnelExposure.bot_id == viewer.bot_id, FunnelExposure.user_id == viewer.user_id,
                WorkerOfferLink.offer_id == source, WorkerOfferLink.worker_id == funnel.worker_id,
            ).order_by(FunnelExposure.shown_at.desc(), WorkerOfferLink.id.desc()))
            recovered = next((row for row in exposed if valid_link(row, funnel.worker_id, offer)), None)
            if recovered:
                return offer, recovered
        current, link = route(s, funnel)
        if current and current.id == source and link:
            return current, link
        return offer, next((row for row in active_links(s, funnel.worker_id, offer)
                            if valid_link(row, funnel.worker_id, offer)), None)
    return offer, None


def save_identity(tg_id, bot_id, username, ciphertext, expected_generation, *, target_bot_id=None, add=False):
    from notifier_control import read_control_tx

    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        worker = s.scalar(select(Worker).where(Worker.tg_id == tg_id).with_for_update())
        if not worker_enabled(worker) or not globally_enabled(s):
            return "Подключение сейчас недоступно."
        roots = worker_funnels(s, worker.id, lock=True)
        mode = policy(s, worker.id).mode
        if not mode.funnels:
            return "Подключение сейчас недоступно."
        count = sum(bool(item.bot_id) for item in roots)
        if mode.limit and count >= mode.limit and (add or not roots or not roots[0].bot_id and target_bot_id is None):
            return f"Достигнут лимит подключённых ботов · {mode.limit}."
        funnel = roots[0] if roots else None
        if funnel and not funnel.enabled:
            return "Доступ к воронке закрыт."
        if target_bot_id is not None:
            funnel = next((item for item in roots if item.bot_id == target_bot_id), None)
            if not funnel:
                return "Бот уже отвязан. Откройте список заново."
        if add and roots:
            if any(item.bot_id == bot_id for item in roots):
                return "Бот уже подключён. Для обновления токена откройте его карточку."
            # The root is also the worker-wide permissions row. Reuse it after removal.
            if funnel.bot_id:
                funnel = ExtraFunnel(worker_id=worker.id, generation=0)
        if (funnel.generation if funnel and not add else 0) != expected_generation:
            return "Карточка изменилась. Откройте её заново."
        if int(read_control_tx(s).get("bot_id") or 0) == bot_id:
            return "Этот бот уже используется в Proxima Hub."
        existing = s.get(FunnelBot, bot_id)
        if existing and (existing.worker_id != worker.id or any(
                item.bot_id == bot_id and item is not funnel for item in roots)):
            return "Этот бот уже используется в Proxima Hub."
        if not funnel:
            funnel = Funnel(worker_id=worker.id)
        if funnel not in s:
            s.add(funnel)
            s.flush()
        old = live_bot(s, funnel)
        if not old and not funnel.config:
            funnel.config = load_template(s, worker, s.get(FunnelTemplate, worker.id))
        epoch = int(s.scalar(select(Setting.value).where(Setting.key == f"funnel_epoch:{bot_id}")) or 0)
        if epoch:
            funnel.config_version = max(funnel.config_version, epoch + 1)
        if not old and mode.own and not funnel.target_offer_id and not funnel.manual_link_id:
            # A new bot with an external option should wait for an explicit choice.
            funnel.auto = False
        if old and old.bot_id != bot_id:
            stored_link_id = funnel.auto_link_id if funnel.auto else funnel.manual_link_id
            link = s.get(WorkerOfferLink, stored_link_id) if stored_link_id else None
            offer = s.get(Offer, link.offer_id) if link else None
            funnel.restored_link_id = link.id if valid_link(link, worker.id, offer) else None
            old.status, old.ciphertext = "archived", ""
            cancel_reminders(s, old.bot_id)
        if existing is None:
            existing = FunnelBot(bot_id=bot_id, worker_id=worker.id)
            s.add(existing)
        existing.username, existing.ciphertext, existing.status = username, ciphertext, "starting"
        funnel.bot_id = bot_id
        funnel.generation = max([epoch, funnel.generation, *(item.generation for item in roots)]) + 1
        funnel.route_status = ""
    return None


def remove_bot(s, funnel):
    identity = s.get(FunnelBot, funnel.bot_id, with_for_update=True)
    if not identity or identity.worker_id != funnel.worker_id:
        return False
    # Retain a revision floor only, so an old poll or confirmation cannot act on a reconnected ID.
    key = f"funnel_epoch:{identity.bot_id}"
    epoch = s.scalar(select(Setting).where(Setting.key == key).with_for_update())
    if epoch is None:
        epoch = Setting(key=key)
        s.add(epoch)
    epoch.value = str(max(funnel.generation, funnel.config_version))
    s.delete(identity)  # FK cascades remove only this bot's viewers, queues, broadcasts and events.
    if isinstance(funnel, ExtraFunnel):
        s.delete(funnel)
    else:
        funnel.bot_id = None
        funnel.generation += 1
        funnel.config_version += 1
        funnel.config = {}
        funnel.paused, funnel.auto, funnel.route_status = False, True, ""
        funnel.target_offer_id = funnel.manual_link_id = funnel.auto_link_id = funnel.restored_link_id = None
    return True


def cancel_reminders(s, bot_id):
    if bot_id:
        s.execute(
            update(FunnelViewer)
            .where(FunnelViewer.bot_id == bot_id, FunnelViewer.reminder_at.is_not(None))
            .values(reminder_at=None, reminder_kind="", reminder_stage=-1, reminder_media_sent=False)
            .execution_options(synchronize_session="fetch")
        )
        s.execute(
            update(FunnelOutbox)
            .where(FunnelOutbox.bot_id == bot_id, FunnelOutbox.status.in_(("pending", "claimed", "retry")))
            .values(status="superseded", retry_at=None)
            .execution_options(synchronize_session="fetch")
        )


def change_status(bot_id, generation, status):
    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        identity = s.get(FunnelBot, bot_id)
        if not identity:
            return False
        funnel = bot_funnel(s, identity, lock=True)
        if not funnel or funnel.bot_id != bot_id or funnel.generation != generation:
            return False
        if identity.status == status:
            return True
        identity.status = status
        if status == "invalid":
            cancel_reminders(s, bot_id)
            worker = s.get(Worker, funnel.worker_id)
            s.add(WorkerNotification(
                worker_id=worker.id, tg_id=worker.tg_id, category=f"funnel_invalid:{bot_id}:{generation}",
                text=(
                    f"🚨 <b>Бот @{escape(identity.username)} недоступен</b>\n\n"
                    "Telegram отклонил токен. Бот мог быть удалён или токен мог быть отозван. "
                    "Создайте бота через @BotFather с технического аккаунта или получите новый токен "
                    "для этого бота. Откройте карточку и отправьте токен там.\n\n"
                    "Тексты, этапы и статистика сохранены."
                ), parse_mode="HTML",
            ))
        return True


def check_route_status(worker_id, bot_id=None):
    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        worker = s.get(Worker, worker_id, with_for_update=True)
        if not worker_enabled(worker):
            return
        funnel = (bot_funnel(s, s.get(FunnelBot, bot_id), lock=True) if bot_id
                  else s.get(Funnel, worker_id, with_for_update=True))
        if not funnel or funnel.worker_id != worker_id:
            return
        _check_funnel_route(s, worker, funnel, {})


def check_worker_routes(worker_id):
    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        worker = s.get(Worker, worker_id, with_for_update=True)
        if not worker_enabled(worker):
            return
        allocations = {}
        for funnel in worker_funnels(s, worker_id, lock=True):
            if funnel.bot_id:
                _check_funnel_route(s, worker, funnel, allocations)


def _check_funnel_route(s, worker, funnel, allocations):
    worker_id = worker.id
    identity = live_bot(s, funnel)
    if not available(s, funnel, identity) or funnel.paused:
        return
    if (funnel.config or {}).get(DESTINATION) or not policy(s, worker_id).mode.links:
        funnel.route_status = "external" if destination(s, funnel)[1] else "inactive"
        return
    offer, link = route(s, funnel, allocations=allocations)
    current = "active" if link else ("link" if offer else "offer")
    if funnel.auto and link and funnel.target_offer_id and funnel.target_offer_id != offer.id:
        # Keep the installed fallback when a previously closed offer reopens.
        funnel.target_offer_id = offer.id
    if funnel.auto and link and funnel.auto_link_id != link.id:
        previous_link = s.get(WorkerOfferLink, funnel.auto_link_id) if funnel.auto_link_id else None
        funnel.auto_link_id = link.id
        selected = s.get(WorkerOfferLink, funnel.manual_link_id) if funnel.manual_link_id else None
        if selected and selected.offer_id != offer.id:
            funnel.manual_link_id = None
        if previous_link and previous_link.offer_id != offer.id:
            s.add(WorkerNotification(
                worker_id=worker.id, tg_id=worker.tg_id, category=f"funnel_offer_changed:{offer.id}:{identity.bot_id}:{funnel.generation}",
                text=f"Ссылка воронки @{identity.username} обновлена. Текущий оффер: {offer.title}",
            ))
    if funnel.restored_link_id:
        restored = s.get(WorkerOfferLink, funnel.restored_link_id)
        previous = s.get(Offer, restored.offer_id) if restored else None
        if not valid_link(restored, worker_id, previous) or (offer and offer.id != previous.id):
            funnel.restored_link_id = None
    previous = funnel.route_status
    if previous == current:
        return
    funnel.route_status = current
    if previous != "active" or link:
        return
    s.add(WorkerNotification(
        worker_id=worker.id, tg_id=worker.tg_id, category=f"funnel_link_required:{identity.bot_id}",
        text=f"Выдача в боте-воронке @{identity.username} приостановлена. Откройте карточку и выберите действующую ссылку открытого оффера.",
    ))


def trusted_bot_urls(s, worker_id, urls):
    from urllib.parse import urlsplit

    names = {"/" + identity.username.casefold() for funnel in worker_funnels(s, worker_id)
             if available(s, funnel, identity := live_bot(s, funnel))}
    result = set()
    for url in urls:
        try:
            parsed = urlsplit(url)
        except ValueError:
            continue
        if parsed.scheme in {"http", "https"} and parsed.netloc.casefold() == "t.me" and parsed.path.casefold() in names:
            result.add(url)
    return result


def key_for_link(link_text, code, link):
    filters = [link_text == link.invite_link]
    if link.invite_code:
        filters.append(code == link.invite_code)
    return or_(*filters)


def _after_exposure(s, event_at, shown_at):
    if s.get_bind().dialect.name == "sqlite":
        # SQLite server defaults can omit fractions while bound datetimes
        # always include them. A lead in the same second must still match.
        return func.datetime(event_at) >= func.datetime(shown_at)
    return event_at >= shown_at


def present(s, viewer, offer, link, shown_at):
    if offer.billing_basis == "subscriber":
        match = select(SubscriberParticipation.id).where(
            SubscriberParticipation.offer_id == offer.id, SubscriberParticipation.user_tg_id == viewer,
            SubscriberParticipation.current_worker_offer_link_id == link.id,
            SubscriberParticipation.current_worker_id == link.worker_id,
            SubscriberParticipation.is_present.is_(True),
            _after_exposure(s, SubscriberParticipation.current_joined_at, shown_at),
        )
        return bool(s.scalar(select(exists(match))))
    counted = select(Lead.id).where(
        Lead.offer_id == offer.id, Lead.worker_id == link.worker_id, Lead.user_tg_id == viewer,
        _after_exposure(s, func.coalesce(Lead.attribution_observed_at, Lead.created_at), shown_at),
        key_for_link(Lead.invited_by_link, Lead.invited_by_code, link),
    )
    evidence = [exists(select(model.user_tg_id).where(
        model.source_channel_id == offer.channel_id, model.user_tg_id == viewer,
        _after_exposure(s, model.event_at, shown_at),
        key_for_link(model.invite_link, model.invite_code, link),
    )) for model in (LeadIngestEvent, JoinRequestFact)]
    return bool(s.scalar(select(or_(exists(counted), *evidence))))


def offer_action_done(s, bot_id, user_id, offer):
    rows = s.execute(
        select(FunnelExposure, WorkerOfferLink)
        .join(WorkerOfferLink, WorkerOfferLink.id == FunnelExposure.link_id)
        .where(
            FunnelExposure.bot_id == bot_id,
            FunnelExposure.user_id == user_id,
            WorkerOfferLink.offer_id == offer.id,
        )
    ).all()
    return any(present(s, user_id, offer, exposed_link, exposure.shown_at) for exposure, exposed_link in rows)


def funnel_conversion_time(s, model, observed_at, cutoff=None, *, bot_id=None):
    def shown(event_at, evidence=None):
        criteria = [
            WorkerOfferLink.offer_id == model.offer_id, WorkerOfferLink.worker_id == model.worker_id,
            or_(model.invited_by_link == WorkerOfferLink.invite_link,
                (WorkerOfferLink.invite_code != "") & (model.invited_by_code == WorkerOfferLink.invite_code)),
            FunnelBot.worker_id == model.worker_id, FunnelExposure.user_id == model.user_tg_id,
            _after_exposure(s, event_at, FunnelExposure.shown_at),
        ]
        if bot_id is not None:
            criteria.append(FunnelExposure.bot_id == bot_id)
        correlate = [model]
        if evidence is not None:
            criteria.append(or_(evidence.invite_link == WorkerOfferLink.invite_link,
                               (WorkerOfferLink.invite_code != "") & (evidence.invite_code == WorkerOfferLink.invite_code)))
            correlate.append(evidence)
        return exists(select(1).select_from(WorkerOfferLink)
                      .join(FunnelExposure, FunnelExposure.link_id == WorkerOfferLink.id)
                      .join(FunnelBot, FunnelBot.bot_id == FunnelExposure.bot_id)
                      .where(*criteria).correlate(*correlate))

    def eligible_time(event_at):
        return event_at <= cutoff if cutoff is not None else literal(True)

    candidates = [select(case((shown(observed_at) & eligible_time(observed_at), observed_at)).label("event_at"))
                  .correlate(model)]
    for evidence in (JoinRequestFact, LeadIngestEvent):
        stamp = evidence.event_at
        candidates.append(select(func.min(stamp).label("event_at")).select_from(evidence)
                          .join(Offer, Offer.channel_id == evidence.source_channel_id)
                          .where(Offer.id == model.offer_id, evidence.user_tg_id == model.user_tg_id,
                                 stamp >= Offer.start_at, eligible_time(stamp), shown(stamp, evidence))
                          .correlate(model))
    events = union_all(*candidates).subquery()
    return select(func.min(events.c.event_at)).scalar_subquery()


def _requests_fact(s, worker_id, offer_id=None, *, bot_id=None):
    def finalized(model):
        return exists(select(OfferWorkerFinal.id).where(
            OfferWorkerFinal.offer_id == model.offer_id, OfferWorkerFinal.worker_id == worker_id,
            OfferWorkerFinal.snapshot_complete.is_(True),
        ).correlate(model))

    counted = select(Lead.offer_id, Lead.invited_by_link.label("link_url"), Lead.invited_by_code.label("link_code"),
                     funnel_conversion_time(s, Lead, func.coalesce(Lead.attribution_observed_at, Lead.created_at), bot_id=bot_id).label("event_at"),
                     literal(0).label("final_cents")).where(Lead.worker_id == worker_id, ~finalized(Lead))
    frozen = OfferWorkerFinalLead
    revised_source = exists(select(OfferWorkerLinkLeadSource.id).where(
        OfferWorkerLinkLeadSource.offer_id == frozen.offer_id, OfferWorkerLinkLeadSource.worker_id == worker_id,
        OfferWorkerLinkLeadSource.source_url == frozen.invited_by_link,
    ))
    price = func.coalesce(OfferWorkerRateOverride.rate_uah, frozen.worker_price_uah)
    finalized_at = select(OfferWorkerFinal.created_at).where(
        OfferWorkerFinal.offer_id == frozen.offer_id, OfferWorkerFinal.worker_id == frozen.worker_id,
    ).correlate(frozen).scalar_subquery()
    captured = frozen.funnel_conversion_at
    if bot_id is not None:
        captured = case((captured.is_not(None),
                         funnel_conversion_time(s, frozen, captured, cutoff=captured, bot_id=bot_id)))
    converted_at = case(
        (frozen.attribution_observed_at.is_not(None), captured),
        else_=funnel_conversion_time(s, frozen, frozen.created_at, cutoff=finalized_at, bot_id=bot_id),
    )
    historical = select(
        frozen.offer_id, frozen.invited_by_link, frozen.invited_by_code, converted_at,
        case((revised_source | (price < 0), 0), else_=price),
    ).outerjoin(OfferWorkerRateOverride, (OfferWorkerRateOverride.offer_id == frozen.offer_id)
                & (OfferWorkerRateOverride.worker_id == worker_id)).where(
        frozen.worker_id == worker_id, finalized(frozen),
    )
    if offer_id is not None:
        counted = counted.where(Lead.offer_id == offer_id)
        historical = historical.where(frozen.offer_id == offer_id)
    combined = union_all(counted, historical).subquery()
    return select(combined).where(combined.c.event_at.is_not(None)).subquery()


def _today_kyiv():
    timezone_kyiv = ZoneInfo("Europe/Kyiv")
    return utcnow().astimezone(timezone_kyiv).replace(hour=0, minute=0, second=0, microsecond=0)


PERIODS = {1: "Сегодня", 7: "7 дней", 30: "30 дней"}


def period_buttons(prefix, current, suffix=""):
    return tuple((("✓ " if n == current else "") + label, f"{prefix}:{n}{suffix}")
                 for n, label in PERIODS.items())


@dataclass(frozen=True)
class FunnelCohort:
    starts: int = 0
    entered: int = 0
    finished: int = 0
    shown: int = 0
    confirmed: int = 0
    external: int = 0

    def share(self, count):
        return f"{count * 100 / self.starts:.1f}%".replace(".", ",") if self.starts else "—"

    def rows(self):
        return [(label, count, self.share(count)) for label, count in (
            ("Запустили", self.starts), ("Продолжили", self.entered),
            ("Завершили этапы", self.finished), ("Получили ссылку", self.shown),
            ("Прошли проверку", self.confirmed),
        )]


def _cohort_since(days):
    if days not in PERIODS:
        raise ValueError("Unsupported period")
    return (_today_kyiv() - timedelta(days=days - 1)).astimezone(timezone.utc)


def unfinished_by_stage(s, worker_id, bot_id, days):
    """Group unfinished visitors by position in their own frozen sequence."""
    return s.execute(select(FunnelViewer.stage, func.count()).join_from(
        FunnelViewer, FunnelBot, FunnelViewer.bot_id == FunnelBot.bot_id,
    ).where(
        FunnelBot.worker_id == worker_id, FunnelViewer.bot_id == bot_id, FunnelViewer.test.is_(False),
        FunnelViewer.started_at >= _cohort_since(days), FunnelViewer.entered_at.is_not(None),
        FunnelViewer.finished_at.is_(None), FunnelViewer.stage >= 0,
    ).group_by(FunnelViewer.stage).order_by(FunnelViewer.stage)).all()


def cohort_metrics(s, worker_id, bot_ids, days):
    """Count each non-test viewer once per bot, even after several link changes."""
    since = _cohort_since(days)
    if not bot_ids:
        return {}
    exposure = select(1).select_from(FunnelExposure).where(
        FunnelExposure.bot_id == FunnelViewer.bot_id,
        FunnelExposure.user_id == FunnelViewer.user_id,
    ).correlate(FunnelViewer)
    query = select(
        FunnelViewer.bot_id, func.count(), func.count(FunnelViewer.entered_at),
        func.count(FunnelViewer.finished_at), func.count(case((or_(exists(exposure),
            FunnelViewer.config["_external_shown"].as_boolean().is_(True)), 1))),
        func.count(case((exists(exposure.where(FunnelExposure.confirmed_at.is_not(None))), 1))),
        func.count(FunnelViewer.config[DESTINATION].as_string()),
    ).join_from(FunnelViewer, FunnelBot, FunnelViewer.bot_id == FunnelBot.bot_id).where(
        FunnelViewer.bot_id.in_(bot_ids), FunnelViewer.test.is_(False),
        FunnelViewer.started_at >= since,
    ).group_by(FunnelViewer.bot_id)
    if worker_id is not None:
        query = query.where(FunnelBot.worker_id == worker_id)
    return {bot_id: FunnelCohort(*counts) for bot_id, *counts in s.execute(query)}


def report(s, worker_id, *, bot_id=None):
    today = _today_kyiv()
    since = (today.astimezone(timezone.utc), (today - timedelta(days=6)).astimezone(timezone.utc))

    def periods(field):
        return [func.count(case((_after_exposure(s, field, start), 1))) for start in since] + [func.count(field)]

    fields = {
        "Запустили": FunnelViewer.started_at, "Продолжили": FunnelViewer.entered_at,
        "Завершили этапы": FunnelViewer.finished_at, "Получили напоминание": FunnelViewer.reminder_sent_at,
    }
    totals = s.execute(select(*(col for field in fields.values() for col in periods(field)))
                       .select_from(FunnelViewer).join(FunnelBot, FunnelViewer.bot_id == FunnelBot.bot_id)
                       .where(FunnelBot.worker_id == worker_id, FunnelViewer.test.is_(False),
                              FunnelBot.bot_id == bot_id if bot_id is not None else True)).one()
    counts = {label: list(totals[i:i + 3]) for i, label in zip(range(0, len(totals), 3), fields)}
    exposure = select(FunnelExposure).join(FunnelBot, FunnelExposure.bot_id == FunnelBot.bot_id).where(
        FunnelBot.worker_id == worker_id, FunnelBot.bot_id == bot_id if bot_id is not None else True,
        FunnelExposure.link_id == WorkerOfferLink.id,
    )
    requests = _requests_fact(s, worker_id, bot_id=bot_id)
    counts["Заявки по показанной ссылке"] = list(s.execute(select(*periods(requests.c.event_at))).one())
    for model, linked, event_at, label in (
        (SubscriberParticipation, SubscriberParticipation.current_worker_offer_link_id,
         SubscriberParticipation.current_joined_at, "Подписчики сейчас"),
        (SubscriberProjectFinalLine, SubscriberProjectFinalLine.worker_offer_link_id,
         SubscriberProjectFinalLine.joined_at, "Подписчики после сверки"),
    ):
        query = select(*periods(event_at)).select_from(model).where(exists(
            exposure.where(FunnelExposure.user_id == model.user_tg_id,
                           _after_exposure(s, event_at, FunnelExposure.shown_at))
            .correlate(model, WorkerOfferLink)
        )).where(WorkerOfferLink.id == linked, WorkerOfferLink.worker_id == worker_id)
        if model is SubscriberParticipation:
            query = query.join(Offer, model.offer_id == Offer.id).where(Offer.is_open.is_(True), model.is_present.is_(True))
        counts[label] = list(s.execute(query).one())
    return counts


def report_days(s, worker_id, length, *, bot_id=None, offset=0):
    today = _today_kyiv()
    requests = _requests_fact(s, worker_id, bot_id=bot_id)
    dates = [today - timedelta(days=day) for day in range(offset, offset + length)]
    start_windows = [day.astimezone(timezone.utc) for day in dates]
    end_windows = [(day + timedelta(days=1)).astimezone(timezone.utc) for day in dates]

    def windows(field):
        return [func.count(case((_after_exposure(s, field, start) & ~_after_exposure(s, field, end), 1)))
                for start, end in zip(start_windows, end_windows)]

    requests_per_day = s.execute(select(*windows(requests.c.event_at)).select_from(requests)).one()
    starts = s.execute(select(*windows(FunnelViewer.started_at)).select_from(FunnelViewer).join(
        FunnelBot, FunnelViewer.bot_id == FunnelBot.bot_id,
    ).where(FunnelBot.worker_id == worker_id, FunnelBot.bot_id == bot_id if bot_id is not None else True, FunnelViewer.test.is_(False))).one()
    return zip(dates, starts, requests_per_day)


def report_offers(s, worker_id, page=0, *, offer_id=None, bot_id=None):
    exposure = select(1).select_from(FunnelExposure).join(FunnelBot).join(
        WorkerOfferLink, WorkerOfferLink.id == FunnelExposure.link_id,
    ).where(FunnelBot.worker_id == worker_id, FunnelBot.bot_id == bot_id if bot_id is not None else True, WorkerOfferLink.worker_id == worker_id,
            WorkerOfferLink.offer_id == Offer.id).correlate(Offer)
    query = select(Offer).where(exists(exposure), policy(s, worker_id).condition(Offer.id))
    if offer_id is not None:
        return list(s.scalars(query.where(Offer.id == offer_id)))
    return list(s.scalars(query.order_by(Offer.id.desc()).offset(page * 8).limit(9)))


def report_subscriber_links(s, worker_id, offer_id, *, bot_id=None):
    current = SubscriberParticipation
    final = SubscriberProjectFinalLine
    for model, link, when, amount, closed in (
        (current, current.current_worker_offer_link_id, current.current_joined_at, literal(0), False),
        (final, final.worker_offer_link_id, final.joined_at, final.amount_cents, True),
    ):
        shown = exists(select(1).select_from(FunnelExposure).join(FunnelBot).where(
            FunnelBot.worker_id == worker_id, FunnelBot.bot_id == bot_id if bot_id is not None else True, FunnelExposure.link_id == link,
            FunnelExposure.user_id == model.user_tg_id,
            _after_exposure(s, when, FunnelExposure.shown_at),
        ).correlate(model))
        rows = select(link.label("link_id"), func.count(), func.sum(amount)).select_from(model).where(
            model.offer_id == offer_id, shown,
        ).group_by(link)
        if not closed:
            rows = rows.join(Offer, Offer.id == model.offer_id).where(
                Offer.is_open.is_(True), current.current_worker_id == worker_id, current.is_present.is_(True),
            )
        else:
            rows = rows.where(final.worker_id == worker_id)
        yield from s.execute(rows)


def offer_breakdown(s, worker_id, offer, *, bot_id=None):
    links = list(s.scalars(select(WorkerOfferLink).where(
        WorkerOfferLink.worker_id == worker_id, WorkerOfferLink.offer_id == offer.id,
    ).order_by(WorkerOfferLink.id)))
    names = {link.id: link.link_name for link in links}
    by_url = {link.invite_link: link.id for link in links}
    by_code = {link.invite_code: link.id for link in links if link.invite_code}
    if offer.billing_basis == "subscriber":
        rows = report_subscriber_links(s, worker_id, offer.id, bot_id=bot_id)
    else:
        requests = _requests_fact(s, worker_id, offer.id, bot_id=bot_id)
        grouped = s.execute(select(requests.c.link_url, requests.c.link_code, func.count(),
                                   func.sum(requests.c.final_cents)).where(requests.c.offer_id == offer.id)
                            .group_by(requests.c.link_url, requests.c.link_code))
        rows = ((by_url.get(url) or by_code.get(code), count, amount) for url, code, count, amount in grouped)
    totals = {}
    for link_id, count, amount in rows:
        previous_count, previous_amount = totals.get(link_id, (0, 0))
        totals[link_id] = (previous_count + count, previous_amount + int(amount or 0))
    return [(names.get(link_id, "Историческая ссылка"), count, amount)
            for link_id, (count, amount) in sorted(totals.items(), key=lambda row: row[0] or 0)]
