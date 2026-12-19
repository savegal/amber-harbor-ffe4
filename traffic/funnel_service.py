"""Funnel lifecycle, offer verification and reporting through the Hub ledger."""

from copy import deepcopy
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from html import escape
import unicodedata
from zoneinfo import ZoneInfo

from sqlalchemy import case, exists, func, literal, or_, select, union_all, update

from db import (
    JoinRequestFact, Lead, LeadIngestEvent, Offer, OfferWorkerFinal, OfferWorkerFinalLead,
    OfferWorkerLinkLeadSource, OfferWorkerRateOverride, SubscriberParticipation, SubscriberProjectFinalLine,
    Worker, WorkerNotification, WorkerOfferLink, begin_sqlite_immediate, session,
)
from funnel_models import Funnel, FunnelBot, FunnelExposure, FunnelOutbox, FunnelTemplate, FunnelViewer
from offer_tool_links import FUNNEL, assignment, globally_enabled, live_bot, valid_link, worker_enabled


MAX_STAGE_PHRASES = 200
MAX_PHRASE_LENGTH = 200
STAGE_VARIANTS = 10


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


def utcnow():
    return datetime.now(timezone.utc)


def open_offers(s):
    return list(s.scalars(select(Offer).where(Offer.is_open.is_(True)).order_by(Offer.id)))


def settings(funnel):
    cfg = {**default_config(), **deepcopy(funnel.config or {})}
    if cfg["success"] == "✓ Telegram подтвердил действие.":
        cfg["success"] = default_config()["success"]
    return cfg


def route(s, funnel):
    from offer_tool_links import funnel_offer

    if funnel.auto:
        offer = funnel_offer(s, funnel)
        if not offer:
            return None, None
        link = assignment(s, funnel.worker_id, offer)[0].get(FUNNEL)
        if not link:
            link = next((row for key in (funnel.manual_link_id, funnel.auto_link_id, funnel.restored_link_id)
                         if key and valid_link(row := s.get(WorkerOfferLink, key), funnel.worker_id, offer)), None)
        return offer, link
    link = s.get(WorkerOfferLink, funnel.manual_link_id) if funnel.manual_link_id else None
    offer = s.get(Offer, link.offer_id) if link else None
    return (offer, link) if valid_link(link, funnel.worker_id, offer) else (None, None)


def available(s, funnel, identity):
    return bool(
        funnel and identity and funnel.bot_id == identity.bot_id and funnel.enabled
        and identity.status in {"starting", "online", "network"}
        and worker_enabled(s.get(Worker, funnel.worker_id)) and globally_enabled(s)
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


def save_identity(tg_id, bot_id, username, ciphertext, expected_generation):
    from notifier_control import read_control_tx

    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        worker = s.scalar(select(Worker).where(Worker.tg_id == tg_id).with_for_update())
        if not worker_enabled(worker) or not globally_enabled(s):
            return "Подключение сейчас недоступно."
        funnel = s.get(Funnel, worker.id)
        if funnel and not funnel.enabled:
            return "Доступ к воронке закрыт."
        if (funnel.generation if funnel else 0) != expected_generation:
            return "Карточка изменилась. Откройте её заново."
        if int(read_control_tx(s).get("bot_id") or 0) == bot_id:
            return "Этот бот уже используется в Proxima Hub."
        existing = s.get(FunnelBot, bot_id)
        if existing and existing.worker_id != worker.id:
            return "Этот бот уже используется в Proxima Hub."
        if not funnel:
            funnel = Funnel(worker_id=worker.id, config=default_config())
            s.add(funnel)
            s.flush()
        old = live_bot(s, funnel)
        if old and old.bot_id != bot_id:
            stored_link_id = funnel.auto_link_id if funnel.auto else funnel.manual_link_id
            link = s.get(WorkerOfferLink, stored_link_id) if stored_link_id else None
            offer = s.get(Offer, link.offer_id) if link else None
            funnel.restored_link_id = link.id if valid_link(link, worker.id, offer) else None
            old.status, old.ciphertext = "archived", ""
            cancel_reminders(s, old.bot_id)
        if not old or old.bot_id != bot_id:
            saved = s.get(FunnelTemplate, worker.id)
            if saved:
                funnel.config = deepcopy(saved.config)
                funnel.config_version += 1
        if existing is None:
            existing = FunnelBot(bot_id=bot_id, worker_id=worker.id)
            s.add(existing)
        existing.username, existing.ciphertext, existing.status = username, ciphertext, "starting"
        funnel.bot_id = bot_id
        funnel.generation += 1
        funnel.route_status = ""
    return None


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
            return
        funnel = s.scalar(select(Funnel).where(Funnel.worker_id == identity.worker_id).with_for_update())
        if not funnel or funnel.bot_id != bot_id or funnel.generation != generation or identity.status == status:
            return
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


def check_route_status(worker_id):
    with session() as s, s.begin():
        begin_sqlite_immediate(s)
        worker = s.get(Worker, worker_id, with_for_update=True)
        if not worker_enabled(worker):
            return
        funnel = s.scalar(select(Funnel).where(Funnel.worker_id == worker_id).with_for_update())
        identity = live_bot(s, funnel)
        if not available(s, funnel, identity) or funnel.paused:
            return
        offer, link = route(s, funnel)
        current = "active" if link else ("link" if offer else "offer")
        if funnel.auto and link and funnel.auto_link_id != link.id:
            previous_link = s.get(WorkerOfferLink, funnel.auto_link_id) if funnel.auto_link_id else None
            funnel.auto_link_id = link.id
            selected = s.get(WorkerOfferLink, funnel.manual_link_id) if funnel.manual_link_id else None
            if selected and selected.offer_id != offer.id:
                funnel.manual_link_id = None
            if previous_link and previous_link.offer_id != offer.id:
                s.add(WorkerNotification(
                    worker_id=worker.id, tg_id=worker.tg_id, category="funnel_offer_changed",
                    text=f"Ссылка воронки обновлена. Текущий оффер: {offer.title}",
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
            worker_id=worker.id, tg_id=worker.tg_id, category="funnel_link_required",
            text="Выдача в боте-воронке приостановлена. Откройте карточку и выберите действующую ссылку открытого оффера.",
        ))


def trusted_bot_urls(s, worker_id, urls):
    from urllib.parse import urlsplit

    funnel = s.get(Funnel, worker_id)
    identity = live_bot(s, funnel)
    if not available(s, funnel, identity):
        return set()
    names = {"/" + identity.username.casefold()}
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


def funnel_conversion_time(s, model, observed_at, cutoff=None):
    def shown(event_at, evidence=None):
        criteria = [
            WorkerOfferLink.offer_id == model.offer_id, WorkerOfferLink.worker_id == model.worker_id,
            or_(model.invited_by_link == WorkerOfferLink.invite_link,
                (WorkerOfferLink.invite_code != "") & (model.invited_by_code == WorkerOfferLink.invite_code)),
            FunnelBot.worker_id == model.worker_id, FunnelExposure.user_id == model.user_tg_id,
            _after_exposure(s, event_at, FunnelExposure.shown_at),
        ]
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


def _requests_fact(s, worker_id, offer_id=None):
    def finalized(model):
        return exists(select(OfferWorkerFinal.id).where(
            OfferWorkerFinal.offer_id == model.offer_id, OfferWorkerFinal.worker_id == worker_id,
            OfferWorkerFinal.snapshot_complete.is_(True),
        ).correlate(model))

    counted = select(Lead.offer_id, Lead.invited_by_link.label("link_url"), Lead.invited_by_code.label("link_code"),
                     funnel_conversion_time(s, Lead, func.coalesce(Lead.attribution_observed_at, Lead.created_at)).label("event_at"),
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
    converted_at = case(
        (frozen.attribution_observed_at.is_not(None), frozen.funnel_conversion_at),
        else_=funnel_conversion_time(s, frozen, frozen.created_at, cutoff=finalized_at),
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


def report(s, worker_id):
    today = _today_kyiv()
    since = (today.astimezone(timezone.utc), (today - timedelta(days=6)).astimezone(timezone.utc), None)
    viewers = select(FunnelViewer).join(FunnelBot, FunnelViewer.bot_id == FunnelBot.bot_id).where(
        FunnelBot.worker_id == worker_id, FunnelViewer.test.is_(False),
    )
    exposure = select(FunnelExposure).join(FunnelBot, FunnelExposure.bot_id == FunnelBot.bot_id).where(
        FunnelBot.worker_id == worker_id,
        FunnelExposure.link_id == WorkerOfferLink.id,
    )
    counts = {}
    for label, field in (
        ("Запустили", FunnelViewer.started_at), ("Продолжили", FunnelViewer.entered_at),
        ("Завершили этапы", FunnelViewer.finished_at), ("Получили напоминание", FunnelViewer.reminder_sent_at),
    ):
        counts[label] = [
            s.scalar(select(func.count()).select_from(
                viewers.where(field >= start if start else field.is_not(None)).subquery()
            )) for start in since
        ]
    requests = _requests_fact(s, worker_id)
    counts["Заявки по показанной ссылке"] = list(s.execute(select(*[
        func.count(case((_after_exposure(s, requests.c.event_at, start), 1))) if start else func.count()
        for start in since
    ]).select_from(requests)).one())
    for model, linked, event_at, label in (
        (SubscriberParticipation, SubscriberParticipation.current_worker_offer_link_id,
         SubscriberParticipation.current_joined_at, "Подписчики сейчас"),
        (SubscriberProjectFinalLine, SubscriberProjectFinalLine.worker_offer_link_id,
         SubscriberProjectFinalLine.joined_at, "Подписчики после сверки"),
    ):
        query = select(func.count()).select_from(model).where(exists(
            exposure.where(FunnelExposure.user_id == model.user_tg_id,
                           _after_exposure(s, event_at, FunnelExposure.shown_at))
            .correlate(model, WorkerOfferLink)
        )).where(WorkerOfferLink.id == linked, WorkerOfferLink.worker_id == worker_id)
        if model is SubscriberParticipation:
            query = query.join(Offer, model.offer_id == Offer.id).where(Offer.is_open.is_(True), model.is_present.is_(True))
        counts[label] = [s.scalar(query.where(event_at >= start) if start else query) for start in since]
    return counts


def report_days(s, worker_id, length):
    today = _today_kyiv()
    requests = _requests_fact(s, worker_id)
    dates = [today - timedelta(days=day) for day in range(length)]
    start_windows = [day.astimezone(timezone.utc) for day in dates]
    end_windows = [(day + timedelta(days=1)).astimezone(timezone.utc) for day in dates]

    def windows(field):
        return [func.count(case((_after_exposure(s, field, start) & ~_after_exposure(s, field, end), 1)))
                for start, end in zip(start_windows, end_windows)]

    requests_per_day = s.execute(select(*windows(requests.c.event_at)).select_from(requests)).one()
    starts = s.execute(select(*windows(FunnelViewer.started_at)).select_from(FunnelViewer).join(
        FunnelBot, FunnelViewer.bot_id == FunnelBot.bot_id,
    ).where(FunnelBot.worker_id == worker_id, FunnelViewer.test.is_(False))).one()
    return zip(dates, starts, requests_per_day)


def report_offers(s, worker_id, page=0, *, offer_id=None):
    exposure = select(1).select_from(FunnelExposure).join(FunnelBot).join(
        WorkerOfferLink, WorkerOfferLink.id == FunnelExposure.link_id,
    ).where(FunnelBot.worker_id == worker_id, WorkerOfferLink.worker_id == worker_id,
            WorkerOfferLink.offer_id == Offer.id).correlate(Offer)
    query = select(Offer).where(exists(exposure))
    if offer_id is not None:
        return list(s.scalars(query.where(Offer.id == offer_id)))
    return list(s.scalars(query.order_by(Offer.id.desc()).offset(page * 8).limit(9)))


def report_subscriber_links(s, worker_id, offer_id):
    current = SubscriberParticipation
    final = SubscriberProjectFinalLine
    for model, link, when, amount, closed in (
        (current, current.current_worker_offer_link_id, current.current_joined_at, literal(0), False),
        (final, final.worker_offer_link_id, final.joined_at, final.amount_cents, True),
    ):
        shown = exists(select(1).select_from(FunnelExposure).join(FunnelBot).where(
            FunnelBot.worker_id == worker_id, FunnelExposure.link_id == link,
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


def offer_breakdown(s, worker_id, offer):
    links = list(s.scalars(select(WorkerOfferLink).where(
        WorkerOfferLink.worker_id == worker_id, WorkerOfferLink.offer_id == offer.id,
    ).order_by(WorkerOfferLink.id)))
    names = {link.id: link.link_name for link in links}
    by_url = {link.invite_link: link.id for link in links}
    by_code = {link.invite_code: link.id for link in links if link.invite_code}
    if offer.billing_basis == "subscriber":
        rows = report_subscriber_links(s, worker_id, offer.id)
    else:
        requests = _requests_fact(s, worker_id, offer.id)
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
