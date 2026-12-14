"""Join conversion and alerts based on request evidence and sent replies."""

from __future__ import annotations

from datetime import timedelta
import hashlib
import html
import json
from sqlalchemy import Float, and_, case, cast, func, or_, select, text
from sqlalchemy.exc import IntegrityError

from db import JoinRequestFact, LeadIngestEvent, Offer, Worker, WorkerOfferLink, session
from autoresponder_models import (
    ReplyConversionAlert,
    ReplyDelivery,
    ReplyDialog,
    ReplyExposure as Exposure,
    ReplyInbox,
    ReplyOutgoing,
    ReplyJob,
    ReplyPost,
    ReplyProfile,
)
from autoresponder_service import ReplyError, now, utc
from transition_posts import normalize_url, replace_snapshot_link
from invite_catalog import parse_invite

CONVERSION_THRESHOLD = 60
CONVERSION_PAGE_SIZE = 6


def used_post(s, job):
    settings = json.loads(job.settings)
    content = {
        key: settings[key]
        for key in ("reply_text", "button_url", "button_text", "use_button")
    }
    serialized = json.dumps(content, ensure_ascii=False, sort_keys=True)
    digest = hashlib.sha256(serialized.encode()).hexdigest()
    q = select(ReplyPost).where(
        ReplyPost.worker_id == job.worker_id, ReplyPost.content_hash == digest
    )
    post = s.scalar(q)
    if post is None:
        try:
            with s.begin_nested():
                post = ReplyPost(
                    worker_id=job.worker_id,
                    content_hash=digest,
                    settings=serialized,
                    created_at=job.created_at,
                )
                s.add(post)
                s.flush()
        except IntegrityError:
            post = s.scalar(q)
    return post


def begin(s, delivery, job, *, historical=False):
    """Record only a target URL that was actually included in this RPC."""
    if s.get(Exposure, delivery.id):
        return
    settings = json.loads(job.settings)
    url = settings.get("button_url", "")
    contains_link = not (
        delivery.part == "text"
        and (
            not normalize_url(url)
            or not replace_snapshot_link(
                dict(kind="text", text=settings["reply_text"], entities=[]), url, url
            ).replacements
        )
    )
    if delivery.part not in {"text", "url", "button"}:
        return
    parsed = parse_invite(url, allow_code=False)
    code = parsed.code if parsed.kind == "invite" else ""
    # Invite codes retain case. A public channel URL without a private invite
    # does not identify which source was used and is not a conversion target.
    candidates = (
        s.execute(
            select(WorkerOfferLink, Offer)
            .join(Offer)
            .where(
                WorkerOfferLink.worker_id == job.worker_id,
                or_(
                    WorkerOfferLink.invite_link == url,
                    WorkerOfferLink.invite_code == code,
                ),
            )
        ).all()
        if code
        else []
    )
    candidates = [
        (link, offer)
        for link, offer in candidates
        if parse_invite(link.invite_link, allow_code=False).code == code
    ]
    offer = (
        candidates[0][1] if len({offer.id for _, offer in candidates}) == 1 else None
    )
    d = s.get(ReplyDialog, (job.account_id, job.peer_id))
    inbox = s.get(ReplyInbox, f"{job.connection_id}:{job.peer_id}:{job.incoming_id}")
    incoming = None
    if inbox:
        from datetime import datetime, timezone

        incoming = datetime.fromtimestamp(
            json.loads(inbox.payload)["date"], timezone.utc
        )
    elif not historical and d:
        incoming = d.last_incoming_at
    e = Exposure(
        delivery_id=delivery.id,
        post_id=used_post(s, job).id,
        contains_link=contains_link,
        worker_id=job.worker_id,
        account_id=job.account_id,
        peer_id=job.peer_id,
        offer_id=offer.id if offer else None,
        channel_id=offer.channel_id if offer else None,
        offer_title=offer.title if offer else "",
        invite_link=url,
        invite_code=code,
        incoming_at=incoming,
        requested_at=delivery.created_at,
        request_watermark=None
        if historical
        else s.scalar(select(func.max(LeadIngestEvent.id))) or 0,
        reason="" if offer else "Ссылка не сопоставлена с единственным своим проектом.",
    )
    if offer and offer.billing_basis != "join_request":
        e.reason = "Оплата за подписчика: заявка для этой ссылки не предусмотрена."
    if incoming is None:
        e.reason = e.reason or "Дата входящего не сохранена."
    s.add(e)
    s.flush()


def finish(s, delivery, telegram_date):
    e = s.get(Exposure, delivery.id)
    if e is None or delivery.status != "sent":
        return
    if telegram_date is None:
        e.reason = e.reason or "Точное время отправки Telegram не сохранено."
        return
    e.sent_at = utc(telegram_date)
    e.deadline_at = e.sent_at + timedelta(hours=24)
    if e.incoming_at and utc(e.incoming_at) > e.sent_at:
        e.reason = e.reason or "Дата входящего позже подтверждённой отправки."


def backfill(limit=100):
    # Bounded work on the optional subsystem, never in the main update handler.
    with session() as s, s.begin():
        rows = s.execute(
            select(ReplyDelivery, ReplyJob, ReplyOutgoing)
            .join(ReplyJob, ReplyJob.id == ReplyDelivery.job_id)
            .join(ReplyOutgoing, ReplyOutgoing.id == ReplyDelivery.id)
            .outerjoin(Exposure, Exposure.delivery_id == ReplyDelivery.id)
            .where(
                or_(
                    Exposure.delivery_id.is_(None),
                    and_(
                        Exposure.sent_at.is_(None),
                        ReplyOutgoing.telegram_date.is_not(None),
                    ),
                ),
                ReplyDelivery.status == "sent",
                ReplyOutgoing.source == "auto",
                ReplyDelivery.part.in_(["text", "button", "url"]),
            )
            .order_by(ReplyDelivery.created_at, ReplyDelivery.id)
            .limit(limit)
        ).all()
        for delivery, job, outgoing in rows:
            begin(s, delivery, job, historical=True)
            finish(s, delivery, outgoing.telegram_date)
        return len(rows)


def _condition(model):
    source_id = model.id if model is LeadIngestEvent else model.source_event_id
    # Same-second events are accepted only for new deliveries with a saved
    # inbox boundary. Historical ambiguous same-second observations are not
    # invented as conversions.
    after = or_(
        model.event_at > Exposure.sent_at,
        and_(
            model.event_at == Exposure.sent_at, source_id > Exposure.request_watermark
        ),
    )
    return and_(
        model.source_channel_id == Exposure.channel_id,
        model.user_tg_id == Exposure.peer_id,
        or_(
            model.invite_code == Exposure.invite_code,
            model.invite_link == Exposure.invite_link,
        ),
        Exposure.invite_code != "",
        after,
        model.event_at <= Exposure.deadline_at,
    )


def people_query(kind="all", value=0, extra=(), *, by_worker=False):
    matched = or_(
        *(
            select(1).where(_condition(model)).exists()
            for model in (LeadIngestEvent, JoinRequestFact)
        )
    )
    conditions = [
        ReplyDelivery.status == "sent",
        Exposure.contains_link.is_(True),
        Exposure.sent_at.is_not(None),
        Exposure.reason == "",
        Exposure.offer_id.is_not(None),
    ]
    if kind == "offer":
        conditions.append(Exposure.offer_id == value)
    elif kind == "worker":
        conditions.append(Exposure.worker_id == value)
    elif kind == "post":
        conditions.append(Exposure.post_id == value)
    peer = Exposure.peer_id.label("peer")
    groups = (Exposure.worker_id, peer) if by_worker else (peer,)
    return (
        select(
            *groups,
            func.max(case((matched, 1), else_=0)).label("converted"),
            func.max(Exposure.deadline_at).label("deadline"),
        )
        .join(ReplyDelivery, ReplyDelivery.id == Exposure.delivery_id)
        .where(*conditions, *extra)
        .group_by(*groups)
    )


def metrics(s, kind="all", value=0, extra=()):
    p = people_query(kind, value, extra).subquery()
    at = now()
    row = s.execute(
        select(
            func.count(),
            func.coalesce(func.sum(p.c.converted), 0),
            func.coalesce(
                func.sum(
                    case((and_(p.c.converted == 0, p.c.deadline >= at), 1), else_=0)
                ),
                0,
            ),
        ).select_from(p)
    ).one()
    total, converted, waiting = map(int, row)
    return dict(
        people=total,
        converted=converted,
        waiting=waiting,
        expired=total - converted - waiting,
        percent=round(converted * 100 / total, 1) if total else None,
    )


def _conversion_totals(at, worker_id=None):
    # Only invitations whose full response window has closed count in ranking
    # and alerts. Deduplicate people across posts/accounts of the same worker.
    extra = [Exposure.deadline_at < at]
    if worker_id is not None:
        extra.append(Exposure.worker_id == worker_id)
    people = people_query(extra=extra, by_worker=True).subquery()
    return (
        select(
            people.c.worker_id,
            func.count().label("people"),
            func.sum(people.c.converted).label("converted"),
        )
        .group_by(people.c.worker_id)
        .subquery()
    )


def conversion_percent(converted, people):
    if not people:
        return "—"
    tenths = (converted * 1000 + people // 2) // people
    # Keep a value just below the alert threshold visibly below it.
    if converted * 100 < people * CONVERSION_THRESHOLD:
        tenths = min(tenths, CONVERSION_THRESHOLD * 10 - 1)
    return f"{tenths // 10},{tenths % 10}%"


def _conversion_snapshot(s, kind, value, page, at):
    totals = _conversion_totals(at, value if kind == "ranked" else None)
    q = select(
        Worker.id, Worker.display_name, Worker.username, Worker.tg_id,
        func.coalesce(totals.c.people, 0).label("people"),
        func.coalesce(totals.c.converted, 0).label("converted"),
    ).outerjoin(totals, totals.c.worker_id == Worker.id)
    if kind == "ranked":
        row = s.execute(q.where(Worker.id == value)).mappings().one_or_none()
        if row is None:
            raise ReplyError("Траффер не найден.")
        return dict(worker=dict(row), page=max(page, 0))

    participants = or_(
        select(1).where(ReplyProfile.worker_id == Worker.id).exists(),
        select(1).where(ReplyPost.worker_id == Worker.id).exists(),
    )
    total = s.scalar(select(func.count()).select_from(Worker).where(participants))
    page = min(max(page, 0), max(0, (total - 1) // CONVERSION_PAGE_SIZE))
    rate = cast(totals.c.converted, Float) / func.nullif(totals.c.people, 0)
    rows = s.execute(
        q.where(participants)
        .order_by(rate.desc().nulls_last(), totals.c.people.desc().nulls_last(), Worker.id)
        .offset(page * CONVERSION_PAGE_SIZE)
        .limit(CONVERSION_PAGE_SIZE)
    ).mappings()
    return dict(rows=[dict(row) for row in rows], page=page, total=total)


def queue_conversion_alerts():
    """Queue once per worker until their measured rate recovers to 60%."""
    from config import CFG
    from autoresponder_service import _notice

    owners = {int(owner) for owner in CFG.ADMIN_IDS}
    if not owners:
        return 0
    with session() as s, s.begin():
        if s.get_bind().dialect.name == "postgresql":
            s.execute(text("SET LOCAL statement_timeout = '10000ms'"))
        totals = _conversion_totals(now())
        below = totals.c.converted * 100 < totals.c.people * CONVERSION_THRESHOLD
        has_alert = ReplyConversionAlert.worker_id.is_not(None)
        rows = s.execute(
            select(Worker, totals.c.people, totals.c.converted, ReplyConversionAlert)
            .select_from(Worker)
            .join(totals, totals.c.worker_id == Worker.id)
            .outerjoin(ReplyConversionAlert, ReplyConversionAlert.worker_id == Worker.id)
            .where(or_(and_(below, ~has_alert), and_(~below, has_alert)))
        ).all()
        queued = 0
        for worker, people, converted, alert in rows:
            if alert is not None:
                s.delete(alert)
                continue
            s.add(ReplyConversionAlert(worker_id=worker.id))
            label = html.escape((" ".join((worker.display_name or "").split()) or str(worker.tg_id))[:100])
            percent = conversion_percent(converted, people)
            body = (
                f"<b>Конверсия ниже {CONVERSION_THRESHOLD}%</b>\n\n"
                f"Траффер: <b>{label}</b> · ID <code>{worker.tg_id}</code>\n"
                f"Конверсия: <b>{percent}</b> · подали заявку {converted} из {people} чел.\n\n"
                "В расчёте автоответы со ссылкой, отправленные больше 24 часов назад."
            )
            for owner in owners:
                _notice(s, owner, body, f"ars:ranked:{worker.id}:0")
            queued += 1
        return queued


def access(s, actor, kind, value=0):
    from autoresponder_service import _worker
    from teamlead_access import is_owner

    w = _worker(s, tg_id=actor, lock=False)
    admin = is_owner(actor)
    if kind not in {
        "all",
        "offers",
        "workers",
        "offer",
        "worker",
        "conversion",
        "ranked",
        "posts",
        "post",
        "my",
    }:
        raise ReplyError("Неизвестный срез статистики.")
    if not admin and kind not in {"my", "posts", "post"}:
        raise ReplyError("Статистика команды доступна только владельцу.")
    if kind == "posts" and not admin:
        if value not in {0, w.id}:
            raise ReplyError("Это посты другого траффера.")
        value = w.id
    if kind == "post":
        post = s.get(ReplyPost, value)
        if not post or (not admin and post.worker_id != w.id):
            raise ReplyError("Пост недоступен.")
    return w, admin, value


def snapshot(actor, kind="all", value=0, page=0):
    from autoresponder_admin_store import STORE
    from autoresponder_models import ReplyContact, ReplyAccount

    with session() as s, s.begin():
        w, admin, value = access(s, actor, kind, value)
        if s.get_bind().dialect.name == "postgresql":
            s.execute(text("SET LOCAL statement_timeout = '3000ms'"))
        if kind in {"conversion", "ranked"}:
            return dict(kind=kind, value=value, **_conversion_snapshot(s, kind, value, page, now()))
        extra = [] if admin and kind != "my" else [Exposure.worker_id == w.id]
        if kind == "posts" and value:
            extra.append(Exposure.worker_id == value)
        result = dict(
            kind=kind,
            value=value,
            page=page,
            at=now(),
            admin=admin,
            worker_id=w.id,
            metrics=metrics(s, kind, value, extra),
            rows=[],
        )
        filters = list(extra)
        if kind == "offer":
            filters.append(Exposure.offer_id == value)
        elif kind == "worker":
            filters.append(Exposure.worker_id == value)
        elif kind == "post":
            filters.append(Exposure.post_id == value)
        result["counts"] = dict(
            s.execute(
                select(ReplyDelivery.status, func.count())
                .join(Exposure, Exposure.delivery_id == ReplyDelivery.id)
                .where(*filters)
                .group_by(ReplyDelivery.status)
            ).all()
        )
        result["sent_people"] = (
            s.scalar(
                select(func.count(func.distinct(Exposure.peer_id)))
                .join(ReplyDelivery, ReplyDelivery.id == Exposure.delivery_id)
                .where(
                    ReplyDelivery.status == "sent",
                    Exposure.contains_link.is_(True),
                    *filters,
                )
            )
            or 0
        )
        result["untracked"] = (
            s.scalar(
                select(func.count(func.distinct(Exposure.peer_id)))
                .join(ReplyDelivery, ReplyDelivery.id == Exposure.delivery_id)
                .where(
                    ReplyDelivery.status == "sent",
                    Exposure.contains_link.is_(True),
                    or_(Exposure.sent_at.is_(None), Exposure.reason != ""),
                    *filters,
                )
            )
            or 0
        )
        if kind in {"offers", "workers", "posts"}:
            if kind == "posts":
                column = ReplyPost.id
                q = select(column)
                if value:
                    q = q.where(ReplyPost.worker_id == value)
            elif kind == "offers":
                column = Exposure.offer_id
                q = select(column).where(column.is_not(None)).distinct()
            else:
                column = ReplyProfile.worker_id
                q = select(column)
            total = s.scalar(select(func.count()).select_from(q.subquery())) or 0
            page = min(max(0, page), max(0, (total - 1) // 6))
            result.update(page=page, total=total)
            for identifier in s.scalars(
                q.order_by(column.desc()).offset(page * 6).limit(6)
            ):
                if kind == "offers":
                    title = s.scalar(
                        select(Exposure.offer_title)
                        .where(Exposure.offer_id == identifier)
                        .limit(1)
                    )
                elif kind == "posts":
                    post = s.get(ReplyPost, identifier)
                    title = f"Пост #{identifier} · " + json.loads(post.settings)[
                        "reply_text"
                    ][:35].replace("\n", " ")
                else:
                    worker = s.get(Worker, identifier)
                    title = (
                        (worker.display_name or str(worker.tg_id))
                        if worker
                        else str(identifier)
                    )
                result["rows"].append(dict(id=identifier, title=title))
        elif kind == "offer":
            result["title"] = (
                s.scalar(
                    select(Exposure.offer_title)
                    .where(Exposure.offer_id == value)
                    .limit(1)
                )
                or f"Проект #{value}"
            )
        elif kind == "worker":
            worker = s.get(Worker, value)
            result["title"] = (
                (worker.display_name or str(worker.tg_id))
                if worker
                else f"Траффер #{value}"
            )
        elif kind == "post":
            post = s.get(ReplyPost, value)
            result["title"] = f"Пост #{value}"
            result["post_worker_id"] = post.worker_id
            result["post"] = json.loads(post.settings)
            result["post_created"] = post.created_at
        if kind in {"all", "my", "worker"}:
            wid = None if kind == "all" else (w.id if kind == "my" else value)
            job_filter = [] if wid is None else [ReplyJob.worker_id == wid]
            outgoing_filter = [] if wid is None else [ReplyOutgoing.worker_id == wid]
            result["full_people"] = (
                s.scalar(
                    select(func.count(func.distinct(ReplyJob.peer_id))).where(
                        ReplyJob.status == "sent", *job_filter
                    )
                )
                or 0
            )
            result["full_replies"] = (
                s.scalar(
                    select(func.count())
                    .select_from(ReplyJob)
                    .where(ReplyJob.status == "sent", *job_filter)
                )
                or 0
            )
            # One SQL snapshot for totals and the auto/broadcast split. A
            # delivery completing between two counts cannot make the latter
            # negative or silently turn an auto reply into a broadcast.
            result["outgoing"] = {}
            result["auto_sent"] = 0
            for source, status, count in s.execute(
                select(ReplyOutgoing.source, ReplyOutgoing.status, func.count())
                .where(*outgoing_filter)
                .group_by(ReplyOutgoing.source, ReplyOutgoing.status)
            ):
                result["outgoing"][status] = result["outgoing"].get(status, 0) + count
                if source == "auto" and status == "sent":
                    result["auto_sent"] += count
            result["reply_pending"] = (
                s.scalar(
                    select(func.count())
                    .select_from(ReplyJob)
                    .where(
                        ReplyJob.status.in_(["queued", "processing", "sending"]),
                        *job_filter,
                    )
                )
                or 0
            )
            contact = select(func.count(func.distinct(ReplyContact.peer_id))).join(
                ReplyAccount, ReplyAccount.tg_id == ReplyContact.account_id
            )
            if wid is not None:
                contact = contact.where(ReplyAccount.worker_id == wid)
            result["incoming_people"] = s.scalar(contact) or 0
        if kind == "all":
            result["summary"] = STORE.summary(actor)
            result["inbox_pending"] = (
                s.scalar(
                    select(func.count())
                    .select_from(ReplyInbox)
                    .where(ReplyInbox.status == "queued")
                )
                or 0
            )
            result["backfill_pending"] = (
                s.scalar(
                    select(func.count())
                    .select_from(ReplyDelivery)
                    .outerjoin(Exposure, Exposure.delivery_id == ReplyDelivery.id)
                    .where(
                        Exposure.delivery_id.is_(None),
                        ReplyDelivery.part.in_(["text", "button", "url"]),
                        ReplyDelivery.status == "sent",
                    )
                )
                or 0
            )
        return result
