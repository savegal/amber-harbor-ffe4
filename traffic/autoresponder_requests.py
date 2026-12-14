"""Owner-configured account messages after a proven link-to-request transition.

This optional worker only reads the durable request inbox. It never participates
in lead attribution, billing, request processing, or Telegram update acceptance.
"""

from __future__ import annotations

import json
import logging
import time
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from sqlalchemy import and_, extract, func, or_, select, text, union_all, update
from sqlalchemy.exc import IntegrityError

from config import CFG
from db import JoinRequestFact, LeadIngestEvent, Worker, session
from teamlead_access import is_owner
from autoresponder_admin_store import data, finish_outgoing, owner
from autoresponder_content import build_request
from autoresponder_models import (
    ReplyAccount,
    ReplyConnection,
    ReplyContact,
    ReplyDelivery,
    ReplyExposure,
    ReplyJob,
    ReplyOutgoing,
    ReplyProfile,
    ReplyRequestMessage,
    ReplyRequestMessageConfig,
    ReplyRequestCondition,
    ReplyIncomingImage,
    ReplyImageMessage,
)
from autoresponder_policy import (
    IMAGE_REPLY_MIN_SECONDS,
    automatic_broadcast_expression,
    blacklisted,
    blacklist_expression,
    image_reply_ready_expression,
)
from autoresponder_service import ReplyError, _connection_stamp, _primary, _primary_expression, allowed, now, utc

LOG = logging.getLogger(__name__)
MODES = {
    "request": "Только заявка",
    "both": "Заявка + картинка",
    "photo": "Только картинка",
}
IMAGE_REPLY_ERROR = "Картинка получена до полного автоответа со ссылкой или раньше 10 секунд после него."
BROADCAST_DELIVERED_ERROR = "Этому человеку уже доставлена админская авторассылка."


def background_limits(s):
    if s.get_bind().dialect.name == "postgresql":
        # Only this optional transaction is limited; pooled connections and
        # the primary attribution pipeline retain their normal settings.
        s.execute(text("SET LOCAL lock_timeout = '250ms'"))
        s.execute(text("SET LOCAL statement_timeout = '5000ms'"))


def pending_link(s, account, peer, worker, connection, image_at):
    return bool(s.scalar(select(ReplyDelivery.id).join(
        ReplyJob, ReplyJob.id == ReplyDelivery.job_id,
    ).join(ReplyOutgoing, ReplyOutgoing.id == ReplyDelivery.id).where(
        ReplyJob.account_id == account, ReplyJob.peer_id == peer,
        ReplyJob.worker_id == worker, ReplyJob.connection_id == connection,
        ReplyJob.status == "sending", ReplyDelivery.status == "sending",
        ReplyDelivery.part.in_(("button", "url")),
        # Telegram event dates have whole-second precision. Retain a possible
        # exact-boundary image even when the local attempt began mid-second.
        ReplyDelivery.created_at < image_at - timedelta(seconds=IMAGE_REPLY_MIN_SECONDS - 1),
        ReplyOutgoing.source == "auto", ReplyOutgoing.status == "sending",
    ).limit(1)))


def image_ready(s, account, peer, worker, connection, sent):
    return bool(s.scalar(select(image_reply_ready_expression(
        account, peer, worker, connection, sent,
    ))))


def condition_mode(s, config):
    rule = s.get(ReplyRequestCondition, config.id)
    mode = rule.mode if rule else "request"
    if mode not in MODES:
        raise ReplyError("Неизвестное условие отправки. Выберите его заново.")
    return mode


def request_boundary(s):
    return max(
        s.scalar(select(func.max(LeadIngestEvent.id))) or 0,
        s.scalar(select(func.max(JoinRequestFact.source_event_id))) or 0,
    )


def record_image(s, account, worker, profile, payload):
    """Called in the durable inbox transaction under worker/account locks."""
    config = s.get(ReplyRequestMessageConfig, 1)
    if (
        not config
        or not config.enabled
        or condition_mode(s, config) == "request"
        or not payload.get("received_at")
        or payload.get("edited")
        or payload["sender"] != payload["peer"]
        or payload["sender"] == account.tg_id
        or payload.get("binding_revision") != profile.binding_revision
    ):
        return
    sent = datetime.fromtimestamp(payload["date"], timezone.utc)
    received = datetime.fromtimestamp(payload["received_at"], timezone.utc)
    activated = utc(config.activated_at)
    if not activated or received < activated or sent < activated.replace(microsecond=0):
        return
    if s.scalar(select(automatic_broadcast_expression(account.tg_id, payload["peer"]))):
        return
    ready = image_ready(s, account.tg_id, payload["peer"], worker.id, payload["connection"], sent)
    if not ready and not pending_link(s, account.tg_id, payload["peer"], worker.id, payload["connection"], sent):
        # An early photo is never deferred until its timestamp becomes old.
        # It must not occupy the one-image slot and hide a later valid photo.
        return
    # A valid image can arrive while the URL's Telegram acknowledgement is
    # still being saved. Retain this candidate; matching still requires the
    # actual confirmed Telegram send date and the full ten-second interval.
    existing = s.scalar(
        select(ReplyIncomingImage).where(
            ReplyIncomingImage.account_id == account.tg_id,
            ReplyIncomingImage.peer_id == payload["peer"],
            ReplyIncomingImage.worker_id == worker.id,
            ReplyIncomingImage.binding_revision == profile.binding_revision,
            ReplyIncomingImage.generation == config.generation,
        )
    )
    if existing and image_ready(s, existing.account_id, existing.peer_id,
                               existing.worker_id, existing.connection_id, existing.sent_at):
        return
    if existing:
        if utc(existing.sent_at) > sent:
            return
        if s.scalar(select(ReplyOutgoing.id).join(
            ReplyImageMessage, ReplyImageMessage.outgoing_id == ReplyOutgoing.id,
        ).where(
            ReplyImageMessage.image_id == existing.id,
            func.coalesce(ReplyOutgoing.attempts, 0) > 0,
        ).limit(1)):
            # A delivered or uncertain post keeps its original evidence.
            return
        # Replace a pre-upgrade, unqualified first image only after a new
        # qualifying image. Already attempted posts must never be revived.
        existing.message_id, existing.kind = payload["incoming"], payload["image_kind"]
        existing.sent_at, existing.received_at = sent, received
        existing.connection_id = payload["connection"]
        s.execute(update(ReplyOutgoing).where(
            ReplyOutgoing.id.in_(select(ReplyImageMessage.outgoing_id).where(
                ReplyImageMessage.image_id == existing.id,
                ReplyImageMessage.generation == config.generation,
            )),
            ReplyOutgoing.status == "skipped",
            func.coalesce(ReplyOutgoing.attempts, 0) == 0,
            ReplyOutgoing.error == IMAGE_REPLY_ERROR,
        ).values(status="pending", error="", finished_at=None, available_at=now()))
    else:
        s.add(ReplyIncomingImage(
            id=uuid4().hex,
            worker_id=worker.id,
            account_id=account.tg_id,
            peer_id=payload["peer"],
            connection_id=payload["connection"],
            binding_revision=profile.binding_revision,
            generation=config.generation,
            message_id=payload["incoming"],
            kind=payload["image_kind"],
            sent_at=sent,
            received_at=received,
        ))


def image_query(config, at, account, peer, worker, connection, binding, *, link_at=None):
    return (
        select(ReplyIncomingImage.id)
        .where(
            ReplyIncomingImage.account_id == account,
            ReplyIncomingImage.peer_id == peer,
            ReplyIncomingImage.worker_id == worker,
            ReplyIncomingImage.connection_id == connection,
            ReplyIncomingImage.binding_revision == binding,
            ReplyIncomingImage.generation == config.generation,
            ReplyIncomingImage.received_at >= config.activated_at,
            ReplyIncomingImage.received_at <= at,
            ReplyIncomingImage.sent_at
            >= utc(config.activated_at).replace(microsecond=0),
            ReplyIncomingImage.sent_at <= at,
            image_reply_ready_expression(account, peer, worker, connection, ReplyIncomingImage.sent_at),
            ~automatic_broadcast_expression(account, peer),
            *([] if link_at is None else [
                extract("epoch", ReplyIncomingImage.sent_at) - extract("epoch", link_at)
                >= IMAGE_REPLY_MIN_SECONDS,
            ]),
        )
        .limit(1)
    )


def generation_matches(generation):
    return or_(
        select(ReplyRequestMessage.outgoing_id)
        .where(
            ReplyRequestMessage.outgoing_id == ReplyOutgoing.id,
            ReplyRequestMessage.generation == generation,
        )
        .exists(),
        select(ReplyImageMessage.outgoing_id)
        .where(
            ReplyImageMessage.outgoing_id == ReplyOutgoing.id,
            ReplyImageMessage.generation == generation,
        )
        .exists(),
    )


def validate_post(content):
    if (
        not isinstance(content, list)
        or len(content) != 1
        or not isinstance(content[0], dict)
        or content[0].get("kind") not in {"message", "photo", "video"}
        or content[0].get("group")
    ):
        raise ReplyError(
            "Пришлите текст, одно фото или одно видео. Альбомы здесь не используются."
        )
    kwargs = content[0].get("kwargs", {})
    if not isinstance(kwargs, dict):
        raise ReplyError("Некорректный пост. Пришлите сообщение заново.")
    value = kwargs.get(
        "text" if content[0]["kind"] == "message" else content[0]["kind"]
    )
    if not isinstance(value, str) or not value.strip():
        raise ReplyError("Пост пуст. Пришлите текст, фото или видео.")
    text = (
        kwargs.get("text") if content[0]["kind"] == "message" else kwargs.get("caption")
    )
    maximum = 4096 if content[0]["kind"] == "message" else 1024
    if text is not None and not isinstance(text, str):
        raise ReplyError("Подпись должна быть текстом.")
    if text is not None and len(text.encode("utf-16-le")) // 2 > maximum:
        raise ReplyError("Текст слишком длинный для выбранного сообщения.")
    build_request(content)
    return json.dumps(content, ensure_ascii=False)


def config_tx(s, *, create=False):
    config = s.scalar(
        select(ReplyRequestMessageConfig)
        .where(ReplyRequestMessageConfig.id == 1)
        .with_for_update()
    )
    if config is None and create:
        try:
            with s.begin_nested():
                config = ReplyRequestMessageConfig(id=1)
                s.add(config)
                s.flush()
        except IntegrityError:
            # Different configured owners may open this page for the first
            # time concurrently. Lock the winner without aborting the session.
            config = s.scalar(
                select(ReplyRequestMessageConfig)
                .where(ReplyRequestMessageConfig.id == 1)
                .with_for_update()
            )
    return config


def owner_config_tx(s, actor):
    # Reject unauthorized callers before touching settings, then always lock
    # config before Worker (enqueue also inserts Worker FK children).
    principal = owner(s, actor)
    config = config_tx(s, create=True)
    # Access may have been revoked while waiting for config. The identity map
    # must not reuse the earlier approved Worker when the row lock is acquired.
    s.expire(principal)
    owner(s, actor, lock=True)
    return config


def cancel_pending(s, error, *, generation=None):
    query = update(ReplyOutgoing).where(
        ReplyOutgoing.source == "request", ReplyOutgoing.status == "pending"
    )
    if generation is not None:
        query = query.where(~generation_matches(generation))
    s.execute(
        query.values(status="cancelled", finished_at=now(), error=error[:800]),
        execution_options={"synchronize_session": False},
    )


class RequestMessageStore:
    def snapshot(self, actor):
        with session() as s:
            owner(s, actor)
            view = s.execute(select(ReplyRequestMessageConfig, ReplyRequestCondition.mode)
                .outerjoin(ReplyRequestCondition, ReplyRequestCondition.config_id == ReplyRequestMessageConfig.id)
                .where(ReplyRequestMessageConfig.id == 1)).first()
            config, mode = view if view else (None, "request")
            # Viewing an unconfigured screen must not create or lock anything.
            # Real mutations initialize the row under config_tx's lock/CAS.
            result = data(config) if config else dict(
                id=1, enabled=False, revision=0, generation=0, owner_id=None,
                content=[], activated_at=None, min_event_id=0,
            )
            result["condition"] = mode or "request"
            if result["condition"] not in MODES:
                raise ReplyError("Неизвестное условие отправки. Выберите его заново.")
            result["counts"] = dict(
                s.execute(
                    select(ReplyOutgoing.status, func.count())
                    .where(ReplyOutgoing.source == "request")
                    .group_by(ReplyOutgoing.status)
                ).all()
            )
            return result

    def save(self, actor, content, revision):
        serialized = validate_post(content)
        with session() as s, s.begin():
            config = owner_config_tx(s, actor)
            if config.revision != revision:
                raise ReplyError(
                    "Настройки изменились. Откройте редактор поста заново."
                )
            config.content, config.owner_id = serialized, actor
            config.revision += 1

    def set_condition(self, actor, mode, revision):
        if mode not in MODES:
            raise ReplyError("Выберите одно из трёх условий отправки.")
        with session() as s, s.begin():
            config = owner_config_tx(s, actor)
            if config.revision != revision:
                raise ReplyError("Экран устарел. Обновите раздел.")
            if condition_mode(s, config) == mode:
                return
            rule = s.get(ReplyRequestCondition, config.id)
            if rule is None:
                rule = ReplyRequestCondition(config_id=config.id)
                s.add(rule)
            rule.mode = mode
            cancel_pending(s, "Условие отправки изменено владельцем.")
            config.revision += 1
            config.generation += 1
            config.owner_id = actor
            if config.enabled:
                config.activated_at = now()
                config.min_event_id = request_boundary(s)

    def set_enabled(self, actor, enabled, revision):
        with session() as s, s.begin():
            config = owner_config_tx(s, actor)
            if config.revision != revision:
                raise ReplyError("Экран устарел. Обновите настройки.")
            if config.enabled == bool(enabled):
                return
            if enabled:
                validate_post(json.loads(config.content))
                # Only requests observed after this explicit activation are
                # eligible. The boundary never advances during scans, so a
                # later commit with a lower sequence ID is not lost.
                config.activated_at = now()
                config.min_event_id = request_boundary(s)
            else:
                cancel_pending(s, "Сообщения после заявки выключены владельцем.")
            config.enabled, config.owner_id = bool(enabled), actor
            config.revision += 1
            config.generation += 1

    def enqueue(self):
        with session() as s, s.begin():
            background_limits(s)
            config = config_tx(s)
            if config is None or not config.enabled:
                cancel_pending(s, "Сообщения после заявки выключены.")
                return 0
            boss = s.scalar(select(Worker).where(Worker.tg_id == config.owner_id))
            if not is_owner(config.owner_id) or not allowed(boss):
                config.enabled = False
                config.revision += 1
                config.generation += 1
                cancel_pending(s, "Доступ владельца изменился; функция выключена.")
                return 0
            cancel_pending(
                s, "Предыдущий запуск отменён.", generation=config.generation
            )
            at = now()
            mode = condition_mode(s, config)
            if mode == "photo":
                return self.enqueue_images(s, config, at)
            event, exposure = LeadIngestEvent, ReplyExposure
            event_source = event
            if mode == "both":
                # A photo can renew the reply window days after the request.
                # Permanent facts keep that request available after inbox pruning.
                fields = (
                    "source_channel_id",
                    "user_tg_id",
                    "invite_code",
                    "invite_link",
                    "event_at",
                )
                branches = []
                for model, source_id in (
                    (LeadIngestEvent, LeadIngestEvent.id),
                    (JoinRequestFact, JoinRequestFact.source_event_id),
                ):
                    branches.append(
                        select(
                            source_id.label("id"), *(getattr(model, f) for f in fields)
                        ).where(
                            source_id > config.min_event_id,
                            model.event_at
                            >= utc(config.activated_at).replace(microsecond=0),
                            model.event_at <= at,
                        )
                    )
                event_source = union_all(*branches).subquery("condition_requests")
                event = event_source.c
            after = or_(
                event.event_at > exposure.sent_at,
                and_(
                    event.event_at == exposure.sent_at,
                    exposure.request_watermark.is_not(None),
                    event.id > exposure.request_watermark,
                ),
            )
            matched = and_(
                event.user_tg_id == exposure.peer_id,
                event.source_channel_id == exposure.channel_id,
                or_(
                    event.invite_code == exposure.invite_code,
                    event.invite_link == exposure.invite_link,
                ),
                after,
            )
            known = (
                select(ReplyRequestMessage.outgoing_id)
                .where(
                    or_(
                        ReplyRequestMessage.request_event_id == event.id,
                        and_(
                            ReplyRequestMessage.account_id == exposure.account_id,
                            ReplyRequestMessage.peer_id == exposure.peer_id,
                            ReplyRequestMessage.channel_id == exposure.channel_id,
                        ),
                    )
                )
                .exists()
            )
            photo_sent = (
                select(ReplyImageMessage.outgoing_id)
                .where(
                    ReplyImageMessage.mode == "photo",
                    ReplyImageMessage.account_id == exposure.account_id,
                    ReplyImageMessage.peer_id == exposure.peer_id,
                )
                .exists()
            )
            primary = _primary_expression(exposure.account_id)
            q = (
                select(
                    exposure,
                    event.id.label("event_id"),
                    event.event_at.label("event_at"),
                    ReplyJob.connection_id,
                    ReplyProfile.binding_revision,
                )
                .select_from(event_source)
                .join(exposure, matched)
                .join(ReplyDelivery, ReplyDelivery.id == exposure.delivery_id)
                .join(ReplyJob, ReplyJob.id == ReplyDelivery.job_id)
                .join(ReplyOutgoing, ReplyOutgoing.id == ReplyDelivery.id)
                .join(ReplyAccount, ReplyAccount.tg_id == exposure.account_id)
                .join(Worker, Worker.id == exposure.worker_id)
                .join(ReplyProfile, ReplyProfile.worker_id == Worker.id)
                .join(
                    ReplyConnection,
                    ReplyConnection.id == ReplyAccount.active_connection_id,
                )
                .join(
                    ReplyContact,
                    and_(
                        ReplyContact.account_id == exposure.account_id,
                        ReplyContact.peer_id == exposure.peer_id,
                    ),
                )
                .where(
                    event.id > config.min_event_id,
                    event.event_at >= utc(config.activated_at).replace(microsecond=0),
                    *(
                        []
                        if mode == "both"
                        else [event.event_at > at - timedelta(hours=24)]
                    ),
                    event.event_at <= at,
                    exposure.contains_link.is_(True),
                    exposure.reason == "",
                    exposure.sent_at.is_not(None),
                    exposure.channel_id.is_not(None),
                    exposure.invite_code != "",
                    ReplyDelivery.status == "sent",
                    ReplyDelivery.message_id > 0,
                    ReplyOutgoing.source == "auto",
                    ReplyOutgoing.status == "sent",
                    ReplyOutgoing.telegram_date.is_not(None),
                    ReplyJob.account_id == exposure.account_id,
                    ReplyJob.peer_id == exposure.peer_id,
                    ReplyJob.worker_id == exposure.worker_id,
                    Worker.is_blocked.is_(False),
                    or_(
                        Worker.is_approved.is_(True),
                        Worker.tg_id.in_(list(CFG.ADMIN_IDS)),
                    ),
                    ReplyProfile.active_account_id == exposure.account_id,
                    ReplyAccount.worker_id == exposure.worker_id,
                    ReplyConnection.id == ReplyJob.connection_id,
                    ReplyConnection.enabled.is_(True),
                    ReplyConnection.can_reply.is_(True),
                    ReplyContact.incoming_at > at - timedelta(hours=24),
                    ReplyContact.incoming_at <= at,
                    ~blacklist_expression(ReplyContact.peer_id, ReplyContact.username),
                    ~primary,
                    ~known,
                    ~photo_sent,
                )
                .order_by(
                    event.id,
                    exposure.sent_at.desc(),
                    exposure.requested_at.desc(),
                    exposure.delivery_id.desc(),
                )
                .limit(100)
            )
            if mode == "both":
                q = q.where(
                    image_query(
                        config,
                        at,
                        exposure.account_id,
                        exposure.peer_id,
                        exposure.worker_id,
                        ReplyJob.connection_id,
                        ReplyProfile.binding_revision,
                        link_at=exposure.sent_at,
                    ).exists()
                )
            pending, events, pairs = [], set(), set()
            for e, event_id, event_at, connection_id, binding_revision in s.execute(q):
                pair = (e.account_id, e.peer_id, e.channel_id)
                if event_id in events or pair in pairs:
                    continue
                outgoing_id = uuid4().hex
                s.add(
                    ReplyOutgoing(
                        id=outgoing_id,
                        worker_id=e.worker_id,
                        account_id=e.account_id,
                        peer_id=e.peer_id,
                        connection_id=connection_id,
                        binding_revision=binding_revision,
                        source="request",
                        status="pending",
                        content=config.content,
                        created_at=at,
                        available_at=at,
                    )
                )
                pending.append(
                    ReplyRequestMessage(
                        outgoing_id=outgoing_id,
                        account_id=e.account_id,
                        peer_id=e.peer_id,
                        channel_id=e.channel_id,
                        exposure_id=e.delivery_id,
                        request_event_id=event_id,
                        request_at=event_at,
                        generation=config.generation,
                    )
                )
                if mode == "both":
                    image_id = s.scalar(
                        image_query(
                            config,
                            at,
                            e.account_id,
                            e.peer_id,
                            e.worker_id,
                            connection_id,
                            binding_revision,
                            link_at=e.sent_at,
                        )
                    )
                    pending.append(
                        ReplyImageMessage(
                            outgoing_id=outgoing_id,
                            account_id=e.account_id,
                            peer_id=e.peer_id,
                            image_id=image_id,
                            generation=config.generation,
                            mode=mode,
                        )
                    )
                events.add(event_id)
                pairs.add(pair)
            s.flush()
            s.add_all(pending)
            return len(events)

    def enqueue_images(self, s, config, at):
        image = ReplyIncomingImage
        primary = _primary_expression(image.account_id)
        known = (
            select(ReplyOutgoing.id)
            .where(
                ReplyOutgoing.source == "request",
                ReplyOutgoing.account_id == image.account_id,
                ReplyOutgoing.peer_id == image.peer_id,
            )
            .exists()
        )
        q = (
            select(image)
            .join(ReplyAccount, ReplyAccount.tg_id == image.account_id)
            .join(Worker, Worker.id == image.worker_id)
            .join(ReplyProfile, ReplyProfile.worker_id == image.worker_id)
            .join(ReplyConnection, ReplyConnection.id == image.connection_id)
            .join(
                ReplyContact,
                and_(
                    ReplyContact.account_id == image.account_id,
                    ReplyContact.peer_id == image.peer_id,
                ),
            )
            .where(
                image.generation == config.generation,
                image.received_at >= config.activated_at,
                image.received_at <= at,
                image.sent_at >= utc(config.activated_at).replace(microsecond=0),
                image.sent_at <= at,
                ReplyAccount.worker_id == image.worker_id,
                ReplyAccount.active_connection_id == image.connection_id,
                ReplyProfile.active_account_id == image.account_id,
                ReplyProfile.binding_revision == image.binding_revision,
                Worker.is_blocked.is_(False),
                or_(
                    Worker.is_approved.is_(True), Worker.tg_id.in_(list(CFG.ADMIN_IDS))
                ),
                ReplyConnection.enabled.is_(True),
                ReplyConnection.can_reply.is_(True),
                ReplyContact.incoming_at > at - timedelta(hours=24),
                ReplyContact.incoming_at <= at,
                ~blacklist_expression(ReplyContact.peer_id, ReplyContact.username),
                ~primary,
                ~known,
                image_reply_ready_expression(image.account_id, image.peer_id,
                    image.worker_id, image.connection_id, image.sent_at),
                ~automatic_broadcast_expression(image.account_id, image.peer_id),
            )
            .order_by(image.received_at, image.id)
            .limit(100)
        )
        proofs, people = [], set()
        for photo in s.scalars(q):
            pair = photo.account_id, photo.peer_id
            if pair in people:
                continue
            people.add(pair)
            key = uuid4().hex
            s.add(
                ReplyOutgoing(
                    id=key,
                    worker_id=photo.worker_id,
                    account_id=photo.account_id,
                    peer_id=photo.peer_id,
                    connection_id=photo.connection_id,
                    binding_revision=photo.binding_revision,
                    source="request",
                    status="pending",
                    content=config.content,
                    created_at=at,
                    available_at=at,
                )
            )
            proofs.append(
                ReplyImageMessage(
                    outgoing_id=key,
                    account_id=photo.account_id,
                    peer_id=photo.peer_id,
                    image_id=photo.id,
                    generation=config.generation,
                    mode="photo",
                )
            )
        s.flush()
        s.add_all(proofs)
        return len(proofs)

    def next_id(self):
        if time.monotonic() >= getattr(self, "_scan_at", 0):
            self._scan_at = time.monotonic() + 2
            try:
                self.enqueue()
            except Exception:
                self._scan_at = time.monotonic() + 5
                # Existing durable recipients can still be processed when an
                # optional matching query fails. begin() rechecks every guard.
                LOG.exception(
                    "[autoresponder] Request matching failed; checking saved queue"
                )
        with session() as s:
            return s.scalar(
                select(ReplyOutgoing.id)
                .join(ReplyRequestMessageConfig, ReplyRequestMessageConfig.id == 1)
                .where(
                    ReplyRequestMessageConfig.enabled.is_(True),
                    generation_matches(ReplyRequestMessageConfig.generation),
                    ReplyOutgoing.source == "request",
                    ReplyOutgoing.status == "pending",
                    ReplyOutgoing.available_at <= now(),
                )
                .order_by(ReplyOutgoing.created_at, ReplyOutgoing.id)
                .limit(1)
            )

    def begin(self, key):
        with session() as s, s.begin():
            background_limits(s)
            row = s.get(ReplyOutgoing, key)
            if row is None or row.source != "request" or row.status != "pending":
                return None
            # enqueue() holds config while inserting Worker FK children. Use
            # that same order: Worker -> config can form an FK deadlock cycle.
            config = config_tx(s)
            worker = s.scalar(
                select(Worker).where(Worker.id == row.worker_id).with_for_update(key_share=True)
            )
            # A pause can commit while the worker lock is being acquired.
            s.refresh(row)
            if row.status != "pending" or utc(row.available_at) > now():
                return None
            message = s.get(ReplyRequestMessage, key)
            image_message = s.get(ReplyImageMessage, key)
            proof = message or image_message
            if (
                not config
                or not config.enabled
                or not proof
                or proof.generation != config.generation
            ):
                row.status, row.error, row.finished_at = (
                    "cancelled",
                    "Функция выключена или запуск изменился.",
                    now(),
                )
                return None
            boss = s.scalar(select(Worker).where(Worker.tg_id == config.owner_id))
            profile = s.get(ReplyProfile, row.worker_id)
            account = s.get(ReplyAccount, row.account_id)
            connection = s.get(ReplyConnection, row.connection_id)
            contact = s.get(ReplyContact, (row.account_id, row.peer_id))
            e = s.get(ReplyExposure, message.exposure_id) if message else None
            delivery = s.get(ReplyDelivery, message.exposure_id) if message else None
            original = s.get(ReplyOutgoing, message.exposure_id) if message else None
            mode = condition_mode(s, config)
            image = (
                s.get(ReplyIncomingImage, image_message.image_id)
                if image_message
                else None
            )
            reason = ""
            if (
                not is_owner(config.owner_id)
                or not allowed(boss)
                or not allowed(worker)
            ):
                reason = "Доступ владельца или траффера изменился."
            elif not (
                profile
                and profile.active_account_id == row.account_id
                and profile.binding_revision == row.binding_revision
                and account
                and account.worker_id == row.worker_id
                and account.active_connection_id == row.connection_id
                and connection
                and connection.enabled
                and connection.can_reply
                and not _primary(s, row.account_id)
            ):
                reason = "Рабочий аккаунт, привязка или право ответа изменились."
            elif (
                not contact
                or contact.incoming_at is None
                or not now() - timedelta(hours=24) < utc(contact.incoming_at) <= now()
            ):
                reason = "Окно ответа Telegram 24 часа закрыто."
            elif blacklisted(s, row.peer_id, contact.username):
                reason = "Получатель находится в общем чёрном списке."
            elif (
                (mode in {"request", "both"} and not message)
                or (mode in {"both", "photo"} and not image_message)
                or (
                    image_message
                    and (
                        image_message.mode != mode
                        or image_message.generation != config.generation
                    )
                )
            ):
                reason = "Условия отправки изменились."
            elif mode in {"request", "both"} and not (
                e
                and e.contains_link
                and not e.reason
                and e.sent_at
                and e.account_id == row.account_id
                and e.peer_id == row.peer_id
                and e.channel_id == message.channel_id
                and delivery
                and delivery.status == "sent"
                and delivery.message_id
                and original
                and original.source == "auto"
                and original.status == "sent"
                and original.telegram_date
            ):
                reason = "Отправка исходной ссылки больше не подтверждена."
            elif mode in {"both", "photo"} and not (
                image
                and image.generation == config.generation
                and image.worker_id == row.worker_id
                and image.account_id == row.account_id
                and image.peer_id == row.peer_id
                and image.connection_id == row.connection_id
                and image.binding_revision == row.binding_revision
                and utc(config.activated_at) <= utc(image.received_at) <= now()
                and utc(config.activated_at).replace(microsecond=0)
                <= utc(image.sent_at)
                <= now()
            ):
                reason = "Получение картинки от этого человека не подтверждено."
            if reason:
                row.status, row.error, row.finished_at = "skipped", reason, now()
                return None
            if mode in {"both", "photo"}:
                if s.scalar(select(automatic_broadcast_expression(row.account_id, row.peer_id))):
                    row.status, row.error, row.finished_at = "skipped", BROADCAST_DELIVERED_ERROR, now()
                    return None
                if (
                    not image_ready(s, row.account_id, row.peer_id, row.worker_id,
                                    row.connection_id, image.sent_at)
                    or (e and utc(image.sent_at) < utc(e.sent_at) + timedelta(seconds=IMAGE_REPLY_MIN_SECONDS))
                ):
                    row.status, row.error, row.finished_at = "skipped", IMAGE_REPLY_ERROR, now()
                    return None
                if s.scalar(select(automatic_broadcast_expression(row.account_id, row.peer_id, status="sending"))):
                    # Both senders acquire the same worker row before claiming
                    # a send, so neither can overtake an in-flight counterpart.
                    row.available_at = now() + timedelta(seconds=2)
                    return None
            row.status, row.attempted_at = "sending", now()
            row.attempts = (row.attempts or 0) + 1
            row.username_at_send = contact.username
            return dict(data(row), connection_stamp=_connection_stamp(s, row.connection_id))

    def finish(self, key, status, error="", messages=None, retry_after=0):
        with session() as s, s.begin():
            background_limits(s)
            # Use the same config lock as disabling before locking an outgoing
            # row. A late 429 must never revive cancelled or old-generation work.
            config = config_tx(s)
            message = s.get(ReplyRequestMessage, key) or s.get(ReplyImageMessage, key)
            if status == "pending" and (
                not config
                or not config.enabled
                or not message
                or message.generation != config.generation
            ):
                status, error = "cancelled", "Функция выключена или запуск изменился."
            finish_outgoing(s, key, status, error, messages, retry_after)

    def complete(self):
        return None


REQUEST_STORE = RequestMessageStore()
