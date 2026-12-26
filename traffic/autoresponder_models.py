"""Account automation data, deliberately separate from offer lead accounting."""

from __future__ import annotations

from datetime import datetime
import logging
from sqlalchemy import (
    BigInteger,
    Boolean,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    text,
    event,
    inspect,
    select,
    update,
    UniqueConstraint,
)
from sqlalchemy.orm import Mapped, mapped_column
from db import Base, Worker, EVENT_ID_TYPE


class ReplyWorkerAccess(Base):
    """Personal autoresponder permission; a missing row means access is allowed."""

    __tablename__ = "ar_worker_access"
    worker_id: Mapped[int] = mapped_column(
        ForeignKey("workers.id", ondelete="CASCADE"), primary_key=True
    )
    denied: Mapped[bool] = mapped_column(Boolean, default=False)
    revision: Mapped[int] = mapped_column(Integer, default=0)
    pairing_allowed: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("false"))
    link_resume_required: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("false"))


class ReplyAccount(Base):
    __tablename__ = "ar_accounts"
    tg_id: Mapped[int] = mapped_column(
        BigInteger, primary_key=True, autoincrement=False
    )
    worker_id: Mapped[int | None] = mapped_column(
        ForeignKey("workers.id", ondelete="CASCADE"), index=True
    )
    name: Mapped[str] = mapped_column(String(256), default="")
    username: Mapped[str | None] = mapped_column(String(64))
    active_connection_id: Mapped[str | None] = mapped_column(String(256))


class ReplyConnection(Base):
    __tablename__ = "ar_connections"
    id: Mapped[str] = mapped_column(String(256), primary_key=True)
    account_id: Mapped[int] = mapped_column(
        ForeignKey("ar_accounts.tg_id", ondelete="CASCADE"), index=True
    )
    enabled: Mapped[bool] = mapped_column(Boolean, default=False)
    can_reply: Mapped[bool] = mapped_column(Boolean, default=False)
    can_read: Mapped[bool] = mapped_column(Boolean, default=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    update_id: Mapped[int] = mapped_column(BigInteger, default=0)


class ReplyProfile(Base):
    __tablename__ = "ar_profiles"
    worker_id: Mapped[int] = mapped_column(
        ForeignKey("workers.id", ondelete="CASCADE"), primary_key=True
    )
    active_account_id: Mapped[int | None] = mapped_column(
        ForeignKey("ar_accounts.tg_id")
    )
    enabled: Mapped[bool] = mapped_column(Boolean, default=False)
    revision: Mapped[int] = mapped_column(Integer, default=0)
    binding_revision: Mapped[int] = mapped_column(Integer, default=0)
    reply_text: Mapped[str] = mapped_column(
        Text, default="Привет! Вот ссылка, о которой ты спрашивал."
    )
    button_url: Mapped[str] = mapped_column(Text, default="")
    button_text: Mapped[str] = mapped_column(String(64), default="Открыть ссылку")
    use_button: Mapped[bool] = mapped_column(Boolean, default=False)
    delay_seconds: Mapped[int] = mapped_column(Integer, default=5)


class ReplyPairing(Base):
    __tablename__ = "ar_pairings"
    id: Mapped[str] = mapped_column(String(32), primary_key=True)
    token_hash: Mapped[str] = mapped_column(String(64), unique=True)
    worker_id: Mapped[int] = mapped_column(
        ForeignKey("workers.id", ondelete="CASCADE"), index=True
    )
    revision: Mapped[int] = mapped_column(Integer)
    account_id: Mapped[int | None] = mapped_column(ForeignKey("ar_accounts.tg_id"))
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    status: Mapped[str] = mapped_column(String(20), default="waiting")
    owner_approved: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("false"))


class ReplyDialog(Base):
    __tablename__ = "ar_dialogs"
    account_id: Mapped[int] = mapped_column(
        ForeignKey("ar_accounts.tg_id", ondelete="CASCADE"), primary_key=True
    )
    peer_id: Mapped[int] = mapped_column(
        BigInteger, primary_key=True, autoincrement=False
    )
    worker_id: Mapped[int] = mapped_column(
        ForeignKey("workers.id", ondelete="CASCADE"), index=True
    )
    username: Mapped[str | None] = mapped_column(String(64))
    name: Mapped[str] = mapped_column(String(256), default="")
    last_incoming_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    reply_state: Mapped[str] = mapped_column(String(20), default="new")
    reply_step: Mapped[int] = mapped_column(Integer, default=0)
    current_job_id: Mapped[str | None] = mapped_column(String(32))
    __table_args__ = (
        Index("ix_ar_dialog_worker_people", "worker_id", "peer_id", "reply_state"),
    )


class ReplyInbox(Base):
    __tablename__ = "ar_inbox"
    id: Mapped[str] = mapped_column(String(512), primary_key=True)
    payload: Mapped[str] = mapped_column(Text)
    status: Mapped[str] = mapped_column(String(20), default="queued")
    available_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    __table_args__ = (Index("ix_ar_inbox_dispatch", "status", "available_at"),)


class ReplyJob(Base):
    __tablename__ = "ar_jobs"
    id: Mapped[str] = mapped_column(String(32), primary_key=True)
    worker_id: Mapped[int] = mapped_column(
        ForeignKey("workers.id", ondelete="CASCADE"), index=True
    )
    account_id: Mapped[int] = mapped_column(
        ForeignKey("ar_accounts.tg_id", ondelete="CASCADE")
    )
    connection_id: Mapped[str] = mapped_column(String(256))
    peer_id: Mapped[int] = mapped_column(BigInteger)
    incoming_id: Mapped[int] = mapped_column(BigInteger)
    topic_id: Mapped[int | None] = mapped_column(BigInteger)
    revision: Mapped[int] = mapped_column(Integer)
    settings: Mapped[str] = mapped_column(Text)
    status: Mapped[str] = mapped_column(String(20), default="queued")
    reply_step: Mapped[int] = mapped_column(Integer, default=0)
    read_done: Mapped[bool] = mapped_column(Boolean, default=False)
    due_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    available_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    error: Mapped[str] = mapped_column(Text, default="")
    __table_args__ = (
        Index("ix_ar_jobs_dispatch", "status", "available_at"),
        Index("ix_ar_jobs_worker_status", "worker_id", "status"),
        Index("ix_ar_jobs_recipient_status", "account_id", "peer_id", "status"),
        Index("ix_ar_jobs_peer_history", "peer_id", "status", "created_at"),
    )


class ReplyDelivery(Base):
    __tablename__ = "ar_deliveries"
    id: Mapped[str] = mapped_column(String(32), primary_key=True)
    job_id: Mapped[str] = mapped_column(
        ForeignKey("ar_jobs.id", ondelete="CASCADE"), index=True
    )
    worker_id: Mapped[int] = mapped_column(
        ForeignKey("workers.id", ondelete="CASCADE"), index=True
    )
    part: Mapped[str] = mapped_column(String(12))
    status: Mapped[str] = mapped_column(String(20), default="sending")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    message_id: Mapped[int | None] = mapped_column(BigInteger)
    error: Mapped[str] = mapped_column(Text, default="")
    __table_args__ = (
        Index("ix_ar_delivery_history", "worker_id", "created_at", "id"),
        Index("ix_ar_delivery_worker_status", "worker_id", "status"),
    )


class ReplyNotice(Base):
    __tablename__ = "ar_notices"
    id: Mapped[str] = mapped_column(String(32), primary_key=True)
    chat_id: Mapped[int] = mapped_column(BigInteger)
    text: Mapped[str] = mapped_column(Text)
    callback: Mapped[str | None] = mapped_column(String(64))
    status: Mapped[str] = mapped_column(String(20), default="queued")
    available_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    __table_args__ = (Index("ix_ar_notices_dispatch", "status", "available_at"),)


class ReplyContact(Base):
    __tablename__ = "ar_contacts"
    account_id: Mapped[int] = mapped_column(
        ForeignKey("ar_accounts.tg_id", ondelete="CASCADE"), primary_key=True
    )
    peer_id: Mapped[int] = mapped_column(
        BigInteger, primary_key=True, autoincrement=False
    )
    incoming_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    premium: Mapped[bool | None] = mapped_column(Boolean)
    username: Mapped[str | None] = mapped_column(String(64))
    name: Mapped[str] = mapped_column(String(256), default="")
    __table_args__ = (
        Index("ix_ar_contacts_window", "account_id", "incoming_at"),
        Index("ix_ar_contacts_peer", "peer_id"),
    )


class ReplyAccountInfo(Base):
    __tablename__ = "ar_account_info"
    account_id: Mapped[int] = mapped_column(
        ForeignKey("ar_accounts.tg_id", ondelete="CASCADE"), primary_key=True
    )
    premium: Mapped[bool | None] = mapped_column(Boolean)
    first_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    last_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class ReplyAlias(Base):
    __tablename__ = "ar_aliases"
    username: Mapped[str] = mapped_column(String(64), primary_key=True)
    peer_id: Mapped[int] = mapped_column(
        BigInteger, primary_key=True, autoincrement=False
    )


class ReplyCampaign(Base):
    __tablename__ = "ar_campaigns"
    id: Mapped[str] = mapped_column(String(12), primary_key=True)
    owner_id: Mapped[int] = mapped_column(BigInteger)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    status: Mapped[str] = mapped_column(String(20), default="draft")
    senders: Mapped[str] = mapped_column(Text, default="[]")
    recipient_limit: Mapped[int] = mapped_column(Integer, default=100)
    premium_only: Mapped[bool] = mapped_column(Boolean, default=False)
    include_unknown: Mapped[bool] = mapped_column(Boolean, default=False)
    content: Mapped[str] = mapped_column(Text, default="[]")
    content_updated_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    revision: Mapped[int] = mapped_column(Integer, default=0)
    note: Mapped[str] = mapped_column(String(800), default="")
    __table_args__ = (
        Index("ix_ar_campaign_recent", "created_at"),
        Index(
            "ix_ar_campaign_single_automatic",
            "status",
            unique=True,
            postgresql_where=text("status = 'automatic'"),
            sqlite_where=text("status = 'automatic'"),
        ),
        Index(
            "ix_ar_campaign_single_running",
            "status",
            unique=True,
            postgresql_where=text("status = 'running'"),
            sqlite_where=text("status = 'running'"),
        ),
    )


class ReplyCampaignAutomation(Base):
    __tablename__ = "ar_campaign_automation"
    campaign_id: Mapped[str] = mapped_column(
        ForeignKey("ar_campaigns.id", ondelete="CASCADE"), primary_key=True
    )
    delay_seconds: Mapped[int] = mapped_column(Integer, default=21600)
    # Freeze account ownership/binding at activation; a replaced or rebound
    # account must never silently resume somebody else's automatic campaign.
    bindings: Mapped[str] = mapped_column(Text, default="{}")


class ReplyMassCampaign(Base):
    """One-off send to eligible dialogs regardless of past campaigns."""

    __tablename__ = "ar_mass_campaigns"
    campaign_id: Mapped[str] = mapped_column(
        ForeignKey("ar_campaigns.id", ondelete="CASCADE"), primary_key=True
    )


class ReplyCampaignAudience(Base):
    """Accounts included in the last explicit one-off campaign start/resume."""

    __tablename__ = "ar_campaign_audiences"
    campaign_id: Mapped[str] = mapped_column(
        ForeignKey("ar_campaigns.id", ondelete="CASCADE"), primary_key=True
    )
    senders: Mapped[str] = mapped_column(Text, default="[]")


class ReplyCampaignPost(Base):
    """Optional account-specific post; old campaigns keep their common post."""

    __tablename__ = "ar_campaign_posts"
    campaign_id: Mapped[str] = mapped_column(
        ForeignKey("ar_campaigns.id", ondelete="CASCADE"), primary_key=True
    )
    account_id: Mapped[int] = mapped_column(
        ForeignKey("ar_accounts.tg_id", ondelete="CASCADE"), primary_key=True
    )
    content: Mapped[str] = mapped_column(Text)


class ReplyOutgoing(Base):
    """Owner history and campaign queue; auto sends share this journal."""

    __tablename__ = "ar_outgoing"
    id: Mapped[str] = mapped_column(String(32), primary_key=True)
    campaign_id: Mapped[str | None] = mapped_column(
        ForeignKey("ar_campaigns.id"), index=True
    )
    worker_id: Mapped[int] = mapped_column(
        ForeignKey("workers.id", ondelete="CASCADE"), index=True
    )
    account_id: Mapped[int] = mapped_column(
        ForeignKey("ar_accounts.tg_id", ondelete="CASCADE")
    )
    peer_id: Mapped[int] = mapped_column(BigInteger, index=True)
    connection_id: Mapped[str] = mapped_column(String(256))
    binding_revision: Mapped[int | None] = mapped_column(Integer)
    source: Mapped[str] = mapped_column(String(12))
    status: Mapped[str] = mapped_column(String(20), index=True)
    content: Mapped[str] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    attempted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    telegram_date: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    attempts: Mapped[int | None] = mapped_column(Integer, default=0)
    message_ids: Mapped[str] = mapped_column(Text, default="[]")
    username_at_send: Mapped[str | None] = mapped_column(String(64))
    error: Mapped[str] = mapped_column(String(800), default="")
    available_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    __table_args__ = (
        Index(
            "ix_ar_outgoing_campaign_peer",
            "campaign_id",
            "account_id",
            "peer_id",
            unique=True,
        ),
        Index("ix_ar_outgoing_history", "created_at", "id"),
        Index("ix_ar_outgoing_peer_history", "peer_id", "created_at", "id"),
        Index("ix_ar_outgoing_broadcast_guard", "account_id", "peer_id", "source", "status"),
    )


class ReplyPost(Base):
    """Immutable used post version, shared across its deliveries/accounts."""

    __tablename__ = "ar_posts"
    id: Mapped[int] = mapped_column(EVENT_ID_TYPE, primary_key=True, autoincrement=True)
    worker_id: Mapped[int] = mapped_column(ForeignKey("workers.id", ondelete="CASCADE"))
    content_hash: Mapped[str] = mapped_column(String(64))
    settings: Mapped[str] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    __table_args__ = (
        UniqueConstraint("worker_id", "content_hash", name="uq_ar_post_version"),
    )


class ReplyExposure(Base):
    """Actual URL-bearing auto reply, frozen before the Telegram request.

    Offer metadata intentionally survives offer deletion. Delivery status is
    authoritative; unknown/rejected RPCs never enter confirmed conversion.
    """

    __tablename__ = "ar_exposures"
    delivery_id: Mapped[str] = mapped_column(
        ForeignKey("ar_deliveries.id", ondelete="CASCADE"), primary_key=True
    )
    post_id: Mapped[int] = mapped_column(ForeignKey("ar_posts.id"), index=True)
    contains_link: Mapped[bool] = mapped_column(Boolean, default=True)
    worker_id: Mapped[int] = mapped_column(ForeignKey("workers.id", ondelete="CASCADE"))
    account_id: Mapped[int] = mapped_column(BigInteger)
    peer_id: Mapped[int] = mapped_column(BigInteger)
    offer_id: Mapped[int | None] = mapped_column(Integer)
    channel_id: Mapped[int | None] = mapped_column(BigInteger)
    offer_title: Mapped[str] = mapped_column(String(128), default="")
    invite_link: Mapped[str] = mapped_column(Text, default="")
    invite_code: Mapped[str] = mapped_column(String(255), default="")
    incoming_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    requested_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    request_watermark: Mapped[int | None] = mapped_column(BigInteger)
    sent_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    deadline_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    reason: Mapped[str] = mapped_column(String(240), default="")
    __table_args__ = (
        Index("ix_ar_exposure_offer_people", "offer_id", "peer_id", "sent_at"),
        Index("ix_ar_exposure_worker_people", "worker_id", "peer_id", "sent_at"),
        Index("ix_ar_exposure_sent", "sent_at", "peer_id"),
    )


class ReplyConversionAlert(Base):
    """Presence means a low-conversion notice has already been queued."""

    __tablename__ = "ar_conversion_alerts"
    worker_id: Mapped[int] = mapped_column(
        ForeignKey("workers.id", ondelete="CASCADE"), primary_key=True
    )


class ReplyRequestMessageConfig(Base):
    __tablename__ = "ar_request_message_config"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    enabled: Mapped[bool] = mapped_column(Boolean, default=False)
    revision: Mapped[int] = mapped_column(Integer, default=0)
    generation: Mapped[int] = mapped_column(Integer, default=0)
    owner_id: Mapped[int | None] = mapped_column(BigInteger)
    content: Mapped[str] = mapped_column(Text, default="[]")
    activated_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    min_event_id: Mapped[int] = mapped_column(BigInteger, default=0)


class ReplyRequestMessage(Base):
    __tablename__ = "ar_request_messages"
    outgoing_id: Mapped[str] = mapped_column(
        ForeignKey("ar_outgoing.id", ondelete="CASCADE"), primary_key=True
    )
    account_id: Mapped[int] = mapped_column(BigInteger)
    peer_id: Mapped[int] = mapped_column(BigInteger)
    channel_id: Mapped[int] = mapped_column(BigInteger)
    # Evidence snapshots have no FK into the main request pipeline: archiving
    # a request or deleting an offer must never depend on optional automation.
    exposure_id: Mapped[str] = mapped_column(String(32))
    request_event_id: Mapped[int] = mapped_column(BigInteger, unique=True)
    request_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    generation: Mapped[int] = mapped_column(Integer)
    __table_args__ = (
        UniqueConstraint(
            "account_id",
            "peer_id",
            "channel_id",
            name="uq_ar_request_message_recipient",
        ),
    )


class ReplyRequestCondition(Base):
    """Additional settings preserve the existing request-only schema/data."""

    __tablename__ = "ar_request_conditions"
    config_id: Mapped[int] = mapped_column(
        ForeignKey("ar_request_message_config.id", ondelete="CASCADE"), primary_key=True
    )
    mode: Mapped[str] = mapped_column(String(16), default="request")


class ReplyIncomingImage(Base):
    """First qualifying image per person, binding and activation; no media download."""

    __tablename__ = "ar_incoming_images"
    id: Mapped[str] = mapped_column(String(32), primary_key=True)
    worker_id: Mapped[int] = mapped_column(ForeignKey("workers.id", ondelete="CASCADE"))
    account_id: Mapped[int] = mapped_column(
        ForeignKey("ar_accounts.tg_id", ondelete="CASCADE")
    )
    peer_id: Mapped[int] = mapped_column(BigInteger)
    connection_id: Mapped[str] = mapped_column(String(256))
    binding_revision: Mapped[int] = mapped_column(Integer)
    generation: Mapped[int] = mapped_column(Integer)
    message_id: Mapped[int] = mapped_column(BigInteger)
    kind: Mapped[str] = mapped_column(String(16))
    sent_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    __table_args__ = (
        UniqueConstraint(
            "account_id",
            "peer_id",
            "worker_id",
            "binding_revision",
            "generation",
            name="uq_ar_image_person_activation",
        ),
        Index("ix_ar_images_generation", "generation", "received_at", "id"),
    )


class ReplyImageMessage(Base):
    """Image condition evidence, optionally paired with a request-message row."""

    __tablename__ = "ar_image_messages"
    outgoing_id: Mapped[str] = mapped_column(
        ForeignKey("ar_outgoing.id", ondelete="CASCADE"), primary_key=True
    )
    account_id: Mapped[int] = mapped_column(BigInteger)
    peer_id: Mapped[int] = mapped_column(BigInteger)
    image_id: Mapped[str] = mapped_column(String(32))
    generation: Mapped[int] = mapped_column(Integer)
    mode: Mapped[str] = mapped_column(String(16))
    __table_args__ = (
        Index("ix_ar_image_message_person", "account_id", "peer_id", "mode"),
        Index(
            "ix_ar_image_message_single_photo",
            "account_id",
            "peer_id",
            unique=True,
            postgresql_where=text("mode = 'photo'"),
            sqlite_where=text("mode = 'photo'"),
        ),
    )


class ReplyLinkAutomation(Base):
    __tablename__ = "ar_link_automation"
    worker_id: Mapped[int] = mapped_column(
        ForeignKey("workers.id", ondelete="CASCADE"), primary_key=True
    )
    enabled: Mapped[bool] = mapped_column(Boolean, default=False)
    version: Mapped[int] = mapped_column(Integer, default=1)
    status: Mapped[str] = mapped_column(String(32), default="off")
    reason: Mapped[str] = mapped_column(String(800), default="")
    applied_offer_id: Mapped[int | None] = mapped_column(BigInteger)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class ReplyLinkJob(Base):
    __tablename__ = "ar_link_jobs"
    id: Mapped[str] = mapped_column(String(32), primary_key=True)
    worker_id: Mapped[int] = mapped_column(
        ForeignKey("workers.id", ondelete="CASCADE"), index=True
    )
    # Retain remote-invite checkpoints if an offer is deleted during creation.
    offer_id: Mapped[int] = mapped_column(BigInteger)
    channel_id: Mapped[int] = mapped_column(BigInteger)
    version: Mapped[int] = mapped_column(Integer)
    status: Mapped[str] = mapped_column(String(20), default="queued")
    available_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    remote_state: Mapped[str] = mapped_column(String(20), default="")
    remote_url: Mapped[str] = mapped_column(Text, default="")
    error: Mapped[str] = mapped_column(String(800), default="")
    __table_args__ = (
        UniqueConstraint(
            "worker_id", "offer_id", "version", name="uq_ar_link_generation"
        ),
        Index("ix_ar_link_dispatch", "status", "available_at"),
    )


@event.listens_for(Worker, "after_update")
def stop_on_access_change(_mapper, connection, worker):
    """Canonical approval/blacklist actions invalidate automation atomically.

    All application access changes use the Worker ORM. A later unblock must
    not revive old jobs. An already executing Telegram request can finish.
    """
    state = inspect(worker)
    lost = (
        True in state.attrs.is_blocked.history.added
        or False in state.attrs.is_approved.history.added
    )
    became_primary = True in state.attrs.is_approved.history.added
    if not lost and not became_primary:
        return
    conditions = []
    if lost:
        conditions.append(ReplyProfile.worker_id == worker.id)
    if became_primary:
        conditions.append(ReplyProfile.active_account_id == worker.tg_id)
    from sqlalchemy import or_

    affected = select(ReplyProfile.worker_id).where(or_(*conditions))
    try:
        # An optional automation table may fail. Preserve the MAIN access
        # decision, including on PostgreSQL where a SQL error aborts a txn.
        with connection.begin_nested():
            connection.execute(
                update(ReplyJob)
                .where(
                    ReplyJob.worker_id.in_(affected),
                    ReplyJob.status.in_(["queued", "processing"]),
                )
                .values(status="cancelled", error="Доступ траффера изменился.")
            )
            connection.execute(
                update(ReplyOutgoing)
                .where(
                    ReplyOutgoing.worker_id.in_(affected),
                    ReplyOutgoing.status == "pending",
                )
                .values(status="skipped", error="Доступ траффера изменился.")
            )
            connection.execute(
                update(ReplyProfile)
                .where(or_(*conditions))
                .values(enabled=False, revision=ReplyProfile.revision + 1)
            )
            connection.execute(
                update(ReplyLinkJob)
                .where(
                    ReplyLinkJob.worker_id.in_(affected),
                    ReplyLinkJob.status.in_(["queued", "processing", "retry"]),
                )
                .values(status="cancelled", error="Доступ траффера изменился.")
            )
            connection.execute(
                update(ReplyLinkAutomation)
                .where(ReplyLinkAutomation.worker_id.in_(affected))
                .values(
                    enabled=False,
                    version=ReplyLinkAutomation.version + 1,
                    status="off",
                    reason="Доступ траффера изменился.",
                )
            )
    except Exception:
        logging.getLogger(__name__).exception(
            "[autoresponder] Queue invalidation failed; main access decision preserved"
        )
