"""Persistent configuration, bot identities and viewer progress for funnels."""

from datetime import datetime

from sqlalchemy import BigInteger, Boolean, DateTime, ForeignKey, Index, Integer, JSON, LargeBinary, String, Text, event, false, inspect, select, update
from sqlalchemy.orm import Mapped, mapped_column

from db import Base, Worker


class Funnel(Base):
    __tablename__ = "funnels"

    worker_id: Mapped[int] = mapped_column(ForeignKey("workers.id", ondelete="CASCADE"), primary_key=True)
    bot_id: Mapped[int | None] = mapped_column(BigInteger, unique=True)
    enabled: Mapped[bool] = mapped_column(Boolean, default=True)
    paused: Mapped[bool] = mapped_column(Boolean, default=False)
    auto: Mapped[bool] = mapped_column(Boolean, default=True)
    manual_link_id: Mapped[int | None] = mapped_column(ForeignKey("worker_offer_links.id", ondelete="SET NULL"))
    auto_link_id: Mapped[int | None] = mapped_column(ForeignKey("worker_offer_links.id", ondelete="SET NULL"))
    restored_link_id: Mapped[int | None] = mapped_column(ForeignKey("worker_offer_links.id", ondelete="SET NULL"))
    config: Mapped[dict] = mapped_column(JSON, default=dict)
    config_version: Mapped[int] = mapped_column(Integer, default=1)
    generation: Mapped[int] = mapped_column(Integer, default=0)
    route_status: Mapped[str] = mapped_column(String(80), default="")


class FunnelTemplate(Base):
    __tablename__ = "funnel_templates"

    worker_id: Mapped[int] = mapped_column(ForeignKey("funnels.worker_id", ondelete="CASCADE"), primary_key=True)
    config: Mapped[dict] = mapped_column(JSON)


class FunnelBot(Base):
    __tablename__ = "funnel_bots"

    bot_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    worker_id: Mapped[int] = mapped_column(ForeignKey("funnels.worker_id", ondelete="CASCADE"), index=True)
    username: Mapped[str] = mapped_column(String(64))
    ciphertext: Mapped[str] = mapped_column(Text, default="")
    status: Mapped[str] = mapped_column(String(24), default="starting")
    offset: Mapped[int | None] = mapped_column(BigInteger)


class FunnelViewer(Base):
    __tablename__ = "funnel_viewers"

    bot_id: Mapped[int] = mapped_column(ForeignKey("funnel_bots.bot_id", ondelete="CASCADE"), primary_key=True)
    user_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    test: Mapped[bool] = mapped_column(Boolean, primary_key=True)
    offer_id: Mapped[int | None] = mapped_column(BigInteger)
    assigned_link_id: Mapped[int | None] = mapped_column(BigInteger)
    switch_gate_pending: Mapped[bool] = mapped_column(Boolean, default=False, server_default=false())
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    entered_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    reminder_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), index=True)
    reminder_link_id: Mapped[int | None] = mapped_column(ForeignKey("worker_offer_links.id", ondelete="SET NULL"))
    reminder_kind: Mapped[str] = mapped_column(String(24), default="")
    reminder_stage: Mapped[int] = mapped_column(Integer, default=-1)
    reminder_media_sent: Mapped[bool] = mapped_column(Boolean, default=False)
    reminder_sent_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    stage: Mapped[int] = mapped_column(Integer, default=-1)
    config: Mapped[dict] = mapped_column(JSON, default=dict)
    photos: Mapped[dict] = mapped_column(JSON, default=dict)
    last_update: Mapped[int] = mapped_column(BigInteger, default=-1)
    last_album: Mapped[str] = mapped_column(String(80), default="")


class FunnelExposure(Base):
    __tablename__ = "funnel_exposures"

    bot_id: Mapped[int] = mapped_column(ForeignKey("funnel_bots.bot_id", ondelete="CASCADE"), primary_key=True)
    user_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    link_id: Mapped[int] = mapped_column(ForeignKey("worker_offer_links.id", ondelete="CASCADE"), primary_key=True)
    shown_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    confirmed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    __table_args__ = (Index("idx_funnel_exposure_link_viewer", "link_id", "user_id"),)


class FunnelMedia(Base):
    __tablename__ = "funnel_media"

    id: Mapped[str] = mapped_column(String(32), primary_key=True)
    worker_id: Mapped[int] = mapped_column(ForeignKey("funnels.worker_id", ondelete="CASCADE"), index=True)
    kind: Mapped[str] = mapped_column(String(16))
    filename: Mapped[str] = mapped_column(String(160))
    content: Mapped[bytes] = mapped_column(LargeBinary, deferred=True)
    file_bot_id: Mapped[int] = mapped_column(BigInteger)
    file_id: Mapped[str] = mapped_column(Text)


class FunnelBroadcast(Base):
    __tablename__ = "funnel_broadcasts"

    bot_id: Mapped[int] = mapped_column(ForeignKey("funnel_bots.bot_id", ondelete="CASCADE"), primary_key=True)
    run_id: Mapped[int] = mapped_column(Integer, default=1)
    generation: Mapped[int] = mapped_column(Integer)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    text: Mapped[str] = mapped_column(Text)
    media_id: Mapped[str | None] = mapped_column(String(32))
    cursor: Mapped[int] = mapped_column(BigInteger, default=0)
    sent: Mapped[int] = mapped_column(Integer, default=0)
    status: Mapped[str] = mapped_column(String(16), default="queued")


class FunnelBroadcastDelivery(Base):
    __tablename__ = "funnel_broadcast_deliveries"

    bot_id: Mapped[int] = mapped_column(ForeignKey("funnel_bots.bot_id", ondelete="CASCADE"), primary_key=True)
    run_id: Mapped[int] = mapped_column(Integer, primary_key=True)
    user_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    status: Mapped[str] = mapped_column(String(16), index=True)
    retry_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), index=True)
    media_sent: Mapped[bool] = mapped_column(Boolean, default=False)
    remaining_text: Mapped[str | None] = mapped_column(Text)
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    last_error: Mapped[str] = mapped_column(String(160), default="")
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))

    __table_args__ = (
        Index("idx_funnel_broadcast_delivery_due", "bot_id", "run_id", "status", "retry_at"),
    )


class FunnelOutbox(Base):
    __tablename__ = "funnel_outbox"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    bot_id: Mapped[int] = mapped_column(ForeignKey("funnel_bots.bot_id", ondelete="CASCADE"), index=True)
    generation: Mapped[int] = mapped_column(Integer)
    user_id: Mapped[int] = mapped_column(BigInteger, index=True)
    test: Mapped[bool] = mapped_column(Boolean, default=False)
    screen_kind: Mapped[str] = mapped_column(String(16), default="stage")
    stage: Mapped[int] = mapped_column(Integer, default=-1)
    link_id: Mapped[int | None] = mapped_column(ForeignKey("worker_offer_links.id", ondelete="SET NULL"))
    text: Mapped[str] = mapped_column(Text)
    markup_json: Mapped[dict | None] = mapped_column(JSON)
    media_id: Mapped[str | None] = mapped_column(String(32))
    media_sent: Mapped[bool] = mapped_column(Boolean, default=False)
    status: Mapped[str] = mapped_column(String(16), index=True, default="claimed")
    retry_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), index=True)
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    last_error: Mapped[str] = mapped_column(String(160), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    updated_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    sent_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    __table_args__ = (
        Index("idx_funnel_outbox_due", "bot_id", "generation", "status", "retry_at"),
    )


class ToolInviteAttempt(Base):
    __tablename__ = "tool_invite_attempts"

    # A completed remote creation still needs cleanup after a local offer deletion.
    offer_id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=False)
    worker_id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=False)
    slot_key: Mapped[str] = mapped_column(String(64), primary_key=True)
    status: Mapped[str] = mapped_column(String(16), index=True)
    channel_id: Mapped[int] = mapped_column(BigInteger)
    billing_basis: Mapped[str] = mapped_column(String(24))
    name: Mapped[str] = mapped_column(String(32))
    url: Mapped[str] = mapped_column(Text, default="")
    retry_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


@event.listens_for(Worker, "after_update")
def cancel_reminders_on_access_loss(_mapper, connection, worker):
    state = inspect(worker).attrs
    changed = state.is_blocked.history.has_changes() or state.is_approved.history.has_changes()
    if changed and (worker.is_blocked or not worker.is_approved) and inspect(connection).has_table("funnel_viewers"):
        bot = select(Funnel.bot_id).where(Funnel.worker_id == worker.id).scalar_subquery()
        connection.execute(update(FunnelViewer).where(FunnelViewer.bot_id == bot).values(
            reminder_at=None, reminder_kind="", reminder_stage=-1, reminder_media_sent=False,
        ))
        if inspect(connection).has_table("funnel_outbox"):
            connection.execute(update(FunnelOutbox).where(
                FunnelOutbox.bot_id == bot, FunnelOutbox.status.in_(("pending", "claimed", "retry")),
            ).values(status="superseded", retry_at=None))
