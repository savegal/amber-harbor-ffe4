"""Persistent configuration, bot identities and viewer progress for funnels."""

from datetime import datetime

from sqlalchemy import BigInteger, Boolean, DateTime, ForeignKey, Index, Integer, JSON, LargeBinary, String, Text, event, false, inspect, select, update
from sqlalchemy.orm import Mapped, mapped_column

from db import Base, Worker


class FunnelSettings:
    bot_id: Mapped[int | None] = mapped_column(BigInteger, unique=True)
    enabled: Mapped[bool] = mapped_column(Boolean, default=True)
    paused: Mapped[bool] = mapped_column(Boolean, default=False)
    auto: Mapped[bool] = mapped_column(Boolean, default=True)
    target_offer_id: Mapped[int | None] = mapped_column(ForeignKey("offers.id", ondelete="SET NULL"))
    manual_link_id: Mapped[int | None] = mapped_column(ForeignKey("worker_offer_links.id", ondelete="SET NULL"))
    auto_link_id: Mapped[int | None] = mapped_column(ForeignKey("worker_offer_links.id", ondelete="SET NULL"))
    restored_link_id: Mapped[int | None] = mapped_column(ForeignKey("worker_offer_links.id", ondelete="SET NULL"))
    config: Mapped[dict] = mapped_column(JSON, default=dict)
    config_version: Mapped[int] = mapped_column(Integer, default=1)
    generation: Mapped[int] = mapped_column(Integer, default=0)
    route_status: Mapped[str] = mapped_column(String(80), default="")


class Funnel(FunnelSettings, Base):
    """Original slot also owns worker-wide permissions, media and templates."""
    __tablename__ = "funnels"

    worker_id: Mapped[int] = mapped_column(ForeignKey("workers.id", ondelete="CASCADE"), primary_key=True)


class ExtraFunnel(FunnelSettings, Base):
    __tablename__ = "extra_funnels"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    worker_id: Mapped[int] = mapped_column(ForeignKey("funnels.worker_id", ondelete="CASCADE"), index=True)


def worker_funnels(s, worker_id, *, lock=False):
    first = s.get(Funnel, worker_id, with_for_update=lock)
    if not first:
        return []
    query = select(ExtraFunnel).where(ExtraFunnel.worker_id == worker_id).order_by(ExtraFunnel.id)
    return [first, *s.scalars(query.with_for_update() if lock else query)]


def bot_funnel(s, identity, *, lock=False, refresh=False):
    """Resolve the exact running bot, never another bot of the same owner."""
    if not identity:
        return None
    root = s.get(Funnel, identity.worker_id, with_for_update=lock, populate_existing=refresh)
    if not root or root.bot_id == identity.bot_id:
        return root
    query = select(ExtraFunnel).where(ExtraFunnel.worker_id == identity.worker_id,
                                      ExtraFunnel.bot_id == identity.bot_id)
    if lock:
        query = query.with_for_update()
    return s.scalar(query.execution_options(populate_existing=refresh))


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
        bots = select(FunnelBot.bot_id).where(FunnelBot.worker_id == worker.id)
        connection.execute(update(FunnelViewer).where(FunnelViewer.bot_id.in_(bots)).values(
            reminder_at=None, reminder_kind="", reminder_stage=-1, reminder_media_sent=False,
        ))
        if inspect(connection).has_table("funnel_outbox"):
            connection.execute(update(FunnelOutbox).where(
                FunnelOutbox.bot_id.in_(bots), FunnelOutbox.status.in_(("pending", "claimed", "retry")),
            ).values(status="superseded", retry_at=None))


class FunnelEvent(Base):
    """Telegram events not derivable from a viewer's current progress."""
    __tablename__ = "funnel_events"
    bot_id: Mapped[int] = mapped_column(ForeignKey("funnel_bots.bot_id", ondelete="CASCADE"), primary_key=True)
    user_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    kind: Mapped[str] = mapped_column(String(20), primary_key=True)
    sequence: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    slot: Mapped[int] = mapped_column(Integer, primary_key=True, default=0)
    at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    label: Mapped[str | None] = mapped_column(String(80))
    url: Mapped[str | None] = mapped_column(Text)
    __table_args__ = (Index("idx_funnel_events_period", "bot_id", "kind", "at"),)


class FunnelContact(Base):
    __tablename__ = "funnel_contacts"
    bot_id: Mapped[int] = mapped_column(ForeignKey("funnel_bots.bot_id", ondelete="CASCADE"), primary_key=True)
    user_id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    blocked: Mapped[bool] = mapped_column(Boolean)
    changed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    update_id: Mapped[int] = mapped_column(BigInteger)
