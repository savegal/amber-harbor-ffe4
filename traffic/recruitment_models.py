"""Private recruitment settings, inbox, delivery state and notifications."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import BigInteger, Boolean, DateTime, ForeignKey, Index, Integer, String, Text, false
from sqlalchemy.orm import Mapped, mapped_column

from db import Base
from recruitment_answers import YES_KEYS, NO_KEYS


FIRST_TEXT = (
    "Да привет набор ещё актуален\n\n"
    "Ответь на вопрос и можешь заходить в команду.\n\n"
    "- Есть ли опыт в трафике? Если да то расскажи.\n\n"
    "https://t.me/+nqjgwn68Jj4zYjJi"
)
YES_TEXT = "Расскажи подробнее, где работал, сколько платили, почему перестал"
NO_TEXT = "Хорошо, жди, скоро приму заявку"
STOP_WORDS = (
    "докс", "доксинг", "доксить", "доксер", "доксеры", "задоксить", "задокшу",
    "доксну", "доксану", "деанон", "деанонимизация", "деаноню", "деанонить",
    "задеаноню", "сват", "сватинг", "сваттинг", "сватнуть", "сватну",
    "засватать", "засватаю", "засвачу", "слив данных", "слив личных данных",
    "солью данные", "солью твои данные", "солью личные данные", "солью персональные данные",
)


class RecruitmentSettings(Base):
    __tablename__ = "recruitment_settings"

    owner_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    connection_id: Mapped[str | None] = mapped_column(String(256))
    confirmed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    enabled: Mapped[bool] = mapped_column(Boolean, default=False)
    generation: Mapped[int] = mapped_column(Integer, default=0)
    delay_seconds: Mapped[int] = mapped_column(Integer, default=60)
    first_text: Mapped[str] = mapped_column(Text, default=FIRST_TEXT)
    yes_text: Mapped[str] = mapped_column(Text, default=YES_TEXT)
    no_text: Mapped[str] = mapped_column(Text, default=NO_TEXT)
    yes_keys: Mapped[str] = mapped_column(Text, default=YES_KEYS)
    no_keys: Mapped[str] = mapped_column(Text, default=NO_KEYS)
    second_enabled: Mapped[bool] = mapped_column(Boolean, default=True)
    words_revision: Mapped[int] = mapped_column(Integer, default=0)


class RecruitmentConnection(Base):
    __tablename__ = "recruitment_connections"

    id: Mapped[str] = mapped_column(String(256), primary_key=True)
    owner_id: Mapped[int] = mapped_column(BigInteger, index=True)
    owner_chat_id: Mapped[int] = mapped_column(BigInteger)
    enabled: Mapped[bool] = mapped_column(Boolean)
    can_reply: Mapped[bool] = mapped_column(Boolean)
    manual_seen: Mapped[bool] = mapped_column(Boolean, default=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    update_id: Mapped[int] = mapped_column(BigInteger, default=0)
    revision: Mapped[int] = mapped_column(Integer, default=0)


class RecruitmentSource(Base):
    __tablename__ = "recruitment_sources"

    owner_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    worker_id: Mapped[int] = mapped_column(
        ForeignKey("workers.id", ondelete="CASCADE"), primary_key=True
    )
    excluded: Mapped[bool] = mapped_column(Boolean, default=False, server_default=false())


class RecruitmentStopWord(Base):
    __tablename__ = "recruitment_stop_words"

    owner_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    key: Mapped[str] = mapped_column(String(160), primary_key=True)
    label: Mapped[str] = mapped_column(String(160))


class RecruitmentInbox(Base):
    __tablename__ = "recruitment_inbox"

    id: Mapped[str] = mapped_column(String(512), primary_key=True)
    owner_id: Mapped[int] = mapped_column(BigInteger)
    connection_id: Mapped[str] = mapped_column(String(256))
    peer_id: Mapped[int] = mapped_column(BigInteger)
    update_id: Mapped[int] = mapped_column(BigInteger)
    edited: Mapped[bool] = mapped_column(Boolean, default=False)
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    available_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    payload: Mapped[str] = mapped_column(Text)
    resolved: Mapped[bool] = mapped_column(Boolean, default=False)
    status: Mapped[str] = mapped_column(String(16), default="queued")
    attempts: Mapped[int] = mapped_column(Integer, default=0)

    __table_args__ = (
        Index("ix_recruitment_inbox_due", "owner_id", "status", "available_at"),
        Index("ix_recruitment_inbox_peer", "connection_id", "peer_id", "status"),
    )


class RecruitmentChat(Base):
    __tablename__ = "recruitment_chats"

    owner_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    peer_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    connection_id: Mapped[str] = mapped_column(String(256))
    name: Mapped[str] = mapped_column(String(256), default="")
    username: Mapped[str | None] = mapped_column(String(64))
    status: Mapped[str] = mapped_column(String(20), default="new")
    reason: Mapped[str] = mapped_column(String(300), default="")
    generation: Mapped[int] = mapped_column(Integer, default=0)
    manual: Mapped[bool] = mapped_column(Boolean, default=False)
    first_incoming_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_incoming_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_incoming_message_id: Mapped[int | None] = mapped_column(BigInteger)
    first_sent_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    first_message_id: Mapped[int | None] = mapped_column(BigInteger)
    second_message_id: Mapped[int | None] = mapped_column(BigInteger)
    second_input: Mapped[str | None] = mapped_column(Text)
    second_trigger_id: Mapped[int | None] = mapped_column(BigInteger)
    second_result: Mapped[str | None] = mapped_column(String(8))
    approval_veto: Mapped[bool] = mapped_column(Boolean, default=False, server_default=false())
    source_worker_id: Mapped[int | None] = mapped_column(Integer)
    source_worker: Mapped[str | None] = mapped_column(String(256))
    source_account_id: Mapped[int | None] = mapped_column(BigInteger)
    source_account: Mapped[str | None] = mapped_column(String(256))
    due_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    changed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    send_token: Mapped[str | None] = mapped_column(String(32))

    __table_args__ = (
        Index("ix_recruitment_chats_due", "owner_id", "status", "due_at"),
        Index("ix_recruitment_chats_history", "owner_id", "changed_at", "peer_id"),
        Index("ix_recruitment_chats_cohort", "owner_id", "first_incoming_at", "source_worker_id"),
    )


class RecruitmentNotice(Base):
    __tablename__ = "recruitment_notices"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    owner_id: Mapped[int] = mapped_column(BigInteger)
    chat_id: Mapped[int] = mapped_column(BigInteger)
    text: Mapped[str] = mapped_column(Text)
    urgent: Mapped[bool] = mapped_column(Boolean, default=False)
    available_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    status: Mapped[str] = mapped_column(String(16), default="queued")

    __table_args__ = (Index("ix_recruitment_notice_due", "owner_id", "status", "available_at"),)


class RecruitmentProgress(Base):
    __tablename__ = "recruitment_progress"

    owner_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    peer_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    latest_started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    started_bot_id: Mapped[int | None] = mapped_column(BigInteger)
    owner_incoming_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    owner_incoming_update_id: Mapped[int | None] = mapped_column(BigInteger)
    auto_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    bridge_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class RecruitmentApprovalRule(Base):
    __tablename__ = "recruitment_approval_rules"

    owner_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    group_id: Mapped[int | None] = mapped_column(BigInteger)
    group_config_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    enabled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    delay_minutes: Mapped[int] = mapped_column(Integer, default=5)


class RecruitmentFollowupRule(Base):
    __tablename__ = "recruitment_followup_rules"

    owner_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    enabled: Mapped[bool] = mapped_column(Boolean, default=False)
    enabled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    generation: Mapped[int] = mapped_column(Integer, default=0)
    delay_minutes: Mapped[int] = mapped_column(Integer, default=600)
    text: Mapped[str] = mapped_column(Text, default="Как успехи?")
    sender: Mapped[str] = mapped_column(String(12), default="auto")
    skip_messaged: Mapped[bool] = mapped_column(Boolean, default=True)
    skip_started: Mapped[bool] = mapped_column(Boolean, default=False)
    skip_lead: Mapped[bool] = mapped_column(Boolean, default=False)


class RecruitmentMember(Base):
    __tablename__ = "recruitment_members"

    owner_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    group_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    peer_id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    event_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    update_id: Mapped[int] = mapped_column(BigInteger, default=0)
    present: Mapped[bool] = mapped_column(Boolean)
    first_join_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    joined_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    left_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    due_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    rule_generation: Mapped[int | None] = mapped_column(Integer)
    status: Mapped[str | None] = mapped_column(String(16))
    outcome: Mapped[str | None] = mapped_column(String(24))
    token: Mapped[str | None] = mapped_column(String(32))
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    sent_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    followup_updated_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    __table_args__ = (
        Index("ix_recruitment_members_due", "owner_id", "status", "due_at"),
        Index("ix_recruitment_members_peer", "owner_id", "peer_id", "status"),
    )
