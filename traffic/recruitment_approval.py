"""Delayed approval of team requests backed by a confirmed second reply."""

from __future__ import annotations

import asyncio
import logging
from datetime import timedelta

from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter
from sqlalchemy import and_, func, or_, select, update

from autoresponder_policy import blacklisted
from autoresponder_service import Pacer, ReplyError, now, utc
from db import TeamGroupConfig, TeamGroupJoinRequest, session
from group_guard import _is_member, _status
from recruitment_models import RecruitmentApprovalRule, RecruitmentChat, RecruitmentSettings
from recruitment_service import (
    _activation_issue, _connection, _insert_once, _pending_event,
    _require_owner, _settings, _write_session, owner_id, run_db,
)


LOG = logging.getLogger(__name__)
MAX_DELAY = 1440
Request = TeamGroupJoinRequest
Rule = RecruitmentApprovalRule


def _matches_group(rule, config):
    return bool(rule and rule.enabled_at and config and config.enabled
                and rule.group_id == config.chat_id and utc(rule.group_config_at) == utc(config.updated_at))


def queue_state_tx(s, actor, config, requested_at):
    rule = s.get(Rule, actor, with_for_update=True)
    if _matches_group(rule, config) and requested_at >= utc(rule.enabled_at).replace(microsecond=0):
        return "queued"
    return None


def change_approval(actor, field, value):
    _require_owner(actor)
    with _write_session() as s:
        _insert_once(s, Rule, {"owner_id": actor})
        rule = s.get(Rule, actor, with_for_update=True)
        if field == "delay":
            if not isinstance(value, int) or not 0 <= value <= MAX_DELAY:
                raise ReplyError("Укажи задержку от 0 до 1440 минут.")
            rule.delay_minutes = value
        elif field == "enabled":
            config = s.get(TeamGroupConfig, 1)
            if value and (not config or not config.enabled):
                raise ReplyError("Сначала подключи и включи группу команды.")
            if value and _matches_group(rule, config):
                return
            if rule.group_id is not None:
                s.execute(update(Request).where(
                    Request.group_id == rule.group_id, Request.auto_state.in_(("queued", "checking")),
                ).values(auto_state="off", auto_retry_at=None))
                s.execute(update(Request).where(
                    Request.group_id == rule.group_id, Request.auto_state == "sending",
                ).values(auto_state="sending_off"))
            rule.enabled_at = now() if value else None
            rule.group_id = config.chat_id if value else None
            rule.group_config_at = config.updated_at if value else None
        else:
            raise ReplyError("Неизвестная настройка автоприёма.")


def _can_observe(s, settings):
    return settings is not None and _activation_issue(settings, _connection(s, settings)) is None


def _confirmed_no(actor, settings):
    chat = RecruitmentChat
    return and_(chat.owner_id == actor, chat.peer_id == Request.user_tg_id,
                chat.second_result == "no", chat.second_message_id.is_not(None),
                chat.manual.is_(False), chat.approval_veto.is_(False),
                chat.connection_id == settings.connection_id, chat.changed_at >= settings.confirmed_at)


def approval_panel(actor):
    _require_owner(actor)
    with session() as s:
        rule = s.get(Rule, actor)
        config = s.get(TeamGroupConfig, 1)
        active = _matches_group(rule, config)
        settings = s.get(RecruitmentSettings, actor) if active else None
        observing = _can_observe(s, settings)
        counts, recent = {}, []
        if config:
            counts = dict(s.execute(select(Request.auto_state, func.count())
                         .where(Request.group_id == config.chat_id, Request.auto_state.is_not(None))
                         .group_by(Request.auto_state)).all())
            if observing:
                counts["ready"] = s.scalar(select(func.count()).select_from(Request)
                    .join(RecruitmentChat, _confirmed_no(actor, settings))
                    .where(Request.group_id == config.chat_id, Request.status == "pending",
                           Request.auto_state == "queued"))
            recent = s.execute(select(Request.user_tg_id, Request.request_username, Request.auto_state)
                .where(Request.group_id == config.chat_id, Request.auto_state.in_(
                    ("accepted", "review", "closed", "unknown", "blocked"),
                )).order_by(Request.requested_at.desc()).limit(4)).all()
        return {"active": active, "observing": observing, "delay": rule.delay_minutes if rule else 5,
                "group": (config.title or str(config.chat_id)) if config and config.enabled else "",
                "counts": counts, "recent": recent}


def _claim(actor):
    if owner_id() != actor:
        return None
    with _write_session() as s:
        rule = s.get(Rule, actor, with_for_update=True)
        config = s.get(TeamGroupConfig, 1)
        if not _matches_group(rule, config):
            return None
        settings = s.get(RecruitmentSettings, actor)
        if not _can_observe(s, settings):
            return None
        stamp = now()
        request = s.scalar(select(Request).join(RecruitmentChat, _confirmed_no(actor, settings))
            .where(Request.group_id == config.chat_id, Request.status == "pending", Request.auto_state == "queued",
                   Request.requested_at <= stamp - timedelta(minutes=rule.delay_minutes),
                   Request.requested_at >= utc(rule.enabled_at).replace(microsecond=0),
                   or_(Request.auto_retry_at.is_(None), Request.auto_retry_at <= stamp))
            .order_by(Request.requested_at, Request.user_tg_id).limit(1).with_for_update(of=Request, skip_locked=True))
        if request is None:
            return None
        request.auto_state = "checking"
        return request.group_id, request.user_tg_id, utc(request.requested_at)


def _request(s, job, *states):
    group, peer, requested_at = job
    request = s.get(Request, (group, peer), with_for_update=True)
    return request if request and utc(request.requested_at) == requested_at and request.auto_state in states else None


def _require_approval(s, actor, job, live_username):
    # Serialize with incoming corrections processed by recruitment.
    settings = _settings(s, actor, create=False)
    rule = s.get(Rule, actor, with_for_update=True)
    config = s.get(TeamGroupConfig, 1, with_for_update=True)
    request = _request(s, job, "checking")
    if request is None:
        return False
    if owner_id() != actor or not _matches_group(rule, config) or request.group_id != config.chat_id:
        request.auto_state = "off"
        return False
    if request.status != "pending" or utc(request.requested_at) < utc(rule.enabled_at).replace(microsecond=0):
        request.auto_state = "closed"
        return False
    if utc(request.requested_at) + timedelta(minutes=rule.delay_minutes) > now():
        request.auto_state = "queued"
        return False
    if not _can_observe(s, settings):
        request.auto_state = "queued"
        return False
    chat = s.get(RecruitmentChat, (actor, request.user_tg_id))
    if (not chat or chat.second_result != "no" or chat.second_message_id is None or chat.manual or chat.approval_veto
            or chat.connection_id != settings.connection_id or utc(chat.changed_at) < utc(settings.confirmed_at)):
        request.auto_state = "review"
        return False
    if any(blacklisted(s, request.user_tg_id, username, remember=False)
           for username in {live_username, request.request_username, chat.username}):
        request.auto_state = "blocked"
        return False
    if s.scalar(select(_pending_event(chat))):
        request.auto_state, request.auto_retry_at = "queued", now() + timedelta(seconds=2)
        return False
    request.auto_state, request.auto_retry_at = "sending", None
    return True


def _authorize(actor, job, live_username):
    with _write_session() as s:
        return _require_approval(s, actor, job, live_username)


def _finish(job, state, *, retry_after=None):
    with _write_session() as s:
        request = _request(s, job, "checking", "sending", "sending_off")
        if request is None:
            return
        if (retry_after is not None and request.auto_state != "sending_off"
                and request.status == "pending" and request.auto_attempts < 8):
            request.auto_attempts += 1
            request.auto_state = "queued"
            request.auto_retry_at = now() + timedelta(seconds=max(1, retry_after))
            return
        request.auto_state, request.auto_retry_at = state, None
        if request.status == "pending" and state in ("accepted", "closed"):
            request.status = "approved" if state == "accepted" else "closed"


def _recover():
    with _write_session() as s:
        s.execute(update(Request).where(Request.auto_state == "checking")
                  .values(auto_state="queued", auto_retry_at=None))
        s.execute(update(Request).where(Request.auto_state.in_(("sending", "sending_off")))
                  .values(auto_state="unknown", auto_retry_at=None))


async def _approve(bot, actor, job, pacer):
    group, peer, _ = job
    await pacer.wait()
    try:
        member = await bot.get_chat_member(group, peer, request_timeout=8)
    except TelegramRetryAfter as exc:
        pacer.postpone(exc.retry_after)
        await run_db(_finish, job, "review", retry_after=exc.retry_after)
        return
    except (TelegramBadRequest, TelegramForbiddenError):
        await run_db(_finish, job, "review")
        return
    except Exception:
        await run_db(_finish, job, "review", retry_after=30)
        return
    if member.user.id != peer:
        await run_db(_finish, job, "review")
        return
    if _is_member(member):
        await run_db(_finish, job, "closed")
        return
    if _status(member) != "left":
        await run_db(_finish, job, "review")
        return
    await pacer.wait()
    if not await run_db(_authorize, actor, job, getattr(member.user, "username", None)):
        return
    try:
        accepted = await bot.approve_chat_join_request(group, peer, request_timeout=8)
    except TelegramRetryAfter as exc:
        pacer.postpone(exc.retry_after)
        await run_db(_finish, job, "review", retry_after=exc.retry_after)
    except (TelegramBadRequest, TelegramForbiddenError) as exc:
        error = exc.message.split(":")[-1].strip().casefold()
        closed = error in {"hide_requester_missing", "chat join request not found",
                           "user_already_participant", "user is already a participant"}
        await run_db(_finish, job, "closed" if closed else "review")
    except asyncio.CancelledError:
        await run_db(_finish, job, "unknown")
        raise
    except Exception:
        await run_db(_finish, job, "unknown")
    else:
        await run_db(_finish, job, "accepted" if accepted else "unknown")


async def run_approvals(bot, actor):
    pacer = Pacer()
    while True:
        try:
            await run_db(_recover)
            while True:
                job = await run_db(_claim, actor)
                if job:
                    await _approve(bot, actor, job, pacer)
                else:
                    await asyncio.sleep(2)
        except Exception:
            LOG.exception("[recruitment] Automatic group approval failed")
            await asyncio.sleep(10)
