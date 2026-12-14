"""Bounded Telegram senders for live greetings and contact campaigns."""
from __future__ import annotations

import asyncio
import logging

from aiogram.exceptions import (
    TelegramBadRequest, TelegramForbiddenError, TelegramNetworkError,
    TelegramRetryAfter, TelegramServerError,
)
from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup

import greeting_campaigns as campaigns
import greeting_service as greetings
from config import CFG
from visual_media import send_visual

_bot_pause_until = 0.0
_greeting_wake_event: asyncio.Event | None = None


def notify_new_event() -> None:
    """Wake the greeting senders after their inbox transaction commits."""
    global _greeting_wake_event
    if _greeting_wake_event is None:
        _greeting_wake_event = asyncio.Event()
    _greeting_wake_event.set()


def _wake_event() -> asyncio.Event:
    global _greeting_wake_event
    if _greeting_wake_event is None:
        _greeting_wake_event = asyncio.Event()
    return _greeting_wake_event


def _pause_after_rate_limit(seconds: float) -> None:
    global _bot_pause_until
    loop = asyncio.get_running_loop()
    _bot_pause_until = max(_bot_pause_until, loop.time() + max(float(seconds), 1.0))


def _button(text: str, url: str):
    if not text or not url:
        return None
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text=text, url=url)
    ]])


async def _send(bot, item: dict):
    kwargs = {"chat_id": item["chat_id"], "parse_mode": None,
              "reply_markup": _button(item["button_text"], item["button_url"])}
    if item["photo"]:
        return await send_visual(bot, reference=item["photo"], caption=item["text"], **kwargs)
    return await bot.send_message(text=item["text"], **kwargs)


async def _wait_bot_pause() -> None:
    while (remaining := _bot_pause_until - asyncio.get_running_loop().time()) > 0:
        await asyncio.sleep(remaining)


async def _notify_auto_stop(bot) -> None:
    for admin_id in {int(x) for x in CFG.ADMIN_IDS}:
        try:
            await bot.send_message(admin_id,
                "! Приветствия автоматически выключены после 10 подряд ошибок отправки. "
                "Откройте раздел «Приветствия», проверьте причину и включите их снова.",
                parse_mode=None)
        except Exception:
            logging.warning("[greeting] Could not notify owner %s about auto-stop", admin_id)


async def greeting_worker(bot, *, paused=lambda: False) -> None:
    next_recovery_at = 0.0
    while True:
        if paused():
            await asyncio.sleep(0.2)
            continue
        try:
            if asyncio.get_running_loop().time() >= next_recovery_at:
                await asyncio.to_thread(greetings.recover_stale_sending)
                expired = await asyncio.to_thread(greetings.expire_stale_pending)
                next_recovery_at = asyncio.get_running_loop().time() + (5 if expired >= 500 else 60)
            wake = _wake_event()
            wake.clear()
            candidate = await asyncio.to_thread(greetings.claim_next)
            if candidate is None:
                try:
                    await asyncio.wait_for(wake.wait(), timeout=1.0)
                except asyncio.TimeoutError:
                    pass
                continue
            if not candidate["send"]:
                continue
            await _wait_bot_pause()
            item = await asyncio.to_thread(greetings.begin_send, candidate["id"])
            if item is None:
                continue
            try:
                message = await _send(bot, item)
            except TelegramRetryAfter as exc:
                _pause_after_rate_limit(exc.retry_after)
                await asyncio.to_thread(greetings.finish_send, item["id"], "retry",
                                        kind="rate_limit", retry_after=exc.retry_after)
            except TelegramForbiddenError:
                result = await asyncio.to_thread(greetings.finish_send, item["id"], "failed",
                                                 kind="forbidden")
                await asyncio.to_thread(greetings.mark_contact_available, item["user_tg_id"],
                                        False, "forbidden")
                if result["auto_disabled"]:
                    await _notify_auto_stop(bot)
            except TelegramBadRequest as exc:
                kind = "chat_not_found" if "chat not found" in str(exc).lower() else "bad_request"
                result = await asyncio.to_thread(greetings.finish_send, item["id"], "failed",
                                                 kind=kind)
                if result["auto_disabled"]:
                    await _notify_auto_stop(bot)
            except (TelegramNetworkError, TelegramServerError):
                result = await asyncio.to_thread(greetings.finish_send, item["id"], "uncertain",
                                                 kind="network_or_server")
                if result["auto_disabled"]:
                    await _notify_auto_stop(bot)
            except Exception:
                logging.exception("[greeting] Unexpected Telegram result for event %s", item["id"])
                result = await asyncio.to_thread(greetings.finish_send, item["id"], "uncertain",
                                                 kind="unexpected_api_result")
                if result["auto_disabled"]:
                    await _notify_auto_stop(bot)
            else:
                result = await asyncio.to_thread(greetings.finish_send, item["id"], "sent",
                                                 message_id=message.message_id)
                if result["auto_disabled"]:
                    await _notify_auto_stop(bot)
        except asyncio.CancelledError:
            raise
        except Exception:
            logging.exception("[greeting] Sender failed; continuing without touching finance")
            await asyncio.sleep(0.5)


async def campaign_worker(bot, *, paused=lambda: False) -> None:
    next_recovery_at = 0.0
    while True:
        if paused():
            await asyncio.sleep(0.2)
            continue
        try:
            if asyncio.get_running_loop().time() >= next_recovery_at:
                await asyncio.to_thread(campaigns.recover_stale_sending)
                next_recovery_at = asyncio.get_running_loop().time() + 60
            candidate = await asyncio.to_thread(campaigns.claim_next)
            if candidate is None:
                await asyncio.sleep(0.7)
                continue
            if not candidate["send"]:
                continue
            item = dict(candidate)
            item["chat_id"] = item["user_tg_id"]
            await _wait_bot_pause()
            if not await asyncio.to_thread(campaigns.authorize_send,
                                           item["campaign_id"], item["user_tg_id"]):
                continue
            try:
                message = await _send(bot, item)
            except TelegramRetryAfter as exc:
                _pause_after_rate_limit(exc.retry_after)
                await asyncio.to_thread(campaigns.finish_send, item["campaign_id"],
                                        item["user_tg_id"], "retry", kind="rate_limit",
                                        retry_after=exc.retry_after)
            except TelegramForbiddenError:
                await asyncio.to_thread(campaigns.finish_send, item["campaign_id"],
                                        item["user_tg_id"], "failed", kind="forbidden")
            except TelegramBadRequest:
                await asyncio.to_thread(campaigns.finish_send, item["campaign_id"],
                                        item["user_tg_id"], "failed", kind="bad_request")
            except (TelegramNetworkError, TelegramServerError):
                await asyncio.to_thread(campaigns.finish_send, item["campaign_id"],
                                        item["user_tg_id"], "uncertain", kind="network_or_server")
            except Exception:
                logging.exception("[greeting-campaign] Unexpected Telegram result")
                await asyncio.to_thread(campaigns.finish_send, item["campaign_id"],
                                        item["user_tg_id"], "uncertain", kind="unexpected_api_result")
            else:
                await asyncio.to_thread(campaigns.finish_send, item["campaign_id"],
                                        item["user_tg_id"], "sent", message_id=message.message_id)
            await asyncio.sleep(0.08)
        except asyncio.CancelledError:
            raise
        except Exception:
            logging.exception("[greeting-campaign] Sender failed")
            await asyncio.sleep(1)
