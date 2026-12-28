
import base64
import binascii
import re
import logging
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from aiogram.exceptions import TelegramBadRequest, TelegramNotFound
from sqlalchemy import select
import base58

from db import session, Worker
from visual_media import has_visual, input_media, send_visual

TRON_RE = re.compile(r"^T[1-9A-HJ-NP-Za-km-z]{33}$")
EVM_RE = re.compile(r"^0x[0-9a-fA-F]{40}$")
TON_RAW_RE = re.compile(r"^(?:0|-1):[0-9a-fA-F]{64}$")
TON_FRIENDLY_RE = re.compile(r"^[A-Za-z0-9_-]{48}$")

USDT_NETWORKS = ("trc20", "bep20", "ton")
USDT_NETWORK_LABELS = {
    "trc20": "USDT TRC20",
    "bep20": "USDT BEP20 (BNB Smart Chain)",
    "ton": "USDT TON",
}
USDT_PROFILE_FIELDS = {
    "trc20": "usdt_trc20",
    "bep20": "usdt_bep20",
    "ton": "usdt_ton",
}


def normalize_usdt_network(value: object, default: str = "trc20") -> str:
    network = str(value or "").strip().lower()
    return network if network in USDT_NETWORKS else str(default)


def usdt_network_label(network: object) -> str:
    normalized = normalize_usdt_network(network)
    return USDT_NETWORK_LABELS[normalized]


def valid_bep20(addr: str) -> bool:
    """Validate a BNB Smart Chain/EVM address accepted for USDT BEP20."""
    return isinstance(addr, str) and bool(EVM_RE.fullmatch(addr.strip()))


def _ton_crc16(data: bytes) -> int:
    return int(binascii.crc_hqx(data, 0))


def valid_ton(addr: str) -> bool:
    """Validate mainnet TON raw or user-friendly wallet addresses, including CRC16."""
    if not isinstance(addr, str):
        return False
    normalized = addr.strip()
    if TON_RAW_RE.fullmatch(normalized):
        return True
    if not TON_FRIENDLY_RE.fullmatch(normalized):
        return False
    try:
        padding = "=" * ((4 - len(normalized) % 4) % 4)
        decoded = base64.urlsafe_b64decode(normalized + padding)
    except (ValueError, binascii.Error):
        return False
    if len(decoded) != 36:
        return False
    tag = int(decoded[0])
    # 0x80 marks testnet-only addresses. 0x11 and 0x51 are the standard
    # mainnet bounceable/non-bounceable wallet tags.
    if tag & 0x80 or (tag & 0x7F) not in {0x11, 0x51}:
        return False
    if decoded[1] not in {0x00, 0xFF}:
        return False
    expected_crc = int.from_bytes(decoded[-2:], byteorder="big")
    return _ton_crc16(decoded[:-2]) == expected_crc


def valid_usdt_address(network: object, addr: str) -> bool:
    normalized = normalize_usdt_network(network, default="")
    if normalized == "trc20":
        return valid_trc20(addr)
    if normalized == "bep20":
        return valid_bep20(addr)
    if normalized == "ton":
        return valid_ton(addr)
    return False


def profile_usdt_wallets(profile: dict | None, *, valid_only: bool = False) -> dict[str, str]:
    payload = profile if isinstance(profile, dict) else {}
    result: dict[str, str] = {}
    for network in USDT_NETWORKS:
        address = str(payload.get(USDT_PROFILE_FIELDS[network], "") or "").strip()
        if not valid_only or valid_usdt_address(network, address):
            result[network] = address
    return result


def preferred_profile_usdt_wallet(profile: dict | None) -> tuple[str, str]:
    payload = profile if isinstance(profile, dict) else {}
    wallets = profile_usdt_wallets(payload, valid_only=True)
    preferred = normalize_usdt_network(payload.get("preferred_usdt_network"))
    if wallets.get(preferred):
        return preferred, wallets[preferred]
    for network in USDT_NETWORKS:
        if wallets.get(network):
            return network, wallets[network]
    return preferred, ""

def now():
    """Ð’Ð¾Ð·Ð²Ñ€Ð°Ñ‰Ð°ÐµÑ‚ Ñ‚ÐµÐºÑƒÑ‰ÐµÐµ Ð²Ñ€ÐµÐ¼Ñ Ð² UTC (Ð´Ð»Ñ Ñ…Ñ€Ð°Ð½ÐµÐ½Ð¸Ñ Ð² Ð‘Ð”).
    
    Ð’ÐÐ–ÐÐž: Ð”Ð»Ñ Ð»Ð¾Ð³Ð¸ÐºÐ¸ Ð¸ Ð¾Ñ‚Ð¾Ð±Ñ€Ð°Ð¶ÐµÐ½Ð¸Ñ Ð¸ÑÐ¿Ð¾Ð»ÑŒÐ·ÑƒÐ¹Ñ‚Ðµ get_ukraine_tz() Ð¸ datetime.now(ukraine_tz).
    Ð­Ñ‚Ð° Ñ„ÑƒÐ½ÐºÑ†Ð¸Ñ Ð¸ÑÐ¿Ð¾Ð»ÑŒÐ·ÑƒÐµÑ‚ÑÑ Ñ‚Ð¾Ð»ÑŒÐºÐ¾ Ð´Ð»Ñ Ð²Ð½ÑƒÑ‚Ñ€ÐµÐ½Ð½Ð¸Ñ… Ð¾Ð¿ÐµÑ€Ð°Ñ†Ð¸Ð¹ Ð‘Ð”, Ð³Ð´Ðµ Ñ‚Ñ€ÐµÐ±ÑƒÐµÑ‚ÑÑ UTC.
    """
    return datetime.now(timezone.utc)

def now_ukraine():
    """Ð’Ð¾Ð·Ð²Ñ€Ð°Ñ‰Ð°ÐµÑ‚ Ñ‚ÐµÐºÑƒÑ‰ÐµÐµ Ð²Ñ€ÐµÐ¼Ñ Ð² ÑƒÐºÑ€Ð°Ð¸Ð½ÑÐºÐ¾Ð¼ Ñ‡Ð°ÑÐ¾Ð²Ð¾Ð¼ Ð¿Ð¾ÑÑÐµ (Ð´Ð»Ñ Ð»Ð¾Ð³Ð¸ÐºÐ¸ Ð¸ Ð¾Ñ‚Ð¾Ð±Ñ€Ð°Ð¶ÐµÐ½Ð¸Ñ).
    
    ÐšÐ Ð˜Ð¢Ð˜Ð§ÐÐž: ÐŸÐ¾Ð»ÑƒÑ‡Ð°ÐµÐ¼ UTC Ð²Ñ€ÐµÐ¼Ñ Ð¸ ÐºÐ¾Ð½Ð²ÐµÑ€Ñ‚Ð¸Ñ€ÑƒÐµÐ¼ Ð² ÑƒÐºÑ€Ð°Ð¸Ð½ÑÐºÐ¾Ðµ Ð´Ð»Ñ Ð¿Ñ€Ð°Ð²Ð¸Ð»ÑŒÐ½Ð¾Ð¹ Ñ€Ð°Ð±Ð¾Ñ‚Ñ‹
    Ð½ÐµÐ·Ð°Ð²Ð¸ÑÐ¸Ð¼Ð¾ Ð¾Ñ‚ ÑÐ¸ÑÑ‚ÐµÐ¼Ð½Ð¾Ð³Ð¾ Ñ‡Ð°ÑÐ¾Ð²Ð¾Ð³Ð¾ Ð¿Ð¾ÑÑÐ°.
    """
    ukraine_tz = get_ukraine_tz()
    # ÐŸÐ¾Ð»ÑƒÑ‡Ð°ÐµÐ¼ UTC Ð²Ñ€ÐµÐ¼Ñ Ð¸ ÐºÐ¾Ð½Ð²ÐµÑ€Ñ‚Ð¸Ñ€ÑƒÐµÐ¼ Ð² ÑƒÐºÑ€Ð°Ð¸Ð½ÑÐºÐ¾Ðµ Ð´Ð»Ñ Ð¿Ñ€Ð°Ð²Ð¸Ð»ÑŒÐ½Ð¾Ð¹ Ñ€Ð°Ð±Ð¾Ñ‚Ñ‹
    now_utc = datetime.now(timezone.utc)
    return now_utc.astimezone(ukraine_tz)

def normalize_datetime_for_db(dt: datetime) -> datetime:
    """ÐÐ¾Ñ€Ð¼Ð°Ð»Ð¸Ð·ÑƒÐµÑ‚ datetime Ð´Ð»Ñ ÑÑ€Ð°Ð²Ð½ÐµÐ½Ð¸Ñ Ð² Ð‘Ð” (SQLite).
    
    SQLite Ð½Ðµ Ð¿Ð¾Ð´Ð´ÐµÑ€Ð¶Ð¸Ð²Ð°ÐµÑ‚ timezone-aware datetime, Ð¿Ð¾ÑÑ‚Ð¾Ð¼Ñƒ Ð¿Ñ€Ð¸Ð²Ð¾Ð´Ð¸Ð¼ Ð²ÑÐµ Ðº UTC naive.
    Ð•ÑÐ»Ð¸ datetime ÑƒÐ¶Ðµ Ð¸Ð¼ÐµÐµÑ‚ timezone, ÐºÐ¾Ð½Ð²ÐµÑ€Ñ‚Ð¸Ñ€ÑƒÐµÐ¼ Ð² UTC Ð¸ ÑƒÐ±Ð¸Ñ€Ð°ÐµÐ¼ timezone.
    Ð•ÑÐ»Ð¸ datetime Ð±ÐµÐ· timezone, ÑÑ‡Ð¸Ñ‚Ð°ÐµÐ¼ ÐµÐ³Ð¾ ÑƒÐ¶Ðµ UTC Ð¸ Ð²Ð¾Ð·Ð²Ñ€Ð°Ñ‰Ð°ÐµÐ¼ ÐºÐ°Ðº ÐµÑÑ‚ÑŒ.
    """
    if dt is None:
        return None
    if dt.tzinfo is None:
        # Ð£Ð¶Ðµ naive, ÑÑ‡Ð¸Ñ‚Ð°ÐµÐ¼ UTC
        return dt
    # ÐšÐ¾Ð½Ð²ÐµÑ€Ñ‚Ð¸Ñ€ÑƒÐµÐ¼ Ð² UTC Ð¸ ÑƒÐ±Ð¸Ñ€Ð°ÐµÐ¼ timezone Ð´Ð»Ñ SQLite
    return dt.astimezone(timezone.utc).replace(tzinfo=None)

def get_ukraine_tz():
    """Возвращает часовой пояс Europe/Kyiv с историческими правилами DST."""
    try:
        import zoneinfo
    except ImportError as exc:  # pragma: no cover - Python 3.9+ is required
        raise RuntimeError(
            "Модуль zoneinfo недоступен. Используйте Python 3.9 или более новую версию."
        ) from exc

    for zone_name in ("Europe/Kyiv", "Europe/Kiev"):
        try:
            return zoneinfo.ZoneInfo(zone_name)
        except zoneinfo.ZoneInfoNotFoundError:
            continue

    # A fixed +02/+03 offset would corrupt historical timestamps and calendar
    # statistics around DST transitions, so fail closed if tzdata is missing.
    raise RuntimeError(
        "Timezone data for Europe/Kyiv is unavailable. Install the 'tzdata' package."
    )

def fmt_dt(dt: datetime) -> str:
    """Ð¤Ð¾Ñ€Ð¼Ð°Ñ‚Ð¸Ñ€ÑƒÐµÑ‚ Ð´Ð°Ñ‚Ñƒ Ð² ÑƒÐºÑ€Ð°Ð¸Ð½ÑÐºÐ¾Ðµ Ð²Ñ€ÐµÐ¼Ñ."""
    if not dt: return "-"
    ukraine_tz = get_ukraine_tz()
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(ukraine_tz).strftime("%d.%m.%Y %H:%M")

def fmt_dt_short(dt: datetime) -> str:
    """Ð¤Ð¾Ñ€Ð¼Ð°Ñ‚Ð¸Ñ€ÑƒÐµÑ‚ Ð´Ð°Ñ‚Ñƒ Ð² ÑƒÐºÑ€Ð°Ð¸Ð½ÑÐºÐ¾Ðµ Ð²Ñ€ÐµÐ¼Ñ (ÐºÐ¾Ñ€Ð¾Ñ‚ÐºÐ¸Ð¹ Ñ„Ð¾Ñ€Ð¼Ð°Ñ‚)."""
    if not dt: return "-"
    ukraine_tz = get_ukraine_tz()
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(ukraine_tz).strftime("%d.%m %H:%M")

def valid_trc20(addr: str) -> bool:
    """Validate a TRON mainnet Base58Check address used for USDT TRC20."""
    if not isinstance(addr, str):
        return False
    normalized = addr.strip()
    if not TRON_RE.fullmatch(normalized):
        return False
    try:
        decoded = base58.b58decode_check(normalized)
    except (TypeError, ValueError):
        return False
    # TRON mainnet addresses are Base58Check-encoded 21-byte payloads whose
    # first byte is the 0x41 network prefix.
    return len(decoded) == 21 and decoded[0] == 0x41

# --- injected: _BaseMiddleware alias for aiogram v2/v3 ---
try:
    from aiogram import BaseMiddleware as _BaseMiddleware  # aiogram v3
except Exception:
    try:
        from aiogram.dispatcher.middlewares import BaseMiddleware as _BaseMiddleware  # aiogram v2
    except Exception:
        try:
            from aiogram.dispatcher.middlewares.base import BaseMiddleware as _BaseMiddleware  # aiogram v2 alt
        except Exception:
            class _BaseMiddleware:  # minimal stub
                def __init__(self, *a, **kw): pass
                async def __call__(self, handler, event, data):
                    return await handler(event, data)
# --- end injected ---

try:
    from aiogram.dispatcher.event.bases import CancelHandler  # aiogram v3
except Exception:
    try:
        from aiogram.dispatcher.handler import CancelHandler  # aiogram v2
    except Exception:
        class CancelHandler(Exception):
            """Fallback CancelHandler."""
            pass

def _md_escape(s: str) -> str:
    """Ð­ÐºÑ€Ð°Ð½Ð¸Ñ€ÑƒÐµÑ‚ ÑÐ¿ÐµÑ†Ð¸Ð°Ð»ÑŒÐ½Ñ‹Ðµ ÑÐ¸Ð¼Ð²Ð¾Ð»Ñ‹ Markdown."""
    if not s:
        return ""
    escaped = str(s).replace("\\", "\\\\")
    for char in ("_", "*", "`", "[", "]"):
        escaped = escaped.replace(char, f"\\{char}")
    return escaped


TELEGRAM_MESSAGE_MAX_UTF16_UNITS = 4096
TRAFFIC_NOTICE_PREFIX = "Офферы и статистика\n\n"


def fit_telegram_text(value: object, max_units: int = TELEGRAM_MESSAGE_MAX_UTF16_UNITS) -> str:
    """Обрезает текст по лимиту Telegram, считая emoji как две UTF-16 единицы."""
    text = "" if value is None else str(value)
    limit = max(int(max_units or 0), 1)
    if len(text.encode("utf-16-le")) // 2 <= limit:
        return text

    suffix = "\n\n… Текст сокращён."
    suffix_units = len(suffix.encode("utf-16-le")) // 2
    if suffix_units > limit:
        suffix = "…"
        suffix_units = 1
    available = max(limit - suffix_units, 0)
    result: list[str] = []
    used = 0
    for char in text:
        char_units = len(char.encode("utf-16-le")) // 2
        if used + char_units > available:
            break
        result.append(char)
        used += char_units
    return "".join(result).rstrip() + suffix


def traffic_notice(text: str) -> str:
    return fit_telegram_text(text if text.startswith(TRAFFIC_NOTICE_PREFIX) else TRAFFIC_NOTICE_PREFIX + text)


async def _send_or_edit_with_fallbacks(sender, **kwargs):
    fallback_reply_markup = kwargs.pop("fallback_reply_markup", None)
    fallback_text = kwargs.pop("fallback_text", None)
    try:
        return await sender(**kwargs)
    except Exception as e:
        if (fallback_reply_markup is not None or fallback_text is not None) and is_tg_user_button_error(e):
            safe_kwargs = dict(kwargs)
            if fallback_reply_markup is not None:
                safe_kwargs["reply_markup"] = fallback_reply_markup
            if fallback_text is not None:
                safe_kwargs["text"] = fit_telegram_text(fallback_text)
            return await _send_or_edit_with_fallbacks(sender, **safe_kwargs)
        msg = str(e).lower()
        if kwargs.get("parse_mode") is not None and "can't parse entities" in msg:
            safe_kwargs = dict(kwargs)
            safe_kwargs.pop("parse_mode", None)
            if fallback_reply_markup is not None:
                safe_kwargs["fallback_reply_markup"] = fallback_reply_markup
            if fallback_text is not None:
                safe_kwargs["fallback_text"] = fallback_text
            return await _send_or_edit_with_fallbacks(sender, **safe_kwargs)
        raise


async def _safe_edit_message(bot, text, **kwargs):
    text = fit_telegram_text(text)
    return await _send_or_edit_with_fallbacks(bot.edit_message_text, text=text, **kwargs)


async def _safe_send_message(bot, chat_id, text, **kwargs):
    text = fit_telegram_text(text)
    return await _send_or_edit_with_fallbacks(bot.send_message, chat_id=chat_id, text=text, **kwargs)


TELEGRAM_CAPTION_MAX_UTF16_UNITS = 1024


async def _safe_send_photo(bot, chat_id, photo: str, caption: str, **kwargs):
    """Send a photo/GIF panel and retry without parse mode on entity errors."""
    caption = fit_telegram_text(caption, TELEGRAM_CAPTION_MAX_UTF16_UNITS)
    try:
        return await send_visual(
            bot, chat_id, photo,
            caption=caption,
            **kwargs,
        )
    except Exception as exc:
        if "can't parse entities" in str(exc).lower():
            safe_kwargs = dict(kwargs)
            safe_kwargs["parse_mode"] = None
            return await send_visual(
                bot, chat_id, photo,
                caption=caption,
                **safe_kwargs,
            )
        raise


async def _safe_edit_photo(bot, chat_id: int, message_id: int, photo: str, caption: str, **kwargs):
    """Edit a Telegram photo panel and retry without caption parse mode."""
    caption = fit_telegram_text(caption, TELEGRAM_CAPTION_MAX_UTF16_UNITS)
    parse_mode = kwargs.pop("parse_mode", None)
    media = input_media(photo, caption=caption, parse_mode=parse_mode)
    try:
        return await bot.edit_message_media(
            chat_id=chat_id,
            message_id=message_id,
            media=media,
            **kwargs,
        )
    except Exception as exc:
        if "can't parse entities" in str(exc).lower():
            media = input_media(photo, caption=caption)
            return await bot.edit_message_media(
                chat_id=chat_id,
                message_id=message_id,
                media=media,
                **kwargs,
            )
        raise


async def _delete_message_quietly(bot, chat_id: int | None, message_id: int | None) -> None:
    if not chat_id or not message_id:
        return
    try:
        await bot.delete_message(chat_id=chat_id, message_id=message_id)
    except Exception:
        pass


def _is_message_not_modified_error(exc: Exception) -> bool:
    msg = str(exc or "").lower()
    return "message is not modified" in msg


def _is_non_text_panel_error(exc: Exception) -> bool:
    return isinstance(exc, TelegramBadRequest) and "there is no text in the message" in exc.message.casefold()


def is_tg_user_button_error(exc: Exception) -> bool:
    """Return True when Telegram rejects an inline tg://user?id= URL button."""
    msg = str(exc or "").strip().lower().removeprefix("bad request: ").strip().replace(" ", "_")
    return "button_user_privacy_restricted" in msg or "button_user_invalid" in msg


def _h(value: str | None) -> str:
    return html.escape(value or "")

def get_worker_display_name(worker: Worker) -> str:
    """
    ÐŸÐ¾Ð»ÑƒÑ‡Ð°ÐµÑ‚ display_name Ñ€Ð°Ð±Ð¾Ñ‚Ð½Ð¸ÐºÐ° Ð¸Ð· Ð¿Ñ€Ð¾Ñ„Ð¸Ð»Ñ, ÐµÑÐ»Ð¸ Ð·Ð°Ð´Ð°Ð½, Ð¸Ð½Ð°Ñ‡Ðµ Ð¸ÑÐ¿Ð¾Ð»ÑŒÐ·ÑƒÐµÑ‚ username Ð¸Ð»Ð¸ ID.
    
    Args:
        worker: ÐžÐ±ÑŠÐµÐºÑ‚ Worker
    
    Returns:
        str: display_name Ð¸Ð· Ð¿Ñ€Ð¾Ñ„Ð¸Ð»Ñ Ð¸Ð»Ð¸ fallback
    """
    return (getattr(worker, "display_name", "") or "").strip() or worker.username or f"ID {worker.tg_id}"


def fmt_count(value: int | None) -> str:
    """Форматирует целое число с неразрывными разделителями тысяч."""
    try:
        return f"{int(value or 0):,}".replace(",", "\u00a0")
    except (TypeError, ValueError, OverflowError):
        return str(value or 0)


def fmt_signed_count(value: int | None, *, show_plus: bool = True) -> str:
    """Форматирует целый delta-показатель, не теряя знак."""
    number = int(value or 0)
    if number < 0:
        return f"−{fmt_count(abs(number))}"
    if number > 0 and show_plus:
        return f"+{fmt_count(number)}"
    return fmt_count(number)

def fmt_price(value: float | int | Decimal | None) -> str:
    """Ð¤Ð¾Ñ€Ð¼Ð°Ñ‚Ð¸Ñ€ÑƒÐµÑ‚ Ñ†ÐµÐ½Ñƒ: Ð¿Ð¾ÐºÐ°Ð·Ñ‹Ð²Ð°ÐµÑ‚ Ð´Ð²Ð° Ð·Ð½Ð°ÐºÐ° Ð¿Ð¾ÑÐ»Ðµ Ð·Ð°Ð¿ÑÑ‚Ð¾Ð¹ Ñ‚Ð¾Ð»ÑŒÐºÐ¾ ÐºÐ¾Ð³Ð´Ð° Ð½ÑƒÐ¶Ð½Ð¾. Ð˜ÑÐ¿Ð¾Ð»ÑŒÐ·ÑƒÐµÑ‚ Decimal Ð´Ð»Ñ Ñ‚Ð¾Ñ‡Ð½Ð¾ÑÑ‚Ð¸."""
    if value is None:
        return "0"
    try:
        # Ð˜ÑÐ¿Ð¾Ð»ÑŒÐ·ÑƒÐµÐ¼ Decimal Ð´Ð»Ñ Ñ‚Ð¾Ñ‡Ð½Ð¾ÑÑ‚Ð¸
        if isinstance(value, Decimal):
            val = value
        else:
            val = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return str(value)
    if not val.is_finite():
        return str(value)
    # ÐŸÑ€Ð¾Ð²ÐµÑ€ÑÐµÐ¼, ÑÐ²Ð»ÑÐµÑ‚ÑÑ Ð»Ð¸ Ñ‡Ð¸ÑÐ»Ð¾ Ñ†ÐµÐ»Ñ‹Ð¼
    # ``quantize(Decimal('1'))`` зависит от precision текущего Decimal-
    # контекста и падает на корректных, но очень больших суммах. Проверка
    # через to_integral_value не меняет значение и не имеет этого ограничения.
    if val == val.to_integral_value(rounding=ROUND_HALF_UP):
        return fmt_count(int(val))
    # Ð¤Ð¾Ñ€Ð¼Ð°Ñ‚Ð¸Ñ€ÑƒÐµÐ¼ Ñ Ð´Ð²ÑƒÐ¼Ñ Ð·Ð½Ð°ÐºÐ°Ð¼Ð¸ Ð¿Ð¾ÑÐ»Ðµ Ð·Ð°Ð¿ÑÑ‚Ð¾Ð¹
    text = f"{val:.2f}".rstrip("0").rstrip(".")
    whole, separator, fraction = text.partition(".")
    sign = "-" if whole.startswith("-") else ""
    grouped_whole = fmt_count(abs(int(whole)))
    return f"{sign}{grouped_whole}{separator}{fraction}"

import html
from aiogram import types


class _AccessGuardMiddleware(_BaseMiddleware):
    async def __call__(self, handler, event, data):
        if isinstance(event, types.Message):
            user_id = event.from_user.id
            from db import Worker
            with session() as s:
                w = s.scalar(select(Worker).where(Worker.tg_id == user_id))
                if w and w.is_blocked:
                    return None
        return await handler(event, data)

def price_to_cents(value: float | int | Decimal | str) -> int:
    """ÐŸÐµÑ€ÐµÐ²Ð¾Ð´Ð¸Ñ‚ Ñ†ÐµÐ½Ñƒ Ð² Ð³Ñ€Ð¸Ð²Ð½Ð°Ñ… Ð² Ñ†ÐµÐ»Ñ‹Ðµ ÐºÐ¾Ð¿ÐµÐ¹ÐºÐ¸. Ð˜ÑÐ¿Ð¾Ð»ÑŒÐ·ÑƒÐµÑ‚ Decimal Ð´Ð»Ñ Ñ‚Ð¾Ñ‡Ð½Ð¾ÑÑ‚Ð¸."""
    # ÐšÐ¾Ð½Ð²ÐµÑ€Ñ‚Ð¸Ñ€ÑƒÐµÐ¼ Ð² Decimal Ð´Ð»Ñ Ñ‚Ð¾Ñ‡Ð½Ñ‹Ñ… Ð²Ñ‹Ñ‡Ð¸ÑÐ»ÐµÐ½Ð¸Ð¹
    if isinstance(value, Decimal):
        dec_value = value
    elif isinstance(value, str):
        dec_value = Decimal(value.replace(',', '.'))
    else:
        dec_value = Decimal(str(value))
    # Ð£Ð¼Ð½Ð¾Ð¶Ð°ÐµÐ¼ Ð½Ð° 100 Ð¸ Ð¾ÐºÑ€ÑƒÐ³Ð»ÑÐµÐ¼ Ð´Ð¾ Ñ†ÐµÐ»Ð¾Ð³Ð¾
    cents = (dec_value * Decimal('100')).quantize(Decimal('1'), rounding=ROUND_HALF_UP)
    return int(cents)

def price_from_cents(value: int | None) -> Decimal:
    """ÐŸÐµÑ€ÐµÐ²Ð¾Ð´Ð¸Ñ‚ ÐºÐ¾Ð¿ÐµÐ¹ÐºÐ¸ Ð¾Ð±Ñ€Ð°Ñ‚Ð½Ð¾ Ð² Ð³Ñ€Ð¸Ð²Ð½Ñ‹. Ð’Ð¾Ð·Ð²Ñ€Ð°Ñ‰Ð°ÐµÑ‚ Decimal Ð´Ð»Ñ Ñ‚Ð¾Ñ‡Ð½Ð¾ÑÑ‚Ð¸."""
    if value is None:
        return Decimal('0')
    return Decimal(str(value)) / Decimal('100')

def parse_callback_int(callback_data: str, index: int, default: int | None = None) -> int | None:
    """Ð‘ÐµÐ·Ð¾Ð¿Ð°ÑÐ½Ð¾ Ð¿Ð°Ñ€ÑÐ¸Ñ‚ Ñ†ÐµÐ»Ð¾Ðµ Ñ‡Ð¸ÑÐ»Ð¾ Ð¸Ð· callback_data Ð¿Ð¾ Ð¸Ð½Ð´ÐµÐºÑÑƒ.
    
    Args:
        callback_data: Ð¡Ñ‚Ñ€Ð¾ÐºÐ° callback_data (Ð½Ð°Ð¿Ñ€Ð¸Ð¼ÐµÑ€, "action:123:page:2")
        index: Ð˜Ð½Ð´ÐµÐºÑ ÑÐ»ÐµÐ¼ÐµÐ½Ñ‚Ð° Ð¿Ð¾ÑÐ»Ðµ Ñ€Ð°Ð·Ð´ÐµÐ»ÐµÐ½Ð¸Ñ Ð¿Ð¾ ":" (0-based Ð¸Ð»Ð¸ Ð¾Ñ‚Ñ€Ð¸Ñ†Ð°Ñ‚ÐµÐ»ÑŒÐ½Ñ‹Ð¹ Ð´Ð»Ñ Ð¾Ð±Ñ€Ð°Ñ‚Ð½Ð¾Ð³Ð¾ Ð¾Ñ‚ÑÑ‡ÐµÑ‚Ð°)
        default: Ð—Ð½Ð°Ñ‡ÐµÐ½Ð¸Ðµ Ð¿Ð¾ ÑƒÐ¼Ð¾Ð»Ñ‡Ð°Ð½Ð¸ÑŽ, ÐµÑÐ»Ð¸ Ð¿Ð°Ñ€ÑÐ¸Ð½Ð³ Ð½Ðµ ÑƒÐ´Ð°Ð»ÑÑ
    
    Returns:
        Ð Ð°ÑÐ¿Ð°Ñ€ÑÐµÐ½Ð½Ð¾Ðµ Ñ†ÐµÐ»Ð¾Ðµ Ñ‡Ð¸ÑÐ»Ð¾ Ð¸Ð»Ð¸ default
    """
    if not callback_data:
        return default
    try:
        parts = callback_data.split(":")
        if index < 0:
            # ÐžÑ‚Ñ€Ð¸Ñ†Ð°Ñ‚ÐµÐ»ÑŒÐ½Ñ‹Ð¹ Ð¸Ð½Ð´ÐµÐºÑ - ÑÑ‡Ð¸Ñ‚Ð°ÐµÐ¼ Ñ ÐºÐ¾Ð½Ñ†Ð°
            idx = len(parts) + index
        else:
            idx = index
        if 0 <= idx < len(parts):
            return int(parts[idx])
    except (ValueError, IndexError, AttributeError):
        pass
    return default

def get_or_create_worker(tg_id: int, username: str | None, name: str | None) -> Worker:
    """Ð¡Ð¸Ð½Ñ…Ñ€Ð¾Ð½Ð½Ð°Ñ Ð²ÐµÑ€ÑÐ¸Ñ get_or_create_worker Ð´Ð»Ñ ÑÐ¾Ð²Ð¼ÐµÑÑ‚Ð¸Ð¼Ð¾ÑÑ‚Ð¸."""
    from db import session, Worker
    from config import CFG
    with session() as s:
        w = s.scalar(select(Worker).where(Worker.tg_id == tg_id))
        if not w:
            w = Worker(tg_id=tg_id, username=username, display_name=name or username or str(tg_id))
            w.is_approved = False
            if tg_id in CFG.ADMIN_IDS:
                w.is_approved = True
                if w.approved_at is None:
                    w.approved_at = datetime.now(timezone.utc)
            s.add(w)
            s.commit()
            s.refresh(w)
        else:
            changed = False
            if tg_id in CFG.ADMIN_IDS:
                if not w.is_approved:
                    w.is_approved = True
                    if w.approved_at is None:
                        w.approved_at = datetime.now(timezone.utc)
                    changed = True
                if w.is_blocked:
                    w.is_blocked = False
                    w.rejected_at = None
                    changed = True
            if w.username != username:
                w.username = username
                changed = True
            if name and w.display_name != name:
                w.display_name = name
                changed = True
            if changed:
                s.add(w)
                s.commit()
        return w

async def _edit_photo_panel(
    bot,
    worker,
    text: str,
    photo: str,
    reply_markup=None,
    parse_mode: str = "Markdown",
    message=None,
    *,
    fallback_panel=None,
    new_message: bool = False,
) -> bool:
    """Render a cover panel or its text fallback."""
    from db import get_ui_state, set_ui_state

    # Telegram captions are shorter than ordinary messages. Never silently cut
    # statistics, links or payment details merely to keep a decorative image.
    if len(str(text or "").encode("utf-16-le")) // 2 > TELEGRAM_CAPTION_MAX_UTF16_UNITS:
        logging.info(
            "Photo panel omitted because its full text does not fit a Telegram caption"
        )
        result = await edit_panel(
            bot, worker, fallback_panel if fallback_panel is not None else text,
            reply_markup=reply_markup, parse_mode=parse_mode,
            message=message, new_message=new_message,
        )
        return result is not False

    def _remember_panel(chat_id: int, message_id: int) -> None:
        set_ui_state(worker.id, {
            "last_message_id": message_id,
            "chat_id": chat_id,
        })

    attempted_targets: set[tuple[int, int]] = set()
    current_target: tuple[int, int] | None = None
    if message and getattr(message, "chat", None):
        current_target = (int(message.chat.id), int(message.message_id))
        # Telegram can replace media only in an existing media message. A text
        # panel is replaced by a freshly sent photo below.
        if has_visual(message):
            attempted_targets.add(current_target)
            try:
                await _safe_edit_photo(
                    bot,
                    current_target[0],
                    current_target[1],
                    photo,
                    text,
                    reply_markup=reply_markup,
                    parse_mode=parse_mode,
                )
                _remember_panel(*current_target)
                return True
            except (TelegramBadRequest, TelegramNotFound, ValueError) as exc:
                if _is_message_not_modified_error(exc):
                    _remember_panel(*current_target)
                    return True
                logging.warning(
                    "edit_panel failed to edit current photo panel chat_id=%s message_id=%s",
                    current_target[0],
                    current_target[1],
                    exc_info=True,
                )

    # A callback must update the message whose button was pressed. A saved
    # panel can point to an older photo (for example after a fresh /start),
    # and editing that photo makes the current button appear unresponsive.
    ui_state = get_ui_state(worker.id) if current_target is None and not new_message else None
    saved_target: tuple[int, int] | None = None
    if ui_state and ui_state.get("last_message_id") and ui_state.get("chat_id"):
        saved_target = (int(ui_state["chat_id"]), int(ui_state["last_message_id"]))
        if saved_target not in attempted_targets and saved_target != current_target:
            attempted_targets.add(saved_target)
            try:
                await _safe_edit_photo(
                    bot,
                    saved_target[0],
                    saved_target[1],
                    photo,
                    text,
                    reply_markup=reply_markup,
                    parse_mode=parse_mode,
                )
                _remember_panel(*saved_target)
                return True
            except (TelegramBadRequest, TelegramNotFound, ValueError) as exc:
                if _is_message_not_modified_error(exc):
                    _remember_panel(*saved_target)
                    return True
                logging.warning(
                    "edit_panel failed to edit saved panel as photo chat_id=%s message_id=%s",
                    saved_target[0],
                    saved_target[1],
                    exc_info=True,
                )

    target_chat_id = current_target[0] if current_target else int(worker.tg_id)
    try:
        sent = await _safe_send_photo(
            bot,
            target_chat_id,
            photo,
            text,
            reply_markup=reply_markup,
            parse_mode=parse_mode,
        )
    except (TelegramBadRequest, TelegramNotFound, ValueError) as exc:
        logging.info("Interface cover rejected; rendering the text panel: %s", exc)
        result = await edit_panel(
            bot, worker, fallback_panel if fallback_panel is not None else text,
            reply_markup=reply_markup, parse_mode=parse_mode,
            message=message, new_message=new_message,
        )
        return result is not False
    _remember_panel(sent.chat.id, sent.message_id)
    stale_target = current_target or saved_target
    if stale_target and stale_target != (int(sent.chat.id), int(sent.message_id)):
        await _delete_message_quietly(bot, *stale_target)
    return True


async def edit_panel(
    bot,
    worker,
    text: str,
    reply_markup=None,
    parse_mode: str = "Markdown",
    message=None,
    photo: str | None = None,
    fallback_reply_markup=None,
    fallback_text: str | None = None,
    *,
    new_message: bool = False,
):
    """Ð ÐµÐ´Ð°ÐºÑ‚Ð¸Ñ€ÑƒÐµÑ‚ Ð¿Ð°Ð½ÐµÐ»ÑŒ ÑÐ¾Ð¾Ð±Ñ‰ÐµÐ½Ð¸Ñ Ð´Ð»Ñ Ñ€Ð°Ð±Ð¾Ñ‚Ð½Ð¸ÐºÐ°.
    
    Args:
        bot: Bot instance
        worker: Worker object
        text: Text to display
        reply_markup: Inline keyboard markup
        parse_mode: Parse mode (HTML or Markdown)
        message: Optional Message object from callback query - ÐµÑÐ»Ð¸ Ð¿ÐµÑ€ÐµÐ´Ð°Ð½, Ñ€ÐµÐ´Ð°ÐºÑ‚Ð¸Ñ€ÑƒÐµÑ‚ ÐµÐ³Ð¾ Ð½Ð°Ð¿Ñ€ÑÐ¼ÑƒÑŽ
    """
    from rich_ui import RichDelivery, RichPanel, render_delivery, rich_cover_panel

    from platform_access import current, filter_markup
    reply_markup = filter_markup(reply_markup, current.get())
    fallback_reply_markup = filter_markup(fallback_reply_markup, current.get())
    if isinstance(text, RichPanel) and hasattr(text.rich_markup, "inline_keyboard"):
        filtered = filter_markup(text.rich_markup, current.get())
        if filtered is not text.rich_markup:
            text = RichPanel(str(text), text.rich_html, markup=filtered)
    if new_message:
        message = None
    text = rich_cover_panel(text, reply_markup, photo=photo, parse_mode=parse_mode)
    cover_fallback = None
    if isinstance(text, RichPanel):
        delivery = await render_delivery(bot, worker, text, reply_markup, message=message, photo=photo,
                                         new_message=new_message)
        if delivery:
            return
        if delivery is not RichDelivery.UNSUPPORTED:
            cover_fallback = text
        text = str(text)

    if photo:
        return await _edit_photo_panel(
            bot,
            worker,
            text,
            photo,
            reply_markup=reply_markup,
            parse_mode=parse_mode,
            message=message,
            fallback_panel=cover_fallback,
            new_message=new_message,
        )

    try:
        from db import get_ui_state, set_ui_state

        def _remember_panel(chat_id: int, message_id: int) -> None:
            set_ui_state(worker.id, {
                "last_message_id": message_id,
                "chat_id": chat_id,
            })

        # A photo message has a caption, not editable text. Telegram answers
        # "there is no text in the message to edit" if editMessageText is used.
        # Replace it directly without producing a misleading warning traceback.
        if message and has_visual(message):
            sent = await _safe_send_message(
                bot,
                message.chat.id,
                text,
                reply_markup=reply_markup,
                fallback_reply_markup=fallback_reply_markup,
                fallback_text=fallback_text,
                parse_mode=parse_mode,
                disable_web_page_preview=True,
            )
            _remember_panel(sent.chat.id, sent.message_id)
            await _delete_message_quietly(
                bot,
                getattr(getattr(message, "chat", None), "id", None),
                getattr(message, "message_id", None),
            )
            return

        # Если передан message (из callback query), сначала пытаемся обновить именно его.
        if message:
            try:
                await _safe_edit_message(
                    bot,
                    text,
                    chat_id=message.chat.id,
                    message_id=message.message_id,
                    reply_markup=reply_markup,
                    fallback_reply_markup=fallback_reply_markup,
                    fallback_text=fallback_text,
                    parse_mode=parse_mode,
                    disable_web_page_preview=True,
                )
                _remember_panel(message.chat.id, message.message_id)
                return
            except (TelegramBadRequest, TelegramNotFound) as e:
                if _is_message_not_modified_error(e):
                    _remember_panel(message.chat.id, message.message_id)
                    return
                if not _is_non_text_panel_error(e):
                    logging.warning(
                        "edit_panel failed to edit current message chat_id=%s message_id=%s",
                        getattr(getattr(message, "chat", None), "id", None),
                        getattr(message, "message_id", None),
                        exc_info=True,
                    )
                sent = await _safe_send_message(
                    bot,
                    message.chat.id,
                    text,
                    reply_markup=reply_markup,
                    fallback_reply_markup=fallback_reply_markup,
                    fallback_text=fallback_text,
                    parse_mode=parse_mode,
                    disable_web_page_preview=True,
                )
                _remember_panel(sent.chat.id, sent.message_id)
                await _delete_message_quietly(bot, message.chat.id, message.message_id)
                return

        # Если есть сохранённая панель, пробуем обновить её.
        ui_state = None if new_message else get_ui_state(worker.id)
        if ui_state and ui_state.get("last_message_id") and ui_state.get("chat_id"):
            try:
                await _safe_edit_message(
                    bot,
                    text,
                    chat_id=ui_state["chat_id"],
                    message_id=ui_state["last_message_id"],
                    reply_markup=reply_markup,
                    fallback_reply_markup=fallback_reply_markup,
                    fallback_text=fallback_text,
                    parse_mode=parse_mode,
                    disable_web_page_preview=True,
                )
                return
            except (TelegramBadRequest, TelegramNotFound) as e:
                if _is_message_not_modified_error(e):
                    return
                if not _is_non_text_panel_error(e):
                    logging.warning(
                        "edit_panel failed to edit saved panel chat_id=%s message_id=%s",
                        ui_state.get("chat_id"),
                        ui_state.get("last_message_id"),
                        exc_info=True,
                    )

        # Последний fallback: отправляем новое сообщение.
        msg = await _safe_send_message(
            bot,
            worker.tg_id,
            text,
            reply_markup=reply_markup,
            fallback_reply_markup=fallback_reply_markup,
            fallback_text=fallback_text,
            parse_mode=parse_mode,
            disable_web_page_preview=True,
        )
        _remember_panel(msg.chat.id, msg.message_id)
        if ui_state and ui_state.get("last_message_id") and ui_state.get("chat_id"):
            await _delete_message_quietly(
                bot,
                ui_state.get("chat_id"),
                ui_state.get("last_message_id"),
            )
    except Exception:
        logging.error("Error in edit_panel", exc_info=True)
        return False

async def reset_panel(
    bot,
    chat_id: int,
    worker,
    text: str,
    reply_markup=None,
    parse_mode: str = "Markdown",
    photo: str | None = None,
):
    """Replace the saved panel after Telegram confirms the new one."""
    try:
        from db import get_ui_state, set_ui_state
        from rich_ui import RichDelivery, RichPanel, render, render_delivery, rich_cover_panel

        previous = get_ui_state(worker.id)
        old_target = None
        if previous and previous.get("chat_id") and previous.get("last_message_id"):
            old_target = (previous["chat_id"], previous["last_message_id"])

        panel = rich_cover_panel(text, reply_markup, photo=photo, parse_mode=parse_mode)
        cover_fallback = None
        if isinstance(panel, RichPanel):
            delivery = await render_delivery(bot, worker, panel, reply_markup, photo=photo, new_message=True,
                                             chat_id=int(chat_id), replace_message=old_target)
            if delivery:
                return True
            if delivery is not RichDelivery.UNSUPPORTED:
                cover_fallback = panel

        caption = str(panel)
        use_cover = bool(photo) and len(caption.encode("utf-16-le")) // 2 <= TELEGRAM_CAPTION_MAX_UTF16_UNITS
        cover_rejected = False
        if use_cover:
            try:
                sent = await _safe_send_photo(
                    bot, chat_id, photo, caption, reply_markup=reply_markup, parse_mode=parse_mode,
                )
            except (TelegramBadRequest, TelegramNotFound, ValueError):
                logging.info("Reset cover rejected; using the text panel")
                use_cover = False
                cover_rejected = True
        if not use_cover:
            if cover_rejected and cover_fallback is not None and await render(
                bot, worker, cover_fallback, reply_markup, new_message=True,
                chat_id=int(chat_id), replace_message=old_target,
            ):
                return True
            sent = await _safe_send_message(
                bot, chat_id, caption, reply_markup=reply_markup, parse_mode=parse_mode,
                disable_web_page_preview=True,
            )

        new_target = (sent.chat.id, sent.message_id)
        set_ui_state(worker.id, {"chat_id": new_target[0], "last_message_id": new_target[1]})
        if old_target and old_target != new_target:
            await _delete_message_quietly(bot, *old_target)
        return True
    except Exception:
        logging.warning("Could not reset the Telegram panel", exc_info=True)
        return False


def dump_telegram_json(model, *, by_alias: bool = True) -> dict:
    """Serialize an Aiogram model to JSON-safe dicts, omitting Default sentinels."""
    from aiogram.client.default import Default

    def _fallback(value):
        if isinstance(value, Default):
            return None
        raise TypeError(f"Unable to serialize unknown type: {type(value)}")

    def _strip_none(value):
        if isinstance(value, dict):
            return {k: _strip_none(v) for k, v in value.items() if v is not None}
        if isinstance(value, list):
            return [_strip_none(v) for v in value if v is not None]
        return value

    return _strip_none(model.model_dump(
        mode="json", by_alias=by_alias, exclude_none=True, fallback=_fallback,
    ))
