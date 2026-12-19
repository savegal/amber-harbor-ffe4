"""Boost and Crypto Pay API clients, TikTok target validators, and secret redaction."""
from __future__ import annotations

import asyncio
import hashlib
import ipaddress
import json
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_FLOOR, ROUND_HALF_UP
from urllib.parse import parse_qs, urljoin, urlparse

import aiohttp

from .likes_store import exact_rub_k, rub_text


BOOST_API_URL = 'https://boost-project.pro/api/v1'
CRYPTO_PAY_MAINNET_BASE = 'https://pay.crypt.bot/api/'
CRYPTO_PAY_TESTNET_BASE = 'https://testnet-pay.crypt.bot/api/'

TIKTOK_VIDEO_HOSTS = frozenset({'tiktok.com', 'www.tiktok.com', 'm.tiktok.com'})
TIKTOK_SHORT_HOSTS = frozenset({'vm.tiktok.com', 'vt.tiktok.com'})
TIKTOK_ALL_HOSTS = TIKTOK_VIDEO_HOSTS | TIKTOK_SHORT_HOSTS

VIDEO_PATH_RE = re.compile(r'^/@([A-Za-z0-9_.]{1,64})/video/([0-9]{10,25})/?$')
# TikTok short links can redirect to /@/video/<id> without a video author's handle.
SHARE_VIDEO_PATH_RE = re.compile(r'^/(?:share/|@/)?video/([0-9]{10,25})/?$|^/v/([0-9]{10,25})\.html$')
SHORT_PATH_RE = re.compile(r'^/([A-Za-z0-9_-]{3,40})/?$')
SHORT_WEB_PATH_RE = re.compile(r'^/t/([A-Za-z0-9_-]{3,40})/?$')
COMMENT_SELECTOR_PARAMS = frozenset({
    'comment_id', 'cid', 'reply_id', 'commentid', 'parent_id', 'replyid',
    'thread_id', 'comment', 'reply',
})

HANDLE_RE = re.compile(r'^[A-Za-z0-9_.]{2,30}$')
CP_TOKEN_RE = re.compile(r'\b[0-9]{4,12}:AA[A-Za-z0-9_-]{20,}\b')
BOOST_KEY_QUERY_RE = re.compile(r'([?&]key=)([^&\s]+)', re.IGNORECASE)
CRYPTO_BOT_PATHS = {
    False: '/CryptoBot',
    True: '/CryptoTestnetBot',
}


class InputValidationError(ValueError):
    """User-facing validation error for video URL or author handle."""


class BoostApiError(RuntimeError):
    """Sanitized Boost API transport/validation error."""


class BoostStatusUncertain(BoostApiError):
    """Raised when status read failed or returned invalid/mismatched data."""


class CryptoPayUnavailable(RuntimeError):
    """Raised when Crypto Pay call fails or response cannot be trusted."""


class CryptoPayRejected(RuntimeError):
    """Narrow typed error when Crypto Pay definitively rejected invoice creation."""


@dataclass(frozen=True)
class BoostAddResult:
    outcome: str  # 'accepted' | 'definitely_rejected' | 'unknown'
    external_id: int | None = None
    metadata_json: str = ''
    safe_reason: str = ''


def redact_likes_text(text: str, *, extra_secret: str = '') -> str:
    """Remove Boost ?key= parameters, Crypto Pay tokens, and optional secret from logs/messages."""
    if not text:
        return ''
    out = BOOST_KEY_QUERY_RE.sub(r'\1[скрыто]', str(text))
    out = CP_TOKEN_RE.sub('[токен скрыт]', out)
    if extra_secret and len(extra_secret) >= 4:
        out = out.replace(extra_secret, '[ключ скрыт]')
    return out


def key_fingerprint(secret: str) -> str:
    """Compute non-reversible short fingerprint for UI diagnostics."""
    digest = hashlib.sha256(secret.encode('utf-8')).hexdigest()[:10]
    return f'sha256:{digest}'


def sanitize_payload_dict(data: object, *, extra_secret: str = '') -> str:
    """Serialize response dict safely for DB audit storage without leaking credentials."""
    if isinstance(data, dict):
        cleaned = {k: v for k, v in data.items() if str(k).lower() not in ('key', 'token', 'api_key', 'secret')}
    else:
        cleaned = data
    raw = json.dumps(cleaned, ensure_ascii=False)[:1800]
    return redact_likes_text(raw, extra_secret=extra_secret)


def validate_comment_author(raw: str) -> tuple[str, str]:
    """Validate single TikTok comment author's handle; return (normalized_key, display_handle)."""
    if not isinstance(raw, str):
        raise InputValidationError('Укажи @username автора комментария.')
    text = raw.strip()
    if not text:
        raise InputValidationError('Укажи @username автора комментария.')
    if any(ch.isspace() for ch in text):
        raise InputValidationError('Укажи только один @username без пробелов.')
    low = text.lower()
    if '://' in low or 'tiktok.com' in low or '/' in text or '?' in text or '#' in text:
        raise InputValidationError('Сюда нужен @username автора комментария, а не ссылка.')
    if text.startswith('@'):
        text = text[1:]
    if not text or '@' in text:
        raise InputValidationError('Проверь формат @username. Укажи один ник, например @comment_author.')
    if not HANDLE_RE.fullmatch(text) or text.startswith('.') or text.endswith('.') or '..' in text:
        raise InputValidationError('Неверный формат @username. Допустимы латиница, цифры, _ и . (2–30 символов).')
    return text.lower(), '@' + text


def _validate_tiktok_parsed_url(url: str) -> tuple[str, str]:
    """Return ('full'|'short', clean_url) after strict scheme, host, port, auth, selector checks."""
    if not isinstance(url, str):
        raise InputValidationError('Пришли HTTPS-ссылку на видео TikTok.')
    clean = url.strip()
    if not clean or any(ch.isspace() for ch in clean):
        raise InputValidationError('Пришли одну ссылку на видео TikTok без пробелов и лишнего текста.')
    try:
        parsed = urlparse(clean)
        host = (parsed.hostname or '').lower()
        port = parsed.port
    except ValueError:
        raise InputValidationError('Некорректная ссылка TikTok.') from None
    if parsed.scheme.lower() != 'https':
        raise InputValidationError('Разрешены только HTTPS-ссылки на видео TikTok.')
    if parsed.username is not None or parsed.password is not None or not host:
        raise InputValidationError('Некорректная ссылка TikTok.')
    try:
        ipaddress.ip_address(host)
    except ValueError:
        pass
    else:
        raise InputValidationError('IP-адреса не допускаются. Пришли ссылку tiktok.com.')
    if port is not None:
        raise InputValidationError('Нестандартные порты в ссылке запрещены.')
    if parsed.fragment:
        raise InputValidationError('Убери #фрагмент из ссылки и отправь только ссылку на видео.')
    if parsed.query:
        qs_keys = {k.lower() for k in parse_qs(parsed.query, keep_blank_values=True)}
        if qs_keys & COMMENT_SELECTOR_PARAMS:
            raise InputValidationError(
                'Для Proxima Likes нужна ссылка на само видео без параметров комментария. '
                'Заказ по ссылке на комментарий доступен в Proxima Soft.'
            )
    if host in TIKTOK_SHORT_HOSTS:
        if not SHORT_PATH_RE.fullmatch(parsed.path or ''):
            raise InputValidationError('Короткая ссылка TikTok должна вести на видео.')
        return 'short', f'https://{host}{parsed.path}'
    if host in TIKTOK_VIDEO_HOSTS:
        if SHORT_WEB_PATH_RE.fullmatch(parsed.path or ''):
            return 'short', f'https://{host}{parsed.path}'
        return 'full', clean
    raise InputValidationError('Пришли ссылку с домена tiktok.com (полную или vm.tiktok.com / vt.tiktok.com).')


def extract_canonical_video(url: str) -> tuple[str, str, str]:
    """Parse canonical full TikTok video URL -> (canonical_url, canonical_video_id, short_label)."""
    kind, clean = _validate_tiktok_parsed_url(url)
    if kind != 'full':
        raise InputValidationError('Короткая ссылка требует раскрытия до /video/<id>.')
    parsed = urlparse(clean)
    path = parsed.path or ''
    m = VIDEO_PATH_RE.fullmatch(path)
    if m:
        author, video_id = m.group(1), m.group(2)
        canon = f'https://www.tiktok.com/@{author}/video/{video_id}'
        return canon, video_id, f'@{author}/video/{video_id}'
    m2 = SHARE_VIDEO_PATH_RE.fullmatch(path)
    if m2:
        video_id = m2.group(1) or m2.group(2)
        canon = f'https://www.tiktok.com/share/video/{video_id}'
        return canon, video_id, f'video/{video_id}'
    raise InputValidationError('Это не ссылка на видео TikTok. Открой нужное видео и скопируй ссылку через «Поделиться».')


async def resolve_tiktok_video_input(raw: str, *, session) -> tuple[str, str, str]:
    """Validate full URL offline or safely follow up to 4 TikTok HTTPS redirects for short links."""
    kind, clean = _validate_tiktok_parsed_url(raw)
    if kind == 'full':
        return extract_canonical_video(clean)
    if session is None:
        raise InputValidationError('Отправь полную ссылку на видео (с /video/...), короткая ссылка не раскрывается сейчас.')
    current = clean
    timeout = aiohttp.ClientTimeout(total=6)
    for _ in range(4):
        try:
            async with session.get(current, allow_redirects=False, timeout=timeout) as resp:
                loc = resp.headers.get('Location') or resp.headers.get('location')
                status = int(resp.status)
        except (aiohttp.ClientError, asyncio.TimeoutError):
            raise InputValidationError('Не удалось раскрыть короткую ссылку TikTok. Пришли полную ссылку с /video/...') from None
        if status in (301, 302, 303, 307, 308) and loc:
            try:
                candidate = urljoin(current, loc)
            except ValueError:
                raise InputValidationError('TikTok вернул некорректный адрес видео.') from None
            # Validate every redirect before issuing another request, including
            # relative and scheme-relative redirects.
            next_kind, next_clean = _validate_tiktok_parsed_url(candidate)
            if next_kind == 'full':
                try:
                    return extract_canonical_video(next_clean)
                except InputValidationError:
                    raise InputValidationError(
                        'Короткая ссылка открывает страницу без видео. Проверь, доступно ли видео, '
                        'или пришли полную ссылку из браузера.'
                    ) from None
            current = next_clean
            continue
        break
    raise InputValidationError('Не удалось открыть видео по короткой ссылке. Попробуй скопировать её заново или пришли полную ссылку.')


def _create_invoice_body(amount_k: int, opaque_payload: str, expires_in: int = 1800) -> dict:
    if type(amount_k) is not int or amount_k <= 0:
        raise ValueError('Invalid top-up amount')
    return {
        'currency_type': 'fiat',
        'fiat': 'RUB',
        'accepted_assets': 'USDT',
        'amount': rub_text(amount_k),
        'payload': opaque_payload,
        'description': 'Пополнение баланса Proxima Likes',
        'allow_comments': False,
        'allow_anonymous': False,
        'expires_in': int(expires_in),
    }


def validate_crypto_pay_bot_url(url: str, *, testnet: bool) -> bool:
    """Allow only official HTTPS @CryptoBot / @CryptoTestnetBot Telegram deep links."""
    if not isinstance(url, str) or not url.startswith('https://'):
        return False
    parsed = urlparse(url.strip())
    if parsed.scheme.lower() != 'https' or (parsed.hostname or '').lower() != 't.me':
        return False
    if parsed.username or parsed.password or parsed.port is not None or parsed.fragment:
        return False
    expected_prefix = CRYPTO_BOT_PATHS[bool(testnet)]
    return parsed.path == expected_prefix and bool(parsed.query)


def parse_iso_unix(value: object) -> int | None:
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    if text.endswith('Z'):
        text = text[:-1] + '+00:00'
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp())


def classify_crypto_pay_receipt(row: dict, invoice: dict, *, now_ts: int) -> str:
    """Classify a Crypto Pay invoice payload strictly against expected row & scope."""
    if not isinstance(invoice, dict):
        return 'mismatch'
    inv_id = invoice.get('invoice_id')
    if type(inv_id) is not int or inv_id <= 0 or inv_id != row.get('external_invoice_id'):
        return 'mismatch'
    status = str(invoice.get('status') or '')
    if status == 'active':
        exp_ts = parse_iso_unix(invoice.get('expiration_date')) or row.get('expires_at')
        if exp_ts and now_ts >= int(exp_ts) + 30:
            return 'open'
        return 'open'
    if status == 'expired':
        if invoice.get('payload') not in (None, '', row.get('invoice_payload')):
            return 'mismatch'
        return 'expired'
    if status == 'paid':
        try:
            paid = Decimal(str(invoice['paid_amount']))
            amt_matches = exact_rub_k(str(invoice['amount'])) == int(row['amount_k'])
            ok = (
                invoice.get('payload') == row.get('invoice_payload')
                and invoice.get('currency_type') == 'fiat'
                and invoice.get('fiat') == 'RUB'
                and amt_matches
                and invoice.get('paid_asset') == 'USDT'
                and paid.is_finite()
                and paid > 0
            )
            return 'paid' if ok else 'mismatch'
        except (InvalidOperation, KeyError, TypeError, ValueError):
            return 'mismatch'
    return 'mismatch'


def _looks_like_tiktok_comment_likes_service(item: dict) -> bool:
    """Require clear TikTok comment-like semantics and compatible parameters."""
    item_type = str(item.get('type') or '').strip().lower()
    if any(bad in item_type for bad in ('custom comments', 'subscriptions', 'package', 'poll', 'seo')):
        return False
    blob = ' '.join(
        str(item.get(k) or '') for k in ('name', 'category', 'type', 'description')
    ).lower()
    has_tiktok = 'tiktok' in blob or 'тикток' in blob or 'тик ток' in blob
    has_comment = 'comment' in blob or 'коммент' in blob
    has_like = 'like' in blob or 'лайк' in blob
    if not (has_tiktok and has_comment and has_like):
        return False
    if any(wrong in blob for wrong in ('follower', 'подписчик', 'subscriber', 'view', 'просмотр', 'repost', 'репост')):
        return False
    params = item.get('params') or item.get('parameters') or item.get('fields')
    if isinstance(params, dict):
        keys = {str(k).lower() for k in params}
        if not {'link', 'username'} <= keys:
            return False
    elif isinstance(params, (list, tuple, set)):
        keys = {str(x).lower() for x in params}
        if not {'link', 'username'} <= keys:
            return False
    return True


def _floor_kopecks(value: object) -> int:
    if isinstance(value, bool) or value is None:
        raise ValueError('Invalid decimal value')
    try:
        dec = Decimal(str(value).strip().replace(',', '.'))
    except (InvalidOperation, ValueError):
        raise ValueError('Invalid decimal value') from None
    if not dec.is_finite() or dec < 0:
        raise ValueError('Invalid decimal value')
    return int((dec * 100).to_integral_value(rounding=ROUND_FLOOR))


def _ceil_or_half_up_kopecks(value: object) -> int:
    if isinstance(value, bool) or value is None:
        raise ValueError('Invalid decimal value')
    try:
        dec = Decimal(str(value).strip().replace(',', '.'))
    except (InvalidOperation, ValueError):
        raise ValueError('Invalid decimal value') from None
    if not dec.is_finite() or dec < 0:
        raise ValueError('Invalid decimal value')
    return int((dec * 100).to_integral_value(rounding=ROUND_HALF_UP))


class CryptoPayClient:
    """Minimal hardened Crypto Pay client (getMe, createInvoice, getInvoices)."""

    DEFINITE_REJECT_ERRORS = frozenset({
        'AMOUNT_TOO_SMALL', 'AMOUNT_TOO_BIG', 'ASSET_INVALID', 'FIAT_INVALID',
        'CURRENCY_TYPE_INVALID', 'PAID_BTN_NAME_INVALID', 'PAID_BTN_URL_INVALID',
        'DESCRIPTION_TOO_LONG', 'PAYLOAD_TOO_LONG', 'EXPIRES_IN_INVALID',
        'UNAUTHORIZED', 'METHOD_DISABLED', 'APP_NOT_FOUND',
    })

    def __init__(self, session, *, mainnet_base: str = CRYPTO_PAY_MAINNET_BASE, testnet_base: str = CRYPTO_PAY_TESTNET_BASE):
        self.session = session
        self.mainnet_base = mainnet_base.rstrip('/') + '/'
        self.testnet_base = testnet_base.rstrip('/') + '/'

    async def _call(self, token: str, testnet: bool, method: str, body: dict | None = None, *, read_retry: bool = False) -> object:
        if method not in ('getMe', 'createInvoice', 'getInvoices'):
            raise ValueError('Unsupported Crypto Pay method')
        base = self.testnet_base if testnet else self.mainnet_base
        attempts = 3 if read_retry else 1
        last_exc: Exception | None = None
        for attempt in range(attempts):
            try:
                async with self.session.post(
                    f'{base}{method}',
                    json=body if body is not None else {},
                    headers={'Crypto-Pay-API-Token': token},
                    timeout=aiohttp.ClientTimeout(total=10),
                    allow_redirects=False,
                ) as reply:
                    status = int(reply.status)
                    data = await reply.json()
                    retry_after = reply.headers.get('Retry-After')
            except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as exc:
                last_exc = exc
                if attempt + 1 < attempts:
                    await asyncio.sleep(0.4 * (attempt + 1))
                    continue
                raise CryptoPayUnavailable('Crypto Pay недоступен') from None

            if 200 <= status < 300 and isinstance(data, dict) and data.get('ok') is True:
                return data.get('result')

            err = data.get('error') if isinstance(data, dict) else None
            err_name = str(err.get('name') or '') if isinstance(err, dict) else ''
            if method == 'createInvoice' and err_name in self.DEFINITE_REJECT_ERRORS:
                raise CryptoPayRejected(f'Crypto Pay отклонил счёт ({err_name})')

            if read_retry and status in (429, 500, 502, 503, 504) and attempt + 1 < attempts:
                wait = 0.5 * (attempt + 1)
                if status == 429 and retry_after and retry_after.isdigit():
                    wait = min(3.0, float(int(retry_after)))
                await asyncio.sleep(wait)
                continue
            if method == 'getMe' and status in (401, 403):
                raise CryptoPayUnavailable('Токен Crypto Pay отклонён')
            raise CryptoPayUnavailable(redact_likes_text(f'Crypto Pay HTTP {status} {err_name}', extra_secret=token))
        raise CryptoPayUnavailable(str(last_exc or 'Crypto Pay недоступен'))

    async def get_me(self, token: str, *, testnet: bool = False) -> dict:
        res = await self._call(token, testnet, 'getMe', {}, read_retry=True)
        if not isinstance(res, dict) or not res.get('app_id'):
            raise CryptoPayUnavailable('Некорректный ответ getMe Crypto Pay')
        return res

    async def create_invoice(self, token: str, *, testnet: bool, amount_k: int, opaque_payload: str, expires_in: int = 1800) -> dict:
        body = _create_invoice_body(amount_k, opaque_payload, expires_in)
        res = await self._call(token, testnet, 'createInvoice', body, read_retry=False)
        if not isinstance(res, dict):
            raise CryptoPayUnavailable('Некорректный ответ createInvoice')
        inv_id = res.get('invoice_id')
        bot_url = str(res.get('bot_invoice_url') or '')
        try:
            amt_ok = exact_rub_k(str(res.get('amount') or '')) == amount_k
        except ValueError:
            amt_ok = False
        if (
            type(inv_id) is not int or inv_id <= 0
            or res.get('payload') != opaque_payload
            or res.get('currency_type') != 'fiat'
            or res.get('fiat') != 'RUB'
            or not amt_ok
            or not validate_crypto_pay_bot_url(bot_url, testnet=testnet)
        ):
            raise CryptoPayUnavailable('Неполные или несовпадающие поля нового счёта Crypto Pay')
        return res

    async def get_invoices(
        self,
        token: str,
        *,
        testnet: bool,
        invoice_ids: list[int] | None = None,
        offset: int = 0,
        count: int = 50,
    ) -> list[dict]:
        body: dict = {'offset': int(offset), 'count': min(100, max(1, int(count)))}
        if invoice_ids:
            body['invoice_ids'] = ','.join(str(int(x)) for x in invoice_ids)
        res = await self._call(token, testnet, 'getInvoices', body, read_retry=True)
        if isinstance(res, list):
            return [item for item in res if isinstance(item, dict)]
        if isinstance(res, dict) and isinstance(res.get('items'), list):
            return [item for item in res['items'] if isinstance(item, dict)]
        raise CryptoPayUnavailable('Некорректный список счетов Crypto Pay')


class BoostClient:
    """Hardened Boost API adapter reusing shared session for reads and zero-replay transport for add."""

    DEFINITE_ADD_REJECT_TOKENS = (
        'bad_link', 'invalid_link', 'wrong_link', 'incorrect_link',
        'bad_username', 'invalid_username', 'wrong_username',
        'min_quantity', 'max_quantity', 'min_amount', 'max_amount',
        'incorrect_quantity', 'bad_quantity', 'invalid_quantity',
        'invalid_service', 'service_not_found', 'service_disabled',
        'not_enough_funds', 'insufficient_funds', 'insufficient_balance', 'low_balance',
        'bad_key', 'invalid_key', 'invalid_api_key', 'wrong_api_key', 'unauthorized',
    )
    DEFINITE_ADD_REJECT_PHRASES = (
        'invalid link', 'bad link', 'wrong link', 'incorrect link',
        'invalid username', 'bad username', 'wrong username',
        'invalid service', 'service not found', 'service disabled', 'service is disabled',
        'min quantity', 'max quantity', 'minimum quantity', 'maximum quantity',
        'min amount', 'max amount', 'minimum amount', 'maximum amount',
        'min limit', 'max limit', 'min order', 'max order',
        'below min', 'below minimum', 'less than min', 'less than minimum',
        'above max', 'above maximum', 'more than max', 'more than maximum',
        'incorrect quantity', 'bad quantity', 'invalid quantity',
        'not enough funds', 'not enough balance', 'insufficient funds', 'insufficient balance', 'low balance',
        'invalid api key', 'bad api key', 'bad key', 'invalid key',
        'меньше мин', 'больше макс', 'минимальн', 'максимальн', 'недостаточн',
    )
    DEFINITE_ADD_REJECT_WORDS = frozenset({
        'invalid', 'incorrect', 'insufficient', 'unauthorized', 'disabled',
        'minimum', 'maximum',
    })
    AMBIGUOUS_ERROR_HINTS = (
        'timeout', 'timed out', 'try again', 'retry', 'busy', 'temporar',
        'already', 'duplicate', 'in progress', 'inprogress', 'pending', 'processing',
        'server error', 'internal', 'manual', 'administrator', 'review', 'queued',
        'check status',
    )
    AMBIGUOUS_ERROR_WORDS = frozenset({'later', 'wait', 'await', 'awaiting'})

    def __init__(self, session, *, api_url: str = BOOST_API_URL):
        self.session = session
        self.api_url = api_url

    async def _read_get(self, token: str, params: dict) -> object:
        full_params = {'key': token, **params}
        last_err = ''
        for attempt in range(3):
            try:
                async with self.session.get(
                    self.api_url,
                    params=full_params,
                    timeout=aiohttp.ClientTimeout(total=10),
                    allow_redirects=False,
                ) as reply:
                    status = int(reply.status)
                    text = await reply.text()
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                last_err = redact_likes_text(str(exc), extra_secret=token)
                if attempt < 2:
                    await asyncio.sleep(0.4 * (attempt + 1))
                    continue
                raise BoostApiError(f'Boost недоступен ({last_err or "timeout"})') from None

            if 500 <= status <= 599 and attempt < 2:
                await asyncio.sleep(0.4 * (attempt + 1))
                continue
            if not 200 <= status < 300:
                detail = ''
                try:
                    err_obj = json.loads(text)
                    if isinstance(err_obj, dict) and err_obj.get('error'):
                        detail = ': ' + redact_likes_text(str(err_obj['error']), extra_secret=token)[:120]
                except ValueError:
                    pass
                raise BoostApiError(f'Boost вернул HTTP {status}{detail}')
            try:
                data = json.loads(text)
            except ValueError:
                raise BoostApiError('Boost вернул некорректный JSON') from None
            if isinstance(data, dict) and data.get('error'):
                err_msg = redact_likes_text(str(data['error']), extra_secret=token)
                raise BoostApiError(err_msg)
            return data
        raise BoostApiError(last_err or 'Boost недоступен')

    async def services(self, token: str) -> list[dict]:
        data = await self._read_get(token, {'action': 'services'})
        if isinstance(data, dict) and isinstance(data.get('services'), list):
            items = data['services']
        elif isinstance(data, list):
            items = data
        else:
            raise BoostApiError('Каталог Boost имеет неожиданный формат')
        return [item for item in items if isinstance(item, dict)]

    async def validated_comment_likes_service(self, token: str, *, service_id: int = 5) -> dict:
        items = await self.services(token)
        target = None
        for item in items:
            raw_id = item.get('service', item.get('id'))
            try:
                if int(raw_id) == int(service_id):
                    target = item
                    break
            except (TypeError, ValueError):
                continue
        if target is None:
            raise BoostApiError(f'Услуга №{service_id} не найдена в каталоге Boost.')
        if not _looks_like_tiktok_comment_likes_service(target):
            raise BoostApiError(f'Услуга №{service_id} не соответствует лайкам комментариев TikTok.')
        curr = str(target.get('currency') or 'RUB').strip().upper()
        if curr != 'RUB':
            raise BoostApiError(f'Неожиданная валюта услуги Boost: {curr}. Ожидается RUB.')
        try:
            raw_rate = target.get('rate') if target.get('rate') is not None else target.get('price')
            rate_k = _ceil_or_half_up_kopecks(raw_rate)
            min_qty = int(target['min'])
            max_qty = int(target['max'])
        except (KeyError, TypeError, ValueError):
            raise BoostApiError('Услуга Boost не содержит корректные rate/min/max.') from None
        if rate_k <= 0 or min_qty < 1 or max_qty < min_qty:
            raise BoostApiError('Услуга Boost содержит недопустимые границы или тариф.')
        return {
            'service_id': int(service_id),
            'name': str(target.get('name') or target.get('category') or f'Service {service_id}')[:120],
            'rate_k': rate_k,
            'min_qty': min_qty,
            'max_qty': max_qty,
            'currency': 'RUB',
        }

    async def balance(self, token: str) -> tuple[int, str]:
        data = await self._read_get(token, {'action': 'balance'})
        if not isinstance(data, dict):
            raise BoostApiError('Некорректный формат баланса Boost')
        currency = str(data.get('currency') or '').strip().upper()
        if currency != 'RUB':
            raise BoostApiError(f'Баланс Boost в валюте {currency or "не указана"} вместо RUB.')
        try:
            bal_k = _floor_kopecks(data.get('balance'))
        except ValueError:
            raise BoostApiError('Некорректное числовое значение баланса Boost') from None
        return bal_k, 'RUB'

    async def add_once(self, token: str, claimed_order: dict) -> BoostAddResult:
        """Issue strictly ONE HTTP GET action=add attempt with zero automatic connection retries."""
        params = {
            'key': token,
            'action': 'add',
            'service': int(claimed_order['service_id']),
            'link': str(claimed_order['video_url']),
            'username': str(claimed_order['normalized_username']),
            'quantity': int(claimed_order['quantity']),
        }
        timeout = aiohttp.ClientTimeout(total=15)
        try:
            if isinstance(self.session, aiohttp.ClientSession):
                # aiohttp 3.14.x retries idempotent GET connections on ServerDisconnectedError/ClientOSError
                # when _retry_connection is True. Isolate action=add with force_close=True and _retry_connection=False.
                connector = aiohttp.TCPConnector(force_close=True)
                async with aiohttp.ClientSession(connector=connector) as one_shot:
                    one_shot._retry_connection = False
                    async with one_shot.get(
                        self.api_url,
                        params=params,
                        headers={'Connection': 'close'},
                        timeout=timeout,
                        allow_redirects=False,
                    ) as reply:
                        status = int(reply.status)
                        text = await reply.text()
            else:
                async with self.session.get(
                    self.api_url,
                    params=params,
                    headers={'Connection': 'close'},
                    timeout=timeout,
                    allow_redirects=False,
                ) as reply:
                    status = int(reply.status)
                    text = await reply.text()
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            return BoostAddResult(
                outcome='unknown',
                safe_reason=redact_likes_text(f'Сеть/таймаут при отправке: {type(exc).__name__}', extra_secret=token),
            )

        if not 200 <= status < 300:
            return BoostAddResult(outcome='unknown', safe_reason=f'HTTP {status} при отправке')

        try:
            data = json.loads(text)
        except ValueError:
            return BoostAddResult(outcome='unknown', safe_reason='Нечитаемый ответ JSON при отправке')

        if not isinstance(data, dict):
            return BoostAddResult(outcome='unknown', safe_reason='Неожиданный тип ответа при отправке')

        meta_json = sanitize_payload_dict(data, extra_secret=token)
        has_error = bool(data.get('error'))
        ext_id: int | None = None
        parsed_ids: set[int] = set()

        for id_key in ('order', 'order_id', 'id'):
            raw_val = data.get(id_key)
            if raw_val is None:
                continue
            if type(raw_val) is bool:
                return BoostAddResult(outcome='unknown', metadata_json=meta_json, safe_reason='Некорректный ID заказа')
            if isinstance(raw_val, int):
                parsed = raw_val
            elif isinstance(raw_val, str) and raw_val.strip().isdigit():
                parsed = int(raw_val.strip())
            else:
                return BoostAddResult(outcome='unknown', metadata_json=meta_json, safe_reason='Некорректный ID заказа')
            if parsed <= 0:
                return BoostAddResult(outcome='unknown', metadata_json=meta_json, safe_reason='Некорректный ID заказа')
            parsed_ids.add(parsed)

        if len(parsed_ids) > 1:
            return BoostAddResult(outcome='unknown', metadata_json=meta_json, safe_reason='Конфликт ID заказа в ответе')
        if parsed_ids:
            if has_error:
                return BoostAddResult(outcome='unknown', metadata_json=meta_json, safe_reason='Ответ содержит и ID, и ошибку')
            ext_id = next(iter(parsed_ids))

        if ext_id is not None:
            charge_k = None
            if data.get('charge') is not None and str(data.get('currency') or 'RUB').upper() == 'RUB':
                try:
                    charge_k = _ceil_or_half_up_kopecks(data['charge'])
                    meta_obj = json.loads(meta_json) if meta_json else {}
                    meta_obj['_parsed_charge_k'] = charge_k
                    meta_json = json.dumps(meta_obj, ensure_ascii=False)
                except ValueError:
                    pass
            return BoostAddResult(outcome='accepted', external_id=ext_id, metadata_json=meta_json)

        if has_error:
            err_raw = redact_likes_text(str(data.get('error')), extra_secret=token)
            err_low = ' '.join(err_raw.lower().split())
            err_code = str(data.get('error_code') or '').strip().lower()
            words = ''.join(ch if (ch.isalnum() or ch == '_') else ' ' for ch in err_low).split()
            word_set = set(words)
            if err_code in self.DEFINITE_ADD_REJECT_TOKENS or err_low in self.DEFINITE_ADD_REJECT_TOKENS:
                return BoostAddResult(outcome='definitely_rejected', metadata_json=meta_json, safe_reason=err_raw[:200])
            if any(h in err_low for h in self.AMBIGUOUS_ERROR_HINTS) or any(w in self.AMBIGUOUS_ERROR_WORDS for w in word_set):
                return BoostAddResult(outcome='unknown', metadata_json=meta_json, safe_reason=err_raw[:200])
            has_limit_word = any(
                tok in self.DEFINITE_ADD_REJECT_TOKENS
                or tok in self.DEFINITE_ADD_REJECT_WORDS
                for tok in word_set
            )
            has_limit_token = False
            for idx, tok in enumerate(words):
                if tok not in ('min', 'max'):
                    continue
                prev_tok = words[idx - 1] if idx > 0 else ''
                next_tok = words[idx + 1] if idx + 1 < len(words) else ''
                if prev_tok.isdigit():
                    continue
                if prev_tok in ('quantity', 'amount', 'limit', 'order') or next_tok.isdigit() or idx == 0:
                    has_limit_token = True
                    break
            if (
                has_limit_word
                or has_limit_token
                or any(phrase in err_low for phrase in self.DEFINITE_ADD_REJECT_PHRASES)
            ):
                return BoostAddResult(outcome='definitely_rejected', metadata_json=meta_json, safe_reason=err_raw[:200])
            return BoostAddResult(outcome='unknown', metadata_json=meta_json, safe_reason=err_raw[:200])

        return BoostAddResult(outcome='unknown', metadata_json=meta_json, safe_reason='Ответ без номера заказа')

    async def status(self, token: str, external_id: int, *, ordered_quantity: int, expected_currency: str = 'RUB') -> dict:
        data = await self._read_get(token, {'action': 'status', 'order': int(external_id)})
        if not isinstance(data, dict):
            raise BoostStatusUncertain('Некорректный ответ статуса Boost')
        returned_id = next((data[k] for k in ('order', 'order_id', 'id') if data.get(k) is not None), None)
        if returned_id is not None:
            try:
                if int(returned_id) != int(external_id):
                    raise BoostStatusUncertain('Несоответствие ID заказа в статусе Boost')
            except (TypeError, ValueError):
                raise BoostStatusUncertain('Некорректный ID в статусе Boost') from None

        raw_status = ' '.join(str(data.get('status') or '').split()).lower()
        status_map = {
            'pending': 'accepted',
            'awaiting': 'accepted',
            'accepted': 'accepted',
            'in progress': 'running',
            'in_progress': 'running',
            'inprogress': 'running',
            'processing': 'running',
            'running': 'running',
            'completed': 'completed',
            'success': 'completed',
            'partial': 'partial',
            'canceled': 'canceled',
            'cancelled': 'canceled',
            'refunded': 'canceled',
            'error': 'error',
            'failed': 'error',
            'fail': 'error',
        }
        mapped = status_map.get(raw_status)
        if not mapped:
            raise BoostStatusUncertain(f'Неизвестный статус Boost: {raw_status or "пусто"}')

        resp_curr = str(data.get('currency') or expected_currency).strip().upper()
        charge_k: int | None = None
        if data.get('charge') is not None and resp_curr == 'RUB':
            try:
                charge_k = _ceil_or_half_up_kopecks(data['charge'])
            except ValueError:
                charge_k = None

        delivered: int | None = None
        provenance = 'unknown'
        # Do NOT infer delivery from status.quantity (that is the ordered quantity).
        # Accept delivered ONLY when an independently documented explicit count ('delivered' or valid 'remains') is present.
        raw_deliv = data.get('delivered')
        raw_remains = data.get('remains')
        if type(raw_deliv) is int and 0 <= raw_deliv <= ordered_quantity:
            delivered = raw_deliv
            provenance = 'reported'
        elif isinstance(raw_deliv, str) and raw_deliv.isdigit() and 0 <= int(raw_deliv) <= ordered_quantity:
            delivered = int(raw_deliv)
            provenance = 'reported'
        elif type(raw_remains) is int and 0 <= raw_remains <= ordered_quantity:
            delivered = ordered_quantity - raw_remains
            provenance = 'reported'
        elif isinstance(raw_remains, str) and raw_remains.isdigit() and 0 <= int(raw_remains) <= ordered_quantity:
            delivered = ordered_quantity - int(raw_remains)
            provenance = 'reported'

        return {
            'provider_status': mapped,
            'raw_status': str(data.get('status') or ''),
            'charge_k': charge_k,
            'delivered': delivered,
            'delivered_provenance': provenance,
            'raw_json': sanitize_payload_dict(data, extra_secret=token),
        }

    async def recent_orders(self, token: str, *, limit: int = 50) -> list[dict]:
        data = await self._read_get(token, {'action': 'orders', 'limit': min(100, max(1, int(limit)))})
        if isinstance(data, dict) and isinstance(data.get('orders'), list):
            items = data['orders']
        elif isinstance(data, list):
            items = data
        else:
            raise BoostApiError('Список заказов Boost имеет неожиданный формат')
        return [item for item in items if isinstance(item, dict)]
