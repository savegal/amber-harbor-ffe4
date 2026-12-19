"""FlashProxy account API used by the owner's proxy dashboard."""
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import re
from urllib.parse import quote

import aiohttp

from .api import read_json


FLASH_HOST = 'https://dashboard.flash.io'
FLASH_KEY_PAGE = FLASH_HOST + '/developers'
FLASH_KEY_PROMPT = 'Ответь на это сообщение ключом Flash API.'
FLASH_STORE_PRODUCT = 'budget_proxy'
FLASH_STORE_TITLE = 'Недорогие прокси · Proxima'
FLASH_TOKEN = re.compile(r'fpk_live_[A-Za-z0-9_-]{8,256}')
FLASH_PRODUCT = re.compile(r'[a-z0-9][a-z0-9-]{0,63}')
FLASH_PLAN_ID = re.compile(r'[A-Za-z0-9_-]{1,128}')
FLASH_LITE_PRODUCT = 'residential-lite'
FLASH_MANUAL_OFFER = ':manual'
FLASH_LITE_GATEWAY = ('lite.flashproxy.io', 6969)
FLASH_LITE_SESSION_MINUTES = 120


class FlashError(Exception):
    def __init__(self, status=0, code='', *, retry_after=0):
        self.status = status
        self.code = code
        self.retry_after = retry_after


def _dollars(value):
    try:
        amount = Decimal(str(value))
    except InvalidOperation:
        raise FlashError() from None
    if not amount.is_finite() or not 0 <= amount <= 1_000_000_000:
        raise FlashError()
    return amount


def _bytes(value):
    if value is not None and (type(value) is not int or value < 0):
        raise FlashError()
    return value


@dataclass(frozen=True)
class FlashUsage:
    plan_id: str
    name: str
    used: int | None
    remaining: int | None
    limit: int | None
    queued: int | None
    status: str = 'active'


@dataclass(frozen=True)
class FlashTransaction:
    identifier: str
    kind: str
    status: str
    amount: Decimal
    created_at: int


class FlashClient:
    def __init__(self, session, token):
        self.session = session
        self.token = token

    async def request(self, method, path, *, idempotency_key=None, **kwargs):
        headers = {'Authorization': 'Bearer ' + self.token}
        if idempotency_key:
            headers['Idempotency-Key'] = idempotency_key
        try:
            async with self.session.request(method, FLASH_HOST + '/api/v1' + path, headers=headers,
                    allow_redirects=False, timeout=aiohttp.ClientTimeout(total=15), **kwargs) as response:
                result = await read_json(response)
                if not 200 <= response.status < 300:
                    error = result.get('error') if isinstance(result, dict) else None
                    code = error.get('code') if isinstance(error, dict) else None
                    retry = getattr(response, 'headers', {}).get('Retry-After', '')
                    retry = min(900, int(retry)) if isinstance(retry,str) and retry.isascii() and retry.isdecimal() and len(retry)<5 else 0
                    raise FlashError(response.status, code if isinstance(code, str) else '', retry_after=retry)
                if (not isinstance(result, dict) or result.get('success') is not True
                        or not isinstance(result.get('data'), dict)):
                    raise FlashError()
                return result['data']
        except (aiohttp.ClientError, TimeoutError, ValueError):
            raise FlashError() from None

    async def permissions(self):
        items = (await self.request('GET', '/key')).get('permissions')
        if not isinstance(items, list) or any(not isinstance(item, str) for item in items) or 'usage' not in items:
            raise FlashError()
        return set(items)

    async def usage(self):
        plans = (await self.request('GET', '/usage')).get('plans')
        if not isinstance(plans, list):
            raise FlashError()
        rows = []
        for plan in plans:
            usage = plan.get('usage') if isinstance(plan, dict) else None
            if not isinstance(usage, dict) or 'bytes_used' not in usage or 'remaining_bytes' not in usage:
                raise FlashError()
            plan_id = plan.get('plan_id')
            if not isinstance(plan_id, str) or not FLASH_PLAN_ID.fullmatch(plan_id):
                raise FlashError()
            name = plan.get('name') or plan.get('product')
            name = name.strip()[:60] if isinstance(name, str) and name.strip() else 'Тариф'
            rows.append(FlashUsage(plan_id, name, _bytes(usage['bytes_used']), _bytes(usage['remaining_bytes']),
                                   _bytes(usage.get('max_bytes')), _bytes(usage.get('queued_bytes'))))
        return rows

    async def data_products(self):
        products = (await self.request('GET', '/products')).get('products')
        if not isinstance(products, list):
            raise FlashError()
        return {item['product'] for item in products if isinstance(item, dict)
                and isinstance(item.get('product'), str) and FLASH_PRODUCT.fullmatch(item['product'])
                and isinstance(item.get('billed_by'), list) and 'data' in item['billed_by']}

    async def lite_plan_remaining(self, plan):
        return (await self.lite_plan_usage(plan)).remaining

    async def lite_plan_usage(self, plan):
        if not isinstance(plan, str) or not FLASH_PLAN_ID.fullmatch(plan):
            raise FlashError()
        result = await self.request('GET', '/plans/' + quote(plan, safe='') + '/usage')
        return self.parse_lite_usage(result, plan)

    async def lite_usage_multiple(self, wanted):
        plans = (await self.request('GET', '/usage')).get('plans')
        if not isinstance(plans,list):
            raise FlashError()
        found = {}
        for row in plans:
            if not isinstance(row,dict) or not isinstance(plan:=row.get('plan_id'),str) or plan not in wanted:
                continue
            try:
                found[plan] = self.parse_lite_usage(row,plan)
            except FlashError:
                continue
        return found

    @staticmethod
    def parse_lite_usage(result, plan):
        usage = result.get('usage')
        status = result.get('status')
        if (result.get('plan_id') != plan or result.get('product') != FLASH_LITE_PRODUCT
                or not isinstance(usage, dict) or status not in ('active', 'expired', 'cancelled', 'suspended')):
            raise FlashError()
        active = status == 'active'
        expiry = result.get('expires_at')
        if active and expiry is not None:
            try:
                expires = datetime.fromisoformat(expiry)
            except (TypeError, ValueError):
                raise FlashError() from None
            if expires.tzinfo is None:
                raise FlashError()
            active = expires > datetime.now(timezone.utc)
            if not active:
                status = 'expired'
        remaining = _bytes(usage.get('remaining_bytes')) if active else 0
        limit = _bytes(usage.get('max_bytes'))
        if remaining is None or limit is not None and remaining > limit:
            raise FlashError()
        return FlashUsage(plan, 'Residential Lite', _bytes(usage.get('bytes_used')), remaining, limit,
                          _bytes(usage.get('queued_bytes')), status)

    async def extension_quote(self, plan, gb):
        if not isinstance(plan,str) or not FLASH_PLAN_ID.fullmatch(plan) or type(gb) is not int or gb < 1:
            raise FlashError()
        result=await self.request('GET', '/plans/' + quote(plan,safe='') + '/extend/quote',params={'gb':gb})
        if result.get('plan_id')!=plan or result.get('added')!={'gb':gb} or result.get('currency')!='USD':
            raise FlashError()
        return _dollars(result.get('price_usd'))

    async def verify_new_lite_purchase(self, plan, *, paid_at, volume):
        offset = 0
        while True:
            params = {'status':'active','limit':100}
            if offset:
                params['offset'] = offset
            result = await self.request('GET','/plans',params=params)
            plans = result.get('plans')
            if not isinstance(plans,list):
                raise FlashError()
            matches = [row for row in plans if isinstance(row,dict) and row.get('plan_id')==plan]
            if matches:
                break
            offset += len(plans)
            total = result.get('total')
            if not plans or type(total) is not int or offset>=total:
                return False
        if len(matches) != 1:
            return False
        row = matches[0]
        try:
            created = datetime.fromisoformat(row['created_at'])
        except (TypeError, ValueError, KeyError):
            return False
        maximum = _bytes(row.get('max_bytes'))
        return bool(row.get('product') == FLASH_LITE_PRODUCT and row.get('status') == 'active'
                    and created.tzinfo and created.timestamp() >= paid_at and maximum and maximum >= volume
                    and _bytes(row.get('bytes_used')) == 0)

    async def purchase_quote(self, product, gb):
        result = await self.request('GET', '/purchases/quote', params={'product': product, 'gb': gb})
        if result.get('product') != product or result.get('purchased') != {'gb': gb} or result.get('currency') != 'USD':
            raise FlashError()
        return _dollars(result.get('price_usd'))

    async def balance(self):
        result = await self.request('GET', '/balance')
        if result.get('currency') != 'USD':
            raise FlashError()
        return _dollars(result.get('balance_usd'))

    async def transactions(self, *, limit, offset):
        result = await self.request('GET','/transactions',params={'limit':limit,'offset':offset})
        items,total = result.get('transactions'),result.get('total')
        if (result.get('currency')!='USD' or not isinstance(items,list) or len(items)>limit
                or type(total) is not int or total<0):
            raise FlashError()
        transactions = []
        for item in items:
            if not isinstance(item,dict):
                raise FlashError()
            identifier,kind,status = (item.get(key) for key in ('transaction_id','type','status'))
            if (not isinstance(identifier,str) or not FLASH_PLAN_ID.fullmatch(identifier)
                    or not isinstance(kind,str) or not isinstance(status,str)):
                raise FlashError()
            try:
                created=datetime.fromisoformat(item.get('created_at'))
                if created.tzinfo is None:
                    raise ValueError()
                stamp=int(created.timestamp())
            except (TypeError,ValueError,OverflowError,OSError):
                raise FlashError() from None
            transactions.append(FlashTransaction(identifier,kind,status,_dollars(item.get('amount_usd')),stamp))
        return transactions,total

    async def buy_plan(self, product, gb, *, purchase_id):
        result = await self.request('POST', '/purchases', idempotency_key=purchase_id,
                                    json={'product': product, 'gb': gb})
        plan = result.get('plan_id')
        if (not isinstance(plan, str) or not FLASH_PLAN_ID.fullmatch(plan) or result.get('product') != product
                or result.get('purchased') != {'gb': gb}):
            raise FlashError()
        return plan, _dollars(result.get('charged_usd'))

    async def proxy_lines(self, plan, *, lite=False):
        payload = {'format': 'url', 'protocol': 'http', 'count': 10}
        if lite:
            payload.update(session='sticky', sticky_minutes=FLASH_LITE_SESSION_MINUTES)
        result = await self.request('POST', '/plans/' + quote(plan, safe='') + '/proxies',
                                    json=payload)
        lines = result.get('proxies')
        if result.get('plan_id') != plan or not isinstance(lines, list) or not 1 <= len(lines) <= 10:
            raise FlashError()
        if any(not isinstance(line, str) or '\n' in line or '\r' in line for line in lines):
            raise FlashError()
        return '\n'.join(lines)
