"""Optional xRocket subscriptions and a ledger of verified USDT receipts."""
from __future__ import annotations

import asyncio
import json
import os
import re
from datetime import datetime
from decimal import Decimal
from hashlib import blake2s
from secrets import token_hex
from time import monotonic
from urllib.parse import urlsplit
from weakref import WeakValueDictionary

import aiohttp
from cryptography.fernet import InvalidToken

from .api import ApiError, TelegramError
from .db import now
from .flash import FLASH_LITE_PRODUCT, FLASH_MANUAL_OFFER, FLASH_STORE_PRODUCT, FLASH_STORE_TITLE
from .brand import soft_notice
from .presentation import h, keyboard, number, pagination, rich_table
from .proxy_traffic import (GB, format_proxy_bytes, free_proxy_allowance, proxy_refill_amount,
                            shared_proxy_remaining, verify_shared_proxy_inventory)
from .rich_ui import disclosure, screen

ROCKET_KEY_COMMAND = '/rocketkey'
ROCKET_KEY_PROMPT = 'Вставь API-токен xRocket одним сообщением.'
ROCKET_TOKEN = re.compile(r'[A-Za-z0-9_.-]{16,2048}')
ROCKET_JWT = re.compile(r'eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+')
PLAN_TERMS = {1:'1 день',3:'3 дня',7:'7 дней',30:'1 месяц (30 дней)'}
PROXY_PACKS = (1, 5, 10)
TOKORA_PACKS = (1, 3, 5, 10, 15)
ROCKET_HOSTS = {False: 'https://pay.api.xrocket.exchange', True: 'https://pay.api.testnet.xrocket.exchange'}
MONEY = re.compile(r'[0-9]{1,9}(?:\.[0-9]{1,9})?')
INVOICE_TTL = 30 * 60
INVOICE_CREATION_GRACE = 60
INVOICE_VIEWS = {
    'open':('Ожидают сверки',"testnet=0 AND (state='open' OR (state='expired' AND expiration_verified=0))"),
    'paid':('Оплачены',"testnet=0 AND state='paid'"),
    'closed':('Закрыты',"testnet=0 AND (state='cancelled' OR (state='expired' AND expiration_verified=1))"),
    'test':('Тестовые','testnet=1'),
}


class PaymentError(Exception):
    def __init__(self, status=0):
        self.status = status


def money(value):
    if not isinstance(value, str) or not MONEY.fullmatch(value):
        raise ValueError('Укажи сумму в USDT, например 15.50.')
    return Decimal(value)


def amount_text(value):
    return format(value.normalize(), 'f')


def plan_term(days):
    return PLAN_TERMS.get(days,f'{days} дн.')


def invoice_item(row):
    if row['product']=='proxy':
        return 'Пакет трафика', format_proxy_bytes(row['proxy_bytes'])
    if row['product']==FLASH_STORE_PRODUCT:
        return FLASH_STORE_TITLE, format_proxy_bytes(row['proxy_bytes'])
    return 'Срок подписки', plan_term(row['days'])


INVOICE_PREFIXES = {'proxy':'pay:proxy', FLASH_STORE_PRODUCT:'pay:budget', 'subscription':'pay'}


class RocketPay:
    def __init__(self, session, token, *, testnet=False, cooldowns=None):
        self.session = session
        self.token = token
        self.testnet = testnet
        self.cooldowns = {} if cooldowns is None else cooldowns

    async def request(self, method, path, **kwargs):
        scope = self.testnet, method, path
        if monotonic() < self.cooldowns.get(scope,0):
            raise PaymentError(429)
        try:
            async with self.session.request(method, ROCKET_HOSTS[self.testnet]+path, **kwargs,
                    headers={'Authorization':'Bearer '+self.token}, allow_redirects=False,
                    timeout=aiohttp.ClientTimeout(total=12)) as response:
                if not 200<=response.status<300:
                    if response.status==429:
                        retry = getattr(response,'headers',{}).get('Retry-After','')
                        delay = int(retry) if isinstance(retry,str) and re.fullmatch(r'[0-9]{1,4}',retry) else 60
                        self.cooldowns[scope] = monotonic()+max(1,delay)
                    raise PaymentError(response.status)
                data=bytearray()
                async for chunk in response.content.iter_chunked(8192):
                    data.extend(chunk)
                    if len(data)>256_000:
                        raise PaymentError()
                result=json.loads(data)
                if not isinstance(result,dict):
                    raise PaymentError()
                return result
        except (aiohttp.ClientError, TimeoutError, ValueError) as exc:
            raise PaymentError() from exc

    async def invoice(self, client_id):
        return await self.request('GET','/api/v1/invoice',params={'clientInvoiceId':client_id})

    async def create(self, row):
        return await self.request('POST','/api/v1/invoices',json={
            'priceAmount':row['amount'], 'priceCurrency':'USDT', 'payCurrencies':['USDT'],
            'numPayments':1, 'expiresIn':INVOICE_TTL*1000, 'clientInvoiceId':row['client_id'],
            'customer':{'id':str(row['user_id']),'telegramId':str(row['user_id'])},
            'description':f'Proxima Soft · {invoice_item(row)[0]} · {invoice_item(row)[1]}',
        })

    async def receipt(self, client_id, amount):
        result=await self.request('GET','/api/v1/invoice/payments',
                                  params={'clientInvoiceId':client_id,'limit':100})
        items=result.get('items')
        pagination=result.get('pagination')
        if not isinstance(items,list) or not isinstance(pagination,dict) or pagination.get('next'):
            raise PaymentError()
        gross=net=Decimal(0)
        seen=set()
        for payment in items:
            if not isinstance(payment,dict):
                raise PaymentError()
            if payment.get('status')!='paid' or payment.get('finalizedAt') is None:
                continue
            if payment.get('payCurrency')!='USDT' or payment.get('receiveCurrency')!='USDT':
                raise PaymentError()
            payment_id=payment.get('id')
            if payment_id is not None and (not isinstance(payment_id,str) or not payment_id.strip()):
                raise PaymentError()
            identifiers={('payment',payment_id)} if payment_id else set()
            transactions=payment.get('transactions')
            if isinstance(transactions,list):
                identifiers.update(('transaction',row['id']) for row in transactions
                    if isinstance(row,dict) and isinstance(row.get('id'),str) and row['id'].strip())
            if not identifiers or identifiers & seen:
                raise PaymentError()
            seen.update(identifiers)
            try:
                finalized=datetime.fromisoformat(payment['finalizedAt'])
                sent=money(payment.get('payAmount'))
                received=money(payment.get('receiveAmount'))
            except (TypeError,ValueError):
                raise PaymentError() from None
            if finalized.tzinfo is None or not 0<received<=sent:
                raise PaymentError()
            gross+=sent
            net+=received
        if gross<amount or not 0<net<=gross:
            raise PaymentError()
        return net


def invoice_link(invoice, *, testnet=False):
    links=invoice.get('links')
    raw=links.get('telegramBotLink') if isinstance(links,dict) else None
    if not isinstance(raw,str):
        raise PaymentError()
    url=urlsplit(raw)
    expected='/xrocket_testnet_bot' if testnet else '/xrocket'
    if url.scheme!='https' or url.netloc!='t.me' or url.path.lower()!=expected or url.fragment:
        raise PaymentError()
    if not re.fullmatch(r'start=[a-zA-Z0-9_-]{1,128}',url.query):
        raise PaymentError()
    return raw


class PaymentsMixin:
    def init_payments(self):
        self.invoice_locks = WeakValueDictionary()
        self.proxy_fulfillment_lock = asyncio.Lock()
        self.proxy_notice_lock = asyncio.Lock()
        self.db.conn.executescript('''
            CREATE TABLE IF NOT EXISTS payment_config (
                id INTEGER PRIMARY KEY CHECK(id=1), enabled INTEGER NOT NULL DEFAULT 0,
                api_key BLOB, application_id TEXT);
            INSERT OR IGNORE INTO payment_config(id) VALUES (1);
            CREATE TABLE IF NOT EXISTS payment_prices (days INTEGER PRIMARY KEY, amount TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS proxy_pack_prices (gb INTEGER PRIMARY KEY, amount TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS proxy_sale_alerts (
                client_id TEXT PRIMARY KEY REFERENCES payment_invoices(client_id),
                sent_at INTEGER NOT NULL DEFAULT 0, retry_at INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS payment_invoices (
                client_id TEXT PRIMARY KEY, user_id INTEGER NOT NULL, days INTEGER NOT NULL,
                amount TEXT NOT NULL, testnet INTEGER NOT NULL, application_id TEXT NOT NULL, state TEXT NOT NULL,
                created_at INTEGER NOT NULL, checked_at INTEGER NOT NULL DEFAULT 0,
                paid_at INTEGER, received TEXT);
            CREATE TABLE IF NOT EXISTS subscription_payment_alerts (
                client_id TEXT PRIMARY KEY REFERENCES payment_invoices(client_id),
                sent_at INTEGER NOT NULL DEFAULT 0, retry_at INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS proxy_fulfillments (
                client_id TEXT PRIMARY KEY REFERENCES payment_invoices(client_id),
                state TEXT NOT NULL DEFAULT 'waiting',
                allocated_bytes INTEGER NOT NULL DEFAULT 0,
                repaid_bytes INTEGER NOT NULL DEFAULT 0,
                member_notice TEXT NOT NULL DEFAULT '',
                owner_notice TEXT NOT NULL DEFAULT ''
            );
            CREATE INDEX IF NOT EXISTS proxy_fulfillments_state ON proxy_fulfillments(state);
            CREATE INDEX IF NOT EXISTS payment_check ON payment_invoices(state,checked_at);
        ''')
        with self.db._write_transaction():
            for table in ("subscription_payment_alerts", "proxy_sale_alerts"):
                columns = {row['name'] for row in self.db.conn.execute(f'PRAGMA table_info({table})')}
                if 'delivery_state' not in columns:
                    self.db.conn.execute(f"ALTER TABLE {table} ADD COLUMN delivery_state TEXT NOT NULL DEFAULT 'pending'")
                    self.db.conn.execute(f"UPDATE {table} SET delivery_state='sent' WHERE sent_at>0")
            columns={row['name'] for row in self.db.conn.execute('PRAGMA table_info(payment_invoices)')}
            if 'creation_attempt_at' not in columns:
                self.db.conn.execute('ALTER TABLE payment_invoices ADD COLUMN creation_attempt_at INTEGER NOT NULL DEFAULT 0')
            if 'expiration_verified' not in columns:
                self.db.conn.execute('ALTER TABLE payment_invoices ADD COLUMN expiration_verified INTEGER NOT NULL DEFAULT 0')
            if 'product' not in columns:
                self.db.conn.execute("ALTER TABLE payment_invoices ADD COLUMN product TEXT NOT NULL DEFAULT 'subscription'")
            if 'proxy_bytes' not in columns:
                self.db.conn.execute('ALTER TABLE payment_invoices ADD COLUMN proxy_bytes INTEGER NOT NULL DEFAULT 0')
            if 'flash_offer_product' not in columns:
                self.db.conn.execute("ALTER TABLE payment_invoices ADD COLUMN flash_offer_product TEXT NOT NULL DEFAULT ''")
            if 'flash_target' not in columns:
                self.db.conn.execute("ALTER TABLE payment_invoices ADD COLUMN flash_target TEXT NOT NULL DEFAULT ''")
            self.db.conn.execute('DROP INDEX IF EXISTS payment_user_open')
            self.db.conn.execute('''CREATE UNIQUE INDEX IF NOT EXISTS payment_user_product_open
                ON payment_invoices(user_id,testnet,product) WHERE state='open' ''')

    def payment_config(self):
        return self.db.conn.execute('SELECT * FROM payment_config WHERE id=1').fetchone()

    def payment_client(self):
        key=self.payment_config()['api_key']
        cipher=getattr(self,'payment_cipher',None)
        try:
            token=cipher().decrypt(key).decode() if key and cipher else os.getenv('XROCKET_API_TOKEN','').strip()
        except (InvalidToken, OSError, ValueError):
            return None
        session=getattr(self,'payment_session',None)
        return RocketPay(session,token,testnet=os.getenv('XROCKET_TESTNET','').lower()=='true',
                         cooldowns=getattr(self,'payment_cooldowns',None)) if session and token else None

    def payment_settings(self):
        prices={row['days']:row['amount'] for row in self.db.conn.execute('SELECT * FROM payment_prices ORDER BY days')
                if row['days'] in PLAN_TERMS}
        return bool(self.payment_config()['enabled']), prices

    def payment_totals(self,*,since:int|None=None, until:int|None=None, product=None, user_id=None):
        conditions=["state='paid'",'testnet=0',
                    "NOT EXISTS (SELECT 1 FROM proxy_fulfillments f WHERE f.client_id=payment_invoices.client_id AND f.state='refunded')"]
        params=[]
        for condition,value in (('paid_at>=?',since),('paid_at<?',until),('product=?',product),('user_id=?',user_id)):
            if value is not None:
                conditions.append(condition)
                params.append(value)
        collected=self.db.conn.execute('SELECT amount,received FROM payment_invoices WHERE '+' AND '.join(conditions),params)
        collected=collected.fetchall()
        return (len(collected), sum((money(row['amount']) for row in collected),Decimal(0)),
                sum((money(row['received']) for row in collected),Decimal(0)))

    async def payment_admin(self, uid):
        if not self.owner(uid):return
        enabled, prices=self.payment_settings()
        count,gross,net=self.payment_totals()
        client=self.payment_client()
        rich,plain=screen('Оплата и выручка',(
            ('Оплата подписок', 'Включена' if enabled else 'Выключена'),
            ('API xRocket','Токен задан' if client else 'Нужен токен'),
            ('Режим','Тестовый' if client and client.testnet else 'Рабочий')))
        totals=(('Оплаченных счетов',count),('Сумма счетов, USDT',amount_text(gross)),
                ('Поступило после комиссий, USDT',amount_text(net)))
        rich+=disclosure('Выручка',rich_table(('Показатель','Значение'),totals),opened=True)
        plain+='\n\n<b>Выручка</b>\n'+'\n'.join(h(label)+' · <b>'+h(value)+'</b>' for label,value in totals)
        rows=[[(f'{title} · {prices.get(days,"задать цену")}'+(' USDT' if days in prices else ''),
                f'bill:price:{days}',None)] for days,title in PLAN_TERMS.items()]
        await self.tg.rich(uid,rich,plain,keyboard(*rows,
            [('Выключить приём' if enabled else 'Включить приём',f'bill:toggle:{int(not enabled)}',None)],
            [('Счета','bill:invoices:open:0',None)],
            [('API-токен xRocket','bill:key',None),('Продажа трафика','traffic:settings',None)],
            [('Расход и остатки Flash','flash:usage:0',None)],
            [('↶ Панель','admin',None)]))

    async def payment_invoices(self,uid:int,view:str,page:int)->None:
        if not self.owner(uid) or view not in INVOICE_VIEWS:return
        title,condition=INVOICE_VIEWS[view]
        total=self.db.conn.execute(f'SELECT count(*) FROM payment_invoices WHERE {condition}').fetchone()[0]
        size=7
        page=max(0,min(page,(total-1)//size))
        rows=self.db.conn.execute(f'''SELECT user_id,days,product,proxy_bytes,amount,state,
            (SELECT f.state FROM proxy_fulfillments f WHERE f.client_id=payment_invoices.client_id) fulfillment,
            created_at,checked_at,received,expiration_verified FROM payment_invoices WHERE {condition}
            ORDER BY created_at DESC,rowid DESC LIMIT ? OFFSET ?''',(size,page*size))
        rich,plain=screen('Счета',[('Всего',number(total))],subtitle=title)
        buttons=[]
        for row in rows:
            item,quantity=invoice_item(row)
            status={'open':'Открыт','paid':'Оплачен','cancelled':'Отменён','expired':'Истёк'}.get(row['state'],'Уточняется')
            status={'waiting':'Оплачен · ждёт пополнения','active':'Зачислен','refund_requested':'Запрошен возврат',
                    'refunded':'Возвращён'}.get(row['fulfillment'],status)
            if row['state']=='expired' and not row['expiration_verified']:
                status='Истёк · ждёт сверки'
            name=self._member_label(row['user_id'])
            details=[f'{item} · {quantity}',row['amount']+' USDT · '+status,
                     'Создан · '+self.format_date(row['created_at'])]
            if row['state']=='paid' and row['received'] is not None:
                details.append('Поступило · '+row['received']+' USDT')
            elif row['checked_at']:
                details.append('Попытка сверки · '+self.format_date(row['checked_at']))
            rich+='<h3>'+h(name)+'</h3><p>'+'<br>'.join(map(h,details))+'</p>'
            plain+='\n\n<b>'+h(name)+'</b>\n'+'\n'.join(map(h,details))
            buttons.append([(name[:38],'adm:u:'+str(row['user_id']),None)])
        if not total:
            rich+='<p>В этом разделе пока нет счетов.</p>'
            plain+='\n\nВ этом разделе пока нет счетов.'
        filters=[(label,f'bill:invoices:{key}:0','primary' if key==view else None)
                 for key,(label,_) in INVOICE_VIEWS.items()]
        await self.tg.rich(uid,rich,plain,keyboard(
            filters[:2],filters[2:],*buttons,pagination(f'bill:invoices:{view}:',page,total>(page+1)*size),
            [('Обновить',f'bill:invoices:{view}:{page}',None),('↶ Оплата','bill:menu',None)]))

    async def set_rocket_key(self,uid,token)->bool:
        if not self.owner(uid):return False
        cipher=getattr(self,'payment_cipher',None)
        if not cipher or not ROCKET_TOKEN.fullmatch(token):
            await self.say(uid,'Вставь API-токен приложения xRocket Pay одной строкой.',
                           keyboard([('↶ Оплата','bill:menu',None)]))
            return False
        session=getattr(self,'payment_session',None)
        testnet=os.getenv('XROCKET_TESTNET','').lower()=='true'
        if not session:return False
        try:
            application_id=await self.verify_rocket_app(RocketPay(session,token,testnet=testnet))
        except PaymentError:
            await self.say(uid,'xRocket не подтвердил API-токен. Проверь приложение, версию API и режим testnet.')
            return False
        except ValueError as exc:
            await self.say(uid,h(exc))
            return False
        self.db.conn.execute('UPDATE payment_config SET api_key=?,application_id=? WHERE id=1',
                             (cipher().encrypt(token.encode()),application_id))
        await self.payment_admin(uid)
        return True

    async def verify_rocket_app(self,client):
        app=await client.request('GET','/api/v1/app-info')
        application_id=app.get('id')
        if not isinstance(application_id,str) or not application_id or len(application_id)>128:
            raise PaymentError()
        outstanding=self.db.conn.execute("""SELECT 1 FROM payment_invoices
            WHERE (state='open' OR (state='expired' AND expiration_verified=0))
            AND testnet=? AND application_id<>? LIMIT 1""",(int(client.testnet),application_id)).fetchone()
        if outstanding:
            raise ValueError('У прежнего приложения xRocket есть счета, по которым ещё идёт сверка. Дождись завершения сверки перед сменой приложения.')
        return application_id

    def member_payable(self,uid):
        return not self.owner(uid) and not (self.db.user(uid) or {}).get('blocked')

    def pending_invoice(self,uid,product='subscription'):
        testnet=int(os.getenv('XROCKET_TESTNET','').lower()=='true')
        return self.db.conn.execute("""SELECT * FROM payment_invoices
            WHERE user_id=? AND testnet=? AND product=? AND state='open'""",(uid,testnet,product)).fetchone()

    def proxy_payment_available(self,uid):
        cfg=self.db.proxy_config()
        return (cfg['sales_enabled'] and self.proxy_pack_prices() and self.db.proxy_mode_for(uid)=='shared'
                and self.db.is_active(uid,self.cfg.owner_id)
                and getattr(self,'cabinet_dispatch_allowed',lambda:True)()
                and free_proxy_allowance(self.db.proxy_overview(uid),'purchased') is not None)

    def has_paid_proxy_package(self,uid):
        return bool(self.db.conn.execute("""SELECT 1 FROM payment_invoices
            WHERE user_id=? AND product='proxy' AND state='paid' AND testnet=0 LIMIT 1""",(uid,)).fetchone())

    def proxy_pack_prices(self):
        default=self.db.proxy_config()['price_gb']
        custom=dict(self.db.conn.execute('SELECT gb,amount FROM proxy_pack_prices'))
        prices={}
        for gb in TOKORA_PACKS:
            if gb in custom:
                cost=money(custom[gb])
            else:
                cost=money(default)*gb if default else 0
            if cost:
                prices[gb]=amount_text(cost)
        return prices

    async def payment_screen(self,uid,product='subscription'):
        if product==FLASH_STORE_PRODUCT and getattr(self,'flash_store_hidden',False):
            return await self.proxies(uid)
        if not self.member_payable(uid):return await self.access(uid)
        enabled,prices=self.payment_settings()
        proxy=product=='proxy'
        prefix=INVOICE_PREFIXES[product]
        pending=self.pending_invoice(uid,product)
        rows=[]
        if pending:
            rich,plain=screen('Счёт Proxima',[('К оплате',pending['amount']+' USDT'),
                invoice_item(pending)],subtitle='У тебя уже есть открытый счёт.')
            invoice_ref=':'+pending['client_id']
            rows.append([('Открыть счёт',prefix+':invoice'+invoice_ref,'primary'),
                         ('Проверить оплату',prefix+':check'+invoice_ref,None)])
        elif proxy:
            if self.proxy_payment_available(uid) and self.payment_client():
                stats=self.db.proxy_overview(uid)
                info=[('Доступно',format_proxy_bytes(stats['credit']))]
                if stats['debt']:
                    info.append(('К погашению',format_proxy_bytes(stats['debt'])))
                rich,plain=screen('Обычные прокси',info,subtitle='Выбери объём трафика.',
                    caption='До оплаты покажем, какой пакет доступен сразу, а какой придётся подождать.')
                rows=[[(f'{gb} ГБ · {price} USDT',f'{prefix}:offer:{gb}:{price}',None)] for gb,price in self.proxy_pack_prices().items()]
            else:
                rich,plain=screen('Трафик кабинета',subtitle='Покупка пакетов сейчас недоступна.')
        elif product==FLASH_STORE_PRODUCT:
            if self.flash_shop_available(uid) and self.payment_client():
                rich,plain=screen(FLASH_STORE_TITLE, subtitle='Выбери объём. Перед оплатой увидишь цену и способ подключения.',
                                  caption=('После оплаты подключим пакет в разделе «Личные прокси». '
                                           'Рабочие прокси привяжутся к аккаунтам без прокси.'
                                           if self.flash_config()['supplier_product'] == FLASH_LITE_PRODUCT
                                           else 'После оплаты список подключений появится в разделе «Мои покупки».'))
                rows=[[(f'{gb} ГБ · {price} USDT',f'{prefix}:offer:{gb}','primary')] for gb,price in self.flash_prices().items()]
            else:
                rich,plain=screen(FLASH_STORE_TITLE,subtitle=self.flash_checkout_problem(uid) or 'Новые покупки сейчас недоступны.')
        elif enabled and prices and self.payment_client():
            rich,plain=screen('Оплата доступа',subtitle='Выбери срок подписки. Оплата в USDT.')
            rows=[[(f'{plan_term(days)} · {amount} USDT',f'pay:new:{days}',None)] for days,amount in prices.items()]
        else:
            rich,plain=screen('Оплата доступа',subtitle='Чтобы получить или продлить доступ, обратись к владельцу.')
        if product==FLASH_STORE_PRODUCT:
            rows.append([('Мои покупки','flash:mine:0',None)])
        proxy_home='ws:proxy-home' if hasattr(self,'flash_shop_workspace') else 'proxies'
        back={'proxy':('↶ Мой трафик','traffic',None), FLASH_STORE_PRODUCT:('↶ Прокси',proxy_home,None),
              'subscription':('↶ Подписка','access',None)}[product]
        await self.tg.rich(uid,rich,plain,keyboard(*rows,[back]))

    def flash_offer_fingerprint(self, gb, price, target=''):
        product=self.flash_config()['supplier_product']
        return blake2s(f'{gb}\n{price}\n{product}\n{target}'.encode(),digest_size=8).hexdigest()

    async def flash_offer_screen(self, uid, gb, *, changed=False):
        prefix=INVOICE_PREFIXES[FLASH_STORE_PRODUCT]
        if (self.pending_invoice(uid,FLASH_STORE_PRODUCT) or not self.flash_shop_available(uid)
                or not self.payment_client() or not (price:=self.flash_prices().get(gb))):
            return await self.payment_screen(uid,FLASH_STORE_PRODUCT)
        lite=self.flash_config()['supplier_product']==FLASH_LITE_PRODUCT
        target=getattr(self,'flash_personal_target',lambda _uid:None)(uid) if lite else ''
        cabinet=getattr(self,'flash_target_name',lambda _target:'Личный')(target) if lite else 'Выбирается при импорте'
        rich,plain=screen('◈ Подтверждение покупки',[
            ('Тип',FLASH_STORE_TITLE),('Объём',f'{gb} ГБ'),
            ('Кабинет',cabinet),
            ('Подключение','Администратор оформит пакет, бот подключит его к личному кабинету' if lite else 'Администратор подготовит TXT в «Моих покупках»'),
            ('К оплате',price+' USDT')],
            subtitle='Условия изменились. Проверь обновлённый пакет.' if changed else '',
            caption=('После подтверждения платежа бот подготовит пакет. Прокси, уже привязанные к аккаунтам, сохранятся.'
                     if lite else 'Когда список будет готов, бот пришлёт уведомление.'))
        confirm=f'{prefix}:buy:{gb}:{self.flash_offer_fingerprint(gb,price,target or "")}'
        await self.tg.rich(uid,rich,plain,keyboard(
            [('Создать счёт',confirm,'success')],[('Изменить объём',prefix,None),('Мои покупки','flash:mine:0',None)]))

    async def proxy_offer_screen(self,uid,gb,previous=''):
        prefix=INVOICE_PREFIXES['proxy']
        price=self.proxy_pack_prices().get(gb)
        if not price or self.pending_invoice(uid,'proxy') or not self.proxy_payment_available(uid) or not self.payment_client():
            return await self.payment_screen(uid,'proxy')
        changed=bool(previous and previous!=price)
        values=[('Пакет',f'{gb} ГБ')]
        if changed:
            values.extend([('Было',previous+' USDT'),('Сейчас',price+' USDT')])
        else:
            values.append(('К оплате',price+' USDT'))
        capacity, reserved = await self.shared_proxy_stock(verified=True)
        if capacity is None:
            return await self.say(uid,'Не удалось проверить доступность обычных прокси. Попробуй позже.',
                                  keyboard([('↶ Мои прокси','proxies',None)]))
        waiting, _ = self.proxy_waiting_totals()
        earlier=self.db.conn.execute("""SELECT COALESCE(SUM(p.proxy_bytes),0) FROM payment_invoices p
            JOIN proxy_fulfillments f USING(client_id) WHERE p.user_id=? AND f.state='waiting'""",(uid,)).fetchone()[0]
        debt=max(0,self.db.proxy_debt(uid)-earlier)
        needed = max(0, gb*GB-debt)
        if debt:
            values.extend([('На перерасход',format_proxy_bytes(min(debt,gb*GB))),
                           ('К зачислению',format_proxy_bytes(needed))])
        under_order = max(0,capacity-reserved)<waiting+needed
        values.append(('Выдача','После пополнения общего запаса' if under_order else 'После проверки оплаты'))
        rich,plain=screen('Обычные прокси',values,subtitle='Стоимость изменилась' if changed else
            ('Пакет под заказ' if under_order else 'Подтверждение покупки'),
            caption='Покупка полностью пойдёт на погашение перерасхода.' if not needed else
                    'Пока пакет не зачислен, можно запросить возврат.' if under_order else
                    'Проверим запас ещё раз после оплаты. Если его не хватит, пакет встанет в очередь.')
        label=f'Продолжить за {price} USDT' if changed else 'Создать счёт'
        await self.tg.rich(uid,rich,plain,keyboard([(label,f'{prefix}:buy:{gb}:{price}','primary' if changed else 'success')],
            [('Выбрать меньший пакет' if under_order and any(size<gb for size in self.proxy_pack_prices()) else 'Назад',prefix,None)]))

    def reserve_invoice(self,uid,quantity,client,product='subscription',*,offer_fingerprint='',proxy_price='',verified_flash_target=''):
        if product==FLASH_STORE_PRODUCT and getattr(self,'flash_store_hidden',False):
            return None
        with self.db._write_transaction():
            if row:=self.pending_invoice(uid,product):
                return row
            application_id=self.payment_config()['application_id']
            if not self.member_payable(uid) or not application_id:
                return None
            offer = (self.flash_config()['supplier_product'] or FLASH_MANUAL_OFFER) if product==FLASH_STORE_PRODUCT else ''
            target=''
            if offer==FLASH_LITE_PRODUCT:
                target=getattr(self,'flash_personal_target',lambda _uid:None)(uid)
                if not target or target!=verified_flash_target:
                    return None
            if product in ('proxy', FLASH_STORE_PRODUCT):
                prices = self.proxy_pack_prices() if product=='proxy' else self.flash_prices()
                price = prices.get(quantity)
                available = self.proxy_payment_available if product=='proxy' else self.flash_shop_available
                if not price or not available(uid):
                    return None
                if proxy_price and price!=proxy_price:
                    return None
                if offer_fingerprint and offer_fingerprint!=self.flash_offer_fingerprint(quantity,price,target):
                    return None
                days,proxy_bytes=0,quantity*GB
            else:
                enabled,prices=self.payment_settings()
                if not enabled or quantity not in prices:
                    return None
                price,days,proxy_bytes=prices[quantity],quantity,0
            client_id='px_'+token_hex(16)
            self.db.conn.execute('''INSERT INTO payment_invoices
                (client_id,user_id,days,amount,testnet,application_id,state,created_at,product,proxy_bytes,flash_offer_product,flash_target)
                VALUES (?,?,?,?,?,?,'open',?,?,?,?,?)''',
                (client_id,uid,days,price,int(client.testnet),application_id,now(),product,proxy_bytes,offer,target))
            return self.pending_invoice(uid,product)

    def confirm_receipt(self,row,received):
        with self.db._write_transaction():
            saved=self.db.conn.execute("""UPDATE payment_invoices SET state='paid',paid_at=?,received=?
                WHERE client_id=? AND (state='open' OR (state='expired' AND expiration_verified=0))""",
                (now(),amount_text(received),row['client_id'])).rowcount
            if not saved or row['testnet']:return
            uid=row['user_id']
            if row['product']=='proxy':
                self.db.conn.execute('INSERT INTO proxy_fulfillments(client_id) VALUES (?)',(row['client_id'],))
                return
            if row['product']==FLASH_STORE_PRODUCT:
                self.db.conn.execute('INSERT INTO flash_orders(client_id) VALUES (?)',(row['client_id'],))
                targets = getattr(self, 'flash_personal_targets', None)
                if row['flash_offer_product']==FLASH_LITE_PRODUCT and targets and row['flash_target'] not in targets(uid):
                    self.flash_wait_for_target(row['client_id'])
                return
            self.db.register(uid)
            previous=int(self.db.user(uid)['expires_at'])
            expiry=max(previous,now())+row['days']*86400
            self.db.conn.execute('UPDATE users SET expires_at=? WHERE user_id=?',(expiry,uid))
            self.db.record_subscription(uid,self.cfg.owner_id,'xrocket',row['days'],previous,expiry)
            self.db.conn.execute('INSERT INTO subscription_payment_alerts(client_id) VALUES (?)',(row['client_id'],))

    async def read_payment(self,client,row,*,allow_create=False):
        client_id=row['client_id']
        lock=self.invoice_locks.get(client_id)
        if lock is None:
            lock=asyncio.Lock()
            self.invoice_locks[client_id]=lock
        async with lock:
            current=self.db.conn.execute('SELECT * FROM payment_invoices WHERE client_id=?',(client_id,)).fetchone()
            if not current:
                raise PaymentError()
            return await self._read_payment(client,current,allow_create=allow_create)

    async def _read_payment(self,client,row,*,allow_create):
        if bool(row['testnet'])!=client.testnet or row['application_id']!=self.payment_config()['application_id']:
            raise PaymentError()
        if row['state'] in ('paid','cancelled') or (row['state']=='expired' and row['expiration_verified']):
            return row['state'],None
        client_id=row['client_id']
        try:
            invoice=await client.invoice(client_id)
        except PaymentError as exc:
            if exc.status!=404:
                raise
            try:
                if await self.verify_rocket_app(client)!=row['application_id']:
                    raise PaymentError()
            except ValueError as mismatch:
                raise PaymentError() from mismatch
            issue_deadline=row['created_at']+INVOICE_TTL
            checked_at=now()
            if checked_at>issue_deadline or row['state']=='expired':
                # Older locally expired rows may still have been issued by a request in flight.
                last_attempt=row['creation_attempt_at'] or (issue_deadline if row['state']=='expired' else 0)
                if not last_attempt or checked_at>last_attempt+INVOICE_TTL+INVOICE_CREATION_GRACE:
                    self.db.conn.execute("""UPDATE payment_invoices SET state='expired',expiration_verified=1
                        WHERE client_id=? AND state IN ('open','expired')""",(client_id,))
                    return 'expired',None
                return row['state'],None
            if row['product']=='proxy':
                enabled=self.proxy_payment_available(row['user_id'])
            elif row['product']==FLASH_STORE_PRODUCT:
                enabled=self.flash_sales_active(row['user_id'])
            else:
                enabled=self.payment_config()['enabled']
            if not allow_create or not enabled or not self.member_payable(row['user_id']):
                return 'open',None
            try:
                if row['product']=='proxy':
                    await verify_shared_proxy_inventory(self.api)
                elif row['product']==FLASH_STORE_PRODUCT and row['flash_offer_product']==FLASH_LITE_PRODUCT:
                    await self.verify_flash_checkout(row['user_id'], row['flash_target'])
            except (ApiError, ValueError):
                raise PaymentError() from None
            self.db.conn.execute('UPDATE payment_invoices SET creation_attempt_at=? WHERE client_id=?',
                                 (checked_at,client_id))
            try:
                invoice=await client.create(row)
            except PaymentError:
                invoice=await client.invoice(client_id)
        try:
            if (invoice.get('clientInvoiceId')!=row['client_id'] or invoice.get('priceCurrency')!='USDT'
                    or money(invoice.get('priceAmount'))!=money(row['amount'])):
                raise PaymentError()
            state=invoice.get('status')
            if state=='paid':
                self.confirm_receipt(row,await client.receipt(client_id,money(row['amount'])))
                if row['product']=='proxy' and not row['testnet']:
                    await self.reconcile_proxy_purchases()
            elif state in ('expired','cancelled'):
                self.db.conn.execute("""UPDATE payment_invoices SET state=?,expiration_verified=1
                    WHERE client_id=? AND state IN ('open','expired')""",(state,client_id))
            return state,invoice
        except ValueError as exc:
            raise PaymentError() from exc

    async def run_payment_checks(self):
        while True:
            await asyncio.sleep(20)
            await self.reconcile_proxy_purchases()
            client=self.payment_client()
            if client:
                rows=self.db.conn.execute("""SELECT * FROM payment_invoices
                    WHERE testnet=? AND application_id=? AND checked_at<?
                    AND (state='open' OR (state='expired' AND expiration_verified=0))
                    ORDER BY checked_at,created_at LIMIT 20""",
                    (int(client.testnet),self.payment_config()['application_id'],now()-30)).fetchall()
                for row in rows:
                    self.db.conn.execute('UPDATE payment_invoices SET checked_at=? WHERE client_id=?',(now(),row['client_id']))
                    try:
                        await self.read_payment(client,row)
                    except PaymentError as exc:
                        if exc.status==429:
                            break
                        continue
            await self.notify_proxy_sales()
            await self.notify_subscription_payments()
            await self.notify_flash_sales()

    def proxy_waiting_totals(self):
        rows = self.db.conn.execute("""SELECT p.user_id,p.proxy_bytes FROM proxy_fulfillments f
            JOIN payment_invoices p USING(client_id) WHERE f.state='waiting' ORDER BY p.paid_at,p.rowid""")
        debts = {}
        total = count = 0
        for uid, amount in rows:
            if uid not in debts:
                debts[uid] = self.db.proxy_debt(uid)
            repaid = min(amount,debts[uid])
            debts[uid] -= repaid
            total += amount-repaid
            count += 1
        return total,count

    async def reconcile_proxy_purchases(self):
        if not self.db.conn.execute("SELECT 1 FROM proxy_fulfillments WHERE state='waiting' LIMIT 1").fetchone():
            return
        async with self.proxy_fulfillment_lock:
            if self.db.personal_proxy_config()['member_id'] is not None:
                return
            try:
                await verify_shared_proxy_inventory(self.api)
                requested_at=now()
                raw = shared_proxy_remaining(await self.api.call('GET','/v1/proxies/balance',retries=0))
            except (ApiError,ValueError):
                return
            distinct = getattr(self,'cabinet_dispatch_allowed',lambda:True)
            if not distinct():
                return
            with self.db._write_transaction():
                capacity = self.db.verified_tokora_capacity(raw,requested_at)
                free = max(0,capacity-self.db.outstanding_proxy_credit())
                waiting = self.db.conn.execute("""SELECT p.client_id,p.user_id,p.proxy_bytes
                    FROM proxy_fulfillments f JOIN payment_invoices p USING(client_id)
                    WHERE f.state='waiting' ORDER BY p.paid_at,p.rowid LIMIT 50""").fetchall()
                for client_id, uid, amount in waiting:
                    repaid = min(amount,self.db.proxy_debt(uid))
                    needed = amount-repaid
                    if needed>free:
                        break
                    if repaid:
                        self.db.conn.execute('UPDATE proxy_traffic_debts SET bytes=bytes-? WHERE user_id=?',(repaid,uid))
                    if needed:
                        self.db.grant_proxy_bytes(uid,needed)
                    self.db.conn.execute("""UPDATE proxy_fulfillments SET state='active',allocated_bytes=?,repaid_bytes=?
                        WHERE client_id=?""",(needed,repaid,client_id))
                    free -= needed

    async def subscription_payment_message(self, row, *, interactive=False):
        client_id = row['client_id']
        async with self.invoice_locks.setdefault(client_id, asyncio.Lock()):
            alert = self.db.conn.execute(
                'SELECT sent_at,retry_at,delivery_state FROM subscription_payment_alerts WHERE client_id=?',
                (client_id,),
            ).fetchone()
            if not interactive and (not alert or alert['delivery_state'] != 'pending' or alert['retry_at'] > now()):
                return
            outbox = getattr(self, 'notification_outbox', None)
            notice_key = f'subscription-payment:{client_id}'
            if not interactive and outbox is not None:
                text, markup = self.subscription_notice(row['user_id'], paid_term=plan_term(row['days']))
                outbox.enqueue(notice_key, row['user_id'], 'access', 'Подписка оплачена',
                               text=text, markup=markup, workspace=self.notification_workspace)
                self.db.conn.execute("UPDATE subscription_payment_alerts SET delivery_state='queued' WHERE client_id=?", (client_id,))
                return
            try:
                await self.subscription_ready(row['user_id'], paid_term=plan_term(row['days']))
            except TelegramError as exc:
                if interactive:
                    raise
                if exc.code in (403, 404):
                    self.db.conn.execute("UPDATE subscription_payment_alerts SET delivery_state='undeliverable' WHERE client_id=?", (client_id,))
                else:
                    self.db.conn.execute('UPDATE subscription_payment_alerts SET retry_at=? WHERE client_id=?',
                                         (now() + max(60, exc.retry_after), client_id))
                return
            self.db.conn.execute("UPDATE subscription_payment_alerts SET sent_at=?,delivery_state='sent' WHERE client_id=?",
                                 (now(), client_id))
            if outbox is not None:
                outbox.conn.execute("UPDATE hub_notifications SET status='sent' WHERE event_key=? AND status='pending'", (notice_key,))

    async def notify_subscription_payments(self):
        rows = self.db.conn.execute("""SELECT p.client_id,p.user_id,p.days FROM subscription_payment_alerts a
            JOIN payment_invoices p ON p.client_id=a.client_id
            WHERE a.delivery_state='pending' AND a.retry_at<=? ORDER BY p.paid_at,p.client_id LIMIT 20""",
            (now(),)).fetchall()
        for row in rows:
            await self.subscription_payment_message(row)

    async def shared_proxy_stock(self, *, verified=False):
        try:
            if verified:
                await verify_shared_proxy_inventory(self.api)
            requested_at=now()
            upstream=await self.api.call('GET','/v1/proxies/balance',retries=0)
            raw=shared_proxy_remaining(upstream)
            capacity=self.db.verified_tokora_capacity(raw,requested_at)
        except (ApiError,ValueError):
            capacity=None
        return capacity,self.db.outstanding_proxy_credit()

    async def notify_proxy_sales(self):
        async with self.proxy_notice_lock:
            await self.notify_proxy_fulfillments()
            await self.notify_legacy_proxy_sales()

    async def notify_proxy_fulfillments(self):
        if not self.db.conn.execute("""SELECT 1 FROM proxy_fulfillments
                WHERE member_notice<>state OR owner_notice<>state LIMIT 1""").fetchone():
            return
        capacity,reserved = await self.shared_proxy_stock(verified=True)
        rows = self.db.conn.execute("""SELECT f.*,p.user_id,p.proxy_bytes,p.amount FROM proxy_fulfillments f
            JOIN payment_invoices p USING(client_id) WHERE
            f.member_notice<>f.state OR f.owner_notice<>f.state ORDER BY p.paid_at,p.rowid LIMIT 30""").fetchall()
        waiting,count = self.proxy_waiting_totals()
        free = None if capacity is None else max(0,capacity-reserved)
        missing = None if capacity is None else max(0,reserved+waiting-capacity)
        for row in rows:
            state,cid,uid = row['state'],row['client_id'],row['user_id']
            if state!=row['member_notice']:
                title = {'waiting':'Оплата получена', 'active':'Трафик зачислен',
                         'refund_requested':'Запрос на возврат принят','refunded':'Возврат отмечен владельцем'}[state]
                body = self.proxy_purchase_text(row)
                await self.deliver_proxy_notice(row,'member_notice',uid,title,body,self.proxy_purchase_controls(row))
            if state!=row['owner_notice']:
                always = self.db.conn.execute("SELECT value FROM metadata WHERE key='proxy_notify_all'").fetchone()
                owner_needed = (state=='refund_requested' or (state=='waiting' and (missing is None or missing>0))
                                or (state=='active' and always and always[0]=='1'))
                if not owner_needed:
                    self.db.conn.execute('UPDATE proxy_fulfillments SET owner_notice=? WHERE client_id=? AND state=?',(state,cid,state))
                    continue
                title = {'waiting':'Требуется пополнение','active':'Куплены обычные прокси',
                         'refund_requested':'Запрос на возврат'}[state]
                cabinet = getattr(self,'cabinet_name','')
                location = f'Кабинет · {h(cabinet)}\n' if cabinet else ''
                body = (f'<b>{title}</b>\n{location}Трафер · {h(self._member_label(uid))}\n'
                        f'Оплачено · {format_proxy_bytes(row["proxy_bytes"])} · {h(row["amount"])} USDT')
                route = getattr(self,'proxy_stock_route','')
                actions = [[('Ожидающие покупки',route+':queue' if route else 'traffic:fulfill:0',None)]]
                if state=='refund_requested':
                    body+=f'\nСчёт · …{h(cid[-6:])}\nЗачисление остановлено. Верни оплату вручную и отметь возврат в списке.'
                else:
                    body+=f'\nСвободно · {format_proxy_bytes(free)}' if free is not None else '\nОстаток Tokora уточняется.'
                    if missing:
                        body+=f'\nТребуется докупить · {proxy_refill_amount(missing)}'
                    if count:
                        body+=f'\nОжидают подключения · {count}'
                    actions.insert(0,[('Проверить пополнение',route+':check' if route else 'traffic:stock:check','primary')])
                await self.deliver_proxy_notice(row,'owner_notice',self.cfg.owner_id,title,body,keyboard(*actions))

    async def deliver_proxy_notice(self,row,column,uid,title,body,markup):
        state,cid = row['state'],row['client_id']
        outbox = getattr(self,'notification_outbox',None)
        if outbox is not None:
            outbox.enqueue(f'proxy-fulfillment:{cid}:{column}:{state}',uid,'access',title,
                           text=soft_notice(body),markup=markup,workspace=self.notification_workspace)
        else:
            try:
                await self.tg.send(uid,soft_notice(body),markup)
            except TelegramError:
                return
        self.db.conn.execute(f'UPDATE proxy_fulfillments SET {column}=? WHERE client_id=? AND state=?',(state,cid,state))

    def proxy_purchase_text(self,row):
        state = row['state']
        if state=='active':
            amount = format_proxy_bytes(row['proxy_bytes'])
            available = format_proxy_bytes(self.db.proxy_overview(row['user_id'])['credit'])
            repaid = f'\nПогашен перерасход · {format_proxy_bytes(row["repaid_bytes"])}' if row['repaid_bytes'] else ''
            title='Трафик зачислен' if row['allocated_bytes'] else 'Покупка пошла на погашение перерасхода'
            return f'<b>{title}</b>\nКуплено · {amount}{repaid}\nДоступно · <b>{available}</b>'
        if state=='refund_requested':
            return '<b>Запрос на возврат принят.</b> Владелец получил заявку.'
        if state=='refunded':
            return '<b>Владелец подтвердил возврат.</b> Гигабайты по этому счёту больше не ожидают подключения.'
        return ('<b>Оплата получена</b>\n'
                f'Пакет под заказ · {format_proxy_bytes(row["proxy_bytes"])}\n'
                'Сообщим, когда пополним запас и прокси станут доступны.')

    def proxy_purchase_controls(self,row):
        cid,state=row['client_id'],row['state']
        workspace = getattr(self,'proxy_workspace_id','')
        if state=='active' and self.db.proxy_overview(row['user_id'])['credit']:
            route = f'ws:proxy-ready:{workspace}' if workspace else 'create'
            return keyboard([('Новый заказ',route,'primary')],[('Мои прокси','proxies',None)])
        return keyboard([('Запросить возврат',f'pay:proxy:refund:{cid}',None)] if state=='waiting' else [],
                        [('Мои прокси','proxies',None)])

    def pending_proxy_purchases(self,uid):
        return self.db.conn.execute("""SELECT f.*,p.proxy_bytes,p.user_id
            FROM proxy_fulfillments f JOIN payment_invoices p USING(client_id)
            WHERE p.user_id=? AND f.state IN ('waiting','refund_requested')
            ORDER BY p.paid_at,p.rowid""",(uid,)).fetchall()

    async def notify_legacy_proxy_sales(self):
        invoices=self.db.conn.execute('''SELECT p.client_id,p.user_id,p.proxy_bytes,p.amount
            FROM proxy_sale_alerts a JOIN payment_invoices p ON p.client_id=a.client_id
            WHERE a.delivery_state='pending' AND a.retry_at<=? ORDER BY p.paid_at,p.client_id LIMIT 10''',(now(),)).fetchall()
        if not invoices:
            return
        capacity,committed=await self.shared_proxy_stock()
        if capacity is None:
            stock='Остаток пакета сейчас недоступен. Оплаченные остатки всех покупателей · <b>'+h(format_proxy_bytes(committed))+'</b>.'
        elif capacity<committed:
            stock=(f'В пакете доступно · <b>{h(format_proxy_bytes(capacity))}</b>\n'
                   f'Оплаченные остатки всех покупателей · <b>{h(format_proxy_bytes(committed))}</b>\n'
                   f'Пополни кабинет минимум на <b>{h(proxy_refill_amount(committed-capacity))}</b> '
                   'для покрытия всех оплаченных остатков.')
        else:
            stock=f'Свободно сверх оплаченных остатков · <b>{h(format_proxy_bytes(capacity-committed))}</b>'
        route=getattr(self,'proxy_stock_route','')
        cabinet=getattr(self,'cabinet_name','')
        location=f'Кабинет для пополнения · <b>{h(cabinet)}</b>\n' if cabinet else ''
        for invoice in invoices:
            uid=invoice['user_id']
            message=(f'<b>Куплен пакет прокси</b>\n\n{h(self._member_label(uid))} · <code>{uid}</code>\n'
                     f'{h(format_proxy_bytes(invoice["proxy_bytes"]))} · <b>{h(invoice["amount"])} USDT</b>\n'
                     f'Оплаченный остаток трафера · {h(format_proxy_bytes(self.db.proxy_overview(uid)["credit"]))}\n\n'
                     f'{location}{stock}')
            markup = keyboard([('Общий запас', route or 'traffic:stock', 'primary'),
                               ('Трафик покупателя', f'{route}:{uid}' if route else f'traffic:member:{uid}', None)])
            outbox = getattr(self, 'notification_outbox', None)
            if outbox is not None:
                outbox.enqueue(f"proxy-payment:{invoice['client_id']}", self.cfg.owner_id, "access",
                               "Куплен пакет прокси", text=soft_notice(message), markup=markup,
                               workspace=self.notification_workspace)
                self.db.conn.execute("UPDATE proxy_sale_alerts SET delivery_state='queued' WHERE client_id=?",
                                     (invoice['client_id'],))
                continue
            try:
                await self.tg.send(self.cfg.owner_id, soft_notice(message), markup)
            except TelegramError:
                self.db.conn.execute('UPDATE proxy_sale_alerts SET retry_at=? WHERE client_id=?',(now()+60,invoice['client_id']))
            else:
                self.db.conn.execute("UPDATE proxy_sale_alerts SET sent_at=?,delivery_state='sent' WHERE client_id=?",(now(),invoice['client_id']))

    async def payments_callback(self, uid, action):
        product=next((product for product,prefix in INVOICE_PREFIXES.items()
                      if action==prefix or action.startswith(prefix+':')), 'subscription')
        proxy=product=='proxy'
        budget=product==FLASH_STORE_PRODUCT
        prefix=INVOICE_PREFIXES[product]
        if budget and getattr(self,'flash_store_hidden',False) and not re.fullmatch(
                r'pay:budget:(?:check|invoice):[A-Za-z0-9_-]{1,46}',action):
            return await self.proxies(uid)
        if proxy and (refund := re.fullmatch(r'pay:proxy:refund:([A-Za-z0-9_-]{1,46})',action)):
            changed=self.db.conn.execute("""UPDATE proxy_fulfillments SET state='refund_requested'
                WHERE client_id=? AND state='waiting' AND EXISTS (
                    SELECT 1 FROM payment_invoices WHERE client_id=? AND user_id=? AND state='paid' AND testnet=0)""",
                (refund[1],refund[1],uid)).rowcount
            back=keyboard([('Ожидающие покупки','pay:proxy:waiting',None),('Мои прокси','proxies',None)])
            if changed:
                return await self.say(uid,'Запрос на возврат принят. Зачисление по этому счёту остановлено.',back)
            return await self.say(uid,'Возврат доступен до зачисления пакета. Проверь статус покупки.',back)
        if proxy and (match:=re.fullmatch(r'pay:proxy:waiting(?::([0-9]{1,6}))?',action)):
            purchases=self.pending_proxy_purchases(uid)
            page=min(int(match[1] or 0),max(0,(len(purchases)-1)//8))
            visible=purchases[page*8:page*8+8]
            rich,plain=screen('Ожидающие покупки',[
                (format_proxy_bytes(row['proxy_bytes'])+' · №'+row['client_id'][-6:],
                 'Оплачено · ждём пополнения' if row['state']=='waiting' else 'Запрошен возврат') for row in visible],
                subtitle='' if purchases else 'Ожидающих покупок нет.')
            rows=[[(f'Возврат · {format_proxy_bytes(row["proxy_bytes"])} · №{row["client_id"][-6:]}',
                    f'pay:proxy:refund:{row["client_id"]}',None)] for row in visible if row['state']=='waiting']
            return await self.tg.rich(uid,rich,plain,keyboard(*rows,pagination('pay:proxy:waiting:',page,len(purchases)>(page+1)*8),
                [('Назад','proxies',None)]))
        if action==prefix:
            return await self.payment_screen(uid,product)
        if action.startswith('bill:'):
            return await self.payment_admin_action(uid,action)
        if not self.member_payable(uid):
            return await self.access(uid)
        if budget and (offer:=re.fullmatch(r'pay:budget:offer:([0-9]{1,2})',action)):
            return await self.flash_offer_screen(uid,int(offer[1]))
        proxy_offer=re.fullmatch(r'pay:proxy:(offer|buy):([0-9]{1,2}):([^:]+)',action) if proxy else None
        if proxy_offer and (not MONEY.fullmatch(proxy_offer[3]) or proxy_offer[1]=='offer'):
            return await self.proxy_offer_screen(uid,int(proxy_offer[2]),proxy_offer[3] if MONEY.fullmatch(proxy_offer[3]) else '')
        confirmed=re.fullmatch(r'pay:budget:buy:([0-9]{1,2}):([a-f0-9]{16})',action) if budget else None
        match=re.fullmatch(re.escape(prefix)+r':new:([0-9]{1,2})',action)
        if proxy and match:
            return await self.proxy_offer_screen(uid,int(match[1]))
        if budget and match:
            return await self.flash_offer_screen(uid,int(match[1]))
        tracked=re.fullmatch(re.escape(prefix)+r':(check|invoice):([A-Za-z0-9_-]{1,46})',action)
        if action not in (prefix+':check',prefix+':invoice') and not (match or confirmed or tracked or proxy_offer):
            return
        client=self.payment_client()
        verified_flash_target=''
        if proxy_offer and self.proxy_payment_available(uid) and not self.pending_invoice(uid,'proxy'):
            if self.proxy_pack_prices().get(int(proxy_offer[2]))!=proxy_offer[3]:
                return await self.proxy_offer_screen(uid,int(proxy_offer[2]),proxy_offer[3])
            try:
                await verify_shared_proxy_inventory(self.api)
            except (ApiError,ValueError):
                return await self.say(uid,'Покупка пакетов временно недоступна.',keyboard([('↶ Мой трафик','traffic',None)]))
        if (confirmed and self.flash_shop_available(uid) and not self.pending_invoice(uid,FLASH_STORE_PRODUCT)
                and self.flash_config()['supplier_product']==FLASH_LITE_PRODUCT):
            try:
                verified_flash_target=await self.verify_flash_checkout(uid)
            except (ApiError, ValueError):
                return await self.say(uid, 'Пока не удалось проверить готовность личных прокси. '
                                      'Счёт появится, когда подключение будет готово.',
                                      keyboard([('↶ '+FLASH_STORE_TITLE, prefix, None)]))
        if tracked:
            testnet=int(os.getenv('XROCKET_TESTNET','').lower()=='true')
            row=self.db.conn.execute('''SELECT * FROM payment_invoices
                WHERE client_id=? AND user_id=? AND product=? AND testnet=?''',
                (tracked[2],uid,product,testnet)).fetchone()
        elif proxy_offer:
            row=self.reserve_invoice(uid,int(proxy_offer[2]),client,'proxy',proxy_price=proxy_offer[3]) if client else None
            if not row:
                return await self.proxy_offer_screen(uid,int(proxy_offer[2]),proxy_offer[3])
        else:
            request=confirmed or match
            row=(self.reserve_invoice(uid,int(request[1]),client,product,offer_fingerprint=confirmed[2] if confirmed else '',
                                      verified_flash_target=verified_flash_target)
                 if request and client else self.pending_invoice(uid,product))
        if not row:
            if confirmed:
                return await self.flash_offer_screen(uid,int(confirmed[1]),changed=True)
            if action==prefix+':check':
                if budget:
                    return await self.flash_orders_screen(uid,0)
                return await (self.proxy_traffic_member(uid,uid) if proxy else self.access(uid))
            return await self.payment_screen(uid,product)
        try:
            checking=tracked[1]=='check' if tracked else action==prefix+':check'
            state,invoice=row['state'],None
            if state not in ('paid','cancelled') and (state!='expired' or not row['expiration_verified']):
                if not client:
                    raise PaymentError()
                state,invoice=await self.read_payment(client,row,allow_create=not checking)
            if state=='paid':
                if row['testnet']:
                    return await self.say(uid,'Тестовый платёж подтверждён.',keyboard([('↶ Назад',prefix,None)]))
                if proxy:
                    await self.reconcile_proxy_purchases()
                    fulfillment = self.db.conn.execute("""SELECT f.*,p.proxy_bytes,p.user_id FROM proxy_fulfillments f
                        JOIN payment_invoices p USING(client_id) WHERE f.client_id=?""",(row['client_id'],)).fetchone()
                    if fulfillment:
                        await self.say(uid,self.proxy_purchase_text(fulfillment),self.proxy_purchase_controls(fulfillment))
                        self.db.conn.execute("""UPDATE proxy_fulfillments SET member_notice=state
                            WHERE client_id=? AND state=?""",(row['client_id'],fulfillment['state']))
                        return
                    return await self.proxy_traffic_member(uid,uid,credited=row['proxy_bytes'])
                if budget:
                    return await self.flash_order_screen(uid,row['client_id'])
                return await self.subscription_payment_message(row,interactive=True)
            if state in ('expired','cancelled'):
                return await self.say(uid,'Срок счёта закончился. Можно создать новый в разделе оплаты.',
                                      keyboard([('↶ Оплата',prefix,None)]))
            invoice_ref=':'+row['client_id']
            markup=keyboard([('Проверить оплату',prefix+':check'+invoice_ref,None)],
                            [('↶ Оплата',prefix,None),('Мои покупки','flash:mine:0',None)] if budget
                            else [('↶ Оплата',prefix,None)])
            if invoice and state=='active':
                markup['inline_keyboard'].insert(0,[{'text':'Оплатить в USDT','url':invoice_link(invoice,testnet=client.testnet),'style':'success'}])
                caption={
                    'proxy':'После оплаты проверим запас. Если трафика не хватит, сообщим, когда пакет будет зачислен.',
                    FLASH_STORE_PRODUCT:'После оплаты начнём подготовку прокси и сообщим, когда они будут готовы.',
                    'subscription':'Доступ продлится после подтверждения оплаты.',
                }[product]
            else:
                caption='Обнови счёт через несколько секунд, чтобы проверить статус.'
            rich,plain=screen('Счёт Proxima',[('К оплате',row['amount']+' USDT'),invoice_item(row)],caption=caption)
            await self.tg.rich(uid,rich,plain,markup)
        except PaymentError:
            await self.say(uid,'Сейчас не удалось сверить счёт. Попробуй ещё раз через минуту.',
                           keyboard([('↶ Оплата',prefix,None)]))

    async def payment_admin_action(self,uid,action):
        if not self.owner(uid):return
        if match:=re.fullmatch(r'bill:invoices:(open|paid|closed|test):([0-9]{1,6})',action):
            return await self.payment_invoices(uid,match[1],int(match[2]))
        if action=='bill:key':
            prompt=getattr(self,'request_rocket_key',None)
            if prompt:
                return await prompt(uid)
            return await self.say(uid,'Открой в приложении xRocket Pay раздел API Token. Отправь /rocketkey и токен через пробел.',
                                  keyboard([('↶ Оплата','bill:menu',None)]))
        if action in ('bill:toggle:0','bill:toggle:1'):
            enabled=action.endswith(':1')
            if enabled:
                client=self.payment_client()
                if not (client and self.payment_settings()[1]):
                    return await self.say(uid,'Сначала задай API-токен и цену хотя бы одного срока.',
                                          keyboard([('↶ Оплата','bill:menu',None)]))
                try:
                    application_id=await self.verify_rocket_app(client)
                except PaymentError:
                    return await self.say(uid,'Не удалось проверить подключение к xRocket.',
                                          keyboard([('↶ Оплата','bill:menu',None)]))
                except ValueError as exc:
                    return await self.say(uid,h(exc),keyboard([('↶ Оплата','bill:menu',None)]))
                self.db.conn.execute('UPDATE payment_config SET enabled=1,application_id=? WHERE id=1',(application_id,))
            else:
                self.db.conn.execute('UPDATE payment_config SET enabled=0 WHERE id=1')
        if (match:=re.fullmatch(r'bill:price:([0-9]{1,2})',action)) and int(match[1]) in PLAN_TERMS:
            days=int(match[1])
            self.db.save_draft(uid,'payment_price',str(days),{})
            return await self.say(uid,f'<b>{plan_term(days)}</b>\n\nВведи цену в USDT. Ноль убирает срок из списка.',
                                  keyboard([('↶ Оплата','bill:menu',None)]))
        await self.payment_admin(uid)

    async def payment_price_input(self,uid,draft,text):
        if not self.owner(uid):return
        days=int(draft['step'])
        if days not in PLAN_TERMS:
            self.db.clear_draft(uid)
            return await self.payment_admin(uid)
        try:
            value=money(text.strip().replace(',','.'))
            if value>100_000:raise ValueError('Максимальная цена 100 000 USDT.')
        except ValueError as exc:
            return await self.say(uid,h(exc))
        if value:
            self.db.conn.execute('INSERT OR REPLACE INTO payment_prices VALUES (?,?)',(days,amount_text(value)))
        else:
            self.db.conn.execute('DELETE FROM payment_prices WHERE days=?',(days,))
        self.db.clear_draft(uid)
        await self.payment_admin(uid)
