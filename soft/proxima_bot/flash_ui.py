"""Owner-only Flash reporting and fulfillment for the independent proxy shop."""
import asyncio
from collections import Counter
from hashlib import sha256
import re
from secrets import token_hex

from cryptography.fernet import InvalidToken

from .api import ApiError, TelegramError
from .db import now
from .flash import (FLASH_LITE_PRODUCT, FLASH_MANUAL_OFFER, FLASH_PLAN_ID, FLASH_PRODUCT, FLASH_STORE_PRODUCT, FLASH_STORE_TITLE, FLASH_TOKEN,
                    FlashClient, FlashError)
from .payments import PROXY_PACKS, PaymentError, amount_text, money
from .personal_proxies import FILE_LIMIT, INPUT_TTL, parse_personal_proxies
from .brand import soft_notice
from .presentation import h, keyboard, number, pagination, rich_table
from .proxy_console import proxy_inventory
from .proxy_traffic import GB, format_proxy_bytes
from .proxy_traffic_ui import metered_amount
from .rich_ui import screen


FLASH_DELIVERY = 'flash_delivery'
FLASH_DELIVERY_PROMPT = 'Отправь список прокси для этой покупки'
INVOICE_ID = re.compile(r'px_[0-9a-f]{32}')
PAGE_SIZE = 6
USAGE_PAGE_SIZE = 3
PURCHASE_DECLINED = {'INSUFFICIENT_BALANCE', 'INVALID_REQUEST', 'PURCHASE_NOT_SUPPORTED',
                     'PRICE_MISMATCH', 'PAYMENT_REFUSED', 'UNAUTHORIZED', 'FORBIDDEN'}
LITE_STAGE = {'preparing':'Подключаем', 'setup':'Ждёт подключения личных прокси',
              'checking':'Проверяем и подключаем', 'connected':'Готов к подключению', 'review':'Требуется внимание'}
LITE_DELIVERY_HINT = {
    'pool':'Владелец должен подключить личный пул. Оплата уже учтена.',
    'target_unassigned':'Оплата учтена. Владелец должен подтвердить кабинет для этой покупки.',
    'target_unavailable':'Оплата учтена. Подключение ждёт восстановления доступа к кабинету из счёта.',
    'supplier':'Проверяем доступность пакета.',
    'quota':'У тарифа пока нет доступного трафика.',
    'busy':'Проверка и привязка продолжатся, когда кабинет освободится.',
    'check':'Бот проверяет прокси и привязывает рабочие к свободным аккаунтам.',
    'review':'Владелец проверяет выдачу. Повторная оплата не требуется.',
}
FLASH_ORDERS = 'flash_orders f JOIN payment_invoices p USING(client_id) LEFT JOIN flash_lite_delivery d USING(client_id)'
WAITING_DELIVERY = "(d.stage!='connected' OR (d.stage IS NULL AND f.fulfilled_at IS NULL))"
FLASH_ERROR_TEXT = {
    'UNAUTHORIZED': 'Flash отклонил ключ. Проверь, что он активен.',
    'FORBIDDEN': 'У ключа Flash нет нужного разрешения.',
    'INSUFFICIENT_BALANCE': 'На балансе Flash недостаточно USD.',
    'INVALID_REQUEST': 'Flash не принял выбранный тариф или объём.',
    'PURCHASE_NOT_SUPPORTED': 'Этот тариф можно купить в кабинете Flash.',
    'PRICE_MISMATCH': 'Цена Flash изменилась. Запроси свежий расчёт.',
    'PAYMENT_REFUSED': 'Flash отклонил списание.',
    'PLAN_NOT_READY': 'Прокси нового тарифа ещё готовятся. Попробуй позже.',
    'RATE_LIMITED': 'Flash временно ограничил запросы. Попробуй через минуту.',
    'REQUEST_IN_PROGRESS': 'Flash ещё обрабатывает этот выкуп. Результат можно уточнить из той же заявки.',
}


def flash_error(error):
    return FLASH_ERROR_TEXT.get(error.code, 'Flash не вернул подтверждённый результат. Попробуй позже.')


class FlashMixin:
    def init_flash(self):
        self.db.conn.executescript('''
            CREATE TABLE IF NOT EXISTS flash_config (
                id INTEGER PRIMARY KEY CHECK(id=1), api_key BLOB, permissions TEXT NOT NULL DEFAULT '',
                shop_enabled INTEGER NOT NULL DEFAULT 0, supplier_product TEXT NOT NULL DEFAULT ''
            );
            INSERT OR IGNORE INTO flash_config(id) VALUES (1);
            CREATE TABLE IF NOT EXISTS flash_prices (gb INTEGER PRIMARY KEY, amount TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS flash_orders (
                client_id TEXT PRIMARY KEY REFERENCES payment_invoices(client_id),
                purchase_id TEXT, purchase_product TEXT, purchase_key_hash TEXT, plan_id TEXT UNIQUE, charged_usd TEXT,
                proxy_data BLOB, fulfilled_at INTEGER,
                owner_notified INTEGER NOT NULL DEFAULT 0, buyer_notified INTEGER NOT NULL DEFAULT 0,
                ready_notified INTEGER NOT NULL DEFAULT 0, retry_at INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS flash_lite_delivery (
                client_id TEXT PRIMARY KEY REFERENCES flash_orders(client_id),
                stage TEXT NOT NULL DEFAULT 'preparing', target TEXT, retry_at INTEGER NOT NULL DEFAULT 0
            );
        ''')
        with self.db._write_transaction():
            columns = {row['name'] for row in self.db.conn.execute('PRAGMA table_info(flash_orders)')}
            if 'purchase_review' not in columns:
                self.db.conn.execute('ALTER TABLE flash_orders ADD COLUMN purchase_review INTEGER NOT NULL DEFAULT 0')
            if 'purchase_quote_usd' not in columns:
                self.db.conn.execute('ALTER TABLE flash_orders ADD COLUMN purchase_quote_usd TEXT')
            for name in ('target_waiting', 'target_owner_notified', 'target_buyer_notified'):
                if name not in columns:
                    self.db.conn.execute(f'ALTER TABLE flash_orders ADD COLUMN {name} INTEGER NOT NULL DEFAULT 0')
            delivery_columns = {row['name'] for row in self.db.conn.execute('PRAGMA table_info(flash_lite_delivery)')}
            if 'reason' not in delivery_columns:
                self.db.conn.execute("ALTER TABLE flash_lite_delivery ADD COLUMN reason TEXT NOT NULL DEFAULT ''")

    def flash_config(self):
        return self.db.conn.execute('SELECT * FROM flash_config WHERE id=1').fetchone()

    def flash_client(self):
        key = self.flash_config()['api_key']
        cipher = getattr(self, 'payment_cipher', None)
        session = getattr(self, 'payment_session', None)
        if key and cipher and session:
            try:
                return FlashClient(session, cipher().decrypt(key).decode('ascii'))
            except (InvalidToken, OSError, ValueError):
                return None
        return None

    async def set_flash_key(self, uid, token):
        if not self.owner(uid):
            return False
        if not FLASH_TOKEN.fullmatch(token):
            await self.say(uid, 'Нужен ключ Flash API, который начинается с <code>fpk_live_</code>.')
            return False
        session, cipher = getattr(self, 'payment_session', None), getattr(self, 'payment_cipher', None)
        if not session or not cipher:
            await self.say(uid, 'Хранилище ключей сейчас недоступно.')
            return False
        try:
            permissions = await FlashClient(session, token).permissions()
            encrypted = cipher().encrypt(token.encode('ascii'))
        except FlashError as exc:
            await self.say(uid, h(flash_error(exc)))
            return False
        except (OSError, ValueError):
            await self.say(uid, 'Хранилище ключей сейчас недоступно.')
            return False
        self.db.conn.execute('UPDATE flash_config SET api_key=?,permissions=? WHERE id=1',
                             (encrypted, ','.join(sorted(permissions & {'usage', 'purchase', 'proxies','extend'}))))
        await self.flash_dashboard(uid, note='Ключ проверен и сохранён.')
        return True

    def flash_prices(self):
        return dict(self.db.conn.execute('SELECT gb,amount FROM flash_prices ORDER BY gb'))

    def flash_sales_active(self, uid):
        if getattr(self,'flash_store_hidden',False):
            return False
        return (self.flash_config()['shop_enabled'] and self.flash_prices() and self.member_payable(uid)
                and self.db.is_active(uid, self.cfg.owner_id))

    def flash_checkout_problem(self, uid):
        cfg = self.flash_config()
        if self.flash_sales_active(uid) and cfg['supplier_product'] == FLASH_LITE_PRODUCT:
            if (target := getattr(self, 'flash_personal_target', None)) and not target(uid):
                return 'Подключи личные прокси через владельца. Здесь появятся пакеты, когда подключение будет готово.'
            if not self.flash_client() or 'proxies' not in cfg['permissions'].split(','):
                return 'Подготовка пакетов временно недоступна. Попробуй позже.'
        return ''

    def flash_shop_available(self, uid):
        return self.flash_sales_active(uid) and not self.flash_checkout_problem(uid)

    async def verify_flash_checkout(self, uid, expected_target=None):
        if not self.flash_client() or 'proxies' not in self.flash_config()['permissions'].split(','):
            raise ValueError('Package delivery is unavailable.')
        if verify := getattr(self, 'flash_verify_target', None):
            if expected_target == '':
                raise ValueError('Purchase has no confirmed target.')
            if expected_target is not None:
                target = await verify(uid, expected_target)
                if target != expected_target:
                    raise ValueError('Purchase target changed.')
                return target
            return await verify(uid)
        raise ValueError('Personal proxy workspace unavailable.')

    def flash_wait_for_target(self, client_id):
        self.db.conn.execute('''UPDATE flash_orders SET target_waiting=1,
            target_owner_notified=0,target_buyer_notified=0 WHERE client_id=? AND target_waiting=0''', (client_id,))

    async def flash_purchase_target_ready(self, order, product):
        if product != FLASH_LITE_PRODUCT:
            return True
        try:
            await self.verify_flash_checkout(order['user_id'], order['flash_target'])
        except (ApiError, ValueError):
            self.flash_wait_for_target(order['client_id'])
            return False
        self.db.conn.execute('UPDATE flash_orders SET target_waiting=0 WHERE client_id=?', (order['client_id'],))
        return True

    def flash_shop_visible(self, uid):
        if getattr(self,'flash_store_hidden',False):
            return False
        if self.owner(uid) or not self.member_payable(uid):
            return False
        return bool(self.flash_sales_active(uid) and self.payment_client() or self.pending_invoice(uid, FLASH_STORE_PRODUCT)
                or self.db.conn.execute('''SELECT 1 FROM payment_invoices p JOIN flash_orders f USING(client_id)
                                           WHERE p.user_id=? LIMIT 1''', (uid,)).fetchone())

    def flash_shop_controls(self, uid):
        seller=self
        checkout,purchases='pay:budget','flash:mine:0'
        if not self.flash_shop_visible(uid):
            other=getattr(self,'flash_shop_workspace',lambda _uid:None)(uid)
            if not other:
                return []
            workspace,seller=other
            checkout,purchases='ws:budget:'+workspace,'ws:proxy-purchases:'+workspace
        actions=[]
        if seller.pending_invoice(uid,FLASH_STORE_PRODUCT):
            actions.append(('Открыть счёт за прокси',checkout,'primary'))
        elif seller.flash_sales_active(uid) and seller.payment_client():
            if seller.flash_checkout_problem(uid):
                actions.append(('Условия покупки',checkout,None))
            else:
                actions.append((FLASH_STORE_TITLE,checkout,'success'))
        return actions+[('Мои покупки',purchases,None)]

    async def flash_dashboard(self, uid, *, note=''):
        if not self.owner(uid):
            return
        cfg = self.flash_config()
        if getattr(self,'flash_store_hidden',False):
            rich,plain=screen('Flash · расход и остатки',[
                ('API','Подключён' if self.flash_client() else 'Нужен ключ')],subtitle=note)
            return await self.tg.rich(uid,rich,plain,keyboard(
                [('Расход и остатки Flash','flash:usage:0','primary')],
                [('Заменить API-ключ' if cfg['api_key'] else 'Добавить API-ключ','flash:key',None)],
                [('Назад','proxies',None)]))
        pending = self.db.conn.execute(f'SELECT count(*) FROM {FLASH_ORDERS} WHERE {WAITING_DELIVERY}').fetchone()[0]
        values = [
            ('API', 'Подключён' if self.flash_client() else 'Нужен ключ'),
            ('Права ключа', cfg['permissions'].replace(',', ', ') or '—'),
            ('Витрина', 'Включена' if cfg['shop_enabled'] else 'Выключена'),
            ('Тариф для выкупа через API', cfg['supplier_product'] or 'Не выбран'),
            ('Покупок ждут выдачи', pending),
        ]
        if cfg['supplier_product'] == FLASH_LITE_PRODUCT:
            values.append(('Выдача Residential Lite', 'Автопривязка после проверки'))
        paid, _, received = self.payment_totals(product=FLASH_STORE_PRODUCT)
        if paid:
            values.extend([('Оплачено покупок', paid), ('Поступило после комиссий', amount_text(received)+' USDT')])
        rich, plain = screen('Flash · учёт и продажи', values, subtitle=note)
        rows = [[('Расход и остатки Flash', 'flash:usage:0', 'primary'), ('Заявки покупателей', 'flash:queue:0', None)],
                [('Готовность и баланс', 'flash:readiness', None),('Операции Flash','flash:transactions:0',None)],
                [('Цены витрины', 'flash:prices', None), ('Тариф для выкупа', 'flash:product', None)],
                [('Выключить витрину' if cfg['shop_enabled'] else 'Включить витрину',
                  f'flash:toggle:{int(not cfg["shop_enabled"])}', None)],
                [('Заменить API-ключ' if cfg['api_key'] else 'Добавить API-ключ', 'flash:key', None)]]
        if cfg['api_key']:
            rows.append([('Отключить API', 'flash:disconnect', None)])
        rows.append([('↶ Прокси', 'proxies', None), ('Панель владельца', 'admin', None)])
        await self.tg.rich(uid, rich, plain, keyboard(*rows))

    async def flash_readiness(self, uid):
        if not self.owner(uid):
            return
        cfg = self.flash_config()
        prices=self.flash_prices()
        values = [('Витрина', 'Включена' if cfg['shop_enabled'] else 'Выключена'),
                  ('Приём оплаты xRocket','Подключён' if self.payment_client() and self.payment_config()['application_id'] else 'Нужно настроить'),
                  ('Пакеты на витрине', ', '.join(f'{gb} ГБ · {price} USDT' for gb,price in prices.items()) or 'Задай цены'),
                  ('Режим выдачи','В личный пул' if cfg['supplier_product']==FLASH_LITE_PRODUCT else 'Список подключений'),
                  ('Личные пулы подключены',getattr(self,'flash_personal_count',lambda:0)())]
        if client := self.flash_client():
            permissions, balance, quote = await asyncio.gather(
                client.permissions(), client.balance(), client.purchase_quote(FLASH_LITE_PRODUCT,1),
                return_exceptions=True)
            for label, scope in (('Закупка через API','purchase'),('Выдача прокси','proxies')):
                result = 'Уточняется'
                if isinstance(permissions,set):
                    result = 'Подтверждено' if scope in permissions else 'Нет в ключе'
                values.append((label,result))
            if not isinstance(balance,BaseException):
                values.append(('Баланс Flash',amount_text(balance)+' USD'))
            if not isinstance(quote,BaseException):
                values.append(('Цена 1 ГБ у Flash',amount_text(quote)+' USD'))
                if not isinstance(balance,BaseException) and balance < quote:
                    values.append(('Для выкупа 1 ГБ','Нужно пополнение'))
        else:
            values.append(('Подключение Flash','Нужен ключ'))
        rich,plain = screen('Готовность Residential Lite',values,
            caption='Для автоматической выдачи нужен отдельный личный пул. При выставлении счёта бот проверяет его изоляцию.')
        await self.tg.rich(uid,rich,plain,keyboard(
            [('↻ Обновить проверку','flash:readiness','primary'),('Ключ Flash','flash:key',None)],
            [('Цены пакетов','flash:prices',None),('Оплата xRocket','bill:menu',None)],
            [('Режим выдачи','flash:product',None)],
            [('Мои кабинеты','ws:menu',None),('↶ Продажа и выдача','flash:admin',None)]))

    async def _flash_active_plans(self):
        client = self.flash_client()
        if not client:
            return [], 'Добавь ключ Flash API, чтобы увидеть тарифы.'
        try:
            plans = await client.usage()
        except FlashError as exc:
            return [], flash_error(exc)
        return plans, '' if plans else 'У Flash сейчас нет активных тарифов.'

    async def _flash_cabinet_proxy_count(self):
        try:
            inventory = await asyncio.wait_for(proxy_inventory(self.api), timeout=5)
        except (ApiError, TimeoutError):
            return None
        return sum(bool(row.get('address')) for row in inventory.rows.values())

    async def flash_usage_screen(self, uid, page):
        if not self.owner(uid):
            return
        (plans, note), imported = await asyncio.gather(self._flash_active_plans(), self._flash_cabinet_proxy_count())
        summary = [('Импортировано в кабинет', number(imported))] if imported is not None else []
        rich, plain = screen('Трафик прокси', summary)
        rich += '<hr><h3>Тарифы Flash</h3>'
        plain += '\n\n<b>Тарифы Flash</b>'
        if note:
            rich += f'<p>{h(note)}</p>'
            plain += '\n'+h(note)
        if plans:
            rich += '<footer>Расход за весь период тарифа</footer>'
            plain += '\nРасход за весь период тарифа'
        page = min(page, max(0, (len(plans)-1)//USAGE_PAGE_SIZE))
        name_counts = Counter(plan.name for plan in plans)
        for plan in plans[page*USAGE_PAGE_SIZE:(page+1)*USAGE_PAGE_SIZE]:
            label = f'{plan.name} · {plan.plan_id[-8:]}' if name_counts[plan.name]>1 else plan.name
            spent = format_proxy_bytes(plan.used)
            remaining = ('Без лимита' if plan.remaining is None and plan.limit is None
                         else format_proxy_bytes(plan.remaining))
            rich += f'<p><b>{h(label)}</b></p>'+rich_table(('Потрачено','Осталось'), [(spent,remaining)])
            plain += f'\n\n<b>{h(label)}</b>\nПотрачено · <b>{h(spent)}</b>\nОсталось · <b>{h(remaining)}</b>'
            if plan.queued:
                queued = f'{format_proxy_bytes(plan.queued)} ждёт активации'
                rich += f'<footer>{h(queued)}</footer>'
                plain += '\n'+h(queued)

        month = self.db.proxy_month()
        used = self.db.conn.execute('SELECT COALESCE(SUM(bytes),0) FROM proxy_monthly_usage WHERE month=?', (month,)).fetchone()[0]
        coverage = self.db.proxy_metering_counts(*self.proxy_month_dates(month))
        exact, partial, missing = coverage
        order_values = [('Потрачено за месяц', metered_amount(used, coverage))]
        if exact+partial+missing:
            order_values.append(('Заказов с замером', f'{number(exact+partial)} из {number(exact+partial+missing)}'))
        if partial:
            order_values.append(('С частичным замером', number(partial)))
        caption = 'Учтены заказы из этого кабинета.'
        rich += f'<hr><h3>Расход на заказы · {h(month)}</h3>'
        plain += f'\n\n<b>Расход на заказы · {h(month)}</b>'
        for label, value in order_values:
            line = f'{h(label)} · <b>{h(value)}</b>'
            rich += f'<p>{line}</p>'
            plain += '\n'+line
        rich += f'<footer>{h(caption)}</footer>'
        plain += '\n'+h(caption)
        rows = pagination('flash:usage:', page, (page+1)*USAGE_PAGE_SIZE<len(plans))
        await self.tg.rich(uid, rich, plain, keyboard(rows, [('Обновить данные', f'flash:usage:{page}', 'primary')],
            [('Трафик команды', 'traffic:admin:0', None), ('Настройки Flash', 'flash:admin', None)],
            [('↶ Прокси', 'proxies', None)]))

    async def flash_transactions_screen(self, uid, page):
        if not self.owner(uid):
            return
        back=[('↶ Flash','flash:admin',None),('К заявкам','flash:queue:0',None)]
        client = self.flash_client()
        if not client:
            return await self.say(uid,'Подключи ключ Flash с правом просмотра операций.',
                                  keyboard([('Подключить ключ','flash:key','primary')],back))
        try:
            transactions,total=await client.transactions(limit=PAGE_SIZE,offset=page*PAGE_SIZE)
        except FlashError as exc:
            return await self.say(uid,h(flash_error(exc)),keyboard(
                [('↻ Обновить',f'flash:transactions:{page}','primary')],back))
        last=max(0,(total-1)//PAGE_SIZE)
        if page>last:
            return await self.flash_transactions_screen(uid,last)
        kinds={'PURCHASE':'Покупка','TOPUP':'Пополнение','EXTENSION':'Продление','PAYMENT':'Платёж'}
        statuses={'COMPLETED':'Подтверждено','PENDING':'В обработке','FAILED':'Ошибка',
                  'EXPIRED':'Истекло','CANCELLED':'Отменено'}
        values=[(f'{kinds.get(item.kind,"Операция")} · {self.format_date(item.created_at)}',
                 f'{amount_text(item.amount)} USD · {statuses.get(item.status,"Уточняется")} · {item.identifier}')
                for item in transactions]
        rich,plain=screen('Операции Flash',values,
            subtitle=f'Всего · {total}' if total else 'Операций пока нет.',
            caption='Сверяй дату и сумму с заявкой. Список операций сам по себе не подтверждает выдачу тарифа.')
        await self.tg.rich(uid,rich,plain,keyboard(
            pagination('flash:transactions:',page,page<last),[('↻ Обновить',f'flash:transactions:{page}','primary')],back))

    async def flash_prices_screen(self, uid):
        prices = self.flash_prices()
        rich, plain = screen(FLASH_STORE_TITLE + ' · цены',
                             subtitle='Выбери объём и задай цену продажи в USDT.')
        rows = [[(f'{gb} ГБ · {prices[gb]} USDT' if gb in prices else f'{gb} ГБ · скрыт',
                  f'flash:price:{gb}', None)] for gb in PROXY_PACKS]
        await self.tg.rich(uid, rich, plain, keyboard(*rows, [('↶ Flash', 'flash:admin', None)]))

    async def flash_product_prompt(self, uid):
        self.db.save_draft(uid,'flash_setting','product',{})
        client = self.flash_client()
        manual=[('Ручная выдача списка','flash:product:manual',None)]
        back=[('↶ Flash','flash:admin',None)]
        if not client:
            return await self.say(uid,'Подключи Flash API для выкупа тарифов из бота.',
                                  keyboard([('Подключить ключ','flash:key','primary')],manual,back))
        try:
            products = sorted(await client.data_products())
        except FlashError as exc:
            return await self.say(uid,h(flash_error(exc)),keyboard(manual,back))
        if not products:
            return await self.say(uid,'Flash не вернул тарифы с оплатой за объём.',keyboard(manual,back))
        lite=[('Residential Lite · личный пул','flash:product:lite','primary')] if FLASH_LITE_PRODUCT in products else []
        return await self.say(uid, '<b>Как выдавать новые покупки</b>\n\nДля других тарифов отправь код из списка.\n\n' +
                              '\n'.join(f'<code>{h(product)}</code>' for product in products[:40]),
                              keyboard(lite,manual,back))

    async def flash_setting_input(self, uid, draft, text):
        if not self.owner(uid):
            return
        if draft['step'] == 'link_plan':
            return await self.flash_link_plan(uid, draft, text.strip())
        text = text.strip().lower()
        if draft['step'] == 'product':
            client = self.flash_client()
            try:
                if text != '0' and (not client or not FLASH_PRODUCT.fullmatch(text) or text not in await client.data_products()):
                    return await self.say(uid, 'Выбери код тарифа из списка или отправь 0.')
            except FlashError as exc:
                return await self.say(uid, h(flash_error(exc)))
            self.db.conn.execute('UPDATE flash_config SET supplier_product=? WHERE id=1', ('' if text=='0' else text,))
            self.db.clear_draft(uid)
            return await self.flash_dashboard(uid, note='Настройка сохранена.')
        gb = int(draft['step'])
        if gb not in PROXY_PACKS:
            return
        try:
            price = money(text.replace(',', '.'))
            if price > 100_000:
                raise ValueError('Максимальная цена 100 000 USDT.')
        except ValueError as exc:
            return await self.say(uid, h(exc))
        if price:
            self.db.conn.execute('INSERT OR REPLACE INTO flash_prices VALUES (?,?)', (gb, amount_text(price)))
        else:
            self.db.conn.execute('DELETE FROM flash_prices WHERE gb=?', (gb,))
        self.db.clear_draft(uid)
        return await self.flash_prices_screen(uid)

    async def flash_sales_toggle(self, uid, enabled):
        if not enabled:
            self.db.conn.execute('UPDATE flash_config SET shop_enabled=0 WHERE id=1')
            return await self.flash_dashboard(uid)
        client = self.payment_client()
        if not client or not self.flash_prices() or not getattr(self, 'payment_cipher', None):
            return await self.flash_dashboard(uid, note='Задай токен xRocket и цену хотя бы одного пакета. Для выдачи нужно хранилище ключей.')
        try:
            app_id = await self.verify_rocket_app(client)
            self.payment_cipher()
        except PaymentError:
            return await self.flash_dashboard(uid, note='Не удалось проверить xRocket.')
        except (ValueError, OSError) as exc:
            return await self.flash_dashboard(uid, note=str(exc) if isinstance(exc, ValueError) else 'Хранилище ключей недоступно.')
        with self.db._write_transaction():
            self.db.conn.execute('UPDATE payment_config SET application_id=? WHERE id=1', (app_id,))
            self.db.conn.execute('UPDATE flash_config SET shop_enabled=1 WHERE id=1')
        await self.flash_dashboard(uid)

    def flash_order(self, client_id):
        return self.db.conn.execute('''SELECT f.*,p.user_id,p.proxy_bytes,p.amount,p.received,p.paid_at,p.flash_offer_product,p.flash_target,
            d.stage AS lite_stage,d.target AS lite_target,d.reason AS lite_reason,d.retry_at AS lite_retry_at
            FROM flash_orders f JOIN payment_invoices p USING(client_id)
            LEFT JOIN flash_lite_delivery d USING(client_id)
            WHERE f.client_id=? AND p.state='paid' AND p.testnet=0 AND p.product=?''',
                                    (client_id, FLASH_STORE_PRODUCT)).fetchone()

    def flash_can_view_order(self, uid, order):
        return bool(order and (self.owner(uid) or (order['user_id']==uid and self.member_payable(uid))))

    @staticmethod
    def flash_order_status(*, stage, fulfilled, purchase, review, owner):
        if stage:
            return LITE_STAGE.get(stage,'Уточняем статус')
        if fulfilled:
            return 'Список готов'
        if purchase and owner:
            return 'Уточняем выкуп' if review else 'Выкуп в обработке'
        if purchase and review:
            return 'Уточняем статус пакета'
        return 'Оплачено · готовится'

    @staticmethod
    def flash_balance_status(usage):
        if usage is None or usage.remaining is None:
            return 'Остаток неизвестен'
        if usage.remaining:
            return ''
        return {'expired':'Срок тарифа истёк','suspended':'Тариф приостановлен',
                'cancelled':'Тариф отменён'}.get(usage.status,'Ждёт активации трафика' if usage.queued else 'Трафик закончился')

    async def flash_orders_screen(self, uid, page, *, waiting=False):
        owner = self.owner(uid)
        if not owner and not self.member_payable(uid):
            return
        conditions = WAITING_DELIVERY if owner and waiting else (
            '1=1' if owner else 'p.user_id=?')
        params = () if owner else (uid,)
        total = self.db.conn.execute(f'SELECT count(*) FROM {FLASH_ORDERS} WHERE {conditions}', params).fetchone()[0]
        page = min(page, max(0, (total-1)//PAGE_SIZE))
        rows = self.db.conn.execute(f'''SELECT f.client_id,f.fulfilled_at,f.purchase_product,f.purchase_review,f.plan_id,
            p.user_id,p.amount,p.proxy_bytes,p.paid_at,d.stage
            FROM {FLASH_ORDERS} WHERE {conditions}
            ORDER BY p.paid_at DESC,f.client_id DESC LIMIT ? OFFSET ?''', (*params, PAGE_SIZE, page*PAGE_SIZE)).fetchall()
        values, buttons = [], []
        if not owner and (pending:=self.pending_invoice(uid,FLASH_STORE_PRODUCT)):
            values.append(('Открытый счёт',f'{format_proxy_bytes(pending["proxy_bytes"])} · {pending["amount"]} USDT'))
            buttons.append([('Открыть счёт','pay:budget:invoice:'+pending['client_id'],'primary'),
                            ('Проверить оплату','pay:budget:check:'+pending['client_id'],None)])
        service=getattr(self,'flash_lite',None)
        source=getattr(self,'flash_lite_source','')
        connected={row['plan_id'] for row in rows if row['stage']=='connected' and row['plan_id']}
        if service and connected:
            await service.warm_usage((source,plan) for plan in connected)
        for row in rows:
            subject = self._member_label(row['user_id']) if owner else self.format_date(row['paid_at'])
            status = self.flash_order_status(stage=row['stage'],fulfilled=row['fulfilled_at'],
                                             purchase=row['purchase_product'],review=row['purchase_review'],owner=owner)
            if service and row['plan_id'] in connected:
                status=self.flash_balance_status(await service.usage(source,row['plan_id'])) or status
            volume = format_proxy_bytes(row['proxy_bytes'])
            values.append((subject, f'{volume} · {row["amount"]} USDT · {status}'))
            buttons.append([(f'{volume} · {subject[:25]}' if owner else f'{volume} · {status}',
                             'flash:order:'+row['client_id'], None)])
        if owner:
            buttons.insert(0, [('Ждут выдачи', 'flash:queue:0', 'primary' if waiting else None),
                               ('Все', 'flash:orders:0', None if waiting else 'primary')])
        prefix = 'flash:queue:' if waiting else ('flash:orders:' if owner else 'flash:mine:')
        rich, plain = screen('Заявки покупателей' if owner else 'Мои покупки прокси', values,
                             subtitle=f'Оплачено · {total}' if total else 'Оплаченных покупок пока нет.')
        await self.tg.rich(uid, rich, plain, keyboard(*buttons, pagination(prefix, page, (page+1)*PAGE_SIZE<total),
            [('↶ Flash', 'flash:admin', None)] if owner else
            [('↶ Прокси', 'ws:proxy-home' if hasattr(self,'flash_shop_workspace') else 'proxies', None)]
            + ([(FLASH_STORE_TITLE, 'pay:budget', None)] if not getattr(self,'flash_store_hidden',False) else [])))

    async def flash_order_screen(self, uid, client_id, *, note=''):
        order = self.flash_order(client_id)
        if not self.flash_can_view_order(uid, order):
            return
        owner = self.owner(uid)
        ready = bool(order['fulfilled_at'])
        managed = bool(order['lite_stage'])
        status = self.flash_order_status(stage=order['lite_stage'],fulfilled=ready,
                                         purchase=order['purchase_product'],review=order['purchase_review'],owner=owner)
        values = [('Статус', status), ('Объём', format_proxy_bytes(order['proxy_bytes'])),
                  ('Оплачено', order['amount']+' USDT'), ('Дата оплаты', self.format_date(order['paid_at']))]
        target=order['flash_target'] or order['lite_target']
        if target:
            values.append(('Кабинет из покупки',getattr(self,'flash_target_name',lambda _target:'Личный кабинет')(target)))
        if order['target_waiting'] and not order['plan_id']:
            values[0] = ('Статус', 'Оплачено · ждёт доступ к кабинету')
        if managed or order['flash_offer_product']:
            delivery='В личный пул' if managed or order['flash_offer_product']==FLASH_LITE_PRODUCT else 'Файл TXT'
            values.append(('Получение',delivery))
        buttons = []
        dashboard_link = False
        if managed and (service := getattr(self, 'flash_lite', None)):
            usage = await service.usage(self.flash_lite_source, order['plan_id'])
            values.append(('Доступно сейчас', format_proxy_bytes(usage.remaining) if usage else 'Уточняется'))
            if usage and usage.used is not None:
                values.append(('Израсходовано по пакету', format_proxy_bytes(usage.used)))
            if usage and usage.queued:
                values.append(('Ждёт активации', format_proxy_bytes(usage.queued)))
            if order['lite_stage']=='connected':
                if balance_status:=self.flash_balance_status(usage):
                    values[0] = ('Статус',balance_status)
                queued = usage and usage.status=='active' and bool(usage.queued)
                if not owner and not getattr(self,'flash_store_hidden',False) and usage and usage.remaining==0 and not queued:
                    buttons.append([('Выбрать новый пакет','pay:budget','primary')])
                if order['plan_id'] and not queued:
                    buttons.append([('Проверить пополнение','flash:extendcheck:'+client_id,None)])
            if not note and order['lite_stage']!='connected':
                note = LITE_DELIVERY_HINT.get(order['lite_reason'],'')
            if traffic := getattr(self, 'flash_order_traffic', None):
                totals = traffic(order['lite_target'],order['user_id'],client_id)
                if totals and totals['orders']:
                    values.append(('Заказы на этом пакете', f'{totals["measured"]} из {totals["orders"]} с замером'))
                    if totals['measured']:
                        amount = format_proxy_bytes(totals['bytes'])
                        if totals['partial']:
                            amount = 'Не менее '+amount
                        values.append(('Расход по замерам заказов', amount))
        if managed or not ready:
            buttons.append([('↻ Обновить статус', 'flash:order:'+client_id, None)])
        if owner:
            values.insert(0, ('Покупатель', self._member_label(order['user_id'])+f' · {order["user_id"]}'))
            values.append(('Поступило после комиссии', order['received']+' USDT'))
            if order['plan_id']:
                values.append(('Тариф Flash', order['plan_id']))
                if order['charged_usd'] is not None:
                    values.append(('Списано с Flash', order['charged_usd']+' USD'))
                    quoted = order['purchase_quote_usd']
                    if quoted is not None and quoted != order['charged_usd']:
                        values.append(('Подтверждённый расчёт', quoted+' USD'))
            elif order['purchase_product']:
                values.append(('Выкуп через Flash', 'Проверить списание' if order['purchase_review'] else 'Результат ещё уточняется'))
            if managed:
                if not target and order['lite_stage']!='connected' and hasattr(self,'flash_personal_targets'):
                    buttons.append([('Назначить кабинет','flash:dest:'+client_id,'primary')])
                if order['lite_stage']!='connected' and (order['lite_retry_at'] or 0)>now():
                    values.append(('Повторная проверка после',self.format_date(order['lite_retry_at'])))
                if order['lite_stage'] == 'review':
                    note = 'Проверь импорт и доступ покупателя к личным прокси. Бот повторит сверку.'
            elif not ready:
                if not target and self.flash_supplier_product_for(order) == FLASH_LITE_PRODUCT and hasattr(self, 'flash_personal_targets'):
                    buttons.append([('Назначить кабинет', 'flash:dest:'+client_id, 'primary')])
                if order['plan_id']:
                    buttons.append([('Сгенерировать и выдать', 'flash:generate:'+client_id, 'primary')])
                elif order['purchase_review']:
                    if order['purchase_product'] == FLASH_LITE_PRODUCT and hasattr(self, 'flash_plan_available'):
                        buttons.append([('Подключить найденный тариф', 'flash:link:'+client_id, 'primary')])
                    buttons.append([('Отметить, что списания не было', 'flash:review:'+client_id, None)])
                    buttons.append([('Посмотреть операции Flash','flash:transactions:0',None)])
                    note = note or 'Сверь списание в Flash. Если тариф появился, подключи его по ID.'
                elif order['purchase_product']:
                    buttons.append([('Уточнить выкуп через API', 'flash:retry:'+client_id, 'primary')])
                    buttons.append([('Посмотреть операции Flash','flash:transactions:0',None)])
                    note = note or 'Сверь операции в Flash, прежде чем покупать вручную.'
                elif self.flash_supplier_product_for(order) and 'purchase' in self.flash_config()['permissions'].split(','):
                    buttons.append([('Рассчитать выкуп через API', 'flash:quote:'+client_id, 'primary')])
                if (not order['purchase_product'] and not order['plan_id'] and hasattr(self, 'flash_lite')
                        and order['flash_offer_product'] in ('',FLASH_LITE_PRODUCT)
                        and 'proxies' in self.flash_config()['permissions'].split(',')):
                    buttons.append([('Подключить купленный Residential Lite', 'flash:link:'+client_id, None)])
                if not order['purchase_product'] and order['flash_offer_product'] != FLASH_LITE_PRODUCT:
                    buttons.append([('Подготовить список вручную', 'flash:manual:'+client_id, None)])
                dashboard_link = not order['plan_id']
            buttons.append([('↶ Заявки', 'flash:queue:0', None)])
        else:
            if managed and order['lite_target'] and order['lite_stage'] in ('checking','connected'):
                buttons.append([('Открыть личные прокси', 'ws:proxy:'+order['lite_target'], 'primary')])
            elif ready and not managed:
                buttons.append([('Скачать TXT с прокси', 'flash:file:'+client_id, 'primary')])
            buttons.append([('↶ Мои покупки', 'flash:mine:0', None)])
        caption = '' if owner else (
            'Остаток учитывает весь расход пакета. В отчётах показан только расход заказов Proxima.'
            if managed and order['lite_stage']=='connected' else
            'Рабочие прокси подключаются к аккаунтам без прокси. Для замены уже привязанного прокси нужно твоё подтверждение.'
            if managed else 'TXT можно загрузить в разделе «Личные прокси», если у тебя включён импорт.' if ready
            else 'Оплата получена. Сообщим, как только прокси будут готовы.')
        rich, plain = screen(FLASH_STORE_TITLE, values, subtitle=note, caption=caption)
        markup = keyboard(*buttons)
        if dashboard_link:
            markup['inline_keyboard'].insert(-1, [{'text':'Открыть кабинет Flash','url':'https://www.flashproxy.com/dashboard'}])
        await self.tg.rich(uid, rich, plain, markup)

    async def flash_purchase_quote(self, uid, client_id):
        if not self.owner(uid):
            return
        order, client = self.flash_order(client_id), self.flash_client()
        product = self.flash_supplier_product_for(order) if order else None
        if not order or order['fulfilled_at'] or order['purchase_product'] or not client or not product:
            return await self.flash_order_screen(uid, client_id)
        gb = order['proxy_bytes']//GB
        try:
            cost,balance = await asyncio.gather(client.purchase_quote(product,gb),client.balance())
        except FlashError as exc:
            return await self.flash_order_screen(uid, client_id, note=flash_error(exc))
        if cost > balance:
            return await self.flash_order_screen(uid, client_id,
                note=f'Нужно {amount_text(cost)} USD. На балансе Flash {amount_text(balance)} USD.')
        nonce = self.save_owner_confirmation(uid, 'flash_purchase', client_id, product=product,
            quote=amount_text(cost), key_hash=sha256(client.token.encode()).hexdigest())
        rich, plain = screen('Выкуп тарифа Flash', [('Покупатель',self._member_label(order['user_id'])),
                              ('Тариф', product), ('Объём', f'{gb} ГБ'), ('Поступило',order['received']+' USDT'),
                              ('Цена Flash', amount_text(cost)+' USD'), ('Баланс Flash', amount_text(balance)+' USD')],
            caption=('После подтверждения Flash спишет стоимость тарифа. Бот подготовит прокси и подключит их покупателю.'
                     if product == FLASH_LITE_PRODUCT and hasattr(self, 'flash_lite')
                     else 'После подтверждения стоимость тарифа спишется с твоего баланса Flash. Затем можно подготовить список для покупателя.'))
        await self.tg.rich(uid, rich, plain, keyboard([('Подтвердить выкуп', 'flash:confirm:'+nonce, 'primary')],
            [('↶ К заявке', 'flash:order:'+client_id, None)]))

    async def flash_link_plan(self, uid, draft, plan):
        client_id = draft['data']['client_id']
        if now() - draft['updated_at'] > INPUT_TTL or not FLASH_PLAN_ID.fullmatch(plan):
            return await self.say(uid, 'Открой заявку заново и отправь ID купленного тарифа.')
        async with self.invoice_locks.setdefault(client_id, asyncio.Lock()):
            order, client = self.flash_order(client_id), self.flash_client()
            if not self.flash_can_link_plan(order) or not client:
                self.db.clear_draft(uid)
                return await self.flash_order_screen(uid, client_id)
            try:
                fresh = await client.verify_new_lite_purchase(plan, paid_at=order['paid_at'], volume=order['proxy_bytes'])
            except FlashError as exc:
                return await self.say(uid, flash_error(exc))
            if not fresh:
                return await self.say(uid, 'Нужен новый активный Residential Lite, купленный после оплаты заявки. '
                                          'В нём должно быть достаточно гигабайтов и ещё не должно быть расхода.')
            if not self.flash_plan_available(plan):
                return await self.say(uid, 'Этот тариф уже подключён к другой покупке.')
            with self.db._write_transaction():
                self.db.conn.execute('UPDATE flash_orders SET plan_id=?,purchase_product=?,purchase_review=0 WHERE client_id=?',
                                     (plan, FLASH_LITE_PRODUCT, client_id))
                self.db.conn.execute('INSERT INTO flash_lite_delivery(client_id) VALUES (?)', (client_id,))
            self.db.log(uid, 'flash_lite_plan_linked', client_id)
            self.db.clear_draft(uid)
        await self.flash_order_screen(uid, client_id, note='Тариф подключён к заявке. Бот проверит и выдаст прокси.')

    def flash_can_link_plan(self, order):
        return bool(order and not order['plan_id'] and not order['fulfilled_at']
                    and hasattr(self, 'flash_plan_available') and 'proxies' in self.flash_config()['permissions'].split(',')
                    and order['flash_offer_product'] in ('',FLASH_LITE_PRODUCT)
                    and (not order['purchase_product'] or order['purchase_review']
                         and order['purchase_product'] == FLASH_LITE_PRODUCT))

    def flash_supplier_product_for(self, order):
        recorded = order['flash_offer_product']
        current = self.flash_config()['supplier_product']
        if recorded==FLASH_MANUAL_OFFER:
            return current if current!=FLASH_LITE_PRODUCT else ''
        return recorded or current

    async def flash_purchase(self, uid, client_id, confirmation=None):
        if not self.owner(uid):
            return
        note = ''
        async with self.invoice_locks.setdefault(client_id, asyncio.Lock()):
            order, client = self.flash_order(client_id), self.flash_client()
            if not order or order['fulfilled_at'] or order['plan_id'] or not client:
                return await self.flash_order_screen(uid, client_id, note='Проверь состояние заявки и подключение Flash.')
            if order['purchase_review']:
                return await self.flash_order_screen(uid, client_id)
            gb = order['proxy_bytes']//GB
            fingerprint = sha256(client.token.encode()).hexdigest()
            product = order['purchase_product']
            purchase_id = order['purchase_id']
            initializing = product is None
            if initializing:
                if not confirmation or confirmation['key_hash'] != fingerprint:
                    return await self.flash_order_screen(uid, client_id, note='Запроси свежий расчёт выкупа.')
                product = confirmation['product']
                if product != self.flash_supplier_product_for(order):
                    return await self.flash_order_screen(uid, client_id, note='Запроси расчёт для тарифа из этой заявки.')
                try:
                    price,balance = await asyncio.gather(client.purchase_quote(product,gb),client.balance())
                except FlashError as exc:
                    return await self.flash_order_screen(uid, client_id, note=flash_error(exc))
                if amount_text(price) != confirmation['quote']:
                    return await self.flash_order_screen(uid, client_id, note='Цена Flash изменилась. Запроси свежий расчёт.')
                if price > balance:
                    return await self.flash_order_screen(uid, client_id,
                        note=f'Нужно {amount_text(price)} USD. На балансе Flash {amount_text(balance)} USD. Выкуп не начат.')
                if not await self.flash_purchase_target_ready(order, product):
                    return await self.flash_order_screen(uid, client_id,
                        note='Оплата сохранена. Выкуп ждёт доступа к кабинету из покупки.')
                purchase_id = 'proxima-'+token_hex(16)
                updated = self.db.conn.execute('''UPDATE flash_orders SET purchase_id=?,purchase_product=?,purchase_key_hash=?,purchase_quote_usd=?
                    WHERE client_id=? AND purchase_product IS NULL AND fulfilled_at IS NULL''',
                                               (purchase_id, product, fingerprint, confirmation['quote'], client_id)).rowcount
                if not updated:
                    return await self.flash_order_screen(uid, client_id)
            elif confirmation or fingerprint != order['purchase_key_hash']:
                return await self.flash_order_screen(uid, client_id,
                    note='Для сверки нужен ключ, с которым начат выкуп. Проверь операции в кабинете Flash.')
            elif not await self.flash_purchase_target_ready(order, product):
                return await self.flash_order_screen(uid, client_id,
                    note='Оплата сохранена. Выкуп ждёт доступа к кабинету из покупки.')
            try:
                plan, charged = await client.buy_plan(product, gb, purchase_id=purchase_id)
            except FlashError as exc:
                note = flash_error(exc)
                if exc.code in ('PURCHASE_FAILED','IDEMPOTENCY_KEY_REUSED'):
                    self.db.conn.execute('UPDATE flash_orders SET purchase_review=1 WHERE client_id=?', (client_id,))
                    note = 'Flash не подтвердил списание. Сверь операции перед повторной покупкой.'
                elif initializing and 400 <= exc.status < 500 and exc.code in PURCHASE_DECLINED:
                    self.db.conn.execute('''UPDATE flash_orders SET purchase_id=NULL,purchase_product=NULL,purchase_key_hash=NULL,
                        purchase_quote_usd=NULL WHERE client_id=?''', (client_id,))
                else:
                    note += ' Для повторной сверки используй кнопку этой заявки.'
            else:
                with self.db._write_transaction():
                    self.db.conn.execute('UPDATE flash_orders SET plan_id=?,charged_usd=? WHERE client_id=?',
                                         (plan, amount_text(charged), client_id))
                    managed = product == FLASH_LITE_PRODUCT and hasattr(self, 'flash_lite')
                    if managed:
                        self.db.conn.execute('INSERT OR IGNORE INTO flash_lite_delivery(client_id) VALUES (?)',
                                             (client_id,))
                note = ('Тариф выкуплен. Бот проверит прокси и подключит рабочие записи.'
                        if managed else 'Тариф выкуплен. Можно выдать список прокси.')
        return await self.flash_order_screen(uid, client_id, note=note)

    def save_flash_delivery(self, client_id, text):
        lines, invalid, _, _ = parse_personal_proxies(text)
        if invalid or not lines:
            raise ValueError('Проверь формат строк прокси и отправь список снова.')
        ciphertext = self.payment_cipher().encrypt(('\n'.join(lines)+'\n').encode('utf-8'))
        return self.db.conn.execute('''UPDATE flash_orders SET proxy_data=?,fulfilled_at=?,retry_at=0
            WHERE client_id=? AND fulfilled_at IS NULL''', (ciphertext, now(), client_id)).rowcount

    async def flash_generate_delivery(self, uid, client_id):
        async with self.invoice_locks.setdefault(client_id, asyncio.Lock()):
            order, client = self.flash_order(client_id), self.flash_client()
            if not order or not order['plan_id'] or order['fulfilled_at'] or not client or order['lite_stage']:
                return await self.flash_order_screen(uid, client_id)
            try:
                self.save_flash_delivery(client_id, await client.proxy_lines(order['plan_id']))
            except FlashError as exc:
                return await self.flash_order_screen(uid, client_id, note=flash_error(exc))
            except (ValueError, OSError):
                return await self.flash_order_screen(uid, client_id, note='Не удалось сохранить список. Проверь его вручную.')
        return await self.flash_order_screen(uid, client_id, note='Список готов. Покупатель получит уведомление.')

    async def flash_manual_message(self, uid, msg, draft):
        if not self.owner(uid):
            return
        client_id = draft['step']
        message_id = msg.get('message_id')
        try:
            if now()-draft['updated_at'] > INPUT_TTL:
                self.db.clear_draft(uid)
                return await self.flash_order_screen(uid, client_id, note='Открой подготовку списка заново.')
            text = msg.get('text', '')
            if doc := msg.get('document'):
                if not doc.get('file_name', '').lower().endswith('.txt'):
                    raise ValueError()
                data, _ = await self.tg.fetch_upload(doc['file_id'], FILE_LIMIT)
                text = data.decode('utf-8-sig')
            async with self.invoice_locks.setdefault(client_id, asyncio.Lock()):
                order = self.flash_order(client_id)
                if (not order or order['fulfilled_at'] or order['lite_stage'] or order['purchase_product']
                        or order['flash_offer_product']==FLASH_LITE_PRODUCT):
                    self.db.clear_draft(uid)
                    return await self.flash_order_screen(uid, client_id)
                self.save_flash_delivery(client_id, text)
        except (ValueError, OSError, KeyError, TelegramError):
            return await self.say(uid, 'Список не принят. Отправь до 100 строк прокси текстом или TXT в UTF-8.',
                                  keyboard([('↶ К заявке', 'flash:order:'+client_id, None)]))
        finally:
            if type(message_id) is int and hasattr(self.tg, 'call'):
                try:
                    await self.tg.call('deleteMessage', {'chat_id':uid,'message_id':message_id}, timeout=5)
                except TelegramError:
                    pass
        self.db.clear_draft(uid)
        await self.flash_order_screen(uid, client_id, note='Список готов. Покупатель получит уведомление.')

    async def flash_download(self, uid, client_id):
        order = self.flash_order(client_id)
        if (not order or order['user_id'] != uid or not self.flash_can_view_order(uid, order)
                or not order['proxy_data'] or order['lite_stage']):
            return
        try:
            data = self.payment_cipher().decrypt(order['proxy_data'])
        except (AttributeError, InvalidToken, OSError, ValueError):
            return await self.flash_order_screen(uid, client_id, note='Файл временно недоступен. Напиши владельцу.')
        await self.tg.attachment(uid, data, 'proxima-proxies.txt', 'Данные подключения к твоим прокси.', protect_content=True)

    async def notify_flash_sales(self):
        rows = self.db.conn.execute('''SELECT f.*,p.user_id,p.amount,p.proxy_bytes,p.flash_offer_product,
            d.stage AS lite_stage,d.target AS lite_target FROM flash_orders f
            JOIN payment_invoices p USING(client_id) LEFT JOIN flash_lite_delivery d USING(client_id)
            WHERE f.retry_at<=? AND (f.owner_notified=0 OR f.buyer_notified=0 OR
                (f.target_waiting=1 AND (f.target_owner_notified=0 OR f.target_buyer_notified=0)) OR (f.ready_notified=0 AND
                (d.stage='connected' OR (d.stage IS NULL AND f.fulfilled_at IS NOT NULL))))
            ORDER BY p.paid_at,f.client_id LIMIT 20''',
                                    (now(),)).fetchall()
        for order in rows:
            client_id, buyer = order['client_id'], order['user_id']
            action = getattr(self, 'flash_order_route', 'flash:order') + ':' + client_id
            label = h(self._member_label(buyer))
            volume = format_proxy_bytes(order['proxy_bytes'])
            messages = []
            if not order['owner_notified'] and not order['target_waiting']:
                next_step = ('Открой заявку, чтобы выкупить тариф и подключить его к личному пулу.'
                             if order['flash_offer_product']==FLASH_LITE_PRODUCT else
                             'Открой заявку, чтобы подготовить список подключений.')
                messages.append(('owner_notified', self.cfg.owner_id,
                    f'<b>Новая покупка · {FLASH_STORE_TITLE}</b>\n\n{label} · <code>{buyer}</code>\n'
                    f'{volume} · {h(order["amount"])} USDT\n{next_step}'))
            ready = order['lite_stage'] == 'connected' if order['lite_stage'] else bool(order['fulfilled_at'])
            if ready:
                if not order['ready_notified']:
                    next_step = ('Рабочие прокси доступны в разделе «Личные прокси».'
                                 if order['lite_stage'] else 'Открой покупку, чтобы скачать TXT.')
                    messages.append(('ready_notified', buyer, f'<b>Твои прокси готовы</b>\n\n{volume}. {next_step}'))
            elif not order['buyer_notified'] and not order['target_waiting']:
                messages.append(('buyer_notified', buyer, '<b>Оплата получена</b>\n\nГотовим твои прокси и сообщим, когда они будут готовы.'))
            if order['target_waiting'] and not ready:
                if not order['target_owner_notified']:
                    messages.append(('target_owner_notified', self.cfg.owner_id,
                        f'<b>Выкуп прокси ждёт доступа</b>\n\n{label} · {volume}. Проверь кабинет из заявки.'))
                if not order['target_buyer_notified']:
                    messages.append(('target_buyer_notified', buyer,
                        '<b>Покупка оплачена</b>\n\nПакет ждёт доступа к личному кабинету. Повторная оплата не нужна.'))
            for field, recipient, message in messages:
                mark = {'target_owner_notified': 'target_owner_notified=1,owner_notified=1',
                        'target_buyer_notified': 'target_buyer_notified=1,buyer_notified=1'}.get(field, field+'=1')
                buttons = [('Открыть покупку', action, 'primary')]
                if field=='ready_notified' and order['lite_target']:
                    buttons.insert(0,('Личные прокси','ws:proxy:'+order['lite_target'],'success'))
                outbox = getattr(self, 'notification_outbox', None)
                if outbox is not None:
                    titles = {"owner_notified": "Новая покупка прокси", "ready_notified": "Прокси готовы",
                              "buyer_notified": "Оплата прокси получена",
                              "target_owner_notified": "Выкуп ждёт доступа к кабинету",
                              "target_buyer_notified": "Покупка ждёт доступа к кабинету"}
                    outbox.enqueue(f"flash:{client_id}:{field}", recipient, "access", titles[field],
                                   text=soft_notice(message), markup=keyboard(buttons),
                                   workspace=self.notification_workspace)
                    self.db.conn.execute(f'UPDATE flash_orders SET {mark} WHERE client_id=?', (client_id,))
                    continue
                try:
                    await self.tg.send(recipient, soft_notice(message), keyboard(buttons))
                except TelegramError as exc:
                    if exc.code not in (403, 404):
                        self.db.conn.execute('UPDATE flash_orders SET retry_at=? WHERE client_id=?',
                                             (now()+max(60, exc.retry_after), client_id))
                        continue
                self.db.conn.execute(f'UPDATE flash_orders SET {mark} WHERE client_id=?', (client_id,))
            if ready:
                self.db.conn.execute('UPDATE flash_orders SET target_waiting=0 WHERE client_id=?', (client_id,))
                self.db.conn.execute('UPDATE flash_orders SET buyer_notified=1 WHERE client_id=?', (client_id,))

    async def flash_destination(self,uid,client_id,workspace=None,*,apply=False):
        if not self.owner(uid):
            return
        order=self.flash_order(client_id)
        if (not order or order['fulfilled_at'] or order['lite_stage']=='connected'
                or (not order['lite_stage'] and self.flash_supplier_product_for(order)!=FLASH_LITE_PRODUCT)
                or order['flash_target'] or order['lite_target']):
            return await self.flash_order_screen(uid,client_id)
        options=getattr(self,'flash_personal_targets',lambda _uid:{})(order['user_id'])
        back=[('↶ К пакету','flash:order:'+client_id,None)]
        if workspace not in options:
            rows=[[(name,f'flash:dest:{client_id}:{wid}',None)] for wid,name in options.items()]
            return await self.say(uid,'Выбери кабинет для оплаченной покупки.' if options else 'У покупателя пока нет доступных личных кабинетов.',
                                  keyboard(*rows,back))
        if not apply:
            return await self.say(uid,f'Подключить оплаченный пакет в кабинет <b>{h(options[workspace])}</b>?',
                keyboard([('Подтвердить кабинет',f'flash:destset:{client_id}:{workspace}','primary')],back))
        with self.db._write_transaction():
            changed=self.db.conn.execute('''UPDATE payment_invoices SET flash_target=? WHERE client_id=? AND state='paid'
                 AND flash_target='' AND EXISTS (SELECT 1 FROM flash_orders WHERE client_id=? AND fulfilled_at IS NULL)
                 AND NOT EXISTS (SELECT 1 FROM flash_lite_delivery WHERE client_id=?
                 AND (target IS NOT NULL OR stage='connected'))''',(workspace,client_id,client_id,client_id)).rowcount
            if changed:
                self.db.conn.execute('UPDATE flash_lite_delivery SET retry_at=0 WHERE client_id=?',(client_id,))
        if changed:
            self.db.log(uid,'flash_lite_destination',client_id)
        await self.flash_order_screen(uid,client_id,note='Кабинет закреплён за покупкой.' if changed else '')

    async def flash_callback(self, uid, action):
        owner = self.owner(uid)
        if getattr(self,'flash_store_hidden',False) and action.startswith(('flash:toggle:','flash:product','flash:price')):
            if owner:
                return await self.flash_dashboard(uid)
            return
        if match:=re.fullmatch(r'flash:(dest|destset):('+INVOICE_ID.pattern+r')(?::(main|[a-f0-9]{12}))?',action):
            if owner and (match[1]=='dest' or match[3]):
                return await self.flash_destination(uid,match[2],match[3],apply=match[1]=='destset')
            return
        if match:=re.fullmatch(r'flash:extendcheck:('+INVOICE_ID.pattern+r')', action):
            client_id=match[1]
            order=self.flash_order(client_id)
            if not self.flash_can_view_order(uid,order) or not order['plan_id'] or order['lite_stage']!='connected':
                return
            back=keyboard([('↶ К пакету','flash:order:'+client_id,None)])
            client=self.flash_client()
            if not client:
                return await self.say(uid,'Пополнение сейчас не удалось проверить.',back)
            gb=min(self.flash_prices(),default=1)
            try:
                usage=await client.lite_plan_usage(order['plan_id'])
                if usage.queued:
                    return await self.say(uid,f'⏳ Уже ждёт активации {format_proxy_bytes(usage.queued)}.',back)
                price=await client.extension_quote(order['plan_id'],gb)
            except FlashError as exc:
                note='Этот пакет не поддерживает пополнение.' if exc.code=='EXTENSION_NOT_SUPPORTED' else 'Пополнение сейчас не удалось проверить.'
                return await self.say(uid,note,back)
            details=(f'{gb} ГБ · {amount_text(price)} USD по расчёту Flash.' if owner else
                     f'Для этого пакета доступно пополнение на {gb} ГБ. Условия оплаты можно уточнить у владельца.')
            return await self.say(uid,'<b>Пополнение доступно</b>\n\n'+details,back)
        if match := re.fullmatch(r'flash:(mine|queue|orders|usage):([0-9]{1,6})', action):
            section, page = match[1], int(match[2])
            if not owner and section != 'mine':
                return
            if section == 'usage':
                return await self.flash_usage_screen(uid, page)
            return await self.flash_orders_screen(uid, page, waiting=section=='queue')
        if match := re.fullmatch(r'flash:(order|file|quote|retry|generate|manual|link|review):('+INVOICE_ID.pattern+r')', action):
            command, client_id = match[1], match[2]
            if command == 'order':
                if owner:
                    draft = self.db.draft(uid)
                    if draft and (draft['mode']==FLASH_DELIVERY or draft['data'].get('action')=='flash_purchase'
                                  or draft['mode']=='flash_setting' and draft['step']=='link_plan'):
                        self.db.clear_draft(uid)
                return await self.flash_order_screen(uid, client_id)
            if command == 'file':
                return await self.flash_download(uid, client_id)
            if not owner:
                return
            if command == 'quote':
                return await self.flash_purchase_quote(uid, client_id)
            if command == 'retry':
                return await self.flash_purchase(uid, client_id)
            if command == 'generate':
                return await self.flash_generate_delivery(uid, client_id)
            order = self.flash_order(client_id)
            if command == 'review':
                if order and order['purchase_review'] and not order['plan_id']:
                    nonce = self.save_owner_confirmation(uid, 'flash_purchase_clear', client_id)
                    return await self.say(uid, '<b>Сбросить попытку выкупа?</b>\n\nПодтверди только после сверки в Flash, '
                                          'если за эту попытку деньги не списались и тариф не был создан.',
                                          keyboard([('Подтверждаю отсутствие списания', 'flash:clear:'+nonce, 'danger')],
                                                   [('↶ К заявке', 'flash:order:'+client_id, None)]))
                return
            if command == 'link':
                if self.flash_can_link_plan(order):
                    self.db.save_draft(uid, 'flash_setting', 'link_plan', {'client_id':client_id})
                    return await self.say(uid, 'Отправь ID нового тарифа Residential Lite, купленного в Flash для этого покупателя.',
                                          keyboard([('↶ К заявке', 'flash:order:'+client_id, None)]))
                return await self.flash_order_screen(uid, client_id)
            if (order and not order['fulfilled_at'] and not order['lite_stage'] and not order['purchase_product']
                    and order['flash_offer_product']!=FLASH_LITE_PRODUCT):
                self.db.save_draft(uid, FLASH_DELIVERY, client_id, {})
                subject = h(self._member_label(order['user_id']))
                volume = format_proxy_bytes(order['proxy_bytes'])
                return await self.say(uid, f'<b>{subject} · {volume}</b>\n\n{FLASH_DELIVERY_PROMPT} текстом или TXT. '
                                      'Используй данные отдельного тарифа покупателя.',
                                      keyboard([('↶ К заявке', 'flash:order:'+client_id, None)]))
            return
        if not owner:
            return
        if match := re.fullmatch(r'flash:transactions:([0-9]{1,6})',action):
            return await self.flash_transactions_screen(uid,int(match[1]))
        if match := re.fullmatch(r'flash:clear:([0-9a-f]{12})', action):
            confirmation = self.consume_owner_confirmation(uid, match[1], action='flash_purchase_clear')
            if not confirmation:
                return await self.flash_dashboard(uid, note='Подтверждение истекло. Открой заявку заново.')
            client_id = confirmation['id']
            async with self.invoice_locks.setdefault(client_id, asyncio.Lock()):
                self.db.conn.execute('''UPDATE flash_orders SET purchase_id=NULL,purchase_product=NULL,
                    purchase_key_hash=NULL,purchase_quote_usd=NULL,purchase_review=0 WHERE client_id=? AND purchase_review=1
                    AND plan_id IS NULL AND fulfilled_at IS NULL''', (client_id,))
            return await self.flash_order_screen(uid, client_id)
        if match := re.fullmatch(r'flash:confirm:([0-9a-f]{12})', action):
            confirmation = self.consume_owner_confirmation(uid, match[1], action='flash_purchase')
            if confirmation:
                return await self.flash_purchase(uid, confirmation['id'], confirmation)
            return await self.flash_dashboard(uid, note='Подтверждение истекло. Открой заявку заново.')
        if action == 'flash:admin':
            draft = self.db.draft(uid)
            if draft and draft['mode'] in ('flash_setting', FLASH_DELIVERY):
                self.db.clear_draft(uid)
            return await self.flash_dashboard(uid)
        if action == 'flash:readiness':
            return await self.flash_readiness(uid)
        if action == 'flash:key':
            prompt = getattr(self, 'request_flash_key', None)
            if prompt:
                return await prompt(uid)
        if action == 'flash:disconnect':
            linked=self.db.conn.execute('SELECT count(*) FROM flash_lite_delivery').fetchone()[0]
            rich, plain = screen('Отключить Flash API?', [('Пакетов на этом ключе',linked)] if linked else (),
                subtitle='Подключённым пакетам нужен ключ для проверки остатка и работы заказов.' if linked else
                         'Для возобновления отчётов и выдачи потребуется ключ.')
            return await self.tg.rich(uid, rich, plain, keyboard([('Отключить','flash:disconnect:yes','danger')],
                                                               [('↶ Flash','flash:admin',None)]))
        if action == 'flash:disconnect:yes':
            self.db.conn.execute("UPDATE flash_config SET api_key=NULL,permissions='' WHERE id=1")
            return await self.flash_dashboard(uid, note='Flash API отключён.')
        if action == 'flash:prices':
            return await self.flash_prices_screen(uid)
        if action == 'flash:product':
            return await self.flash_product_prompt(uid)
        if action in ('flash:product:lite','flash:product:manual'):
            draft=self.db.draft(uid)
            if draft and draft['mode']=='flash_setting' and draft['step']=='product':
                return await self.flash_setting_input(uid,draft,FLASH_LITE_PRODUCT if action.endswith(':lite') else '0')
            return await self.flash_product_prompt(uid)
        if action in ('flash:toggle:0', 'flash:toggle:1'):
            return await self.flash_sales_toggle(uid, action.endswith(':1'))
        if (match := re.fullmatch(r'flash:price:([0-9]{1,2})', action)) and int(match[1]) in PROXY_PACKS:
            self.db.save_draft(uid, 'flash_setting', match[1], {})
            return await self.say(uid, f'Введи цену за {int(match[1])} ГБ в USDT. Ноль скроет этот объём.',
                                  keyboard([('↶ Flash','flash:admin',None)]))
