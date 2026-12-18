import re
from datetime import datetime, timedelta
from decimal import Decimal

from .api import ApiError
from .db import MAX_USER_ID
from .payments import PROXY_PACKS, PaymentError, amount_text, money
from .presentation import h, keyboard, pagination, state_label
from .proxy_traffic import (GB, ProxySaleInventoryError, format_proxy_bytes, free_proxy_allowance, proxy_amount,
                            proxy_refill_amount, verify_shared_proxy_inventory)
from .rich_ui import screen


PAGE_SIZE = 8
REPORT_MONTHS = (
    'Январь', 'Февраль', 'Март', 'Апрель', 'Май', 'Июнь',
    'Июль', 'Август', 'Сентябрь', 'Октябрь', 'Ноябрь', 'Декабрь',
)
METERING_NOTE = ('Здесь учтены замеры по заказам, запущенным через бота. '
                 'Общий расход и остаток у продавца прокси смотри в его кабинете.')
SOURCE_NOTE = 'В замерах по заказам расход показан общей суммой без разбивки по поставщикам прокси.'
QUOTA_NOTE = 'Лимит действует на новые запуски. Уже начатые заказы могут его превысить. Очередь продолжится после пополнения, увеличения лимита или начала нового месяца.'


def allowance_text(value):
    return 'Без лимита' if value is None else format_proxy_bytes(value)


def metered_amount(used, coverage):
    return format_proxy_bytes(used) if used or coverage[0] or coverage[1] else 'Нет замеров'


def metering_summary(coverage):
    exact,minimum,missing=coverage
    return f'Точные {exact} · минимум {minimum} · без данных {missing}'


class ProxyTrafficMixin:
    def proxy_report_month(self, previous):
        month = self.db.proxy_month()
        if previous:
            return (datetime.fromisoformat(month+'-01')-timedelta(days=1)).strftime('%Y-%m')
        return month

    def proxy_month_dates(self, month):
        start = datetime.fromisoformat(month+'-01').replace(tzinfo=self.schedule_zone)
        end = (start+timedelta(days=32)).replace(day=1)
        return int(start.timestamp()),int(end.timestamp())

    def proxy_month_sales(self, month, user_id=None):
        start,end=self.proxy_month_dates(month)
        return self.payment_totals(since=start,until=end,product='proxy',user_id=user_id)

    def can_view_proxy_traffic(self, uid, target):
        if self.owner(uid):
            return uid == target or bool(self.db.user(target))
        return uid == target and self.member_payable(uid) and bool(self.db.user(uid))

    async def proxy_traffic_report(self, uid, *, previous=False):
        if self.owner(uid):
            return
        if not self.can_view_proxy_traffic(uid,uid):
            return await self.access(uid)
        month = self.proxy_report_month(previous)
        year, month_index = map(int, month.split('-'))
        stats = self.db.proxy_overview(uid,month)
        exact, minimum, missing = coverage = self.db.proxy_metering_counts(
            *self.proxy_month_dates(month),user_id=uid,
        )
        values = [('Учтённый расход', metered_amount(stats['used'],coverage))]
        if exact:
            values.append(('Точные замеры', exact))
        if minimum:
            values.append(('Замеры «не менее»', minimum))
        if missing:
            values.append(('Заказы без замера', missing))
        note = 'Только трафик заказов, запущенных через бота.'
        if not exact and not minimum and not stats['used']:
            note += ' Замеров за этот месяц нет: фактический расход неизвестен.'
        elif minimum or missing:
            note += ' Итог может быть ниже фактического расхода: не все заказы измерены полностью.'
        rich,plain = screen('◈ Расход прокси', values,
                            subtitle=f'{REPORT_MONTHS[month_index-1]} {year}', caption=note)
        period = 'prev' if previous else 'month'
        await self.tg.rich(uid,rich,plain,keyboard(
            [('Этот месяц','traffic:report',None if previous else 'primary'),
             ('Прошлый месяц','traffic:report:prev','primary' if previous else None)],
            [('Расход по заказам',f'traffic:report:orders:0:{period}:date',None)] if any(coverage) else [],
            [('↶ Отчёты','tools',None)]))

    async def proxy_traffic_member(self, uid, target, *, credited=None, previous=False):
        if not self.can_view_proxy_traffic(uid,target):
            return
        owner = self.owner(uid)
        month = self.proxy_report_month(previous)
        stats = self.db.proxy_overview(target,month)
        coverage=self.db.proxy_metering_counts(*self.proxy_month_dates(month),user_id=target)
        used=metered_amount(stats['used'],coverage)
        orders_paid, gross, net = self.proxy_month_sales(month,target)
        personal = self.db.proxy_mode_for(target)=='personal'
        allowance = None if self.owner(target) or personal else free_proxy_allowance(stats,self.db.order_proxy_mode(target))
        remaining = max(0, allowance-(stats['used']-stats['personal'])) if allowance is not None else None
        title = f'Расход прокси · {self._member_label(target)}' if uid != target else 'Расход прокси'
        if previous:
            values=[('Месяц',month),('Подтверждённый расход',used),
                ('Точность замеров',metering_summary(coverage)),
                ('Через личные прокси',format_proxy_bytes(stats['personal'])),
                ('Списано из пакетов',format_proxy_bytes(stats['paid'])),('Сверх лимита и пакетов',format_proxy_bytes(stats['excess'])),
                ('Оплачено пакетов',orders_paid),('Оплачено за трафик',amount_text(gross)+' USDT')]
            if owner:values.append(('Поступило после комиссий',amount_text(net)+' USDT'))
            rich,plain = screen(title,values,caption=METERING_NOTE+' '+SOURCE_NOTE)
            return await self.tg.rich(uid,rich,plain,keyboard(
                [('Расход по заказам',f'traffic:orders:{target}:0:prev',None)],
                [('Этот месяц',f'traffic:member:{target}' if owner else 'traffic',None),
                 ('↶ Трафик команды','traffic:previous:0',None) if owner else ('↶ Прокси','proxies',None)]))
        values = [('Месяц',month),('Подтверждённый расход',used),
                  ('Бесплатно в месяц',allowance_text(allowance)),('Оплаченный остаток',format_proxy_bytes(stats['credit'])),
                  ('Списано из пакетов',format_proxy_bytes(stats['paid'])),('Оплачено за месяц',amount_text(gross)+' USDT')]
        if personal:
            values = values[:2]+[('Источник','Личные прокси')]
        elif stats['personal']:
            values.insert(2,('Через личные прокси',format_proxy_bytes(stats['personal'])))
        if remaining is not None:
            values.insert(3,('Остаток по лимиту',format_proxy_bytes(remaining)))
        if stats['excess']:
            values.append(('Расход сверх лимита и пакетов',format_proxy_bytes(stats['excess'])))
        if any(coverage):
            values.append(('Точность замеров',metering_summary(coverage)))
        subtitle = f'Пополнение зачислено · {format_proxy_bytes(credited)}' if credited else ''
        if allowance is not None and not remaining and not stats['credit']:
            subtitle = (subtitle+'\n' if subtitle else '')+'Лимит исчерпан. Новые заказы ждут доступного трафика.'
        shop = self.proxy_store_controls(uid) if personal and not owner else []
        notes = ['В отчёте учтены замеры по заказам. Остаток каждого пакета виден в «Мои покупки».'
                 if shop else METERING_NOTE]
        if owner and any(coverage):
            notes.append(SOURCE_NOTE)
        if allowance is not None:
            notes.append(QUOTA_NOTE)
        rich,plain = screen(title,values,subtitle=subtitle,caption=' '.join(notes))
        rows = [[('Расход по заказам',f'traffic:orders:{target}:0:month',None),
                 ('Прошлый месяц',f'traffic:prev_member:{target}' if owner else 'traffic:mine:previous',None)]]
        if owner and uid != target:
            edit=('Личные прокси','pp:admin',None) if personal else ('Бесплатный доступ',f'traffic:limit:{target}','primary')
            rows.append([edit,('Карточка трафера',f'adm:u:{target}',None)])
        if not owner and (self.pending_invoice(uid,'proxy') or (allowance is not None and
                self.proxy_payment_available(uid) and self.payment_client())):
            rows.insert(0,[('Пополнить трафик','pay:proxy','success')])
        if personal and not owner:
            rows.append(shop)
        rows.append([('↶ Трафик команды','traffic:admin:0',None) if owner else ('↶ Прокси','proxies',None)])
        await self.tg.rich(uid,rich,plain,keyboard(*rows))

    async def proxy_traffic_orders(self, uid, target, page, *, largest=False, period='all', from_reports=False):
        if not self.can_view_proxy_traffic(uid,target):
            return
        month=self.proxy_report_month(period=='prev') if period!='all' else ''
        dates=self.proxy_month_dates(month) if month else None
        orders = self.db.proxy_orders(target,PAGE_SIZE+1,page*PAGE_SIZE,largest=largest,period=dates)
        if not orders and page:
            return await self.proxy_traffic_orders(uid,target,0,largest=largest,period=period,
                                                   from_reports=from_reports)
        def route(index,by_usage=largest,scope=period):
            if from_reports:
                return f'traffic:report:orders:{index}:{scope}:{"usage" if by_usage else "date"}'
            return f'traffic:{"orderstop" if by_usage else "orders"}:{target}:{index}:{scope}'
        values=[]
        rows=[[(label,route(0,scope=key),'primary' if period==key else None)
               for label,key in (('Этот месяц','month'),('Прошлый','prev'),('Всё время','all'))]]
        if orders:
            rows.append([('По дате',route(0,False),None if largest else 'primary'),
                         ('По расходу',route(0,True),'primary' if largest else None)])
        for index,order in enumerate(orders[:PAGE_SIZE],page*PAGE_SIZE+1):
            volume=proxy_amount(order['bytes'],order['exact'])
            values.append((f'{index}. '+order['display_name'][:48],volume+
                           (' · личные' if order['proxy_mode']=='personal' else '')))
            action=('adm:job:' if self.owner(uid) else 'task:')+order['task_id']
            if from_reports:
                action=route(page).replace('traffic:report:orders:',f'traffic:report:task:{order["task_id"]}:',1)
            rows.append([(f'Открыть {index} · {state_label(order["state"])} · {volume}',action,None)])
        subtitle=month or 'Всё время'
        if from_reports and month:
            year,month_index=map(int,month.split('-'))
            subtitle=f'{REPORT_MONTHS[month_index-1]} {year}'
        if uid!=target:subtitle+=' · '+self._member_label(target)
        if not orders:subtitle+=' · Заказов за период нет.'
        note='Показан прирост расхода за месяц. В карточке заказа указан расход за всё время.' if month else SOURCE_NOTE
        title='Расход по заказам' if from_reports else 'Трафик по заказам'
        rich,plain=screen(title,values,subtitle=subtitle,caption=note if orders else '')
        rows.append(([('← Ранее',route(page-1),None)] if page else [])+
                    ([('→ Далее',route(page+1),'primary')] if len(orders)>PAGE_SIZE else []))
        back=f'traffic:member:{target}' if self.owner(uid) else 'traffic'
        if period=='prev':back=f'traffic:prev_member:{target}' if self.owner(uid) else 'traffic:mine:previous'
        if from_reports:
            back = 'traffic:report:prev' if period=='prev' else 'traffic:report'
        rows.append([('↶ Расход прокси' if from_reports else '↶ Трафик',back,None)])
        await self.tg.rich(uid,rich,plain,keyboard(*rows))

    async def proxy_traffic_admin(self, uid, page=0, previous=False):
        if not self.owner(uid):
            return
        month = self.proxy_report_month(previous)
        coverage=self.db.proxy_metering_counts(*self.proxy_month_dates(month))
        totals = self.db.conn.execute('''SELECT COALESCE(SUM(bytes),0),COALESCE(SUM(paid_bytes),0),
            COALESCE(SUM(excess_bytes),0),COALESCE(SUM(personal_bytes),0) FROM proxy_monthly_usage WHERE month=?''',(month,)).fetchone()
        count,gross,net = self.proxy_month_sales(month)
        values = [('Месяц',month),('Подтверждённый расход',metered_amount(totals[0],coverage)),
                  ('Точность замеров',metering_summary(coverage)),
                  ('Через личные пулы траферов',format_proxy_bytes(totals[3])),
                  ('Списано из пакетов',format_proxy_bytes(totals[1])),('Сверх лимитов и пакетов',format_proxy_bytes(totals[2])),
                  ('Оплачено пакетов',count),('Оплачено за трафик',amount_text(gross)+' USDT'),
                  ('Поступило после комиссий',amount_text(net)+' USDT')]
        members = self.db.proxy_members(month,PAGE_SIZE+1,page*PAGE_SIZE)
        if not members and page:
            return await self.proxy_traffic_admin(uid,0,previous)
        rows = [[('Этот месяц','traffic:admin:0',None if previous else 'primary'),
                 ('Прошлый месяц','traffic:previous:0','primary' if previous else None)]]
        for member in members[:PAGE_SIZE]:
            label = member['full_name'] or (('@'+member['username']) if member['username'] else str(member['user_id']))
            section = 'prev_member' if previous else 'member'
            measured=f' · {format_proxy_bytes(member["used"])}' if member['used'] else ''
            rows.append([(label[:35]+measured,f'traffic:{section}:{member["user_id"]}',None)])
        rows.append(pagination('traffic:previous:' if previous else 'traffic:admin:',page,len(members)>PAGE_SIZE))
        rows += [[('Лимиты и цены','traffic:settings',None),('Общий запас','traffic:stock',None)],
                 [('Расход и остатки Flash','flash:usage:0',None)],
                 [('Личные прокси','pp:admin',None)],
                 [('↶ Прокси','proxies',None),('Панель владельца','admin',None)]]
        rich,plain = screen('Трафик команды',values,caption=METERING_NOTE+' '+SOURCE_NOTE)
        await self.tg.rich(uid,rich,plain,keyboard(*rows))

    async def proxy_stock_screen(self, uid):
        if not self.owner(uid):
            return
        capacity,committed=await self.shared_proxy_stock()
        values=[('Доступно в общем пакете',format_proxy_bytes(capacity)),
                ('Оплаченные остатки траферов',format_proxy_bytes(committed))]
        if capacity is not None:
            if capacity<committed:
                values.append(('Минимум к пополнению',proxy_refill_amount(committed-capacity)))
            else:
                values.append(('Свободно сверх оплаченного',format_proxy_bytes(capacity-committed)))
        subtitle='Требуется пополнение' if capacity is not None and capacity<committed else ''
        rich,plain=screen('Общий запас прокси',values,subtitle=subtitle,
            caption='Оплаченные остатки включают пакеты, которые траферы ещё не израсходовали.')
        await self.tg.rich(uid,rich,plain,keyboard([('Обновить','traffic:stock','primary')],
              [('↶ Трафик команды','traffic:admin:0',None)]))

    async def proxy_traffic_settings(self, uid):
        if not self.owner(uid):
            return
        draft = self.db.draft(uid)
        if draft and draft['mode'] == 'traffic_setting':
            self.db.clear_draft(uid)
        cfg = self.db.proxy_config()
        if self.db.personal_proxy_config()['member_id']:
            return await self.personal_proxy_admin(uid)
        enabled = bool(cfg['sales_enabled'])
        prices=self.proxy_pack_prices()
        values = [('Лимит по умолчанию',allowance_text(cfg['default_limit'])),
                  ('Цена за 1 ГБ',cfg['price_gb']+' USDT' if cfg['price_gb'] else 'Не задана'),
                  ('Продажа пакетов','Включена' if enabled else 'Выключена')]
        rich,plain = screen('Лимиты и цены',values,caption='Пакеты пополняют баланс трафера внутри бота. Общий пакет прокси пополняется отдельно. '+QUOTA_NOTE)
        await self.tg.rich(uid,rich,plain,keyboard(
            [('Лимит по умолчанию','traffic:limit:default','primary'),('Цена за 1 ГБ','traffic:price',None)],
            *[[(f'{gb} ГБ · {prices[gb]} USDT' if gb in prices else f'{gb} ГБ · скрыт',f'traffic:pack:{gb}',None)] for gb in PROXY_PACKS],
            [('Выключить продажу' if enabled else 'Включить продажу',f'traffic:sales:{int(not enabled)}',None)],
            [('↶ Трафик команды','traffic:admin:0',None)]))

    async def proxy_limit_screen(self,uid,target,*,error=''):
        scope='default' if target is None else str(target)
        route=f'traffic:limit:{scope}:'
        back='traffic:settings' if target is None else f'traffic:member:{target}'
        if target is None:
            title='Бесплатный трафик · по умолчанию'
            current=self.db.proxy_config()['default_limit']
        else:
            title='Бесплатный трафик · '+self._member_label(target)
            stats=self.db.proxy_overview(target)
            current=free_proxy_allowance(stats,self.db.order_proxy_mode(target))
        rich,plain=screen(title,[('В месяц',allowance_text(current))],
            subtitle=error or 'Отправь месячный объём в ГБ, например 2,5, или выбери кнопку.')
        rows=[[('Безлимит',route+'unlimited',None),('Только купленные ГБ',route+'paid',None)]]
        if target is not None:
            rows.append([('По настройке кабинета',route+'default',None)])
        await self.tg.rich(uid,rich,plain,keyboard(*rows,[('↶ Назад',back,None)]))

    async def proxy_traffic_callback(self, uid, action):
        if action in ('traffic:report','traffic:report:prev'):
            return await self.proxy_traffic_report(uid,previous=action.endswith(':prev'))
        if match := re.fullmatch(r'traffic:report:(task|refresh):([0-9a-f]{8}):([0-9]{1,6}):(all|month|prev):(date|usage)',action):
            if self.owner(uid):
                return
            if not self.can_view_proxy_traffic(uid,uid):
                return await self.access(uid)
            route=f'traffic:report:orders:{match[3]}:{match[4]}:{match[5]}'
            job=self.db.task(match[2],uid)
            if not job:
                return await self.proxy_traffic_orders(uid,uid,int(match[3]),period=match[4],
                                                       largest=match[5]=='usage',from_reports=True)
            if match[1]=='refresh':
                return await self.refresh_task(uid,job,report_route=route)
            return await self.task(uid,job['task_id'],report_route=route)
        if match := re.fullmatch(r'traffic:report:orders:([0-9]{1,6}):(all|month|prev):(date|usage)',action):
            if not self.owner(uid):
                if not self.can_view_proxy_traffic(uid,uid):
                    return await self.access(uid)
                return await self.proxy_traffic_orders(uid,uid,int(match[1]),period=match[2],
                                                       largest=match[3]=='usage',from_reports=True)
            return
        if action == 'traffic':
            return await (self.proxy_traffic_admin(uid) if self.owner(uid) else self.proxy_traffic_member(uid,uid))
        if action=='traffic:mine:previous' and not self.owner(uid):
            return await self.proxy_traffic_member(uid,uid,previous=True)
        if match := re.fullmatch(r'traffic:(orders|orderstop):([1-9][0-9]{0,18}):([0-9]{1,6})(?::(all|month|prev))?',action):
            if int(match[2]) <= MAX_USER_ID:
                return await self.proxy_traffic_orders(uid,int(match[2]),int(match[3]),largest=match[1]=='orderstop',
                                                       period=match[4] or 'all')
            return
        if not self.owner(uid):
            return
        if match := re.fullmatch(r'traffic:(admin|previous):([0-9]{1,6})',action):
            return await self.proxy_traffic_admin(uid,int(match[2]),previous=match[1]=='previous')
        if match := re.fullmatch(r'traffic:(member|prev_member):([1-9][0-9]{0,18})',action):
            target = int(match[2])
            if target <= MAX_USER_ID:
                draft = self.db.draft(uid)
                if draft and draft['mode'] == 'traffic_setting':
                    self.db.clear_draft(uid)
                return await self.proxy_traffic_member(uid,target,previous=match[1]=='prev_member')
            return
        if action == 'traffic:settings':
            return await self.proxy_traffic_settings(uid)
        if action == 'traffic:stock':
            return await self.proxy_stock_screen(uid)
        if self.db.personal_proxy_config()['member_id']:
            return await self.personal_proxy_admin(uid)
        back = keyboard([('↶ Лимиты и цены','traffic:settings',None)])
        if action in ('traffic:sales:0','traffic:sales:1'):
            enabled = action.endswith(':1')
            if enabled:
                client = self.payment_client()
                if not client or not self.proxy_pack_prices():
                    return await self.say(uid,'Задай цену хотя бы одного пакета и подключи API-токен xRocket.',keyboard(
                        [('API-токен xRocket','bill:key',None),('↶ Лимиты и цены','traffic:settings',None)]))
                try:
                    app = await self.verify_rocket_app(client)
                except (PaymentError,ValueError):
                    return await self.say(uid,'Не удалось подтвердить приложение xRocket. Проверь подключение в разделе оплаты.',back)
                try:
                    await verify_shared_proxy_inventory(self.api)
                except ApiError as exc:
                    return await self.say(uid,'<b>Не удалось проверить прокси для продажи</b>\n\n'
                                          +self.account_error_message(uid,exc),back)
                except ProxySaleInventoryError as exc:
                    capacity,_=await self.shared_proxy_stock()
                    values=[('Причина',str(exc)),('Доступный пакетный трафик',format_proxy_bytes(capacity))]
                    if exc.personal_rows:
                        values.insert(1,('Прокси, добавленные вручную',str(exc.personal_rows)))
                    rich,plain=screen('Продажа пакетов не включена',values,
                        caption='Выбери отдельный кабинет с пакетными прокси. Для продажи в текущем кабинете сначала настрой его прокси.')
                    return await self.tg.rich(uid,rich,plain,keyboard(
                        [('Кабинеты и ключи','ws:menu',None),('Общий запас','traffic:stock',None)],
                        [('Проверить снова','traffic:sales:1','primary')],[('↶ Лимиты и цены','traffic:settings',None)]))
                with self.db._write_transaction():
                    if self.db.personal_proxy_config()['member_id'] or not self.proxy_pack_prices():
                        return
                    self.db.conn.execute('UPDATE payment_config SET application_id=? WHERE id=1',(app,))
                    self.db.conn.execute('UPDATE proxy_traffic_config SET sales_enabled=1 WHERE id=1')
            else:
                self.db.conn.execute('UPDATE proxy_traffic_config SET sales_enabled=0 WHERE id=1')
            self.db.log(uid,'proxy_sales',str(int(enabled)))
            return await self.proxy_traffic_settings(uid)
        if action == 'traffic:price':
            self.db.save_draft(uid,'traffic_setting','price',{})
            return await self.say(uid,'Введи цену за 1 ГБ в USDT, например 1,50. Ноль убирает базовую цену. '
                                  'Пакеты со своей ценой останутся доступны.',back)
        if match := re.fullmatch(r'traffic:pack:(1|5|10)',action):
            self.db.save_draft(uid,'traffic_setting','pack',{'gb':int(match[1])})
            return await self.say(uid,f'Введи цену за пакет {match[1]} ГБ в USDT. Ноль скрывает пакет. '
                                  'Введи «общая», чтобы считать цену по ГБ.',back)
        if match := re.fullmatch(r'traffic:limit:(default|[1-9][0-9]{0,18})(?::(unlimited|paid|default))?',action):
            target = None if match[1]=='default' else int(match[1])
            if target is not None and (target > MAX_USER_ID or self.owner(target) or not self.db.user(target)):
                return
            if target is None and match[2]=='default':
                return
            self.db.save_draft(uid,'traffic_setting','limit',{'target':target})
            if match[2]:
                text={'unlimited':'безлимит','paid':'0','default':'общий'}[match[2]]
                return await self.proxy_traffic_input(uid,self.db.draft(uid),text)
            await self.proxy_limit_screen(uid,target)

    async def proxy_traffic_input(self, uid, draft, text):
        if not self.owner(uid):
            return
        if self.db.personal_proxy_config()['member_id']:
            self.db.clear_draft(uid)
            return await self.personal_proxy_admin(uid)
        text = text.strip().casefold().replace(',','.')
        target = draft['data'].get('target')
        try:
            if draft['step'] == 'price':
                amount = money(text)
                if amount > 100_000:
                    raise ValueError('Максимальная цена 100 000 USDT за 1 ГБ.')
                self.db.conn.execute('UPDATE proxy_traffic_config SET price_gb=? WHERE id=1',(amount_text(amount) if amount else None,))
                self.db.log(uid,'proxy_price',amount_text(amount))
            elif draft['step']=='pack':
                gb=draft['data'].get('gb')
                if gb not in PROXY_PACKS:
                    return await self.proxy_traffic_settings(uid)
                if text=='общая':
                    self.db.conn.execute('DELETE FROM proxy_pack_prices WHERE gb=?',(gb,))
                else:
                    amount=money(text)
                    if amount>1_000_000:
                        raise ValueError('Максимальная цена пакета 1 000 000 USDT.')
                    self.db.conn.execute('INSERT OR REPLACE INTO proxy_pack_prices VALUES (?,?)',(gb,amount_text(amount)))
                self.db.log(uid,'proxy_pack_price',str(gb))
            else:
                inherit = target is not None and text == 'общий'
                limit = None
                if not inherit and text != 'безлимит':
                    if not re.fullmatch(r'[0-9]{1,6}(\.[0-9]{1,3})?',text):
                        raise ValueError('Укажи объём в ГБ с точностью до трёх знаков после запятой, например 0,250.')
                    limit = int(Decimal(text)*GB)
                self.db.set_proxy_limit(target,limit,inherit=inherit)
                self.db.log(uid,'proxy_limit',f'{target or "default"} {"inherit" if inherit else limit}')
        except ValueError as exc:
            if draft['step']=='limit':
                return await self.proxy_limit_screen(uid,target,error=str(exc))
            return await self.say(uid,h(exc))
        if not self.proxy_pack_prices():
            self.db.conn.execute('UPDATE proxy_traffic_config SET sales_enabled=0 WHERE id=1')
        self.db.clear_draft(uid)
        if target is not None:
            return await self.proxy_traffic_member(uid,target)
        await self.proxy_traffic_settings(uid)
