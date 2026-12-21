import re
from datetime import datetime, timedelta
from decimal import Decimal

from .api import ApiError
from .db import MAX_USER_ID
from .payments import TOKORA_PACKS, PaymentError, amount_text, money
from .presentation import h, keyboard, pagination, state_label
from .proxy_traffic import (GB, ProxySaleInventoryError, format_proxy_bytes, free_proxy_allowance, proxy_amount,
                            proxy_refill_amount, verify_shared_proxy_inventory)
from .rich_ui import screen


PAGE_SIZE = 8
REPORT_MONTHS = (
    'Январь', 'Февраль', 'Март', 'Апрель', 'Май', 'Июнь',
    'Июль', 'Август', 'Сентябрь', 'Октябрь', 'Ноябрь', 'Декабрь',
)
METERING_NOTE = 'Здесь показан расход прокси по заказам Proxima. Остаток пакетов смотри в разделе «Прокси».'
SOURCE_NOTE = 'Для каждого заказа показан общий расход трафика по всем прокси.'
QUOTA_NOTE = 'Лимит действует на новые запуски. Уже начатые заказы могут его превысить. Очередь продолжится после пополнения, увеличения лимита или начала нового месяца.'
PAID_NOTE = 'При нулевом балансе заказы приостанавливаются. Подтверждённый перерасход вычитается из следующей покупки.'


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
        selected = getattr(self,'proxy_source_selected',lambda _uid:True)(uid)
        note = ('Это расход по заказам. Остаток своих прокси смотри у поставщика.'
                if self.db.proxy_mode_for(uid)=='personal' else 'Только трафик заказов, запущенных через бота.')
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
            [('↶ Прокси','proxies',None)]+([('Отчёты','tools',None)] if selected else [])))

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
        strict = self.db.requires_paid_tokora(target,self.db.proxy_mode_for(target))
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
            rich,plain = screen(title,values,caption=METERING_NOTE+' '+SOURCE_NOTE if owner else METERING_NOTE)
            return await self.tg.rich(uid,rich,plain,keyboard(
                [('Расход по заказам',f'traffic:orders:{target}:0:prev',None)],
                [('Этот месяц',f'traffic:member:{target}' if owner else 'traffic',None),
                 ('↶ Трафик команды','traffic:previous:0',None) if owner else ('↶ Прокси','proxies',None)]))
        values = [('Месяц',month),('Подтверждённый расход',used)]
        if personal:
            values.append(('Источник','Личные прокси'))
        else:
            if stats['personal']:
                values.append(('Через личные прокси',format_proxy_bytes(stats['personal'])))
            if not strict:
                values.append(('Бесплатно в месяц',allowance_text(allowance)))
                if remaining is not None:
                    values.append(('Остаток по лимиту',format_proxy_bytes(remaining)))
            values.extend([('Оплаченный остаток',format_proxy_bytes(stats['credit'])),
                           ('Списано из пакетов',format_proxy_bytes(stats['paid'])),('Оплачено за месяц',amount_text(gross)+' USDT')])
        if stats['excess']:
            values.append(('Расход сверх лимита и пакетов',format_proxy_bytes(stats['excess'])))
        if stats['debt']:
            values.append(('Перерасход к погашению',format_proxy_bytes(stats['debt'])))
        if any(coverage):
            values.append(('Точность замеров',metering_summary(coverage)))
        subtitle = f'Пополнение зачислено · {format_proxy_bytes(credited)}' if credited else ''
        purchases=self.pending_proxy_purchases(target)
        if any(row['state']=='waiting' for row in purchases):
            subtitle='Оплата получена. Пакет ждёт пополнения общего запаса.'
        elif allowance is not None and not remaining and not stats['credit'] and not purchases:
            subtitle = (subtitle+'\n' if subtitle else '')+'Лимит исчерпан. Новые заказы ждут доступного трафика.'
        shop = self.proxy_store_controls(uid) if personal and not owner else []
        notes = ['В отчёте учтены замеры по заказам. Остаток каждого пакета виден в «Мои покупки».'
                 if shop else METERING_NOTE]
        if owner and any(coverage):
            notes.append(SOURCE_NOTE)
        if allowance is not None:
            notes.append(PAID_NOTE if strict else QUOTA_NOTE)
        rich,plain = screen(title,values,subtitle=subtitle,caption=' '.join(notes))
        rows = [[('Расход по заказам',f'traffic:orders:{target}:0:month',None),
                 ('Прошлый месяц',f'traffic:prev_member:{target}' if owner else 'traffic:mine:previous',None)]]
        if owner and uid != target:
            rows.append([('Карточка трафера',f'adm:u:{target}',None)])
            if personal:
                rows[-1].insert(0,('Свои прокси','pp:admin',None))
            elif not getattr(self.db,'paid_tokora_only',False):
                rows[-1].insert(0,('Бесплатный доступ',f'traffic:limit:{target}','primary'))
        if not owner and (self.pending_invoice(uid,'proxy') or (allowance is not None and
                self.proxy_payment_available(uid) and self.payment_client())):
            rows.insert(0,[('Пополнить трафик','pay:proxy','success')])
        if personal and not owner:
            rows.append(shop)
        if not owner and purchases:
            rows.insert(0,[('Ожидающие покупки','pay:proxy:waiting','primary')])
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
            if from_reports or (not self.owner(uid) and not getattr(self,'proxy_source_selected',lambda _uid:True)(uid)):
                action=f'traffic:report:task:{order["task_id"]}:{page}:{period}:{"usage" if largest else "date"}'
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
        blocker=''
        manual=0
        try:
            manual=await verify_shared_proxy_inventory(self.api)
        except ProxySaleInventoryError as exc:
            blocker=str(exc)
        except ApiError:
            blocker='Не удалось проверить режим кабинета. Проверь ключ и права доступа.'
        if not blocker and not getattr(self,'cabinet_dispatch_allowed',lambda:True)():
            blocker='Не удалось подтвердить, что ключи подключены к разным кабинетам. Проверь подключение.'
        capacity,committed=await self.shared_proxy_stock()
        waiting,count=self.proxy_waiting_totals()
        values=[('Запас с учётом недавнего расхода',format_proxy_bytes(capacity)),
                ('Выдано траферам',format_proxy_bytes(committed)),
                ('Ожидающие покупки',f'{count} · {format_proxy_bytes(waiting)}')]
        if blocker:
            values.insert(0,('Выдача','Заблокирована'))
        elif capacity is not None:
            if capacity<committed+waiting:
                values.append(('Минимум к пополнению',proxy_refill_amount(committed+waiting-capacity)))
            else:
                values.append(('Свободно сверх оплаченного',format_proxy_bytes(capacity-committed-waiting)))
        subtitle=('Не удалось подтвердить запас и режим кабинета.' if capacity is None else
                  'Требуется пополнение' if capacity<committed+waiting else '')
        if manual and not blocker:
            values.append(('Прокси, добавленные вручную',manual))
        rich,plain=screen('Общий запас прокси',values,subtitle=blocker or subtitle,
            caption='Оплаченные остатки включают пакеты, которые траферы ещё не израсходовали.')
        await self.tg.rich(uid,rich,plain,keyboard([('Проверить пополнение','traffic:stock:check','primary')],
              [('Ожидающие покупки','traffic:fulfill:0',None)],
              [('↶ Трафик команды','traffic:admin:0',None)]))

    async def proxy_fulfillment_screen(self, uid, page):
        rows = self.db.conn.execute("""SELECT f.client_id,f.state,p.user_id,p.proxy_bytes,p.amount
            FROM proxy_fulfillments f JOIN payment_invoices p USING(client_id)
            WHERE f.state IN ('waiting','refund_requested') ORDER BY p.paid_at,p.rowid LIMIT 9 OFFSET ?""",(page*8,)).fetchall()
        values = []
        buttons = []
        for row in rows[:8]:
            label = self._member_label(row['user_id'])
            values.append((label,format_proxy_bytes(row['proxy_bytes']) + ' · ' +
                           ('Запрошен возврат' if row['state']=='refund_requested' else 'Ждёт пополнения')))
            if row['state']=='refund_requested':
                buttons.append([(f'Возврат · {label[:24]} · №{row["client_id"][-6:]}',f'traffic:refund:{row["client_id"]}',None)])
        rich,plain = screen('Ожидающие покупки',values,subtitle='' if rows else 'Заявок нет.')
        await self.tg.rich(uid,rich,plain,keyboard(*buttons,pagination('traffic:fulfill:',page,len(rows)>8),
            [('Проверить пополнение','traffic:stock:check','primary'),('Назад','traffic:stock',None)]))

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
        strict = getattr(self.db,'paid_tokora_only',False)
        notify = self.db.conn.execute("SELECT value FROM metadata WHERE key='proxy_notify_all'").fetchone()
        always = bool(notify and notify[0]=='1')
        values = [('Лимит по умолчанию','Только купленные ГБ' if strict else allowance_text(cfg['default_limit'])),
                  ('Цена за 1 ГБ',cfg['price_gb']+' USDT' if cfg['price_gb'] else 'Не задана'),
                  ('Продажа пакетов','Включена' if enabled else 'Выключена')]
        rich,plain = screen('Лимиты и цены',values,caption='Общий пакет прокси пополняется отдельно. '+(PAID_NOTE if strict else QUOTA_NOTE))
        await self.tg.rich(uid,rich,plain,keyboard(
            [('Лимит по умолчанию','traffic:limit:default','primary')] if not strict else [],
            [('Цена за 1 ГБ','traffic:price',None)],
            *[[(f'{gb} ГБ · {prices[gb]} USDT' if gb in prices else f'{gb} ГБ · скрыт',f'traffic:pack:{gb}',None)] for gb in TOKORA_PACKS],
            [('Уведомлять при дефиците' if always else 'Уведомлять о каждой покупке',f'traffic:notify:{int(not always)}',None)],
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
        if action == 'traffic:stock:check':
            await self.reconcile_proxy_purchases()
            await self.notify_proxy_sales()
            return await self.proxy_stock_screen(uid)
        if action == 'traffic:stock':
            return await self.proxy_stock_screen(uid)
        if action in ('traffic:notify:0','traffic:notify:1'):
            self.db.conn.execute("INSERT OR REPLACE INTO metadata VALUES ('proxy_notify_all',?)",(action[-1],))
            return await self.proxy_traffic_settings(uid)
        if match := re.fullmatch(r'traffic:fulfill:([0-9]{1,6})',action):
            return await self.proxy_fulfillment_screen(uid,int(match[1]))
        if match := re.fullmatch(r'traffic:(refund|refunded):(px_[0-9a-f]{32})',action):
            cid=match[2]
            row=self.db.conn.execute("""SELECT p.user_id,p.amount,p.paid_at FROM proxy_fulfillments f
                JOIN payment_invoices p USING(client_id) WHERE f.client_id=? AND f.state='refund_requested'""",(cid,)).fetchone()
            if not row:
                return await self.proxy_fulfillment_screen(uid,0)
            if match[1]=='refunded':
                changed=self.db.conn.execute("""UPDATE proxy_fulfillments SET state='refunded'
                    WHERE client_id=? AND state='refund_requested'""",(cid,)).rowcount
                if changed:
                    self.db.log(uid,'tokora_refund_confirmed',cid)
                return await self.proxy_fulfillment_screen(uid,0)
            rich,plain=screen('Возврат за обычные прокси',[
                ('Покупатель',self._member_label(row['user_id'])),('Оплачено',row['amount']+' USDT'),('Счёт',cid)],
                caption='Оформи возврат отдельно и отметь его здесь после фактического перевода.')
            return await self.tg.rich(uid,rich,plain,keyboard(
                [('Возврат уже отправлен',f'traffic:refunded:{cid}','danger')],[('Назад','traffic:fulfill:0',None)]))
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
                    if not getattr(self,'cabinet_dispatch_allowed',lambda:True)():
                        raise ProxySaleInventoryError('Не удалось подтвердить подключение кабинета. Проверь ключи.')
                    await verify_shared_proxy_inventory(self.api)
                except ApiError as exc:
                    return await self.say(uid,'<b>Не удалось проверить прокси для продажи</b>\n\n'
                                          +self.account_error_message(uid,exc),back)
                except ProxySaleInventoryError as exc:
                    capacity,_=await self.shared_proxy_stock()
                    values=[('Причина',str(exc)),('Доступный пакетный трафик',format_proxy_bytes(capacity))]
                    rich,plain=screen('Продажа пакетов не включена',values,
                        caption='Проверь подключение пакетных прокси и повтори проверку.')
                    return await self.tg.rich(uid,rich,plain,keyboard(
                        [('Кабинеты и ключи','ws:menu',None),('Общий запас','traffic:stock',None)],
                        [('Проверить снова','traffic:sales:1','primary')],[('↶ Лимиты и цены','traffic:settings',None)]))
                capacity,_=await self.shared_proxy_stock()
                if capacity is None:
                    return await self.say(uid,'Не удалось прочитать остаток Tokora. Проверь доступ к общему запасу и попробуй снова.',back)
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
        if match := re.fullmatch(r'traffic:pack:(1|3|5|10|15)',action):
            self.db.save_draft(uid,'traffic_setting','pack',{'gb':int(match[1])})
            return await self.say(uid,f'Введи цену за пакет {match[1]} ГБ в USDT. Ноль скрывает пакет. '
                                  'Введи «общая», чтобы считать цену по ГБ.',back)
        if match := re.fullmatch(r'traffic:limit:(default|[1-9][0-9]{0,18})(?::(unlimited|paid|default))?',action):
            if getattr(self.db,'paid_tokora_only',False):
                return await self.proxy_traffic_settings(uid)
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
                if gb not in TOKORA_PACKS:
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
