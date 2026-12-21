import asyncio
import json
from html.parser import HTMLParser
from types import SimpleNamespace

import pytest

from proxima_bot.api import ApiError, TaskSlotAvailability, TaskSlotCapacity, TelegramError
from proxima_bot.bot import MAIN_MENU_TEXT
from proxima_bot.catalog import MODES, OWNER_ONLY
from proxima_bot.db import QUEUED_POOL_CHANGE, local_day_start, now
from proxima_bot.proxy_traffic import LITE_EXHAUSTED
from proxima_bot.rich_ui import button_row, screen
from proxima_bot.order_templates import template_screen
from test_extended import approved_order_data, new_app, seed_approved_template
from test_guided_order_form import click, options
from test_order_flows import COMMENT, SCENARIOS
from test_release_flows import TelegramTransport


class NativeRich(HTMLParser):
    """Validate the documented subset used by these screens, including callbacks."""
    allowed={'h2','h3','p','b','i','pre','code','footer','br','hr','table','caption','tr','td','th',
             'details','summary','tg-button-row','tg-button','tg-time','ul','li','ol','blockquote','a',
             'img','video'}

    def __init__(self):
        super().__init__()
        self.stack=[]
        self.callbacks=set()
        self.headings=0
        self.row_buttons=[]
        self.table_cols=[]
        self.has_content=[]

    def _mark_content(self):
        for i in range(len(self.has_content)):
            self.has_content[i]=True

    def handle_entityref(self, name):
        self._mark_content()

    def handle_charref(self, name):
        self._mark_content()

    def handle_data(self, data):
        if data.strip():
            self._mark_content()

    def handle_starttag(self, tag, attrs):
        assert tag in self.allowed, tag
        attrs=dict(attrs)
        assert not any(key.startswith('on') or key in ('class','id') for key in attrs)
        if tag!='tg-button':assert 'style' not in attrs
        if tag=='h2':self.headings+=1
        if tag in ('img','video'):self._mark_content()
        if tag=='table':self.table_cols.append([])
        if tag=='tr' and self.table_cols:self.table_cols[-1].append(0)
        if tag in ('td','th') and self.table_cols:self.table_cols[-1][-1]+=int(attrs.get('colspan',1))
        if tag=='tg-button-row':self.row_buttons.append(0)
        if tag=='tg-button':
            assert attrs['type']=='callback_data'
            assert attrs.get('style') in (None,'primary','success','danger','link')
            assert 1<=len(attrs['data'].encode('utf-8'))<=64
            self.callbacks.add(attrs['data'])
            if self.row_buttons:self.row_buttons[-1]+=1
        if tag not in ('br','hr','img'):
            self.stack.append(tag)
            self.has_content.append(False)

    def handle_endtag(self, tag):
        if tag in ('br','hr','img'):return
        assert self.stack.pop()==tag
        non_empty=self.has_content.pop()
        if tag=='tg-button-row':assert 1<=self.row_buttons.pop()<=8
        if tag=='table':
            cols=self.table_cols.pop()
            assert cols and max(cols)<=20 and len(set(cols))==1, cols
        if tag in ('h2','h3','p','footer','summary','details','blockquote','tg-button','td','th','caption'):
            assert non_empty, f'empty <{tag}>'

    def handle_startendtag(self, tag, attrs):
        self.handle_starttag(tag, attrs)
        self.handle_endtag(tag)


def validate_rich(payload):
    parser=NativeRich()
    body=payload['rich_message']['html']
    parser.feed(body)
    assert not parser.stack
    assert parser.headings==1
    assert len(body)<32768
    assert set(payload['rich_message'])=={'html','skip_entity_detection'}
    return parser.callbacks|keyboard_callbacks(payload)


def keyboard_callbacks(payload):
    return {button['callback_data'] for row in payload.get('reply_markup',{}).get('inline_keyboard',[])
            for button in row if 'callback_data' in button}


@pytest.mark.parametrize('rich',[True,False])
def test_home_preserves_order_draft_through_settings_and_requires_explicit_resume(rich):
    async def run():
        app=new_app()
        try:
            app.tg=TelegramTransport(rich)
            actions=validate_rich if rich else keyboard_callbacks
            await app.begin(7,'fetch',auto_name=True)
            draft=app.db.draft(7)
            await app.callback(7,{'data':'defaults:edit:fetch_count'})
            await app.input_draft(7,'25')
            assert app.saved_order_defaults(7)['fetch_count']==25
            await app.handle({'message':{'text':MAIN_MENU_TEXT,'chat':{'type':'private','id':7},'from':{'id':7}}})
            assert app.db.draft(7)['mode']=='suspended_order'
            payload = app.tg.calls[-1][1]
            assert {'wiz_continue','create'}<=actions(payload)
            rows=payload['reply_markup']['inline_keyboard']
            assert [button['callback_data'] for button in rows[0]] == ['create']
            assert [button['callback_data'] for button in rows[5]] == ['wiz_continue']
            await app.input_draft(7,'Этот текст не относится к заказу')
            assert app.db.draft(7)['mode']=='suspended_order'
            await app.callback(7,{'data':'wiz_continue'})
            restored=app.db.draft(7)
            assert (restored['mode'],restored['step'],restored['data'])==(draft['mode'],draft['step'],draft['data'])
            await app.callback(7,{'data':'home'})
            assert app.db.draft(7)['mode']=='suspended_order'
            await app.command(7,'/cancel')
            assert app.db.draft(7) is None
        finally:
            app.db.close()
    asyncio.run(run())


def test_schedule_finds_older_future_orders_and_keeps_other_users_orders_private():
    async def run():
        app=new_app()
        try:
            app.tg=TelegramTransport(True)
            fire_at=now()+3600
            schedule=app.db.queue_task(7,'Запланирован раньше','fetch',{'assets':{'accountIds':['acc7']}},fire_at=fire_at)
            other=app.db.queue_task(8,'Чужой заказ','fetch',{'assets':{'accountIds':['acc8']}},fire_at=fire_at)
            for index in range(101):
                task_id=app.db.queue_task(7,'Завершённый','fetch',{'assets':{'accountIds':['acc7']}},max_daily=0)
                app.db.transition(task_id,'completed',upstream_id=f'test-finished-{index}')
            await app.callback(7,{'data':'schedules'})
            actions=validate_rich(app.tg.calls[-1][1])
            assert 'task:'+schedule in actions and 'task:'+other not in actions
        finally:
            app.db.close()
    asyncio.run(run())


@pytest.mark.parametrize('rich',[True,False])
def test_local_order_tabs_show_only_matching_orders_of_the_member(rich):
    async def run():
        app=new_app()
        try:
            app.tg=TelegramTransport(rich)
            active=app.db.queue_task(7,'Активный','fetch',{'assets':{'accountIds':['acc7']}})
            finished=app.db.queue_task(7,'Завершённый','fetch',{'assets':{'accountIds':['acc7']}})
            other=app.db.queue_task(8,'Чужой','fetch',{'assets':{'accountIds':['acc8']}})
            app.db.transition(finished,'completed',upstream_id='demo-finished')
            for view,present,absent in [('open',active,finished),('history',finished,active)]:
                await app.callback(7,{'data':f'local_orders:{view}:0'})
                _,payload=app.tg.calls[-1]
                actions=validate_rich(payload) if rich else keyboard_callbacks(payload)
                assert {'task:'+present,'local_orders:all:0','local_orders:open:0','local_orders:history:0'}<=actions
                assert {'task:'+absent,'task:'+other}.isdisjoint(actions)
        finally:
            app.db.close()
    asyncio.run(run())


@pytest.mark.parametrize('rich',[True,False])
def test_home_prioritises_next_action_and_preserves_scoped_navigation(rich):
    async def run():
        app=new_app(media_orders=False)
        try:
            app.tg=TelegramTransport(rich)
            app.cabinet_name='Тест <пула>'
            app.can_switch_cabinet=lambda uid: uid==7
            active=app.db.queue_task(7,'В работе','fetch',{'assets':{'accountIds':['acc7']}})
            app.db.transition(active,'running',upstream_id='own-order')
            app.db.queue_task(7,'Ожидает','fetch',{'assets':{'accountIds':['acc7']}})
            app.db.grant(8,30)
            app.db.queue_task(8,'Чужой','fetch',{'assets':{'accountIds':['acc8']}})

            await app.show_home(7)
            method,payload=app.tg.calls[-1]
            assert method==('sendRichMessage' if rich else 'sendMessage')
            actions=validate_rich(payload) if rich else keyboard_callbacks(payload)
            assert actions=={'create','tasks','accounts','images','proxies','tools','settings','access','ws:menu'}
            body=payload['rich_message']['html'] if rich else payload['text']
            rows=payload['reply_markup']['inline_keyboard']
            assert rows[0]==[{'text':'＋ Новый заказ','callback_data':'create','style':'success'}]
            assert [[button['callback_data'] for button in row] for row in rows[:5]]==[
                ['create'],['proxies','accounts'],['tasks'],['images','tools'],['access','settings']]
            assert 'Тест &lt;пула&gt;' in body and 'Подписка до ' in body
            assert 'Выполняются' in body and 'В очереди' in body and 'На паузе' in body

            app.cabinet_name='Основной'
            await app.show_home(99)
            _,payload=app.tg.calls[-1]
            rows=payload['reply_markup']['inline_keyboard']
            assert [[button['callback_data'] for button in row] for row in rows[:5]]==[
                ['create'],['proxies','accounts'],['bot_tasks:0'],['images','tools'],['access','settings']]
            assert {'admin','templates','tasks','adm:liveq:0'}<=keyboard_callbacks(payload)
            body=payload['rich_message']['html'] if rich else payload['text']
            assert 'Выполняются' in body and 'В очереди' in body and 'На паузе' in body
            assert '𝗣𝗿𝗼𝘅𝗶𝗺𝗮 𝗦𝗼𝗳𝘁' in body and 'Основной' not in body

            app.db.transition(active,'paused',error_code=LITE_EXHAUSTED)
            await app.show_home(7)
            _,payload=app.tg.calls[-1]
            body=payload['rich_message']['html'] if rich else payload['text']
            assert ('<td>Выполняются</td><td>0' if rich else 'Выполняются · <b>0') in body
            assert ('<td>На паузе</td><td>1' if rich else 'На паузе · <b>1') in body
            assert f'task:{active}' in keyboard_callbacks(payload)

            app.db.grant(10,30)
            await app.show_home(10)
            _,payload=app.tg.calls[-1]
            assert [[button['callback_data'] for button in row] for row in payload['reply_markup']['inline_keyboard'][:5]]==[
                ['create'],['proxies','accounts'],['tasks'],['images','tools'],['access','settings']]
            assert 'acctimp:self' in keyboard_callbacks(payload)

            await app.show_home(11)
            _,payload=app.tg.calls[-1]
            assert [[button['callback_data'] for button in row] for row in payload['reply_markup']['inline_keyboard'][:5]]==[
                ['create'],['proxies','accounts'],['tasks'],['images','tools'],['access','settings']]
            assert 'admin' not in keyboard_callbacks(payload)
        finally:app.db.close()
    asyncio.run(run())


def test_orders_accounts_and_admin_keep_the_same_actions_in_both_message_formats():
    async def run():
        app=new_app(media_orders=False)
        tid=app.db.queue_task(7,'Заказ <для списка>','fetch',{'assets':{'accountIds':['acc7']}})
        upstream='remote-'+'a'*90
        app.db.transition(tid,'running',upstream_id=upstream)

        async def task_page(*args):
            return {'items':[{'id':upstream,'name':'Заказ <для списка>','kind':'fetch','state':'running'}],
                    'more':False,'total':1}
        async def assigned(ids):
            return {'acc7':{'accountId':'acc7','status':'active','profile':{'username':'demo_user'}}}
        app.api.task_page=task_page
        app.assigned_accounts=assigned
        app.payment_client=lambda:SimpleNamespace(testnet=False)
        app.db.conn.execute("UPDATE payment_config SET enabled=1,application_id='merchant'")
        app.db.conn.execute("INSERT INTO payment_prices VALUES (3,'9')")
        invoice=app.reserve_invoice(7,3,app.payment_client())
        screens=(('tasks',7,{'task:'+tid,'create','home'}),
                 ('tasks',99,{'tasks_active:0','adm:jobs:all:0','home'}),
                 ('accounts',7,{'acctimp:self','ac:list','home'}),
                 ('admin',99,{'adm:liveq:0','adm:section:billing','adm:section:accounts'}),
                 ('adm:section:billing',99,{'bill:menu','flash:usage:0','admin'}),
                 ('adm:section:accounts',99,{'ac:folders:0','proxies','admin'}),
                 ('pay',7,{'pay:invoice:'+invoice['client_id'],'pay:check:'+invoice['client_id'],'access'}))
        try:
            for action,uid,expected in screens:
                actions=[]
                for support in (True,False):
                    app.tg=TelegramTransport(support)
                    await app.callback(uid,{'data':action})
                    _,payload=app.tg.calls[-1]
                    outer=keyboard_callbacks(payload)
                    actions.append(validate_rich(payload) if support else outer)
                    if support and action=='tasks':
                        html=payload['rich_message']['html']
                        assert '<hr><h3>Заказ &lt;для списка&gt;</h3>' in html
                        assert html.index('Заказ &lt;для списка&gt;')<html.index('В работе',html.index('<hr>'))<html.index('Открыть заказ')
                        assert all(not route.startswith(('task:','route:')) for route in outer)
                    if action=='pay':
                        body=payload['rich_message']['html'] if support else payload['text']
                        assert 'открытый счёт' in body and '9 USDT' in body
                assert actions[0]==actions[1] and expected<=actions[1]
        finally:app.db.close()

    asyncio.run(run())


@pytest.mark.parametrize('supports_rich',[True,False])
def test_admin_attention_filters_orders_and_keeps_normal_queue_out(supports_rich):
    async def run():
        app=new_app()
        try:
            app.tg=TelegramTransport(supports_rich)
            actions=validate_rich if supports_rich else keyboard_callbacks
            orders={}
            for label in ('pool','blocked','reconcile','failed','old','normal'):
                orders[label]=app.db.queue_task(7,label,'fetch',{'assets':{'accountIds':['acc7']}},max_open=8)
            app.db.transition(orders['pool'],'queued',error_code=QUEUED_POOL_CHANGE)
            app.db.transition(orders['blocked'],'queued',error_code='shared_proxy_stock_empty')
            app.db.transition(orders['reconcile'],'reconcile',error_code='reconcile_review')
            app.db.transition(orders['failed'],'failed',error_code='execution_failed')
            app.db.transition(orders['old'],'failed',error_code='execution_failed')
            app.db.conn.execute('UPDATE tasks SET updated_at=? WHERE task_id=?',
                (local_day_start(now(),app.cfg.timezone_name)-1,orders['old']))
            app.db.save_template(7,'Готовые тексты','publish',{'draft':{'comments':['Текст']}})
            await app.callback(7,{'data':'adm:attention'})
            assert not app.tg.calls
            await app.admin_dashboard(99)
            _,payload=app.tg.calls[-1]
            assert {'adm:attention','adm:readiness','adm:section:orders'}<=actions(payload)
            key='rich_message' if supports_rich else 'text'
            body=payload[key]['html'] if supports_rich else payload[key]
            assert 'Требуют внимания' in str(payload) and 'Ошибки сегодня 1' in body
            await app.callback(99,{'data':'adm:section:orders'})
            assert {'analysis','adm:parallel','tr:list:0'}<=actions(app.tg.calls[-1][1])
            await app.callback(99,{'data':'adm:attention'})
            _,payload=app.tg.calls[-1]
            assert 'tr:list:0' in actions(payload)
            for name in ('pool','blocked','reconcile','failed'):
                route=f'adm:attention:{name}:0'
                await app.callback(99,{'data':route})
                _,payload=app.tg.calls[-1]
                links={value for value in actions(payload) if value.startswith('adm:job:')}
                assert links=={'adm:job:'+orders[name]}
                assert 'adm:attention' in actions(payload)
        finally:
            app.db.close()
    asyncio.run(run())


@pytest.mark.parametrize('supports_rich',[True,False])
def test_readiness_checks_api_for_owner_and_preserves_partial_results(supports_rich):
    async def run():
        app=new_app()
        calls=[]
        async def provider(method,path,**kwargs):
            assert method=='GET'
            calls.append(path)
            if path=='/v1/accounts':return {'total':12}
            if path=='/v1/proxies/balance':
                return {'status':'exhausted','hasPackage':True,'remainingBytes':0}
            raise AssertionError(path)
        async def slots(background=False):
            if broken:raise ApiError('connection_unavailable')
            cap=TaskSlotCapacity(5,1,4)
            return TaskSlotAvailability(cap,cap,4,'')
        try:
            app.tg=TelegramTransport(supports_rich)
            app.api.call=provider
            app.api.task_slots=slots
            await app.callback(7,{'data':'adm:readiness'})
            assert not calls and not app.tg.calls
            for broken in (False,True):
                await app.callback(99,{'data':'adm:readiness'})
                _,payload=app.tg.calls[-1]
                body=payload['rich_message']['html'] if supports_rich else payload['text']
                assert 'Общий пакет исчерпан' in body
                assert ('Данные недоступны' if broken else '4 свободно') in body
                assert 'Рабочие по сводке' in body and '12' in body
                actions=validate_rich(payload) if supports_rich else keyboard_callbacks(payload)
                assert {'adm:liveq:0','traffic:stock','adm:users:all:0','ac:health'}<=actions
            assert calls.count('/v1/accounts')==calls.count('/v1/proxies/balance')==2
        finally:
            app.db.close()
    asyncio.run(run())


def test_admin_invoice_views_separate_real_waiting_paid_and_test_records():
    async def run():
        app=new_app()
        timestamp=now()
        try:
            app.tg=TelegramTransport(True)
            app.db.conn.executemany('''INSERT INTO payment_invoices
                (client_id,user_id,days,amount,testnet,application_id,state,created_at,checked_at,paid_at,received)
                VALUES (?,7,3,?,?,'merchant',?,?,?,?,?)''',[
                ('waiting','7',0,'open',timestamp,timestamp,None,None),
                ('received','9',0,'paid',timestamp,timestamp,timestamp,'8.5'),
                ('testing','3',1,'paid',timestamp,timestamp,timestamp,'2.8'),
            ])
            await app.callback(7,{'data':'bill:invoices:open:0'})
            assert not app.tg.calls
            for state,shown,absent in (('open','7 USDT','8.5 USDT'),('paid','8.5 USDT','7 USDT'),('test','2.8 USDT','8.5 USDT')):
                await app.callback(99,{'data':f'bill:invoices:{state}:0'})
                _,payload=app.tg.calls[-1]
                assert {'adm:u:7','bill:menu'}<=validate_rich(payload)
                body=payload['rich_message']['html']
                assert shown in body and absent not in body
        finally:
            app.db.close()
    asyncio.run(run())


def test_live_local_order_does_not_overwrite_navigation():
    class SlowEditTransport(TelegramTransport):
        def __init__(self):
            super().__init__()
            self.edit_listeners = []
            self.started = asyncio.Event()
            self.release = asyncio.Event()

        async def edit_rich(self, *args):
            self.started.set()
            await self.release.wait()
            return await super().edit_rich(*args)

    async def run():
        app = new_app()
        transport = app.tg = SlowEditTransport()
        running = []
        try:
            order = app.db.queue_task(7, 'Сбор', 'fetch', {'assets': {'accountIds': ['acc7']}})
            await app.task(7, order)
            message_id = app.live_cards.cards[7].message_id
            app.db.transition(order, 'running', upstream_id='order-id')
            refresh = asyncio.create_task(app.live_cards.tick())
            running.append(refresh)
            await asyncio.wait_for(transport.started.wait(), timeout=2)
            token = transport.edit_in_place(7, message_id)
            try:
                navigate = asyncio.create_task(app.callback(7, {'data': 'tasks', 'message': {'message_id': message_id}}))
                running.append(navigate)
                await asyncio.sleep(0)
                assert not navigate.done()
                transport.release.set()
                await asyncio.wait_for(asyncio.gather(refresh, navigate), timeout=2)
            finally:
                transport.reset_edit(token)
            edits = [payload for method, payload in transport.calls if method == 'editMessageText']
            assert len(edits) == 2
            assert 'Мои заказы' in edits[-1]['rich_message']['html']
            assert not app.live_cards.cards
        finally:
            transport.release.set()
            await asyncio.gather(*running, return_exceptions=True)
            app.db.close()

    asyncio.run(run())


@pytest.mark.parametrize('supports_rich',[True,False])
def test_live_order_metrics_stay_visible_after_refresh(supports_rich):
    async def run():
        app=new_app()
        app.tg=TelegramTransport(supports_rich)
        try:
            task_id=app.db.queue_task(7,'Сбор','fetch',{'assets':{'accountIds':['acc7']}})
            app.db.transition(task_id,'running',upstream_id='remote',snapshot={'done':2,'total':10})
            await app.task(7,task_id)
            message_id=app.live_cards.cards[7].message_id
            app.db.transition(task_id,'running',snapshot={'done':5,'total':10})
            await app.live_cards.tick()
            method,payload=app.tg.calls[-1]
            assert method=='editMessageText' and payload['message_id']==message_id
            body=payload['rich_message']['html'] if supports_rich else payload['text']
            assert 'Параметры и статистика' in body and '5 / 10' in body
            assert '<details' not in body and '<blockquote expandable' not in body
        finally:
            app.db.close()
    asyncio.run(run())


@pytest.mark.parametrize('uid', [7,99])
@pytest.mark.parametrize('rich', [True,False])
def test_create_catalog_preserves_all_actions_in_native_and_basic_layouts(uid,rich):
    async def run():
        app=new_app()
        try:
            app.tg=TelegramTransport(rich)
            app.save_wizard_step(uid,'publish','name',{})
            await app.create(uid)
            method,payload=app.tg.calls[-1]
            actions=validate_rich(payload) if rich else keyboard_callbacks(payload)
            assert {item for item in actions if item.startswith('new:')}=={
                'new:'+mode for mode in MODES if uid==99 or mode not in OWNER_ONLY}
            assert {'wiz_continue','templates','home'}<=actions
            if rich:
                body=payload['rich_message']['html']
                assert body.index('wiz_continue') < body.index('new:publish')
            if uid==99:assert {'upload:video','owner_edit:album'}<=actions
            assert method==('sendRichMessage' if rich else 'sendMessage')
        finally:app.db.close()
    asyncio.run(run())


@pytest.mark.parametrize('mode', list(SCENARIOS))
def test_order_volume_and_review_are_valid_native_rich_with_all_editors(mode):
    async def run():
        app=new_app()
        try:
            await options(app,mode)
            app.tg=TelegramTransport()
            await app.show_wizard(7)
            payload=app.tg.calls[-1][1]
            actions=validate_rich(payload)
            token=app.db.draft(7)['data']['wizard_token']
            assert 'wiz:quick:'+token in actions
            assert '<b>Объём</b>' in payload['rich_message']['html']
            await app.callback(7,{'data':'wiz:quick:'+token})
            payload=app.tg.calls[-1][1]
            actions=validate_rich(payload)
            token=app.db.draft(7)['data']['wizard_token']
            assert {'wiz:submit:'+token,'wiz:edit_options:'+token,'wiz:back:'+token}<=actions
            assert '<b>Проверка</b>' in payload['rich_message']['html']
            assert '10 минут' in payload['rich_message']['html']
        finally:app.db.close()
    asyncio.run(run())


@pytest.mark.parametrize('mode,prefix',[
    ('publish','wiz'),('reply_links','wiz'),('keyword_reply','wiz'),('source_reply','source'),('publish','lt'),
])
@pytest.mark.parametrize('rich',[True,False])
def test_reply_quantity_buttons_are_available_in_both_telegram_layouts(mode,prefix,rich):
    async def run():
        app=new_app()
        try:
            app.tg=TelegramTransport(rich)
            data={'replies':['Ответ'],'options':{'repliesPerComment':20}}
            if mode=='publish':data['comments']=['Текст']
            await app.order_form_field(7,mode,data,'token',prefix=prefix)
            payload=app.tg.calls[-1][1]
            if rich:
                actions=validate_rich(payload)
                assert '✓ 20' in payload['rich_message']['html']
                verb='pick_repliesPerComment_'
            else:
                assert prefix+':form_repliesPerComment:token' in keyboard_callbacks(payload)
                await app.order_form_field(7,mode,{**data,'form_field':'repliesPerComment'},'token',prefix=prefix)
                actions=keyboard_callbacks(app.tg.calls[-1][1])
                verb='value_'
            assert {f'{prefix}:{verb}{n}:token' for n in (2,3,5,15,20,30,40)}<=actions
            assert (f'{prefix}:{verb}0:token' in actions)==(mode=='publish')
        finally:app.db.close()
    asyncio.run(run())


def test_reply_presets_respect_cabinet_limit_and_persist_as_personal_default():
    async def run():
        app=new_app()
        try:
            app.db.set_order_volume_cap(99,'repliesPerComment',20)
            await app.callback(7,{'data':'defaults:edit:repliesPerComment'})
            keys=keyboard_callbacks({'reply_markup':app.tg.out[-1][2]})
            assert 'defaults:set:repliesPerComment:20' in keys
            assert 'defaults:set:repliesPerComment:30' not in keys
            await app.callback(7,{'data':'defaults:set:repliesPerComment:20'})
            await options(app,'reply_links')
            assert app.saved_order_defaults(7)['repliesPerComment']==20
            app.tg=TelegramTransport()
            await app.show_wizard(7)
            actions=validate_rich(app.tg.calls[-1][1])
            assert not any('pick_repliesPerComment_40:' in key for key in actions)
            pick=next(key for key in actions if 'pick_repliesPerComment_15:' in key)
            await app.callback(7,{'data':pick})
            assert app.db.draft(7)['data']['options']['repliesPerComment']==15
        finally:app.db.close()
    asyncio.run(run())


@pytest.mark.parametrize('rich', [True,False])
def test_scheduled_order_keeps_launch_notice_and_actions_in_both_layouts(rich):
    async def run():
        app=new_app()
        try:
            fire_at=now()+3600
            app.save_wizard_step(7,'publish','review',approved_order_data(app,7,'publish',{
                'name':'Запланированный заказ','videos':['7420000000000000000'],
                'comments':['Текст'],'fire_at':fire_at,
            }))
            app.tg=TelegramTransport(rich)
            await app.preview(7)
            payload=app.tg.calls[-1][1]
            actions=validate_rich(payload) if rich else keyboard_callbacks(payload)
            text=payload['rich_message']['html'] if rich else payload['text']
            assert text.index('Запуск очереди приостановлен') < text.index('Вид заказа')
            assert 'не раньше' in text and app.format_date(fire_at) in text
            assert (f'<tg-time unix="{fire_at}" format="dt">' in text)==rich
            submit=next(action for action in actions if action.startswith('wiz:submit:'))
            await app.callback(7,{'data':submit})
            task,=app.db.recent_tasks(7)
            assert task['fire_at']==fire_at
            card,plain,_=app.render_task(task)
            assert f'<tg-time unix="{fire_at}"' in card
            assert all(view.index('Запуск приостановлен') < view.index('Вид заказа') for view in (card,plain))
            assert 'Ожидание свободной очереди' not in card
            earlier=app.db.queue_task(7,'Более ранний заказ','fetch',{'assets':{'accountIds':['acc7']}},fire_at=fire_at-1800)
            await app.schedules(7)
            payload=app.tg.calls[-1][1]
            actions=validate_rich(payload) if rich else keyboard_callbacks(payload)
            text=payload['rich_message']['html'] if rich else payload['text']
            assert text.index('Более ранний заказ') < text.index('Запланированный заказ')
            assert {'task:'+earlier,'task:'+task['task_id']}<=actions
        finally:app.db.close()
    asyncio.run(run())


@pytest.mark.parametrize('rich', [True,False])
def test_template_list_keeps_navigation_and_escaped_names(rich):
    async def run():
        app=new_app()
        try:
            tids=[seed_approved_template(app,7,'Название <>& '+str(i),'publish',{'draft':{'replies':['Ответ']}}) for i in range(12)]
            tids=[item['template_id'] for item in app.db.templates(7)]
            app.tg=TelegramTransport(rich)
            await app.templates(7)
            payload=app.tg.calls[-1][1]
            actions=validate_rich(payload) if rich else keyboard_callbacks(payload)
            assert {'tpl:'+tid for tid in tids[:10]}<=actions
            assert not {'tpl:'+tid for tid in tids[10:]}&actions
            assert {'templates_page:1','tpl_new','create','home'}<=actions
            body=payload['rich_message']['html'] if rich else payload['text']
            assert 'Название &lt;&gt;&amp;' in body
        finally:app.db.close()
    asyncio.run(run())


@pytest.mark.parametrize('rich',[True,False])
def test_reply_template_picker_and_preview_show_only_applicable_texts(rich):
    async def run():
        app=new_app()
        try:
            tid=seed_approved_template(app,7,'Варианты <>&','publish',{'draft':{
                'comments':['Главный текст'], 'replies':['Ответ <первый>','Ответ второй'],
            }})
            app.tg=TelegramTransport(rich)
            app.save_wizard_step(7,'source_reply','replies',{'source_task':'source','target_count':10})
            token=app.db.draft(7)['data']['wizard_token']
            await app.source_reply_field(7)
            _,payload=app.tg.calls[-1]
            actions=validate_rich(payload) if rich else keyboard_callbacks(payload)
            preview=f'source:tplpeek_{tid}_0:{token}'
            assert {preview,f'source:tpl_{tid}:{token}:{app.db.template(7,tid)["approved_revision"]}','tpl_new:reply'}<=actions
            await app.callback(7,{'data':preview})
            _,payload=app.tg.calls[-1]
            actions=validate_rich(payload) if rich else keyboard_callbacks(payload)
            body=payload['rich_message']['html'] if rich else payload['text']
            assert 'Главный текст' not in body and 'Ответ &lt;первый&gt;' in body
            assert 'Варианты &lt;&gt;&amp;' in body
            assert any(action.startswith(f'source:tplpick_{tid}_') for action in actions)
            assert app.db.draft(7)['data']['target_count']==10
        finally:
            app.db.close()
    asyncio.run(run())


@pytest.mark.parametrize('likes', [5,10,15,20])
def test_comment_like_presets_create_the_requested_volume_without_typing(likes):
    async def run():
        app=new_app()
        try:
            await app.callback(7,{'data':'new:commentlike'})
            await app.input_draft(7,COMMENT)
            assert app.db.draft(7)['step']=='likes'
            await click(app,'wiz:likes_'+str(likes)+':')
            assert app.db.draft(7)['step']=='options'
            await click(app,'wiz:quick:')
            await click(app,'wiz:submit:')
            assert json.loads(app.db.recent_tasks(7)[0]['payload_json'])['likesPerComment']==likes
        finally:app.db.close()
    asyncio.run(run())


def test_rich_in_place_failure_edits_basic_message_with_every_quantity_control():
    class UnsupportedRich(TelegramTransport):
        def __init__(self):
            super().__init__()
            self.edit_listeners=[]
        async def call(self,method,data,**kwargs):
            if method=='editMessageText' and 'rich_message' in data:
                self.calls.append((method,data))
                raise TelegramError(400,'Rich messages are not supported')
            return await super().call(method,data,**kwargs)
    async def run():
        app=new_app()
        try:
            await options(app,'publish')
            app.tg=UnsupportedRich()
            target=app.tg.edit_in_place(7,901)
            try:await app.show_wizard(7)
            finally:app.tg.reset_edit(target)
            assert [method for method,_ in app.tg.calls]==['editMessageText','editMessageText']
            payload=app.tg.calls[-1][1]
            assert payload['message_id']==901
            assert 'rich_message' not in payload
            assert '50' in payload['text'] and '15' in payload['text']
            assert len([cb for cb in keyboard_callbacks(payload) if cb.startswith('wiz:form_')])==4
        finally:app.db.close()
    asyncio.run(run())


def test_screen_and_buttons_escape_content_and_enforce_documented_callback_bytes():
    rich,plain=screen('Имя <>&', [('Поле','<script>')],stage=2)
    assert '<script>' not in rich and '<script>' not in plain
    assert '&lt;script&gt;' in rich
    assert '&lt;&gt;&amp;' in rich
    assert 'data="&quot;&amp;"' in button_row(('<>&','"&','link'))
    button_row(('64 bytes','я'*32,None))
    with pytest.raises(ValueError):button_row(('66 bytes','я'*33,None))
    with pytest.raises(ValueError):button_row(*[('one','cb',None)]*9)


def test_deferred_template_volume_does_not_advertise_old_cached_settings():
    rich,plain=template_screen('Шаблон','publish',{
        'comments':['Главный'],'replies':['Ответ'], 'options':{'commentsPerVideo':75,'repliesPerComment':5},
        'ask_fields':['options'], 'form_ready':True})
    assert 'Выбор при запуске' in rich and 'Выбор при запуске' in plain
    assert 'Сохранённый объём' not in rich and 'Сохранённый объём' not in plain
    assert '75' not in rich and '75' not in plain


def test_restricted_modes_hide_and_block_member_access_but_keep_owner_access():
    async def run():
        app=new_app()
        app.cfg=type(app.cfg)(**{**app.cfg.__dict__,'restricted_modes':('fetch','feedwarm')})
        try:
            app.tg=TelegramTransport(True)
            await app.show_home(7)
            home_actions=validate_rich(app.tg.calls[-1][1])
            assert {'new:fetch','new:feedwarm','new:commentlike'}.isdisjoint(home_actions)
            assert {'create','tools'}<=home_actions
            await app.tools_menu(7)
            tool_actions=validate_rich(app.tg.calls[-1][1])
            assert {'new:fetch','new:feedwarm'}.isdisjoint(tool_actions)
            assert tool_actions=={'stats','traffic:report','home'}

            await app.create(7)
            create_actions=validate_rich(app.tg.calls[-1][1])
            assert {'new:fetch','new:feedwarm'}.isdisjoint(create_actions)
            assert {'new:publish','new:commentlike','new:usernames'}<=create_actions

            await app.begin(7,'fetch')
            await app.begin(7,'feedwarm')
            assert app.db.draft(7) is None

            await app.template_menu(7)
            tpl_actions=validate_rich(app.tg.calls[-1][1])
            assert {'tpl_new:fetch','tpl_new:feedwarm'}.isdisjoint(tpl_actions)
            await app.edit_local_template(7,'fetch')
            assert app.db.draft(7) is None

            tid=seed_approved_template(app,7,'Старый парсер','fetch',{'draft':{'fetch_count':100}})
            await app.from_template(7,tid)
            assert app.db.draft(7) is None

            job=app.db.queue_task(7,'Старый сбор','fetch',{'assets':{'accountIds':['acc7']},'awemeIds':['7420000000000000000']})
            await app.prepare_copy(7,json.loads(app.db.task(job)['payload_json']),'Копия')
            assert app.db.draft(7) is None

            await app.create(99)
            owner_actions=validate_rich(app.tg.calls[-1][1])
            assert {'new:fetch','new:feedwarm'}<=owner_actions
            await app.begin(99,'fetch')
            assert app.db.draft(99) and app.db.draft(99)['mode']=='fetch'
        finally:app.db.close()
    asyncio.run(run())


def test_execution_phases_dynamic_limit_and_comment_check_note():
    from proxima_bot.presentation import COMMENT_CHECK_NOTE, report_view, task_rich, task_view

    base_task={'task_id':'abc12345','display_name':'Тест','kind':'publish','state':'running',
               'payload_json':json.dumps({'awemeIds':['1','2']}),'snapshot_json':json.dumps({'phase':'prepare','attempts':0}),
               'error_code':'','created_at':1000,'execution_started_at':0}
    prep_card=task_view(base_task)
    prep_rich=task_rich(base_task)
    assert 'Подготовка аккаунтов' in prep_card
    assert 'Подготовка аккаунтов' in prep_rich
    assert '20 минут' in prep_card and '20 минут' in prep_rich
    assert 'с запуска' in prep_card
    assert 'Публикации начались' not in prep_card
    assert COMMENT_CHECK_NOTE in prep_card
    assert COMMENT_CHECK_NOTE in prep_rich.split('<details>')[0]

    pub_task={**base_task,'payload_json':json.dumps({'awemeIds':['1']}),
              'snapshot_json':json.dumps({'phase':'publish','attempts':2,'published':1}),'execution_started_at':1100}
    pub_card=task_view(pub_task)
    pub_rich=task_rich(pub_task)
    assert 'Публикации начались' in pub_card and 'Публикации начались' in pub_rich
    assert '10 минут' in pub_card and '10 минут' in pub_rich
    report_rich, report_plain = report_view(pub_task, {'comments': {'published': 1, 'attempts': 2}, 'replies': {}})
    assert COMMENT_CHECK_NOTE in report_rich and COMMENT_CHECK_NOTE in report_plain


def test_admin_queue_and_folder_sync_screens_are_valid_native_rich():
    async def run():
        app=new_app()
        app.tg=TelegramTransport(True)
        tid=app.db.queue_task(7,'Заказ <тест>','publish',{'assets':{'accountIds':['acc7']},'awemeIds':['1']})
        app.db.transition(tid,'running',upstream_id='remote1',snapshot={'phase':'prepare','attempts':0})

        async def api_call(method,path,**kwargs):
            if path=='/v1/account-folders':
                return {'available':True,'unassigned':1,'items':[{'id':'1234abcd','name':'Папка <A>','count':2,'active':2}]}
            if method=='GET' and path=='/v1/tasks':
                return {'items':[{'id':'remote1','state':'running'},{'id':'external','state':'paused'},
                                 {'id':'import','state':'running','kind':'import'}],'more':False}
            raise AssertionError(path)

        async def in_folder(fid):
            return {'f1':{'accountId':'f1','status':'active','folderId':fid}}

        app.api.call=api_call
        app.api.accounts_in_folder=in_folder
        try:
            await app.callback(99,{'data':'admin'})
            assert {'adm:liveq:0','adm:section:accounts'}<=validate_rich(app.tg.calls[-1][1])
            await app.callback(99,{'data':'adm:section:accounts'})
            assert 'ac:folders:0' in validate_rich(app.tg.calls[-1][1])
            await app.callback(99,{'data':'adm:liveq:0'})
            q_actions=validate_rich(app.tg.calls[-1][1])
            assert {'adm:lqpause:on',f'adm:job:{tid}'}<=q_actions
            queue_html=app.tg.calls[-1][1]['rich_message']['html']
            assert 'Подготовка' in queue_html
            assert 'Лимит слотов бота · <b>5</b>' in queue_html
            assert 'Занято всего · <b>2</b>' in queue_html and 'Свободно по лимиту · <b>3</b>' in queue_html
            assert 'Другие задачи кабинета · <b>1</b>' in queue_html
            await app.callback(99,{'data':'adm:foldersync:7'})
            fs_actions=validate_rich(app.tg.calls[-1][1])
            assert 'adm:fsp:7:1234abcd' in fs_actions
            await app.callback(99,{'data':'adm:fsp:7:1234abcd'})
            prev_actions=validate_rich(app.tg.calls[-1][1])
            assert {'adm:fsg:7:1234abcd:a','adm:fsg:7:1234abcd:e'}<=prev_actions
            await app.callback(99,{'data':'adm:fsg:7:1234abcd:a'})
            validate_rich(app.tg.calls[-1][1])

            from test_account_import_ui import account_rows, document
            app.tg.fetch_upload=lambda fid,limit: asyncio.sleep(0,(account_rows('one'),'accs.txt'))
            await app.callback(99,{'data':'acctimp:start:7'})
            await app.handle(document('f1'))
            imp_preview=app.tg.calls[-1][1]
            imp_actions=validate_rich(imp_preview)
            folders_cb=next(c for c in imp_actions if c.startswith('acctimp:folders:'))
            await app.callback(99,{'data':folders_cb})
            validate_rich(app.tg.calls[-1][1])
        finally:app.db.close()

    asyncio.run(run())


def test_admin_queue_retains_local_counts_and_order_actions_without_api_or_rich():
    async def run():
        app=new_app()
        app.tg=TelegramTransport(False)

        async def unavailable(method,path,**kwargs):
            assert (method,path)==('GET','/v1/tasks')
            raise ApiError('connection_unavailable',503)

        app.api.call=unavailable
        try:
            payload={'assets':{'accountIds':['acc7']}}
            running=app.db.queue_task(7,'Текущий заказ','fetch',payload)
            waiting=app.db.queue_task(7,'Тот же пул','fetch',payload)
            app.db.transition(running,'running',upstream_id='remote1')
            await app.callback(99,{'data':'adm:liveq:0'})
            method,response=app.tg.calls[-1]
            assert method=='sendMessage'
            assert {'adm:liveq:0','adm:lqpause:on',f'adm:job:{running}',f'adm:job:{waiting}'}<=keyboard_callbacks(response)
            assert 'Показаны только заказы бота' in response['text']
            assert 'Занято заказами бота · <b>1</b>' in response['text']
            assert 'Ожидают запуска · <b>1</b>' in response['text']
            assert 'Свободно по лимиту' not in response['text']
            assert '\nВ очереди' in response['text']
            assert 'Ждёт освобождения аккаунтов' not in response['text']
        finally:app.db.close()

    asyncio.run(run())


def test_all_creation_screens_use_structured_tables_callouts_and_clean_icons():
    from proxima_bot.operations import load_spec
    from proxima_bot.presentation import button_text
    from test_api_coverage import sample
    from test_order_flows import OrderProvider

    assert button_text('💳 Пополнить баланс') == '💳 Пополнить баланс'
    assert button_text('↻ Проверить API') == '↻ Проверить API'
    assert button_text('Аккаунты') == '◇ Аккаунты'

    def _find_cb(payload: dict, prefix: str) -> str:
        cbs = validate_rich(payload) if 'rich_message' in payload else keyboard_callbacks(payload)
        return next(c for c in cbs if c.startswith(prefix))

    async def run():
        app = new_app()
        app.api = OrderProvider()
        tid = seed_approved_template(app, 7, 'Готовые', 'publish', {'draft': {'comments': ['Главный'], 'replies': ['Ответ']}})
        try:
            for rich in (True, False):
                app.tg = TelegramTransport(rich)
                # 1. Commentlike Soft intro (from user screenshot)
                await app.begin(7, 'commentlike', auto_name=True)
                payload = app.tg.calls[-1][1]
                body = payload['rich_message']['html'] if rich else payload['text']
                if rich:
                    validate_rich(payload)
                    assert '<table' in body and '<blockquote>' in body
                else:
                    assert ('├' in body or '└' in body) and '<blockquote>' in body
                assert 'До 100 лайков на комментарий' in body

                # 2. Publish with selected template -> videos step -> options -> form field -> preview
                await app.begin(7, 'publish')
                await app.callback(7, {'data': _find_cb(app.tg.calls[-1][1], f'wiz:tpl_{tid}:')})
                body_vid = app.tg.calls[-1][1]['rich_message']['html'] if rich else app.tg.calls[-1][1]['text']
                assert ('<table' in body_vid and '<blockquote>' in body_vid) if rich else (('├' in body_vid or '└' in body_vid) and '<blockquote>' in body_vid)
                assert 'Шаблон ·' in body_vid

                await app.input_draft(7, 'https://www.tiktok.com/@a/video/7400000000000000001')
                if rich:
                    validate_rich(app.tg.calls[-1][1])
                await app.callback(7, {'data': _find_cb(app.tg.calls[-1][1], 'wiz:form_commentsPerVideo:')})
                body_f = app.tg.calls[-1][1]['rich_message']['html'] if rich else app.tg.calls[-1][1]['text']
                assert ('<table' in body_f) if rich else ('├' in body_f or '└' in body_f)
                await app.input_draft(7, '5')
                await app.callback(7, {'data': _find_cb(app.tg.calls[-1][1], 'wiz:quick:')})
                body_prev = app.tg.calls[-1][1]['rich_message']['html'] if rich else app.tg.calls[-1][1]['text']
                assert 'Основные параметры' in body_prev and 'Объём и план' in body_prev
                if rich:
                    validate_rich(app.tg.calls[-1][1])
                    assert body_prev.count('<table') >= 2

                # 3. Template creation step + review
                await app.edit_local_template(7, 'full')
                await app.local_template_input(7, 'Чистый шаблон')
                body_tpl_step = app.tg.calls[-1][1]['rich_message']['html'] if rich else app.tg.calls[-1][1]['text']
                assert '<blockquote>' in body_tpl_step
                await app.local_template_input(7, 'Первый вариант')
                await app.local_template_input(7, 'Второй вариант')
                body_tpl_rev = app.tg.calls[-1][1]['rich_message']['html'] if rich else app.tg.calls[-1][1]['text']
                assert ('<table' in body_tpl_rev) if rich else ('├' in body_tpl_rev or '└' in body_tpl_rev)

                # 4. Media order screen & field editor (owner)
                settings = sample(load_spec()['components']['schemas']['PostSettings'])
                app.db.save_draft(99, 'media_order', 'review', {
                    'token': 't1', 'id': 'm1', 'name': 'Пост 1', 'kind': 'video',
                    'settings': settings, 'patch': {},
                })
                await app.media_order_screen(99)
                body_mo = app.tg.calls[-1][1]['rich_message']['html'] if rich else app.tg.calls[-1][1]['text']
                assert ('<table' in body_mo) if rich else ('├' in body_mo or '└' in body_mo)
                if rich:
                    validate_rich(app.tg.calls[-1][1])

                # 5. Source reply target_count step
                app.save_wizard_step(7, 'source_reply', 'target_count', {'source_task': 't_src', 'target_count': 25})
                await app.source_reply_field(7)
                body_sr = app.tg.calls[-1][1]['rich_message']['html'] if rich else app.tg.calls[-1][1]['text']
                assert ('<table' in body_sr and '<blockquote>' in body_sr) if rich else (('├' in body_sr or '└' in body_sr) and '<blockquote>' in body_sr)

                # 6. Proxima Likes step screens never leave empty table cells when optional state is absent
                if rich:
                    from proxima_bot.rich_ui import grid_block, kv_block
                    kv_r, _ = kv_block('Тест', ('Поле', 'Значение'), [('Пусто', ''), ('Нет', None)])
                    gd_r, _ = grid_block('Сетка', ('A', 'B'), [('', None)])
                    validate_rich({'rich_message': {'html': f'<h2>T</h2>{kv_r}{gd_r}', 'skip_entity_detection': True}})
                    assert '<td>—</td>' in kv_r and '<td></td>' not in kv_r and '<td></td>' not in gd_r

                    app.likes_store.save_form(7, 'main', canonical_video_id='', video_url='', normalized_username='', display_username='', quantity=None)
                    await app.likes_ui.show_step(7, 'username')
                    validate_rich(app.tg.calls[-1][1])
                    await app.likes_ui.show_step(7, 'qty')
                    validate_rich(app.tg.calls[-1][1])
        finally:
            app.db.close()

    asyncio.run(run())
