"""Private diagnostics through the production cabinet and Telegram routing."""
import asyncio
from contextlib import suppress
import json
import pytest

from proxima_bot.advanced_db import ExtendedStore
from proxima_bot.api import ApiError, Telegram
from proxima_bot.config import Config
from proxima_bot.extended import export_csv_row
from proxima_bot.presentation import keyboard
from proxima_bot.rich_ui import button_row
from proxima_bot.workspace_app import WorkspaceApp
from proxima_bot.workspace_api import CabinetAPI
from test_transport_and_routes import Response, Session
from test_workspaces import Transport, query


OWNER, MEMBER = 99, 7


class AlertTransport(Transport):
    def __init__(self):
        super().__init__()
        self.delivered = asyncio.Event()

    async def send(self, uid, text, markup=None):
        result = await super().send(uid,text,markup)
        if uid==OWNER and 'Tokora</b>' in text:
            self.delivered.set()
        return result


def new_workspace(*responses):
    store = ExtendedStore(':memory:')
    store.grant(MEMBER,7)
    store.assign(MEMBER,'member-account')
    app = WorkspaceApp(Config('fake','',OWNER,database_path=':memory:'),store,AlertTransport(),Session(responses))
    cabinet = app.cabinets['main']
    cabinet.api.set_keys({'first':'test-key-private-value'})
    return app,cabinet


async def deliver(app):
    task = asyncio.create_task(app.provider_alerts.run())
    try:
        await asyncio.wait_for(app.tg.delivered.wait(),1)
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task


def messages(app, uid):
    return [data for method,data in app.tg.calls if method in ('sendMessage','sendRichMessage','editMessageText')
            and data.get('chat_id')==uid]


def test_member_receives_safe_message_and_owner_receives_api_diagnostics_once():
    async def run():
        trouble = ('Tokora: original <failure> using test-key-private-value\n'
                   'https://name:private-proxy-password@example.invalid/path?secret=hidden\n'
                   'Bearer abcdefghijklmnopqrstuvwxyz\nCookie:\nsecret-multiline-cookie')
        responses = [(403,{'error':{'code':'api_scope_denied','message':trouble,'requestId':request_id},
                           'scope':'tasks:read'}) for request_id in ('provider-first','provider-second')]
        app,_ = new_workspace(*responses)
        try:
            tid=app.db.queue_task(MEMBER,'Сбор','fetch',{'assets':{'accountIds':['member-account']}})
            app.db.transition(tid,'completed',upstream_id='remote-collection')
            for _ in responses:
                await app.handle_chat_update(query(MEMBER,1,'entries:'+tid))
            assert app.provider_alerts.pending.qsize()==1
            assert 'действие сейчас недоступно' in str(messages(app,MEMBER))
            assert all(word not in str(messages(app,MEMBER)) for word in ('Tokora','provider-first','api_scope_denied'))
            await deliver(app)
            notice, = messages(app,OWNER)
            text = notice['text']
            assert all(fragment in text for fragment in (
                'HTTP · 403','api_scope_denied','provider-first','tasks:read',
                'GET /v1/tasks/remote-collection/entries','original &lt;failure&gt;'))
            assert all(secret not in text for secret in (
                'test-key-private-value','private-proxy-password','abcdefghijklmnopqrstuvwxyz','secret-multiline-cookie'))
        finally:
            await app.close()
            app.db.close()

    asyncio.run(run())


def test_recovered_alternative_key_does_not_emit_failure_notice():
    async def run():
        app,cabinet = new_workspace((403,{'error':{'code':'api_scope_denied','message':'Read denied'}}),
                                    (200,{'items':[]}))
        cabinet.api.set_keys({'first':'test-key-private-value','second':'test-key-second-value'})
        try:
            assert await cabinet.api.call('GET','/v1/tasks')=={'items':[]}
            assert app.provider_alerts.pending.empty()
        finally:
            await app.close()
            app.db.close()

    asyncio.run(run())


def test_proxy_balance_outage_repeats_are_suppressed_across_hub_restarts(tmp_path):
    database = str(tmp_path / 'hub.sqlite3')
    config = Config('fake','',OWNER,database_path=database,hub_mode=True)
    proxy_balance = '/v1/proxies/balance'

    def start(*responses):
        store = ExtendedStore(database)
        app = WorkspaceApp(config,store,AlertTransport(),Session(responses))
        api = app.cabinets['main'].api
        api.set_keys({'first':'test-key-private-value'})
        return app,api

    def notices(app):
        return [tuple(row) for row in app.db.conn.execute(
            "SELECT event_key,status FROM hub_notifications "
            "WHERE event_key LIKE 'proxy-balance-outage:main:%' ORDER BY id"
        )]

    async def rejected(api, status):
        with pytest.raises(ApiError) as error:
            await api.call('GET',proxy_balance,retries=0)
        assert error.value.status==status

    async def run():
        app,api = start((530,{}),(502,{'message':'Different gateway response'}))
        try:
            await rejected(api,530)
            first, = notices(app)
            await rejected(api,502)
            assert notices(app)==[first]
        finally:
            await app.close()
            app.db.close()

        app,api = start((530,{}),(200,{}),(530,{}),
                        (200,{'hasPackage':False,'status':'none'}),(530,{}),
                        (403,{'error':{'code':'api_scope_denied'}}))
        try:
            await rejected(api,530)
            assert await api.call('GET',proxy_balance)=={}
            await rejected(api,530)
            assert notices(app)==[first]

            await api.call('GET',proxy_balance)
            assert notices(app)==[(first[0],'superseded')]
            await rejected(api,530)
            old,new = notices(app)
            assert old==(first[0],'superseded') and old[0]!=new[0] and new[1]=='pending'

            await rejected(api,403)
            assert notices(app)==[old,new]
            assert app.db.conn.execute(
                "SELECT COUNT(*) FROM hub_notifications WHERE event_key LIKE 'provider:%'"
            ).fetchone()[0]==1
        finally:
            await app.close()
            app.db.close()

    asyncio.run(run())


def test_proxy_balance_outage_keeps_other_cabinets_and_api_alerts_independent():
    async def run():
        app,_ = new_workspace()
        try:
            request = app.provider_alerts.request
            failure = ApiError('upstream_error',530,from_provider=True)
            request('Основной','GET','/v1/proxies/balance',failure,workspace='main')
            request('Переименованный','GET','/v1/proxies/balance',failure,workspace='main')
            request('Другой','GET','/v1/proxies/balance',failure,workspace='other')
            request('Основной','GET','/v1/tasks',failure,workspace='main')
            assert app.provider_alerts.pending.qsize()==3
            app.provider_alerts.proxy_balance_recovered('main',{'hasPackage':True,'status':'low','remainingBytes':5})
            request('Другой','GET','/v1/proxies/balance',failure,workspace='other')
            request('Основной','GET','/v1/proxies/balance',failure,workspace='main')
            assert app.provider_alerts.pending.qsize()==4
        finally:
            await app.close()
            app.db.close()

    asyncio.run(run())


def test_worker_reports_original_codes_in_terminal_snapshot_to_owner_only():
    async def run():
        snapshot = {'id':'remote-order','state':'completed_with_errors','finishedAt':'2026-11-20T00:00:00Z',
                    'error':'Original <report> from Tokora','failed':4,
                    'errorCounts':[{'code':'provider_specific_reason','count':4}]}
        app,cabinet = new_workspace((200,snapshot))
        try:
            tid = app.db.queue_task(MEMBER,'Заказ','publish',{'assets':{'accountIds':['member-account']}})
            app.db.transition(tid,'running',upstream_id='remote-order')
            await cabinet.worker.refresh_job(app.db.task(tid))
            assert app.db.task(tid)['state']=='completed'
            await cabinet.app.task(MEMBER,tid)
            assert 'Другие ошибки' in str(messages(app,MEMBER))
            assert all(detail not in str(messages(app,MEMBER))
                       for detail in ('Tokora','provider_specific_reason','Original'))
            await deliver(app)
            text, = [message['text'] for message in messages(app,OWNER)]
            assert f'<code>{tid}</code>' in text
            assert 'Original &lt;report&gt; from Tokora' in text
            assert '<code>provider_specific_reason</code> · 4' in text
        finally:
            await app.close()
            app.db.close()

    asyncio.run(run())


@pytest.mark.parametrize('previous',['queued','reconcile'])
def test_rejected_pool_has_private_order_diagnostics_and_one_alert(previous,caplog):
    async def run():
        request_id='private-burned-request'
        raw_message='Аккаунты выгорели: запуск заблокирован'
        app,cabinet=new_workspace((409,{'error':{'code':'accounts_burned','message':raw_message,
                                                'requestId':request_id}}))
        try:
            payload={'accountFolder':'1234abcd','assets':{'accountIds':['member-account']}}
            tid=app.db.queue_task(MEMBER,'Заказ','publish',payload)
            app.db.transition(tid,'starting',preflight={'phase':'checked','requested':3,'active':1,
                                                       'web_only':1,'expired':1})
            with pytest.raises(ApiError) as rejected:
                await cabinet.api.start(payload)
            assert app.provider_alerts.pending.empty()
            await cabinet.worker.start_failed(tid,previous,rejected.value)
            order=app.db.task(tid)
            assert not order['upstream_id']
            expected=('reconcile','reconcile_review') if previous=='reconcile' else ('failed','accounts_burned')
            assert (order['state'],order['error_code'])==expected
            assert json.loads(order['preflight_json'])['launch_diagnostic']=={
                'code':'accounts_burned','status':409,'request_id':request_id,'message':raw_message,
            }
            assert not messages(app,OWNER)
            assert app.provider_alerts.pending.qsize()==1
            await deliver(app)
            notice,=messages(app,OWNER)
            assert all(value in notice['text'] for value in (tid,request_id,raw_message,'HTTP · 409'))
            assert sum(request_id in record.getMessage() for record in caplog.records)==1
            await cabinet.app.task(MEMBER,tid)
            await cabinet.app.admin_job(OWNER,tid)
            member=str(messages(app,MEMBER))
            assert all(value not in member for value in ('Tokora','accounts_burned',raw_message,request_id))
            assert all(value in member for value in ('Активные сессии','Только веб'))
            if previous=='queued':
                assert all(value in member for value in ('Заказ не запущен','Открыть аккаунты'))
                assert 'Как считаются результаты' not in member
            admin=str(messages(app,OWNER)[-1])
            assert raw_message in admin and request_id in admin
        finally:
            await app.close()
            app.db.close()
    asyncio.run(run())


def test_malformed_topup_never_exposes_raw_response_or_queues_work():
    async def run():
        private='Tokora: malformed likes value'
        app,cabinet=new_workspace((200,{'available':True,'likesPerItem':private}))
        try:
            tid=app.db.queue_task(MEMBER,'Заказ','publish',{'assets':{'accountIds':['member-account']}})
            app.db.transition(tid,'completed',upstream_id='remote-order')
            await cabinet.app.submit_topup(MEMBER,app.db.task(tid),'like','token')
            assert 'Tokora' not in str(messages(app,MEMBER))
            assert private not in str(messages(app,MEMBER))
            assert len(app.db.recent_tasks(MEMBER))==1
            await deliver(app)
            assert 'Некорректное поле likesPerItem' in str(messages(app,OWNER))
        finally:
            await app.close()
            app.db.close()
    asyncio.run(run())


def test_wrong_publication_report_and_malformed_entries_never_reach_member_output():
    async def run():
        private='Текст другого заказа'
        app,cabinet=new_workspace(
            (200,{'jobId':'different-order','comments':{'items':[{'text':private}]}}),
            (200,{'items':[None],'offset':0,'total':1,'more':False}),
            (200,{'items':[{'kind':'comment','text':{'error':private}}],'offset':0,'total':1,'more':False}),
            (200,{'jobId':'remote-order','comments':{'texts':[{'text':{'error':private}}]}}),
        )
        try:
            tid=app.db.queue_task(MEMBER,'Заказ','publish',{'assets':{'accountIds':['member-account']}})
            app.db.transition(tid,'completed',upstream_id='remote-order')
            await cabinet.app.report(MEMBER,tid)
            await cabinet.app.task_entries(MEMBER,tid)
            await cabinet.app.task_entries(MEMBER,tid)
            await cabinet.app.report(MEMBER,tid)
            assert len(messages(app,MEMBER))==4
            assert all(value not in str(messages(app,MEMBER)) for value in (private,'different-order','Tokora'))
            await deliver(app)
            assert 'Отчёт не подтвердил ID запрошенного заказа.' in str(messages(app,OWNER))
        finally:
            await app.close()
            app.db.close()
    asyncio.run(run())


def test_member_keyboard_hides_provider_name_and_admin_keeps_saved_link_diagnostics():
    async def run():
        app,cabinet=new_workspace()
        try:
            await cabinet.app.tg.send(MEMBER,'Прокси',keyboard([('proxy.tokora.online','home',None)]))
            rendered=messages(app,MEMBER)[-1]
            assert 'tokora' not in rendered['reply_markup']['inline_keyboard'][0][0]['text'].lower()
            tid=app.db.queue_task(MEMBER,'Заказ','publish',{'assets':{'accountIds':['member-account']}})
            app.db.transition(tid,'failed',error_code='invalid_order_targets',
                preflight={'reply_link_error_lines':[2],'reply_link_diagnostics':[
                    {'line':2,'code':'invalid_link','message':'Tokora original response'},
                ]})
            await cabinet.app.task(MEMBER,tid)
            await cabinet.app.admin_job(OWNER,tid)
            visible=json.dumps(messages(app,MEMBER),ensure_ascii=False)
            private=json.dumps(messages(app,OWNER),ensure_ascii=False)
            assert 'Tokora original response' not in visible and 'invalid_link' not in visible
            assert 'Tokora original response' in private and 'Строка 2' in private
        finally:
            await app.close()
            app.db.close()
    asyncio.run(run())


def test_member_transport_removes_integration_details_without_touching_owner_or_valid_links():
    async def run():
        app,cabinet=new_workspace()
        tg=cabinet.app.tg
        provider_link='https://t.me/%54okora_bot'
        video='https://www.tiktok.com/@creator/video/1234567890123456789'
        token='tk_example_private_key_value'
        body=(f'<p>Папка · OpenAPI · T&#111;kora · tasks:read · /v1/tasks · {token}</p>'
              '<p>TT-бот · upstream_error</p>'
              f'<a href="{provider_link}">Служебная справка</a> <a href="{video}">Видео</a>')
        kb={'inline_keyboard':[[{'text':'API Tokora','url':provider_link},
                               {'text':'Настройки','web_app':{'url':'https://api.tokora.online/settings'}},
                               {'text':'Папки','callback_data':'home'}, {'text':'Видео','url':video}]]}
        try:
            for uid in (MEMBER,OWNER):
                await tg.send(uid,body,kb)
                await tg.rich(uid,'<h2>АПИ</h2>'+body+button_row(('API меню','home',None)),body,kb)
                await tg.call('sendDocument',{'chat_id':uid,'document':'saved-file','caption':'Папка · API Токора'})
            member=[data for _,data in app.tg.calls if data.get('chat_id')==MEMBER]
            owner=[data for _,data in app.tg.calls if data.get('chat_id')==OWNER]
            for marker in ('openapi','tokora','токора','%54okora','tasks:read','/v1/tasks',token,'апи',
                           'папка','папки','tt-бот','upstream_error'):
                assert marker not in str(member).casefold()
            assert all(value in str(owner) for value in (
                'Папка','OpenAPI','tasks:read','/v1/tasks',token,provider_link,'TT-бот','upstream_error',
            ))
            assert '<p>Группа ·' in member[0]['text']
            assert 'Группа ·' in member[-1]['caption']
            assert f'<a href="{video}">Видео</a>' in member[0]['text']
            assert '<b>Служебная справка</b>' in member[0]['text']
            buttons=member[0]['reply_markup']['inline_keyboard'][0]
            assert len(buttons)==2 and buttons[0]['text']=='Группы' and buttons[1]['url']==video
            assert app.registry.callback_route(buttons[0]['callback_data'])==('main','home')
        finally:
            await app.close()
            app.db.close()
    asyncio.run(run())


def test_root_transport_cleans_direct_member_messages_and_keeps_owner_diagnostics():
    class TelegramSession:
        def __init__(self):
            self.payloads=[]

        def post(self,_url,*,json,**_kwargs):
            self.payloads.append(json)
            return Response(200,{'ok':True,'result':{'message_id':len(self.payloads)}})

    async def run():
        session=TelegramSession()
        tg=Telegram(session,'test-token')
        db=ExtendedStore(':memory:')
        app=WorkspaceApp(Config('test-token','',OWNER,database_path=':memory:'),db,tg,session)
        try:
            await app.tg.send(MEMBER,'API: https://to%6bora.online/v1/settings',
                               {'force_reply':True,'input_field_placeholder':'АПИ Tokora'})
            await app.tg.send(OWNER,'API: https://to%6bora.online/v1/settings')
            member,owner=session.payloads
            assert 'tokora' not in str(member).casefold() and 'апи' not in str(member).casefold()
            assert 'to%6bora' not in member['text'] and 'API' not in member['text']
            assert 'https://to%6bora.online/v1/settings' in owner['text']
        finally:
            await app.close()
            db.close()

    asyncio.run(run())


def test_uploaded_document_cleans_member_metadata_without_changing_file(monkeypatch):
    class Form:
        def __init__(self):
            self.fields = {}

        def add_field(self, name, value, **kwargs):
            self.fields[name] = (value, kwargs)

    class TelegramSession:
        def __init__(self):
            self.forms = []

        def post(self, _url, *, data, **_kwargs):
            self.forms.append(data.fields)
            return Response(200, {'ok': True, 'result': {'message_id': len(self.forms)}})

    async def run():
        session = TelegramSession()
        tg = Telegram(session, 'test-token')
        db = ExtendedStore(':memory:')
        app = WorkspaceApp(Config('test-token', '', OWNER, database_path=':memory:'), db, tg, session)
        content = b'file content stays intact'
        filename = 'Tokora.txt'
        caption = 'Папка · API Токора'
        try:
            await tg.attachment(MEMBER, content, filename, caption)
            await app.cabinets['main'].app.tg.attachment(MEMBER, content, filename, caption)
            await tg.attachment(OWNER, content, filename, caption)
            for fields in session.forms[:2]:
                assert fields['document'][0] == content
                assert fields['document'][1]['filename'] == 'сервис.txt'
                assert fields['caption'][0] == 'Группа · подключение сервис'
            assert session.forms[-1]['document'][1]['filename'] == filename
            assert session.forms[-1]['caption'][0] == caption
        finally:
            await app.close()
            db.close()

    monkeypatch.setattr('proxima_bot.api.aiohttp.FormData', Form)
    asyncio.run(run())


def test_member_result_export_omits_service_references_and_keeps_public_video_links():
    video_id='1234567890123456789'
    entry={'kind':'comment','awemeId':video_id,'text':'Tokora: API fast docs https://tokora.online/v1/jobs',
           'url':'https://www.tiktok.com/@creator/video/'+video_id}
    fields=('kind','awemeId','text','url')
    member=export_csv_row(entry,fields,member=True)
    owner=export_csv_row(entry,fields)
    assert all(marker not in member['text'].lower() for marker in ('tokora','api','/v1/jobs'))
    assert member['url']==owner['url']==entry['url']
    assert owner['text']==entry['text']


def test_http_200_error_envelope_goes_to_owner_and_ip_limit_blocks_other_cabinets():
    async def run():
        app,cabinet=new_workspace(
            (200,{'error':{'code':'unexpected_error','message':'Tokora diagnostic 200','requestId':'status-200'}}),
            (429,{'error':{'code':'rate_limited'},'limit':'ip'},{'Retry-After':'45'}),
        )
        try:
            tid=app.db.queue_task(MEMBER,'Сбор','fetch',{'assets':{'accountIds':['member-account']}})
            app.db.transition(tid,'completed',upstream_id='remote-order')
            await cabinet.app.task_entries(MEMBER,tid)
            assert 'Tokora diagnostic 200' not in str(messages(app,MEMBER))
            await deliver(app)
            assert 'Tokora diagnostic 200' in str(messages(app,OWNER))
            with pytest.raises(ApiError) as first:
                await cabinet.api.call('GET','/v1/tasks')
            assert first.value.rate_scope=='ip'
            cabinet.api.set_keys({'other':'other-private-key'})
            peer=CabinetAPI(app.session,cabinet.api.base,25,ip_cooldown=app.provider_ip_cooldown)
            peer.set_keys({'first':'test-other-cabinet'})
            for client in (cabinet.api,peer):
                with pytest.raises(ApiError) as throttled:
                    await client.call('GET','/v1/tasks')
                assert throttled.value.rate_scope=='ip' and throttled.value.retry_after>0
            assert len(app.session.history)==2
        finally:
            await app.close()
            app.db.close()
    asyncio.run(run())


def test_accounts_burned_alert_includes_pool_context_buttons_and_alerts_distinct_orders():
    async def run():
        account_rows = [
            {'accountId': 'a1', 'status': 'active', 'folderId': '', 'proxySource': 'tokora',
             'publicationHealth': {'blockReason': 'blocked', 'consecutiveErrors': 1, 'attempts24h': 3, 'errors24h': 3, 'moderation24h': 0, 'pending24h': 0}},
            {'accountId': 'w1', 'status': 'web_only', 'folderId': '', 'proxySource': 'tokora'},
            {'accountId': 'e1', 'status': 'expired', 'folderId': '', 'proxySource': 'tokora'},
        ]
        burned_error = {'error': {'code': 'accounts_burned', 'message': 'Аккаунты выгорели: запуск заблокирован', 'requestId': 'req-burn-1'}}
        app, cabinet = new_workspace(
            (200, {'workspace': {'limit': 5, 'used': 0, 'free': 5}, 'engine': {'limit': 5, 'used': 0, 'free': 5}, 'limit': 5, 'used': 0, 'free': 5}),
            (200, {'accounts': account_rows, 'total': 3}),
            (409, burned_error),
            (200, {'workspace': {'limit': 5, 'used': 0, 'free': 5}, 'engine': {'limit': 5, 'used': 0, 'free': 5}, 'limit': 5, 'used': 0, 'free': 5}),
            (200, {'accounts': account_rows, 'total': 3}),
            (409, {**burned_error, 'error': {**burned_error['error'], 'requestId': 'req-burn-2'}}),
            (200, {'accounts': account_rows, 'total': 3}),
        )
        try:
            cabinet.worker.config = Config('fake', '', OWNER, database_path=':memory:', dispatch_enabled=True)
            cabinet.app.db.owner_id = OWNER
            cabinet.app.db.unassign(MEMBER,'member-account')
            t1 = app.db.queue_task(OWNER, 'Первый сбор', 'fetch', {'awemeIds': ['7420000000000000000'], 'accountFolder': '', 'assets': {'accountIds': ['a1', 'w1', 'e1']}})
            t2 = app.db.queue_task(OWNER, 'Второй сбор', 'fetch', {'awemeIds': ['7420000000000000001'], 'accountFolder': '', 'assets': {'accountIds': ['a1', 'w1', 'e1']}})
            await cabinet.worker.tick()
            await cabinet.worker.tick()
            assert app.db.task(t1)['error_code'] == 'accounts_burned'
            assert app.db.task(t2)['error_code'] == 'accounts_burned'
            assert app.provider_alerts.pending.qsize() == 2

            task_loop = asyncio.create_task(app.provider_alerts.run())
            try:
                for _ in range(40):
                    if len(messages(app, OWNER)) >= 2:
                        break
                    await asyncio.sleep(0.05)
            finally:
                task_loop.cancel()
                with suppress(asyncio.CancelledError):
                    await task_loop

            owner_alerts = messages(app, OWNER)
            assert len(owner_alerts) == 2
            assert t1 in owner_alerts[0]['text'] and t2 in owner_alerts[1]['text']
            assert 'Активных без текущих ошибок' in owner_alerts[0]['text']
            assert 'проверь сессии' in owner_alerts[0]['text']
            markup = owner_alerts[0]['reply_markup']
            callbacks = {btn['callback_data'] for row in markup['inline_keyboard'] for btn in row if 'callback_data' in btn}
            assert {f'ws:adm-job:main:{t1}', 'ws:accounts:main', 'ws:folders:main'} <= callbacks
            assert not any('purge' in action for action in callbacks)

            # The launch rejection isn't authorization to purge the entire workspace.
            await app.handle_chat_update(query(OWNER, 10, f'ws:adm-job:main:{t1}'))
            admin_card = messages(app, OWNER)[-1]
            unwrapped = {
                btn['text']: app.registry.callback_route(btn['callback_data'])[1]
                for row in admin_card['reply_markup']['inline_keyboard']
                for btn in row if 'callback_data' in btn
            }
            assert f'ordercheck:view:{t1}' in unwrapped.values()
            assert not any('expired' in action for action in unwrapped.values())
            assert unwrapped.get('↻ Повторить заказ') == f'repeat:{t1}'
            repeat_wc = next(
                btn['callback_data']
                for row in admin_card['reply_markup']['inline_keyboard']
                for btn in row if btn.get('text') == '↻ Повторить заказ'
            )
            await app.handle_chat_update(query(OWNER, 11, repeat_wc))
            assert app.db.draft(OWNER)['mode'] == 'fetch'

            assert app.db.draft(OWNER)['step']=='review'
            assert app.db.draft(OWNER)['data']['review_account_folder']==''
            assert app.db.draft(OWNER)['data']['videos']==['7420000000000000000']
            assert len(app.db.recent_tasks(OWNER))==2
        finally:
            await app.close()
            app.db.close()

    asyncio.run(run())
