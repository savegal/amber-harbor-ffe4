import asyncio
import re
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from proxima_bot.advanced_db import ExtendedStore
from proxima_bot.api import ApiError, TelegramError
from proxima_bot.config import Config
from proxima_bot.manage import cli_cabinet
from proxima_bot.presentation import keyboard
from proxima_bot.rich_ui import button_row
from proxima_bot.updates import UpdateInbox
from proxima_bot.workspace_api import CabinetAPI, CabinetEvidence, CabinetKey, cabinet_witnesses, same_cabinet
from proxima_bot.workspace_app import WorkspaceApp
from proxima_bot.workspace_registry import WorkspaceRegistry, workspace_database
from test_worker import FakeTokora


KEY_ONE = 'tk_test_first_key_12345'
KEY_TWO = 'tk_test_second_key_12345'
KEY_OTHER = 'tk_test_other_key_12345'

class FundedTokora(FakeTokora):
    async def call(self,method,path,**kwargs):
        if path=='/v1/proxies':
            return {'items':[],'ownOnly':False}
        if path=='/v1/proxies/balance':
            return {'hasPackage':True,'status':'ok','remainingBytes':10_000_000_000}
        raise AssertionError((method,path))

    async def accounts_for(self,ids):
        rows=await super().accounts_for(ids)
        for row in rows.values():
            row['proxySource']='tokora'
        return rows


class Transport:
    def __init__(self):
        self.calls = []

    async def call(self, method, data, *, timeout=25):
        self.calls.append((method, data))
        if method in ('sendMessage', 'sendRichMessage', 'editMessageText'):
            return {'message_id': data.get('message_id', len(self.calls))}
        return True

    async def send(self, uid, text, markup=None):
        return await self.call('sendMessage', {'chat_id': uid, 'text': text, 'reply_markup': markup})

    async def rich(self, uid, rich, plain, markup=None):
        return await self.call('sendRichMessage', {'chat_id': uid, 'html': rich, 'reply_markup': markup})

    async def answer_callback(self, query_id, text=''):
        return await self.call('answerCallbackQuery', {'id': query_id, 'text': text})


def make_app(path=':memory:', legacy=''):
    config = Config('fake', legacy, 99, database_path=path, dispatch_enabled=True)
    return WorkspaceApp(config, ExtendedStore(path), Transport(), None)


def message(update_id, uid, text):
    return {'update_id': update_id, 'message': {'message_id': update_id, 'text': text,
            'chat': {'type': 'private', 'id': uid}, 'from': {'id': uid}}}


def query(uid, message_id, data):
    return {'callback_query': {'id': 'press', 'from': {'id': uid}, 'data': data,
            'message': {'message_id': message_id, 'chat': {'type': 'private', 'id': uid}}}}


def test_template_notification_opens_originating_pool_while_another_pool_is_selected(tmp_path):
    async def run():
        app=make_app(str(tmp_path/'notice.sqlite3'))
        try:
            source=app.registry.create_workspace('Источник уведомления')
            cabinet=app.open_cabinet(app.registry.workspace(source)).app
            cabinet.db.register(7)
            tid=cabinet.db.save_template(7,'Тестовый шаблон','publish',{})
            revision=cabinet.db.template_review(7,tid)['revision']
            cabinet.template_review_action=AsyncMock()

            assert app.registry.selected(99,99)=='main'
            await cabinet.notify_template_review(7,tid)
            method,payload=app.tg.calls[-1]
            assert method=='sendMessage' and payload['chat_id']==99
            assert 'TikTok · Proxima Soft' in payload['text']
            button=payload['reply_markup']['inline_keyboard'][0][0]['callback_data']
            assert button.startswith('wc:')
            await app.handle_chat_update(query(99,1,button))
            assert app.registry.selected(99,99)==source
            cabinet.template_review_action.assert_awaited_once_with(99,'tr:view:'+revision)

            app.registry.select(99,'main')
            legacy_button=app.registry.pack_callback(source,'tr:view:'+revision)
            await app.handle_chat_update(query(99,2,legacy_button))
            assert app.registry.selected(99,99)==source
            assert cabinet.template_review_action.await_count==2

            old_action=app.registry.pack_callback('main','admin')
            await app.handle_chat_update(query(99,3,old_action))
            assert app.registry.selected(99,99)==source
            assert app.tg.calls[-1][0]=='answerCallbackQuery'
        finally:
            await app.close()
            app.db.close()
    asyncio.run(run())


@pytest.mark.parametrize('kind',['photo','video','animation'])
def test_home_cover_is_shared_across_cabinets_and_survives_restart(tmp_path,kind):
    async def run():
        path=str(tmp_path/'cover.sqlite3')
        app=make_app(path)
        try:
            target=app.registry.create_workspace('Второй')
            app.open_cabinet(app.registry.workspace(target))
            app.registry.select(99,target)
            route=app.registry.pack_callback(target,'home_cover:upload')
            await app.handle_chat_update(query(99,1,route))
            media={'file_id':'telegram-cover'}
            await app.handle_chat_update({'message':{'message_id':2,'chat':{'type':'private','id':99},
                'from':{'id':99},kind:[media] if kind=='photo' else media}})
            assert app.cabinets['main'].app.home_cover()==(kind,'telegram-cover')
        finally:
            await app.close()
            app.db.close()
        restarted=make_app(path)
        try:
            assert {item.app.home_cover() for item in restarted.cabinets.values()}=={(kind,'telegram-cover')}
        finally:
            await restarted.close()
            restarted.db.close()
    asyncio.run(run())


def test_proxy_screen_can_open_only_the_members_own_personal_workspace():
    async def run():
        app=make_app()
        try:
            personal=app.registry.create_workspace('Личный')
            cabinet=app.open_cabinet(app.registry.workspace(personal))
            app.registry.allow_member(personal,7)
            cabinet.api.clients={'personal':object()}
            cabinet.app.db.grant(7,30)
            cabinet.app.db.conn.execute('UPDATE personal_proxy_config SET member_id=7,uploads_enabled=1')
            cabinet.app.personal_proxy_screen=AsyncMock()
            for uid in (7,8):
                await app.admission.request(uid,{'first_name':'Tester'})
                await app.admission.decide(uid,'pending',True)
            assert app.proxy_workspace_for('main',7,'personal')==personal
            assert app.proxy_workspace_for('main',8,'personal') is None
            route=app.registry.pack_callback('main',f'ws:proxy:{personal}')
            import_route=app.registry.pack_callback('main',f'ws:proxy-import:{personal}')
            assert app.is_personal_proxy_upload_action(import_route)
            await app.handle_chat_update(query(8,1,route))
            await app.handle_chat_update(query(8,1,import_route))
            assert cabinet.app.db.draft(8) is None
            await app.handle_chat_update(query(7,1,route))
            cabinet.app.personal_proxy_screen.assert_awaited_once_with(7,listing=False,return_workspace='main')
            assert app.registry.selected(7,99)=='main'
            assert app.registry.selected(8,99)=='main'
            app.registry.select(7,'main')
            await app.handle_chat_update(query(7,1,import_route))
            assert cabinet.app.db.draft(7)['mode']=='personal_proxy_upload'
            assert app.registry.selected(7,99)=='main'
        finally:
            await app.close()
            app.db.close()
    asyncio.run(run())


def test_proxy_import_rule_inherits_default_and_allows_per_member_exceptions():
    async def run():
        app=make_app()
        try:
            apps={}
            for uid in (7,8):
                workspace=app.registry.create_workspace(f'Личный {uid}')
                cabinet=app.open_cabinet(app.registry.workspace(workspace))
                if apps:app.registry.confirm_distinct(workspace,apps[7][0])
                app.registry.allow_member(workspace,uid)
                cabinet.api.clients={'personal':object()}
                cabinet.app.db.grant(uid,30)
                cabinet.app.db.conn.execute('UPDATE personal_proxy_config SET member_id=?',(uid,))
                await app.admission.request(uid,{'first_name':f'Трафер {uid}'})
                await app.admission.decide(uid,'pending',True)
                apps[uid]=(workspace,cabinet.app)
            await app.callback(7,{'id':'x','data':'ws:proxy-policy:on'})
            assert apps[7][1].personal_proxy_uploads_enabled(7)
            await app.callback(99,{'id':'x','data':'ws:proxy-policy:on'})
            assert all(cabinet.personal_proxy_uploads_enabled(uid) for uid,(_,cabinet) in apps.items())
            await app.callback(99,{'id':'x','data':'ws:proxy-policy:7:deny'})
            await app.callback(99,{'id':'x','data':'ws:proxy-policy:members:0'})
            rows=app.tg.calls[-1][1]['reply_markup']['inline_keyboard']
            assert [row[0]['text'].removeprefix('◇ ') for row in rows[1:3]]==[
                'Трафер 7 · Импорт выключен','Трафер 8 · Импорт доступен']
            assert [app.registry.callback_route(row[0]['callback_data'])[1] for row in rows[1:3]]==[
                'ws:proxy-policy:7','ws:proxy-policy:8']
            await app.callback(99,{'id':'x','data':'ws:proxy-policy:members:0:issues'})
            html=app.tg.calls[-1][1]['rich_message']['html']
            routes=[app.registry.callback_route(button['callback_data'])[1]
                    for row in app.tg.calls[-1][1]['reply_markup']['inline_keyboard'] for button in row]
            assert 'трафера' in html and 'ws:proxy-policy:7' in routes and 'ws:proxy-policy:8' not in routes
            await apps[7][1].personal_proxy_callback(7,'pp:upload')
            assert apps[7][1].db.draft(7) is None
            assert apps[8][1].personal_proxy_uploads_enabled(8)
            await app.callback(99,{'id':'x','data':'ws:proxy-policy:7:default'})
            await apps[7][1].personal_proxy_callback(7,'pp:upload')
            assert apps[7][1].db.draft(7)['mode']=='personal_proxy_upload'
            await app.callback(99,{'id':'x','data':'ws:proxy-policy:off'})
            await app.callback(99,{'id':'x','data':'ws:proxy-policy:8:allow'})
            assert not apps[7][1].personal_proxy_uploads_enabled(7)
            assert apps[8][1].personal_proxy_uploads_enabled(8)
        finally:
            await app.close()
            app.db.close()
    asyncio.run(run())


def test_owner_sets_up_personal_import_from_member_card_without_typing_ids():
    from test_personal_proxy_sales import PersonalProvider

    async def run():
        app=make_app()
        try:
            owner,member=99,7
            await app.admission.request(member,{'first_name':'Rusik'})
            await app.admission.decide(member,'pending',True)
            app.registry.set_proxy_import_default(True)
            app.db.grant(member,30)

            async def click(uid, route):
                await app.callback(uid,{'id':'click','data':route})

            await click(member,'ws:proxy-import')
            assert 'Подключить личные прокси' in app.tg.calls[-1][1]['rich_message']['html']
            assert app.db.draft(member) is None
            await click(owner,f'ws:proxy-policy:{member}')
            rows=app.tg.calls[-1][1]['reply_markup']['inline_keyboard']
            setup=app.registry.callback_route(rows[0][0]['callback_data'])[1]
            assert setup==f'ws:personal-setup:{member}'

            await click(member,setup+':new')
            assert len(app.cabinets)==1
            await click(owner,setup+':new')
            workspace=next(wid for wid in app.cabinets if wid!='main')
            await click(owner,setup+':new')
            assert len(app.cabinets)==2
            assert app.registry.can_open(workspace,member,owner)
            await click(member,'ws:proxy-import')
            assert 'Владелец подключает кабинет' in app.tg.calls[-1][1]['rich_message']['html']
            cabinet=app.cabinets[workspace]
            assert not cabinet.app.db.personal_proxy_config()['member_id']
            await click(owner,f'{setup}:{workspace}:key')
            assert app.key_input[0]==workspace and app.key_input[2]==member

            provider=PersonalProvider()
            provider.only=True
            cabinet.api.clients={'active':object()}
            cabinet.app.api=provider
            provider.shared=True
            await click(owner,f'{setup}:{workspace}:confirm')
            assert cabinet.app.db.personal_proxy_config()['member_id'] is None
            provider.shared=False
            await click(owner,f'{setup}:{workspace}:confirm')
            assert cabinet.app.db.personal_proxy_config()['member_id']==member
            assert not cabinet.app.db.is_active(member,owner)
            assert any('Выдать доступ' in button['text'] for row in app.tg.calls[-1][1]['reply_markup']['inline_keyboard']
                       for button in row)
            cabinet.app.db.grant(member,30)
            await click(member,'ws:proxy-source:'+workspace)
            assert app.registry.selected(member,owner)==workspace
            await click(member,'ws:proxy-source:main')
            assert app.registry.selected(member,owner)=='main'
            assert app.db.order_proxy_mode(member)=='purchased'

            assert app.is_personal_proxy_upload_action('ws:proxy-import')
            await click(member,'ws:proxy-import')
            assert app.registry.selected(member,owner)=='main'
            upload=cabinet.app.db.draft(member)
            assert upload['mode']=='personal_proxy_upload' and upload['data']['return_workspace']=='main'
            assert 'Куда загрузим' in app.tg.calls[-1][1]['rich_message']['html']
            await click(member,'ws:proxy-return:main')
            assert app.registry.selected(member,owner)=='main'
            app.registry.set_proxy_import_exception(member,False)
            await click(member,'ws:proxy-import')
            assert not cabinet.app.db.draft(member)
            assert 'выключил загрузку' in app.tg.calls[-1][1]['rich_message']['html']
        finally:
            await app.close()
            app.db.close()

    asyncio.run(run())


def test_proxy_source_selection_routes_new_orders_and_preserves_queued_source():
    from test_personal_proxy_sales import PersonalProvider
    async def run():
        app=make_app()
        try:
            workspace=app.registry.create_workspace('Личные прокси')
            cabinet=app.open_cabinet(app.registry.workspace(workspace))
            await app.admission.request(7,{'first_name':'Трафер'})
            await app.admission.decide(7,'pending',True)
            app.registry.allow_member(workspace,7)
            cabinet.api.clients={'personal':object()}
            cabinet.app.db.grant(7,30)
            cabinet.app.db.assign(7,'personal-account')
            cabinet.app.db.conn.execute('UPDATE personal_proxy_config SET member_id=7')
            app.db.grant(7,30)
            app.db.assign(7,'package-account')
            app.db.set_proxy_limit(7,None)
            app.db.conn.execute('UPDATE proxy_traffic_config SET sales_enabled=1 WHERE id=1')
            await app.callback(7,{'id':'proxy','data':'ws:proxy-source:main'})
            assert app.registry.proxy_source(7,'main')=='purchased'
            paid=app.db.queue_task(7,'Купленные прокси','fetch',{'assets':{'accountIds':['package-account']}})
            cabinet.app.api=PersonalProvider()
            await app.callback(7,{'id':'proxy','data':f'ws:proxy-source:{workspace}'})
            assert app.registry.selected(7,99)=='main'
            cabinet.app.api.only=True
            await app.callback(7,{'id':'proxy','data':f'ws:proxy-source:{workspace}'})
            assert app.registry.selected(7,99)==workspace
            assert app.registry.proxy_source(7,workspace)=='personal'
            personal=cabinet.app.db.queue_task(7,'Личные прокси','fetch',{'assets':{'accountIds':['personal-account']}})
            await app.callback(8,{'id':'proxy','data':f'ws:proxy-source:{workspace}'})
            assert app.registry.selected(8,99)=='main'
            assert app.db.task(paid)['proxy_mode']=='purchased'
            assert cabinet.app.db.task(personal)['proxy_mode']=='personal'
        finally:
            await app.close()
            app.db.close()
    asyncio.run(run())


def test_proxy_purchase_notification_opens_its_cabinet_only_for_owner():
    async def run():
        app=make_app()
        try:
            workspace=app.registry.create_workspace('Пакетные прокси')
            seller=app.open_cabinet(app.registry.workspace(workspace)).app
            seller.db.grant(7,30)
            seller.db.conn.execute("""INSERT INTO payment_invoices
                (client_id,user_id,days,amount,testnet,application_id,state,created_at,product,proxy_bytes)
                VALUES ('paid-proxy',7,0,'5',0,'merchant','paid',1,'proxy',1000000000)""")
            seller.db.conn.execute("INSERT INTO proxy_sale_alerts(client_id) VALUES ('paid-proxy')")
            seller.shared_proxy_stock=AsyncMock(return_value=(0,1000000000))
            seller.proxy_stock_screen=AsyncMock()
            seller.proxy_traffic_member=AsyncMock()
            await app.admission.request(7,{'first_name':'Участник'})
            await app.admission.decide(7,'pending',True)
            await seller.notify_proxy_sales()
            method,notice=app.tg.calls[-1]
            assert method=='sendMessage' and notice['chat_id']==99
            assert 'Пакетные прокси' in notice['text'] and 'минимум на <b>1 ГБ</b>' in notice['text']
            stock,buyer=[button['callback_data'] for button in notice['reply_markup']['inline_keyboard'][0]]
            await app.handle_chat_update(query(7,1,stock))
            seller.proxy_stock_screen.assert_not_awaited()
            assert app.registry.selected(99,99)=='main'
            await app.handle_chat_update(query(99,1,stock))
            seller.proxy_stock_screen.assert_awaited_once_with(99)
            assert app.registry.selected(99,99)==workspace
            app.registry.select(99,'main')
            await app.handle_chat_update(query(99,1,buyer))
            seller.proxy_traffic_member.assert_awaited_once_with(99,7)
            assert app.registry.selected(99,99)==workspace
        finally:
            await app.close()
            app.db.close()
    asyncio.run(run())


def test_xrocket_key_can_be_pasted_in_owner_panel_and_is_encrypted(monkeypatch):
    async def run():
        token='test-rocket-owner-secret'
        request=AsyncMock(return_value={'id':'xrocket-test-merchant'})
        monkeypatch.setattr('proxima_bot.payments.RocketPay.request',request)
        app=make_app()
        app.cabinets['main'].app.payment_session=object()
        try:
            route=app.registry.pack_callback('main','bill:key')
            await app.handle_chat_update(query(99,1,route))
            prompt=app.tg.calls[-1][1]
            assert prompt['reply_markup']['force_reply'] is True
            assert 'Вставь API-токен' in prompt['text']
            inbox=UpdateInbox(app)
            pasted=message(200,99,token)
            pasted['message']['reply_to_message']={'message_id':app.rocket_key_input[2],
                'from':{'is_bot':True},'text':prompt['text']}
            inbox.persist([pasted])
            row=inbox.ready(1)[0]
            assert token not in row['payload'] and '/rocketkey' in row['payload']
            await inbox.process(row)
            request.assert_awaited_once_with('GET','/api/v1/app-info')
            billing=app.cabinets['main'].app.payment_config()
            assert app.registry.cipher().decrypt(billing['api_key']).decode()==token
            assert billing['api_key']!=token.encode()
            assert billing['application_id']=='xrocket-test-merchant'
            assert ('deleteMessage',{'chat_id':99,'message_id':200}) in app.tg.calls
            assert all(token not in str(payload) for _,payload in app.tg.calls)
            assert app.rocket_key_input is None
        finally:
            await app.close()
            app.db.close()

    asyncio.run(run())


def test_buffered_xrocket_token_is_discarded_if_owner_cancels_before_processing():
    async def run():
        token='eyJheader.payload.signature'
        app=make_app()
        payment=app.cabinets['main'].app
        payment.set_rocket_key=AsyncMock(return_value=True)
        try:
            route=app.registry.pack_callback('main','bill:key')
            await app.handle_chat_update(query(99,1,route))
            inbox=UpdateInbox(app)
            inbox.persist([message(199,99,'/cancel'),message(200,99,token)])
            assert token not in app.db.conn.execute('SELECT payload FROM telegram_inbox WHERE update_id=200').fetchone()[0]
            await inbox.process(inbox.ready(1)[0])
            await inbox.process(inbox.ready(1)[0])
            payment.set_rocket_key.assert_not_awaited()
            assert ('deleteMessage',{'chat_id':99,'message_id':200}) in app.tg.calls
            assert all(token not in str(payload) for _,payload in app.tg.calls)
            assert not inbox.private_updates
        finally:
            await app.close()
            app.db.close()

    asyncio.run(run())


def test_unrelated_owner_text_passes_through_with_an_expired_payment_prompt():
    async def run():
        app=make_app()
        try:
            app.rocket_key_input=('main',0,101)
            cabinet=app.cabinets['main'].app
            cabinet.handle_chat_update=AsyncMock()
            text='Обычное сообщение для бота'
            update=message(200,99,text)
            inbox=UpdateInbox(app)
            inbox.persist([update])
            await inbox.process(inbox.ready(1)[0])
            cabinet.handle_chat_update.assert_awaited_once_with(update)
            assert not any(method=='deleteMessage' for method,_ in app.tg.calls)
        finally:
            await app.close()
            app.db.close()

    asyncio.run(run())


def test_key_enrollment_through_inbox_keeps_secret_out_of_sqlite_and_checks_cabinet(monkeypatch, tmp_path):
    async def witnesses(api):
        key = next(iter(api.clients.values())).key if isinstance(api, CabinetAPI) else api.key
        marker = 'folder:abba0002:123' if key == KEY_OTHER else 'folder:abba0001:123'
        return CabinetEvidence(frozenset({marker}), True)

    monkeypatch.setattr('proxima_bot.workspace_app.cabinet_witnesses', witnesses)
    monkeypatch.setattr('proxima_bot.workspace_api.cabinet_witnesses', witnesses)
    path = str(tmp_path / 'orders.sqlite3')

    async def run():
        app = make_app(path, KEY_ONE)
        try:
            await app.handle_chat_update(query(99,1,'ws:new'))
            assert '/cabinet_create' in str(app.tg.calls[-1][1])
            await app.handle_chat_update(message(1, 99, '/cabinet_create Второй кабинет'))
            other = app.registry.workspaces()[1]['id']
            await app.handle_chat_update(query(99, 1, 'ws:addkey:main'))
            inbox = UpdateInbox(app)
            inbox.persist([message(2, 99, f'Ключ: `{KEY_TWO}`'),
                           message(3, 7, '/tokora_key main ' + KEY_OTHER),
                           message(30, 8, 'tk_regular_order_material')])
            rows = inbox.ready(2)
            assert all(KEY_TWO not in row['payload'] and KEY_OTHER not in row['payload'] for row in rows)
            assert 'tk_regular_order_material' in inbox.ready(3)[2]['payload']
            for row in rows:
                await inbox.process(row)
            assert ('deleteMessage', {'chat_id': 99, 'message_id': 2}) in app.tg.calls
            assert set(app.registry.credentials('main').values()) == {KEY_ONE, KEY_TWO}
            assert not app.registry.credentials(other)
            await app.handle_chat_update(message(4, 99, '/cabinet_key ' + other + ' ' + KEY_OTHER))
            assert list(app.registry.credentials(other).values()) == [KEY_OTHER]
            assert all(KEY_TWO not in str(payload) and KEY_OTHER not in str(payload) for _, payload in app.tg.calls)
            assert all('tokora' not in str(payload).casefold() and 'tk_…' not in str(payload)
                       for _,payload in app.tg.calls)
            with pytest.raises(ValueError, match='относится к кабинету'):
                await app.add_key(99, other, 'tk_test_foreign_keys_12345')
            db_secret = app.db.conn.execute('SELECT secret FROM tokora_keys WHERE workspace=?', (other,)).fetchone()[0]
            assert KEY_OTHER.encode() not in db_secret
        finally:
            await app.close()
            app.db.close()
        with closing(ExtendedStore(path)) as store:
            recovered = WorkspaceRegistry(store.conn, path)
            assert set(recovered.credentials('main').values()) == {KEY_TWO}
            assert list(recovered.credentials(other).values()) == [KEY_OTHER]
            assert Path(workspace_database(path, other)).is_file()
            assert recovered.distinct('main', other)
        monkeypatch.setenv('DATABASE_PATH', path)
        cli_path, keys = cli_cabinet(other, '')
        assert cli_path == workspace_database(path, other)
        assert list(keys.values()) == [KEY_OTHER]

    asyncio.run(run())


def test_stale_callback_and_cross_cabinet_route_are_rejected():
    async def run():
        app = make_app()
        try:
            await app.handle_chat_update(message(1, 99, '/tokora_workspace Восток'))
            other = app.registry.workspaces()[1]['id']
            accessed = []

            async def default(update):
                accessed.append('main')

            async def secondary(update):
                accessed.append(other)

            app.cabinets['main'].app.handle_chat_update = default
            app.cabinets[other].app.handle_chat_update = secondary
            await app.cabinets['main'].app.tg.send(7, 'old primary screen')
            old_id = len(app.tg.calls)
            await app.handle_chat_update(query(7, 5, f'ws:open:{other}'))
            assert app.registry.selected(7, 99) == 'main'
            await app.handle_chat_update(message(2, 99, f'/tokora_member {other} 7'))
            await app.handle_chat_update(query(7, 5, f'ws:open:{other}'))
            assert app.registry.selected(7, 99) == 'main'
            await app.handle_chat_update(query(7, 6, 'entry:request'))
            await app.handle_chat_update(query(99, 7, 'entry:allow:7:pending'))
            await app.handle_chat_update(query(7, 8, f'ws:open:{other}'))
            assert app.registry.selected(7, 99) == other
            await app.handle_chat_update(query(7, old_id, 'task:aaaaaaaa'))
            assert not accessed
            await app.cabinets[other].app.tg.send(7, 'screen')
            fresh_id = len(app.tg.calls)
            await app.handle_chat_update(query(7, fresh_id, 'task:aaaaaaaa'))
            assert accessed == [other]
            assert app.cabinets[other].app.db.user(7) and not app.db.user(7)
        finally:
            await app.close()
            app.db.close()

    asyncio.run(run())


@pytest.mark.parametrize('configured_limit, slots', [(None, 5), (2, 2), (7, 5)])
def test_cabinets_fill_available_slots_independently(configured_limit, slots):
    class Executor(FundedTokora):
        async def start(self, payload):
            self.started.append(payload)
            result = {'id': f'job-{len(self.started)}', 'state': 'running'}
            self.active.append(result)
            return result

    async def run():
        settings = {} if configured_limit is None else {'max_active_external': configured_limit}
        config = Config('fake', '', 99, database_path=':memory:', dispatch_enabled=True, **settings)
        app = WorkspaceApp(config, ExtendedStore(':memory:'), Transport(), None)
        try:
            await app.handle_chat_update(message(1, 99, '/tokora_workspace Восток'))
            for cabinet in app.cabinets.values():
                cabinet.worker.tokora = Executor()
                for user in range(7, 13):
                    cabinet.app.db.grant(user, 10)
                    cabinet.app.db.grant_proxy_bytes(user,1_000_000_000)
                    cabinet.app.db.assign(user, f'account-{user}')
                    cabinet.app.db.queue_task(user, 'Сбор', 'fetch', {
                        'assets': {'accountIds': [f'account-{user}']},
                        'awemeIds': ['7420000000000000000'],
                    })
            for _ in range(6):
                await asyncio.gather(*(cabinet.worker.tick() for cabinet in app.cabinets.values()))
            assert [len(cabinet.app.db.running()) for cabinet in app.cabinets.values()] == [slots, slots]
            assert [cabinet.app.db.counts()['queued'] for cabinet in app.cabinets.values()] == [6 - slots] * 2
        finally:
            await app.close()
            app.db.close()

    asyncio.run(run())


def test_key_rotation_and_rejections_never_replay_an_ambiguous_write(monkeypatch):
    calls = []
    errors = {}

    async def request(self, method, path, **kwargs):
        calls.append(self.key)
        if self.key in errors:
            raise errors[self.key]
        return {'key': self.key}

    monkeypatch.setattr(CabinetKey, 'call', request)

    async def run():
        api = CabinetAPI(None, 'https://example.invalid', 5)
        api.set_keys({'a': KEY_ONE, 'b': KEY_TWO})
        assert [(await api.call('GET', '/v1/tasks'))['key'] for _ in range(2)] == [KEY_ONE, KEY_TWO]
        errors[KEY_ONE] = ApiError('rate_limited', 429, rate_scope='key')
        assert (await api.call('POST', '/v1/tasks'))['key'] == KEY_TWO
        for error in (ApiError('connection_unavailable'),
                      ApiError('rate_limited', 429, rate_scope='account')):
            errors[KEY_ONE] = error
            api.next_key = 0
            calls.clear()
            with pytest.raises(ApiError) as caught:
                await api.call('POST', '/v1/tasks')
            assert caught.value is error
            assert calls == [KEY_ONE]

    asyncio.run(run())


def test_changing_legacy_environment_key_cannot_switch_existing_cabinet(tmp_path):
    path = str(tmp_path / 'orders.sqlite3')
    with closing(ExtendedStore(path)) as db:
        assert WorkspaceRegistry(db.conn, path, KEY_ONE).credentials('main') == {'env': KEY_ONE}
    with closing(ExtendedStore(path)) as db:
        assert WorkspaceRegistry(db.conn, path, KEY_OTHER).credentials('main') == {}


def test_cancelled_key_confirmation_cannot_be_reused():
    async def run():
        app = make_app(legacy=KEY_ONE)
        try:
            await app.handle_chat_update(query(99, 1, 'ws:confirm:main:env:disable'))
            rows = app.tg.calls[-1][1]['reply_markup']['inline_keyboard']
            apply, cancel = [row[0]['callback_data'] for row in rows]
            await app.handle_chat_update(query(7, 1, apply))
            assert 'env' in app.cabinets['main'].api.clients
            await app.handle_chat_update(query(99, 1, cancel))
            await app.handle_chat_update(query(99, 1, apply))
            assert 'env' in app.cabinets['main'].api.clients
            await app.handle_chat_update(query(99, 1, 'ws:confirm:main:env:disable'))
            apply = app.tg.calls[-1][1]['reply_markup']['inline_keyboard'][0][0]['callback_data']
            await app.handle_chat_update(query(99, 1, apply))
            await app.handle_chat_update(query(99, 1, apply))
            assert not app.cabinets['main'].api.clients
            assert [entry['action'] for entry in app.db.audit_entries()] == ['tokora_key_disable']
        finally:
            await app.close()
            app.db.close()

    asyncio.run(run())


def test_empty_cabinets_cannot_be_added_twice(monkeypatch):
    async def empty(api):
        return CabinetEvidence(frozenset(), True)

    monkeypatch.setattr('proxima_bot.workspace_app.cabinet_witnesses', empty)

    async def run():
        app = make_app()
        try:
            await app.handle_chat_update(message(1, 99, '/tokora_workspace Восток'))
            other = app.registry.workspaces()[1]['id']
            await app.add_key(99, 'main', KEY_ONE)
            with pytest.raises(ValueError, match='Не удалось отличить'):
                await app.add_key(99, other, KEY_TWO)
            assert not app.registry.credentials(other)
            assert app.can_dispatch('main')
        finally:
            await app.close()
            app.db.close()

    asyncio.run(run())


def test_old_duplicate_registrations_wait_for_verification_before_launching(monkeypatch):
    folder_visible = False

    async def witnesses(api):
        markers = {'folder:abba0001:123'} if folder_visible and 'first' in api.clients else set()
        return CabinetEvidence(frozenset(markers), True)

    monkeypatch.setattr('proxima_bot.workspace_app.cabinet_witnesses', witnesses)
    monkeypatch.setattr('proxima_bot.workspace_api.cabinet_witnesses', witnesses)

    async def run():
        nonlocal folder_visible
        app = make_app()
        try:
            await app.handle_chat_update(message(1, 99, '/tokora_workspace Восток'))
            other = app.registry.workspaces()[1]['id']
            # Pre-upgrade workspaces could already have active keys without verified separation.
            app.cabinets['main'].api.set_keys({'first': KEY_ONE})
            app.cabinets[other].api.set_keys({'second': KEY_TWO})
            for cabinet in app.cabinets.values():
                cabinet.worker.tokora = FundedTokora()
                cabinet.app.db.grant(7, 10)
                cabinet.app.db.grant_proxy_bytes(7,1_000_000_000)
                cabinet.app.db.assign(7, 'account-7')
                cabinet.app.db.queue_task(7, 'Сбор', 'fetch', {'assets': {'accountIds': ['account-7']}})

            await app.verify_existing_cabinets()
            await asyncio.gather(*(cabinet.worker.tick() for cabinet in app.cabinets.values()))
            assert all(not cabinet.worker.tokora.started for cabinet in app.cabinets.values())
            assert not app.registry.distinct('main', other)

            folder_visible = True
            await app.verify_existing_cabinets()
            assert app.registry.distinct('main', other)
            await asyncio.gather(*(cabinet.worker.tick() for cabinet in app.cabinets.values()))
            assert all(len(cabinet.worker.tokora.started) == 1 for cabinet in app.cabinets.values())
        finally:
            await app.close()
            app.db.close()

    asyncio.run(run())


def test_exact_task_probe_distinguishes_cabinets_with_different_recent_pages():
    async def run():
        left_evidence = CabinetEvidence(frozenset({'task:job-left'}), False)
        right_evidence = CabinetEvidence(frozenset({'task:job-right'}), False)
        left = SimpleNamespace(task=AsyncMock(return_value={'id': 'job-left'}))
        right = SimpleNamespace(task=AsyncMock(return_value={'id': 'job-left'}))
        assert await same_cabinet(left, left_evidence, right, right_evidence) is True
        right.task.side_effect = ApiError('job_not_found', 404)
        assert await same_cabinet(left, left_evidence, right, right_evidence) is False
        left.task.assert_awaited_once_with('job-left')

    asyncio.run(run())


def test_folder_evidence_uses_availability_and_can_include_unassigned_accounts():
    async def run():
        folders = {'available': True, 'items': [], 'total': 50, 'unassigned': 50}
        api = SimpleNamespace(call=AsyncMock(return_value=folders),
                              task_page=AsyncMock(return_value={'items': []}))
        assert (await cabinet_witnesses(api)).complete_folders
        folders['available'] = False
        assert not (await cabinet_witnesses(api)).complete_folders

    asyncio.run(run())


def test_folder_created_between_reads_does_not_create_a_false_cabinet_split(monkeypatch):
    async def run():
        left, right = object(), object()
        empty = CabinetEvidence(frozenset(), True)
        shared = CabinetEvidence(frozenset({'folder:abba0001:123'}), True)
        witnesses = AsyncMock(return_value=shared)
        monkeypatch.setattr('proxima_bot.workspace_api.cabinet_witnesses', witnesses)
        assert await same_cabinet(left, shared, right, empty) is True
        assert witnesses.await_args_list[0].args == (right,)

    asyncio.run(run())


def test_delivered_button_remains_bound_when_telegram_response_is_lost():
    async def run():
        app = make_app()
        try:
            await app.handle_chat_update(message(1, 99, '/tokora_workspace Восток'))
            other = app.registry.workspaces()[1]['id']
            transport = app.tg.call

            async def lose_response(method, data, *, timeout=25):
                response = await transport(method, data, timeout=timeout)
                if method == 'sendRichMessage':
                    raise TelegramError(503)
                return response

            app.tg.call = lose_response
            with pytest.raises(TelegramError):
                await app.handle_chat_update(query(99, 1, f'ws:open:{other}'))
            data = app.tg.calls[-1][1]
            callback = data['reply_markup']['inline_keyboard'][0][1]['callback_data']
            lost_message = len(app.tg.calls)
            assert app.registry.message_workspace(99, lost_message) is None
            assert app.registry.callback_route(callback) == (other, 'adm:jobs:all:0')
            assert app.registry.selected(99, 99) == 'main'
            app.tg.call = transport
            await app.handle_chat_update(query(99, 1, 'ws:open:main'))
            await app.handle_chat_update(query(99, lost_message, callback))
            await app.handle_chat_update(query(99, lost_message, 'adm:qpause:on'))
            assert not app.db.dispatch_paused()
            assert not app.cabinets[other].app.db.dispatch_paused()
            await app.handle_chat_update(query(99, 1, f'ws:open:{other}'))
            await app.handle_chat_update(query(99, lost_message, callback))
            assert 'Заказы команды' in str(app.tg.calls[-1][1])
        finally:
            await app.close()
            app.db.close()

    asyncio.run(run())


def test_native_rich_and_inline_buttons_use_the_same_cabinet_route():
    async def run():
        app = make_app()
        try:
            markup = keyboard([('Открыть', 'task:long&value', None)])
            html = (button_row(('Открыть', 'task:long&value', None))
                    + '<tg-button type="copy_text" text="example">Copy</tg-button>')
            await app.cabinets['main'].app.tg.rich(99, html, 'Открыть', markup)
            payload = app.tg.calls[-1][1]
            encoded = payload['reply_markup']['inline_keyboard'][0][0]['callback_data']
            rich = payload['rich_message']['html']
            assert re.search(r'data="([^"]+)"', rich)[1] == encoded
            assert app.registry.callback_route(encoded) == ('main', 'task:long&value')
            assert 'type="copy_text" text="example"' in rich
            assert markup['inline_keyboard'][0][0]['callback_data'] == 'task:long&value'
        finally:
            await app.close()
            app.db.close()

    asyncio.run(run())


def test_reply_to_a_foreign_prompt_cannot_change_current_cabinet_settings():
    async def run():
        app = make_app()
        try:
            await app.handle_chat_update(message(1, 99, '/tokora_workspace Восток'))
            other = app.registry.workspaces()[1]['id']
            primary = await app.cabinets['main'].app.tg.send(99, 'Введи количество главных комментариев')
            await app.handle_chat_update(query(99, 1, f'ws:open:{other}'))
            secondary = app.cabinets[other].app
            secondary.db.save_draft(99, 'order_default', 'commentsPerVideo', {})
            secondary.api.call = AsyncMock(return_value={})
            reply = message(2, 99, '45')
            reply['message']['reply_to_message'] = {'message_id': primary['message_id']}
            await app.handle_chat_update(reply)
            secondary.api.call.assert_not_awaited()
            assert secondary.db.draft(99)['step'] == 'commentsPerVideo'
            assert 'order_defaults' not in secondary.db.preferences(99)
            current = await secondary.tg.send(99, 'Введи количество главных комментариев')
            reply['message']['reply_to_message']['message_id'] = current['message_id']
            await app.handle_chat_update(reply)
            secondary.api.call.assert_not_awaited()
            assert secondary.db.preferences(99)['order_defaults']=={'commentsPerVideo':45}
            assert 'order_defaults' not in app.cabinets['main'].app.db.preferences(99)
        finally:
            await app.close()
            app.db.close()

    asyncio.run(run())


def test_cabinet_cooldown_does_not_consume_the_key_quota():
    async def run():
        api = CabinetAPI(None, 'https://example.invalid', 5)
        api.set_keys({'first': KEY_ONE})
        client = api.clients['first']
        api.budget.blocked_until = float('inf')
        for _ in range(100):
            with pytest.raises(ApiError) as caught:
                await client.reserve_request(background=True)
            assert caught.value.rate_scope == 'account'
        assert not client._request_times and not api.budget.requests
        api.budget.blocked_until = 0
        await client.reserve_request(background=True)
        assert len(client._request_times) == len(api.budget.requests) == 1

    asyncio.run(run())
