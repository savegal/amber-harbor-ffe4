import asyncio
from contextlib import closing
from dataclasses import replace
from unittest.mock import AsyncMock
from urllib.parse import urlsplit

import pytest

from import_inventory_fake import with_inventory
from proxima_bot.flash import FLASH_STORE_PRODUCT
from proxima_bot.imports import import_and_assign
from proxima_bot.message_privacy import FLASH_PROVIDER_URL
from proxima_bot.proxy_traffic import GB
from proxima_bot.worker import Worker
from test_extended import button_callback, new_app
from test_personal_proxy_sales import PersonalProvider
from test_workspaces import make_app, message, query


class OwnInventory(PersonalProvider):
    def __init__(self):
        super().__init__()
        self.inventory = [{'id':'legacy','address':'legacy.example:8080','createdAt':1,'status':'valid'}]
        self.import_sizes=[]

    async def account_page(self,offset,limit=100):
        rows=[{'accountId':aid,'proxyId':pid,'proxy':None} for aid,pid in self.bound.items()]
        return {'accounts':rows[offset:offset+limit],'total':len(rows)}

    async def call(self,method,path,**kwargs):
        if method=='PUT' and path.endswith('/proxy') and kwargs['payload']=={'proxy':None}:
            aid=path.split('/')[-2]
            del self.bound[aid]
            return {'accountId':aid,'proxyId':None,'proxy':None}
        if path=='/v1/proxies' and method=='POST':
            lines=kwargs['payload']['lines']
            self.import_sizes.append(len(lines))
            rows=[]
            for line in lines:
                host=urlsplit(line).hostname
                rows.append({'id':host.split('.')[0],'address':host+':8080','createdAt':2,'status':'valid'})
            self.inventory.extend(rows)
            return {'items':rows,'import':{'added':len(rows),'duplicates':0}}
        if path=='/v1/proxies' and method=='DELETE':
            ids=set(kwargs['payload']['ids'])
            self.inventory=[row for row in self.inventory if row['id'] not in ids]
            return {}
        return await super().call(method,path,**kwargs)


def test_personal_account_import_and_checks_only_use_confirmed_own_lines():
    class Provider(OwnInventory):
        only=True
        @with_inventory
        async def call(self,method,path,**kwargs):
            if path=='/v1/accounts/import/check':
                return {'exists':False,'accountId':None,'uid':'123','hidden':False}
            if path=='/v1/accounts/import':
                assert kwargs['payload']['proxyId']=='mine'
                return {'created':True,'ready':True,'account':{'accountId':'fresh','folderId':'01234567',
                                                              'proxyId':'mine','proxySource':'own'}}
            return await super().call(method,path,**kwargs)

    async def run():
        app=new_app()
        with closing(app.db) as db:
            db.paid_tokora_only=db.owned_proxies_only=True
            app.api=api=Provider()
            await app.pool_checks.open(7,7)
            await app.pool_checks.start(7,db.draft(7)['data']['token'])
            assert not app.pool_checks.running_id and not api.writes
            db.conn.execute('UPDATE personal_proxy_config SET member_id=7')
            line={'id':'mine','address':'proxy.example:8080','createdAt':12,'status':'valid'}
            api.inventory.append(line)
            db.conn.execute('INSERT INTO personal_proxy_lines VALUES ("mine",7,?)',(db.personal_line_identity(line),))
            data={'cookies':[{'name':'sessionid','value':'test'}],'folderId':'01234567','proxyId':'legacy'}
            summary=await import_and_assign(api,db,7,[data],self_service=True)
            assert summary.assigned==1 and db.account_assignee('fresh')==7
            api.bound={'acc7':'legacy','fresh':'mine'}
            await app.pool_checks.open(7,7)
            await app.pool_checks.start(7,db.draft(7)['data']['token'])
            assert not app.pool_checks.running_id and not api.writes
            line['createdAt']+=1
            summary=await import_and_assign(api,db,7,[data],self_service=True)
            assert not summary.assigned and 'проверь свои прокси' in summary.stopped
    asyncio.run(run())


def test_changed_binding_pauses_only_personal_job_and_keeps_latest_usage():
    class Provider(OwnInventory):
        only=True
        checking=False
        async def call(self,method,path,**kwargs):
            if path=='/v1/proxies/check' and self.checking:
                return {'state':'running'}
            if path=='/v1/tasks/job1/pause':
                return {'id':'job1','state':'paused','proxyBytesAtLeast':900}
            return await super().call(method,path,**kwargs)

    async def run():
        app=new_app()
        with closing(app.db) as db:
            db.paid_tokora_only=db.owned_proxies_only=True
            app.api=api=Provider()
            db.conn.execute('UPDATE personal_proxy_config SET member_id=7')
            db.grant_proxy_bytes(7,GB)
            line={'id':'mine','address':'proxy.example:8080','createdAt':12,'status':'valid'}
            api.inventory.append(line)
            db.conn.execute('INSERT INTO personal_proxy_lines VALUES ("mine",7,?)',(db.personal_line_identity(line),))
            task=db.queue_task(7,'Свой','fetch',{'assets':{'accountIds':['acc7']}})
            worker=Worker(db,api,app.tg,replace(app.cfg,dispatch_enabled=True))
            await worker.tick()
            assert db.launch_proxy_bindings(task)=={'acc7':'mine'}
            api.checking=True
            with pytest.raises(ValueError,match='завершения проверки прокси'):
                await worker.personal_proxy_readiness(7,['acc7'])
            api.checking=False
            api.bound['acc7']='legacy'
            api.final['job1']={'id':'job1','state':'running','proxyBytes':700}
            await worker.refresh()
            assert db.task(task)['state']=='paused' and db.task(task)['error_code']=='personal_proxy_required'
            assert 'pp:mine' in str(app.render_task(dict(db.task(task)))[2])
            assert db.task(task)['proxy_exact']==0 and db.task(task)['proxy_bytes']==900
            assert db.proxy_overview(7)['personal']==900 and db.proxy_overview(7)['credit']==GB
    asyncio.run(run())


def test_owner_trial_in_main_is_dry_by_default_and_write_permit_is_single_use():
    async def run():
        ws=make_app()
        try:
            app=ws.cabinets['main'].app
            app.api=api=OwnInventory()
            await ws.admission.request(7,{'first_name':'Test'})
            await ws.admission.decide(7,'pending',True)
            ws.db.grant(7,30)
            async def press(uid,action):
                await ws.handle_chat_update(query(uid,1,ws.registry.pack_callback('main',action)))
            panel='ws:proxy-policy:7:trial'
            await press(7,panel+'-on')
            assert not ws.db.proxy_trial(7)
            await press(99,panel+'-on')
            assert ws.db.proxy_mode_for(7)=='personal' and ws.db.proxy_mode_for(8)=='shared'
            await press(99,panel+'-file')
            assert ws.db.proxy_trial(7)['permit_until']==0
            await press(7,'pp:upload')
            line='http://user:testpass@p1.example:8080'
            await ws.handle_chat_update(message(21,7,line))
            assert not api.import_sizes and 'Проверка файла' in str(ws.tg.calls[-1])
            api.only=True
            await press(99,panel+'-file')
            await ws.handle_chat_update(message(22,7,line))
            assert not api.import_sizes, 'An existing preview must not silently turn into a write'
            await press(7,'pp:upload')
            await ws.handle_chat_update(message(23,7,line))
            await ws.handle_chat_update(message(24,7,'http://p2.example:8080'))
            assert api.import_sizes==[1] and ws.db.proxy_trial(7)['permit_until']==0
            assert 'testpass' not in str(ws.tg.calls)
            assert 'testpass' not in '\n'.join(ws.db.conn.iterdump())
            await press(99,panel+'-off')
            assert not ws.db.proxy_trial(7) and ws.db.proxy_mode_for(7)=='shared'
        finally:
            await ws.close()
            ws.db.close()
    asyncio.run(run())


def test_upload_stops_on_replacement_before_sending_the_next_batch():
    class Replaces(OwnInventory):
        async def call(self,method,path,**kw):
            if path=='/v1/proxies' and method=='POST':
                self.inventory.clear()
            return await super().call(method,path,**kw)
    async def run():
        app=new_app()
        with closing(app.db) as db:
            app.api=api=Replaces()
            app.personal_proxy_target_allowed=lambda uid:uid==7
            db.owned_proxies_only=True
            db.conn.execute('UPDATE personal_proxy_config SET member_id=7,uploads_enabled=1')
            await app.personal_proxy_callback(7,'pp:upload')
            await app.personal_proxy_message(7,{'text':'\n'.join(f'http://p{i}.example:8080' for i in range(500))},db.draft(7))
            assert api.import_sizes==[100]
            assert 'Импорт остановлен' in app.tg.out[-1][1]
            assert any(uid==99 and 'сохранность' in text for uid,text,_ in app.tg.out)
            assert not db.conn.execute('SELECT 1 FROM personal_proxy_lines').fetchone()
    asyncio.run(run())


def test_owner_import_detects_disappearing_previous_rows():
    async def run():
        app=new_app()
        with closing(app.db):
            app.api=PersonalProvider()
            app.api.inventory=[{'id':'prev','address':'previous.example:80','createdAt':0}]
            await app.callback(99,{'data':'px:import'})
            await app.handle(message(11,99,'proxy.example:8080'))
            await app.callback(99,{'data':button_callback(app,'px:save_import:')})
            assert 'Состав прокси не совпал' in app.tg.out[-1][1]
            assert 'previous.example' not in str(app.tg.out)
    asyncio.run(run())


@pytest.mark.parametrize('actual,reason,paused',[
    ('foreign','foreign',True),(None,'unknown',True),('legacy','outside',True),
    ('own2','changed',False),('mine','failed',False),('tokora','tokora',True),('counter','rebind',False)])
def test_live_checks_separate_confirmed_foreign_from_single_failure_and_missing_data(actual,reason,paused):
    class Provider(OwnInventory):
        only=True
        async def call(self,method,path,**kw):
            if path=='/v1/tasks/job1/pause':
                self.final['job1']={'id':'job1','state':'paused','proxyBytesAtLeast':900}
                return self.final['job1']
            return await super().call(method,path,**kw)
    async def run():
        app=new_app()
        with closing(app.db) as db:
            db.paid_tokora_only=db.owned_proxies_only=True
            app.api=api=Provider()
            db.conn.execute('UPDATE personal_proxy_config SET member_id=7')
            db.assign(7,'extra')
            for pid,uid in [('mine',7),('own2',7),('foreign',8)]:
                line={'id':pid,'address':'same.example:8080','createdAt':0,'status':'valid'}
                api.inventory.append(line)
                db.conn.execute('INSERT INTO personal_proxy_lines VALUES (?,?,?)',(pid,uid,db.personal_line_identity(line)))
            api.bound={'acc7':'mine','extra':'own2'}
            task=db.queue_task(7,'Test','fetch',{'assets':{'accountIds':db.account_ids(7)}})
            worker=Worker(db,api,app.tg,replace(app.cfg,dispatch_enabled=True))
            await worker.tick()
            assert db.launch_proxy_bindings(task)==api.bound
            api.bound['acc7']='mine' if actual=='counter' else None if actual=='tokora' else actual
            if actual=='mine':
                api.inventory[1]['status']='failed'
            api.sessions={'acc7':{'accountId':'acc7','status':'expired' if actual=='mine' else 'active',
                        'proxySource':'tokora' if actual=='tokora' else 'own'},'extra':{'accountId':'extra','status':'active'}}
            api.final['job1']={'id':'job1','state':'running','proxyBytes':700,'proxyRebinds':2}
            await worker.refresh()
            await worker.refresh()
            assert (db.task(task)['state']=='paused')==paused
            found={r['reason']:r['account_id'] for r in db.proxy_findings(task)}
            if actual=='counter':
                assert found=={'rebind':''}
            else:
                assert found[reason]=='acc7' and ('foreign' in found)==(actual=='foreign')
                assert 'acc7' in app.render_admin_job(db.task(task))[1]
            assert sum(uid==99 and 'привязок прокси' in msg for uid,msg,_ in app.tg.out)==1
            assert 'same.example' not in str(app.tg.out)
    asyncio.run(run())


def test_two_personal_files_leave_tokora_selected_and_delete_only_imported_rows():
    async def run():
        workspace=make_app()
        try:
            uid=7
            await workspace.admission.request(uid,{'first_name':'Трафер'})
            await workspace.admission.decide(uid,'pending',True)
            destination=workspace.registry.create_workspace('Мои аккаунты')
            cabinet=workspace.open_cabinet(workspace.registry.workspace(destination))
            app=cabinet.app
            api=app.api=OwnInventory()
            cabinet.worker.tokora=app.flash_lite.api=api
            cabinet.api.clients={'fixture':object()}
            workspace.registry.allow_member(destination,uid)
            app.db.grant(uid,30)
            app.db.assign(uid,'acc7')
            app.db.conn.execute('UPDATE personal_proxy_config SET member_id=?',(uid,))
            workspace.db.grant(uid,30)
            workspace.db.grant_proxy_bytes(uid,3*GB)
            def button(route):
                keys=workspace.tg.calls[-1][1]['reply_markup']['inline_keyboard']
                return next(b['callback_data'] for row in keys for b in row if 'callback_data' in b
                            and workspace.registry.callback_route(b['callback_data'])[1]==route)
            await workspace.handle_chat_update(query(uid,1,workspace.registry.pack_callback('main','ws:proxy:'+destination)))
            keys=workspace.tg.calls[-1][1]['reply_markup']['inline_keyboard']
            assert [b['url'] for row in keys for b in row if 'url' in b]==[FLASH_PROVIDER_URL]
            await workspace.handle_chat_update(query(uid,2,button('pp:upload')))
            assert workspace.registry.selected(uid,99)=='main'
            assert workspace.personal_import_states()[uid]==[(destination,'import')]
            assert workspace.is_personal_proxy_upload_waiting(uid)
            files={str(n):'\n'.join(f'http://p{i}.example:8080' for i in range(start,end)).encode()
                   for n,start,end in ((1,0,3000),(2,3000,5000),(3,5000,5001))}

            async def fetch(file_id,limit):
                assert limit==3*1024*1024
                return files[file_id],'/tmp/test'

            app.tg.fetch_upload=fetch
            for i in range(1,4):
                await workspace.handle_chat_update({'message':{'message_id':100+i,'from':{'id':uid},'chat':{'id':uid,'type':'private'},
                    'document':{'file_id':str(i),'file_name':f'proxies-{i}.txt'}}})
                if i==2:
                    use_own=button('ws:proxy-use-own:'+destination)
                    finish=button('pp:finish-upload')
                assert workspace.registry.selected(uid,99)=='main'
            assert api.import_sizes==[100]*50
            assert app.db.conn.execute('SELECT count(*) FROM personal_proxy_lines').fetchone()[0]==5000
            assert workspace.db.proxy_overview(uid)['credit']==3*GB
            await workspace.handle_chat_update(query(uid,4,finish))
            assert not workspace.is_personal_proxy_upload_waiting(uid)
            assert set(api.writes[-1][2]['ids'])=={f'p{i}' for i in range(5000)}
            await workspace.handle_chat_update(query(uid,5,use_own))
            assert workspace.registry.selected(uid,99)=='main'
            confirm=button('ws:proxy-confirm-own:'+destination)
            await workspace.handle_chat_update(query(uid,6,confirm))
            assert workspace.registry.selected(uid,99)=='main', 'ownOnly=false must block choosing the pool'
            api.only=True
            await workspace.handle_chat_update(query(uid,7,confirm))
            assert workspace.registry.selected(uid,99)==destination
            await workspace.handle_chat_update(query(uid,8,button('proxies')))
            await workspace.handle_chat_update(query(uid,9,button('pp:bind')))
            assert 'acc7' in api.bound
            reason,bindings=await cabinet.worker.personal_proxy_readiness(uid,['acc7'],autofill=True)
            assert not reason and bindings['acc7']!='legacy'
            await app.personal_proxy_callback(uid,'pp:clear-own')
            draft=app.db.draft(uid)
            await app.personal_proxy_callback(uid,'pp:clear-own:'+draft['data']['nonce'])
            assert [row['id'] for row in api.inventory]==['legacy']
            assert not api.bound
            assert app.db.conn.execute('SELECT count(*) FROM personal_proxy_lines').fetchone()[0]==0
        finally:
            await workspace.close()
            workspace.db.close()
    asyncio.run(run())


def test_flash_stays_hidden_from_normal_purchase_and_retains_paid_history():
    async def run():
        workspace=make_app()
        try:
            app=workspace.cabinets['main'].app
            app.db.grant(7,30)
            app.proxies=AsyncMock()
            app.db.conn.execute('UPDATE flash_config SET shop_enabled=1')
            app.db.conn.execute("""INSERT INTO payment_invoices
                (client_id,user_id,days,amount,testnet,application_id,state,created_at,product,proxy_bytes)
                VALUES ('px_fixture',7,0,'5',0,'merchant','paid',1,?,?)""",(FLASH_STORE_PRODUCT,GB))
            app.db.conn.execute("INSERT INTO flash_orders(client_id) VALUES ('px_fixture')")
            await app.payments_callback(7,'pay:budget')
            await app.payments_callback(7,'pay:budget:buy:5:0123456789abcdef')
            assert app.proxies.await_count==2
            assert not app.flash_shop_controls(7)
            assert not app.proxy_store_controls(7,purchase_source='main')
            assert app.flash_order('px_fixture')['user_id']==7
        finally:
            await workspace.close()
            workspace.db.close()
    asyncio.run(run())
