import asyncio
from contextlib import closing
from decimal import Decimal
import json

import pytest

from proxima_bot.api import TelegramError
from proxima_bot.config import Config
from proxima_bot.db import Store
from proxima_bot.personal_proxies import parse_personal_proxies
from proxima_bot.proxy_traffic import GB
from proxima_bot.worker import Worker
from test_extended import FakeTG, new_app
from test_worker import FakeTelegram, FakeTokora


class PersonalProvider(FakeTokora):
    only = False
    shared = False

    def __init__(self):
        super().__init__()
        self.inventory = []
        self.writes = []
        self.bound = {}

    async def accounts_for(self,ids):
        records=await super().accounts_for(ids)
        for aid, record in records.items():
            record['proxyId']=self.bound.get(aid)
        return records

    async def call(self,method,path,**kwargs):
        if method!='GET':
            self.writes.append((method,path,kwargs.get('payload')))
        if path=='/v1/proxies/balance':
            return {'hasPackage':self.shared,'status':'ok' if self.shared else 'none','remainingBytes':GB}
        if path in ('/v1/proxies/check','/v1/accounts/check'):
            return {'state':'idle' if method=='GET' else 'running'}
        if path=='/v1/posts/queue':
            return {'active':0}
        if path=='/v1/proxies' and method=='GET':
            return {'items':self.inventory,'ownOnly':self.only}
        if path=='/v1/proxies' and method=='POST':
            assert kwargs['payload']['replaceEngine'] is False
            self.inventory=[{'id':'proxy1','address':'https://secret:hidden@8.8.8.8:8080','status':'valid'}]
            return {'import':{'added':1,'duplicates':0},'items':self.inventory}
        if method=='PUT' and path.endswith('/proxy'):
            aid=path.split('/')[-2]
            pid=kwargs['payload']['proxyId']
            self.bound[aid]=pid
            return {'accountId':aid,'proxyId':pid}
        raise AssertionError((method,path))


def test_personal_import_validates_formats_and_masks_credentials():
    lines, invalid, dup, count = parse_personal_proxies('\n'.join((
        'socks5://login:secret@8.8.8.8:8080', '8.8.4.4:1234:user:other-secret',
        'socks5://login:secret@8.8.8.8:8080', 'socks5://127.0.0.1:2222', 'unknown',
    )))
    assert lines==['socks5://login:secret@8.8.8.8:8080','http://user:other-secret@8.8.4.4:1234']
    assert (invalid,dup,count)==([4,5],1,5)


def test_personal_feature_admin_toggle_import_and_private_binding():
    async def run():
        app=new_app()
        api=app.api=PersonalProvider()
        with closing(app.db) as db:
            db.unassign(8,'acc8')
            app.personal_proxy_workspace_ready=lambda:True
            app.personal_proxy_target_allowed=lambda uid: uid==7
            provider_name='tok'+'ora'
            data='http://private-user:private-password@8.8.8.8:8080\ninvalid'
            await app.callback(99,{'data':'pp:attach'})
            await app.input_draft(99,'7')
            assert db.personal_proxy_config()['member_id']==7
            assert not db.personal_proxy_config()['uploads_enabled']
            await app.callback(7,{'data':'pp:upload'})
            assert db.draft(7) is None
            assert 'Владелец выключил загрузку' in app.tg.out[-1][1]
            await app.callback(8,{'data':'pp:uploads:1'})
            assert not db.personal_proxy_config()['uploads_enabled']
            await app.callback(99,{'data':'pp:uploads:1'})
            await app.callback(7,{'data':'pp:upload'})
            await app.callback(99,{'data':'pp:uploads:0'})
            await app.personal_proxy_message(7,{'text':data},db.draft(7))
            assert not api.writes
            await app.callback(99,{'data':'pp:uploads:1'})
            await app.callback(7,{'data':'pp:upload'})
            await app.personal_proxy_message(7,{'text':data},db.draft(7))
            assert db.conn.execute('SELECT added,invalid FROM personal_proxy_imports').fetchone()[:]==(1,1)
            assert 'Ошибки формата' in app.tg.out[-1][1]
            assert all('private-password' not in message and provider_name not in message.lower() for _,message,_ in app.tg.out)
            await app.callback(7,{'data':'pp:bind'})
            assert api.bound=={'acc7':'proxy1'}
            await app.callback(8,{'data':'pp:bind'})
            assert len([w for w in api.writes if w[0]=='PUT'])==1
    asyncio.run(run())


def test_personal_txt_upload_uses_message_entry_and_attempts_to_remove_secrets():
    class Provider(PersonalProvider):
        inventory_reads=0

        async def call(self,method,path,**kwargs):
            if (method,path)==('GET','/v1/proxies'):
                self.inventory_reads+=1
            return await super().call(method,path,**kwargs)

    class Telegram(FakeTG):
        deleted=[]
        updates=[]

        async def rich(self,uid,rich,plain,markup=None):
            await super().rich(uid,rich,plain,markup)
            return {'message_id':101,'rich_message':True}

        async def edit_rich(self,uid,message_id,rich,markup):
            self.updates.append((uid,message_id,rich,markup))

        async def fetch_upload(self,key,limit):
            assert key=='file' and limit==100*1024
            return 'http://secret:password@8.8.8.8:80\n'.encode('utf-16'), '/path'

        async def call(self,method,body):
            assert method=='deleteMessage'
            self.deleted.append(body)

    async def run():
        app=new_app()
        app.api=Provider()
        app.personal_proxy_target_allowed=lambda uid: uid==7
        app.tg=Telegram()
        with closing(app.db) as db:
            db.conn.execute('UPDATE personal_proxy_config SET member_id=7,uploads_enabled=1')
            await app.callback(7,{'data':'pp:upload'})
            await app.handle({'message':{'message_id':42,'chat':{'type':'private','id':7},'from':{'id':7},
                                         'document':{'file_name':'proxies.txt','file_id':'file'}}})
            assert app.tg.deleted==[{'chat_id':7,'message_id':42}]
            assert db.draft(7) is None and 'Добавлено' in app.tg.out[-1][1]
            assert ('POST','/v1/proxies/check',{'ids':['proxy1']}) in app.api.writes
            assert app.api.inventory_reads==1
            assert 'pp:mine' in str(app.tg.out[-1][2])
            assert all('secret:password' not in message for _,message,_ in app.tg.out)
            await app.live_cards.tick()
            assert len(app.tg.updates)==1
            uid,message_id,body,markup=app.tg.updates[0]
            assert (uid,message_id)==(7,101) and 'Прошли проверку</td><td>1' in body
            assert 'pp:bind' in str(markup)
    asyncio.run(run())


def test_private_order_waits_for_only_mode_and_never_spends_paid_bytes():
    async def run():
        with closing(Store(':memory:')) as db:
            db.grant(7,30)
            db.assign(7,'acc7')
            db.assign(8,'acc8')
            db.set_proxy_limit(7,0)
            db.grant_proxy_bytes(7,GB)
            db.conn.execute('UPDATE personal_proxy_config SET member_id=7')
            payload={'assets':{'accountIds':['acc7']}}
            with pytest.raises(ValueError):
                db.queue_task(8,'Чужой','fetch',{'assets':{'accountIds':['acc8']}})
            tid=db.queue_task(7,'Свой','fetch',payload)
            api=PersonalProvider()
            api.inventory=[{'id':'proxy1','status':'valid','address':'proxy.example:8080'}]
            worker=Worker(db,api,FakeTelegram(),Config('bot','key',99,dispatch_enabled=True))
            await worker.tick()
            assert db.task(tid)['error_code']=='personal_proxy_required' and not api.started
            assert not api.bound
            api.only=True
            api.shared=True
            db.conn.execute('UPDATE tasks SET target_retry_at=0 WHERE task_id=?',(tid,))
            await worker.tick()
            assert not api.started
            assert not api.bound
            api.shared=False
            db.conn.execute('UPDATE tasks SET target_retry_at=0 WHERE task_id=?',(tid,))
            await worker.tick()
            assert db.task(tid)['proxy_mode']=='personal' and len(api.started)==1
            assert api.bound=={'acc7':'proxy1'}
            assert db.transition(tid,'running',snapshot={'proxyBytes':1000})
            usage=db.proxy_overview(7)
            assert (usage['paid'],usage['credit'],usage['used'],usage['personal'])==(0,GB,1000,1000)
    asyncio.run(run())


def test_explicit_package_order_checks_account_source_and_charges_existing_credit():
    async def run():
        with closing(Store(':memory:')) as db:
            db.grant(7,30)
            db.assign(7,'acc7')
            db.grant_proxy_bytes(7,GB)
            db.uses_proxy_packages=lambda uid: uid==7
            tid=db.queue_task(7,'Трафик из пакетов','fetch',{'assets':{'accountIds':['acc7']}})
            api=PersonalProvider()
            api.shared=True
            api.sessions={'acc7':{'accountId':'acc7','status':'active','proxySource':'own'}}
            worker=Worker(db,api,FakeTelegram(),Config('bot','key',99,dispatch_enabled=True))
            await worker.tick()
            assert not api.started and db.task(tid)['error_code']=='purchased_proxy_required'
            api.sessions['acc7']['proxySource']='tokora'
            db.conn.execute('UPDATE tasks SET target_retry_at=0 WHERE task_id=?',(tid,))
            await worker.tick()
            assert len(api.started)==1 and db.task(tid)['proxy_mode']=='purchased'
            db.transition(tid,'running',snapshot={'proxyBytes':1000})
            stats=db.proxy_overview(7)
            assert (stats['credit'],stats['paid'],stats['personal'])==(GB-1000,1000,0)
    asyncio.run(run())


def test_owner_prices_packs_and_gets_purchase_alert_again_after_delivery_failure(monkeypatch):
    class Messenger(FakeTG):
        fail=True

        async def send(self,uid,text,markup=None,**kw):
            if self.fail and 'Куплен пакет прокси' in text:
                raise TelegramError(503,'unavailable')
            return await super().send(uid,text,markup,**kw)

    class Gateway:
        testnet=False

        async def request(self,*_args):
            return {'id':'merchant'}

    async def run():
        monkeypatch.delenv('XROCKET_TESTNET',raising=False)
        app=new_app()
        app.tg=Messenger()
        app.api=PersonalProvider()
        app.api.shared=True
        client=Gateway()
        app.payment_client=lambda:client
        with closing(app.db) as db:
            db.set_proxy_limit(7,0)
            db.grant_proxy_bytes(8,2*GB)
            await app.callback(99,{'data':'traffic:pack:5'})
            await app.input_draft(99,'3,75')
            await app.callback(99,{'data':'traffic:sales:1'})
            assert app.proxy_pack_prices()=={5:'3.75'}
            row=app.reserve_invoice(7,5,client,'proxy')
            assert (row['amount'],row['proxy_bytes'])==('3.75',5*GB)
            app.confirm_receipt(row,Decimal('3.6'))
            app.confirm_receipt(row,Decimal('3.6'))
            assert db.outstanding_proxy_credit()==7*GB
            await app.notify_proxy_sales()
            alert=db.conn.execute('SELECT sent_at,retry_at FROM proxy_sale_alerts').fetchone()
            assert alert['sent_at']==0 and alert['retry_at']>0
            db.conn.execute('UPDATE proxy_sale_alerts SET retry_at=0')
            app.tg.fail=False
            await app.notify_proxy_sales()
            await app.notify_proxy_sales()
            deliveries=[(uid,text) for uid,text,_ in app.tg.out if 'Куплен пакет прокси' in text]
            assert len(deliveries)==1 and deliveries[0][0]==99
            assert '3.75 USDT' in deliveries[0][1] and '6 ГБ' in deliveries[0][1]
    asyncio.run(run())


def test_owner_sees_manual_proxies_and_empty_balance_when_sales_are_blocked():
    class Gateway:
        testnet=False

        async def request(self,*args):
            return {'id':'merchant'}

    class MixedProvider(PersonalProvider):
        async def call(self,method,path,**kwargs):
            if path=='/v1/proxies':
                return {'items':[{'id':'manual','address':'http://user:password@8.8.8.8:80'}]}
            if path=='/v1/proxies/balance':
                return {'hasPackage':True,'remainingBytes':0,'status':'exhausted'}
            return await super().call(method,path,**kwargs)

    async def run():
        app=new_app()
        app.api=MixedProvider()
        app.payment_client=lambda:Gateway()
        with closing(app.db):
            app.db.conn.execute("INSERT INTO proxy_pack_prices VALUES (5,'4')")
            await app.callback(99,{'data':'traffic:sales:1'})
            assert not app.db.proxy_config()['sales_enabled']
            _,text,markup=app.tg.out[-1]
            assert 'Прокси, добавленные вручную · <b>1</b>' in text
            assert 'Доступный пакетный трафик · <b>0 Б</b>' in text
            assert 'password' not in text
            assert any(button['callback_data']=='ws:menu' for row in markup['inline_keyboard'] for button in row)
    asyncio.run(run())


def test_shared_order_with_paid_credit_waits_when_stock_is_empty():
    async def run():
        with closing(Store(':memory:')) as db:
            db.grant(7,30)
            db.assign(7,'acc7')
            db.set_proxy_limit(7,0)
            db.grant_proxy_bytes(7,GB)
            tid=db.queue_task(7,'Общий','fetch',{'assets':{'accountIds':['acc7']}})
            api=PersonalProvider()
            worker=Worker(db,api,FakeTelegram(),Config('bot','key',99,dispatch_enabled=True))
            await worker.tick()
            assert db.task(tid)['error_code']=='shared_proxy_stock_empty' and not api.started
            db.conn.execute('UPDATE tasks SET target_retry_at=0 WHERE task_id=?',(tid,))
            api.shared=True
            await worker.tick()
            assert len(api.started)==1 and db.task(tid)['state']=='running'
            assert 'proxy_mode' not in json.dumps(api.started[0])
    asyncio.run(run())
