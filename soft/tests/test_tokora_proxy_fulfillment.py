import asyncio
from contextlib import closing
from dataclasses import replace
from decimal import Decimal
from types import SimpleNamespace

from import_inventory_fake import with_inventory
from proxima_bot.api import ApiError
from proxima_bot.imports import import_and_assign
from proxima_bot.proxy_traffic import GB, PROXY_BUDGET_HOLD
from proxima_bot.worker import Worker
from test_extended import button_callback, new_app
from test_workspaces import FundedTokora, make_app


class TokoraStock(FundedTokora):
    capacity = 0

    def __init__(self):
        super().__init__()
        self.actions = []

    async def call(self, method, path, **kwargs):
        if path == '/v1/proxies/balance':
            return {'hasPackage': bool(self.capacity), 'status': 'ok' if self.capacity else 'none',
                    'remainingBytes': self.capacity}
        if method == 'POST' and path.startswith('/v1/tasks/'):
            task_id, action = path.split('/')[-2:]
            self.actions.append((task_id,action))
            self.final[task_id] = {'id':task_id,'state':'paused' if action=='pause' else 'running'}
            return self.final[task_id]
        return await super().call(method,path,**kwargs)


class MixedTokora(TokoraStock):
    inventory={'mode':'engine','tokoraLines':0,'items':[{'id':'bot-0','address':'hidden.example:8080'}]}

    async def call(self,method,path,**kwargs):
        if path=='/v1/proxies':
            return self.inventory
        return await super().call(method,path,**kwargs)


def open_market(app):
    app.api = TokoraStock()
    app.db.paid_tokora_only = True
    app.db.conn.execute("UPDATE proxy_traffic_config SET sales_enabled=1,price_gb='1'")
    app.db.conn.execute("UPDATE payment_config SET application_id='test'")


def confirm(app, uid, gb):
    invoice = app.reserve_invoice(uid, gb, SimpleNamespace(testnet=False), 'proxy')
    app.confirm_receipt(invoice,Decimal(gb))
    app.confirm_receipt(invoice,Decimal(gb))
    return invoice['client_id']


def queue(app, uid=7):
    db=app.db
    return db.queue_task(uid,'Заказ','fetch',{'assets':{'accountIds':db.account_ids(uid)}})


def test_account_import_needs_balance_and_confirmed_tokora_source():
    class Provider(TokoraStock):
        source='own'
        mixed=False
        @with_inventory
        async def call(self,method,path,**kwargs):
            if self.mixed and path=='/v1/proxies':
                return MixedTokora.inventory
            if path=='/v1/accounts/import/check':
                return {'exists':False,'accountId':None,'uid':'123','hidden':False}
            if path=='/v1/accounts/import':
                self.actions.append(method)
                assert 'proxyId' not in kwargs['payload']
                return {'created':True,'ready':True,'account':{'accountId':'fresh','folderId':'01234567',
                                                              'proxySource':self.source}}
            return await super().call(method,path,**kwargs)

    async def run():
        app=new_app()
        with closing(app.db) as db:
            open_market(app)
            api=Provider()
            api.capacity=3*GB
            data={'cookies':[{'name':'sessionid','value':'test'}],'folderId':'01234567','proxyId':'foreign'}
            summary=await import_and_assign(api,db,7,[data],self_service=True)
            assert not api.actions and 'Нет доступного трафика' in summary.stopped
            db.grant_proxy_bytes(7,GB)
            api.mixed=True
            summary=await import_and_assign(api,db,7,[data],self_service=True)
            assert not api.actions and 'сам выбирает прокси при импорте' in summary.stopped
            api.mixed=False
            await import_and_assign(api,db,7,[data],self_service=True)
            assert api.actions==['POST'] and db.account_assignee('fresh') is None
            api.source='tokora'
            await import_and_assign(api,db,7,[data],self_service=True)
            assert db.account_assignee('fresh')==7
    asyncio.run(run())


def test_mixed_cabinet_can_enable_sales_and_issue_only_confirmed_stock(monkeypatch):
    class Gateway:
        testnet=False
        async def request(self,*_args):
            return {'id':'merchant'}
    async def run():
        monkeypatch.delenv('XROCKET_TESTNET',raising=False)
        app=new_app()
        with closing(app.db) as db:
            open_market(app)
            db.conn.execute('UPDATE proxy_traffic_config SET sales_enabled=0')
            app.payment_client=lambda:Gateway()
            app.api=MixedTokora()
            app.api.capacity=2_123_000_000
            app.cabinet_dispatch_allowed=lambda:False
            await app.proxy_traffic_callback(99,'traffic:sales:1')
            assert not db.proxy_config()['sales_enabled']
            app.cabinet_dispatch_allowed=lambda:True
            await app.proxy_traffic_callback(99,'traffic:sales:1')
            assert db.proxy_config()['sales_enabled']
            await app.proxy_stock_screen(99)
            msg=app.tg.out[-1][1]
            assert 'Свободно сверх оплаченного' in msg and 'Прокси, добавленные вручную' in msg
            assert 'hidden.example' not in msg and 'Заблокирована' not in msg
            await app.proxy_offer_screen(7,1)
            assert 'pay:proxy:buy:1:1' in str(app.tg.out[-1][2])
            assert 'Пакет под заказ' not in app.tg.out[-1][1]
            first=confirm(app,7,1)
            await app.reconcile_proxy_purchases()
            assert db.proxy_overview(7)['credit']==GB
            await app.proxy_offer_screen(7,3)
            assert 'Пакет под заказ' in app.tg.out[-1][1]
            second=confirm(app,7,3)
            await app.reconcile_proxy_purchases()
            assert db.proxy_overview(7)['credit']==GB
            assert dict(db.conn.execute('SELECT client_id,state FROM proxy_fulfillments'))=={first:'active',second:'waiting'}
            app.api.inventory={**app.api.inventory,'ownOnly':True}
            await app.proxy_stock_screen(99)
            assert 'Заблокирована' in app.tg.out[-1][1]
            await app.payments_callback(7,'pay:proxy:buy:3:3')
            assert not app.pending_invoice(7,'proxy')
    asyncio.run(run())


def test_mixed_cabinet_rechecks_paid_account_bindings_on_launch_and_rebind():
    class Provider(MixedTokora):
        source='own'
        async def accounts_for(self,ids):
            rows=await super().accounts_for(ids)
            for row in rows.values():
                row['proxySource']=self.source
                row['proxyPolicy']='shop' if self.source=='tokora' else 'pinned'
            return rows
    async def run():
        app=new_app()
        with closing(app.db) as db:
            open_market(app)
            app.api=api=Provider()
            api.capacity=3*GB
            db.grant_proxy_bytes(7,GB)
            db.assign(7,'second')
            order=queue(app)
            worker=Worker(db,api,app.tg,replace(app.cfg,dispatch_enabled=True))
            await worker.tick()
            assert not api.started and db.task(order)['error_code']=='purchased_proxy_required'
            api.source='tokora'
            db.conn.execute('UPDATE tasks SET target_retry_at=0 WHERE task_id=?',(order,))
            await worker.tick()
            assert len(api.started)==1 and db.task(order)['state']=='running'
            folder=api.started[0]['accountFolder']
            api.folders[folder]['acc7']['proxySource']='own'
            api.folders[folder]['acc7']['status']='expired'
            api.final['job1']={'id':'job1','state':'running','proxyRebinds':1,'proxyBytes':300}
            await worker.refresh()
            assert not api.actions and db.task(order)['state']=='running'
            assert [row['reason'] for row in db.proxy_findings(order)]==['paid_expired_source']
            api.folders[folder]['acc7']['status']='active'
            await worker.refresh()
            assert api.actions==[('job1','pause')]
            assert db.task(order)['error_code']=='purchased_proxy_required'
            assert {row['reason'] for row in db.proxy_findings(order)}=={'paid_source','paid_expired_source'}
            await worker.refresh()
            assert api.actions==[('job1','pause')]
    asyncio.run(run())


def test_checkout_discloses_debt_and_paid_waiting_purchase(monkeypatch):
    async def run():
        monkeypatch.delenv('XROCKET_TESTNET',raising=False)
        app=new_app()
        with closing(app.db) as db:
            open_market(app)
            app.payment_client=lambda:SimpleNamespace(testnet=False)
            db.conn.execute('INSERT INTO proxy_traffic_debts VALUES (7,60000000)')
            app.api.capacity=GB
            await app.proxy_offer_screen(7,1)
            assert '60 МБ' in app.tg.out[-1][1] and '940 МБ' in app.tg.out[-1][1]
            await app.proxy_offer_screen(7,15)
            assert 'Пакет под заказ' in app.tg.out[-1][1] and 'Выбрать меньший пакет' in str(app.tg.out[-1][2])
            cid=confirm(app,7,15)
            await app.payments_callback(7,'pay:proxy:check:'+cid)
            await app.notify_proxy_sales()
            assert sum(uid==7 and 'Оплата получена' in msg for uid,msg,_ in app.tg.out)==1
            await app.proxy_traffic_member(7,7)
            assert 'Оплата получена' in app.tg.out[-1][1] and 'Лимит исчерпан' not in app.tg.out[-1][1]
            await app.payments_callback(7,'pay:proxy:waiting')
            assert cid[-6:] in app.tg.out[-1][1]
    asyncio.run(run())


def test_outbox_skips_stale_waiting_notices_after_top_up(monkeypatch):
    async def run():
        monkeypatch.delenv('XROCKET_TESTNET',raising=False)
        workspace=make_app()
        try:
            app=workspace.cabinets['main'].app
            open_market(app)
            app.db.grant(7,30)
            app.notification_outbox=workspace.notification_outbox
            app.notification_workspace='main'
            confirm(app,7,3)
            await app.notify_proxy_sales()
            waiting=app.db.conn.execute("SELECT * FROM hub_notifications WHERE event_key LIKE 'proxy-fulfillment:%'").fetchall()
            assert len(waiting)==2
            app.api.capacity=3*GB
            await app.reconcile_proxy_purchases()
            for row in waiting:
                await workspace.notification_outbox.deliver(row)
            assert not workspace.tg.calls
            assert app.db.conn.execute("SELECT COUNT(*) FROM hub_notifications WHERE status='superseded'").fetchone()[0]==2
        finally:
            await workspace.close()
            workspace.db.close()
    asyncio.run(run())


def test_tokora_reserves_full_purchase_before_issuing_and_notifies_once(monkeypatch):
    async def run():
        monkeypatch.delenv('XROCKET_TESTNET',raising=False)
        app=new_app()
        with closing(app.db) as db:
            open_market(app)
            db.set_proxy_limit(7,None)
            order=queue(app)
            assert not db.claim_start(order,'queued',99)
            db.grant(8,30)
            db.grant_proxy_bytes(8,47*GB)
            app.api.capacity=50*GB
            first=confirm(app,7,15)
            await app.reconcile_proxy_purchases()
            await app.notify_proxy_sales()
            assert db.proxy_overview(7)['credit']==0
            assert any(uid==7 and 'Оплата получена' in msg for uid,msg,_ in app.tg.out)
            assert any(uid==99 and '12 ГБ' in msg for uid,msg,_ in app.tg.out)
            app.api.capacity=62*GB
            await asyncio.gather(app.reconcile_proxy_purchases(),app.reconcile_proxy_purchases())
            await asyncio.gather(app.notify_proxy_sales(),app.notify_proxy_sales())
            assert db.proxy_overview(7)['credit']==15*GB
            assert db.proxy_overview(8)['credit']==47*GB
            assert sum(uid==7 and 'Трафик зачислен' in msg for uid,msg,_ in app.tg.out)==1
            assert db.conn.execute('SELECT state FROM proxy_fulfillments WHERE client_id=?',(first,)).fetchone()[0]=='active'
            assert db.claim_start(order,'queued',99)
    asyncio.run(run())


def test_tokora_cached_balance_cannot_resell_metered_traffic_and_refund_holds_purchase(monkeypatch):
    async def run():
        monkeypatch.delenv('XROCKET_TESTNET',raising=False)
        app=new_app()
        with closing(app.db) as db:
            open_market(app)
            db.grant(8,30)
            app.api.capacity=10*GB
            confirm(app,7,10)
            await app.reconcile_proxy_purchases()
            order=queue(app)
            db.transition(order,'running',upstream_id='job',snapshot={'proxyBytes':3*GB})
            waiting=confirm(app,8,3)
            await app.reconcile_proxy_purchases()
            assert db.proxy_overview(7)['credit']==7*GB
            assert db.proxy_overview(8)['credit']==0
            await app.payments_callback(7,'pay:proxy:refund:'+waiting)
            assert app.pending_proxy_purchases(8)[0]['state']=='waiting'
            await app.payments_callback(8,'pay:proxy:refund:'+waiting)
            app.api.capacity=20*GB
            await app.reconcile_proxy_purchases()
            assert db.proxy_overview(8)['credit']==0
            assert app.pending_proxy_purchases(8)[0]['state']=='refund_requested'
            await app.notify_proxy_sales()
            notice=next(msg for uid,msg,_ in app.tg.out if uid==99 and 'Запрос на возврат' in msg)
            assert waiting[-6:] in notice and 'докупить' not in notice
            await app.proxy_traffic_callback(99,'traffic:refunded:'+waiting)
            assert not app.pending_proxy_purchases(8)
            assert app.payment_totals(product='proxy',user_id=8)==(0,Decimal(0),Decimal(0))
    asyncio.run(run())


def test_tokora_repay_and_resume_only_after_confirmed_stock_dispatch_and_access(monkeypatch):
    async def run():
        monkeypatch.delenv('XROCKET_TESTNET',raising=False)
        app=new_app()
        with closing(app.db) as db:
            open_market(app)
            app.api.capacity=10*GB
            confirm(app,7,10)
            await app.reconcile_proxy_purchases()
            task_id=queue(app)
            accounts=await app.api.accounts_for(db.account_ids(7))
            folder=next(iter(accounts.values()))['folderId']
            payload={'assets':{'accountIds':list(accounts)},'accountFolder':folder}
            assert db.claim_start(task_id,'queued',99,launch_payload=payload)
            config=replace(app.cfg,dispatch_enabled=True)
            db.transition(task_id,'running',upstream_id='job',snapshot={'proxyBytes':0})
            app.api.final['job']={'id':'job','state':'running','proxyBytes':10*GB+60_000_000}
            worker=Worker(db,app.api,app.tg,config)
            await worker.refresh()
            assert db.task(task_id)['error_code']==PROXY_BUDGET_HOLD
            assert db.proxy_debt(7)==60_000_000
            app.api.capacity=0
            await app.reconcile_proxy_purchases()
            confirm(app,7,1)
            await app.reconcile_proxy_purchases()
            assert not db.proxy_overview(7)['credit']
            app.api.capacity=2*GB
            await app.reconcile_proxy_purchases()
            assert not db.proxy_overview(7)['credit']
            from proxima_bot import payments
            next_snapshot=payments.now()+36
            monkeypatch.setattr(payments,'now',lambda:next_snapshot)
            await app.reconcile_proxy_purchases()
            assert db.proxy_overview(7)['credit']==940_000_000
            assert not db.proxy_debt(7)
            await Worker(db,app.api,app.tg,replace(config,dispatch_enabled=False)).refresh()
            assert app.api.actions==[('job','pause')]
            app.api.capacity=0
            await worker.refresh()
            assert app.api.actions==[('job','pause')]
            app.api.capacity=1*GB
            async def denied(uid):
                return False
            await Worker(db,app.api,app.tg,config,member_dispatch_allowed=denied).refresh()
            assert app.api.actions==[('job','pause')]
            accounts['foreign']={'accountId':'foreign','proxySource':'tokora'}
            await worker.refresh()
            assert app.api.actions==[('job','pause')]
            del accounts['foreign']
            app.save_verified_snapshot(db.task(task_id),app.api.final['job'])
            await worker.refresh()
            assert app.api.actions==[('job','pause'),('job','resume')]
            db.transition(task_id,'paused',error_code='')
            app.api.final['job']['state']='paused'
            await worker.refresh()
            assert app.api.actions==[('job','pause'),('job','resume')]
    asyncio.run(run())


def test_tokora_pauses_other_order_even_when_its_status_read_fails():
    class Provider(TokoraStock):
        async def task(self, job_id, *, background=False):
            if job_id=='other':
                raise ApiError('connection_unavailable',503)
            return await super().task(job_id,background=background)

    async def run():
        app=new_app()
        with closing(app.db) as db:
            db.paid_tokora_only=True
            db.grant_proxy_bytes(7,GB)
            first,second=queue(app),queue(app)
            for tid,job in ((first,'other'),(second,'spent')):
                db.transition(tid,'running',upstream_id=job,snapshot={'proxyBytes':0})
            api=Provider()
            api.final['spent']={'id':'spent','state':'running','proxyBytes':GB}
            await Worker(db,api,app.tg,replace(app.cfg,dispatch_enabled=True)).refresh()
            assert set(api.actions)=={('spent','pause'),('other','pause')}
            assert db.task(first)['state']==db.task(second)['state']=='paused'
    asyncio.run(run())


def test_owner_sets_exact_shared_balance_from_member_card():
    async def run():
        app=new_app()
        with closing(app.db) as db:
            open_market(app)
            db.grant_proxy_bytes(7,5*GB)
            db.grant_proxy_bytes(8,GB)
            await app.admin_user(99,7)
            edit=button_callback(app,'adm:edit:proxy_credit:')
            await app.callback(7,{'data':edit})
            assert not db.draft(7)
            for old,text,new in [(5*GB,'2',2*GB),(2*GB,'0',0),(0,'2,5',2_500_000_000)]:
                if new>old:app.api.capacity=4*GB
                await app.callback(99,{'data':edit})
                await app.input_draft(99,text)
                assert '→' in app.tg.out[-1][1]
                apply=button_callback(app,'adm:apply:')
                await app.callback(7,{'data':apply})
                assert db.proxy_overview(7)['credit']==old
                await app.callback(99,{'data':apply})
                await app.callback(99,{'data':apply})
                assert db.proxy_overview(7)['credit']==new
                assert db.proxy_budget_depleted(7,99,'purchased')==(new==0)
                assert db.outstanding_proxy_credit()==GB+new
            assert len([e for e in db.audit_entries() if e['action']=='proxy_credit'])==3
            assert db.proxy_overview(7)['paid']==0 and not db.proxy_debt(7)
    asyncio.run(run())


def test_shared_balance_preserves_pending_sales_and_rejects_stale_changes():
    async def run():
        app=new_app()
        with closing(app.db) as db:
            open_market(app)
            app.api.capacity=5*GB
            confirm(app,7,3)
            await app.admin_user_access(99,7)
            edit=button_callback(app,'adm:ae:proxy_credit:')
            await app.callback(99,{'data':edit})
            for invalid in ('-1','0.0001','NaN'):
                await app.input_draft(99,invalid)
                assert db.draft(99)['step']=='input'
            await app.input_draft(99,'3')
            await app.callback(99,{'data':button_callback(app,'adm:apply:')})
            assert not db.outstanding_proxy_credit() and app.proxy_waiting_totals()==(3*GB,1)
            await app.callback(99,{'data':edit})
            await app.input_draft(99,'2')
            db.grant_proxy_bytes(7,GB)
            await app.callback(99,{'data':button_callback(app,'adm:apply:')})
            assert db.proxy_overview(7)['credit']==GB
            await app.callback(99,{'data':edit})
            await app.input_draft(99,'0')
            db.conn.execute('INSERT INTO proxy_trials(user_id) VALUES(7)')
            await app.callback(99,{'data':button_callback(app,'adm:apply:')})
            await app.admin_user(99,7)
            assert 'proxy_credit' not in str(app.tg.out[-1][2])
            assert db.proxy_overview(7)['credit']==GB
    asyncio.run(run())
