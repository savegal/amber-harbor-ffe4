import asyncio
from contextlib import closing
from dataclasses import replace
from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from proxima_bot.db import Store, now
from proxima_bot import db as db_module
from proxima_bot.payments import PaymentError
from proxima_bot.proxy_traffic import GB, PROXY_BUDGET_HOLD, personal_proxy_inventory, proxy_amount, verify_shared_proxy_inventory
from proxima_bot.worker import Worker
from test_extended import button_callback, new_app


def queue(db, uid, name):
    return db.queue_task(uid,name,'fetch',{'assets':{'accountIds':db.account_ids(uid)}})


def test_batch_workspace_lease_renews_but_cannot_reacquire_an_expired_lease(monkeypatch):
    timestamp=1000
    monkeypatch.setattr(db_module,'now',lambda:timestamp)
    with closing(Store(':memory:')) as db:
        with db.account_action(None) as renew:
            timestamp+=db_module.ACCOUNT_ACTION_TTL-1
            renew()
            timestamp+=2
            assert db.workspace_action_active()
            timestamp+=db_module.ACCOUNT_ACTION_TTL
            with pytest.raises(ValueError,match='истёк'):
                renew()
            assert not db.workspace_action_active()


def test_inventory_rejects_unconfirmed_source_and_managed_lines_in_personal_pool():
    async def run():
        class API:
            inventory={'items':[],'ownOnly':'false'}

            async def call(self,method,path,**kwargs):
                if path=='/v1/proxies/balance':return {'hasPackage':False,'status':'none'}
                return self.inventory

        api=API()
        with pytest.raises(ValueError):
            await verify_shared_proxy_inventory(api)
        api.inventory={'items':[{'id':'managed','status':'valid'}],'ownOnly':True}
        with pytest.raises(ValueError):
            await personal_proxy_inventory(api)
        api.inventory={'items':[{'id':'own','address':'proxy.example:8080'}],'ownOnly':True}
        assert (await personal_proxy_inventory(api))[1] is True
    asyncio.run(run())


def test_proxy_watermark_and_wallet_share_one_transaction_across_restarts(tmp_path):
    db_path = str(tmp_path/'traffic.sqlite3')
    db = Store(db_path,timezone_name='Asia/Jerusalem')
    month_end = int(datetime(2026,12,31,23,59,tzinfo=ZoneInfo('Asia/Jerusalem')).timestamp())
    next_month = month_end+120
    db.grant(7,30)
    db.assign(7,'acc7')
    db.set_proxy_limit(7,GB)
    db.grant_proxy_bytes(7,2*GB)
    task_id = queue(db,7,'Первый заказ')
    assert db.transition(task_id,'running',upstream_id='provider1',snapshot={'proxyBytes':0},observed_at=month_end)
    assert db.task(task_id)['proxy_bytes']==0 and db.task(task_id)['proxy_exact']==1
    minimum = {'proxyBytes':None,'proxyBytesAtLeast':2*GB}
    assert db.transition(task_id,'running',snapshot=minimum,observed_at=month_end)
    assert db.transition(task_id,'running',snapshot=minimum,observed_at=month_end)
    assert not db.transition(task_id,'completed',snapshot={'proxyBytes':8*GB},expected_snapshot='{}',observed_at=month_end)
    assert db.transition(task_id,'running',snapshot={'proxyBytes':GB},observed_at=month_end)
    assert db.task(task_id)['proxy_exact']==0
    assert db.proxy_overview(7,'2026-12')['used']==2*GB
    assert db.proxy_overview(7,'2026-12')['credit']==GB
    db.close()

    db = Store(db_path,timezone_name='Asia/Jerusalem')
    try:
        assert db.transition(task_id,'completed',snapshot={'proxyBytes':4*GB},observed_at=next_month)
        assert db.transition(task_id,'completed',snapshot={'state':'completed'},observed_at=next_month)
        assert db.task(task_id)['proxy_bytes']==4*GB and db.task(task_id)['proxy_exact']==1
        assert db.proxy_overview(7,'2026-12')['paid']==GB
        january = db.proxy_overview(7,'2027-01')
        assert (january['used'],january['paid'],january['credit'],january['excess'])==(2*GB,GB,0,0)
        assert db.transition(task_id,'completed',snapshot={'proxyBytes':5*GB},observed_at=next_month)
        assert db.proxy_overview(7,'2027-01')['excess']==GB
        assert proxy_amount(2*GB-1,False)=='От 1,999 ГБ'
    finally:
        db.close()


def test_proxy_quota_gates_claim_and_skips_member_until_top_up():
    app = new_app()
    db = app.db
    try:
        db.grant(8,30)
        db.set_proxy_limit(None,0)
        db.set_proxy_limit(8,None)
        held = queue(db,7,'Ждёт трафика')
        allowed = queue(db,8,'Может запуститься')
        assert db.task(held)['proxy_held']
        assert db.next_eligible(99)['task_id']==allowed
        assert not db.claim_start(held,'queued',99)
        db.grant_proxy_bytes(7,GB)
        assert not db.task(held)['proxy_held']
        assert db.next_eligible(99)['task_id']==held
        assert db.claim_start(held,'queued',99)
        assert db.transition(held,'running',upstream_id='provider1',snapshot={'proxyBytes':2*GB})
        assert db.next_eligible(99)['task_id']==allowed
        assert db.proxy_overview(7)['excess']==GB
    finally:
        db.close()


@pytest.mark.parametrize('pause_response_lost',[False,True])
def test_running_order_pauses_at_confirmed_traffic_limit_and_resumes_after_credit(pause_response_lost,monkeypatch):
    from test_worker import FakeTokora
    from proxima_bot.api import ApiError
    from proxima_bot import worker as worker_module
    from proxima_bot.db import task_execution_limit_seconds
    clock=[now()]
    monkeypatch.setattr(db_module,'now',lambda:clock[0])
    monkeypatch.setattr(worker_module,'now',lambda:clock[0])

    class Provider(FakeTokora):
        actions=[]

        async def call(self,method,path,**kwargs):
            action=path.rsplit('/',1)[1]
            assert method=='POST' and path.startswith('/v1/tasks/job1/')
            self.actions.append(action)
            self.final['job1']['state']='paused' if action=='pause' else 'running'
            if action=='pause' and pause_response_lost:
                raise ApiError('connection_unavailable',503)
            return dict(self.final['job1'])

    async def run():
        app=new_app()
        with closing(app.db) as db:
            db.set_proxy_limit(7,0)
            db.grant_proxy_bytes(7,5*GB)
            task_id=queue(db,7,'Трафик')
            db.transition(task_id,'running',upstream_id='job1',snapshot={'proxyBytes':0})
            api=Provider()
            api.final['job1']={'id':'job1','state':'running','proxyBytes':5*GB+300_000_000}
            config=replace(app.cfg,dispatch_enabled=True)
            worker=Worker(db,api,app.tg,config)
            await worker.refresh_job(db.task(task_id))
            if pause_response_lost:
                assert db.task(task_id)['state']=='running' and db.task(task_id)['error_code']==PROXY_BUDGET_HOLD
                clock[0]+=task_execution_limit_seconds(db.task(task_id))+60
                worker=Worker(db,api,app.tg,config)
                await worker.refresh_job(db.task(task_id))
            assert (db.task(task_id)['state'],db.task(task_id)['error_code'])==('paused',PROXY_BUDGET_HOLD)
            assert db.proxy_overview(7)['excess']==300_000_000
            clock[0]+=task_execution_limit_seconds(db.task(task_id))+60
            worker=Worker(db,api,app.tg,config)
            await worker.refresh_job(db.task(task_id))
            assert api.actions==['pause']
            db.grant_proxy_bytes(7,GB)
            db.set_dispatch_paused(True)
            await worker.refresh_job(db.task(task_id))
            assert api.actions==['pause'] and db.task(task_id)['error_code']==PROXY_BUDGET_HOLD
            db.set_dispatch_paused(False)
            await worker.refresh_job(db.task(task_id))
            assert db.task(task_id)['state']=='running' and api.actions==['pause','resume']
            assert db.proxy_budget_timing(task_id)['elapsed']>60 and db.proxy_budget_timing(task_id)['since']==0
            await worker.refresh_job(db.task(task_id))
            assert db.task(task_id)['state']=='running'
            assert db.proxy_overview(7)['credit']==GB

    asyncio.run(run())


def test_proxy_admin_and_member_views_keep_other_members_private():
    async def run():
        app = new_app()
        try:
            app.db.grant(8,30)
            task_id = queue(app.db,7,'Личный заказ')
            assert app.db.transition(task_id,'completed',upstream_id='provider1',snapshot={'proxyBytesAtLeast':GB})
            await app.callback(99,{'data':'traffic:limit:7'})
            await app.input_draft(99,'2,5')
            assert app.db.proxy_overview(7)['allowance']==2_500_000_000
            assert '1,5 ГБ' in app.tg.out[-1][1]
            await app.callback(99,{'data':'traffic:admin:0'})
            assert 'Трафик команды' in app.tg.out[-1][1]
            await app.callback(7,{'data':'traffic:orders:7:0'})
            assert 'Личный заказ' in app.tg.out[-1][1] and 'От 1 ГБ' in app.tg.out[-1][1]
            seen = len(app.tg.out)
            await app.callback(8,{'data':'traffic:orders:7:0'})
            await app.callback(8,{'data':'traffic:price'})
            await app.callback(8,{'data':'traffic:member:7'})
            assert len(app.tg.out)==seen
            assert app.db.draft(8) is None
        finally:
            app.db.close()
    asyncio.run(run())


def test_exact_proxy_measurement_survives_older_samples_and_crosses_month_end():
    with closing(Store(':memory:', timezone_name='UTC')) as db:
        db.grant(7,30)
        db.assign(7,'acc7')
        tid = db.queue_task(7,'Длинный заказ','fetch',{'assets':{'accountIds':['acc7']}})
        november = int(datetime(2026,11,30,23,58,tzinfo=ZoneInfo('UTC')).timestamp())
        december = int(datetime(2026,12,1,0,2,tzinfo=ZoneInfo('UTC')).timestamp())
        db.transition(tid,'running',upstream_id='remote',snapshot={'proxyBytes':100},observed_at=november)
        db.conn.execute('UPDATE tasks SET execution_started_at=? WHERE task_id=?',(november,tid))
        for sample in ({'proxyBytes':None,'proxyBytesAtLeast':100},{'proxyBytesAtLeast':25},{'proxyBytes':None}):
            db.transition(tid,'running',snapshot=sample,observed_at=december)
        assert tuple(db.conn.execute('SELECT bytes,exact FROM proxy_task_usage').fetchone()) == (100,1)
        db.transition(tid,'completed',snapshot={'proxyBytes':150},observed_at=december)
        assert db.proxy_overview(7,'2026-11')['used'] == 100
        assert db.proxy_overview(7,'2026-12')['used'] == 50
        assert db.proxy_metering_counts(december-120,december+3600,7) == (1,0,0)
        assert db.proxy_orders(7,8,0,period=(november,december-120))[0]['bytes']==100
        assert db.proxy_orders(7,8,0,largest=True,period=(december-120,december+3600))[0]['bytes']==50
        assert db.proxy_orders(7,8,0,largest=True)[0]['bytes']==150
        assert not db.proxy_orders(8,8,0,period=(december-120,december+3600))


def test_month_navigation_is_scoped_and_previous_month_hides_owner_revenue():
    async def run():
        app=new_app()
        with closing(app.db) as db:
            prev=app.proxy_report_month(True)
            start,_=app.proxy_month_dates(prev)
            tid=queue(db,7,'Прошлый заказ')
            db.transition(tid,'completed',upstream_id='old-order',snapshot={'proxyBytes':GB},observed_at=start+60)
            db.conn.execute('UPDATE tasks SET execution_started_at=? WHERE task_id=?',(start+60,tid))
            await app.callback(7,{'data':'traffic:mine:previous'})
            assert prev in app.tg.out[-1][1] and 'после комиссий' not in app.tg.out[-1][1]
            assert 'traffic:orders:7:0:prev' in str(app.tg.out[-1][2])
            await app.callback(7,{'data':'traffic:orderstop:7:0:prev'})
            assert 'Прошлый заказ' in app.tg.out[-1][1] and '1 ГБ' in app.tg.out[-1][1]
            await app.callback(7,{'data':'traffic:orders:7:0:month'})
            assert 'Прошлый заказ' not in app.tg.out[-1][1]
            assert 'traffic:orders:7:0:all' in str(app.tg.out[-1][2])
            seen=len(app.tg.out)
            await app.callback(8,{'data':'traffic:orderstop:7:0:prev'})
            assert len(app.tg.out)==seen
    asyncio.run(run())


def test_explicit_free_unlimited_applies_to_package_orders_without_spending_credit():
    with closing(Store(':memory:')) as db:
        db.grant(7,30)
        db.assign(7,'acc7')
        db.uses_proxy_packages=lambda uid:uid==7
        tid=queue(db,7,'Пакетные прокси')
        assert not db.proxy_can_launch(7,99,'purchased')
        db.set_proxy_limit(7,None)
        assert db.proxy_can_launch(7,99,'purchased')
        db.grant_proxy_bytes(7,GB)
        assert db.transition(tid,'running',upstream_id='packaged',snapshot={'proxyBytes':GB},observed_at=now())
        stats=db.proxy_overview(7)
        assert stats['used']==GB and stats['credit']==GB and stats['paid']==0
        db.set_proxy_limit(None,None)
        db.set_proxy_limit(7,None,inherit=True)
        assert db.transition(tid,'running',snapshot={'proxyBytes':2*GB})
        assert db.proxy_overview(7)['credit']==GB


def test_owner_can_offer_unlimited_or_a_monthly_gift_to_one_member():
    async def run():
        app=new_app()
        try:
            await app.callback(99,{'data':'traffic:limit:default:paid'})
            await app.callback(99,{'data':'traffic:limit:7'})
            actions={b['callback_data'] for row in app.tg.out[-1][2]['inline_keyboard'] for b in row}
            assert {'traffic:limit:7:unlimited','traffic:limit:7:paid','traffic:limit:7:default'}<=actions
            await app.input_draft(99,'1,25')
            assert app.db.proxy_overview(7)['allowance']==1250000000
            assert app.db.proxy_overview(8)['allowance']==0
            await app.callback(7,{'data':'traffic:limit:8:unlimited'})
            assert app.db.proxy_overview(8)['allowance']==0
            await app.callback(99,{'data':'traffic:limit:7:unlimited'})
            assert app.db.proxy_overview(7)['allowance'] is None
            assert not app.db.proxy_overview(7)['inherited']
            await app.callback(99,{'data':'traffic:limit:7:default'})
            assert app.db.proxy_overview(7)['allowance']==0
            assert app.db.proxy_overview(7)['inherited']
        finally:
            app.db.close()
    asyncio.run(run())


def test_proxy_purchase_is_separate_and_verified_before_credit(monkeypatch):
    class Gateway:
        testnet = False
        price = '6.25'
        paid = False
        issued = False

        async def request(self,method,path):
            assert (method,path)==('GET','/api/v1/app-info')
            return {'id':'merchant'}

        async def create(self,row):
            assert (row['product'],row['amount'],row['proxy_bytes'])==('proxy','6.25',5*GB)
            self.issued = True
            return await self.invoice(row['client_id'])

        async def invoice(self,client_id):
            if not self.issued:
                raise PaymentError(404)
            return {'clientInvoiceId':client_id,'priceCurrency':'USDT','priceAmount':self.price,
                    'status':'paid' if self.paid else 'active','links':{'telegramBotLink':'https://t.me/xRocket?start=test'}}

        async def receipt(self,client_id,amount):
            assert amount==Decimal('6.25')
            return Decimal('6.10')

    async def run():
        monkeypatch.delenv('XROCKET_TESTNET',raising=False)
        app = new_app()
        from test_personal_proxy_sales import PersonalProvider
        app.api=PersonalProvider()
        client = Gateway()
        app.payment_client = lambda: client
        try:
            db = app.db
            db.set_proxy_limit(7,0)
            db.grant(8,30)
            await app.callback(99,{'data':'traffic:price'})
            await app.input_draft(99,'1,25')
            await app.callback(99,{'data':'traffic:sales:1'})
            assert db.proxy_config()['sales_enabled']
            expiry = db.user(7)['expires_at']
            db.conn.execute("INSERT INTO payment_prices VALUES (1,'1')")
            db.conn.execute('UPDATE payment_config SET enabled=1')
            subscription = app.reserve_invoice(7,1,client)
            await app.callback(7,{'data':'pay:proxy:offer:5:5'})
            assert 'Стоимость изменилась' in app.tg.out[-1][1]
            assert app.pending_invoice(7,'proxy') is None
            await app.callback(7,{'data':'pay:proxy:buy:5:5'})
            assert app.pending_invoice(7,'proxy') is None
            await app.callback(7,{'data':button_callback(app,'pay:proxy:buy:5:')})
            proxy = app.pending_invoice(7,'proxy')
            assert proxy and subscription['client_id']!=proxy['client_id']
            check = 'pay:proxy:check:'+proxy['client_id']
            assert any(button.get('callback_data')==check for row in app.tg.out[-1][2]['inline_keyboard'] for button in row)
            client.paid, client.price = True, '4'
            await app.callback(7,{'data':check})
            assert db.proxy_overview(7)['credit']==0
            await app.callback(99,{'data':'traffic:sales:0'})
            client.price = '6.25'
            await app.callback(8,{'data':check})
            assert db.proxy_overview(7)['credit']==0
            await asyncio.gather(app.read_payment(client,proxy),app.read_payment(client,proxy))
            await app.callback(7,{'data':check})
            assert 'Оплата получена' in app.tg.out[-1][1]
            assert db.proxy_overview(7)['credit']==0
            provider_call=app.api.call

            async def with_stock(method,path,**kwargs):
                if path=='/v1/proxies/balance':
                    return {'hasPackage':True,'status':'ok','remainingBytes':5*GB}
                return await provider_call(method,path,**kwargs)

            app.api.call=with_stock
            await app.callback(7,{'data':check})
            assert 'Трафик зачислен' in app.tg.out[-1][1]
            assert db.user(7)['expires_at']==expiry and db.proxy_overview(7)['credit']==5*GB
            assert app.payment_totals(product='proxy')==(1,Decimal('6.25'),Decimal('6.10'))
            assert app.reserve_invoice(7,5,client,'proxy') is None
        finally:
            app.db.close()
    asyncio.run(run())


def test_stop_summary_fetches_final_proxy_measurement():
    async def run():
        class Provider:
            async def stop(self,upstream):
                return {'id':upstream,'state':'stopped','finishedAt':'2026-12-07T10:00:00Z'}

            async def task(self,upstream,*,background=False):
                return {**await self.stop(upstream),'proxyBytes':2*GB}

        app = new_app()
        app.api = Provider()
        try:
            task_id = queue(app.db,7,'Остановленный заказ')
            assert app.db.transition(task_id,'running',upstream_id='running1',snapshot={'proxyBytes':GB})
            await app.stop_task(app.db.task(task_id))
            stopped = app.db.task(task_id)
            assert stopped['settle_poll_at'] and stopped['state']=='stopped'
            await Worker(app.db,app.api,app.tg,app.cfg).refresh_settlement(stopped)
            final = app.db.task(task_id)
            assert final['settle_poll_at']==0 and final['proxy_bytes']==2*GB
            assert app.db.proxy_overview(7)['used']==2*GB
        finally:
            app.db.close()
    asyncio.run(run())


def test_monthly_traffic_distinguishes_missing_reports_from_measured_zero():
    async def run():
        app=new_app()
        try:
            first=queue(app.db,7,'Без замера')
            second=queue(app.db,7,'Измерен')
            assert app.db.transition(first,'completed',upstream_id='unmetered',snapshot={'proxyBytes':None})
            await app.callback(7,{'data':'traffic'})
            first_view=app.tg.out[-1][1]
            assert 'Подтверждённый расход · <b>Нет замеров' in first_view and 'без данных 1' in first_view
            assert 'расход прокси по заказам Proxima' in first_view
            assert 'Остаток пакетов смотри в разделе «Прокси»' in first_view
            assert app.db.transition(second,'completed',upstream_id='zero',snapshot={'proxyBytes':0})
            await app.callback(7,{'data':'traffic'})
            second_view=app.tg.out[-1][1]
            assert 'Подтверждённый расход · <b>0 Б' in second_view
            assert 'Точные 1 · минимум 0 · без данных 1' in second_view
        finally:
            app.db.close()
    asyncio.run(run())
