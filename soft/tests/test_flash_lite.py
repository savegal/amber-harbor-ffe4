import asyncio
from contextlib import closing
from dataclasses import replace
from datetime import datetime
from decimal import Decimal
from unittest.mock import AsyncMock

import pytest

from proxima_bot.api import ApiError
from proxima_bot.db import now
from proxima_bot.flash import FLASH_LITE_PRODUCT, FLASH_STORE_PRODUCT, FlashClient, FlashError, FlashUsage
from proxima_bot.flash_lite import LITE_CHECKING, LITE_EXHAUSTED, LITE_FAILED, ManagedLiteProxies, lite_proxy_lines
from proxima_bot.presentation import task_metrics
from proxima_bot.payments import PaymentError
from proxima_bot.proxy_traffic import GB
from proxima_bot.worker import Worker
from test_extended import FakeTG, button_callback, new_app
from test_flash import FakeRocket, pay_for_budget_proxies
from test_personal_proxy_sales import PersonalProvider
from test_workspaces import make_app


LITE_LINE = 'http://buyer-session-123abc-time-120:example@lite.flashproxy.io:6969'
MANUAL_PROXY = {'id':'manual', 'address':'proxy.example:8080', 'status':'valid'}


def lite_usage(plan, remaining, total=5*GB):
    return FlashUsage(plan, 'Residential Lite', total-remaining, remaining, total, 0)


class LiteProvider(PersonalProvider):
    only = True

    def __init__(self):
        super().__init__()
        self.inventory = [MANUAL_PROXY.copy()]
        self.lose_import_response = False
        self.pending_engine = False

    async def call(self, method, path, **kwargs):
        if method == 'POST' and path in ('/v1/tasks/job1/pause','/v1/tasks/job1/resume'):
            self.writes.append((method, path, None))
            state = 'paused' if path.endswith('/pause') else 'running'
            self.final['job1'] = {'id':'job1','state':state}
            return self.final['job1']
        if (method, path) == ('POST', '/v1/proxies'):
            payload = kwargs['payload']
            self.writes.append((method, path, payload))
            count = len(payload['lines'])
            self.inventory.extend({'id':f'paid-{len(self.inventory)+index}',
                'address':'lite.flashproxy.io:6969', 'hasCredentials':True, 'status':'unknown',
                'checkedAt':None,'createdAt':now()}
                for index in range(count))
            if self.lose_import_response:
                raise ApiError('connection_unavailable')
            result = {'items':self.inventory, 'import':{'added':count, 'duplicates':0}}
            if self.pending_engine:
                result['engineSync'] = 'pending'
            return result
        return await super().call(method, path, **kwargs)


def test_lite_client_only_accepts_exact_plan_and_requests_sticky_sessions():
    async def run():
        client = FlashClient(None, 'test')
        client.request = AsyncMock(return_value={'plan_id':'a', 'product':FLASH_LITE_PRODUCT,
                                                'status':'active', 'usage':{'remaining_bytes':0, 'queued_bytes':GB}})
        assert await client.lite_plan_remaining('a') == 0
        with pytest.raises(FlashError):
            await client.lite_plan_remaining('b')
        client.request.return_value['product'] = 'residential'
        with pytest.raises(FlashError):
            await client.lite_plan_remaining('a')
        created_at = '2026-12-10T00:00:00Z'
        created = int(datetime.fromisoformat(created_at).timestamp())
        client.request.return_value = {'plans':[{'plan_id':'a', 'product':FLASH_LITE_PRODUCT, 'status':'active',
            'created_at':created_at,'max_bytes':5*GB,'bytes_used':0}]}
        assert await client.verify_new_lite_purchase('a', paid_at=created-60, volume=5*GB)
        assert not await client.verify_new_lite_purchase('a', paid_at=created+60, volume=5*GB)
        assert not await client.verify_new_lite_purchase('a', paid_at=created-60, volume=7*GB)
        client.request.return_value = {'plan_id':'a', 'proxies':[LITE_LINE]}
        assert lite_proxy_lines(await client.proxy_lines('a', lite=True)) == [LITE_LINE]
        assert client.request.call_args.kwargs['json']['session'] == 'sticky'
        assert client.request.call_args.kwargs['json']['sticky_minutes'] == 120
        with pytest.raises(ValueError):
            lite_proxy_lines(LITE_LINE.replace('-session-123abc-time-120', ''))
    asyncio.run(run())


def test_unconfirmed_proxy_pause_leaves_order_execution_deadline_in_effect():
    class UnavailablePauseProvider(LiteProvider):
        async def call(self, method, path, **kwargs):
            if method=='POST' and path=='/v1/tasks/job1/pause':
                raise ApiError('upstream_error',502)
            return await super().call(method,path,**kwargs)

        async def stop(self, job_id):
            return {'id':job_id,'state':'stopped','finishedAt':'2026-12-11T12:00:00Z'}

    async def run():
        app = new_app()
        api = app.api = UnavailablePauseProvider()
        app.personal_proxy_target_allowed = lambda uid: uid==7
        supplier = FlashClient(None,'test')
        supplier.lite_plan_usage = AsyncMock(return_value=lite_usage('pack',0))
        with closing(app.db) as db:
            db.conn.execute('UPDATE personal_proxy_config SET member_id=7')
            db.conn.execute("""INSERT INTO flash_lite_imports(client_id,source,plan_id,user_id,registered)
                VALUES ('purchase','seller','pack',7,1)""")
            db.conn.execute("INSERT INTO flash_lite_lines(proxy_id,client_id) VALUES ('paid','purchase')")
            api.inventory.append({'id':'paid','address':'lite.flashproxy.io:6969','hasCredentials':True,
                                  'status':'valid','checkedAt':now()})
            api.bound['acc7']='paid'
            service = ManagedLiteProxies(app,lambda _source:supplier)
            worker = Worker(db,api,app.tg,app.cfg,managed_proxies=service)
            payload = {'assets':{'accountIds':['acc7']}}
            tid = db.queue_task(7,'Тест лимита','fetch',payload)
            assert db.claim_start(tid,'queued',app.cfg.owner_id,proxy_bindings={'acc7':'paid'})
            api.final['job1']={'id':'job1','state':'running'}
            assert db.transition(tid,'running',upstream_id='job1',snapshot=api.final['job1'])
            await worker.refresh_job(db.task(tid))
            assert db.task(tid)['state']=='running'
            hold = service.task_hold(tid)
            assert hold['reason']==LITE_EXHAUSTED and hold['since']==0

            db.conn.execute('UPDATE tasks SET execution_started_at=? WHERE task_id=?',(now()-601,tid))
            await worker.refresh_job(db.task(tid))
            assert db.task(tid)['state']=='stopped'
            assert service.task_hold(tid)['elapsed']==0

    asyncio.run(run())


def test_purchase_delivers_only_in_buyers_isolated_workspace_after_health_check(monkeypatch):
    monkeypatch.delenv('XROCKET_TESTNET', raising=False)

    async def run():
        ws = make_app()
        try:
            seller = ws.cabinets['main'].app
            seller.flash_store_hidden = False
            seller.tg = FakeTG()
            seller.db.grant(7, 30)
            cid = await pay_for_budget_proxies(seller)
            # Older receipts did not distinguish manual delivery from an unspecified product.
            seller.db.conn.execute("UPDATE payment_invoices SET flash_offer_product='' WHERE client_id=?",(cid,))
            await ws.admission.request(7, {'first_name':'Test'})
            await ws.admission.decide(7, 'pending', True)
            supplier = FlashClient(None, 'test')
            supplier.purchase_quote = AsyncMock(return_value=Decimal(3))
            supplier.balance = AsyncMock(return_value=Decimal(20))
            supplier.buy_plan = AsyncMock(return_value=('plan-new', Decimal(3)))
            supplier.lite_plan_usage = AsyncMock(return_value=lite_usage('plan-new',5*GB))
            supplier.proxy_lines = AsyncMock(return_value=LITE_LINE)
            seller.flash_client = lambda: supplier
            seller.db.conn.execute("UPDATE flash_config SET supplier_product=?,permissions='usage,purchase,proxies'",
                                   (FLASH_LITE_PRODUCT,))
            await seller.callback(99, {'data':'flash:quote:'+cid})
            await seller.callback(99, {'data':button_callback(seller,'flash:confirm:')})
            assert seller.flash_order(cid)['target_waiting']
            assert seller.flash_order(cid)['plan_id'] is None
            supplier.buy_plan.assert_not_awaited()
            await seller.notify_flash_sales()
            assert any(uid==7 and 'Повторная оплата не нужна' in text for uid,text,_ in seller.tg.out)
            assert any(uid==99 and 'Выкуп прокси ждёт доступа' in text for uid,text,_ in seller.tg.out)
            await seller.flash_order_screen(7,cid)
            assert 'ждёт доступ к кабинету' in seller.tg.out[-1][1]
            supplier.proxy_lines.assert_not_awaited()

            wid = ws.registry.create_workspace('Личный тест')
            target = ws.open_cabinet(ws.registry.workspace(wid))
            target.api.clients = {'test':object()}
            ws.registry.allow_member(wid, 7)
            app = target.app
            app.db.owned_proxies_only = False
            api = target.api = app.api = app.flash_lite.api = LiteProvider()
            target.api.clients = {'test':object()}
            ws.registry.confirm_distinct('main',wid)
            app.db.grant(7, 30)
            app.db.assign(7,'acc7')
            app.db.assign(7,'acc7-existing')
            app.db.assign(8,'acc8')
            app.db.conn.execute('UPDATE personal_proxy_config SET member_id=7')
            api.bound['acc7-existing'] = 'manual'

            async def deliver():
                seller.db.conn.execute('UPDATE flash_lite_delivery SET retry_at=0')
                await ws.provision_flash_lite('main')

            await deliver()
            supplier.proxy_lines.assert_not_awaited()
            await seller.callback(99,{'data':f'flash:dest:{cid}:{wid}'})
            assert seller.flash_order(cid)['flash_target']==''
            await seller.callback(99,{'data':button_callback(seller,'flash:destset:')})
            assert seller.flash_order(cid)['flash_target']==wid
            await seller.callback(99, {'data':'flash:quote:'+cid})
            confirmation = button_callback(seller,'flash:confirm:')
            ws.registry.conn.execute('DELETE FROM tokora_workspace_members WHERE workspace=? AND user_id=7',(wid,))
            await seller.callback(99, {'data':confirmation})
            supplier.buy_plan.assert_not_awaited()
            ws.registry.allow_member(wid,7)
            await seller.callback(99, {'data':'flash:quote:'+cid})
            await seller.callback(99, {'data':button_callback(seller,'flash:confirm:')})
            supplier.buy_plan.assert_awaited_once()
            await deliver()
            assert seller.flash_order(cid)['lite_stage'] == 'checking'
            assert seller.flash_order(cid)['lite_reason'] == 'check'
            assert api.bound == {'acc7-existing':'manual'}
            assert ('POST', '/v1/proxies/check', {'ids':['paid-1']}) in api.writes
            api.inventory[-1].update(status='valid', checkedAt=now())
            await deliver()
            await deliver()
            assert seller.flash_order(cid)['lite_stage'] == 'connected'
            assert api.bound == {'acc7':'paid-1','acc7-existing':'manual'}
            assert len([write for write in api.writes if write[:2] == ('POST','/v1/proxies')]) == 1
            supplier.proxy_lines.assert_awaited_once_with('plan-new', lite=True)
            assert not seller.db.conn.execute('SELECT 1 FROM flash_lite_lines').fetchone()
            await seller.notify_flash_sales()
            assert any(uid == 7 and 'Твои прокси готовы' in body for uid, body, _ in seller.tg.out)
            assert all('lite.flashproxy.io' not in body.lower() for uid, body, _ in seller.tg.out if uid == 7)

            # This order uses the same paid and delivered package. Keep the
            # other account out of its scope so package-only totals are verifiable.
            app.db.unassign(7,'acc7-existing')
            tid = app.db.queue_task(7,'Проверка купленного пакета','fetch',{'assets':{'accountIds':['acc7']}})
            target.worker.tokora = api
            await target.worker.tick()
            running = app.db.task(tid)
            assert running['state'] == 'running' and len(api.started) == 1
            assert dict(task_metrics(running))['Прокси в пуле запуска'] == '1'
            assert 'Уникальных прокси' not in dict(task_metrics(running))

            api.final['job1'] = {'id':'job1','state':'running','done':1,'total':2,'proxyBytes':32_000_000}
            await target.worker.tick()
            assert dict(task_metrics(app.db.task(tid)))['Прокси-трафик'] == '32 МБ'
            assert app.db.proxy_overview(7)['used'] == 32_000_000

            supplier.lite_plan_usage.return_value = lite_usage('plan-new',0)
            app.flash_lite.balances.clear()
            await target.worker.tick()
            paused = app.db.task(tid)
            assert paused['state'] == 'paused' and paused['error_code'] == LITE_EXHAUSTED
            assert ('POST','/v1/tasks/job1/pause',None) in api.writes
            assert api.bound['acc7'] == 'paid-1'
            assert app.db.proxy_overview(7)['used'] == 32_000_000
            await seller.flash_order_screen(7,cid)
            assert 'Трафик закончился' in seller.tg.out[-1][1]
            assert '32 МБ' in seller.tg.out[-1][1]
            assert button_callback(seller,'pay:budget')=='pay:budget'

            supplier.lite_plan_usage.return_value = lite_usage('plan-new',GB)
            app.flash_lite.balances.clear()
            app.db.conn.execute('UPDATE flash_lite_task_holds SET retry_at=0 WHERE task_id=?',(tid,))
            await target.worker.tick()
            assert app.db.task(tid)['state'] == 'running'
            api.final['job1'] = {'id':'job1','state':'completed','finishedAt':'2026-12-11T12:00:00Z',
                                  'proxyBytes':36_000_000,'proxiesUsed':1}
            await target.worker.tick()
            metrics = dict(task_metrics(app.db.task(tid)))
            assert metrics['Прокси-трафик'] == '36 МБ' and metrics['Уникальных прокси'] == '1'
            assert app.db.proxy_overview(7)['used'] == 36_000_000 and len(api.started) == 1
            totals = app.db.proxy_package_orders(7,'main',cid)
            assert dict(totals) == {'orders':1,'measured':1,'bytes':36_000_000,'partial':0}
            assert app.db.proxy_package_orders(8,'main',cid)['orders'] == 0
        finally:
            await ws.close()
            ws.db.close()
    asyncio.run(run())


def test_lite_checkout_waits_for_verified_private_pool_and_remembers_offer(monkeypatch):
    monkeypatch.delenv('XROCKET_TESTNET', raising=False)

    async def run():
        ws = make_app()
        try:
            seller = ws.cabinets['main'].app
            seller.flash_store_hidden = False
            seller.tg = FakeTG()
            seller.db.grant(7,30)
            await ws.admission.request(7, {'first_name':'Test'})
            await ws.admission.decide(7, 'pending', True)
            supplier = FakeRocket()
            seller.payment_client = lambda: supplier
            seller.flash_client = lambda: FlashClient(None,'test')
            seller.db.conn.execute("UPDATE payment_config SET application_id='merchant'")
            seller.db.conn.execute("UPDATE flash_config SET supplier_product=?,shop_enabled=1,permissions='usage,proxies'",
                                   (FLASH_LITE_PRODUCT,))
            seller.db.conn.execute("INSERT INTO flash_prices VALUES(5,'3')")
            await seller.callback(7, {'data':'pay:budget:new:5'})
            assert not seller.pending_invoice(7,'budget_proxy')
            assert 'Подключи личные прокси' in seller.tg.out[-1][1]

            wid = ws.registry.create_workspace('Личный тест')
            target = ws.open_cabinet(ws.registry.workspace(wid))
            target.api.clients = {'test':object()}
            target.api = LiteProvider()
            target.api.clients = {'test':object()}
            ws.registry.confirm_distinct('main',wid)
            ws.registry.allow_member(wid,7)
            target.app.db.grant(7,30)
            target.app.db.conn.execute('UPDATE personal_proxy_config SET member_id=7')
            target.api.only = False
            await seller.callback(7, {'data':'pay:budget:new:5'})
            await seller.callback(7, {'data':button_callback(seller,'pay:budget:buy:')})
            assert not seller.pending_invoice(7,'budget_proxy')
            assert 'не удалось проверить готовность' in seller.tg.out[-1][1]
            target.api.only = True
            stale=seller.flash_offer_fingerprint(5,'3','00aabbccddee')
            await seller.callback(7,{'data':'pay:budget:buy:5:'+stale})
            assert seller.pending_invoice(7,'budget_proxy') is None
            assert 'Условия изменились' in seller.tg.out[-1][1]
            await seller.callback(7, {'data':'pay:budget:new:5'})
            assert not seller.pending_invoice(7,'budget_proxy')
            await seller.callback(7, {'data':button_callback(seller,'pay:budget:buy:')})
            invoice = seller.pending_invoice(7,'budget_proxy')
            assert invoice and invoice['flash_offer_product'] == FLASH_LITE_PRODUCT
            assert invoice['flash_target']==wid
            seller.db.conn.execute("UPDATE flash_config SET supplier_product='residential'")
            supplier.paid = True
            await seller.callback(7, {'data':'pay:budget:check:'+invoice['client_id']})
            assert seller.flash_order(invoice['client_id'])['flash_offer_product'] == FLASH_LITE_PRODUCT
            assert 'Оплачено · готовится' in seller.tg.out[-1][1]
            cid=invoice['client_id']
            seller.db.conn.execute('UPDATE flash_orders SET purchase_product=?,plan_id=? WHERE client_id=?',
                                   (FLASH_LITE_PRODUCT,'plan-paid',cid))
            wid2=ws.registry.create_workspace('Другой кабинет')
            other=ws.open_cabinet(ws.registry.workspace(wid2))
            other.api.clients={'test':object()}
            ws.registry.allow_member(wid2,7)
            other.app.db.grant(7,30)
            other.app.db.conn.execute('UPDATE personal_proxy_config SET member_id=7')
            ws.registry.confirm_distinct(wid,wid2)
            ws.registry.conn.execute('DELETE FROM tokora_workspace_members WHERE workspace=? AND user_id=7',(wid,))
            other.app.flash_lite.remaining=AsyncMock()
            assert ws.flash_personal_target('main',7)==wid2
            await ws.provision_flash_lite('main')
            assert seller.flash_order(cid)['lite_reason']=='target_unavailable'
            assert seller.flash_order(cid)['flash_target']==wid
            other.app.flash_lite.remaining.assert_not_awaited()
        finally:
            await ws.close()
            ws.db.close()

    asyncio.run(run())


def test_prepared_invoice_is_recreated_only_for_its_original_workspace():
    async def run():
        ws = make_app()
        seller = ws.cabinets['main'].app
        seller.flash_store_hidden = False
        rocket = FakeRocket()

        def workspace(name):
            wid = ws.registry.create_workspace(name)
            target = ws.open_cabinet(ws.registry.workspace(wid))
            target.api.clients = {'test': object()}
            target.api = LiteProvider()
            target.api.clients = {'test': object()}
            ws.registry.confirm_distinct('main', wid)
            ws.registry.allow_member(wid, 7)
            target.app.db.grant(7, 30)
            target.app.db.conn.execute('UPDATE personal_proxy_config SET member_id=7')
            return wid

        try:
            seller.db.grant(7, 30)
            await ws.admission.request(7, {'first_name':'Test'})
            await ws.admission.decide(7, 'pending', True)
            seller.payment_client = lambda: rocket
            seller.flash_client = lambda: FlashClient(None, 'test')
            seller.db.conn.execute("UPDATE payment_config SET application_id='merchant'")
            seller.db.conn.execute("UPDATE flash_config SET supplier_product=?,shop_enabled=1,permissions='usage,proxies'",
                                   (FLASH_LITE_PRODUCT,))
            seller.db.conn.execute("INSERT INTO flash_prices VALUES(5,'3')")
            original = workspace('Исходный')
            row = seller.reserve_invoice(7, 5, rocket, FLASH_STORE_PRODUCT, verified_flash_target=original)
            assert row['flash_target'] == original
            replacement = workspace('Другой')
            ws.registry.confirm_distinct(original, replacement)
            ws.registry.conn.execute('DELETE FROM tokora_workspace_members WHERE workspace=? AND user_id=7',(original,))
            assert ws.flash_personal_target('main', 7) == replacement
            with pytest.raises(PaymentError):
                await seller.read_payment(rocket, row, allow_create=True)
            assert not rocket.orders
            ws.registry.allow_member(original, 7)
            state, _ = await seller.read_payment(rocket, row, allow_create=True)
            assert state == 'active'
            assert row['client_id'] in rocket.orders
        finally:
            await ws.close()
            ws.db.close()

    asyncio.run(run())


def test_lost_import_response_never_allows_unattributed_lines():
    async def run():
        app = new_app()
        api = app.api = LiteProvider()
        api.lose_import_response = True
        app.personal_proxy_target_allowed = lambda uid: uid == 7
        with closing(app.db) as db:
            db.conn.execute('UPDATE personal_proxy_config SET member_id=7')
            service = ManagedLiteProxies(app, lambda _:None)
            args = 7, 'seller', 'receipt', 'plan', [LITE_LINE]
            with pytest.raises(ApiError):
                await service.install(*args)
            api.inventory[-1].update(status='valid', checkedAt=now())
            api.bound['acc7'] = 'paid-1'
            with pytest.raises(ValueError):
                await service.install(*args)
            _, reason = await service.dispatch_inventory(7, {row['id']:row for row in api.inventory},
                                                         await api.accounts_for(['acc7']))
            assert reason == LITE_CHECKING and not service.managed_ids(7)
            assert len(api.writes) == 1
    asyncio.run(run())


def test_lite_import_waits_for_engine_sync_and_rejects_reused_inventory_id():
    async def run():
        app = new_app()
        api = app.api = LiteProvider()
        api.pending_engine = True
        app.personal_proxy_target_allowed = lambda uid: uid == 7
        supplier = FlashClient(None, 'test')
        supplier.lite_plan_usage = AsyncMock(return_value=lite_usage('plan',GB))
        with closing(app.db) as db:
            db.conn.execute('UPDATE personal_proxy_config SET member_id=7')
            service = ManagedLiteProxies(app, lambda _:supplier)
            args = 7, 'seller', 'receipt', 'plan', [LITE_LINE]
            assert await service.install(*args) == 'checking'
            line = api.inventory[-1]
            line.update(status='valid', checkedAt=now())
            assert await service.install(*args) == 'checking'
            assert not api.bound
            db.conn.execute('UPDATE flash_lite_imports SET checked_after=?',(now()-1,))
            assert await service.install(*args) == 'connected'
            assert api.bound == {'acc7':'paid-1'}
            line['createdAt'] += 1
            rows, reason = await service.dispatch_inventory(7,{row['id']:row for row in api.inventory},
                                                           await api.accounts_for(['acc7']))
            assert 'paid-1' not in rows and reason == LITE_FAILED
    asyncio.run(run())


@pytest.mark.parametrize('late_write',[False,True])
def test_mass_replacement_retries_only_failed_accounts(late_write):
    class Provider(LiteProvider):
        failed=False

        async def accounts_for(self,ids):
            if 'edit10' in ids and 'edit0' not in ids:
                self.bound['edit10']='manually-changed'
            return await super().accounts_for(ids)

        async def call(self,method,path,**kwargs):
            if path=='/v1/accounts/edit5/proxy' and not self.failed:
                self.failed=True
                raise ApiError('upstream_error',503)
            return await super().call(method,path,**kwargs)

    async def run():
        app=new_app()
        api=app.api=Provider()
        app.personal_proxy_target_allowed=lambda uid:uid==7
        with closing(app.db) as db:
            db.conn.execute('UPDATE personal_proxy_config SET member_id=7')
            aids=[f'edit{index}' for index in range(12)]
            for aid in aids:
                db.assign(7,aid)
                api.bound[aid]='old'
            service=ManagedLiteProxies(app,lambda _:None)

            async def choices(uid,**_):
                return {aid:'old' for aid in aids if api.bound[aid]=='old'},['new']

            service.replacement_choices=choices
            progress=AsyncMock()
            _,nonce,count=await service.propose_replacement(7)
            assert count==12
            assert await service.confirm_replacement(7,nonce,progress=progress)==(10,12)
            progress.assert_any_await(10,12)
            if late_write:
                api.bound['edit5']='new'
            assert await service.confirm_replacement(7,nonce)==(1,1)
            assert api.bound['edit10']=='manually-changed'
            assert all(api.bound[aid]=='new' for aid in aids if aid!='edit10')
            assert len([call for call in api.writes if call[0]=='PUT'])==(10 if late_write else 11)

    asyncio.run(run())


def test_job_waits_for_quota_and_failed_proxy_until_buyer_confirms_replacement():
    async def run():
        app = new_app()
        api = app.api = LiteProvider()
        app.personal_proxy_target_allowed = lambda uid: uid == 7
        with closing(app.db) as db:
            db.conn.execute('UPDATE personal_proxy_config SET member_id=7')
            plans = {'old':0, 'new':GB}
            supplier = FlashClient(None, 'test')
            supplier.lite_plan_usage = AsyncMock(side_effect=lambda plan:lite_usage(plan,plans[plan]))
            supplier.lite_usage_multiple = AsyncMock(side_effect=lambda wanted:{plan:lite_usage(plan,plans[plan]) for plan in wanted if plan=='new'})
            service = app.flash_lite = ManagedLiteProxies(app, lambda _:supplier)
            for plan in plans:
                db.conn.execute('INSERT INTO flash_lite_imports(client_id,source,plan_id,user_id,registered) VALUES (?, ?, ?, 7, 1)',
                                (plan, 'seller', plan))
                db.conn.execute('INSERT INTO flash_lite_lines(proxy_id,client_id) VALUES (?,?)', (plan,plan))
                api.inventory.append({'id':plan,'status':'valid','address':'lite.flashproxy.io:6969',
                                      'hasCredentials':True,'checkedAt':now()})
            api.bound['acc7'] = 'old'
            worker = Worker(db, api, app.tg, replace(app.cfg, dispatch_enabled=True), managed_proxies=service)
            tid = db.queue_task(7,'Задача','fetch',{'assets':{'accountIds':['acc7']}})
            await worker.tick()
            assert db.task(tid)['state'] == 'queued' and db.task(tid)['error_code'] == LITE_EXHAUSTED
            assert api.bound['acc7'] == 'old' and not api.started
            supplier.lite_usage_multiple.assert_awaited()
            supplier.lite_plan_usage.assert_any_await('old')
            assert any(uid == 7 and f'Заказ №{tid} ждёт прокси' in body and f'task:{tid}' in str(markup)
                       for uid, body, markup in app.tg.out)
            await app.personal_proxy_screen(7)
            assert 'Трафик закончился' in app.tg.out[-1][1]
            assert 'lite.flashproxy.io' not in app.tg.out[-1][1]
            with pytest.raises(ValueError):
                db.require_unmanaged_proxies(['old'])
            with pytest.raises(ValueError):
                db.require_unmanaged_account('acc7')
            plans['old'] = GB
            service.balances.clear()
            api.inventory[-2]['status'] = 'failed'
            service.wake_orders(7)
            await worker.tick()
            assert db.task(tid)['error_code'] == LITE_FAILED and not api.started
            await app.callback(7, {'data':'pp:lite-replace'})
            callback = button_callback(app, 'pp:lite-confirm:')
            await app.callback(8, {'data':callback})
            assert api.bound['acc7'] == 'old'
            await app.callback(7, {'data':callback})
            assert api.bound['acc7'] == 'new'
            await worker.tick()
            assert len(api.started) == 1 and db.task(tid)['state'] == 'running'
            assert db.launch_proxy_bindings(tid) == {'acc7':'new'}
            plans['new'] = 0
            service.balances.clear()
            await worker.tick()
            assert db.task(tid)['state'] == 'paused' and db.task(tid)['error_code'] == LITE_EXHAUSTED
            assert ('POST','/v1/tasks/job1/pause',None) in api.writes
            assert api.bound['acc7'] == 'new'
            plans['new'] = GB
            service.balances.clear()
            db.conn.execute('UPDATE flash_lite_task_holds SET retry_at=0')
            await worker.tick()
            assert db.task(tid)['state'] == 'running' and not db.task(tid)['error_code']
            assert ('POST','/v1/tasks/job1/resume',None) in api.writes and len(api.started) == 1
    asyncio.run(run())
