import asyncio
from contextlib import closing
from decimal import Decimal
import json
from unittest.mock import AsyncMock

from cryptography.fernet import Fernet

from proxima_bot.api import ApiError
from proxima_bot.flash import FLASH_HOST, FLASH_STORE_PRODUCT, FlashClient, FlashError, FlashUsage
from proxima_bot.payments import PaymentError
from proxima_bot.proxy_traffic import GB
from proxima_bot.updates import UpdateInbox
from test_extended import button_callback, new_app
from test_workspaces import make_app, message, query


class FakeRocket:
    testnet = False

    def __init__(self):
        self.orders = {}
        self.paid = False

    async def request(self, method, path):
        assert (method, path) == ('GET', '/api/v1/app-info')
        return {'id': 'merchant'}

    async def invoice(self, client_id):
        if client_id not in self.orders:
            raise PaymentError(404)
        return {**self.orders[client_id], 'status':'paid' if self.paid else 'active'}

    async def create(self, row):
        self.orders[row['client_id']] = {'clientInvoiceId':row['client_id'], 'priceAmount':row['amount'],
            'priceCurrency':'USDT', 'links':{'telegramBotLink':'https://t.me/xrocket?start=test'}}
        return await self.invoice(row['client_id'])

    async def receipt(self, client_id, price):
        assert self.paid and self.orders[client_id]['priceAmount']==str(price)
        return price - Decimal('0.12')


async def pay_for_budget_proxies(app):
    rocket = FakeRocket()
    app.payment_client = lambda: rocket
    cipher=Fernet(Fernet.generate_key())
    app.payment_cipher = lambda: cipher
    await app.callback(99, {'data':'flash:price:5'})
    await app.input_draft(99, '8,50')
    await app.callback(99, {'data':'flash:toggle:1'})
    await app.callback(7, {'data':'pay:budget'})
    assert 'Недорогие прокси · Proxima' in app.tg.out[-1][1]
    assert 'Flash' not in app.tg.out[-1][1]
    await app.callback(7, {'data':button_callback(app, 'pay:budget:offer:')})
    assert not app.pending_invoice(7,FLASH_STORE_PRODUCT)
    await app.callback(7, {'data':button_callback(app, 'pay:budget:buy:')})
    invoice = app.pending_invoice(7, FLASH_STORE_PRODUCT)
    assert invoice['amount']=='8.5' and invoice['proxy_bytes']==5*GB
    assert app.proxy_store_controls(7)[0]==('Открыть счёт за прокси','pay:budget','primary')
    assert 'Оплатить в USDT' in str(app.tg.out[-1][2])
    assert 'xRocket' not in app.tg.out[-1][1]
    rocket.paid = True
    check = 'pay:budget:check:'+invoice['client_id']
    assert check in str(app.tg.out[-1][2])
    await app.callback(7, {'data':check})
    await app.callback(7, {'data':check})
    assert 'Оплачено · готовится' in app.tg.out[-1][1]
    assert app.db.conn.execute('SELECT count(*) FROM flash_orders').fetchone()[0]==1
    return invoice['client_id']


def test_flash_checkout_requotes_changed_offer_and_resumes_unpaid_invoice(monkeypatch):
    monkeypatch.delenv('XROCKET_TESTNET', raising=False)

    async def run():
        app=new_app()
        with closing(app.db):
            client=FakeRocket()
            app.payment_client=lambda: client
            app.db.conn.execute("UPDATE payment_config SET application_id='merchant'")
            app.db.conn.execute('UPDATE flash_config SET shop_enabled=1')
            app.db.conn.execute("INSERT INTO flash_prices VALUES(5,'3')")
            await app.callback(7,{'data':'pay:budget:offer:5'})
            stale=button_callback(app,'pay:budget:buy:')
            app.db.conn.execute("UPDATE flash_prices SET amount='4' WHERE gb=5")
            await app.callback(7,{'data':stale})
            assert not client.orders and not app.pending_invoice(7,FLASH_STORE_PRODUCT)
            assert 'Условия изменились' in app.tg.out[-1][1]
            confirm=button_callback(app,'pay:budget:buy:')
            await app.callback(7,{'data':confirm})
            await app.callback(7,{'data':confirm})
            invoice=app.pending_invoice(7,FLASH_STORE_PRODUCT)
            assert invoice['amount']=='4' and len(client.orders)==1
            await app.callback(7,{'data':'flash:mine:0'})
            assert 'Открытый счёт' in app.tg.out[-1][1]
            assert button_callback(app,'pay:budget:invoice:')=='pay:budget:invoice:'+invoice['client_id']
            app.db.conn.execute("UPDATE flash_config SET supplier_product='residential-lite'")
            client.paid=True
            await app.callback(7,{'data':'pay:budget:check:'+invoice['client_id']})
            order=app.flash_order(invoice['client_id'])
            assert order and app.flash_supplier_product_for(order)==''
            assert 'Файл TXT' in app.tg.out[-1][1]
    asyncio.run(run())


def test_flash_transactions_are_read_only_and_owner_only():
    async def run():
        app=new_app()
        with closing(app.db):
            supplier=FlashClient(None,'test')
            supplier.request=AsyncMock(return_value={'transactions': [{
                'transaction_id':'FP-test','type':'PURCHASE','status':'COMPLETED',
                'amount_usd':7.25,'created_at':'2026-12-12T10:00:00Z',
            }], 'currency':'USD','total':1})
            app.flash_client=lambda: supplier
            await app.callback(7,{'data':'flash:transactions:0'})
            supplier.request.assert_not_awaited()
            await app.callback(99,{'data':'flash:transactions:0'})
            supplier.request.assert_awaited_once_with('GET','/transactions',params={'limit':6,'offset':0})
            assert '7.25 USD' in app.tg.out[-1][1] and 'FP-test' in app.tg.out[-1][1]
    asyncio.run(run())


def test_budget_proxy_checkout_and_private_manual_delivery(monkeypatch):
    monkeypatch.delenv('XROCKET_TESTNET', raising=False)

    async def run():
        app = new_app()
        with closing(app.db):
            expiry = app.db.user(7)['expires_at']
            client_id = await pay_for_budget_proxies(app)
            assert app.db.user(7)['expires_at']==expiry
            assert app.db.proxy_overview(7)['credit']==0
            assert app.payment_totals(product=FLASH_STORE_PRODUCT)==(1, Decimal('8.5'), Decimal('8.38'))
            await app.notify_flash_sales()
            assert any(uid==99 and 'Новая покупка' in body for uid,body,_ in app.tg.out)
            assert any(uid==7 and 'Готовим твои прокси' in body for uid,body,_ in app.tg.out)
            await app.callback(99, {'data':'flash:toggle:0'})
            assert app.flash_shop_visible(7)
            assert not app.flash_shop_available(7)
            assert app.proxy_store_controls(7)==[('Мои покупки','flash:mine:0',None)]
            assert app.reserve_invoice(7,5,app.payment_client(),FLASH_STORE_PRODUCT) is None
            await app.callback(99, {'data':'flash:manual:'+client_id})
            secret = 'http://buyer:example-password@proxy.example:8080'
            await app.handle(message(300,99,'invalid line'))
            assert not app.flash_order(client_id)['fulfilled_at']
            await app.handle(message(301,99,secret))
            order=app.flash_order(client_id)
            assert order['fulfilled_at'] and secret.encode() not in order['proxy_data']
            await app.notify_flash_sales()
            assert any(uid==7 and 'Твои прокси готовы' in body for uid,body,_ in app.tg.out)
            app.tg.attachment = AsyncMock()
            await app.callback(8, {'data':'flash:file:'+client_id})
            await app.callback(99, {'data':'flash:file:'+client_id})
            app.tg.attachment.assert_not_awaited()
            await app.callback(7, {'data':'flash:file:'+client_id})
            app.tg.attachment.assert_awaited_once_with(7,(secret+'\n').encode(),'proxima-proxies.txt',
                                                       'Данные подключения к твоим прокси.',protect_content=True)
            assert all(secret not in body for _,body,_ in app.tg.out)
            assert all('flashproxy.io' not in body.lower() for uid,body,_ in app.tg.out if uid==7)

    asyncio.run(run())


def test_owner_quote_and_lost_flash_purchase_response_use_one_idempotency_key(monkeypatch):
    monkeypatch.delenv('XROCKET_TESTNET', raising=False)

    async def run():
        app=new_app()
        with closing(app.db):
            client_id=await pay_for_budget_proxies(app)
            app.db.conn.execute("UPDATE flash_config SET supplier_product='residential',permissions='usage,purchase,proxies'")

            class Supplier:
                token='example-supplier-key'
                price=Decimal('2.5')
                funds=Decimal('20')

                def __init__(self):
                    self.writes=[]

                async def purchase_quote(self, product, gb):
                    assert (product,gb)==('residential',5)
                    return self.price

                async def balance(self):
                    return self.funds

                async def buy_plan(self, product, gb, *, purchase_id):
                    self.writes.append((product,gb,purchase_id))
                    assert app.flash_order(client_id)['purchase_id']==purchase_id
                    if len(self.writes)==1:
                        raise FlashError(503)
                    return 'plan-buyer-7', Decimal('2.5')

                async def proxy_lines(self, plan):
                    assert plan=='plan-buyer-7'
                    return 'http://sale:user-only@proxy.example:80'

            supplier=Supplier()
            app.flash_client=lambda: supplier
            await app.callback(7,{'data':'flash:quote:'+client_id})
            assert not app.db.draft(7)
            await app.callback(99,{'data':'flash:quote:'+client_id})
            supplier.price = Decimal('3')
            await app.callback(99,{'data':button_callback(app,'flash:confirm:')})
            assert not supplier.writes and 'Цена Flash изменилась' in app.tg.out[-1][1]
            supplier.price = Decimal('2.5')
            await app.callback(99,{'data':'flash:quote:'+client_id})
            supplier.funds = Decimal('1')
            await app.callback(99,{'data':button_callback(app,'flash:confirm:')})
            assert not supplier.writes and not app.flash_order(client_id)['purchase_id']
            assert 'Выкуп не начат' in app.tg.out[-1][1]
            supplier.funds = Decimal('20')
            await app.callback(99,{'data':'flash:quote:'+client_id})
            confirmation = button_callback(app,'flash:confirm:')
            await app.callback(99,{'data':confirmation})
            purchase = app.flash_order(client_id)
            assert purchase['purchase_id'] and not purchase['plan_id']
            await app.callback(99,{'data':confirmation})
            assert len(supplier.writes)==1
            supplier.token='other-key'
            await app.callback(99,{'data':'flash:retry:'+client_id})
            assert len(supplier.writes)==1
            supplier.token='example-supplier-key'
            await app.callback(99,{'data':'flash:retry:'+client_id})
            assert supplier.writes[0]==supplier.writes[1]
            assert app.flash_order(client_id)['plan_id']=='plan-buyer-7'
            await app.callback(99,{'data':'flash:generate:'+client_id})
            assert app.flash_order(client_id)['fulfilled_at']

    asyncio.run(run())


def test_flash_purchase_failure_needs_owner_reconciliation(monkeypatch):
    monkeypatch.delenv('XROCKET_TESTNET', raising=False)

    async def run():
        app = new_app()
        with closing(app.db):
            cid = await pay_for_budget_proxies(app)
            client = FlashClient(None, 'test')
            client.purchase_quote = AsyncMock(return_value=Decimal(2))
            client.balance = AsyncMock(return_value=Decimal(20))
            client.buy_plan = AsyncMock(side_effect=FlashError(502,'PURCHASE_FAILED'))
            app.flash_client = lambda: client
            app.db.conn.execute("UPDATE flash_config SET supplier_product='residential',permissions='usage,purchase'")
            await app.callback(99, {'data':'flash:quote:'+cid})
            await app.callback(99, {'data':button_callback(app,'flash:confirm:')})
            assert app.flash_order(cid)['purchase_review']
            await app.flash_order_screen(7, cid)
            member_view = app.tg.out[-1][1]
            assert 'Уточняем статус пакета' in member_view and 'выкуп' not in member_view.lower()
            await app.flash_order_screen(99, cid)
            assert 'Уточняем выкуп' in app.tg.out[-1][1]
            await app.callback(99, {'data':'flash:retry:'+cid})
            client.buy_plan.assert_awaited_once()
            await app.callback(99, {'data':'flash:review:'+cid})
            clear = button_callback(app,'flash:clear:')
            await app.callback(7, {'data':clear})
            assert app.flash_order(cid)['purchase_review']
            await app.callback(99, {'data':clear})
            assert not app.flash_order(cid)['purchase_review']
            assert not app.flash_order(cid)['purchase_id']

    asyncio.run(run())


def test_flash_key_admin_prompt_encrypts_secret_and_keeps_it_out_of_inbox(monkeypatch):
    token='fpk_live_example_key_for_tests'
    permissions=AsyncMock(return_value={'usage','proxies'})
    monkeypatch.setattr(FlashClient,'permissions',permissions)
    monkeypatch.setattr(FlashClient,'usage',AsyncMock(return_value=[]))

    async def run():
        workspace=make_app()
        app=workspace.cabinets['main'].app
        app.payment_session=object()
        try:
            route=workspace.registry.pack_callback('main','flash:key')
            await workspace.handle_chat_update(query(99,1,route))
            assert workspace.tg.calls[-1][1]['reply_markup']['force_reply']
            inbox=UpdateInbox(workspace)
            pasted=message(700,99,token)
            inbox.persist([pasted])
            row=inbox.ready(1)[0]
            assert token not in row['payload'] and '_flash_key_input' in row['payload']
            await inbox.process(row)
            permissions.assert_awaited_once()
            cfg=app.flash_config()
            assert cfg['api_key']!=token.encode() and workspace.registry.cipher().decrypt(cfg['api_key']).decode()==token
            assert cfg['permissions']=='proxies,usage'
            assert ('deleteMessage',{'chat_id':99,'message_id':700}) in workspace.tg.calls
            assert all(token not in str(value) for _,value in workspace.tg.calls)
        finally:
            await workspace.close()
            workspace.db.close()

    asyncio.run(run())


def test_flash_usage_and_order_totals_are_reported_separately():
    async def run():
        app = new_app()
        with closing(app.db):
            supplier = AsyncMock()
            supplier.usage.return_value = [FlashUsage('plan-one', 'Residential Lite', 461_100_000, 9_538_900_000, 10*GB, GB),
                                           FlashUsage('plan-two', 'Unlimited', None, None, None, None)]
            app.flash_client = lambda: supplier
            app.api.call = AsyncMock(return_value={'items':[
                {'id':f'proxy-{index}','address':'http://user:secret@8.8.8.8:6969'} for index in range(533)
            ]})
            app.tg.rich = AsyncMock(wraps=app.tg.rich)
            app.db.conn.execute('''INSERT INTO proxy_monthly_usage(month,user_id,bytes,paid_bytes,excess_bytes,personal_bytes)
                VALUES (?,7,410249,0,0,0)''', (app.db.proxy_month(),))
            await app.callback(7,{'data':'flash:usage:0'})
            supplier.usage.assert_not_awaited()
            await app.callback(99,{'data':'flash:usage:0'})
            _, html, plain, markup = app.tg.rich.await_args.args
            for rendered in (html, plain):
                assert all(text in rendered for text in ('Импортировано в кабинет', '533', '410,249 КБ', '461,1 МБ',
                    '9,538 ГБ', 'ждёт активации', 'Без лимита', 'за весь период тарифа', 'за месяц'))
                assert rendered.index('Тарифы Flash') < rendered.index('461,1 МБ') < rendered.index('Расход на заказы')
                assert 'secret' not in rendered and 'plan-one' not in rendered
            assert '<th>Потрачено</th><th>Осталось</th>' in html
            assert markup['inline_keyboard'][-1][0]['callback_data']=='proxies'

    asyncio.run(run())


def test_flash_usage_is_reachable_from_owner_proxy_menu_with_or_without_inventory():
    async def run():
        app = new_app()
        with closing(app.db):
            await app.callback(7,{'data':'proxies'})
            assert 'flash:usage' not in str(app.tg.out[-1][2])
            for upstream in ({'items':[]}, {'items':[{'id':'proxy-1','address':'8.8.8.8:6969'}]}):
                app.api.call = AsyncMock(return_value=upstream)
                await app.callback(99,{'data':'proxies'})
                assert app.tg.out[-1][2]['inline_keyboard'][0][0]['callback_data']=='flash:usage:0'
            app.api.call = AsyncMock(side_effect=ApiError('temporarily_unavailable'))
            await app.callback(99,{'data':'proxies'})
            assert 'Список прокси сейчас недоступен' in app.tg.out[-1][1]
            await app.callback(99,{'data':button_callback(app,'flash:usage:')})
            assert 'Тарифы Flash' in app.tg.out[-1][1] and 'Расход на заказы' in app.tg.out[-1][1]

    asyncio.run(run())


def test_flash_order_notice_opens_the_right_workspace_for_owner_and_buyer():
    async def run():
        app=make_app()
        try:
            workspace=app.registry.create_workspace('Магазин')
            seller=app.open_cabinet(app.registry.workspace(workspace)).app
            client_id='px_'+'4'*32
            seller.db.conn.execute('''INSERT INTO payment_invoices
                (client_id,user_id,days,amount,testnet,application_id,state,created_at,paid_at,received,product,proxy_bytes)
                VALUES (?,7,0,'5',0,'merchant','paid',1,2,'4.9',?,?)''', (client_id,FLASH_STORE_PRODUCT,GB))
            seller.db.conn.execute('INSERT INTO flash_orders(client_id) VALUES (?)',(client_id,))
            for member in (7,8):
                app.registry.allow_member(workspace,member)
                await app.admission.request(member,{'first_name':str(member)})
                await app.admission.decide(member,'pending',True)
            seller.flash_order_screen=AsyncMock()
            await seller.notify_flash_sales()
            action=app.tg.calls[-1][1]['reply_markup']['inline_keyboard'][0][0]['callback_data']
            await app.handle_chat_update(query(8,1,action))
            seller.flash_order_screen.assert_not_awaited()
            assert app.registry.selected(8,99)=='main'
            await app.handle_chat_update(query(7,1,action))
            await app.handle_chat_update(query(99,1,action))
            assert [call.args for call in seller.flash_order_screen.await_args_list]==[(7,client_id),(99,client_id)]
            assert app.registry.selected(7,99)=='main'
            assert app.registry.selected(99,99)==workspace
            seller.flash_orders_screen=AsyncMock()
            purchase_route=app.registry.pack_callback(workspace,'flash:mine:0')
            await app.handle_chat_update(query(7,3,f'ws:proxy-purchases:{workspace}'))
            await app.handle_chat_update(query(7,4,purchase_route))
            assert [call.args for call in seller.flash_orders_screen.await_args_list]==[(7,0),(7,0)]
            assert app.registry.selected(7,99)=='main'
        finally:
            await app.close()
            app.db.close()

    asyncio.run(run())


def test_flash_client_uses_documented_host_envelope_and_purchase_header():
    class Response:
        status = 200
        headers = {}

        def __init__(self, result):
            self.result = result
            self.content = self

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            pass

        async def iter_chunked(self, _):
            yield json.dumps({'success':True, 'data':self.result}).encode()

    class Session:
        def request(self, method, url, **kwargs):
            assert url==FLASH_HOST+'/api/v1/purchases'
            assert method=='POST' and kwargs['allow_redirects'] is False
            assert kwargs['headers']=={'Authorization':'Bearer test-key','Idempotency-Key':'proxima-test-key'}
            assert kwargs['json']=={'product':'residential','gb':5}
            return Response({'product':'residential','plan_id':'flash-plan','purchased':{'gb':5},'charged_usd':3.2})

    async def run():
        client=FlashClient(Session(),'test-key')
        assert await client.buy_plan('residential',5,purchase_id='proxima-test-key')==('flash-plan',Decimal('3.2'))

    asyncio.run(run())
