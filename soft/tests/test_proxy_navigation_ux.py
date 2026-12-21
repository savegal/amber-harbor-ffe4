import asyncio
from contextlib import closing
import re

from proxima_bot.api import ApiError
from test_extended import button_callback, new_app
from test_personal_proxy_sales import PersonalProvider
from test_proxy_console import ProxyApi
from test_release_flows import TelegramTransport


def test_personal_proxy_navigation_from_home_keeps_purchase_and_progress_close():
    class API(PersonalProvider):
        only = True
        checking = False

        async def call(self, method, path, **kwargs):
            if (method,path)==('GET','/v1/proxies/check') and self.checking:
                return {'state':'running','checked':0,'total':1}
            result = await super().call(method,path,**kwargs)
            if (method,path)==('POST','/v1/proxies/check'):
                self.checking = True
            return result

    async def run():
        app = new_app()
        with closing(app.db):
            uid = 7
            app.db.conn.execute('UPDATE personal_proxy_config SET member_id=?, uploads_enabled=1',(uid,))
            app.personal_proxy_target_allowed = lambda member: member==uid
            app.flash_shop_controls = lambda member: [
                ('Купить пакет прокси','ws:budget:seller','success'),
                ('Мои покупки','ws:proxy-purchases:seller',None)] if member==uid else []
            api = app.api = API()
            api.inventory = [{'id':'proxy1','address':'https://user:secret@8.8.8.8:8080','status':'valid'}]

            await app.show_home(uid)
            await app.callback(uid,{'data':button_callback(app,'proxies')})
            _, html, markup = app.tg.out[-1]
            assert '◈ Прокси' in html and 'Готовы к работе</td><td>1' in html
            assert 'user:secret' not in html and 'user:secret' not in str(markup)
            assert 'pp:item:proxy1' not in actions(app)
            assert button_callback(app,'ws:budget:') == 'ws:budget:seller'
            assert button_callback(app,'ws:proxy-purchases:') == 'ws:proxy-purchases:seller'
            assert button_callback(app,'traffic:report') == 'traffic:report'
            await app.callback(uid,{'data':button_callback(app,'pp:list:')})
            assert button_callback(app,'pp:item:') == 'pp:item:proxy1'
            await app.callback(uid,{'data':'pp:mine'})

            await app.callback(uid,{'data':button_callback(app,'pp:check')})
            _, html, markup = app.tg.out[-1]
            assert api.writes == [('POST','/v1/proxies/check',{})]
            assert 'Проверка выполняется</td><td>0 из 1' in html
            buttons = [button for row in markup['inline_keyboard'] for button in row if 'callback_data' in button]
            assert any(button['callback_data']=='pp:mine' and button['text'].endswith('Обновить проверку') for button in buttons)
            assert all(button['callback_data'] not in ('pp:check','pp:bind') for button in buttons)

    asyncio.run(run())


def test_member_can_open_traffic_and_purchases_without_account_statistics():
    async def run():
        app=new_app()
        with closing(app.db):
            async def unavailable(*args):
                raise ApiError('connection_unavailable')
            app.assigned_accounts=unavailable
            app.flash_shop_controls=lambda uid:[
                ('Купить пакет прокси','pay:budget','success'),('Мои покупки','flash:mine:0',None)]
            app.proxy_import_policy=lambda uid:False
            await app.callback(7,{'data':'proxies'})
            _,body,markup=app.tg.out[-1]
            assert 'недоступны' in body and 'С привязкой прокси' not in body
            assert 'выключена' in body and 'connection_unavailable' not in body
            actions={b['callback_data'] for row in markup['inline_keyboard'] for b in row}
            assert {'proxies','pay:budget','flash:mine:0','traffic:report','accounts'}<=actions
            assert 'pp:upload' not in actions
    asyncio.run(run())


def test_owner_proxy_navigation_keeps_sales_and_analytics_when_inventory_is_unavailable():
    async def run():
        app = new_app()
        with closing(app.db):
            async def unavailable(*args,**kwargs):
                raise ApiError('temporarily_unavailable')

            app.api.call = unavailable
            await app.show_home(99)
            await app.callback(99,{'data':button_callback(app,'proxies')})
            _, html, markup = app.tg.out[-1]
            assert 'Список прокси сейчас недоступен' in html
            assert [button['callback_data'] for button in markup['inline_keyboard'][0]] == ['flash:usage:0']

    asyncio.run(run())


class PersonalInventory(PersonalProvider):
    async def call(self,method,path,**kwargs):
        if (method,path)==('DELETE','/v1/proxies'):
            payload = kwargs['payload']
            self.writes.append((method,path,payload))
            self.inventory = [row for row in self.inventory if row['id'] not in payload['ids']]
            return {}
        return await super().call(method,path,**kwargs)


def personal_app():
    app = new_app()
    app.db.conn.execute('UPDATE personal_proxy_config SET member_id=7, uploads_enabled=1')
    app.personal_proxy_target_allowed = lambda uid: uid == 7
    app.api = PersonalInventory()
    app.api.only = True
    app.api.inventory = [{'id':f'item{i}', 'address':f'http://user:secret@proxy.example:{8010+i}',
                          'status':'failed' if i else 'valid'} for i in range(11)]
    return app


def actions(app):
    return [button['callback_data'] for row in app.tg.out[-1][2]['inline_keyboard'] for button in row if 'callback_data' in button]


def test_personal_proxy_filters_keep_page_and_can_check_one_long_id():
    async def run():
        app = personal_app()
        with closing(app.db):
            pid = 'p' * 128
            app.api.inventory[9]['id'] = pid
            await app.proxies(7)
            await app.callback(7,{'data':button_callback(app,'pp:list:')})
            assert 'Проблемы · 10' in app.tg.out[-1][1]
            assert 'Аккаунты с прокси</td><td>0 из 1' in app.tg.out[-1][1]
            assert 'pp:bind' in actions(app)
            for route in ('pp:list:failed:0','pp:list:failed:1'):
                assert route in actions(app)
                await app.callback(7,{'data':route})
                assert 'pp:item:item0' not in str(actions(app))
            assert 'Проблемы · 2 из 2' in app.tg.out[-1][1]
            open_card = button_callback(app,'pp:item:~')
            await app.callback(7,{'data':open_card})
            assert 'proxy.example:8019' in app.tg.out[-1][1]
            assert 'pp:list:failed:1' in actions(app)
            await app.callback(7,{'data':button_callback(app,'pp:test:')})
            assert app.api.writes == [('POST','/v1/proxies/check',{'ids':[pid]})]
            assert 'pp:list:failed:1' in actions(app)
            app.api.bound['acc7'] = 'item0'
            await app.callback(7,{'data':'pp:mine'})
            assert 'Аккаунты с рабочим прокси</td><td>1 из 1' in app.tg.out[-1][1]
            assert 'pp:bind' not in actions(app)
            assert 'secret' not in str(app.tg.out)
    asyncio.run(run())


def test_personal_removal_is_one_use_and_rechecks_address_and_bindings():
    async def run():
        app = personal_app()
        with closing(app.db):
            api = app.api
            api.account_page = ProxyApi().account_page
            app.db.save_draft(7,'media_order','form',{'name':'Сохранить заказ'})
            async def prompt():
                await app.callback(7,{'data':'pp:remove:item0'})
                assert 'Удалить личный прокси №1?' in app.tg.out[-1][1]
                assert 'secret' not in str(app.db.draft(7))
                return button_callback(app,'pp:confirm:')
            first = await prompt()
            await app.callback(7,{'data':button_callback(app,'pp:item:')})
            await app.callback(7,{'data':first})
            assert not api.writes and app.db.draft(7)['mode']=='media_order'
            changed = await prompt()
            api.inventory[0]['address'] = 'proxy.example:9000'
            await app.callback(7,{'data':changed})
            assert not api.writes and 'изменился' in app.tg.out[-1][1]
            api.inventory[0]['address'] = 'private0.invalid:8080'
            await app.callback(7,{'data':await prompt()})
            assert not api.writes and 'привязки' in app.tg.out[-1][1]
            api.inventory[0]['address'] = 'proxy.example:9000'
            final = await prompt()
            await app.callback(8,{'data':final})
            assert not api.writes
            await app.callback(7,{'data':final})
            await app.callback(7,{'data':final})
            assert api.writes == [('DELETE','/v1/proxies',{'ids':['item0']})]
            assert app.db.draft(7)['mode']=='media_order'
    asyncio.run(run())


def test_owner_selects_only_visible_page_and_rejects_changed_page():
    async def run():
        app = new_app()
        with closing(app.db):
            app.api = ProxyApi()
            await app.callback(99,{'data':'px:list:failed:0'})
            await app.callback(99,{'data':button_callback(app,'px:item:px1')})
            assert 'px:list:failed:0' in actions(app)
            await app.callback(99,{'data':'px:list:failed:0'})
            await app.callback(99,{'data':button_callback(app,'px:select:failed:0')})
            mark = button_callback(app,'px:mark:')
            await app.callback(99,{'data':mark})
            assert app.db.draft(99)['data']['ids'] == ['px1','px3','px5','px7','px9']
            await app.callback(99,{'data':button_callback(app,'px:mark:')})
            assert app.db.draft(99)['data']['ids'] == []
            app.api.items[1]['status'] = 'valid'
            await app.callback(99,{'data':mark})
            assert 'Страница изменилась' in app.tg.out[-1][1]
            assert app.db.draft(99)['data']['ids'] == [] and not app.api.writes
            await app.callback(99,{'data':'px:select:failed:0'})
            await app.callback(99,{'data':button_callback(app,'px:mark:')})
            await app.callback(99,{'data':button_callback(app,'px:check_selected:')})
            assert app.api.writes == [('POST','/v1/proxies/check',{'ids':['px3','px5','px7','px9']})]
            await app.proxies(99)
            assert '0 из 4' in app.tg.out[-1][1] and 'px:check' not in actions(app)
            assert 'px:status' in actions(app)
    asyncio.run(run())


def test_owner_finds_proxy_by_id_and_returns_to_its_page_without_saving_search_input():
    async def run():
        app = new_app()
        with closing(app.db):
            app.api = ProxyApi()
            await app.callback(7,{'data':'px:find'})
            assert app.db.draft(7) is None and not app.api.calls
            app.db.save_draft(99,'media_order','form',{'name':'Заказ'})
            await app.proxies(99)
            await app.callback(99,{'data':button_callback(app,'px:find')})
            await app.input_draft(99,'http://user:secret@proxy.example:8080')
            assert 'secret' not in str(app.tg.out) and 'secret' not in str(app.db.draft(99))
            await app.input_draft(99,'not-found')
            assert 'Совпадений нет' in app.tg.out[-1][1]
            await app.input_draft(99,'PX')
            assert 'первые 8' in app.tg.out[-1][1]
            await app.input_draft(99,'managed')
            assert 'managed_px' in app.tg.out[-1][1] and 'px:list:all:1' in actions(app)
            assert app.db.draft(99)['mode']=='media_order'
            await app.callback(99,{'data':'px:find'})
            await app.callback(99,{'data':button_callback(app,'proxies')})
            assert app.db.draft(99)['mode']=='media_order' and not app.api.writes
    asyncio.run(run())


def test_owner_cancel_deletion_restores_filtered_selection_and_invalidates_confirmation():
    async def run():
        app = new_app()
        with closing(app.db):
            app.api = ProxyApi()
            await app.callback(99,{'data':'px:select:failed:0'})
            await app.callback(99,{'data':button_callback(app,'px:mark:')})
            selected = app.db.draft(99)['data']['ids']
            await app.callback(99,{'data':button_callback(app,'px:delete_selected:')})
            confirm = button_callback(app,'px:confirm:')
            await app.callback(99,{'data':button_callback(app,'px:cancel:')})
            assert app.db.draft(99)['data']['ids'] == selected
            assert 'px1' in str(actions(app)) and 'px0' not in str(actions(app))
            await app.callback(99,{'data':confirm})
            assert not app.api.writes
    asyncio.run(run())


def test_personal_import_retry_and_empty_filter_keep_a_way_back():
    async def run():
        app = personal_app()
        with closing(app.db):
            app.api.inventory = []
            await app.proxies(7)
            assert 'TXT' in app.tg.out[-1][1]
            await app.callback(7,{'data':button_callback(app,'pp:upload')})
            await app.personal_proxy_message(7,{'text':'bad\ninvalid'},app.db.draft(7))
            assert 'строки 1, 2' in app.tg.out[-1][1] and 'pp:upload' in actions(app)
            await app.personal_proxy_message(7,{'text':'8.8.8.8:8080'},app.db.draft(7))
            assert app.db.draft(7) is None
            await app.callback(7,{'data':'pp:list:failed:3'})
            assert 'В этой группе нет прокси' in app.tg.out[-1][1]
            await app.callback(7,{'data':button_callback(app,'pp:list:all:0')})
            assert 'pp:item:proxy1' in actions(app)
    asyncio.run(run())


def test_proxy_rich_and_fallback_actions_match_without_credentials():
    async def run():
        for uid,prefix in ((99,'px:'),(7,'pp:')):
            app = personal_app() if uid==7 else new_app()
            with closing(app.db):
                if uid==99:
                    app.api = ProxyApi()
                    app.api.items[0]['id'] = 'a'*128
                tg = app.tg = TelegramTransport(supports_rich=False)
                if uid==7:
                    await app.callback(uid,{'data':'pp:list:all:0'})
                else:
                    await app.proxies(uid)
                (method,rich),(fallback,plain) = tg.calls
                assert (method,fallback) == ('sendRichMessage','sendMessage')
                def routes(message):
                    return {button['callback_data'] for row in message['reply_markup']['inline_keyboard']
                            for button in row if 'callback_data' in button}
                embedded = set(re.findall(r'type="callback_data" data="([^"]+)"',rich['rich_message']['html']))
                assert embedded and not embedded.intersection(routes(rich))
                assert embedded | routes(rich) == routes(plain)
                assert prefix+'list:failed:0' in embedded
                assert all(len(route.encode()) <= 64 for route in routes(plain))
                assert 'secret' not in str(tg.calls)
    asyncio.run(run())


def test_shared_proxy_summary_separates_monthly_and_paid_balances():
    async def run():
        app = new_app()
        with closing(app.db):
            app.api = ProxyApi()
            app.db.set_proxy_limit(7,1_000_000_000)
            app.db.grant_proxy_bytes(7,250_000_000)
            app.db.conn.execute('''INSERT INTO proxy_monthly_usage(month,user_id,bytes,personal_bytes,paid_bytes,excess_bytes)
                                   VALUES (?,7,700000000,200000000,0,0)''',(app.db.proxy_month(),))
            await app.proxies(7)
            body = app.tg.out[-1][1]
            assert '500 МБ из 1 ГБ' in body and 'Купленный трафик</td><td>250 МБ' in body
            assert not any(route.startswith('px:') for route in actions(app))
    asyncio.run(run())
