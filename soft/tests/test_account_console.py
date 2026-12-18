import asyncio
import csv
import io
import json

import pytest

from proxima_bot.api import ApiError, TelegramError
from test_extended import button_callback, new_app


def account(aid,username='public_user',status='active'):
    return {
        'accountId':aid,'status':status,'checkedAt':1_765_555_000_000,
        'profile':{'username':username,'bio':'private-profile','uid':'private-uid'},
        'proxy':'http://private-user:private-password@proxy.test:8080',
        'cookies':['private-session'],
        'lastError':'private-provider-message',
        'publicationHealth':{'attempts24h':7,'errors24h':2,'blockReason':'private-block'},
    }


def test_member_filters_search_and_card_return_are_scoped_to_assigned_accounts():
    async def run():
        app = new_app()
        items = [account(f'a{i:02}',f'example_{i}','expired') for i in range(12)]
        for item in items:
            app.db.assign(7,item['accountId'])
        items += [account('acc7','web_user','web_only'),account('acc8','example_foreign')]

        async def page(offset,limit=200,**kwargs):
            return {'accounts':items,'total':len(items)}

        async def read(method,path,**kwargs):
            return next(item for item in items if path.endswith('/'+item['accountId']))

        app.api.account_page = page
        app.api.call = read
        async def click(prefix):
            await app.callback(7,{'data':button_callback(app,prefix)})
        try:
            await app.accounts(7)
            assert 'Сессия истекла</td><td>12' in app.tg.out[-1][1]
            await click('ac:list')
            assert 'Истёкшие · 12' in app.tg.out[-1][1] and 'Только веб · 1' in app.tg.out[-1][1]
            await click('ac:member:')
            await click('ac:mine:all:0')
            assert 'Страница 1 из 2' in app.tg.out[-1][1]
            await click('ac:mine:expired:0')
            await click('ac:mine:expired:1')
            await click('ac:member:')
            await click('ac:mine:expired:1')
            assert 'Страница 2 из 2' in app.tg.out[-1][1]
            await click('ac:find')
            await app.input_draft(7,'@EXAMPLE_11')
            assert '@example_11' in app.tg.out[-1][1] and 'найдено 1' in app.tg.out[-1][1]
            await click('ac:reset')
            await click('ac:mine:web_only:0')
            assert '@web_user' in app.tg.out[-1][1]
            await click('ac:find')
            await app.input_draft(7,'@web_user')
            await click('accounts')
            await click('ac:problems')
            assert 'Проблемные · 12' in app.tg.out[-1][1] and '@example_0' in app.tg.out[-1][1]
            assert 'example_foreign' not in str(app.tg.out) and 'private-' not in str(app.tg.out)
        finally:
            app.db.close()
    asyncio.run(run())


def test_pool_check_cancel_restores_order_and_check_invalidates_display_cache():
    async def run():
        app=new_app()
        state='active'
        reads=0

        async def page(*args,**kwargs):
            nonlocal reads
            reads+=1
            return {'accounts':[account('acc7',status=state)],'total':1}

        async def check(method,path,**kwargs):
            assert (method,path)==('POST','/v1/accounts/acc7/check')
            return account('acc7',status=state)

        app.api.account_page=page
        app.api.call=check
        try:
            app.db.save_draft(7,'fetch','videos',{'source':'example'})
            before=app.db.draft(7)
            await app.accounts(7)
            await app.callback(7,{'data':'ac:list'})
            assert reads==1
            await app.callback(7,{'data':'check_pool'})
            await app.callback(7,{'data':button_callback(app,'pc:cancel:')})
            assert app.db.draft(7)['data']==before['data']
            assert app.db.draft(7)['mode']==before['mode']
            assert (await app.get_main_menu_data(7))['available_accounts']==1
            state='expired'
            await app.callback(7,{'data':'check_pool'})
            await app.callback(7,{'data':button_callback(app,'pc:run:')})
            await app.pool_checks.task
            assert (await app.get_main_menu_data(7))['available_accounts']==0
            assert reads==2 and app.db.draft(7)['data']==before['data']
        finally:
            app.db.close()
    asyncio.run(run())


def test_owner_check_returns_to_same_filtered_page():
    async def run():
        app = new_app()
        async def page(offset,limit,**params):
            assert offset==10 and params['status']=='expired'
            return {'accounts':[account('a1',status='expired')],'total':11}
        async def call(method,path,**params):
            assert path in ('/v1/accounts/a1','/v1/accounts/a1/check')
            return account('a1',status='expired')
        app.api.account_page = page
        app.api.call = call
        try:
            await app.callback(99,{'data':'ac:list:expired:1'})
            for prefix in ('ac:card:','ac:check:','ac:list:expired:1'):
                await app.callback(99,{'data':button_callback(app,prefix)})
            assert '2 из 2' in app.tg.out[-1][1]
        finally:
            app.db.close()
    asyncio.run(run())


def test_owner_inventory_preserves_search_and_status_across_pages():
    async def run():
        app = new_app()
        calls = []

        async def fetch(method,path,*,params):
            calls.append((method,path,params))
            return {'accounts':[account('result')],'total':25,
                    'counts':{'total':40,'active':30,'expired':10}}

        app.api.call = fetch
        try:
            await app.accounts(99)
            await app.callback(99,{'data':button_callback(app,'ac:search')})
            await app.input_draft(99,'Демо')
            await app.callback(99,{'data':button_callback(app,'ac:list:active:0')})
            await app.callback(99,{'data':button_callback(app,'ac:list:active:1')})
            assert calls == [
                ('GET','/v1/accounts',{'offset':0,'limit':10,'q':'Демо'}),
                ('GET','/v1/accounts',{'offset':0,'limit':10,'q':'Демо','status':'active'}),
                ('GET','/v1/accounts',{'offset':10,'limit':10,'q':'Демо','status':'active'}),
            ]
            assert 'Всего в кабинете' in app.tg.out[-1][1]
            await app.callback(99,{'data':button_callback(app,'ac:clear_search')})
            assert len(calls)==3 and 'account_search' not in app.db.preferences(99)
        finally:
            app.db.close()

    asyncio.run(run())


def test_owner_can_choose_folder_for_new_orders_without_widening_account_access():
    async def run():
        app=new_app()
        folders=[]

        async def fetch(method,path,**kwargs):
            assert (method,path)==('GET','/v1/account-folders')
            folders.append(path)
            return {'items':[{'id':'1234abcd','name':'Моя папка','active':1,'count':1}],
                    'unassigned':2,'available':True}

        async def scoped(folder):
            if folder=='1234abcd':
                return {'owner-free':{**account('owner-free'),'folderId':'1234abcd'}}
            if folder=='none':
                return {'no-folder-1':account('no-folder-1')}
            raise AssertionError(folder)

        async def page(offset,limit=200,**kwargs):
            assert kwargs=={}
            return {'accounts':[{**account('owner-free'),'folderId':'1234abcd'},account('no-folder-1')],'total':2}

        app.api.call=fetch
        app.api.accounts_in_folder=scoped
        app.api.account_page=page
        try:
            await app.callback(7,{'data':'ac:order_folder:1234abcd'})
            await app.callback(7,{'data':'ac:order_folder:none'})
            await app.callback(7,{'data':'ac:order_folder:all'})
            assert not folders and not app.db.preferences(7)

            await app.callback(99,{'data':'ac:folders:0'})
            assert 'Все аккаунты кабинета' in app.tg.out[-1][1]
            assert 'Моя папка' in app.tg.out[-1][1]
            assert button_callback(app,'ac:order_folder:none')=='ac:order_folder:none'

            await app.callback(99,{'data':button_callback(app,'ac:order_folder:1234abcd')})
            app.db.save_draft(99,'fetch','review',{})
            draft=app.db.draft(99)
            assert await app.review_order_accounts(99,draft)==(['owner-free'],'Папка кабинета · 1234abcd')
            assert app.db.draft(99)['data']['review_account_folder']=='1234abcd'

            # Assigning the account to a traffer does not lock out the owner.
            app.db.assign(7,'owner-free')
            assert await app.review_order_accounts(99,app.db.draft(99))==(['owner-free'],'Папка кабинета · 1234abcd')
            assert app.db.account_ids(99)==[]

            # Switching to unfoldered accounts and back to all workspace accounts works cleanly.
            await app.callback(99,{'data':button_callback(app,'ac:order_folder:none')})
            assert await app.review_order_accounts(99,app.db.draft(99))==(['no-folder-1'],'Аккаунты без папки')
            assert app.db.draft(99)['data']['review_account_folder']=='none'

            await app.callback(99,{'data':button_callback(app,'ac:order_folder:all')})
            assert not app.db.preferences(99).get('order_account_folder')
            assert await app.review_order_accounts(99,app.db.draft(99))==(['no-folder-1','owner-free'],'Все аккаунты кабинета')
            assert app.db.draft(99)['data']['review_account_folder']==''
        finally:
            app.db.close()

    asyncio.run(run())


def test_owner_manages_folders_and_moves_account_with_confirmations():
    async def run():
        app=new_app()
        fid='1234abcd'
        aid='owner-free'
        folders={}
        source=account(aid)
        writes=[]

        async def fetch(method,path,**kwargs):
            if method=='GET':
                if path==f'/v1/accounts/{aid}':return dict(source)
                assert path=='/v1/account-folders'
                return {'items':list(folders.values()),'unassigned':1,'available':True}
            writes.append((method,path,kwargs.get('payload')))
            assert kwargs['retries']==0
            if path.endswith('/accounts'):
                source['folderId']=fid
                folders[fid].update(count=1,active=1)
                return {'moved':1}
            if method=='DELETE':
                del folders[fid]
                source.pop('folderId')
                return {'released':1}
            folders[fid]={'id':fid,'name':kwargs['payload']['name'],'active':0,'count':0}
            return folders[fid]

        async def scoped(folder):
            return {aid:dict(source)} if source.get('folderId')==folder else {}

        async def press(prefix,uid=99):
            await app.callback(uid,{'data':button_callback(app,prefix)})

        app.api.call=fetch
        app.api.accounts_in_folder=scoped
        try:
            await app.callback(7,{'data':'ac:folder_new'})
            assert not writes and app.db.draft(7) is None
            await app.callback(99,{'data':'ac:folders:0'})
            await press('ac:folder_new')
            await app.input_draft(99,'Папка')
            await press('ac:folder:')
            await press('ac:folder_rename:')
            await app.input_draft(99,'Новое имя')
            await app.account_info(99,aid,view=dict(source))
            await press('ac:move:')
            await press('ac:move_to:')
            move=button_callback(app,'ac:folder_apply:')
            await app.callback(7,{'data':move})
            assert len(writes)==2
            await app.callback(99,{'data':move})
            assert source['folderId']==fid
            await press('ac:folder:')
            await press('ac:folder_delete:')
            delete=button_callback(app,'ac:folder_apply:')
            await app.callback(99,{'data':'ac:folder_cancel'})
            await app.callback(99,{'data':delete})
            assert fid in folders
            await press('ac:folder_delete:')
            app.db.bind_member_import_folder(7,fid)
            await press('ac:folder_apply:')
            assert len(writes)==3 and fid in folders
            app.db.bind_member_import_folder(7,'f1f1f1f1')
            await app.callback(99,{'data':f'ac:folder:{fid}'})
            await press('ac:folder_delete:')
            await press('ac:folder_apply:')
            assert writes==[
                ('POST','/v1/account-folders',{'name':'Папка'}),
                ('PUT',f'/v1/account-folders/{fid}',{'name':'Новое имя'}),
                ('POST',f'/v1/account-folders/{fid}/accounts',{'account_ids':[aid]}),
                ('DELETE',f'/v1/account-folders/{fid}',None),
            ]
            assert 'folderId' not in source
        finally:
            app.db.close()
    asyncio.run(run())


@pytest.mark.parametrize('workspace_rows,expected', [
    ([{**account('active'),'folderId':'1234abcd'},{**account('expired',status='expired'),'folderId':'1234abcd'}],['active','expired']),
    ([{**account('active'),'folderId':'1234abcd'},{**account('acc8'),'folderId':'4321dcba'}],['acc8','active']),
    ([{**account('active'),'folderId':'1234abcd'},{**account('other'),'folderId':'4321dcba'}],['active','other']),
    ([account('without-folder'),{**account('second'),'folderId':''}],['second','without-folder']),
    ([{**account('expired',status='expired'),'folderId':'1234abcd'},account('dead',status='error')],None),
])
def test_owner_default_pool_includes_all_folders_unfoldered_and_traffer_accounts(workspace_rows,expected):
    async def run():
        app=new_app()
        app.db.assign(8,'acc8')

        async def page(offset,limit=200,**kwargs):
            assert kwargs=={}
            return {'accounts':workspace_rows,'total':len(workspace_rows)}

        app.api.account_page=page
        try:
            app.save_wizard_step(99,'fetch','review',{'review_account_ids':['formerly-confirmed'],'review_account_folder':'1234abcd'})
            result=await app.review_order_accounts(99,app.db.draft(99))
            if expected is None:
                assert result is None
                data=app.db.draft(99)['data']
                assert 'review_account_ids' not in data and 'review_account_folder' not in data
                assert button_callback(app,'ac:folders:0')=='ac:folders:0'
            else:
                assert result==(expected,'Все аккаунты кабинета')
                assert app.db.draft(99)['data']['review_account_ids']==expected
                assert app.db.draft(99)['data']['review_account_folder']==''
        finally:
            app.db.close()
    asyncio.run(run())


def test_member_account_card_and_csv_hide_foreign_accounts_and_sensitive_fields():
    async def run():
        app = new_app()
        aid = 'member-internal-id'
        app.db.assign(7,aid)
        app.db.grant(8,30)
        mine = account(aid)
        foreign = account('acc8','foreign_public')

        async def page(offset,limit=200,**kwargs):
            return {'accounts':[mine,foreign],'total':2}

        async def call(method,path,**kwargs):
            assert (method,path)==('GET','/v1/accounts/'+aid)
            app.api.calls.append(path)
            return mine

        app.api.account_page = page
        app.api.call = call
        try:
            await app.accounts(7)
            assert button_callback(app,'check_pool') == 'check_pool'
            await app.callback(7,{'data':button_callback(app,'ac:list')})
            card = button_callback(app,'ac:member:')
            assert aid not in json.dumps(app.tg.out[-1][2])
            await app.callback(8,{'data':card})
            assert not app.api.calls
            await app.callback(7,{'data':card})
            assert len(app.api.calls)==1
            await app.callback(7,{'data':'ac:export:8'})
            assert not app.tg.documents
            await app.callback(7,{'data':'ac:export'})
            assert len(app.tg.documents)==1
            report = app.tg.documents[-1][1].decode('utf-8-sig')
            all_member_data = report + ''.join(text for uid,text,_ in app.tg.out if uid==7)
            assert '@public_user' in all_member_data and 'active' in report
            for secret in (aid,'private-','proxy.test','foreign_public','account_id'):
                assert secret not in all_member_data

            async def revoked_result(method,path,**kwargs):
                app.db.unassign(7,aid)
                return await call(method,path,**kwargs)

            app.api.call = revoked_result
            await app.callback(7,{'data':card})
            assert 'Аккаунт недоступен' in app.tg.out[-1][1]
            await app.callback(7,{'data':card})
            assert len(app.api.calls)==2
        finally:
            app.db.close()

    asyncio.run(run())


def test_owner_workspace_csv_reads_every_provider_page_and_whitelists_fields():
    async def run():
        app = new_app()
        inventory = [account(f'acc{i}') for i in range(205)]
        offsets = []

        async def page(offset,limit=200,**kwargs):
            offsets.append(offset)
            return {'accounts':inventory[offset:offset+limit],'total':len(inventory)}

        app.api.account_page = page
        try:
            await app.callback(99,{'data':'ac:export'})
            assert offsets == [0,200]
            owner,raw,name = app.tg.documents[-1]
            assert owner==99 and name=='proxima_accounts.csv'
            content = raw.decode('utf-8-sig')
            rows = list(csv.DictReader(io.StringIO(content)))
            assert len(rows)==205 and rows[-1]['account_id']=='acc204'
            assert rows[7]['assigned_telegram_id']=='7'
            assert rows[7]['username']=="'@public_user" and rows[7]['proxy_bound']=='yes'
            assert 'private-' not in content and 'proxy.test' not in content
        finally:
            app.db.close()

    asyncio.run(run())


def test_account_export_parts_keep_headers_and_retry_only_the_rejected_part(monkeypatch):
    async def run():
        app = new_app()
        inventory = [account(f'acc{i}') for i in range(10)]
        attempts = []
        delays = []

        async def page(offset,limit=200,**kwargs):
            return {'accounts':inventory,'total':len(inventory)}

        async def attachment(uid,data,filename,caption=''):
            attempts.append(filename)
            if len(attempts)==1:
                raise TelegramError(429,retry_after=1)
            app.tg.documents.append((uid,data,filename))

        async def sleep(delay):
            delays.append(delay)

        app.api.account_page = page
        app.tg.attachment = attachment
        monkeypatch.setattr('proxima_bot.account_console.EXPORT_PART_BYTES',420)
        monkeypatch.setattr('proxima_bot.export_parts.sleep',sleep)
        try:
            await app.callback(99,{'data':'ac:export'})
            rows = []
            assert len(app.tg.documents)>1 and delays==[1]
            for index,(uid,data,filename) in enumerate(app.tg.documents,1):
                assert uid==99 and filename==f'proxima_accounts_part{index:03d}.csv'
                assert len(data)<=420 and data.startswith(b'\xef\xbb\xbfaccount_id,')
                assert b'private-' not in data
                rows.extend(csv.DictReader(io.StringIO(data.decode('utf-8-sig'))))
            assert [row['account_id'] for row in rows]==[item['accountId'] for item in inventory]
            assert attempts == [app.tg.documents[0][2], *[doc[2] for doc in app.tg.documents]]
        finally:
            app.db.close()

    asyncio.run(run())


def test_individual_checks_and_refresh_hold_the_account_and_display_returned_status():
    async def run():
        app = new_app()
        calls = []

        async def call(method,path,**kwargs):
            assert app.db.account_in_use('acc7')
            calls.append((method,path,kwargs))
            return account('acc7',status='expired')

        app.api.call = call
        try:
            await app.callback(7,{'data':'ac:check:acc7'})
            await app.callback(99,{'data':'ac:check:acc7'})
            assert not app.db.account_in_use('acc7')
            assert 'Сессия истекла' in app.tg.out[-1][1]
            await app.callback(99,{'data':button_callback(app,'ac:profile:')})
            assert calls == [
                ('POST','/v1/accounts/acc7/check',{'retries':0}),
                ('POST','/v1/accounts/acc7/profile/refresh',{'retries':0}),
            ]
            with app.db.account_action('acc7'):
                await app.callback(99,{'data':'ac:check:acc7'})
                assert len(calls)==2
        finally:
            app.db.close()

    asyncio.run(run())


def test_owner_comment_diagnostics_page_and_confirm_like_once():
    async def run():
        app = new_app()
        video = '7420000000000000000'
        comment = '7420000000000000001'
        calls = []
        base = f'/v1/accounts/acc7/videos/{video}/comments'

        async def call(method,path,**kwargs):
            assert app.db.account_in_use('acc7')
            calls.append((method,path,kwargs))
            if method=='PUT':
                return {'videoId':video,'commentId':comment,'requestedLiked':True,'accepted':True,'confirmed':False}
            return {'items':[{'id':comment,'videoId':video,'text':'<b>Public comment</b>',
                              'author':{'username':'author'},'replyCount':1,'liked':False}],
                    'nextCursor':17,'hasMore':'cursor' not in kwargs['params']}

        app.api.call = call
        try:
            await app.callback(7,{'data':f'ac:comments:acc7:{video}:0'})
            assert not calls
            await app.callback(99,{'data':'ac:video:acc7'})
            await app.input_draft(99,video)
            assert '&lt;b&gt;Public comment&lt;/b&gt;' in app.tg.out[-1][1]
            await app.callback(99,{'data':button_callback(app,'ac:comments:')})
            assert calls[-1]==('GET',base,{'params':{'limit':6,'cursor':17}})
            await app.callback(99,{'data':button_callback(app,'ac:replies:')})
            assert calls[-1]==('GET',f'{base}/{comment}/replies',{'params':{'limit':6}})
            await app.callback(99,{'data':button_callback(app,'ac:like:')})
            assert calls[-1][0]=='GET'
            canceled = button_callback(app,'ac:apply_like:')
            await app.callback(99,{'data':button_callback(app,'ac:cancel_like:')})
            await app.callback(99,{'data':canceled})
            assert all(call[0]!='PUT' for call in calls)
            await app.callback(99,{'data':button_callback(app,'ac:like:')})
            confirm = button_callback(app,'ac:apply_like:')
            await app.callback(7,{'data':confirm})
            await app.callback(99,{'data':confirm})
            await app.callback(99,{'data':confirm})
            assert [call for call in calls if call[0]=='PUT'] == [
                ('PUT',f'{base}/{comment}/like',{'payload':{'liked':True},'retries':0}),
            ]
            assert 'Запрос принят' in app.tg.out[-1][1]
        finally:
            app.db.close()

    asyncio.run(run())


def test_owner_expired_cleanup_flow_unassigns_removed_accounts_and_preserves_order_draft():
    async def run():
        app = new_app()
        aid_active = 'acc_active'
        aid_web = 'acc_web'
        aid_dead_free = 'acc_dead_free'
        aid_dead_member = 'acc_dead_member'
        store_rows = {
            aid_active: {**account(aid_active, status='active'), 'publicationHealth': {'attempts24h': 0, 'errors24h': 0, 'consecutiveErrors': 0, 'moderation24h': 0, 'pending24h': 0}, 'lastError': ''},
            aid_web: {**account(aid_web, status='web_only'), 'lastError': ''},
            aid_dead_free: account(aid_dead_free, status='expired'),
            aid_dead_member: account(aid_dead_member, status='expired'),
        }
        calls = []

        async def call(method, path, **kwargs):
            calls.append((method, path, kwargs.get('params')))
            if (method, path) == ('GET', '/v1/accounts'):
                return {
                    'accounts': list(store_rows.values())[:1],
                    'total': len(store_rows),
                    'counts': {'total': 4, 'active': 2, 'webOnly': 1, 'expired': 2, 'error': 0, 'unknown': 0, 'publishErrors24h': 25},
                }
            if (method, path) == ('GET', '/v1/tasks'):
                return {'items': []}
            if (method, path) == ('GET', '/v1/accounts/check'):
                return {'state': 'idle'}
            if (method, path) == ('GET', '/v1/posts/queue'):
                return {'active': 0}
            if (method, path) == ('DELETE', '/v1/accounts/expired'):
                store_rows.pop(aid_dead_free, None)
                store_rows.pop(aid_dead_member, None)
                return {'deleted': 2}
            raise AssertionError((method, path))

        async def page(offset, limit=200, **kwargs):
            return {
                'accounts': list(store_rows.values())[:limit],
                'total': len(store_rows),
                'counts': {'total': 4, 'active': 2, 'webOnly': 1, 'expired': 2, 'error': 0, 'unknown': 0, 'publishErrors24h': 25},
            }

        async def scoped(folder):
            assert folder == 'all'
            return dict(store_rows)

        async def active_tasks():
            return []

        app.db.assign(7, aid_dead_member)
        app.api.call = call
        app.api.account_page = page
        app.api.accounts_in_folder = scoped
        app.api.active_tasks = active_tasks
        try:
            await app.accounts(99)
            inventory_text = app.tg.out[-1][1]
            assert 'Ошибки публикаций · 24ч' in inventory_text and '25' in inventory_text
            assert 'ac:expired:all:ask' in str(app.tg.out[-1][2])

            # Non-owners cannot open or execute expired account cleanup.
            before = len(app.tg.out)
            await app.callback(7, {'data': 'ac:expired:all:ask'})
            assert len(app.tg.out) == before

            # Start from an owner order review draft so we verify _return_draft preservation.
            app.save_wizard_step(99, 'fetch', 'review', {'name': 'Сбор', 'videos': ['https://www.tiktok.com/@a/video/7420000000000000000'], 'fetch_count': 10})
            await app.callback(99, {'data': 'ac:expired:all:ask:wiz'})
            prompt_text = app.tg.out[-1][1]
            assert 'Истёкших к удалению' in prompt_text and 'Закреплены за траферами' in prompt_text
            apply_cb = button_callback(app, 'ac:expired_apply:')
            await app.callback(99, {'data': apply_cb})
            assert ('DELETE', '/v1/accounts/expired', None) in calls
            assert app.db.account_assignee(aid_dead_member) is None
            assert 'Удалено истёкших' in app.tg.out[-1][1]
            assert app.db.draft(99)['mode'] == 'fetch' and app.db.draft(99)['step'] == 'review'
            assert 'wiz_continue' in str(app.tg.out[-1][2])
        finally:
            app.db.close()

    asyncio.run(run())


def test_owner_order_preview_warns_about_burned_pool():
    async def run():
        app = new_app()
        accounts_list = [
            {**account('a1', status='active'), 'lastError': '', 'publicationHealth': {'blockReason': 'restricted', 'attempts24h': 1, 'errors24h': 1, 'consecutiveErrors': 1, 'moderation24h': 0, 'pending24h': 0}},
            {**account('w1', status='web_only'), 'lastError': ''},
            {**account('w2', status='web_only'), 'lastError': ''},
            account('e1', status='expired'),
            account('e2', status='expired'),
        ]

        async def page(offset, limit=200, **kwargs):
            return {'accounts': accounts_list, 'total': len(accounts_list)}

        app.api.account_page = page
        try:
            app.save_wizard_step(99, 'fetch', 'review', {
                'name': 'Тест пула',
                'videos': ['https://www.tiktok.com/@a/video/7420000000000000000'],
                'fetch_count': 10,
            })
            await app.preview(99)
            body = app.tg.out[-1][1]
            kb = str(app.tg.out[-1][2])
            assert 'Риск отклонения запуска' in body
            assert 'Только веб' in body and 'Истекли' in body and 'Ограничения и паузы' in body
            assert 'ordercheck:view:review' in kb and 'wiz_continue' in kb
            assert 'ac:expired:' not in kb
        finally:
            app.db.close()

    asyncio.run(run())


def test_owner_expired_cleanup_guards_and_copy_preview_cancel():
    async def run():
        app = new_app()
        aid_active = 'acc_active'
        aid_dead_member = 'acc_dead_member'
        store_rows = {
            aid_active: {**account(aid_active, status='active'), 'lastError': ''},
            aid_dead_member: account(aid_dead_member, status='expired'),
        }
        calls = []
        app.db.assign(7, aid_dead_member)
        # Stale local pending marker should reconcile with idle remote /v1/accounts/check.
        app.db.set_account_check_pending(True)

        async def call(method, path, **kwargs):
            calls.append((method, path, kwargs.get('params')))
            if (method, path) == ('GET', '/v1/accounts/check'):
                return {'state': 'idle'}
            if (method, path) == ('GET', '/v1/posts/queue'):
                return {'active': 0}
            if (method, path) == ('DELETE', '/v1/accounts/expired'):
                store_rows.pop(aid_dead_member, None)
                return {'deleted': 1}
            raise AssertionError((method, path))

        async def page(offset, limit=200, **kwargs):
            return {'accounts': list(store_rows.values())[:limit], 'total': len(store_rows)}

        async def scoped(folder):
            return dict(store_rows)

        async def active_tasks():
            return []

        app.api.call = call
        app.api.account_page = page
        app.api.accounts_in_folder = scoped
        app.api.active_tasks = active_tasks
        try:
            # 1) Queued member order referencing expired account blocks cleanup BEFORE DELETE.
            app.db.grant(7, 7)
            tid_member = app.db.queue_task(7, 'Сбор трафера', 'fetch', {'awemeIds': ['7420000000000000000'], 'assets': {'accountIds': [aid_dead_member]}})
            await app.callback(99, {'data': 'ac:expired:all:ask:readiness'})
            assert not app.db.account_check_pending()
            assert 'в очереди' in app.tg.out[-1][1]
            assert all(c[0] != 'DELETE' for c in calls)
            app.db.cancel_queued(tid_member, 7)

            # 2) Cancel from task_copy (copy_preview) restores copy_preview screen cleanly.
            app.db.save_draft(99, 'task_copy', 'review', {
                'name': 'Копия сбора',
                'job': {'kind': 'fetch', 'awemeIds': ['7420000000000000000'], 'assets': {'accountIds': [aid_active, aid_dead_member]}},
            })
            await app.callback(99, {'data': 'ac:expired:all:ask:wiz'})
            cancel_cb = button_callback(app, 'ac:expired_cancel:')
            await app.callback(99, {'data': cancel_cb})
            assert 'Проверка копии заказа' in app.tg.out[-1][1]
            app.db.clear_draft(99)

            # 3) Post-DELETE refresh failure still completes cleanup, preserves readiness back button, and logs action.
            await app.callback(99, {'data': 'ac:expired:all:ask:readiness'})
            apply_cb = button_callback(app, 'ac:expired_apply:')
            scoped_calls = 0

            async def scoped_fail_second(folder):
                nonlocal scoped_calls
                scoped_calls += 1
                if scoped_calls >= 2:
                    raise ApiError('rate_limited', status=429, retry_after=10)
                return dict(store_rows)

            app.api.accounts_in_folder = scoped_fail_second
            await app.callback(99, {'data': apply_cb})
            assert ('DELETE', '/v1/accounts/expired', None) in calls
            assert 'Удалено истёкших' in app.tg.out[-1][1]
            assert 'не удалось перепроверить' in app.tg.out[-1][1].lower()
            assert 'adm:readiness' in str(app.tg.out[-1][2])
        finally:
            app.db.close()

    asyncio.run(run())
