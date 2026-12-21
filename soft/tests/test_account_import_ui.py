import asyncio
from dataclasses import asdict
import json
from types import SimpleNamespace

import pytest

from import_inventory_fake import with_inventory

from proxima_bot.advanced_db import ExtendedStore
from proxima_bot.api import ApiError
from proxima_bot.config import Config
from proxima_bot.db import now
from proxima_bot.extended import ProximaApp
from proxima_bot.imports import ImportSummary

from test_extended import FakeAPI, FakeTG, button_callback, new_app


def account_rows(*values):
    return '\n'.join(json.dumps([{'name':'sid_guard','value':value}]) for value in values).encode()


def document(file_id,size=100,uid=99):
    return {'message': {'chat': {'type':'private','id':uid}, 'from': {'id':uid},
                        'document': {'file_name':'accounts.txt','file_id':file_id,'file_size':size}}}


class TelegramWithEdits(FakeTG):
    async def rich(self,uid,rich,plain,markup=None):
        await super().rich(uid,rich,plain,markup)
        return {'message_id':len(self.out),'rich_message':True}

    async def edit_rich(self,uid,message_id,rich,markup):
        self.out.append((uid,rich,markup))


def test_busy_member_keeps_three_hundred_import_records_and_can_retry():
    async def run():
        app=new_app()
        app.tg=TelegramWithEdits()
        async def fetch(_file_id,_limit):
            return account_rows(*(f'fixture-{i}' for i in range(300))),'list.txt'
        app.tg.fetch_upload=fetch
        app.db.bind_member_import_folder(7,'abcd1234')
        task_id=app.db.queue_task(7,'Текущий заказ','fetch',{'assets':{'accountIds':['acc7']}})
        app.db.transition(task_id,'running',upstream_id='remote-job')
        try:
            await app.callback(7,{'data':'acctimp:self'})
            await app.handle(document('many',uid=7))
            apply=button_callback(app,'acctimp:apply:')
            preview=app.account_imports.previews[7]
            await app.callback(7,{'data':apply})
            assert 'Импорт пока недоступен' in app.tg.out[-1][1]
            assert app.account_imports.previews[7] is preview and len(preview.accounts)==300
            assert button_callback(app,'acctimp:apply:')==apply
            assert app.db.account_import(7,target_id=7) is None
            await app.callback(7,{'data':button_callback(app,'acctimp:discard:')})
            assert 7 not in app.account_imports.previews
        finally:
            await app.account_imports.close()
            app.db.close()
    asyncio.run(run())


def test_interrupted_import_reports_only_unsent_row_numbers():
    async def run():
        app=new_app()
        import_id='a'*12
        try:
            app.db.create_account_import(import_id,7,7,{**asdict(ImportSummary(4)),
                                         'created_at':now(),'journal_version':1})
            app.db.conn.executemany('INSERT INTO account_import_details VALUES (?,?,?,?)',[
                (import_id,1,'assigned','{"created":true}'),(import_id,3,'writing','{}')])
            app.db.conn.execute("UPDATE account_imports SET state='interrupted'")
            job=app.account_imports.get_job(7,import_id=import_id)
            assert job['summary']['created']==job['summary']['uncertain']==1
            await app.accounts(7)
            assert 'Добавлено 1' in app.tg.out[-1][1]
            await app.callback(7,{'data':'acctimp:remaining:'+import_id})
            assert app.tg.documents[-1][1]==b'2\n4\n'
            await app.callback(7,{'data':'acctimp:details:'+import_id})
            assert '3. Запрос мог быть отправлен' in app.tg.documents[-1][1].decode('utf-8-sig')
        finally:
            app.db.close()
    asyncio.run(run())


def test_rejected_import_has_consistent_title_and_counts_on_all_screens():
    async def run():
        app=new_app()

        async def provider(method,path,**kwargs):
            if path=='/v1/accounts/import/check':
                return {'exists':False,'accountId':None,'uid':'123','hidden':False}
            raise ApiError('invalid_cookies',400)

        app.api.call=with_inventory(provider)
        try:
            await app.account_imports.launch(99,99,[{'cookies':[{'name':'sid_guard','value':'fixture'}]}])
            await app.account_imports.task
            assert 'Аккаунты не добавлены' in app.tg.out[-1][1] and 'Отклонено · 1' in app.tg.out[-1][1]
            await app.account_imports.show_history(99,99,0)
            assert 'Аккаунты не добавлены' in app.tg.out[-1][1]
            await app.account_imports.show(99,target_id=99)
            assert 'Аккаунты не добавлены' in app.tg.out[-1][1]
        finally:
            app.db.close()
    asyncio.run(run())


def test_write_is_journaled_before_provider_reply_and_survives_cancellation():
    async def run():
        app=new_app()
        started=asyncio.Event()

        async def provider(method,path,**kwargs):
            if path=='/v1/accounts/import/check':
                return {'exists':False,'accountId':None,'uid':'123','hidden':False}
            assert (method,path)==('POST','/v1/accounts/import')
            assert app.db.conn.execute('SELECT outcome FROM account_import_details WHERE number=1').fetchone()[0]=='writing'
            started.set()
            await asyncio.Event().wait()

        app.api.call=with_inventory(provider)
        try:
            await app.account_imports.launch(99,99,[{'cookies':[{'name':'sid_guard','value':'test-secret'}]}])
            await asyncio.wait_for(started.wait(),1)
            await app.account_imports.close()
            job=app.account_imports.get_job(99,target_id=99)
            assert job['state']=='interrupted' and job['summary']['uncertain']==1
            assert 'test-secret' not in json.dumps(job)
        finally:
            await app.account_imports.close()
            app.db.close()
    asyncio.run(run())


@pytest.mark.parametrize('target',[7,99])
def test_owner_imports_uploaded_files_to_selected_recipient(target):
    async def run():
        app=new_app()
        app.tg=TelegramWithEdits()
        files={'doc-1':account_rows('private-one','private-two'), 'doc-2':account_rows('private-three')}
        downloads=[]
        imports=[]
        notices=[]
        app.notification_workspace='main'
        app.notification_outbox=SimpleNamespace(enqueue=lambda *args,**kwargs:notices.append((args,kwargs)))

        async def fetch(file_id,limit):
            downloads.append(file_id)
            return files[file_id],'remote-file.txt'

        async def provider(method,path,**kwargs):
            if path=='/v1/accounts/import/check':
                return {'exists':False,'accountId':None,'uid':'123','hidden':False}
            assert (method,path)==('POST','/v1/accounts/import')
            imports.append(kwargs['payload']['cookies'][0]['value'])
            return {'account':{'accountId':f'new-account-{len(imports)}'},'created':True,'ready':True}

        app.tg.fetch_upload=fetch
        app.api.call=with_inventory(provider)
        await app.callback(7,{'data':f'acctimp:start:{target}'})
        assert app.db.draft(7) is None
        if target==99:
            await app.admin_dashboard(99)
            await app.callback(99,{'data':button_callback(app,'adm:section:accounts')})
        else:await app.admin_user(99,target)
        await app.callback(99,{'data':button_callback(app,f'acctimp:start:{target}')})
        await app.handle(document('doc-1'))
        stale=button_callback(app,'acctimp:apply:')
        await app.handle(document('doc-2'))
        latest=button_callback(app,'acctimp:apply:')
        await app.handle(document('doc-2'))
        assert button_callback(app,'acctimp:apply:')==latest
        assert 'Этот файл уже добавлен' in app.tg.out[-1][1]
        assert imports==[] and downloads==['doc-1','doc-2','doc-2']
        assert 'private-one' not in json.dumps(app.db.draft(99))
        await app.callback(7,{'data':latest})
        await app.callback(99,{'data':stale})
        assert imports==[]
        await app.callback(99,{'data':latest})
        await asyncio.wait_for(app.account_imports.task,timeout=2)
        job=app.db.account_import(99,target_id=target)
        assert job['state']=='finished'
        assert job['summary']['total']==job['summary']['assigned']==3
        assert imports==['private-one','private-two','private-three']
        assert len(notices)==1 and notices[0][0][1]==99
        assert 'ws:account-import:main:'+job['import_id'] in str(notices[0][1]['markup'])
        assert all(f'new-account-{index}' in app.db.account_ids(target) for index in range(1,4))
        other=7 if target==99 else 99
        assert any(aid.startswith('new-account-') for aid in app.db.account_ids(other)) if target==7 else not any(aid.startswith('new-account-') for aid in app.db.account_ids(other))
        assert all('private-one' not in text for _,text,_ in app.tg.out)
        assert 'Импорт завершён' in app.tg.out[-1][1]
        result='acctimp:result:'+job['import_id']
        assert result not in str(app.tg.out[-1][2])
        await app.callback(7,{'data':result})
        assert app.tg.documents==[]
        await app.callback(99,{'data':result})
        assert 'new-account-3 · готов'.encode() in app.tg.documents[-1][1]
        assert b'private-one' not in app.tg.documents[-1][1]
        await app.callback(99,{'data':latest})
        assert len(imports)==3
        await app.account_imports.close()
        app.db.close()

    asyncio.run(run())


def test_stop_finishes_in_flight_batch_and_leaves_the_rest_unprocessed():
    async def run():
        app=new_app()
        started=asyncio.Event()
        release=asyncio.Event()
        calls=[]

        async def fetch(file_id,limit):
            return account_rows(*(f'account{i}' for i in range(9))),'remote-file.txt'

        async def provider(method,path,**kwargs):
            calls.append(path)
            if path=='/v1/accounts/import/check':
                return {'exists':False,'accountId':None,'uid':'123','hidden':False}
            started.set()
            await release.wait()
            aid=kwargs['payload']['cookies'][0]['value']
            return {'account':{'accountId':aid},'created':True,'ready':True}

        app.tg.fetch_upload=fetch
        app.api.call=with_inventory(provider)
        await app.callback(99,{'data':'acctimp:start:7'})
        await app.handle(document('source'))
        await app.callback(99,{'data':button_callback(app,'acctimp:apply:')})
        await asyncio.wait_for(started.wait(),timeout=2)
        await app.callback(99,{'data':button_callback(app,'acctimp:stop:')})
        assert 'уже отправленных запросов' in app.tg.out[-1][1]
        release.set()
        await asyncio.wait_for(app.account_imports.task,timeout=2)
        job=app.db.account_import(99,target_id=7)
        assert job['summary']['assigned']==8 and job['summary']['attempted']==8
        assert job['summary']['stopped']=='остановлено владельцем'
        assert calls==['/v1/accounts/import/check']*8+['/v1/accounts/import']*8
        app.db.close()

    asyncio.run(run())


def test_only_summary_survives_restart(tmp_path):
    async def run():
        path=str(tmp_path/'bot.sqlite3')
        db=ExtendedStore(path)
        db.create_account_import('a'*12,99,7,asdict(ImportSummary(3,attempted=1,assigned=1)))
        db.assign(7,'confirmed')
        db.close()

        db=ExtendedStore(path)
        app=ProximaApp(Config('test','test',99),db,FakeTG(),FakeAPI())
        await app.callback(99,{'data':'acctimp:last:7'})
        assert 'Импорт прерван' in app.tg.out[-1][1]
        assert db.account_import(99,target_id=7)['summary']['assigned']==1
        assert db.account_ids(7)==['confirmed']
        assert not app.account_imports.previews
        assert app.api.calls==[]
        db.close()

    asyncio.run(run())


def test_import_allows_selecting_folder_and_preserves_choice_across_files():
    async def run():
        app=new_app()
        uploads={'f1':account_rows('one'),'f2':account_rows('two')}
        posted=[]

        async def fetch(file_id,limit):
            return uploads[file_id],file_id+'.txt'

        async def provider(method,path,**kwargs):
            if path=='/v1/account-folders':
                earlier=[{'id':f'{i:08x}','name':f'Папка {i}','count':0,'active':0} for i in range(1,21)]
                return {'available':True,'unassigned':0,'items':earlier+[{'id':'1234abcd','name':'Трафер 7','count':0,'active':0}]}
            if path=='/v1/accounts/import/check':
                return {'exists':False,'accountId':None,'uid':'123','hidden':False}
            if path=='/v1/accounts/import':
                posted.append(kwargs['payload'])
                return {'account':{'accountId':'imp-'+str(len(posted))},'created':True,'ready':True}
            raise AssertionError(path)

        app.tg.fetch_upload=fetch
        app.api.call=with_inventory(provider)
        try:
            await app.callback(99,{'data':'acctimp:start:7'})
            await app.handle(document('f1'))
            await app.callback(99,{'data':button_callback(app,'acctimp:folders:')})
            assert 'Трафер 7' not in str(app.tg.out[-1][2])
            token=app.db.draft(99)['data']['token']
            await app.callback(99,{'data':f'acctimp:folder:{token}:1234abcd'})
            assert 'folder_id' not in app.db.draft(99)['data']
            await app.callback(99,{'data':button_callback(app,f'acctimp:folders:{token}:1')})
            assert 'Трафер 7' in str(app.tg.out[-1][2])
            folder_cb=next(b['callback_data'] for r in app.tg.out[-1][2]['inline_keyboard'] for b in r if b['callback_data'].endswith(':1234abcd'))
            await app.callback(99,{'data':folder_cb})
            # Ensure folder selection sticks when another file is added before apply
            await app.handle(document('f2'))
            assert 'Трафер 7' in app.tg.out[-1][1]
            await app.callback(99,{'data':button_callback(app,'acctimp:apply:')})
            await asyncio.wait_for(app.account_imports.task,timeout=2)
            assert [p.get('folderId') for p in posted]==['1234abcd','1234abcd']
        finally:
            await app.account_imports.close()
            app.db.close()

    asyncio.run(run())


def test_member_import_uses_only_reserved_folder_and_cannot_update_other_accounts():
    async def run():
        app=new_app()
        app.tg=TelegramWithEdits()
        app.db.grant(10,30)
        app.db.grant(11,30)
        folder_id='1234abcd'
        contents={}
        posted=[]
        checks={
            'new':{'exists':False,'accountId':None,'uid':'456','hidden':False},
            'other':{'exists':True,'accountId':'acc8','uid':'789','hidden':False},
            'shared':{'exists':True,'accountId':'common','uid':'999','hidden':False},
            'unknown':{'exists':None,'accountId':None,'uid':None,'hidden':False},
            'missing-uid':{'exists':False,'accountId':None,'uid':None,'hidden':False},
            'own':{'exists':True,'accountId':'member-new','uid':'456','hidden':False},
        }

        async def fetch(file_id,limit):
            values=('new','other','shared','unknown','missing-uid') if file_id=='first' else ('own',)
            entries=[{'cookies':[{'name':'sid_guard','value':value}],
                      'folderId':'bad0f01d','proxyId':'another-proxy'} for value in values]
            return json.dumps(entries).encode(),'accounts.txt'

        async def read_folder(fid,*,expected_count=None):
            assert fid==folder_id
            assert expected_count==(len(contents) or None)
            return dict(contents)

        async def provider(method,path,**kwargs):
            if path=='/v1/account-folders':
                assert method=='GET'
                return {'available':True,'items':[{'id':folder_id,'name':'Трафер 10','count':len(contents),'active':0}]}
            payload=kwargs['payload']
            value=payload['cookies'][0]['value']
            if path=='/v1/accounts/import/check':
                assert set(payload)=={'cookies'}
                return checks[value]
            assert (method,path)==('POST','/v1/accounts/import')
            assert set(payload)=={'cookies','folderId'} and payload['folderId']==folder_id
            assert value in ('new','own')
            posted.append(value)
            account={'accountId':'member-new','folderId':folder_id}
            contents['member-new']=account
            return {'account':account,'created':value=='new','ready':True}

        app.tg.fetch_upload=fetch
        app.api.call=with_inventory(provider)
        app.api.accounts_in_folder=read_folder
        try:
            await app.callback(10,{'data':'accounts'})
            await app.callback(10,{'data':button_callback(app,'acctimp:self')})
            assert app.db.draft(10)['step']=='file'
            assert app.db.member_import_folder(10) is None and not posted

            await app.callback(99,{'data':'adm:foldersync:10'})
            await app.callback(99,{'data':button_callback(app,'adm:fsp:10:')})
            bind=button_callback(app,'adm:fsbind:10:')
            await app.callback(10,{'data':bind})
            assert app.db.member_import_folder(10) is None
            await app.callback(99,{'data':bind})
            assert app.db.member_import_folder(10)==folder_id
            await app.callback(99,{'data':f'adm:fsbind:11:{folder_id}'})
            assert 'уже привязана к другому траферу' in app.tg.out[-1][1]
            assert app.db.member_import_folder(11) is None

            await app.callback(10,{'data':'accounts'})
            start=button_callback(app,'acctimp:self')
            await app.callback(10,{'data':start})
            await app.handle(document('first',uid=10))
            assert 'Мой пул аккаунтов' in app.tg.out[-1][1] and 'папка' not in app.tg.out[-1][1].lower()
            assert 'acctimp:folders:' not in str(app.tg.out[-1][2])
            apply=button_callback(app,'acctimp:apply:')
            await app.callback(11,{'data':apply})
            assert posted==[]
            await app.callback(10,{'data':apply})
            await asyncio.wait_for(app.account_imports.task,timeout=2)
            first=app.db.account_import(10,target_id=10)
            assert first['state']=='finished'
            assert first['summary']=={**asdict(ImportSummary(5,attempted=5,assigned=1,conflicts=2,unverified=2,created=1)),
                                      'created_at':first['summary']['created_at'],'journal_version':1}
            assert app.db.account_ids(10)==['member-new']
            assert app.db.account_assignee('acc8')==8 and app.db.account_assignee('common') is None
            assert 'Добавлено новых' in app.tg.out[-1][1]
            assert button_callback(app,'accounts')=='accounts'
            detail=button_callback(app,'acctimp:details:')
            await app.callback(11,{'data':detail})
            assert not app.tg.documents
            await app.callback(10,{'data':detail})
            text=app.tg.documents[-1][1].decode('utf-8-sig')
            assert 'Добавлен в пул' in text and 'Недоступен для твоего пула' in text
            assert all(secret not in text for secret in ('sid_guard','member-new','bad0f01d','another-proxy'))
            result='acctimp:result:'+first['import_id']
            await app.callback(11,{'data':result})
            assert len(app.tg.documents)==1
            await app.callback(10,{'data':result})
            assert app.tg.documents[-1][1]=='member-new · готов\n'.encode()
            await app.callback(99,{'data':'acctimp:last:10'})
            assert button_callback(app,'acctimp:details:')==detail

            await app.callback(10,{'data':start})
            await app.handle(document('next',uid=10))
            await app.callback(10,{'data':button_callback(app,'acctimp:apply:')})
            await asyncio.wait_for(app.account_imports.task,timeout=2)
            assert posted==['new','own']
            assert app.db.account_import(10,target_id=10)['summary']['assigned']==1
            actual=app.db.account_import(10,target_id=10)['summary']
            assert actual['created']==0 and actual['updated']==1
            await app.callback(10,{'data':'acctimp:history:10:0'})
            assert str(app.tg.out[-1][2]).count('acctimp:status:')==2
        finally:
            await app.account_imports.close()
            app.db.close()

    asyncio.run(run())


@pytest.mark.parametrize('first_response',['ok','timeout','folder_no_longer_empty'])
def test_member_can_import_first_file_after_access_without_owner(first_response):
    async def run():
        app=new_app()
        app.db.grant(10,30)
        app.db.grant(11,30)
        app.tg=TelegramWithEdits()
        folders={}
        inventory={}
        created=[]
        imported=[]

        async def fetch(file_id,limit):
            return json.dumps([{'cookies':[{'name':'sid_guard','value':file_id}],
                                'folderId':'f0f0f0f0','proxyId':'foreign-proxy'}]).encode(),'accounts.txt'

        async def read_folder(fid,*,expected_count=None):
            return dict(inventory[fid])

        async def provider(method,path,**kwargs):
            if path=='/v1/account-folders':
                if method=='GET':
                    return {'available':True,'items':[dict(row,count=len(inventory[fid]))
                                                     for fid,row in folders.items()]}
                fid=f'{len(folders)+1:08x}'
                folder={'id':fid,'name':kwargs['payload']['name'],'count':0}
                folders[fid]=folder
                inventory[fid]={}
                created.append(folder)
                if fid=='00000001' and first_response!='ok':
                    if first_response=='folder_no_longer_empty':
                        inventory[fid]['outside']={'accountId':'outside','folderId':fid}
                    raise ApiError('connection_unavailable',request_id='private-folder-request')
                return folder
            payload=kwargs['payload']
            if path=='/v1/accounts/import/check':
                return {'exists':False,'accountId':None,'uid':'456','hidden':False}
            assert (method,path)==('POST','/v1/accounts/import')
            assert set(payload)=={'cookies','folderId'}
            fid=payload['folderId']
            aid='new-'+payload['cookies'][0]['value']
            account={'accountId':aid,'folderId':fid}
            inventory[fid][aid]=account
            imported.append((aid,fid))
            return {'account':account,'created':True,'ready':True}

        app.tg.fetch_upload=fetch
        app.api.call=with_inventory(provider)
        app.api.accounts_in_folder=read_folder

        async def upload(uid,file_id):
            await app.callback(uid,{'data':'acctimp:self'})
            await app.handle(document(file_id,uid=uid))
            await app.callback(uid,{'data':button_callback(app,'acctimp:apply:')})
            await asyncio.wait_for(app.account_imports.task,timeout=2)

        try:
            await app.callback(12,{'data':'acctimp:self'})
            assert app.db.draft(12) is None
            await app.show_home(10)
            assert button_callback(app,'acctimp:self')=='acctimp:self'
            await app.callback(10,{'data':'acctimp:self'})
            await app.handle(document('10',uid=10))
            assert not created and not imported
            await app.callback(10,{'data':button_callback(app,'acctimp:discard:')})
            assert not created and not imported
            await upload(10,'10')
            if first_response!='ok':
                assert app.db.member_import_folder(10) is None and not imported
                await app.callback(10,{'data':'acctimp:last:10'})
                assert 'private-folder-request' not in app.tg.out[-1][1]
                await upload(10,'10')
            assert len(created)==1
            if first_response=='folder_no_longer_empty':
                assert not imported and app.db.member_import_folder(10) is None
            else:
                assert imported==[('new-10','00000001')]
                assert app.db.member_import_folder(10)=='00000001'
                assert app.db.account_ids(10)==['new-10']
                assert not app.db.member_folder_name_pending(created[0]['name'])
            await upload(11,'11')
            assert created[0]['name']!=created[1]['name']
            assert app.db.member_import_folder(11)=='00000002'
            assert app.db.account_ids(11)==['new-11']
        finally:
            await app.account_imports.close()
            app.db.close()
    asyncio.run(run())


@pytest.mark.parametrize('folder_members, revoke_access', [({'acc7'},False),({'acc7','common'},False),({'acc7'},True)])
def test_member_import_reuses_exact_existing_folder_and_checks_access_before_write(folder_members,revoke_access):
    async def run():
        app=new_app()
        folder_id='1234abcd'
        calls=[]

        async def fetch(file_id,limit):
            return account_rows('synthetic'),'accounts.txt'

        async def accounts_for(ids):
            assert ids==['acc7']
            return {'acc7':{'folderId':folder_id}}

        async def read_folder(fid,*,expected_count):
            assert fid==folder_id and expected_count==1
            return {aid:{'folderId':fid} for aid in folder_members}

        async def provider(method,path,**kwargs):
            calls.append(path)
            if path=='/v1/accounts/import/check':
                if revoke_access:app.db.modify_access(7,99,'revoke',0)
                return {'exists':False,'accountId':None,'uid':'456','hidden':False}
            if method=='GET':
                assert path=='/v1/accounts/member-new'
                return {'accountId':'member-new','folderId':folder_id}
            assert kwargs['payload']['folderId']==folder_id
            return {'account':{'accountId':'member-new'},'created':True,'ready':True}

        app.tg.fetch_upload=fetch
        app.api.call=with_inventory(provider)
        app.api.accounts_for=accounts_for
        app.api.accounts_in_folder=read_folder
        try:
            await app.callback(7,{'data':'acctimp:self'})
            if 'common' in folder_members:
                assert calls==[] and app.db.member_import_folder(7) is None
                assert 'Состав пула изменился' in app.tg.out[-1][1]
                assert app.db.draft(7) is None
                return
            await app.handle(document('existing',uid=7))
            await app.callback(7,{'data':button_callback(app,'acctimp:apply:')})
            await asyncio.wait_for(app.account_imports.task,timeout=2)
            job=app.db.account_import(7,target_id=7)
            if revoke_access:
                assert calls==['/v1/accounts/import/check']
                assert 'Доступ или пул аккаунтов изменился' in job['summary']['stopped']
            else:
                assert calls==['/v1/accounts/import/check','/v1/accounts/import']
                assert app.db.member_import_folder(7)==folder_id
                assert job['summary']['assigned']==1
        finally:
            await app.account_imports.close()
            app.db.close()

    asyncio.run(run())


@pytest.mark.parametrize('folder_mode',['default','none','file'])
def test_import_preserves_file_folder_or_omits_it_after_explicit_choice(folder_mode):
    async def run():
        app=new_app()
        sent=[]

        async def fetch(file_id,limit):
            body={'cookies':[{'name':'sid_guard','value':file_id}],'folderId':'1234abcd'}
            return json.dumps(body).encode(),file_id+'.json'

        async def provider(method,path,**kwargs):
            if path=='/v1/account-folders':return {'available':True,'items':[]}
            if path=='/v1/accounts/import/check':return {'exists':False,'accountId':None}
            assert path=='/v1/accounts/import'
            sent.append(kwargs['payload'])
            return {'account':{'accountId':f'created-{len(sent)}'},'created':True,'ready':True}

        async def upload(file_id):
            update=document(file_id)
            update['message']['document']['file_name']=file_id+'.json'
            await app.handle(update)

        async def pick(value):
            await app.callback(99,{'data':button_callback(app,'acctimp:folders:')})
            token=app.db.draft(99)['data']['token']
            await app.callback(99,{'data':button_callback(app,f'acctimp:folder:{token}:{value}')})

        app.tg.fetch_upload=fetch
        app.api.call=with_inventory(provider)
        try:
            await app.callback(99,{'data':'acctimp:start:7'})
            await upload('first')
            if folder_mode!='default':await pick('none')
            if folder_mode=='file':await pick('file')
            await upload('second')
            expected_label='Не задавать папку' if folder_mode=='none' else 'Из файла, если указана'
            assert expected_label in app.tg.out[-1][1]
            await app.callback(99,{'data':button_callback(app,'acctimp:apply:')})
            await asyncio.wait_for(app.account_imports.task,timeout=2)
            assert len(sent)==2
            if folder_mode=='none':assert all('folderId' not in entry for entry in sent)
            else:assert all(entry['folderId']=='1234abcd' for entry in sent)
        finally:
            await app.account_imports.close()
            app.db.close()
    asyncio.run(run())
