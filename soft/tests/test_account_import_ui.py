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


class FolderRepairAPI(FakeAPI):
    """Model the folder-move contract, including ambiguous/partial POST results."""
    def __init__(self, ids, *, failure=None):
        super().__init__()
        self.rows={aid:{'accountId':aid,'folderId':None,'status':'active'} for aid in ids}
        self.folders={}
        self.moves=[]
        self.creations=0
        self.failure=failure
        self.started=[]

    async def account_page(self,offset,limit=200,*,folder='',**kwargs):
        rows=[dict(row) for row in self.rows.values()
              if not folder or (row['folderId'] or 'none')==folder]
        return {'accounts':rows[offset:offset+limit],'total':len(rows)}

    async def accounts_for(self,ids):
        return {aid:dict(self.rows[aid]) for aid in ids if aid in self.rows}

    async def accounts_in_folder(self,fid,*,expected_count=None):
        rows={aid:dict(row) for aid,row in self.rows.items() if row['folderId']==fid}
        return rows if expected_count is None or len(rows)==expected_count else {}

    async def active_tasks(self):return []

    async def start(self,payload):
        self.started.append(payload)
        return {'id':'remote-order','state':'running'}

    async def call(self,method,path,**kwargs):
        if path=='/v1/accounts' and method=='GET':
            return await self.account_page(**kwargs['params'])
        if path=='/v1/account-folders':
            if method=='GET':
                return {'available':True,'items':[{'id':fid,'name':name,'count':len(await self.accounts_in_folder(fid))}
                                                   for fid,name in self.folders.items()]}
            self.creations+=1
            fid=f'{self.creations:08x}'
            self.folders[fid]=kwargs['payload']['name']
            if self.failure=='create_timeout':
                self.failure=None
                raise ApiError('connection_unavailable')
            return {'id':fid,'name':self.folders[fid],'count':0}
        if method=='POST' and path.startswith('/v1/account-folders/') and path.endswith('/accounts'):
            fid=path.split('/')[3]
            payload=kwargs['payload']
            ids=payload['account_ids']
            assert kwargs['retries']==0
            assert fid in self.folders and len(ids)==len(set(ids))
            if 'from' in payload:assert all(self.rows[aid]['folderId']==payload['from'] for aid in ids)
            self.moves.append((fid,tuple(ids)))
            failure,self.failure=self.failure,None
            actual=ids[:1] if failure=='partial' else ids
            for aid in actual:self.rows[aid]['folderId']=fid
            if failure=='move_timeout':raise ApiError('connection_unavailable')
            return {'moved':len(actual)}
        raise AssertionError((method,path))


def test_owner_repairs_199_account_pool_and_waiting_order_without_reimport():
    from proxima_bot.worker import Worker
    from test_worker import FakeTelegram

    async def run():
        app=new_app()
        ids=['acc7',*(f'account-{i:03d}' for i in range(198))]
        for aid in ids:app.db.assign(7,aid)
        api=FolderRepairAPI([*ids,'acc8','common'])
        app.api=api
        worker=Worker(app.db,api,FakeTelegram(),Config('fake','fake',99,dispatch_enabled=True))
        tid=app.db.queue_task(7,'Заказ','publish',{'assets':{'accountIds':ids}})
        try:
            await worker.tick()
            assert app.db.task(tid)['error_code']=='account_folder_mismatch' and not api.started
            await app.callback(7,{'data':'adm:fsrepairgo:7'})
            assert api.creations==0
            await app.callback(99,{'data':'adm:foldersync:7'})
            await app.callback(99,{'data':button_callback(app,'adm:fsrepair:7')})
            assert '199' in app.tg.out[-1][1] and api.creations==0
            await app.callback(99,{'data':button_callback(app,'adm:fsrepairgo:7')})
            assert 'Личная папка готова' in app.tg.out[-1][1]
            folder=app.db.member_import_folder(7)
            assert folder=='00000001'
            assert len(api.moves)==2 and sorted(a for _,batch in api.moves for a in batch)==sorted(ids)
            assert set(await api.accounts_in_folder(folder))==set(ids)
            assert set(app.db.account_ids(7))==set(ids)
            assert api.rows['acc8']['folderId'] is None and api.rows['common']['folderId'] is None
            assert app.db.account_assignee('acc8')==8 and app.db.account_assignee('common') is None
            assert app.db.task(tid)['target_retry_at']==0
            # A repeated click is idempotent; no duplicate folder or writes.
            assert await app.account_imports.repair_member_folder(99,7)==(folder,199,0)
            assert api.creations==1 and len(api.moves)==2
            await worker.tick()
            assert app.db.task(tid)['state']=='running'
            assert len(api.started)==1 and api.started[0]['accountFolder']==folder
            assert set(api.started[0]['assets']['accountIds'])==set(ids)
            # Future targeted admin imports default to the newly bound folder.
            await app.account_imports.start(99,7)
            assert app.db.draft(99)['data']['folder_id']==folder
        finally:
            await app.account_imports.close()
            app.db.close()

    asyncio.run(run())


@pytest.mark.parametrize('failure',['partial','create_timeout','move_timeout'])
def test_folder_repair_recovers_partial_or_uncertain_transfer_without_replaying_moved_ids(failure):
    async def run():
        app=new_app()
        ids=['acc7','another','third']
        for aid in ids:app.db.assign(7,aid)
        api=FolderRepairAPI([*ids,'acc8'],failure=failure)
        app.api=api
        try:
            if failure=='move_timeout':
                assert await app.account_imports.repair_member_folder(99,7)==('00000001',3,3)
                assert len(api.moves)==1
            else:
                with pytest.raises((ApiError,ValueError)):
                    await app.account_imports.repair_member_folder(99,7)
                assert app.db.member_import_folder(7) is None
                assert set(app.db.account_ids(7))==set(ids)
                existing=set(await api.accounts_in_folder('00000001'))
                assert len(existing)==(1 if failure=='partial' else 0)
                assert await app.account_imports.repair_member_folder(99,7)==('00000001',3,3-len(existing))
                assert not existing.intersection(api.moves[-1][1])
            assert api.creations==1
            assert set(await api.accounts_in_folder('00000001'))==set(ids)
            assert app.db.member_import_folder(7)=='00000001'
            assert api.rows['acc8']['folderId'] is None
        finally:
            app.db.close()

    asyncio.run(run())


@pytest.mark.parametrize('problem',['missing','foreign_binding','active_order','check','contaminated_pending'])
def test_folder_repair_blocks_unsafe_cases_without_moving_any_account(problem):
    async def run():
        app=new_app()
        api=FolderRepairAPI(['acc7','acc8'])
        app.api=api
        if problem=='missing':del api.rows['acc7']
        elif problem=='foreign_binding':
            api.folders['aaaa1111']='Foreign'
            api.rows['acc7']['folderId']='aaaa1111'
            app.db.bind_member_import_folder(8,'aaaa1111')
        elif problem=='active_order':
            tid=app.db.queue_task(7,'Заказ','publish',{'assets':{'accountIds':['acc7']}})
            app.db.transition(tid,'running',upstream_id='active')
        elif problem=='check':app.db.set_account_check_pending(True)
        elif problem=='contaminated_pending':
            name,_=app.db.member_folder_request(7,'Pending pool')
            app.db.set_member_folder_attempt(7,now())
            api.folders['aaaa1111']=name
            api.rows['acc8']['folderId']='aaaa1111'
        try:
            with pytest.raises((ApiError,ValueError)):
                await app.account_imports.repair_member_folder(99,7)
            assert not api.moves and not api.creations
            assert app.db.member_import_folder(7) is None
            assert app.db.account_ids(7)==['acc7'] and app.db.account_ids(8)==['acc8']
            assert not app.db.workspace_action_active()
        finally:
            app.db.close()

    asyncio.run(run())


@pytest.mark.parametrize('contaminated',[False,True])
def test_folder_repair_keeps_clean_bound_folder_or_leaves_its_outsiders_untouched(contaminated):
    async def run():
        app=new_app()
        app.db.assign(7,'another')
        api=FolderRepairAPI(['acc7','another','acc8'])
        app.api=api
        api.folders['aaaa1111']='Bound'
        api.rows['acc7']['folderId']='aaaa1111'
        app.db.bind_member_import_folder(7,'aaaa1111')
        if contaminated:api.rows['acc8']['folderId']='aaaa1111'
        try:
            folder,total,moved=await app.account_imports.repair_member_folder(99,7)
            assert folder==('00000001' if contaminated else 'aaaa1111')
            assert (total,moved)==(2,2 if contaminated else 1)
            assert set(await api.accounts_in_folder(folder))=={'acc7','another'}
            assert api.rows['acc8']['folderId']==('aaaa1111' if contaminated else None)
            assert app.db.account_assignee('acc8')==8
        finally:
            app.db.close()

    asyncio.run(run())


def test_folder_repair_and_queued_launch_use_documented_http_contract():
    import aiohttp
    from aiohttp import web
    from proxima_bot.api import Tokora
    from proxima_bot.worker import Worker
    from test_worker import FakeTelegram

    async def run():
        app=new_app()
        ids=['acc7',*(f'acc_{i:032x}' for i in range(198))]
        for aid in ids:app.db.assign(7,aid)
        # Account inventory exceeds one page; another user's account is not a candidate.
        rows={aid:{'accountId':aid,'status':'active','folderId':None}
              for aid in ['acc8','common',*ids]}
        folder=None
        writes=[]
        launched=[]

        async def provider(request):
            nonlocal folder
            path=request.path
            if path=='/v1/accounts' and request.method=='GET':
                offset=int(request.query['offset'])
                limit=int(request.query['limit'])
                fid=request.query.get('folder')
                matches=[row for row in rows.values() if not fid or row['folderId']==fid]
                return web.json_response({'total':len(matches),'accounts':matches[offset:offset+limit]})
            if path.startswith('/v1/accounts/') and request.method=='GET':
                return web.json_response(rows[path.rsplit('/',1)[-1]])
            if path=='/v1/tasks/slots':
                return web.json_response({'workspace':{'limit':5,'used':0,'free':5},
                    'engine':{'limit':5,'used':0,'free':5},'limit':5,'used':0,'free':5})
            if path=='/v1/account-folders':
                if request.method=='GET':
                    items=[dict(folder,count=sum(row['folderId']==folder['id'] for row in rows.values()))] if folder else []
                    return web.json_response({'available':True,'items':items,'unassigned':len(rows)-sum(item['count'] for item in items)})
                assert folder is None
                data=await request.json()
                assert set(data)=={'name'}
                folder={'id':'1234abcd','name':data['name'],'count':0}
                return web.json_response(folder)
            if path=='/v1/account-folders/1234abcd/accounts':
                assert request.method=='POST'
                data=await request.json()
                assert set(data)=={'account_ids'} and set(data['account_ids'])<=set(ids)
                writes.append(data['account_ids'])
                for aid in data['account_ids']:
                    assert rows[aid]['folderId'] is None
                    rows[aid]['folderId']='1234abcd'
                return web.json_response({'moved':len(data['account_ids'])})
            if path=='/v1/tasks' and request.method=='POST':
                data=await request.json()
                assert data['accountFolder']=='1234abcd' and 'assets' not in data
                assert {aid for aid,row in rows.items() if row['folderId']==data['accountFolder']}==set(ids)
                launched.append(data)
                return web.json_response({'id':'provider-task','state':'running'},status=201)
            raise AssertionError((request.method,path))

        server=web.Application()
        server.router.add_route('*','/{tail:.*}',provider)
        runner=web.AppRunner(server)
        await runner.setup()
        site=web.TCPSite(runner,'127.0.0.1',0)
        await site.start()
        port=runner.addresses[0][1]
        try:
            tid=app.db.queue_task(7,'Заказ','publish',{'assets':{'accountIds':ids}})
            async with aiohttp.ClientSession() as session:
                app.api=Tokora(session,f'http://127.0.0.1:{port}','test')
                worker=Worker(app.db,app.api,FakeTelegram(),Config('fake','fake',99,dispatch_enabled=True))
                await worker.tick()
                assert app.db.task(tid)['error_code']=='account_folder_mismatch' and not launched
                assert await app.account_imports.repair_member_folder(99,7)==('1234abcd',199,199)
                assert [len(batch) for batch in writes]==[100,99]
                await worker.tick()
                assert app.db.task(tid)['state']=='running' and len(launched)==1
                assert rows['acc8']['folderId'] is None and rows['common']['folderId'] is None
        finally:
            app.db.close()
            await runner.cleanup()

    asyncio.run(run())
