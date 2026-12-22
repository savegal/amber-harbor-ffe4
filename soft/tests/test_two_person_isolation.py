"""Synthetic owner/member isolation regression tests; no real cabinet calls."""
import asyncio
from contextlib import closing
import json

import pytest

from proxima_bot.advanced_db import ExtendedStore
from proxima_bot.config import Config
from proxima_bot.db import now
from proxima_bot.proxy_traffic import verify_owned_pinned_accounts, verify_tokora_accounts
from proxima_bot.worker import Worker, proxy_resume_allowed
from test_account_import_ui import TelegramWithEdits, document
from test_extended import new_app, button_callback
from test_worker import FakeTokora, FakeTelegram


OWNER, MEMBER = 99, 7
OWNER_FOLDER, MEMBER_FOLDER = 'aaaaaaaa', 'bbbbbbbb'


def managed(db):
    db.owner_id=OWNER
    db.paid_tokora_only=True
    db.owned_proxies_only=True


def test_admin_visibility_does_not_grant_order_access():
    async def run():
        app=new_app()
        with closing(app.db) as db:
            managed(db)
            db.assign(OWNER,'mine')
            db.bind_member_import_folder(MEMBER,MEMBER_FOLDER)
            db.conn.execute('INSERT INTO imported_owner_access VALUES (?,?,?)',('acc7',MEMBER,OWNER))
            assert set(db.account_ids(OWNER))=={'mine','acc7'}
            assert db.eligible_task_accounts(OWNER,db.account_ids(OWNER),OWNER)==['mine']
            with pytest.raises(ValueError,match='отдельную папку'):
                db.queue_task(OWNER,'unsafe','fetch',{'accountFolder':'','assets':{'accountIds':['mine']}})
            with pytest.raises(ValueError,match='отдельную папку'):
                db.queue_task(OWNER,'unsafe','fetch',{'accountFolder':MEMBER_FOLDER,'assets':{'accountIds':['acc7']}})
            _,_,_,issue=await app._owner_review_scope(OWNER,{'data':{}})
            assert 'отдельную папку' in issue
            db.set_preferences(OWNER,{'order_account_folder':'assigned'})
            ids,_,_,issue=await app._owner_review_scope(OWNER,{'data':{}})
            assert ids==['mine'] and not issue
    asyncio.run(run())


def test_already_queued_owner_job_is_held_if_folder_now_contains_member():
    async def run():
        with closing(ExtendedStore(':memory:')) as db:
            db.owner_id=OWNER
            db.assign(OWNER,'mine')
            db.assign(MEMBER,'igor')
            tid=db.queue_task(OWNER,'old','fetch',{'accountFolder':OWNER_FOLDER,'assets':{'accountIds':['mine']}})
            managed(db)
            api=FakeTokora()
            api.folders[OWNER_FOLDER]={'mine':{'accountId':'mine','status':'active'},'igor':{'accountId':'igor','status':'active'}}
            worker=Worker(db,api,FakeTelegram(),Config('fake','fake',OWNER,dispatch_enabled=True))
            await worker.tick()
            assert not api.started
            assert db.task(tid)['state']=='queued'
            assert db.task(tid)['error_code']=='owner_pool_conflict'
            assert not db.change_queued_owner_folder(db.task(tid),OWNER,OWNER_FOLDER,['mine','igor'])
    asyncio.run(run())


class ProxyAPI(FakeTokora):
    def __init__(self, policy='pinned', proxy='mine-proxy', source='own'):
        super().__init__()
        self.rows=[{'id':'mine-proxy','address':'owner.invalid:8000','createdAt':1,'status':'valid'},
                   {'id':'igor-proxy','address':'member.invalid:8001','createdAt':2,'status':'valid'}]
        self.sessions={'mine':{'accountId':'mine','status':'active','folderId':OWNER_FOLDER,
                               'proxySource':source,'proxyId':proxy,'proxyPolicy':policy}}
        self.folders={OWNER_FOLDER:self.sessions}
    async def call(self,method,path,**kwargs):
        if path=='/v1/proxies':
            assert method=='GET'
            return {'items':self.rows,'ownOnly':False}
        if path=='/v1/tasks/slots':
            return {'workspace':{'limit':5,'used':0,'free':5},'engine':{'limit':5,'used':0,'free':5},'limit':5,'used':0,'free':5}
        raise AssertionError((method,path))


def seed_proxy_db(db,api):
    managed(db)
    db.assign(OWNER,'mine')
    db.assign(MEMBER,'igor')
    for uid,row in zip((OWNER,MEMBER),api.rows):
        db.conn.execute('INSERT INTO personal_proxy_lines VALUES (?,?,?)',(row['id'],uid,db.personal_line_identity(row)))


@pytest.mark.parametrize('policy,proxy,source,expected',[
    ('pinned','mine-proxy','own',True),
    ('pinned','igor-proxy','own',False),
    ('pinned','unregistered','own',False),
    ('any','mine-proxy','own',False),
    (None,'mine-proxy','own',False),
    ('pinned','mine-proxy','tokora',False),
])
def test_owner_proxy_proof_never_accepts_foreign_or_fallback(policy,proxy,source,expected):
    async def run():
        with closing(ExtendedStore(':memory:')) as db:
            api=ProxyAPI(policy,proxy,source)
            seed_proxy_db(db,api)
            if expected:
                assert await verify_owned_pinned_accounts(api,db,OWNER,['mine'])=={'mine':'mine-proxy'}
                api.rows[0]['createdAt']+=10
            with pytest.raises(ValueError):
                await verify_owned_pinned_accounts(api,db,OWNER,['mine'])
    asyncio.run(run())


def test_worker_holds_unknown_owner_proxy_before_start_and_cannot_resume_foreign():
    async def run():
        with closing(ExtendedStore(':memory:')) as db:
            api=ProxyAPI(proxy='igor-proxy')
            seed_proxy_db(db,api)
            tid=db.queue_task(OWNER,'synthetic','fetch',{'accountFolder':OWNER_FOLDER,'assets':{'accountIds':['mine']}})
            worker=Worker(db,api,FakeTelegram(),Config('fake','fake',OWNER,dispatch_enabled=True))
            await worker.tick()
            assert not api.started
            assert db.task(tid)['error_code']=='owner_proxy_unverified'
            # A proof must be present even if someone bypasses the preflight.
            assert not db.claim_start(tid,'queued',OWNER)
            assert not db.claim_start(tid,'queued',OWNER,proxy_bindings={'mine':'igor-proxy'})
            # A legacy paused order with no proven binding must not resume.
            job={**db.task(tid),'launch_payload_json':json.dumps({'accountFolder':OWNER_FOLDER,'assets':{'accountIds':['mine']}})}
            assert not await proxy_resume_allowed(job,db,api,worker.config)
    asyncio.run(run())


def test_admin_import_for_member_uses_members_guard_not_owner_route(monkeypatch):
    async def run():
        app=new_app()
        app.tg=TelegramWithEdits()
        with closing(app.db) as db:
            managed(db)
            db.bind_member_import_folder(MEMBER,MEMBER_FOLDER)
            observed=[]
            async def read_folder(fid,**kw):
                assert fid==MEMBER_FOLDER
                return {'acc7':{'accountId':'acc7','folderId':fid}}
            async def importer(api,store,target,entries,**kwargs):
                from proxima_bot.imports import ImportSummary
                assert target==MEMBER
                assert kwargs['self_service']
                assert kwargs['allowed']()
                assert entries==[{'cookies':[{'name':'sid_guard','value':'fixture'}],'folderId':MEMBER_FOLDER}]
                observed.append(1)
                return ImportSummary(1)
            monkeypatch.setattr('proxima_bot.account_import_ui.import_and_assign',importer)
            app.api.accounts_in_folder=read_folder
            async def fetch(*_):
                return json.dumps([{'cookies':[{'name':'sid_guard','value':'fixture'}],'folderId':'aaaaaaaa','proxyId':'owner-proxy'}]).encode(),'list.txt'
            app.tg.fetch_upload=fetch
            try:
                await app.account_imports.start(OWNER,MEMBER)
                await app.handle(document('synthetic'))
                assert 'acctimp:folders:' not in str(app.tg.out[-1][2])
                token=app.db.draft(OWNER)['data']['token']
                await app.account_imports.pick_folder(OWNER,token,OWNER_FOLDER)
                assert app.db.draft(OWNER)['data']['folder_id']==MEMBER_FOLDER
                await app.callback(OWNER,{'data':button_callback(app,'acctimp:apply:')})
                await app.account_imports.task
                assert observed==[1]
                assert db.member_import_folder(MEMBER)==MEMBER_FOLDER
                assert db.account_ids(MEMBER)==['acc7']
            finally:
                await app.account_imports.close()
    asyncio.run(run())


def test_proxy_mode_conflict_is_distinct_from_unattached_account():
    class API:
        async def call(self,method,path,**kwargs):
            assert path=='/v1/proxies'
            return {'items':[],'ownOnly':True}
    assert asyncio.run(verify_tokora_accounts(API(),['fixture']))=='shared_proxy_mode_conflict'


def test_owner_upload_records_only_new_confirmed_proxies():
    from proxima_bot.proxy_upload import proxy_versions, register_owner_proxy_import
    with closing(ExtendedStore(':memory:')) as db:
        api=ProxyAPI()
        seed_proxy_db(db,api)
        previous={row['id']:row for row in api.rows}
        new={'id':'new-proxy','address':'new.invalid:8002','createdAt':3,'status':'valid'}
        before=proxy_versions(previous)
        after=proxy_versions({**previous,'new-proxy':new})
        res={'import':{'added':1,'duplicates':1},'items':[new,previous['igor-proxy']]}
        lines=['http://new.invalid:8002','http://member.invalid:8001']
        assert register_owner_proxy_import(db,OWNER,lines,{**res,'engineSync':'pending'},before,after) is None
        assert register_owner_proxy_import(db,OWNER,lines,res,before,{**after,'igor-proxy':('changed.invalid:8001',2,None)}) is None
        assert register_owner_proxy_import(db,OWNER,lines,res,before,after)==1
        owners=dict(db.conn.execute('SELECT proxy_id,user_id FROM personal_proxy_lines'))
        assert owners=={'mine-proxy':OWNER,'igor-proxy':MEMBER,'new-proxy':OWNER}


def test_owner_with_verified_proxy_binding_is_not_booked_as_package():
    with closing(ExtendedStore(':memory:')) as db:
        api=ProxyAPI()
        seed_proxy_db(db,api)
        tid=db.queue_task(OWNER,'synthetic','fetch',{'accountFolder':OWNER_FOLDER,'assets':{'accountIds':['mine']}})
        assert db.claim_start(tid,'queued',OWNER,proxy_bindings={'mine':'mine-proxy'})
        db.record_proxy_snapshot(tid,{'proxyBytes':150},now())
        assert db.proxy_overview(OWNER)['personal']==150
        assert db.proxy_overview(MEMBER)['used']==0
        assert db.conn.execute('SELECT COUNT(*) FROM tokora_stock_usage').fetchone()[0]==0


def test_old_owner_running_job_is_paused_if_proxy_binding_not_proven():
    async def run():
        class API(ProxyAPI):
            def __init__(self):
                super().__init__(proxy='igor-proxy')
                self.pauses=[]
            async def call(self,method,path,**kwargs):
                if method=='POST' and path=='/v1/tasks/remote/pause':
                    self.pauses.append(path)
                    return {'id':'remote','state':'paused'}
                return await super().call(method,path,**kwargs)
        with closing(ExtendedStore(':memory:')) as db:
            api=API()
            seed_proxy_db(db,api)
            tid=db.queue_task(OWNER,'synthetic','fetch',{'accountFolder':OWNER_FOLDER,'assets':{'accountIds':['mine']}})
            assert db.claim_start(tid,'queued',OWNER,proxy_bindings={'mine':'mine-proxy'})
            db.transition(tid,'running',upstream_id='remote')
            worker=Worker(db,api,FakeTelegram(),Config('fake','fake',OWNER,dispatch_enabled=True))
            await worker.refresh_job(db.task(tid))
            assert len(api.pauses)==1
            assert db.task(tid)['state']=='paused'
            assert db.task(tid)['error_code']=='owner_proxy_unverified'
    asyncio.run(run())
