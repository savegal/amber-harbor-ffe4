import asyncio
import json
from contextlib import closing
from dataclasses import replace
from types import SimpleNamespace

import pytest

from proxima_bot.api import ApiError, TaskSlotAvailability, TaskSlotCapacity, Tokora, scan_active_tasks
from proxima_bot.config import Config
from proxima_bot.db import Store
from proxima_bot.worker import Worker
from test_extended import button_callback, new_app
from test_worker import FINISHED_AT, FakeTelegram, FakeTokora


def test_pool_stays_reserved_until_the_provider_confirms_finish():
    async def run():
        with closing(Store(':memory:')) as db:
            db.grant(7,30)
            db.assign(7,'a')
            first=db.queue_task(7,'Первый','publish',{'assets':{'accountIds':['a']}})
            second=db.queue_task(7,'Второй','publish',{'assets':{'accountIds':['a']}})
            api=FakeTokora()
            worker=Worker(db,api,FakeTelegram(),Config('fake','fake',99,dispatch_enabled=True,max_active_external=1))
            await worker.tick()
            api.final['job1']={'id':'job1','state':'running','stopRequested':True}
            await worker.tick()
            assert db.task(first)['state']=='stopping'
            api.final['job1']={'id':'job1','state':'stopped','finishedAt':''}
            await worker.tick()
            assert db.task(first)['state']=='stopping'
            assert db.task(second)['state']=='queued' and len(api.started)==1
            assert db.account_in_use('a')
            api.final['job1']['finishedAt']=FINISHED_AT
            await worker.refresh()
            assert db.task(first)['state']=='stopped'
            assert not db.account_in_use('a')
            assert db.next_eligible(99)['task_id']==second
    asyncio.run(run())


def test_active_scan_preserves_paused_and_unconfirmed_finish_but_releases_interrupted():
    async def run():
        class Provider:
            async def call(self,method,path,**kwargs):
                assert method=='GET' and path=='/v1/tasks'
                return {'items':[
                    {'id':'done','state':'interrupted','finishedAt':FINISHED_AT},
                    {'id':'finishing','state':'completed','finishedAt':''},
                    {'id':'paused','state':'paused'},
                ],'more':False}
        assert [job['id'] for job in await scan_active_tasks(Provider())]==['finishing','paused']
    asyncio.run(run())


@pytest.mark.parametrize(('code','state'),[('job_busy','queued'),('job_duplicate','failed')])
def test_import_does_not_take_a_slot_and_conflicts_have_distinct_outcomes(code,state):
    async def run():
        with closing(Store(':memory:')) as db:
            db.grant(7,30)
            db.assign(7,'a')
            task=db.queue_task(7,'Заказ','fetch',{'assets':{'accountIds':['a']}})
            api=FakeTokora()
            api.active=[{'id':'remote-import','kind':'import','state':'running'}]
            api.issue=ApiError(code,409)
            worker=Worker(db,api,FakeTelegram(),Config('fake','fake',99,dispatch_enabled=True,max_active_external=1))
            await worker.tick()
            assert len(api.started)==1
            saved=db.task(task)
            assert saved['state']==state
            assert saved['error_code']==code
            assert not saved['upstream_id']
    asyncio.run(run())


def test_task_slots_validate_provider_counts_and_keep_busy_quota():
    async def run():
        api=Tokora(None,'https://example.test','unused')
        data={'workspace':{'limit':2,'used':0,'free':2},'engine':{'limit':5,'used':4,'free':1},
              'limit':2,'used':0,'free':1}

        async def call(method,path,*,retries,background):
            assert (method,path,retries,background)==('GET','/v1/tasks/slots',0,True)
            return data

        api.call=call
        slots=await api.task_slots(background=True)
        assert slots.launches_available(5,1)==1
        assert slots.launches_available(4,1)==0
        data['free']=2
        with pytest.raises(ApiError,match='invalid_response'):
            await api.task_slots(background=True)

        response=SimpleNamespace(status=409,headers={'Retry-After':'7'})
        body={'error':{'code':'job_busy'},'slots':{'limit':2,'used':2,'free':0,'blockedReason':'job_busy'}}
        error=api.response_error(response,body,'upstream_error')
        assert error.slots==TaskSlotCapacity(2,2,0) and error.retry_after==7
        body['slots']['free']=True
        assert api.response_error(response,body,'upstream_error').slots is None

    asyncio.run(run())


def test_dispatch_and_owner_queue_respect_live_slots_and_retry_409_with_same_request_id():
    class Provider(FakeTokora):
        quota=TaskSlotAvailability(TaskSlotCapacity(2,2,0),TaskSlotCapacity(5,3,2),0,'job_busy')

        async def task_slots(self,*,background=False):
            return self.quota

        async def active_tasks(self):
            raise AssertionError('Live quota replaces the active task scan for dispatch.')

    async def run():
        app=new_app()
        api=Provider()
        app.api=api
        cfg=Config('fake','fake',99,dispatch_enabled=True)
        worker=Worker(app.db,api,FakeTelegram(),cfg)
        try:
            tid=app.db.queue_task(7,'Заказ','fetch',{'assets':{'accountIds':['acc7']}})
            await worker.tick()
            assert not api.started and app.db.task(tid)['state']=='queued'
            assert app.db.dispatch_capacity_full(5,5)
            await app.admin_live_queue(99)
            html=app.tg.out[-1][1]
            assert all(label in html for label in ('Занято в кабинете','Занято в движке','Доступно для запуска',
                                                   'Ждёт свободного слота'))

            api.quota=TaskSlotAvailability(TaskSlotCapacity(2,1,1),TaskSlotCapacity(5,4,1),1,'')
            api.issue=ApiError('job_busy',409,15,slots=TaskSlotCapacity(2,2,0))
            await worker.tick()
            assert app.db.task(tid)['error_code']=='job_busy'
            assert not app.db.task(tid)['launch_payload_json']
            assert worker.next_dispatch_at>0 and app.db.dispatch_capacity_full(5,5)
            await worker.tick()
            assert len(api.started)==1

            api.issue=None
            worker.next_dispatch_at=0
            await worker.tick()
            assert app.db.task(tid)['state']=='running'
            assert len({payload['requestId'] for payload in api.started})==1
            assert not app.db.dispatch_capacity_full(5,5)
        finally:
            app.db.close()

    asyncio.run(run())


def test_owner_can_read_current_task_pool_with_pagination_without_exposing_secrets():
    async def run():
        app=new_app()
        api=Tokora(None,'https://example.test','unused')
        calls=[]
        async def call(method,path,**kwargs):
            assert method=='GET'
            calls.append((path,kwargs.get('params')))
            if path=='/v1/tasks/site-task':
                return {'id':'site-task','name':'Заказ с сайта','kind':'publish','state':'paused',
                        'accountsAssigned':8,'accountsWorking':3}
            assert path=='/v1/accounts'
            params=kwargs['params']
            assert params['task']=='site-task' and 'folder' not in params
            offset,size=params['offset'],params['limit']
            return {'total':14,'accounts':[
                {'accountId':f'account-{i}','profile':{'username':f'user_{i}'},'status':'active',
                 'proxy':'secret-proxy','cookies':'secret-session'}
                for i in range(offset,min(14,offset+size))]}
        api.call=call
        app.api=api
        try:
            await app.callback(7,{'data':'task_accounts:site-task:0'})
            assert not calls
            await app.workspace_task(99,'site-task')
            await app.callback(99,{'data':button_callback(app,'task_accounts:site-task:0')})
            text=app.tg.out[-1][1]
            assert 'текущий состав пула' in text and 'Назначено при запуске' in text and 'В работе сейчас' in text
            assert 'account-0' in text and 'secret-' not in text
            await app.callback(99,{'data':button_callback(app,'task_accounts:site-task:1')})
            assert calls[-1]==('/v1/accounts',{'task':'site-task','offset':12,'limit':12})
            assert 'account-13' in app.tg.out[-1][1] and 'account-0' not in app.tg.out[-1][1]
        finally:app.db.close()
    asyncio.run(run())


def test_paused_member_pool_explains_owner_wait_and_other_folder_can_start():
    class Provider(FakeTokora):
        async def task_slots(self,*,background=False):
            return TaskSlotAvailability(TaskSlotCapacity(5,1,4),TaskSlotCapacity(5,1,4),4,'')

        async def call(self,method,path,**kwargs):
            assert (method,path)==('GET','/v1/account-folders')
            return {'available':True,'unassigned':0,'items':[
                {'id':'1234abcd','name':'Пул трафера','count':1,'active':1},
                {'id':'abcd1234','name':'Пул владельца','count':1,'active':1}]}

    async def run():
        app=new_app()
        with closing(app.db) as db:
            app.cfg=replace(app.cfg,dispatch_enabled=True)
            app.api=api=Provider()
            first=db.queue_task(7,'Публикация','publish',{'assets':{'accountIds':['acc7']}})
            assert db.claim_start(first,'queued',99,launch_payload={
                'accountFolder':'1234abcd','assets':{'accountIds':['acc7']}})
            api.final['earlier']={'id':'earlier','state':'paused'}
            db.transition(first,'paused',upstream_id='earlier',snapshot=api.final['earlier'])
            member={'acc7':{'accountId':'acc7','status':'active','folderId':'1234abcd'}}
            owner={'own':{'accountId':'own','status':'active','folderId':'abcd1234'}}
            api.folders.update({'1234abcd':member,'abcd1234':owner,'':{**member,**owner}})
            order=db.queue_task(99,'Сбор','fetch',{'accountFolder':'','assets':{'accountIds':['acc7','own']}})
            worker=Worker(db,api,app.tg,Config('fake','fake',99,dispatch_enabled=True))
            await worker.tick()
            assert not api.started
            await app.task(99,order)
            assert 'зарезервированы заказом на паузе' in app.tg.out[-1][1]
            await app.callback(99,{'data':button_callback(app,'orderfolder:')})
            choose_busy=button_callback(app,f'orderfolder:{order}:set:1234abcd')
            choose_free=button_callback(app,f'orderfolder:{order}:set:abcd1234')
            await app.callback(7,{'data':choose_free})
            await app.callback(99,{'data':choose_busy})
            assert json.loads(db.task(order)['payload_json'])['accountFolder']==''
            await app.callback(99,{'data':choose_free})
            await worker.tick()
            assert [p['accountFolder'] for p in api.started]==['abcd1234']
            assert db.task(order)['state']=='running' and db.task(first)['state']=='paused'
    asyncio.run(run())


def test_pause_during_folder_preflight_prevents_launch():
    async def run():
        with closing(Store(':memory:')) as db:
            class Provider(FakeTokora):
                async def accounts_in_folder(self,*args,**kwargs):
                    accounts=await super().accounts_in_folder(*args,**kwargs)
                    db.set_dispatch_paused(True)
                    return accounts

            db.grant(7,30)
            db.assign(7,'a')
            task_id=db.queue_task(7,'Заказ','fetch',{'assets':{'accountIds':['a']}})
            api=Provider()
            worker=Worker(db,api,FakeTelegram(),Config('fake','fake',99,dispatch_enabled=True))
            await worker.tick()
            assert db.task(task_id)['state']=='queued'
            assert not api.started
    asyncio.run(run())


def test_photo_permission_revoked_during_preflight_prevents_launch():
    async def run():
        app=new_app()
        db=app.db
        try:
            db.toggle_photo_access(7,99)
            task_id=db.queue_task(7,'С фото','publish',{'assets':{'accountIds':['acc7']},'usePhoto':True})

            class Provider(FakeTokora):
                async def accounts_in_folder(self,*args,**kwargs):
                    accounts=await super().accounts_in_folder(*args,**kwargs)
                    db.toggle_photo_access(7,99)
                    return accounts

            api=Provider()
            worker=Worker(db,api,FakeTelegram(),Config('fake','fake',99,dispatch_enabled=True))
            await worker.tick()
            assert not db.can_use_photos(7) and not api.started
            await worker.tick()
            assert db.task(task_id)['state']=='failed' and not api.started
        finally:
            db.close()
    asyncio.run(run())
