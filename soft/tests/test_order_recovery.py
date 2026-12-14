import asyncio
import json
from contextlib import closing

import pytest

from test_extended import button_callback, new_app, seed_approved_template


VIDEO='7420000000000000000'


def rejected(app,uid=99,*,folder=''):
    template=seed_approved_template(app,uid,'Материалы','publish',{'draft':{
        'comments':['Вопрос'],'replies':['Ответ']}})
    payload={'awemeIds':[VIDEO],'orderTemplateId':template,'orderTemplate':'Материалы',
             'assets':{'accountIds':['a1'] if uid==99 else ['acc7'],
                       'commentTexts':['Вопрос'],'replyTexts':['Ответ']},
             'settings':{'commentsPerVideo':17,'repliesPerComment':2,'repliesPerVideo':34,
                         'likesPerComment':0,'likesPerReply':0}}
    if uid==99:payload['accountFolder']=folder
    tid=app.db.queue_task(uid,'Мой заказ','publish',payload)
    app.db.transition(tid,'failed',error_code='accounts_burned',
                      preflight={'phase':'checked','requested':1,'active':1,
                                 'launch_diagnostic':{'code':'accounts_burned','request_id':'private-request'}})
    return tid


@pytest.mark.parametrize('folder',['','none','abcd1234'])
def test_rejected_owner_order_restores_scope_template_targets_and_requires_confirmation(folder):
    async def run():
        app=new_app()
        with closing(app.db) as db:
            tid=rejected(app,folder=folder)
            original=db.task(tid)
            db.set_preferences(99,{'order_account_folder':'assigned'})
            accounts={'a1':{'accountId':'a1','status':'active'},'a2':{'accountId':'a2','status':'expired'}}

            async def page(offset,limit=200,**kwargs):
                assert folder==''
                return {'accounts':list(accounts.values()),'total':2}

            async def scoped(selected):
                assert selected==folder and selected
                return accounts

            app.api.account_page=page
            app.api.accounts_in_folder=scoped
            await app.callback(99,{'data':'task:'+tid})
            assert 'не запущен' in app.tg.out[-1][1]
            assert 'Выбранный пул' in app.tg.out[-1][1]
            assert ('Все аккаунты кабинета' in app.tg.out[-1][1])==(folder=='')
            assert 'expired:' not in str(app.tg.out[-1][2])
            await app.callback(99,{'data':button_callback(app,'ordercheck:view:')})
            assert button_callback(app,'task:')=='task:'+tid
            await app.callback(99,{'data':'repeat:'+tid})
            assert db.draft(99)['step']=='review'
            assert db.draft(99)['data']['review_account_folder']==folder
            assert 'Повтор заказа' in app.tg.out[-1][1]
            assert len(db.recent_tasks(99))==1
            assert all(method=='GET' for method,_,_ in app.api.calls)
            submit=button_callback(app,'wiz:submit:')
            await app.callback(99,{'data':submit})
            await app.callback(99,{'data':submit})
            retry,old=db.recent_tasks(99)
            payload=json.loads(retry['payload_json'])
            assert retry['state']=='queued' and retry['request_id']!=original['request_id']
            assert old['state']=='failed' and old['task_id']==tid
            assert payload['awemeIds']==[VIDEO] and payload['accountFolder']==folder
            assert payload['assets']=={'commentTexts':['Вопрос'],'replyTexts':['Ответ'],'accountIds':['a1','a2']}
            assert payload['settings']['commentsPerVideo']==17 and payload['settings']['repliesPerVideo']==34
            assert payload['orderTemplateId']==json.loads(original['payload_json'])['orderTemplateId']
            assert 'retry_order_id' not in payload
            assert db.preferences(99)['order_account_folder']=='assigned'
    asyncio.run(run())


def test_member_recovery_keeps_access_boundary_and_rechecks_template():
    async def run():
        app=new_app()
        with closing(app.db) as db:
            tid=rejected(app,7)
            await app.callback(7,{'data':'task:'+tid})
            body=str(app.tg.out[-1])
            assert 'check_pool' in body and 'private-request' not in body and 'accounts_burned' not in body
            for uid in (7,8):
                await app.callback(uid,{'data':'ordercheck:start:'+tid})
            await app.callback(8,{'data':'repeat:'+tid})
            assert not app.api.calls and db.draft(8) is None
            await app.callback(7,{'data':'repeat:'+tid})
            submit=button_callback(app,'wiz:submit:')
            db.delete_template(7,db.draft(7)['data']['approved_template'][0])
            await app.callback(7,{'data':submit})
            assert len(db.recent_tasks(7))==1 and db.draft(7)['step']=='choose_template'
            assert db.draft(7)['data']['videos']==[VIDEO]
    asyncio.run(run())


def test_recovery_never_silently_overwrites_an_unfinished_order():
    async def run():
        app=new_app()
        with closing(app.db) as db:
            tid=rejected(app,7)
            app.save_wizard_step(7,'fetch','videos',{'name':'Черновик'})
            await app.callback(7,{'data':'repeat:'+tid})
            confirm=button_callback(app,'retryreplace:')
            app.save_wizard_step(7,'fetch','videos',{'name':'Другой'})
            await app.callback(7,{'data':confirm})
            assert db.draft(7)['data']['name']=='Другой'
            await app.callback(7,{'data':button_callback(app,'retryreplace:')})
            assert db.draft(7)['data']['retry_order_id']==tid
            assert len(db.recent_tasks(7))==1
    asyncio.run(run())


def test_failed_filter_back_navigation_and_unfinished_session_check():
    async def run():
        app=new_app()
        with closing(app.db) as db:
            tid=rejected(app)
            async def page(offset,limit=200,**kwargs):
                return {'accounts':[{'accountId':'a1','status':'active'}],'total':1}
            app.api.account_page=page
            await app.callback(99,{'data':'local_orders:failed:0'})
            assert 'Заказ не запущен' in app.tg.out[-1][1]
            await app.callback(99,{'data':button_callback(app,'task:')})
            assert button_callback(app,'local_orders:')=='local_orders:failed:0'
            await app.callback(99,{'data':'repeat:'+tid})
            submit=button_callback(app,'wiz:submit:')
            db.set_account_check_pending(True)
            async def checking(method,path,**kwargs):
                assert method=='GET' and path=='/v1/accounts/check'
                return {'state':'running'}
            app.api.call=checking
            await app.callback(99,{'data':submit})
            assert len(db.recent_tasks(99))==1
            assert 'Проверка ещё не завершена' in app.tg.out[-1][1]
            assert db.draft(99)['step']=='review'
    asyncio.run(run())


def test_owner_session_breakdown_is_scoped_and_uses_individual_statuses():
    async def run():
        app=new_app()
        with closing(app.db):
            calls=[]
            statuses=['active']*42+['web_only']*110+['expired']*576+['unknown']*2
            async def page(offset,limit=200,**kwargs):
                calls.append(offset)
                return {'accounts':[{'accountId':f'id{i}','status':s} for i,s in
                        enumerate(statuses[offset:offset+limit],offset)],'total':730,
                        'counts':{'active':119,'webOnly':110}}
            app.api.account_page=page
            await app.callback(7,{'data':'ac:health'})
            assert not calls
            await app.callback(99,{'data':'ac:health'})
            body=app.tg.out[-1][1]
            assert 'Активные сессии</td><td>42' in body and 'Только веб</td><td>110' in body
            assert 'Истекли</td><td>576' in body and 'Статус неизвестен</td><td>2' in body
            assert '119' not in body
    asyncio.run(run())


def test_cleanup_does_not_delete_if_equal_size_list_changed():
    async def run():
        app=new_app()
        with closing(app.db):
            rows={'a':{'status':'expired'}}

            async def scoped(folder):
                return dict(rows)

            async def active():
                return []

            original=app.api.call
            async def call(method,path,**kwargs):
                if path=='/v1/posts/queue':return {'active':0}
                return await original(method,path,**kwargs)

            app.api.call=call
            app.api.accounts_in_folder=scoped
            app.api.active_tasks=active
            await app.callback(99,{'data':'ac:expired:all:ask'})
            apply=button_callback(app,'ac:expired_apply:')
            rows['b']=rows.pop('a')
            await app.callback(99,{'data':apply})
            assert 'Ничего не удалено' in app.tg.out[-1][1]
            assert not any(method=='DELETE' for method,_,_ in app.api.calls)
    asyncio.run(run())
