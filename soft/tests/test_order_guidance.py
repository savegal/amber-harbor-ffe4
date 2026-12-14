import asyncio
import json
from contextlib import closing

import pytest

from proxima_bot.config import Config
from proxima_bot.db import Store, now
from proxima_bot.order_limits import LIMITS_HOLD, OrderVolumeError
from proxima_bot.presentation import task_notices
from proxima_bot.worker import Worker
from test_extended import button_callback, new_app, seed_approved_template
from test_order_flows import VIDEO
from test_worker import FakeTelegram, FakeTokora


def actions(app):
    return {b.get('callback_data') for row in app.tg.out[-1][2]['inline_keyboard'] for b in row}


def test_owner_volume_editor_rejects_values_above_supported_maximum_and_restores_default():
    async def run():
        app=new_app()
        with closing(app.db) as db:
            route={'data':'adm:vfield:repliesPerComment'}
            await app.callback(7,route)
            assert db.draft(7) is None
            await app.callback(99,route)
            await app.input_draft(99,'101')
            assert 'Допустимо от 1 до 100' in app.tg.out[-1][1]
            assert not db.order_volume_caps()
            await app.input_draft(99,'50')
            assert db.order_volume_caps()=={'repliesPerComment':50}
            await app.callback(99,{'data':'adm:vreset:repliesPerComment'})
            assert not db.order_volume_caps()
            # Custom field accepts up to 100 replies per comment.
            tid=seed_approved_template(app,7,'Ответы','reply_links',{'draft':{'replies':['Ответ']}})
            await app.callback(7,{'data':'new:reply_links'})
            await app.callback(7,{'data':button_callback(app,'wiz:tpl_'+tid+':')})
            await app.input_draft(7,VIDEO+':7430000000000000000')
            token=db.draft(7)['data']['wizard_token']
            await app.callback(7,{'data':f'wiz:form_repliesPerComment:{token}'})
            await app.input_draft(7,'100')
            await app.callback(7,{'data':button_callback(app,'wiz:quick:')})
            await app.callback(7,{'data':button_callback(app,'wiz:submit:')})
            assert json.loads(db.recent_tasks(7)[0]['payload_json'])['settings']['repliesPerComment']==100
    asyncio.run(run())


def test_member_form_applies_caps_to_template_and_stale_confirmation_cannot_bypass_them():
    async def run():
        app=new_app()
        with closing(app.db) as db:
            caps={'commentsPerVideo':7,'repliesPerComment':2,'repliesPerVideo':9,'likesPerComment':0}
            for key,value in caps.items():db.set_order_volume_cap(99,key,value)
            tid=seed_approved_template(app,7,'Шаблон','publish',{'draft':{
                'comments':['Комментарий'],'replies':['Ответ'],
                'options':{'commentsPerVideo':50,'repliesPerComment':3,'likesPerComment':15},
            }})
            await app.callback(7,{'data':'new:publish'})
            await app.callback(7,{'data':button_callback(app,'wiz:tpl_'+tid+':')})
            await app.input_draft(7,VIDEO)
            token=db.draft(7)['data']['wizard_token']
            await app.callback(7,{'data':f'wiz:pick_commentsPerVideo_25:{token}'})
            assert 'Допустимо от 1 до 7' in app.tg.out[-1][1]
            await app.callback(7,{'data':button_callback(app,'wiz:quick:')})
            settings=db.draft(7)['data']['options']
            assert all(settings[key]==value for key,value in caps.items())
            submit=button_callback(app,'wiz:submit:')
            db.set_order_volume_cap(99,'commentsPerVideo',5)
            await app.callback(7,{'data':submit})
            assert not db.recent_tasks(7)
            assert 'предел кабинета 5' in app.tg.out[-1][1]
            await app.callback(7,{'data':'wiz_continue'})
            await app.callback(7,{'data':button_callback(app,'wiz:submit:')})
            job,=db.recent_tasks(7)
            assert json.loads(job['payload_json'])['settings']['commentsPerVideo']==5
    asyncio.run(run())


def test_queue_holds_orders_above_a_new_cap_until_the_owner_raises_it():
    async def run():
        with closing(Store(':memory:')) as db:
            db.grant(7,30)
            db.assign(7,'acc7')
            payload={'assets':{'accountIds':['acc7']},'awemeIds':[VIDEO],
                     'settings':{'fetchCount':100,'collectAll':False}}
            tid=db.queue_task(7,'Сбор','fetch',payload)
            api=FakeTokora()
            worker=Worker(db,api,FakeTelegram(),Config('test','test',99,dispatch_enabled=True))
            db.set_order_volume_cap(99,'fetchCount',50)
            await worker.tick()
            held=db.task(tid)
            assert held['state']=='queued' and held['error_code']==LIMITS_HOLD
            assert 'предел кабинета 50' in held['preflight_json']
            assert not api.started
            with pytest.raises(OrderVolumeError):
                db.queue_task(7,'Сбор без предела','fetch',
                              {**payload,'settings':{'fetchCount':20,'collectAll':True}})
            db.set_order_volume_cap(99,'fetchCount',100)
            await worker.tick()
            assert db.task(tid)['state']=='running' and len(api.started)==1
    asyncio.run(run())


def test_collection_wizard_accepts_a_small_custom_volume_and_rejects_excess_likes():
    async def run():
        app=new_app()
        with closing(app.db) as db:
            db.set_order_volume_cap(99,'fetchCount',30)
            db.set_order_volume_cap(99,'likesPerItem',4)
            app.save_wizard_step(7,'fetch','fetch_count',{'name':'Сбор','videos':[VIDEO]})
            await app.show_wizard(7)
            assert any(action and action.startswith('wiz:fetch_30:') for action in actions(app))
            await app.input_draft(7,'18')
            assert db.draft(7)['data']['fetch_count']==18
            db.set_order_volume_cap(99,'likeLinks',1)
            payload={'assets':{'accountIds':['acc7']},'likesPerComment':4,
                     'likeLinks':['7420000000000000000:7420000000000000001','7420000000000000000:7420000000000000002']}
            with pytest.raises(OrderVolumeError,match='Ссылок на комментарии'):
                db.queue_task(7,'Лайки','commentlike',payload)
            with pytest.raises(OrderVolumeError,match='Лайков на цель'):
                db.queue_task(7,'Лайки','commentlike',{**payload,'likesPerComment':5,'likeLinks':payload['likeLinks'][:1]})
    asyncio.run(run())


def test_parallel_limit_preserves_draft_shows_progress_and_keeps_queue_fair():
    async def run():
        app=new_app()
        with closing(app.db) as db:
            db.grant(8,30)
            await app.callback(99,{'data':'adm:parallel:3'})
            await app.callback(99,{'data':'adm:edit:limit_active:7:2'})
            confirm=next(a for a in actions(app) if a and a.startswith('adm:apply:'))
            await app.callback(99,{'data':confirm})
            assert db.user_active_limit(7,99)==2 and db.user_active_limit(8,99)==3
            own={'assets':{'accountIds':['acc7']}}
            a=db.queue_task(7,'Первый', 'fetch',own)
            b=db.queue_task(7,'Второй', 'fetch',own)
            assert db.transition(a,'running',upstream_id='run-a',snapshot={'done':22,'total':40})
            assert db.transition(b,'paused',upstream_id='run-b',snapshot={'done':3,'total':40})
            app.save_wizard_step(7,'fetch','review',{'name':'Новый','videos':['7420000000000000000'],
                'fetch_count':100,'fetch_replies':False,'review_account_ids':['acc7']})
            token=db.draft(7)['data']['wizard_token']
            await app.callback(7,{'data':'wiz:submit:'+token})
            body=app.tg.out[-1][1]
            assert '22 / 40' in body and '3 / 40' in body
            assert {f'ordstop:{a}:{token}',f'ordstop:{b}:{token}','ordq:'+token}<=actions(app)
            assert db.draft(7) and len(db.recent_tasks(7))==2
            await app.callback(7,{'data':f'ordstop:{a}:{token}'})
            assert f'ordstopok:{a}:{token}' in actions(app)
            async def stop(job_id):
                assert job_id=='run-a'
                return {'id':job_id,'state':'stopped'}
            app.api.stop=stop
            await app.callback(7,{'data':f'ordstopok:{a}:{token}'})
            assert db.task(a)['state']=='stopping' and 'Остановка запрошена' in app.tg.out[-1][1]
            await app.callback(7,{'data':'ordq:'+token})
            await app.callback(7,{'data':'ordq:'+token})
            new=db.recent_tasks(7)[0]
            assert new['state']=='queued' and len(db.recent_tasks(7))==3
            assert not db.claim_start(new['task_id'],'queued',99,max_active=5)
            other=db.queue_task(8,'Другой участник','fetch',{'assets':{'accountIds':['acc8']}})
            assert db.next_eligible(99)['task_id']==other
            assert db.transition(a,'completed')
            assert db.next_eligible(99)['task_id']==new['task_id']
    asyncio.run(run())


def test_stale_attempt_at_a_hidden_collection_does_not_open_a_draft():
    async def run():
        app=new_app()
        with closing(app.db) as db:
            for mode in ('fetch','feedwarm','usernames'):
                await app.callback(99,{'data':f'adm:collection:{mode}:0'})
                assert not db.order_mode_visible(mode)
                assert app.mode_restricted(7,mode) and app.mode_restricted(99,mode)
                await app.callback(7,{'data':'new:'+mode})
                assert db.draft(7) is None
                await app.callback(99,{'data':f'adm:collection:{mode}:1'})
                assert db.order_mode_visible(mode)
    asyncio.run(run())


def test_owner_can_hide_likes_and_direct_replies_without_hiding_replies_from_collection():
    async def run():
        app=new_app()
        with closing(app.db) as db:
            await app.admin_order_modes(99)
            assert {'adm:visibility:commentlike:0','adm:visibility:reply_links:0'}<=actions(app)
            await app.callback(7,{'data':'adm:visibility:commentlike:0'})
            assert db.order_mode_visible('commentlike')
            for mode in ('commentlike','reply_links'):
                await app.callback(99,{'data':f'adm:visibility:{mode}:0'})
                assert app.mode_restricted(7,mode) and app.mode_restricted(99,mode)
                await app.callback(7,{'data':'new:'+mode})
                assert db.draft(7) is None
            await app.create(7)
            assert {'new:reply_links','new:commentlike'}.isdisjoint(actions(app))
            assert not app.mode_restricted(7,'source_reply')
            for mode in ('commentlike','reply_links'):
                await app.callback(99,{'data':f'adm:visibility:{mode}:1'})
                assert db.order_mode_visible(mode)
            await app.create(7)
            assert {'new:reply_links','new:commentlike'}<=actions(app)
    asyncio.run(run())


def test_template_hint_compares_actual_texts_only_for_the_author():
    app=new_app()
    with closing(app.db) as db:
        template={'template_id':'template','name':'Первое название'}
        for index in range(20):
            tid=db.queue_task(7,'Заказ','publish',{'assets':{'accountIds':['acc7'],'commentTexts':['Один', 'Два']},
                'orderTemplateId':'template','orderTemplate':'Прежнее название'})
            assert db.transition(tid,'completed',upstream_id=f'remote{index}',snapshot={'published':10,'attempts':20})
        assert '20 заказах' in app.template_hint(7,template,[' Два ','Один'],[])
        assert not app.template_hint(7,template,['Новый вариант'],[])
        assert not app.template_hint(8,template,['Один','Два'],[])


def test_low_rate_is_reported_once_after_final_settlement():
    async def run():
        app=new_app()
        with closing(app.db) as db:
            task=db.queue_task(7,'Ответы','publish',{'assets':{'accountIds':['acc7']}})
            since=now()
            stats={'published':1,'attempts':101,'settleUntil':since+600}
            assert db.transition(task,'completed',upstream_id='remote',snapshot=stats,observed_at=since)
            await app.notify_low_publication_rates()
            assert not app.tg.out and not any('1%' in note for note in task_notices(db.task(task),False))
            assert db.transition(task,'completed',snapshot=stats,observed_at=since+601)
            await app.notify_low_publication_rates()
            await app.notify_low_publication_rates()
            assert len(app.tg.out)==1 and app.tg.out[0][0]==99
            assert '1 из 101' in app.tg.out[0][1]
            assert any('больше разных вариантов' in note for note in task_notices(db.task(task),False))
    asyncio.run(run())
