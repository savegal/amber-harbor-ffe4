import asyncio
import json

import pytest

from proxima_bot.extended import order_video_links, public_video_link
from test_extended import approved_order_data, button_callback, new_app


VIDEO='7420000000000000000'
LINK='https://www.tiktok.com/share/video/'+VIDEO


def queue(app,kind,payload):
    return app.db.queue_task(7,'Заказ',kind,{'assets':{'accountIds':['acc7']},**payload})


def test_video_targets_accept_ids_comment_pairs_and_sanitized_links():
    assert public_video_link(VIDEO)==LINK
    assert public_video_link(VIDEO+':7430000000000000000')==LINK
    assert public_video_link('https://www.tiktok.com/@author/video/'+VIDEO+'?token=secret')==LINK
    assert public_video_link('https://vt.tiktok.com/abc/?token=secret')=='https://vt.tiktok.com/abc/'
    assert public_video_link('https://evil.example/video/'+VIDEO)==''
    assert public_video_link('javascript:alert(1)')==''
    assert order_video_links({'awemes':[{'awemeId':VIDEO,'url':'https://evil.example'}]},
                             {'awemeIds':[VIDEO],'replyLinks':[VIDEO+':123'],'likeLinks':[LINK]})==[LINK]


@pytest.mark.parametrize('kind',['publish','keyword_reply','fetch','commentlike','usernames','feedwarm'])
def test_local_cards_offer_original_videos_before_execution(kind):
    app=new_app()
    try:
        tid=queue(app,kind,{'awemeIds':[VIDEO]})
        assert 'videos:'+tid in str(app.render_task(app.db.task(tid))[2])
    finally:
        app.db.close()


def test_queued_order_opens_original_without_api_and_hides_it_from_other_users():
    async def run():
        app=new_app()
        try:
            tid=queue(app,'publish',{'awemeIds':[VIDEO]})
            await app.callback(7,{'data':'videos:'+tid})
            assert LINK in app.tg.out[-1][1] and 'task:'+tid in str(app.tg.out[-1][2])
            assert not app.api.calls
            await app.callback(8,{'data':'videos:'+tid})
            assert LINK not in app.tg.out[-1][1] and 'не найден' in app.tg.out[-1][1]
            assert not app.api.calls
        finally:
            app.db.close()
    asyncio.run(run())


def test_workspace_originals_fall_back_to_ids_and_old_video_button_still_works():
    async def run():
        app=new_app()
        async def task(tid):
            assert tid=='remote'
            return {'id':tid,'name':'С сайта','kind':'commentlike','state':'completed',
                    'awemes':[{'awemeId':VIDEO}]}
        app.api.task=task
        try:
            card=await app.read_workspace_task('remote')
            assert 'videos:remote' in str(app.render_workspace_task(card)[2])
            await app.callback(99,{'data':'videos:remote'})
            assert LINK in app.tg.out[-1][1]
            assert 'cabinet_task:remote' in str(app.tg.out[-1][2])
            await app.callback(99,{'data':'wt:videos:remote'})
            assert LINK in app.tg.out[-1][1]
        finally:
            app.db.close()
    asyncio.run(run())


def test_originals_paginate_all_targets_and_deduplicate():
    async def run():
        app=new_app()
        ids=[str(int(VIDEO)+i) for i in range(25)]
        try:
            tid=queue(app,'publish',{'awemeIds':ids+ids})
            await app.callback(7,{'data':'videos:'+tid})
            text=app.tg.out[-1][1]
            assert text.count('<a href=')==10 and 'Всего · 25' in text
            assert 'videos:'+tid+':1' in str(app.tg.out[-1][2])
            await app.callback(7,{'data':'videos:'+tid+':1'})
            text=app.tg.out[-1][1]
            assert text.count('<a href=')==10 and '11. <a href=' in text
            assert ids[0] not in text and ids[10] in text
            await app.callback(7,{'data':'videos:'+tid+':9999999'})
            assert app.tg.out[-1][1].count('<a href=')==5 and 'стр. 3' in app.tg.out[-1][1]
        finally:
            app.db.close()
    asyncio.run(run())


@pytest.mark.parametrize('source_key',['sourceJob','likeSourceJob'])
def test_source_orders_do_not_show_found_videos_as_submitted_links(source_key):
    async def run():
        app=new_app()
        async def task(tid):
            pytest.fail(f'Unexpected remote lookup for input links: {tid}')
        app.api.task=task
        try:
            tid=queue(app,'publish',{source_key:'source'})
            await app.order_videos(7,tid)
            assert 'ссылки не добавляли' in app.tg.out[-1][1]
        finally:
            app.db.close()
    asyncio.run(run())


def test_running_local_order_without_input_keeps_results_action():
    async def run():
        app=new_app()
        async def task(tid):
            pytest.fail(f'Unexpected remote lookup for input links: {tid}')
        app.api.task=task
        try:
            tid=queue(app,'publish',{})
            app.db.transition(tid,'running',upstream_id='remote',snapshot={'awemes':[{'awemeId':VIDEO}]})
            await app.order_videos(7,tid)
            assert LINK not in app.tg.out[-1][1]
            assert 'entries:'+tid in str(app.tg.out[-1][2])
        finally:
            app.db.close()
    asyncio.run(run())


def test_collection_summary_contains_openable_videos_in_both_message_formats():
    async def run():
        app=new_app()
        async def provider(method,path,**kwargs):
            assert (method,path)==('GET','/v1/tasks/remote/collected/videos')
            return {'comments':4,'replies':2,'items':[{'awemeId':VIDEO,'comments':4,'replies':2}]}
        app.api.call=provider
        rendered=[]
        async def rich(uid,html,plain,markup):
            rendered.extend([html,plain,json.dumps(markup)])
        app.tg.rich=rich
        try:
            tid=queue(app,'fetch',{'awemeIds':[VIDEO]})
            app.db.transition(tid,'completed',upstream_id='remote')
            await app.collected_videos(7,tid)
            assert all(LINK in text for text in rendered[:2])
            assert 'videos:'+tid in rendered[2]
        finally:
            app.db.close()
    asyncio.run(run())


def test_short_link_order_keeps_the_submitted_link_after_launch():
    async def run():
        app=new_app()
        short='https://vt.tiktok.com/ZSGj5C2Py/'
        try:
            tid=queue(app,'publish',{'awemeIds':[short]})
            app.db.claim_start(tid,'queued',99,launch_payload={'kind':'publish','assets':{'accountIds':['acc7']},'awemeIds':[VIDEO]})
            app.db.transition(tid,'running',upstream_id='remote-short',snapshot={'id':'remote-short','awemes':[{'awemeId':VIDEO,'url':VIDEO}]})
            await app.callback(7,{'data':'videos:'+tid})
            body=app.tg.out[-1][1]
            assert 'Всего · 1' in body
            assert body.count('<a href=')==1 and LINK not in body and f'>{short}</a>' in body
            assert app.owner_order_video_links(app.db.task(tid))==[LINK]
            # Older orders can still show the original short link when the queued payload kept it.
            legacy=queue(app,'publish',{'awemeIds':[short]})
            app.db.transition(legacy,'running',upstream_id='remote-legacy',snapshot={'id':'remote-legacy','awemes':[{'awemeId':VIDEO,'url':short}]})
            await app.callback(7,{'data':'videos:'+legacy})
            assert 'Всего · 1' in app.tg.out[-1][1] and app.tg.out[-1][1].count('<a href=')==1
            assert f'>{short}</a>' in app.tg.out[-1][1]
        finally:
            app.db.close()
    asyncio.run(run())


def test_queued_wizard_preserves_full_links_separately_from_execution_ids():
    async def run():
        app=new_app()
        raw=f'https://www.tiktok.com/@creator/video/{VIDEO}'
        try:
            app.save_wizard_step(7,'publish','review',approved_order_data(app,7,'publish',{
                'name':'Видео заказа','videos':[raw],'comments':['Комментарий'],'replies':[],
            }))
            await app.show_wizard(7)
            await app.callback(7,{'data':button_callback(app,'wiz:submit:')})
            task,=app.db.recent_tasks(7)
            payload=json.loads(task['payload_json'])
            assert payload['awemeIds']==[VIDEO] and payload['submittedTargets']['awemeIds']==[raw]
            for uid in (7,99):
                await app.order_videos(uid,task['task_id'])
                assert f'<a href="{raw}">{raw}</a>' in app.tg.out[-1][1]
        finally:
            app.db.close()
    asyncio.run(run())


def test_like_order_keeps_the_video_url_given_with_a_comment_id():
    async def run():
        app=new_app()
        raw=f'https://www.tiktok.com/@creator/video/{VIDEO}'
        comment_id='7430000000000000001'
        submitted=f'{raw} {comment_id}'
        try:
            app.save_wizard_step(7,'commentlike','like_links',{'name':'Лайки'})
            await app.input_draft(7,submitted)
            data=app.db.draft(7)['data']
            app.save_wizard_step(7,'commentlike','review',{**data,'likes':5})
            await app.show_wizard(7)
            await app.callback(7,{'data':button_callback(app,'wiz:submit:')})
            task,=app.db.recent_tasks(7)
            payload=json.loads(task['payload_json'])
            assert payload['likeLinks']==[f'{VIDEO}:{comment_id}']
            assert payload['submittedTargets']['likeLinks']==[submitted]
            await app.order_videos(7,task['task_id'])
            assert f'<a href="{raw}">{raw} · ID комментария {comment_id}</a>' in app.tg.out[-1][1]
        finally:
            app.db.close()
    asyncio.run(run())
