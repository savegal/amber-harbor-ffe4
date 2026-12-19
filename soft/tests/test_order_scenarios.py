"""Cross-check the selections shown in Telegram with the order that reaches the worker."""
import asyncio
from contextlib import closing
from copy import deepcopy
from itertools import product
import json

import pytest

from proxima_bot.api import ApiError, Tokora
from proxima_bot.catalog import build_payload, validate_like_links, validate_reply_links
from proxima_bot.config import Config
from proxima_bot.db import now
from proxima_bot.message_privacy import neutral_telegram_payload
from proxima_bot.operations import load_spec, valid_body
from proxima_bot.order_form import complete_order_form
from proxima_bot.order_images import valid_order_images
from proxima_bot.order_limits import FORM_LIMITS, check_order_volume
from proxima_bot.order_templates import template_values
from proxima_bot.presentation import task_has_replies
from proxima_bot.worker import Worker
from test_api_coverage import sample
from test_extended import button_callback, collected_cid, new_app, select_order_template
from test_guided_order_form import click, options
from test_order_flows import VIDEO, VIDEO_ID, OrderProvider


@pytest.fixture
def app():
    bot=new_app()
    with closing(bot.db):
        yield bot


def worker(app):
    return Worker(app.db,app.api,app.tg,Config('fake','fake',99,dispatch_enabled=True))


@pytest.mark.parametrize('mode',['publish','reply_links','keyword_reply'])
def test_volume_and_material_combinations(mode):
    async def run():
        schema=load_spec()['components']['schemas']['TaskSettingsPatch']
        caps=[{},dict(commentsPerVideo=1,repliesPerComment=1,repliesPerVideo=2,likesPerComment=0,likesPerReply=0),
              dict(commentsPerVideo=20,repliesPerComment=2,repliesPerVideo=15,likesPerComment=5,likesPerReply=7)]
        placements=[(),('comments',),('replies',),('comments','replies')]
        for main,reply,photos,quantity,limits in product([False,True],[False,True],placements,[0,1,3,100],caps):
            has_main=main or 'comments' in photos
            has_reply=bool(quantity and (reply or 'replies' in photos))
            if mode!='publish' and has_main:continue
            if not (has_main or has_reply):continue
            data=complete_order_form(mode,{
                'name':'test','comments':['Main'] if main else [],'replies':['Reply'] if reply else [],
                'videos':[VIDEO_ID],'reply_links':[VIDEO_ID+':'+collected_cid(1)],'keywords':['test'],
                'personal_photo_targets':list(photos),FORM_LIMITS:limits,
                'options':{'repliesPerComment':quantity,'likesPerComment':15,'likesPerReply':10}})
            images={key:['file'] for key in photos if key!='replies' or quantity}
            data['order_photos']=images
            payload=await build_payload(None,mode,data,['a1'],defer_resolution=True)
            check_order_volume(limits,payload)
            settings=payload['settings']
            assert (settings['commentsPerVideo']>0)==has_main
            assert (settings['repliesPerVideo']>0)==has_reply
            assert bool(payload['assets']['replyTexts'])==bool(reply and quantity)
            assert settings['likeEnabled']==(settings['likeComments'] or settings['likeReplies'])
            assert payload['disableCommentPhotos']==('comments' not in images)
            assert payload['disableReplyPhotos']==('replies' not in images)
            assert not images or valid_order_images(images)
            assert valid_body(schema,settings)
    asyncio.run(run())


@pytest.mark.parametrize('link', [VIDEO, VIDEO+'?comment_id=', VIDEO+'?cid=wrong', 'https://www.tiktok.com/@author'])
@pytest.mark.parametrize('parse',[validate_reply_links,validate_like_links])
def test_wrong_comment_url_has_a_line_number_before_queueing(parse,link):
    with pytest.raises(ValueError,match='Строка 2'):
        parse(['https://vt.tiktok.com/short/',link])


def test_publish_deduplicates_video_and_id_and_disables_replies(app):
    async def run():
        await app.callback(7,{'data':'new:publish'})
        await select_order_template(app,7,'publish',comments=['Комментарий'],replies=['Не публиковать'])
        await app.input_draft(7,VIDEO+'\n'+VIDEO_ID)
        await app.input_draft(7,'Комментарии: 7\nОтветы: 0\nЛайки: 0')
        await click(app,'wiz:quick:')
        text=app.tg.out[-1][1]
        assert 'Основных комментариев: до 7' in text and 'Не публиковать' not in text
        submit=button_callback(app,'wiz:submit:')
        for _ in range(2):
            await app.callback(7,{'data':submit})
        job,=app.db.recent_tasks(7)
        payload=json.loads(job['payload_json'])
        assert payload['awemeIds']==[VIDEO_ID] and payload['submittedTargets']['awemeIds']==[VIDEO,VIDEO_ID]
        assert not payload['assets']['replyTexts'] and not payload['settings']['likeEnabled']
        assert not task_has_replies(job)
    asyncio.run(run())


def test_saved_collection_job_keeps_custom_count_and_filters_without_reusing_video(app):
    async def run():
        original={'awemeIds':[VIDEO_ID],'settings':{'fetchCount':17,'collectAll':False,'includeReplies':True,
                                                   'fetchKeywords':['камера','обзор']}}
        await app.save_order_template(7,'Обзор','fetch',{'job':original},'tasks')
        values=app.db.draft(7)['data']['values']
        assert values['fetch_count']==17 and values['fetch_replies']
        assert values['fetch_keywords']==['камера','обзор'] and 'videos' not in values
        await click(app,'lt:save:')
        item,=app.db.templates(7)
        review=app.db.template_review(7,item['template_id'])
        app.db.decide_template_review(99,review['revision'],True)
        await app.from_template(7,item['template_id'])
        await app.input_draft(7,'https://www.tiktok.com/@example')
        assert app.db.draft(7)['step']=='videos'
        await app.input_draft(7,VIDEO)
        await click(app,'wiz:quick:')
        await click(app,'wiz:submit:')
        payload=json.loads(app.db.recent_tasks(7)[0]['payload_json'])
        assert all(payload['settings'][key]==value for key,value in original['settings'].items())
    asyncio.run(run())


@pytest.mark.parametrize('mode',['commentlike','source_reply'])
def test_bad_quantities_stay_on_input_without_python_errors(app,mode):
    async def run():
        step='likes' if mode=='commentlike' else 'target_count'
        app.save_wizard_step(7,mode,step,{'name':'Тест','source_task':'test'})
        for text in ['1_0','+3','42.5','два','0']:
            await app.input_draft(7,text)
            assert app.db.draft(7)['step']==step
            assert 'Проверь ввод' in app.tg.out[-1][1] and 'invalid literal' not in app.tg.out[-1][1]
    asyncio.run(run())


@pytest.mark.parametrize('view',['all','comments','replies'])
def test_filtered_replies_keep_sort_and_exact_cids_through_submission_and_launch(app,view):
    class Provider(OrderProvider):
        async def call(self,method,path,**kwargs):
            if path.endswith('/collected/comments'):
                return {'items':[{'kind':'comment','cid':collected_cid(4),'text':'Проверка'}],
                        'total':3,'parents':{},'offset':0,'more':True}
            if path.endswith('/collected/targets'):
                assert kwargs['params']=={'view':view,'sort':'new'}
                targets=[{'videoId':VIDEO_ID,'commentId':collected_cid(i),
                          **({'parentId':collected_cid(1)} if view=='replies' or (view=='all' and i==4) else {})}
                         for i in (4,3,2)]
                return {'items':targets,'total':3}
            if path.endswith('/reply-plan'):
                assert kwargs['payload']['targetIds']==[collected_cid(4),collected_cid(3)]
                return {'selected':2,'videos':1}
            raise AssertionError(path)

    async def run():
        app.api=Provider()
        app.db.set_order_volume_cap(99,'repliesPerVideo',2)
        source=app.db.queue_task(7,'Исходный сбор','fetch',{'assets':{'accountIds':['acc7']}})
        app.db.transition(source,'completed',upstream_id='collection')
        path=f'threads:{source}:{view}:new:'
        await app.callback(8,{'data':path+'reply'})
        assert app.db.draft(8) is None
        await app.callback(7,{'data':path+'0'})
        await click(app,path+'reply')
        assert 'Сначала новые' in app.tg.out[-1][1]
        await app.input_draft(7,'4')
        assert app.db.draft(7)['step']=='target_count'
        await app.input_draft(7,'2')
        await select_order_template(app,7,'source_reply',replies=['Мой ответ'])
        await click(app,'source:skip:')
        await click(app,'source:edit_targets:')
        await app.input_draft(7,'2')
        assert 'Сначала новые' in app.tg.out[-1][1]
        assert '<td>Ответов по плану</td><td>до 2</td>' in app.tg.out[-1][1]
        await click(app,'source:submit:')
        await worker(app).tick()
        sent,=app.api.started
        assert sent['sourceJob']=='collection' and sent['targetIds']==[collected_cid(4),collected_cid(3)]
        assert not {'replyLinks','filtered_ids','collection_filter','replySourceMode'} & sent.keys()
    asyncio.run(run())


def test_removed_filtered_reply_cannot_be_replaced_by_a_root_comment(app):
    async def run():
        async def call(method,path,**kwargs):
            if path.endswith('/collected/targets'):
                return {'items':[{'videoId':VIDEO_ID,'commentId':collected_cid(2),
                                  'parentId':collected_cid(1)}],'total':1}
            assert path.endswith('/reply-plan')
            raise ApiError('invalid_target',400)
        app.api.call=call
        source=app.db.queue_task(7,'Сбор','fetch',{'assets':{'accountIds':['acc7']}})
        app.db.transition(source,'completed',upstream_id='collection')
        await app.callback(7,{'data':f'threads:{source}:replies:new:reply'})
        await app.input_draft(7,'1')
        await select_order_template(app,7,'source_reply',replies=['Ответ'])
        await click(app,'source:skip:')
        assert 'Не удалось подтвердить' in app.tg.out[-1][1]
        await app.source_reply_preview(7)
        assert button_callback(app,'threads:')=='threads:'+source
        assert 'target_cids' not in app.db.draft(7)['data']
        assert len(app.db.recent_tasks(7))==1
    asyncio.run(run())


def test_photo_from_library_reenables_main_volume_in_reply_only_order(app):
    async def run():
        app.db.conn.execute('INSERT INTO personal_order_images VALUES (?,?,?,?,?,?)',
                            (7,'one','unique','private-file','photo','Моё фото'))
        await app.callback(7,{'data':'new:publish'})
        await select_order_template(app,7,'publish',replies=['Ответ'])
        await app.input_draft(7,VIDEO)
        await click(app,'wiz:quick:')
        assert app.db.draft(7)['data']['options']['commentsPerVideo']==0
        await click(app,'images:order:')
        await click(app,'images:order:comments:0:')
        await click(app,'images:order:comments:0:one:')
        await click(app,'wiz_continue')
        assert 'Основных комментариев: до 1' in app.tg.out[-1][1]
        data=app.db.draft(7)['data']
        data['options']['commentsPerVideo']=0
        assert complete_order_form('publish',data)['options']['commentsPerVideo']==1
        await click(app,'wiz:submit:')
        payload=json.loads(app.db.recent_tasks(7)[0]['payload_json'])
        assert payload['settings']['commentsPerVideo']==1
        assert payload['orderPhotos']=={'comments':['private-file']}
        assert payload['assets']['replyTexts']==['Ответ']
        template=template_values({'payload':json.dumps({'job':payload}),'mode':'publish','name':'Пример'})
        assert 'photo_mode' not in template and 'private-file' not in str(template)
    asyncio.run(run())


def test_scheduled_replies_can_be_changed_and_wait_for_launch(app,monkeypatch):
    async def run():
        app.api=OrderProvider()
        async def call(method,path,**kwargs):
            if path.endswith('/collected/targets'):
                return {'total':1,'items':[{'videoId':VIDEO_ID,'commentId':collected_cid(1)}]}
            assert path.endswith('/reply-plan')
            return {'selected':1,'videos':1}
        app.api.call=call
        source=app.db.queue_task(7,'Сбор','fetch',{'assets':{'accountIds':['acc7']}})
        app.db.transition(source,'completed',upstream_id='collection')
        await app.callback(7,{'data':'source_reply:'+source})
        await app.input_draft(7,'1')
        await select_order_template(app,7,'source_reply',replies=['Ответ'])
        await click(app,'source:skip:')
        await click(app,'source:edit_when:')
        await app.input_draft(7,'потом')
        assert 'Проверь ввод' in app.tg.out[-1][1]
        start=now()
        await click(app,'source:delay_15:')
        assert 'не раньше' in app.tg.out[-1][1]
        await click(app,'source:edit_when:')
        await click(app,'source:skip:')
        assert 'fire_at' not in app.db.draft(7)['data']
        await click(app,'source:edit_when:')
        await click(app,'source:delay_60:')
        await click(app,'source:submit:')
        task=app.db.recent_tasks(7)[0]
        assert start+3600<=task['fire_at']<=now()+3600
        runner=worker(app)
        await runner.tick()
        assert not app.api.started
        monkeypatch.setattr('proxima_bot.db.now',lambda:task['fire_at'])
        await runner.tick()
        assert app.api.started[0]['targetIds']==[collected_cid(1)]
    asyncio.run(run())


@pytest.mark.parametrize('status',[413,415,422])
def test_bad_image_rejection_cannot_retry_forever(app,status):
    async def run():
        app.api=OrderProvider()
        async def fetch(*args):return b'\x89PNG\r\n\x1a\nx','a.png'
        async def upload(*args,**kwargs):raise ApiError('upload_failed',status)
        app.tg.fetch_upload=fetch
        app.api.upload=upload
        tid=app.db.queue_task(7,'Фото','publish',{'assets':{'accountIds':['acc7']},'awemeIds':[VIDEO_ID],
                              'usePhoto':True,'orderPhotos':{'comments':['photo']}})
        runner=worker(app)
        await runner.tick()
        assert app.db.task(tid)['state']=='failed' and app.db.task(tid)['error_code']=='invalid_photo'
        assert not app.api.started and app.db.next_eligible(99) is None
    asyncio.run(run())


def test_single_missing_proxy_does_not_stall_other_orders(app):
    async def run():
        app.api=OrderProvider()
        app.db.grant(8,30)
        first,second=[app.db.queue_task(uid,'Сбор','fetch',{'assets':{'accountIds':[f'acc{uid}']},'awemeIds':[VIDEO_ID]})
                      for uid in (7,8)]
        runner=worker(app)
        app.api.issue=ApiError('missing_proxies',400)
        await runner.tick()
        app.api.issue=None
        await runner.tick()
        assert app.db.task(first)['state']=='queued' and app.db.task(first)['target_retry_at']>0
        assert app.db.task(second)['state']=='running'
    asyncio.run(run())


@pytest.mark.parametrize('mismatch',[{'kind':'commentlike'},{'name':'Чужой заказ'}])
def test_start_with_unrelated_success_never_binds_another_result(app,mismatch):
    async def run():
        app.api=OrderProvider()
        async def start(payload):return {'id':'other','state':'running',**mismatch}
        app.api.start=start
        tid=app.db.queue_task(7,'Сбор','fetch',{'assets':{'accountIds':['acc7']},'awemeIds':[VIDEO_ID]})
        await worker(app).tick()
        assert app.db.task(tid)['state']=='reconcile' and not app.db.task(tid)['upstream_id']
    asyncio.run(run())



@pytest.mark.parametrize('kind',['video','photo'])
def test_media_selection_pagination_and_stale_button(app,kind):
    async def run():
        writes=[]
        draft={'id':'media','kind':kind,'photos':[{'id':'photo-1'},{'id':'photo-2'}]}
        settings=sample(load_spec()['components']['schemas']['PostSettings'])
        settings.update(allAccounts=True,accountIds=['ignored'])
        async def provider(method,path,**kwargs):
            if path=='/v1/posts/drafts/media':return draft
            if path=='/v1/posts/settings':return settings
            assert path=='/v1/posts/plan'
            writes.append(kwargs['payload'])
            return {'id':'plan','state':'checking','drafts':[{'id':'media','kind':kind}]}
        async def account_page(offset,limit):
            return {'accounts':[{'accountId':f'a{i}','profile':{'username':f'user{i}'}}
                                for i in range(offset,min(9,offset+limit))],'total':9}
        app.api.call=provider
        app.api.account_page=account_page
        await app.begin_media_order(99,'media')
        if kind=='photo':assert 'Фото в карусели' in app.tg.out[-1][1]
        await click(app,'mo:edit_accountIds:',99)
        await click(app,'mo:page_0:',99)
        assert '@user0' in str(app.tg.out[-1][2])
        stale=button_callback(app,'mo:account_0:')
        await click(app,'mo:account_1:',99)
        await click(app,'mo:page_1:',99)
        await app.callback(99,{'data':stale})
        assert 'устарела' in app.tg.out[-1][1]
        await app.media_order_screen(99)
        await click(app,'mo:account_0:',99)
        await click(app,'mo:back:',99)
        await click(app,'mo:prepare:',99)
        body,=writes
        assert body['settings']['accountIds']==['a1','a8'] and not body['settings']['allAccounts']
        assert valid_body(load_spec()['components']['schemas']['PostPlanRequest'],body)
    asyncio.run(run())


def test_carousel_change_before_prepare_does_not_overwrite_draft(app):
    async def run():
        draft={'id':'media','kind':'photo','photos':[{'id':'first'},{'id':'second'}]}
        async def call(method,path,**kwargs):
            assert method=='GET'
            if path=='/v1/posts/settings':return sample(load_spec()['components']['schemas']['PostSettings'])
            return draft
        app.api.call=call
        await app.begin_media_order(99,'media')
        await click(app,'mo:edit_description:',99)
        await app.input_draft(99,'Подпись')
        draft['photos'].reverse()
        await click(app,'mo:prepare:',99)
        assert 'изменилось' in app.tg.out[-1][1]
        assert app.db.draft(99)['data']['settings']['description']=='Подпись'
    asyncio.run(run())


@pytest.mark.parametrize('change',[{'accounts':[{'id':'new'}]},{'postsTotal':3},{'drafts':[{'kind':'video','id':'new'}]},
                                   {'settings':{'perAccount':2,'description':'Другая подпись'}}])
def test_same_plan_id_with_changed_selection_requires_a_new_confirmation(app,change):
    async def run():
        plan={'id':'plan','state':'ready','postsTotal':1,'accounts':[{'id':'old'}],
              'drafts':[{'kind':'video','id':'old'}],'settings':{'perAccount':1,'description':'Текст'}}
        async def call(method,path,**kwargs):
            assert method=='GET'
            return deepcopy(plan)
        app.api.call=call
        await app.callback(99,{'data':'plan_confirm:plan'})
        confirm=button_callback(app,'owner_do:plan_launch:')
        plan.update(change)
        await app.callback(99,{'data':confirm})
        assert 'План изменился' in app.tg.out[-1][1]
        await app.callback(99,{'data':confirm})
        assert app.db.draft(99) is None
    asyncio.run(run())


@pytest.mark.parametrize('target,response',[('video',{}),('album_media',{'id':'other','photos':[{'id':'1'}]})])
def test_unverified_upload_never_shows_success(app,target,response):
    async def run():
        async def fetch(*args):
            return (b'0000ftypisom0000' if target=='video' else b'\x89PNG\r\n\x1a\nx'),'file'
        async def upload(*args,**kwargs):return response
        app.tg.fetch_upload=fetch
        app.api.upload=upload
        await app.upload_intro(99,target)
        await app.handle_upload(99,{'document':{'file_id':'file'}})
        assert 'не подтвержден' in app.tg.out[-1][1]
        assert app.db.draft(99)['step']==target
    asyncio.run(run())


def test_service_names_are_hidden_in_member_messages_and_template_download(app):
    text='Tokora'+'\u200b Flash Crypto Pay Boost Likes xRocket https://dashboard.flash.io/orders @CryptoBot https://t.me/xRocket'
    html='<p>To&#107;ora и '+text+'</p><a href="https://boost-project.pro/orders">Отчёт</a>'
    payment='https://t.me/CryptoBot?start=invoice'
    keyboard={'inline_keyboard':[[{'text':'Оплатить в USDT','url':payment},
                                  {'text':'Открыть','url':'https://flashproxy.com/dashboard'},
                                  {'text':'Токора','copy_text':{'text':'To\u200bkora'}}]]}
    data=neutral_telegram_payload({'rich_message':{'html':html},'reply_markup':keyboard,'caption':text})
    buttons=data['reply_markup']['inline_keyboard'][0]
    assert len(buttons)==2 and buttons[0]['url']==payment
    content=app.template_download(7,text).decode()
    assert app.template_download(99,text).decode()==text
    assert 'cryptobot' not in (content+data['caption']+data['rich_message']['html']).casefold()
    for term in ('tokora','токора','flash','boost','crypto pay','xrocket'):
        assert term not in (content+str(data)).casefold()


@pytest.mark.parametrize('mode',['publish','fetch','keyword_reply','reply_links','commentlike','usernames','feedwarm'])
def test_actual_task_request_contains_only_documented_fields(app,mode):
    async def run():
        app.api=OrderProvider()
        sent=[]
        client=Tokora(None,'https://example.invalid','fake')
        async def capture(method,path,**kwargs):
            assert method=='POST' and path=='/v1/tasks' and kwargs['retries']==0
            sent.append(kwargs['payload'])
            return {'id':'job','state':'running','kind':kwargs['payload']['kind'],'name':kwargs['payload']['name']}
        client.call=capture
        app.api.start=client.start
        await options(app,mode)
        await click(app,'wiz:quick:')
        await click(app,'wiz:submit:')
        await worker(app).tick()
        wire,=sent
        schema=load_spec()['components']['schemas']
        assert valid_body(schema['TaskStart'],wire)
        for name,part in [('TaskStart',wire),('TaskAssets',wire.get('assets',{})),('TaskSettingsPatch',wire['settings'])]:
            assert not set(part)-schema[name]['properties'].keys()
        assert wire['accountFolder'] and 'accountIds' not in wire.get('assets',{})
        assert app.db.recent_tasks(7)[0]['state']=='running'
    asyncio.run(run())
