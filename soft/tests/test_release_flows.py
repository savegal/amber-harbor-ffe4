import asyncio
import json
import re
from io import BytesIO
from unittest.mock import AsyncMock

from PIL import Image
import pytest

from proxima_bot.api import ApiError, Telegram, TelegramError
from proxima_bot.catalog import parse_feedwarm
from proxima_bot.config import Config
from proxima_bot.db import now
from proxima_bot.operations import operation_plan
from proxima_bot.worker import Worker

from test_extended import new_app
from test_worker import FakeTokora


class TelegramTransport(Telegram):
    def __init__(self, supports_rich=True):
        self.supports_rich = supports_rich
        self.calls = []

    async def call(self, method, data, **kwargs):
        self.calls.append((method,data))
        if method == 'sendRichMessage':
            if not self.supports_rich:
                raise TelegramError(404)
            return {'message_id':len(self.calls),'rich_message':{'blocks':[]}}
        if method == 'sendMessage':
            return {'message_id':len(self.calls)}
        return True


def test_long_html_has_valid_transport_markup():
    async def run():
        tg=TelegramTransport()
        text='<b>'+'&lt;'*1200+'</b>'
        await tg.send(7,text)
        assert tg.calls[-1][1]['text']==text
        assert tg.calls[-1][1]['parse_mode']=='HTML'
        await tg.send(7,'<b>'+'x'*4500+'</b>')
        assert len(tg.calls[-1][1]['text'])==4090
        assert 'parse_mode' not in tg.calls[-1][1]
    asyncio.run(run())


def test_photo_fallback_keeps_all_basic_actions():
    async def run():
        tg=TelegramTransport(supports_rich=False)
        current={'inline_keyboard':[[{'text':'Назад','callback_data':'home'}]]}
        fallback={'inline_keyboard':[[{'text':'Подробнее','callback_data':'details'}],*current['inline_keyboard']]}
        await tg.rich(7,'<h2>Превью</h2>','<b>Превью</b>',current,fallback_keyboard=fallback,photo=b'photo')
        method,data=tg.calls[-1]
        assert method=='sendPhoto' and data['reply_markup']==fallback
    asyncio.run(run())


def test_photo_fallback_sends_long_screen_and_its_buttons_separately():
    async def run():
        tg=TelegramTransport(supports_rich=False)
        markup={'inline_keyboard':[[{'text':'Назад','callback_data':'home'}]]}
        plain='<b>'+'&lt;'*1025+'</b>'
        await tg.rich(7,'<h2>Список</h2>',plain,fallback_keyboard=markup,photo_file_id='cover')
        assert [method for method,_ in tg.calls]==['sendRichMessage','sendPhoto','sendMessage']
        assert tg.calls[1][1]=={'chat_id':7,'photo':'cover'}
        assert tg.calls[2][1]['text']==plain and tg.calls[2][1]['reply_markup']==markup
    asyncio.run(run())


def test_cover_is_configured_independently_for_each_section():
    async def run():
        app=new_app()
        app.tg=TelegramTransport()
        try:
            sections={'accounts':'accounts','tasks':'tasks','proxies':'proxies','access':'access'}
            await app.callback(99,{'data':'home_cover:sections'})
            rows=app.tg.calls[-1][1]['reply_markup']['inline_keyboard']
            assert {f'home_cover:open:{section}' for section in sections}<={row[0]['callback_data'] for row in rows}
            for section in sections:
                await app.callback(99,{'data':f'home_cover:upload:{section}'})
                await app.handle({'message':{'chat':{'type':'private','id':99},'from':{'id':99},
                    'photo':[{'file_id':'cover-'+section}]}})
            for section,action in sections.items():
                await app.callback(7,{'data':action})
                method,payload=app.tg.calls[-1]
                assert method=='sendRichMessage'
                assert payload['rich_message']['media'][0]['media']['media']=='cover-'+section
                assert payload['reply_markup']['inline_keyboard']
            await app.show_home(7)
            assert 'media' not in app.tg.calls[-1][1]['rich_message']
            await app.callback(99,{'data':'home_cover:open:accounts'})
            rows=app.tg.calls[-1][1]['reply_markup']['inline_keyboard']
            remove=next(button['callback_data'] for row in rows for button in row
                        if button['callback_data'].startswith('home_cover:remove:accounts:'))
            await app.callback(99,{'data':remove})
            assert not app.home_cover_id('accounts') and app.home_cover_id('proxies')=='cover-proxies'
        finally:
            app.db.close()
    asyncio.run(run())


@pytest.mark.parametrize('supports_rich',[True,False])
def test_home_cover_upload_and_remove_keeps_main_menu_actions(supports_rich):
    async def run():
        app=new_app()
        app.tg=TelegramTransport(supports_rich)
        try:
            await app.callback(7,{'data':'home_cover:upload'})
            assert app.db.draft(7) is None
            await app.callback(99,{'data':'home_cover:upload'})
            await app.handle({'message':{'chat':{'type':'private','id':99},'from':{'id':99},
                'photo':[{'file_id':'small'},{'file_id':'cover-file-id'}]}})
            assert app.home_cover_id()=='cover-file-id'
            assert not app.personal_images(99)
            remove=next(button['callback_data'] for row in app.tg.calls[-1][1]['reply_markup']['inline_keyboard']
                        for button in row if button['callback_data'].startswith('home_cover:remove:'))
            await app.show_home(7)
            method,payload=app.tg.calls[-1]
            if supports_rich:
                assert method=='sendRichMessage'
                assert 'tg://photo?id=preview' in payload['rich_message']['html']
                assert payload['rich_message']['media'][0]['media']['media']=='cover-file-id'
                assert 'data="create"' in payload['rich_message']['html']
            else:
                assert method=='sendPhoto' and payload['photo']=='cover-file-id'
                assert payload['reply_markup']['inline_keyboard'][0][0]['callback_data']=='create'
            await app.callback(7,{'data':'tools'})
            method,payload=app.tg.calls[-1]
            assert method!='sendPhoto' and 'cover-file-id' not in str(payload)
            await app.callback(99,{'data':remove})
            assert app.home_cover_id() is None
            await app.show_home(7)
            method,payload=app.tg.calls[-1]
            assert method==('sendRichMessage' if supports_rich else 'sendMessage')
            assert 'tg://photo' not in str(payload)
        finally:
            app.db.close()
    asyncio.run(run())


@pytest.mark.parametrize('kind,method',[('video','sendVideo'),('animation','sendAnimation')])
@pytest.mark.parametrize('supports_rich',[True,False])
def test_moving_cover_renders_only_in_its_section_and_keeps_buttons(kind,method,supports_rich):
    async def run():
        app=new_app()
        app.tg=TelegramTransport(supports_rich)
        try:
            await app.callback(99,{'data':'home_cover:upload:accounts'})
            incoming={'message':{'chat':{'type':'private','id':99},'from':{'id':99},
                kind:{'file_id':'moving-cover'}}}
            if kind=='animation':
                incoming['message']['document']={'file_id':'compatibility-file'}
            await app.handle(incoming)
            assert app.home_cover('accounts')==(kind,'moving-cover')
            assert app.db.draft(99) is None
            await app.callback(7,{'data':'accounts'})
            media_calls=[(action,payload) for action,payload in app.tg.calls
                         if action==method or payload.get('rich_message',{}).get('media')]
            if supports_rich:
                action,payload=media_calls[-1]
                assert action=='sendRichMessage'
                rich=payload['rich_message']
                assert '<video src="tg://video?id=preview"></video>' in rich['html']
                assert rich['media']==[{'id':'preview','media':{'type':kind,'media':'moving-cover'}}]
                assert payload['reply_markup']['inline_keyboard']
            else:
                action,payload=app.tg.calls[-1]
                assert action==method and payload[kind]=='moving-cover'
                assert payload['reply_markup']['inline_keyboard']
            await app.show_home(7)
            assert 'moving-cover' not in str(app.tg.calls[-1])
        finally:
            app.db.close()
    asyncio.run(run())


@pytest.mark.parametrize('kind,filename,content',[
    ('animation','cover.GIF',b'GIF89a sample'),('video','cover.mp4',b'\x00\x00\x00\x14ftypisom'),
])
def test_cover_document_is_converted_and_stale_remove_preserves_the_replacement(kind,filename,content):
    async def run():
        app=new_app()
        app.tg=TelegramTransport()
        app.tg.fetch_upload=AsyncMock(side_effect=[(b'invalid',filename),(content,filename)])
        app.tg.upload_cover_file=AsyncMock(return_value={kind:{'file_id':'native-cover'}})
        try:
            app.db.conn.execute('INSERT INTO metadata VALUES (?,?)',(app.cover_key('home'),'old-photo'))
            await app.callback(99,{'data':'home_cover:open'})
            remove=next(button['callback_data'] for row in app.tg.calls[-1][1]['reply_markup']['inline_keyboard']
                        for button in row if button['callback_data'].startswith('home_cover:remove:'))
            await app.callback(99,{'data':'home_cover:upload'})
            update={'message':{'chat':{'type':'private','id':99},'from':{'id':99},
                               'document':{'file_id':'document','file_name':filename}}}
            await app.handle(update)
            assert app.home_cover()==('photo','old-photo')
            assert app.db.draft(99) is not None
            app.tg.upload_cover_file.assert_not_called()
            await app.handle(update)
            app.tg.fetch_upload.assert_awaited_with('document',20*1024*1024)
            app.tg.upload_cover_file.assert_awaited_once_with(99,kind,content)
            assert app.db.draft(99) is None
            await app.callback(99,{'data':remove})
            assert app.home_cover()==(kind,'native-cover')
            current_remove=next(button['callback_data'] for row in app.tg.calls[-1][1]['reply_markup']['inline_keyboard']
                                for button in row if button['callback_data'].startswith('home_cover:remove:'))
            await app.callback(99,{'data':current_remove})
            assert app.home_cover() is None
        finally:
            app.db.close()
    asyncio.run(run())


@pytest.mark.parametrize('supports_rich', [True, False])
def test_start_home_sends_cover_and_buttons_without_requesting_live_metrics(supports_rich):
    async def run():
        app=new_app()
        app.tg=TelegramTransport(supports_rich=supports_rich)
        app.get_main_menu_data=AsyncMock(side_effect=AssertionError('Unexpected provider request'))
        try:
            app.db.conn.execute('INSERT INTO metadata VALUES (?,?)',(app.cover_key('home'),'video:start-video'))
            await app.show_home(99,quick=True)
            app.get_main_menu_data.assert_not_awaited()
            method,data=app.tg.calls[-1]
            assert any(b.get('callback_data')=='accounts' for row in data['reply_markup']['inline_keyboard'] for b in row)
            if supports_rich:
                assert [name for name,_ in app.tg.calls] == ['sendRichMessage']
                body = data['rich_message']['html']
                assert body.index('data="create"') < body.index('<table')
                assert data['rich_message']['media'][0]['media']['media'] == 'start-video'
                assert all(b.get('callback_data')!='create' for row in data['reply_markup']['inline_keyboard'] for b in row)
            else:
                assert [name for name,_ in app.tg.calls] == ['sendRichMessage', 'sendVideo']
                assert method=='sendVideo' and data['video']=='start-video'
                assert data['reply_markup']['inline_keyboard'][0][0]['callback_data']=='create'
        finally:
            app.db.close()
    asyncio.run(run())


def test_photo_cover_uploaded_as_document_uses_telegram_photo_and_keeps_navigation():
    async def run():
        app=new_app()
        app.tg=TelegramTransport(supports_rich=False)
        image=BytesIO()
        Image.new('RGBA',(300,150),(180,200,180,128)).save(image,format='PNG')
        app.tg.fetch_upload=AsyncMock(return_value=(image.getvalue(),'cover.png'))
        app.tg.upload_cover_file=AsyncMock(return_value={'photo':[
            {'file_id':'small-cover'},{'file_id':'full-cover'},
        ]})
        try:
            await app.callback(99,{'data':'home_cover:upload:accounts'})
            await app.handle({'message':{'chat':{'type':'private','id':99},'from':{'id':99},
                                         'document':{'file_id':'upload','file_name':'cover.png'}}})
            _,kind,content=app.tg.upload_cover_file.await_args.args
            with Image.open(BytesIO(content)) as photo:
                assert (kind,photo.format,photo.size)==('photo','JPEG',(300,150))
            assert app.home_cover('accounts')==('photo','full-cover')
            await app.callback(99,{'data':'accounts'})
            method,payload=app.tg.calls[-1]
            assert method=='sendPhoto' and payload['photo']=='full-cover'
            assert payload['reply_markup']['inline_keyboard']
        finally:
            app.db.close()
    asyncio.run(run())


@pytest.mark.parametrize('supports_rich', [True,False])
def test_order_updates_in_place_through_completion(supports_rich):
    async def run():
        app = new_app()
        app.tg = TelegramTransport(supports_rich)
        api = FakeTokora()
        config = Config('fake','fake',99,dispatch_enabled=True)
        app.cfg = config
        worker = Worker(app.db,api,app.tg,config)
        task_id = app.db.queue_task(7,'Сбор','fetch',{'assets':{'accountIds':['acc7']}})
        await app.task(7,task_id)
        await app.admin_job(99,task_id)
        await app.live_cards.tick()
        assert all(method != 'editMessageText' for method,_ in app.tg.calls)
        member_card = app.live_cards.cards[7]
        owner_card = app.live_cards.cards[99]
        await worker.tick()
        api.final['job1'] = {'id':'job1','state':'paused','done':1,'total':2,'collected':14}
        await worker.tick()
        await app.live_cards.tick()
        edits = [body for method,body in app.tg.calls if method=='editMessageText']
        assert {(body['chat_id'],body['message_id']) for body in edits} == {
            (7,member_card.message_id),(99,owner_card.message_id)}
        for body in edits:
            output = body['rich_message']['html'] if supports_rich else body['text']
            assert 'На паузе' in output and '50%' in output and '14' in output
            assert ('<table bordered striped compact>' in output) == supports_rich
        api.final['job1'].update(state='completed',finishedAt='2026-11-16T16:00:00Z')
        await worker.tick()
        await app.live_cards.tick()
        assert not app.live_cards.cards
        calls = len(app.tg.calls)
        await app.live_cards.tick()
        assert len(app.tg.calls) == calls
        app.db.close()
    asyncio.run(run())


@pytest.mark.parametrize('supports_rich',[True,False])
def test_finished_order_keeps_updating_while_tokora_confirms_late(supports_rich,monkeypatch):
    clock=[1_800_000_000]
    monkeypatch.setattr('proxima_bot.db.now',lambda:clock[0])
    monkeypatch.setattr('proxima_bot.worker.now',lambda:clock[0])

    async def run():
        app=new_app()
        app.tg=TelegramTransport(supports_rich)
        api=FakeTokora()
        app.cfg=Config('fake','fake',99,dispatch_enabled=True)
        worker=Worker(app.db,api,app.tg,app.cfg)
        task_id=app.db.queue_task(7,'Публикация','publish',{'assets':{'accountIds':['acc7']}})
        await worker.tick()
        deadline=clock[0]+10
        api.final['job1']={'id':'job1','state':'finished','published':1,'settleUntil':deadline,
                          'finishedAt':'2026-11-16T16:00:00Z'}
        await worker.tick()
        await app.task(7,task_id)
        card=app.live_cards.cards[7]
        assert 'Поздняя проверка публикаций' in card.view[0]

        clock[0]+=5
        api.final['job1'].update(lateConfirmed=1,published=2,checkers=2,checkersTotal=3,
                                errorCounts=[{'code':'session_expired','count':1},
                                             {'code':'provider-internal','count':1}])
        await worker.refresh_settlements()
        await app.live_cards.tick()
        assert app.live_cards.cards[7] is card
        assert 'Поздние подтверждения' in card.view[0]

        clock[0]+=5
        api.final['job1'].update(publishedAfterFinish=2,published=3)
        await worker.refresh_settlements()
        await app.live_cards.tick()
        assert 7 not in app.live_cards.cards
        edits=[body for method,body in app.tg.calls if method=='editMessageText']
        assert [body['message_id'] for body in edits]==[card.message_id,card.message_id]
        output=edits[-1]['rich_message']['html'] if supports_rich else edits[-1]['text']
        assert 'Публикации после завершения' in output and 'Поздняя проверка публикаций' not in output
        assert 'Сессия истекла' in output and 'provider-internal' not in output
        app.db.close()

    asyncio.run(run())


def test_worker_does_not_resurrect_a_canceled_order_during_api_preflight():
    async def run():
        app = new_app()
        task_id = app.db.queue_task(7,'Тест','fetch',{'assets':{'accountIds':['acc7']}})
        api = FakeTokora()

        async def active_tasks():
            assert app.db.cancel_queued(task_id,7)
            return []

        api.active_tasks = active_tasks
        worker = Worker(app.db,api,app.tg,Config('fake','fake',99,dispatch_enabled=True))
        await worker.tick()
        assert app.db.task(task_id)['state'] == 'canceled'
        assert not api.started
        app.db.close()
    asyncio.run(run())


def test_read_failure_keeps_queue_cancellable_and_schedule_is_atomic():
    async def run():
        app = new_app()
        data = {'assets':{'accountIds':['acc7']}}
        with pytest.raises(ValueError):
            app.db.queue_task(7,'Слишком рано','fetch',data,fire_at=now()+1)
        assert not app.db.recent_tasks(7)
        task_id = app.db.queue_task(7,'Тест','fetch',data)
        api = FakeTokora()

        async def active_tasks():
            raise ApiError('service_unavailable',503)

        api.active_tasks = active_tasks
        worker = Worker(app.db,api,app.tg,Config('fake','fake',99,dispatch_enabled=True))
        await worker.tick()
        assert app.db.cancel_queued(task_id,7)
        app.db.close()
    asyncio.run(run())


def test_expired_member_cannot_submit_old_source_reply_confirmation():
    async def run():
        app = new_app()
        task_id = app.db.queue_task(7,'Тест','fetch',{'assets':{'accountIds':['acc7']}})
        app.db.transition(task_id,'completed',upstream_id='source')
        app.db.save_draft(7,'source_reply','review',{'source_task':task_id,'replies':['Текст']})
        app.db.modify_access(7,99,'revoke')
        await app.callback(7,{'data':'source_reply_submit'})
        assert len(app.db.recent_tasks(7)) == 1
        app.db.close()
    asyncio.run(run())


def test_manual_access_and_promo_keep_access_ledger_consistent():
    async def run():
        app = new_app()
        app.tg = TelegramTransport()
        await app.callback(7,{'data':'promo_create'})
        assert app.db.draft(7) is None
        await app.callback(99,{'data':'promo_create'})
        await app.input_draft(99,'2')
        promo_html = app.tg.calls[-1][1]['rich_message']['html']
        assert 'type="copy_text"' in promo_html
        code = re.search(r'/promo ([0-9A-F]{16})',promo_html).group(1)
        previous = app.db.user(7)['expires_at']
        assert await app.command(7,'/promo '+code.lower())
        assert app.db.user(7)['expires_at'] == previous+2*86400
        assert not app.db.redeem_promo(8,code)
        app.db.modify_access(7,99,'block')
        assert app.db.user(7)['blocked']
        assert [(row['action'],row['days']) for row in app.db.subscriptions(7)][:2] == [
            ('block',0),('promo',2)]
        app.db.close()
    asyncio.run(run())


def test_post_queue_lists_documented_posts_and_proxy_summary_is_private():
    async def run():
        app = new_app()
        app.tg = TelegramTransport()

        async def page(offset):
            return {'accounts':[
                {'accountId':'acc7','proxy':'proxy.internal:1111','status':'active'},
                {'accountId':'acc8','proxy':'other.internal:1111','status':'active'},
            ]}

        async def call(method,path,**kwargs):
            assert method=='GET' and path=='/v1/posts'
            return {'total':1,'paused':True,'items':[{'id':'post_1','outcome':'queued'}]}

        app.api.account_page = page
        app.api.call = call
        await app.proxies(7)
        proxy_view = app.tg.calls[-1][1]['rich_message']['html']
        assert 'С привязкой прокси</td><td>1' in proxy_view
        assert 'internal' not in proxy_view
        await app.owner_show(99,'post_queue')
        assert 'post_1' in app.tg.calls[-1][1]['text']
        app.db.close()
    asyncio.run(run())


def test_schema_validation_handles_refs_utf8_and_file_operations():
    assert parse_feedwarm('{"keywords":["ролики"],"search":true}')['keywords'] == ['ролики']
    with pytest.raises(ValueError):
        operation_plan('postTasksReplyLinksResolve',{'body':{'links':42}})
    result = operation_plan('postTasksReplyLinksResolve',{'body':{'links':['abc']}})
    assert json.loads(json.dumps(result['payload'])) == {'links':['abc']}
    with pytest.raises(ValueError):
        operation_plan('postAccountsImportFile',{},upload_type='application/octet-stream')
    result = operation_plan('postAccountsImportFile',{},local=True,upload_type='application/octet-stream')
    assert result['path'] == '/v1/accounts/import/file'


def test_silent_mp4_cover_document_converted_to_animation_and_rich_404_cached():
    async def run():
        app = new_app()
        app.tg = TelegramTransport(supports_rich=False)
        app.tg.fetch_upload = AsyncMock(return_value=(b'\x00\x00\x00\x14ftypisom', 'clip.mp4'))
        app.tg.upload_cover_file = AsyncMock(return_value={'animation': {'file_id': 'anim-cover'}})
        try:
            await app.callback(99, {'data': 'home_cover:upload'})
            await app.handle({'message': {'chat': {'type': 'private', 'id': 99}, 'from': {'id': 99},
                                          'document': {'file_id': 'doc-mp4', 'file_name': 'clip.mp4',
                                                       'mime_type': 'video/mp4'}}})
            assert app.home_cover() == ('animation', 'anim-cover')
        finally:
            app.db.close()

        from aiohttp import web
        import aiohttp
        from proxima_bot.api import Telegram

        calls = []

        async def handler(request):
            calls.append(request.path.rsplit('/', 1)[-1])
            if request.path.endswith('/sendRichMessage'):
                return web.json_response({'ok': False, 'error_code': 404, 'description': 'Not Found'}, status=404)
            return web.json_response({'ok': True, 'result': {'message_id': 55}})

        srv = web.Application()
        srv.router.add_route('*', '/{tail:.*}', handler)
        runner = web.AppRunner(srv)
        await runner.setup()
        site = web.TCPSite(runner, '127.0.0.1', 0)
        await site.start()
        port = runner.addresses[0][1]
        try:
            async with aiohttp.ClientSession() as session:
                tg = Telegram(session, 'test')
                tg.base = f'http://127.0.0.1:{port}/bot-test/'
                await tg.rich(7, '<p>one</p>', 'one', media_file=('video', 'v1'))
                await tg.rich(7, '<p>two</p>', 'two', media_file=('video', 'v2'))
            assert calls == ['sendRichMessage', 'sendVideo', 'sendVideo']
        finally:
            await runner.cleanup()

    asyncio.run(run())
