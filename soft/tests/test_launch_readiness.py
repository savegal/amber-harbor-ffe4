import asyncio
import json
from datetime import datetime, timezone
from decimal import Decimal
from io import BytesIO
from types import SimpleNamespace

from PIL import Image
import pytest

from proxima_bot.config import Config
from proxima_bot.payments import INVOICE_TTL, PaymentError, RocketPay
from proxima_bot.updates import UpdateInbox
from proxima_bot.worker import Worker
from test_extended import button_callback, collected_cid, new_app, seed_approved_template
from test_order_flows import COMMENT, OrderProvider, VIDEO
from test_release_flows import TelegramTransport
from test_transport_and_routes import Session
from test_worker import FakeTelegram, FakeTokora, FINISHED_AT


async def click(app, uid, prefix):
    await app.callback(uid,{'data':button_callback(app,prefix)})


def test_xrocket_receipt_validates_payment_and_accepts_documented_transaction_fallback():
    async def run():
        payment={'status':'paid','finalizedAt':'2026-12-09T14:30:00Z',
                 'payCurrency':'USDT','receiveCurrency':'USDT','payAmount':'5.00',
                 'receiveAmount':'4.90','transactions':[{'id':'transaction-1'}]}
        malformed=[{**payment,'id':[]},{**payment,'receiveAmount':'0'},{**payment,'finalizedAt':True}]
        for invalid in malformed:
            client=RocketPay(Session([(200,{'items':[invalid],'pagination':{}})]),'test')
            with pytest.raises(PaymentError):
                await client.receipt('invoice-test',Decimal('5'))
        client=RocketPay(Session([(200,{'items':[payment],'pagination':{}})]),'test')
        assert await client.receipt('invoice-test',Decimal('5'))==Decimal('4.90')
    asyncio.run(run())


def test_private_gallery_previews_are_cached_and_sent_in_both_message_formats():
    class GalleryTransport(TelegramTransport):
        def __init__(self,supports_rich):
            super().__init__(supports_rich)
            self.fetched=[]
            self.photos=[]

        async def fetch_upload(self,file_id,limit):
            self.fetched.append(file_id)
            data=BytesIO()
            Image.new('RGBA',(240,120),'#f15070').save(data,format='PNG')
            return data.getvalue(),'photo.png'

        async def call(self,method,data,**kwargs):
            if photo:=kwargs.get('photo'):
                self.photos.append((method,data['chat_id'],photo))
            return await super().call(method,data,**kwargs)

    async def run():
        app=new_app()
        app.db.grant(8,30)
        app.db.conn.executemany('INSERT INTO personal_order_images VALUES (?,?,?,?,?,?)',[
            (7,'private7','unique7','document7','document','Снимок.png'),
            (8,'private8','unique8','document8','document','Личный снимок.png'),
        ])
        try:
            app.tg=GalleryTransport(True)
            await app.images_callback(7,'images')
            method,payload=app.tg.calls[-1]
            assert method=='sendRichMessage' and app.tg.fetched==['document7']
            assert payload['rich_message']['media'][0]['media']['media']=='attach://attached_photo'
            assert 'tg://photo?id=preview' in payload['rich_message']['html']
            assert app.tg.photos[0][0:2]==('sendRichMessage',7)
            with Image.open(BytesIO(app.tg.photos[0][2])) as image:
                assert image.format=='JPEG' and image.width>0

            app.tg=GalleryTransport(False)
            await app.images_callback(7,'images')
            method,payload=app.tg.calls[-1]
            assert method=='sendPhoto' and not app.tg.fetched
            assert any(button['callback_data']=='images:view:private7'
                       for row in payload['reply_markup']['inline_keyboard'] for button in row)
            await app.images_callback(8,'images:view:private7')
            assert app.tg.fetched==['document8'] and app.tg.photos[-1][1]==8
            await app.images_callback(7,'images:remove:private7')
            assert not app.db.conn.execute('SELECT 1 FROM personal_image_previews WHERE user_id=7').fetchone()
            assert app.db.conn.execute('SELECT 1 FROM personal_image_previews WHERE user_id=8').fetchone()
        finally:
            app.db.close()

    asyncio.run(run())


def test_owner_dashboard_shows_net_for_the_current_calendar_month(monkeypatch):
    def timestamp(month,day,hour,minute=0):
        return int(datetime(2026,month,day,hour,minute,tzinfo=timezone.utc).timestamp())

    clock=timestamp(12,6,10)
    monkeypatch.setattr('proxima_bot.admin_panel.now',lambda:clock)

    async def run():
        app=new_app()
        try:
            app.db.conn.executemany('''INSERT INTO payment_invoices
                (client_id,user_id,days,amount,testnet,application_id,state,created_at,paid_at,received)
                VALUES (?,7,1,'10',?,'merchant','paid',?,?,?)''',[
                ('last-month',0,clock,timestamp(11,30,21,59),'8'),
                ('this-month',0,clock,timestamp(11,30,22),'9.4'),
                ('test-payment',1,clock,clock,'8'),
            ])
            await app.admin_dashboard(99)
            body=app.tg.out[-1][1]
            assert 'Поступило за месяц · <b>9.4 USDT</b>' in body
            assert 'В работе · <b>0</b>' in body and 'В очереди · <b>0</b>' in body
        finally:
            app.db.close()

    asyncio.run(run())


def test_personal_images_are_isolated_and_photo_only_orders_use_task_attachments():
    async def run():
        app=new_app(media_orders=False)
        app.api=OrderProvider()
        uploads=[]
        picture=BytesIO()
        Image.new('RGB',(8,8),'navy').save(picture,'PNG')

        async def fetch(file_id,limit):
            if file_id=='broken':
                return b'\x89PNG\r\n\x1a\nimage','image/png'
            assert file_id=='file-mine'
            return picture.getvalue(),'image/png'

        async def upload(path,content,content_type,*,params):
            assert path=='/v1/photos' and content_type=='image/png' and params['task']=='1'
            uploads.append(params['target'])
            return {'id':params['target']+'-attachment'}

        app.tg.fetch_upload=fetch
        app.api.upload=upload
        try:
            app.db.grant(8,30)
            await app.callback(7,{'data':'images:upload'})
            await app.handle_upload(7,{'photo':[{'file_id':'broken','file_unique_id':'broken-id'}]})
            assert not app.personal_images(7)
            await app.handle_upload(7,{'photo':[{'file_id':'file-mine','file_unique_id':'unique-mine'}]})
            await app.callback(7,{'data':'images'})
            view=button_callback(app,'images:view:')
            await app.callback(8,{'data':view})
            assert '0 из 50' in app.tg.out[-1][1]
            assert not app.personal_images(8)
            await app.show_home(99)
            assert not any(button['callback_data']=='posts' for row in app.tg.out[-1][2]['inline_keyboard'] for button in row)

            await app.begin(7,'publish',auto_name=True)
            await click(app,7,'wiz:images_only:')
            await app.input_draft(7,VIDEO)
            await click(app,7,'wiz:quick:')
            await click(app,7,'images:order:')
            await click(app,7,'images:order:replies:0:')
            await click(app,7,'images:order:replies:0:all:')
            await click(app,7,'wiz_continue')
            await click(app,7,'wiz:submit:')
            job,=app.db.recent_tasks(7)
            saved=json.loads(job['payload_json'])
            assert saved['assets']['commentTexts']==saved['assets']['replyTexts']==[]
            assert saved['orderPhotos']=={'comments':['file-mine'],'replies':['file-mine']}
            assert not uploads
            await Worker(app.db,app.api,app.tg,Config('fake','fake',99,dispatch_enabled=True)).tick()
            sent,=app.api.started
            assert sorted(uploads)==['comments','replies']
            assert sent['assets']['photoIds']==['comments-attachment']
            assert sent['assets']['replyPhotoIds']==['replies-attachment']
            assert 'orderPhotos' not in sent and not sent['disableReplyPhotos'] and not sent['disableCommentPhotos']
        finally:
            app.db.close()
    asyncio.run(run())


def test_order_image_picker_sends_only_selected_images_per_placement():
    async def run():
        app=new_app()
        app.api=OrderProvider()
        picture=BytesIO()
        Image.new('RGB',(8,8),'navy').save(picture,'PNG')
        fetched=[]
        uploaded=[]

        async def fetch(file_id,limit):
            fetched.append(file_id)
            return picture.getvalue(),'image/png'

        async def upload(path,content,content_type,*,params):
            uploaded.append(params['target'])
            return {'id':params['target']+'-attachment'}

        app.tg.fetch_upload=fetch
        app.api.upload=upload
        try:
            app.db.conn.executemany('INSERT INTO personal_order_images VALUES (?,?,?,?,?,?)',
                [(7,key,key,'file-'+key,'photo',key) for key in ('main','reply','unused')])
            seed_approved_template(app,7,'Тексты','publish',
                                   {'draft':{'comments':['Главный'],'replies':['Ответ']}})
            await app.begin(7,'publish',auto_name=True)
            await click(app,7,'wiz:tpl_')
            await app.input_draft(7,VIDEO)
            await click(app,7,'wiz:quick:')
            old_submit=button_callback(app,'wiz:submit:')
            await click(app,7,'images:order:')
            await click(app,7,'images:order:comments:0:')
            await click(app,7,'images:order:comments:0:main:')
            token=app.wizard_token(app.db.draft(7))
            await click(app,7,'images:order:'+token)
            await click(app,7,'images:order:replies:0:')
            await click(app,7,'images:order:replies:0:reply:')
            await click(app,7,'wiz_continue')
            await app.callback(7,{'data':old_submit})
            assert not app.db.recent_tasks(7)
            await app.preview(7)
            assert 'Изображения · главные комментарии' in app.tg.out[-1][1]
            assert 'Изображения · ответы' in app.tg.out[-1][1]
            await click(app,7,'wiz:submit:')
            task,=app.db.recent_tasks(7)
            queued=json.loads(task['payload_json'])
            assert queued['assets']['commentTexts']==['Главный'] and queued['assets']['replyTexts']==['Ответ']
            assert queued['orderPhotos']=={'comments':['file-main'],'replies':['file-reply']}
            assert not fetched
            await Worker(app.db,app.api,app.tg,Config('fake','fake',99,dispatch_enabled=True)).tick()
            sent,=app.api.started
            assert fetched==['file-main','file-reply'] and uploaded==['comments','replies']
            assert sent['assets']['photoIds']==['comments-attachment']
            assert sent['assets']['replyPhotoIds']==['replies-attachment']
        finally:
            app.db.close()
    asyncio.run(run())


def test_image_selection_stays_fixed_when_library_changes_and_ignores_disabled_replies():
    app=new_app()
    try:
        app.db.conn.executemany('INSERT INTO personal_order_images VALUES (?,?,?,?,?,?)',
            [(7,key,key,'file-'+key,'photo',key) for key in ('main','reply','extra')])
        data={'personal_photo_targets':['comments','replies'],
              'personal_image_ids':{'comments':['main'],'replies':['reply']},
              'confirmed_image_files':{'comments':['file-main'],'replies':['file-reply']}}
        assert app.personal_order_images(7,'publish',data)==data['confirmed_image_files']
        data.update(options={'repliesPerComment':0},confirmed_image_files={'comments':['file-main']})
        app.db.conn.execute("DELETE FROM personal_order_images WHERE user_id=7 AND image_id='reply'")
        assert app.personal_order_images(7,'publish',data)=={'comments':['file-main']}
        app.db.conn.execute("DELETE FROM personal_order_images WHERE user_id=7 AND image_id='main'")
        with pytest.raises(ValueError,match='удалённые'):
            app.personal_order_images(7,'publish',data)
    finally:
        app.db.close()


@pytest.mark.parametrize('scenario',['main','mixed','links','source'])
def test_twenty_images_upload_as_an_order_batch(scenario):
    async def run():
        app=new_app()
        api=app.api=OrderProvider()
        picture=BytesIO()
        Image.new('RGB',(8,8),'navy').save(picture,'PNG')
        fetched=[]
        attached=[]

        async def fetch(file_id,limit):
            fetched.append(file_id)
            return (b'invalid' if file_id=='bad' else picture.getvalue()),'image/png'

        async def upload(path,content,content_type,*,params):
            attached.append(params['target'])
            return {'id':f'attachment-{len(attached)}'}

        async def call(method,path,**kwargs):
            if path.endswith('/collected/targets'):
                return {'items':[{'videoId':'7420000000000000000','commentId':collected_cid()}],'total':1}
            if path.endswith('/reply-plan'):
                assert kwargs['payload']['withPhotos']
                return {'selected':1}
            return await OrderProvider.call(api,method,path,**kwargs)

        app.tg.fetch_upload=fetch
        api.upload=upload
        api.call=call
        try:
            target='comments' if scenario=='main' else 'replies'
            if scenario=='source':
                source=app.db.queue_task(7,'Сбор','fetch',{'assets':{'accountIds':['acc7']}})
                app.db.transition(source,'completed',upstream_id='collection')
                await app.callback(7,{'data':'source_reply:'+source})
                await click(app,7,'source:target_10:')
            else:
                if scenario=='mixed':
                    seed_approved_template(app,7,'Главные тексты','publish',{'draft':{'comments':['Главный']}})
                await app.begin(7,'reply_links' if scenario=='links' else 'publish',auto_name=True)
                if scenario=='mixed':
                    await click(app,7,'wiz:tpl_')
                    await app.input_draft(7,VIDEO)
                    await click(app,7,'images:order:')
                    await click(app,7,'images:order:replies:0:')
            await click(app,7,f'images:batch:{target}:')
            done=button_callback(app,'images:batch_done:')
            files=[f'file-{n}' for n in range(20)]
            for i,file_id in enumerate([*files,files[0],'bad']):
                await app.handle_upload(7,{'photo':[{'file_id':file_id,'file_unique_id':'unique-'+file_id}],
                                           'media_group_id':str(i//10)})
            assert not fetched
            await app.callback(7,{'data':done})
            assert len(fetched)==21 and not app.personal_images(7)
            assert app.db.draft(7)['data']['order_image_files']=={target:files}
            assert any('прикреплено 20 из 22' in msg[1] for msg in app.tg.out)
            if scenario in ('main','links'):
                await app.input_draft(7,VIDEO if scenario=='main' else COMMENT)
            if scenario in ('links','source'):
                prefix='source' if scenario=='source' else 'wiz'
                await click(app,7,prefix+':pick_repliesPerComment_20:')
            await click(app,7,'source:skip:' if scenario=='source' else 'wiz:quick:')
            await click(app,7,'source:submit:' if scenario=='source' else 'wiz:submit:')
            task=app.db.recent_tasks(7)[0]
            payload=json.loads(task['payload_json'])
            assert payload['orderPhotos']=={target:files}
            assert not payload['assets'].get('replyTexts')
            if scenario=='mixed':
                assert payload['assets']['commentTexts']==['Главный']
                assert payload['settings']['repliesPerComment']==1
            elif scenario=='main':
                assert payload['settings']['commentsPerVideo']==20
                await Worker(app.db,api,app.tg,Config('fake','fake',99,dispatch_enabled=True)).tick()
                sent,=api.started
                assert attached==['comments']*20
                assert len(sent['assets']['photoIds'])==20
        finally:
            app.db.close()
    asyncio.run(run())


def test_order_defaults_are_private_and_used_for_new_publication():
    async def run():
        app=new_app()
        try:
            app.db.grant(8,30)
            await app.callback(7,{'data':'defaults:edit:commentsPerVideo'})
            await app.input_draft(7,'32')
            await app.callback(7,{'data':'defaults:edit:likesPerComment'})
            await app.input_draft(7,'0')
            template=seed_approved_template(app,7,'Мой шаблон','publish',{'draft':{'comments':['Текст']}})
            await app.begin(7,'publish')
            await app.callback(7,{'data':button_callback(app,'wiz:tpl_'+template+':')})
            await app.input_draft(7,VIDEO)
            await click(app,7,'wiz:quick:')
            await click(app,7,'wiz:submit:')
            payload=json.loads(app.db.recent_tasks(7)[0]['payload_json'])
            assert payload['settings']['commentsPerVideo']==32 and payload['settings']['likesPerComment']==0
            assert payload['orderTemplate']=='Мой шаблон'
            assert app.db.preferences(8).get('order_defaults') is None
        finally:
            app.db.close()
    asyncio.run(run())


def test_order_settings_show_grouped_russian_labels_and_edit_only_current_users_values():
    async def run():
        app=new_app()
        try:
            await app.callback(7,{'data':'settings'})
            controls=app.tg.out[-1][2]['inline_keyboard']
            assert [row[0]['callback_data'] for row in controls]==[
                'defaults:group:publication','defaults:group:collection','defaults:group:likes','home',
            ]
            await click(app,7,'defaults:group:collection')
            assert 'Комментариев на видео · 100' in str(app.tg.out[-1][2])
            await click(app,7,'defaults:edit:fetch_count')
            await app.input_draft(7,'1001')
            assert app.db.draft(7)['step']=='fetch_count'
            await app.input_draft(7,'40')
            assert app.db.preferences(7)['order_defaults']=={'fetch_count':40}
            await click(app,7,'defaults:edit:fetch_count')
            await click(app,7,'defaults:set:fetch_count:1000')
            assert app.db.draft(7) is None
            await click(app,7,'defaults:edit:fetch_replies')
            assert 'Собирать ответы · Да' in str(app.tg.out[-1][2])
            assert app.db.preferences(7)['order_defaults']=={'fetch_count':1000,'fetch_replies':True}
            assert 'order_defaults' not in app.db.preferences(99)
            assert not app.api.calls
        finally:
            app.db.close()

    asyncio.run(run())


@pytest.mark.parametrize(('mode','inputs','placement'),[
    ('publish',(VIDEO,),'comments'),
    ('reply_links',(COMMENT,),'replies'),
    ('keyword_reply',(VIDEO,'где купить'),'replies'),
])
def test_photo_only_order_can_use_the_launch_time_screen(mode,inputs,placement):
    async def run():
        app=new_app()
        try:
            app.db.conn.execute('INSERT INTO personal_order_images VALUES (?,?,?,?,?,?)',
                                (7,'private','unique','file','photo','Фото'))
            await app.create(7)
            await click(app,7,'new:'+mode)
            await click(app,7,'wiz:images_only:')
            for value in inputs:
                await app.input_draft(7,value)
            await click(app,7,'wiz:skip:')
            assert app.db.draft(7)['step']=='when'
            await click(app,7,'wiz:skip:')
            assert app.db.draft(7)['step']=='review'
            await click(app,7,'wiz:submit:')
            task,=app.db.recent_tasks(7)
            payload=json.loads(task['payload_json'])
            assert payload['orderPhotos']=={placement:['file']}
            assert not payload['assets'].get('commentTexts') and not payload['assets'].get('replyTexts')
        finally:
            app.db.close()
    asyncio.run(run())


def test_collection_can_queue_photo_only_replies_with_private_attachments():
    async def run():
        app=new_app()
        api=OrderProvider()
        async def call(method,path,**kwargs):
            if path.endswith('/collected/targets'):
                return {'items':[{'videoId':'7420000000000000000','commentId':collected_cid()}],'total':1}
            if path.endswith('/reply-plan'):
                assert kwargs['payload']=={'targetIds':[collected_cid()],'withPhotos':True}
                return {'selected':1}
            return await OrderProvider.call(api,method,path,**kwargs)
        api.call=call
        app.api=api
        try:
            app.db.conn.execute('INSERT INTO personal_order_images VALUES (?,?,?,?,?,?)',
                                (7,'private','unique','file','photo','Фото'))
            app.db.conn.execute('INSERT INTO personal_order_images VALUES (?,?,?,?,?,?)',
                                (7,'extra','extra-unique','extra-file','photo','Другое фото'))
            source=app.db.queue_task(7,'Сбор','fetch',{'assets':{'accountIds':['acc7']}})
            app.db.transition(source,'completed',upstream_id='collection')
            await app.callback(7,{'data':'source_reply:'+source})
            await click(app,7,'source:target_10:')
            await click(app,7,'source:images_only:')
            await click(app,7,'source:skip:')
            assert 'Запрошено комментариев' in app.tg.out[-1][1]
            await click(app,7,'source:edit_targets:')
            await click(app,7,'source:target_25:')
            assert app.db.draft(7)['step']=='review'
            assert app.db.draft(7)['data']['images_only'] is True
            await click(app,7,'images:order:')
            await click(app,7,'images:order:replies:0:')
            await click(app,7,'images:order:replies:0:extra:')
            await click(app,7,'wiz_continue')
            await click(app,7,'source:submit:')
            order=app.db.recent_tasks(7)[0]
            assert order['kind']=='publish'
            payload=json.loads(order['payload_json'])
            assert payload['sourceJob']=='collection' and payload['targetIds']==[collected_cid()]
            assert payload['assets']['replyTexts']==[] and payload['orderPhotos']=={'replies':['file']}
        finally:
            app.db.close()
    asyncio.run(run())


def test_paid_subscription_button_shows_receipt_after_background_settlement(monkeypatch):
    async def run():
        monkeypatch.delenv('XROCKET_TESTNET',raising=False)
        app=new_app()
        try:
            app.db.conn.execute("UPDATE payment_config SET enabled=1,application_id='merchant'")
            app.db.conn.execute("INSERT INTO payment_prices VALUES (3,'9')")
            row=app.reserve_invoice(7,3,type('Client',(),{'testnet':False})())
            app.confirm_receipt(row,Decimal('8.9'))
            await app.notify_subscription_payments()
            assert 'Оплата прошла! Подписка активна' in app.tg.out[-1][1]
            sent=len(app.tg.out)
            await app.notify_subscription_payments()
            assert len(app.tg.out)==sent
            await app.callback(7,{'data':'pay:check:'+row['client_id']})
            assert 'Оплата прошла! Подписка активна' in app.tg.out[-1][1]
            await app.callback(8,{'data':'pay:check:'+row['client_id']})
            assert 'Оплата прошла! Подписка активна' not in app.tg.out[-1][1]
            assert app.payment_totals()[0]==1
        finally:
            app.db.close()
    asyncio.run(run())


def test_xrocket_subscriptions_only_count_verified_receipts_once_and_keep_blocks(monkeypatch):
    class Gateway:
        testnet=False
        paid=False
        wrong_amount=False
        new=None

        async def request(self,*args,**kwargs):
            assert args==('GET','/api/v1/app-info')
            return {'id':'merchant'}

        async def create(self,row):
            assert row['amount']=='12.5' and row['user_id']==7
            self.new=dict(row)
            return await self.invoice(row['client_id'])

        async def invoice(self,key):
            if not self.new:
                raise PaymentError(404)
            assert key==self.new['client_id']
            return {'clientInvoiceId':key,'priceCurrency':'USDT','priceAmount':'13' if self.wrong_amount else '12.5',
                    'status':'paid' if self.paid else 'active',
                    'links':{'telegramBotLink':'https://t.me/xRocket?start=inv_test'}}

        async def receipt(self,key,amount):
            assert amount==Decimal('12.5')
            return Decimal('12.24')

    async def run():
        monkeypatch.delenv('XROCKET_TESTNET',raising=False)
        app=new_app()
        gateway=Gateway()
        app.payment_client=lambda:gateway
        try:
            assert not app.payment_settings()[0]
            await app.callback(99,{'data':'bill:price:30'})
            await app.input_draft(99,'12,50')
            await app.callback(99,{'data':'bill:toggle:1'})
            await app.callback(7,{'data':'pay:new:30'})
            row=app.pending_invoice(7)
            assert row and app.payment_totals()[0]==0
            initial=app.db.user(7)['expires_at']
            gateway.paid=gateway.wrong_amount=True
            await app.callback(7,{'data':'pay:check'})
            assert app.db.user(7)['expires_at']==initial
            gateway.wrong_amount=False
            app.db.block(7)
            await app.callback(99,{'data':'bill:toggle:0'})
            await asyncio.gather(app.read_payment(gateway,row),app.read_payment(gateway,row))
            assert app.db.user(7)['expires_at']==initial+30*86400
            assert app.db.user(7)['blocked']
            assert app.payment_totals()==(1,Decimal('12.5'),Decimal('12.24'))
            assert not app.payment_settings()[0]
        finally:
            app.db.close()
    asyncio.run(run())


def test_payment_expiration_waits_for_concurrent_creation_and_recovers_legacy_expiry(monkeypatch):
    class Gateway:
        testnet=False
        status=None

        async def request(self,*args):
            return {'id':'merchant'}

        async def invoice(self,key):
            if not self.status:raise PaymentError(404)
            return {'clientInvoiceId':key,'priceCurrency':'USDT','priceAmount':'1','status':self.status}

        async def create(self,row):
            creating.set()
            await finish.wait()
            self.status='active'
            return await self.invoice(row['client_id'])

        async def receipt(self,key,amount):
            return Decimal('0.98')

    clock=[1_800_000_000]
    monkeypatch.delenv('XROCKET_TESTNET',raising=False)
    monkeypatch.setattr('proxima_bot.payments.now',lambda:clock[0])

    async def run():
        nonlocal creating,finish
        creating,finish=asyncio.Event(),asyncio.Event()
        app=new_app()
        gateway=Gateway()
        try:
            app.db.conn.execute("UPDATE payment_config SET enabled=1,application_id='merchant'")
            app.db.conn.execute("INSERT INTO payment_prices VALUES (1,'1')")
            row=app.reserve_invoice(7,1,gateway)
            initial=app.db.user(7)['expires_at']
            clock[0]+=INVOICE_TTL-1
            checkout=asyncio.create_task(app.read_payment(gateway,row,allow_create=True))
            await creating.wait()
            clock[0]+=2
            poll=asyncio.create_task(app.read_payment(gateway,row))
            await asyncio.sleep(0)
            assert not poll.done()
            finish.set()
            assert [state for state,_ in await asyncio.gather(checkout,poll)]==['active','active']
            gateway.status='paid'
            await app.read_payment(gateway,row)
            assert app.db.user(7)['expires_at']==max(initial,clock[0])+86400

            legacy=app.reserve_invoice(8,1,gateway)
            app.db.conn.execute("UPDATE payment_invoices SET state='expired' WHERE client_id=?",(legacy['client_id'],))
            await app.read_payment(gateway,legacy)
            await app.read_payment(gateway,legacy)
            assert app.db.user(8)['expires_at']==clock[0]+86400
        finally:
            app.db.close()

    creating=finish=None
    asyncio.run(run())


def test_queued_order_can_confirm_a_changed_pool_and_resume():
    async def run():
        app=new_app()
        api=FakeTokora()
        cfg=Config('fake','fake',99,dispatch_enabled=True)
        worker=Worker(app.db,api,FakeTelegram(),cfg)
        try:
            tid=app.db.queue_task(7,'Сбор','fetch',{'assets':{'accountIds':['acc7']},'awemeIds':[VIDEO]})
            app.db.assign(7,'second')
            await worker.tick()
            assert app.db.task(tid)['error_code']=='account_pool_changed' and not api.started
            assert app.db.next_eligible(99) is None
            await app.task(7,tid)
            await click(app,7,'orderpool:')
            stale=button_callback(app,'orderpool:'+tid+':')
            app.db.assign(7,'third')
            await app.callback(7,{'data':stale})
            assert app.db.task(tid)['error_code']=='account_pool_changed'
            await click(app,7,'orderpool:'+tid+':')
            await worker.tick()
            assert app.db.task(tid)['state']=='running'
            assert api.started[0]['assets']['accountIds']==['acc7','second','third']
        finally:
            app.db.close()

    asyncio.run(run())


def test_owner_can_dispatch_replies_to_a_finished_web_collection():
    async def run():
        app=new_app()
        api=FakeTokora()
        cfg=Config('fake','fake',99,dispatch_enabled=True)
        worker=Worker(app.db,api,FakeTelegram(),cfg)
        source='web-collection'
        api.final[source]={'id':source,'kind':'fetch','state':'completed','finishedAt':FINISHED_AT}
        try:
            app.db.assign(99,'owner-account')
            payload={'sourceJob':source,'targetIds':[collected_cid()],
                     'assets':{'accountIds':['owner-account'],'replyTexts':['Ответ']}}
            tid=app.db.queue_task(99,'Ответы','publish',payload)
            await worker.tick()
            assert app.db.task(tid)['state']=='running'
            assert api.started[0]['sourceJob']==source
        finally:
            app.db.close()

    asyncio.run(run())


def test_short_payment_terms_are_configurable_and_existing_long_invoice_keeps_its_days(monkeypatch):
    async def run():
        app=new_app()
        client=SimpleNamespace(testnet=False)
        app.payment_client=lambda:client
        monkeypatch.delenv('XROCKET_TESTNET',raising=False)
        monkeypatch.setattr('proxima_bot.payments.now',lambda:1_800_000_000)
        try:
            await app.callback(99,{'data':'bill:menu'})
            rows=app.tg.out[-1][2]['inline_keyboard']
            assert [row[0]['callback_data'] for row in rows[:4]]==[
                'bill:price:1','bill:price:3','bill:price:7','bill:price:30',
            ]
            for days in (1,3,7,30):
                await app.callback(99,{'data':f'bill:price:{days}'})
                await app.input_draft(99,str(days))
            app.db.conn.execute("INSERT INTO payment_prices VALUES (90,'50')")
            app.db.conn.execute("UPDATE payment_config SET enabled=1,application_id='merchant'")
            await app.callback(7,{'data':'pay'})
            prices=[(row[0]['text'].removeprefix('◇ '),row[0]['callback_data'])
                    for row in app.tg.out[-1][2]['inline_keyboard'][:-1]]
            assert prices==[
                ('1 день · 1 USDT','pay:new:1'),('3 дня · 3 USDT','pay:new:3'),
                ('7 дней · 7 USDT','pay:new:7'),('1 месяц (30 дней) · 30 USDT','pay:new:30'),
            ]
            assert app.reserve_invoice(7,90,client) is None
            for index,days in enumerate((1,3,7,30)):
                uid=101+index
                row=app.reserve_invoice(uid,days,client)
                assert row['days']==days and row['amount']==str(days)
                app.confirm_receipt(row,Decimal(days))
                assert app.db.user(uid)['expires_at']==1_800_000_000+days*86400

            app.db.conn.execute("""INSERT INTO payment_invoices
                (client_id,user_id,days,amount,testnet,application_id,state,created_at)
                VALUES ('previous-invoice',110,90,'50',0,'merchant','open',1800000000)""")
            app.confirm_receipt(app.pending_invoice(110),Decimal(50))
            assert app.db.user(110)['expires_at']==1_800_000_000+90*86400
        finally:
            app.db.close()
    asyncio.run(run())


def test_payment_key_is_not_written_to_update_inbox():
    app=new_app()
    try:
        inbox=UpdateInbox(app)
        update={'update_id':123,'message':{'from':{'id':99},'chat':{'type':'private'},
                                           'text':'/rocketkey fake-key-do-not-persist'}}
        inbox.persist([update])
        payload=app.db.conn.execute('SELECT payload FROM telegram_inbox').fetchone()[0]
        assert 'fake-key' not in payload and '/rocketkey' in payload
        assert 123 in inbox.private_updates
    finally:
        app.db.close()


def test_queue_and_owner_analytics_show_requested_information():
    async def run():
        app=new_app(media_orders=False)
        app.cfg=Config('token','key',99,dispatch_enabled=True)
        try:
            task=app.db.queue_task(7,'Публикация','publish',{'awemeIds':['7420000000000000000'],
                'assets':{'accountIds':['acc7'],'commentTexts':['Первый'],'replyTexts':['Второй']},
                'orderTemplate':'Сочетание'})
            app.db.remember_dispatch_capacity(True)
            await app.task(7,task)
            assert 'все слоты заняты' in app.tg.out[-1][1]
            await app.callback(99,{'data':'analysis'})
            assert 'Главные комментарии и ответы' in app.tg.out[-1][1]
            await app.callback(8,{'data':'materials_text:'+task})
            assert not app.tg.documents
            await app.callback(7,{'data':'materials_text:'+task})
            assert app.tg.documents[-1][0]==7
            await app.callback(99,{'data':'materials_text:'+task})
            assert 'Сочетание' in app.tg.documents[-1][1].decode()
        finally:
            app.db.close()
    asyncio.run(run())
