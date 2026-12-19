"""Private, per-member libraries of Telegram-hosted images."""
import asyncio
from io import BytesIO
from secrets import token_hex
import time

from PIL import Image, ImageDraw, ImageFont, ImageOps

from .api import ApiError, Telegram, TelegramError
from .operations import VALID_ID
from .presentation import h, keyboard, pagination
from .rich_ui import HOME_BACK, screen

IMAGE_LIMIT = 50
IMAGE_BYTES = 15 * 1024 * 1024
IMAGE_PAGE_SIZE = 6
THUMBNAIL_SIZE = (168, 120)
ATTACHMENT_REUSE_SECONDS = 15 * 60
PLACEMENTS = {'comments': 'Главные комментарии', 'replies': 'Ответы'}
IMAGE_ORDER_MODES = frozenset({'publish','reply_links','keyword_reply','source_reply'})


def image_thumbnail(content:bytes)->bytes|None:
    try:
        with Image.open(BytesIO(content)) as source:
            if source.width*source.height>36_000_000:return None
            source.draft('RGB',THUMBNAIL_SIZE)
            preview=ImageOps.exif_transpose(source)
            preview.thumbnail(THUMBNAIL_SIZE,Image.Resampling.LANCZOS)
            image=Image.new('RGB',preview.size,'#20262f')
            if 'transparency' in preview.info or 'A' in preview.getbands():
                rgba=preview.convert('RGBA')
                image.paste(rgba,mask=rgba.getchannel('A'))
            else:
                image.paste(preview.convert('RGB'))
            out=BytesIO()
            image.save(out,format='JPEG',quality=77)
            return out.getvalue()
    except (OSError,ValueError,Image.DecompressionBombError):
        return None


def image_contact_sheet(thumbnails:list[bytes|None],start:int)->bytes:
    width,height=THUMBNAIL_SIZE
    columns=min(3,len(thumbnails))
    sheet=Image.new('RGB',(columns*(width+12)+12,((len(thumbnails)+columns-1)//columns)*(height+38)+12),'#151b24')
    draw=ImageDraw.Draw(sheet)
    font=ImageFont.load_default(size=19)
    for index,content in enumerate(thumbnails):
        x,y=12+index%columns*(width+12),12+index//columns*(height+38)
        draw.rectangle((x,y,x+width-1,y+height-1),fill='#26313e')
        if content:
            with Image.open(BytesIO(content)) as thumb:
                sheet.paste(thumb,(x+(width-thumb.width)//2,y+(height-thumb.height)//2))
        draw.text((x+width//2,y+height+14),str(start+index),font=font,fill='#f3f6fb',anchor='mm')
    out=BytesIO()
    sheet.save(out,format='JPEG',quality=82)
    return out.getvalue()


def image_type(data):
    if data.startswith(b'\xff\xd8\xff'):
        return 'image/jpeg'
    if data.startswith(b'\x89PNG\r\n\x1a\n'):
        return 'image/png'
    if data.startswith(b'RIFF') and data[8:12] == b'WEBP':
        return 'image/webp'
    raise ValueError('Отправь изображение JPEG, PNG или WebP.')


def image_placements(mode, data):
    return tuple(key for key in PLACEMENTS if key in data.get('personal_photo_targets', ())
                 and (key != 'comments' or mode == 'publish'))


def valid_order_images(images):
    return (isinstance(images, dict) and bool(images) and set(images) <= PLACEMENTS.keys()
            and all(isinstance(files, list) and 1 <= len(files) <= IMAGE_LIMIT
                    and all(isinstance(file, str) and 1 <= len(file) <= 512 for file in files)
                    and len(set(files)) == len(files) for files in images.values()))


async def upload_order_images(api, tg, payload, *, db, task_id):
    images = payload.get('orderPhotos')
    if not valid_order_images(images):
        raise ValueError('Проверь изображения заказа.')
    assets = {key:value for key,value in (payload.get('assets') or {}).items()
              if key not in ('photoIds','replyPhotoIds')}
    cutoff=int(time.time())-ATTACHMENT_REUSE_SECONDS
    db.conn.execute('DELETE FROM task_image_uploads WHERE uploaded_at<?',(cutoff,))
    saved={(row['target'],row['file_id']):row['attachment_id'] for row in db.conn.execute(
        'SELECT target,file_id,attachment_id FROM task_image_uploads WHERE task_id=?',(task_id,))}
    for target, files in images.items():
        ids = []
        for file in files:
            if identifier:=saved.get((target,file)):
                ids.append(identifier)
                continue
            try:
                content, _ = await tg.fetch_upload(file, IMAGE_BYTES)
            except TelegramError as exc:
                status = 429 if exc.code == 429 else 502 if exc.code >= 500 else 400
                raise ApiError('invalid_photo', status, exc.retry_after) from exc
            photo = await api.upload('/v1/photos', content, image_type(content),
                                     params={'target': target, 'task': '1'})
            identifier = photo.get('id')
            if not isinstance(identifier, str) or not VALID_ID.fullmatch(identifier):
                raise ApiError('invalid_response')
            db.conn.execute('INSERT OR REPLACE INTO task_image_uploads VALUES (?,?,?,?,?)',
                            (task_id,target,file,identifier,int(time.time())))
            ids.append(identifier)
        assets['photoIds' if target == 'comments' else 'replyPhotoIds'] = list(dict.fromkeys(ids))
    return {**{key: value for key, value in payload.items() if key != 'orderPhotos'}, 'assets': assets}


class OrderImagesMixin:
    def init_order_images(self):
        self.db.conn.executescript('''CREATE TABLE IF NOT EXISTS personal_order_images (
            user_id INTEGER NOT NULL, image_id TEXT NOT NULL, unique_id TEXT NOT NULL,
            file_id TEXT NOT NULL, kind TEXT NOT NULL, label TEXT NOT NULL,
            PRIMARY KEY(user_id, image_id), UNIQUE(user_id, unique_id));
            CREATE TABLE IF NOT EXISTS personal_image_previews (
                user_id INTEGER NOT NULL,image_id TEXT NOT NULL,content BLOB NOT NULL,
                PRIMARY KEY(user_id,image_id));
            CREATE TRIGGER IF NOT EXISTS personal_image_preview_remove AFTER DELETE ON personal_order_images
            BEGIN DELETE FROM personal_image_previews WHERE user_id=OLD.user_id AND image_id=OLD.image_id; END;
            CREATE TABLE IF NOT EXISTS task_image_uploads (
                task_id TEXT NOT NULL, target TEXT NOT NULL, file_id TEXT NOT NULL,
                attachment_id TEXT NOT NULL, uploaded_at INTEGER NOT NULL,
                PRIMARY KEY(task_id,target,file_id));
            CREATE INDEX IF NOT EXISTS task_image_upload_age ON task_image_uploads(uploaded_at);''')

    def personal_images(self, uid):
        return self.db.conn.execute('SELECT * FROM personal_order_images WHERE user_id=? ORDER BY rowid', (uid,)).fetchall()

    async def personal_image_sheet(self,uid,visible,start):
        ids=[row['image_id'] for row in visible]
        placeholders=','.join('?' for _ in ids)
        previews=dict(self.db.conn.execute(f'SELECT image_id,content FROM personal_image_previews '
            f'WHERE user_id=? AND image_id IN ({placeholders})',(uid,*ids)))
        slots=asyncio.Semaphore(2)

        async def load(row):
            photo_id=row['image_id']
            if photo_id in previews:return
            async with slots:
                try:
                    content,_=await self.tg.fetch_upload(row['file_id'],IMAGE_BYTES)
                    thumbnail=await asyncio.to_thread(image_thumbnail,content)
                except (TelegramError,ValueError):
                    return
            if thumbnail:
                self.db.conn.execute('''INSERT OR IGNORE INTO personal_image_previews
                    SELECT ?,?,? WHERE EXISTS (SELECT 1 FROM personal_order_images WHERE user_id=? AND image_id=?)''',
                    (uid,photo_id,thumbnail,uid,photo_id))
                previews[photo_id]=thumbnail

        try:
            async with asyncio.timeout(5):
                await asyncio.gather(*(load(row) for row in visible))
        except TimeoutError:
            pass
        if previews:
            return await asyncio.to_thread(image_contact_sheet,[previews.get(photo_id) for photo_id in ids],start)
        return None

    def personal_order_images(self, uid, mode, data):
        selected = self.selected_order_images(uid, mode, data)
        confirmed = data.get('confirmed_image_files')
        if isinstance(confirmed, list):
            confirmed = dict.fromkeys(selected, confirmed)
        if selected and selected != confirmed:
            raise ValueError('Набор изображений изменился. Открой проверку заказа заново.')
        return selected

    def selected_order_images(self, uid, mode, data, *, include_inactive=False):
        targets = image_placements(mode, data)
        if not targets:
            return {}
        library = {image['image_id']: image['file_id'] for image in self.personal_images(uid)}
        selections = data.get('personal_image_ids') or {}
        result = {}
        for target in targets:
            if (not include_inactive and target=='replies'
                    and (data.get('options') or {}).get('repliesPerComment')==0):
                continue
            selected = selections.get(target, list(library))
            if uploaded := (data.get('order_image_files') or {}).get(target):
                result[target] = uploaded
                continue
            if not selected or any(image_id not in library for image_id in selected):
                raise ValueError('В наборе заказа есть удалённые изображения. Обнови выбор.')
            result[target] = [library[image_id] for image_id in selected]
        return result

    def image_order_button(self, draft):
        return ('▧ Выбрать изображения', 'images:order:'+self.wizard_token(draft), None)

    @staticmethod
    def add_image_volume_notes(rows, photos, slots):
        for target, count in slots.items():
            files = len(photos.get(target,()))
            if 0 < count < files:
                rows.append((PLACEMENTS[target],
                    f'{count} публикаций по плану на {files} фото. Увеличь объём или сократи набор.'))

    async def order_image_picker(self, uid, parts):
        draft = self.db.draft(uid)
        if (not draft or draft['step'] not in ('options','review') or draft['mode'] not in IMAGE_ORDER_MODES
                or self.mode_restricted(uid,draft['mode']) or parts[-1] != self.wizard_token(draft)):
            return await self.wizard_action(uid,'wiz_continue')
        mode, data = draft['mode'], draft['data']
        available = ('comments','replies') if mode == 'publish' else ('replies',)
        library = self.personal_images(uid)
        ids = [image['image_id'] for image in library]
        placements = set(image_placements(mode,data))
        selections = data.get('personal_image_ids') or {}
        uploaded = data.get('order_image_files') or {}
        selected = {target: selections.get(target,ids) if target in placements and target not in uploaded else []
                    for target in available}
        token = self.wizard_token(draft)
        back = [('↶ К заказу','wiz_continue','primary')]
        if len(parts) == 1:
            rich,plain = screen('Изображения заказа', subtitle='Выбери, куда прикрепить файлы.')
            rows = [[(f'{PLACEMENTS[target]} · {len(uploaded.get(target) or set(ids).intersection(selected[target]))}',
                      f'images:order:{target}:0:{token}',None)] for target in available]
            return await self.tg.rich(uid,rich,plain,keyboard(*rows,back))
        if len(parts) not in (3,4):
            return
        target,page = parts[:2]
        if target not in available or not page.isascii() or not page.isdecimal() or len(page)>3:
            return
        page = max(0,min(int(page),(len(library)-1)//IMAGE_PAGE_SIZE))
        chosen = selected[target]
        notice = ''
        if len(parts) == 4:
            choice = parts[2]
            if choice == 'all':
                updated = ids
            elif choice == 'recent':
                updated = ids[-20:]
            elif choice == 'none':
                updated = []
            elif choice == 'prune':
                updated = [image_id for image_id in chosen if image_id in ids]
            elif choice in ids:
                updated = [image_id for image_id in chosen if image_id!=choice] if choice in chosen else [*chosen,choice]
            else:
                return
            if not updated and target in placements and len(placements)==1 and data.get('images_only'):
                notice = 'Заказу без текста нужно хотя бы одно изображение.'
            else:
                if updated:
                    options = dict(data.get('options') or {})
                    if target=='comments' and not data.get('comments') and target not in placements:
                        options['commentsPerVideo']=min(len(updated),self.db.order_volume_caps().get('commentsPerVideo',100))
                    if target=='replies' and target not in placements and not options.get('repliesPerComment'):
                        options['repliesPerComment']=1 if not data.get('replies') else 3
                    data['options']=options
                    placements.add(target)
                    data['photo_mode'] = 'off'
                else:
                    placements.discard(target)
                chosen = updated
                if target in uploaded:
                    uploaded = {key:files for key,files in uploaded.items() if key!=target}
                    data['order_image_files'] = uploaded
                data.update(personal_photo_targets=sorted(placements),
                            personal_image_ids={**selections,target:chosen})
                data.pop('confirmed_image_files',None)
                self.save_wizard_step(uid,mode,draft['step'],data)
                token = self.wizard_token(self.db.draft(uid))
        start = page*IMAGE_PAGE_SIZE
        visible = library[start:start+IMAGE_PAGE_SIZE]
        route = lambda choice: f'images:order:{target}:{page}:{choice}:{token}'
        labels = [(index,image['label'],image['image_id']) for index,image in enumerate(visible,start+1)]
        buttons = [[(f'{"✓" if image_id in chosen else "○"} {index} · {label}',
                     route(image_id),'primary' if image_id in chosen else None)] for index,label,image_id in labels]
        nav = []
        if page:
            nav.append(('← Назад',f'images:order:{target}:{page-1}:{token}',None))
        if start+IMAGE_PAGE_SIZE<len(library):
            nav.append(('Дальше →',f'images:order:{target}:{page+1}:{token}',None))
        controls = [('Вся библиотека',route('all'),None)] if ids else []
        if len(ids)>20:
            controls.append(('20 последних',route('recent'),None))
        if chosen or target in uploaded:
            controls.append(('Убрать все',route('none'),None))
        missing = len(set(chosen).difference(ids))
        recovery = [('Убрать удалённые',route('prune'),None)] if missing else []
        footer = [('↶ К назначениям','images:order:'+token,None)]
        if batch := uploaded.get(target):
            subtitle = f'Загружено в заказ · {len(batch)}'
            notice = notice or 'Выбор из библиотеки заменит загруженную пачку для этого назначения.'
        else:
            subtitle = f'Из библиотеки · {len(set(ids).intersection(chosen))}'
        rich,plain = screen(PLACEMENTS[target], subtitle=subtitle,
                            caption=notice or (f'Удалено из библиотеки · {missing}' if missing else ''))
        label = '↑ Заменить пачку' if target in uploaded else '↑ Загрузить пачку'
        upload = [(label,'images:batch:'+target+':'+token,'primary')]
        menu = keyboard(upload,*buttons,nav,controls,recovery,footer,back)
        if visible and isinstance(self.tg,Telegram):
            photo = await self.personal_image_sheet(uid,visible,start+1)
            if not self.db.is_active(uid,self.cfg.owner_id):
                return await self.access(uid)
            if photo:
                return await self.tg.rich(uid,rich+'<img src="tg://photo?id=preview"/>',plain,menu,photo=photo)
        return await self.tg.rich(uid,rich,plain,menu)

    async def begin_order_image_batch(self, uid, target, token):
        draft = self.db.draft(uid)
        if (not draft or draft['mode'] not in IMAGE_ORDER_MODES or self.mode_restricted(uid,draft['mode'])
                or token != self.wizard_token(draft)):
            return
        mode, step = draft['mode'], draft['step']
        if target not in PLACEMENTS or (target=='comments' and mode!='publish'):
            return
        first = step == ('replies' if mode=='source_reply' else 'choose_template')
        if first and (mode=='publish') != (target=='comments'):
            return
        if not first and step not in ('options','review'):
            return
        batch = {'target':target,'token':token_hex(6),'files':[],'rejected':0}
        self.db.save_draft(uid,'image_upload','batch',batch)
        sent = await self.say(uid,self.image_batch_text(batch),self.image_batch_keyboard(batch))
        if isinstance(sent,dict) and type(sent.get('message_id')) is int:
            batch['message_id'] = sent['message_id']
            self.db.save_draft(uid,'image_upload','batch',batch)

    async def resume_order_image_batch(self, uid: int, draft: dict) -> None:
        batch = draft['data']
        sent = await self.say(uid, self.image_batch_text(batch), self.image_batch_keyboard(batch))
        if isinstance(sent, dict) and type(sent.get('message_id')) is int:
            batch['message_id'] = sent['message_id']
            self.db.save_draft(uid, 'image_upload', 'batch', batch)

    @staticmethod
    def image_batch_keyboard(batch):
        token = batch['token']
        return keyboard([('✓ Готово','images:batch_done:'+token,'success'),
                         ('× Отмена','images:batch_cancel:'+token,None)])

    @staticmethod
    def image_batch_text(batch):
        return (f'<b>Загрузка · {PLACEMENTS[batch["target"]]}</b>\n\n'
                'Отправь фото альбомами или отдельными файлами. Можно отправить несколько альбомов подряд.\n'
                f'Получено · {len(batch["files"])} из {IMAGE_LIMIT}\n'
                f'Пропущено · {batch["rejected"]}\n\n'
                'JPEG, PNG или WebP до 15 МиБ. Когда все файлы отправлены, нажми «Готово».')

    async def receive_bound_image(self, uid, message, token):
        if not self.db.is_active(uid, self.cfg.owner_id):
            return
        current = self.db.draft(uid) or {}
        suspended = current.get('mode') == 'suspended_order'
        draft = current['data'].get('order', {}) if suspended else current
        if (draft.get('mode'), draft.get('step'), (draft.get('data') or {}).get('token')) == ('image_upload', 'batch', token):
            await self.receive_image_batch_file(uid, message, draft, suspended=suspended)
        elif self.cfg.hub_mode:
            await self.say(uid, 'Пачка этого альбома уже закрыта. Открой загрузку и отправь оставшиеся файлы.')

    async def receive_image_batch_file(self, uid, message, draft, *, suspended=False):
        batch = draft['data']
        photos = message.get('photo') or []
        file = message.get('document') or (photos[-1] if photos else {})
        file_id, unique_id = file.get('file_id'), file.get('file_unique_id')
        entries = batch['files']
        received_ids = batch.setdefault('received_message_ids', [])
        message_id = message.get('message_id')
        if type(message_id) is int and message_id in received_ids:
            return
        if type(message_id) is int:
            received_ids[:] = [*received_ids[-99:], message_id]
        valid = (file_id and unique_id and len(entries)<IMAGE_LIMIT and (file.get('file_size') or 0)<=IMAGE_BYTES
                 and all(unique_id!=entry[0] and file_id!=entry[1] for entry in entries))
        if valid:
            entries.append([unique_id,file_id])
        else:
            batch['rejected'] += 1
        if suspended:
            order = {'mode':'image_upload','step':'batch','data':batch}
            self.db.save_draft(uid,'suspended_order','resume',{'order':order})
            return
        self.db.save_draft(uid,'image_upload','batch',batch)
        received = len(entries)+batch['rejected']
        if batch.get('message_id') and (received==1 or received%5==0):
            try:
                await self.tg.call('editMessageText',{'chat_id':uid,'message_id':batch['message_id'],
                    'text':self.image_batch_text(batch),'parse_mode':'HTML','reply_markup':self.image_batch_keyboard(batch)})
            except TelegramError:
                pass

    async def finish_order_image_batch(self, uid, verb, token):
        draft = self.db.draft(uid)
        if not draft or draft['mode']!='image_upload' or draft['step']!='batch' or draft['data'].get('token')!=token:
            return
        batch = draft['data']
        order = batch.get('_return_draft')
        if not order or self.mode_restricted(uid,order['mode']):
            self.db.clear_draft(uid)
            return await self.wizard_action(uid,'wiz_continue')
        if verb == 'batch_cancel':
            self.db.clear_draft(uid)
            return await self.wizard_action(uid,'wiz_continue')
        if not batch['files']:
            return await self.say(uid,'Пока нет подходящих изображений. Отправь фото или файл JPEG, PNG или WebP.',
                                  self.image_batch_keyboard(batch))
        mode, step, data = order['mode'], order['step'], order['data']
        target = batch['target']
        slots = asyncio.Semaphore(3)

        async def check(file_id):
            async with slots:
                try:
                    content,_ = await self.tg.fetch_upload(file_id,IMAGE_BYTES)
                    image_type(content)
                    return await asyncio.to_thread(image_thumbnail,content) is not None
                except (TelegramError,ValueError):
                    return False

        uploaded = [file_id for _,file_id in batch['files']]
        await self.say(uid,f'Проверяю файлы · {len(uploaded)}')
        results = await asyncio.gather(*(check(file_id) for file_id in uploaded))
        files = [file_id for file_id,valid in zip(uploaded,results) if valid]
        rejected = len(uploaded)-len(files)+batch['rejected']
        if not files:
            batch.update(files=[],rejected=rejected)
            self.db.save_draft(uid,'image_upload','batch',batch)
            return await self.say(uid,'Подходящих файлов нет. Отправь JPEG, PNG или WebP и нажми «Готово».',
                                  self.image_batch_keyboard(batch))
        selected = set(image_placements(mode,data))
        first = step in ('choose_template','replies')
        if first:
            data.update(images_only=True,comments=[],replies=[])
            data.pop('approved_template',None)
            data = self.personal_defaults_for(uid,mode,data)
            step = 'options' if mode=='source_reply' else self.wizard_steps(mode)[1]
        options = {**(data.get('options') or {})}
        if target=='comments' and target not in selected and not data.get('comments'):
            cap = self.db.order_volume_caps().get('commentsPerVideo',100)
            options['commentsPerVideo'] = min(len(files),cap)
        if target=='replies' and (target not in selected or first) and not data.get('replies'):
            options['repliesPerComment'] = 1
        data.update(options=options, photo_mode='off', personal_photo_targets=sorted(selected|{target}),
                    order_image_files={**(data.get('order_image_files') or {}),target:files})
        data.pop('confirmed_image_files',None)
        self.save_wizard_step(uid,mode,step,data)
        await self.say(uid,f'{PLACEMENTS[target]} · прикреплено {len(files)} из {len(files)+rejected}.'
                            + (f' Пропущено · {rejected}.' if rejected else ''))
        return await self.wizard_action(uid,'wiz_continue')

    async def images_screen(self, uid, page=0, *, notice=''):
        images = self.personal_images(uid)
        size = IMAGE_PAGE_SIZE
        page = max(0, min(page, (len(images)-1)//size))
        visible=images[page*size:(page+1)*size]
        rows = [[(f'▣ Фото {number}' if image['label']=='Изображение' else f'{number} · {image["label"]}',
                  'images:view:'+image['image_id'],None)]
                for number,image in enumerate(visible,page*size+1)]
        subtitle=('Добавь файлы для главных комментариев и ответов.' if not images else
                  'Файлы для главных комментариев и ответов выбираются при проверке заказа.')
        rich,plain=screen('▧ Мои изображения',[('В библиотеке',f'{len(images)} из {IMAGE_LIMIT}')],
                          subtitle=subtitle,caption=notice)
        upload=[('↑ Добавить изображения','images:upload','success')] if len(images)<IMAGE_LIMIT else []
        nav=pagination('images:page:',page,(page+1)*size<len(images))
        order=[('↶ К заказу','wiz_continue','primary')] if self.resumable_order(uid) else []
        menu=keyboard(upload,*rows,nav,order,[HOME_BACK])
        if visible and isinstance(self.tg,Telegram):
            photo=await self.personal_image_sheet(uid,visible,page*size+1)
            if not self.db.is_active(uid,self.cfg.owner_id):return await self.access(uid)
            if photo:
                numbered=[(f'Фото {index}',row[0][1],None) for index,row in enumerate(rows,page*size+1)]
                grid=keyboard(upload,*(numbered[i:i+3] for i in range(0,len(numbered),3)),nav,order,[HOME_BACK])
                rich+='<img src="tg://photo?id=preview"/>'
                return await self.tg.rich(uid,rich,plain,grid,fallback_keyboard=menu,photo=photo)
        await self.tg.rich(uid,rich,plain,menu)

    async def images_callback(self, uid, action):
        if not self.db.is_active(uid, self.cfg.owner_id):
            return await self.access(uid)
        if action.startswith('images:order:'):
            return await self.order_image_picker(uid,action.split(':')[2:])
        parts = action.split(':')
        if len(parts)==4 and parts[1]=='batch':
            return await self.begin_order_image_batch(uid,*parts[2:])
        if len(parts)==3 and parts[1] in ('batch_done','batch_cancel'):
            return await self.finish_order_image_batch(uid,*parts[1:])
        if action == 'images':
            draft = self.db.draft(uid)
            if draft and draft['mode'] == 'image_upload':
                self.db.clear_draft(uid)
            return await self.images_screen(uid)
        if action == 'images:upload':
            self.db.save_draft(uid, 'image_upload', 'file', {})
            rich,plain=screen('↑ Загрузка изображений',
                subtitle='Отправь фото или файл JPEG, PNG или WebP до 15 МиБ. Можно отправить несколько подряд.')
            order=[('↶ К заказу','wiz_continue','primary')] if self.resumable_order(uid) else []
            return await self.tg.rich(uid,rich,plain,keyboard(order,[('↶ К изображениям','images',None)]))
        parts = action.split(':')
        if len(parts) != 3:
            return
        _, verb, value = parts
        if verb == 'page' and value.isdecimal() and len(value)<4:
            return await self.images_screen(uid,int(value))
        match=next(((index,item) for index,item in enumerate(self.personal_images(uid)) if item['image_id']==value),None)
        if not match:
            return await self.images_screen(uid)
        index,image=match
        page=index//IMAGE_PAGE_SIZE
        if verb == 'view':
            await self.tg.call('sendPhoto' if image['kind']=='photo' else 'sendDocument',
                               {'chat_id':uid,image['kind']:image['file_id']})
            return await self.say(uid,h(image['label']),keyboard(
                [('Убрать из библиотеки','images:remove:'+value,'danger')],[('↶ Изображения',f'images:page:{page}',None)]))
        if verb == 'remove':
            self.db.conn.execute('DELETE FROM personal_order_images WHERE user_id=? AND image_id=?',(uid,value))
            return await self.images_screen(uid,page,notice='Изображение убрано из библиотеки.')

    async def receive_order_image(self, uid, message, *, library_only=False):
        if not self.db.is_active(uid, self.cfg.owner_id):
            return await self.access(uid)
        draft = self.db.draft(uid)
        if not library_only and draft and draft['mode']=='image_upload' and draft['step']=='batch':
            return await self.receive_image_batch_file(uid,message,draft)
        doc = message.get('document')
        photos = message.get('photo') or []
        file = doc or (photos[-1] if photos else {})
        file_id, unique_id = file.get('file_id'), file.get('file_unique_id')
        order=[('↶ К заказу','wiz_continue','primary')] if self.resumable_order(uid) else []
        markup = keyboard(order,[('Готово','images',None if order else 'primary')])
        if not file_id or not unique_id:
            return await self.say(uid,'Отправь фото или файл изображения.',markup)
        if len(self.personal_images(uid))>=IMAGE_LIMIT:
            return await self.images_screen(uid,notice='Лимит библиотеки достигнут.')
        try:
            content, _ = await self.tg.fetch_upload(file_id,IMAGE_BYTES)
            image_type(content)
        except (TelegramError, ValueError):
            return await self.say(uid,'Принимаются JPEG, PNG и WebP до 15 МиБ.',markup)
        thumbnail=await asyncio.to_thread(image_thumbnail,content)
        if thumbnail is None:
            return await self.say(uid,'Изображение повреждено или слишком большое. Попробуй другой файл JPEG, PNG или WebP.',markup)
        with self.db._write_transaction():
            images = self.personal_images(uid)
            if len(images)>=IMAGE_LIMIT:
                saved = False
            else:
                image_id = token_hex(5)
                label=(str(file.get('file_name') or '').rsplit('/',1)[-1].rsplit('\\',1)[-1].strip()[:40]
                       if doc else '') or 'Изображение'
                saved = self.db.conn.execute('INSERT OR IGNORE INTO personal_order_images VALUES (?,?,?,?,?,?)',
                    (uid,image_id,unique_id,file_id,'document' if doc else 'photo',label)).rowcount
                if saved:
                    self.db.conn.execute('INSERT INTO personal_image_previews VALUES (?,?,?)',(uid,image_id,thumbnail))
        count = len(self.personal_images(uid))
        await self.say(uid, ('Добавлено' if saved else 'Изображение уже в библиотеке или достигнут лимит')+
                       f' · {count} / {IMAGE_LIMIT}',markup)
