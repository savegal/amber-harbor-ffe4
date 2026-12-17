"""Owner-managed covers for the main Telegram sections."""
from hashlib import blake2s
from io import BytesIO

from PIL import Image, ImageOps

from .api import TelegramError
from .presentation import keyboard
from .rich_ui import screen


HOME_COVER_KEY = 'home_cover_photo'
HOME_COVER_DRAFT = 'home_cover_upload'
COVER_HTML = {
    'photo': '<img src="tg://photo?id=preview"/>',
    'video': '<video src="tg://video?id=preview"></video>',
    'animation': '<video src="tg://video?id=preview"></video>',
}
COVER_LABELS = {'photo':'Фото','video':'Видео','animation':'GIF'}
COVER_FILE_LIMIT = 20*1024*1024
COVER_SECTIONS = {
    'home': ('Главное меню','home'),
    'accounts': ('Аккаунты','accounts'),
    'tasks': ('Все задачи','tasks'),
    'proxies': ('Прокси','proxies'),
    'access': ('Подписка','access'),
}


def cover_file_id(media):
    value=media.get('file_id') if isinstance(media,dict) else None
    return value if isinstance(value,str) and 0<len(value)<=512 else None


def cover_photo_jpeg(content):
    try:
        with Image.open(BytesIO(content),formats=('JPEG','PNG','WEBP')) as source:
            if source.width*source.height>36_000_000 or max(source.size)>20*min(source.size):
                raise ValueError('Unsupported cover dimensions')
            photo=ImageOps.exif_transpose(source)
            photo.thumbnail((2560,2560),Image.Resampling.LANCZOS)
            rgba=photo.convert('RGBA')
            background=Image.new('RGB',rgba.size,'#20262f')
            background.paste(rgba,mask=rgba.getchannel('A'))
            with BytesIO() as output:
                background.save(output,format='JPEG',quality=88)
                return output.getvalue()
    except (OSError,Image.DecompressionBombError) as exc:
        raise ValueError('Invalid cover photo') from exc


class HomeCoverMixin:
    @staticmethod
    def cover_key(section):
        return HOME_COVER_KEY if section=='home' else f'section_cover_{section}'

    def home_cover_value(self,section='home'):
        store=getattr(self,'home_cover_store',self.db)
        row=store.conn.execute('SELECT value FROM metadata WHERE key=?',(self.cover_key(section),)).fetchone()
        return row[0] if row else None

    def home_cover(self,section='home'):
        value=self.home_cover_value(section)
        if not value:return None
        kind,_,file_id=value.partition(':')
        if kind in ('video','animation'):
            return (kind,file_id) if file_id else None
        return 'photo',value

    def home_cover_id(self,section='home'):
        cover=self.home_cover(section)
        return cover[1] if cover else None

    async def home_cover_sections(self,uid):
        if not self.owner(uid):return
        rich,plain=screen('Обложки разделов',subtitle='Выбери раздел. Для каждого можно установить фото, видео или GIF.')
        rows=[]
        for section,(title,_) in COVER_SECTIONS.items():
            cover=self.home_cover(section)
            label=COVER_LABELS[cover[0]] if cover else 'Без обложки'
            rows.append([(f'{title} · {label}',f'home_cover:open:{section}',None)])
        await self.tg.rich(uid,rich,plain,keyboard(*rows,[('↶ Панель владельца','admin',None)]))

    async def home_cover_screen(self,uid,section='home',*,notice=''):
        if not self.owner(uid):return
        title,preview=COVER_SECTIONS[section]
        cover=self.home_cover(section)
        rich,plain=screen('Обложка · '+title,
            [('Обложка',COVER_LABELS[cover[0]] if cover else 'Не установлена')],
            subtitle=notice)
        suffix='' if section=='home' else ':'+section
        rows=[[('Заменить обложку' if cover else 'Загрузить обложку','home_cover:upload'+suffix,'primary')]]
        if cover:
            value=self.home_cover_value(section)
            revision=blake2s(value.encode(),digest_size=8).hexdigest()
            rows.append([('Открыть раздел',preview,None),('Убрать обложку','home_cover:remove'+suffix+':'+revision,'danger')])
        await self.tg.rich(uid,rich,plain,keyboard(*rows,[('↶ Обложки разделов','home_cover:sections',None)]))

    async def home_cover_callback(self,uid,action):
        if not action.startswith('home_cover:'):return False
        if not self.owner(uid):return True
        draft=self.db.draft(uid)
        if draft and draft['mode']==HOME_COVER_DRAFT:
            self.db.clear_draft(uid)
        _,verb,*parts=action.split(':')
        if verb=='sections' and not parts:
            await self.home_cover_sections(uid)
            return True
        section_parts=parts[:-1] if verb=='remove' else parts
        section=section_parts[0] if section_parts else 'home'
        if section not in COVER_SECTIONS:return True
        if verb=='open' and len(parts)<=1:
            await self.home_cover_screen(uid,section)
        elif verb=='upload' and len(parts)<=1:
            self.db.save_draft(uid,HOME_COVER_DRAFT,'media',{'section':section})
            await self.home_cover_prompt(uid,section)
        elif verb=='remove' and len(parts) in (1,2):
            value=self.home_cover_value(section)
            if value and parts[-1]==blake2s(value.encode(),digest_size=8).hexdigest():
                store=getattr(self,'home_cover_store',self.db)
                removed=store.conn.execute('DELETE FROM metadata WHERE key=? AND value=?',(self.cover_key(section),value)).rowcount
                if removed:
                    self.db.log(uid,'home_cover_remove',section)
                    await self.home_cover_screen(uid,section,notice='Обложка убрана.')
                    return True
            await self.home_cover_screen(uid,section,notice='Настройка уже изменилась. Проверь текущее состояние.')
        return True

    async def home_cover_prompt(self,uid,section='home',*,notice=''):
        prompt='Пришли фото, видео MP4 или GIF. JPG, PNG, WebP, MP4 и GIF можно отправить файлом до 20 МБ.'
        if notice:prompt=notice+'\n\n'+prompt
        await self.say(uid,f'<b>Обложка · {COVER_SECTIONS[section][0]}</b>\n\n'+prompt,
                       keyboard([('↶ Отмена','home_cover:open:'+section,None)]))

    async def import_cover_document(self,uid,document):
        filename=str(document.get('file_name') or '').lower()
        mime=document.get('mime_type')
        if filename.endswith('.gif') or mime=='image/gif':
            kind='animation'
        elif filename.endswith('.mp4') or mime=='video/mp4':
            kind='video'
        elif filename.endswith(('.jpg','.jpeg','.png','.webp')) or mime in ('image/jpeg','image/png','image/webp'):
            kind='photo'
        else:
            raise ValueError('Unsupported cover format')
        file_id=cover_file_id(document)
        if not file_id:raise ValueError('Missing cover file')
        content,_=await self.tg.fetch_upload(file_id,COVER_FILE_LIMIT)
        if kind=='photo':
            content=cover_photo_jpeg(content)
        elif ((kind=='animation' and not content.startswith((b'GIF87a',b'GIF89a')))
              or (kind=='video' and content[4:8]!=b'ftyp')):
            raise ValueError('Invalid cover file')
        result=await self.tg.upload_cover_file(uid,kind,content)
        media=result.get(kind) if isinstance(result,dict) else None
        if kind=='video' and not isinstance(media,dict) and isinstance(result,dict) and isinstance(result.get('animation'),dict):
            kind='animation'
            media=result.get('animation')
        if kind=='photo':
            media=media[-1] if isinstance(media,list) and media else None
        file_id=cover_file_id(media)
        if not file_id:raise ValueError('Missing Telegram media')
        return kind,file_id

    async def receive_home_cover(self,uid,message):
        if not self.owner(uid):return
        draft=self.db.draft(uid)
        if not draft or draft['mode']!=HOME_COVER_DRAFT:return
        section=draft['data'].get('section','home')
        if section not in COVER_SECTIONS:return
        photos=message.get('photo') or []
        candidates=(('animation',message.get('animation')),('video',message.get('video')),
                    ('photo',photos[-1] if photos else None))
        cover=next(((kind,file_id) for kind,media in candidates if (file_id:=cover_file_id(media))),None)
        document=message.get('document')
        if cover is None and isinstance(document,dict):
            try:
                cover=await self.import_cover_document(uid,document)
            except (TelegramError,ValueError):
                if self.db.draft(uid)==draft:
                    await self.home_cover_prompt(uid,section,notice='Не удалось загрузить файл. Попробуй другой.')
                return
            if self.db.draft(uid)!=draft:return
        if cover is None:
            return await self.home_cover_prompt(uid,section)
        kind,file_id=cover
        value=file_id if kind=='photo' else f'{kind}:{file_id}'
        store=getattr(self,'home_cover_store',self.db)
        store.conn.execute('INSERT OR REPLACE INTO metadata VALUES (?,?)',(self.cover_key(section),value))
        self.db.clear_draft(uid)
        self.db.log(uid,'home_cover_set',section)
        await self.home_cover_screen(uid,section,notice='Обложка сохранена и появится при следующем открытии раздела.')
