"""Owner views over orders and the materials frozen with each confirmation."""
import json
from collections import Counter

from .api import TelegramError
from .catalog import MODES
from .db import now
from .presentation import h, keyboard, number, pagination, rich_table
from .rich_ui import disclosure, screen


def order_label(kind, payload):
    if kind=='publish':
        assets=payload.get('assets') or {}
        photos=payload.get('orderPhotos') or {}
        comments=assets.get('commentTexts') or photos.get('comments')
        replies=assets.get('replyTexts') or photos.get('replies')
        if payload.get('sourceJob'):return 'Ответы из сбора или дозаказ'
        if comments and replies:return 'Главные комментарии и ответы'
        if replies:return 'Ответы'
        if comments:return 'Главные комментарии'
    return MODES.get(kind,(kind,))[0]


class OrderAnalyticsMixin:
    async def analysis_screen(self, uid, days=30):
        if not self.owner(uid):return
        since=now()-days*86400 if days else 0
        counts=Counter()
        members=Counter()
        groups=self.db.conn.execute('''SELECT user_id,kind,
            CASE WHEN kind='publish' AND json_valid(payload_json)
                 THEN json_object('sourceJob',json_extract(payload_json,'$.sourceJob'),
                     'assets',json_object('commentTexts',json_array_length(payload_json,'$.assets.commentTexts'),
                                          'replyTexts',json_array_length(payload_json,'$.assets.replyTexts')),
                     'orderPhotos',json_object('comments',json_array_length(payload_json,'$.orderPhotos.comments'),
                                               'replies',json_array_length(payload_json,'$.orderPhotos.replies')))
                 ELSE '{}' END AS profile,COUNT(*) AS total
            FROM tasks WHERE created_at>=? AND user_id<>? GROUP BY user_id,kind,profile''',(since,uid))
        for row in groups:
            label=order_label(row['kind'],json.loads(row['profile']))
            counts[label]+=row['total']
            members[row['user_id'],label]+=row['total']
        rich,plain=screen('Аналитика заказов',[
            ('Период',f'{days} дн.' if days else 'Всё время'),
            ('Заказов траферов',number(sum(counts.values()))),
            *[(label,number(count)) for label,count in counts.most_common(7)],
        ])
        if members:
            ranked=[]
            for (member,label),count in members.most_common(8):
                user=self.db.user(member) or {}
                name=user.get('full_name') or ('@'+user['username'] if user.get('username') else str(member))
                ranked.append((name[:45],label,number(count)))
            rich+='<h3>Кто чаще заказывает</h3>'+rich_table(('Трафер','Тип','Заказов'),ranked)
            plain+='\n\n<b>Кто чаще заказывает</b>\n'+'\n'.join(' · '.join(map(h,row)) for row in ranked)
        await self.tg.rich(uid,rich,plain,keyboard(
            [(label,'analysis:period:'+str(value),'primary' if days==value else None)
             for value,label in ((7,'7 дней'),(30,'30 дней'),(0,'Всё время'))],
            [('Видео в работе','analysis:videos',None),('Все заказы','adm:jobs:all:0',None)],
            [('Оплата и выручка','bill:menu',None),('Трафик команды','traffic:admin:0',None)],
            [('↶ Панель','admin',None)]))

    async def active_order_videos(self,uid):
        if not self.owner(uid):return
        running=self.db.running()
        lines=['<b>Видео в работе</b>']
        rows=[]
        for task in running[:8]:
            link=self.owner_order_video_links(task)
            lines.append('\n<b>'+h(task['display_name'][:70])+'</b> · <code>'+str(task['user_id'])+'</code>')
            if link:
                lines.extend(f'<a href="{h(url)}">Видео {index}</a>' for index,url in enumerate(link[:3],1))
            else:
                lines.append('Видео ещё не появились в сохранённом состоянии.')
            rows.append([(task['task_id'],'adm:job:'+task['task_id'],None),
                         ('Все видео','videos:'+task['task_id'],None)])
        if not running:lines.append('\nСейчас нет выполняемых заказов.')
        await self.say(uid,'\n'.join(lines),self.owner_keyboard(*rows,[('↶ Аналитика','analysis',None)]))

    async def order_materials(self,uid,tid,page=0):
        owner=self.owner(uid)
        task=self.db.task(tid,None if owner else uid)
        if not task:return await self.say(uid,'Заказ не найден.')
        payload=json.loads(task['payload_json'])
        assets=payload.get('assets') or {}
        photos=payload.get('orderPhotos') or {}
        summary=[]
        if name:=payload.get('orderTemplate'):
            summary.append(('Шаблон',name))
        examples=[]
        for key,label in (('commentTexts','Главные комментарии'),('replyTexts','Ответы')):
            values=assets.get(key) or []
            if values:
                examples.append((label,values))
        files=list(dict.fromkeys(file for target in photos.values() for file in target))
        if files:summary.append(('Изображения',number(len(files))))
        rich,plain=screen('▧ Материалы заказа',summary,subtitle=task['display_name'])
        for label,values in examples:
            title=f'{label} · {number(len(values))}'
            lines=[h(line[:220]) for line in values[:3]]
            rich+=disclosure(title,'<ul>'+''.join('<li>'+line+'</li>' for line in lines)+'</ul>')
            plain+='\n\n<b>'+h(title)+'</b>\n'+'\n'.join(lines)
        if not examples and not files:
            rich+='<p>У этого заказа нет сохранённых текстов и изображений.</p>'
            plain+='\n\nУ этого заказа нет сохранённых текстов и изображений.'
        thumbnails=[(f'Изображение {index+1}',f'materials_image:{tid}:{index}',None)
                    for index in range(page*6,min((page+1)*6,len(files)))]
        markup=self.owner_keyboard if owner else keyboard
        await self.tg.rich(uid,rich,plain,markup(
            [('Все тексты · TXT','materials_text:'+tid,None)] if assets.get('commentTexts') or assets.get('replyTexts') else [],
            [('Видео заказа','videos:'+tid,None)],
            *[thumbnails[i:i+2] for i in range(0,len(thumbnails),2)],
            pagination('order_materials:'+tid+':',page,(page+1)*6<len(files)),
            [('↶ Заказ',('adm:job:' if owner else 'task:')+tid,None)]))

    async def order_material_file(self,uid,tid,index=None):
        task=self.db.task(tid,None if self.owner(uid) else uid)
        if not task:return
        payload=json.loads(task['payload_json'])
        if index is not None:
            photos=payload.get('orderPhotos') or {}
            files=list(dict.fromkeys(file for target in photos.values() for file in target))
            if index>=len(files):return
            try:
                await self.tg.call('sendPhoto',{'chat_id':uid,'photo':files[index]})
            except TelegramError as exc:
                if exc.code!=400:raise
                await self.tg.call('sendDocument',{'chat_id':uid,'document':files[index]})
            return
        assets=payload.get('assets') or {}
        sections=[]
        if template:=payload.get('orderTemplate'):
            sections.append('Шаблон · '+template)
        for key,label in (('commentTexts','Главные комментарии'),('replyTexts','Ответы')):
            if lines:=assets.get(key):
                sections.append(label+'\n'+'\n'.join(lines))
        if sections:
            await self.tg.attachment(uid,'\n\n'.join(sections).encode('utf-8'),f'order-{tid}-texts.txt')
