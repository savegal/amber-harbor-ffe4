"""Account file uploads. Only import metadata and counters are persisted."""
from __future__ import annotations

import asyncio
from contextlib import suppress
from dataclasses import asdict, dataclass
from hashlib import sha256
import json
import logging
import re
from pathlib import PurePath
from secrets import token_hex

from .accounts import ACCOUNT_STATUS
from .api import ACCOUNT_FOLDER_ID, ApiError, TelegramError
from .bot import safe_api_error
from .db import MAX_USER_ID, now
from .imports import (
    ACCOUNT_FILE_SUFFIXES, MAX_ACCOUNT_FILE_BYTES, MAX_IMPORT_CONCURRENCY,
    ImportSummary, import_and_assign, parse_account_file, read_import_inventory,
)
from .message_privacy import neutral_text
from .presentation import h, keyboard, number, pagination, table_html
from .provider_alerts import diagnostic_value, request_diagnostic

log=logging.getLogger(__name__)
PREVIEW_SECONDS=300
MAX_PREVIEW_FILES=10
MAX_PREVIEW_BYTES=20 * 1024 * 1024
MEMBER_FOLDER_REQUIRED='Твой пул ещё недоступен для загрузки. Попроси владельца проверить настройки.'
MEMBER_FOLDER_RETRY_SECONDS=120
FOLDER_MOVE_BATCH=100
IMPORT_RESULTS={'assigned':'Добавлен в пул','pending':'Добавлен, ждёт проверки','duplicates':'Дубль',
                'conflicts':'Недоступен для твоего пула','unverified':'Не удалось определить аккаунт по данным входа',
                'rejected':'Ошибка импорта','stopped':'Импорт остановлен на этой записи',
                'uncertain':'Требуется сверка импорта','writing':'Запрос мог быть отправлен · требуется сверка',
                'unprocessed':'Не обработано'}
IMPORT_ERRORS={
    'invalid_cookies':'Сервис отклонил данные входа. Нужен свежий экспорт сессии.',
    'invalid_proxy':'Не удалось использовать назначенный прокси.',
    'missing_proxies':'Нет рабочих прокси.',
    'plan_account_limit':'Достигнут лимит аккаунтов.',
    'rate_limited':'Лимит запросов сервиса. Запись можно повторить позже.',
    'invalid_response':'Сервис не подтвердил результат записи.',
}


def import_stop_reason(summary:dict,owner:bool)->str:
    reason=summary.get('stopped') or ''
    if not reason and summary.get('isolated_timeout'):
        reason = (f'Запись №{summary["isolated_timeout"]} осталась без подтверждения. '
                  'Бот не отправлял её повторно.')
    if not owner and re.fullmatch(r'HTTP\s+\d{3}',reason,re.I):
        return 'Импорт временно недоступен. Обратись к владельцу.'
    return diagnostic_value(reason,400) if owner else neutral_text(reason)


def import_progress(summary:dict)->tuple[int,int]:
    processed=sum(summary.get(key,0) for key in ('assigned','duplicates','conflicts','rejected','unverified','uncertain'))
    return processed,max(0,summary['total']-processed)


def import_result(state:str,summary:dict)->tuple[str,str]:
    if state=='running':return '↻ Импорт аккаунтов','Выполняется'
    if state=='interrupted':return '⚠ Импорт прерван','Прерван'
    _,remaining=import_progress(summary)
    if not summary['assigned'] and not summary.get('uncertain'):
        if summary['duplicates']==summary['total'] and summary['total']:
            return 'Аккаунты уже в пуле','Без изменений'
        return '❌ Аккаунты не добавлены','Аккаунты не добавлены'
    if remaining or any(summary.get(key) for key in ('rejected','conflicts','unverified','uncertain','stopped')):
        return '⚠ Импорт выполнен частично','Частично'
    return '✓ Импорт завершён','Завершён'


def import_diagnostics(values:dict)->list[tuple[str,str]]:
    fields=('code','status','request_id','scope','message')
    labels=('Код API','HTTP','ID запроса','Нужно право','Описание')
    return [(label,detail) for key,label in zip(fields,labels) if key in values
            and (detail:=diagnostic_value(str(values[key]),650))]


def import_folder_label(data:dict)->str:
    if data.get('folder_mode')=='none':return 'Не задавать папку'
    return str(data.get('folder_name') or data.get('folder_id') or 'Из файла, если указана').strip()


@dataclass
class FilePreview:
    token:str
    accounts:list[dict]
    fingerprints:set[bytes]
    size:int


def parse_upload(content:bytes,suffix:str)->tuple[list[dict],int]:
    accounts=parse_account_file(content,suffix)
    if any('proxy' in account for account in accounts):
        raise ValueError('Файл содержит адрес прокси. Используй серверный импорт или укажи proxyId.')
    size=len(json.dumps(accounts,ensure_ascii=False,separators=(',',':')).encode())
    return accounts,size


class AccountImportUI:
    def __init__(self,app):
        self.app=app
        self.db=app.db
        self.previews:dict[int,FilePreview]={}
        self.preview_timers:dict[int,asyncio.TimerHandle]={}
        self.task:asyncio.Task|None=None
        self.running_id:str|None=None
        self.stop_requested=False
        self.auditing=False
        self.db.conn.execute("UPDATE account_imports SET state='interrupted' WHERE state='running'")
        self.db.conn.execute('''CREATE TABLE IF NOT EXISTS account_import_details (
            import_id TEXT NOT NULL, number INTEGER NOT NULL, outcome TEXT NOT NULL, detail_json TEXT NOT NULL,
            PRIMARY KEY(import_id,number))''')

    def clear_preview(self,uid:int)->None:
        if timer:=self.preview_timers.pop(uid,None):timer.cancel()
        self.previews.pop(uid,None)

    def _touch_preview(self,uid:int)->None:
        if timer:=self.preview_timers.pop(uid,None):timer.cancel()
        self.preview_timers[uid]=asyncio.get_running_loop().call_later(PREVIEW_SECONDS,self.clear_preview,uid)

    async def close(self)->None:
        for uid in tuple(self.previews):self.clear_preview(uid)
        if self.task and not self.task.done():
            self.task.cancel()
            with suppress(asyncio.CancelledError):await self.task

    def can_import(self,uid:int,target:int)->bool:
        return self.app.owner(uid) or (target==uid and self.db.is_active(uid,self.app.cfg.owner_id))

    def back_button(self,uid:int,target:int)->tuple:
        return ('↶ Аккаунты',f'adm:uaccounts:{target}' if self.app.owner(uid) else 'accounts',None)

    def get_job(self,uid:int,*,import_id:str|None=None,target_id:int|None=None)->dict|None:
        if not self.can_import(uid,target_id if target_id is not None else uid):return None
        job=self.db.account_import(uid,import_id=import_id,target_id=target_id,admin=self.app.owner(uid))
        return self.with_journal(job) if job and self.can_import(uid,job['target_id']) else None

    def with_journal(self,job:dict)->dict:
        # Recompute a new-format interrupted job from the per-entry journal. This
        # includes completed writes from after the most recent summary checkpoint.
        summary = dict(job['summary'])
        if job['state']=='interrupted' and summary.get('journal_version')==1:
            summary.update({key:0 for key in ('assigned','pending','created','updated','uncertain',
                                             'duplicates','conflicts','rejected','unverified')})
            for outcome,data in self.db.conn.execute(
                    'SELECT outcome,detail_json FROM account_import_details WHERE import_id=?',(job['import_id'],)):
                if outcome in ('assigned','pending'):
                    summary['assigned']+=1
                    summary['pending']+=outcome=='pending'
                    summary['created' if json.loads(data).get('created') else 'updated']+=1
                elif outcome in ('writing','uncertain'):
                    summary['uncertain']+=1
                elif outcome in ('duplicates','conflicts','rejected','unverified'):
                    summary[outcome]+=1
        elif 'uncertain' not in summary:
            count=self.db.conn.execute("SELECT count(*) FROM account_import_details WHERE import_id=? AND outcome='uncertain'",
                                       (job['import_id'],)).fetchone()[0]
            summary['uncertain']=count
            summary['rejected']=max(0,summary.get('rejected',0)-count)
        return {**job,'summary':summary}

    async def show_running(self,uid:int)->None:
        if self.get_job(uid,import_id=self.running_id):
            return await self.show(uid,import_id=self.running_id)
        await self.app.say(uid,'В кабинете уже идёт импорт. Попробуй немного позже.')

    def target_label(self,target:int)->str:
        if self.app.owner(target):return 'Владелец'
        user=self.db.user(target) or {}
        return user.get('full_name') or (f'@{user["username"]}' if user.get('username') else 'Трафер')

    def guarded_member_import(self,uid:int,target:int)->bool:
        return not self.app.owner(uid) or (not self.app.owner(target) and self.db.managed_account_isolation())

    async def start(self,uid:int,target:int)->None:
        if not self.can_import(uid,target):return
        if not 0<target<=MAX_USER_ID or (target!=uid and not self.db.user(target)):
            return await self.app.say(uid,'Трафер не найден. Открой его карточку в админке.')
        if self.running_id:return await self.show_running(uid)
        folder_id=self.db.member_import_folder(target) if self.app.owner(uid) and target!=uid else None
        if self.guarded_member_import(uid,target):
            assigned=set(self.db.account_ids(target))
            saved_folder=self.db.member_import_folder(target)
            try:
                if saved_folder:
                    # The worker verifies the folder and its current contents before writing.
                    folder_id=saved_folder
                elif assigned:
                    folder_id=await self.member_folder(target,assigned)
            except (ApiError,ValueError) as exc:
                message=safe_api_error(exc.code) if isinstance(exc,ApiError) else str(exc)
                return await self.app.say(uid,message,keyboard([self.back_button(uid,target)]))
        self.clear_preview(uid)
        token=token_hex(6)
        data={'target':target,'token':token}
        if folder_id:
            data['folder_id']=folder_id
        self.db.save_draft(uid,'account_import','file',data)
        label=h(self.target_label(target)[:100])
        destination=(f'├ Получатель · <b>{label}</b>\n└ Telegram ID · <code>{target}</code>'
                     if self.app.owner(uid) else 'Аккаунты появятся в разделе «Мои аккаунты».')
        await self.app.say(uid,f'<b>↑ Импорт аккаунтов</b>\n\n{destination}\n\n'
                           'Отправь файл документом. Подойдут TXT, JSON, ZIP, TAR и GZIP.\n'
                           'До 10 файлов по 10 МиБ. Общий объём подготовленных записей до 20 МиБ.\n\n'
                           'Перед импортом проверь количество записей и подтверди загрузку.',
                           keyboard([('↶ Отмена','acctimp:discard:'+token,None)]))

    async def receive(self,uid:int,document:dict|None)->None:
        draft=self.db.draft(uid)
        if not draft or draft['mode']!='account_import' or not self.can_import(uid,draft['data']['target']):return
        if self.running_id:return await self.show_running(uid)
        async def retry(message):
            if self.db.draft(uid)!=draft or not self.can_import(uid,draft['data']['target']):return
            preview=self.previews.get(uid)
            if preview and preview.token==draft['data']['token']:
                return await self.show_preview(uid,draft['data']['target'],preview,message)
            return await self.app.say(uid,h(message),keyboard([('↶ Отмена','acctimp:discard:'+draft['data']['token'],None)]))
        if not document:return await retry('Отправь TXT, JSON, ZIP, TAR или GZIP как документ.')
        suffix=PurePath(str(document.get('file_name') or '')).suffix.lower()
        if suffix not in ACCOUNT_FILE_SUFFIXES:
            return await retry('Отправь файл в одном из форматов TXT, JSON, ZIP, TAR или GZIP.')
        if type(document.get('file_size')) is int and document['file_size']>MAX_ACCOUNT_FILE_BYTES:
            return await retry('Размер файла превышает 10 МиБ. Раздели его на несколько файлов.')
        try:
            content,_=await self.app.tg.fetch_upload(document.get('file_id') or '',MAX_ACCOUNT_FILE_BYTES)
        except (ValueError,TelegramError):
            return await retry('Не удалось скачать документ. Проверь размер и отправь его ещё раз.')
        current=self.previews.get(uid)
        if current and current.token!=draft['data']['token']:current=None
        fingerprint=sha256(content).digest()
        if current and fingerprint in current.fingerprints:
            return await self.show_preview(uid,draft['data']['target'],current,'Этот файл уже добавлен.')
        if current and len(current.fingerprints)>=MAX_PREVIEW_FILES:
            return await retry('В один импорт можно добавить до 10 файлов. Подтверди текущий список.')
        try:accounts,size=await asyncio.to_thread(parse_upload,content,suffix)
        except ValueError as exc:
            return await retry('Файл не принят. Отправь исправленный файл.\n'+str(exc))
        if self.db.draft(uid)!=draft or not self.can_import(uid,draft['data']['target']):return
        current=self.previews.get(uid)
        if current and current.token!=draft['data']['token']:current=None
        if size+(current.size if current else 0)>MAX_PREVIEW_BYTES:
            return await retry('Объём записей в одном импорте превышает 20 МиБ. Раздели файлы.')
        if size+sum(preview.size for preview in self.previews.values())>MAX_PREVIEW_BYTES:
            return await retry('В кабинете уже готовятся другие файлы. Попробуй загрузить файл немного позже.')
        self.clear_preview(uid)
        target=draft['data']['target']
        token=token_hex(6)
        if current:
            current.accounts.extend(accounts)
            current.fingerprints.add(fingerprint)
            current.size+=size
            current.token=token
        else:
            current=FilePreview(token,accounts,{fingerprint},size)
        self.previews[uid]=current
        self._touch_preview(uid)
        data={'target':target,'token':token}
        prev_folder=str(draft['data'].get('folder_id') or '')
        if ACCOUNT_FOLDER_ID.fullmatch(prev_folder):
            data['folder_id']=prev_folder
            if draft['data'].get('folder_name'):data['folder_name']=str(draft['data']['folder_name'])[:40]
        elif draft['data'].get('folder_mode')=='none':
            data['folder_mode']='none'
        self.db.save_draft(uid,'account_import','confirm',data)
        await self.show_preview(uid,target,current)

    async def show_preview(self,uid:int,target:int,preview:FilePreview,notice:str='')->None:
        draft=self.db.draft(uid) or {}
        data=draft.get('data') if isinstance(draft.get('data'),dict) else {}
        rows=[('Получатель',self.target_label(target)[:100]),('Telegram ID',target)] if self.app.owner(uid) else []
        rows.extend([('Получено файлов',len(preview.fingerprints)),('Найдено записей',number(len(preview.accounts))),
                     ('Кабинет',getattr(self.app,'cabinet_name','') or 'Мой пул аккаунтов')])
        guarded=self.guarded_member_import(uid,target)
        if guarded:
            if self.app.owner(uid):
                rows.append(('Импорт в','Личная папка '+str(data['folder_id']) if data.get('folder_id') else 'Новая личная папка'))
            required={'multi_sids','sessionid'}
            missing=sum(not required.issubset({cookie.get('name') for cookie in entry['cookies'] if cookie.get('value')})
                        for entry in preview.accounts)
            if missing:
                rows.append(('Без полной пары cookies',number(missing)))
                notice=(notice+' ' if notice else '')+(
                    'Сервис проверит UID при защищённом импорте. Если формат не поддерживается, '
                    'запись будет пропущена без обновления чужого аккаунта.'
                    if getattr(self.db,'paid_tokora_only',False) or getattr(self.db,'owned_proxies_only',False)
                    else 'Для проверки UID нужен полный экспорт сессии с multi_sids и sessionid.')
        if self.app.owner(uid) and not guarded:
            rows.append(('Импорт в',import_folder_label(data)))
        rich,plain=table_html('▤ Проверка импорта',rows,
                              (notice or 'Можно добавить ещё файл. Подтверждение доступно 5 минут.')+
                              ' Выход в главное меню до запуска отменит подготовку.')
        await self.app.tg.rich(uid,rich,plain,keyboard(
            [(f'✓ Импортировать {number(len(preview.accounts))} записей','acctimp:apply:'+preview.token,'success')],
            [('▤ Выбрать папку','acctimp:folders:'+preview.token,None)] if self.app.owner(uid) and not guarded else [],
            [('× Отменить','acctimp:discard:'+preview.token,'danger')]))

    async def show_busy_preview(self,uid:int,preview:FilePreview,reason:str)->None:
        rich,plain=table_html('⏳ Импорт пока недоступен',[('Подготовлено записей',number(len(preview.accounts)))],
                              reason+' Список сохранён до конца срока подтверждения. Выход в главное меню отменит подготовку.')
        await self.app.tg.rich(uid,rich,plain,keyboard(
            [('Повторить запуск импорта','acctimp:apply:'+preview.token,'primary')],
            [('× Отменить импорт','acctimp:discard:'+preview.token,'danger')]))

    async def show_folders(self,uid:int,token:str,page:int=0)->None:
        if not self.app.owner(uid):return
        draft=self.db.draft(uid)
        preview=self.previews.get(uid)
        if not draft or draft['mode']!='account_import' or draft['data'].get('token')!=token or not preview or preview.token!=token:
            return await self.app.say(uid,'Этот экран импорта устарел. Открой аккаунты получателя заново.')
        self._touch_preview(uid)
        target=draft['data']['target']
        if self.guarded_member_import(uid,target):
            return await self.show_preview(uid,target,preview,'Для участника используется только его личная папка.')
        items=[]
        notice='Выбери папку кабинета, в которую попадут импортированные аккаунты.'
        try:
            res=await self.app.api.call('GET','/v1/account-folders',retries=0)
            if isinstance(res,dict) and res.get('available') is not False:
                items=[item for item in (res.get('items') or [])
                       if isinstance(item,dict) and ACCOUNT_FOLDER_ID.fullmatch(str(item.get('id') or ''))
                       and not self.db.owner_pool_conflict(uid,[],item['id'])]
            elif isinstance(res,dict) and res.get('available') is False:
                notice='Папки в кабинете недоступны.'
        except ApiError:
            notice='Не удалось загрузить список папок кабинета.'
        current=str(draft['data'].get('folder_id') or '')
        folder_mode=draft['data'].get('folder_mode')
        size=20
        page=min(page,max(0,(len(items)-1)//size))
        start=page*size
        folders_map={}
        rows=[('Получатель',self.target_label(target)[:100]),
              ('Записей',number(len(preview.accounts))),
              ('Выбор папки',import_folder_label(draft['data']))]
        use_file=not current and folder_mode!='none'
        buttons=[
            [('Из файла'+(' ✓' if use_file else ''),f'acctimp:folder:{token}:file','primary' if use_file else None)],
            [('Не задавать папку'+(' ✓' if folder_mode=='none' else ''),f'acctimp:folder:{token}:none',
              'primary' if folder_mode=='none' else None)],
        ]
        for item in items[start:start+size]:
            fid=str(item['id'])
            name=str(item.get('name') or fid).strip()[:40] or fid
            folders_map[fid]=name
            count=number(item.get('count') or 0)
            mark=' ✓' if fid==current else ''
            buttons.append([(f'▤ {name[:32]} ({count}){mark}',f'acctimp:folder:{token}:{fid}','primary' if fid==current else None)])
        buttons.append(pagination(f'acctimp:folders:{token}:',page,start+size<len(items)))
        buttons.append([('↶ Назад к проверке',f'acctimp:folder:{token}:back',None)])
        self.db.save_draft(uid,'account_import','confirm',{**draft['data'],'folders':folders_map})
        rich,plain=table_html('▤ Папка для импорта',rows,notice)
        await self.app.tg.rich(uid,rich,plain,keyboard(*buttons))

    async def pick_folder(self,uid:int,token:str,fid:str)->None:
        if not self.app.owner(uid):return
        draft=self.db.draft(uid)
        preview=self.previews.get(uid)
        if not draft or draft['mode']!='account_import' or draft['data'].get('token')!=token or not preview or preview.token!=token:
            return await self.app.say(uid,'Этот экран импорта устарел. Открой аккаунты получателя заново.')
        self._touch_preview(uid)
        target=draft['data']['target']
        if self.guarded_member_import(uid,target):
            return await self.show_preview(uid,target,preview,'Для участника используется только его личная папка.')
        if self.db.owner_pool_conflict(uid,[],fid):
            return await self.show_preview(uid,target,preview,'Эта папка закреплена за другим участником.')
        data={k:v for k,v in draft['data'].items() if k!='folders'}
        folders_map=draft['data'].get('folders') if isinstance(draft['data'].get('folders'),dict) else {}
        if fid=='back':
            return await self.show_preview(uid,target,preview)
        if fid in ('none','file'):
            data.pop('folder_id',None)
            data.pop('folder_name',None)
            if fid=='none':data['folder_mode']='none'
            else:data.pop('folder_mode',None)
            self.db.save_draft(uid,'account_import','confirm',data)
            notice='Бот пропустит поле папки при импорте.' if fid=='none' else 'Бот возьмёт папку из каждой записи, где она указана.'
            return await self.show_preview(uid,target,preview,notice)
        if not ACCOUNT_FOLDER_ID.fullmatch(fid) or fid not in folders_map:
            return
        fname=folders_map[fid]
        data.pop('folder_mode',None)
        data['folder_id']=fid
        data['folder_name']=fname
        self.db.save_draft(uid,'account_import','confirm',data)
        await self.show_preview(uid,target,preview,f'Выбрана папка: {fname}.')

    async def callback(self,uid:int,data:str)->None:
        if not self.can_import(uid,uid):return
        if data=='acctimp:self':return await self.start(uid,uid)
        parts=data.split(':')
        if len(parts)==4 and parts[1]=='folder':
            return await self.pick_folder(uid,parts[2],parts[3])
        if len(parts)==4 and parts[1]=='folders' and len(parts[3])<=6 and parts[3].isascii() and parts[3].isdecimal():
            return await self.show_folders(uid,parts[2],int(parts[3]))
        if len(parts)==4 and parts[1]=='history' and re.fullmatch(r'[0-9]{1,19}',parts[2]) and re.fullmatch(r'[0-9]{1,6}',parts[3]):
            target=int(parts[2])
            if 0<target<=MAX_USER_ID and self.can_import(uid,target):
                return await self.show_history(uid,target,int(parts[3]))
        if len(parts)!=3:return
        _,action,value=parts
        if action in ('start','last') and len(value)<=19 and value.isascii() and value.isdecimal():
            target=int(value)
            if not 0<target<=MAX_USER_ID:return
            if not self.can_import(uid,target):return
            if action=='start':
                if self.app.owner(uid):return await self.start(uid,target)
                return
            return await self.show(uid,target_id=target)
        if action=='status' and len(value)==12:return await self.show(uid,import_id=value)
        if action=='result' and len(value)==12:return await self.send_result(uid,value)
        if action=='details' and len(value)==12:return await self.send_details(uid,value)
        if action=='errors' and len(value)==12:return await self.send_details(uid,value,issues_only=True)
        if action=='audit' and len(value)==12:return await self.audit_import(uid,value)
        if action=='remaining' and len(value)==12:return await self.send_unprocessed(uid,value)
        if action=='folders':return await self.show_folders(uid,value)
        if action=='stop' and value==self.running_id and self.get_job(uid,import_id=value):
            self.stop_requested=True
            return await self.show(uid,import_id=value)
        if action not in ('apply','discard'):return
        draft=self.db.draft(uid)
        if not draft or draft['mode']!='account_import' or draft['data'].get('token')!=value:
            return await self.app.say(uid,'Этот экран импорта устарел. Открой аккаунты получателя заново.')
        target=draft['data']['target']
        if not self.can_import(uid,target):return
        if action=='discard':
            self.clear_preview(uid)
            self.db.clear_draft(uid)
            return await self.app.say(uid,'Импорт отменён.',keyboard([self.back_button(uid,target)]))
        preview=self.previews.get(uid)
        if self.auditing and preview and preview.token==value:
            return await self.show_busy_preview(uid,preview,'Дождись завершения сверки.')
        if self.running_id:
            if preview and preview.token==value:
                return await self.show_busy_preview(uid,preview,'В кабинете уже идёт другой импорт.')
            return await self.show_running(uid)
        if draft['step']!='confirm' or not preview or preview.token!=value:
            return await self.start(uid,target)
        if self.app.pool_checks.running_id or self.db.account_check_pending():
            return await self.show_busy_preview(uid,preview,'Дождись окончания проверки аккаунтов.')
        try:
            with self.db.account_action(None,user_id=target):
                pass
        except ValueError:
            return await self.show_busy_preview(uid,preview,'Аккаунты или кабинет заняты заказом либо проверкой.')
        folder_id=str(draft['data'].get('folder_id') or '')
        accounts=preview.accounts
        guarded=self.guarded_member_import(uid,target)
        if guarded:
            accounts=[{'cookies':entry['cookies']} for entry in accounts]
        elif draft['data'].get('folder_mode')=='none':
            accounts=[{key:value for key,value in entry.items() if key!='folderId'} for entry in accounts]
        elif ACCOUNT_FOLDER_ID.fullmatch(folder_id):
            accounts=[{**entry,'folderId':folder_id} for entry in accounts]
        await self.launch(uid,target,accounts,expected_folder=folder_id if guarded else None,
                          preview_token=preview.token)

    async def show_history(self,uid:int,target:int,page:int)->None:
        size=8
        jobs=self.db.account_import_history(uid,target,admin=self.app.owner(uid),limit=size+1,offset=page*size)
        rows=[]
        buttons=[]
        for job in jobs[:size]:
            summary=self.with_journal(job)['summary']
            stamp=self.app.format_date(summary['created_at']) if summary.get('created_at') else 'Дата неизвестна'
            _,outcome=import_result(job['state'],summary)
            rows.append((stamp,f'{number(summary["total"])} · {outcome}'))
            buttons.append([(f'{number(summary["total"])} записей · {outcome}','acctimp:status:'+job['import_id'],None)])
        rich,plain=table_html('▥ История импорта',rows,'Пока нет записей на этой странице.' if not rows else '')
        await self.app.tg.rich(uid,rich,plain,keyboard(*buttons,pagination(f'acctimp:history:{target}:',page,len(jobs)>size),
                                                    [self.back_button(uid,target)]))

    def render(self,uid:int,job:dict)->tuple[str,str,dict]:
        status=job['state']
        summary=job['summary']
        total=summary['total']
        finished,remaining=import_progress(summary)
        title,_=import_result(status,summary)
        conflict_label='Закреплены за другим' if self.app.owner(uid) else 'Вне твоего пула'
        owner=self.app.owner(uid)
        rows=[('Получатель',self.target_label(job['target_id'])[:100]),('Telegram ID',job['target_id'])] if owner else []
        if owner and getattr(self.app,'cabinet_name',''):
            rows.append(('Кабинет',self.app.cabinet_name))
        rows.append(('Обработано',f'{number(finished)} / {number(total)} · {finished*100//total if total else 0}%'))
        if 'created' in summary:
            rows.extend([('Добавлено новых',number(summary['created'])),('Обновлено',number(summary['updated']))])
        else:
            rows.append(('Закреплено',number(summary['assigned'])))
        rows.extend([('Из них ждут проверки',number(summary['pending'])),('Дубли',number(summary['duplicates'])),
                     (conflict_label,number(summary['conflicts'])),('Отклонено',number(summary['rejected'])),
                     ('Требуют сверки',number(summary.get('uncertain',0))),
                     ('Осталось обработать' if status=='running' else 'Не обработано',number(remaining))])
        reason=import_stop_reason(summary,owner)
        if summary.get('unverified'):
            rows.append(('UID не определён',number(summary['unverified'])))
            if not reason:reason='Для этих записей нужен файл с cookies multi_sids и sessionid, чтобы проверить владельца аккаунта.'
        if status=='interrupted':
            reason='Процесс перезапустился. Номера необработанных записей и записей для сверки есть в отчёте.'
        elif status=='running' and self.stop_requested and self.running_id==job['import_id']:
            reason='Остановка после завершения уже отправленных запросов.'
        elif status=='running' and summary.get('retry_at',0)>now():
            reason=f'Сервис ограничил число запросов. Импорт продолжится автоматически примерно через {summary["retry_at"]-now()} сек.'
        if status=='running' and summary.get('isolated_timeout') and not self.stop_requested and summary.get('retry_at',0)<=now():
            reason+=' Импорт продолжается по две записи за раз.'
        if summary.get('uncertain'):
            reason=(reason+' Не отправляй записи, требующие сверки, до уточнения их результата.').strip()
        if not reason and status=='finished' and summary['rejected']:
            reason='Открой отчёт, чтобы посмотреть причины отклонения.'
        if status=='running' and not reason:
            reason='Можно открыть другой раздел. Когда импорт закончится, придёт сообщение.'
        if status!='running':
            pool_size=len(self.db.account_ids(job['target_id']))
            rows.append(('В локальном пуле',number(pool_size)))
            if owner and job['target_id']!=uid and pool_size and not self.db.member_import_folder(job['target_id']):
                reason=(reason+' Для запуска собери личную папку из назначенных аккаунтов.').strip()
        if owner:rows.extend(import_diagnostics(summary.get('diagnostic') or {}))
        rich,plain=table_html(title,rows,caption=reason)
        import_id=job['import_id']
        if status=='running':
            controls=keyboard([('↻ Обновить','acctimp:status:'+import_id,None),
                               ('■ Остановить','acctimp:stop:'+import_id,'danger')],[('↶ В кабинет','home',None)])
        else:
            start=f'acctimp:start:{job["target_id"]}' if self.app.owner(uid) else 'acctimp:self'
            _,back,_=self.back_button(uid,job['target_id'])
            problems=summary['rejected']+summary['conflicts']+summary.get('uncertain',0)+summary.get('unverified',0)
            controls=keyboard([('Открыть аккаунты',back,'success')],
                              [('Собрать личную папку',f'adm:fsrepair:{job["target_id"]}','primary')]
                              if owner and job['target_id']!=uid and self.db.account_ids(job['target_id']) else [],
                              [('↻ Сверить с Tokora','acctimp:audit:'+import_id,'primary')]
                              if owner and (summary['assigned'] or summary.get('uncertain')) else [],
                              [(f'Показать ошибки · {problems}','acctimp:errors:'+import_id,None)] if problems else [],
                              [(f'⇩ Не обработано · {remaining}','acctimp:remaining:'+import_id,None)]
                              if remaining and summary.get('journal_version')==1 else [],
                              [('↑ Загрузить ещё',start,None),('⇩ Подробный отчёт','acctimp:details:'+import_id,None)],
                              [('▥ История',f'acctimp:history:{job["target_id"]}:0',None),('↶ В кабинет','home',None)])
        return rich,plain,controls

    async def audit_import(self, uid: int, import_id: str) -> None:
        """Compare historical IDs with today's cabinet without changing ownership."""
        if not self.app.owner(uid):
            return
        job = self.get_job(uid, import_id=import_id)
        if not job or job['state'] == 'running':
            return
        if self.auditing or self.running_id:
            return await self.app.say(uid, 'В кабинете идёт импорт или сверка. Дождись завершения.')
        assigned = {aid for aid, _ in self.db.account_import_items(import_id)}
        receipts = set()
        missing_numbers = []
        for n, outcome, raw in self.db.conn.execute(
                'SELECT number,outcome,detail_json FROM account_import_details WHERE import_id=? ORDER BY number',
                (import_id,)):
            detail = json.loads(raw)
            if outcome in ('assigned', 'pending') and detail.get('id'):
                assigned.add(detail['id'])
            elif outcome in ('uncertain', 'writing'):
                if detail.get('receipt_id'):
                    receipts.add(detail['receipt_id'])
                else:
                    missing_numbers.append(str(n))
        summary = job['summary']
        missing_ids = max(0, summary['assigned'] - len(assigned))
        unknown = max(len(missing_numbers), summary.get('uncertain', 0) - len(receipts))
        self.auditing = True
        try:
            async with asyncio.timeout(45):
                visible, total = await read_import_inventory(self.app.api, assigned | receipts)
        except (ApiError, TimeoutError) as exc:
            code = exc.code if isinstance(exc, ApiError) else 'connection_unavailable'
            return await self.app.say(uid, 'Сверка не завершена. Число аккаунтов неизвестно. '
                                      + h(diagnostic_value(code, 100)),
                                      keyboard([('↻ Повторить сверку', 'acctimp:audit:'+import_id, None)],
                                               [('↶ К результату', 'acctimp:status:'+import_id, None)]))
        finally:
            self.auditing = False

        unseen = assigned - visible.keys()
        rows = [('Кабинет', getattr(self.app, 'cabinet_name', '') or 'Текущий'),
                ('Всего в Tokora', number(total)),
                ('Зачислено при импорте', number(summary['assigned'])),
                ('Из них видно сейчас', number(len(assigned) - len(unseen))),
                ('Не найдено в списке', number(len(unseen)))]
        if missing_ids or unknown:
            rows.append(('Без сохранённого ID', number(missing_ids + unknown)))
        if receipts:
            rows.append(('Видно из спорных ID', f'{len(receipts & visible.keys())} / {len(receipts)}'))
        if missing_numbers:
            rows.append(('Без ID · номера записей', ', '.join(missing_numbers[:12])
                         + (' …' if len(missing_numbers) > 12 else '')))
        notes = []
        if unseen or receipts - visible.keys():
            notes.append('Проверь выбранный кабинет и ключ API. До выяснения не загружай эти записи повторно.')
        if unknown or missing_ids:
            notes.append('Записи без ID нельзя сопоставить по этому отчёту.')
        notes.append('Сверка не меняет привязки аккаунтов.')
        title = '⚠️ Нужна сверка' if unseen or receipts or unknown or missing_ids else '✓ Список подтверждён'
        rich, plain = table_html(title, rows, caption=' '.join(notes))
        await self.app.tg.rich(uid, rich, plain, keyboard(
            [('↻ Проверить ещё раз', 'acctimp:audit:'+import_id, None)],
            [('↶ К результату', 'acctimp:status:'+import_id, None)]))

    async def send_unprocessed(self,uid:int,import_id:str)->None:
        job=self.get_job(uid,import_id=import_id)
        if not job or job['state']=='running' or job['summary'].get('journal_version')!=1:
            return
        recorded={row[0] for row in self.db.conn.execute(
            "SELECT number FROM account_import_details WHERE import_id=? AND outcome NOT IN ('stopped','unprocessed')",(import_id,))}
        numbers=[str(i) for i in range(1,job['summary']['total']+1) if i not in recorded]
        if not numbers:
            return await self.app.say(uid,'Необработанных записей нет.')
        await self.app.tg.attachment(uid,('\n'.join(numbers)+'\n').encode(),f'import-{import_id}-unprocessed.txt',
                                     'Номера записей, которые бот не отправлял на импорт. Нумерация общая для загруженных файлов.')

    async def send_result(self,uid:int,import_id:str)->None:
        if not self.get_job(uid,import_id=import_id):return
        items=self.db.account_import_items(import_id)
        if not self.app.owner(uid):
            assigned=set(self.db.account_ids(uid))
            items=[(aid,ready) for aid,ready in items if aid in assigned]
        if not items:return await self.app.say(uid,'Назначенных аккаунтов в этом импорте пока нет.')
        lines=[aid+' · '+('готов' if ready else 'ждёт проверки') for aid,ready in items]
        content='\n'.join(lines)+'\n'
        if not self.app.owner(uid):content=neutral_text(content)
        await self.app.tg.attachment(uid,content.encode(),
                                     f'accounts-{import_id}.txt','Назначенные аккаунты · ID и статус при импорте')

    async def show(self,uid:int,*,import_id:str|None=None,target_id:int|None=None)->None:
        job=self.get_job(uid,import_id=import_id,target_id=target_id)
        if not job:return await self.app.say(uid,'Импортов для этого получателя пока нет.')
        await self.app.live_cards.open_account_import(uid,job)

    async def send_details(self,uid:int,import_id:str,*,issues_only=False)->None:
        job=self.get_job(uid,import_id=import_id)
        if not job:return
        owner=self.app.owner(uid)
        assigned=set(self.db.account_ids(uid))
        lines=[]
        entries={entry['number']:entry for entry in self.db.conn.execute(
            'SELECT * FROM account_import_details WHERE import_id=? ORDER BY number',(import_id,))}
        summary=job['summary']
        full_journal=summary.get('journal_version')==1
        numbers=range(1,summary['total']+1) if full_journal and job['state']!='running' else entries
        for index in numbers:
            entry=entries.get(index)
            if entry is None or entry['outcome']=='stopped':
                if not issues_only:
                    lines.append(f'{index}. {IMPORT_RESULTS["unprocessed"]}')
                continue
            if issues_only and entry['outcome'] not in ('rejected','conflicts','uncertain','unverified','writing'):
                continue
            detail=json.loads(entry['detail_json'])
            label=IMPORT_RESULTS.get(entry['outcome'],'Результат неизвестен')
            if entry['outcome'] in ('assigned','pending') and detail.get('created') is False:
                label='Обновлён, ждёт проверки' if entry['outcome']=='pending' else 'Обновлён'
            if detail.get('error') and entry['outcome']!='uncertain':
                error=detail['error']
                label+=' · '+IMPORT_ERRORS.get(error,safe_api_error(error))
            if owner or detail.get('id') in assigned:
                if detail.get('username'):label+=' · @'+detail['username']
                if owner and detail.get('id'):label+=' · '+detail['id']
                if owner and detail.get('receipt_id'):label+=' · ID из ответа '+detail['receipt_id']
                if detail.get('status') in ACCOUNT_STATUS:label+=' · '+ACCOUNT_STATUS[detail['status']]
            lines.append(f'{entry["number"]}. {label}')
            if owner:
                lines.extend(f'  {name} · {value}' for name,value in import_diagnostics(detail.get('diagnostic') or {}))
        if reason:=import_stop_reason(job['summary'],owner):
            lines.append('\nПричина остановки · '+reason)
        if owner:
            lines.extend(f'{name} · {value}' for name,value in import_diagnostics(job['summary'].get('diagnostic') or {}))
        if not lines:return await self.app.say(uid,'Подробности по записям пока недоступны.')
        content='\n'.join(lines)+'\n'
        if not owner:content=neutral_text(content)
        await self.app.tg.attachment(uid,content.encode('utf-8-sig'),f'import-{import_id}-details.txt')

    async def validate_member_folder(self,uid:int,folder_id:str,assigned:set[str])->None:
        if not ACCOUNT_FOLDER_ID.fullmatch(folder_id):raise ValueError(MEMBER_FOLDER_REQUIRED)
        if self.db.member_import_folder_assignee(folder_id) not in (None,uid):
            raise ValueError(MEMBER_FOLDER_REQUIRED)
        if not assigned:
            folders=await self.app.api.call('GET','/v1/account-folders',retries=0)
            items=folders.get('items') if isinstance(folders,dict) else None
            if not isinstance(items,list) or folders.get('available') is not True:
                raise ValueError(MEMBER_FOLDER_REQUIRED)
            match=next((item for item in items if isinstance(item,dict) and item.get('id')==folder_id),None)
            if not match or self.db.member_folder_name_pending(str(match.get('name') or ''),except_uid=uid):
                raise ValueError(MEMBER_FOLDER_REQUIRED)
        scoped=await self.app.api.accounts_in_folder(folder_id,expected_count=len(assigned) if assigned else None)
        if set(scoped)!=assigned or set(self.db.account_ids(uid))!=assigned:
            raise ValueError('Состав пула изменился. '+MEMBER_FOLDER_REQUIRED)

    async def member_folder(self,uid:int,assigned:set[str])->str:
        folder_id=self.db.member_import_folder(uid)
        if not folder_id and assigned:
            records=await self.app.api.accounts_for(sorted(assigned))
            folders={row.get('folderId') for row in records.values()}
            if len(folders)==1 and set(records)==assigned:
                folder_id=next(iter(folders))
        if not isinstance(folder_id,str):raise ValueError(MEMBER_FOLDER_REQUIRED)
        await self.validate_member_folder(uid,folder_id,assigned)
        return folder_id

    async def read_member_folders(self)->list[dict]:
        folders=await self.app.api.call('GET','/v1/account-folders',retries=0)
        items=folders.get('items') if isinstance(folders,dict) else None
        if not isinstance(items,list) or folders.get('available') is not True:
            raise ValueError(MEMBER_FOLDER_REQUIRED)
        return items

    async def create_member_folder(self,uid:int,*,actor:int|None=None,
                                   assigned:set[str]|None=None)->str:
        """Recover an in-progress creation by its reserved name before issuing another POST."""
        name,attempted=self.db.member_folder_request(uid,f'Pool {token_hex(12)}')
        items=await self.read_member_folders()
        matches=[item for item in items if isinstance(item,dict) and item.get('name')==name]
        if matches:
            if not attempted or len(matches)!=1:
                raise ValueError(MEMBER_FOLDER_REQUIRED)
            folder=matches[0]
        else:
            if attempted and now()-attempted<MEMBER_FOLDER_RETRY_SECONDS:
                raise ValueError('Пул ещё готовится. Повтори операцию через пару минут.')
            if not self.can_import(actor if actor is not None else uid,uid) or (actor is None and self.stop_requested):
                raise ValueError('Импорт остановлен.')
            self.db.set_member_folder_attempt(uid,now())
            try:
                folder=await self.app.api.call('POST','/v1/account-folders',payload={'name':name},retries=0)
            except ApiError as exc:
                if exc.status in (400,401,402,403,404,429):
                    self.db.set_member_folder_attempt(uid,0)
                raise
        folder_id=folder.get('id') if isinstance(folder,dict) else None
        if (not isinstance(folder_id,str) or not ACCOUNT_FOLDER_ID.fullmatch(folder_id)
                or folder.get('name')!=name or type(folder.get('count')) is not int
                or not 0<=folder['count']<=(len(assigned) if assigned is not None else 0)):
            raise ApiError('invalid_response')
        if assigned is None:
            await self.validate_member_folder(uid,folder_id,set())
        elif (self.db.member_import_folder_assignee(folder_id) not in (None,uid)
              or self.db.member_folder_name_pending(name,except_uid=uid)
              or not set(await self.app.api.accounts_in_folder(folder_id))<=assigned):
            raise ValueError('Новая папка содержит посторонние аккаунты или уже занята.')
        return folder_id

    async def repair_member_folder(self,actor:int,target:int)->tuple[str,int,int]:
        """Move only locally assigned IDs into one isolated folder; never reimport sessions."""
        if not self.app.owner(actor) or self.app.owner(target) or not self.db.user(target):
            raise ValueError('Трафер недоступен.')
        if self.running_id or self.auditing:
            raise ValueError('Дождись завершения импорта или сверки.')
        with self.db.account_action(None,user_id=target) as renew:
            if self.db.account_check_pending():
                raise ValueError('Дождись окончания общей проверки аккаунтов.')
            assigned=set(self.db.account_ids(target))
            if not assigned:
                raise ValueError('У трафера нет назначенных аккаунтов.')
            used,unknown=self.db._task_accounts()
            if unknown or assigned.intersection(used):
                raise ValueError('Дождись завершения задач, использующих эти аккаунты.')
            records,_=await read_import_inventory(self.app.api,assigned)
            renew()
            if set(records)!=assigned:
                raise ValueError(f'В Tokora не найдено аккаунтов из пула: {len(assigned-set(records))}. '
                                 'Сначала проверь их наличие в кабинете.')
            folders={item['id']:item for item in await self.read_member_folders()
                     if isinstance(item,dict) and isinstance(item.get('id'),str)
                     and ACCOUNT_FOLDER_ID.fullmatch(item['id'])}
            sources={}
            for aid,record in records.items():
                source=record.get('folderId')
                if source in (None,''):
                    source=''
                elif (not isinstance(source,str) or source not in folders
                      or self.db.member_import_folder_assignee(source) not in (None,target)
                      or self.db.member_folder_name_pending(str(folders[source].get('name') or ''),except_uid=target)):
                    raise ValueError('Часть аккаунтов находится в неизвестной или чужой закреплённой папке. Проверь пул.')
                sources.setdefault(source,[]).append(aid)

            # Prefer the already bound folder (if clean) or the exact existing scope.
            # If it contains outsiders, leave them untouched in the original folder.
            bound=self.db.member_import_folder(target)
            folder_id=None
            scoped=set()
            candidates=[bound]
            if len(sources)==1:
                candidates.append(next(iter(sources)))
            for candidate in dict.fromkeys(candidates):
                if (candidate not in folders
                        or self.db.member_import_folder_assignee(candidate) not in (None,target)
                        or self.db.member_folder_name_pending(str(folders[candidate].get('name') or ''),except_uid=target)):
                    continue
                contained=set(await self.app.api.accounts_in_folder(candidate))
                if contained<=assigned and (candidate==bound or contained==assigned):
                    folder_id,scoped=candidate,contained
                    break
            renew()
            if folder_id is None:
                folder_id=await self.create_member_folder(target,actor=actor,assigned=assigned)
                scoped=set(await self.app.api.accounts_in_folder(folder_id))
            if scoped!=set(sources.get(folder_id,[])):
                raise ValueError('Состав папки изменился. Повтори сборку после сверки кабинета.')

            moved=0
            for source,ids in sources.items():
                if source==folder_id:continue
                for offset in range(0,len(ids),FOLDER_MOVE_BATCH):
                    renew()
                    if (set(self.db.account_ids(target))!=assigned or self.db.account_check_pending()
                            or self.db.member_import_folder_assignee(folder_id) not in (None,target)):
                        raise ValueError('Настройки пула изменились. Повтори сборку.')
                    batch=sorted(ids[offset:offset+FOLDER_MOVE_BATCH])
                    # Tokora accepts explicit IDs OR a source/filter, never both.
                    # Passing only the verified IDs cannot move other members' sessions.
                    payload={'accountIds':batch}
                    error=None
                    try:
                        reply=await self.app.api.call('POST',f'/v1/account-folders/{folder_id}/accounts',
                                                      payload=payload,retries=0)
                        if not isinstance(reply,dict) or type(reply.get('moved')) is not int or reply['moved']!=len(batch):
                            error=ApiError('invalid_response')
                    except ApiError as exc:
                        error=exc
                    # Even on a timeout, trust only a fresh read. Never replay the POST.
                    actual=set(await self.app.api.accounts_in_folder(folder_id))
                    renew()
                    if actual!=scoped.union(batch):
                        if error and actual==scoped:raise error
                        raise ValueError(f'Перенос не подтверждён полностью. В папке сейчас {len(actual&assigned)} '
                                         f'из {len(assigned)} назначенных аккаунтов. Повтори сборку для оставшихся.')
                    scoped=actual
                    moved+=len(batch)
            renew()
            await self.validate_member_folder(target,folder_id,assigned)
            renew()
            self.db.bind_member_import_folder(target,folder_id)
            # Existing queued orders retain their local IDs and normal launch checks.
            self.db.conn.execute("UPDATE tasks SET target_retry_at=0 WHERE user_id=? AND state='queued' "
                                 "AND error_code='account_folder_mismatch'",(target,))
            return folder_id,len(assigned),moved

    async def launch(self,uid:int,target:int,accounts:list[dict],*,expected_folder:str|None=None,
                     preview_token:str|None=None)->None:
        if not self.can_import(uid,target):return
        if self.running_id:return await self.show_running(uid)
        if self.auditing:return await self.app.say(uid,'Дождись завершения сверки и подтверди импорт ещё раз.')
        import_id=token_hex(6)
        summary=ImportSummary(len(accounts))
        started_at=now()
        self.db.create_account_import(import_id,uid,target,{**asdict(summary),'created_at':started_at,'journal_version':1})
        self.running_id=import_id
        self.stop_requested=False
        self.task=asyncio.create_task(self.run_import(uid,target,import_id,accounts,summary,expected_folder=expected_folder,
                                                      preview_token=preview_token,started_at=started_at))
        await self.show(uid,import_id=import_id)

    async def run_import(self,uid:int,target:int,import_id:str,accounts:list[dict],
                         summary:ImportSummary,*,expected_folder:str|None=None,preview_token:str|None=None,
                         started_at:int|None=None)->None:
        self_service=self.guarded_member_import(uid,target)
        expected_pool=set()
        folder_id=None
        metadata={'created_at':started_at or now(),'journal_version':1}

        def consume_preview():
            if preview_token and (preview:=self.previews.get(uid)) and preview.token==preview_token:
                self.clear_preview(uid)
            if preview_token and (draft:=self.db.draft(uid)) and draft['mode']=='account_import' and draft['data'].get('token')==preview_token:
                self.db.clear_draft(uid)

        def allowed():
            return self.can_import(uid,target) and (not self_service or (
                self.db.member_import_folder(target)==folder_id and set(self.db.account_ids(target))==expected_pool))

        def progress(result:ImportSummary)->None:
            nonlocal summary
            summary=result
            self.db.save_account_import(import_id,'running',{**asdict(result),**metadata})

        state='interrupted'
        try:
            if self_service:
                expected_pool=set(self.db.account_ids(target))
                with self.db.account_action(None,user_id=target):
                    if not self.can_import(uid,target):raise ValueError('Доступ к импорту закончился.')
                    if self.db.account_check_pending():raise ValueError('Дождись окончания общей проверки аккаунтов.')
                    if expected_folder=='' and expected_pool:
                        raise ValueError('Настройки пула изменились. Открой импорт заново.')
                    if self.stop_requested:raise ValueError('Импорт остановлен.')
                    if not expected_pool and not self.db.member_import_folder(target) and not expected_folder:
                        folder_id=await self.create_member_folder(target,actor=uid if uid!=target else None)
                    else:
                        folder_id=await self.member_folder(target,expected_pool)
                    if expected_folder and folder_id!=expected_folder:
                        raise ValueError('Настройки пула изменились. Открой импорт заново.')
                    if not self.can_import(uid,target):raise ValueError('Доступ к импорту закончился.')
                    self.db.bind_member_import_folder(target,folder_id)
                accounts=[{'cookies':entry['cookies'],'folderId':folder_id} for entry in accounts]
            elif self.db.owner_requires_pinned_proxies(uid):
                # The owner-only import route does not yet prove ownership of
                # a proxy before a new account is checked by the provider.
                raise ValueError('Импорт владельца в общем кабинете пока не подтверждает личный источник прокси. Чужой трафик не будет использован.')
            elif self.db.managed_account_isolation() and any(
                    self.db.owner_pool_conflict(uid,[],entry.get('folderId')) for entry in accounts):
                raise ValueError('В файле выбрана папка участника. Выбери свою папку для импорта.')
            def record_entry(number,outcome,detail):
                # Commit the item, owner access and journal together. The earlier
                # "writing" marker survives interruption until this COMMIT.
                with self.db._write_transaction():
                    if outcome in ('assigned','pending'):
                        aid=detail['id']
                        self.db.save_account_import_item(import_id,aid,outcome=='assigned')
                        self.db.conn.execute('INSERT OR REPLACE INTO imported_owner_access VALUES (?,?,?)',
                                             (aid,target,self.app.cfg.owner_id))
                        expected_pool.add(aid)
                    self.db.conn.execute('INSERT OR REPLACE INTO account_import_details VALUES (?,?,?,?)',
                                         (import_id,number,outcome,json.dumps(detail,ensure_ascii=False)))

            def record_writes(numbers):
                with self.db._write_transaction():
                    self.db.conn.executemany('INSERT OR IGNORE INTO account_import_details VALUES (?,?,?,?)',
                                            ((import_id,number,'writing','{}') for number in numbers))
                consume_preview()

            summary=await import_and_assign(self.app.api,self.db,target,accounts,on_progress=progress,on_entry=record_entry,
                                             on_write=record_writes,concurrency=MAX_IMPORT_CONCURRENCY,
                                             should_stop=lambda:self.stop_requested,self_service=self_service,allowed=allowed)
            state='finished'
            self.db.log(uid,'account_file_import',f'{target}:{summary.assigned}/{summary.total}')
        except ValueError as exc:
            summary.stopped=str(exc)
            state='finished'
        except ApiError as exc:
            summary.stopped=safe_api_error(exc.code)
            summary.diagnostic=request_diagnostic(exc)
            state='finished'
        except Exception as exc:
            summary.stopped='ошибка обработки'
            log.warning('Account import stopped: %s',type(exc).__name__)
        finally:
            self.db.save_account_import(import_id,state,{**asdict(summary),**metadata})
            self.app.invalidate_account_views(target)
            self.running_id=None
        preview=self.previews.get(uid)
        if (preview_token and preview and preview.token==preview_token and not summary.attempted
                and summary.stopped.startswith(('Дождись','Состав пула изменился.'))):
            return await self.show_busy_preview(uid,preview,summary.stopped)
        consume_preview()
        if summary.assigned:
            self.app.clear_member_account_search(target)
        card = self.app.live_cards.cards.get(uid)
        if card and card.kind=='import' and card.task_id==import_id:
            await self.app.live_cards.refresh(uid,card)
        if self.can_import(uid,target):
            saved=self.get_job(uid,import_id=import_id)
            final_summary=saved['summary'] if saved else asdict(summary)
            title,_=import_result(state,final_summary)
            _,remaining=import_progress(final_summary)
            text=(f'<b>{title}</b>\n\nЗаписей в файле · {final_summary["total"]}\n'
                  f'Добавлено новых · {final_summary["created"]}\nОбновлено · {final_summary["updated"]}')
            for field,label in [('duplicates','Дубли'),('conflicts','Вне пула'),('unverified','UID не определён'),
                                ('rejected','Отклонено'),('uncertain','Требуют сверки')]:
                if final_summary.get(field):
                    text+=f'\n{label} · {final_summary[field]}'
            if remaining:
                text+=f'\nНе обработано · {remaining}'
            if reason:=import_stop_reason(final_summary,self.app.owner(uid)):
                text+='\n\n'+h(reason)
            elif final_summary.get('unverified'):
                text+='\n\nНужен полный экспорт сессии с cookies multi_sids и sessionid.'
            outbox=getattr(self.app,'notification_outbox',None)
            workspace=getattr(self.app,'notification_workspace','')
            if outbox and workspace:
                markup=keyboard([('Открыть результат',f'ws:account-import:{workspace}:{import_id}','primary')])
                outbox.enqueue(f'account-import:{workspace}:{import_id}',uid,'alerts',title,text=text,markup=markup,workspace=workspace)
            else:
                # Standalone chats whose card was edited already received the result.
                if not (card and card.kind=='import' and card.task_id==import_id):
                    with suppress(TelegramError):
                        await self.app.tg.send(uid,text,keyboard([('Открыть результат','acctimp:status:'+import_id,'primary')]))
