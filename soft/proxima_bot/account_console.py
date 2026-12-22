"""Telegram account inventory, session diagnostics and safe reports."""
from __future__ import annotations

import asyncio
import csv
import io
import json
import re
import secrets
from collections.abc import AsyncIterator
from hashlib import blake2s, sha256
from urllib.parse import quote, urlsplit

from .account_checks import read_workspace_account_check
from .accounts import ACCOUNT_STATUS, account_counts, account_health_summary, check_status, has_proxy_binding, session_state
from .admin_panel import csv_safe
from .api import ACCOUNT_FOLDER_ID, ACCOUNT_PAGE_SIZE, ApiError
from .bot import safe_api_error
from .catalog import VALID_LONG_ID, VIDEO_ID, is_tiktok_url
from .db import MAX_USER_ID, UNKNOWN_TASK_POOL, now
from .export_parts import EXPORT_PART_BYTES, ExportParts
from .operations import VALID_ID
from .message_privacy import neutral_text
from .presentation import h, keyboard, number, pagination, rich_table, table_html
from .provider_alerts import diagnostic_value, request_diagnostic
from .proxy_traffic import ensure_proxy_workspace_idle
from .rich_ui import HOME_BACK, button_row, screen

LIST_SIZE = 10
COMMENT_SIZE = 6
DRAFT_MODE = 'account_console'
SESSION_FILTERS = {
    'all': 'Все', 'active': 'Активные', 'expired': 'Истёкшие',
    'error': 'С ошибками', 'unknown': 'Не проверены',
}
MEMBER_FILTERS = {**SESSION_FILTERS, 'web_only':'Только веб', 'missing':'Не найдены', 'problems':'Проблемные'}
SESSION_MARKS = {'all':'▤','problems':'!', **{key:label[0] for key,label in ACCOUNT_STATUS.items()}}


def session_filters(prefix, selected, counts, *, member=False):
    labels = MEMBER_FILTERS if member else SESSION_FILTERS
    buttons = []
    for key,label in labels.items():
        count = counts.get('total' if key=='all' else key)
        if member and key not in ('all',selected) and not count:
            continue
        badge = f' · {number(count)}' if type(count) is int else ''
        buttons.append((f'{SESSION_MARKS[key]} {label}{badge}',f'{prefix}:{key}:0',
                        'primary' if selected==key else None))
    if member and selected=='all' and counts['active']==counts['total']:
        return []
    return [buttons[i:i+2] for i in range(0,len(buttons),2)]


def account_list_body(filters,cards,nav):
    rich = ''.join(button_row(*row) for row in filters)
    body = ''
    plain = ''
    buttons = []
    for name,state,route in cards:
        label = f'{ACCOUNT_STATUS[state]} · {name}'
        if route:
            body += button_row((label,route,'link'))
            buttons.append([(label,route,None)])
        else:
            body += '<p>'+h(label)+'</p>'
            plain += '\n'+h(label)
    if body:
        rich += '<h3>Список аккаунтов</h3>'+body
    if nav:
        rich += button_row(*nav)
    return rich,plain,[*filters,*buttons,nav]


HEALTH_FIELDS = (
    ('attempts24h', 'Попыток за сутки'),
    ('errors24h', 'Ошибок за сутки'),
    ('moderation24h', 'На модерации за сутки'),
    ('pending24h', 'Ожидают за сутки'),
    ('consecutiveErrors', 'Ошибок подряд'),
)


def public_account_username(profile:object)->str:
    username = profile.get('username') if isinstance(profile,dict) else None
    if isinstance(username,str) and re.fullmatch(r'@?[A-Za-z0-9_.]{1,32}',username):
        return '@'+username.lstrip('@')
    return ''


def account_page_items(result:dict, limit:int)->list[dict]:
    items = result.get('accounts') if isinstance(result,dict) else None
    if (not isinstance(items,list) or len(items)>limit or any(
            not isinstance(item,dict) or not isinstance(item.get('accountId'),str)
            or not VALID_ID.fullmatch(item['accountId']) for item in items)):
        raise ApiError('invalid_response')
    return items


class AccountConsoleMixin:
    def account_timestamp(self,value:object)->str:
        if type(value) is int and 0 < value < 32_503_680_000_000:
            return self.format_date(value//1000)
        return '—'

    def account_error_message(self,uid:int,exc:ApiError)->str:
        message = safe_api_error(exc.code)
        if self.owner(uid):
            values=request_diagnostic(exc)
            for key,label in (('code','Код'),('status','HTTP'),('request_id','ID запроса'),
                              ('scope','Нужно право'),('message','Описание')):
                if key in values:
                    message+=f'\n{label} · <code>{h(values[key])}</code>'
        return message

    def account_card_token(self,uid:int,aid:str)->str:
        key = sha256(self.cfg.telegram_token.encode()).digest()
        return blake2s(f'{uid}:{aid}'.encode(),key=key,digest_size=12).hexdigest()

    def can_view_account(self,uid:int,aid:str)->bool:
        return bool(VALID_ID.fullmatch(aid) and (self.owner(uid) or (
            self.db.is_active(uid,self.cfg.owner_id) and aid in self.db.account_ids(uid))))

    async def accounts(self,uid:int,page:int|None=None,status_filter:str='',*,refresh=False)->None:
        status = status_filter or 'all'
        if self.owner(uid):
            return await self.account_inventory(uid,page or 0,status)
        if not self.db.is_active(uid,self.cfg.owner_id):
            return await self.access(uid)
        if status not in MEMBER_FILTERS:
            return
        import_row = [('↑ Загрузить аккаунты','acctimp:self','success')]
        ids = self.db.account_ids(uid)
        last=self.account_imports.get_job(uid,target_id=uid)
        history=[('▥ История импорта',f'acctimp:history:{uid}:0',None)] if last else []
        navigation=[('↶ Назад','hub:back',None),('⌂ Главная','hub:main',None)] if self.cfg.hub_mode else [HOME_BACK]
        if not ids:
            rich,plain = screen('Мои аккаунты',subtitle='В списке пока нет аккаунтов.',
                caption='Нажми «Загрузить аккаунты» и пришли файл TXT, JSON или архив. Перед импортом можно проверить список.')
            return await self.section_screen(uid,'accounts',rich,plain,keyboard(import_row,history,navigation))

        query = self.db.preferences(uid).get('member_account_search','')
        controls = [
            [('⌕ Найти по нику','ac:find',None),('× Сбросить поиск','ac:reset',None)] if query else
            [('⌕ Найти по нику','ac:find',None)],
        ]
        if refresh:
            self.invalidate_account_views(uid)
        try:
            accounts,stamp = await self.account_display_snapshot(uid,ids,refresh=refresh)
        except ApiError as exc:
            rich,plain = screen('Мои аккаунты',subtitle=self.account_error_message(uid,exc))
            return await self.section_screen(uid,'accounts',rich,plain,keyboard(
                [('↻ Повторить','ac:refresh' if page is None else f'ac:refresh:{status}:{page}','primary')],
                import_row,*controls,navigation))
        if not self.db.is_active(uid,self.cfg.owner_id):
            return await self.access(uid)
        if set(ids)!=set(self.db.account_ids(uid)):
            return await self.say(uid,'Пул изменился. Открой список заново.',
                                  keyboard([('↻ Мои аккаунты','accounts','primary')]))
        if page is None:
            counts=account_counts(ids,accounts)
            rows=[('Всего аккаунтов',len(ids)),('✓ Активные',counts['active']),('↗ Только веб',counts['web_only']),
                  ('× Сессия истекла',counts['expired']),('! Ошибка проверки',counts['error']),
                  ('○ Не проверены',counts['unknown'])]
            if counts['missing']:
                rows.append(('Не найдены',counts['missing']))
            rows.append(('Обновлено',self.format_date(stamp)))
            if last:
                result=last['summary']
                when=self.format_date(result['created_at']) if result.get('created_at') else 'Последний запуск'
                outcome=f'Добавлено {number(result["created"])}' if 'created' in result else f'Записей {number(result["total"])}'
                rows.append(('Последний импорт',f'{when} · {outcome}'))
            rich,plain=table_html('◇ Мои аккаунты',rows)
            problems=counts['expired']+counts['error']+counts['missing']
            return await self.section_screen(uid,'accounts',rich,plain,keyboard(
                import_row,[('▤ Список аккаунтов','ac:list',None),('⌕ Поиск','ac:find',None)],
                [('✓ Проверить все','check_pool',None),('◈ Прокси','proxies',None)],
                [('▥ История импорта',f'acctimp:history:{uid}:0',None),('⇩ Экспорт','ac:export',None)],
                [(f'Проблемные · {problems}','ac:problems','primary')] if problems else [],
                [('↻ Обновить','ac:refresh',None)],navigation))
        counts = dict.fromkeys(ACCOUNT_STATUS,0)
        matches = []
        for index,aid in enumerate(ids,1):
            account = accounts.get(aid)
            username = public_account_username((account or {}).get('profile'))
            if query and query not in username.lower():
                continue
            state = session_state(account)
            counts[state] += 1
            if status in ('all',state) or (status=='problems' and state in ('expired','error','missing')):
                matches.append((aid,username or f'Аккаунт {index}',state))
        counts['total'] = sum(counts.values())
        counts['problems'] = counts['expired']+counts['error']+counts['missing']
        total = len(matches)
        pages = max(1,(total+LIST_SIZE-1)//LIST_SIZE)
        page = min(max(0,page),pages-1)
        filters = session_filters('ac:mine',status,counts,member=True)
        heading = f'Активные сессии · {number(counts["active"])} из {number(counts["total"])}'
        if query:
            heading = f'Поиск по нику «{query}» · найдено {number(counts["total"])}'
        if status!='all':
            heading += f'\n{MEMBER_FILTERS[status]} · {number(total)}'
        if pages>1:
            heading += f' · Страница {page+1} из {pages}'
        hint = ''
        if not total:
            hint = 'Совпадений нет. Сбрось поиск или измени ник.' if query else 'В этой группе нет аккаунтов. Выбери «Все».'
        elif status=='expired':
            hint = 'Обнови данные входа и загрузи аккаунты повторно.'
        elif status=='web_only':
            hint = 'Веб-сессии учитываются отдельно. Для заказа нужна активная сессия.'
        elif status=='missing':
            hint = 'Кабинет не вернул эти аккаунты. Обнови список или обратись к владельцу.'
        elif status in ('error','unknown') or not counts['active']:
            hint = 'Нажми «Проверить все», чтобы обновить статусы сессий всего пула.'
        rich,plain = screen('Мои аккаунты',subtitle=heading,caption=hint)
        cards = []
        for aid,name,state in matches[page*LIST_SIZE:(page+1)*LIST_SIZE]:
            route = None
            if state!='missing' and VALID_ID.fullmatch(aid):
                route = f'ac:member:{self.account_card_token(uid,aid)}:{status}:{page}'
            cards.append((name,state,route))
        prefix = 'accounts_page:' if status=='all' else f'ac:mine:{status}:'
        nav = pagination(prefix,page,page+1<pages)
        body,text,rows = account_list_body(filters,cards,nav)
        controls.append([('✓ Проверить все','check_pool',None),('↻ Обновить',f'ac:refresh:{status}:{page}',None)])
        controls.append([('↶ Мои аккаунты','accounts',None)])
        await self.section_screen(uid,'accounts',rich+body,plain+text,keyboard(*controls),
                                  fallback_keyboard=keyboard(*rows,*controls))

    async def account_inventory(self,uid:int,page:int,status:str)->None:
        if not self.owner(uid) or status not in SESSION_FILTERS:
            return
        page = max(0,page)
        query = self.db.preferences(uid).get('account_search','')
        offset = page*LIST_SIZE
        options = {'status':status} if status!='all' else {}
        filters = session_filters('ac:list',status,{})
        controls = [
            [('⌕ Найти','ac:search','primary'),('⇩ Все в CSV','ac:export',None)],
            [('Сводка сессий','ac:health','primary'),('Проверить все','owner_show:accounts_check',None)],
            [('▤ Папки кабинета','ac:folders:0',None)],
            [('↑ Импорт себе','upload:cookies','success')] + (
                [('▥ История импорта',f'acctimp:history:{uid}:0',None)] if self.db.account_import(uid,target_id=uid) else []),
            [('◈ Прокси','proxies',None),('↶ Панель','admin',None)],
        ]
        if query:
            controls.insert(1,[('× Сбросить поиск','ac:clear_search',None)])
        try:
            if query:
                result = await self.api.call('GET','/v1/accounts',
                                             params={'offset':offset,'limit':LIST_SIZE,'q':query,**options})
            else:
                result = await self.api.account_page(offset,LIST_SIZE,**options)
            items = account_page_items(result,LIST_SIZE)
        except ApiError as exc:
            return await self.say(uid,self.account_error_message(uid,exc),self.owner_keyboard(
                [('↻ Повторить',f'ac:list:{status}:{page}','primary')],*filters,*controls,[HOME_BACK]))
        total = result.get('total',len(items))
        total = total if type(total) is int and total>=0 else len(items)
        prefix = 'accounts_page:' if status=='all' and not query else f'ac:list:{status}:'
        nav = pagination(prefix,page,offset+LIST_SIZE<total)
        if not items and page:
            nav = [('← К первой странице',f'ac:list:{status}:0',None),*nav]
        values = [('В списке',f'{SESSION_FILTERS[status]} · {number(total)}')]
        if total>LIST_SIZE:
            values.append(('Страница',f'{page+1} из {(total+LIST_SIZE-1)//LIST_SIZE}'))
        if query:
            values.append(('Поиск',query))
        counts = result.get('counts')
        expired_total = counts.get('expired') if isinstance(counts,dict) and type(counts.get('expired')) is int else 0
        if not query and (status=='all' and expired_total>0 or status=='expired' and total>0):
            badge = f' · {number(expired_total)}' if expired_total > 0 else ''
            controls.insert(-1, [('× Удалить истёкшие во всём кабинете' + badge, 'ac:expired:all:ask', 'danger')])
        if isinstance(counts,dict):
            fields = [('total','Всего в кабинете'),('active','Рабочие по сводке')]
            if query:
                fields.extend([('expired','Истекли'),('error','Ошибки проверки'),('unknown','Не проверены')])
            fields.extend([('webOnly','Только веб'),('paused','На паузе')])
            values.extend((label,number(counts[key])) for key,label in fields if type(counts.get(key)) is int)
            if type(counts.get('publishErrors24h')) is int and counts['publishErrors24h'] > 0:
                values.append(('Ошибки публикаций · 24ч',number(counts['publishErrors24h'])))
            if counts.get('lastCheckedAt'):
                values.append(('Проверка кабинета',self.account_timestamp(counts['lastCheckedAt'])))
        if isinstance(counts,dict) and not query:
            filters = session_filters('ac:list',status,counts)
        note = ''
        if not items:
            note = ('Ничего не найдено. Сбрось поиск или уточни запрос.' if query else
                    'В этой группе нет аккаунтов. Выбери «Все».' if status!='all' else
                    'Добавь аккаунты через «Импорт себе».' if not page else 'Список изменился. Вернись на первую страницу.')
        elif isinstance(counts,dict) and type(counts.get('webOnly')) is int and counts['webOnly']>0:
            note = 'В сводке рабочие могут включать веб-сессии. Для разбивки по статусам открой «Сводка сессий».'
        rich,plain=table_html('Аккаунты кабинета',values,note)
        cards=[]
        for item in items:
            aid=item['accountId']
            username=public_account_username(item.get('profile')) or aid[:26]
            action='account:'+aid if status=='all' and not page else f'ac:card:{aid}:{status}:{page}'
            if len(action.encode())>64:action=self.pack_owner_route(action)
            cards.append((username,session_state(item),action))
        body,text,rows = account_list_body(filters,cards,nav)
        controls.append([('↻ Обновить',f'ac:list:{status}:{page}',None),HOME_BACK])
        await self.section_screen(uid,'accounts',rich+body,plain+text,self.owner_keyboard(*controls),
                                  fallback_keyboard=self.owner_keyboard(*rows,*controls))

    async def workspace_session_summary(self,uid:int)->None:
        if not self.owner(uid):return
        controls=self.owner_keyboard(
            [('Проверить сессии','owner_show:accounts_check','primary'),('Обновить','ac:health',None)],
            [('↶ Аккаунты','accounts',None),('Проверка запуска','adm:readiness',None)])
        try:
            async with asyncio.timeout(15):
                accounts={aid:account async for aid,account in self.workspace_accounts()}
        except (ApiError,TimeoutError):
            return await self.say(uid,'Не удалось получить полный список. Обнови сводку чуть позже.',controls)
        counts=account_health_summary(accounts)
        entries=[('Всего',counts['total']),('Активные сессии',counts['active']),('Только веб',counts['web_only']),
                 ('Истекли',counts['expired']),('Ошибка проверки',counts['error']),('Статус неизвестен',counts['unknown'])]
        rich,plain=table_html('Сводка сессий',entries,'Каждый аккаунт учтён один раз. Здесь показаны сохранённые статусы без новой проверки.')
        flags=[(label,counts[key]) for key,label in (('restricted','Есть ограничения'),('cooldown','На паузе'),
               ('with_errors','Есть ошибки')) if counts[key]]
        if flags:
            extra,body=table_html('Публикации',flags,'Среди активных и веб-сессий. У одного аккаунта может быть несколько признаков.')
            rich+=extra
            plain+='\n\n'+body
        await self.tg.rich(uid,rich,plain,controls)

    async def read_account_folders(self)->tuple[dict,dict[str,dict]]:
        data=await self.api.call('GET','/v1/account-folders',retries=0)
        if not isinstance(data,dict):
            raise ApiError('invalid_response')
        items,unassigned=data.get('items'),data.get('unassigned')
        if (not isinstance(items,list) or type(unassigned) is not int or unassigned<0
                or type(data.get('available')) is not bool):
            raise ApiError('invalid_response')
        folders={}
        for row in items:
            if (not isinstance(row,dict) or not isinstance(row.get('id'),str)
                    or not ACCOUNT_FOLDER_ID.fullmatch(row['id']) or row['id'] in folders
                    or not isinstance(row.get('name'),str)
                    or any(type(row.get(key)) is not int or row[key]<0 for key in ('count','active'))):
                raise ApiError('invalid_response')
            folders[row['id']]=row
        return data,folders

    async def account_folders(self,uid:int,page:int)->None:
        if not self.owner(uid):return
        back=[('↶ Аккаунты','accounts',None)]
        try:
            data,by_id=await self.read_account_folders()
        except ApiError as exc:
            return await self.say(uid,self.account_error_message(uid,exc),self.owner_keyboard(back))
        current=self.db.preferences(uid).get('order_account_folder')
        mode='all' if current in (None,'','all') else current
        names={fid:row['name'][:80] for fid,row in by_id.items()}
        folders=[(names[fid],fid,f'{number(row["active"])} / {number(row["count"])}') for fid,row in by_id.items()]
        scope_labels={'all':'Все аккаунты кабинета','none':'Аккаунты без папки','assigned':'Мой назначенный пул'}
        caption='Открой папку, чтобы посмотреть аккаунты или изменить её настройки.'
        if self.db.owner_pool_conflict(uid,[],'' if mode=='all' else mode):
            scope_labels[mode]='Нужно выбрать свою папку'
            caption='Выбери свою папку для заказов. Папки участников доступны для просмотра и управления.'
        if not data['available']:
            caption='Сервер сейчас не может показать папки кабинета.'
        rows=[('Папок',number(len(folders))),('Аккаунтов без папки',number(data['unassigned'])),
              ('Для моих заказов',scope_labels.get(mode,names.get(mode,mode)))]
        rich,plain=table_html('▤ Папки кабинета',rows,caption)
        page=min(page,max(0,(len(folders)-1)//LIST_SIZE))
        visible=folders[page*LIST_SIZE:(page+1)*LIST_SIZE]
        if visible:
            rich+=rich_table(('Папка','ID','Активны / всего'),visible)
            plain+='\n\n'+'\n'.join(f'{h(name)} · <code>{folder}</code> · {h(count)}' for name,folder,count in visible)
        nav=pagination('ac:folders:',page,(page+1)*LIST_SIZE<len(folders))
        controls=[[('＋ Создать папку','ac:folder_new','primary')]] if data['available'] else []
        if data['available']:
            controls.extend([[(f'Открыть · {name[:40]}','ac:folder:'+fid,None)] for name,fid,_ in visible])
        if data['unassigned']>0 and data['available']:
            controls.append([('Открыть · Без папки','ac:folder_accounts:none:0',None)])
        if mode!='all' and not self.db.owner_pool_conflict(uid,[],''):
            controls.append([('Все аккаунты кабинета','ac:order_folder:all',None)])
        if mode!='none' and data['unassigned']>0 and data['available']:
            controls.append([('Аккаунты без папки','ac:order_folder:none',None)])
        controls.extend([[(f'Для моих заказов · {name[:34]}','ac:order_folder:'+folder,None)]
                         for name,folder,_ in visible if folder!=mode and data['available']
                         and not self.db.owner_pool_conflict(uid,[],folder)])
        if mode!='assigned' and self.db.eligible_task_accounts(uid,self.db.account_ids(uid),uid):
            controls.append([('Мой назначенный пул','ac:order_folder:assigned',None)])
        await self.tg.rich(uid,rich,plain,self.owner_keyboard(*controls,nav,back))

    async def account_folder_record(self,fid:str)->dict:
        data,folders=await self.read_account_folders()
        if not data['available']:raise ValueError('Папки временно недоступны.')
        if fid not in folders:raise ValueError('Папка больше не найдена.')
        return folders[fid]

    def check_folder_change(self,folder:dict,*,keep_assignment:bool=False)->None:
        if self.db.member_folder_name_pending(folder['name']):
            raise ValueError('Пул готовится к первому импорту. Дождись завершения.')
        if not keep_assignment and self.db.member_import_folder_assignee(folder['id']) is not None:
            raise ValueError('Папка используется для самостоятельного импорта участника.')

    async def account_folder_screen(self,uid:int,fid:str,notice:str='')->None:
        back=[('↶ Папки кабинета','ac:folders:0',None)]
        try:
            folder=await self.account_folder_record(fid)
        except (ApiError,ValueError) as exc:
            error=self.account_error_message(uid,exc) if isinstance(exc,ApiError) else h(exc)
            return await self.say(uid,error,self.owner_keyboard(back))
        member=self.db.member_import_folder_assignee(fid)
        rows=[('Активные / всего',f'{number(folder["active"])} / {number(folder["count"])}')]
        if member is not None:rows.append(('Импорт участника',str(member)))
        rich,plain=table_html(folder['name'][:100],rows,notice)
        options=[]
        if not self.db.member_folder_name_pending(folder['name']):
            options.append(('Переименовать','ac:folder_rename:'+fid,None))
            if folder['count'] > folder['active']:
                options.append(('× Убрать истёкшие',f'ac:expired:{fid}:ask',None))
            if member is None:options.append(('Удалить','ac:folder_delete:'+fid,'danger'))
        await self.tg.rich(uid,rich,plain,self.owner_keyboard(
            [('Аккаунты папки',f'ac:folder_accounts:{fid}:0','primary')],options,back))

    async def account_folder_accounts(self,uid:int,fid:str,page:int)->None:
        back=('↶ Папка','ac:folder:'+fid,None) if fid!='none' else ('↶ Папки кабинета','ac:folders:0',None)
        offset=page*LIST_SIZE
        try:
            title='Аккаунты без папки' if fid=='none' else (await self.account_folder_record(fid))['name'][:100]
            result=await self.api.account_page(offset,LIST_SIZE,folder=fid)
            items=account_page_items(result,LIST_SIZE)
            total=result.get('total')
            if type(total) is not int or total<0:raise ApiError('invalid_response')
        except (ApiError,ValueError) as exc:
            error=self.account_error_message(uid,exc) if isinstance(exc,ApiError) else h(exc)
            return await self.say(uid,error,self.owner_keyboard([back]))
        subtitle=f'Аккаунтов · {number(total)}'
        if total>LIST_SIZE:
            subtitle+=f' · Страница {page+1} из {(total+LIST_SIZE-1)//LIST_SIZE}'
        rich,plain=screen(title,subtitle=subtitle,caption='' if items else 'В папке пока нет аккаунтов.')
        rows=[[(ACCOUNT_STATUS[session_state(row)]+' · '+(public_account_username(row.get('profile')) or row['accountId'][:26]),
                f'ac:card:{row["accountId"]}:folder_{fid}:{page}',None)] for row in items]
        if fid=='none' and total>0:
            rows.append([('× Убрать истёкшие','ac:expired:none:ask',None)])
        nav=pagination(f'ac:folder_accounts:{fid}:',page,offset+LIST_SIZE<total)
        await self.tg.rich(uid,rich,plain,self.owner_keyboard(*rows,nav,[back]))

    async def account_folder_prompt(self,uid:int,step:str,fid:str='')->None:
        target=f'ac:folder:{fid}' if fid else 'ac:folders:0'
        back=self.owner_keyboard([('↶ Папки','ac:folder_cancel',None)])
        data={'folder':fid,'back':target}
        if fid:
            try:
                folder=await self.account_folder_record(fid)
                self.check_folder_change(folder,keep_assignment=step=='folder_rename')
            except (ApiError,ValueError) as exc:
                error=self.account_error_message(uid,exc) if isinstance(exc,ApiError) else h(exc)
                return await self.say(uid,error,self.owner_keyboard([('↶ К папке',target,None)]))
            data.update(name=folder['name'],count=folder['count'])
        if step=='folder_delete':
            nonce=secrets.token_hex(6)
            self.db.save_draft(uid,DRAFT_MODE,step,{**data,'nonce':nonce})
            await self.say(uid,f'<b>Удалить папку «{h(data["name"][:100])}»?</b>\n\n'
                           f'Аккаунтов в папке · {number(data["count"])}. После удаления папки они останутся в кабинете.',
                           self.owner_keyboard([('Подтвердить удаление','ac:folder_apply:'+nonce,'danger')],
                                               [('↶ Отмена','ac:folder_cancel',None)]))
        else:
            self.db.save_draft(uid,DRAFT_MODE,step,data)
            prompt='Введи новое название папки.' if fid else 'Введи название новой папки.'
            await self.say(uid,prompt,back)

    async def account_folder_write(self,uid:int,draft:dict,*,name:str='')->None:
        data,step=draft['data'],draft['step']
        fid=data['folder']
        back=self.owner_keyboard([('↶ Папки','ac:folder_cancel',None)])
        if now()-draft['updated_at']>600:
            self.db.clear_draft(uid)
            return await self.say(uid,'Экран устарел. Открой папки заново.',
                                  self.owner_keyboard([('↶ Папки','ac:folders:0',None)]))
        if self.account_imports.running_id or self.db.account_check_pending():
            return await self.say(uid,'Дождись завершения импорта или проверки аккаунтов.',back)
        try:
            with self.db.account_action(None,allow_in_flight=step!='folder_delete'):
                path='/v1/account-folders'
                if fid:
                    folder=await self.account_folder_record(fid)
                    self.check_folder_change(folder,keep_assignment=step=='folder_rename')
                    if folder['name']!=data['name'] or (step=='folder_delete' and folder['count']!=data['count']):
                        raise ValueError('Папка изменилась. Открой её заново.')
                    path+='/'+fid
                if step=='folder_delete':
                    accounts=await self.api.accounts_in_folder(fid)
                    if len(accounts)!=folder['count']:
                        raise ValueError('Состав папки изменился. Открой её заново.')
                    if any(self.db.account_assignee(aid) not in (None,uid) for aid in accounts):
                        raise ValueError('В папке есть аккаунты участников. Сначала проверь их назначения.')
                    self.db.clear_draft(uid)
                    result=await self.api.call('DELETE',path,retries=0)
                    released=result.get('released')
                    if type(released) is not int or released<0:raise ApiError('invalid_response')
                else:
                    if self.db.member_folder_name_pending(name):
                        raise ValueError('Это название занято. Выбери другое.')
                    self.db.clear_draft(uid)
                    result=await self.api.call('PUT' if fid else 'POST',path,payload={'name':name},retries=0)
                    result_id=result.get('id')
                    if (not isinstance(result_id,str) or not ACCOUNT_FOLDER_ID.fullmatch(result_id)
                            or result.get('name')!=name or (fid and fid!=result_id)):
                        raise ApiError('invalid_response')
        except (ApiError,ValueError) as exc:
            error=self.account_error_message(uid,exc) if isinstance(exc,ApiError) else h(exc)
            buttons=back if self.db.draft(uid)==draft else self.owner_keyboard([('↶ Папки','ac:folders:0',None)])
            return await self.say(uid,error,buttons)
        if step=='folder_delete':
            prefs=self.db.preferences(uid)
            if prefs.get('order_account_folder')==fid:
                prefs.pop('order_account_folder')
                self.db.set_preferences(uid,prefs)
            self.db.log(uid,'account_folder_delete',fid)
            return await self.say(uid,f'Папка удалена. Без папки теперь {number(released)} аккаунтов.',
                                  self.owner_keyboard([('↶ Папки кабинета','ac:folders:0',None)]))
        self.db.log(uid,'account_folder_rename' if fid else 'account_folder_create',result_id)
        status='Название обновлено' if fid else 'Папка создана'
        await self.say(uid,f'{status} · <b>{h(name)}</b>',self.owner_keyboard(
            [('Открыть папку','ac:folder:'+result_id,'primary')],[('↶ Папки кабинета','ac:folders:0',None)]))

    async def account_move_folders(self,uid:int,aid:str,page:int)->None:
        back=self.owner_keyboard([('↶ Аккаунт','account:'+aid,None)])
        if self.db.account_assignee(aid) not in (None,uid):
            return await self.say(uid,'Аккаунт назначен участнику. Проверь его пул перед переносом.',back)
        try:
            account=await self.read_account_for_move(aid)
            source=account.get('folderId') or ''
            data,folders=await self.read_account_folders()
            if not data['available']:raise ValueError('Папки временно недоступны.')
            if source:
                if source not in folders:raise ValueError('Исходная папка больше не найдена.')
                self.check_folder_change(folders[source])
        except (ApiError,ValueError) as exc:
            error=self.account_error_message(uid,exc) if isinstance(exc,ApiError) else h(exc)
            return await self.say(uid,error,back)
        destinations=[row for fid,row in folders.items() if fid!=source
                      and not self.db.member_folder_name_pending(row['name'])
                      and self.db.member_import_folder_assignee(fid) is None]
        page=min(page,max(0,(len(destinations)-1)//LIST_SIZE))
        visible=destinations[page*LIST_SIZE:(page+1)*LIST_SIZE]
        rows=[[(row['name'][:45],f'ac:move_to:{aid}:{row["id"]}',None)] for row in visible]
        nav=pagination(f'ac:move:{aid}:',page,(page+1)*LIST_SIZE<len(destinations))
        intro='Выбери, куда перенести аккаунт.' if destinations else 'Нет доступной папки для переноса.'
        await self.say(uid,intro,self.owner_keyboard(*rows,nav,
            [('↶ Аккаунт','account:'+aid,None),('Папки кабинета','ac:folders:0',None)]))

    async def read_account_for_move(self,aid:str)->dict:
        account=await self.api.call('GET','/v1/accounts/'+quote(aid,safe=''),retries=0)
        if (not isinstance(account,dict) or account.get('accountId')!=aid
                or (account.get('folderId') not in ('',None)
                    and not (isinstance(account['folderId'],str) and ACCOUNT_FOLDER_ID.fullmatch(account['folderId'])))):
            raise ApiError('invalid_response')
        return account

    async def account_move_confirm(self,uid:int,aid:str,fid:str)->None:
        back=('↶ К выбору',f'ac:move:{aid}:0',None)
        try:
            if self.db.account_assignee(aid) not in (None,uid):
                raise ValueError('Аккаунт назначен участнику. Проверь его пул перед переносом.')
            account=await self.read_account_for_move(aid)
            source=account.get('folderId') or ''
            if source==fid:raise ValueError('Аккаунт уже в этой папке.')
            folder=await self.account_folder_record(fid)
            self.check_folder_change(folder)
            if source:self.check_folder_change(await self.account_folder_record(source))
        except (ApiError,ValueError) as exc:
            error=self.account_error_message(uid,exc) if isinstance(exc,ApiError) else h(exc)
            return await self.say(uid,error,self.owner_keyboard([back]))
        nonce=secrets.token_hex(6)
        label=public_account_username(account.get('profile')) or aid
        self.db.save_draft(uid,DRAFT_MODE,'folder_move',{
            'account':aid,'folder':fid,'source':source,'name':folder['name'],'nonce':nonce,'back':back[1]})
        await self.say(uid,f'<b>Перенести {h(label)}?</b>\n\nПапка назначения · {h(folder["name"][:100])}',
                       self.owner_keyboard([('Перенести','ac:folder_apply:'+nonce,'primary')],
                                           [('↶ Отмена','ac:folder_cancel',None)]))

    async def account_move_apply(self,uid:int,draft:dict)->None:
        data=draft['data']
        aid,fid,source=data['account'],data['folder'],data['source']
        back=self.owner_keyboard([('↶ Аккаунт','account:'+aid,None)])
        self.db.clear_draft(uid)
        if now()-draft['updated_at']>600:
            return await self.say(uid,'Подтверждение истекло. Открой аккаунт заново.',back)
        try:
            if self.account_imports.running_id:
                raise ValueError('Дождись завершения импорта аккаунтов.')
            assignee=self.db.account_assignee(aid)
            if assignee not in (None,uid):
                raise ValueError('Аккаунт назначен участнику. Проверь его пул перед переносом.')
            with self.db.account_action(aid,user_id=assignee,require_unassigned=assignee is None):
                account=await self.read_account_for_move(aid)
                folder=await self.account_folder_record(fid)
                if (account.get('folderId') or '')!=source or folder['name']!=data['name']:
                    raise ValueError('Папка или аккаунт изменились. Открой аккаунт заново.')
                self.check_folder_change(folder)
                if source:self.check_folder_change(await self.account_folder_record(source))
                payload={'account_ids':[aid]}
                if source:payload['from']=source
                result=await self.api.call('POST',f'/v1/account-folders/{fid}/accounts',payload=payload,retries=0)
                if type(result.get('moved')) is not int or result['moved']!=1:
                    raise ApiError('invalid_response')
        except (ApiError,ValueError) as exc:
            error=self.account_error_message(uid,exc) if isinstance(exc,ApiError) else h(exc)
            return await self.say(uid,error,back)
        self.db.log(uid,'account_folder_move',f'{aid}:{fid}')
        await self.say(uid,f'Аккаунт перенесён в «{h(folder["name"][:100])}».',self.owner_keyboard(
            [('Открыть папку','ac:folder:'+fid,'primary')],[('↶ Аккаунт','account:'+aid,None)]))

    async def account_info(self,uid:int,aid:str,view:dict|None=None,*,context='all',page=0)->None:
        back = 'accounts'
        if context.startswith('folder_'):
            back = f'ac:folder_accounts:{context[7:]}:{page}'
        elif not self.owner(uid) or context!='all' or page:
            back = f'ac:{"list" if self.owner(uid) else "mine"}:{context}:{page}'
        back_button = ('↶ К списку',back,None)
        if not self.can_view_account(uid,aid):
            return await self.say(uid,'Аккаунт недоступен.',keyboard([back_button]))
        try:
            account = view if view is not None else await self.api.call('GET','/v1/accounts/'+quote(aid,safe=''))
            if not isinstance(account,dict) or account.get('accountId')!=aid:
                raise ApiError('invalid_response')
        except ApiError as exc:
            message = 'Аккаунт больше не найден в кабинете.' if exc.status==404 else self.account_error_message(uid,exc)
            return await self.say(uid,message,keyboard([back_button]))
        if not self.can_view_account(uid,aid):
            return await self.say(uid,'Аккаунт недоступен.',keyboard([back_button]))
        profile = account.get('profile')
        username = public_account_username(profile)
        values = [
            ('Сессия',ACCOUNT_STATUS[session_state(account)]),
            ('Проверена',self.account_timestamp(account.get('checkedAt'))),
            ('Прокси','Привязан' if has_proxy_binding(account) else (
                ('Общий пул' if self.owner(uid) else 'Подключён')
                if account.get('proxySource')=='tokora' else 'Не подключён')),
        ]
        health = account.get('publicationHealth')
        if isinstance(health,dict):
            values.extend((label,number(health[key])) for key,label in HEALTH_FIELDS if type(health.get(key)) is int)
            cooldown = health.get('cooldownUntil')
            if type(cooldown) is int and cooldown>now()*1000:
                values.append(('Пауза публикаций до',self.account_timestamp(cooldown)))
            if health.get('blockReason'):
                values.append(('Публикации','Есть ограничение'))
        state = session_state(account)
        rows = [[('✓ Проверить весь пул','check_pool',None),('◈ Мои прокси','proxies',None)],[back_button]]
        suffix = f':{context}:{page}' if context!='all' or page else ''
        if self.owner(uid):
            owner = self.db.conn.execute('SELECT user_id FROM accounts WHERE account_id=?',(aid,)).fetchone()
            values.extend([('ID аккаунта',aid),('Назначен',owner[0] if owner else 'Свободен')])
            if detail:=diagnostic_value(account.get('lastError'),500):
                values.append(('Последняя ошибка API',detail))
            if isinstance(health,dict) and (reason:=diagnostic_value(health.get('blockReason'),300)):
                values.append(('Причина ограничения',reason))
            age=account.get('age')
            if isinstance(age,dict):
                for key,label in (('country','Страна'),('region','Регион'),('bucket','Возраст аккаунта'),
                                  ('sessionBucket','Возраст сессии')):
                    value=age.get(key)
                    if isinstance(value,str) and value.strip():
                        values.append((label,value.strip()[:80]))
            if isinstance(profile,dict):
                nickname = profile.get('nickname')
                if isinstance(nickname,str) and nickname.strip():
                    values.append(('Имя профиля',nickname.strip()[:80]))
                values.extend((label,number(profile[key])) for key,label in (
                    ('followers','Подписчики'),('videos','Видео')) if type(profile.get(key)) is int)
            rows = [
                [('✓ Проверить сессию','ac:check:'+aid+suffix,'primary'),('↻ Обновить профиль','ac:profile:'+aid+suffix,None)],
                [('◈ Привязка прокси','px:bind:'+aid,None),('⌕ Комментарии к видео','ac:video:'+aid,None)],
            ]
            if not owner or owner[0]==uid:
                rows.append([('Перенести в папку',f'ac:move:{aid}:0',None)])
            if ACCOUNT_FOLDER_ID.fullmatch(str(account.get('folderId') or '')):
                rows.append([('Текущая папка','ac:folder:'+account['folderId'],None)])
            rows.append([('× Удалить из кабинета','acc_delete_confirm:'+aid,'danger')])
            if owner:
                rows.append([('▥ К пулу пользователя',f'adm:uaccounts:{owner[0]}',None)])
            rows.append([back_button])
        elif state=='expired':
            rows.insert(0,[('↑ Загрузить аккаунты','acctimp:self','primary')])
        title = f'◇ {username}' if username else '◇ Аккаунт'
        hint = 'Сессия и публикации проверяются отдельно.'
        if state=='expired':
            hint = 'Сессия истекла. Обнови данные входа и повтори импорт.'
        elif state in ('unknown','error'):
            hint = 'Запусти проверку сессии.' if self.owner(uid) else 'Проверка всего пула обновит статус этого аккаунта.'
        elif state=='web_only':
            hint = 'Сейчас доступна только веб-сессия. Для заказа нужна активная сессия.'
        rich,plain = table_html(title,values,hint)
        markup = self.owner_keyboard(*rows) if self.owner(uid) else keyboard(*rows)
        await self.tg.rich(uid,rich,plain,markup)

    async def account_console_change(self,uid:int,aid:str,action:str,*,context='all',page=0)->None:
        routes = {'check':'/check','profile':'/profile/refresh'}
        if not self.owner(uid) or not VALID_ID.fullmatch(aid) or action not in routes:
            return
        try:
            with self.db.account_action(aid):
                if self.db.owner_requires_pinned_proxies(uid):
                    from .proxy_traffic import verify_owned_pinned_accounts
                    await verify_owned_pinned_accounts(self.api,self.db,uid,[aid])
                view = await self.api.call('POST','/v1/accounts/'+quote(aid,safe='')+routes[action],retries=0)
        except ValueError as exc:
            return await self.say(uid,h(exc),self.owner_keyboard([('↶ Аккаунт','account:'+aid,None)]))
        except ApiError as exc:
            return await self.say(uid,self.account_error_message(uid,exc),
                                  self.owner_keyboard([('↶ Аккаунт','account:'+aid,None)]))
        self.db.log(uid,'account_'+action,aid)
        self.invalidate_account_views(self.db.account_assignee(aid) or uid)
        await self.account_info(uid,aid,view,context=context,page=page)

    async def workspace_accounts(self, *, status:str='')->AsyncIterator[tuple[str,dict]]:
        offset = 0
        snapshot_total = None
        seen: set[str] = set()
        filters = {'status':status} if status else {}
        while True:
            try:
                result = await self.api.account_page(offset,ACCOUNT_PAGE_SIZE,**filters)
            except ApiError as exc:
                if exc.status!=429 or not 0<exc.retry_after<=60:
                    raise
                await asyncio.sleep(exc.retry_after)
                result = await self.api.account_page(offset,ACCOUNT_PAGE_SIZE,**filters)
            items = account_page_items(result,ACCOUNT_PAGE_SIZE)
            total = result.get('total')
            if type(total) is not int or total<0 or total<offset+len(items):
                raise ApiError('invalid_response')
            if snapshot_total is None:
                snapshot_total = total
            elif total!=snapshot_total:
                raise ApiError('invalid_response')
            if not items and offset<snapshot_total:
                raise ApiError('invalid_response')
            for item in items[:snapshot_total-offset]:
                aid = item['accountId']
                if aid in seen:
                    raise ApiError('invalid_response')
                seen.add(aid)
                yield aid,item
            offset += len(items)
            if offset>=snapshot_total:
                return

    async def account_export_pool(self,ids:list[str])->AsyncIterator[tuple[str,dict|None]]:
        accounts = await self.assigned_accounts(ids)
        for aid in ids:
            yield aid,accounts.get(aid)

    async def account_console_export(self,uid:int,target:int|None=None)->None:
        owner = self.owner(uid)
        if not owner and (target is not None or not self.db.is_active(uid,self.cfg.owner_id)):
            return await self.access(uid)
        if target is not None and (not 0<target<=MAX_USER_ID or (target!=uid and not self.db.user(target))):
            return await self.say(uid,'Пользователь не найден.')
        workspace = owner and target is None
        ids = [] if workspace else self.db.account_ids(target if target is not None else uid)
        back = f'adm:uaccounts:{target}' if target is not None else 'accounts'
        nav = keyboard([('↶ К аккаунтам',back,None)])
        if not workspace and not ids:
            return await self.say(uid,'В пуле пока нет аккаунтов для выгрузки.',nav)
        await self.say(uid,'Готовлю CSV с данными аккаунтов. Большая выгрузка может занять несколько минут.',nav)
        assignments = {}
        if owner:
            assignments = {r['account_id']:r['user_id'] for r in self.db.conn.execute(
                'SELECT account_id,user_id FROM accounts')}
        rows = self.workspace_accounts() if workspace else self.account_export_pool(ids)
        stream = io.StringIO(newline='')
        writer = csv.writer(stream)

        def encode_row(values:list)->bytes:
            stream.seek(0)
            stream.truncate()
            writer.writerow([csv_safe(value) for value in values])
            return stream.getvalue().encode('utf-8')

        pool_ids = set(ids)

        def can_send_pool()->bool:
            return self.db.is_active(uid,self.cfg.owner_id) and pool_ids.issubset(self.db.account_ids(uid))

        identity = ['account_id','assigned_telegram_id'] if owner else ['account_number']
        header = b'\xef\xbb\xbf'+encode_row([*identity,'username','session_status','checked_at','proxy_bound',
                                              *[field for field,_ in HEALTH_FIELDS],'cooldown_until'])
        filename = 'proxima_accounts.csv' if workspace else 'proxima_account_pool.csv'
        caption = 'Proxima Soft · '+('Аккаунты кабинета' if workspace else 'Пул аккаунтов')
        index = 0
        with ExportParts(filename,header=header,max_bytes=EXPORT_PART_BYTES) as export:
            try:
                async for aid,account in rows:
                    index += 1
                    info = account or {}
                    health = info.get('publicationHealth')
                    health = health if isinstance(health,dict) else {}
                    username=public_account_username(info.get('profile'))
                    export.append(encode_row([
                        *([aid,assignments.get(aid,'')] if owner else [index]),
                        username if owner else neutral_text(username),session_state(account),
                        self.account_timestamp(info.get('checkedAt')),
                        ('yes' if has_proxy_binding(info) else 'no') if account is not None else '',
                        *[health[field] if type(health.get(field)) is int else '' for field,_ in HEALTH_FIELDS],
                        self.account_timestamp(health.get('cooldownUntil')),
                    ]))
            except ApiError as exc:
                return await self.say(uid,self.account_error_message(uid,exc),nav)
            except ValueError as exc:
                return await self.say(uid,h(exc),nav)
            if not index:
                return await self.say(uid,'В кабинете пока нет аккаунтов для выгрузки.',nav)
            if not await export.send(self.tg,uid,caption,allowed=None if owner else can_send_pool):
                return await self.say(uid,'Доступ к пулу изменился. Обнови список аккаунтов.',nav)
        if owner:
            self.db.log(uid,'account_export',str(target) if target is not None else 'workspace')

    async def account_video_comments(self,uid:int,aid:str,video:str,cursor:int,cid:str='')->None:
        if (not self.owner(uid) or not VALID_ID.fullmatch(aid) or not VALID_LONG_ID.fullmatch(video)
                or (cid and not VALID_LONG_ID.fullmatch(cid))):
            return
        base = f'/v1/accounts/{quote(aid,safe="")}/videos/{video}/comments'
        path = f'{base}/{cid}/replies' if cid else base
        prefix = f'ac:replies:{aid}:{video}:{cid}:' if cid else f'ac:comments:{aid}:{video}:'
        params = {'limit':COMMENT_SIZE}
        if cursor:
            params['cursor'] = cursor
        try:
            with self.db.account_action(aid):
                result = await self.api.call('GET',path,params=params)
            comments = result.get('items')
            if not isinstance(comments,list) or len(comments)>COMMENT_SIZE:
                raise ApiError('invalid_response')
        except ValueError as exc:
            return await self.say(uid,h(exc),self.owner_keyboard([('↶ Аккаунт','account:'+aid,None)]))
        except ApiError as exc:
            return await self.say(uid,self.account_error_message(uid,exc),self.owner_keyboard(
                [('↻ Повторить',prefix+str(cursor),'primary')],[('↶ Аккаунт','account:'+aid,None)]))
        title = 'Ответы на комментарий' if cid else 'Комментарии к видео'
        text = f'<b>⌕ {title}</b>\nВидео · <code>{video}</code>\n'
        if type(result.get('total')) is int:
            text += f'Всего · {number(result["total"])}\n'
        rows = []
        for index,item in enumerate(comments,1):
            if not isinstance(item,dict):
                continue
            comment_id = item.get('id')
            if (not isinstance(comment_id,str) or not VALID_LONG_ID.fullmatch(comment_id)
                    or item.get('videoId')!=video):
                continue
            author = public_account_username(item.get('author')) or 'Пользователь TikTok'
            value=item.get('text')
            body=value[:220] if isinstance(value,str) and value else '—'
            text += f'\n<b>{index}. {h(author)}</b>\n{h(body)}\n'
            text += f'♡ {number(item.get("likes"))} · Ответы {number(item.get("replyCount"))}\n'
            actions = []
            parent_id = str(item.get('parentId') or (cid if cid and comment_id != cid else ''))
            if not cid:
                actions.append((f'↪ Ответы {index}',f'ac:replies:{aid}:{video}:{comment_id}:0',None))
            like_suffix = f':{parent_id}' if parent_id else ''
            if item.get('liked') is not True:
                actions.append((f'♡ Лайк {index}',f'ac:like:{aid}:{video}:{comment_id}:1{like_suffix}',None))
            if item.get('liked') is not False:
                actions.append((f'− Снять {index}',f'ac:like:{aid}:{video}:{comment_id}:0{like_suffix}',None))
            rows.append(actions)
        if not rows:
            text += '\nДоступных записей на этой странице нет.'
        next_cursor = result.get('nextCursor')
        nav = []
        if cursor:
            nav.append(('← К первой странице',prefix+'0',None))
        if result.get('hasMore') is True and type(next_cursor) is int and 0<=next_cursor<10**20 and next_cursor!=cursor:
            nav.append(('→ Далее',prefix+str(next_cursor),'primary'))
        rows.append(nav)
        if cid:
            rows.append([('↶ К комментариям',f'ac:comments:{aid}:{video}:0',None)])
        rows.append([('↶ Аккаунт','account:'+aid,None)])
        await self.say(uid,text,self.owner_keyboard(*rows))

    async def account_like_confirm(self,uid:int,aid:str,video:str,cid:str,liked:bool,parent_id:str='')->None:
        if (not self.owner(uid) or not VALID_ID.fullmatch(aid)
                or not VALID_LONG_ID.fullmatch(video) or not VALID_LONG_ID.fullmatch(cid)
                or (parent_id and not VALID_LONG_ID.fullmatch(parent_id))):
            return
        if self.db.account_in_use(aid):
            return await self.say(uid,'Аккаунт занят. Дождись завершения задачи.',
                                  self.owner_keyboard([('↶ Аккаунт','account:'+aid,None)]))
        nonce = secrets.token_hex(6)
        self.db.save_draft(uid,DRAFT_MODE,'like',{
            'account':aid,'video':video,'comment':cid,'liked':liked,'nonce':nonce,'parent':parent_id,
        })
        label = 'Поставить лайк' if liked else 'Снять лайк'
        await self.say(uid,
            f'<b>♡ {label}?</b>\n\nАккаунт · <code>{h(aid)}</code>\nКомментарий · <code>{cid}</code>',
            self.owner_keyboard([('✓ Подтвердить','ac:apply_like:'+nonce,'primary')],
                                [('× Отмена','ac:cancel_like:'+nonce,None)]))

    async def account_like_apply(self,uid:int,nonce:str,*,cancel:bool=False)->None:
        if not self.owner(uid):
            return
        draft = self.db.draft(uid)
        if (not draft or draft['mode']!=DRAFT_MODE or draft['step']!='like'
                or draft['data'].get('nonce')!=nonce):
            return
        self.db.clear_draft(uid)
        data = draft['data']
        aid,video,cid,liked = data['account'],data['video'],data['comment'],data['liked']
        parent_id = str(data.get('parent') or '')
        if cancel:
            if parent_id:
                return await self.account_video_comments(uid,aid,video,0,cid=parent_id)
            return await self.account_video_comments(uid,aid,video,0)
        refresh_cb = f'ac:replies:{aid}:{video}:{parent_id}:0' if parent_id else f'ac:comments:{aid}:{video}:0'
        refresh_label = '↻ Обновить ответы' if parent_id else '↻ Обновить комментарии'
        nav = self.owner_keyboard([(refresh_label,refresh_cb,'primary')],
                                  [('↶ Аккаунт','account:'+aid,None)])
        if now()-draft['updated_at']>600:
            return await self.say(uid,'Подтверждение истекло. Выбери действие заново.',nav)
        try:
            path = f'/v1/accounts/{quote(aid,safe="")}/videos/{video}/comments/{cid}/like'
            payload = {'liked':liked}
            if parent_id:
                payload['parentId'] = parent_id
            with self.db.account_action(aid):
                result = await self.api.call('PUT',path,payload=payload,retries=0)
            if (result.get('videoId')!=video or result.get('commentId')!=cid
                    or result.get('requestedLiked') is not liked):
                raise ApiError('invalid_response')
        except ValueError as exc:
            return await self.say(uid,h(exc),nav)
        except ApiError as exc:
            return await self.say(uid,self.account_error_message(uid,exc)+'\nОбнови список перед повтором.',nav)
        self.db.log(uid,'account_comment_like' if liked else 'account_comment_unlike',aid)
        if result.get('confirmed') is True:
            message = 'Лайк подтверждён.' if liked else 'Снятие лайка подтверждено.'
        elif result.get('accepted') is True:
            message = 'Запрос принят. Обнови комментарии, чтобы проверить результат.'
        else:
            message = 'Изменение не подтверждено. Обнови комментарии перед повтором.'
        await self.say(uid,message,nav)

    def _expired_back_button(self,back:str)->tuple[str,str,None]:
        if back=='wiz_continue':return ('↶ К проверке заказа','wiz_continue',None)
        if back=='adm:readiness':return ('↶ Проверка запуска','adm:readiness',None)
        if back.startswith('adm:job:'):return ('↶ К заказу',back,None)
        if back=='ac:folder_accounts:none:0':return ('↶ Без папки',back,None)
        if back.startswith('ac:folder:'):return ('↶ К папке',back,None)
        return ('↶ Аккаунты кабинета','accounts',None)

    async def _expired_return(self,uid:int,back:str)->None:
        if back=='wiz_continue':return await self.wizard_action(uid,'wiz_continue')
        if back=='adm:readiness':return await self.admin_readiness(uid)
        if back.startswith('adm:job:'):return await self.admin_job(uid,back[8:])
        if back.startswith('ac:'):return await self.account_console_callback(uid,back)
        return await self.accounts(uid)

    def _expired_cleanup_targets(self,accounts:dict[str,dict])->tuple[list[str],list[tuple[str,int]]]:
        """Collect expired IDs and assigned targets after confirming none are Flash-pinned or queued."""
        expired_ids=[aid for aid,acc in accounts.items() if session_state(acc)=='expired']
        assigned:list[tuple[str,int]]=[]
        for aid in expired_ids:
            self.db.require_unmanaged_account(aid)
            if (assignee:=self.db.account_assignee(aid)) is not None:
                assigned.append((aid,assignee))
        if expired_ids:
            queued_used,unknown_pool=self.db._task_accounts(include_queued=True)
            if unknown_pool:
                raise ValueError(UNKNOWN_TASK_POOL)
            if not queued_used.isdisjoint(expired_ids):
                raise ValueError('Часть истёкших аккаунтов задействована в заказах в очереди. Дождись их запуска или отмени перед удалением.')
        return expired_ids,assigned

    @staticmethod
    def _expired_selection(scope:str,ids:list[str],assigned:list[tuple[str,int]])->str:
        # Bind consent to the exact selection, including ownership, even if the count stays the same.
        raw=json.dumps([scope,sorted(ids),sorted(assigned)],separators=(',',':'))
        return sha256(raw.encode()).hexdigest()

    async def _ensure_expired_check_idle(self)->None:
        if self.db.account_check_pending():
            status=await read_workspace_account_check(self.api,self.db)
            if self.db.account_check_pending() or check_status(status)!='idle':
                raise ValueError('Дождись завершения импорта или проверки аккаунтов.')

    async def account_expired_prompt(self,uid:int,scope:str,*,back:str='')->None:
        if not self.owner(uid):return
        if scope not in ('all','none') and not ACCOUNT_FOLDER_ID.fullmatch(scope):return
        back_cb=back or ('accounts' if scope=='all' else 'ac:folder_accounts:none:0' if scope=='none' else 'ac:folder:'+scope)
        back_row=[self._expired_back_button(back_cb)]
        if self.account_imports.running_id or self.pool_checks.running_id:
            return await self.say(uid,'Дождись завершения импорта или проверки аккаунтов.',self.owner_keyboard(back_row))
        try:
            await self._ensure_expired_check_idle()
            scope_label=('Весь кабинет' if scope=='all' else 'Аккаунты без папки' if scope=='none'
                         else f'Папка «{(await self.account_folder_record(scope))["name"][:60]}»')
            accounts=await self.api.accounts_in_folder(scope)
            expired_ids,assigned=self._expired_cleanup_targets(accounts)
        except (ApiError,ValueError) as exc:
            error=self.account_error_message(uid,exc) if isinstance(exc,ApiError) else h(exc)
            return await self.say(uid,error,self.owner_keyboard(back_row))
        if not expired_ids:
            return await self.say(uid,f'<b>{h(scope_label)}</b>\n\nИстёкших аккаунтов в этой области сейчас нет.',
                                  self.owner_keyboard(back_row))
        assigned_count=len(assigned)
        nonce=secrets.token_hex(6)
        self.db.save_draft(uid,DRAFT_MODE,'expired_purge',{
            'scope':scope,'nonce':nonce,'back':back_cb,
            'selection':self._expired_selection(scope,expired_ids,assigned)})
        values=[
            ('Область',scope_label),
            ('Истёкших к удалению',number(len(expired_ids))),
            ('Останется в области',number(len(accounts)-len(expired_ids))),
        ]
        if assigned_count:
            values.append(('Закреплены за траферами',f'{number(assigned_count)} · будут отвязаны'))
        rich,plain=table_html('× Удалить истёкшие аккаунты?',values,
                              'Удаление необратимо. Рабочие и «Только веб» останутся. Удаление не гарантирует запуск заказа.')
        await self.tg.rich(uid,rich,plain,self.owner_keyboard(
            [(f'✓ Удалить · {number(len(expired_ids))}','ac:expired_apply:'+nonce,'danger')],
            [('↶ Отмена','ac:expired_cancel:'+nonce,None)]))

    async def account_expired_apply(self,uid:int,nonce:str,*,cancel:bool=False)->None:
        if not self.owner(uid):return
        draft=self.db.draft(uid)
        if not draft or draft['mode']!=DRAFT_MODE or draft['step']!='expired_purge' or draft['data'].get('nonce')!=nonce:
            return
        back_cb=str(draft['data'].get('back') or 'accounts')
        scope=draft['data'].get('scope')
        if not isinstance(scope,str) or (scope not in ('all','none') and not ACCOUNT_FOLDER_ID.fullmatch(scope)):
            return
        self.db.clear_draft(uid)
        if cancel:
            return await self._expired_return(uid,back_cb)
        back_row=[self._expired_back_button(back_cb)]
        if now()-draft['updated_at']>600:
            return await self.say(uid,'Подтверждение истекло. Открой очистку заново.',self.owner_keyboard(back_row))
        if self.account_imports.running_id or self.pool_checks.running_id:
            return await self.say(uid,'Дождись завершения импорта или проверки аккаунтов.',self.owner_keyboard(back_row))
        assigned_expired:list[tuple[str,int]]=[]
        remaining_count:int|None=None
        live:dict[str,dict]|None=None
        try:
            await self._ensure_expired_check_idle()
            with self.db.account_action(None):
                await ensure_proxy_workspace_idle(self.api,include_proxy_check=False)
                accounts=await self.api.accounts_in_folder(scope)
                expired_ids,assigned_expired=self._expired_cleanup_targets(accounts)
                if not expired_ids or self._expired_selection(scope,expired_ids,assigned_expired)!=draft['data'].get('selection'):
                    raise ValueError('Список истёкших аккаунтов или их владельцы изменились. Ничего не удалено. Проверь список заново.')
                params=None if scope=='all' else {'folder':scope}
                result=await self.api.call('DELETE','/v1/accounts/expired',params=params,retries=0)
                deleted=result.get('deleted')
                if type(deleted) is not int or deleted<0:
                    raise ApiError('invalid_response')
                try:
                    # Disappearance from a folder can also mean the account was moved.
                    updated=await self.api.accounts_in_folder(scope)
                    remaining_count=len(updated)
                    live=await self.api.accounts_in_folder('all') if assigned_expired and scope!='all' else updated
                except ApiError:
                    live=None
            if live is not None:
                for aid,assignee in assigned_expired:
                    if aid not in live:
                        self.db.unassign(assignee,aid)
        except (ApiError,ValueError) as exc:
            error=self.account_error_message(uid,exc) if isinstance(exc,ApiError) else h(exc)
            return await self.say(uid,error,self.owner_keyboard(back_row))
        self.db.log(uid,'accounts_expired_deleted',f'{scope}:{deleted}')
        self._home_stats_cache.clear()
        rows=[('Удалено истёкших',number(deleted))]
        if remaining_count is not None:
            rows.append(('Осталось в области',number(remaining_count)))
        caption=''
        if live is None:
            caption=('Не удалось перепроверить список после удаления — открой «Аккаунты кабинета» и проверь привязки участников.'
                     if assigned_expired else 'Не удалось обновить остаток в списке — открой раздел заново.')
        if deleted!=len(expired_ids) or (live is not None and any(aid in live for aid in expired_ids)):
            caption=('Удаление подтверждено не полностью. Проверь список аккаунтов. '+caption).strip()
        rich,plain=table_html('Результат удаления' if caption else '✓ Истёкшие аккаунты удалены',rows,caption)
        nav=[]
        if back_cb=='wiz_continue':
            nav.append([('✓ Вернуться к заказу','wiz_continue','primary')])
        elif back_cb not in ('accounts','ac:folders:0'):
            return_btn=self._expired_back_button(back_cb)
            nav.append([(return_btn[0],return_btn[1],'primary')])
        nav.append([('↶ Аккаунты кабинета','accounts',None),('▤ Папки кабинета','ac:folders:0',None)])
        await self.tg.rich(uid,rich,plain,self.owner_keyboard(*nav))

    async def account_console_callback(self,uid:int,data:str)->bool:
        if not data.startswith('ac:'):
            return False
        _,action,*parts = data.split(':')
        if action=='export':
            if not parts:
                await self.account_console_export(uid)
            elif self.owner(uid) and len(parts)==1 and re.fullmatch(r'[0-9]{1,19}',parts[0]):
                await self.account_console_export(uid,int(parts[0]))
            return True
        if action=='member':
            if not self.db.is_active(uid,self.cfg.owner_id):
                await self.access(uid)
            elif (len(parts) in (1,3) and re.fullmatch(r'[0-9a-f]{24}',parts[0])
                  and (len(parts)==1 or parts[1] in MEMBER_FILTERS and re.fullmatch(r'[0-9]{1,7}',parts[2]))):
                aid = next((a for a in self.db.account_ids(uid) if self.account_card_token(uid,a)==parts[0]),'')
                context,page = (parts[1],int(parts[2])) if len(parts)==3 else ('all',0)
                await self.account_info(uid,aid,context=context,page=page)
            return True
        if not self.owner(uid):
            if action in ('list','problems','refresh') and not parts:
                if action in ('list','problems'):
                    self.clear_member_account_search(uid)
                    await self.accounts(uid,0,'problems' if action=='problems' else 'all')
                else:
                    await self.accounts(uid,refresh=True)
            elif action in ('mine','refresh') and len(parts)==2 and re.fullmatch(r'[0-9]{1,7}',parts[1]):
                await self.accounts(uid,int(parts[1]),parts[0],refresh=action=='refresh')
            elif action in ('find','reset','cancel_find') and not parts:
                if not self.db.is_active(uid,self.cfg.owner_id):
                    await self.access(uid)
                    return True
                if action=='find':
                    self.db.save_draft(uid,DRAFT_MODE,'member_search',{})
                    await self.say(uid,'<b>⌕ Поиск по нику</b>\n\nВведи ник или его часть. Можно с @ или без него.',
                                   keyboard([('↶ Отмена','ac:cancel_find',None)]))
                else:
                    draft = self.db.draft(uid)
                    if draft and draft['mode']==DRAFT_MODE and draft['step']=='member_search':
                        self.db.clear_draft(uid)
                    if action=='reset':
                        self.clear_member_account_search(uid)
                    await self.accounts(uid,0 if action=='reset' or self.db.preferences(uid).get('member_account_search') else None)
            return True
        if (action in ('card','check','profile') and len(parts)==3 and VALID_ID.fullmatch(parts[0])
                and (parts[1] in SESSION_FILTERS or re.fullmatch(r'folder_(?:none|[0-9a-f]{8})',parts[1]))
                and re.fullmatch(r'[0-9]{1,7}',parts[2])):
            if action=='card':
                await self.account_info(uid,parts[0],context=parts[1],page=int(parts[2]))
            else:
                await self.account_console_change(uid,parts[0],action,context=parts[1],page=int(parts[2]))
            return True
        if action=='health' and not parts:
            await self.workspace_session_summary(uid)
        elif action=='list' and len(parts)==2 and re.fullmatch(r'[0-9]{1,7}',parts[1]):
            await self.account_inventory(uid,int(parts[1]),parts[0])
        elif action=='folders' and len(parts)==1 and re.fullmatch(r'[0-9]{1,7}',parts[0]):
            await self.account_folders(uid,int(parts[0]))
        elif action=='folder' and len(parts)==1 and ACCOUNT_FOLDER_ID.fullmatch(parts[0]):
            await self.account_folder_screen(uid,parts[0])
        elif (action=='folder_accounts' and len(parts)==2 and re.fullmatch(r'[0-9]{1,7}',parts[1])
              and (parts[0]=='none' or ACCOUNT_FOLDER_ID.fullmatch(parts[0]))):
            await self.account_folder_accounts(uid,parts[0],int(parts[1]))
        elif action=='folder_new' and not parts:
            await self.account_folder_prompt(uid,action)
        elif (action in ('folder_rename','folder_delete') and len(parts)==1
              and ACCOUNT_FOLDER_ID.fullmatch(parts[0])):
            await self.account_folder_prompt(uid,action,parts[0])
        elif action=='expired' and len(parts)>=2 and (parts[0] in ('all','none') or ACCOUNT_FOLDER_ID.fullmatch(parts[0])) and parts[1]=='ask':
            source=':'.join(parts[2:]) if len(parts)>2 else ''
            allowed_back=''
            if source in ('wiz','readiness','accounts'):
                allowed_back={'wiz':'wiz_continue','readiness':'adm:readiness','accounts':'accounts'}[source]
            elif source.startswith('job_') and VALID_ID.fullmatch(source[4:]):
                allowed_back='adm:job:'+source[4:]
            await self.account_expired_prompt(uid,parts[0],back=allowed_back)
        elif action in ('expired_apply','expired_cancel') and len(parts)==1:
            await self.account_expired_apply(uid,parts[0],cancel=action=='expired_cancel')
        elif action=='move' and len(parts)==2 and VALID_ID.fullmatch(parts[0]) and re.fullmatch(r'[0-9]{1,7}',parts[1]):
            await self.account_move_folders(uid,parts[0],int(parts[1]))
        elif action=='move_to' and len(parts)==2 and VALID_ID.fullmatch(parts[0]) and ACCOUNT_FOLDER_ID.fullmatch(parts[1]):
            await self.account_move_confirm(uid,parts[0],parts[1])
        elif action in ('folder_apply','folder_cancel'):
            draft=self.db.draft(uid)
            if not draft or draft['mode']!=DRAFT_MODE or not draft['step'].startswith('folder_'):
                return True
            if action=='folder_cancel' and not parts:
                self.db.clear_draft(uid)
                await self.account_console_callback(uid,draft['data']['back'])
            elif len(parts)==1 and parts[0]==draft['data'].get('nonce'):
                if draft['step']=='folder_delete':await self.account_folder_write(uid,draft)
                elif draft['step']=='folder_move':await self.account_move_apply(uid,draft)
        elif action=='order_folder' and len(parts)==1 and (
                parts[0] in ('clear','all','none','assigned') or ACCOUNT_FOLDER_ID.fullmatch(parts[0])):
            if self.db.owner_pool_conflict(uid,[],'' if parts[0] in ('clear','all') else parts[0]):
                return await self.say(uid,'Выбери свою папку: общий пул и папки участников защищены.',
                                      self.owner_keyboard([('↶ Папки кабинета','ac:folders:0',None)]))
            prefs=self.db.preferences(uid)
            if parts[0] in ('clear','all'):
                prefs.pop('order_account_folder',None)
            else:
                prefs['order_account_folder']=parts[0]
            self.db.set_preferences(uid,prefs)
            await self.account_folders(uid,0)
        elif action=='search' and not parts:
            self.db.save_draft(uid,DRAFT_MODE,'search',{})
            await self.say(uid,'<b>⌕ Поиск аккаунта</b>\n\nВведи имя, ник или ID аккаунта.',
                           keyboard([('× Отмена','ac:cancel',None)]))
        elif action in ('clear_search','cancel') and not parts:
            if action=='clear_search':
                prefs = self.db.preferences(uid)
                prefs.pop('account_search',None)
                self.db.set_preferences(uid,prefs)
            draft = self.db.draft(uid)
            if draft and draft['mode']==DRAFT_MODE:
                self.db.clear_draft(uid)
            await self.accounts(uid)
        elif action in ('check','profile') and len(parts)==1:
            await self.account_console_change(uid,parts[0],action)
        elif action=='video' and len(parts)==1 and VALID_ID.fullmatch(parts[0]):
            self.db.save_draft(uid,DRAFT_MODE,'video',{'account':parts[0]})
            await self.say(uid,'<b>⌕ Комментарии к видео</b>\n\nПришли ссылку TikTok или ID видео.',
                           keyboard([('× Отмена','ac:cancel',None)]))
        elif action=='comments' and len(parts)==3 and re.fullmatch(r'[0-9]{1,20}',parts[-1]):
            await self.account_video_comments(uid,parts[0],parts[1],int(parts[2]))
        elif action=='replies' and len(parts)==4 and re.fullmatch(r'[0-9]{1,20}',parts[-1]):
            await self.account_video_comments(uid,parts[0],parts[1],int(parts[3]),parts[2])
        elif action=='like' and len(parts) in (4,5) and parts[3] in ('0','1'):
            parent=parts[4] if len(parts)==5 else ''
            if parent and not VALID_LONG_ID.fullmatch(parent):
                return True
            await self.account_like_confirm(uid,parts[0],parts[1],parts[2],parts[3]=='1',parent)
        elif action in ('apply_like','cancel_like') and len(parts)==1:
            await self.account_like_apply(uid,parts[0],cancel=action=='cancel_like')
        return True

    def clear_member_account_search(self,uid:int)->None:
        prefs=self.db.preferences(uid)
        if 'member_account_search' in prefs:
            prefs.pop('member_account_search')
            self.db.set_preferences(uid,prefs)

    async def account_console_input(self,uid:int,text:str)->bool:
        draft = self.db.draft(uid)
        if not draft or draft['mode']!=DRAFT_MODE:
            return False
        if draft['step']=='member_search' and not self.owner(uid):
            if not self.db.is_active(uid,self.cfg.owner_id):
                self.db.clear_draft(uid)
                await self.access(uid)
                return True
            value=text.strip().removeprefix('@').lower()
            if not re.fullmatch(r'[a-z0-9_.]{1,32}',value):
                await self.say(uid,'Введи до 32 символов ника. Подойдут латинские буквы, цифры, точка и подчёркивание.',
                               keyboard([('↶ Отмена','ac:cancel_find',None)]))
                return True
            self.db.clear_draft(uid)
            self.db.set_preferences(uid,{**self.db.preferences(uid),'member_account_search':value})
            await self.accounts(uid,0)
            return True
        if not self.owner(uid):
            return True
        value = text.strip()
        if draft['step']=='search':
            if not 1<=len(value)<=100 or not value.isprintable():
                await self.say(uid,'Введи от 1 до 100 символов для поиска.')
                return True
            self.db.clear_draft(uid)
            self.db.set_preferences(uid,{**self.db.preferences(uid),'account_search':value})
            await self.accounts(uid)
        elif draft['step']=='video':
            try:
                if VALID_LONG_ID.fullmatch(value):
                    video = value
                elif len(value)<=450 and is_tiktok_url(value):
                    direct = VIDEO_ID.search(urlsplit(value).path)
                    video = direct.group(1) if direct else await self.api.resolve(value)
                else:
                    await self.say(uid,'Нужна ссылка TikTok или числовой ID видео.')
                    return True
            except ApiError as exc:
                await self.say(uid,self.account_error_message(uid,exc))
                return True
            self.db.clear_draft(uid)
            await self.account_video_comments(uid,draft['data']['account'],video,0)
        elif draft['step']=='like':
            await self.say(uid,'Подтверди действие кнопкой или введи /cancel.')
        elif draft['step'] in ('folder_new','folder_rename'):
            if not 1<=len(value)<=60 or not value.isprintable():
                await self.say(uid,'Введи название папки от 1 до 60 символов.')
            else:
                await self.account_folder_write(uid,draft,name=value)
        elif draft['step'] in ('folder_delete','folder_move','expired_purge'):
            await self.say(uid,'Подтверди действие кнопкой или введи /cancel.')
        return True
