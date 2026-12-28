"""Owner-only Telegram operations console.

UI callback payloads contain IDs/actions, never credentials or arbitrary API paths.
Subscription and order confirmations are tied to the owner's own draft.
"""
from __future__ import annotations

import asyncio
import csv
import io
import json
import re
import secrets
import sqlite3
from datetime import datetime, timezone
from decimal import Decimal
from urllib.parse import quote
from zoneinfo import ZoneInfo
from .accounts import ACCOUNT_STATUS, pool_burn_warnings, session_state
from .brand import brand_title
from .catalog import COLLECTION_MODES, HIDEABLE_ORDER_MODES, MODES, OWNER_ONLY
from .admission import ENTRY_LIST
from .order_templates import MEDIA_TEMPLATE_MODES, task_order_mode
from .order_limits import LIMITS_HOLD, VOLUME_RULES, volume_maximum
from .db import (ACTIVE_STATES, MAX_USER_ID, PUBLICATION_TASK_KINDS, QUEUED_POOL_CHANGE, local_day_start, now,
                 payload_account_ids, snapshot_preparing, snapshot_publication_started)
from .presentation import (ERROR_LABELS, TASK_KIND_LABELS, account_launch_rejected, days_label, h, keyboard, number, pagination,
                           public_system_text, report_view, rich_table, state_label, state_symbol, table_html,
                           task_progress, task_rich, task_status, task_view)
from .rich_ui import HOME_BACK, button_row, disclosure, order_entry, screen
from .api import ACCOUNT_FOLDER_ID, ApiError, Telegram, TelegramError, read_task_slots, scan_active_tasks
from .bot import PUBLICATION_REPORT_KINDS, safe_api_error
from .provider_alerts import diagnostic_section, diagnostic_value, execution_diagnostics, report_diagnostics
from .payments import amount_text
from .proxy_traffic import GB, PROXY_FINDINGS, format_proxy_bytes, personal_proxy_inventory, proxy_row_status, shared_proxy_remaining
from .worker import marked_task_name, matches_reconciliation, remote_only_tasks, snapshot_state

UID=re.compile(r'^[1-9][0-9]{0,18}$')
TASK=re.compile(r'^[0-9a-f]{8}$')
ACC=re.compile(r'^[a-zA-Z0-9_-]{1,128}$')
ORDERS_WITH_VIDEOS={'publish','keyword_reply','fetch','usernames','feedwarm','commentlike'}
MODE_ACCESS_LABELS={'reply_links':'Ответы по ссылкам и из сбора'}
ATTENTION_LABELS={
    'reconcile':'Сверка запуска',
    'pool':'Подтверждение пула',
    'blocked':'Задержки запуска',
    'failed':'Ошибки сегодня',
}
OWNER_SECTIONS={
    'team':'Команда и доступ',
    'orders':'Заказы и шаблоны',
    'accounts':'Аккаунты и прокси',
    'billing':'Трафик и оплата',
    'system':'Обслуживание',
}
TEAM_ORDER_FILTERS=(
    ('Все','all'),('Очередь','queued'),('Запуск','starting'),('В работе','running'),
    ('Пауза','paused'),('Остановка','stopping'),('Сверка','reconcile'),('Ошибки','failed'),
    ('Готово','completed'),('Остановлены','stopped'),('Отменены','canceled'),
)
TEAM_ORDER_STATES={key for _,key in TEAM_ORDER_FILTERS}
BLOCKED_ORDER_CODES=(
    'account_folder_mismatch','owner_pool_conflict','owner_proxy_unverified','account_check_unavailable','admin_action_required',
    'personal_proxy_required','personal_proxy_checking','personal_proxy_exhausted','personal_proxy_replacement',
    'purchased_proxy_required','purchased_proxy_policy_required','shared_proxy_check_pending','shared_proxy_stock_empty','shared_proxy_mode_conflict',
    'slots_unavailable','account_list_unavailable',
    'missing_proxies','connection_unavailable','local_pool_unknown',
    LIMITS_HOLD,
)
VOLUME_GROUPS={
    'publish':('Комментарии и ответы',('commentsPerVideo','repliesPerComment','repliesPerVideo')),
    'likes':('Лайки',('likesPerComment','likesPerReply','likesPerItem')),
    'collect':('Сбор',('fetchCount','searchLimit')),
    'targets':('Цели заказа',('videos','replyLinks','likeLinks','sourceTargets','collectedLikes')),
}
VOLUME_GROUP_BY_KEY={key:group for group,(_,keys) in VOLUME_GROUPS.items() for key in keys}
CABINET_AUDIT_LABELS={
    'proxy_credit':'Остаток общего пула',
    'tokora_key_added':'Подключён ключ кабинета',
    'tokora_key_enable':'Включён ключ кабинета',
    'tokora_key_disable':'Выключен ключ кабинета',
    'tokora_key_delete':'Удалён ключ кабинета',
    'tokora_workspace_added':'Создан кабинет',
    'tokora_workspace_member':'Трафер подключён к кабинету',
}


def valid_member_id(value:str)->bool:
    return bool(UID.fullmatch(value)) and int(value)<=MAX_USER_ID

def _gb(size):
    return f'{Decimal(size)/GB:f}'.replace('.', ',')+' ГБ'


ACCESS_ACTIONS={
    'proxy_credit':('Изменить ГБ общего пула','primary'),
    'extend':('＋ Продлить подписку','success'),
    'replace':('◷ Установить срок','success'),
    'revoke':('× Отозвать подписку','danger'),
    'block':('■ Заблокировать доступ','danger'),
    'unblock':('✓ Разблокировать доступ','success'),
    'assign':('◇ Назначить аккаунт','success'),
    'assign_batch':('◇ Выдать свободные аккаунты','success'),
    'unassign':('− Отвязать аккаунт','danger'),
    'limit_daily':('✓ Сохранить лимит в сутки','success'),
    'limit_open':('✓ Сохранить лимит очереди','success'),
    'limit_active':('✓ Сохранить лимит одновременных заказов','success'),
}


def members_status(u:dict,owner_id:int)->str:
    if u['user_id']==owner_id:return 'Главный администратор'
    if u['blocked']:return 'Заблокирован'
    if u['expires_at']>now():return 'Активен'
    return 'Без подписки'


def _label(u:dict)->str:
    return ('@'+u['username'] if u.get('username') else u.get('full_name') or str(u['user_id']))[:35]


def _dt(ts:int)->str:
    return datetime.fromtimestamp(ts,timezone.utc).strftime('%d.%m.%Y %H:%M UTC') if ts else '—'


def csv_safe(value):
    """Protect spreadsheet users against formula injection in exported text fields."""
    if isinstance(value,str) and value.lstrip('\t\r\n ').startswith(('=','+','-','@')):
        return "'"+value
    return value


class SafeCsvWriter:
    def __init__(self,stream):self.writer=csv.writer(stream)
    def writerow(self,row):self.writer.writerow([csv_safe(value) for value in row])


class AdminPanelMixin:
    def _queue_status(self, paused:bool)->str:
        if paused:return 'На паузе'
        if not self.cfg.dispatch_enabled:return 'Выключен в .env'
        if self.db.account_check_pending():return 'Проверка аккаунтов'
        if self.db.workspace_action_active():return 'Обслуживание кабинета'
        gate=getattr(self,'cabinet_dispatch_allowed',None)
        if gate is not None and not gate():return 'Проверка разделения кабинетов'
        return 'Запуск разрешён'

    def attention_filters(self,timestamp:int)->dict:
        blocked_codes=','.join('?' for _ in BLOCKED_ORDER_CODES)
        return {
            'reconcile':("state='reconcile'",()),
            'pool':("state='queued' AND error_code=?",(QUEUED_POOL_CHANGE,)),
            'blocked':(f"state='queued' AND fire_at<=? AND error_code IN ({blocked_codes})",
                       (timestamp,*BLOCKED_ORDER_CODES)),
            'failed':("state='failed' AND updated_at>=?",(local_day_start(timestamp,self.cfg.timezone_name),)),
        }

    def attention_counts(self,timestamp:int)->dict:
        filters=self.attention_filters(timestamp)
        aggregates=','.join(f'COUNT(CASE WHEN {condition} THEN 1 END)' for condition,_ in filters.values())
        params=tuple(arg for _,values in filters.values() for arg in values)
        row=self.db.conn.execute(f"SELECT {aggregates} FROM tasks WHERE state IN ('reconcile','queued','failed')",params).fetchone()
        counts=dict(zip(filters,row))
        admission=getattr(self,'bot_admission',None)
        counts['entry']=admission.pending_count() if admission is not None else 0
        counts['templates']=self.db.pending_template_review_count()
        counts['flash']=self.db.conn.execute('SELECT count(*) FROM flash_orders WHERE fulfilled_at IS NULL').fetchone()[0]
        return counts

    async def admin_attention(self,uid:int,view:str='',page:int=0)->None:
        if not self.owner(uid):return
        timestamp=now()
        counts=self.attention_counts(timestamp)
        cabinet_name=getattr(self,'cabinet_name','')
        if not view:
            rich,plain=screen('Требуют внимания',subtitle=cabinet_name)
            if not any(counts.values()):
                rich+='<p>Заявок, заказов на сверке и ошибок за сегодня нет.</p>'
                plain+='\n\nЗаявок, заказов на сверке и ошибок за сегодня нет.'
            rows=[]
            for key,label in ATTENTION_LABELS.items():
                if counts[key]:rows.append([(f'{label} · {number(counts[key])}',f'adm:attention:{key}:0',None)])
            if counts['entry']:
                rows.append([(f'Заявки на вход · {number(counts["entry"])}',ENTRY_LIST,'primary')])
            if counts['templates']:
                rows.append([(f'Шаблоны на одобрении · {number(counts["templates"])}','tr:list:0',None)])
            if counts['flash']:
                rows.append([(f'Прокси ждут выдачи · {number(counts["flash"])}','flash:queue:0',None)])
            nav = [('↶ Панель TikTok','admin',None)]
            if self.cfg.hub_mode:
                nav.append(('◈ Внимание Hub','hub:owner:attention',None))
            await self.tg.rich(uid,rich,plain,keyboard(*rows,[('Обновить','adm:attention',None),
                ('Проверить запуск','adm:readiness',None)],nav))
            return

        if view not in ATTENTION_LABELS:return
        size=8
        total=counts[view]
        page=max(0,min(page,(total-1)//size))
        condition,params=self.attention_filters(timestamp)[view]
        orders=self.db.conn.execute(
            f'''SELECT task_id,user_id,display_name,error_code,updated_at
                FROM tasks WHERE {condition} ORDER BY updated_at DESC,rowid DESC LIMIT ? OFFSET ?''',
            (*params,size,page*size))
        prefix=f'adm:attention:{view}:'
        self.admin_jobs_return=prefix+str(page)
        rich,plain=screen(ATTENTION_LABELS[view],[('Заказов',number(total))],subtitle=cabinet_name)
        rows=[]
        for order in orders:
            name=(order['display_name'] or 'Заказ')[:50]
            reason=ERROR_LABELS.get(order['error_code'], 'Подробности в карточке заказа')
            action='adm:job:'+order['task_id']
            entry,text=order_entry(name,action,self._member_label(order['user_id']),
                                   reason,context=self.format_date(order['updated_at']))
            rich+=entry
            plain+=text
            rows.append([('Открыть · '+name,action,None)])
        if not total:
            rich+='<p>В этой категории сейчас пусто.</p>'
            plain+='\n\nВ этой категории сейчас пусто.'
        nav=[pagination(prefix,page,total>(page+1)*size),
             [('Обновить',prefix+str(page),None),('↶ Требуют внимания','adm:attention',None)]]
        full=keyboard(*rows,*nav)
        if isinstance(self.tg,Telegram):
            await self.tg.rich(uid,rich,plain,keyboard(*nav),fallback_keyboard=full)
        else:
            await self.tg.rich(uid,rich,plain,full)

    async def admin_readiness(self,uid:int)->None:
        if not self.owner(uid):return
        personal=self.db.personal_proxy_config()['member_id'] is not None

        async def probe(read,*args,**kwargs):
            try:
                async with asyncio.timeout(5):
                    result=await read(*args,**kwargs)
                    return result,'Данные недоступны'
            except ApiError as exc:
                message={401:'Ключ кабинета не принят',402:'Подписка кабинета неактивна',
                         403:'Требуется право чтения',429:'Лимит запросов · обнови позже'}
                return None,message.get(exc.status,'Данные недоступны')
            except TimeoutError:
                return None,'Превышено время проверки'
            except ValueError:
                return None,'Данные не подтверждены'

        proxy_read=(probe(personal_proxy_inventory,self.api) if personal else
                    probe(self.api.call,'GET','/v1/proxies/balance',retries=0))
        (slots,slot_note),(accounts,account_note),(proxies,proxy_note)=await asyncio.gather(
            probe(read_task_slots,self.api),
            probe(self.api.call,'GET','/v1/accounts',params={'status':'active','limit':1},retries=0),
            proxy_read,
        )
        timestamp=now()
        reachable=any(value is not None for value in (slots,accounts,proxies))
        open_slots=slot_note
        if slots is not None:
            if slots.blocked_reason=='subscription_required':
                open_slots='Подписка кабинета неактивна'
            elif slots.blocked_reason not in ('','job_busy'):
                open_slots='Запуск недоступен в кабинете'
            else:
                available=slots.launches_available(self.cfg.max_active_external,len(self.db.running()))
                open_slots=f'{number(available)} свободно · лимит бота {number(self.cfg.max_active_external)}'
        active_count=accounts.get('total') if isinstance(accounts,dict) else None
        counts=accounts.get('counts') if isinstance(accounts,dict) and isinstance(accounts.get('counts'),dict) else {}
        expired_count=counts.get('expired') if type(counts.get('expired')) is int else 0
        web_only_count=counts.get('webOnly') if type(counts.get('webOnly')) is int else 0
        error_count=counts.get('error') if type(counts.get('error')) is int else 0
        pub_errors=counts.get('publishErrors24h') if type(counts.get('publishErrors24h')) is int else 0
        teams=self.db.conn.execute('''SELECT count(DISTINCT a.user_id),count(*)
            FROM accounts a JOIN users u ON u.user_id=a.user_id
            WHERE a.user_id<>? AND u.blocked=0 AND u.expires_at>?''',(uid,timestamp)).fetchone()
        proxies_label=proxy_note
        if personal:
            if proxies is not None:
                inventory,_=proxies
                ready=sum(proxy_row_status(row)=='valid' for row in inventory.values())
                proxies_label=f'Работают {number(ready)} из {number(len(inventory))}'
        elif isinstance(proxies,dict):
            try:
                remaining=shared_proxy_remaining(proxies)
            except ValueError:
                pass
            else:
                if not proxies['hasPackage']:
                    proxies_label='Общего пакета нет'
                elif remaining==0:
                    proxies_label='Общий пакет исчерпан'
                else:
                    suffix=' · осталось мало' if proxies['status']=='low' else ''
                    proxies_label=format_proxy_bytes(remaining)+suffix
        values=[
            ('Связь с кабинетом','Доступна' if reachable else 'Нет ответа на проверку'),
            ('Очередь',self._queue_status(self.db.dispatch_paused())),
            ('Слоты',open_slots),
            ('Рабочие по сводке',number(active_count) if type(active_count) is int and active_count>=0 else account_note),
        ]
        if type(counts.get('total')) is int:values.append(('Всего аккаунтов',number(counts['total'])))
        if web_only_count>0:values.append(('Только веб',number(web_only_count)))
        if expired_count>0:values.append(('Истекли',number(expired_count)))
        if error_count>0:values.append(('С ошибкой',number(error_count)))
        if pub_errors>0:values.append(('Ошибки публикаций · 24ч',number(pub_errors)))
        values.extend([
            ('Подписчики с аккаунтами',f'{number(teams[0])} траферов · {number(teams[1])} аккаунтов'),
            ('Личный пул прокси' if personal else 'Общий запас прокси',proxies_label),
            ('Оплата','Включена' if self.payment_config()['enabled'] else 'Выключена'),
        ])
        caption='Проверено · '+self.format_date(timestamp)
        if counts:
            raw_active=counts.get('active') if type(counts.get('active')) is int else (active_count if type(active_count) is int else 0)
            if web_only_count:
                caption+=' · Категории пересекаются. Сводка может включать веб-сессии. Точный состав виден при проверке заказа.'
            summary_for_warn={
                'total':counts.get('total') if type(counts.get('total')) is int else raw_active+expired_count+error_count,
                'active':raw_active,
                'web_only':web_only_count,'expired':expired_count,'error':error_count,'has_health':0,
                'active_approximate':1,
            }
            if warnings:=pool_burn_warnings(summary_for_warn,publish_errors_24h=pub_errors):
                caption+=' Внимание · '+', '.join(warnings)+'.'
        rich,plain=screen('Проверка запуска',values,
            subtitle=getattr(self,'cabinet_name',''),caption=caption)
        await self.tg.rich(uid,rich,plain,keyboard(
            [('Сводка сессий','ac:health','primary'),('Проверить все','owner_show:accounts_check',None)],
            [('Обновить проверку','adm:readiness',None)],
            [('Живая очередь','adm:liveq:0',None),('Траферы','adm:users:all:0',None)],
            [('Личные прокси','pp:admin',None)] if personal else [('Общий запас','traffic:stock',None)],
            [('Аккаунты','accounts',None),('Оплата','bill:menu',None)],
            [('↶ Панель','admin',None)]))

    async def admin_dashboard(self,uid:int):
        if not self.owner(uid):return
        d=self.db.dashboard()
        owner=self.db.user(uid)
        owner_status=members_status(owner,0) if owner else ''
        active=d['active']-int(owner_status=='Активен')
        expired=d['expired_users']-int(owner_status=='Без подписки')
        paused=self.db.dispatch_paused()
        timestamp=now()
        month=datetime.fromtimestamp(timestamp,ZoneInfo(self.cfg.timezone_name)).replace(day=1,hour=0,minute=0,second=0,microsecond=0)
        _,_,net=self.payment_totals(since=int(month.timestamp()))
        today=local_day_start(timestamp,self.cfg.timezone_name)
        today_orders=self.db.conn.execute('SELECT count(*) FROM tasks WHERE created_at>=?',(today,)).fetchone()[0]
        summary=[('В работе',number(d['running'])),('В очереди',number(d['queued'])),('Заказов сегодня',number(today_orders)),
                 ('Поступило за месяц',amount_text(net)+' USDT')]
        rows=[('Траферов',number(d['users']-bool(owner))),
              ('С подпиской / без',f'{number(active)} / {number(expired)}'),
              ('Заблокированы',number(d['blocked_users']-int(owner_status=='Заблокирован'))),
              ('Заказов',number(d['tasks_total'])),
              ('Готово / ошибки',f'{number(d["done_tasks"])} / {number(d["failed_tasks"])}'),
              ('Назначено аккаунтов',number(d['assigned_accounts']))]
        cabinet_name=getattr(self,'cabinet_name','')
        counts=self.attention_counts(timestamp)
        attention=sum(counts.values())
        rich,plain=screen(brand_title('Центр управления'),summary,
                          subtitle='' if cabinet_name.strip().casefold()=='основной' else cabinet_name)
        queue_status='Очередь · '+self._queue_status(paused)
        rich+='<footer>'+h(queue_status)+'</footer>'
        plain+='\n'+h(queue_status)
        if attention:
            labels={**ATTENTION_LABELS,'entry':'Заявки на вход','templates':'Шаблоны на одобрении','flash':'Прокси ждут выдачи'}
            breakdown=' · '.join(f'{labels[key]} {number(count)}' for key,count in counts.items() if count)
            rich+='<blockquote>'+h(breakdown)+'</blockquote>'
            plain+='\n\n'+h(breakdown)
        controls=[
            [('Живая очередь','adm:liveq:0','primary'),('Заказы команды','adm:jobs:all:0',None)],
            [('Требуют внимания'+(f' · {number(attention)}' if attention else ''),'adm:attention',
              'primary' if attention else None),('Проверить запуск','adm:readiness',None)],
            [('♡ Boost Likes','pl:adm:dash',None)],
        ]
        sections=[(title,f'adm:section:{key}',None) for key,title in OWNER_SECTIONS.items()]
        rich+=disclosure('Статистика команды',rich_table(('Показатель','Значение'),rows))
        plain+='\n\n<b>Статистика команды</b>\n'+'\n'.join(f'{h(label)} · {h(value)}' for label,value in rows)
        await self.tg.rich(uid,rich,plain,keyboard(*controls,sections[:2],sections[2:4],
            [('Обложки разделов','home_cover:sections',None),*sections[4:]],
            [('▣ Управление офферами','hub:traffic_admin',None),
             ('◈ Панель владельца','hub:owner',None)] if self.cfg.hub_mode else [],
            [HOME_BACK]))

    async def admin_section(self,uid:int,section:str):
        if not self.owner(uid) or section not in OWNER_SECTIONS:
            return
        if section=='team':
            admission=getattr(self,'bot_admission',None)
            pending=admission.pending_count() if admission else 0
            entry=[('Заявки на вход'+(f' · {number(pending)}' if pending else ''),ENTRY_LIST,
                    'primary' if pending else None)] if admission else []
            rows=[entry,[('Траферы','adm:users:all:0','primary'),('Найти трафера','adm:search',None)],
                  [('Выдать подписку','adm:pick:grant','success'),('Подписки','adm:subs',None)],
                  [('Промокод','promo_create',None),('Как подключить трафера','adm:onboard',None)]]
        elif section=='orders':
            approval='вкл.' if self.db.template_approval_required() else 'выкл.'
            rows=[[('Аналитика','analysis','primary'),('Видео в работе','analysis:videos',None)],
                  [('Виды заказов','adm:modes',None),('Лимиты объёма','adm:volume',None)],
                  [('Одновременные заказы','adm:parallel',None),('♡ Boost Likes · заказы','pl:adm:orders:all:0',None)],
                  [(f'Одобрение шаблонов · {approval}','tr:list:0',None)]]
        elif section=='accounts':
            rows=[[('Папки кабинета','ac:folders:0',None),('Мой пул',f'adm:uaccounts:{uid}',None)],
                  [('Импорт себе',f'acctimp:start:{uid}','success'),('Последний импорт',f'acctimp:last:{uid}',None)],
                  [('Аккаунты','accounts',None),('Прокси','proxies',None)]]
        elif section=='billing':
            rows=[[('Оплата и выручка','bill:menu','primary'),('Трафик команды','traffic:admin:0',None)],
                  [('Лимиты и продажа трафика','traffic:settings',None),('Общий запас','traffic:stock',None)],
                  [('Flash · расход и остатки','flash:usage:0',None),('♡ Boost Likes','pl:adm:dash',None)]]
        else:
            rows=[[('Кабинет API','adm:api',None),('Диагностика API','admin_health',None)],
                  [('Кабинеты и ключи','ws:menu',None)] if getattr(self,'cabinet_name','') else [],
                  [('Обложки разделов','home_cover:sections',None)],
                  [('Журнал','adm:audit',None),('Экспорт CSV','adm:exports',None)]]
        rich,plain=screen(OWNER_SECTIONS[section])
        await self.tg.rich(uid,rich,plain,keyboard(*rows,[('↶ Панель владельца','admin',None)]))

    async def admin_volume(self,uid:int,group:str='',*,notice:str='')->None:
        if not self.owner(uid):return
        draft=self.db.draft(uid)
        if draft and draft['mode']=='admin_volume':self.db.clear_draft(uid)
        limits=self.db.order_volume_caps()
        if group:
            title,keys=VOLUME_GROUPS[group]
            rows=[[(VOLUME_RULES[key].label+' · '+number(volume_maximum(limits,key)),f'adm:vfield:{key}',None)]
                  for key in keys]
        else:
            title='Лимиты объёма'
            rows=[[(label,f'adm:volume:{key}',None)] for key,(label,_) in VOLUME_GROUPS.items()]
        footer=notice or ('Единые пределы для заказов этого кабинета. Выбери параметр, чтобы изменить.' if group else
                          'Ограничения действуют при оформлении и перед запуском заказа.')
        rich,plain=screen(title,caption=footer)
        await self.tg.rich(uid,rich,plain,keyboard(*rows,[('↶ Назад','adm:volume' if group else 'admin',None)]))

    async def admin_volume_field(self,uid:int,key:str,*,error:str='')->None:
        if not self.owner(uid):return
        rule=VOLUME_RULES[key]
        value=volume_maximum(self.db.order_volume_caps(),key)
        rich,plain=screen(rule.label,[('Сейчас',number(value)),('Верхний предел',number(rule.maximum))],
                          caption=error or f'Введи целое число от {rule.minimum} до {rule.maximum}.')
        await self.tg.rich(uid,rich,plain,keyboard(
            [('Вернуть верхний предел',f'adm:vreset:{key}',None)] if value<rule.maximum else [],
            [('↶ Назад','adm:volume:'+VOLUME_GROUP_BY_KEY[key],None)]))

    async def admin_order_modes(self,uid:int)->None:
        if not self.owner(uid):return
        restricted=self.restricted_modes()
        buttons=[]
        for mode,fields in MODES.items():
            if mode in OWNER_ONLY:
                continue
            label=MODE_ACCESS_LABELS.get(mode,fields[0])
            owner_only=mode in restricted
            status='🔒' if owner_only else '✓'
            visible=mode not in HIDEABLE_ORDER_MODES or self.db.order_mode_visible(mode)
            access=(f'{status} {label}' if visible or mode=='reply_links' else f'○ {label}',
                    f'adm:mode:{mode}:{int(not owner_only)}',None)
            row=[access]
            if mode in HIDEABLE_ORDER_MODES:
                action='Скрыть' if visible else 'Показать'
                callback=f'adm:visibility:{mode}:{int(not visible)}'
                if mode=='reply_links':
                    buttons.append(row)
                    row=[(action+' ответы по ссылкам',callback,None)]
                else:
                    row.append((action,callback,None))
            buttons.append(row)
        for mode,label in MEDIA_TEMPLATE_MODES.items():
            hidden=self.mode_restricted(uid,mode)
            buttons.append([(('○ ' if hidden else '✓ ')+label+' · '+('скрыто' if hidden else 'показано'),
                             f'adm:mode:{mode}:{int(not hidden)}',None)])
        rich,plain=screen('▣ Виды заказов', (('✓','Доступно команде'),('🔒','Только владелец')),
                          subtitle='Выбери вид заказа, чтобы изменить доступ.',
                          caption='«Скрыть» убирает создание заказа из меню. Для ответов скрывается только запуск по ссылкам.')
        await self.tg.rich(uid,rich,plain,keyboard(*buttons,[('↶ Панель','admin',None)]))

    async def admin_parallel_limit(self,uid:int):
        if not self.owner(uid):return
        value=self.db.default_active_limit()
        rich,plain=screen('Одновременные заказы', [('На одного трафера',value or 'До общего лимита кабинета')],
            caption='В карточке трафера можно задать свой лимит. Лишние заказы ждут освобождения места.')
        await self.tg.rich(uid,rich,plain,keyboard(
            [(str(n),f'adm:parallel:{n}','primary' if n==value else None) for n in range(1,6)],
            [('До лимита кабинета','adm:parallel:0','primary' if value==0 else None)],
            [('↶ Живая очередь','adm:liveq:0',None)]))

    async def admin_order_mode_confirm(self,uid:int,mode:str,restricted:bool)->None:
        if not self.owner(uid) or (mode not in MODES and mode not in MEDIA_TEMPLATE_MODES) or mode in OWNER_ONLY:return
        media=mode in MEDIA_TEMPLATE_MODES
        current=self.mode_restricted(uid,mode) if media else mode in self.restricted_modes()
        if restricted==current:return await self.admin_order_modes(uid)
        nonce=secrets.token_hex(6)
        self.db.save_draft(uid,'admin_order_mode','confirm',{'mode':mode,'restricted':restricted,'nonce':nonce})
        choice=('Скрыть в меню' if restricted else 'Показать в меню') if media else (
            'Оставить только владельцу' if restricted else 'Разрешить команде')
        label=MEDIA_TEMPLATE_MODES[mode] if media else MODE_ACCESS_LABELS.get(mode,MODES[mode][0])
        await self.say(uid,f'<b>▣ {h(label)}</b>\n\n{choice}?',keyboard(
            [(f'✓ {choice}',f'adm:modeapply:{nonce}','danger' if restricted else 'success')],
            [('↶ Отмена',f'adm:modecancel:{nonce}',None)]))

    async def admin_order_mode_apply(self,uid:int,nonce:str,*,cancel:bool=False)->None:
        if not self.owner(uid):return
        draft=self.db.draft(uid)
        if not draft or draft['mode']!='admin_order_mode' or draft['data'].get('nonce')!=nonce:
            return await self.admin_order_modes(uid)
        self.db.clear_draft(uid)
        if now()-draft['updated_at']>600:
            return await self.say(uid,'Подтверждение истекло.',keyboard([('↶ Виды заказов','adm:modes',None)]))
        if not cancel:
            self.set_mode_restricted(draft['data']['mode'],draft['data']['restricted'])
        await self.admin_order_modes(uid)

    def _member_label(self,target:int)->str:
        if target==self.cfg.owner_id:return 'Владелец'
        user=self.db.user(target) or {}
        if user.get('full_name'):return str(user['full_name'])[:40]
        if user.get('username'):return '@'+str(user['username'])[:32]
        return str(target)

    async def admin_live_queue(self,uid:int,page:int=0)->None:
        if not self.owner(uid):return
        active=None
        slots=None
        try:
            async with asyncio.timeout(4):
                slots=await read_task_slots(self.api)
                if slots is None:
                    active=await scan_active_tasks(self.api,retries=0)
        except (ApiError,TimeoutError):
            pass
        ts=now()
        paused=self.db.dispatch_paused()
        queue_states=(*ACTIVE_STATES,'reconcile','queued')
        placeholders=','.join('?' for _ in queue_states)
        counts=dict(self.db.conn.execute(
            f"SELECT state,COUNT(*) FROM tasks WHERE state IN ({placeholders}) GROUP BY state",queue_states))
        total=sum(counts.values())
        size=8
        page=max(0,min(page,(total-1)//size))
        visible=self.db.conn.execute(
            "SELECT task_id,user_id,display_name,kind,state,error_code,snapshot_json,execution_started_at,fire_at,payload_json "
            f"FROM tasks WHERE state IN ({placeholders}) "
            "ORDER BY CASE state WHEN 'running' THEN 0 WHEN 'paused' THEN 1 WHEN 'stopping' THEN 2 "
            "WHEN 'starting' THEN 3 WHEN 'reconcile' THEN 4 ELSE 5 END, created_at ASC, rowid ASC LIMIT ? OFFSET ?",
            (*queue_states,size,page*size),
        ).fetchall()
        running=self.db.running()
        limit=self.cfg.max_active_external
        rows=[('Очередь запусков',self._queue_status(paused)),('Лимит слотов бота',limit)]
        notices=[]
        blocked_notice=''
        full=len(running)>=limit
        if slots is not None:
            available=slots.launches_available(limit,len(running))
            full=available==0
            rows.extend([
                ('Занято в кабинете',f'{number(slots.workspace.used)} из {number(slots.workspace.limit)}'),
                ('Занято в движке',f'{number(slots.engine.used)} из {number(slots.engine.limit)}'),
                ('Доступно для запуска',number(available)),
            ])
            if slots.blocked_reason=='subscription_required':
                blocked_notice='Подписка кабинета неактивна.'
            elif slots.blocked_reason not in ('','job_busy'):
                blocked_notice='Запуск временно недоступен в кабинете.'
            if blocked_notice:notices.append(blocked_notice)
            else:self.db.remember_dispatch_capacity(full)
        elif active is None:
            notices.append('Сводка кабинета недоступна. Показаны только заказы бота.')
        else:
            remote_only=remote_only_tasks(active,running)
            occupied=len(running)+len(remote_only)
            full=occupied>=limit
            rows.extend([('Занято всего',occupied),('Свободно по лимиту',max(0,limit-occupied))])
            if remote_only:
                rows.append(('Другие задачи кабинета',len(remote_only)))
        rows.extend([('Занято заказами бота',len(running)),('Ожидают запуска',counts.get('queued',0))])
        if counts.get('reconcile'):
            rows.append(('На сверке',counts['reconcile']))
        if paused:
            notices.append('Пауза удерживает новые заказы в очереди.')
        cabinet_name=getattr(self,'cabinet_name','')
        rich,plain=screen('▥ Живая очередь',rows,subtitle=cabinet_name)
        if notices:
            rich+='<blockquote>'+'<br>'.join(h(notice) for notice in notices)+'</blockquote>'
            plain+='\n\n'+'\n'.join(h(notice) for notice in notices)
        busy_accounts={}
        buttons=[[('↻ Обновить',f'adm:liveq:{page}','primary')]]
        for r in visible:
            st=r['state']
            if st=='running':
                try:snap=json.loads(r['snapshot_json'] or '{}')
                except (TypeError,ValueError):snap={}
                started=r['execution_started_at'] or 0
                preparing=snapshot_preparing(snap)
                if preparing:
                    stage='Подготовка'
                elif r['kind'] in PUBLICATION_TASK_KINDS and snapshot_publication_started(snap):
                    stage='Лайки' if r['kind']=='commentlike' else 'Публикации'
                else:
                    stage='В работе'
                if started:
                    stage+=f' · {max(0,(ts-started)//60)} мин'
            elif st=='queued':
                fire=r['fire_at'] or 0
                code=r['error_code']
                if fire>ts:stage='Запланирован на '+self.format_date(fire)
                elif code and code!='external_pool_unknown':
                    stage=ERROR_LABELS.get(code,'Требуется проверка заказа.')
                elif not self.db.proxy_can_launch(r['user_id'],self.cfg.owner_id):
                    stage='Исчерпан лимит прокси-трафика'
                elif (cap:=self.db.user_active_limit(r['user_id'],self.cfg.owner_id)) and self.db.user_active_orders(r['user_id'])>=cap:
                    stage=f'Ждёт места у трафера · лимит {cap}'
                else:
                    try:account_ids=payload_account_ids(json.loads(r['payload_json']))
                    except (TypeError,ValueError):account_ids=[]
                    user_id=r['user_id']
                    if user_id not in busy_accounts:
                        busy_accounts[user_id],_=self.db._task_accounts(exclude_user_id=user_id)
                    reserved=busy_accounts[user_id]
                    if reserved.intersection(account_ids):stage='Ждёт освобождения аккаунтов'
                    elif blocked_notice:stage=blocked_notice
                    elif full:stage='Ждёт свободного слота'
                    else:stage='В очереди'
            else:
                stage=state_label(st)
                if r['error_code']:stage+=' · '+ERROR_LABELS.get(r['error_code'],'Требуется проверка заказа.')
            who=self._member_label(r['user_id'])
            name=str(r['display_name'] or r['kind'] or r['task_id'])[:28]
            label=f'{state_symbol(st)} {who[:18]} · {name}'
            rich+=f'<p><b>{h(label)}</b><br>{h(stage)}</p>'
            plain+=f'\n\n<b>{h(label)}</b>\n{h(stage)}'
            buttons.append([(f'{state_symbol(st)} {who[:14]} · {name[:20]}',f'adm:job:{r["task_id"]}',None)])
        if not visible:
            rich+='<p>У бота сейчас нет активных или отложенных заказов.</p>'
            plain+='\n\nУ бота сейчас нет активных или отложенных заказов.'
        buttons.append(pagination('adm:liveq:',page,total>(page+1)*size))
        buttons.append([('▷ Снять паузу' if paused else 'Ⅱ Пауза очереди','adm:lqpause:'+('off' if paused else 'on'),'success' if paused else 'danger'),
                        ('↶ Панель','admin',None)])
        buttons.insert(1,[('Лимит одновременных заказов','adm:parallel',None)])
        buttons.insert(2,[('Требуют внимания','adm:attention',None),('Проверить запуск','adm:readiness',None)])
        buttons.insert(3,[('Лимиты объёма','adm:volume',None)])
        await self.tg.rich(uid,rich,plain,keyboard(*buttons))

    async def admin_users(self,uid:int,status:str='all',page:int=0,search:str=''):
        if not self.owner(uid):return
        if status not in ('all','active','expired','blocked') or page<0 or page>100000:return
        if search=='__saved__':search=self.db.preferences(uid).get('admin_search','')
        users,total=self.db.members(page*10,10,status,search)
        if page and page*10>=total:
            page=max(0,(total-1)//10)
            users,total=self.db.members(page*10,10,status,search)
        first=page*10+1 if users else 0
        out=f'<b>◇ Траферы</b> · {first}–{min(total,(page+1)*10)} / {total}\n'
        if search:out+='⌕ Поиск: <code>'+h(search[:70])+'</code>\n'
        out+='\n'
        actions=[]
        source = 'search' if search else status
        mode = 'adm:result:' if search else f'adm:users:{status}:'
        for user in users:
            name=_label(user)
            status_label=members_status(user,self.cfg.owner_id)
            marker={'Активен':'✓','Заблокирован':'■','Главный администратор':'▣'}.get(status_label,'○')
            out+=f'{marker} <code>{user["user_id"]}</code> · {h(name)}\n'
            actions.append([(f'{marker} {name[:25]} · {status_label}',
                             f'adm:u:{user["user_id"]}:{source}:{page}',None)])
        if not users:out+='Ничего не найдено.\n'
        if not search:
            filters=[('▤ Все','all'),('✓ Активные','active'),('○ Без подписки','expired'),('■ Блок','blocked')]
            tabs=[(label,f'adm:users:{key}:0','primary' if status==key else None) for label,key in filters]
            actions[0:0]=[tabs[:2],tabs[2:]]
        self.admin_user_list_routes[uid] = mode+str(page)
        actions.append(pagination(mode,page,(page+1)*10<total))
        actions.extend([[('⌕ Поиск','adm:search',None),('＋ Новый доступ','adm:pick:grant','success')],
                        [('↶ Панель владельца','admin',None)]])
        await self.say(uid,out[:3980],keyboard(*actions))

    def _member_access_sections(self, target: int, u: dict):
        tid = str(target)
        daily_limit = u['daily_limit'] if u['daily_limit'] is not None else self.cfg.max_tasks_per_day
        open_limit = u['open_limit'] if u['open_limit'] is not None else self.cfg.max_open_tasks
        can_photos = bool(self.db.can_use_photos(target)) if hasattr(self.db, 'can_use_photos') else False
        access_rows=[
          [('＋ 1 день','adm:edit:extend:'+tid+':1','success'),('＋ 3 дня','adm:edit:extend:'+tid+':3','success')],
          [('＋ 7 дней','adm:edit:extend:'+tid+':7','success'),('＋ 30 дней','adm:edit:extend:'+tid+':30','success')],
          [('＋ Свой срок','adm:edit:extend:'+tid+':custom','primary'),('◷ Установить срок','adm:edit:replace:'+tid+':custom',None)],
          [('◷ Подписки','adm:usubs:'+tid,None),('× Отозвать срок','adm:edit:revoke:'+tid,'danger')],
        ]
        policy_rows=[
          [('▤ Лимит в сутки','adm:edit:limit_daily:'+tid+':custom',None),('▤ Лимит очереди','adm:edit:limit_open:'+tid+':custom',None)],
          [('Лимит одновременных заказов','adm:edit:limit_active:'+tid+':custom',None)],
          [('▧ Запретить фото' if can_photos else '✓ Разрешить фото',f'adm:toggle_photo:{tid}','danger' if can_photos else 'success')],
          [(( '✓ Разблокировать' if u['blocked'] else '■ Заблокировать'),
              'adm:edit:'+('unblock' if u['blocked'] else 'block')+':'+tid,'success' if u['blocked'] else 'danger')],
        ]
        policy=[('Лимит в сутки',daily_limit or 'Без лимита'),('Лимит очереди',open_limit or 'Без лимита'),
                ('Одновременно',self.db.user_active_limit(target,self.cfg.owner_id) or 'До лимита кабинета'),
                ('Фото в комментариях','Включены' if can_photos else 'Запрещены')]
        return ('Подписка', access_rows, [('Установить срок', 'От сегодняшнего дня')]), (
            'Лимиты и права', policy_rows, policy,
        )

    def _pool_credit_row(self,target,route='edit'):
        if self.owner(target) or self.db.proxy_mode_for(target)!='shared':return []
        balance=_gb(self.db.proxy_overview(target)['credit'])
        return [(f'✎ Общий пул · {balance} · Изменить',f'adm:{route}:proxy_credit:{target}:custom',None)]

    async def admin_user_access(self, uid: int, target: int, *, hub_return: str | None = None):
        if not self.owner(uid) or target == uid:
            return
        member = self.db.user_summary(target)
        if not member:
            return await self.say(uid, 'Траффер не найден.')
        prefs = self.db.preferences(uid)
        destination = prefs.get('hub_member_access')
        if self.cfg.hub_mode and isinstance(hub_return, str) and re.fullmatch(
            r'adm_wr:[0-9]{1,10}(?::(?:pg|team):[0-9]{1,7})?', hub_return,
        ):
            destination = [target, 'hub:worker-access:' + hub_return.removeprefix('adm_wr:')]
            prefs['hub_member_access'] = destination
            self.db.set_preferences(uid, prefs)
        back = ('‹ К доступам и лимитам', destination[1], None) if (
            self.cfg.hub_mode and isinstance(destination, list) and len(destination) == 2
            and destination[0] == target and isinstance(destination[1], str)
            and re.fullmatch(r'hub:worker-access:[0-9]{1,10}(?::(?:pg|team):[0-9]{1,7})?', destination[1])
        ) else ('↶ Карточка траффера', f'adm:u:{target}', None)
        access, limits = self._member_access_sections(target, member)
        values = [('Статус', members_status(member, self.cfg.owner_id)),
                  ('Подписка до', self.format_date(member['expires_at'])), *limits[2]]
        rich, plain = screen('◈ Подписка и лимиты заказов', values, subtitle=_label(member))
        rows = [[(label, route.replace('adm:edit:', 'adm:ae:', 1)
                  .replace('adm:toggle_photo:', 'adm:aphoto:', 1), style)
                 for label, route, style in row] for row in [*access[1], *limits[1]]]
        rows.append(self._pool_credit_row(target,'ae'))
        if hasattr(self, 'proxy_import_policy'):
            rows.append([('Личные прокси и импорт', f'ws:proxy-policy:{target}', None)])
        await self.tg.rich(uid, rich, plain, keyboard(*rows, [back]))

    async def admin_user(self,uid:int,target:int,*,hub_return:str|None=None):
        if not self.owner(uid):return
        u=self.db.user_summary(target)
        if not u:return await self.say(uid,'Трафер не найден. Можешь выдать доступ по Telegram ID.')
        active=u['task_states']
        name=u.get('full_name')
        handle='@'+u['username'] if u.get('username') else ''
        identity=' · '.join(value for value in (name,handle) if value) or '—'
        is_owner=target==self.cfg.owner_id
        values=[('Статус',members_status(u,self.cfg.owner_id)),
                ('Аккаунты',number(u['accounts_total'])),
                ('В работе / в очереди',f'{number(sum(active.get(k,0) for k in ACTIVE_STATES))} / {number(active.get("queued",0))}')]
        if not is_owner:values.insert(1,('Подписка до',self.format_date(u['expires_at'])))
        title='◇ Карточка владельца' if is_owner else '◇ Карточка трафера'
        rich,plain=screen(title,values,subtitle=identity)
        if not is_owner and not u['accounts_total']:
            rich+='<blockquote>Пул пуст. Синхронизируй отдельную папку трафера.</blockquote>'
            plain+='\n\nПул пуст. Синхронизируй отдельную папку трафера.'
        tid=str(target)
        main=[
            [('▣ Заказы','adm:utasks:'+tid+':0',None),('◇ Аккаунты','adm:uaccounts:'+tid,None)],
            self._pool_credit_row(target),
            [('Расход и лимит трафика','traffic:member:'+tid,None)],
        ]
        if self.cfg.hub_mode and not is_owner:
            main.insert(0, [('◈ Тип доступа', 'hub:worker-type:'+tid, 'primary')])
        if not is_owner and hasattr(self,'proxy_import_policy'):
            main.append([('Личные прокси и импорт','ws:proxy-policy:'+tid,None)])
        pool_rows=[
          [('↑ Импорт себе' if is_owner else '↑ Импорт аккаунтов этому траферу','acctimp:start:'+tid,'success')],
          [('▤ Синхронизировать с папкой','adm:foldersync:'+tid,'primary')],
          [('＋ Назначить аккаунт','adm:edit:assign:'+tid+':custom',None),('− Отвязать','adm:edit:unassign:'+tid+':custom','danger')],
          [('＋ Выдать свободные аккаунты','adm:edit:assign_batch:'+tid+':custom',None)],
        ]
        if not is_owner and u['accounts_total']:
            pool_rows.insert(1,[('▤ Собрать личную папку','adm:fsrepair:'+tid,'primary')])
        if not is_owner and not u['accounts_total']:
            main.append(pool_rows.pop(1))
        metadata=[('Telegram ID',target),('Заказов всего',number(u['tasks_total'])),
                  ('Последняя активность',self.format_date(u.get('last_seen',0)))]
        groups=[('Аккаунты и пул',pool_rows,[])]
        if not is_owner:
            access, limits = self._member_access_sections(target, u)
            groups.insert(0, access)
            groups.append(limits)
        groups.append(('Сведения о трафере' if not is_owner else 'Сведения о владельце',[],metadata))
        for label,buttons,details in groups:
            content=rich_table(('Показатель','Значение'),details) if details else ''
            rich+=disclosure(label,content+''.join(button_row(*row) for row in buttons))
            if details:
                plain+='\n\n<b>'+h(label)+'</b>\n'+'\n'.join(f'{h(k)} · {h(v)}' for k,v in details)
        if hub_return and self.cfg.hub_mode and re.fullmatch(r'adm_w:\d+(?::pg:\d+)?',hub_return):
            back=('‹ К карточке траффера','hub:worker:'+hub_return.removeprefix('adm_w:'),None)
        else:
            back=('↶ К списку трафферов',self.admin_user_list_routes.get(uid,'adm:users:all:0'),None)
        nav=[back,('▣ Панель TikTok','admin',None)]
        compact=keyboard(*main,nav)
        full=keyboard(*main,*(row for _,buttons,_ in groups for row in buttons),nav)
        if not is_owner:
            username=u.get('username') or ''
            url='https://t.me/'+username if re.fullmatch(r'[A-Za-z0-9_]{1,32}',username) else 'tg://user?id='+tid
            for markup in (compact,full):
                markup['inline_keyboard'].insert(-1,[{'text':'Написать в Telegram','url':url}])
        if isinstance(self.tg,Telegram):
            await self.tg.rich(uid,rich,plain,compact,fallback_keyboard=full)
        else:
            await self.tg.rich(uid,rich,plain,full)

    async def admin_user_accounts(self,uid:int,target:int,page:int=0):
        if not self.owner(uid):return
        ids=self.db.account_ids(target)
        size=10
        page=max(0,min(page,(len(ids)-1)//size))
        visible=ids[page*size:(page+1)*size]
        account_error=''
        try:accounts=await self.assigned_accounts(visible)
        except ApiError as exc:
            accounts={}
            account_error=safe_api_error(exc.code)
        rows=[]
        lines=[]
        for aid in visible:
            if not ACC.fullmatch(aid):continue
            item=accounts.get(aid)
            profile=(item or {}).get('profile') or {}
            name=profile.get('username')
            label='@'+name if isinstance(name,str) and re.fullmatch(r'[A-Za-z0-9_.]{1,32}',name) else aid
            status='○ Данные недоступны' if account_error else ACCOUNT_STATUS[session_state(item)]
            rows.append([(f'{status[0]} {label[:35]}','account:'+aid,None)])
            lines.append('├ '+h(label)+' · '+h(status)+'\n   <code>'+h(aid)+'</code>')
        rows.extend([pagination(f'adm:uaccounts:{target}:',page,len(ids)>(page+1)*size),
                     [('▥ Сводка пула',f'adm:pool:{target}','primary'),('⇩ CSV пула',f'ac:export:{target}',None)],
                     [('✓ Проверить сессии',f'check_pool:{target}','primary')] if ids else [],
                     [('↑ Импорт аккаунтов этому траферу',f'acctimp:start:{target}','success'),
                      ('▤ Последний импорт',f'acctimp:last:{target}',None)],
                     [('▤ Собрать личную папку',f'adm:fsrepair:{target}','primary')]
                     if ids and not self.owner(target) else [],
                     [('▤ Синхронизировать с папкой',f'adm:foldersync:{target}','primary')],
                     [('＋ Назначить по ID',f'adm:edit:assign:{target}:custom',None),
                      ('− Отвязать по ID',f'adm:edit:unassign:{target}:custom',None)],
                     [('↶ Панель','admin',None)] if target==uid else [('↶ Трафер',f'adm:u:{target}',None)]])
        title='Мой пул' if target==uid else 'Аккаунты трафера'
        text=f'<b>◇ {title}</b> · <code>{target}</code>\nВсего · <code>{number(len(ids))}</code> · стр. {page+1}\n\n'
        if not self.owner(target):
            folder=self.db.member_import_folder(target)
            text+=f'Личная папка · <code>{h(folder)}</code>\n\n' if folder else 'Личная папка · не настроена\n\n'
        text+='\n'.join(lines) if lines else 'Нет назначенных аккаунтов.'
        if account_error:text+='\n\n'+h(account_error)
        await self.say(uid,text,self.owner_keyboard(*rows))

    async def admin_jobs(self,uid:int,page:int=0,state:str='all',target:int|None=None):
        if not self.owner(uid):return
        if page<0 or page>100000 or state not in TEAM_ORDER_STATES:return
        jobs,total=self.db.admin_tasks(page*10,10,target,state)
        if page and page*10>=total:
            page=max(0,(total-1)//10)
            jobs,total=self.db.admin_tasks(page*10,10,target,state)
        title='▣ Заказы команды' if target is None else '▣ Заказы трафера'
        subtitle=f'{page*10+1}–{min(total,(page+1)*10)} из {number(total)}' if jobs else ''
        if target is not None:
            subtitle=' · '.join(value for value in (self._member_label(target),subtitle) if value)
        if state!='all':
            subtitle=' · '.join(value for value in (state_label(state),subtitle) if value)
        rich,plain=screen(title,subtitle=subtitle)
        route=f'adm:utasks:{target}:' if target is not None else 'adm:jobs:'
        prefix=route+state+':'
        self.admin_jobs_return=prefix+str(page)
        tabs=[(label,f'{route}{key}:0','primary' if state==key else None) for label,key in TEAM_ORDER_FILTERS]
        taps=[tabs[index:index+3] for index in range(0,len(tabs),3)]
        members=[('Траферы по числу заказов',f'adm:jobmembers:{state}:0',None)]
        if target is not None:
            members.append(('Все траферы',f'adm:jobs:{state}:0',None))
        rich+=button_row(*members)
        rich+=disclosure('Фильтр по статусу',''.join(button_row(*row) for row in taps),opened=not jobs)
        cards=[]
        for job in jobs:
            name=job['display_name'][:60]
            action='adm:job:'+job['task_id']
            status=task_status(job)
            kind=TASK_KIND_LABELS.get(job['kind'],'Заказ')
            author=self._member_label(job['user_id'])[:55] if target is None else ''
            context=' · '.join(filter(None,(author,self.format_date(job['created_at']))))
            snapshot=json.loads(job.get('snapshot_json') or '{}')
            progress='Обработано '+task_progress(snapshot) if type(snapshot.get('done')) is int else ''
            item,text=order_entry(name,action,status,kind,progress,context)
            rich+=item
            plain+=text
            cards.append([('Открыть · '+name[:45],action,None)])
        if not jobs:
            empty='Заказов с этим статусом пока нет.' if state!='all' else 'Заказов пока нет.'
            rich+='<p>'+h(empty)+'</p>'
            plain+='\n\n'+empty
        nav=[pagination(prefix,page,(page+1)*10<total),
             [('↶ К траферу','adm:u:'+str(target),None)] if target is not None else
             [('↶ Все задачи','tasks',None),('↶ Панель владельца','admin',None)]]
        full=keyboard(members,*taps,*cards,*nav)
        if isinstance(self.tg,Telegram):
            await self.tg.rich(uid,rich,plain,keyboard(*nav),fallback_keyboard=full)
        else:
            await self.tg.rich(uid,rich,plain,full)

    async def admin_order_members(self,uid:int,state:str,page:int)->None:
        if not self.owner(uid) or state not in TEAM_ORDER_STATES or not 0<=page<=100000:return
        size=8
        ranked=self.db.order_member_ranking(uid,state,size+1,page*size)
        if page and not ranked:
            return await self.admin_order_members(uid,state,0)
        subtitle='Все заказы' if state=='all' else 'Статус · '+state_label(state)
        rich,plain=screen('Траферы по числу заказов',subtitle=subtitle,
            caption='Выбери трафера, чтобы открыть его заказы.' if ranked else 'Заказов траферов с этим фильтром пока нет.')
        rows=[]
        for item in ranked[:size]:
            target=item['user_id']
            name=self._member_label(target)[:36]
            rows.append([(f'{name} · {number(item["orders"])}',f'adm:utasks:{target}:{state}:0',None)])
        await self.tg.rich(uid,rich,plain,keyboard(*rows,pagination(f'adm:jobmembers:{state}:',page,len(ranked)>size),
                                        [('↶ Все заказы',f'adm:jobs:{state}:0',None)]))

    async def admin_job(self,uid:int,job_id:str):
        if not self.owner(uid):return
        t=self.db.task(job_id)
        if not t:return await self.say(uid,'Заказ не найден.')
        await self.live_cards.open(uid,t,self.render_admin_job(t),admin=True)

    @staticmethod
    def can_verify_order(task:dict)->bool:
        return (bool(task['upstream_id']) and task['kind']=='publish'
                and task['state'] in ('running','paused','completed','stopped'))

    async def admin_refresh_job(self,uid:int,tid:str)->None:
        if not self.owner(uid):return
        job=self.db.task(tid)
        if job and job['upstream_id'] and job['state']!='reconcile':
            self.save_verified_snapshot(job,await self.api.task(job['upstream_id']))
        await self.admin_job(uid,tid)

    def render_admin_job(self,t:dict)->tuple[str,str,dict]:
        job_id=t['task_id']
        kind=MODES.get(t['kind'],('Импорт аккаунтов' if t['kind']=='import' else t['kind'],))[0]
        card_options={'timezone_name':self.cfg.timezone_name,'queue_paused':t['state']=='queued' and not self.dispatch_active(),
                      'compact':True,'video_count':self.order_card_video_count(t)}
        execution_id=public_system_text(t['upstream_id'] or '—')
        text=(task_view(t,**card_options)+'\n\n<b>◇ Сведения о заказе</b>\n'
              f'├ Трафер: <code>{t["user_id"]}</code>\n'
              f'├ Тип: {h(kind)}\n'
              f'├ Создан: {h(self.format_date(t["created_at"]))}\n'
              f'└ ID выполнения · <code>{h(execution_id)}</code>')
        rows=[self.collected_reply_button(self.cfg.owner_id,t)]
        preflight=json.loads(t.get('preflight_json') or '{}')
        payload=json.loads(t.get('launch_payload_json') or t.get('payload_json') or '{}')
        if account_launch_rejected(t):
            route='ordercheck:view:'+job_id if self.owner(t['user_id']) else f'check_pool:{t["user_id"]}'
            rows.append([('Проверить сессии',route,'primary')])
            if self.owner(t['user_id']):
                extra_actions=[('Открыть аккаунты','accounts',None)]
                if self.is_reusable(t) and not self.mode_restricted(t['user_id'],task_order_mode(t['kind'],payload)):
                    extra_actions.append(('↻ Повторить заказ','repeat:'+job_id,None))
                rows.append(extra_actions)
        if t['kind'] in ORDERS_WITH_VIDEOS:
            rows.append([('Материалы заказа','order_materials:'+job_id,None)])
        if t['upstream_id'] and t['state']!='reconcile':
            rows.append([('▤ Результаты','entries:'+job_id,'primary'),('⇩ Экспорт','exports:'+job_id,None)])
            if t['kind'] in PUBLICATION_REPORT_KINDS:
                rows.append([('▥ Отчёт','adm:report:'+job_id,None)])
            if t['kind'] in ORDERS_WITH_VIDEOS:
                rows.append([('▷ Видео заказа','videos:'+job_id,None)])
            if t['kind']=='fetch':
                rows.append([('▥ Итоги сбора','collected:'+job_id,None)])
            if t['kind']!='import' and ACC.fullmatch(t['upstream_id']):
                rows.append([('◇ Аккаунты задания','task_accounts:'+t['upstream_id']+':0',None)])
        if t['state']=='queued':
            if (self.owner(t['user_id']) and not t.get('launch_payload_json')
                    and (t.get('account_pool_wait') or t.get('error_code')) in ('accounts_reserved','accounts_reserved_paused')):
                rows.append([('Выбрать другую папку','orderfolder:'+job_id,'primary')])
            rows.append([('× Отменить очередь','adm:jobedit:cancel:'+job_id,'danger')])
        if t.get('proxy_held'):
            rows.append([('Проверить лимит трафера','traffic:member:'+str(t['user_id']),None)])
        if t['state']=='reconcile':
            rows.append([('↻ Сверка заказа','adm:reconcile:'+job_id,'primary')])
        if t['state'] in ('running','paused') and t['upstream_id']:
            control=('Ⅱ Пауза','adm:control:pause:') if t['state']=='running' else ('▷ Продолжить','adm:control:resume:')
            rows.append([(control[0],control[1]+job_id,None),('■ Остановить','adm:jobedit:stop:'+job_id,'danger')])
        if self.can_verify_order(t):
            rows.append([('✓ Проверить статусы','adm:jobedit:verify:'+job_id,None)])
        if t['upstream_id']:
            rows.append([('↻ Обновить','adm:refresh:'+job_id,None)])
        if t['state'] in ('reconcile','failed') or t['state']=='queued' and t.get('error_code'):
            rows.append([('Требуют внимания','adm:attention',None)])
        rows.append([('◇ Трафер','adm:u:'+str(t['user_id']),None),
                     ('↶ Заказы',getattr(self,'admin_jobs_return','adm:jobs:all:0'),None)])
        rich=task_rich(t,(('Трафер',t['user_id']),('Тип',kind),('Создан',self.format_date(t['created_at'])),
                          ('ID выполнения',execution_id)),**card_options)
        snapshot=json.loads(t.get('snapshot_json') or '{}')
        diagnostics=[]
        for finding in self.db.proxy_findings(job_id):
            detail=PROXY_FINDINGS[finding['reason']]
            if finding['account_id']:
                detail+=f' · {finding["affected"]} акк. · пример {finding["account_id"]}'
            diagnostics.append(('Прокси · '+self.format_date(finding['observed_at']),detail))
        diagnostics.extend(execution_diagnostics(snapshot))
        launch=preflight.get('launch_diagnostic')
        if isinstance(launch,dict):
            for key,label in (('code','Код запуска'),('status','HTTP'),('request_id','ID запроса'),('message','Ответ сервера')):
                if detail:=diagnostic_value(str(launch.get(key) or ''),650):
                    diagnostics.append((label,detail))
        for item in preflight.get('reply_link_diagnostics',[])[:10]:
            reason=' · '.join(part for key in ('code','message') if (part:=diagnostic_value(item.get(key),150)))
            if reason:diagnostics.append((f'Строка {item["line"]}',reason))
        rich,text=diagnostic_section(rich,text,diagnostics)
        return rich,text,self.owner_keyboard(*rows)

    async def admin_report(self,uid:int,tid:str):
        if not self.owner(uid):return
        t=self.db.task(tid)
        if not t or not t['upstream_id'] or t['state']=='reconcile' or t['kind'] not in PUBLICATION_REPORT_KINDS:
            return await self.say(uid,'Отчёт о публикациях недоступен.',keyboard([('↶ Заказ','adm:job:'+tid,None)]))
        rows = [[('↻ Обновить отчёт','adm:report:'+tid,None)]]
        if self.can_prepare_report(t):
            rows.append([('▥ Подготовить отчёт','adm:jobedit:prepare_report:'+tid,'primary')])
        rows.append([('⇩ Экспорт','exports:'+tid,None),('↶ Заказ','adm:job:'+tid,None)])
        markup = keyboard(*rows)
        try:
            report=await self.api.publication(t['upstream_id'])
            rich,plain=report_view(t,report)
            rich,plain=diagnostic_section(rich,plain,report_diagnostics(report))
            preparation = report.get('preparation')
            if isinstance(preparation, dict):
                progress = f'{number(preparation.get("checked"))} / {number(preparation.get("total"))}'
                detail = f'Подготовка · {h(preparation.get("state"))} · {progress}'
                rich += f'<p>{detail}</p>'
                plain += f'\n\n{detail}'
            return await self.tg.rich(uid,rich,plain,markup)
        except ApiError as exc:
            message=('Подробный отчёт будет доступен после завершения заказа. Текущая статистика — в карточке.'
                     if exc.code=='job_running' else safe_api_error(exc.code))
            return await self.say(uid,message,markup)

    @staticmethod
    def can_prepare_report(task:dict)->bool:
        return (bool(task['upstream_id']) and task['kind'] in PUBLICATION_REPORT_KINDS
                and task['state'] in ('completed', 'stopped'))

    async def admin_history(self,uid:int,mode:str,target:int|None=None):
        if not self.owner(uid):return
        if mode in ('subs','usubs'):
            entries=self.db.subscriptions(target);text='<b>◷ Изменения подписок</b>\n\n'
            for v in entries:
                text+=(f'├ <code>{v["user_id"]}</code> · {h(v["action"])}'
                       f' {v["days"]:+d} дн.\n   {self.format_date(v["at"])} · администратор {v["actor_id"]}\n')
        elif mode=='audit':
            entries=self.db.audit_entries();text='<b>▧ Журнал администратора</b>\n\n'
            for v in entries:
                action=CABINET_AUDIT_LABELS.get(v['action']) or public_system_text(v['action'])
                target_text=public_system_text(v['target'])[:40]
                text+=f'├ {self.format_date(v["at"])} · <code>{v["user_id"]}</code>\n   {h(action)} / {h(target_text)}\n'
        else:return
        if not entries:text+='Записей пока нет.'
        await self.say(uid,text[:3950],keyboard([('↶ Трафер','adm:u:'+str(target),None)] if target is not None else [('↶ Панель','admin',None)]))

    async def admin_export(self,uid:int,kind:str):
        if not self.owner(uid) or kind not in ('members','jobs','subscriptions'):return
        stream=io.StringIO();writer=SafeCsvWriter(stream)
        if kind=='members':
            writer.writerow(['user_id','username','full_name','first_seen_utc','last_seen_utc','expires_utc','blocked','accounts','tasks','daily_limit','open_limit'])
            for r in self.db.conn.execute('SELECT user_id FROM users ORDER BY user_id'):
                u=self.db.user_summary(r['user_id'])
                writer.writerow([u['user_id'],u['username'],u['full_name'],_dt(u['first_seen']),_dt(u['last_seen']),_dt(u['expires_at']),u['blocked'],u['accounts_total'],u['tasks_total'],u['daily_limit'],u['open_limit']])
        elif kind=='jobs':
            writer.writerow(['task_id','user_id','name','kind','state','execution_id','created_utc','updated_utc','error_code'])
            for r in self.db.conn.execute('SELECT task_id,user_id,display_name,kind,state,upstream_id,created_at,updated_at,error_code FROM tasks ORDER BY created_at DESC'):
                writer.writerow([r['task_id'],r['user_id'],r['display_name'],r['kind'],r['state'],public_system_text(r['upstream_id'] or ''),
                                 _dt(r['created_at']),_dt(r['updated_at']),public_system_text(r['error_code'])])
        else:
            writer.writerow(['user_id','actor_id','action','days','previous_expires','new_expires','at'])
            for r in self.db.conn.execute('SELECT * FROM subscription_events ORDER BY event_id DESC'):
                writer.writerow([r['user_id'],r['actor_id'],r['action'],r['days'],_dt(r['previous_expires']),_dt(r['new_expires']),_dt(r['at'])])
        data=('\ufeff'+stream.getvalue()).encode('utf-8')
        if len(data)>18*1024*1024:return await self.say(uid,'Отчёт слишком большой. Сделай экспорт через SQLite на сервере.')
        await self.tg.attachment(uid,data,f'proxima_{kind}.csv','Экспорт владельца · CSV')
        self.db.log(uid,'export_'+kind)

    async def admin_edit(self,uid:int,action:str,target:int,value:str='custom',*,return_access:bool=False):
        if not self.owner(uid):return
        if target<=0 or (target==self.cfg.owner_id and action not in ('assign','unassign','assign_batch')):
            return await self.say(uid,'Главного администратора изменить нельзя.')
        if action not in ACCESS_ACTIONS:return
        label,style=ACCESS_ACTIONS[action]
        draft_data = {'action': action, 'target': target, 'return_access': return_access}
        if action=='proxy_credit':
            if not self.db.user(target) or self.db.proxy_mode_for(target)!='shared':return
            draft_data['before']=self.db.proxy_overview(target)['credit']
        else:
            self.db.register(target)
        if value=='custom':
            self.db.save_draft(uid,'admin_edit','input',draft_data)
            prompts={'extend':'Введи количество дней, которое нужно ДОБАВИТЬ (1–36500).',
                     'replace':'Введи срок в днях ОТ СЕГОДНЯ (1–36500).',
                     'assign':'Введи ID существующего аккаунта из API.',
                     'assign_batch':'Сколько свободных аккаунтов с активной сессией назначить? От 1 до 300.',
                     'unassign':'Введи ID аккаунта, который нужно отвязать.',
                     'limit_daily':'Лимит задач в сутки (0 — без лимита).',
                     'limit_open':'Лимит заказов в очереди (0 — без лимита).',
                     'limit_active':'Введи число от 1 до 5. Введи «общий», чтобы использовать настройку кабинета, или 0 для доступа до лимита кабинета.'}
            if action=='proxy_credit':
                prompts[action]=(f'Сейчас · <b>{_gb(draft_data["before"])}</b>\n'
                                 'Введи новый остаток в ГБ, например 2 или 2,5. Чтобы обнулить, отправь 0.')
            return await self.say(uid,f'<b>{h(label)}</b>\nТрафер · <code>{target}</code>\n\n'+prompts.get(action,'Введи значение.'),
                                  keyboard([('↶ Отмена','adm:discard',None)]))
        try:
            val=self._validate_edit(action,value)
        except ValueError as exc:return await self.say(uid,'Ошибка ввода: '+h(exc))
        nonce=secrets.token_hex(6)
        self.db.save_draft(uid,'admin_edit','confirm',{**draft_data,'value':val,'nonce':nonce})
        value_label=days_label(val) if action in ('extend','replace') else str(val) if val is not None else ''
        if action=='limit_active' and val is None:value_label='По настройке кабинета'
        text=f'<b>{h(label)}</b>\n\n├ Трафер · <code>{target}</code>'
        if action=='proxy_credit':
            before=draft_data['before']
            if (name:=self._member_label(target))!=str(target):text+=' · '+h(name)
            value_label=f'{_gb(before)} → {_gb(val)}'
            label,style=('Списать '+_gb(before-val),'danger') if val<before else ('Установить '+_gb(val),'success')
        if value_label:text+='\n└ Значение · <code>'+h(value_label)+'</code>'
        return await self.say(uid,text,keyboard([(label,'adm:apply:'+nonce,style)],
                                                [('↶ Отмена','adm:discard',None)]))

    @staticmethod
    def _validate_edit(action:str,value:str):
        if action=='proxy_credit':
            if not re.fullmatch(r'[0-9]{1,6}([.,][0-9]{1,3})?',value):
                raise ValueError('Введи остаток в ГБ от 0, до трёх знаков после запятой.')
            return int(Decimal(value.replace(',','.'))*GB)
        if action=='limit_active':
            if value.casefold()=='общий':return None
            if re.fullmatch('[0-5]',value):return int(value)
            raise ValueError('Укажи число от 0 до 5 или «общий».')
        if action in ('extend','replace','limit_daily','limit_open'):
            try:x=int(value)
            except (TypeError,ValueError):raise ValueError('Требуется целое число') from None
            if (action in ('extend','replace') and not 1<=x<=36500) or (action.startswith('limit_') and not 0<=x<=100000):
                raise ValueError('Число вне допустимого диапазона')
            return x
        if action in ('assign','unassign'):
            if not ACC.fullmatch(str(value)):raise ValueError('Некорректный ID аккаунта')
            return str(value)
        if action=='assign_batch':
            if not re.fullmatch(r'[0-9]{1,3}',value) or not 1<=int(value)<=300:
                raise ValueError('Укажи от 1 до 300 аккаунтов.')
            return int(value)
        if action in ('revoke','block','unblock'):return ''
        raise ValueError('Неизвестная операция')

    async def admin_input(self,uid:int,text:str)->bool:
        d=self.db.draft(uid)
        if not d or not self.owner(uid):return False
        if d['mode']=='admin_volume' and d['step'] in VOLUME_RULES:
            key=d['step']
            rule=VOLUME_RULES[key]
            text=text.strip()
            if not re.fullmatch(r'[0-9]{1,6}',text) or not rule.minimum<=int(text)<=rule.maximum:
                await self.admin_volume_field(uid,key,error=f'Допустимо от {rule.minimum} до {rule.maximum}.')
            else:
                self.db.set_order_volume_cap(uid,key,int(text))
                await self.admin_volume(uid,VOLUME_GROUP_BY_KEY[key],notice='Лимит сохранён.')
            return True
        if d['mode']=='admin_reconcile' and d['step']=='bind':
            await self.admin_bind_reconciliation(uid,d['data']['task_id'],text.strip())
            return True
        if d['mode']=='admin_search':
            if not 1<=len(text.strip())<=70:return await self.say(uid,'Введи ID, имя или username (1–70 символов).') or True
            prefs=self.db.preferences(uid);prefs['admin_search']=text.strip()
            self.db.set_preferences(uid,prefs);self.db.clear_draft(uid)
            await self.admin_users(uid,search=text.strip());return True
        if d['mode']=='admin_pick':
            value=text.strip()
            if not valid_member_id(value):
                await self.say(uid,'Проверь Telegram ID в заявке на вход или карточке трафера.');return True
            self.db.clear_draft(uid)
            await self.admin_edit(uid,'extend',int(value),'custom');return True
        if d['mode']=='admin_edit':
            if d['step']=='input':
                await self.admin_edit(uid,d['data']['action'],int(d['data']['target']),text.strip(),
                                      return_access=d['data'].get('return_access') is True)
                return True
            if d['step']=='confirm':
                await self.say(uid,'Параметры готовы. Подтверди кнопкой либо /cancel.');return True
        return False

    async def admin_apply(self,uid:int,nonce:str):
        if not self.owner(uid):return
        d=self.db.draft(uid)
        if not d or d['mode']!='admin_edit' or d['step']!='confirm' or d['data'].get('nonce')!=nonce:return
        if now()-d['updated_at']>600:
            self.db.clear_draft(uid)
            return await self.say(uid,'Подтверждение устарело. Начни заново.')
        data=d['data'];action=data['action'];target=int(data['target']);val=data['value']
        # Consume before mutating to prevent double action on duplicate callbacks.
        self.db.clear_draft(uid)
        if target==self.cfg.owner_id and action not in ('assign','unassign','assign_batch'):return
        pool_check=[]
        try:
            if action in ('extend','replace','revoke','block','unblock'):
                expiry=self.db.modify_access(target,uid,action,int(val or 0))
                message='✓ Доступ изменён. Новый срок: <code>'+h(self.format_date(expiry))+'</code>.'
            elif action=='proxy_credit':
                before=data['before']
                if val>before:
                    capacity,_=await self.shared_proxy_stock(verified=True)
                    if capacity is None or not getattr(self,'cabinet_dispatch_allowed',lambda:True)():
                        raise ValueError('Не удалось проверить общий запас прокси.')
                with self.db._write_transaction():
                    if (not self.db.user(target) or self.db.proxy_mode_for(target)!='shared'
                            or self.db.proxy_overview(target)['credit']!=before):
                        raise ValueError('Остаток или источник прокси изменился. Открой карточку заново.')
                    if val>before:
                        free=max(0,capacity-self.db.outstanding_proxy_credit()-self.proxy_waiting_totals()[0])
                        if val-before>free:raise ValueError('В общем пуле свободно только '+_gb(free)+'.')
                    self.db.conn.execute('''INSERT INTO proxy_traffic_wallets(user_id,balance) VALUES (?,?)
                        ON CONFLICT(user_id) DO UPDATE SET balance=excluded.balance''',(target,val))
                    self.db.log(uid,action,f'{target} · {_gb(before)} → {_gb(val)}')
                message=f'✓ Общий пул · {h(self._member_label(target))}\n{_gb(before)} → <b>{_gb(val)}</b>'
            elif action in ('limit_daily','limit_open','limit_active'):
                self.db.change_limit(target,uid,action.removeprefix('limit_'),val)
                message='✓ Лимит сохранён.'
            elif action in ('assign','unassign'):
                if action=='assign':
                    message=await self.assign_account(target,val)
                else:
                    message='✓ Отвязано.' if self.db.unassign(target,val) else 'Привязка не найдена.'
                self.db.log(uid,action+'_account',str(target)+':'+val)
            elif action=='assign_batch':
                count=await self.assign_batch(target,val)
                self.db.log(uid,'assign_batch',f'{target}:{count}')
                message=f'✓ Выдано свободных активных аккаунтов · <code>{count} / {val}</code>.'
                if target!=self.cfg.owner_id:
                    message+='\nПеред запуском сверь, что назначены все аккаунты отдельной папки.'
                    pool_check=[('Сверить пул','adm:foldersync:'+str(target),'primary')]
            else:return
            subscription_notice = None
            if action in ('extend', 'replace', 'revoke', 'block', 'unblock'):
                if action in ('extend', 'replace', 'unblock'):
                    text, markup = self.subscription_notice(target)
                else:
                    title = "Подписка отключена" if action == "revoke" else "Доступ к TikTok ограничен"
                    text = f"<b>{title}</b>\n\nПодробности доступны в разделе «Подписка»."
                    markup = keyboard([('Моя подписка', getattr(self, 'notification_access_route', 'access'), None)])
                outbox = getattr(self, 'notification_outbox', None)
                if outbox is not None:
                    event = self.db.subscriptions(target, limit=1)[0]
                    outbox.enqueue(
                        f"access-state:{self.notification_workspace}:{target}:{event['event_id']}",
                        target, "access", "Состояние подписки изменилось",
                        text=text, markup=markup, workspace=self.notification_workspace,
                    )
                else:
                    subscription_notice = text, markup
            destination = ('‹ К подписке и лимитам', f'adm:uaccess:{target}', 'primary') if (
                data.get('return_access') is True
            ) else ('◇ Карточка участника', f'adm:u:{target}', 'primary')
            await self.say(uid, message, keyboard(
                pool_check,
                [destination,
                 ('◇ Аккаунты', f'adm:uaccounts:{target}', None)]))
            if subscription_notice is not None:
                try:
                    await self.say(target, *subscription_notice)
                except TelegramError:
                    pass
        except ApiError as exc:await self.say(uid,'Операция не подтверждена API: '+safe_api_error(exc.code))
        except (ValueError,PermissionError) as exc:await self.say(uid,'Не выполнено: '+h(exc))

    async def assign_batch(self,target:int,limit:int)->int:
        used={row[0] for row in self.db.conn.execute('SELECT account_id FROM accounts')}
        existing=set(self.db.account_ids(target))
        existing_folders:set[str]=set()
        seen=set()
        candidates:list[tuple[str,str]]=[]
        bucket_counts:dict[str,int]={}
        offset=0
        while True:
            page=await self.api.call('GET','/v1/accounts',params={'status':'active','offset':offset,'limit':200})
            accounts=page.get('accounts')
            if not isinstance(accounts,list):raise ApiError('invalid_response')
            page_ids={item.get('accountId') for item in accounts if isinstance(item,dict)
                      and isinstance(item.get('accountId'),str)}
            if not page_ids-seen:break
            for item in accounts:
                if not isinstance(item,dict):continue
                aid=item.get('accountId')
                if not isinstance(aid,str) or not ACC.fullmatch(aid):
                    continue
                raw_fid=str(item.get('folderId') or '').strip()
                fid=raw_fid if ACCOUNT_FOLDER_ID.fullmatch(raw_fid) else ''
                if aid in existing:
                    existing_folders.add(fid)
                    continue
                if item.get('status')!='active':
                    continue
                if aid not in used and aid not in seen:
                    candidates.append((aid,fid))
                    used.add(aid)
                    bucket_counts[fid]=bucket_counts.get(fid,0)+1
            seen.update(page_ids)
            if not existing and max(bucket_counts.values(),default=0)>=limit:
                break
            if existing and len(existing_folders)==1 and existing.issubset(seen):
                only_fid=next(iter(existing_folders))
                if sum(1 for _,f in candidates if f==only_fid)>=limit:
                    break
            if len(accounts)<200:break
            offset+=len(accounts)
        missing_existing=existing-seen
        if missing_existing and hasattr(self,'assigned_accounts') and (
                any(ACCOUNT_FOLDER_ID.fullmatch(f) for f in existing_folders)
                or any(ACCOUNT_FOLDER_ID.fullmatch(f) for _,f in candidates)):
            resolved=await self.assigned_accounts(sorted(missing_existing))
            if isinstance(resolved,dict):
                for aid in missing_existing:
                    row=resolved.get(aid)
                    if isinstance(row,dict):
                        raw_fid=str(row.get('folderId') or '').strip()
                        existing_folders.add(raw_fid if ACCOUNT_FOLDER_ID.fullmatch(raw_fid) else '')
        if len(existing_folders)>1:
            raise ValueError('У пользователя уже назначены аккаунты из разных папок. Выровняй папку перед массовым назначением.')
        if len(existing_folders)==1:
            only_fid=next(iter(existing_folders))
            if only_fid:
                selected=[aid for aid,fid in candidates if fid==only_fid][:limit]
            else:
                selected=[aid for aid,fid in candidates if not fid][:limit]
                if candidates and not selected:
                    raise ValueError('У пользователя уже есть аккаунты без папки, а свободные активные аккаунты находятся в папках.')
        else:
            buckets:dict[str,list[str]]={}
            for aid,fid in candidates:
                buckets.setdefault(fid,[]).append(aid)
            if buckets:
                chosen_fid=max(buckets,key=lambda k:(len(buckets[k])>=limit,bool(k),len(buckets[k])))
                selected=buckets[chosen_fid][:limit]
            else:
                selected=[]
        return self.db.assign_available_accounts(target,selected)

    def _folder_sync_diff(self,target:int,accounts:dict[str,dict])->tuple[set[str],int,list[str],list[str],list[str],int]:
        folder_ids={aid for aid in accounts if ACC.fullmatch(aid)}
        active_cnt=sum(1 for aid in folder_ids if (accounts.get(aid) or {}).get('status')=='active')
        current_ids=set(self.db.account_ids(target))
        owners={row[0]:row[1] for row in self.db.conn.execute('SELECT account_id,user_id FROM accounts')}
        to_add=sorted(aid for aid in folder_ids if aid not in owners)
        foreign=sorted(aid for aid in folder_ids if aid in owners and owners[aid]!=target)
        to_remove=sorted(current_ids-folder_ids)
        return folder_ids,active_cnt,to_add,foreign,to_remove,len(folder_ids&current_ids)

    async def admin_folder_sync_list(self,uid:int,target:int,page:int=0)->None:
        if not self.owner(uid):return
        if not self.db.user(target) and target!=self.cfg.owner_id:
            return await self.say(uid,'Трафер не найден.')
        try:
            res=await self.api.call('GET','/v1/account-folders',retries=0)
        except ApiError as exc:
            return await self.say(uid,safe_api_error(exc.code),keyboard([('↶ Карточка',f'adm:u:{target}',None)]))
        if isinstance(res,dict) and res.get('available') is False:
            return await self.say(uid,'Папки аккаунтов в кабинете пока недоступны.',
                                    keyboard([('↶ Карточка',f'adm:u:{target}',None)]))
        items=[item for item in (res.get('items') or []) if isinstance(item,dict)
               and ACCOUNT_FOLDER_ID.fullmatch(str(item.get('id') or ''))]
        rows=[('Получатель',self._member_label(target)),
              ('Назначено сейчас',number(len(self.db.account_ids(target)))),
              ('Папок / без папки',f'{number(len(items))} / {number(res.get("unassigned") or 0)}')]
        size=10
        page=max(0,min(page,(len(items)-1)//size))
        start=page*size
        bound=self.db.member_import_folder(target)
        buttons=[]
        for item in items[start:start+size]:
            fid=str(item['id'])
            name=str(item.get('name') or fid).strip()[:24] or fid
            cnt=number(item.get('count') or 0)
            act=number(item.get('active') or 0)
            label=f'▤ {name} ({cnt} · акт. {act})'+(' ✓' if fid==bound else '')
            buttons.append([(label,f'adm:fsp:{target}:{fid}','primary' if fid==bound else None)])
        if not buttons:
            rows.append(('Папки','Для существующих аккаунтов можно создать папку из списка кабинета.'))
            buttons.append([('Папки кабинета','ac:folders:0',None)])
        if self.db.account_ids(target) and not self.owner(target):
            buttons.insert(0,[('▤ Собрать личную папку из пула',f'adm:fsrepair:{target}','primary')])
        buttons.append(pagination(f'adm:foldersync:{target}:',page,start+size<len(items)))
        buttons.append([('↶ Аккаунты',f'adm:uaccounts:{target}',None),('↶ Карточка',f'adm:u:{target}',None)])
        rich,plain=table_html('▤ Синхронизация с папкой',rows,
                              'Чтобы перенести уже назначенные аккаунты, выбери «Собрать личную папку». '
                              'Выбор существующей папки ниже меняет назначения в боте.')
        await self.tg.rich(uid,rich,plain,self.owner_keyboard(*buttons))

    async def admin_repair_member_folder(self,uid:int,target:int,*,apply:bool=False)->None:
        if not self.owner(uid) or self.owner(target) or not self.db.user(target):return
        back=[('↶ Аккаунты',f'adm:uaccounts:{target}',None)]
        if not apply:
            count=len(self.db.account_ids(target))
            rich,plain=table_html('▤ Собрать личную папку',[
                ('Получатель',self._member_label(target)),('Назначено в боте',number(count))],
                'Перенесём только назначенные этому траферу аккаунты в отдельную папку Tokora. '
                'Повторный импорт не нужен. Чужие аккаунты и назначения останутся без изменений.')
            return await self.tg.rich(uid,rich,plain,keyboard(
                [('✓ Собрать папку',f'adm:fsrepairgo:{target}','success')] if count else [],back))
        await self.say(uid,'↻ Проверяю пул и переношу назначенные аккаунты. Дождись результата.')
        try:
            fid,total,moved=await self.account_imports.repair_member_folder(uid,target)
        except (ApiError,ValueError) as exc:
            error=safe_api_error(exc.code) if isinstance(exc,ApiError) else str(exc)
            return await self.say(uid,h(error)+'\n\nЕсли часть аккаунтов перенеслась, повторная сборка продолжит сверку.',
                                  keyboard([('Повторить сборку',f'adm:fsrepair:{target}','primary')],back))
        finally:
            self.invalidate_account_views(target)
        self.db.log(uid,'member_folder_repair',f'{target}:{fid}:{total}:{moved}')
        rich,plain=table_html('✓ Личная папка готова',[
            ('Получатель',self._member_label(target)),('Папка Tokora',fid),
            ('Аккаунтов в папке',number(total)),('Перенесено',number(moved))],
            'Состав папки совпадает с пулом трафера. Заказы в очереди пройдут обычную проверку запуска.')
        await self.tg.rich(uid,rich,plain,keyboard([('Открыть папку','ac:folder:'+fid,'primary')],back))

    async def admin_folder_sync_preview(self,uid:int,target:int,fid:str)->None:
        if not self.owner(uid):return
        try:
            accounts=await self.api.accounts_in_folder(fid)
        except ApiError as exc:
            return await self.say(uid,safe_api_error(exc.code),keyboard([('↶ Папки',f'adm:foldersync:{target}',None)]))
        folder_ids,active_cnt,to_add,foreign,to_remove,already=self._folder_sync_diff(target,accounts)
        rows=[('Получатель',self._member_label(target)),
              ('Папка кабинета',fid),
              ('В папке (активных)',f'{number(len(folder_ids))} ({number(active_cnt)})'),
              ('Уже у трафера',number(already)),
              ('Свободных для добавления',number(len(to_add))),
              ('Занято другими траферами',number(len(foreign))),
              ('Лишних у трафера (вне папки)',number(len(to_remove)))]
        buttons=[]
        if to_remove and not self.owner(target):
            buttons.append([('▤ Собрать личную папку из пула',f'adm:fsrepair:{target}','primary')])
        if to_add:
            buttons.append([('＋ Добавить свободные из папки',f'adm:fsg:{target}:{fid}:a','success')])
        if to_add or to_remove:
            buttons.append([('⇄ Точно 1-в-1 (добавить и убрать лишние)',f'adm:fsg:{target}:{fid}:e','danger' if to_remove else 'primary')])
        if not self.owner(target) and not (to_add or foreign or to_remove):
            bound_to=self.db.member_import_folder_assignee(fid)
            if bound_to==target:
                rows.append(('Самостоятельный импорт','Эта папка уже привязана'))
            elif bound_to is not None:
                rows.append(('Самостоятельный импорт','Папка привязана к другому траферу'))
            else:
                buttons.append([('✓ Привязать для импорта',f'adm:fsbind:{target}:{fid}','success')])
        buttons.append([('↶ Выбор папки',f'adm:foldersync:{target}',None),('↶ Аккаунты',f'adm:uaccounts:{target}',None)])
        caption=('В этой папке есть аккаунты других траферов — для запуска без ошибок оставь в папке только одного участника.'
                 if foreign else '«Точно 1-в-1» меняет назначения в боте и не переносит аккаунты Tokora.')
        if to_remove and not self.owner(target):
            caption+=' Для переноса уже назначенных аккаунтов выбери «Собрать личную папку».'
        rich,plain=table_html('▤ Предпросмотр синхронизации',rows,caption)
        await self.tg.rich(uid,rich,plain,keyboard(*buttons))

    async def admin_bind_import_folder(self,uid:int,target:int,folder_id:str)->None:
        if not self.owner(uid) or self.owner(target) or not self.db.user(target):return
        back=keyboard([('↶ Папки',f'adm:foldersync:{target}',None)])
        if self.account_imports.running_id:
            return await self.say(uid,'Дождись завершения импорта.',back)
        try:
            with self.db.account_action(None,allow_in_flight=True):
                assigned=set(self.db.account_ids(target))
                if self.db.member_import_folder_assignee(folder_id) not in (None,target):
                    raise ValueError('Эта папка уже привязана к другому траферу.')
                await self.account_imports.validate_member_folder(target,folder_id,assigned)
                self.db.bind_member_import_folder(target,folder_id)
        except ApiError as exc:
            return await self.say(uid,safe_api_error(exc.code),back)
        except ValueError as exc:
            return await self.say(uid,h(exc),back)
        self.db.log(uid,'member_import_folder',f'{target}:{folder_id}')
        await self.say(uid,'Папка привязана. Трафер может загрузить файл через «Мои аккаунты».',back)

    async def admin_folder_sync_apply(self,uid:int,target:int,fid:str,mode:str)->None:
        if not self.owner(uid):return
        if self.db.account_check_pending():
            return await self.say(uid,'Дождись окончания общей проверки аккаунтов.',
                                    keyboard([('↶ Предпросмотр',f'adm:fsp:{target}:{fid}',None)]))
        try:
            accounts=await self.api.accounts_in_folder(fid)
        except ApiError as exc:
            return await self.say(uid,safe_api_error(exc.code),keyboard([('↶ Папки',f'adm:foldersync:{target}',None)]))
        folder_ids,_,to_add,foreign,to_remove,_=self._folder_sync_diff(target,accounts)
        added=0
        removed=0
        skipped_busy=0
        if to_add:
            try:added=self.db.assign_available_accounts(target,to_add)
            except ValueError as exc:
                return await self.say(uid,h(str(exc)),keyboard([('↶ Предпросмотр',f'adm:fsp:{target}:{fid}',None)]))
        if mode=='e' and to_remove:
            for aid in to_remove:
                try:
                    if self.db.unassign(target,aid):removed+=1
                except ValueError:
                    skipped_busy+=1
        self.db.log(uid,'folder_sync',f'{target}:{fid}:+{added}/-{removed}')
        rows=[('Получатель',self._member_label(target)),
              ('Папка кабинета',fid),
              ('Добавлено',number(added)),
              ('Отвязано лишних',number(removed))]
        if skipped_busy:rows.append(('Пропущено (заняты в задачах)',number(skipped_busy)))
        if foreign:rows.append(('Занято другими траферами',number(len(foreign))))
        assigned=set(self.db.account_ids(target))
        rows.append(('Всего у трафера',number(len(assigned))))
        if mode=='e' and assigned!=folder_ids:
            rows.extend([('Не назначено из папки',number(len(folder_ids-assigned))),
                         ('Осталось вне папки',number(len(assigned-folder_ids)))])
            title='Синхронизация выполнена частично'
        elif mode=='e':
            title='✓ Пул совпадает с папкой'
        else:
            title='✓ Добавление из папки завершено'
        rich,plain=table_html(title,rows)
        await self.tg.rich(uid,rich,plain,keyboard(
            [('◇ Аккаунты трафера',f'adm:uaccounts:{target}','primary')],
            [('↶ Карточка',f'adm:u:{target}',None)]))

    async def admin_task_change(self,uid:int,action:str,tid:str):
        if not self.owner(uid) or not TASK.fullmatch(tid) or action not in ('cancel','stop','verify','prepare_report'):return
        t=self.db.task(tid)
        if not t:return await self.say(uid,'Заказ не найден.')
        if action=='cancel' and t['state']!='queued':return await self.say(uid,'Заказ уже не в очереди.')
        if action=='stop' and (t['state'] not in ('running','paused') or not t['upstream_id']):
            return await self.say(uid,'Операция недоступна на данном этапе.')
        if action=='verify' and not self.can_verify_order(t):
            return await self.say(uid,'Операция недоступна на данном этапе.')
        if action=='prepare_report' and not self.can_prepare_report(t):
            return await self.say(uid,'Подготовка отчёта доступна после завершения публикаций.')
        nonce=secrets.token_hex(6)
        self.db.save_draft(uid,'admin_jobedit','confirm',{'action':action,'tid':tid,'nonce':nonce})
        labels={'cancel':'Убрать из очереди','stop':'Остановить заказ','verify':'Проверить статусы',
                'prepare_report':'Подготовить отчёт'}
        await self.say(uid,f'<b>{labels[action]}</b>\n\nЗаказ · <code>{tid}</code> · трафер <code>{t["user_id"]}</code>',keyboard(
                [('✓ Подтверждаю','adm:jobapply:'+nonce,'danger' if action in ('cancel','stop') else 'primary')],
                [('× Отмена','adm:job:'+tid,None)]))

    async def admin_task_apply(self,uid:int,nonce:str):
        if not self.owner(uid):return
        d=self.db.draft(uid)
        if not d or d['mode']!='admin_jobedit' or d['data'].get('nonce')!=nonce:return
        if now()-d['updated_at']>600:self.db.clear_draft(uid);return await self.say(uid,'Подтверждение истекло.')
        action,tid=d['data']['action'],d['data']['tid'];self.db.clear_draft(uid)
        t=self.db.task(tid)
        if not t:return
        try:
            if action=='cancel':
                success=self.db.cancel_queued(tid,t['user_id'])
                if not success:return await self.say(uid,'Задача уже запущена.')
            elif action=='stop' and t['state'] in ('running','paused') and t['upstream_id']:
                await self.stop_task(t)
            elif action=='verify' and self.can_verify_order(t):
                self.save_verified_snapshot(t,await self.api.verify(t['upstream_id']),summary_only=True)
            elif action=='prepare_report' and self.can_prepare_report(t):
                path = '/v1/tasks/'+quote(t['upstream_id'],safe='')+'/report/prepare'
                preparation = await self.api.call('POST',path,retries=0)
                self.db.log(uid,'admin_task_prepare_report',tid)
                progress = f'{number(preparation.get("checked"))} / {number(preparation.get("total"))}'
                return await self.say(uid,'<b>▥ Подготовка отчёта</b>\n'
                    f'{h(preparation.get("state") or "Принято")} · {progress}',keyboard(
                    [('↻ Открыть отчёт','adm:report:'+tid,'primary')],
                    [('↶ Заказ','adm:job:'+tid,None)]))
            else:return
            self.db.log(uid,'admin_task_'+action,tid)
            await self.admin_job(uid,tid)
        except ApiError as exc:
            await self.say(uid,'Состояние операции не подтверждено: '+safe_api_error(exc.code))

    async def admin_reconciliation(self,uid:int,tid:str,action:str='view')->None:
        if not self.owner(uid) or not TASK.fullmatch(tid):return
        job=self.db.task(tid)
        if not job or job['state']!='reconcile':
            return await self.admin_job(uid,tid)
        if action in ('bind','absent','hold'):
            job=self.db.hold_reconciliation(tid)
            if not job:return await self.admin_job(uid,tid)
            if action=='bind':
                self.db.save_draft(uid,'admin_reconcile','bind',{'task_id':tid})
                return await self.say(uid,'<b>↪ Связать заказ</b>\n\nОтправь точный ID задания из кабинета.',
                                      keyboard([('↶ Отмена','adm:discard',None)]))
            if action=='absent':
                nonce=secrets.token_hex(6)
                fields=('task_id','state','error_code','updated_at','reconcile_attempts','upstream_id')
                self.db.save_draft(uid,'admin_reconcile','absent',{'nonce':nonce,'job':{key:job[key] for key in fields}})
                return await self.say(uid,'<b>! Закрыть сверку?</b>\n\nУбедись, что заказ завершился или отсутствует в кабинете. Закрытие сверки разблокирует его аккаунты.',
                                      keyboard([('× Подтвердить','adm:settle:'+nonce,'danger')],
                                               [('↶ Отмена','adm:discard',None)]))
            self.db.log(uid,'reconciliation_held',tid)
        name=marked_task_name(job)
        rows=[[('■ Удержать повторы','adm:hold:'+tid,None)]]
        if name or job['upstream_id']:
            rows.append([('↪ Связать по ID','adm:bind:'+tid,'primary')])
        rows.extend([[('× Закрыть сверку','adm:absent:'+tid,'danger')],[('↶ Заказ','adm:job:'+tid,None)]])
        text=(f'<b>↻ Сверка заказа</b> · <code>{tid}</code>\n\n'
              'Проверь задание в кабинете. Поиск по маркеру продолжает работать в фоне.')
        if name:text+=f'\n\nНазвание в кабинете\n<code>{h(name)}</code>'
        if job['upstream_id']:text+=f'\nID выполнения · <code>{h(public_system_text(job["upstream_id"]))}</code>'
        if job['error_code']=='reconcile_review':text+='\nПовторный запуск удержан.'
        await self.say(uid,text,keyboard(*rows))

    async def admin_bind_reconciliation(self,uid:int,tid:str,external_id:str)->None:
        if not self.owner(uid):return
        if not TASK.fullmatch(tid) or not ACC.fullmatch(external_id):
            return await self.say(uid,'Некорректный ID задания.')
        job=self.db.task(tid)
        if not job or job['state']!='reconcile':return await self.admin_job(uid,tid)
        result=await self.api.task(external_id)
        state=snapshot_state(result)
        known_id=job['upstream_id']==external_id
        if (not state or result.get('id')!=external_id or result.get('kind')!=job['kind']
                or (not known_id and not matches_reconciliation(job,result))):
            return await self.say(uid,'По этому ID найдено другое задание. Проверь ID и маркер.')
        try:
            saved=self.db.transition(tid,state,upstream_id=external_id,snapshot=result,
                error_code='execution_failed' if state=='failed' else '',expected_state='reconcile')
        except sqlite3.IntegrityError:
            return await self.say(uid,'Этот ID уже привязан к другому заказу.')
        if saved:self.db.log(uid,'reconciliation_bound',tid)
        self.db.clear_draft(uid)
        await self.admin_job(uid,tid)

    async def admin_settle_reconciliation(self,uid:int,nonce:str)->None:
        if not self.owner(uid):return
        draft=self.db.draft(uid)
        if (not draft or draft['mode']!='admin_reconcile' or draft['step']!='absent'
                or draft['data'].get('nonce')!=nonce or now()-draft['updated_at']>600):
            return
        job=draft['data']['job']
        current=self.db.task(job['task_id'])
        if not current or current['state']!='reconcile':
            self.db.clear_draft(uid)
            return await self.admin_job(uid,job['task_id'])
        if job['upstream_id']:
            try:
                await self.api.task(job['upstream_id'])
            except ApiError as exc:
                if exc.status!=404 and exc.code not in ('not_found','job_not_found'):raise
            else:
                return await self.say(uid,'Задание найдено по сохранённому ID. Обнови статус в карточке сверки.')
        active=await self.api.active_tasks()
        if any(matches_reconciliation(current,result) or result.get('id')==current['upstream_id'] for result in active):
            return await self.say(uid,'Задание найдено среди активных. Открой карточку сверки.')
        if active and not marked_task_name(current) and not current['upstream_id']:
            return await self.say(uid,'Старый заказ без маркера можно закрыть после завершения активных задач кабинета.')
        if self.db.settle_reconciliation_absent(job):
            self.db.log(uid,'reconciliation_closed',job['task_id'])
        self.db.clear_draft(uid)
        await self.admin_job(uid,job['task_id'])

    async def admin_command(self,uid:int,text:str)->bool:
        cmd=text.split(maxsplit=1)[0].split('@')[0].lower()
        if cmd not in ('/admin','/traffers','/traffer','/admin_tasks','/grant','/setsub','/setdays','/revoke',
                       '/block','/unblock','/adminsearch','/limit','/assign','/unassign'):
            return False
        if not self.owner(uid):return True
        parts=text.split()
        try:
            if cmd=='/admin':await self.admin_dashboard(uid)
            elif cmd=='/traffers':await self.admin_users(uid)
            elif cmd=='/admin_tasks':await self.admin_jobs(uid)
            elif cmd=='/adminsearch':
                self.db.save_draft(uid,'admin_search','input',{})
                await self.say(uid,'Отправь имя, @username или Telegram ID. /cancel — отмена.')
            elif cmd=='/traffer' and len(parts)==2 and valid_member_id(parts[1]):
                await self.admin_user(uid,int(parts[1]))
            elif cmd in ('/grant','/setsub','/setdays') and len(parts)==3 and valid_member_id(parts[1]):
                await self.admin_edit(uid,'extend' if cmd=='/grant' else 'replace',int(parts[1]),parts[2])
            elif cmd in ('/assign','/unassign') and len(parts)==3 and valid_member_id(parts[1]):
                await self.admin_edit(uid,cmd[1:],int(parts[1]),parts[2])
            elif cmd=='/limit' and len(parts)==4 and valid_member_id(parts[1]) and parts[2] in ('daily','open'):
                await self.admin_edit(uid,'limit_'+parts[2],int(parts[1]),parts[3])
            elif cmd in ('/revoke','/block','/unblock') and len(parts)==2 and valid_member_id(parts[1]):
                await self.admin_edit(uid,{'/revoke':'revoke','/block':'block','/unblock':'unblock'}[cmd],int(parts[1]),'')
            else:await self.say(uid,'Проверь формат команды и Telegram ID. Открой /admin, чтобы выполнить действие через меню.')
        except ValueError as exc:await self.say(uid,'Ошибка: '+h(exc))
        return True

    async def admin_callback(self,uid:int,data:str)->bool:
        if not data.startswith('adm:'):return False
        if not self.owner(uid):return True
        fields=data.split(':')
        try:
            if data=='adm:discard':
                draft = self.db.draft(uid)
                self.db.clear_draft(uid)
                if draft and draft['mode']=='admin_edit' and draft['data'].get('return_access') is True:
                    await self.admin_user_access(uid, int(draft['data']['target']))
                elif draft and draft['mode']=='admin_edit' and draft['data'].get('action')=='proxy_credit':
                    await self.admin_user(uid,draft['data']['target'])
                else:
                    await self.admin_dashboard(uid)
            elif data=='adm:readiness':
                await self.admin_readiness(uid)
            elif len(fields)==3 and fields[1]=='section' and fields[2] in OWNER_SECTIONS:
                await self.admin_section(uid,fields[2])
            elif data=='adm:volume':
                await self.admin_volume(uid)
            elif len(fields)==3 and fields[1]=='volume' and fields[2] in VOLUME_GROUPS:
                await self.admin_volume(uid,fields[2])
            elif len(fields)==3 and fields[1] in ('vfield','vreset') and fields[2] in VOLUME_RULES:
                key=fields[2]
                if fields[1]=='vfield':
                    self.db.save_draft(uid,'admin_volume',key,{})
                    await self.admin_volume_field(uid,key)
                else:
                    self.db.set_order_volume_cap(uid,key,VOLUME_RULES[key].maximum)
                    await self.admin_volume(uid,VOLUME_GROUP_BY_KEY[key],notice='Верхний предел восстановлен.')
            elif data=='adm:attention':
                await self.admin_attention(uid)
            elif (len(fields)==4 and fields[1]=='attention' and fields[2] in ATTENTION_LABELS
                  and re.fullmatch(r'[0-9]{1,6}',fields[3])):
                await self.admin_attention(uid,fields[2],int(fields[3]))
            elif len(fields)==3 and fields[1]=='liveq' and fields[2].isdigit():
                await self.admin_live_queue(uid,int(fields[2]))
            elif data=='adm:modes':
                await self.admin_order_modes(uid)
            elif len(fields)==4 and fields[3] in ('0','1') and (
                    fields[1]=='visibility' and fields[2] in HIDEABLE_ORDER_MODES or
                    fields[1]=='collection' and fields[2] in COLLECTION_MODES):
                self.db.set_order_mode_visible(uid,fields[2],fields[3]=='1')
                await self.admin_order_modes(uid)
            elif data=='adm:parallel' or re.fullmatch(r'adm:parallel:[0-5]',data):
                if len(fields)==3:
                    self.db.conn.execute("INSERT OR REPLACE INTO metadata VALUES ('default_active_limit',?)",(fields[2],))
                    self.db.log(uid,'default_active_limit',fields[2])
                await self.admin_parallel_limit(uid)
            elif len(fields)==4 and fields[1]=='mode' and fields[3] in ('0','1'):
                await self.admin_order_mode_confirm(uid,fields[2],fields[3]=='1')
            elif len(fields)==3 and fields[1] in ('modeapply','modecancel'):
                await self.admin_order_mode_apply(uid,fields[2],cancel=fields[1]=='modecancel')
            elif data in ('adm:qpause:on','adm:qpause:off'):
                mode=fields[2]
                self.db.set_dispatch_paused(mode=='on')
                self.db.log(uid,'dispatch_pause',mode)
                await self.admin_dashboard(uid)
            elif data in ('adm:lqpause:on','adm:lqpause:off'):
                mode=fields[2]
                self.db.set_dispatch_paused(mode=='on')
                self.db.log(uid,'dispatch_pause',mode)
                await self.admin_live_queue(uid,0)
            elif len(fields)==3 and fields[1] in ('toggle_photo','aphoto') and valid_member_id(fields[2]):
                target=int(fields[2])
                if hasattr(self.db,'toggle_photo_access'):
                    self.db.toggle_photo_access(target,uid)
                if fields[1]=='aphoto':
                    await self.admin_user_access(uid,target)
                else:
                    await self.admin_user(uid,target)
            elif len(fields)==3 and fields[1] in ('fsrepair','fsrepairgo') and valid_member_id(fields[2]):
                await self.admin_repair_member_folder(uid,int(fields[2]),apply=fields[1]=='fsrepairgo')
            elif len(fields)==3 and fields[1]=='foldersync' and valid_member_id(fields[2]):
                await self.admin_folder_sync_list(uid,int(fields[2]))
            elif (len(fields)==4 and fields[1]=='foldersync' and valid_member_id(fields[2])
                  and re.fullmatch(r'[0-9]{1,6}',fields[3])):
                await self.admin_folder_sync_list(uid,int(fields[2]),int(fields[3]))
            elif len(fields)==4 and fields[1]=='fsp' and valid_member_id(fields[2]) and ACCOUNT_FOLDER_ID.fullmatch(fields[3]):
                await self.admin_folder_sync_preview(uid,int(fields[2]),fields[3])
            elif len(fields)==4 and fields[1]=='fsbind' and valid_member_id(fields[2]) and ACCOUNT_FOLDER_ID.fullmatch(fields[3]):
                await self.admin_bind_import_folder(uid,int(fields[2]),fields[3])
            elif len(fields)==5 and fields[1]=='fsg' and valid_member_id(fields[2]) and ACCOUNT_FOLDER_ID.fullmatch(fields[3]) and fields[4] in ('a','e'):
                await self.admin_folder_sync_apply(uid,int(fields[2]),fields[3],fields[4])
            elif data=='adm:onboard':
                admission=getattr(self,'bot_admission',None)
                first_step=('Попроси человека открыть бота и отправить заявку. Рассмотри её в разделе «Заявки на вход».'
                            if admission else 'Попроси человека открыть бота и отправить тебе свой ID из /myid.')
                rich,plain=table_html('◇ Как подключить участника',[
                    ('1. Вход',first_step),
                    ('2. Подписка','Укажи срок подписки по Telegram ID. При необходимости задай лимиты задач.'),
                    ('3. Аккаунты','Участник открывает «Мои аккаунты» и загружает первый файл. Бот сам подключит его пул.'),
                    ('4. Запуск','Участник может проверить сессии в «Мои аккаунты», затем создать заказ.'),
                ])
                await self.tg.rich(uid,rich,plain,keyboard(
                    [('◇ Заявки на вход',ENTRY_LIST,None)] if admission else [],
                    [('＋ Выдать подписку','adm:pick:grant','success')],
                    [('Проверить запуск','adm:readiness',None)],[('↶ Панель','admin',None)]))
            elif data=='adm:search':
                self.db.save_draft(uid,'admin_search','input',{})
                await self.say(uid,'<b>⌕ Поиск трафера</b>\n\nОтправь Telegram ID, @username или имя.',
                               keyboard([('↶ Отмена','adm:discard',None)]))
            elif data=='adm:pick:grant':
                self.db.save_draft(uid,'admin_pick','input',{})
                await self.say(uid,'<b>＋ Выдать подписку</b>\n\nОтправь Telegram ID трафера. На следующем шаге укажи срок.',
                               keyboard([('↶ Отмена','adm:discard',None)]))
            elif data=='adm:api':
                await self.say(uid,'<b>▣ Кабинет Proxima</b>',keyboard(
                    [('◇ Аккаунты','accounts',None),('◈ Прокси','proxies',None)],
                    ([('▣ Публикации','posts',None)] if self.media_orders_visible(uid) else [])+[('▤ Материалы','materials',None)],
                    [('▤ Статистика кабинета','owner_show:stats',None),('⚙ Настройки заказов','settings',None)],
                    [('↶ Панель','admin',None)]))
            elif data=='adm:exports':
                await self.say(uid,'<b>⇩ Экспорт CSV</b>\n\nФайлы содержат только локальные данные команды, без cookies, прокси и ключей API.',keyboard(
                    [('◇ Траферы','adm:export:members',None)],
                    [('▣ Заказы','adm:export:jobs',None)],
                    [('◷ Подписки','adm:export:subscriptions',None)],
                    [('↶ Панель','admin',None)]))
            elif len(fields)==3 and fields[1]=='export':await self.admin_export(uid,fields[2])
            elif len(fields)==4 and fields[1]=='users' and fields[2] in ('all','active','expired','blocked'):
                await self.admin_users(uid,fields[2],int(fields[3]))
            elif len(fields)==3 and fields[1]=='result':
                await self.admin_users(uid,'all',int(fields[2]),'__saved__')
            elif len(fields) in (3,5) and fields[1]=='u' and valid_member_id(fields[2]):
                if len(fields)==5:
                    source,page=fields[3:]
                    if (source not in ('all', 'active', 'expired', 'blocked', 'search')
                            or not re.fullmatch(r'[0-9]{1,6}', page) or int(page) > 100000):
                        raise ValueError
                    self.admin_user_list_routes[uid] = (f'adm:result:{page}' if source=='search'
                                                        else f'adm:users:{source}:{page}')
                await self.admin_user(uid,int(fields[2]))
            elif len(fields)==3 and fields[1]=='uaccounts' and valid_member_id(fields[2]):
                await self.admin_user_accounts(uid,int(fields[2]))
            elif len(fields)==3 and fields[1]=='pool' and valid_member_id(fields[2]):
                await self.pool_summary(uid,int(fields[2]))
            elif len(fields)==4 and fields[1]=='uaccounts' and valid_member_id(fields[2]) and fields[3].isdigit():
                await self.admin_user_accounts(uid,int(fields[2]),int(fields[3]))
            elif len(fields)==4 and fields[1]=='utasks' and valid_member_id(fields[2]):
                await self.admin_jobs(uid,int(fields[3]),target=int(fields[2]))
            elif len(fields)==5 and fields[1]=='utasks' and valid_member_id(fields[2]):
                await self.admin_jobs(uid,int(fields[4]),state=fields[3],target=int(fields[2]))
            elif len(fields)==4 and fields[1]=='jobmembers':
                await self.admin_order_members(uid,fields[2],int(fields[3]))
            elif len(fields)==4 and fields[1]=='jobs':await self.admin_jobs(uid,int(fields[3]),fields[2])
            elif len(fields)==3 and fields[1]=='job' and TASK.fullmatch(fields[2]):await self.admin_job(uid,fields[2])
            elif len(fields)==3 and fields[1]=='refresh' and TASK.fullmatch(fields[2]):await self.admin_refresh_job(uid,fields[2])
            elif len(fields)==3 and fields[1]=='report' and TASK.fullmatch(fields[2]):await self.admin_report(uid,fields[2])
            elif len(fields)==3 and fields[1] in ('reconcile','hold','bind','absent'):
                await self.admin_reconciliation(uid,fields[2],fields[1])
            elif len(fields)==3 and fields[1]=='settle':await self.admin_settle_reconciliation(uid,fields[2])
            elif len(fields)==4 and fields[1]=='jobedit':await self.admin_task_change(uid,fields[2],fields[3])
            elif len(fields)==4 and fields[1]=='control' and TASK.fullmatch(fields[3]):
                job=self.db.task(fields[3])
                if job and await self.change_task_execution(uid,job,fields[2]):await self.admin_job(uid,fields[3])
            elif len(fields)==3 and fields[1]=='jobapply':await self.admin_task_apply(uid,fields[2])
            elif len(fields)==3 and fields[1]=='uaccess' and valid_member_id(fields[2]):
                await self.admin_user_access(uid,int(fields[2]))
            elif len(fields) in (4,5) and fields[1] in ('edit','ae') and valid_member_id(fields[3]):
                await self.admin_edit(uid,fields[2],int(fields[3]),fields[4] if len(fields)==5 else '',
                                      return_access=fields[1]=='ae')
            elif len(fields)==3 and fields[1]=='apply':await self.admin_apply(uid,fields[2])
            elif data in ('adm:subs','adm:audit'):
                await self.admin_history(uid,data[4:])
            elif len(fields)==3 and fields[1]=='usubs' and valid_member_id(fields[2]):
                await self.admin_history(uid,'usubs',int(fields[2]))
        except (ValueError,OverflowError) as exc:
            await self.say(uid,'Некорректные параметры: '+h(str(exc)))
        return True
