from __future__ import annotations
import asyncio
from collections import OrderedDict
import json
import logging
import re
from secrets import token_hex
import time
from typing import Any

from .accounts import ACCOUNT_STATUS,account_counts,session_state,valid_task_folder
from .api import ApiError,Telegram,Tokora,TelegramError,lookup_accounts
from .brand import BRAND_NAME, brand_title, soft_notice
from .home_cover import COVER_HTML
from .catalog import DEFAULT_ACCOUNT_DELAY
from .config import Config
from .db import ActiveOrderLimit, OPEN_STATES, TERMINAL_STATES, Store, local_day_start, now, task_target_links_count
from .proxy_traffic import PROXY_BUDGET_HOLD
from .likes_store import ORDER_STATUS_LABELS, rub_display
from .order_limits import volume_maximum
from .presentation import (TASK_KIND_LABELS, count, keyboard, date_from_unix, report_view, task_progress, task_status, task_view, h, number, pagination, table_html, public_system_text)
from .rich_ui import HOME_BACK, button_row, home_card, order_entry, screen
from .updates import UpdateInbox
from .worker import proxy_resume_allowed, snapshot_state

log=logging.getLogger(__name__)
VIDEO_ID=re.compile(r'/video/(\d{10,30})(?:\b|[/?#])')
TOK_URL=re.compile(r'^https?://(?:[a-z0-9-]+\.)?(?:tiktok\.com|tiktokv\.com)(?:/|$)',re.I)


def lines(text:str,max_count:int=30,max_length:int=400)->list[str]:
    values=[x.strip() for x in text.splitlines() if x.strip()]
    if not values or len(values)>max_count or any(len(x)>max_length for x in values):
        raise ValueError(f'Нужно от 1 до {max_count} строк (до {max_length} символов каждая).')
    return values


def links(text:str)->list[str]:
    arr=lines(text,15,350)
    if any(not (TOK_URL.match(x) or VIDEO_ID.search(x) or x.isdecimal() and 10<=len(x)<=30) for x in arr):
        raise ValueError('Пришли ссылки TikTok или числовые ID видео, каждый с новой строки.')
    return arr


MAIN_MENU_TEXT='🏠 Главное меню'
MAIN_MENU_ALIASES=(MAIN_MENU_TEXT,'Главное меню','⌂ Главное меню')
LOCAL_ORDER_VIEWS={'all':('Все',()),'open':('Активные',OPEN_STATES),
                   'history':('История',(*TERMINAL_STATES,'unknown')),
                   'queued':('В очереди',('queued',)),'failed':('Ошибки',('failed',))}
MAIN_MENU_KEYBOARD={'keyboard':[[{'text':MAIN_MENU_TEXT}]],'resize_keyboard':True,'is_persistent':True}
HUB_OFFERS_LABEL = '💼 Офферы и доход'
HUB_TIKTOK_LABEL = '🎬 Кабинет TikTok'
HUB_MAIN_MENU_KEYBOARD = {
    'keyboard': [[{'text': '🏠 Меню'}], [{'text': HUB_OFFERS_LABEL}, {'text': HUB_TIKTOK_LABEL}]],
    'resize_keyboard': True,
    'is_persistent': True,
}
PUBLICATION_REPORT_KINDS = {'publish', 'keyword_reply', 'commentlike'}
TOPUP_ORDER_MODES = {'reply': 'reply_links', 'like': 'commentlike'}


def safe_api_error(code:str)->str:
    # Do not pass upstream error.message/advice/media URLs into the user interface.
    return {
        'subscription_required':'Сервис временно недоступен. Попробуй чуть позже.',
        'api_scope_denied':'Это действие сейчас недоступно.',
        'api_key_invalid':'Сервис временно недоступен. Попробуй чуть позже.',
        'missing_proxies':'Для выполнения нужны настроенные прокси.',
        'accounts_burned':'Выбранный пул аккаунтов не прошёл проверку запуска.',
        'job_busy':'Сервер занят. Задание остаётся в очереди.',
        'rate_limited':'Превышен лимит запросов; повторите позже.',
        'connection_unavailable':'Сервис временно не отвечает.',
        'video_not_resolved':'Не удалось получить ID видео. Проверь ссылку.',
        'invalid_media':'Файл не удалось распознать. Проверь формат и попробуй загрузить его заново.',
        'media_too_large':'Файл превышает допустимый размер.',
        'quota_exceeded':'Место для медиа закончилось. Освободи место в черновиках.',
        'draft_limit':'Достигнут лимит черновиков.',
        'too_many_photos':'В альбоме уже максимальное количество фото.',
        'draft_in_queue':'Черновик участвует в очереди публикаций. Дождись завершения.',
        'no_drafts':'Выбери черновик для публикации.',
        'no_accounts':'Для плана нет подходящих аккаунтов. Проверь настройки публикаций.',
        'too_many_accounts':'В плане слишком много аккаунтов. Уменьши их число.',
        'plan_not_ready':'План ещё проверяется. Обнови его статус.',
        'plan_expired':'Срок плана истёк. Создай новый план для черновика.',
        'queue_full':'Очередь публикаций заполнена. Дождись освобождения места.',
        'post_not_cancellable':'Эту публикацию уже нельзя отменить.',
        'post_not_retryable':'Эту публикацию сейчас нельзя отправить повторно.',
        'confirm_required':'Для повтора публикации нужно подтверждение.',
    }.get(code,'Операция не выполнена. Попробуй позже или обратись к администратору.')


class BotApp:
    def __init__(self,config:Config,db:Store,tg:Telegram,api:Tokora):
        self.cfg,self.db,self.tg,self.api=config,db,tg,api
        self.db.owner_id = config.owner_id
        self.db.timezone_name = config.timezone_name
        self._home_stats_cache: dict[str, tuple[float, dict[str, int | None]]] = {}
        self.order_list_routes: OrderedDict[int,str] = OrderedDict()
        self.admin_user_list_routes: dict[int,str] = {}

    def dispatch_active(self)->bool:
        paused = hasattr(self.db,'dispatch_paused') and self.db.dispatch_paused()
        return self.cfg.dispatch_enabled and not paused

    def owner(self,uid:int)->bool:return uid==self.cfg.owner_id

    def mode_restricted(self, uid: int, mode: str) -> bool:
        return not self.owner(uid) and mode in self.cfg.restricted_modes

    def allow_photos(self,uid:int)->bool:
        return self.owner(uid) or (hasattr(self.db,'can_use_photos') and self.db.can_use_photos(uid))

    def format_date(self,unix:int)->str:
        return date_from_unix(unix,self.cfg.timezone_name)

    async def say(self,uid:int,text:str,markup:dict|None=None)->dict:
        return await self.tg.send(uid,text,markup)

    def format_main_menu(self, metrics: dict[str, Any]) -> str:
        return home_card(metrics)[1]

    async def get_main_menu_data(self, uid: int | None = None) -> dict[str, int | None]:
        is_owner_scope = uid is None or self.owner(uid)
        cache_key = 'owner' if is_owner_scope else f'user:{uid}'
        now_ts = time.monotonic()
        account_revision = getattr(self,'_account_view_revision',0)
        if not isinstance(getattr(self, '_home_stats_cache', None), dict):
            self._home_stats_cache = {}
        cache_entry = self._home_stats_cache.get(cache_key)
        if cache_entry:
            cached_ts, cached_data = cache_entry
            if (now_ts - cached_ts < 20.0
                    and not cached_data.get('stats_unavailable')
                    and not cached_data.get('accounts_unavailable')):
                return dict(cached_data)

        def _safe_int(val: Any) -> int:
            try:
                return max(0, int(val))
            except (TypeError, ValueError, OverflowError):
                return 0

        if not is_owner_scope and uid is not None:
            user_ids = self.db.account_ids(uid) if hasattr(self.db, 'account_ids') else []
            total_accts = len(user_ids)
            avail_accts = None if user_ids else 0
            if user_ids:
                try:
                    accounts,_ = await asyncio.wait_for(self.account_display_snapshot(uid,user_ids), timeout=2.5)
                    if isinstance(accounts,dict) and (not accounts or all(isinstance(accounts.get(aid),dict) for aid in user_ids)):
                        avail_accts = sum(
                            1 for aid in user_ids if aid in accounts and session_state(accounts[aid]) == 'active'
                        )
                except Exception:
                    pass
            cur_time = now()
            today_start = local_day_start(cur_time, self.cfg.timezone_name)
            day_start = cur_time - 86400
            week_start = cur_time - 7 * 86400
            c_today = r_today = m_today = 0
            c_day = r_day = m_day = 0
            c_week = r_week = m_week = 0
            tot_pub = 0
            if hasattr(self.db, 'conn'):
                rows = self.db.conn.execute(
                    "SELECT kind, payload_json, snapshot_json, created_at FROM tasks "
                    "WHERE user_id=? AND kind IN ('publish','keyword_reply')",
                    (uid,),
                )
                for row in rows:
                    try:
                        payload = json.loads(row['payload_json'] or '{}')
                    except (TypeError, ValueError):
                        payload = {}
                    if not isinstance(payload,dict):
                        payload = {}
                    try:
                        snap = json.loads(row['snapshot_json'] or '{}')
                    except (TypeError, ValueError):
                        snap = {}
                    if not isinstance(snap, dict):
                        snap = {}
                    awemes = snap.get('awemes')
                    if isinstance(awemes, list) and awemes:
                        comm = sum(_safe_int(a.get('comments')) for a in awemes if isinstance(a, dict))
                        rep = sum(_safe_int(a.get('replies')) for a in awemes if isinstance(a, dict))
                    else:
                        pub = _safe_int(snap.get('published'))
                        is_reply_task = (
                            row['kind'] == 'keyword_reply'
                            or bool(payload.get('replyLinks') or payload.get('sourceJob'))
                        )
                        comm = 0 if is_reply_task else pub
                        rep = pub if is_reply_task else 0
                    mod = _safe_int(snap.get('moderation'))
                    pub_total = max(comm + rep, _safe_int(snap.get('published')))
                    tot_pub += pub_total
                    created_at = _safe_int(row['created_at'])
                    if created_at >= today_start:
                        c_today += comm; r_today += rep; m_today += mod
                    if created_at >= day_start:
                        c_day += comm; r_day += rep; m_day += mod
                    if created_at >= week_start:
                        c_week += comm; r_week += rep; m_week += mod
            data = {
                'total_accounts': total_accts,
                'available_accounts': avail_accts,
                'comments_today': c_today,
                'replies_today': r_today,
                'moderation_today': m_today,
                'comments_day': c_day,
                'replies_day': r_day,
                'moderation_day': m_day,
                'comments_week': c_week,
                'replies_week': r_week,
                'moderation_week': m_week,
                'total_published': tot_pub,
                'by_order_date': True,
            }
            if account_revision==getattr(self,'_account_view_revision',0):
                self._home_stats_cache[cache_key] = (now_ts, data)
            return data

        def _extract_totals(d: Any) -> tuple[int, int, int]:
            if not isinstance(d, dict):
                return 0, 0, 0
            c = _safe_int(d.get('comments', d.get('commentCount', 0)))
            r = _safe_int(d.get('replies', d.get('replyCount', 0)))
            m = _safe_int(d.get('moderation', d.get('moderationCount', 0)))
            return c, r, m

        async def _fetch_stats():
            if hasattr(self.api, 'stats'):
                return await self.api.stats()
            if hasattr(self.api, 'call'):
                return await self.api.call('GET', '/v1/statistics')
            return None

        async def _fetch_accounts():
            if hasattr(self.api, 'account_page'):
                return await self.api.account_page(0, 1)
            if hasattr(self.api, 'call'):
                return await self.api.call('GET', '/v1/accounts', params={'limit': 1, 'offset': 0})
            return None

        stats_res = None
        accts_res = None
        try:
            results = await asyncio.wait_for(
                asyncio.gather(_fetch_stats(), _fetch_accounts(), return_exceptions=True),
                timeout=4.0
            )
            if len(results) > 0 and not isinstance(results[0], Exception):
                stats_res = results[0]
            if len(results) > 1 and not isinstance(results[1], Exception):
                accts_res = results[1]
        except Exception as exc:
            log.warning('Failed to fetch home metrics from upstream: %s', exc)
            if cache_entry:
                return dict(cache_entry[1])

        c_today, r_today, m_today = 0, 0, 0
        c_day, r_day, m_day = 0, 0, 0
        c_week, r_week, m_week = 0, 0, 0
        c_all, r_all = 0, 0
        tot_pub = 0

        if isinstance(stats_res, dict):
            t_data = stats_res.get('today') or {}
            d_data = stats_res.get('day') or stats_res.get('24h') or stats_res.get('last24Hours') or {}
            w_data = stats_res.get('week') or stats_res.get('7d') or stats_res.get('last7Days') or {}
            a_data = stats_res.get('all') or stats_res.get('total') or {}

            c_today, r_today, m_today = _extract_totals(t_data)
            c_day, r_day, m_day = _extract_totals(d_data)
            c_week, r_week, m_week = _extract_totals(w_data)
            c_all, r_all, _ = _extract_totals(a_data)

            tot_pub = _safe_int(a_data.get('published', a_data.get('totalPublished'))) if isinstance(a_data,dict) else 0
            if not tot_pub:
                tot_pub = c_all + r_all
            if not tot_pub:
                tot_pub = max(c_week + r_week, c_day + r_day, c_today + r_today)

        total_accts = 0
        avail_accts = None

        if isinstance(accts_res, dict):
            counts = accts_res.get('counts')
            if isinstance(counts, dict):
                total_accts = _safe_int(counts.get('total', accts_res.get('total', 0)))
                if type(counts.get('active')) is int:
                    avail_accts = _safe_int(counts['active'])
            else:
                total_accts = _safe_int(accts_res.get('total', len(accts_res.get('accounts') or [])))

            if total_accts == 0:
                avail_accts = 0
            elif avail_accts is None:
                try:
                    if hasattr(self.api, 'account_page'):
                        act_page = await asyncio.wait_for(self.api.account_page(0, 1, status='active'), timeout=2.5)
                    elif hasattr(self.api, 'call'):
                        act_page = await asyncio.wait_for(
                            self.api.call('GET', '/v1/accounts', params={'limit': 1, 'offset': 0, 'status': 'active'}),
                            timeout=2.5
                        )
                    else:
                        act_page = None
                    if isinstance(act_page, dict) and type(act_page.get('total')) is int:
                        avail_accts = _safe_int(act_page['total'])
                except Exception:
                    pass

        elif uid is not None and hasattr(self.db, 'account_ids'):
            try:
                user_ids = self.db.account_ids(uid)
                if user_ids:
                    total_accts = len(user_ids)
            except Exception:
                pass

        data = {
            'total_accounts': total_accts,
            'available_accounts': avail_accts,
            'comments_today': c_today,
            'replies_today': r_today,
            'moderation_today': m_today,
            'comments_day': c_day,
            'replies_day': r_day,
            'moderation_day': m_day,
            'comments_week': c_week,
            'replies_week': r_week,
            'moderation_week': m_week,
            'total_published': tot_pub,
        }

        if isinstance(accts_res,dict) and isinstance(accts_res.get('counts'),dict):
            data['web_only']=_safe_int(accts_res['counts'].get('webOnly'))
        elif not isinstance(accts_res,dict):
            data['accounts_unavailable']=True
        if not isinstance(stats_res,dict):
            data['stats_unavailable']=True
        if stats_res is not None or accts_res is not None or not cache_entry:
            if account_revision==getattr(self,'_account_view_revision',0):
                self._home_stats_cache[cache_key] = (now_ts, data)

        return data

    async def show_home(self,uid:int)->None:
        metrics=await self.get_main_menu_data(uid)
        text=self.format_main_menu(metrics)
        owner=self.owner(uid)
        menu=keyboard(
            [('▣ Мои задачи','tasks','primary')],
            [('＋ Создать задачу','create','success')],
            [('◇ Аккаунты','accounts',None),('◈ Прокси','proxies',None)],
            [('▤ Статистика','stats',None),('⚙ Настройки','settings',None)],
            [('◇ Подписка','access',None)]+([('▣ Панель владельца','admin','primary')] if owner else [])
        )
        await self.say(uid,text,menu)

    def leave_for_home(self,uid:int)->None:
        self.db.clear_draft(uid)

    def subscription_notice(self,uid:int,*,paid_term:str='')->tuple[str,dict]:
        user=self.db.user(uid) or {}
        expiry=user.get('expires_at',0)
        term=f'\nОплаченный срок · {h(paid_term)}.' if paid_term else ''
        home_route=getattr(self,'notification_home_route','home')
        access_route=getattr(self,'notification_access_route','access')
        if self.db.is_active(uid,self.cfg.owner_id):
            if self.cfg.hub_mode:
                title = 'Подписка оплачена' if paid_term else 'Подписка TikTok активна'
            else:
                title = '🎉 Оплата прошла! Подписка активна' if paid_term else '🎉 Доступ к '+BRAND_NAME+' открыт!'
            closing = '' if self.cfg.hub_mode else '\nПриятной работы!'
            text=f'<b>{h(title)}</b>\n\nПодписка действует до <b>{h(self.format_date(expiry))}</b>.{term}{closing}'
            rows=[[('Открыть главное меню',home_route,'success')],[('Моя подписка',access_route,None)]]
        else:
            title='Оплата подтверждена' if paid_term else 'Настройки подписки обновлены'
            text=f'<b>{title}</b>{term}\n\nПроверь текущий статус в разделе «Подписка».'
            rows=[[('Моя подписка',access_route,None)]]
        return soft_notice(text), keyboard(*rows)

    async def subscription_ready(self,uid:int,*,paid_term:str='')->None:
        await self.say(uid,*self.subscription_notice(uid,paid_term=paid_term))

    def bottom_keyboard(self)->dict:
        return HUB_MAIN_MENU_KEYBOARD if getattr(self.cfg,'hub_mode',False) else MAIN_MENU_KEYBOARD

    async def section_screen(self,uid,section,rich,plain,markup,*,fallback_keyboard=None):
        if isinstance(self.tg,Telegram):
            get_cover=getattr(self,'home_cover',None)
            cover=get_cover(section) if get_cover else None
            if cover:
                title,tag,body=rich.partition('</h2>')
                media_html=COVER_HTML[cover[0]]
                rich=title+tag+media_html+body if tag else media_html+rich
            return await self.tg.rich(uid,rich,plain,markup,fallback_keyboard=fallback_keyboard,
                                      media_file=cover,prefer_rich=section=='home')
        return await self.tg.rich(uid,rich,plain,fallback_keyboard or markup)

    async def access(self,uid:int)->None:
        user=self.db.user(uid) or {}
        owner = self.owner(uid)
        active = self.db.is_active(uid,self.cfg.owner_id)
        assigned = len(self.db.account_ids(uid))
        status = 'Владелец' if owner else 'Доступ ограничен' if user.get('blocked') else (
            'Активна до '+self.format_date(user.get('expires_at',0)) if active else 'Подписка не активна')
        rich,plain=screen(brand_title('Подписка'),[('Статус',status)])
        rich+=f'<p>Telegram ID · <code>{uid}</code></p>'
        plain+=f'\nTelegram ID · <code>{uid}</code>'
        hint=''
        rows=[]
        if owner:
            rows.append([('▣ Панель владельца','admin','primary')])
        elif user.get('blocked'):
            hint='Обратись к владельцу сервиса.'
        elif active:
            rich+=f'<p>Аккаунтов в пуле · <b>{number(assigned)}</b></p>'
            plain+=f'\nАккаунтов в пуле · <b>{number(assigned)}</b>'
            if assigned:
                rows.append([('＋ Новый заказ','create','success'),('◇ Мои аккаунты','accounts',None)])
            else:
                rows.append([('◇ Мои аккаунты','accounts','primary')])
        else:
            hint='Для доступа через владельца передай ему свой Telegram ID.'
        if not owner and not user.get('blocked') and hasattr(self,'payment_settings'):
            enabled,prices=self.payment_settings()
            pending=self.pending_invoice(uid)
            if pending or (enabled and prices and self.payment_client()):
                action='Открыть счёт' if pending else 'Продлить подписку' if active else 'Оплатить доступ'
                rows.append([(action,'pay','primary' if not active else None)])
                if not active:hint=''
        if hasattr(self.db,'redeem_promo') and not user.get('blocked') and not owner:
            rows.append([('◇ Промокод','promo',None)])
        likes_store=getattr(self,'likes_store',None)
        if not owner and not user.get('blocked') and likes_store and likes_store.user_has_wallet_activity(uid):
            rows.append([('💳 Баланс Proxima Likes','pl:wallet',None)])
        if hint:
            rich+='<p>'+h(hint)+'</p>'
            plain+='\n\n'+h(hint)
        await self.section_screen(uid,'access',rich,plain,keyboard(*rows,[HOME_BACK]))

    async def settings(self,uid:int)->None:
        text=('<b>⚙ Настройки</b>\n\n'
           f'├ Личный ID: <code>{uid}</code>\n'
           f'├ Назначено аккаунтов: <code>{len(self.db.account_ids(uid))}</code>\n'
           '├ Отчёты: Telegram Rich Messages\n'
           '└ Доступом управляет администратор команды.')
        await self.say(uid,text,keyboard([('◇ Доступ','access',None)],[('↶ Обзор','home',None)]))

    async def accounts(self,uid:int,page:int=0)->None:
        ids=self.db.account_ids(uid)
        if not ids:
            await self.say(uid,'<b>◇ Мои аккаунты</b>\n\nАккаунты ещё не назначены. Передай администратору свой ID.\n'
                           f'<code>{uid}</code>',keyboard([('↶ Обзор','home',None)]));return
        size=10
        page=min(page,(len(ids)-1)//size)
        visible=ids[page*size:(page+1)*size]
        nav=pagination('accounts_page:',page,(page+1)*size<len(ids))
        try:
            account_map=await self.assigned_accounts(visible)
            listing=[]
            for index,aid in enumerate(visible,page*size+1):
                item=account_map.get(aid,{})
                profile=item.get('profile') or {}
                name=profile.get('username')
                username='@'+name if isinstance(name,str) and re.fullmatch(r'[A-Za-z0-9_.]{1,32}',name) else f'Аккаунт {index}'
                status=ACCOUNT_STATUS[session_state(account_map.get(aid))]
                listing.append(f'<b>{h(username)}</b> · {status}')
            text=f'<b>◇ Мои аккаунты</b>\n{number(len(ids))} в пуле · стр. {page+1}\n\n'+'\n\n'.join(listing)
        except ApiError as exc:
            text='<b>◇ Мои аккаунты</b>\n\n'+safe_api_error(exc.code)
        await self.say(uid,text,keyboard(nav,[('▥ Сводка пула','accounts_summary','primary')],[('↶ Обзор','home',None)]))

    @staticmethod
    def account_status(status:str)->str:
        return ACCOUNT_STATUS[session_state({'status':status})]

    async def assign_account(self,uid:int,account_id:str)->str:
        account=await self.api.call('GET','/v1/accounts/'+account_id)
        if account.get('accountId')!=account_id:raise ApiError('invalid_response')
        if not self.db.assign(uid,account_id,allow_transfer=False):
            raise ValueError('Аккаунт занят или уже закреплён за другим участником. Проверь его карточку.')
        message='✓ Аккаунт назначен.'
        if account.get('status')!='active':
            status=self.account_status(str(account.get('status') or ''))
            message+='\n└ Сессия · '+h(status)+'\nПроверь её перед первым заказом.'
        return message

    async def assigned_accounts(self,ids:list[str])->dict:
        return await lookup_accounts(self.api,ids)

    def invalidate_account_views(self, uid:int|None=None)->None:
        self._account_view_revision = getattr(self,'_account_view_revision',0)+1
        if uid is None:
            getattr(self,'_account_view_snapshots',{}).clear()
            self._home_stats_cache.clear()
            return
        getattr(self,'_account_view_snapshots',{}).pop(uid,None)
        self._home_stats_cache.pop(f'user:{uid}',None)
        self._home_stats_cache.pop('owner',None)

    async def account_display_snapshot(self, uid:int, ids:list[str], *, refresh=False)->tuple[dict,int]:
        if not hasattr(self,'_account_view_snapshots'):
            self._account_view_snapshots={}
        key=tuple(ids)
        revision=getattr(self,'_account_view_revision',0)
        instant=time.monotonic()
        for cached_uid,entry in list(self._account_view_snapshots.items()):
            if instant-entry[1]>=20:
                self._account_view_snapshots.pop(cached_uid,None)
        if not refresh and (entry:=self._account_view_snapshots.get(uid)) and entry[0]==key:
            return entry[2],entry[3]
        records={}
        folder=self.db.member_import_folder(uid) if ids and hasattr(self.db,'member_import_folder') else None
        read_folder=getattr(self.api,'accounts_in_folder',None)
        if folder and read_folder:
            try:
                found=await read_folder(folder,expected_count=len(ids))
                if found.keys()==set(ids):
                    records=found
            except (ApiError,ValueError):
                pass
        if ids and not records:
            records=await self.assigned_accounts(ids)
        # Display snapshots contain only the fields read by the list and counters.
        # Actions and exports still resolve the accounts through their own fresh reads.
        snapshot={}
        for aid in ids:
            row=records.get(aid)
            if not isinstance(row,dict) or row.get('accountId')!=aid:
                continue
            profile=row.get('profile')
            snapshot[aid]={key:row[key] for key in ('accountId','status','folderId') if key in row}
            if isinstance(profile,dict) and isinstance(profile.get('username'),str):
                snapshot[aid]['profile']={'username':profile['username']}
        stamp=now()
        if revision==getattr(self,'_account_view_revision',0):
            self._account_view_snapshots[uid]=(key,time.monotonic(),snapshot,stamp)
        return snapshot,stamp

    async def pool_summary(self,uid:int,target:int)->None:
        if uid!=target and not self.owner(uid):return
        if not self.db.is_active(uid,self.cfg.owner_id):return await self.access(uid)
        ids=self.db.account_ids(target)
        back=f'adm:uaccounts:{target}' if self.owner(uid) else 'accounts'
        try:accounts,_=await self.account_display_snapshot(target,ids)
        except ApiError as exc:
            return await self.say(uid,safe_api_error(exc.code),keyboard([('↶ Аккаунты',back,None)]))
        counts=account_counts(ids,accounts)
        rows=[('Назначено',number(len(ids))),('Активные сессии',number(counts['active'])),
              ('Только веб',number(counts['web_only'])),
              ('Сессия истекла',number(counts['expired'])),('Ошибка проверки',number(counts['error'])),
              ('Статус неизвестен',number(counts['unknown'])),('Не найдены',number(counts['missing']))]
        if self.owner(uid):
            rows.insert(0,('Telegram ID',target))
            if ids and accounts:
                folders={str((item or {}).get('folderId') or '').strip() for item in accounts.values() if isinstance(item,dict)}
                if len(folders)==1:
                    only=next(iter(folders))
                    rows.append(('Папки в кабинете',f'1 ({only}) · OK' if only else 'Без папки'))
                elif len(folders)>1:
                    rows.append(('Папки в кабинете',f'! Смешано ({len(folders)})'))
        rich,plain=table_html('▥ Состояние пула',rows,'Статусы последней проверки сессий.')
        route = f'check_pool:{target}' if self.owner(uid) else 'check_pool'
        actions = [('✓ Проверить сессии',route,'primary')] if ids else []
        await self.tg.rich(uid,rich,plain,keyboard(actions,[('↶ Аккаунты',back,None)]))

    async def proxies(self,uid:int)->None:
        # Do not expose credentials, raw proxy gateways, or all workspace proxy records.
        ids=self.db.account_ids(uid)
        text=('<b>◈ Прокси</b>\n\n'
           f'Твой пул: <code>{len(ids)}</code> привязанных аккаунтов.\n'
           'Прокси управляются администратором. Адреса, логины и пароли здесь не отображаются.')
        if self.owner(uid):
            try:
                data=await self.api.proxies()
                text+='\n\nВсего записей в кабинете: <code>'+str(len(data.get('items',[])))+'</code>.'
            except ApiError:text+='\n\nНе удалось получить статистику прокси.'
        await self.say(uid,text,keyboard([('↶ Обзор','home',None)]))

    async def stats(self,uid:int)->None:
        local=self.db.recent_tasks(uid,200,include_hidden=True)
        counters={'published':0,'attempts':0,'moderation':0,'pending':0}
        samples=dict.fromkeys(counters,0)
        measured=0
        for item in local:
            try:
                snapshot=json.loads(item['snapshot_json'] or '{}')
            except (ValueError,TypeError):
                continue
            if not isinstance(snapshot,dict):
                continue
            seen=False
            for key in counters:
                value=snapshot.get(key)
                if ((type(value) is int and value>=0)
                        or (isinstance(value,str) and re.fullmatch(r'[0-9]{1,20}',value))):
                    counters[key]+=count(value)
                    samples[key]+=1
                    seen=True
            measured+=seen
        values=[(label,number(counters[key]) if samples[key] else 'Нет данных') for key,label in (
            ('attempts','Попытки'),('published','Подтверждено'),('moderation','На модерации'),('pending','Не подтверждено'))]
        detail=f'Последние заказы Proxima Soft · {number(len(local))}' if local else 'Заказов Proxima Soft пока нет.'
        caption=''
        if local and not measured:
            caption='По этим заказам пока нет данных о результатах.'
        elif measured < len(local):
            caption=f'Есть данные по {number(measured)} из {number(len(local))} заказов.'
        elif any(sample < measured for sample in samples.values()):
            caption='Некоторые показатели доступны не для всех заказов.'
        rich,plain=screen('▥ Статистика заказов',values if measured else (),subtitle=detail,caption=caption)
        owner=self.owner(uid)
        orders='bot_tasks:0' if owner else 'tasks'
        back='↶ Отчёты и расписание' if owner else '↶ Отчёты'
        await self.tg.rich(uid,rich,plain,keyboard(
            [('Мои заказы',orders,'primary')],
            [(back,'tools',None)]))

    async def tasks(self,uid:int,page:int=0,*,view:str='all')->None:
        owner = self.owner(uid)
        if view not in LOCAL_ORDER_VIEWS:
            return
        label,states=LOCAL_ORDER_VIEWS[view]
        fetch_limit = (page + 1) * 10 + 1
        soft_records = self.db.recent_tasks(uid, fetch_limit, 0, states=states)
        likes_store = getattr(self, 'likes_store', None)
        likes_records = []
        if likes_store is not None:
            likes_records, _ = likes_store.list_orders(user_id=uid, view=view, limit=fetch_limit, offset=0)

        merged = []
        for idx, t in enumerate(soft_records):
            merged.append({'_source': 'soft', '_tie_int': idx, 'created_at': int(t['created_at']), 'row': t})
        for o in likes_records:
            merged.append({'_source': 'likes', '_tie_int': int(o['id']), 'created_at': int(o['created_at']), 'row': o})
        merged.sort(key=lambda it: (-it['created_at'], 0 if it['_source'] == 'likes' else 1,
                                    -it['_tie_int'] if it['_source'] == 'likes' else it['_tie_int']))

        if page and len(merged) <= page * 10:
            page = 0
        slice_rows = merged[page * 10 : page * 10 + 10]
        has_more = len(merged) > (page + 1) * 10

        soft_counts = self.db.conn.execute(
            "SELECT COUNT(*) FILTER (WHERE state='queued'),COUNT(*) FILTER (WHERE state='failed') "
            "FROM tasks WHERE user_id=? AND hidden=0", (uid,)).fetchone()
        totals = dict(zip(('queued', 'failed'), soft_counts))
        if likes_store is not None:
            lk_counts = likes_store.conn.execute(
                "SELECT COUNT(*) FILTER (WHERE state IN ('reserved','waiting_supplier_balance')),"
                "COUNT(*) FILTER (WHERE state IN ('rejected','review')) "
                "FROM likes_orders WHERE user_id=?", (uid,)).fetchone()
            totals['queued'] = totals.get('queued', 0) + int(lk_counts[0] or 0)
            totals['failed'] = totals.get('failed', 0) + int(lk_counts[1] or 0)

        subtitle=f'{label} · Страница {page+1}' if page or has_more else (label if view!='all' else '')
        rich,plain=screen('Мои заказы',subtitle=subtitle)
        tabs=[(title+(f' · {number(totals[mode])}' if totals.get(mode) else ''),
               f'local_orders:{mode}:0','primary' if mode==view else None)
              for mode,(title,_) in LOCAL_ORDER_VIEWS.items()
              if mode not in totals or totals[mode] or mode==view]
        filters=[tabs[:3],tabs[3:]]
        rich+=''.join(button_row(*row) for row in filters if row)
        entries=[]
        for item_wrap in slice_rows:
            if item_wrap['_source'] == 'soft':
                task = item_wrap['row']
                action='task:'+task['task_id']
                name=task['display_name'][:60]
                status=task_status(task)
                kind=TASK_KIND_LABELS.get(task['kind'],'Заказ')
                snapshot=json.loads(task.get('snapshot_json') or '{}')
                progress='Обработано '+task_progress(snapshot) if type(snapshot.get('done')) is int else ''
                when=self.format_date(task['created_at'])
                if task['state']=='queued' and task.get('fire_at',0)>now():
                    when='Запуск с '+self.format_date(task['fire_at'])
            else:
                o = item_wrap['row']
                action = f'pl:o:{o["id"]}:{view}:{page}'
                name = f'№{o["id"]} · {o["display_username"]}'[:60]
                status = ORDER_STATUS_LABELS.get(o['state'], o['state'])
                kind = 'Proxima Likes'
                progress = f'{number(int(o["quantity"]))} лайков · {rub_display(int(o["total_k"]))}'
                when = self.format_date(o['created_at'])
            entry_html, text = order_entry(name, action, status, kind, progress, when)
            rich += entry_html
            plain += text.replace('<b>', f'<b>{len(entries)+1}. ', 1)
            entries.append([(f'Открыть {len(entries)+1} · {name[:39]}', action, None)])
        if not entries:
            empty={'all':'Заказов пока нет. Создай первый, чтобы следить за его статусом здесь.',
                   'open':'Сейчас нет заказов в очереди или в работе.',
                   'history':'Завершённые заказы появятся здесь.',
                   'queued':'Все заказы вышли из очереди.',
                   'failed':'Заказов с ошибками нет.'}[view]
            rich+='<p>'+h(empty)+'</p>'
            plain+='\n\n'+empty
        prefix='bot_tasks:' if owner else 'tasks_page:'
        if view!='all':
            prefix=f'local_orders:{view}:'
        likes_available=getattr(self,'likes_available_for_user',None)
        can_create=self.db.is_active(uid,self.cfg.owner_id) or bool(likes_available and likes_available(uid))
        action=('＋ Новый заказ','create','success') if can_create else ('Подписка','access',None)
        controls=[
            [*pagination(prefix,page,has_more),('Обновить',prefix+str(page),None)],
            [action],
            [('↶ Все задачи','tasks',None)] if owner else [],
            [HOME_BACK],
        ]
        full=keyboard(*filters,*entries,*controls)
        self.order_list_routes[uid]=prefix+str(page)
        self.order_list_routes.move_to_end(uid)
        if len(self.order_list_routes)>1024:self.order_list_routes.popitem(last=False)
        await self.section_screen(uid,'tasks',rich,plain,keyboard(*controls),fallback_keyboard=full)

    async def task(self,uid:int,task_id:str)->None:
        t=self.db.task(task_id,uid)
        if not t:
            await self.say(uid,'Задача не найдена.');return
        buttons=[[('▤ Отчёт','report:'+task_id,'primary'),('↻ Обновить','task:'+task_id,None)]]
        if t['state'] in ('running','starting','stopping') and t['upstream_id']:
            buttons.append([('✓ Проверить статусы','verify:'+task_id,None)])
            buttons.append([('■ Остановить','stopconfirm:'+task_id,'danger')])
        if t['state']=='completed' and t['kind']=='publish':
            buttons.append([('↻ Доответить','replyinfo:'+task_id,None),('◇ Долайкать','likeinfo:'+task_id,None)])
        if t['state']=='queued':buttons.append([('× Отменить из очереди','cancel:'+task_id,'danger')])
        buttons.append([('↶ Мои заказы','tasks',None)])
        await self.say(uid,task_view(t,timezone_name=self.cfg.timezone_name,
                                   queue_paused=t['state']=='queued' and not self.dispatch_active()),keyboard(*buttons))

    async def report(self,uid:int,task_id:str)->None:
        t=self.db.task(task_id,uid)
        if not t:return await self.say(uid,'Задача не найдена.')
        if not t['upstream_id']:return await self.say(uid,'Задача ещё не запущена.')
        try:
            report=await self.api.publication(t['upstream_id'])
            rich,plain=report_view(t,report)
            await self.tg.rich(uid,rich,plain,keyboard([('⇩ Экспорт','exports:'+task_id,None)],
                                                      [('↶ К задаче','task:'+task_id,None)]))
        except ApiError as exc:
            message=('Подробный отчёт будет доступен после завершения заказа. Текущая статистика — в карточке.'
                     if exc.code=='job_running' else safe_api_error(exc.code))
            await self.say(uid,message,keyboard([('↶ К заказу','task:'+task_id,None)]))

    def save_verified_snapshot(self,job:dict,result:dict|None,*,summary_only:bool=False)->bool:
        if not isinstance(result,dict) or result.get('id')!=job['upstream_id']:return False
        state=snapshot_state(result,job['state'])
        if not state:return False
        previous=json.loads(job.get('snapshot_json') or '{}')
        if previous.get('executionTimeLimit'):
            result={**result,'executionTimeLimit':True}
            if 'executionLimitSeconds' in previous:result['executionLimitSeconds']=previous['executionLimitSeconds']
        error='execution_failed' if state=='failed' else ''
        if state=='paused' and job['error_code'] in (PROXY_BUDGET_HOLD,'personal_proxy_required','purchased_proxy_required'):
            error=job['error_code']
        if state in ('running','paused') and job['error_code']=='manual_stop_requested':
            error='manual_stop_requested'
            result={**result,'manualStopRequested':True}
        return self.db.transition(job['task_id'],state,snapshot=result,error_code=error,expected_state=job['state'],
                                  expected_snapshot=job['snapshot_json'],summary_only=summary_only)

    async def change_task_execution(self,uid:int,job:dict,action:str)->bool:
        required={'pause':'running','resume':'paused'}.get(action)
        if not self.owner(uid) or not required or job['state']!=required or not job['upstream_id']:return False
        if action=='resume':
            buyer,mode=job['user_id'],job['proxy_mode']
            if job['error_code']=='manual_stop_requested' or self.db.proxy_budget_depleted(buyer,self.cfg.owner_id,mode):
                await self.say(uid,'Продолжение сейчас недоступно. Проверь статус заказа и трафик.')
                return False
            if ((mode in ('purchased','personal') or self.db.requires_paid_tokora(buyer,mode))
                    and not await proxy_resume_allowed(job,self.db,self.api,self.cfg,
                        getattr(self,'cabinet_dispatch_allowed',None),getattr(self,'member_dispatch_allowed',None))):
                await self.say(uid,'Проверь доступ трафера, состав аккаунтов, прокси и разрешение запуска. Заказ остаётся на паузе.')
                return False
            current=self.db.task(job['task_id'])
            if (not current or current['state']!='paused' or current['snapshot_json']!=job['snapshot_json']
                    or current['error_code']!=job['error_code'] or self.db.proxy_budget_depleted(buyer,self.cfg.owner_id,mode)):
                return False
        from urllib.parse import quote
        result=await self.api.call('POST','/v1/tasks/'+quote(job['upstream_id'],safe='')+'/'+action,retries=0)
        confirmed=snapshot_state(result,job['state']) if result.get('id')==job['upstream_id'] else None
        if confirmed is None:
            return False
        changed=self.save_verified_snapshot({**job,'error_code':''},result,summary_only=True)
        if changed and action=='resume' and snapshot_state(result,job['state'])=='running' and job['error_code']=='proxy_budget_exhausted':
            self.db.end_proxy_budget_pause(job['task_id'],now())
        self.db.log(uid,'task_'+action,job['task_id'])
        return True

    async def stop_task(self,job:dict)->None:
        # Record the user's intent before touching the provider. A background
        # budget refresh must not resume this order during an uncertain stop.
        snapshot={**json.loads(job['snapshot_json'] or '{}'),'manualStopRequested':True}
        if not self.db.transition(job['task_id'],job['state'],snapshot=snapshot,error_code='manual_stop_requested',
                                  expected_state=job['state'],expected_snapshot=job['snapshot_json']):
            raise ApiError('invalid_response')
        result=await self.api.stop(job['upstream_id'])
        if (not isinstance(result,dict) or result.get('id')!=job['upstream_id']
                or not snapshot_state(result,job['state'])):
            raise ApiError('invalid_response')
        current=self.db.task(job['task_id'])
        if current and current['state'] in ('running','paused','stopping'):
            self.save_verified_snapshot(current,{**result,'stopRequested':True},summary_only=True)

    async def order_limit_prompt(self,uid:int,limit:int,token:str,*,note:str='')->None:
        values=[('Можно одновременно',limit or 'До лимита кабинета'),('Занято сейчас',self.db.user_active_orders(uid))]
        buttons=[]
        for job in self.db.user_active_cards(uid):
            snapshot=json.loads(job['snapshot_json'] or '{}')
            progress=task_progress(snapshot) if type(snapshot.get('total')) is int and snapshot['total']>0 else 'Прогресс уточняется'
            values.append((job['display_name'][:55],f'{task_status(job)} · {progress}'))
            if job['state'] in ('running','paused') and job['upstream_id']:
                buttons.append([(f'Остановить · {job["display_name"][:27]}',f'ordstop:{job["task_id"]}:{token}',None)])
        rich,plain=screen('Одновременные заказы',values,subtitle=note,
            caption='Черновик сохранён. Его можно поставить в очередь или освободить место, остановив один из заказов.')
        await self.tg.rich(uid,rich,plain,keyboard([('Поставить в очередь','ordq:'+token,'success')],
            *buttons,[('Мои заказы','tasks',None),('Главное меню','home',None)]))

    async def queue_confirmed_order(self,uid:int,draft:dict,token:str)->None:
        if draft['mode']=='task_topup':
            source=self.db.task(draft['data']['source_task'],uid)
            if source:
                return await self.submit_topup(uid,source,draft['data']['kind'],token,allow_queue=True,
                    reply_photos_required=draft['data'].get('reply_photos_required',False),
                    confirmed=draft['data'])
        await self.submit(uid,allow_queue=True)

    async def order_limit_action(self,uid:int,data:str)->None:
        parts=data.split(':')
        if not self.db.is_active(uid,self.cfg.owner_id):return await self.access(uid)
        draft=self.db.draft(uid)
        token=parts[-1]
        if not draft or draft['step']!='review' or not token or draft['data'].get('wizard_token')!=token:
            return await self.say(uid,'Открой актуальный черновик, чтобы продолжить.',keyboard([('Черновик','wiz_continue',None)]))
        if draft['mode']=='task_topup' and now()-draft['updated_at']>600:
            return await self.say(uid,'Подтверждение устарело. Открой дополнительное действие в карточке заказа.')
        if parts[0]=='ordq':
            return await self.queue_confirmed_order(uid,draft,token)
        job=self.db.task(parts[1],uid)
        limit=self.db.user_active_limit(uid,self.cfg.owner_id)
        if not job or job['state'] not in ('running','paused') or not job['upstream_id']:
            return await self.order_limit_prompt(uid,limit,token,note='Выбранный заказ уже завершён или останавливается.')
        if parts[0]=='ordstop':
            return await self.say(uid,'Остановить заказ «'+h(job['display_name'])+'»?',keyboard(
                [('Да, остановить',f'ordstopok:{job["task_id"]}:{token}','danger')],
                [('Мои заказы','tasks',None),('К черновику','wiz_continue',None)]))
        try:
            await self.stop_task(job)
            note='Остановка запрошена. Место освободится после подтверждения.'
        except ApiError as exc:
            note=safe_api_error(exc.code)
        await self.order_limit_prompt(uid,limit,token,note=note)

    async def refresh_task(self,uid:int,job:dict,*,report_route:str='')->None:
        if job['upstream_id'] and job['state']!='reconcile':
            result=await self.api.task(job['upstream_id'])
            self.save_verified_snapshot(job,result)
        if report_route:
            return await self.task(uid,job['task_id'],report_route=report_route)
        await self.task(uid,job['task_id'])

    async def create(self,uid:int)->None:
        if not self.db.is_active(uid,self.cfg.owner_id):return await self.access(uid)
        if not self.db.account_ids(uid):
            return await self.say(uid,'Сначала администратор должен назначить тебе аккаунты.\nТвой ID: <code>'+str(uid)+'</code>')
        await self.say(uid,'<b>＋ Новая задача</b>\n\nВыбери действие:',keyboard(
          [('▣ Комментарии / ответы','new:publish','primary')],
          [('▤ Сбор комментариев','new:fetch',None)],
          [('◇ Лайки комментариев','new:commentlike',None)],
          [('↶ Обзор','home',None)]))

    async def begin(self,uid:int,kind:str)->None:
        if kind not in ('publish','fetch','commentlike'):return
        if not self.db.is_active(uid,self.cfg.owner_id) or not self.db.account_ids(uid):return await self.create(uid)
        self.db.save_draft(uid,kind,'name',{})
        await self.say(uid,'<b>Новая задача</b>\n\n1 / 4 · Введи название задачи (до 60 символов).\n\n/cancel — отмена')

    async def input_draft(self,uid:int,text:str)->None:
        draft=self.db.draft(uid)
        if not draft:return
        kind,step,data=draft['mode'],draft['step'],draft['data']
        if step=='review':return await self.say(uid,'Проверь параметры и нажми «Поставить в очередь» либо /cancel.')
        try:
            if step=='name':
                if not 1<=len(text.strip())<=60:raise ValueError('Название: от 1 до 60 символов.')
                data['name']=text.strip(); next_step='links'
                msg=('2 / 4 · Пришли ссылки на КОНКРЕТНЫЕ комментарии TikTok, каждый с новой строки (до 15).'
                    if kind=='commentlike' else
                    '2 / 4 · Отправь ссылки TikTok, по одной в строке (до 15). Можно присылать ID видео.')
            elif step=='links':
                data['links']=links(text)
                next_step='comments' if kind=='publish' else 'review'
                msg='3 / 4 · Отправь тексты комментариев, каждый с новой строки (до 30).' if kind=='publish' else ''
            elif step=='comments':
                data['comments']=lines(text)
                next_step='replies';msg='4 / 4 · Отправь тексты ответов на комментарии либо нажми «Пропустить».'
            elif step=='replies':
                data['replies']=lines(text); next_step='review';msg=''
            else:return
            self.db.save_draft(uid,kind,next_step,data)
            if next_step=='review':return await self.preview(uid)
            if next_step=='replies':
                await self.say(uid,msg,keyboard([('→ Пропустить ответы','skipreplies',None)]))
            else:await self.say(uid,msg)
        except ValueError as exc:
            await self.say(uid,'<b>Проверь ввод:</b> '+h(exc))

    async def preview(self,uid:int)->None:
        draft=self.db.draft(uid)
        if not draft or draft['step']!='review':return
        data=draft['data'];kind=draft['mode']
        mode={'publish':'Комментарии и ответы','fetch':'Сбор комментариев','commentlike':'Лайки комментариев'}[kind]
        text=(f'<b>▣ Проверка задачи</b>\n\n'
          f'├ Название: <b>{h(data["name"])}</b>\n'
          f'├ Режим: {mode}\n'
          f'├ Видео/ссылок: {len(data["links"])}\n'
          f'├ Текстов комментариев: {len(data.get("comments",[]))}\n'
          f'├ Текстов ответов: {len(data.get("replies",[]))}\n'
          f'└ Аккаунтов в пуле: {len(self.db.account_ids(uid))}\n\n'
          'Задача будет выполняться с назначенными тебе аккаунтами. Используй только материалы и аккаунты, на работу с которыми есть разрешение.')
        await self.say(uid,text,keyboard(
           [('✓ Поставить в очередь','submit','success')],
           [('× Отменить','discard','danger')]))

    async def submit(self,uid:int,*,allow_queue:bool=False)->None:
        draft=self.db.draft(uid)
        if not draft or draft['step']!='review':return await self.say(uid,'Черновик не найден.')
        if not self.db.is_active(uid,self.cfg.owner_id):return await self.access(uid)
        data=draft['data'];kind=draft['mode']
        try:
            vids=[]
            for url in data['links']:
                direct=VIDEO_ID.search(url)
                if url.isdecimal():video=url
                elif direct:video=direct.group(1)
                else:video=await self.api.resolve(url)
                if video not in vids:vids.append(video)
            if not vids:raise ValueError('Ссылки не распознаны')
            ids=self.db.account_ids(uid)
            payload={'awemeIds':vids,'assets':{'accountIds':ids},
                 'disableCommentPhotos':True,'disableReplyPhotos':True,'usePhoto':False}
            if kind=='publish':
                payload['assets'].update({'commentTexts':data['comments'],'replyTexts':data.get('replies',[])})
            elif kind=='commentlike':
                payload['likeLinks']=data['links']
                payload['likesPerComment']=1
            task_id=self.db.queue_task(uid,data['name'],kind,payload,max_daily=self.cfg.max_tasks_per_day,max_open=self.cfg.max_open_tasks)
            self.db.clear_draft(uid)
            await self.say(uid,'<b>✓ Задача создана</b>\n\nID: <code>'+task_id+'</code>\n'+
                ('Ожидает запуска по очереди.' if self.dispatch_active() else 'Добавлена в очередь, но запуск приостановлен администратором.'),
                keyboard([('▣ Открыть задачу','task:'+task_id,'primary')],[('↶ Обзор','home',None)]))
        except ApiError as exc:
            await self.say(uid,'Ошибка проверки ссылок: '+safe_api_error(exc.code)+'\nПопробуй ещё раз.')
        except ValueError as exc:
            await self.say(uid,'Ошибка задачи: '+h(exc))

    @staticmethod
    def _reply_topup_source(info:dict[str,Any],fallback_targets:int=0)->tuple[str,int,int]:
        raw_failed=info.get('failed')
        if raw_failed is None:
            raw_failed=info.get('failedComments')
        failed=max(0,int(raw_failed or 0))
        total_all=max(0,int(info.get('all') or 0))
        if failed>0:
            return 'failed',failed,max(0,int(info.get('videosFailed') or 0)) or max(0,fallback_targets)
        if total_all>0:
            return 'all',total_all,max(0,int(info.get('videosAll') or 0)) or max(0,fallback_targets)
        return '',0,0

    def reply_topup_template_allowed(self,uid:int,source:dict)->bool:
        return True

    @staticmethod
    def topup_personal_images(payload):
        images=payload.get('orderPhotos') or {}
        return images.get('replies',[]) if isinstance(images,dict) else []

    def topup_like_counts(self,info:dict,limits:dict)->tuple[int,int]:
        per_target=volume_maximum(limits,'likesPerItem')
        return (min(info.get('likesPerItem',0),per_target,volume_maximum(limits,'likesPerComment')),
                min(info.get('likesPerReply',0),per_target,volume_maximum(limits,'likesPerReply')))

    async def read_topup_info(self,upstream_id:str,kind:str)->dict:
        from urllib.parse import quote
        path='/v1/tasks/'+quote(upstream_id,safe='')+('/reply-topup' if kind=='reply' else '/like-topup')
        info=await self.api.call('GET',path)
        fields=('repliesPerComment','all','failed','failedComments','videosAll','videosFailed') if kind=='reply' else ('likesPerItem','likesPerReply')
        invalid=''
        if type(info.get('available')) is not bool:
            invalid='available'
        elif info['available']:
            if 'sourceJob' in info and info['sourceJob']!=upstream_id:
                invalid='sourceJob'
            elif kind=='reply' and 'replyPhotosRequired' in info and type(info['replyPhotosRequired']) is not bool:
                invalid='replyPhotosRequired'
            else:
                invalid=next((field for field in fields if field in info and
                              (type(info[field]) is not int or info[field]<0)),'')
        if invalid:
            error=ApiError('invalid_response',200,provider_message='Некорректное поле '+invalid,from_provider=True)
            if report:=getattr(self.api,'report_failed_request',None):
                report('call',('GET',path),error)
            raise error
        return info

    @staticmethod
    def _topup_reply_settings(original:dict,limits:dict,*,per_comment_raw:Any,comments_count:int)->tuple[int,int,int|None]:
        per_comment=max(1,min(int(per_comment_raw or 1),volume_maximum(limits,'repliesPerComment')))
        orig_settings=original.get('settings') if isinstance(original.get('settings'),dict) else {}
        orig_rpv=max(0,int(orig_settings.get('repliesPerVideo') or 0))
        per_video=min(max(orig_rpv,comments_count*per_comment,per_comment),volume_maximum(limits,'repliesPerVideo'))
        if 'likesPerReply' in limits:
            original_likes=orig_settings.get('likesPerReply')
            likes=min(original_likes,limits['likesPerReply']) if type(original_likes) is int and original_likes>0 else 0
        else:
            likes=None
        return per_comment,per_video,likes

    async def topup_info(self,uid:int,job:dict,kind:str,*,notice:str='')->None:
        if not self.db.is_active(uid,self.cfg.owner_id):return await self.access(uid)
        if kind not in TOPUP_ORDER_MODES:return
        if self.mode_restricted(uid, TOPUP_ORDER_MODES[kind]):
            return await self.say(uid,'Этот вид заказа доступен только владельцу.')
        if not job['upstream_id'] or job['state'] not in ('completed','stopped') or job['kind']!='publish':
            return await self.say(uid,'Дополнительный запуск доступен после завершения задачи.')
        if kind=='reply' and not self.reply_topup_template_allowed(uid,job):
            return await self.say(uid,'Для доотправки нужен доступный шаблон с текстами ответов из исходного заказа.',
                                  keyboard([('▧ Мои шаблоны','templates',None)]))
        try:
            info=await self.read_topup_info(job['upstream_id'],kind)
            if not info['available']:
                return await self.say(uid,'Для этой задачи дополнительные действия сейчас недоступны.')
            original=json.loads(job['payload_json'])
            limits=self.db.order_volume_caps()
            orig_ids=list(original.get('assets',{}).get('accountIds',[]))
            if self.owner(uid):
                ids=self.db.eligible_task_accounts(uid,orig_ids,self.cfg.owner_id)
                pool_changed=False
            else:
                ids=self.db.account_ids(uid)
                pool_changed=bool(ids) and set(orig_ids)!=set(ids)
            if not ids:
                return await self.say(uid,'Нет доступных назначенных аккаунтов.')
            base_targets=task_target_links_count(job)
            personal=self.topup_personal_images(original)
            photos_required=kind=='reply' and (info.get('replyPhotosRequired') is True or bool(personal))
            draft_data:dict[str,Any]={'source_task':job['task_id'],'kind':kind,'reply_photos_required':photos_required,
                                      'confirmed_account_ids':ids}
            if kind=='reply':
                title='Повторная отправка ответов'
                mode,amount,target_links=self._reply_topup_source(info,fallback_targets=base_targets)
                if not mode:
                    return await self.say(uid,'Нет доступных комментариев для повторного запуска ответов.')
                per_comment,per_video,likes=self._topup_reply_settings(
                    original,limits,per_comment_raw=info.get('repliesPerComment',1),comments_count=amount)
                planned=info.get('plannedRepliesFailed' if mode=='failed' else 'plannedRepliesAll')
                confirmed_planned=planned if (type(planned) is int and planned>=0) else None
                if mode=='failed':
                    extra=f'Режим · <b>доотправка неполных</b>\nНеполных основных комментариев: <code>{amount}</code>.'
                else:
                    extra=f'Режим · <b>все комментарии</b>\nДоступных основных комментариев для доотправки: <code>{amount}</code>.'
                if 'repliesPerComment' in limits or 'repliesPerVideo' in limits:
                    extra+=f'\nОтветов на комментарий · <code>{number(per_comment)}</code>.'
                    extra+=f'\nМакс. ответов на видео · <code>{number(per_video)}</code>.'
                elif confirmed_planned is not None:
                    extra+=f'\nЗапланировано ответов · <code>{number(confirmed_planned)}</code>.'
                if photos_required:
                    if not personal and not self.allow_photos(uid):
                        return await self.say(uid,'Для доотправки требуются фото. Доступ к фото выдаёт владелец.')
                    extra+=('\nБудут использованы твои изображения из исходного заказа.' if personal
                            else '\nСервис требует фото из материалов для ответов.')
                draft_data.update({'confirmed_reply_mode':mode,'confirmed_comments_count':amount,
                                   'confirmed_target_links':target_links,'confirmed_per_comment':per_comment,
                                   'confirmed_per_video':per_video,'confirmed_likes':likes,
                                   'confirmed_planned_replies':confirmed_planned})
            else:
                title='Дополнение лайков'
                comments,replies=self.topup_like_counts(info,limits)
                if not (comments or replies):
                    return await self.say(uid,'Цель для дополнительных лайков равна нулю.')
                extra=f'Цель лайков на комментарий / ответ · <code>{comments} / {replies}</code>.'
                draft_data.update({'confirmed_like_comments':comments,'confirmed_like_replies':replies,
                                   'confirmed_target_links':base_targets})
            if pool_changed:
                extra+=f'\nПул аккаунтов обновлён · <code>{len(ids)}</code> (в исходном заказе · <code>{len(orig_ids)}</code>).'
            token=token_hex(6)
            draft_data['wizard_token']=token
            self.db.save_draft(uid,'task_topup','review',draft_data)
            notice_block=('⚠ <b>'+h(notice)+'</b>\n\n') if notice else ''
            confirm_label='✓ Подтвердить пул и поставить в очередь' if pool_changed else '✓ Поставить в очередь'
            footer=('Повторный запуск будет отправлен с текущим пулом назначенных аккаунтов.' if pool_changed
                    else 'Повторный запуск формируется отдельной задачей с теми же назначенными аккаунтами.')
            await self.say(uid,'<b>↻ '+h(title)+'</b>\n\n'+notice_block+extra+'\n\n'+footer,
                keyboard([(confirm_label,'topup:'+token,'success')],[('↶ Назад','task:'+job['task_id'],None)]))
        except ApiError as exc:await self.say(uid,safe_api_error(exc.code))

    async def submit_topup(self,uid:int,source:dict,kind:str,token:str,*,reply_photos_required:bool=False,allow_queue:bool=False,confirmed:dict|None=None)->None:
        if not self.db.is_active(uid,self.cfg.owner_id):return await self.access(uid)
        if kind not in TOPUP_ORDER_MODES:return
        mode_required = TOPUP_ORDER_MODES[kind]
        if self.mode_restricted(uid, mode_required):
            return await self.say(uid,'Этот вид заказа доступен только владельцу.')
        if source['state'] not in ('completed','stopped') or not source['upstream_id'] or source['kind']!='publish':
            return await self.say(uid,'Исходная задача ещё не завершена.')
        if confirmed is None:
            cur_draft=self.db.draft(uid)
            if cur_draft and cur_draft['mode']=='task_topup' and cur_draft['data'].get('wizard_token')==token:
                confirmed=cur_draft['data']
        try:
            info=await self.read_topup_info(source['upstream_id'],kind)
            if self.mode_restricted(uid, mode_required):
                return await self.say(uid,'Этот вид заказа доступен только владельцу.')
            if not info['available']:return await self.say(uid,'Дополнительный запуск недоступен.')
            original=json.loads(source['payload_json'])
            limits=self.db.order_volume_caps()
            personal=self.topup_personal_images(original)
            with_photos=info.get('replyPhotosRequired') is True or bool(personal)
            expected_photos=bool(confirmed.get('reply_photos_required',reply_photos_required)) if confirmed else reply_photos_required
            if kind=='reply' and with_photos!=expected_photos and not (confirmed and 'confirmed_reply_mode' in confirmed):
                self.db.clear_draft(uid)
                return await self.topup_info(uid,source,kind)
            base_targets=task_target_links_count(source)
            orig_ids=list(original.get('assets',{}).get('accountIds',[]))
            if self.owner(uid):
                ids=self.db.eligible_task_accounts(uid,orig_ids,self.cfg.owner_id)
                if not ids:return await self.say(uid,'Нет доступных назначенных аккаунтов.')
            else:
                current_pool=self.db.account_ids(uid)
                if not current_pool:return await self.say(uid,'Нет доступных назначенных аккаунтов.')
                if confirmed and 'confirmed_account_ids' in confirmed:
                    if list(current_pool)!=list(confirmed['confirmed_account_ids']):
                        self.db.clear_draft(uid)
                        return await self.topup_info(uid,source,kind,notice='Состав назначенных аккаунтов изменился. Подтверди новый пул.')
                else:
                    eligible=self.db.eligible_task_accounts(uid,orig_ids,self.cfg.owner_id)
                    if set(eligible)!=set(current_pool):
                        self.db.clear_draft(uid)
                        return await self.topup_info(uid,source,kind,notice='Состав назначенных аккаунтов изменился. Подтверди новый пул.')
                ids=list(current_pool)
            payload={'assets':{'accountIds':ids},'disableCommentPhotos':True,'disableReplyPhotos':True,'usePhoto':False}
            if uid == self.cfg.owner_id:
                launch_data = json.loads(source['launch_payload_json']) if source.get('launch_payload_json') else {}
                source_folder = (original.get('accountFolder')
                                 if 'accountFolder' in original else launch_data.get('accountFolder'))
                if valid_task_folder(source_folder, allow_workspace=True):
                    payload['accountFolder'] = source_folder
            if kind=='reply':
                if not self.reply_topup_template_allowed(uid,source):
                    return await self.say(uid,'Для доотправки нужен доступный шаблон с текстами ответов из исходного заказа.',
                                          keyboard([('▧ Мои шаблоны','templates',None)]))
                mode,comments_count,target_links=self._reply_topup_source(info,fallback_targets=base_targets)
                if not mode:
                    return await self.say(uid,'Нет доступных комментариев для дополнительного запуска ответов.')
                per_comment,per_video,likes=self._topup_reply_settings(
                    original,limits,per_comment_raw=info.get('repliesPerComment',1),comments_count=comments_count)
                planned=info.get('plannedRepliesFailed' if mode=='failed' else 'plannedRepliesAll')
                if confirmed and 'confirmed_reply_mode' in confirmed:
                    planned_changed=(
                        confirmed.get('confirmed_planned_replies') is not None
                        and planned!=confirmed.get('confirmed_planned_replies')
                    )
                    if (
                        mode!=confirmed.get('confirmed_reply_mode')
                        or comments_count!=confirmed.get('confirmed_comments_count')
                        or target_links!=confirmed.get('confirmed_target_links')
                        or per_comment!=confirmed.get('confirmed_per_comment')
                        or per_video!=confirmed.get('confirmed_per_video')
                        or likes!=confirmed.get('confirmed_likes')
                        or with_photos!=expected_photos
                        or planned_changed
                    ):
                        self.db.clear_draft(uid)
                        return await self.topup_info(uid,source,kind,notice='Объём или режим доотправки изменился. Проверь новые параметры и подтверди заново.')
                texts=original.get('assets',{}).get('replyTexts',[])
                if not texts and not personal:return await self.say(uid,'Исходная задача не содержит сохранённых материалов для ответов.')
                if with_photos:
                    if not personal and not self.allow_photos(uid):
                        return await self.say(uid,'Для доотправки требуются фото. Доступ к фото выдаёт владелец.')
                    payload.update(usePhoto=True,disableReplyPhotos=False)
                    if personal:
                        payload['orderPhotos']={'replies':personal}
                if original.get('orderTemplate'):
                    payload['orderTemplate']=original['orderTemplate']
                if original.get('orderTemplateId'):
                    payload['orderTemplateId']=original['orderTemplateId']
                payload.update({'sourceJob':source['upstream_id'],'replySourceMode':mode,
                    'assets':{'accountIds':ids,'replyTexts':texts},
                    'settings':{'repliesPerComment':per_comment,'repliesPerVideo':per_video,
                                'delaySeconds':DEFAULT_ACCOUNT_DELAY,'uniqueText':False}})
                if likes is not None:
                    payload['settings'].update(likesPerComment=0,likesPerReply=likes,
                                               likeEnabled=bool(likes),likeComments=False,likeReplies=bool(likes))
                job_kind='publish'; label='Доответить'
            else:
                target_links=base_targets
                like_comments,like_replies=self.topup_like_counts(info,limits)
                if not (like_comments or like_replies):return await self.say(uid,'Цель для дополнительных лайков равна нулю.')
                if confirmed and 'confirmed_like_comments' in confirmed:
                    if (
                        like_comments!=confirmed.get('confirmed_like_comments')
                        or like_replies!=confirmed.get('confirmed_like_replies')
                        or target_links!=confirmed.get('confirmed_target_links')
                    ):
                        self.db.clear_draft(uid)
                        return await self.topup_info(uid,source,kind,notice='Параметры долайка обновились. Проверь и подтверди заново.')
                payload.update({'likeSourceJob':source['upstream_id'],'settings':{
                    'likesPerItem':like_comments,'likesPerComment':like_comments,'likesPerReply':like_replies,
                    'delaySeconds':DEFAULT_ACCOUNT_DELAY,'likeEnabled':True,'likeComments':bool(like_comments),'likeReplies':bool(like_replies)}})
                job_kind='commentlike';label='Долайкать'
            import sqlite3
            try:
                task_id=self.db.queue_task(uid,label+' · '+source['display_name'][:35],job_kind,payload,
                    followup_source=source['task_id'],followup_mode=kind,max_daily=self.cfg.max_tasks_per_day,
                    max_open=self.cfg.max_open_tasks,draft_token=token,target_count=target_links,
                    template_allowed=(lambda:self.reply_topup_template_allowed(uid,source)) if kind=='reply' else None,
                    ask_if_saturated=not allow_queue)
            except ActiveOrderLimit as exc:
                return await self.order_limit_prompt(uid,exc.limit,token)
            except sqlite3.IntegrityError:
                return await self.say(uid,'Такое дополнительное задание уже создано. Открой «Мои задачи».')
            await self.task(uid,task_id)
        except ApiError as exc:await self.say(uid,safe_api_error(exc.code))
        except ValueError as exc:await self.say(uid,h(exc))

    async def admins(self,uid:int)->None:
        if not self.owner(uid):return
        stats=self.db.counts()
        await self.say(uid,'<b>▣ Панель управления</b>\n\n'+ '\n'.join(f'├ {k}: <code>{v}</code>' for k,v in stats.items())+
          '\nЗапуск заданий: <b>'+('включён' if self.dispatch_active() else 'на паузе / выключен')+'</b>\n\n'
          '/grant ID DAYS — выдать доступ\n/revoke ID — заблокировать доступ\n/assign ID ACCOUNT_ID — назначить аккаунт\n/unassign ID ACCOUNT_ID — отвязать\n/health — диагностика Proxima\n/pool — первые 40 аккаунтов\n\n'
          'Подписки выдаются вручную.',
          keyboard([('↶ Обзор','home',None)]))

    async def health(self,uid:int)->None:
        if not self.owner(uid):return
        reads=(
            ('Аккаунты','accounts:read','/v1/accounts',{'limit':1}),
            ('Прокси','proxies:read','/v1/proxies',None),
            ('Настройки','settings:read','/v1/settings',None),
            ('Публикации','posts:read','/v1/posts',{'limit':1}),
            ('Материалы','materials:read','/v1/assets/awemeIds',None),
        )
        rows=[('Отправка заказов','Включена' if self.dispatch_active() else 'Отключена / на паузе')]
        try:
            tasks=await self.api.active_tasks()
            rows.append(('Задачи · tasks:read',f'✓ Доступ · активных {len(tasks)}'))
        except ApiError as exc:
            reference = ('\nID запроса · <code>'+h(public_system_text(exc.request_id))+'</code>') if exc.request_id else ''
            if exc.status==401 or exc.code=='api_key_invalid':
                return await self.say(uid,'<b>! Ключ доступа отклонён</b>\n\n'
                    'Обнови ключ доступа в настройках запуска. Затем перезапусти бота.'+reference)
            if exc.status==429:
                return await self.say(uid,safe_api_error(exc.code)+reference)
            rows.append(('Задачи · tasks:read',safe_api_error(exc.code)))

        async def check_read(label,scope,path,params):
            try:
                await self.api.call('GET',path,params=params,retries=0)
                result='✓ Доступ'
            except ApiError as exc:
                result='Нет права' if exc.status==403 else safe_api_error(exc.code)
            return label+' · '+scope,result

        rows.extend(await asyncio.gather(*(check_read(*item) for item in reads)))
        request_id = getattr(self.api, 'last_error_request_id', '')
        if request_id:
            rows.append(('ID последнего сбоя',public_system_text(request_id)))
        rich,plain=table_html('▣ Диагностика Proxima',rows,caption='Проверены права чтения.')
        await self.tg.rich(uid,rich,plain,keyboard([('↶ Панель владельца','admin',None)]))

    async def command(self,uid:int,text:str)->bool:
        parts=text.split()
        cmd=parts[0].split('@')[0].lower()
        if cmd in ('/start','/home'):
            if cmd=='/start':await self.say(uid,'Кнопка «Главное меню» закреплена внизу.',self.bottom_keyboard())
            if cmd=='/home':self.leave_for_home(uid)
            await self.show_home(uid);return True
        if cmd=='/cancel':
            self.db.clear_draft(uid);await self.say(uid,'Черновик отменён.');return True
        if cmd=='/tasks':
            await self.tasks(uid);return True
        if cmd=='/access':
            await self.access(uid);return True
        if cmd in ('/terms','/support'):
            await self.say(uid,'<b>'+h(brand_title('Поддержка'))+'</b>\nПо доступу и заказам обращайся к владельцу кабинета.')
            return True
        if cmd=='/help':
            await self.say(uid,'<b>'+h(BRAND_NAME)+'</b>\n/start — главное меню\n/tasks — заказы\n/cancel — отменить ввод\n/access — подписка');return True
        if cmd=='/pool':
            if not self.owner(uid):return True
            try:
                page=await self.api.account_page(0,40)
                content=['<b>◇ Аккаунты API · первые 40</b>']
                for a in page.get('accounts',[]):
                    account_id=str(a.get('accountId') or '')
                    profile=a.get('profile') or {}
                    content.append('├ <code>'+h(account_id)+'</code> · '+h(str(profile.get('username',''))[:32]))
                await self.say(uid,'\n'.join(content)[:4000])
            except ApiError as exc:await self.say(uid,safe_api_error(exc.code))
            return True
        if cmd in ('/admin','/health'):
            await (self.admins(uid) if cmd=='/admin' else self.health(uid));return True
        return False

    async def callback(self,uid:int,query:dict)->None:
        data=query.get('data','')
        if len(data)>80:return
        if data in ('home','access','settings'):
            if data=='home':self.leave_for_home(uid)
            await {'home':self.show_home,'access':self.access,'settings':self.settings}[data](uid)
        elif data=='accounts_summary':await self.pool_summary(uid,uid)
        elif data=='accounts':await self.accounts(uid)
        elif re.fullmatch(r'accounts_page:[0-9]{1,5}',data):
            await self.accounts(uid,int(data.split(':')[1]))
        elif data=='proxies':await self.proxies(uid)
        elif data=='stats':await self.stats(uid)
        elif data=='tasks':await self.tasks(uid)
        elif re.fullmatch(r'tasks_page:[0-9]{1,7}',data):
            await self.tasks(uid,int(data.split(':')[1]))
        elif match:=re.fullmatch(r'local_orders:(all|open|history|queued|failed):([0-9]{1,7})',data):
            await BotApp.tasks(self,uid,int(match[2]),view=match[1])
        elif data=='create':await self.create(uid)
        elif data=='admin':await self.admins(uid)
        elif data.startswith('new:'):
            await self.begin(uid,data.split(':',1)[1])
        elif data=='skipreplies':
            draft=self.db.draft(uid)
            if draft and draft['step']=='replies':
                self.db.save_draft(uid,draft['mode'],'review',{**draft['data'],'replies':[]})
                await self.preview(uid)
        elif data=='submit':await self.submit(uid)
        elif re.fullmatch(r'(?:ordq:|ordstop(?:ok)?:[0-9a-f]{8}:)[0-9a-f]{1,32}',data):
            await self.order_limit_action(uid,data)
        elif data=='discard':
            self.db.clear_draft(uid);await self.show_home(uid)
        elif data.startswith('topup:'):
            draft=self.db.draft(uid)
            token=data[6:]
            if not draft or draft['mode']!='task_topup' or draft['data'].get('wizard_token')!=token or time.time()-draft['updated_at']>600:
                return await self.say(uid,'Подтверждение устарело. Открой дополнительное действие в карточке заказа.')
            source=self.db.task(draft['data']['source_task'],uid)
            if source:
                await self.submit_topup(uid,source,draft['data']['kind'],token,
                                        reply_photos_required=draft['data'].get('reply_photos_required',False),
                                        confirmed=draft['data'])
        elif ':' in data:
            action,id_part=data.split(':',1)
            if not re.fullmatch('[0-9a-f]{8}',id_part):return
            job=self.db.task(id_part,uid)
            if not job:return await self.say(uid,'Нет доступа к этой задаче.')
            if action=='task':await self.task(uid,id_part)
            elif action=='refresh':await self.refresh_task(uid,job)
            elif action=='report':await self.report(uid,id_part)
            elif action=='replyinfo':await self.topup_info(uid,job,'reply')
            elif action=='likeinfo':await self.topup_info(uid,job,'like')
            elif action=='cancel':
                if self.db.cancel_queued(id_part,uid):await self.say(uid,'✓ Задача удалена из очереди.')
                else:await self.say(uid,'Задача уже запущена или отменена.')
            elif action=='stopconfirm':
                await self.say(uid,'Остановить задачу <code>'+id_part+'</code>?',keyboard(
                   [('■ Да, остановить','stop:'+id_part,'danger')],[('↶ Нет','task:'+id_part,None)]))
            elif action=='stop' and job['state'] in ('running','paused') and job['upstream_id']:
                try:
                    await self.stop_task(job)
                    await self.task(uid,id_part)
                except ApiError as exc:await self.say(uid,safe_api_error(exc.code))
            elif action=='verify' and job['upstream_id'] and job['kind']=='publish' and job['state'] in (
                    'running','paused','completed','stopped'):
                if not self.db.is_active(uid,self.cfg.owner_id):return await self.access(uid)
                launched=json.loads(job.get('launch_payload_json') or job['payload_json'])
                accounts=set(launched.get('assets',{}).get('accountIds',[]))
                if not accounts or accounts != set(self.db.eligible_task_accounts(uid,list(accounts),self.cfg.owner_id)):
                    return await self.say(uid,'Назначенные аккаунты изменились. Обратись к администратору.')
                try:
                    result=await self.api.verify(job['upstream_id'])
                    self.save_verified_snapshot(job,result,summary_only=True)
                    await self.task(uid,id_part)
                except ApiError as exc:await self.say(uid,safe_api_error(exc.code))

    async def _answer_callback_safe(self,callback_id:str)->None:
        try:await self.tg.answer_callback(callback_id)
        except TelegramError:pass

    async def handle(self,update:dict)->None:
        callback=update.get('callback_query')
        if callback:
            uid=int(callback['from']['id'])
            if (callback.get('message') or {}).get('chat',{}).get('type')!='private':return
            self.db.register(uid)
            # Run answerCallbackQuery concurrently with callback execution so clicks feel instant.
            ans_task=asyncio.create_task(self._answer_callback_safe(callback['id']))
            await asyncio.sleep(0)
            # Expired users can still inspect/cancel/stop their existing tasks.
            # Only creation/submission is gated by subscription.
            cb_data=callback.get('data','')
            # Button presses update the pressed message in place where possible.
            pressed=(callback.get('message') or {}).get('message_id')
            token = (self.tg.edit_in_place(uid, pressed)
                     if pressed and not callback.get('_preserve_message') and hasattr(self.tg, 'edit_in_place')
                     else None)
            body_error:BaseException|None=None
            try:
                if not self.db.is_active(uid,self.cfg.owner_id) and (cb_data in ('create','submit') or cb_data.startswith('new:')):
                    likes_available = getattr(self,'likes_available_for_user',None)
                    if not (cb_data in ('create','new:commentlike') and likes_available and likes_available(uid)):
                        return await self.access(uid)
                return await self.callback(uid,callback)
            except BaseException as exc:
                body_error=exc
                raise
            finally:
                if token is not None:self.tg.reset_edit(token)
                if isinstance(body_error,asyncio.CancelledError) and not ans_task.done():
                    ans_task.cancel()
                try:
                    await ans_task
                except BaseException:
                    if body_error is None:
                        raise
        msg=update.get('message')
        if not msg or msg.get('chat',{}).get('type')!='private':return
        if not msg.get('from'):return
        uid=int(msg['from']['id']); self.db.register(uid)
        text=(msg.get('text') or '').strip()
        if not text:return
        if text in MAIN_MENU_ALIASES:
            self.leave_for_home(uid);return await self.show_home(uid)
        if text.startswith('/'):
            if await self.command(uid,text):return
        if not self.db.is_active(uid,self.cfg.owner_id):
            if self.db.draft(uid):return await self.access(uid)
            return await self.show_home(uid)
        if self.db.draft(uid):return await self.input_draft(uid,text)
        await self.show_home(uid)

    async def handle_chat_update(self,item:dict)->None:
        try:
            await self.handle(item)
            return
        except ApiError as exc:
            log.warning('API error in chat update: HTTP %d',exc.status)
            error=safe_api_error(exc.code)
        except TelegramError as exc:
            log.warning('Telegram response failed: HTTP %d',exc.code)
            if exc.code in (403,429) or exc.code>=500:return
            error='Telegram не смог показать этот экран. Открой его заново.'
        except Exception as exc:
            log.warning('Chat update failed: %s',type(exc).__name__)
            error='Произошла ошибка. Попробуй повторить действие.'
        uid=((item.get('message') or item.get('callback_query') or {}).get('from') or {}).get('id')
        if uid:
            try:await self.say(int(uid),error)
            except Exception:pass

    async def run(self)->None:
        await UpdateInbox(self).run()
