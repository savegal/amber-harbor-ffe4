"""Proxima Soft full interface: independent per-user jobs, branded reports,
Telegram Rich Messages, media uploads and owner-only shared workspace actions.

The provider workspace is shared; accounts, proxies, materials, post drafts and
settings are NEVER exposed for member mutations across user boundaries.
"""
from __future__ import annotations
import asyncio
from base64 import b64decode
import csv
from datetime import datetime, timezone
from hashlib import blake2s
import time
import io
import json
import logging
import re
from secrets import token_hex
from urllib.parse import parse_qsl, quote, urlencode, urlsplit, urlunsplit
from zoneinfo import ZoneInfo
from .account_checks import PoolChecks, read_workspace_account_check, start_workspace_account_check, stop_workspace_account_check
from .account_console import AccountConsoleMixin, public_account_username
from .account_import_ui import AccountImportUI
from .accounts import ACCOUNT_STATUS, account_health_summary, check_status, pool_burn_warnings, session_state, valid_task_folder
from .bot import BotApp, HUB_OFFERS_LABEL, HUB_TIKTOK_LABEL, MAIN_MENU_ALIASES, PUBLICATION_REPORT_KINDS, safe_api_error
from .admin_panel import AdminPanelMixin, ORDERS_WITH_VIDEOS, csv_safe
from .catalog import (
    HIDEABLE_ORDER_MODES, MODES, OWNER_ONLY, MODE_KIND, TEMPLATE_EXCLUDED_MODES,
    limited_lines, parse_targets, validate_like_links, build_payload, validate_task_options, validate_feedwarm, is_tiktok_url,
    PHOTO_LABELS, photo_choices, task_photo_fields,
    order_settings, parse_fetch_count,
    collected_reply_targets, read_collected_targets, is_collection_reply, valid_collection_targets, validate_reply_links,
    DEFAULT_ACCOUNT_DELAY, MAX_REPLY_INPUT_LINES, MAX_REPLY_LINK_LENGTH, order_task_options,
    validate_username_targets, video_search_terms, edit_video_search_terms, video_search_settings,
    distinct_reply_links, video_target,
)
from .api import ACCOUNT_FOLDER_ID, ApiError, Telegram, TelegramError, scan_active_tasks
from .db import (ORDER_DRAFT_MODES, QUEUED_POOL_CHANGE, TERMINAL_STATES, ActiveOrderLimit, now, payload_account_ids,
                 settlement_deadline, task_execution_limit_seconds, task_updates_live)
from .export_parts import EXPORT_PART_BYTES, ExportParts
from .live_cards import LiveCards, POLL_SECONDS, workspace_task_updates_live
from .operations import POOL_WRITE_OPERATIONS, declared_operations, load_spec, operation_channel, operation_plan, valid_body
from .brand import soft_notice
from .message_privacy import neutral_text
from .presentation import (MODE_SYMBOLS, account_launch_rejected, error_breakdown, h, keyboard, minutes_label, number, pagination, report_view,
                           result_status, state_label, task_view, task_rich, table_html, rich_table, rich_time,
                           TASK_KIND_LABELS, task_progress, task_state_text,
                           REPLY_CHECK_NOTE, task_has_replies, empty_video_search, public_system_text)
from .worker import snapshot_state
from .proxy_upload import PROBE_STEP, UPLOAD, proxy_document
from .proxy_console import ProxyConsoleMixin, execute_pool_operation
from .personal_proxies import PersonalProxiesMixin
from .flash_ui import FLASH_DELIVERY, FlashMixin
from .flash_lite import LITE_CHECKING, LITE_EXHAUSTED, LITE_FAILED
from .order_templates import (LocalTemplatesMixin, MEDIA_TEMPLATE_MODES, TEMPLATE_LABELS, COMMENT_TEMPLATE_MODES,
    TEMPLATE_TEXT_LENGTH, TEMPLATE_TEXT_LINES, template_materials,
    template_matches, template_order_values, template_texts, task_order_mode,
                              template_input_steps, template_values, template_mode)
from .order_form import (order_fields, field_value, field_text, parse_field, set_field,
                         complete_order_form, form_rows, edit_order_form, VOLUME_KEYS, preset_rows, parse_volume_message,
                         publication_blocks, reply_quantity, volume_example)
from .order_limits import FORM_LIMITS, VOLUME_RULES, default_fetch_count, fetch_quick_rows, volume_maximum
from .media_order_form import MediaOrderFormMixin
from .order_images import OrderImagesMixin, PLACEMENTS, image_placements, valid_order_images
from .personal_settings import PersonalSettingsMixin
from .payments import PaymentsMixin
from .proxy_traffic_ui import ProxyTrafficMixin
from .proxy_traffic import LITE_ACTIVATING, PROXY_BUDGET_HOLD, PROXY_SOURCE_LABELS
from .home_cover import HOME_COVER_DRAFT, HomeCoverMixin
from .likes_service import LikesService
from .likes_store import LikesStore
from .likes_ui import LikesUI
from .provider_alerts import diagnostic_section, diagnostic_value, report_diagnostics
from .order_analytics import OrderAnalyticsMixin
from .order_quality import PUBLICATION_KINDS, TEMPLATE_REUSE_THRESHOLD, low_publication_rate, template_reuse, text_variants
from .rich_ui import HOME_BACK, HOME_TITLE, screen, button_row, disclosure, home_card, order_entry, order_launch, kv_block, callout_block, compose_screen
from .updates import TOKEN_TEXT

log=logging.getLogger(__name__)

SAFE_ID=re.compile(r'^[a-zA-Z0-9_-]{1,128}$')
COLLECTED_VIEWS={'all':'Все','comments':'Комментарии','replies':'Ответы'}
COLLECTED_SORTS={'tiktok':'Порядок сбора','new':'Сначала новые','old':'Сначала старые'}
FOLDER_OPERATIONS={'postAccountFolders','putAccountFoldersById'}
LEGACY_SETTINGS_PANELS={'settings','presets','settlement','preset_new','posts_settings'}
# The live entries endpoint accepts 1–100 even though OpenAPI declares 200.
EXPORT_ENTRIES_PAGE_SIZE=100
NATIVE_LINK_EXPORT_KINDS={'publish','keyword_reply','feedwarm'}
POST_STATUS_LABELS={
    'queued':'В очереди','uploading':'Загрузка медиа','submitting':'Отправка поста',
    'pending':'Обработка','moderation':'На модерации','published':'Опубликовано',
    'rejected':'Отклонено','failed':'Ошибка','unknown':'Результат неизвестен',
    'cancelled':'Отменено','unconfirmed':'Не подтверждено','not_published':'Публикация не состоялась',
}

# Explicit UI operations. Each path exists in bundled OpenAPI; placeholders are
# filled only from server-validated IDs, never arbitrary URL input.
ADMIN_ACTIONS={
    'posts_pause':('POST','/v1/posts/queue/pause',{}),
    'posts_resume':('POST','/v1/posts/queue/resume',{}),
    'posts_refresh':('POST','/v1/posts/queue/refresh',{}),
    'posts_cancel_queued':('POST','/v1/posts/queue/cancel-queued',{}),
    'posts_clear_history':('POST','/v1/posts/queue/clear-history',{}),
}
# Destructive actions require a two-step confirmation rather than trusting a
# stale callback or freeform user text.
DESTRUCTIVE={'accounts_check_stop','posts_cancel_queued','posts_clear_history'}
PROMPTS={
 'name':'Введи короткое название, чтобы найти заказ в списке. До 60 символов.',
 'videos':'Отправь ссылки TikTok или ID видео сообщением либо UTF-8 TXT. Одна ссылка или ID на строку, до 100 строк. Подойдут обычные и короткие ссылки.',
 'fetch_count':'Сколько комментариев собрать с каждого видео?',
 'fetch_keywords':'По каким ключевым словам собирать комментарии? Отправь слова или фразы по одной на строку. Можно пропустить — собрать без фильтра.',
 'fetch_replies':'Собирать также ответы под комментариями? По умолчанию — без ответов.',
 'comments':'Отправь тексты комментариев сообщением или TXT. Один текст на строку, до 100 строк.',
 'replies':'Отправь тексты ответов сообщением или TXT. Один текст на строку, до 100 строк.',
 'reply_links':'Пришли ссылки на комментарии TikTok или пары «ID видео:ID комментария». До 300 непустых строк, каждая до 2048 символов. Подойдёт сообщение или UTF-8 TXT.',
 'like_links':'Нужна именно ссылка на комментарий, а не на видео. Пришли ссылки на комментарии TikTok или пары «ID видео:ID комментария». До 300 строк, сообщением или UTF-8 TXT.',
 'likes':'Сколько лайков необходимо на комментарий? Целое число 1–100.',
 'keywords':'Какие фразы искать в комментариях под этими видео? Пришли до 100 фраз, по одной на строку.',
 'warm_json':'Напиши тему сбора. Например, <code>обзор телефона</code>. Можно указать до 20 тем, по одной на строку.',
 'options':'Выбери объём и действия для этого заказа. Нажми на параметр, чтобы изменить его.',
 'when':'Поставь задачу в очередь сейчас или укажи дату и время в формате <code>ДД.ММ.ГГГГ ЧЧ:ММ</code> ({zone}).',
}

STEP_LABELS={
    'name':'Название','videos':'Ссылки на видео','comments':'Тексты комментариев','replies':'Тексты ответов',
    'fetch_count':'Лимит сбора','fetch_replies':'Сбор ответов','fetch_keywords':'Фразы для сбора',
    'reply_links':'Ссылки для ответов','like_links':'Ссылки для лайков','likes':'Количество лайков',
    'keywords':'Ключевые фразы','warm_json':'Параметры поиска','options':'Объём и действия','when':'Время запуска',
    'review':'Проверка заказа',
}

ORDER_LIMIT_LABELS={
    'commentsPerVideo':'Комментариев на видео',
    'repliesPerVideo':'Ответов на видео',
    'repliesPerComment':'Ответов на комментарий',
}
FETCH_OPTION_KEYS={'fetch_count':{'fetchCount','collectAll'},'fetch_replies':{'includeReplies'}}
TARGET_VOLUME_KEYS={'videos':'videos','reply_links':'replyLinks','like_links':'likeLinks'}
REVIEW_EDIT_STEPS={'edit_options':'options','edit_when':'when','edit_search':'warm_json',
                   'edit_name':'name',
                   'edit_fetch_count':'fetch_count','edit_fetch_replies':'fetch_replies','edit_fetch_keywords':'fetch_keywords',
                   'edit_likes':'likes','edit_keywords':'keywords'}


def order_settings_rows(mode:str,settings:dict)->list[tuple[str,str|int]]:
    if mode=='fetch':
        count=settings.get('fetchCount')
        if settings.get('collectAll'):
            limit='Все доступные'
        elif count:
            limit=f'До {number(count)}'
            if settings.get('collectAll') is None:
                limit+=' при выключенном сборе всех'
        else:
            limit='По настройкам кабинета'
        replies={True:'Собирать',False:'Пропустить'}.get(settings.get('includeReplies'),'По настройкам кабинета')
        return [('Лимит комментариев',limit),('Ответы под комментариями',replies)]
    return [(label,settings[key]) for key,label in ORDER_LIMIT_LABELS.items() if settings.get(key) is not None]


def pth_id(value:str)->str:
    if not SAFE_ID.fullmatch(str(value)):raise ValueError('Invalid ID')
    return quote(str(value),safe='')


def post_plan_expired(plan:dict)->bool:
    expires=plan.get('expiresAt')
    if type(expires) is not int or expires<=0:
        return False
    return (expires/1000 if expires>=1_000_000_000_000 else expires)<=time.time()


def post_plan_ready(plan:dict)->bool:
    return (plan.get('state')=='ready' and not plan.get('error')
            and type(plan.get('queued',0)) is int and plan.get('queued',0)==0
            and (plan.get('expiresAt') is None or type(plan['expiresAt']) is int and plan['expiresAt']>0)
            and type(plan.get('postsTotal')) is int and plan['postsTotal']>0 and not post_plan_expired(plan))


def post_plan_selection(plan:dict)->str:
    selected={key:plan.get(key) for key in ('id','postsTotal','accepted','accounts','drafts','settings')}
    return blake2s(json.dumps(selected,sort_keys=True,ensure_ascii=False).encode()).hexdigest()


def select_items(data:dict,keys=('items','accounts','proxies','schedules','drafts','posts'))->list[dict]:
    for k in keys:
        if isinstance(data.get(k),list):return data[k]
    return []


def owner_list_page(items:list, key:str, page:int, size:int):
    page = min(page, max(0, (len(items)-1)//size))
    start = page*size
    nav = pagination(f'owner_show:{key}:', page, start+size < len(items))
    return items[start:start+size], page, nav


def public_comment_query(name:str,value:str)->bool:
    if name not in ('comment_id','reply_id','cid','parent_comment_id'):
        return False
    if re.fullmatch(r'[0-9]{1,30}',value):
        return True
    if name!='cid' or not re.fullmatch(r'[A-Za-z0-9_-]{1,40}={0,2}',value):
        return False
    try:
        decoded=b64decode(value+'='*(-len(value)%4),altchars=b'-_',validate=True)
    except ValueError:
        return False
    return bool(re.fullmatch(rb'[0-9]{10,30}',decoded))


def public_result_link(value, *, submitted:bool=False)->str:
    limit=MAX_REPLY_LINK_LENGTH if submitted else 1000
    if not isinstance(value,str) or len(value)>limit or not is_tiktok_url(value):
        return ''
    url=urlsplit(value)
    if url.scheme!='https' and not submitted:return ''
    query=[(name,item) for name,item in parse_qsl(url.query) if public_comment_query(name,item)]
    return urlunsplit((url.scheme,url.netloc,url.path,urlencode(query),''))


def public_result_id(value)->str:
    return value if isinstance(value,str) and re.fullmatch(r'[0-9]{1,30}',value) else ''


def public_video_link(value)->str:
    """Open an original video even when the API supplies only its numeric ID."""
    if not isinstance(value,str):return ''
    pair=re.fullmatch(r'([0-9]{1,30})\s*[:\s]\s*[0-9]{1,30}',value)
    video_id=public_result_id(value) or (pair.group(1) if pair else '')
    if video_id:return 'https://www.tiktok.com/share/video/'+video_id
    link=public_result_link(value)
    if not link:return ''
    match=re.search(r'/video/([0-9]{1,30})(?:/|$)',urlsplit(link).path)
    if match:return 'https://www.tiktok.com/share/video/'+match.group(1)
    return link


def submitted_order_links(payload:dict)->list[tuple[str,str]]:
    saved=payload.get('submittedTargets')
    saved=saved if isinstance(saved,dict) else {}
    links=[]
    for key in ('awemeIds','replyLinks','likeLinks'):
        values=saved.get(key,payload.get(key))
        if not isinstance(values,list):
            continue
        for value in values:
            if not isinstance(value,str):
                continue
            link=public_result_link(value,submitted=True)
            if link:
                links.append((link,link))
                continue
            parts=value.rsplit(maxsplit=1)
            if len(parts)==2 and public_result_id(parts[1]) and (link:=public_result_link(parts[0],submitted=True)):
                links.append((f'{link} · ID комментария {parts[1]}',link))
            elif link:=public_video_link(value):
                links.append((value,link))
    return list(dict.fromkeys(links))


def order_video_links(*sources:dict)->list[str]:
    links=[]
    for source in sources:
        for item in source.get('awemes') or []:
            if isinstance(item,dict):
                link=public_video_link(item.get('awemeId')) or public_video_link(item.get('url'))
                if link:links.append(link)
        for key in ('awemeIds','replyLinks','likeLinks'):
            values=source.get(key)
            if isinstance(values,list):
                links.extend(link for value in values if (link:=public_video_link(value)))
        if isinstance(source.get('commentTargets'),list):
            for item in source['commentTargets']:
                if isinstance(item,dict) and (link:=public_video_link(item.get('videoId'))):
                    links.append(link)
    return list(dict.fromkeys(links))


def _payload_for_video_links(snapshot:dict,payload:dict,launch_payload:dict|None=None)->dict:
    """Prefer resolved launch targets so short links are not shown twice beside snapshot IDs."""
    if launch_payload:
        return launch_payload
    if order_video_links(snapshot):
        filtered=dict(payload)
        for key in ('awemeIds','replyLinks','likeLinks'):
            if isinstance(filtered.get(key),list):
                filtered[key]=[
                    item for item in filtered[key]
                    if (link:=public_video_link(item)) and link.startswith('https://www.tiktok.com/share/video/')
                ]
        return filtered
    return payload


def result_username(item:dict)->str:
    value=item.get('text')
    if item.get('kind')=='username' and isinstance(value,str) and re.fullmatch(r'@?[A-Za-z0-9_]{1,32}',value):
        return '@'+value.lstrip('@')
    return ''


def task_entry_page(data:dict,offset:int,limit:int)->tuple[list[dict],bool]:
    items=data.get('items')
    more=data.get('more',False)
    returned_offset=data.get('offset',offset)
    total=data.get('total')
    if (not isinstance(items,list) or len(items)>limit or any(not isinstance(item,dict) for item in items)
            or type(returned_offset) is not int or returned_offset!=offset or type(more) is not bool
            or (more and not items) or ('total' in data and (type(total) is not int or total<0))
            or (type(total) is int and (len(items)>max(0,total-offset) or (more and offset+len(items)>=total)))):
        raise ApiError('invalid_response')
    return items,more


def export_csv_row(item:dict,fields:tuple[str,...],*,member:bool=False)->dict:
    kinds = {'comment':'Комментарий','reply':'Ответ','video':'Видео','like':'Лайк','username':'Пользователь'}
    value=item.get('text')
    text=value[:1800] if isinstance(value,str) else ''
    if member:text=neutral_text(text)
    if text.lstrip().startswith(('=','+','-','@')) or text.startswith(('\t','\r','\n')):
        text="'"+text
    values = {
        'kind': kinds.get(str(item.get('kind')), 'Запись'),
        'awemeId': public_result_id(item.get('awemeId')),
        'cid': public_result_id(item.get('cid')),
        'text': text,
        'outcome': result_status(item.get('outcome')),
        'url': public_result_link(item.get('url')),
    }
    if 'username' in fields:
        username=result_username(item).lstrip('@')
        values['username']=neutral_text(username) if member else username
    for key in ('status','confirmed','goal','failed','mentions'):
        if key in fields and type(item.get(key)) is int:
            values[key] = item[key]
    timestamp = item.get('at')
    if isinstance(timestamp,str):
        try:
            values['at'] = datetime.fromisoformat(timestamp).isoformat()
        except ValueError:
            pass
    return {key:csv_safe(value) for key,value in values.items()}


class ProximaApp(HomeCoverMixin, PaymentsMixin, FlashMixin, ProxyTrafficMixin, PersonalProxiesMixin, OrderAnalyticsMixin, OrderImagesMixin, PersonalSettingsMixin, MediaOrderFormMixin, LocalTemplatesMixin, AccountConsoleMixin, ProxyConsoleMixin, AdminPanelMixin, BotApp):
    def __init__(self, config, db, tg, api):
        super().__init__(config, db, tg, api)
        self.db.owner_id = config.owner_id
        for saved in self.db.conn.execute('SELECT user_id,settings_json FROM user_preferences').fetchall():
            prefs=json.loads(saved['settings_json'])
            if 'last_videos' in prefs:
                prefs.pop('last_videos')
                self.db.set_preferences(saved['user_id'],prefs)
        self.live_cards=LiveCards(self)
        self.workspace_tasks_return='tasks'
        self.account_imports=AccountImportUI(self)
        self.pool_checks=PoolChecks(self)
        self.init_order_images()
        self.init_payments()
        self.init_flash()
        self.mount_likes_system()

    def mount_likes_system(self, store: LikesStore | None = None, service: LikesService | None = None) -> None:
        if store is None:
            cipher = getattr(self, 'payment_cipher', None)
            store = LikesStore(self.db, cipher_provider=cipher)
        if service is None:
            session = getattr(self, 'payment_session', None) or getattr(self.tg, 'session', None) or getattr(self.api, 'session', None)
            service = LikesService(
                store,
                session=session,
                owner_id=self.cfg.owner_id,
                tg=self.tg,
                outbox=getattr(self, 'notification_outbox', None),
                is_hub_mode=lambda: bool(self.cfg.hub_mode),
            )
        self.likes_store = store
        self.likes_service = service
        self.likes_ui = LikesUI(self, store, service)

    def likes_available_for_user(self, uid: int) -> bool:
        return bool(self.likes_ui.can_use_balance(uid) and self.likes_store.likes_available_for_workers()
                    and not self.mode_restricted(uid, 'commentlike'))

    def is_likes_key_message(self, uid: int, message: dict) -> bool:
        return bool(hasattr(self, 'likes_ui') and self.likes_ui.is_pending_key_message(uid, message))

    def soft_proxy_source_label(self, uid: int) -> str:
        mode = self.db.order_proxy_mode(uid)
        if self.db.owner_requires_pinned_proxies(uid):
            return 'Твои прокси · с проверкой закрепления'
        if mode == 'personal':
            return 'Твои прокси'
        if mode == 'purchased':
            return 'Твой пакет прокси'
        return 'Общие прокси кабинета'

    def pack_owner_route(self,callback:str)->str:
        route='route:'+blake2s(callback.encode(),digest_size=12).hexdigest()
        self.db.save_owner_route(self.cfg.owner_id,route,callback)
        return route

    def owner_keyboard(self,*rows)->dict:
        return keyboard(*rows,pack=self.pack_owner_route)

    @property
    def schedule_zone(self):
        return ZoneInfo(self.cfg.timezone_name)

    def restricted_modes(self) -> frozenset[str]:
        modes = set(self.cfg.restricted_modes) | OWNER_ONLY
        for mode, restricted in self.db.order_mode_access().items():
            if mode in MODES and mode not in OWNER_ONLY:
                if restricted:
                    modes.add(mode)
                else:
                    modes.discard(mode)
        return frozenset(modes)

    def set_mode_restricted(self, mode: str, restricted: bool) -> None:
        if (mode not in MODES and mode not in MEDIA_TEMPLATE_MODES) or mode in OWNER_ONLY:
            raise ValueError('Доступ к этому виду заказа изменить нельзя.')
        self.db.set_order_mode_access(self.cfg.owner_id, mode, restricted)

    def mode_restricted(self,uid:int,mode:str)->bool:
        if mode in HIDEABLE_ORDER_MODES and not self.db.order_mode_visible(mode):
            return True
        if mode == 'source_reply':
            mode = 'reply_links'
        if mode in MEDIA_TEMPLATE_MODES:
            return not self.owner(uid) or self.db.order_mode_access().get(mode,not self.cfg.media_orders_default)
        return not self.owner(uid) and mode in self.restricted_modes()

    def template_hint(self,uid,template,comments,replies):
        variants=text_variants(comments,replies)
        if template_reuse(self.db,uid,template,variants)>=TEMPLATE_REUSE_THRESHOLD:
            return ('Шаблон использован минимум в 20 заказах подряд с теми же текстами. '
                    'Конверсия может снизиться. Попробуй обновить тексты или добавить больше вариантов.')
        return ''

    async def notify_low_publication_rates(self):
        alerts=self.db.conn.execute('''SELECT t.* FROM order_quality_alerts a JOIN tasks t ON t.task_id=a.task_id
            WHERE a.sent_at=0 AND a.retry_at<=? AND t.settle_poll_at=0 ORDER BY t.updated_at,t.task_id LIMIT 10''',(now(),)).fetchall()
        for alert in alerts:
            rate=low_publication_rate(json.loads(alert['snapshot_json'] or '{}'))
            if rate and alert['state'] in TERMINAL_STATES:
                published,attempts=rate
                value=published*10000//attempts
                text=(f'<b>Меньше 1% подтверждённых публикаций</b>\n\n'
                      f'{h(self._member_label(alert["user_id"]))} · <code>{alert["user_id"]}</code>\n'
                      f'{h(alert["display_name"])}\n{number(published)} из {number(attempts)} попыток · {value//100},{value%100:02d}%')
                if attempts<100:text+='\nПока мало попыток для устойчивого вывода.'
                route=getattr(self,'order_alert_route','adm:job')
                try:
                    await self.tg.send(self.cfg.owner_id,soft_notice(text),
                                       keyboard([('Открыть заказ',route+':'+alert['task_id'],'primary')]))
                except TelegramError as exc:
                    self.db.conn.execute('UPDATE order_quality_alerts SET retry_at=? WHERE task_id=?',
                        (now()+max(60,exc.retry_after),alert['task_id']))
                    continue
                self.db.conn.execute('UPDATE order_quality_alerts SET sent_at=? WHERE task_id=?',(now(),alert['task_id']))
            else:
                self.db.conn.execute('DELETE FROM order_quality_alerts WHERE task_id=?',(alert['task_id'],))

    async def run_order_quality_alerts(self):
        while True:
            try:
                await self.notify_low_publication_rates()
            except Exception:
                log.exception('Order quality notification failed')
            await asyncio.sleep(20)

    def media_orders_visible(self,uid:int)->bool:
        return any(not self.mode_restricted(uid,mode) for mode in MEDIA_TEMPLATE_MODES)

    def media_order_buttons(self,uid:int)->list[tuple]:
        return [button for mode,button in (
            ('video_post',('↑ Загрузить видео','upload:video','success')),
            ('photo_post',('＋ Фотоальбом · карусель','owner_edit:album',None)),
        ) if not self.mode_restricted(uid,mode)]

    @staticmethod
    def _is_suspendable_draft(draft:dict|None)->bool:
        return bool(draft and (
            draft['mode'] in ORDER_DRAFT_MODES
            or (draft['mode']=='image_upload' and draft['step']=='batch')
        ))

    def leave_for_home(self,uid:int)->None:
        if hasattr(self, 'likes_ui'):
            self.likes_ui.clear_ephemeral_inputs(uid)
        draft=self.db.draft(uid)
        if draft and draft['mode']!='suspended_order' and not self._is_suspendable_draft(draft):
            if draft['mode']=='account_import':
                self.account_imports.clear_preview(uid)
            self.db.clear_draft(uid)
            draft=self.db.draft(uid)
        if self._is_suspendable_draft(draft):
            order={key:draft[key] for key in ('mode','step','data')}
            self.db.save_draft(uid,'suspended_order','resume',{'order':order})

    def resumable_order(self,uid:int)->dict|None:
        draft=self.db.draft(uid)
        if not draft:
            return None
        if draft['mode']=='image_upload' and draft['step']=='batch':
            order=draft
        else:
            order=draft['data'].get('_return_draft',draft)
            if order['mode']=='suspended_order':
                order=order['data']['order']
        mode=order['mode']
        if mode=='image_upload' and order.get('step')=='batch':
            base=(order.get('data') or {}).get('_return_draft')
            if not base:
                return None
            mode=base['mode']
            base_data=base.get('data') or {}
            mode=str(base_data.get('kind'))+'_post' if mode=='media_order' else mode
            return order if not self.mode_restricted(uid,mode) else None
        if mode not in ORDER_DRAFT_MODES:
            return None
        mode=str(order['data'].get('kind'))+'_post' if mode=='media_order' else mode
        return order if not self.mode_restricted(uid,mode) else None

    async def show_home(self,uid:int,*,quick:bool=False)->None:
        is_owner=self.owner(uid)
        active=self.db.is_active(uid,self.cfg.owner_id)
        member=self.db.user(uid) or {}
        if quick:
            entry = self._home_stats_cache.get('owner' if is_owner else f'user:{uid}')
            if entry:
                metrics = dict(entry[1])
            else:
                metrics = {'total_accounts': len(self.db.account_ids(uid)), 'stats_pending': True}
                if is_owner:
                    metrics['accounts_unavailable'] = True
        else:
            metrics = await self.get_main_menu_data(uid)

        pool_switch=getattr(self,'can_switch_cabinet',None)
        can_switch=bool(pool_switch and pool_switch(uid))
        pool=getattr(self,'cabinet_name','') if can_switch or is_owner else ''
        pool=public_system_text(pool)
        if is_owner:
            access=''
        else:
            if active:
                access='Подписка до '+self.format_date(member['expires_at'])
            else:
                access='Доступ ограничен' if member.get('blocked') else 'Подписка неактивна' if self.cfg.hub_mode else 'Подписка не активна'
        counts=self.db.task_counts(None if is_owner else uid)
        paused=counts.get('paused',0)
        orders=(counts.get('running',0),counts.get('queued',0))
        subscription=('◇ Подписка','access',None)
        secondary = None
        has_pool=active and self.has_order_pool(uid)
        if active:
            if has_pool and self.resumable_order(uid):
                secondary=('Продолжить черновик','wiz_continue',None)
            elif not has_pool:
                secondary=('↑ Загрузить аккаунты','acctimp:self',None)
        rich,plain=home_card(metrics,access=access,pool=pool,orders=orders,
                             paused=paused,
                             order_label='Заказы бота' if is_owner else 'Мои заказы',
                             title=HUB_TIKTOK_LABEL if self.cfg.hub_mode else HOME_TITLE,
                             description='Заказы и аккаунты TikTok.'
                             if self.cfg.hub_mode else '')
        shortcuts=[]
        if is_owner:
            attention=sum(self.attention_counts(now()).values())
            if attention:shortcuts.append((f'Требуют внимания · {number(attention)}','adm:attention',None))
            if sum(orders)+paused+counts.get('starting',0)+counts.get('stopping',0):
                shortcuts.append(('Живая очередь','adm:liveq:0',None))
        sections=[
            [('＋ Новый заказ','create','success')],
            [('◈ Прокси','proxies',None),('◇ Аккаунты','accounts',None)],
            [('▣ Мои заказы','bot_tasks:0' if is_owner else 'tasks',None)],
            [('◇ Изображения','images',None),('▥ Отчёты','tools',None)],
            [subscription,('⚙ Настройки','settings',None)],
        ]
        if not is_owner:
            if counts.get('paused'):
                paused_job=next((task for task in self.db.running() if task['user_id']==uid and task['state']=='paused'
                                 and task['error_code'] in (LITE_EXHAUSTED,LITE_FAILED,LITE_ACTIVATING,PROXY_BUDGET_HOLD)),None)
                if paused_job:
                    task_id=paused_job['task_id']
                    reason={LITE_EXHAUSTED:'Закончился трафик прокси.',LITE_FAILED:'Прокси заказа недоступны.',
                            LITE_ACTIVATING:'Дополнительный трафик ждёт активации.',
                            PROXY_BUDGET_HOLD:'Закончился трафик кабинета.'}[paused_job['error_code']]
                    notice=f'⚠️ Заказ №{h(task_id)} приостановлен. {reason}'
                    rich+=f'<p>{notice}</p>'
                    plain+='\n\n'+notice
                    sections.append([('Как продолжить заказ','task:'+task_id,'primary')])
        if secondary:
            sections.append([secondary])
        if is_owner:
            sections.extend([[('▣ Все заказы','tasks',None),('Шаблоны','templates',None)],
                             shortcuts,[('▣ Панель владельца','admin','primary')]])
        rows=(
            *sections,
            [('↻ Обновить сводку','home',None)]
                if metrics.get('stats_unavailable') else [],
            [('▦ Рабочие пулы','ws:menu',None)] if can_switch else [],
            [(HUB_OFFERS_LABEL,'hub:traffic',None)] if self.cfg.hub_mode else [],
            [('↶ Назад','hub:back',None),('⌂ Главная','hub:main',None)] if self.cfg.hub_mode else [],
        )
        await self.section_screen(uid,'home',rich,plain,keyboard(*rows))

    async def tools_menu(self,uid:int)->None:
        if not self.owner(uid):
            rich,plain=screen('▥ Отчёты',subtitle='Расход трафика и результаты твоих заказов')
            return await self.tg.rich(uid,rich,plain,keyboard(
                [('◈ Расход прокси','traffic:report','primary')],
                [('▥ Статистика заказов','stats',None)],
                [HOME_BACK]))
        rich,plain=screen('Отчёты и расписание')
        await self.tg.rich(uid,rich,plain,keyboard(
            [('Статистика заказов','stats','primary'),('Расписание','schedules',None)],
            [('Расход прокси команды','traffic:admin:0',None),('Лимиты и очередь','order_help',None)],
            [('◈ Прокси','proxies',None)],
            [HOME_BACK]))

    async def order_help(self,uid:int)->None:
        limit=self.db.user_active_limit(uid,self.cfg.owner_id)
        values=[('Одновременно',limit or f'До {self.cfg.max_active_external} заказов'),
                ('Лимит времени','До 10 минут на ссылку'),
                ('Время в очереди','Не входит в лимит')]
        rich,plain=screen('Лимиты и очередь',values,
            caption='Заказ может завершиться раньше. Отсчёт начинается при запуске и включает подготовку аккаунтов. '
                    'Заказ без ссылок получает до 10 минут.')
        back='↶ Отчёты и расписание' if self.owner(uid) else '↶ Отчёты'
        await self.tg.rich(uid,rich,plain,keyboard([('Мои заказы','tasks',None),('Шаблоны','templates',None)],
            [(back,'tools',None)]))

    async def create(self,uid:int)->None:
        if not self.db.is_active(uid,self.cfg.owner_id):
            if not self.likes_available_for_user(uid):return await self.access(uid)
            self.likes_ui.clear_ephemeral_inputs(uid)
            rich,plain=compose_screen(
                '＋ Новый заказ',
                callouts=[callout_block(
                    'Подписка неактивна. Пока доступны только лайки комментариев через Proxima Likes '
                    'с оплатой с твоего баланса. Для остальных заказов нужна подписка.',
                    prefix='ℹ️',
                )],
            )
            return await self.tg.rich(uid,rich,plain,keyboard(
                [('♡ Proxima Likes · NEW','pl:intro','primary')],
                [('◇ Подписка','access',None)], [HOME_BACK]))
        if not self.has_order_pool(uid):
            if self.likes_available_for_user(uid):
                rich,plain=compose_screen(
                    '◇ Новый заказ',
                    blocks=[kv_block('Доступные способы',('Способ','Условие'),[
                        ('♡ Proxima Likes · NEW','Без пула аккаунтов'),
                        ('▣ Proxima Soft','Требуется пул аккаунтов'),
                    ])],
                    callouts=[callout_block(
                        'Для заказов на комментариях через Proxima Soft нужен пул аккаунтов. '
                        'Лайки комментариев через Proxima Likes доступны без пула.',
                        prefix='ℹ️',
                    )],
                )
                return await self.tg.rich(
                    uid,rich,plain,
                    keyboard([('♡ Лайки комментариев · NEW','new:commentlike','primary')],
                             [('↑ Загрузить аккаунты','acctimp:self',None)],[HOME_BACK]))
            rich,plain=compose_screen(
                '◇ Новый заказ',
                callouts=[callout_block('Добавь аккаунты в свой пул, чтобы создать заказ.',prefix='ℹ️')],
            )
            return await self.tg.rich(uid,rich,plain,keyboard([('↑ Загрузить аккаунты','acctimp:self','primary')],[HOME_BACK]))
        draft=self.resumable_order(uid)
        blocks=[]
        if draft:
            mode=draft['mode']
            title=draft['data'].get('name') or TEMPLATE_LABELS.get(mode,'Заказ')
            blocks.append(kv_block('Незавершённый черновик',('Поле','Значение'),[
                ('Заказ',title),
                ('Вид',TEMPLATE_LABELS.get(mode,MODES.get(mode,('Заказ',))[0])),
            ]))
        rich,plain=compose_screen(
            '＋ Новый заказ',
            subtitle='Выбери вид заказа. Перед запуском можно проверить и изменить параметры.',
            blocks=blocks,
        )
        rows=[]
        if draft:
            resume=[('↪ Продолжить черновик','wiz_continue','primary')]
            rich+=button_row(*resume)
            rows.append(resume)
        for section,groups in (
            ('Комментарии и ответы',[('publish',),('reply_links','keyword_reply')]),
            ('Сбор материалов',[('fetch','feedwarm'),('usernames',)]),
            ('Реакции',[('commentlike',)]),
        ):
            visible=[]
            for group in groups:
                row=[]
                for mode in group:
                    if self.mode_restricted(uid,mode):continue
                    btn_label = '♡ Лайки комментариев · NEW' if (mode=='commentlike' and self.likes_available_for_user(uid)) else MODES[mode][0]
                    row.append((btn_label,'new:'+mode,'primary' if mode=='publish' and not draft else None))
                if row:visible.append(row)
            if visible:
                rich+='<h3>'+h(section)+'</h3>'+''.join(button_row(*row) for row in visible)
                rows.extend(visible)
        if self.owner(uid):
            extra=[self.media_order_buttons(uid),[('Проверка аккаунтов','new:check',None)]]
            rich+='<h3>Публикации и обслуживание</h3>'+''.join(button_row(*row) for row in extra if row)
            rows.extend(extra)
        nav=[('▧ Мои шаблоны','templates',None),HOME_BACK]
        full=keyboard(*rows,nav)
        compact=keyboard(nav)
        if isinstance(self.tg,Telegram):
            await self.tg.rich(uid,rich,plain,compact,fallback_keyboard=full)
        else:await self.tg.rich(uid,rich,plain,full)

    async def begin(self,uid:int,mode:str,*,auto_name:bool=False,from_likes_selector:bool=False)->None:
        if mode not in MODES or self.mode_restricted(uid,mode):return
        if mode=='check':return await self.owner_show(uid,'accounts_check')
        if not self.db.is_active(uid,self.cfg.owner_id) or not self.has_order_pool(uid):return await self.create(uid)
        self.likes_ui.clear_ephemeral_inputs(uid)
        extra = {'from_likes_selector': True} if (from_likes_selector and mode == 'commentlike') else {}
        if mode in COMMENT_TEMPLATE_MODES:
            title=MODES[mode][0]+' · '+datetime.now(self.schedule_zone).strftime('%d.%m %H:%M')
            self.save_wizard_step(uid,mode,'choose_template',self.personal_defaults_for(uid,mode,{'name':title,'auto_name':True,**extra}))
            return await self.order_template_picker(uid)
        if auto_name:
            title=MODES[mode][0]+' · '+datetime.now(self.schedule_zone).strftime('%d.%m %H:%M')
            step=self.wizard_steps(mode)[1]
            self.save_wizard_step(uid,mode,step,self.personal_defaults_for(uid,mode,{'name':title,'auto_name':True,**extra}))
        else:
            self.save_wizard_step(uid,mode,'name',self.personal_defaults_for(uid,mode,dict(extra)))
        await self.show_wizard(uid)

    def matching_order_templates(self,uid:int,mode:str)->list[dict]:
        return [item for item in self.db.templates(uid,with_payload=True) if template_matches(item,mode)]

    def approved_order_template(self,uid:int,mode:str,data:dict)->dict|None:
        reference=data.get('approved_template')
        if not isinstance(reference,list) or len(reference)!=2:return None
        item=self.db.template(uid,reference[0])
        if not template_matches(item,mode) or item['approved_revision']!=reference[1]:return None
        expected=template_order_values(item,mode)
        return item if (template_texts(data)==template_texts(expected)
                        and set(data.get('disabled_fields') or ())==set(expected['disabled_fields'])) else None

    async def choose_order_template(self,uid:int,mode:str,data:dict)->None:
        clean={key:data[key] for key in ('name','auto_name','videos','reply_links','keywords','fire_at',
            'personal_photo_targets','personal_image_ids','order_image_files','retry_order_id') if key in data}
        clean=self.personal_defaults_for(uid,mode,clean)
        self.save_wizard_step(uid,mode,'choose_template',clean)
        await self.order_template_picker(uid)

    async def order_template_picker(self,uid:int,page:int=0,*,error:str='')->None:
        if not self.db.is_active(uid,self.cfg.owner_id):return await self.access(uid)
        draft=self.db.draft(uid)
        if not draft or self.mode_restricted(uid,draft['mode']):return
        mode=draft['mode']
        if mode in TEMPLATE_EXCLUDED_MODES:return await self.template_unavailable(uid)
        source=mode=='source_reply'
        if not source and mode not in MODES:return
        prefix='source' if source else 'wiz'
        items=self.matching_order_templates(uid,mode)
        size=6
        page=max(0,min(page,(len(items)-1)//size))
        token=self.wizard_token(draft)
        rows=[]
        entries=[]
        current=draft['data'].get('approved_template')
        for item in items[page*size:(page+1)*size]:
            tid=item['template_id']
            preview=f'{prefix}:tplpeek_{tid}_{page}:{token}'
            selected=current==[tid,item['approved_revision']]
            choose=f'{prefix}:tpl_{tid}:{token}:{item["approved_revision"]}'
            scope='Личный' if item['owned'] else 'Командный'
            materials=template_materials(template_order_values(item,mode)) if mode in COMMENT_TEMPLATE_MODES else ''
            detail=' · '.join(part for part in (scope,materials,'Выбран' if selected else '') if part)
            name=item['name']
            entries.append((f'<h3>{h(name)}</h3><p>{h(detail)}</p>'+
                            button_row(('Посмотреть',preview,None),('✓ Выбран' if selected else 'Выбрать',choose,'primary' if selected else None)),
                            f'\n\n<b>{h(name)}</b>\n{h(detail)}'))
            rows.append([('⌕ '+name[:24],preview,None),('✓ Выбран' if selected else 'Выбрать',choose,'primary' if selected else None)])
        option_rows=len(rows)
        nav=[]
        if page:nav.append(('← Ранее',f'{prefix}:tplpage_{page-1}:{token}',None))
        if (page+1)*size<len(items):nav.append(('→ Далее',f'{prefix}:tplpage_{page+1}:{token}',None))
        rows.append(nav)
        required=mode in COMMENT_TEMPLATE_MODES
        if required and draft['step'] in ('choose_template','replies'):
            target='comments' if mode=='publish' else 'replies'
            rows.append([('↑ Только фото · загрузить пачку',f'images:batch:{target}:{token}',None)])
            if self.personal_images(uid):
                rows.append([('Только фото · из библиотеки',f'{prefix}:images_only:{token}',None)])
        create='tpl_new:order' if mode=='publish' else 'tpl_new:reply' if required else 'tpl_new:'+mode
        rows.append([('＋ Создать шаблон',create,'primary' if required and not items else None)]
                    +([('Мои шаблоны','templates',None)] if items or self.db.template_approval_required() else []))
        if source:
            back=('↶ К проверке','source:review:'+token,None) if draft['step']=='review' else ('↶ К количеству','source:back:'+token,None)
            rows.append([back,('× Отменить заказ','source:cancel:'+token,None)])
        elif draft['step']=='choose_template':
            rows.append([('↶ К видам заказов','create',None)])
        else:
            rows.append([('↶ К заказу',f'wiz:template_back:{token}',None)])
        if items:
            hint='Проверь тексты через «Посмотреть» или сразу выбери готовый шаблон.'
        elif not required:
            hint='Подходящих шаблонов пока нет. Можно продолжить ввод вручную.'
        elif self.db.template_approval_required():
            hint='Для текстового заказа нужен шаблон, одобренный владельцем. Заявки видны в разделе «Мои шаблоны».'
        else:
            hint='Создай и сохрани подходящий шаблон. Он сразу появится здесь.'
        subtitle=TEMPLATE_LABELS.get(mode,'Заказ')+f' · Подходящих шаблонов · {len(items)}'
        if len(items)>size:subtitle+=f' · Страница {page+1} из {(len(items)+size-1)//size}'
        if required and self.personal_images(uid):
            hint+=' Конкретные файлы можно выбрать при проверке заказа.'
        callouts=[callout_block(hint,prefix='ℹ️')]
        if error:
            callouts.append(callout_block(error,prefix='⚠️',label='Проверь выбор'))
        rich,plain=compose_screen(
            'Выбор шаблона',
            subtitle=subtitle,
            stage=1 if draft['step'] in ('choose_template','replies') else None,
            callouts=callouts,
        )
        for entry,body in entries:
            rich+=entry
            plain+=body
        markup=keyboard(*rows)
        if isinstance(self.tg,Telegram):
            await self.tg.rich(uid,rich,plain,keyboard(*rows[option_rows:]),fallback_keyboard=markup)
        else:
            await self.tg.rich(uid,rich,plain,markup)

    async def order_template_details(self,uid:int,draft:dict,verb:str)->None:
        route,_,value=verb.partition('_')
        tid,_,suffix=value.partition('_')
        mode=draft['mode']
        prefix='source' if mode=='source_reply' else 'wiz'
        token=self.wizard_token(draft)
        item=self.db.template(uid,tid)
        if not template_matches(item,mode):
            return await self.order_template_picker(uid,error='Шаблон недоступен для этого вида заказа.')
        if route=='tplpick':
            if item['approved_revision']!=suffix:
                return await self.order_template_picker(uid,error='Версия шаблона изменилась. Открой его снова.')
            if prefix=='source':
                return await self.source_reply_action(uid,f'source:tpl_{tid}:{token}')
            return await self.apply_order_template(uid,tid,draft)
        values=template_order_values(item,mode)
        if route=='tpltext':
            return await self.tg.attachment(uid,self.template_download(uid,self.template_text_document(values)),
                                            f'template-{tid}.txt','Тексты для этого вида заказа')
        rich,plain=self.order_template_preview(item,mode,values)
        if hint:=self.template_hint(uid,item,values.get('comments'),values.get('replies')):
            rich+='<blockquote>'+h(hint)+'</blockquote>'
            plain+='\n\n'+h(hint)
        rows=[
            [('✓ Использовать в заказе',f'{prefix}:tplpick_{tid}_{item["approved_revision"]}:{token}','success')],
            [('⇩ Все тексты',f'{prefix}:tpltext_{tid}:{token}',None)] if mode in COMMENT_TEMPLATE_MODES else [],
            [('Редактировать шаблон','tpl_edit:'+tid,None)] if item['owned'] else [],
        ]
        await self.tg.rich(uid,rich,plain,keyboard(*rows,
            [('↶ К списку',f'{prefix}:tplpage_{suffix if suffix.isdigit() else 0}:{token}',None)]))

    async def apply_order_template(self,uid:int,tid:str,draft:dict)->None:
        item=self.db.template(uid,tid)
        if self.mode_restricted(uid,draft['mode']):return
        if not template_matches(item,draft['mode']):
            return await self.order_template_picker(uid,error='Шаблон недоступен для этого вида заказа.')
        current=draft['data']
        values=template_order_values(item,draft['mode'])
        asked=set(values.get('ask_fields') or [])
        for field in MODES[draft['mode']][1:]:
            if field=='options':continue
            # A template supplies materials; targets already entered for this order win.
            if field in ('videos','reply_links','like_links') or field in asked or values.get(field) in (None,[],{},''):
                if field in current and current[field] not in (None,[],{},'') and field not in values.get('disabled_fields',[]):
                    if field=='warm_json':
                        values[field]={**(values.get(field) or {}),**current[field]}
                    else:
                        values[field]=current[field]
                    asked.discard(field)
        if draft['mode'] not in COMMENT_TEMPLATE_MODES:
            values['options']={**(values.get('options') or {}),**(current.get('options') or {})}
        for field in ('name','auto_name','fire_at','personal_photo_targets','personal_image_ids','order_image_files','retry_order_id'):
            if field in current:values[field]=current[field]
        if image_placements(draft['mode'],values):
            values['photo_mode']='off'
        values=self.personal_defaults_for(uid,draft['mode'],values)
        values['ask_fields']=list(asked)
        remaining=template_input_steps(draft['mode'],values)
        values.pop('ask_fields',None)
        values['template_steps']=remaining
        self.save_wizard_step(uid,draft['mode'],remaining[0],values)
        await self.show_wizard(uid)

    def has_order_pool(self,uid:int)->bool:
        return self.owner(uid) or bool(self.db.account_ids(uid))

    @staticmethod
    def images_only(data):
        return bool(data.get('images_only') and data.get('personal_photo_targets')
                    and not data.get('comments') and not data.get('replies'))

    async def _owner_review_scope(self,uid:int,draft:dict)->tuple[list[str],str,str|None,str]:
        """Resolve owner's preferred order account pool (all workspace, none, folder, or assigned)."""
        pref = self.db.preferences(uid).get('order_account_folder')
        retry_id=draft['data'].get('retry_order_id')
        if retry_id:
            source=self.db.task(retry_id,uid)
            if not source or not account_launch_rejected(source):
                return [],'Аккаунты',None,'Исходный заказ недоступен. Открой список заказов.'
            original=json.loads(source['payload_json'])
            pref=original.get('accountFolder','assigned')
            if pref!='assigned' and not valid_task_folder(pref,allow_workspace=True):
                return [],'Аккаунты',None,'Не удалось подтвердить исходный пул. Создай новый заказ.'
        mode = 'all' if pref in (None,'','all') else pref
        if mode=='assigned':
            ids = self.db.eligible_task_accounts(uid,self.db.account_ids(uid),uid)
            if not ids:
                return [],'Назначенный пул',None,'Назначенный пул пуст. Выбери свою папку в «Папках кабинета».'
            return ids,'Назначенный пул',None,''
        if self.db.owner_pool_conflict(uid,[],'' if mode=='all' else mode):
            return [],'Папки кабинета',None,'Для твоих заказов выбери свою отдельную папку. Пул участника защищён.'
        try:
            if mode=='all':
                accounts = {aid: account async for aid,account in self.workspace_accounts()}
                if not accounts and not retry_id:
                    local_ids = self.db.eligible_task_accounts(uid,self.db.account_ids(uid),uid)
                    if local_ids:
                        return local_ids,'Назначенный пул',None,''
            elif mode=='none' or ACCOUNT_FOLDER_ID.fullmatch(mode):
                accounts = await self.api.accounts_in_folder(mode)
            else:
                return [],'Папки кабинета',None,'Выбранная папка некорректна. Выбери пул в списке папок кабинета.'
        except ApiError as exc:
            return [],'Папки кабинета',None,'Не удалось загрузить пул аккаунтов. '+safe_api_error(exc.code)
        except ValueError:
            return [],'Папки кабинета',None,'Выбранная папка некорректна. Выбери пул в списке папок кабинета.'
        ids = sorted(accounts)
        if self.db.owner_pool_conflict(uid,ids,'' if mode=='all' else mode):
            return [],'Папки кабинета',None,'В пуле есть аккаунты участника. Выбери свою отдельную папку.'
        if not ids:
            empty_msg = ('В кабинете нет доступных аккаунтов. Проверь список аккаунтов или папки кабинета.' if mode=='all'
                         else 'Аккаунтов без папки сейчас нет. Выбери другой пул в «Папках кабинета».' if mode=='none'
                         else 'Папка недоступна или пуста. Выбери другой пул в «Папках кабинета».')
            return [],'Папки кабинета',None,empty_msg
        if not any(session_state(account)=='active' for account in accounts.values()):
            inactive_msg = ('В кабинете нет аккаунтов с активной сессией. Проверь аккаунты или выбери другой пул.' if mode=='all'
                            else 'Среди аккаунтов без папки нет активных сессий. Проверь аккаунты или выбери другой пул.' if mode=='none'
                            else 'В папке нет аккаунтов с активной сессией. Выбери другую папку или проверь аккаунты.')
            return [],'Папки кабинета',None,inactive_msg
        review_folder = '' if mode=='all' else mode
        # This snapshot belongs to one review, never another message or a saved template.
        draft['pool_summary']=account_health_summary(accounts)
        label = ('Все аккаунты кабинета' if mode=='all'
                 else 'Аккаунты без папки' if mode=='none'
                 else f'Папка кабинета · {mode}')
        return ids,label,review_folder,''

    async def review_order_accounts(self,uid:int,draft:dict)->tuple[list[str],str]|None:
        review_folder: str | None = None
        if self.owner(uid):
            ids,label,review_folder,issue = await self._owner_review_scope(uid,draft)
            if issue:
                pop_ids = draft['data'].pop('review_account_ids',None)
                pop_folder = draft['data'].pop('review_account_folder',None)
                if pop_ids is not None or pop_folder is not None:
                    self.db.save_draft(uid,draft['mode'],'review',draft['data'])
                await self.say(uid,issue,keyboard([('Проверить сессии','ordercheck:view:review',None),('Папки кабинета','ac:folders:0',None)],
                                                  [('↻ Обновить','wiz_continue','primary'),('Мои заказы','bot_tasks:0',None)]))
                return None
        else:
            ids = self.db.account_ids(uid)
            label = 'Аккаунты'
        if not ids:
            await self.say(uid,'Свободных аккаунтов с активной сессией сейчас нет. Открой список аккаунтов или обнови проверку заказа.',
                           keyboard([('↻ Повторить','wiz_continue','primary')],[('↶ Аккаунты','accounts',None)]))
            return None
        changed = (draft['data'].get('review_account_ids') != ids
                   or (self.owner(uid) and draft['data'].get('review_account_folder') != review_folder)
                   or (not self.owner(uid) and 'review_account_folder' in draft['data']))
        if changed:
            draft['data'].update(review_account_ids=ids,wizard_token=token_hex(6))
            if self.owner(uid):
                draft['data']['review_account_folder'] = review_folder
            else:
                draft['data'].pop('review_account_folder',None)
            self.db.save_draft(uid,draft['mode'],'review',draft['data'])
        return ids,label

    def confirmed_order_accounts(self,uid:int,draft:dict)->list[str]:
        ids = draft['data'].get('review_account_ids')
        if not ids:
            raise ValueError('Открой проверку заказа, чтобы обновить состав аккаунтов.')
        if not self.owner(uid) and ids!=self.db.account_ids(uid):
            raise ValueError('Назначенные аккаунты изменились. Проверь заказ и подтверди его снова.')
        return ids

    def confirmed_order_folder(self,uid:int,draft:dict)->str|None:
        if not self.owner(uid):
            return None
        folder = draft['data'].get('review_account_folder')
        return folder if valid_task_folder(folder,allow_workspace=True) else None

    def _preview_pool_health(self,uid:int,draft:dict,entries:list[tuple[str,object]])->tuple[str,list[tuple[str,str,str|None]]]:
        summary=draft.get('pool_summary')
        if not self.owner(uid) or not summary:
            return '',[]
        if summary['total'] and (summary['active']<summary['total'] or summary['restricted'] or summary['cooldown']):
            active_text=f'{number(summary["active"])} из {number(summary["total"])}'
            if summary['active_healthy']!=summary['active']:
                active_text+=f' · без ошибок {number(summary["active_healthy"])}'
            entries.append(('Активные сессии',active_text))
            if summary['web_only']:entries.append(('Только веб',number(summary['web_only'])))
            if summary['expired']:entries.append(('Истекли',number(summary['expired'])))
            if other:=summary['error']+summary['unknown']:
                entries.append(('С ошибкой / неизвестны',number(other)))
            issues=[]
            if summary['restricted']:issues.append(f'ограничения {number(summary["restricted"])}')
            if summary['cooldown']:issues.append(f'пауза {number(summary["cooldown"])}')
            if issues:entries.append(('Ограничения и паузы',' · '.join(issues)))
        warnings=pool_burn_warnings(summary)
        if not warnings:
            return '',[]
        notice='! Риск отклонения запуска. Проверь сессии. Активная сессия сама по себе не гарантирует запуск.'
        return notice,[('Проверить сессии','ordercheck:view:review',None),('Обновить данные','wiz_continue',None)]

    @staticmethod
    def wizard_steps(mode:str)->tuple[str,...]:
        fields=(field for field in MODES[mode][1:] if field not in ('comments','replies'))
        return ('name',*fields,'when','review')

    def save_wizard_step(self,uid:int,mode:str,step:str,data:dict)->None:
        self.db.save_draft(uid,mode,step,{**data,'wizard_token':token_hex(6)})

    def wizard_token(self,draft:dict)->str:
        data=draft['data']
        if not data.get('wizard_token'):
            data['wizard_token']=token_hex(6)
            self.db.save_draft(draft['user_id'],draft['mode'],draft['step'],data)
        return data['wizard_token']

    @staticmethod
    def wizard_optional(step:str)->bool:
        return step in ('options','when','fetch_count','fetch_replies','fetch_keywords')

    def volume_form_data(self,data:dict)->dict:
        limits=self.db.order_volume_caps()
        if limits:return {**data,FORM_LIMITS:limits}
        return {key:value for key,value in data.items() if key!=FORM_LIMITS}

    def parse_launch_time(self,text:str)->int:
        try:
            at=datetime.strptime(text.strip(),'%d.%m.%Y %H:%M').replace(tzinfo=self.schedule_zone)
            ts=int(at.timestamp())
        except (ValueError,OSError,OverflowError):
            raise ValueError('Введи дату и время в формате ДД.ММ.ГГГГ ЧЧ:ММ.') from None
        if at.utcoffset()!=at.replace(fold=1).utcoffset():
            raise ValueError('Это местное время попадает на перевод часов. Выбери другой час.')
        if not time.time()+60<=ts<=time.time()+365*86400:
            raise ValueError('Выбери время от 1 минуты до 365 дней вперёд.')
        return ts

    async def wizard_field(self,uid:int,mode:str,step:str,*,error:str='')->None:
        draft=self.db.draft(uid)
        if not draft:return
        token=self.wizard_token(draft)
        data=self.volume_form_data(draft['data'])
        limits=data.get(FORM_LIMITS,{})
        if step=='options':return await self.order_form_field(uid,mode,data,token,error=error)
        route='source' if mode=='source_reply' else 'wiz'
        buttons=[]
        selected_template=None
        if step not in ('name','when'):
            if mode in COMMENT_TEMPLATE_MODES and not self.images_only(data):
                selected_template=self.approved_order_template(uid,mode,data)
            count=len(self.matching_order_templates(uid,mode))
            if selected_template is not None:
                if count>1:
                    buttons.append([(f'▧ Сменить шаблон · {count}','wiz:templates:'+token,None)])
            elif self.images_only(data):
                if count:
                    buttons.append([(f'▧ Выбрать шаблон · {count}','wiz:templates:'+token,None)])
            elif count:
                buttons.append([(f'▧ Выбрать шаблон · {count}','wiz:templates:'+token,'primary')])
        if step=='name':buttons.append([('✓ Название автоматически','wiz:auto_name:'+token,'primary')])
        if step=='when':
            buttons.append([(label,f'{route}:delay_{minutes}:{token}',None)
                            for minutes,label in ((15,'Через 15 мин'),(60,'Через час'),(180,'Через 3 ч'))])
        if step=='fetch_count':
            presets=fetch_quick_rows(limits)
            current=data.get('fetch_count')
            buttons.extend([(str(count),f'wiz:fetch_{count}:{token}','primary' if current==count else None) for count in row] for row in presets)
            if type(current) is int and 1<=current<=volume_maximum(limits,'fetchCount') and all(current not in row for row in presets):
                buttons.append([(f'Использовать {number(current)}',f'wiz:fetch_{current}:{token}',None)])
        if step=='fetch_replies':
            selected=data.get('fetch_replies')
            buttons.append([('Без ответов','wiz:fetch_without_replies:'+token,'primary' if selected is False else None),
                            ('С ответами','wiz:fetch_with_replies:'+token,'primary' if selected is True else None)])
        if step=='likes':
            cap=volume_maximum(limits,'likesPerItem')
            amounts=sorted(set(min(n,cap) for n in (5,10,15,20)))
            buttons.append([(str(n),f'wiz:likes_{n}:{token}','primary' if data.get('likes')==n else None) for n in amounts])
        key='fire_at' if step=='when' else step
        keep=data.get(key)
        if step not in ('fetch_count','fetch_replies') and keep and (step!='when' or keep>time.time()+60):
            buttons.append([('✓ Оставить введённое',route+':keep:'+token,'primary')])
        if self.wizard_optional(step) and step not in ('fetch_count','fetch_replies'):
            label={'when':'В ближайшую очередь','fetch_keywords':'Собирать без фильтра'}.get(step,'→ Пропустить')
            buttons.append([(label,route+':skip:'+token,'success' if step=='when' else None)])
        is_soft_intro = (mode == 'commentlike' and step == 'like_links')
        back_label = '↶ К проверке' if data.get('review_edit') else (
            '↶ Способ заказа' if data.get('from_likes_selector') and (step == 'name' or data.get('auto_name') and step == self.wizard_steps(mode)[1])
            else '↶ К видам заказов' if (step=='name' or data.get('auto_name') and step==self.wizard_steps(mode)[1])
            else '↶ Назад'
        )
        buttons.append([(back_label,route+':back:'+token,None),
                        ('× Отменить',route+':cancel:'+token,None)])

        info_rows=[]
        if is_soft_intro:
            cap_val=volume_maximum(limits,'likesPerItem')
            proxy_label=self.soft_proxy_source_label(uid)
            info_rows.extend([
                ('Способ','♡ Proxima Soft'),
                ('Лимит',f'До {cap_val} лайков на комментарий'),
                ('Прокси',proxy_label),
            ])
        if selected_template:
            info_rows.append(('Шаблон',selected_template['name']))
        if step in TARGET_VOLUME_KEYS and (limit_key:=TARGET_VOLUME_KEYS[step]) in limits:
            info_rows.append(('Предел кабинета',f'{number(limits[limit_key])} на заказ'))
        if step=='fetch_count':
            info_rows.append(('Допустимо',f'1 – {number(volume_maximum(limits,"fetchCount"))}'))
        if step=='likes' and 'likesPerItem' in limits:
            info_rows.append(('Допустимо',f'1 – {limits["likesPerItem"]} на комм.'))
        if step=='when':
            info_rows.append(('Часовой пояс',self.cfg.timezone_name))
            info_rows.append(('Сейчас',datetime.now(self.schedule_zone).strftime('%d.%m.%Y %H:%M')))
        if step=='fetch_replies' and keep is not None:
            info_rows.append(('Ранее выбрано','С ответами' if keep else 'Только комментарии'))
        elif keep:
            value=(self.format_date(keep) if step=='when' else f'{number(len(keep))} строк' if isinstance(keep,list)
                   else f'{number(len(keep))} параметров' if isinstance(keep,dict) else
                   'Все доступные' if step=='fetch_count' and keep=='all' else str(keep))
            info_rows.append(('Ранее введено',value))

        guide=PROMPTS[step]
        if is_soft_intro:
            guide=('Пришли ссылки на комментарии или ответы либо пары «ID видео:ID комментария». '
                   'По одной цели на строку, до 300 строк в сообщении или TXT в UTF-8.\n'
                   'Лайки поступают постепенно. Начни с небольшого количества для экономии трафика.')
        elif step=='fetch_count':
            guide=f'Выбери количество кнопками или отправь число от 1 до {number(volume_maximum(limits,"fetchCount"))}.'
        elif step=='likes' and 'likesPerItem' in limits:
            guide=f'Сколько лайков нужно на один комментарий? Введи целое число от 1 до {limits["likesPerItem"]}.'
        elif step=='when':
            guide=(f'Поставь задачу в очередь сейчас или укажи дату и время в формате ДД.ММ.ГГГГ ЧЧ:ММ ({self.cfg.timezone_name}).')
        elif step=='warm_json':
            guide='Напиши тему сбора (например: обзор телефона). Можно до 20 тем, по одной на строку.'
        elif step=='videos' and mode=='usernames':
            guide+='\nПоиск проверит комментарии и ответы под этими видео на упоминания Telegram-юзернеймов.'
        elif step=='videos' and mode=='keyword_reply':
            guide+='\nБот будет искать комментарии по твоим фразам под этими видео.'

        callouts=[callout_block(guide,label='Как заполнить')]
        if is_soft_intro and self.likes_available_for_user(uid):
            callouts.append(callout_block(
                'Для заказа от 50 лайков на один главный комментарий по видео и @username можно выбрать Proxima Likes.',
                prefix='ℹ️',
            ))
        if error:
            callouts.append(callout_block(error,prefix='⚠️',label='Проверь ввод'))

        footer=''
        if step in ('comments','replies'):
            footer='Это варианты текста. Количество публикаций выберешь на следующем этапе.'
        elif step not in ('fetch_replies','options'):
            footer='Пришли данные ответным или обычным сообщением в этот чат.'

        step_subtitle=STEP_LABELS[step]+(f' · Шаблон · {selected_template["name"]}' if selected_template else '')
        rich,plain=compose_screen(
            '↪ Ответы на собранное' if mode=='source_reply' else f'{MODE_SYMBOLS[mode]} {MODES[mode][0]}',
            subtitle=step_subtitle,
            stage=1 if step not in ('name','when') else None,
            blocks=[kv_block('Параметры шага',('Параметр','Значение'),info_rows,code_values=(keep is not None and step not in ('when','fetch_replies')))] if info_rows else [],
            callouts=callouts,
            footer=footer,
        )
        await self.tg.rich(uid,rich,plain,keyboard(*buttons))

    async def order_form_field(self,uid:int,mode:str,data:dict,token:str,*,error:str='',prefix:str='wiz')->None:
        if prefix!='lt':data=self.volume_form_data(data)
        fields=order_fields(mode,data)
        selected=data.get('form_field')
        if selected=='advanced':selected=None
        field=next((item for item in fields if item.key==selected),None)
        route=lambda verb:f'{prefix}:{verb}:{token}'
        title='↪ Ответы на собранное' if mode=='source_reply' else MODE_SYMBOLS[mode]+' '+MODES[mode][0]
        if field:
            current=field_value(field,data)
            rows=[[(str(n),route('value_'+str(n)),'primary' if n==current else None) for n in row[i:i+4]]
                  for row in preset_rows(field) for i in range(0,len(row),4)]
            rows.append([('↶ К объёму заказа',route('form_back'),None)])
            callouts=[]
            if field.hint:
                callouts.append(callout_block(field.hint,prefix='ℹ️'))
            if error:
                callouts.append(callout_block(error,prefix='⚠️',label='Проверь ввод'))
            rich,text=compose_screen(
                title,
                subtitle=f'Объём и действия · {field.label}',
                stage=None if prefix=='lt' else 2,
                blocks=[kv_block('Настройка параметра',('Поле','Значение'),[
                    ('Параметр',field.label),
                    ('Сейчас',field_text(field,current)),
                    ('Допустимо',f'{field.minimum}–{field.maximum}'),
                ],code_values=True)],
                callouts=callouts,
                footer='Выбери пресет кнопкой или введи целое число в чат.',
            )
            return await self.tg.rich(uid,rich,text,keyboard(*rows))

        mat_rows=[]
        if prefix=='wiz':
            for key,label in (('videos','Видео'),('like_links','Цели для лайков'),('reply_links','Цели для ответов'),
                               ('keywords','Ключевые фразы'),('fetch_keywords','Фразы для сбора')):
                if data.get(key):
                    mat_rows.append((label,number(len(data[key]))))
            if mode=='feedwarm':
                mat_rows.append(('Темы поиска',number(len(video_search_terms(data.get('warm_json'))))))
        if mode=='source_reply' and prefix!='lt':
            count=data.get('target_count') or (data.get('options') or {}).get('targetCount') or 100
            mat_rows.append(('Выбрано комментариев для ответов',str(count)))
        photos={}
        photo_err=''
        if prefix!='lt' and mode in COMMENT_TEMPLATE_MODES:
            try:
                photos=self.selected_order_images(uid,mode,data,include_inactive=True)
            except ValueError as exc:
                photo_err=str(exc)
        if photos:
            for target,files in photos.items():
                mat_rows.append((f'Фото · {PLACEMENTS[target].lower()}',f'{len(files)} шт.'))

        rich,plain=compose_screen(
            title,
            subtitle='Объём и действия'+(' · Шаблон' if prefix=='lt' else ''),
            stage=None if prefix=='lt' else 2,
            blocks=[kv_block('Материалы заказа',('Материал','Значение'),mat_rows,code_values=True)] if mat_rows else [],
            callouts=[callout_block(photo_err,prefix='⚠️')] if photo_err else [],
        )
        primary=[f for f in fields if f.key in VOLUME_KEYS]
        secondary=[f for f in fields if f.key not in VOLUME_KEYS]
        def controls(items,*,short:bool=False):
            html=''
            for item in items:
                current=field_value(item,data)
                value=field_text(item,current)
                label=({'commentsPerVideo':'На каждое видео','repliesPerComment':'На каждый комментарий',
                        'likesPerComment':'Лайков каждому','likesPerReply':'Лайков каждому'}.get(item.key,item.label) if short else item.label)
                html+='<p>'+h(label)+' · <b>'+h(value)+'</b></p>'
                groups=[] if item.boolean else preset_rows(item)
                for index,group in enumerate(groups or [()]):
                    choices=[(f'✓ {n}' if n==current else str(n),route(f'pick_{item.key}_{n}'),
                              'primary' if n==current else None) for n in group]
                    if index==0:
                        choices.append(('Переключить' if item.boolean else 'Своё',route('form_'+item.key),'link'))
                    html+=button_row(*choices)
            return html
        if mode=='publish':
            main=[f for f in primary if f.key in ('commentsPerVideo','likesPerComment')]
            replies=[f for f in primary if f.key in ('repliesPerComment','likesPerReply')]
            if main:rich+='<h3>Основные комментарии</h3>'+controls(main,short=True)
            if replies:rich+='<h3>Ответы на комментарии</h3>'+controls(replies,short=True)
        else:rich+=controls(primary)

        plain_vol=[(item.label,field_text(item,field_value(item,data))) for item in primary]
        if mode=='commentlike':
            plain_vol.append(('Лайков на комментарий',data.get('likes','—')))
            rich+=kv_block('Параметры лайков',('Поле','Значение'),[('Лайков на комментарий',data.get('likes','—'))],code_values=True)[0]
        if mode=='fetch':
            fetch_rows=order_settings_rows(mode,order_settings(mode,data))
            rich+=kv_block('Параметры сбора',('Поле','Значение'),fetch_rows,code_values=True)[0]
            plain_vol.extend(fetch_rows)
        if plain_vol:
            plain+='\n\n'+kv_block('Выбранный объём',('Параметр','Значение'),plain_vol,code_values=True)[1]
        if secondary:
            overview='Параметры · стандартные и дополнительные'
            rich+='<details'+(' open' if data.get('form_more') else '')+'><summary>'+h(overview)+'</summary>'+controls(secondary)+'</details>'
            sec_rows=[(item.label,field_text(item,field_value(item,data))) for item in secondary]
            plain+='\n\n'+kv_block('Дополнительные параметры',('Параметр','Значение'),sec_rows,code_values=True)[1]
        note='Можно отправить несколько значений одним сообщением (каждый параметр с новой строки).'
        if mode=='publish' and publication_blocks(mode,data)[0]:
            quantities={f.key:field_value(f,data) for f in fields}
            reply_total=min(quantities.get('commentsPerVideo',50)*quantities.get('repliesPerComment',0),
                            volume_maximum(data.get(FORM_LIMITS,{}),'repliesPerVideo'))
            plan='На каждое видео: '+str(quantities.get('commentsPerVideo',50))+' основных · '+('до '+str(reply_total)+' ответов.' if reply_total else 'без ответов.')
            rich+='<footer>'+h(plan)+'</footer>'
            plain+='\n\n<i>'+h(plan)+'</i>'
        elif mode=='source_reply' and prefix!='lt':
            reply_field=next((f for f in fields if f.key=='repliesPerComment'),None)
            if reply_field:
                plan='Ответов по плану · '+str(int(count)*field_value(reply_field,data))
                rich+='<footer>'+h(plan)+'</footer>'
                plain+='\n\n<i>'+h(plan)+'</i>'
        if fields:
            example='<pre>'+h(volume_example(mode,data))+'</pre>'
            help_body='<p>'+h(note)+'</p>'+example
            plain+='\n\n'+h(note)+'\n'+example
        else:
            help_body=''
            plain+='\n\nПроверь параметры и перейди к подтверждению заказа.'
        comments,replies=publication_blocks(mode,data)
        if replies:
            reply_note={
                'source_reply':'Ответы будут опубликованы под выбранными собранными комментариями.',
                'reply_links':'Ответы будут опубликованы под комментариями по твоим ссылкам.',
                'keyword_reply':'Ответы будут опубликованы под найденными по фразам комментариями.',
            }.get(mode,'Ответы публикуются под основными комментариями.')
            reply_note+=(' 0 — без ответов.' if comments else ' Для заказа только на ответы нужно хотя бы по одному ответу.')+' Число вариантов текста не задаёт объём.'
            help_body+='<p>'+h(reply_note)+'</p>'
            plain+='\n\n'+h(reply_note)
        if fields:rich+=disclosure('Ввод одним сообщением',help_body)
        rows=[]
        visible=fields
        buttons=[('✎ '+item.label+' · '+field_text(item,field_value(item,data)),route('form_'+item.key),None) for item in visible]
        # Basic Telegram fallback keeps the same editing actions in compact rows.
        fallback_rows=[buttons[i:i+2] for i in range(0,len(buttons),2)]
        rows.append([('✓ '+('Сохранить параметры' if prefix=='lt' else 'Проверить заказ'),route({'wiz':'quick','source':'skip','lt':'keep'}[prefix]),'primary')])
        if prefix!='lt' and mode in COMMENT_TEMPLATE_MODES:
            rows.append([('▧ Изображения заказа','images:order:'+token,None)])
        if photos.get('comments'):
            cap=volume_maximum(data.get(FORM_LIMITS,{}),'commentsPerVideo')
            per_video=min(len(photos['comments']),cap)
            rows.append([(f'По числу фото · {per_video} на видео',route(f'pick_commentsPerVideo_{per_video}'),None)])
        if photos.get('replies'):
            cap=volume_maximum(data.get(FORM_LIMITS,{}),'repliesPerComment')
            file_count=len(photos['replies'])
            per_comment=min(file_count,cap)
            choices=[('По 1 ответу',route('pick_repliesPerComment_1'),None)]
            if per_comment>1:
                choices.append((f'По {per_comment} на комментарий',route(f'pick_repliesPerComment_{per_comment}'),None))
            rows.append(choices)
            targets=0
            if mode=='reply_links':
                targets=len(data.get('reply_links') or [])
            elif mode=='source_reply':
                targets=len(data.get('target_cids') or []) or int(data.get('target_count') or 0)
            if 1<targets<file_count:
                planned=(file_count+targets-1)//targets
                if planned<per_comment:
                    rows.append([(f'На {file_count} фото · по {planned} на цель',
                                  route(f'pick_repliesPerComment_{planned}'),None)])
        if prefix=='wiz' and mode=='commentlike':
            rows.append([('Изменить число лайков',route('edit_likes'),None)])
        if prefix=='wiz':rows.append([('◷ Запланировать',route('skip'),None)])
        if secondary:rows.append([('⚙ Параметры',route('form_more'),None)])

        if prefix=='lt':rows.append([('Выбирать при создании заказа',route('skip'),None)])
        rows.append([('↶ Назад',route('back'),None),('Отменить',route('cancel'),None)])
        if error:
            err_r,err_p=callout_block(error,prefix='⚠️',label='Проверь ввод')
            rich+=err_r
            plain+='\n\n'+err_p
        # Rich embeds editors beside their values; fallback needs keyboard editors.
        if isinstance(self.tg,Telegram):
            await self.tg.rich(uid,rich,plain,keyboard(*rows),fallback_keyboard=keyboard(*fallback_rows,*rows))
        else:
            await self.tg.rich(uid,rich,plain,keyboard(*fallback_rows,*rows))

    async def order_form_action(self,uid:int,mode:str,data:dict,verb:str,*,prefix:str='wiz')->bool:
        try:updated=edit_order_form(mode,self.volume_form_data(data),verb)
        except ValueError as exc:
            if prefix=='source':await self.source_reply_field(uid,error=str(exc))
            else:await self.wizard_field(uid,mode,'options',error=str(exc))
            return True
        if updated is None:return False
        data=updated
        self.save_wizard_step(uid,mode,'options',data)
        if prefix=='source':await self.source_reply_field(uid)
        else:await self.show_wizard(uid)
        return True

    async def show_wizard(self,uid:int)->None:
        draft=self.db.draft(uid)
        if not draft or draft['mode'] not in MODES:return await self.create(uid)
        if draft['mode']=='check':return await self.begin(uid,'check')
        if draft['step']=='choose_template':return await self.order_template_picker(uid)
        if draft['mode'] in COMMENT_TEMPLATE_MODES and not self.images_only(draft['data']) and (draft['step'] in ('comments','replies') or
                not self.approved_order_template(uid,draft['mode'],draft['data'])):
            return await self.choose_order_template(uid,draft['mode'],draft['data'])
        if draft['step']=='review':return await self.preview(uid)
        await self.wizard_field(uid,draft['mode'],draft['step'])

    async def wizard_action(self,uid:int,action:str)->None:
        if not self.db.is_active(uid,self.cfg.owner_id):return await self.access(uid)
        draft=self.db.draft(uid)
        if action=='wiz_continue':
            order=self.resumable_order(uid)
            if not order:
                return await self.create(uid)
            if not draft or (
                draft['mode'] not in ORDER_DRAFT_MODES
                and not (draft['mode']=='image_upload' and draft['step']=='batch')
            ):
                self.db.save_draft(uid,order['mode'],order['step'],order['data'])
                draft=self.db.draft(uid)
        if draft and draft['mode']=='image_upload' and draft['step']=='batch' and action=='wiz_continue':
            return await self.resume_order_image_batch(uid,draft)
        if draft and draft['mode']=='media_order' and action=='wiz_continue':
            return await self.media_order_screen(uid)
        if draft and draft['mode']=='source_reply' and action=='wiz_continue':
            return await self.source_reply_field(uid)
        if draft and draft['mode']=='task_copy':
            data=draft['data']
            token=self.wizard_token(draft)
            if action=='wiz:submit:'+token:
                return await self.queue_existing(uid,data['job'],data['name'],token)
            if action=='wiz:cancel:'+token:
                self.db.clear_draft(uid)
                return await self.create(uid)
            return await self.copy_preview(uid)
        if not draft or draft['mode'] not in MODES:return await self.create(uid)
        if action=='wiz_continue':return await self.show_wizard(uid)
        _,_,suffix=action.partition(':')
        verb,_,token=suffix.partition(':')
        revision=''
        if verb.startswith('tpl_'):token,_,revision=token.partition(':')
        if not token or token!=draft['data'].get('wizard_token'):
            return await self.say(uid,'<b>↻ Кнопка устарела</b>\nОткрой текущий шаг, чтобы продолжить.',
                                  keyboard([('↪ Открыть черновик','wiz_continue','primary')]))
        mode,step,data=draft['mode'],draft['step'],draft['data']
        data=self.volume_form_data(data)
        if self.mode_restricted(uid,mode):return
        if verb=='images_only' and step=='choose_template' and mode in COMMENT_TEMPLATE_MODES and self.personal_images(uid):
            data={**data,'images_only':True,'personal_photo_targets':['comments' if mode=='publish' else 'replies']}
            self.save_wizard_step(uid,mode,self.wizard_steps(mode)[1],data)
            return await self.show_wizard(uid)
        if verb=='templates':return await self.order_template_picker(uid)
        if verb=='template_back':return await self.show_wizard(uid)
        if verb.startswith('tplpage_') and verb[8:].isdigit():
            return await self.order_template_picker(uid,int(verb[8:]))
        if verb.startswith(('tplpeek_','tplpick_','tpltext_')):
            return await self.order_template_details(uid,draft,verb)
        if verb.startswith('tpl_'):
            if revision:return await self.order_template_details(uid,draft,'tplpick_'+verb[4:]+'_'+revision)
            return await self.apply_order_template(uid,verb[4:],draft)
        if step=='choose_template':return await self.order_template_picker(uid)
        if mode in COMMENT_TEMPLATE_MODES and not self.images_only(data) and (step in ('comments','replies') or verb in ('edit_comments','edit_replies')
                or not self.approved_order_template(uid,mode,data)):
            return await self.choose_order_template(uid,mode,data)
        if step=='options' and await self.order_form_action(uid,mode,data,verb):return
        if step=='options' and mode=='commentlike' and verb=='edit_likes':
            self.save_wizard_step(uid,mode,'likes',data)
            return await self.show_wizard(uid)
        if step=='when' and verb in ('delay_15','delay_60','delay_180'):
            data['fire_at']=now()+int(verb[6:])*60
            return await self.next_step(uid,mode,step,data)
        if verb=='auto_name' and step=='name':
            title=MODES[mode][0]+' · '+datetime.now(self.schedule_zone).strftime('%d.%m %H:%M')
            return await self.input_draft(uid,title)
        if verb=='form_advanced':return await self.show_wizard(uid)
        if verb=='quick' and step=='options':
            data=complete_order_form(mode,data)
            data.pop('form_field',None)
            data.pop('template_steps',None)
            data.pop('review_edit',None)
            self.save_wizard_step(uid,mode,'review',data)
            return await self.preview(uid)
        if step=='fetch_count' and re.fullmatch(r'fetch_[0-9]{1,4}',verb):
            return await self.input_draft(uid,verb[6:])
        if step=='likes' and re.fullmatch(r'likes_[0-9]{1,3}',verb):
            return await self.input_draft(uid,verb[6:])
        if step=='fetch_replies' and verb in ('fetch_with_replies','fetch_without_replies'):
            return await self.next_step(uid,mode,step,{**data,'fetch_replies':verb=='fetch_with_replies'})
        if verb=='cancel':
            self.db.clear_draft(uid)
            return await self.create(uid)
        if verb=='back':
            if data.pop('review_edit',False):
                self.save_wizard_step(uid,mode,'review',data)
                return await self.preview(uid)
            steps=self.wizard_steps(mode)
            index=steps.index(step)
            if not index or (index==1 and data.get('auto_name')):
                return await (self.likes_ui.method_menu(uid) if data.get('from_likes_selector') else self.create(uid))
            if mode in COMMENT_TEMPLATE_MODES:
                data.pop('template_steps',None)
            self.save_wizard_step(uid,mode,steps[index-1],data)
            return await self.show_wizard(uid)
        if verb=='skip':return await self.wizard_skip(uid)
        if verb=='keep' and step!='review':
            key='fire_at' if step=='when' else step
            if data.get(key) and (step!='when' or data[key]>time.time()+60):
                return await self.next_step(uid,mode,step,data)
        if step=='review':
            if verb.startswith('personal_') and mode in COMMENT_TEMPLATE_MODES and self.personal_images(uid):
                target=verb.removeprefix('personal_')
                if target not in PLACEMENTS or (target=='comments' and mode!='publish'):return
                selected=set(image_placements(mode,data))
                if target in selected:
                    if self.images_only(data) and len(selected)==1:
                        return await self.say(uid,'Для заказа без текста оставь хотя бы одно назначение изображений.',
                                              keyboard([('↶ К заказу','wiz_continue',None)]))
                    selected.remove(target)
                    if 'personal_image_ids' in data:
                        data['personal_image_ids'].pop(target,None)
                else:
                    selected.add(target)
                    option='commentsPerVideo' if target=='comments' else 'repliesPerComment'
                    if not data.get('options',{}).get(option):
                        data['options']={**data.get('options',{}), option:50 if target=='comments' else 3}
                data.update(personal_photo_targets=sorted(selected),photo_mode='off')
                self.save_wizard_step(uid,mode,'review',data)
                return await self.preview(uid)
            if verb=='edit_targets':
                target={'reply_links':'reply_links','commentlike':'like_links'}.get(mode,'videos')
                if target in self.wizard_steps(mode):
                    self.save_wizard_step(uid,mode,target,{**data,'review_edit':True})
                    return await self.show_wizard(uid)
            if REVIEW_EDIT_STEPS.get(verb) in self.wizard_steps(mode):
                self.save_wizard_step(uid,mode,REVIEW_EDIT_STEPS[verb],{**data,'review_edit':True})
                return await self.show_wizard(uid)
            if verb=='fetch_edit' and mode=='fetch':
                self.save_wizard_step(uid,mode,'fetch_count',data)
                return await self.show_wizard(uid)
            if verb.startswith('photo_') and self.owner(uid):
                setting=verb[6:]
                if setting=='off' or setting in photo_choices(mode,data):
                    self.save_wizard_step(uid,mode,'review',{**data,'photo_mode':setting,'personal_photo_targets':[]})
                    return await self.preview(uid)
            if verb=='submit':return await self.submit(uid)
            if verb=='template':return await self.save_draft_template(uid)

    async def next_step(self,uid:int,mode:str,step:str,data:dict)->None:
        if step=='options':
            data=complete_order_form(mode,data)
            data.pop('form_field',None)
            data.pop('template_steps',None)
            self.save_wizard_step(uid,mode,'when',data)
            return await self.show_wizard(uid)
        if step in FETCH_OPTION_KEYS and data.get('options'):
            data={**data,'options':{key:value for key,value in data['options'].items()
                                    if key not in FETCH_OPTION_KEYS[step]}}
        order=self.wizard_steps(mode)
        if 'template_steps' in data:
            remaining=data['template_steps']
            if remaining and remaining[0]==step:remaining.pop(0)
            next_step=remaining[0] if remaining else 'review'
            if not remaining:data.pop('template_steps')
        else:
            next_step='review' if data.pop('review_edit',False) else order[order.index(step)+1]
        self.save_wizard_step(uid,mode,next_step,data)
        await self.show_wizard(uid)

    async def _input_draft_extended(self,uid:int,text:str)->None:
        d=self.db.draft(uid)
        if not d:return
        if d['mode'] not in MODES:
            return await self.aux_input(uid,d,text)
        if d['mode'] in COMMENT_TEMPLATE_MODES and not self.images_only(d['data']) and (d['step'] in ('choose_template','comments','replies') or
                not self.approved_order_template(uid,d['mode'],d['data'])):
            return await self.show_wizard(uid)
        mode,step,data=d['mode'],d['step'],d['data']
        data=self.volume_form_data(data)
        limits=data.get(FORM_LIMITS,{})
        if step=='review':return await self.preview(uid)
        try:
            if step=='name':
                if not 1<=len(text.strip())<=60:raise ValueError('Название: 1–60 символов')
                data['name']=text.strip()
            elif step=='videos':
                targets = parse_targets(text)
                data[step] = validate_username_targets(targets) if mode == 'usernames' else targets
            elif step=='fetch_count':
                value=parse_fetch_count(text)
                maximum=volume_maximum(limits,'fetchCount')
                if value>maximum:raise ValueError(f'Укажи число до {number(maximum)}.')
                data[step]=value
            elif step=='fetch_keywords':data[step]=limited_lines(text,100,100)
            elif step=='fetch_replies':raise ValueError('Выбери, нужно ли собирать ответы, кнопкой ниже.')
            elif step=='reply_links':
                data[step]=validate_reply_links(text.splitlines())
            elif step=='like_links':
                links=limited_lines(text,300,700)
                data[step]=validate_like_links(links)
                data['like_links_input']=links
                data.pop('collected_targets_truncated',None)
                data.pop('collection_filter',None)
            elif step=='keywords':data[step]=limited_lines(text,100,100)
            elif step=='likes':
                cap=volume_maximum(limits,'likesPerItem')
                if not re.fullmatch(r'[0-9]{1,3}',text.strip()):
                    raise ValueError(f'Введи целое число от 1 до {cap} лайков на комментарий.')
                x=int(text.strip())
                if not 1<=x<=cap:raise ValueError(f'Укажи 1–{cap} лайков')
                data[step]=x
            elif step=='warm_json':
                data[step] = edit_video_search_terms(text, data.get(step))
            elif step=='options':
                selected=next((item for item in order_fields(mode,data) if item.key==data.get('form_field')),None)
                if selected:
                    data=set_field(data,selected,parse_field(selected,text))
                    data.pop('form_field',None)
                    self.save_wizard_step(uid,mode,step,data)
                    return await self.show_wizard(uid)
                if not text.lstrip().startswith('{'):
                    data=parse_volume_message(mode,data,text)
                    self.save_wizard_step(uid,mode,step,data)
                    return await self.show_wizard(uid)
                raise ValueError('Выбери количество кнопкой или введи числа с подписями. JSON больше не используется.')
            elif step=='when':
                data['fire_at']=self.parse_launch_time(text)
            else:raise ValueError('Шаг не поддерживается')
            if step in TARGET_VOLUME_KEYS:
                key=TARGET_VOLUME_KEYS[step]
                maximum=volume_maximum(limits,key)
                if len(data[step])>maximum:
                    raise ValueError(f'{VOLUME_RULES[key].label} · предел кабинета {maximum}.')
            await self.next_step(uid,mode,step,data)
        except (ValueError,TypeError) as exc:
            await self.wizard_field(uid,mode,step,error=str(exc))

    async def wizard_skip(self,uid:int):
        d=self.db.draft(uid)
        if not d or d['mode'] not in MODES:return
        mode,step,data=d['mode'],d['step'],d['data']
        if mode in COMMENT_TEMPLATE_MODES and not self.images_only(data) and (step in ('choose_template','comments','replies') or
                not self.approved_order_template(uid,mode,data)):
            return await self.show_wizard(uid)
        if not self.wizard_optional(step):return
        if step=='fetch_count':data['fetch_count']=default_fetch_count(self.db.order_volume_caps())
        elif step=='fetch_replies':data['fetch_replies']=False
        elif step=='fetch_keywords':data[step]=[]
        elif step=='when':data.pop('fire_at',None)
        await self.next_step(uid,mode,step,data)

    async def preview(self,uid:int)->None:
        d=self.db.draft(uid)
        if not d or d['mode'] not in MODES or d['step']!='review':return
        mode,data=d['mode'],d['data']
        template=None
        if mode in COMMENT_TEMPLATE_MODES and not self.images_only(data):
            template=self.approved_order_template(uid,mode,data)
            if not template:return await self.choose_order_template(uid,mode,data)
        data=complete_order_form(mode,self.volume_form_data(data))
        limits=data.get(FORM_LIMITS,{})
        for field,key in TARGET_VOLUME_KEYS.items():
            targets=data.get(field)
            if not isinstance(targets,list) or not targets:continue
            if field=='like_links' and isinstance(targets[0],dict):
                maximum=volume_maximum(limits,'collectedLikes')
                if len(targets)>maximum:
                    data.update(like_links=targets[:maximum],collected_targets_truncated=True)
                continue
            if key in limits and len(targets)>limits[key]:
                self.save_wizard_step(uid,mode,field,{**data,'review_edit':True})
                return await self.wizard_field(uid,mode,field,error=f'Предел кабинета · {number(limits[key])} на заказ.')
        photo_targets=image_placements(mode,data)
        try:
            selected_photos=self.selected_order_images(uid,mode,data)
        except ValueError as exc:
            return await self.say(uid,h(exc),keyboard([self.image_order_button(d)],
                [('↑ Добавить изображения','images:upload',None),('× Отменить','wiz:cancel:'+self.wizard_token(d),'danger')]))
        data['confirmed_image_files']=selected_photos
        comments,replies=publication_blocks(mode,data)
        if replies and not comments and not reply_quantity(data):
            self.save_wizard_step(uid,mode,'options',{**data,'review_edit':True})
            return await self.wizard_field(uid,mode,'options',error='Для заказа только на ответы укажи хотя бы один ответ на комментарий.')
        d['data']=data
        self.db.save_draft(uid,mode,'review',data)
        if mode=='keyword_reply' and not data.get('videos'):
            self.save_wizard_step(uid,mode,'videos',{**data,'review_edit':True})
            return await self.show_wizard(uid)
        if mode == 'feedwarm' and not video_search_terms(data.get('warm_json')):
            self.save_wizard_step(uid,mode,'warm_json',{**data,'review_edit':True})
            return await self.wizard_field(uid,mode,'warm_json',error='Укажи тему поиска видео.')
        if mode == 'usernames':
            try:
                validate_username_targets(data.get('videos'))
            except ValueError as exc:
                self.save_wizard_step(uid,mode,'videos',{**data,'review_edit':True})
                return await self.wizard_field(uid,mode,'videos',error=str(exc))
        pool = await self.review_order_accounts(uid,d)
        if pool is None:return
        ids,pool_label = pool
        token=self.wizard_token(d)
        entries=[('Вид заказа',MODES[mode][0]),(pool_label,len(ids))]
        pool_warning,pool_buttons=self._preview_pool_health(uid,d,entries)
        if data.get('retry_order_id'):
            entries.insert(0,('Повтор заказа','№ '+data['retry_order_id']))
        if self.db.owner_requires_pinned_proxies(uid):
            entries.append(('Источник прокси','Твои прокси · требуется подтверждение'))
        elif source:=PROXY_SOURCE_LABELS.get(self.db.order_proxy_mode(uid)):
            entries.append(('Источник прокси',source))
        if template:entries.insert(0,('Шаблон',template['name']))
        videos=list(dict.fromkeys(map(video_target,data.get('videos') or [])))
        links=distinct_reply_links(data.get('reply_links') or [])
        video_count=len(videos)
        link_count=len(links)
        if data.get('collection_filter'):entries.append(('Фильтр',data['collection_filter']))
        material_fields=['videos','like_links','reply_links','keywords']
        if comments:material_fields.append('comments')
        if replies and reply_quantity(data)>0:material_fields.append('replies')
        for key in material_fields:
            if key in data:
                label={'videos':'Видео','comments':'Тексты комментариев','replies':'Тексты ответов',
                       'like_links':'Ссылки на лайки','reply_links':'Ссылки на ответы','keywords':'Ключи'}[key]
                if key=='like_links' and data[key] and isinstance(data[key][0],dict):label='Цели для лайков'
                total={'videos':video_count,'reply_links':link_count}.get(key,len(data[key]))
                entries.append((label,total))
                if total<len(data[key]):entries.append(('Повторов без учёта в плане',len(data[key])-total))
        if data.get('collected_targets_truncated'):
            entries.append(('Лимит сбора','Взяты первые доступные цели фильтра'))
        if data.get('likes'):entries.append(('Лайков на комментарий',data['likes']))
        try:
            settings=order_settings(mode,data)
        except ValueError as exc:
            return await self.say(uid,'<b>! Проверь настройки заказа</b>\n'+h(exc),keyboard(
                [('↶ Назад','wiz:back:'+token,None),('× Отменить','wiz:cancel:'+token,'danger')]))
        entries.extend(order_settings_rows(mode,settings) if mode=='fetch' else form_rows(mode,data))
        if mode=='commentlike' and data.get('likes'):
            entries.append(('Лайков по плану','до '+number(len(data.get('like_links',[]))*data['likes'])))
        if mode=='reply_links':
            entries.append(('Ответов по плану','до '+number(link_count*reply_quantity(data))))
        if replies and reply_quantity(data)>0 and not comments:
            entries.append((ORDER_LIMIT_LABELS['repliesPerVideo'],'до '+number(settings['repliesPerVideo'])))
        if mode=='keyword_reply':
            entries.append(('Кому отвечать','Только под комментариями с совпадением по фразам'))
        if mode=='fetch':
            entries.append(('Лимит по всем видео','до '+number(video_count*settings['fetchCount'])))
            phrases=data.get('fetch_keywords') or []
            entries.append(('Фразы для сбора',f'{number(len(phrases))} · см. список ниже' if phrases else 'Без фильтра'))
            if phrases:material_fields.append('fetch_keywords')
        if mode == 'usernames':
            entries.append(('Где искать','Комментарии и ответы'))
        photo_buttons=[]
        if selected_photos:
            entries.extend(('Изображения · '+PLACEMENTS[target].lower(),len(files)) for target,files in selected_photos.items())
            if mode=='publish' and comments:
                self.add_image_volume_notes(entries,selected_photos,{
                    'comments':video_count*settings.get('commentsPerVideo',0),
                    'replies':video_count*settings.get('repliesPerVideo',0),
                })
            elif mode=='reply_links':
                self.add_image_volume_notes(entries,selected_photos,{
                    'replies':link_count*reply_quantity(data),
                })
        if 'replies' in photo_targets and 'replies' not in selected_photos:
            entries.append(('Изображения · ответы','Выбраны, объём ответов равен 0'))
        if not photo_targets and self.owner(uid) and not self.images_only(data) and (choices:=photo_choices(mode,data)):
            current=data.get('photo_mode','off')
            if current not in ('off',*choices):
                current=data['photo_mode']='off'
                self.db.save_draft(uid,mode,'review',data)
            entries.append(('Фото из материалов',PHOTO_LABELS.get(current,PHOTO_LABELS['off'])))
            photo_buttons=[('▧ '+PHOTO_LABELS[setting],f'wiz:photo_{setting}:{token}',None)
                           for setting in ('off',*choices) if setting!=current]
        forecast_notice=''
        if mode=='feedwarm':
            try:
                warm=video_search_settings(data.get('warm_json'),account_count=len(ids))
            except ValueError as exc:
                return await self.say(uid,'<b>! Проверь параметры поиска</b>\n'+h(exc),keyboard(
                    [('✎ Изменить тему','wiz:edit_search:'+token,None),('✎ Объём','wiz:edit_options:'+token,None)],
                    [('× Отменить','wiz:cancel:'+token,None)]))
            topics = video_search_terms(warm)
            entries.append(('Темы поиска',' · '.join(topic[:60] for topic in topics[:3])))
            entries.append(('Режим','Только сбор видео'))
            try:
                forecast=await self.api.call('POST','/v1/tasks/feedwarm/forecast',payload=warm,retries=0)
                bytes_est=forecast.get('forecastBytes')
                if type(bytes_est) is int and bytes_est>=0:
                    entries.append(('Прогноз трафика',f'{bytes_est/1048576:.1f} МиБ'))
                    if forecast.get('warn'):entries.append(('Предупреждение','Возможен недостаток трафика'))
                else:
                    forecast_notice='Прогноз трафика не удалось получить.'
            except ApiError:
                forecast_notice='Прогноз трафика не удалось получить.'
        limit_min=task_execution_limit_seconds({'awemeIds':videos,'replyLinks':links,
                                                'likeLinks':data.get('like_links') or []})//60
        launch=order_launch(data.get('fire_at'),self.cfg.timezone_name,paused=not self.dispatch_active())

        secondary_labels={field.label for field in order_fields(mode,data) if field.key not in VOLUME_KEYS}
        volume_labels={field.label for field in order_fields(mode,data) if field.key in VOLUME_KEYS}|set(ORDER_LIMIT_LABELS.values())|{
            'Лайков на комментарий','Лайков по плану','Ответов по плану','Кому отвечать','Лимит по всем видео',
            'Лимит комментариев','Ответы под комментариями','Где искать','Прогноз трафика','Предупреждение',
        }
        secondary=[item for item in entries if item[0] in secondary_labels]
        main_rows=[item for item in entries if item[0] not in secondary_labels and item[0] not in volume_labels and item[0] not in ('Тексты комментариев','Тексты ответов','Ключи')]
        vol_rows=[item for item in entries if item[0] in volume_labels]

        blocks=[kv_block('Основные параметры',('Параметр','Значение'),main_rows)]
        if vol_rows:
            blocks.append(kv_block('Объём и план',('Показатель','Значение'),vol_rows,code_values=True))

        callouts=[]
        if pool_warning:
            callouts.append(callout_block(pool_warning,prefix='⚠️'))
        if forecast_notice:
            callouts.append(callout_block(forecast_notice,prefix='ℹ️'))
        hint=self.template_hint(uid,template,data.get('comments') if comments else (),
                                data.get('replies') if replies and reply_quantity(data)>0 else ())
        if hint:
            callouts.append(callout_block(hint,prefix='ℹ️'))
        template_actions=[('Сменить шаблон','wiz:templates:'+token,None)] if template else []
        if hint and template['owned']:
            template_actions.append(('Обновить тексты','tpl_edit:'+template['template_id'],None))
        footer_parts=[f'Лимит с запуска — {minutes_label(limit_min)}, включая подготовку аккаунтов.']
        if mode=='publish' and data.get('videos'):
            count=video_count
            plan=[]
            if comments:plan.append('Основных комментариев: до '+str(count*settings.get('commentsPerVideo',0)))
            if replies and reply_quantity(data)>0:
                if comments:plan.append('Ответов по плану: до '+number(count*settings['repliesPerVideo']))
                else:plan.append('По '+str(settings.get('repliesPerComment',0))+' ответов на каждый найденный основной комментарий')
            if plan:
                footer_parts.append(' · '.join(plan)+'. Фактический результат зависит от выполнения.')
        rich,plain=compose_screen(
            '▤ Проверка заказа',
            subtitle=data['name'],
            stage=3,
            lead=launch,
            blocks=blocks,
            callouts=callouts,
            footer='\n'.join(footer_parts),
        )
        if secondary:
            block,plain_sec=kv_block(None,('Параметр','Значение'),secondary,code_values=True)
            rich+='<details><summary>Дополнительные параметры</summary>'+block+'</details>'
            plain+='\n\n<b>Дополнительные параметры</b>\n'+plain_sec
        for field in material_fields:
            values=data.get(field,[])
            if values:
                label=STEP_LABELS[field]
                if field=='like_links' and isinstance(values[0],dict):
                    label='Цели для лайков'
                    lines=[f'{value["videoId"]}:{value["commentId"]}' for value in values[:3]]
                else:
                    lines=[value[:160] for value in values[:3]]
                rich+=f'<details><summary>{h(label)} · {len(values)}</summary><ul>'
                rich+=''.join(f'<li>{h(line)}</li>' for line in lines)+'</ul>'
                plain+='\n\n<b>'+h(label)+'</b>\n'+'\n'.join(h(line) for line in lines)
                if len(values)>3:
                    rich+='<footer>Показаны первые 3 строки.</footer>'
                    plain+='\nПоказаны первые 3 строки.'
                rich+='</details>'
        can_save_template=mode not in TEMPLATE_EXCLUDED_MODES and not self.images_only(data)
        markup=keyboard(
            [('✓ Поставить в очередь','wiz:submit:'+token,'success')],
            pool_buttons,
            [self.image_order_button(d)] if mode in COMMENT_TEMPLATE_MODES else [],
            [('✎ Объём заказа','wiz:edit_options:'+token,None),('◷ Время запуска','wiz:edit_when:'+token,None)],
            template_actions,
            [(('✎ Ссылки на комментарии' if mode in ('reply_links','commentlike') else '✎ Видео'),
              'wiz:edit_targets:'+token,None)] if mode!='feedwarm' else [],
            [('✎ Название','wiz:edit_name:'+token,None)],
            [('✎ Лайков на комментарий','wiz:edit_likes:'+token,None)] if mode=='commentlike' else [],
            [('✎ Ключевые фразы','wiz:edit_keywords:'+token,None)] if mode=='keyword_reply' else [],
            [('✎ Лимит сбора','wiz:edit_fetch_count:'+token,None),('✎ Сбор ответов','wiz:edit_fetch_replies:'+token,None)] if mode=='fetch' else [],
            [('✎ Фильтр комментариев','wiz:edit_fetch_keywords:'+token,None)] if mode=='fetch' else [],
            [('⌕ Изменить тему сбора','wiz:edit_search:'+token,None)] if mode=='feedwarm' else [],
            *[[button] for button in photo_buttons],
            [('▧ Сохранить шаблон','wiz:template:'+token,None)] if can_save_template else [],
            [('↶ Назад','wiz:back:'+token,None),('× Отменить','wiz:cancel:'+token,'danger')])
        if isinstance(self.tg,Telegram):
            extra=''
            shown=2+bool(pool_buttons)+(mode in COMMENT_TEMPLATE_MODES)+bool(template_actions)
            for row in markup['inline_keyboard'][shown:-1]:
                extra+=button_row(*((button['text'],button['callback_data'],'link') for button in row))
            rich+=disclosure('Изменить материалы или сохранить шаблон' if can_save_template else 'Изменить заказ',extra)
            compact={'inline_keyboard':[*markup['inline_keyboard'][:shown],markup['inline_keyboard'][-1]]}
            await self.tg.rich(uid,rich,plain,compact,fallback_keyboard=markup)
        else:
            await self.tg.rich(uid,rich,plain,markup)

    async def _submit_extended(self,uid:int,*,allow_queue:bool=False)->None:
        d=self.db.draft(uid)
        if d and d['mode'] in COMMENT_TEMPLATE_MODES and d['step']=='choose_template':
            return await self.order_template_picker(uid)
        if not d or d['mode'] not in MODES or d['step']!='review':return await self.say(uid,'Черновик отсутствует.')
        if not self.db.is_active(uid,self.cfg.owner_id):return await self.access(uid)
        mode,data=d['mode'],d['data']
        if self.mode_restricted(uid,mode):
            label='Этот вид заказа сейчас скрыт.' if mode in HIDEABLE_ORDER_MODES and not self.db.order_mode_visible(mode) else 'Этот вид заказа доступен только владельцу.'
            return await self.say(uid,label)
        if mode=='check':return await self.begin(uid,'check')
        if data.get('retry_order_id') and self.owner(uid) and self.db.account_check_pending():
            try:
                status=await read_workspace_account_check(self.api,self.db)
            except ApiError:
                status={}
            if check_status(status)!='idle' or self.db.account_check_pending():
                return await self.say(uid,'Проверка ещё не завершена. Черновик сохранён.',keyboard(
                    [('Ход проверки','ordercheck:view:review','primary'),('К заказу','wiz_continue',None)]))
            return await self.preview(uid)
        if mode in COMMENT_TEMPLATE_MODES and not self.images_only(data) and not self.approved_order_template(uid,mode,data):
            return await self.choose_order_template(uid,mode,data)
        data=complete_order_form(mode,data)
        if not self.owner(uid):data={**data,'photo_mode':'off'}
        try:
            data['order_photos']=self.personal_order_images(uid,mode,data)
            comments,replies=publication_blocks(mode,data)
            if replies and not comments and not data['options'].get('repliesPerComment'):
                raise ValueError('Для заказа только на ответы укажи хотя бы один ответ на комментарий.')
            payload=await build_payload(self.api,mode,data,self.confirmed_order_accounts(uid,d),defer_resolution=True)
            if template:=self.approved_order_template(uid,mode,data) if mode in COMMENT_TEMPLATE_MODES else None:
                payload['orderTemplate']=template['name']
                payload['orderTemplateId']=template['template_id']
            folder=self.confirmed_order_folder(uid,d)
            if folder is not None:
                payload['accountFolder']=folder
            task_id=self.db.queue_task(uid,data['name'],MODE_KIND[mode],payload,
                    max_daily=self.cfg.max_tasks_per_day,max_open=self.cfg.max_open_tasks,
                    fire_at=int(data.get('fire_at') or 0),draft_token=self.wizard_token(d),
                    ask_if_saturated=not allow_queue,
                    template_allowed=(lambda:bool(self.approved_order_template(uid,mode,data)))
                                     if mode in COMMENT_TEMPLATE_MODES and not self.images_only(data) else None)
            self.db.log(uid,'task_created',task_id)
            await self.task(uid,task_id)
        except ActiveOrderLimit as exc:
            return await self.order_limit_prompt(uid,exc.limit,self.wizard_token(d))
        except (ApiError,ValueError) as exc:
            text=safe_api_error(exc.code) if isinstance(exc,ApiError) else h(exc)
            await self.say(uid,'<b>! Заказ не создан</b>\n'+text+'\n\nЧерновик сохранён.',keyboard(
                [('↶ К проверке','wiz_continue','primary')],[('↶ Мои заказы','tasks',None)]))

    async def tasks(self,uid:int,page:int=0,*,active_only:bool=False)->None:
        if not self.owner(uid):
            if not active_only:
                await super().tasks(uid,page)
            return
        size=10
        prefix='tasks_active:' if active_only else 'tasks_page:'
        queued=self.db.conn.execute("SELECT COUNT(*) FROM tasks WHERE state='queued'").fetchone()[0]
        tabs=[('Все','tasks',None if active_only else 'primary'),
              ('В работе','tasks_active:0','primary' if active_only else None),
              ('Очередь'+(f' · {number(queued)}' if queued else ''),'adm:jobs:queued:0',None)]
        failed=self.attention_counts(now())['failed']
        personal_failed=self.db.conn.execute(
            "SELECT count(*) FROM tasks WHERE user_id=? AND state='failed' AND hidden=0",(uid,)).fetchone()[0]
        issues=[]
        if personal_failed:issues.append((f'Мои ошибки · {number(personal_failed)}','local_orders:failed:0',None))
        if failed:issues.append((f'Ошибки сегодня · {number(failed)}','adm:attention:failed:0',None))
        controls=[
            issues,
            [('Заказы команды','adm:jobs:all:0',None),('Мои заказы','bot_tasks:0',None)],
            [('♡ Boost Likes','pl:adm:dash',None)],
            [('＋ Новый заказ','create','success'),HOME_BACK],
        ]
        try:
            if active_only:
                active=[item for item in await scan_active_tasks(self.api,retries=0) if SAFE_ID.fullmatch(item['id'])]
                total=len(active)
                page=min(page,max(0,(total-1)//size))
                items=active[page*size:(page+1)*size]
                more=(page+1)*size<total
            else:
                result=await self.api.task_page(page*size,size)
                items=[item for item in result['items'] if SAFE_ID.fullmatch(item['id'])]
                total=result.get('total')
                more=result['more']
                if not more and (result['items'] or page==0):
                    total=page*size+len(result['items'])
        except ApiError as exc:
            return await self.say(uid,'Не удалось загрузить задачи. '+self.account_error_message(uid,exc),
                                  self.owner_keyboard(tabs,[('↻ Повторить',prefix+str(page),'primary')],*controls))
        refresh=prefix+str(page)
        self.workspace_tasks_return='tasks' if not active_only and not page else refresh
        subtitle=('В работе · ' if active_only else '')+f'Страница {page+1}'
        if type(total) is int and total>0:
            subtitle+=f' из {number(max(page+1,(total+size-1)//size))} · всего {number(total)}'
        rich,plain=screen('Все задачи',subtitle=subtitle)
        if personal_failed and not page and not active_only:
            note='Заказы, которые не запустились, доступны в разделе «Мои ошибки».'
            rich+='<footer>'+note+'</footer>'
            plain+='\n'+note
        rich+=button_row(*tabs)
        linked=self.workspace_task_links([item['id'] for item in items])
        buttons=[]
        for item in items:
            tid=item['id']
            local=linked.get(tid)
            name=self.workspace_task_name(item,local)[:70]
            state=snapshot_state(item,'unknown') or 'unknown'
            status=task_state_text(state,str(item.get('state') or ''))
            kind=TASK_KIND_LABELS.get(str(item.get('kind') or ''),'Заказ')
            progress='Обработано '+task_progress(item) if type(item.get('done')) is int and item['done']>=0 else ''
            context=[]
            if local:
                context.append(self.workspace_task_author(local)[:48])
            if created:=self.workspace_task_created(item):
                context.append(created)
            action='cabinet_task:'+tid
            if len(action)>64:action=self.pack_owner_route(action)
            item,text=order_entry(name,action,status,kind,progress,' · '.join(context))
            rich+=item
            plain+=text
            buttons.append([(f'Открыть · {name[:45]}',action,None)])
        if not buttons:
            empty=('Сейчас нет выполняемых или приостановленных задач.' if active_only
                   else 'На этой странице задач нет.' if page else 'Запущенные задачи появятся здесь.')
            rich+='<p>'+h(empty)+'</p>'
            plain+='\n\n'+empty
        nav=[*pagination(prefix,page,more),('↻ Обновить',refresh,None)]
        full=self.owner_keyboard(tabs,*buttons,nav,*controls)
        await self.section_screen(uid,'tasks',rich,plain,self.owner_keyboard(nav,*controls),fallback_keyboard=full)

    def workspace_task_links(self,ids:list[str])->dict:
        if not ids:return {}
        placeholders=','.join('?' for _ in ids)
        rows=self.db.conn.execute(f'''SELECT t.upstream_id,t.task_id,t.display_name,t.user_id,u.username,u.full_name
            FROM tasks t LEFT JOIN users u ON u.user_id=t.user_id WHERE t.upstream_id IN ({placeholders})''',ids)
        return {row['upstream_id']:dict(row) for row in rows}

    def workspace_task_author(self,local:dict)->str:
        if local['user_id']==self.cfg.owner_id:return 'Владелец'
        label='@'+local['username'] if local['username'] else local['full_name'] or f'ID {local["user_id"]}'
        return public_system_text(label)

    def workspace_task_created(self,item:dict)->str:
        raw=item.get('createdAt')
        if not isinstance(raw,str):return ''
        try:
            created=datetime.fromisoformat(raw)
            if created.tzinfo is None:created=created.replace(tzinfo=timezone.utc)
            return created.astimezone(self.schedule_zone).strftime('%d.%m.%Y, %H:%M')
        except (ValueError,OverflowError):
            return ''

    def workspace_task_name(self,result:dict,local:dict|None=None)->str:
        if local:
            return public_system_text(local['display_name'])
        name=re.sub(r'^\[PX-[0-9a-f]{32}\]\s*','',str(result.get('name') or ''),count=1)
        return public_system_text(name or str(result.get('id') or 'Заказ'))

    async def read_workspace_task(self,tid:str)->dict:
        observed_at = now()
        result = await self.api.task(tid)
        state = snapshot_state(result,'unknown')
        if result.get('id') != tid or state is None:
            raise ApiError('invalid_response')
        settling = state in TERMINAL_STATES and settlement_deadline(result)>observed_at
        local=self.workspace_task_links([tid]).get(tid)
        return {'task_id':tid, 'display_name':self.workspace_task_name(result,local)[:100],
                'upstream_id':tid,'workspace':True,
                'kind':result.get('kind'), 'state':state, 'settle_poll_at':settling,
                'snapshot_json':json.dumps(result,ensure_ascii=False),'local_order':local}

    def render_workspace_task(self,card:dict)->tuple[str,str,dict]:
        tid = card['task_id']
        report = [('▥ Отчёт','cabinet_report:'+tid,'primary')] if card['kind'] in PUBLICATION_REPORT_KINDS else []
        snap=json.loads(card['snapshot_json'])
        local=card.get('local_order')
        details=[]
        if local:
            details.append(('Кто создал',self.workspace_task_author(local)[:70]))
        if created:=self.workspace_task_created(snap):
            details.append(('Создано',created))
        view={'timezone_name':self.cfg.timezone_name,'compact':True,'video_count':self.order_card_video_count(card)}
        rich=task_rich(card,tuple(details),**view)
        plain=task_view(card,**view)
        if details:
            plain+='\n\n'+'\n'.join(h(label)+' · '+h(value) for label,value in details)
        if card['kind']=='import':
            geo=snap.get('importGeo')
            if isinstance(geo,dict):
                rows=[]
                for key,label in (('regions','Регионы'),('ages','Возраст аккаунтов'),('sessions','Возраст сессий')):
                    counts=geo.get(key)
                    if isinstance(counts,dict):
                        ranked=sorted(((name,count) for name,count in counts.items() if type(count) is int and count>=0),
                                      key=lambda item:(-item[1],item[0]))
                        if ranked:
                            rows.append((label,', '.join(f'{name[:30]} — {number(count)}' for name,count in ranked[:8])))
                if rows:
                    geo_rich,geo_plain=table_html('Сводка импорта',rows)
                    rich+=geo_rich
                    plain+='\n\n'+geo_plain
        controls=[]
        if card['state'] in ('running','paused'):
            action='pause' if card['state']=='running' else 'resume'
            controls.append(('Ⅱ Пауза' if action=='pause' else '▷ Продолжить',f'wt:{action}:{tid}',None))
            controls.append(('■ Остановить',f'wt:stopask:{tid}','danger'))
        if workspace_task_updates_live(card):
            caption = f'↻ Карточка обновляется примерно каждые {POLL_SECONDS} секунд.'
            rich += '<footer>'+caption+'</footer>'
            plain += '\n\n'+caption
        materials=[('▧ Материалы заказа','order_materials:'+local['task_id'],None)] if local and card['kind'] in ORDERS_WITH_VIDEOS else []
        videos=[('▷ Видео заказа',f'videos:{tid}',None)] if card['kind'] in ORDERS_WITH_VIDEOS else []
        return rich,plain,self.owner_keyboard(
            controls,report,
            self.collected_reply_button(self.cfg.owner_id,card),
            [('▤ Результаты','entries:'+tid,None),('⇩ Экспорт','exports:'+tid,None)],
            videos+materials,
            [('◇ Аккаунты задания','task_accounts:'+tid+':0',None)] if card['kind']!='import' else [],
            [('▥ Итоги сбора','collected:'+tid,None)] if card['kind']=='fetch' else [],
            [('✓ Проверить публикации',f'wt:verify:{tid}',None)] if card['kind']=='publish'
            and card['state'] in ('running','paused','completed','stopped') else [],
            [('↶ Все задачи',self.workspace_tasks_return,None),('↻ Обновить','cabinet_task:'+tid,None)])

    async def workspace_control(self,uid:int,action:str)->None:
        if not self.owner(uid):return
        parts=action.split(':')
        if len(parts)!=3:return
        _,verb,value=parts
        if verb=='videos':return await self.order_videos(uid,value)
        if verb=='stop':
            draft=self.db.draft(uid)
            if not draft or draft['mode']!='workspace_control' or draft['data'].get('token')!=value:
                return await self.say(uid,'Подтверждение устарело. Открой карточку заказа.')
            tid=draft['data']['task_id']
            self.db.clear_draft(uid)
        else:
            tid=value
        if not SAFE_ID.fullmatch(tid):return
        back=self.owner_keyboard([('↶ К заказу','cabinet_task:'+tid,None)])
        try:
            card=await self.read_workspace_task(tid)
            state=card['state']
            if verb=='stopask' and state in ('running','paused'):
                token=token_hex(6)
                self.db.save_draft(uid,'workspace_control','confirm',{'token':token,'task_id':tid})
                return await self.say(uid,'Остановить заказ <b>'+h(card['display_name'])+'</b>?',
                                      self.owner_keyboard([('■ Да, остановить','wt:stop:'+token,'danger')],
                                                          [('↶ К заказу','cabinet_task:'+tid,None)]))
            allowed={'stop':('running','paused'),'pause':('running',),'resume':('paused',),
                     'verify':('running','paused','completed','stopped')}
            if verb=='verify' and card['kind']!='publish':return
            if verb not in allowed or state not in allowed[verb]:
                return await self.live_cards.open_workspace_task(uid,card)
            result=await self.api.call('POST','/v1/tasks/'+pth_id(tid)+'/'+verb,payload={},retries=0)
            if result.get('id')!=tid or snapshot_state(result) is None:
                raise ApiError('invalid_response')
            if verb=='stop':result={**result,'stopRequested':True}
            local=self.db.conn.execute('SELECT task_id FROM tasks WHERE upstream_id=?',(tid,)).fetchone()
            if local:self.save_verified_snapshot(self.db.task(local['task_id']),result,summary_only=True)
            card.update(state=snapshot_state(result),snapshot_json=json.dumps(result,ensure_ascii=False))
            self.db.log(uid,'workspace_'+verb,tid)
            await self.live_cards.open_workspace_task(uid,card)
        except ApiError as exc:
            await self.say(uid,self.account_error_message(uid,exc),back)

    async def workspace_task(self,uid:int,tid:str,*,report:bool=False)->None:
        if not self.owner(uid) or not SAFE_ID.fullmatch(tid):
            return
        back = [('↶ Все задачи',self.workspace_tasks_return,None)]
        card_button = [('↶ Карточка задачи','cabinet_task:'+tid,None)]
        try:
            card = await self.read_workspace_task(tid)
            if report and card['kind'] in PUBLICATION_REPORT_KINDS:
                result=await self.api.publication(tid)
                rich,plain=report_view(card,result)
                rich,plain=diagnostic_section(rich,plain,report_diagnostics(result))
                return await self.tg.rich(uid,rich,plain,self.owner_keyboard(card_button,back))
            await self.live_cards.open_workspace_task(uid,card)
        except ApiError as exc:
            if report and exc.code=='job_running':
                return await self.say(uid,'Подробный отчёт будет доступен после завершения заказа. Текущая статистика — в карточке.',
                                      self.owner_keyboard(card_button,back))
            message = 'Задача больше не найдена.' if exc.status==404 and not report else self.account_error_message(uid,exc)
            await self.say(uid,message,self.owner_keyboard(card_button if report else [],back))

    async def workspace_task_accounts(self,uid:int,tid:str,page:int)->None:
        if not self.owner(uid) or not SAFE_ID.fullmatch(tid):return
        back=[('↶ К заказу','cabinet_task:'+tid,None)]
        try:
            card=await self.read_workspace_task(tid)
            if card['kind']=='import':
                return await self.say(uid,'Для импорта нет пула выполнения.',self.owner_keyboard(back))
            size=12
            data=await self.api.task_account_page(tid,page*size,size)
            if page and page*size>=data['total']:
                page=max(0,(data['total']-1)//size)
                data=await self.api.task_account_page(tid,page*size,size)
        except ApiError as exc:
            return await self.say(uid,self.account_error_message(uid,exc),self.owner_keyboard(back))
        snap=json.loads(card['snapshot_json'])
        counts=[('Сейчас в составе',number(data['total']))]
        for key,label in (('accountsAssigned','Назначено при запуске'),('accountsWorking','В работе сейчас')):
            if type(snap.get(key)) is int:counts.append((label,number(snap[key])))
        rich,plain=table_html('◇ Аккаунты задания · стр. '+str(page+1),
            [('Заказ',card['display_name']),*counts],
            caption='Это текущий состав пула. Для момента запуска сервис показывает только количество аккаунтов.')
        rows=[]
        for account in data['accounts']:
            aid=account['accountId']
            username=public_account_username(account.get('profile'))
            status=ACCOUNT_STATUS[session_state(account)]
            rows.append((username or '—',aid,status))
        if rows:
            rich+=rich_table(('Аккаунт','ID','Сессия'),rows)
            plain+='\n\n'+'\n'.join(f'{h(username)} · <code>{h(aid)}</code> · {h(status)}' for username,aid,status in rows)
        else:
            rich+='<p>В текущем составе нет аккаунтов.</p>'
            plain+='\n\nВ текущем составе нет аккаунтов.'
        prefix='task_accounts:'+tid+':'
        nav=pagination(prefix,page,(page+1)*size<data['total'])
        await self.tg.rich(uid,rich,plain,self.owner_keyboard(nav,[('↻ Обновить',prefix+str(page),None)],back))

    async def task(self,uid:int,task_id:str,*,report_route:str='')->None:
        t=self.db.task(task_id,uid)
        if not t:return await self.say(uid,'Задача не найдена.')
        await self.live_cards.open(uid,t,self.render_task(t,report_route=report_route),report_route=report_route)

    async def confirm_queued_pool(self,uid:int,tid:str,confirmation:str|None)->None:
        if not self.db.is_active(uid,self.cfg.owner_id):return await self.access(uid)
        task=self.db.task(tid,uid)
        if not task or task['state']!='queued' or task['error_code']!=QUEUED_POOL_CHANGE:
            return await self.task(uid,tid)
        current=self.db.account_ids(uid)
        back=[('↶ Заказ','task:'+tid,None)]
        if not current:
            return await self.say(uid,'В пуле пока нет аккаунтов.',keyboard([('◇ Мои аккаунты','accounts',None)],back))
        signature=blake2s(json.dumps([tid,current]).encode(),digest_size=8).hexdigest()
        if confirmation==signature:
            if self.db.refresh_queued_pool(tid,uid,self.cfg.owner_id,current):
                return await self.task(uid,tid)
            return await self.say(uid,'Заказ или пул уже изменился. Открой карточку заново.',keyboard(back))
        previous=payload_account_ids(json.loads(task['payload_json']))
        rich,plain=screen('Подтверди пул для заказа',[
            ('Было аккаунтов',number(len(previous))),('Сейчас в пуле',number(len(current))),
        ],subtitle=task['display_name'],caption='После подтверждения бот проверит текущий состав и вернёт заказ в очередь запуска.')
        await self.tg.rich(uid,rich,plain,keyboard(
            [('✓ Подтвердить пул','orderpool:'+tid+':'+signature,'success')],back))

    async def queued_owner_order_folder(self,uid:int,task_id:str,*,page:int=0,folder:str|None=None)->None:
        if not self.owner(uid):
            return
        task=self.db.task(task_id,uid)
        if not task or task['state']!='queued' or task['upstream_id'] or task['launch_payload_json']:
            return await self.task(uid,task_id)
        back=[('↶ К заказу','task:'+task_id,None)]
        route='orderfolder:'+task_id
        try:
            if folder is not None:
                accounts=await self.api.accounts_in_folder(folder)
                if self.db.owner_pool_conflict(uid,list(accounts),folder):
                    return await self.say(uid,'Эта папка содержит аккаунты участника. Выбери свой пул.',
                                          keyboard([('Выбрать другую',route,None)],back))
                if not any(session_state(a)=='active' for a in accounts.values()):
                    return await self.say(uid,'В этой папке нет активных аккаунтов.',keyboard([('Выбрать другую',route,None)],back))
                if not self.db.change_queued_owner_folder(task,uid,folder,sorted(accounts)):
                    return await self.say(uid,'Аккаунты папки заняты или заказ уже изменился. Обнови карточку и выбери снова.',
                                          keyboard([('Выбрать другую',route,None)],back))
                return await self.task(uid,task_id)
            data,folders=await self.read_account_folders()
        except ApiError:
            return await self.say(uid,'Не удалось проверить список аккаунтов. Попробуй ещё раз.',keyboard([('Открыть папки',route,None)],back))
        choices=[(fid,row['name'],row['count']) for fid,row in folders.items() if row['active'] and not self.db.owner_pool_conflict(uid,[],fid)] if data['available'] else []
        if data['available'] and data['unassigned']:
            choices.append(('none','Аккаунты без папки',data['unassigned']))
        size=8
        page=min(page,max(0,(len(choices)-1)//size))
        buttons=[[(f'{name[:34]} · {number(count)}',f'{route}:set:{fid}',None)]
                 for fid,name,count in choices[page*size:(page+1)*size]]
        rich,plain=screen('Папка для заказа',caption='Выбери папку, аккаунты которой свободны. Изменится только этот заказ.'
                          if choices else 'Нет папок с активными аккаунтами.')
        await self.tg.rich(uid,rich,plain,keyboard(*buttons,pagination(route+':page:',page,(page+1)*size<len(choices)),back))

    def render_task(self,t:dict,*,report_route:str='')->tuple[str,str,dict]:
        if (t['state']=='queued' and self.dispatch_active() and t.get('fire_at',0)<=now()
                and not t.get('error_code') and not t.get('proxy_held') and not t.get('active_limit_held')
                and not t.get('account_pool_wait')
                and self.db.dispatch_capacity_full(self.cfg.max_active_external,self.cfg.poll_seconds)):
            t={**t,'error_code':'queue_capacity_full'}
        task_id=t['task_id']
        state=t['state']
        kind=t['kind']
        started=bool(t['upstream_id'])
        rows=[]
        videos=[('▷ Видео','videos:'+task_id,None)] if kind in ORDERS_WITH_VIDEOS else []
        if state=='queued' and t['error_code']==QUEUED_POOL_CHANGE:
            rows.append([('✓ Подтвердить новый пул','orderpool:'+task_id,'primary')])
        if (state=='queued' and self.owner(t['user_id']) and not t.get('launch_payload_json')
                and (t.get('account_pool_wait') or t.get('error_code')) in ('accounts_reserved','accounts_reserved_paused','owner_pool_conflict')):
            rows.append([('Выбрать другую папку','orderfolder:'+task_id,'primary')])
        if state=='queued' and t.get('proxy_held'):
            rows.append([('Мой трафик','traffic','primary')])
        if state=='paused' and t.get('error_code')==PROXY_BUDGET_HOLD:
            rows.append([('Трафик кабинета','traffic','primary')])
        if state in ('queued','paused') and t.get('error_code')=='personal_proxy_required':
            rows.append([('Проверить личные прокси','pp:mine','primary')])
        if state in ('queued', 'paused') and t.get('error_code') in (LITE_EXHAUSTED, LITE_FAILED):
            rows.append([('Проверить и выбрать замену','pp:lite-replace','primary')])
        if state=='queued' and t.get('error_code') == LITE_CHECKING:
            rows.append([('Мои прокси','pp:mine','primary')])
        if state in ('queued','paused') and t.get('error_code') in ('purchased_proxy_required','owner_proxy_unverified','shared_proxy_mode_conflict'):
            rows.append([('Мои прокси','proxies','primary')])
        if started:
            secondary=('▥ Отчёт','report:'+task_id,None) if kind in PUBLICATION_REPORT_KINDS else ('⇩ Экспорт','exports:'+task_id,None)
            rows.append([('▤ Результаты','entries:'+task_id,'primary'),*videos])
            rows.append([secondary])
        elif videos:
            rows.append(videos)
        if kind=='publish' and started and state in ('completed','stopped','running','paused'):
            rows.append([('✓ Проверить статусы','verify:'+task_id,None)])
        if state in ('running','paused') and started:
            control=('Ⅱ Пауза','pause:'+task_id,None) if state=='running' else ('▷ Продолжить','resume:'+task_id,'success')
            control_row=([control] if self.owner(t['user_id']) else [])+[('■ Остановить','stopconfirm:'+task_id,'danger')]
            if state=='paused' and self.owner(t['user_id']):
                rows.insert(0,control_row)
            else:
                rows.append(control_row)
        reply_button=self.collected_reply_button(t['user_id'],t)
        if reply_button:rows.insert(0,reply_button)
        if account_launch_rejected(t):
            route='ordercheck:view:'+task_id if self.owner(t['user_id']) else 'check_pool'
            rows.insert(0,[('Проверить сессии',route,'primary'),('Открыть аккаунты','accounts',None)])
        if started and kind=='fetch':
            rows.append([('▥ Итоги сбора','collected:'+task_id,None)])
        if kind in PUBLICATION_KINDS and state in TERMINAL_STATES and not t.get('settle_poll_at') and low_publication_rate(json.loads(t['snapshot_json'])):
            rows.append([('Обновить тексты в шаблонах','templates',None)])
        if kind in ('publish','keyword_reply'):
            rows.append([('Материалы заказа','order_materials:'+task_id,None)])
        if empty_video_search(t) and not self.mode_restricted(t['user_id'],'feedwarm'):
            rows.append([('⌕ Изменить тему поиска','new:feedwarm','primary')])
        if started and state in ('completed','stopped') and kind=='publish':
            followups = []
            if not self.mode_restricted(t['user_id'],'reply_links'):
                followups.append(('↪ Доответить','replyinfo:'+task_id,None))
            if not self.mode_restricted(t['user_id'],'commentlike'):
                followups.append(('♡ Долайкать','likeinfo:'+task_id,None))
            if followups:
                rows.append(followups)
        mode=task_order_mode(kind,json.loads(t['payload_json'])) if state in ('completed','failed') else kind
        if state in ('completed','failed') and self.is_reusable(t) and not self.mode_restricted(t['user_id'],mode):
            reuse=[('▧ В шаблоны','template_task:'+task_id,None)] if mode not in TEMPLATE_EXCLUDED_MODES else []
            if account_launch_rejected(t):
                rows.insert(1,[('↻ Проверить и повторить заказ','repeat:'+task_id,None)])
            elif state=='completed':reuse.append(('＋ Повторить','repeat:'+task_id,None))
            elif self.can_replace_order_links(t):reuse.insert(0,('✎ Заменить ссылки','repeat:'+task_id,'primary'))
            rows.append(reuse)
        elif self.failed_collection_reply(t) and not self.mode_restricted(t['user_id'],'source_reply'):
            rows.append([('↻ Проверить и повторить','repeat:'+task_id,'primary')])
        if state=='queued':rows.append([('× Отменить заказ','cancel:'+task_id,'danger')])
        if state in ('completed','stopped','failed','canceled'):
            rows.append([('Скрыть из списка','hide_task:'+task_id,None)])
        default_back='bot_tasks:0' if self.owner(t['user_id']) else 'tasks'
        orders_back=('↶ Мои заказы',self.order_list_routes.get(t['user_id'],default_back),None)
        refresh='refresh:'+task_id
        if report_route:
            orders_back=('↶ Расход по заказам',report_route,None)
            refresh=report_route.replace('traffic:report:orders:',f'traffic:report:refresh:{task_id}:',1)
        rows.append([orders_back,('↻ Обновить',refresh,None)])
        card_options={'timezone_name':self.cfg.timezone_name,'queue_paused':state=='queued' and not self.dispatch_active(),
                      'compact':True,'video_count':self.order_card_video_count(t)}
        txt=task_view(t,**card_options)
        rich=task_rich(t,**card_options)
        if task_updates_live(t) and not card_options['queue_paused']:
            txt+='\n\n↻ Карточка обновляется автоматически.'
            rich+='<footer>↻ Карточка обновляется автоматически.</footer>'
        return rich,txt,keyboard(*rows)

    @staticmethod
    def is_reusable(task:dict) -> bool:
        payload=json.loads(task['payload_json'])
        return task['kind']!='check' and not (payload.get('sourceJob') or payload.get('likeSourceJob'))

    @staticmethod
    def can_replace_order_links(task: dict) -> bool:
        return (task['state'] == 'failed' and not task['upstream_id']
                and task['error_code'] in ('invalid_order_targets', 'short_link_unresolved', 'invalid_target',
                                           'invalid_reply_links', 'too_many_reply_links'))

    @staticmethod
    def failed_collection_reply(task: dict) -> dict | None:
        if task['state'] != 'failed' or task['upstream_id'] or task['error_code'] not in ('invalid_target', 'invalid_order_targets'):
            return None
        payload = json.loads(task['payload_json'])
        return payload if is_collection_reply(payload) else None

    async def templates(self,uid:int,page:int=0,*,scope:str='all')->None:
        if not self.db.is_active(uid,self.cfg.owner_id):return await self.access(uid)
        records=self.db.templates(uid,with_payload=True)
        records=[item for item in records if item['mode'] not in MEDIA_TEMPLATE_MODES or not self.mode_restricted(uid,item['mode'])]
        reviews={item['template_id']:self.db.template_review(uid,item['template_id']) for item in records if item['owned']}
        draft=self.db.draft(uid)
        if draft and draft['mode']=='template_search':self.db.clear_draft(uid)
        query=self.db.preferences(uid).get('template_query','')
        options={'all':'Все','ready':'Готовы','mine':'Личные','team':'Командные',
                 'review':'На проверке','declined':'Отклонены'}
        groups={key:[] for key in options}
        for item in records:
            proposal=reviews.get(item['template_id'])
            if query and not any(query.casefold() in version['name'].casefold() for version in (item,proposal) if version):
                continue
            groups['all'].append(item)
            if item['owned']:groups['mine'].append(item)
            if item['is_shared']:groups['team'].append(item)
            if proposal:groups['review' if proposal['state']=='pending' else 'declined'].append(item)
            mode=template_mode(item)
            if mode in TEMPLATE_LABELS and not self.mode_restricted(uid,mode) and template_matches(item,mode):
                groups['ready'].append(item)
        records=groups[scope]
        filters=[(f'{label} · {len(groups[key])}',f'templates_scope:{key}:0','primary' if scope==key else None)
                 for key,label in options.items()]
        size=10
        page=max(0,min(page,(len(records)-1)//size))
        rows=[[('＋ Создать шаблон','tpl_new','success'),('⌕ Найти','tpl_find',None)],filters[:2],filters[2:4],filters[4:]]
        if query:rows.append([('× Сбросить поиск','tpl_reset',None)])
        common=rows.copy()
        subtitle=options[scope]+f' · {len(records)}'+(f' · Страница {page+1} из {(len(records)+size-1)//size}' if len(records)>size else '')
        rich,txt=screen('Мои шаблоны',subtitle=subtitle)
        if query:
            rich+='<p>Поиск · <b>'+h(query)+'</b></p>'
            txt+='\nПоиск · <b>'+h(query)+'</b>'
        for item in records[page*size:(page+1)*size]:
            tid=item['template_id']
            proposal=reviews.get(tid)
            shown=proposal if proposal and not item['approved_revision'] else item
            name=shown['name']
            mode=template_mode(shown)
            label=TEMPLATE_LABELS.get(mode,'Заказ')
            materials=template_materials(template_values(shown)) if mode in COMMENT_TEMPLATE_MODES else ''
            detail=' · '.join(part for part in (label,materials) if part)
            description='Командный' if item['is_shared'] else 'Личный'
            if proposal:
                description+=' · '+('На проверке' if proposal['state']=='pending' else 'Правки отклонены')
                if item['approved_revision']:description+=' · доступна предыдущая версия'
            action='tpl:'+tid+(f':{scope}:{page}' if scope!='all' or page else '')
            rows.append([(name[:45],action,None)])
            entry,body=order_entry(name,action,description,detail,open_label='Открыть шаблон')
            rich+=entry
            txt+=body
        if not records:
            empty={'all':'Сохрани первый шаблон, чтобы использовать его в новых заказах.',
                   'mine':'У тебя пока нет личных шаблонов.',
                   'team':'Командных шаблонов пока нет.',
                   'ready':'Пока нет готовых к использованию шаблонов.',
                   'declined':'Отклонённых правок нет.',
                   'review':'Нет шаблонов, которые ждут одобрения.'}[scope]
            if query:empty='В этом разделе ничего не найдено. Измени запрос или сбрось поиск.'
            rich+='<p>'+empty+'</p>'
            txt+='\n\n'+empty
        prefix='templates_page:' if scope=='all' else f'templates_scope:{scope}:'
        nav=pagination(prefix,page,len(records)>(page+1)*size)
        back=self.template_order_return(uid) or [('＋ Новый заказ','create',None)]
        rows.extend([nav,back,[HOME_BACK]])
        compact=keyboard(*common,nav,back,[HOME_BACK])
        if isinstance(self.tg,Telegram):await self.tg.rich(uid,rich,txt,compact,fallback_keyboard=keyboard(*rows))
        else:await self.tg.rich(uid,rich,txt,keyboard(*rows))

    async def save_draft_template(self,uid:int):
        d=self.db.draft(uid)
        if not d or d['mode'] not in MODES or d['step']!='review':return
        data={key:value for key,value in d['data'].items()
              if key not in ('wizard_token','fire_at','review_account_ids','review_account_folder','retry_order_id')}
        await self.save_order_template(uid,data['name'],d['mode'],{'draft':data},'wiz_continue')

    async def save_order_template(self,uid:int,name:str,mode:str,payload:dict,back:str)->None:
        if mode in TEMPLATE_EXCLUDED_MODES:return await self.template_unavailable(uid)
        values=template_values({'mode':mode,'name':name,'payload':json.dumps(payload)})
        for field in ('videos','reply_links','like_links'):
            values.pop(field,None)
        asked=set(values.get('ask_fields') or [])
        asked.add('options')
        if mode in MODES:
            asked.update(field for field in ('videos','reply_links','like_links') if field in self.wizard_steps(mode))
        values['ask_fields']=sorted(asked)
        self.db.save_draft(uid,'local_template','review',{'mode':mode,'template_id':None,'values':values,'token':token_hex(6)})
        await self.local_template_field(uid)

    async def from_template(self,uid:int,tid:str):
        if not self.db.is_active(uid,self.cfg.owner_id):return await self.access(uid)
        item=self.db.template(uid,tid)
        if not item:return await self.say(uid,'Шаблон не найден.')
        if not item['approved_revision']:
            hint=('Для заказа нужен одобренный шаблон.' if self.db.template_approval_required()
                  else 'Открой шаблон и сохрани его, чтобы использовать в заказе.')
            return await self.say(uid,hint,keyboard([('↶ Шаблон','tpl:'+tid,None)]))
        data=json.loads(item['payload'])
        if item['mode'] in MEDIA_TEMPLATE_MODES:
            return await self.media_template_drafts(uid,tid)
        if item['mode']=='source_reply':
            return await self.source_template_orders(uid,tid)
        mode=template_mode(item)
        job=data.get('job',{})
        job_mode=task_order_mode(job.get('kind',mode),job)
        if self.mode_restricted(uid,mode) or self.mode_restricted(uid,job_mode):
            return await self.say(uid,'Этот вид заказа доступен только владельцу.')
        if mode=='check' or job_mode=='check':
            return await self.begin(uid,'check')
        if mode not in MODES:
            return await self.say(uid,'Этот вид заказа недоступен.')
        if not self.has_order_pool(uid):return await self.create(uid)
        if mode in COMMENT_TEMPLATE_MODES:
            if not template_matches(item,mode):return await self.say(uid,'В шаблоне нет текстов для этого вида заказа.')
            self.save_wizard_step(uid,mode,'choose_template',{'name':item['name'][:60],'auto_name':True})
            return await self.apply_order_template(uid,tid,self.db.draft(uid))
        if 'draft' in data:
            draft=template_values(item)
            for key in ('fire_at','review_account_ids','review_account_folder','wizard_token','review_edit','template_steps'):
                draft.pop(key,None)
            for field in ('videos','reply_links','like_links'):draft.pop(field,None)
            draft['name']=item['name'][:60]
            remaining=template_input_steps(mode,draft)
            draft.pop('ask_fields',None)
            if remaining:draft['template_steps']=remaining
            self.save_wizard_step(uid,mode,remaining[0] if remaining else 'review',draft)
            return await self.show_wizard(uid)
        if 'job' in data:
            return await self.prepare_copy(uid,data['job'],item['name'])

    async def review_rejected_order(self,uid:int,task:dict,*,replace:str='')->None:
        """Rebuild an editable review. Only the regular wizard can submit it."""
        if not self.db.is_active(uid,self.cfg.owner_id):return await self.access(uid)
        if task['user_id']!=uid or not account_launch_rejected(task) or not self.is_reusable(task):return
        job=json.loads(task['payload_json'])
        mode=task_order_mode(task['kind'],job)
        if mode not in MODES or self.mode_restricted(uid,mode):
            return await self.say(uid,'Этот вид заказа сейчас недоступен.',keyboard([HOME_BACK]))
        if not self.has_order_pool(uid):return await self.create(uid)
        tid=task['task_id']
        current=self.resumable_order(uid)
        if current:
            if current['data'].get('retry_order_id')==tid:
                return await self.wizard_action(uid,'wiz_continue')
            fingerprint=blake2s(json.dumps(current,sort_keys=True).encode(),digest_size=8).hexdigest()
            if replace!=fingerprint:
                return await self.say(uid,'У тебя есть незавершённый заказ. Заменить его черновик повтором?',keyboard(
                    [('Продолжить черновик','wiz_continue','primary')],
                    [('Заменить черновик',f'retryreplace:{tid}:{fingerprint}','danger')],
                    [('↶ К заказу','task:'+tid,None)]))
        name='Повтор · '+task['display_name'].removeprefix('Повтор · ')[:51]
        data=template_values({'mode':mode,'name':name,'payload':json.dumps({'job':job})})
        data.update(retry_order_id=tid,auto_name=True)
        submitted=job.get('submittedTargets') or {}
        for key,field in (('awemeIds','videos'),('replyLinks','reply_links'),
                          ('likeLinks','like_links'),('commentTargets','like_links')):
            if job.get(key):data[field]=submitted.get(key,job[key])
        if mode=='fetch':
            count=(job.get('settings') or {}).get('fetchCount')
            if type(count) is int and 1<=count<=1000:
                data.update(fetch_count=count,custom_fetch_count=True)
        if not self.allow_photos(uid) or job.get('orderPhotos'):
            data.pop('photo_mode',None)
        if valid_order_images(photos:=job.get('orderPhotos')):
            data.update(order_image_files=photos,personal_photo_targets=list(photos))
            data['images_only']=not any(template_texts(data).values())
        if mode in COMMENT_TEMPLATE_MODES and not self.images_only(data):
            template_id=job.get('orderTemplateId')
            template=self.db.template(uid,template_id) if template_id else None
            if template_matches(template,mode):
                expected=template_order_values(template,mode)
                data.update(approved_template=expected['approved_template'],disabled_fields=expected['disabled_fields'])
            if not self.approved_order_template(uid,mode,data):
                return await self.choose_order_template(uid,mode,data)
        self.save_wizard_step(uid,mode,'review',data)
        return await self.preview(uid)

    async def prepare_copy(self,uid:int,job:dict,name:str,*,replace_targets:bool=False,reuse_images:bool=False):
        if not self.db.is_active(uid,self.cfg.owner_id):return await self.access(uid)
        if job.get('sourceJob') or job.get('likeSourceJob'):
            return await self.say(uid,'Запусти повтор из карточки исходной задачи.')
        mode=task_order_mode(job.get('kind',''),job)
        if self.mode_restricted(uid,mode):
            return await self.say(uid,'Этот вид заказа доступен только владельцу.')
        if mode not in MODES:return await self.say(uid,'Этот вид заказа нельзя скопировать.')
        if not self.has_order_pool(uid):return await self.create(uid)
        if mode in COMMENT_TEMPLATE_MODES:
            data={'name':name[:60],'auto_name':True}
            if not replace_targets:
                submitted=job.get('submittedTargets') or {}
                for field,key in (('videos','awemeIds'),('reply_links','replyLinks')):
                    if job.get(key):data[field]=submitted.get(key,job[key])
            if mode=='keyword_reply' and (job.get('settings') or {}).get('fetchKeywords'):
                data['keywords']=job['settings']['fetchKeywords']
            if reuse_images and valid_order_images(photos:=job.get('orderPhotos')):
                data.update(order_image_files=photos,personal_photo_targets=list(photos))
                assets=job.get('assets') or {}
                if not assets.get('commentTexts') and not assets.get('replyTexts'):
                    data.update(images_only=True,options=job.get('settings') or {})
                    required=self.wizard_steps(mode)[1]
                    step=required if not data.get(required) else 'options'
                    self.save_wizard_step(uid,mode,step,data)
                    return await self.show_wizard(uid)
            return await self.choose_order_template(uid,mode,data)
        data=template_values({'mode':mode,'name':name,'payload':json.dumps({'job':job})})
        if not self.allow_photos(uid):data.pop('photo_mode',None)
        remaining=template_input_steps(mode,data)
        if remaining:data['template_steps']=remaining
        self.save_wizard_step(uid,mode,remaining[0] if remaining else 'review',data)
        await self.show_wizard(uid)

    async def copy_preview(self,uid:int)->None:
        draft=self.db.draft(uid)
        if not draft or draft['mode']!='task_copy':return
        data=draft['data'];job=data['job']
        mode=task_order_mode(job['kind'],job)
        if self.mode_restricted(uid,mode):
            return await self.say(uid,'Этот вид заказа доступен только владельцу.')
        pool = await self.review_order_accounts(uid,draft)
        if pool is None:return
        ids,pool_label = pool
        entries=[('Вид заказа',MODES[mode][0]),(pool_label,len(ids))]
        pool_warning,pool_buttons=self._preview_pool_health(uid,draft,entries)
        for key,label in (('awemeIds','Видео'),('replyLinks','Ссылки для ответов'),('likeLinks','Ссылки для лайков'),
                          ('commentTargets','Цели для лайков')):
            if job.get(key):entries.append((label,len(job[key])))
        for key,label in (('commentTexts','Тексты комментариев'),('replyTexts','Тексты ответов')):
            if job['assets'].get(key):entries.append((label,len(job['assets'][key])))
        if job.get('likesPerComment'):entries.append(('Лайков на комментарий',job['likesPerComment']))
        entries.extend(order_settings_rows(mode,job.get('settings') or {}))
        if job.get('usePhoto'):
            entries.append(('Фото из материалов','Включены'))
        launch=order_launch(None,self.cfg.timezone_name,paused=not self.dispatch_active())
        callouts=[]
        if pool_warning:
            callouts.append(callout_block(pool_warning,prefix='⚠️'))
        rich,plain=compose_screen(
            '▤ Проверка копии заказа',
            subtitle=data['name'],
            lead=launch,
            blocks=[kv_block('Параметры копии',('Параметр','Значение'),entries,code_values=True)],
            callouts=callouts,
        )
        token=self.wizard_token(draft)
        await self.tg.rich(uid,rich,plain,keyboard(
            [('✓ Поставить в очередь','wiz:submit:'+token,'success')],
            pool_buttons,
            [('× Отменить','wiz:cancel:'+token,'danger')]))

    async def queue_existing(self,uid:int,job:dict,name:str,token:str,*,allow_queue:bool=False):
        if not self.db.is_active(uid,self.cfg.owner_id):return await self.access(uid)
        if self.mode_restricted(uid,task_order_mode(job.get('kind',''),job)):
            return await self.say(uid,'Этот вид заказа доступен только владельцу.')
        draft = self.db.draft(uid)
        if not draft or draft['mode']!='task_copy':return
        if task_order_mode(job.get('kind',''),job) in COMMENT_TEMPLATE_MODES:
            return await self.prepare_copy(uid,job,name)
        try:
            ids=self.confirmed_order_accounts(uid,draft)
            if not ids:return await self.create(uid)
            options=order_task_options(job.get('settings'))
            if 'feedWarm' in job:validate_feedwarm(job['feedWarm'],account_count=len(ids))
            payload={key:value for key,value in job.items() if key!='accountFolder'}
            payload['settings']={**options,'delaySeconds':DEFAULT_ACCOUNT_DELAY,'uniqueText':False}
            payload['assets']={**job['assets'],'accountIds':ids}
            folder=self.confirmed_order_folder(uid,draft)
            if folder is not None:
                payload['accountFolder']=folder
            tid=self.db.queue_task(uid,name,job['kind'],payload,
                max_daily=self.cfg.max_tasks_per_day,max_open=self.cfg.max_open_tasks,draft_token=token,
                ask_if_saturated=not allow_queue)
            await self.task(uid,tid)
        except ActiveOrderLimit as exc:
            return await self.order_limit_prompt(uid,exc.limit,token)
        except ValueError as exc:
            await self.say(uid,'<b>! Копия не создана</b>\n'+h(exc),keyboard(
                [('↶ К проверке','wiz_continue',None)],[('↶ Мои заказы','tasks',None)]))

    async def schedules(self,uid:int,page:int=0):
        size=8
        tasks=self.db.scheduled_tasks(uid,size+1,page*size)
        if page and not tasks:
            page=0
            tasks=self.db.scheduled_tasks(uid,size+1)
        subtitle='Часовой пояс для ввода дат · '+self.cfg.timezone_name
        rich,plain=screen('◷ Расписание',subtitle=subtitle)
        rows=[]
        for t in tasks[:size]:
            name=t['display_name'][:60]
            date=self.format_date(t['fire_at'])
            status=' · '+h(state_label(t['state']))
            rich+=button_row((name,'task:'+t['task_id'],'link'))+'<footer>'+rich_time(t['fire_at'],date)+status+'</footer>'
            plain+='\n\n<b>'+h(name)+'</b>\n'+h(date)+status
            rows.append([('◷ '+name[:45],'task:'+t['task_id'],None)])
        if not tasks:
            rich+='<p>Запланированных задач нет.</p>'
            plain+='\n\nЗапланированных задач нет.'
        back='↶ Отчёты и расписание' if self.owner(uid) else '↶ Отчёты'
        controls=[[*pagination('schedules:',page,len(tasks)>size),('Обновить',f'schedules:{page}',None)],
                  [('＋ Новый заказ','create',None)] if self.db.is_active(uid,self.cfg.owner_id) else [],
                  [(back,'tools',None)]]
        full=keyboard(*rows,*controls)
        if isinstance(self.tg,Telegram):
            await self.tg.rich(uid,rich,plain,keyboard(*controls),fallback_keyboard=full)
        else:
            await self.tg.rich(uid,rich,plain,full)

    async def settings(self,uid:int):
        draft=self.db.draft(uid)
        if draft and (draft['mode']=='preset_action' or
                      (draft['mode']=='owner_edit' and draft['step'] in LEGACY_SETTINGS_PANELS)):
            self.db.clear_draft(uid)
        return await self.order_defaults_callback(uid,'defaults')

    async def posts(self,uid:int):
        if not self.owner(uid):
            return await self.say(uid,'<b>▷ Публикации · Видео / фото</b>\n\n'
                'Видео, альбомы и общую очередь ведёт администратор команды.',
                keyboard([('▣ Мои задачи','tasks','primary')],[('↶ Обзор','home',None)]))
        if not self.media_orders_visible(uid):
            return await self.say(uid,'Виды публикаций скрыты в настройках.',keyboard([('▣ Виды заказов','adm:modes',None)]))
        await self.say(uid,'<b>▷ Публикации</b>\n\nПодготовь черновик, создай план и запусти публикацию.',keyboard(
            [('▧ Черновики','owner_show:drafts','primary')],
            self.media_order_buttons(uid),
            [('＋ Новая публикация','owner_show:drafts',None),('▤ Последний план','owner_show:plan_latest',None)],
            [('▣ Очередь публикаций','owner_show:post_queue',None)],
            [('▧ Шаблоны подписей','owner_show:post_templates',None)],
            [('↶ Обзор','home',None)]))

    async def materials(self,uid:int):
        if not self.owner(uid):
            return await self.say(uid,'<b>▤ Материалы</b>\n\n'
                'Тексты для твоих задач отправляются локально внутри задания. '
                'Общие материалы кабинета других участников недоступны.',keyboard(
                [('▧ Мои шаблоны','templates','primary')],[('＋ Новая задача','create',None)],[('↶ Инструменты','tools',None)]))
        await self.say(uid,'<b>▤ Общие материалы</b>\n\n'
            'Только администратор может изменять глобальные материалы.',keyboard(
            [('▣ Комментарии','owner_show:asset_comments',None),('▣ Ответы','owner_show:asset_replies',None)],
            [('Сгенерировать комментарии','generate_texts:comment',None),('Сгенерировать ответы','generate_texts:reply',None)],
            [('✎ Заменить комментарии','owner_edit:asset_comments',None)],
            [('✎ Заменить ответы','owner_edit:asset_replies',None)],
            [('▣ Фото комментариев','owner_show:photos',None),('▣ Фото ответов','owner_show:photos_replies',None)],
            [('↑ Загрузить фотографию','upload:photo','success')],
            [('↶ Обзор','home',None)]))

    async def owner_show(self,uid:int,key:str,page:int=0)->None:
        if not self.owner(uid):return
        if key in LEGACY_SETTINGS_PANELS:return await self.settings(uid)
        if key=='accounts_check':
            status = await read_workspace_account_check(self.api, self.db)
            return await self.live_cards.open_account_check(uid,status)
        if key=='proxies_check':
            return await self.show_proxy_check(uid)
        if key=='proxies':
            return await self.proxies(uid)
        endpoints={
          'drafts':'/v1/posts/drafts',
          'plan_latest':'/v1/posts/plan/latest','post_queue':'/v1/posts','queue_state':'/v1/posts/queue',
          'post_templates':'/v1/posts/templates',
          'photos':'/v1/photos','photos_replies':'/v1/photos','asset_comments':'/v1/assets/commentTexts',
          'asset_replies':'/v1/assets/replyTexts', 'stats':'/v1/statistics',
          'schedule_upstream':'/v1/schedules', 'posts_summary':'/v1/posts/summary',
        }
        if key not in endpoints:return
        size = {'post_queue':15, 'schedule_upstream':20}.get(key)
        params = {'target':'replies'} if key=='photos_replies' else None
        if size is not None:
            params = {'offset':page*size, 'limit':size}
        try:result=await self.api.call('GET',endpoints[key],params=params)
        except ApiError as exc:
            if key!='plan_latest' or exc.status!=404:raise
            result={}
        if key in ('asset_comments','asset_replies'):
            content=result.get('lines',[])
            visible, page, nav = owner_list_page(content, key, page, 15)
            txt='<b>▤ '+h('Комментарии' if key=='asset_comments' else 'Ответы')+'</b>\n'
            txt+=f'Записей: <code>{len(content)}</code> · стр. {page+1}\n\n'
            txt+='\n'.join('├ '+h(str(x)[:120]) for x in visible)
            return await self.say(uid,txt,keyboard(nav,[('✎ Заменить','owner_edit:'+key,'primary')],[('↶ Материалы','materials',None)]))
        if key in ('stats','posts_summary'):
            if key=='stats':
                rows=[]
                for name,label in (('today','Сегодня'),('day','24 часа'),('week','7 дней'),('all','Всего')):
                    totals=result.get(name) or {}
                    rows.append((label,totals.get('comments',0),totals.get('replies',0),totals.get('moderation',0)))
                rich='<h2>▤ Статистика кабинета</h2>'+rich_table(('Период','Комментарии','Ответы','Модерация'),rows)
                plain='<b>▤ Статистика кабинета</b>\n'+'\n'.join(
                    f'├ {h(label)} · {h(comments)} / {h(replies)} / {h(moderation)}'
                    for label,comments,replies,moderation in rows)
                return await self.tg.rich(uid,rich,plain,keyboard([('↶ Панель','admin',None)]))
            values=[(k,v) for k,v in result.items() if isinstance(v,(str,int,float,bool))]
            rich,plain=table_html('▤ '+key,values[:45])
            return await self.tg.rich(uid,rich,plain,keyboard([('↶ Обзор','home',None)]))
        if key=='drafts':
            items=[item for item in select_items(result) if item.get('kind') not in ('video','photo')
                   or not self.mode_restricted(uid,item['kind']+'_post')]
            visible, page, nav = owner_list_page(items, key, page, 25)
            rows=[]
            for item in visible:
                oid=str(item.get('id',''))
                if SAFE_ID.fullmatch(oid):rows.append([(f'▧ {str(item.get("name") or oid)[:36]}','draft:'+oid,None)])
            rows.extend([nav,self.media_order_buttons(uid)])
            rows.append([('↶ Публикации','posts',None)])
            return await self.say(uid,'<b>▧ Черновики</b>\n\n'
                f'Всего: <code>{number(result.get("total",len(items)))}</code> · стр. {page+1}\n'
                'Выбери черновик или создай новый.',self.owner_keyboard(*rows))
        if key=='post_queue':
            items=select_items(result,('items','tasks','posts','queue'))
            total = result.get('total', len(items))
            nav = pagination('owner_show:post_queue:', page, (page+1)*size < total)
            text=f'<b>▣ Очередь публикаций</b> · стр. {page+1}\n'
            text+=f'Всего: <code>{number(total)}</code> · '
            text+='на паузе\n\n' if result.get('paused') else 'активна\n\n'
            for item in items[:15]:
                state=item.get('outcome') or item.get('state','')
                text+='├ <code>'+h(item.get('id',''))+'</code> · '+h(POST_STATUS_LABELS.get(state,'Статус уточняется'))+'\n'
            if not items:text+='На этой странице записей нет.\n'
            rows=[[(f'▷ {str(x.get("name") or x.get("id"))[:36]}', 'post:'+str(x['id']),None)]
                  for x in items[:15] if SAFE_ID.fullmatch(str(x.get('id') or ''))]
            rows += [nav,[('▥ Состояние очереди','owner_show:queue_state',None)],
                   [('Ⅱ Пауза','owner_go:posts_pause',None),('▷ Продолжить','owner_go:posts_resume','success')],
                   [('↻ Обновить статусы','owner_go:posts_refresh','primary')],
                   [('× Отменить ожидающие','owner_go:posts_cancel_queued','danger')],
                   [('× Очистить историю','owner_go:posts_clear_history','danger')],
                   [('↶ Публикации','posts',None)] ]
            return await self.say(uid,text,self.owner_keyboard(*rows))
        if key=='queue_state':
            rows = [
                ('Состояние', 'На паузе' if result.get('paused') else 'Активна'),
                ('Записей', number(result.get('total'))),
                ('В работе / лимит', f'{number(result.get("active"))} / {number(result.get("activeLimit"))}'),
                ('Ждут повтора', number(result.get('retrying'))),
                ('Подписка кабинета', 'Активна' if result.get('subscriptionActive') else 'Не активна'),
            ]
            retry_at = result.get('nextRetryAt')
            if type(retry_at) is int and 0 < retry_at < 10**14:
                rows.append(('Следующий повтор', self.format_date(retry_at//1000)))
            rich,plain = table_html('▥ Состояние очереди публикаций', rows)
            return await self.tg.rich(uid,rich,plain,keyboard(
                [('↻ Обновить','owner_show:queue_state','primary')],
                [('↶ Очередь публикаций','owner_show:post_queue',None)]))
        if key=='plan_latest':
            if not result or not result.get('id'):
                return await self.say(uid,'План пока не создан.',keyboard([('◷ Создать план','owner_edit:post_plan','success')]))
            pid=str(result['id'])
            if not SAFE_ID.fullmatch(pid):return
            return await self.show_plan(uid,pid,result)
        if key=='post_templates':
            items=select_items(result)
            visible, page, nav = owner_list_page(items, key, page, 25)
            rows=[]
            for v in visible:
                oid=str(v.get('id',''))
                if SAFE_ID.fullmatch(oid):rows.append([(f'▧ {str(v.get("name") or oid)[:42]}','posttpl:'+oid,None)])
            rows.extend([nav,[('＋ Создать','owner_edit:post_template','success')]])
            rows.append([('↶ Публикации','posts',None)])
            return await self.say(uid,f'<b>▧ Шаблоны подписей</b>\nВсего: {len(items)} · стр. {page+1}',self.owner_keyboard(*rows))
        if key in ('photos','photos_replies'):
            items=select_items(result)
            visible, page, nav = owner_list_page(items, key, page, 25)
            rows=[]
            for item in visible:
                oid=str(item.get('id',''))
                if SAFE_ID.fullmatch(oid):rows.append([(f'▣ {oid[:20]} · {item.get("width","")}×{item.get("height","")}',
                                                       'photo:'+('r:' if key=='photos_replies' else 'c:')+oid,None)])
            rows.extend([nav,[('↑ Добавить','upload:photo','success')],[('↶ Материалы','materials',None)]])
            return await self.say(uid,f'<b>▣ Фото</b>\nВсего: <code>{len(items)}</code> · стр. {page+1}',self.owner_keyboard(*rows))
        if key=='schedule_upstream':
            items=select_items(result)
            nav = pagination('owner_show:schedule_upstream:', page, result.get('more') is True)
            lines = '\n'.join('├ '+h(x.get('id',''))+' · '+h(x.get('state','')) for x in items)
            return await self.say(uid,f'<b>◷ Задания в расписании API</b> · стр. {page+1}\n\n'+
                (lines or 'На этой странице записей нет.'),keyboard(nav,[('↶ Обзор','home',None)]))

    async def show_plan(self,uid:int,pid:str,result:dict|None=None):
        if not self.owner(uid):return
        v=result or await self.api.call('GET','/v1/posts/plan/'+pth_id(pid))
        if v.get('id')!=pid:raise ApiError('invalid_response')
        await self.live_cards.open_check(uid,'media_plan',self.render_post_plan(v),v.get('state')=='checking',pid)

    def render_post_plan(self,v:dict)->tuple[str,str,dict]:
        pid=v['id']
        labels={'id':'ID плана','state':'Статус','postsTotal':'Публикаций','queued':'В очереди',
                'accepted':'Подошли','skipped':'Пропущено','checked':'Проверено','candidates':'Кандидатов','error':'Ошибка'}
        fields=[(label,public_system_text(str(v[key])) if key=='error' else v[key])
                for key,label in labels.items() if key in v and v[key] not in (None,'')]
        states={'checking':'Проверяется','ready':'Готов к запуску','queued':'В очереди',
                'failed':'Ошибка','canceled':'Отменён','expired':'Срок истёк'}
        state=v.get('state')
        if post_plan_expired(v) and not v.get('queued'):
            state='expired'
        fields=[(label,states.get(state,state) if label=='Статус' else value) for label,value in fields]
        if state=='checking':
            fields.append(('Следующий шаг','Обнови план после проверки аккаунтов'))
        elif state=='ready' and not v.get('postsTotal'):
            fields.append(('Следующий шаг','Проверь черновики и доступные аккаунты'))
        rich,plain=table_html('◷ План публикаций',fields)
        launch=[('✓ Запустить план','plan_confirm:'+pid,'success')] if post_plan_ready(v) and self.media_plan_visible(pid,plan=v) else []
        return rich,plain,self.owner_keyboard(launch,
            [('↻ Обновить план','plan:'+pid,None)],
            [('× Удалить план','plan_delete_confirm:'+pid,'danger')],
            [('↶ Публикации','posts',None)])

    def media_plan_visible(self,pid:str,*,plan:dict|None=None)->bool:
        uid=self.cfg.owner_id
        kinds=('video','photo')
        enabled={kind for kind in kinds if not self.mode_restricted(uid,kind+'_post')}
        if not enabled:return False
        if len(enabled)==len(kinds):return True
        registered={kind for kind in kinds if self.db.owned('post_plan_'+kind,pid,uid)}
        if not registered.issubset(enabled):return False
        if plan is None:return True
        drafts=plan.get('drafts')
        if isinstance(drafts,list) and drafts:
            visible_kinds=tuple(enabled)
            return all(isinstance(draft,dict) and draft.get('kind') in visible_kinds for draft in drafts)
        return bool(registered) and (drafts is None or drafts==[])

    async def create_post_plan(self,uid:int,body:dict,*,kind:str)->None:
        if not self.owner(uid):return
        if self.mode_restricted(uid,kind+'_post'):
            raise ValueError('Этот вид публикации скрыт в настройках.')
        self._allowed_fields(body,'PostPlanRequest')
        result=await self.api.call('POST','/v1/posts/plan',payload=body,retries=0)
        returned=result.get('drafts')
        if returned is not None and (not isinstance(returned,list) or
                any(not isinstance(item,dict) or item.get('kind')!=kind for item in returned) or
                returned and [item.get('id') for item in returned]!=body['draftIds']):
            raise ValueError('В плане другие черновики. Проверь выбранную публикацию перед повтором.')
        draft=self.db.draft(uid)
        if draft and draft['mode']=='owner_edit' and draft['step']=='post_plan':self.db.clear_draft(uid)
        self.db.log(uid,'owner_edit','post_plan')
        pid=result.get('id')
        if isinstance(pid,str) and SAFE_ID.fullmatch(pid):
            self.db.register_object('post_plan_'+kind,pid,uid)
            return await self.show_plan(uid,pid,result)
        raise ValueError('Создание плана не подтверждено. Проверь последний план в разделе «Публикации» перед повтором.')

    async def draft_info(self,uid,oid:str):
        if not self.owner(uid):return
        d=await self.api.call('GET','/v1/posts/drafts/'+pth_id(oid))
        if d.get('id')!=oid or d.get('kind') not in ('video','photo'):
            raise ApiError('invalid_response')
        pending=self.db.draft(uid)
        if pending and pending['mode']=='upload' and pending['step']=='album_'+oid:
            self.db.clear_draft(uid)
        labels={'name':'Название','kind':'Тип','description':'Описание','hashtags':'Хештеги',
                'visibility':'Видимость','comments':'Комментарии','activeTasks':'Активных задач','sizeBytes':'Размер, Б',
                'durationMs':'Длительность, мс','selected':'Выбран'}
        fields=[(label,('Да' if d[key] else 'Нет') if isinstance(d[key],bool) else str(d[key])[:160])
                for key,label in labels.items() if key in d and d[key] not in (None,'')]
        album=d.get('kind')=='photo'
        fields=[(label,('Карусель' if album else 'Видео') if label=='Тип' else value) for label,value in fields]
        photos=d.get('photos')
        if album and isinstance(photos,list):
            fields.append(('Фото в альбоме',len(photos)))
        rich,plain=table_html('▧ Черновик',fields)
        visible=not d.get('activeTasks') and not self.mode_restricted(uid,d['kind']+'_post')
        add_photo=[('＋ Добавить фото','upload:album_'+oid,'primary')] if visible and album else []
        plan=[('◷ Создать план для черновика','draft_plan:'+oid,'success')] if visible and (not album or photos) else []
        await self.tg.rich(uid,rich,plain,self.owner_keyboard(
            [('✎ Изменить','owner_edit:draft_'+oid,'primary'),('▧ Применить шаблон подписи','caption_pick:'+oid+':0',None)] if visible else [],
            plan,
            add_photo,
            [('× Удалить','draft_delete_confirm:'+oid,'danger')],
            [('↶ Черновики','owner_show:drafts',None)]))

    async def owner_edit(self,uid:int,key:str):
        if not self.owner(uid):return
        if key in LEGACY_SETTINGS_PANELS:return await self.settings(uid)
        if key=='album' and self.mode_restricted(uid,'photo_post'):
            return await self.say(uid,'Публикация фотоальбомов скрыта в настройках.')
        if key=='post_plan':
            return await self.say(uid,'Этот ввод больше не используется. Создай заказ или выбери черновик публикации: параметры задаются кнопками.',keyboard([('↶ Обзор','home',None)]))
        if key.startswith('draft_'):
            return await self.begin_media_order(uid,key[6:])
        if key=='post_template':
            self.db.save_draft(uid,'caption_template','name',{})
            return await self.say(uid,'<b>▧ Новая подпись</b>\n\nВведи название шаблона, до 60 символов.',keyboard([('Отменить','discard',None)]))
        text={
         'album':'Отправь название нового фотоальбома (до 80 символов).',
         'asset_comments':'Отправь новые строки комментариев текстом либо TXT-документом. Это полностью заменит общие материалы.',
         'asset_replies':'Отправь новые строки ответов текстом либо TXT-документом. Это полностью заменит общие материалы.',
        }.get(key)
        if not text:return
        self.db.save_draft(uid,'owner_edit',key,{})
        labels={'album':'Новый фотоальбом',
                'asset_comments':'Материалы · комментарии','asset_replies':'Материалы · ответы'}
        await self.say(uid,'<b>✎ '+h(labels.get(key,'Редактировать черновик'))+'</b>\n\n'+text,
                       keyboard([('↶ Отмена','discard',None)]))

    async def aux_input(self,uid:int,d:dict,text:str):
        if not self.owner(uid):return
        mode,step=d['mode'],d['step']
        if mode=='preset_action' or (mode=='owner_edit' and step in LEGACY_SETTINGS_PANELS):
            return await self.settings(uid)
        if mode!='owner_edit':return
        if step in ('post_plan','post_template') or step.startswith('draft_'):
            return await self.owner_edit(uid,step)
        try:
            if step in ('asset_comments','asset_replies'):
                content=limited_lines(text,300,1000)
                path='/v1/assets/'+('commentTexts' if step=='asset_comments' else 'replyTexts')
                await self.api.call('PUT',path,payload={'lines':content},retries=0)
                message='Материалы обновлены: '+str(len(content))
            elif step=='album':
                if self.mode_restricted(uid,'photo_post'):raise ValueError('Публикация фотоальбомов скрыта в настройках.')
                name=text.strip()
                if not 1<=len(name)<=80:raise ValueError('Название: до 80 символов')
                result=await self.api.call('POST','/v1/posts/drafts',payload={'kind':'photo','name':name},retries=0)
                oid=result.get('id')
                if not isinstance(oid,str) or not SAFE_ID.fullmatch(oid) or result.get('kind')!='photo':
                    raise ValueError('Создание альбома не подтверждено. Проверь список черновиков перед повтором.')
                self.db.log(uid,'owner_edit',step)
                return await self.upload_intro(uid,'album_'+oid,notice=f'<b>✓ Фотоальбом создан</b>\n{h(name)}')
            else:raise ValueError('Этот способ ввода больше не используется. Открой карточку заново.')
            self.db.log(uid,'owner_edit',step)
            self.db.clear_draft(uid)
            await self.say(uid,'<b>✓ Готово</b>\n'+message,keyboard([('↶ Обзор','home',None)]))
        except (ApiError,ValueError) as exc:
            msg=safe_api_error(exc.code) if isinstance(exc,ApiError) else h(exc)
            await self.say(uid,'<b>Действие не завершено</b>\n'+msg+'\nВвод можно исправить или /cancel.')

    @staticmethod
    def _allowed_fields(obj:dict,schema_name:str,partial:bool=False):
        doc=load_spec()
        schema=(doc['paths']['/v1/posts/drafts/{id}']['patch']['requestBody']['content']['application/json']['schema'] if schema_name=='PostDraftPatch' else doc['components']['schemas'][schema_name])
        extras=set(obj)-set(schema.get('properties',{}))
        if extras:raise ValueError('Неизвестные поля: '+', '.join(sorted(extras)))
        if not partial and not set(schema.get('required',[])).issubset(obj):
            raise ValueError('Отсутствуют обязательные поля: '+', '.join(sorted(set(schema['required'])-set(obj))))
        check=schema if not partial else {**schema,'required':[]}
        if not valid_body(check,obj):raise ValueError('Некорректный тип поля.')

    @staticmethod
    def account_check_active(status:dict)->bool:
        return check_status(status) == 'active'

    def render_account_check(self,status:dict,*,origin:str|None=None)->tuple[str,str,dict]:
        active=self.account_check_active(status)
        raw=str(status.get('state') or '').lower()
        state='В работе' if active else {
            'done':'Завершена','finished':'Завершена','completed':'Завершена','idle':'Ожидание запуска',
            'unchecked':'Ожидание запуска',
            'stopped':'Остановлена','canceled':'Остановлена','cancelled':'Остановлена',
            'error':'Ошибка','failed':'Ошибка'}.get(raw,'Состояние уточняется')
        rows=[('Статус',state),('Проверено',f'{number(status.get("checked"))} / {number(status.get("total"))}')]
        fields=(('valid','Активны'),('expired','Сессии истекли'),('failed','Ошибки'),
                ('waiting','Ожидают'),('webOnly','Только веб'),('averageMs','Среднее время · мс'))
        rows.extend((label,number(status[key])) for key,label in fields if type(status.get(key)) is int)
        if isinstance(status.get('errors'),dict):
            reasons=error_breakdown([{'code':code,'count':amount} for code,amount in status['errors'].items()])
            if reasons:
                rows.append(('Причины',' · '.join(f'{label} {number(total)}' for label,total in reasons.items())))
        caption='Проверка охватывает весь кабинет.'
        if active:caption+=' Обновляется автоматически.'
        if origin:caption+=' Заказ не запустится без твоего подтверждения.'
        rich,plain=table_html('✓ Проверка аккаунтов кабинета',rows,caption)
        start='ordercheck:start:'+origin if origin else 'owner_go:accounts_check'
        refresh='ordercheck:view:'+origin if origin else 'owner_show:accounts_check'
        control=('■ Остановить','owner_go:accounts_check_stop','danger') if active else ('✓ Проверить все',start,'primary')
        back=('↶ Аккаунты','accounts',None)
        if origin=='review':back=('↶ К проверке заказа','wiz_continue',None)
        elif origin:back=('↶ К заказу','task:'+origin,None)
        return rich,plain,keyboard([control],[('↻ Обновить',refresh,None)],[back])

    async def post_info(self,uid:int,oid:str,result:dict|None=None):
        if not self.owner(uid):return
        v=result if result is not None else await self.api.call('GET','/v1/posts/'+pth_id(oid))
        if v.get('id')!=oid:
            raise ApiError('invalid_response')
        await self.live_cards.open_check(uid,'media_post',self.render_post_card(v),
            v.get('outcome') in ('queued','uploading','submitting','pending','moderation'),oid)

    def render_post_card(self,v:dict)->tuple[str,str,dict]:
        oid=v['id']
        rows=[(label,str(v.get(key) if v.get(key) is not None else '—')[:150]) for key,label in (
            ('id','ID'),('name','Название'),('outcome','Статус'),('attempts','Попытки'),('accountName','Аккаунт'))]
        rows=[(label,POST_STATUS_LABELS.get(v.get('outcome'),'Статус уточняется') if label=='Статус' else value)
              for label,value in rows]
        if v.get('errorCode'):
            rows.append(('Ошибка',safe_api_error(v['errorCode'])))
        rows.append(('Тип','Фотоальбом' if v.get('kind')=='photo' else 'Видео'))
        if v.get('maxAttempts'):
            rows.append(('Попыток / лимит',f'{number(v.get("attempts"))} / {number(v["maxAttempts"])}'))
        stats=v.get('stats')
        if isinstance(stats,dict):
            rows.extend((label,number(stats[key])) for key,label in
                        (('views','Просмотры'),('likes','Лайки'),('comments','Комментарии'),('shares','Репосты'))
                        if type(stats.get(key)) is int)
        if v.get('cancelRequested'):
            rows.append(('Остановка','Запрошена, ожидается подтверждение'))
        if link:=public_result_link(v.get('postUrl')):
            rows.append(('Ссылка на пост',link))
        rich,plain=table_html('▣ Публикация',rows)
        outcome=v.get('outcome')
        refresh=[('↻ Перепроверить','post_go:refresh:'+oid,None)] if outcome in (
            'pending','moderation','published','unconfirmed','unknown') else []
        retry=[('↻ Повторить','post_retry_confirm:'+oid,'danger')] if outcome in ('failed','unknown') else []
        cancel=[('■ Отменить','post_go:cancel:'+oid,'danger')] if (
            outcome in ('queued','uploading') and not v.get('cancelRequested')) else []
        if v.get('outcome') in ('queued','uploading','submitting','pending','moderation'):
            rich+='<footer>Карточка обновляется автоматически.</footer>'
            plain+='\n\nКарточка обновляется автоматически.'
        return rich,plain,self.owner_keyboard(
            refresh,retry,cancel,
            [('↻ Обновить карточку','post:'+oid,None)],
            [('↶ Очередь публикаций','owner_show:post_queue',None)])

    async def result_order(self,uid:int,tid:str)->dict|None:
        is_owner=self.owner(uid)
        job=self.db.task(tid,None if is_owner else uid)
        if job or not is_owner:return job
        if SAFE_ID.fullmatch(tid):return await self.read_workspace_task(tid)
        return None

    @staticmethod
    def result_callback(uid:int,job:dict,action:str)->str:
        if job.get('workspace'):prefix='cabinet_'+action
        elif job['user_id']!=uid:prefix='adm:'+('job' if action=='task' else action)
        else:prefix=action
        return prefix+':'+job['task_id']

    async def order_videos(self,uid:int,tid:str,page:int=0)->None:
        if not SAFE_ID.fullmatch(tid):return
        markup=self.owner_keyboard if self.owner(uid) else keyboard
        try:
            task=await self.result_order(uid,tid)
            if not task:return await self.say(uid,'Заказ не найден.')
            back=[('↶ К заказу',self.result_callback(uid,task,'task'),None)]
            local=task
            if task.get('workspace'):
                local_order=task.get('local_order')
                local=self.db.task(local_order['task_id']) if local_order else None
            if local:
                links=submitted_order_links(json.loads(local.get('payload_json') or '{}'))
            else:
                snapshot=json.loads(task.get('snapshot_json') or '{}')
                links=[(link,link) for link in order_video_links(snapshot)]
            size=10
            page=min(max(0,page),max(0,(len(links)-1)//size))
            text='<b>▷ Видео заказа</b>\n'+h(task['display_name'])+'\n\n'
            if links:
                label='Ссылки и ID из заказа' if local else 'Ссылки из кабинета'
                text+=f'<b>{label}</b> · Всего · {len(links)} · стр. {page+1}\n\n'
                text+='\n'.join(f'{index}. <a href="{h(link)}">{h(label[:170]+("…" if len(label)>170 else ""))}</a>'
                                for index,(label,link) in enumerate(links[page*size:(page+1)*size],page*size+1))
            else:
                text+='Для этого заказа ссылки не добавляли.' if local else 'Ссылок на видео пока нет.'
            actions=[('▤ Результаты','entries:'+tid,None)] if not links and task.get('upstream_id') else []
            await self.say(uid,text,markup(pagination('videos:'+tid+':',page,len(links)>(page+1)*size),
                actions,back))
        except ApiError as exc:
            await self.say(uid,self.account_error_message(uid,exc),markup(
                [('↻ Повторить','videos:'+tid+':'+str(page),None)]))

    @staticmethod
    def owner_order_video_links(task):
        snapshot=json.loads(task.get('snapshot_json') or '{}')
        payload=json.loads(task.get('payload_json') or '{}')
        launch_payload=json.loads(task.get('launch_payload_json') or '{}')
        return order_video_links(snapshot,_payload_for_video_links(snapshot,payload,launch_payload))

    @staticmethod
    def order_card_video_count(task:dict)->int:
        for field in ('snapshot_json','launch_payload_json','payload_json'):
            if links:=order_video_links(json.loads(task.get(field) or '{}')):
                return len(links)
        return 0

    async def task_entries(self,uid:int,tid:str,offset:int=0):
        job=await self.result_order(uid,tid)
        if not job or not job['upstream_id']:return await self.say(uid,'Результаты пока недоступны.')
        size=10
        markup=self.owner_keyboard if self.owner(uid) else keyboard
        back=[('↶ К задаче',self.result_callback(uid,job,'task'),None)]
        try:
            v=await self.api.call('GET','/v1/tasks/'+pth_id(job['upstream_id'])+'/entries',
                                  params={'offset':offset,'limit':size})
            items,more=task_entry_page(v,offset,size)
        except ApiError as exc:
            return await self.say(uid,self.account_error_message(uid,exc),markup(back))
        content=['<b>▤ Результаты</b>',h(job['display_name'])+' · <code>'+h(tid)+'</code>',
                 f'{number(v.get("total",len(items)))} записей · стр. {offset//size+1}']
        if task_has_replies(job) or (job['kind']=='publish' and any(item.get('kind')=='reply' for item in items)):
            content.append('\n'+h(REPLY_CHECK_NOTE))
        for i,item in enumerate(items,offset+1):
            if item.get('kind')=='like':
                text=f'Лайков подтверждено · {number(item.get("confirmed"))} / {number(item.get("goal"))}'
                if item.get('failed'):
                    text+=f' · ошибок {number(item["failed"])}'
            else:
                username=result_username(item) if job['kind']=='usernames' else ''
                value=item.get('text')
                visible=username or (value[:145] if isinstance(value,str) and value else '—')
                text=h(visible if self.owner(uid) else neutral_text(visible))
            status=result_status(item.get('outcome'))
            content.append('\n<b>'+str(i)+'.</b> '+text+'\n└ '+status)
            if self.owner(uid):
                if reason:=diagnostic_value(item.get('error') or item.get('reason'),110):
                    content.append('Диагностика · <code>'+h(reason)+'</code>')
            if job['kind']=='feedwarm' and (link:=public_result_link(item.get('url')) or public_video_link(item.get('awemeId'))):
                content.append('<a href="'+h(link)+'">↗ Открыть видео</a>')
        no_videos = not items and offset == 0 and not more and empty_video_search(job, entry_total=v.get('total'))
        if not items:
            content.append('\nНичего не нашлось. Измени тему поиска и создай новый сбор.' if no_videos else '\nРезультатов на этой странице пока нет.')
        rows=[]
        if no_videos:rows.append([('⌕ Изменить тему поиска','new:feedwarm','primary')])
        nav=[]
        if offset:nav.append(('← Ранее','entries:'+tid+':'+str(max(0,offset-size)),None))
        if more:nav.append(('→ Далее','entries:'+tid+':'+str(offset+len(items)),'primary'))
        actions=[('⇩ Экспорт','exports:'+tid,'primary')]
        if job['kind'] in PUBLICATION_REPORT_KINDS:
            actions.insert(0,('▥ Отчёт',self.result_callback(uid,job,'report'),None))
        if job['kind']=='fetch':
            actions.insert(0,('Ветки комментариев','threads:'+tid,None))
        rows.extend([self.collected_reply_button(uid,job),nav,actions,back])
        await self.say(uid,'\n'.join(content),markup(*rows))

    async def collected_comments(self,uid:int,tid:str,view:str='all',sort:str='tiktok',page:int=0)->None:
        job=await self.result_order(uid,tid)
        if not job or job['kind']!='fetch' or not job['upstream_id']:
            return await self.say(uid,'Комментарии сбора недоступны.')
        markup=self.owner_keyboard if self.owner(uid) else keyboard
        back=[('↶ Результаты','entries:'+tid,None)]
        size=8
        try:
            result=await self.api.call('GET','/v1/tasks/'+pth_id(job['upstream_id'])+'/collected/comments',
                                       params={'view':view,'sort':sort,'offset':page*size,'limit':size})
            items,parents=result.get('items'),result.get('parents')
            if (not isinstance(items,list) or len(items)>size or any(not isinstance(item,dict) for item in items)
                    or not isinstance(parents,dict) or type(result.get('more')) is not bool
                    or type(result.get('total')) is not int or result['total']<len(items)
                    or result.get('offset',page*size)!=page*size or (result['more'] and not items)):
                raise ApiError('invalid_response')
        except ApiError as exc:
            return await self.say(uid,safe_api_error(exc.code),markup(back))

        content=['<b>Ветки комментариев</b>',h(job['display_name']),
                 f'{COLLECTED_VIEWS[view]} · {number(result.get("total"))} · стр. {page+1}']
        shown={item.get('cid') for item in items if item.get('kind')=='comment' and isinstance(item.get('cid'),str)}
        for item in items:
            parent_id=item.get('cid')
            reply=item.get('kind')=='reply' or bool(item.get('replyId'))
            if reply and isinstance(parent_id,str) and parent_id not in shown:
                parent=parents.get(parent_id)
                if isinstance(parent,dict):
                    value=parent.get('text')
                    content.append('\n<b>Комментарий</b> · '+h(value[:90] if isinstance(value,str) and value else '—'))
                shown.add(parent_id)
            label='↳ Ответ' if reply else 'Комментарий'
            stamp=item.get('createTime')
            date=self.format_date(stamp) if type(stamp) is int and 0<stamp<32_503_680_000 else ''
            author=item.get('author')
            details=' · '.join(h(value) for value in (author[:60] if isinstance(author,str) else '',date) if value)
            value=item.get('text')
            content.append(f'\n<b>{label}</b>'+(' · '+details if details else '')+'\n'+h(value[:145] if isinstance(value,str) and value else '—'))
        if not items:content.append('\nНа этой странице нет записей.')
        prefix='threads:'+tid+':'
        filters=[(label,prefix+key+':'+sort+':0','primary' if key==view else None) for key,label in COLLECTED_VIEWS.items()]
        sorting=[(label,prefix+view+':'+key+':0','primary' if key==sort else None) for key,label in COLLECTED_SORTS.items()]
        nav=pagination(prefix+view+':'+sort+':',page,result['more'])
        actions=[]
        if self.is_reply_source(job) and result['total']>0:
            for mode,label,verb in (('commentlike','Лайки по фильтру','likes'),('source_reply','Ответы по фильтру','reply')):
                if not self.mode_restricted(uid,mode):
                    actions.append((label,prefix+view+':'+sort+':'+verb,None))
        await self.say(uid,'\n'.join(content),markup(filters,sorting,nav,actions,back))

    async def start_collected_order(self,uid:int,tid:str,view:str,sort:str,*,reply:bool)->None:
        if not self.db.is_active(uid,self.cfg.owner_id):return await self.access(uid)
        mode='source_reply' if reply else 'commentlike'
        if self.mode_restricted(uid,mode) or not self.has_order_pool(uid):return await self.create(uid)
        source=await self.reply_source(uid,tid)
        if not self.is_reply_source(source):return await self.say(uid,'Исходный сбор недоступен.')
        try:
            targets,truncated=await read_collected_targets(self.api,source['upstream_id'],view,sort)
        except ApiError as exc:
            return await self.say(uid,self.account_error_message(uid,exc))
        if not targets:
            markup=self.owner_keyboard if self.owner(uid) else keyboard
            return await self.say(uid,'В выбранном фильтре нет доступных комментариев.',
                                  markup([('↶ К сбору','threads:'+tid,None)]))
        if not self.db.is_active(uid,self.cfg.owner_id) or self.mode_restricted(uid,mode):return
        maximum=volume_maximum(self.db.order_volume_caps(),'sourceTargets' if reply else 'collectedLikes')
        truncated=truncated or len(targets)>maximum
        selection={'collection_filter':COLLECTED_VIEWS[view]+' · '+COLLECTED_SORTS[sort],
                   'collected_targets_truncated':truncated}
        if reply:
            selected=list(dict.fromkeys(item['commentId'] for item in targets))[:maximum]
            value={**selection,'source_task':tid,'filtered_ids':selected}
            self.save_wizard_step(uid,mode,'target_count',self.personal_defaults_for(uid,mode,value))
            return await self.source_reply_field(uid)
        self.save_wizard_step(uid,'commentlike','likes',{
            'name':('Лайки · '+source['display_name'])[:60], 'like_links':targets[:maximum],
            **selection,
        })
        await self.show_wizard(uid)

    async def exports(self,uid:int,tid:str):
        job=await self.result_order(uid,tid)
        if not job or not job['upstream_id']:return await self.say(uid,'Пока нет результатов.')
        files=[('⇩ Записи · CSV','export_csv:'+tid,'primary')]
        if job['kind']=='fetch':
            files.append(('⇩ Тексты · TXT','export_texts:'+tid,None))
        elif job['kind'] not in ('usernames','commentlike'):
            files.append(('⇩ Ссылки · TXT','export_links:'+tid,None))
        rows=[files]
        if job['kind'] in PUBLICATION_REPORT_KINDS:
            label='▥ Отчёт по лайкам' if job['kind']=='commentlike' else '▥ Отчёт по текстам'
            rows.append([(label,self.result_callback(uid,job,'report'),None)])
        rows.append([('↶ К результатам','entries:'+tid,None)])
        markup=self.owner_keyboard if self.owner(uid) else keyboard
        await self.say(uid,'<b>⇩ Экспорт задачи</b>\n\nВсе доступные записи. Большие выгрузки придут несколькими файлами.',markup(*rows))

    async def collected_videos(self,uid:int,tid:str):
        task=await self.result_order(uid,tid)
        if not task or task['kind']!='fetch' or not task['upstream_id']:
            return await self.say(uid,'Данные о видео недоступны.')
        result=await self.api.call('GET','/v1/tasks/'+pth_id(task['upstream_id'])+'/collected/videos')
        rows=[('Видео',len(result.get('items') or [])),('Комментариев',number(result.get('comments'))),
              ('Ответов',number(result.get('replies')))]
        rich,plain=table_html('▣ Видео сбора · '+tid,rows)
        if result.get('items'):
            rich+='<table bordered striped compact><tr><th>ID видео</th><th>Комм.</th><th>Ответы</th></tr>'
            for item in result['items'][:20]:
                video=public_result_id(item.get('awemeId')) or '—'
                comments,replies=number(item.get('comments')),number(item.get('replies'))
                link=public_video_link(video)
                label=f'<a href="{h(link)}">{video}</a>' if link else '—'
                rich+=f'<tr><td>{label}</td><td>{comments}</td><td>{replies}</td></tr>'
                plain+=f'\n├ {label} · {comments} / {replies}'
            rich+='</table>'
            if len(result['items'])>20:rich+='<footer>Показаны первые 20 видео.</footer>'
        markup=self.owner_keyboard if self.owner(uid) else keyboard
        await self.tg.rich(uid,rich,plain,markup(self.collected_reply_button(uid,task),[('▷ Видео заказа','videos:'+tid,None)],
            [('Ветки комментариев','threads:'+tid,None)],
            [('↶ Задача',self.result_callback(uid,task,'task'),None)]))

    async def export_entries(self, upstream_id:str):
        path = '/v1/tasks/'+pth_id(upstream_id)+'/entries'
        offset = 0
        total = None
        while True:
            params = {'offset':offset, 'limit':EXPORT_ENTRIES_PAGE_SIZE}
            try:
                page = await self.api.call('GET',path,params=params,background=True)
            except ApiError as exc:
                if exc.status != 429 or exc.retry_after > 60:
                    raise
                await asyncio.sleep(max(1, exc.retry_after))
                page = await self.api.call('GET',path,params=params,background=True)
            items,more=task_entry_page(page,offset,EXPORT_ENTRIES_PAGE_SIZE)
            if offset == 0 and type(page.get('total')) is int:
                total = page['total']
                if total < len(items) or (more and total == len(items)):
                    raise ApiError('invalid_response')
            if total is not None:
                items = items[:total-offset]
            for item in items:
                yield item
            offset += len(items)
            if total is not None and offset >= total:
                return
            if not more:
                if total is not None and offset < total:
                    raise ApiError('invalid_response')
                return

    async def export_task_links(self,job:dict):
        upstream_id=job['upstream_id']
        if job['kind'] in NATIVE_LINK_EXPORT_KINDS:
            try:
                data,_=await self.api.download('/v1/tasks/'+pth_id(upstream_id)+'/links')
                lines=data.decode('utf-8-sig').splitlines()
            except UnicodeError:
                raise ApiError('invalid_response') from None
            except ApiError as exc:
                if exc.status!=404:
                    raise
            else:
                links=[link for line in lines if (link:=public_result_link(line.strip()))]
                if links:
                    for link in links:
                        yield link
                    return
        async for item in self.export_entries(upstream_id):
            link = public_result_link(item.get('url'))
            if not link and job['kind'] == 'feedwarm':
                link = public_video_link(item.get('awemeId'))
            if link:
                yield link

    async def export_file(self,uid:int,tid:str,mode:str):
        job = await self.result_order(uid,tid)
        if not job or not job['upstream_id'] or (mode=='texts' and job['kind']!='fetch'):
            return await self.say(uid,'Нет доступа к данным.')
        member=not self.owner(uid)
        markup=self.owner_keyboard if self.owner(uid) else keyboard
        await self.say(uid,'Готовлю выгрузку. Большие задачи могут занять несколько минут.',markup(
            [('↶ Экспорт','exports:'+tid,None),('↶ К результатам','entries:'+tid,None)]))
        csv_mode = mode == 'csv'
        fields = ('kind','awemeId','cid','text','outcome','status','confirmed','url','at')
        if job['kind']=='usernames':
            fields += ('username','mentions')
        if job['kind']=='commentlike':
            fields += ('goal','failed')
        buffer = io.StringIO(newline='')
        writer = csv.DictWriter(buffer,fieldnames=fields)
        header = b''
        if csv_mode:
            writer.writeheader()
            header = b'\xef\xbb\xbf'+buffer.getvalue().encode('utf-8')
        stem = f'proxima_{public_system_text(tid)}_'+('entries' if csv_mode else mode)
        suffix = '.csv' if csv_mode else '.txt'
        with ExportParts(stem+suffix,header=header,max_bytes=EXPORT_PART_BYTES) as export:
            has_rows=False
            try:
                if mode=='links':
                    seen_links=set()
                    async for link in self.export_task_links(job):
                        if link not in seen_links:
                            seen_links.add(link)
                            export.append((link+'\n').encode('utf-8'))
                            has_rows=True
                else:
                    async for item in self.export_entries(job['upstream_id']):
                        if csv_mode:
                            buffer.seek(0)
                            buffer.truncate()
                            writer.writerow(export_csv_row(item,fields,member=member))
                            line=buffer.getvalue()
                        else:
                            value=item.get('text')
                            if item.get('kind') not in ('comment','reply') or not isinstance(value,str) or not value.strip():
                                continue
                            if member:value=neutral_text(value)
                            line=' '.join(value.splitlines()).strip()+'\n'
                        export.append(line.encode('utf-8'))
                        has_rows=True
            except ApiError as exc:
                return await self.say(uid,'Выгрузка не завершилась. '+safe_api_error(exc.code),markup(
                    [('↶ Экспорт','exports:'+tid,None)]))
            if not has_rows:
                return await self.say(uid,'Пока нет данных для этой выгрузки.',markup(
                    [('↶ Экспорт','exports:'+tid,None)]))
            allowed=(lambda: self.db.is_active(uid,self.cfg.owner_id) and self.db.task(tid,uid) is not None) if member else None
            if not await export.send(self.tg,uid,'Proxima Soft · экспорт',allowed=allowed):return
        self.db.log(uid,'export',tid)

    async def upload_intro(self,uid:int,kind:str,*,notice:str=''):
        if not self.owner(uid):return
        if kind=='cookies':return await self.account_imports.start(uid,uid)
        if kind=='proxies':
            return await self.proxy_cli_help(uid)
        if kind not in ('video','photo','photo_comments','photo_replies') and not kind.startswith('album_'):return
        if kind.startswith('album_') and not SAFE_ID.fullmatch(kind[6:]):return
        if self.media_upload_hidden(uid,kind):
            return await self.say(uid,'Этот вид публикации скрыт в настройках.')
        if kind=='photo':
            return await self.say(uid,'<b>↑ Добавить фото</b>\n\nКуда загрузить?',keyboard(
                [('▤ Комментарии','upload:photo_comments','primary'),('↪ Ответы','upload:photo_replies',None)],
                [('↶ Материалы','materials',None)]))
        if kind=='video':hint='Отправь видео MP4 / MOV до 20 МиБ обычным видео или документом.'
        elif kind.startswith('album_'):hint='Пришли фото для карусели в порядке показа. Подойдут JPEG, PNG или WebP до 15 МиБ каждый. Когда все фото добавятся, открой черновик.'
        else:hint='JPEG / PNG / WebP до 15 МиБ. Отправь как фото или документ.'
        self.db.save_draft(uid,'upload',kind,{})
        back=[('✓ К черновику','draft:'+kind[6:],'primary')] if kind.startswith('album_') else []
        await self.say(uid,(notice or '<b>↑ Загрузка медиа</b>')+'\n\n'+hint,self.owner_keyboard(back,[('↶ Отмена','discard',None)]))

    def media_upload_hidden(self,uid:int,kind:str)->bool:
        return ((kind=='video' and self.mode_restricted(uid,'video_post')) or
                (kind.startswith('album_') and self.mode_restricted(uid,'photo_post')))

    async def handle_upload(self,uid:int,msg:dict)->bool:
        d=self.db.draft(uid)
        if not d:return False
        if self.owner(uid) and d['mode']==HOME_COVER_DRAFT:
            await self.receive_home_cover(uid,msg)
            return True
        if d['mode']=='image_upload':
            await self.receive_order_image(uid,msg)
            return True
        if d['mode']=='account_import':
            await self.account_imports.receive(uid,msg.get('document'))
            return True
        if d['mode']=='source_reply' and d['step']=='replies' and msg.get('document'):
            await self.source_reply_field(uid,error='Выбери шаблон кнопкой.')
            return True
        if (d['mode'] in MODES or d['mode']=='local_template') and msg.get('document'):
            doc=msg['document']
            if not str(doc.get('file_name') or '').lower().endswith('.txt'):
                await self.say(uid,'Нужен обычный TXT-файл в UTF-8.');return True
            try:
                reply_file=d['step']=='reply_links' and (d['mode']=='reply_links' or d['mode']=='local_template')
                # Valid UTF-8 links and blank lines fit under Telegram's download ceiling.
                if d['mode']=='local_template' and d['step'] in ('comments','replies'):
                    limit=TEMPLATE_TEXT_LINES*(TEMPLATE_TEXT_LENGTH*4+2)+3
                elif d['step']=='like_links':
                    limit=300*(700*4+2)+3
                else:
                    limit=MAX_REPLY_INPUT_LINES*(MAX_REPLY_LINK_LENGTH+2)*3+3 if reply_file else 100*1024
                data,_=await self.tg.fetch_upload(doc['file_id'],limit)
                text=data.decode('utf-8-sig')
            except (ValueError,TelegramError):
                await self.say(uid,'Не удалось прочитать UTF-8 или файл слишком большой.');return True
            await self.input_draft(uid,text)
            return True
        if self.owner(uid) and d['mode']=='owner_edit' and d['step'] in ('asset_comments','asset_replies') and msg.get('document'):
            doc=msg['document']
            if not str(doc.get('file_name') or '').lower().endswith('.txt'):
                await self.say(uid,'Нужен TXT-файл.');return True
            try:
                content,_=await self.tg.fetch_upload(doc['file_id'],100*1024)
                await self.aux_input(uid,d,content.decode('utf-8-sig'))
            except (ValueError,TelegramError):await self.say(uid,'Не удалось прочитать UTF-8 TXT до 100 КБ.')
            return True
        if not self.owner(uid) or d['mode']!='upload':return False
        kind=d['step']
        if self.media_upload_hidden(uid,kind):
            await self.say(uid,'Этот вид публикации скрыт в настройках.')
            return True
        photo=msg.get('photo')
        doc=msg.get('document')
        media=msg.get('video') if kind=='video' else (photo[-1] if photo else None)
        f=doc or media
        if not f:
            hint='Отправь видео MP4 / MOV.' if kind=='video' else 'Отправь фото JPEG, PNG или WebP.'
            await self.say(uid,hint);return True
        album_id=kind[6:] if kind.startswith('album_') else ''
        limit=20*1024*1024 if kind=='video' else 15*1024*1024
        try:
            if type(f.get('file_size')) is int and f['file_size']>limit:
                raise ValueError(f'Максимальный размер файла — {limit//1048576} МиБ.')
            if not isinstance(f.get('file_id'),str):raise ValueError('Отправь файл ещё раз.')
            try:
                content,_=await self.tg.fetch_upload(f['file_id'],limit)
            except ValueError as exc:
                raise ValueError('Проверь размер и формат файла.') from exc
            if self.media_upload_hidden(uid,kind):raise ValueError('Этот вид публикации скрыт в настройках.')
            # Validate bytes; do not trust extension/content-type from Telegram.
            image_type=''
            if content.startswith(b'\xff\xd8\xff'):image_type='image/jpeg'
            elif content.startswith(b'\x89PNG\r\n\x1a\n'):image_type='image/png'
            elif content.startswith(b'RIFF') and content[8:12]==b'WEBP':image_type='image/webp'
            is_video=content[4:8]==b'ftyp' and len(content)>12
            if kind=='video' and not is_video:raise ValueError('Файл не распознан как MP4/MOV')
            if kind!='video' and not image_type:raise ValueError('Нужен JPEG, PNG или WebP')
            if kind=='video':
                name=(f.get('file_name') or 'video')[:70]
                result=await self.api.upload('/v1/posts/drafts/upload',content,params={'kind':'video','name':name})
            elif album_id:
                result=await self.api.upload('/v1/posts/drafts/'+pth_id(album_id)+'/photos',content,image_type)
            else:
                target='replies' if kind=='photo_replies' else 'comments'
                result=await self.api.upload('/v1/photos',content,image_type,params={'target':target})
            oid=result.get('id') if isinstance(result,dict) else None
            if not isinstance(oid,str) or not SAFE_ID.fullmatch(oid):
                raise ValueError('Загрузка не подтверждена. Проверь список файлов перед повтором.')
            if kind=='video' and result.get('kind')!='video':
                raise ValueError('Не удалось подтвердить загрузку видео. Проверь список черновиков.')
            if album_id and (oid!=album_id or result.get('kind','photo')!='photo'
                             or not isinstance(result.get('photos'),list) or not result['photos']):
                raise ValueError('Добавление фото не подтверждено. Проверь состав альбома перед повтором.')
            if not album_id:
                self.db.clear_draft(uid)
            self.db.log(uid,'upload_media',kind)
            if album_id:
                photos=result.get('photos')
                info=f'Фото в альбоме · {len(photos)}. ' if isinstance(photos,list) else ''
                await self.say(uid,'<b>✓ Фото добавлено</b>\n'+info+'Можешь отправить следующее.',
                               self.owner_keyboard([('✓ К черновику','draft:'+album_id,'primary')]))
                return True
            if kind=='video':
                rows=[[('↶ Черновики','owner_show:drafts',None)]]
                if SAFE_ID.fullmatch(str(oid)):
                    rows.insert(0,[('▧ Открыть черновик','draft:'+str(oid),'primary')])
            else:
                rows=[[('↶ Материалы','materials',None)]]
            title='Это видео уже есть в черновиках' if kind=='video' and result.get('duplicate') is True else '✓ Файл принят'
            await self.say(uid,'<b>'+title+'</b>\nID · <code>'+h(oid)+'</code>',
                            self.owner_keyboard(*rows))
        except (ValueError,ApiError,TelegramError) as exc:
            detail=(safe_api_error(exc.code) if isinstance(exc,ApiError) else
                    'Не удалось получить файл. Отправь его ещё раз.' if isinstance(exc,TelegramError) else
                    h(exc))
            back=('↶ Проверить альбом','draft:'+album_id,None) if album_id else (
                ('↶ Черновики','owner_show:drafts',None) if kind=='video' else ('↶ Материалы','materials',None))
            await self.say(uid,'Ошибка: '+detail,self.owner_keyboard([back]))
        return True

    async def owner_go(self,uid:int,key:str,nonce:str|None=None,*,origin:str|None=None):
        if not self.owner(uid):return
        if key=='proxies_check':
            return await self.start_proxy_check(uid)
        if key=='proxies_check_stop':
            return await self.prompt_stop_proxy_check(uid)
        if key not in ADMIN_ACTIONS and key not in ('accounts_check','accounts_check_stop'):return
        stop_data = None
        if key in DESTRUCTIVE:
            if nonce is None:
                confirmation = {}
                if key=='accounts_check_stop':
                    status = await read_workspace_account_check(self.api,self.db)
                    if not self.account_check_active(status):
                        return await self.live_cards.open_account_check(uid,status)
                    confirmation.update(marker=self.db.account_check_marker(),started_at=status.get('startedAt'))
                nonce = self.save_owner_confirmation(uid,key,**confirmation)
                return await self.say(uid,'<b>Подтверждение</b>\n\nДействие <code>'+h(key)+'</code> может изменить общий кабинет.',keyboard(
                    [('× Да, выполнить',f'owner_confirm:{key}:{nonce}','danger')],
                    [('↶ Отмена','owner_cancel:'+nonce,None)]))
            confirmation = self.consume_owner_confirmation(uid,nonce,action=key)
            if confirmation is None:
                return
            if key=='accounts_check_stop':
                stop_data = confirmation
                if 'marker' not in stop_data or 'started_at' not in stop_data:
                    return await self.owner_show(uid,'accounts_check')
        if key in ('accounts_check','accounts_check_stop'):
            try:
                if key=='accounts_check':
                    if self.pool_checks.running_id or self.account_imports.running_id:
                        raise ValueError('Сейчас идёт проверка пула или импорт. Дождись завершения.')
                    result = await start_workspace_account_check(self.api,self.db)
                else:
                    result = await stop_workspace_account_check(
                        self.api,self.db,marker=stop_data['marker'],started_at=stop_data['started_at'])
            except ValueError as exc:
                return await self.say(uid,h(exc),keyboard([('↶ Аккаунты','accounts',None)]))
            self.db.log(uid,key)
            return await self.live_cards.open_account_check(uid,result,origin=origin)
        method,path,payload=ADMIN_ACTIONS[key]
        await self.api.call(method,path,payload=payload,retries=0)
        self.db.log(uid,key)
        await self.say(uid,'✓ Операция выполнена.\n'+h(key),keyboard([('↶ Администратор','admin',None)]))

    def save_owner_confirmation(self,uid:int,action:str,oid:str='',**details)->str:
        nonce = token_hex(6)
        self.db.save_draft(uid,'owner_confirmation','confirm',{'action':action,'id':oid,'nonce':nonce,**details})
        return nonce

    def consume_owner_confirmation(self,uid:int,nonce:str,*,action:str|None=None)->dict|None:
        draft=self.db.draft(uid)
        if not (draft and draft['mode']=='owner_confirmation' and draft['step']=='confirm'
                and time.time()-draft['updated_at']<=600):
            return None
        data = draft['data']
        if data.get('nonce')!=nonce or (action is not None and data.get('action')!=action):
            return None
        self.db.clear_draft(uid)
        return data

    async def owner_action(self,uid:int,action:str,oid:str,*,confirmed_plan:str|None=None):
        if not self.owner(uid):return
        q=pth_id(oid)
        if action in ('acc_check','acc_profile'):
            return await self.account_console_change(uid,oid,action[4:])
        if action=='acc_delete':
            try:
                with self.db.account_action(oid, require_unassigned=True):
                    if await scan_active_tasks(self.api,first_only=True,retries=0):
                        raise ValueError('В кабинете работает задание. Дождись завершения перед удалением.')
                    status = await read_workspace_account_check(self.api,self.db)
                    if check_status(status) != 'idle':
                        raise ValueError('Дождись окончания проверки аккаунтов и обнови её статус.')
                    await self.api.call('DELETE','/v1/accounts/'+q,retries=0)
            except ValueError as exc:
                return await self.say(uid,h(exc),keyboard([('↶ Аккаунты','accounts',None)]))
            self.db.log(uid,action,oid)
            return await self.say(uid,'✓ Аккаунт удалён из кабинета.',keyboard([('↶ Аккаунты','accounts',None)]))
        action_map={
            'draft_delete':('DELETE','/v1/posts/drafts/'+q,None),
            'plan_delete':('DELETE','/v1/posts/plan/'+q,None),
            'plan_launch':('POST','/v1/posts/plan/'+q+'/launch',{}),
            'photo_delete':('DELETE','/v1/photos/'+q,None),
            'post_cancel':('POST','/v1/posts/'+q+'/cancel',{}),
            'post_refresh':('POST','/v1/posts/'+q+'/refresh',{}),
            'post_retry':('POST','/v1/posts/'+q+'/retry',{'confirm':True}),
            'post_resolve':('POST','/v1/posts/'+q+'/resolve',{'resolution':'not_published'}),
        }
        if action not in action_map:return
        method,path,payload=action_map[action]
        if action=='plan_launch':
            if not self.media_plan_visible(oid):
                return await self.say(uid,'Этот вид публикации скрыт в настройках.')
            plan=await self.api.call('GET','/v1/posts/plan/'+q,retries=0)
            if plan.get('id')!=oid:
                return await self.say(uid,'Не удалось подтвердить ID плана. Обнови карточку.',
                                      self.owner_keyboard([('↻ Обновить план','plan:'+oid,None)]))
            if not post_plan_ready(plan) or not self.media_plan_visible(oid,plan=plan):
                return await self.show_plan(uid,oid,plan)
            if confirmed_plan!=post_plan_selection(plan):
                return await self.say(uid,'План изменился после проверки. Проверь публикации и подтверди новый план.',
                                      self.owner_keyboard([('↻ Открыть план','plan:'+oid,'primary')]))
        try:
            result=await self.api.call(method,path,payload=payload,retries=0)
        except ApiError as exc:
            if action=='plan_launch':
                message=safe_api_error(exc.code)
                if exc.status==0 or exc.status>=500:
                    message='Запуск плана не подтверждён. Проверь очередь перед повтором.'
                return await self.say(uid,message,self.owner_keyboard(
                    [('▣ Очередь публикаций','owner_show:post_queue','primary')],[('↶ К плану','plan:'+oid,None)]))
            if action.startswith('post_'):
                return await self.say(uid,safe_api_error(exc.code),self.owner_keyboard(
                    [('↶ К публикации','post:'+oid,None)]))
            raise
        self.db.log(uid,action,oid)
        if action=='plan_launch':
            queued=result.get('queued')
            if result.get('planId')!=oid or type(queued) is not int or queued<0:
                message='Запуск плана не подтверждён. Проверь очередь перед повтором.'
            elif queued==0:
                message='Новых публикаций в очередь не добавлено.'
            else:
                message='<b>✓ Публикации поставлены в очередь</b>\n'+f'Добавлено · <code>{number(queued)}</code>'
            return await self.say(uid,message,
                                  keyboard([('▣ Очередь публикаций','owner_show:post_queue','primary')],
                                           [('↶ Публикации','posts',None)]))
        if action.startswith('post_'):
            if result.get('id')!=oid:
                return await self.say(uid,'Результат действия не подтверждён. Обнови карточку публикации.',
                                      self.owner_keyboard([('↶ К публикации','post:'+oid,None)]))
            return await self.post_info(uid,oid,result)
        await self.say(uid,'✓ Операция принята.',keyboard([('↶ Обзор','home',None)]))

    async def admin_api(self,uid:int,text:str)->None:
        """Read-only OpenAPI explorer with the legacy flat argument format."""
        if not self.owner(uid):return
        parts=text.split(maxsplit=2)
        if len(parts)==1:
            return await self.say(uid,'<b>Диагностика Proxima</b>\n'
                '<code>/api operationId {"id":"..."}</code>\n\n'
                'Поддерживаются GET-методы с JSON-ответом.')
        selected=next((operation for _,method,operation in declared_operations()
                       if method=='get' and operation['operationId']==parts[1]),None)
        if not selected:return await self.say(uid,'Метод не найден или не разрешён для чтения.')
        try:
            args=json.loads(parts[2]) if len(parts)>2 else {}
            if not isinstance(args,dict):raise ValueError('Параметры должны быть JSON-объектом.')
            path_keys={p['name'] for p in selected.get('parameters',[]) if p['in']=='path'}
            plan=operation_plan(parts[1],{'path':{k:args[k] for k in path_keys if k in args},
                                         'query':{k:v for k,v in args.items() if k not in path_keys}})
            await self.show_api_result(uid,plan)
        except (ValueError,ApiError) as exc:
            await self.say(uid,'Операция отклонена · '+(safe_api_error(exc.code) if isinstance(exc,ApiError) else h(exc)))

    async def show_api_result(self,uid:int,plan:dict)->None:
        result=await self.api.call('GET',plan['path'],params=plan['params'])
        hidden=('authorization','token','password','cookie','secret','address','proxy','url','egressip','credential')

        def scrub(value):
            if isinstance(value,dict):
                return {('poolLines' if k=='tokoraLines' else public_system_text(k)):
                            ('***' if any(word in k.lower() for word in hidden) else scrub(item))
                        for k,item in value.items()}
            if isinstance(value,list):return [scrub(item) for item in value[:20]]
            return TOKEN_TEXT.sub('[ключ скрыт]',public_system_text(value))[:300] if isinstance(value,str) else value

        body=json.dumps(scrub(result),ensure_ascii=False,indent=2)
        await self.say(uid,'<b>▤ '+h(plan['operation'])+'</b>\n<pre>'+h(body[:3350])+'</pre>')

    async def generate_material_texts(self,uid:int,plan:dict)->None:
        if not self.owner(uid):return
        result=await self.api.call(plan['method'],plan['path'],payload=plan['payload'],retries=0)
        lines=result.get('lines')
        if (not isinstance(lines,list) or len(lines)>plan['payload'].get('count',30)
                or any(not isinstance(line,str) for line in lines)):
            raise ApiError('invalid_response')
        if not lines:
            return await self.say(uid,'Сервис не вернул вариантов.',keyboard([('↶ Материалы','materials',None)]))
        name='comment-variants.txt' if plan['payload']['kind']=='comment' else 'reply-variants.txt'
        await self.tg.attachment(uid,'\n'.join(lines).encode('utf-8'),name,f'Вариантов · {len(lines)}')

    @staticmethod
    def pool_operation_result(operation:str,result:dict)->str:
        if operation=='postAccountsDistributeProxies':
            started=result.get('started')
            if type(started) is not bool:raise ApiError('invalid_response')
            return 'Распределение прокси запущено в фоне.' if started else 'Распределение прокси уже выполняется.'
        if operation in FOLDER_OPERATIONS:
            if not isinstance(result.get('id'),str) or not isinstance(result.get('name'),str):
                raise ApiError('invalid_response')
            return 'Папка · '+h(result['name'][:100])+' · <code>'+h(result['id'][:128])+'</code>'
        fields={
            'postAccountFoldersByIdAccounts':{'moved':'Аккаунтов перемещено'},
            'deleteAccountFoldersById':{'released':'Аккаунтов переведено в список без папки'},
            'deleteAccountsExpired':{'deleted':'Истёкших аккаунтов удалено'},
            'postAccountsRebindProxies':{'total':'Всего','rebound':'Перепривязано','unchanged':'Пропущено без изменений',
                                         'busy':'Занято','proxies':'Прокси в пуле'},
        }[operation]
        if any(type(result.get(key)) is not int or result[key]<0 for key in fields):
            raise ApiError('invalid_response')
        return '\n'.join(label+' · <code>'+number(result[key])+'</code>' for key,label in fields.items())

    async def admins(self,uid:int)->None:
        await self.admin_dashboard(uid)

    async def _command_extended(self,uid:int,text:str)->bool:
        cmd=text.split(maxsplit=1)[0].split('@')[0].lower()
        if cmd=='/api':
            if self.owner(uid):await self.admin_api(uid,text)
            return True
        if cmd=='/schedules':await self.schedules(uid);return True
        if cmd=='/templates':await self.templates(uid);return True
        if cmd=='/posts':await self.posts(uid);return True
        if cmd=='/materials':await self.materials(uid);return True
        if cmd in ('/accounts','/pool'):
            await self.accounts(uid)
            return True
        if cmd=='/proxies':
            await self.proxies(uid)
            return True
        if cmd=='/traffic':
            await self.proxy_traffic_callback(uid,'traffic')
            return True
        if cmd=='/myid':await self.say(uid,'Твой Telegram ID: <code>'+str(uid)+'</code>');return True
        if cmd=='/accountcheck' and self.owner(uid):
            part=text.split()
            if len(part)!=2:return await self.say(uid,'Использование: /accountcheck ACCOUNT_ID') or True
            await self.owner_action(uid,'acc_check',part[1]);return True
        if cmd=='/accountrefresh' and self.owner(uid):
            part=text.split()
            if len(part)!=2:return await self.say(uid,'Использование: /accountrefresh ACCOUNT_ID') or True
            await self.owner_action(uid,'acc_profile',part[1]);return True
        if cmd=='/accountproxy' and self.owner(uid):
            part=text.split()
            if len(part)!=3:return await self.say(uid,'Использование: /accountproxy ACCOUNT_ID PROXY_ID (или - для снятия)') or True
            aid,px=part[1],part[2]
            if not SAFE_ID.fullmatch(aid) or (px!='-' and not SAFE_ID.fullmatch(px)):
                await self.say(uid,'Некорректные идентификаторы.');return True
            await self.set_account_proxy(uid,aid,None if px=='-' else px)
            return True
        if cmd in ('/postretry','/postrefresh','/postcancel') and self.owner(uid):
            part=text.split()
            if len(part)!=2:return await self.say(uid,'Использование: '+h(cmd)+' POST_ID') or True
            if cmd=='/postretry':
                await self.say(uid,'Повтор может создать дубль публикации. Подтвердить?',self.owner_keyboard(
                    [('↻ Повторить публикацию','post_retry_confirm:'+part[1],'danger')],[('↶ Отмена','posts',None)]))
            else:await self.owner_action(uid,'post_refresh' if cmd=='/postrefresh' else 'post_cancel',part[1])
            return True
        return await super().command(uid,text)

    async def _callback_extended(self,uid:int,query:dict)->None:
        action=query.get('data','')
        # Callbacks from old messages are untrusted: all handlers below check
        # current subscriptions and resource ownership again.
        if match:=re.fullmatch(r'ordercheck:(view|start):(review|[0-9a-f]{8})',action):
            if not self.owner(uid):return
            origin=match[2]
            if origin=='review':
                if not self.resumable_order(uid):return await self.create(uid)
            elif not account_launch_rejected(self.db.task(origin,uid) or {}):
                return await self.task(uid,origin)
            if match[1]=='start':
                return await self.owner_go(uid,'accounts_check',origin=origin)
            status=await read_workspace_account_check(self.api,self.db)
            return await self.live_cards.open_account_check(uid,status,origin=origin)
        if match:=re.fullmatch(r'retryreplace:([0-9a-f]{8}):([0-9a-f]{16})',action):
            task=self.db.task(match[1],uid)
            if task:return await self.review_rejected_order(uid,task,replace=match[2])
            return
        if action.startswith('bot_tasks:'):
            page = action[len('bot_tasks:'):]
            if self.owner(uid) and re.fullmatch(r'[0-9]{1,7}',page):
                await super().tasks(uid,int(page))
            return
        if match:=re.fullmatch(r'tasks_active:([0-9]{1,7})',action):
            return await self.tasks(uid,int(match[1]),active_only=True)
        if action.startswith(('cabinet_task:','cabinet_report:','tokora_task:','tokora_report:')):
            kind,tid = action.split(':',1)
            return await self.workspace_task(uid,tid,report=kind.endswith('_report'))
        if action.startswith('task_accounts:'):
            fields=action.split(':')
            if len(fields)==3 and re.fullmatch(r'[0-9]{1,7}',fields[2]):
                return await self.workspace_task_accounts(uid,fields[1],int(fields[2]))
            return
        if action.startswith('wt:'):
            return await self.workspace_control(uid,action)
        if action.startswith('mo:'):
            return await self.media_order_callback(uid,action)
        if action.startswith('wiz:') or action in ('wiz_continue','wiz_skip','wiz_saved_videos','save_draft_template','submit'):
            return await self.wizard_action(uid,action)
        if action=='settings':return await self.settings(uid)
        if action=='images' or action.startswith('images:'):
            return await self.images_callback(uid,action)
        if action=='defaults' or action.startswith('defaults:'):
            return await self.order_defaults_callback(uid,action)
        if action=='traffic' or action.startswith('traffic:'):
            return await self.proxy_traffic_callback(uid,action)
        if action=='pay' or action.startswith(('bill:','pay:')):
            return await self.payments_callback(uid,action)
        if action=='analysis' or action in ('analysis:period:0','analysis:period:7','analysis:period:30'):
            return await self.analysis_screen(uid,30 if action=='analysis' else int(action.rsplit(':',1)[1]))
        if action=='analysis:videos':
            return await self.active_order_videos(uid)
        if match:=re.fullmatch(r'order_materials:([0-9a-f]{8})(?::([0-9]{1,2}))?',action):
            return await self.order_materials(uid,match[1],int(match[2] or 0))
        if match:=re.fullmatch(r'materials_text:([0-9a-f]{8})',action):
            return await self.order_material_file(uid,match[1])
        if match:=re.fullmatch(r'materials_image:([0-9a-f]{8}):([0-9]{1,2})',action):
            return await self.order_material_file(uid,match[1],int(match[2]))
        if action=='materials':return await (self.materials(uid) if self.owner(uid) else self.show_home(uid))
        if action in ('generate_texts:comment','generate_texts:reply') and self.owner(uid):
            plan=operation_plan('postTextsGenerate',{'body':{'kind':action.split(':',1)[1]}})
            try:
                return await self.generate_material_texts(uid,plan)
            except ApiError as exc:
                return await self.say(uid,self.account_error_message(uid,exc),keyboard([('↶ Материалы','materials',None)]))
        if action=='tools':return await self.tools_menu(uid)
        if action=='order_help':return await self.order_help(uid)
        if match:=re.fullmatch(r'orderpool:([0-9a-f]{8})(?::([0-9a-f]{16}))?',action):
            return await self.confirm_queued_pool(uid,match[1],match[2])
        if match:=re.fullmatch(r'orderfolder:([0-9a-f]{8})(?::(?:page:([0-9]{1,6})|set:(none|[0-9a-f]{8})))?',action):
            return await self.queued_owner_order_folder(uid,match[1],page=int(match[2] or 0),folder=match[3])
        if action=='templates':return await self.templates(uid)
        if action.startswith('templates_page:') and action[15:].isdigit():
            return await self.templates(uid,int(action[15:]))
        if match:=re.fullmatch(r'templates_scope:(all|mine|team|review|ready|declined):([0-9]{1,6})',action):
            return await self.templates(uid,int(match[2]),scope=match[1])
        if action.startswith('source_tpl_page:'):
            fields=action.split(':')
            if len(fields)==3 and re.fullmatch(r'[0-9]{1,6}',fields[2]):
                return await self.source_template_orders(uid,fields[1],int(fields[2]))
        if action.startswith('source_tpl_use:'):
            fields=action.split(':')
            if len(fields)==3:return await self.use_source_template(uid,fields[1],fields[2])
        if action=='schedules':return await self.schedules(uid)
        if match:=re.fullmatch(r'schedules:([0-9]{1,6})',action):
            return await self.schedules(uid,int(match[1]))
        if action=='posts':return await self.posts(uid)
        if action=='export_menu':return await self.stats(uid)
        if action=='admin_health':return await self.health(uid)
        if action.startswith('accounts_filter:') and self.owner(uid):
            fields=action.split(':')
            if len(fields)==3 and fields[1] in ('active','expired','error','unknown') and re.fullmatch(r'[0-9]{1,7}',fields[2]):
                return await self.accounts(uid,int(fields[2]),fields[1])
            return
        if action=='noop':return
        if action.startswith('new:'):
            mode=action[4:]
            if not self.db.is_active(uid,self.cfg.owner_id):
                if mode=='commentlike' and self.likes_available_for_user(uid):
                    return await self.create(uid)
                return await self.access(uid)
            if mode=='commentlike':
                if self.likes_available_for_user(uid):
                    return await self.likes_ui.method_menu(uid)
                if not self.has_order_pool(uid):
                    return await self.create(uid)
            self.likes_ui.clear_ephemeral_inputs(uid)
            return await self.begin(uid,mode,auto_name=True)
        if action.startswith('owner_show:'):
            key, sep, page = action[11:].partition(':')
            if not sep or re.fullmatch(r'[0-9]{1,7}',page):
                return await self.owner_show(uid,key,int(page) if sep else 0)
            return
        if action.startswith('owner_edit:'):
            return await self.owner_edit(uid,action[11:])
        if action.startswith('owner_go:'):
            return await self.owner_go(uid,action[9:])
        if action.startswith('owner_confirm:'):
            key, sep, nonce = action.removeprefix('owner_confirm:').partition(':')
            if sep and key in DESTRUCTIVE:
                return await self.owner_go(uid,key,nonce)
            return
        if action.startswith('owner_cancel:') and self.owner(uid):
            confirmation = self.consume_owner_confirmation(uid,action.removeprefix('owner_cancel:'))
            if confirmation is None:
                return
            if confirmation['action']=='posttpl_delete':
                return await self.owner_show(uid,'post_templates')
            return await self.show_home(uid)
        if action.startswith('upload:'):
            return await self.upload_intro(uid,action[7:])
        if action.startswith('account:'):
            return await self.account_info(uid,action[8:])
        if action.startswith('draft:'):
            return await self.draft_info(uid,action[6:])
        if action.startswith('draft_plan:') and self.owner(uid):
            oid=action[11:]
            if SAFE_ID.fullmatch(oid):return await self.begin_media_order(uid,oid)
            return
        if action.startswith('caption_') and self.owner(uid):
            return await self.caption_action(uid,action)
        if action.startswith('post:'):
            return await self.post_info(uid,action[5:])
        if action.startswith('photo:') and self.owner(uid):
            tag,oid=action[6:8],action[8:]
            if tag in ('c:','r:') and SAFE_ID.fullmatch(oid):
                await self.say(uid,'<b>▣ Фото</b>\nID: <code>'+h(oid)+'</code>',self.owner_keyboard(
                    [('× Удалить','photo_delete_confirm:'+('r:' if tag=='r:' else 'c:')+oid,'danger')],[('↶ Фото','owner_show:photos_replies' if tag=='r:' else 'owner_show:photos',None)]))
            return
        if action.startswith('plan:'):
            return await self.show_plan(uid,action[5:])
        if match:=re.fullmatch(r'tpl:([A-Za-z0-9_-]+):(all|mine|team|review|ready|declined):([0-9]{1,6})',action):
            return await self.template_card(uid,match[1],back=f'templates_scope:{match[2]}:{match[3]}')
        if action.startswith('tpl:'):
            return await self.template_card(uid,action[4:])
        if action.startswith('tpl_use:'):return await self.from_template(uid,action[8:])
        if action.startswith('tpl_share:') and self.owner(uid):
            tid=action[10:]
            item=self.db.template(uid,tid,owned_only=True)
            if item and self.db.set_template_shared(uid,tid,not item.get('is_shared')):
                self.db.log(uid,'template_share_'+('off' if item.get('is_shared') else 'on'),tid)
            return await self.template_card(uid,tid)
        if action.startswith('tpl_delete_confirm:'):
            tid=action[19:]
            item=self.db.template(uid,tid,owned_only=True)
            if not item:return
            return await self.say(uid,'Удалить шаблон «<b>'+h(item['name'])+'</b>»?',keyboard(
                [('× Удалить','tpl_delete:'+tid,'danger')],[('↶ Отмена','tpl:'+tid,None)]))
        if action.startswith('tpl_delete:'):
            self.db.delete_template(uid,action[11:]);return await self.templates(uid)
        if action.startswith('template_task:'):
            tid=action[14:]
            t=self.db.task(tid,uid)
            if not t or not self.is_reusable(t):return
            job=json.loads(t['payload_json'])
            mode=task_order_mode(t['kind'],job)
            if self.mode_restricted(uid,mode):
                return await self.say(uid,'Этот вид заказа доступен только владельцу.')
            job.pop('requestId',None)
            job.pop('name',None)
            job.pop('accountFolder',None)
            job.get('assets',{}).pop('accountIds',None)
            return await self.save_order_template(uid,t['display_name'],mode,{'job':job},'task:'+tid)
        if action.startswith('repeat:'):
            tid=action[7:]
            t=self.db.task(tid,uid)
            if not t:return
            if payload := self.failed_collection_reply(t):
                return await self.retry_collection_reply(uid, payload)
            if not self.is_reusable(t):return
            if self.can_replace_order_links(t):
                return await self.prepare_copy(uid,json.loads(t['payload_json']),t['display_name'],replace_targets=True,reuse_images=True)
            if account_launch_rejected(t):return await self.review_rejected_order(uid,t)
            if t['state']!='completed':return
            return await self.prepare_copy(uid,json.loads(t['payload_json']),'Повтор · '+t['display_name'][:45],reuse_images=True)
        if action.startswith('entries:'):
            a=action.split(':')
            if len(a) not in (2,3):return
            if len(a)==3 and not re.fullmatch(r'[0-9]{1,12}',a[2]):return
            offset=int(a[2]) if len(a)==3 else 0
            return await self.task_entries(uid,a[1],offset)
        if action.startswith('exports:'):
            return await self.exports(uid,action[8:])
        if action.startswith('collected:'):
            return await self.collected_videos(uid,action[10:])
        if action.startswith('threads:'):
            fields=action.split(':')
            if len(fields)==2 and SAFE_ID.fullmatch(fields[1]):
                return await self.collected_comments(uid,fields[1])
            if (len(fields)==5 and SAFE_ID.fullmatch(fields[1]) and fields[2] in COLLECTED_VIEWS
                    and fields[3] in COLLECTED_SORTS):
                if fields[4] in ('likes','reply'):
                    return await self.start_collected_order(uid,fields[1],fields[2],fields[3],reply=fields[4]=='reply')
                if re.fullmatch(r'[0-9]{1,7}',fields[4]):
                    return await self.collected_comments(uid,fields[1],fields[2],fields[3],int(fields[4]))
            return
        if action.startswith('videos:'):
            fields=action.split(':')
            if len(fields)==2:return await self.order_videos(uid,fields[1])
            if len(fields)==3 and re.fullmatch(r'[0-9]{1,7}',fields[2]):
                return await self.order_videos(uid,fields[1],int(fields[2]))
            return
        if action.startswith('hide_task:'):
            tid=action[10:]
            t=self.db.task(tid,uid)
            if not t or t['state'] not in ('completed','stopped','failed','canceled'):return
            return await self.say(uid,'Убрать задачу из твоего списка? Она сохранится в истории администратора.',
                keyboard([('× Убрать','hide_confirm:'+tid,'danger')],[('↶ Задача','task:'+tid,None)]))
        if action.startswith('hide_confirm:'):
            self.db.hide_task(uid,action[13:])
            return await super().tasks(uid)
        for prefix,mode in [('export_csv:','csv'),('export_links:','links'),('export_texts:','texts')]:
            if action.startswith(prefix):return await self.export_file(uid,action[len(prefix):],mode)
        if action.startswith(('pause:','resume:')):
            if not self.owner(uid):return await self.say(uid,'Паузой общей очереди управляет владелец.')
            action_kind,tid=action.split(':',1)
            t=self.db.task(tid,uid)
            if t and await self.change_task_execution(uid,t,action_kind):return await self.task(uid,tid)
            return
        if action.startswith('post_go:'):
            fields=action.split(':',2)
            if len(fields)==3 and fields[1] in ('cancel','refresh','resolve'):
                return await self.owner_action(uid,'post_'+fields[1],fields[2])
            return
        if action.startswith('acc_go:'):
            fields=action.split(':',2)
            if len(fields)==3 and fields[1] in ('check','profile'):
                return await self.owner_action(uid,'acc_'+fields[1],fields[2])
            return
        # Confirmation must be explicit for globally destructive actions.
        for prefix,internal in [
          ('draft_delete_confirm:','draft_delete'),('plan_delete_confirm:','plan_delete'),
          ('acc_delete_confirm:','acc_delete'),('photo_delete_confirm:','photo_delete'),
          ('post_retry_confirm:','post_retry'),('plan_confirm:','plan_launch')]:
            if action.startswith(prefix) and self.owner(uid):
                oid=action[len(prefix):]
                if internal=='photo_delete':
                    if not (oid.startswith(('r:','c:')) and SAFE_ID.fullmatch(oid[2:])):return
                elif not SAFE_ID.fullmatch(oid):return
                label='Подтвердить изменение общего кабинета'
                detail='ID плана или записи · <code>'+h(oid)+'</code>'
                if internal=='plan_launch':
                    if not self.media_plan_visible(oid):
                        return await self.say(uid,'Этот вид публикации скрыт в настройках.')
                    plan=await self.api.call('GET','/v1/posts/plan/'+pth_id(oid),retries=0)
                    if plan.get('id')!=oid:
                        return await self.say(uid,'Не удалось подтвердить ID плана. Обнови карточку.',
                                              self.owner_keyboard([('↻ Обновить план','plan:'+oid,None)]))
                    if not post_plan_ready(plan) or not self.media_plan_visible(oid,plan=plan):
                        return await self.show_plan(uid,oid,plan)
                    label='Поставить публикации в очередь'
                    detail='Будет поставлено в очередь · <b>'+number(plan['postsTotal'])+'</b> публикаций.'
                    drafts=plan.get('drafts')
                    if isinstance(drafts,list) and drafts:
                        names=[h(str(item.get('name') or item.get('id'))[:65]) for item in drafts[:4] if isinstance(item,dict)]
                        detail+='\nЧерновики · '+', '.join(names)+('…' if len(drafts)>4 else '')
                    if type(plan.get('accepted')) is int:
                        detail+='\nПодходящих аккаунтов · '+number(plan['accepted'])
                    settings=plan.get('settings')
                    if isinstance(settings,dict):
                        detail+='\nПубликаций на аккаунт · '+number(settings.get('perAccount'))
                        detail+='\nПодпись · '+h(str(settings.get('description') or 'Без подписи')[:220])
                elif internal=='post_retry':
                    detail+='\nПри повторной публикации существует риск дубля.'
                details={'selection':post_plan_selection(plan)} if internal=='plan_launch' else {}
                nonce = self.save_owner_confirmation(uid,internal,oid,**details)
                return await self.say(uid,'<b>'+h(label)+'</b>\n\n'+detail,self.owner_keyboard(
                    [('✓ Подтверждаю',f'owner_do:{internal}:{nonce}','danger' if internal!='plan_launch' else 'success')],
                    [('↶ Отмена','owner_cancel:'+nonce,None)]))
        if action.startswith('owner_do:') and self.owner(uid):
            key, _, nonce = action.removeprefix('owner_do:').partition(':')
            confirmation = self.consume_owner_confirmation(uid,nonce,action=key)
            if confirmation is None:
                return
            oid = confirmation['id']
            if key=='photo_delete':
                target,oid=oid[:2],oid[2:]
                if target not in ('r:','c:') or not SAFE_ID.fullmatch(oid):return
                await self.api.call('DELETE','/v1/photos/'+pth_id(oid),params={'target':'replies' if target=='r:' else 'comments'},retries=0)
                self.db.log(uid,'photo_delete',oid)
                return await self.say(uid,'✓ Фото удалено.')
            return await self.owner_action(uid,key,oid,confirmed_plan=confirmation.get('selection'))
        return await super().callback(uid,query)

    async def handle(self,update:dict)->None:
        msg=update.get('message') or {}
        callback=update.get('callback_query') or {}
        chat=(msg or callback.get('message') or {}).get('chat',{})
        if chat.get('type')=='private':
            actor=(msg or callback).get('from') or {}
        else:
            actor={}
        if actor.get('id'):
            self.db.touch_user(int(actor['id']),actor.get('first_name',''),actor.get('last_name',''),actor.get('username',''))
        text=(msg.get('text') or '').strip()
        if msg and actor.get('id') and (msg.get('document') or (text and text not in MAIN_MENU_ALIASES and not text.startswith('/'))):
            draft=self.db.draft(int(actor['id']))
            if self.owner(int(actor['id'])):
                prompted=bool(draft and draft['mode']==UPLOAD)
                if prompted and draft['step']==PROBE_STEP:
                    return await self.receive_proxy_probe(int(actor['id']),msg)
                direct=(not draft or draft['mode']=='suspended_order') and proxy_document(msg.get('document') or {})
                if prompted or direct:
                    return await self.cabinet_proxy_message(int(actor['id']),msg,prompted=prompted)
            if draft and draft['mode']=='personal_proxy_upload':
                return await self.personal_proxy_message(int(actor['id']),msg,draft)
            if draft and draft['mode']==FLASH_DELIVERY:
                return await self.flash_manual_message(int(actor['id']),msg,draft)
        if chat.get('type')=='private' and any(msg.get(kind) for kind in ('photo','document','video','animation')):
            uid=int(msg['from']['id'])
            self.db.register(uid)
            if not self.db.is_active(uid,self.cfg.owner_id):return await self.access(uid)
            if await self.handle_upload(uid,msg):return
        if chat.get('type')=='private' and text and text not in MAIN_MENU_ALIASES and not text.startswith('/'):
            uid=int(actor['id'])
            self.db.register(uid)
            if update.get('_likes_key_input') is True or self.likes_ui.is_pending_key_message(uid,msg):
                if await self.likes_ui.receive_secret_key(uid,msg):return
            if self.owner(uid) and await self.likes_ui.handle_admin_input(uid,text):return
            if await self.likes_ui.handle_user_input(uid,text):return
        return await super().handle(update)

    async def command(self,uid:int,text:str)->bool:
        if text.partition(' ')[0].split('@')[0].lower()=='/paysupport':
            await self.say(uid,'По вопросам оплаты напиши владельцу сервиса. Укажи свой Telegram ID и дату оплаты.')
            return True
        if await self.admin_command(uid,text):return True
        cmd=text.split(maxsplit=1)[0].lower().split('@')[0]
        if cmd in ('/start', '/home'):
            self.likes_ui.clear_ephemeral_inputs(uid)
        if cmd=='/cancel':
            self.account_imports.clear_preview(uid)
            if self.likes_ui.has_active_input(uid):
                self.likes_ui.clear_ephemeral_inputs(uid)
                await self.say(uid,'Ввод отменён.')
                return True
        if cmd=='/promo':
            fields=text.split()
            if len(fields)!=2 or not re.fullmatch(r'[a-fA-F0-9]{16}',fields[1]):
                await self.say(uid,'Введи <code>/promo КОД</code>.')
                return True
            expiry=self.db.redeem_promo(uid,fields[1])
            await self.say(uid,'✓ Промокод активирован. Подписка до '+self.format_date(expiry)+'.' if expiry else
                           'Промокод недействителен или уже использован.',keyboard([('↶ Обзор','home',None)]))
            return True
        if cmd=='/op':
            if not self.owner(uid):return True
            parts=text.split(maxsplit=2)
            if len(parts)<2:
                await self.say(uid,'<b>▣ Расширенные операции Proxima</b>\n\n'
                    'Только администратор. Команда:\n'
                    '<code>/op getPostsById {"path":{"id":"POST_ID"}}</code>\n\n'
                    'Для изменения общего кабинета требуется отдельное подтверждение. '\
                    'Запуск задач и расписания выполняются через обычный интерфейс.')
                return True
            try:
                data=json.loads(parts[2]) if len(parts)>2 else {}
                plan=operation_plan(parts[1],data)
                if plan['method']=='GET':
                    await self.show_api_result(uid,plan)
                elif plan['operation']=='postTextsGenerate':
                    await self.generate_material_texts(uid,plan)
                else:
                    import secrets
                    code=secrets.token_hex(4)
                    self.db.save_draft(uid,'api_op','confirm',{'nonce':code,'plan':plan})
                    details=''
                    if plan['operation'] in POOL_WRITE_OPERATIONS | FOLDER_OPERATIONS:
                        params=plan['payload'] or plan['params']
                        if params:
                            details='Параметры · <code>'+h(json.dumps(params,ensure_ascii=False)[:600])+'</code>\n'
                        elif plan['operation']=='deleteAccountsExpired':
                            details='Область · все папки и аккаунты без папки\n'
                    await self.say(uid,'<b>Подтверди операцию API</b>\n\n'
                        'Метод: <code>'+h(plan['method'])+'</code>\n'
                        'Операция: <code>'+h(plan['operation'])+'</code>\n'
                        'Путь: <code>'+h(plan['path'])+'</code>\n'+details+'\n'
                        'Изменения затронут общий кабинет и могут быть необратимы.',keyboard(
                           [('✓ Подтверждаю','op_confirm:'+code,'danger')],[('× Отмена','discard',None)]))
            except (ValueError,ApiError) as exc:
                await self.say(uid,'Операция отклонена: '+(safe_api_error(exc.code) if isinstance(exc,ApiError) else h(exc)))
            return True
        return await self._command_extended(uid,text)

    async def callback(self,uid:int,query:dict)->None:
        message_id = (query.get('message') or {}).get('message_id')
        if type(message_id) is int:
            await self.live_cards.leave_message(uid,message_id)
        data=str(query.get('data',''))
        if len(data.encode('utf-8'))>64:return
        if data.startswith('route:'):
            if not self.owner(uid):return
            data=self.db.owner_route(uid,data)
            if not data:
                return await self.say(uid,'<b>↻ Этот экран устарел</b>\nОткрой нужный раздел заново.',
                                      keyboard([('↶ Панель владельца','admin',None)]))
            query={**query,'data':data}
        if await self.home_cover_callback(uid,data):return
        if data.startswith('pl:'):return await self.likes_ui.callback(uid,data)
        if data.startswith('flash:'):return await self.flash_callback(uid,data)
        if await self.admin_callback(uid,data):return
        if await self.account_console_callback(uid,data):return
        if await self.personal_proxy_callback(uid,data):return
        if await self.proxy_console_callback(uid,data):return
        if await self.pool_checks.callback(uid,data):return
        if await self.local_template_callback(uid,data):return
        if data.startswith('acctimp:'):return await self.account_imports.callback(uid,data)
        if data=='promo':
            return await self.say(uid,'<b>◇ Промокод</b>\n\nОтправь <code>/promo КОД</code>.',
                                  keyboard([('↶ Подписка','access',None)]))
        if data=='promo_create':
            if not self.owner(uid):return
            self.db.save_draft(uid,'promo_create','days',{})
            return await self.say(uid,'<b>◇ Создать одноразовый промокод</b>\n\nВведи срок подписки от 1 до 36500 дней.',
                                  keyboard([('× Отмена','discard','danger')]))
        if data.startswith('op_confirm:'):
            if not self.owner(uid):return
            d=self.db.draft(uid)
            if not d or d['mode']!='api_op' or d['step']!='confirm' or d['data']['nonce']!=data[11:]:return
            if time.time()-d['updated_at']>600:
                self.db.clear_draft(uid)
                return await self.say(uid,'Подтверждение истекло. Открой операцию снова.')
            plan=d['data']['plan']
            # The plan was validated and persisted by /op. Only this owner can confirm.
            self.db.clear_draft(uid)
            operation = next((op for _,_,op in declared_operations() if op['operationId']==plan['operation']),None)
            if operation is None or operation_channel(operation) != 'op/cli':
                return await self.say(uid,'Операция доступна через её отдельный экран или серверную CLI.')
            try:
                if plan['operation'] in POOL_WRITE_OPERATIONS:
                    result=await execute_pool_operation(self.api,self.db,plan)
                else:
                    result=await self.api.call(plan['method'],plan['path'],payload=plan['payload'],params=plan['params'],retries=0)
                self.db.log(uid,'op_'+plan['operation'],plan['path'])
                if plan['operation'] in POOL_WRITE_OPERATIONS | FOLDER_OPERATIONS:
                    return await self.say(uid,self.pool_operation_result(plan['operation'],result))
                return await self.say(uid,'✓ Операция выполнена: <code>'+h(plan['operation'])+'</code>')
            except ValueError as exc:
                return await self.say(uid,'Операция отклонена · '+h(exc))
            except ApiError as exc:
                return await self.say(uid,'Результат не подтверждён: '+safe_api_error(exc.code)+
                    '\nПри сетевом сбое не повторяй операцию вслепую — сначала проверь состояние.')
        if data.startswith(('preset:','preset_apply:','preset_delete_confirm:','preset_delete:')):
            if self.owner(uid):return await self.settings(uid)
            return
        if data.startswith('posttpl:') and self.owner(uid):
            return await self.post_template_info(uid,data[8:])
        if data.startswith('posttpl_delete_confirm:') and self.owner(uid):
            oid=data[23:]
            if not SAFE_ID.fullmatch(oid):return
            nonce = self.save_owner_confirmation(uid,'posttpl_delete',oid)
            return await self.say(uid,'Удалить шаблон подписи <code>'+h(oid)+'</code>?',self.owner_keyboard(
                [('× Удалить','posttpl_delete:'+nonce,'danger')],[('↶ Отмена','owner_cancel:'+nonce,None)]))
        if data.startswith('posttpl_delete:') and self.owner(uid):
            confirmation = self.consume_owner_confirmation(uid,data.removeprefix('posttpl_delete:'),action='posttpl_delete')
            if confirmation is None:
                return
            oid = confirmation['id']
            await self.api.call('DELETE','/v1/posts/templates/'+pth_id(oid),retries=0)
            self.db.log(uid,'posttpl_delete',oid)
            return await self.say(uid,'✓ Шаблон подписи удалён.')
        if data.startswith('source_reply:'):
            if not self.db.is_active(uid,self.cfg.owner_id):return await self.access(uid)
            if self.mode_restricted(uid,'source_reply'):
                return await self.say(uid,'Этот вид заказа доступен только владельцу.')
            if not self.has_order_pool(uid):return await self.create(uid)
            tid=data[len('source_reply:'):]
            source=await self.reply_source(uid,tid)
            if not self.is_reply_source(source):
                return await self.say(uid,'Доступен только завершённый собственный сбор.')
            self.save_wizard_step(uid,'source_reply','target_count',self.personal_defaults_for(uid,'source_reply',{'source_task':tid}))
            return await self.source_reply_field(uid)
        if data.startswith('source:') or data in ('source_reply_submit','source_reply_skip'):
            return await self.source_reply_action(uid,data)
        return await self._callback_extended(uid,query)

    async def input_draft(self,uid:int,text:str)->None:
        caption=self.db.draft(uid)
        if caption and caption['mode']=='suspended_order':
            return await self.show_home(uid)
        if caption and caption['mode']==HOME_COVER_DRAFT and self.owner(uid):
            return await self.home_cover_prompt(uid,caption['data'].get('section','home'))
        if caption and caption['mode']=='order_default':
            return await self.order_defaults_input(uid,text,key=caption['step'])
        if caption and caption['mode']=='payment_price':
            return await self.payment_price_input(uid,caption,text)
        if caption and caption['mode']=='flash_setting':
            return await self.flash_setting_input(uid,caption,text)
        if caption and caption['mode']=='traffic_setting':
            return await self.proxy_traffic_input(uid,caption,text)
        if caption and caption['mode']=='proxy_console' and caption['step']=='find':
            return await self.proxy_find_input(uid,caption,text)
        if caption and caption['mode']=='personal_proxy_attach':
            return await self.personal_proxy_attach(uid,text)
        if caption and caption['mode']=='caption_template':
            if not self.owner(uid):return
            data=caption['data'];step=caption['step']
            limits={'name':60,'description':2200,'hashtags':500}
            if not text.strip() or len(text)>limits[step]:
                return await self.say(uid,'Введи непустой текст, максимум '+str(limits[step])+' символов.')
            data[step]='' if step=='hashtags' and text.strip()=='-' else text.strip()
            if step!='hashtags':
                next_step='description' if step=='name' else 'hashtags'
                self.db.save_draft(uid,'caption_template',next_step,data)
                return await self.say(uid,'Введи текст подписи.' if next_step=='description' else 'Введи хештеги или «-» без хештегов.')
            try:await self.api.call('POST','/v1/posts/templates',payload=data,retries=0)
            except ApiError as exc:return await self.say(uid,safe_api_error(exc.code))
            self.db.clear_draft(uid)
            return await self.say(uid,'✓ Шаблон подписи создан.',keyboard([('▧ Подписи','owner_show:post_templates',None)]))
        if await self.media_order_input(uid,text):return
        if await self.local_template_input(uid,text):return
        if await self.account_console_input(uid,text):return
        if await self.admin_input(uid,text):return
        d=self.db.draft(uid)
        if d and d['mode']=='task_copy':return await self.copy_preview(uid)
        if d and d['mode']=='promo_create':
            if not self.owner(uid):return
            try:
                code=self.db.issue_promo(uid,int(text.strip()))
            except ValueError:
                return await self.say(uid,'Укажи целое число от 1 до 36500.')
            self.db.clear_draft(uid)
            rich=(f'<h2>✓ Промокод создан</h2><p><code>/promo {code}</code></p>'
                  f'<tg-button-row><tg-button type="copy_text" text="/promo {code}">▤ Скопировать команду</tg-button></tg-button-row>'
                  '<footer>Действует 7 дней. Активируется один раз.</footer>')
            plain=(f'<b>✓ Промокод создан</b>\n\n<code>/promo {code}</code>'
                   '\n\nДействует 7 дней. Активируется один раз.')
            return await self.tg.rich(uid,rich,plain,keyboard([('↶ Панель','admin',None)]))
        if d and d['mode']=='source_reply':
            if not self.db.is_active(uid,self.cfg.owner_id):return await self.access(uid)
            data=self.volume_form_data(d['data'])
            try:
                if d['step']=='when':
                    data['fire_at']=self.parse_launch_time(text)
                    data.pop('review_edit',None)
                    self.save_wizard_step(uid,'source_reply','review',data)
                    return await self.source_reply_field(uid)
                if d['step']=='target_count':
                    maximum=volume_maximum(data.get(FORM_LIMITS,{}),'sourceTargets')
                    if data.get('filtered_ids'):maximum=min(maximum,len(data['filtered_ids']))
                    if not re.fullmatch(r'[0-9]{1,6}',text.strip()):
                        raise ValueError(f'Введи целое число от 1 до {number(maximum)}.')
                    count=int(text.strip())
                    if not 1<=count<=maximum:
                        raise ValueError(f'Укажи количество от 1 до {number(maximum)}.')
                    data['target_count']=count
                    data.pop('target_links',None)
                    data.pop('target_ids',None)
                    data.pop('target_cids',None)
                    if data.get('filtered_ids'):data['target_cids']=data['filtered_ids'][:count]
                    data['options']={key:value for key,value in (data.get('options') or {}).items() if key!='targetCount'}
                    ready=self.images_only(data) or self.approved_order_template(uid,'source_reply',data)
                    editing=data.pop('review_edit',False)
                    next_step=('review' if editing else 'options') if ready else 'replies'
                    self.save_wizard_step(uid,'source_reply',next_step,data)
                    return await self.source_reply_field(uid)
                if d['step']=='replies':
                    return await self.source_reply_field(uid,error='Выбери шаблон кнопкой.')
                if d['step']=='options':
                    selected=next((item for item in order_fields('source_reply',data) if item.key==data.get('form_field')),None)
                    if selected:
                        data=set_field(data,selected,parse_field(selected,text))
                        data.pop('form_field',None)
                        self.save_wizard_step(uid,'source_reply','options',data)
                        return await self.source_reply_field(uid)
                    data=parse_volume_message('source_reply',data,text)
                    self.save_wizard_step(uid,'source_reply','options',data)
                    return await self.source_reply_field(uid)
                return await self.source_reply_preview(uid)
            except ValueError as exc:return await self.source_reply_field(uid,error=str(exc))
        return await self._input_draft_extended(uid,text)

    async def source_reply_action(self,uid:int,action:str):
        if not self.db.is_active(uid,self.cfg.owner_id):return await self.access(uid)
        draft=self.db.draft(uid)
        if not draft or draft['mode']!='source_reply':return await self.tasks(uid)
        if self.mode_restricted(uid,'source_reply'):return
        step,data=draft['step'],draft['data']
        _,_,suffix=action.partition(':')
        verb,_,token=suffix.partition(':')
        revision=''
        if verb.startswith('tpl_'):token,_,revision=token.partition(':')
        if not token or token!=data.get('wizard_token'):
            return await self.source_reply_field(uid)
        if step=='target_count' and re.fullmatch(r'target_[0-9]{1,6}',verb):
            return await self.input_draft(uid,verb[7:])
        in_picker=step in ('replies','review')
        if in_picker and verb.startswith('tplpage_') and verb[8:].isdigit():
            return await self.order_template_picker(uid,int(verb[8:]))
        if in_picker and verb.startswith(('tplpeek_','tplpick_','tpltext_')):
            return await self.order_template_details(uid,draft,verb)
        if verb=='images_only' and step=='replies' and self.personal_images(uid):
            data.pop('approved_template',None)
            data.update(images_only=True,comments=[],replies=[],photo_mode='off',personal_photo_targets=['replies'])
            self.save_wizard_step(uid,'source_reply','options',self.personal_defaults_for(uid,'source_reply',data))
            return await self.source_reply_field(uid)
        if in_picker and verb.startswith('tpl_'):
            if revision:return await self.order_template_details(uid,draft,'tplpick_'+verb[4:]+'_'+revision)
            item=self.db.template(uid,verb[4:])
            if not template_matches(item,'source_reply'):
                return await self.order_template_picker(uid,error='Шаблон ответов недоступен.')
            values=template_order_values(item,'source_reply')
            data.pop('images_only',None)
            data.update({key:values[key] for key in ('comments','replies','disabled_fields','approved_template','options') if key in values})
            data=self.personal_defaults_for(uid,'source_reply',data)
            self.save_wizard_step(uid,'source_reply','options',data)
            return await self.source_reply_field(uid)
        if step=='options' and await self.order_form_action(uid,'source_reply',data,verb,prefix='source'):return
        if verb=='cancel':
            self.db.clear_draft(uid)
            return await self.open_reply_source(uid,data['source_task'])
        if step=='review' and verb=='edit_when':
            self.save_wizard_step(uid,'source_reply','when',{**data,'review_edit':True})
            return await self.source_reply_field(uid)
        if step=='when':
            if verb in ('delay_15','delay_60','delay_180'):
                data['fire_at']=now()+int(verb[6:])*60
            elif verb=='skip':data.pop('fire_at',None)
            elif verb not in ('back','keep'):return
            data.pop('review_edit',None)
            self.save_wizard_step(uid,'source_reply','review',data)
            return await self.source_reply_field(uid)
        if verb=='back':
            previous={'replies':'target_count','options':'replies','review':'options'}.get(step)
            if step=='target_count' and data.pop('review_edit',False):previous='review'
            if previous is None:return
            self.save_wizard_step(uid,'source_reply',previous,data)
            return await self.source_reply_field(uid)
        if verb=='skip' and step=='options':
            data=complete_order_form('source_reply',self.volume_form_data(data))
            data.pop('form_field',None)
            self.save_wizard_step(uid,'source_reply','review',data)
            return await self.source_reply_preview(uid)
        if verb=='submit' and step=='review':return await self.submit_source_reply(uid)
        if verb=='edit_targets' and step=='review':
            self.save_wizard_step(uid,'source_reply','target_count',{**data,'review_edit':True})
            return await self.source_reply_field(uid)
        if verb=='edit_options' and step=='review':
            self.save_wizard_step(uid,'source_reply','options',data)
            return await self.source_reply_field(uid)
        if verb=='photo' and step=='review' and self.owner(uid):
            setting='off' if data.get('photo_mode')=='replies' else 'replies'
            self.save_wizard_step(uid,'source_reply','review',{**data,'photo_mode':setting,'personal_photo_targets':[]})
            return await self.source_reply_preview(uid)
        if verb=='personal' and step=='review' and self.personal_images(uid):
            if self.images_only(data):
                return await self.say(uid,'Для заказа без текста оставь изображения в ответах.',
                                      keyboard([('↶ К заказу','wiz_continue',None)]))
            targets=[] if data.get('personal_photo_targets') else ['replies']
            data.pop('personal_image_ids',None)
            self.save_wizard_step(uid,'source_reply','review',{**data,'photo_mode':'off','personal_photo_targets':targets})
            return await self.source_reply_preview(uid)
        if verb=='template' and step=='review':
            return await self.order_template_picker(uid)
        if verb=='review' and step=='review':return await self.source_reply_preview(uid)

    async def source_template_orders(self,uid:int,tid:str,page:int=0)->None:
        if not self.db.is_active(uid,self.cfg.owner_id):return await self.access(uid)
        if self.mode_restricted(uid,'source_reply'):
            return await self.say(uid,'Этот вид заказа доступен только владельцу.')
        item=self.db.template(uid,tid)
        if not template_matches(item,'source_reply'):return await self.say(uid,'Выбери доступный шаблон с текстами ответов.')
        size=10
        sources=self.db.completed_collections(uid,size+1,page*size)
        rows=[[(f'▤ {source["display_name"][:38]} · {source["task_id"]}',
                f'source_tpl_use:{tid}:{source["task_id"]}',None)] for source in sources[:size]]
        rows.extend([pagination(f'source_tpl_page:{tid}:',page,len(sources)>size),
                     [('Мои заказы','bot_tasks:0' if self.owner(uid) else 'tasks',None)] if not sources else [],
                     [('↶ Шаблоны','templates',None)]])
        hint=('Выбери завершённый сбор комментариев.' if sources else
              'На этой странице нет завершённых сборов.' if page else
              'Заверши сбор комментариев. Его можно будет выбрать здесь.')
        rich,plain=screen('↪ Источник для ответов',subtitle=hint)
        await self.tg.rich(uid,rich,plain,keyboard(*rows))

    async def use_source_template(self,uid:int,tid:str,source_id:str)->None:
        if not self.db.is_active(uid,self.cfg.owner_id):return await self.access(uid)
        if self.mode_restricted(uid,'source_reply'):
            return await self.say(uid,'Этот вид заказа доступен только владельцу.')
        item=self.db.template(uid,tid)
        if not template_matches(item,'source_reply'):
            return await self.say(uid,'Шаблон или исходный сбор недоступен.')
        if not self.has_order_pool(uid):return await self.create(uid)
        source=await self.reply_source(uid,source_id)
        if not self.is_reply_source(source):
            return await self.say(uid,'Шаблон или исходный сбор недоступен.')
        data=self.personal_defaults_for(uid,'source_reply',template_order_values(item,'source_reply'))
        self.save_wizard_step(uid,'source_reply','target_count',{**data,'source_task':source_id})
        await self.source_reply_field(uid)

    @staticmethod
    def is_reply_source(source:dict|None)->bool:
        return bool(source and source['kind']=='fetch' and source['state']=='completed' and source['upstream_id'])

    def collected_reply_button(self,uid:int,source:dict)->list[tuple]:
        if self.is_reply_source(source) and not self.mode_restricted(uid,'source_reply'):
            return [('↪ Ответить на собранные комментарии','source_reply:'+source['task_id'],'success')]
        return []

    def reply_topup_template_allowed(self,uid:int,source:dict)->bool:
        payload=json.loads(source['payload_json'])
        texts=(payload.get('assets') or {}).get('replyTexts')
        if not texts:
            return bool(self.topup_personal_images(payload))
        return bool(texts and any(template_texts(template_values(item))['replies']==texts
                                  for item in self.matching_order_templates(uid,'reply_links')))

    async def reply_source(self,uid:int,tid:str)->dict|None:
        if not SAFE_ID.fullmatch(tid):return None
        try:
            return await self.result_order(uid,tid)
        except ApiError:
            return None

    async def open_reply_source(self,uid:int,tid:str)->None:
        source=await self.reply_source(uid,tid)
        if source:
            if source.get('workspace'):return await self.workspace_task(uid,tid)
            if source['user_id']==uid:return await self.task(uid,tid)
            if self.owner(uid):return await self.admin_job(uid,tid)
        await self.tasks(uid)

    async def retry_collection_reply(self, uid: int, payload: dict) -> None:
        if not self.db.is_active(uid, self.cfg.owner_id):
            return await self.access(uid)
        if self.mode_restricted(uid,'source_reply'):
            return await self.say(uid,'Этот вид заказа доступен только владельцу.')
        source = self.db.task_by_upstream(payload['sourceJob'], uid)
        if not self.is_reply_source(source):
            return await self.say(uid, 'Исходный сбор недоступен.')
        data = {
            'source_task': source['task_id'],
            'target_count': len(payload['targetIds']),
            'target_ids': payload['targetIds'],
            'options': payload.get('settings', {}),
            'photo_mode': 'replies' if self.allow_photos(uid) and payload.get('usePhoto') else 'off',
        }
        step = 'replies'
        if files := self.topup_personal_images(payload):
            data.update(photo_mode='off',personal_photo_targets=['replies'],
                        order_image_files={'replies':files})
            texts = (payload.get('assets') or {}).get('replyTexts')
            if not texts:
                data['images_only'] = True
                step = 'review'
        self.save_wizard_step(uid, 'source_reply', step, data)
        await self.source_reply_field(uid)

    async def source_reply_field(self,uid:int,*,error:str='',page:int=0):
        draft=self.db.draft(uid)
        if not draft or draft['mode']!='source_reply':return
        if self.mode_restricted(uid,'source_reply'):return
        step=draft['step']
        if step=='review':return await self.source_reply_preview(uid)
        if step=='when':return await self.wizard_field(uid,'source_reply','when',error=error)
        token=self.wizard_token(draft)
        data=draft['data']
        if step=='options':
            if not self.images_only(data) and not self.approved_order_template(uid,'source_reply',data):
                self.save_wizard_step(uid,'source_reply','replies',data)
                return await self.source_reply_field(uid)
            return await self.order_form_field(uid,'source_reply',data,token,error=error,prefix='source')
        if step=='target_count':
            cap=volume_maximum(self.db.order_volume_caps(),'sourceTargets')
            if data.get('filtered_ids'):cap=min(cap,len(data['filtered_ids']))
            maximum=number(cap)
            choices=sorted({min(n,cap) for n in (10,25,50,100)})
            rows=[[(str(n),f'source:target_{n}:{token}',None) for n in choices],
                  [('↶ К сбору','source:cancel:'+token,None)]]
            if data.get('review_edit'):
                rows[1].insert(0,('↶ К проверке','source:back:'+token,None))
            info=[('Допустимо',f'1 – {maximum} комментариев')]
            if data.get('target_count'):
                info.append(('Текущее количество',number(data['target_count'])))
            guide='На сколько комментариев ответить? Введи число — учитываются только комментарии верхнего уровня.'
            if data.get('filtered_ids'):
                info.insert(0,('Фильтр',data['collection_filter']))
                guide='Выбери количество или введи число. Возьмём первые записи по фильтру со всех страниц в выбранном порядке.'
                if data.get('collected_targets_truncated'):guide+=f' Доступны первые {maximum}.'
                if cap not in choices:rows.insert(1,[(f'Все доступные · {maximum}',f'source:target_{cap}:{token}',None)])
            callouts=[callout_block(guide,label='Количество комментариев')]
            if error:
                callouts.append(callout_block(error,prefix='⚠️',label='Проверь ввод'))
            rich,text=compose_screen(
                '↪ Ответы на собранное',
                subtitle='Количество комментариев',
                stage=1,
                blocks=[kv_block('Параметры выбора',('Поле','Значение'),info,code_values=True)],
                callouts=callouts,
            )
            return await self.tg.rich(uid,rich,text,keyboard(*rows))
        elif step=='replies':
            return await self.order_template_picker(uid,page,error=error)
        else:
            rows=[[('→ Стандартные','source:skip:'+token,'primary')],
                  [('↶ Назад','source:back:'+token,None),('× Отменить','source:cancel:'+token,'danger')]]
            callouts=[callout_block('Выбери количество ответов кнопками.',label='Настройки')]
            if error:
                callouts.append(callout_block(error,prefix='⚠️',label='Проверь ввод'))
            rich,text=compose_screen('↪ Ответы на собранное',subtitle='Настройки',stage=2,callouts=callouts)
            return await self.tg.rich(uid,rich,text,keyboard(*rows))

    async def source_reply_preview(self,uid:int):
        d=self.db.draft(uid)
        if not d or d['mode']!='source_reply':return
        template=self.approved_order_template(uid,'source_reply',d['data'])
        if not template and not self.images_only(d['data']):
            self.save_wizard_step(uid,'source_reply','replies',d['data'])
            return await self.source_reply_field(uid)
        d['data']=complete_order_form('source_reply',self.volume_form_data(d['data']))
        maximum=volume_maximum(d['data'].get(FORM_LIMITS,{}),'sourceTargets')
        if (d['data'].get('target_count') or 100)>maximum or len(d['data'].get('target_cids') or [])>maximum:
            data=d['data']
            for field in ('target_cids','target_ids','target_links'):
                data.pop(field,None)
            self.save_wizard_step(uid,'source_reply','target_count',{**data,'review_edit':True})
            return await self.source_reply_field(uid,error=f'Текущий предел кабинета · {number(maximum)} комментариев.')
        if not reply_quantity(d['data']):
            self.save_wizard_step(uid,'source_reply','options',d['data'])
            return await self.source_reply_field(uid,error='Укажи хотя бы один ответ на комментарий.')
        self.db.save_draft(uid,'source_reply','review',d['data'])
        src=await self.reply_source(uid,d['data']['source_task'])
        if not self.is_reply_source(src):return await self.say(uid,'Исходный сбор недоступен.')
        pool = await self.review_order_accounts(uid,d)
        if pool is None:return
        ids,pool_label = pool
        token=self.wizard_token(d)
        rows=[('Материалы',template['name'] if template else 'Только изображения'),('Сбор',src.get('display_name') or src['task_id']),
              ('Текстов',len(d['data'].get('replies',[]))),(pool_label,len(ids)),
              *form_rows('source_reply',d['data'])]
        if d['data'].get('collection_filter'):rows.insert(2,('Фильтр',d['data']['collection_filter']))
        personal=bool(image_placements('source_reply',d['data']))
        try:
            selected_photos=self.selected_order_images(uid,'source_reply',d['data'])
        except ValueError as exc:
            return await self.say(uid,h(exc),keyboard([self.image_order_button(d)],
                [('↑ Добавить изображения','images:upload',None),('× Отменить','source:cancel:'+token,'danger')]))
        d['data']['confirmed_image_files']=selected_photos
        if personal:
            rows.append(('Изображения · ответы',len(selected_photos['replies'])))
        with_photo=personal or (self.owner(uid) and d['data'].get('photo_mode')=='replies')
        if self.owner(uid) and not personal:
            rows.append(('Фото из материалов','В ответы' if with_photo else 'Без фото'))
        target_count=int(d['data'].get('target_count') or 100)
        selected=d['data'].get('target_cids')
        if 'filtered_ids' in d['data'] and not valid_collection_targets(selected):
            # A filtered selection can contain replies. Never replace it with root comments.
            return await self.say(uid,'Обнови выбор комментариев по фильтру.',
                                  keyboard([('↶ К фильтрам','threads:'+src['task_id'],None)]))
        try:
            if not valid_collection_targets(selected):
                previous=d['data'].get('target_ids') or d['data'].get('target_links') or None
                selected=await collected_reply_targets(self.api,src['upstream_id'],
                    len(previous) if previous else target_count,previous=previous)
        except ApiError as exc:
            return await self.say(uid,'Не удалось прочитать сбор. '+safe_api_error(exc.code),keyboard([('↻ Повторить','wiz_continue',None)]))
        except ValueError as exc:
            return await self.say(uid,h(exc),keyboard([('✎ Выбрать заново','source:edit_targets:'+token,None)],
                [('↶ К сбору','task:'+src['task_id'],None)]))
        if not selected:return await self.say(uid,'В сборе нет комментариев с доступными ID для ответов.',keyboard([('↶ К сбору','task:'+src['task_id'],None)]))
        d['data']['target_cids']=selected
        d['data'].pop('target_links',None)
        d['data'].pop('target_ids',None)
        self.db.save_draft(uid,'source_reply','review',d['data'])
        if len(selected)<target_count:
            rows.append(('Запрошено комментариев',target_count))
        rows.append(('Комментариев для ответов',len(selected)))
        plan_rejected=False
        video_count=None
        try:
            plan=await self.api.call('POST','/v1/tasks/'+pth_id(src['upstream_id'])+'/reply-plan',
                                     payload={'targetIds':selected,'withPhotos':with_photo},retries=0)
        except ApiError as exc:
            plan_rejected=exc.code in ('invalid_source','missing_source','invalid_target','empty_job')
            if not plan_rejected:rows.append(('Проверка плана','Временно недоступна'))
        else:
            plan_rejected=not isinstance(plan,dict) or ('selected' in plan and
                          (type(plan['selected']) is not int or plan['selected']!=len(selected)))
            if not plan_rejected and 'videos' in plan:
                video_count=plan['videos']
                if type(video_count) is not int or not 1<=video_count<=len(selected):plan_rejected=True
                else:rows.append(('Видео в плане',video_count))
        if plan_rejected:
            d['data'].pop('target_cids',None)
            d['data']['target_ids']=selected
            self.save_wizard_step(uid,'source_reply','review',d['data'])
            token=self.wizard_token(self.db.draft(uid))
            return await self.say(uid,'Не удалось подтвердить выбранные комментарии из сбора.',keyboard(
                [('↶ К фильтрам','threads:'+src['task_id'],None)] if d['data'].get('filtered_ids') else [],
                [('✎ Выбрать заново','source:edit_targets:'+token,None)],
                [('↶ К сбору','task:'+src['task_id'],None)]))
        limit_min=task_execution_limit_seconds({'sourceJob':src['upstream_id'],'targetIds':selected})//60
        per_video_cap=volume_maximum(d['data'].get(FORM_LIMITS,{}),'repliesPerVideo')
        replies_per_comment=(d['data'].get('options') or {}).get('repliesPerComment') or 0
        requested=len(selected)*replies_per_comment
        planned=min(requested,video_count*per_video_cap) if video_count else requested
        rows.append(('Ответов по плану','до '+number(planned)))
        self.add_image_volume_notes(rows,selected_photos,{'replies':planned})
        if requested>per_video_cap:
            rows.append(('Лимит ответов на видео',number(per_video_cap)))
        launch=order_launch(d['data'].get('fire_at'),self.cfg.timezone_name,paused=not self.dispatch_active())
        callouts=[]
        hint=self.template_hint(uid,template,(),d['data'].get('replies'))
        if hint:
            callouts.append(callout_block(hint,prefix='ℹ️'))
        if replies:=d['data'].get('replies'):
            preview='\n'.join(text[:160] for text in replies[:5])+f'\nПоказано {min(5,len(replies))} из {len(replies)} вариантов.'
            callouts.append(callout_block(preview,label='Ответы, которые будут использованы'))
        rich,plain=compose_screen(
            '↪ Проверка ответов',
            stage=3,
            lead=launch,
            blocks=[kv_block('Параметры ответа',('Параметр','Значение'),rows,code_values=True)],
            callouts=callouts,
            footer=f'Лимит с запуска — {minutes_label(limit_min)}, включая подготовку аккаунтов.',
        )
        await self.tg.rich(uid,rich,plain,keyboard(
            [('✓ Поставить в очередь','source:submit:'+token,'success')],
            [('✎ Количество комментариев','source:edit_targets:'+token,None),
             ('✎ Объём ответов','source:edit_options:'+token,None)],
            [('◷ Время запуска','source:edit_when:'+token,None)],
            [self.image_order_button(d)],
            [('▧ Убрать фото' if with_photo else '▧ Фото в ответы','source:photo:'+token,None)] if self.owner(uid) and not personal else [],
            [('Сменить шаблон','source:template:'+token,None),
             *([('Обновить тексты','tpl_edit:'+template['template_id'],None)] if hint and template['owned'] else [])],
            [('↶ Назад','source:back:'+token,None),('× Отменить','source:cancel:'+token,'danger')]))

    async def submit_source_reply(self,uid:int,*,allow_queue:bool=False):
        if not self.db.is_active(uid,self.cfg.owner_id):return await self.access(uid)
        if self.mode_restricted(uid,'source_reply'):
            return await self.say(uid,'Этот вид заказа доступен только владельцу.')
        d=self.db.draft(uid)
        if not d or d['mode']!='source_reply' or d['step']!='review':return
        template=self.approved_order_template(uid,'source_reply',d['data'])
        if not template and not self.images_only(d['data']):return await self.source_reply_preview(uid)
        src=await self.reply_source(uid,d['data']['source_task'])
        if not self.is_reply_source(src):return await self.say(uid,'Исходный сбор недоступен.')
        data=complete_order_form('source_reply',d['data'])
        if not self.owner(uid):data={**data,'photo_mode':'off'}
        try:
            options={key:value for key,value in (data.get('options') or {}).items() if key!='targetCount'}
            if not options.get('repliesPerComment'):raise ValueError('Укажи хотя бы один ответ на комментарий.')
            if not valid_collection_targets(data.get('target_cids')):
                return await self.source_reply_preview(uid)
            ids=self.confirmed_order_accounts(uid,d)
            if not ids:return await self.say(uid,'Нет назначенных аккаунтов.')
            targets=data['target_cids']
            payload={'sourceJob':src['upstream_id'],'targetIds':targets,
                     'assets':{'accountIds':ids,'replyTexts':data.get('replies',[])}}
            if template:
                payload['orderTemplate']=template['name']
                payload['orderTemplateId']=template['template_id']
            folder=self.confirmed_order_folder(uid,d)
            if folder is not None:
                payload['accountFolder']=folder
            payload.update(task_photo_fields('source_reply',data))
            if photos:=self.personal_order_images(uid,'source_reply',data):
                payload.update(orderPhotos=photos,usePhoto=True,disableReplyPhotos=False)
            maximum=volume_maximum(data.get(FORM_LIMITS,{}),'repliesPerVideo')
            options.update(delaySeconds=DEFAULT_ACCOUNT_DELAY,uniqueText=False,
                           repliesPerVideo=min(maximum,len(targets)*options['repliesPerComment']))
            payload['settings']=validate_task_options(options)
            tid=self.db.queue_task(uid,'Ответы · '+src['display_name'][:45],'publish',payload,
                max_daily=self.cfg.max_tasks_per_day,max_open=self.cfg.max_open_tasks,draft_token=self.wizard_token(d),
                fire_at=int(data.get('fire_at') or 0),
                ask_if_saturated=not allow_queue,
                template_allowed=(lambda:bool(self.approved_order_template(uid,'source_reply',data))) if template else None)
            return await self.task(uid,tid)
        except ActiveOrderLimit as exc:
            return await self.order_limit_prompt(uid,exc.limit,self.wizard_token(d))
        except ValueError as exc:return await self.say(uid,'Нельзя создать: '+h(exc),keyboard(
            [('↻ К проверке','wiz_continue','primary')]))

    async def submit(self,uid:int,*,allow_queue:bool=False)->None:
        d=self.db.draft(uid)
        if d and d['mode']=='source_reply':return await self.submit_source_reply(uid,allow_queue=allow_queue)
        if d and d['mode']=='task_copy' and allow_queue:
            return await self.queue_existing(uid,d['data']['job'],d['data']['name'],self.wizard_token(d),allow_queue=True)
        return await self._submit_extended(uid,allow_queue=allow_queue)

    async def post_template_info(self,uid:int,oid:str):
        if not self.owner(uid):return
        data=await self.api.call('GET','/v1/posts/templates')
        for item in select_items(data):
            if str(item.get('id'))==oid:
                return await self.say(uid,'<b>▧ Шаблон подписи</b>\n\n'
                    '├ Имя: '+h(item.get('name',''))+'\n'
                    '├ Описание: '+h(str(item.get('description',''))[:1000])+'\n'
                    '└ Теги: '+h(str(item.get('hashtags',''))[:400]),self.owner_keyboard(
                    [('× Удалить','posttpl_delete_confirm:'+oid,'danger')],
                    [('↶ Шаблоны','owner_show:post_templates',None)]))
        await self.say(uid,'Шаблон не найден.')

    async def caption_action(self,uid:int,action:str)->None:
        route,_,value=action.partition(':')
        if route=='caption_apply':
            draft=self.db.draft(uid)
            if not draft or draft['mode']!='caption' or draft['data']['wizard_token']!=value:return
            if time.time()-draft['updated_at']>600:
                self.db.clear_draft(uid)
                return await self.say(uid,'Подтверждение истекло. Выбери шаблон заново.')
            data=draft['data']
            current=await self.media_draft_for_plan(data['id'])
            if self.mode_restricted(uid,current['kind']+'_post'):
                return await self.say(uid,'Этот вид публикации скрыт в настройках.')
            saved=await self.api.call('PATCH','/v1/posts/drafts/'+pth_id(data['id']),payload={**data['body'],'ownText':True},retries=0)
            if saved.get('id')!=data['id']:raise ApiError('invalid_response')
            self.db.clear_draft(uid)
            self.db.log(uid,'post_caption_apply',data['id'])
            return await self.draft_info(uid,data['id'])
        oid,_,key=value.partition(':')
        if not SAFE_ID.fullmatch(oid):return
        response=await self.api.call('GET','/v1/posts/templates')
        templates=[item for item in select_items(response) if SAFE_ID.fullmatch(str(item.get('id','')))]
        if route=='caption_pick' and key.isdigit():
            size=10
            page=max(0,min(int(key),(len(templates)-1)//size))
            rows=[[(f'▧ {str(item.get("name") or item["id"])[:45]}',
                    f'caption_preview:{oid}:{item["id"]}',None)] for item in templates[page*size:(page+1)*size]]
            rows.extend([pagination(f'caption_pick:{oid}:',page,len(templates)>(page+1)*size),
                         [('↶ Черновик','draft:'+oid,None)]])
            text='Выбери подпись для черновика.' if templates else 'Шаблонов подписей пока нет.'
            return await self.say(uid,'<b>▧ Шаблоны подписей</b>\n\n'+text,self.owner_keyboard(*rows))
        if route=='caption_preview':
            item=next((item for item in templates if item['id']==key),None)
            if item is None:return await self.say(uid,'Шаблон не найден.')
            body={field:item[field] for field in ('description','hashtags') if isinstance(item.get(field),str)}
            if not body:return await self.say(uid,'В шаблоне нет подписи или хештегов.')
            self.save_wizard_step(uid,'caption','confirm',{'id':oid,'body':body})
            token=self.db.draft(uid)['data']['wizard_token']
            rich,plain=table_html('▧ Подпись для черновика',[
                (label,body[key][:900]) for key,label in (('description','Описание'),('hashtags','Хештеги')) if key in body])
            return await self.tg.rich(uid,rich,plain,self.owner_keyboard(
                [('✓ Заменить подпись','caption_apply:'+token,'success')],
                [('↶ Шаблоны','caption_pick:'+oid+':0',None)]))
