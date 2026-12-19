"""Declared Tokora task kinds and a schema-backed, no-censorship payload assembler.

OpenAPI does not enumerate task kinds in TaskStart.kind, but documents them
in GET /v1/tasks kind filter. Modes with uncertain fields are kept explicit,
so the upstream validates them and no undocumented wire field is invented.
"""
from __future__ import annotations
import asyncio
from collections import Counter
import json
import re
from urllib.parse import urlsplit, parse_qs
from .api import ApiError
from .operations import VALID_ID, load_spec, valid_body
from .provider_alerts import diagnostic_value

TASK_KINDS=('publish','fetch','commentlike','keyword_reply','feedwarm','usernames','check','import')
MODES={
 'publish':('Комментарии и ответы','videos','comments','replies','options'),
 'reply_links':('Ответы по ссылкам','reply_links','replies','options'),
 'fetch':('Сбор комментариев','videos','fetch_count','fetch_replies','fetch_keywords','options'),
 'commentlike':('Лайки комментариев','like_links','likes','options'),
 'keyword_reply':('Ответы по фразам','videos','keywords','replies','options'),
 'feedwarm':('Сбор видео','warm_json','options'),
 'usernames':('Сбор Telegram-юзернеймов','videos','options'),
 'check':('Проверка аккаунтов','options'),
}
MODE_KIND={m:(m if m in TASK_KINDS else 'publish') for m in MODES}
MODE_KIND['reply_links']='publish'
OWNER_ONLY={'check'}
COLLECTION_MODES=frozenset(('fetch','feedwarm','usernames'))
HIDEABLE_ORDER_MODES=COLLECTION_MODES | {'commentlike','reply_links'}
TEMPLATE_EXCLUDED_MODES=('commentlike','feedwarm','usernames')

VIDEO_ID=re.compile(r'/video/([0-9]{10,30})(?:/|$)')
TIKTOK_HOST=re.compile(r'(?:[a-z0-9-]+\.)*(?:tiktok\.com|tiktokv\.com)')
VALID_LONG_ID=re.compile(r'[0-9]{10,30}')
COMMENT_IDS=re.compile(r'[0-9]{10,30}\s*[:\s]\s*[0-9]{10,30}')
MAX_COLLECTED_REPLY_TARGETS = 100_000
COLLECTED_TARGETS_LIMIT = 10_000
MAX_REPLY_LINKS = 300
MAX_REPLY_INPUT_LINES = 3_000
MAX_REPLY_LINK_LENGTH = 2_048
BOOLEANS={'includeReplies','collectAll','likeComments','likeReplies','likeEnabled','useReplyTelegram','uniqueText'}
STRING_FIELDS={'commentMethod','replyMethod','telegram'}

# Local admission limits for explicit task overrides.
TASK_LIMITS={
    'commentsPerVideo':100,'repliesPerVideo':1000,'repliesPerComment':100,'accountsPerVideo':100,
    'videoCount':100,'workers':20,'fetchWorkers':20,'verifyWorkers':20,'verifyIntervalSeconds':3600,
    'verifyTimeoutSeconds':3600,'attemptsPerItem':10,'fetchCount':1000,'likesPerItem':100,
    'likeWorkers':20,'likeRetries':10,'accountDailyLimit':1000,'likesPerComment':100,'likesPerReply':100,
    'settleMinutes':1440,
}
DEFAULT_ACCOUNT_DELAY = 1.5
TASK_EXECUTION_DEFAULTS = {
    'workers':80, 'fetchWorkers':20, 'verifyWorkers':16,
    'delaySeconds':DEFAULT_ACCOUNT_DELAY, 'verifyIntervalSeconds':5,
    'verifyTimeoutSeconds':180, 'settleMinutes':15,
}
TECHNICAL_TASK_OPTIONS = TASK_EXECUTION_DEFAULTS.keys() | {
    'accountsPerVideo', 'accountDailyLimit', 'attemptsPerItem', 'likeWorkers', 'likeRetries',
    'commentMethod', 'replyMethod', 'useReplyTelegram', 'telegram',
}
ALLOWED_OPTIONS=set(TASK_LIMITS)|BOOLEANS|STRING_FIELDS|{'delaySeconds','fetchKeywords'}
MAX_FETCH_COUNT=TASK_LIMITS['fetchCount']
FEEDWARM_LIMITS={'accounts':100,'perAccount':100,'maxActions':2000,'searchLimit':1000,'periodDays':365}
WIZARD_FIELDS={'keyword_reply':'fetchKeywords','commentlike':'likesPerComment'}
PHOTO_LABELS={'off':'Без фото','comments':'В комментарии','replies':'В ответы','both':'В комментарии и ответы'}


def photo_choices(mode:str,data:dict)->tuple[str,...]:
    from .order_form import publication_blocks, reply_quantity
    comments,replies=publication_blocks(mode,data)
    replies=replies and reply_quantity(data)>0
    if mode=='publish':
        if comments and replies:return ('comments','replies','both')
        if comments:return ('comments',)
        if replies:return ('replies',)
    if mode in ('reply_links','keyword_reply','source_reply') and replies:
        return ('replies',)
    return ()


def task_photo_fields(mode:str,data:dict)->dict[str,bool]:
    setting=data.get('photo_mode','off')
    if setting!='off' and setting not in photo_choices(mode,data):
        raise ValueError('Выбери фото для тех публикаций, для которых заполнены тексты.')
    return {'usePhoto':setting!='off',
            'disableCommentPhotos':setting not in ('comments','both'),
            'disableReplyPhotos':setting not in ('replies','both')}


def limited_lines(text:str,maximum:int=300,line_length:int=1000)->list[str]:
    result=[s.strip() for s in text.splitlines() if s.strip()]
    if not result or len(result)>maximum or any(len(s)>line_length for s in result):
        raise ValueError(f'Нужно 1–{maximum} непустых строк, максимум {line_length} символов.')
    return result


def is_tiktok_url(value:str)->bool:
    if any(char.isspace() or char=='\\' or ord(char)<32 or ord(char)==127 for char in value):
        return False
    try:
        url=urlsplit(value)
        default_port={'http':80,'https':443}.get(url.scheme)
        return bool(default_port and TIKTOK_HOST.fullmatch(url.hostname or '')
                    and url.username is None and url.password is None and url.port in (None,default_port))
    except ValueError:
        return False


def validate_targets(items:list[str])->list[str]:
    if not isinstance(items,list) or not 1<=len(items)<=100 or any(
            not isinstance(x,str) or len(x)>450 or not (VALID_LONG_ID.fullmatch(x) or is_tiktok_url(x))
            for x in items):
        raise ValueError('Разрешены ссылки TikTok или числовые ID видео.')
    for index,target in enumerate(items,1):
        if not VALID_LONG_ID.fullmatch(target) and is_profile_or_home(target):
            raise ValueError(f'Строка {index}. Нужна ссылка на конкретное видео или его ID.')
    return list(dict.fromkeys(items))


def is_profile_or_home(link:str)->bool:
    path=urlsplit(link).path.strip('/')
    return not path or bool(re.fullmatch(r'@[^/]+',path))


def parse_targets(text:str)->list[str]:
    return validate_targets(limited_lines(text,100,450))


def validate_username_targets(items: list[str]) -> list[str]:
    return validate_targets(items)


def parse_options(text:str)->dict:
    if not text.strip() or text.strip() in ('-','{}'):return {}
    try: data=json.loads(text)
    except json.JSONDecodeError:raise ValueError('Настройки должны быть JSON-объектом.') from None
    return _validate_options(data)


def _validate_options(data:dict)->dict:
    if not isinstance(data,dict) or len(data)>30:raise ValueError('Настройки: JSON-объект максимум с 30 полями.')
    unknown=set(data)-ALLOWED_OPTIONS
    if unknown:raise ValueError('Неизвестные параметры: '+', '.join(sorted(map(str,unknown))[:8]))
    for key,v in data.items():
        if v is None:continue
        if key in BOOLEANS and type(v) is not bool:raise ValueError(f'{key}: требуется true/false')
        if key in TASK_LIMITS:
            upper=TASK_LIMITS[key] if key=='repliesPerVideo' else max(100000,TASK_LIMITS[key])
            if type(v) is not int or not 0<=v<=upper:
                raise ValueError(f'{key}: требуется целое 0–{upper}')
        if key=='delaySeconds' and (type(v) not in (int,float) or not 0<=v<=3600):raise ValueError('delaySeconds: 0–3600')
        if key in STRING_FIELDS and (not isinstance(v,str) or len(v)>200):raise ValueError(f'{key}: строка до 200 символов')
        if key=='fetchKeywords' and (not isinstance(v,list) or len(v)>100 or any(not isinstance(x,str) or len(x)>100 for x in v)):
            raise ValueError('fetchKeywords: массив до 100 строк')
    return data


def validate_task_options(options:dict|None,*,mode:str|None=None)->dict:
    data=_validate_options({} if options is None else options)
    field=WIZARD_FIELDS.get(mode)
    if field and field in data:
        raise ValueError(f'{field} уже задан на предыдущем шаге. Измени его в мастере.')
    for key,maximum in TASK_LIMITS.items():
        value=data.get(key)
        if value is not None and value>maximum and value!=TASK_EXECUTION_DEFAULTS.get(key):
            raise ValueError(f'Лимит бота для {key} — {maximum}.')
    return data


def order_task_options(options:dict|None,*,mode:str|None=None)->dict:
    if isinstance(options,dict):
        options={key:value for key,value in options.items() if key not in TECHNICAL_TASK_OPTIONS}
    return validate_task_options(options,mode=mode)


def parse_fetch_count(text:str)->int:
    value=text.strip()
    if not re.fullmatch(r'[0-9]{1,4}',value) or not 1<=int(value)<=MAX_FETCH_COUNT:
        raise ValueError(f'Укажи целое число от 1 до {MAX_FETCH_COUNT}.')
    return int(value)


def order_settings(mode:str,data:dict)->dict:
    options=order_task_options(data.get('options'),mode=mode)
    if mode=='usernames':
        return username_scan_settings(options)
    if mode!='fetch':
        return options
    options=options.copy()
    count=data.get('fetch_count')
    options.update(fetchCount=count if type(count) is int and 1<=count<=MAX_FETCH_COUNT else 100,collectAll=False,
                   includeReplies=bool(data.get('fetch_replies',False)))
    return options


def username_scan_settings(options: dict) -> dict:
    return {**options, 'fetchCount': options.get('fetchCount') or 100, 'collectAll': False, 'includeReplies': True}


def validate_comment_links(items:list[str],maximum:int=300)->list[str]:
    if not isinstance(items,list) or not 1<=len(items)<=maximum:
        raise ValueError(f'Нужно от 1 до {maximum} ссылок на комментарии.')
    for x in items:
        if not isinstance(x,str) or len(x)>700:
            raise ValueError('Ссылка на комментарий должна быть строкой до 700 символов.')
        if COMMENT_IDS.fullmatch(x) or is_tiktok_url(x):continue
        parts=x.rsplit(maxsplit=1)
        if len(parts)==2 and VALID_LONG_ID.fullmatch(parts[1]) and is_tiktok_url(parts[0]):continue
        raise ValueError('Используй ссылки TikTok или пары числовых ID видео и комментария.')
    return list(dict.fromkeys(items))


def parse_comment_links(text:str,maximum:int=300)->list[str]:
    return validate_comment_links(limited_lines(text,maximum,700),maximum)


def check_comment_url(link:str,index:int)->None:
    if COMMENT_IDS.fullmatch(link):return
    parts=link.rsplit(maxsplit=1)
    url=urlsplit(parts[0])
    if is_profile_or_home(parts[0]):
        raise ValueError(f'Строка {index}. Нужна ссылка на комментарий, получена ссылка на профиль или главную страницу.')
    if len(parts)==2:return
    query=parse_qs(url.query,keep_blank_values=True)
    ids=[value for key in ('comment_id','cid','reply_id') for value in query.get(key,())]
    if ids and any(not VALID_LONG_ID.fullmatch(value) for value in ids):
        raise ValueError(f'Строка {index}. Проверь ID комментария в ссылке.')
    if not ids and re.search(r'/(?:video|photo)/[0-9]+/?$',url.path):
        raise ValueError(f'Строка {index}. Нужна ссылка на комментарий или ссылка на видео с отдельным ID комментария.')


def validate_like_links(items:list[str])->list[str]:
    targets=[]
    validate_comment_links(items)
    for index,link in enumerate(items,1):
        check_comment_url(link,index)
        if COMMENT_IDS.fullmatch(link):
            targets.append(':'.join(re.findall(r'[0-9]+',link)))
            continue
        parts=link.rsplit(maxsplit=1)
        url=urlsplit(parts[0])
        if len(parts)==2:
            video=VIDEO_ID.search(url.path)
            targets.append(f'{video.group(1)}:{parts[1]}' if video else link)
            continue
        targets.append(link)
    return list(dict.fromkeys(targets))


def video_target(target:str)->str:
    match=VIDEO_ID.search(urlsplit(target).path)
    return match.group(1) if match else target


def distinct_reply_links(links:list[str])->list[str]:
    return list(dict.fromkeys(':'.join(re.findall(r'[0-9]+',link)) if COMMENT_IDS.fullmatch(link)
                              else link for link in links))


def validate_reply_links(lines:list[str])->list[str]:
    if not isinstance(lines,list) or len(lines)>MAX_REPLY_INPUT_LINES:
        raise ValueError('Во входном списке допускается до 3000 строк, включая пустые.')
    links=[]
    for index,line in enumerate(lines,1):
        if not isinstance(line,str) or len(line)>MAX_REPLY_LINK_LENGTH or len(line.splitlines())>1:
            raise ValueError(f'Строка {index}: нужна одна ссылка или пара ID длиной до 2048 символов.')
        value=line.strip()
        if not value:
            continue
        parts=value.rsplit(maxsplit=1)
        if not (COMMENT_IDS.fullmatch(value) or is_tiktok_url(value)
                or (len(parts)==2 and VALID_LONG_ID.fullmatch(parts[1]) and is_tiktok_url(parts[0]))):
            raise ValueError(f'Строка {index}: укажи ссылку TikTok или пару ID видео и комментария.')
        check_comment_url(value,index)
        links.append(value)
    if not 1<=len(links)<=MAX_REPLY_LINKS:
        raise ValueError('Укажи от 1 до 300 непустых строк. Повторы тоже входят в лимит ввода.')
    return links


def parse_feedwarm(text:str)->dict:
    try: value=json.loads(text)
    except json.JSONDecodeError:raise ValueError('Нужен JSON с параметрами поиска и прогрева.') from None
    return validate_feedwarm(value)


def validate_feedwarm(value:dict,*,account_count:int|None=None)->dict:
    if not isinstance(value,dict):raise ValueError('Нужен JSON-объект.')
    schema=load_spec()['components']['schemas']['FeedWarmStart']
    unknown=set(value)-set(schema['properties'])
    if unknown:raise ValueError('Неизвестные параметры FeedWarm: '+', '.join(sorted(map(str,unknown))))
    for key in ('keywords','hashtags','sampleLinks','topics'):
        v=value.get(key,[])
        if not isinstance(v,list) or len(v)>100 or any(not isinstance(x,str) or len(x)>500 for x in v):
            raise ValueError(key+': требуется список строк')
    if len(json.dumps(value))>10000:raise ValueError('Слишком большой JSON')
    if not valid_body(schema,value):raise ValueError('Поля feedWarm имеют неверный тип.')
    if any(not is_tiktok_url(link) for link in value.get('sampleLinks',[])):
        raise ValueError('sampleLinks принимает только ссылки TikTok.')
    for key,maximum in FEEDWARM_LIMITS.items():
        if key in value and (type(value[key]) is not int or not 0<=value[key]<=maximum):
            raise ValueError(f'Лимит бота для {key} — от 0 до {maximum}.')
    if account_count is not None and value.get('accounts',0)>account_count:
        raise ValueError(f'Для поиска доступно {account_count} назначенных аккаунтов.')
    return value


def video_search_terms(settings: dict) -> list[str]:
    if not isinstance(settings, dict):
        return []
    terms = []
    for field in ('topics', 'keywords', 'hashtags'):
        values = settings.get(field)
        if isinstance(values, list):
            terms.extend(value.strip() for value in values if isinstance(value, str) and value.strip())
    return list(dict.fromkeys(terms))


def edit_video_search_terms(text: str, current: dict | None = None) -> dict:
    if text.lstrip().startswith(('{', '[', '"')):
        raise ValueError('Напиши тему поиска обычным текстом.')
    settings = {key: value for key, value in (current or {}).items() if key not in ('keywords', 'hashtags')}
    return {**settings, 'topics': list(dict.fromkeys(limited_lines(text, 20, 100))),
            'topTag': True, 'phraseSearch': True}


def video_search_settings(value: dict, *, account_count: int | None = None) -> dict:
    if not isinstance(value, dict):
        raise ValueError('Укажи тему поиска видео.')
    settings = validate_feedwarm({**value, 'comment': False, 'like': False, 'dryRun': True,
                                  'search': True, 'noFeed': True}, account_count=account_count)
    if not video_search_terms(settings):
        raise ValueError('Укажи хотя бы одну тему поиска видео.')
    return settings


class ReplyLinkResolutionError(ValueError):
    def __init__(self, lines:list[int], diagnostics:list[dict]|None=None):
        self.lines=lines
        self.diagnostics=diagnostics or []
        super().__init__('Не удалось проверить ссылки. Ошибки в непустых строках: '+', '.join(map(str,lines[:10])))


async def resolve_reply_targets(api,links:list[str])->list[str]:
    result=await api.call('POST','/v1/tasks/reply-links/resolve',payload={'links':links})
    items=result.get('items')
    if not isinstance(items,list) or len(items)!=len(links) or any(not isinstance(item,dict) for item in items):
        raise ApiError('invalid_response')
    numbered = any('line' in item for item in items)
    by_line = {}
    for index, item in enumerate(items, 1):
        line = item.get('line') if numbered else index
        if type(line) is not int or not 1 <= line <= len(links) or line in by_line:
            raise ApiError('invalid_response')
        if 'input' in item and item['input'] != links[line - 1]:
            raise ApiError('invalid_response')
        by_line[line] = item
    errors=[]
    diagnostics=[]
    resolved=[]
    for line in range(1, len(links) + 1):
        item = by_line[line]
        if item.get('error'):
            errors.append(line)
            if len(diagnostics)<10:
                code=diagnostic_value(item.get('error'),80)
                message=diagnostic_value(item.get('message'),200)
                if code or message:diagnostics.append({'line':line,'code':code,'message':message})
            continue
        if 'duplicate' in item and type(item['duplicate']) is not bool:
            raise ApiError('invalid_response')
        if item.get('duplicate') is True:
            continue
        value=item.get('value')
        if not isinstance(value,str) or not COMMENT_IDS.fullmatch(value.strip()):
            raise ApiError('invalid_response')
        resolved.append(':'.join(re.findall(r'[0-9]+',value)))
    if errors:
        raise ReplyLinkResolutionError(errors,diagnostics)
    if type(result.get('failed',0)) is not int or result.get('failed'):
        raise ApiError('invalid_response')
    if not resolved:
        raise ApiError('invalid_response')
    return list(dict.fromkeys(resolved))


def is_collection_reply(payload: dict) -> bool:
    return (isinstance(payload.get('sourceJob'), str) and payload.get('replySourceMode') in (None, 'all')
            and isinstance(payload.get('targetIds'), list) and bool(payload['targetIds']))


def valid_collection_targets(targets:object)->bool:
    return (isinstance(targets,list) and 1<=len(targets)<=MAX_COLLECTED_REPLY_TARGETS
            and all(isinstance(target,str) and VALID_LONG_ID.fullmatch(target) for target in targets)
            and len(set(targets))==len(targets))


def validate_comment_targets(items:object)->list[dict]:
    if not isinstance(items,list) or len(items)>COLLECTED_TARGETS_LIMIT:
        raise ApiError('invalid_response')
    targets={}
    for item in items:
        if not isinstance(item,dict):raise ApiError('invalid_response')
        video,comment,parent=(item.get(key) for key in ('videoId','commentId','parentId'))
        if (not all(isinstance(value,str) and VALID_LONG_ID.fullmatch(value) for value in (video,comment))
                or (parent not in (None,'') and (not isinstance(parent,str) or not VALID_LONG_ID.fullmatch(parent)))):
            raise ApiError('invalid_response')
        target={'videoId':video,'commentId':comment}
        if parent:target['parentId']=parent
        targets[video,comment,parent or '']=target
    return list(targets.values())


async def read_collected_targets(api,source_id:str,view:str,sort:str)->tuple[list[dict],bool]:
    if not VALID_ID.fullmatch(source_id):raise ApiError('invalid_response')
    result=await api.call('GET',f'/v1/tasks/{source_id}/collected/targets',params={'view':view,'sort':sort})
    items,total,truncated=result.get('items'),result.get('total'),result.get('truncated',False)
    if (not isinstance(items,list) or type(total) is not int or total<len(items) or type(truncated) is not bool):
        raise ApiError('invalid_response')
    targets=validate_comment_targets(items)
    if (view=='comments' and any(item.get('parentId') for item in targets)
            or view=='replies' and any(not item.get('parentId') for item in targets)):
        raise ApiError('invalid_response')
    return targets,truncated or total>len(items)


async def collected_root_targets(api, source_id:str, count:int)->list[str]|None:
    try:
        items,truncated=await read_collected_targets(api,source_id,'comments','tiktok')
    except ApiError as exc:
        if exc.status in (404,405,501) or exc.code=='invalid_response':
            return None
        raise
    targets=list(dict.fromkeys(item['commentId'] for item in items if not item.get('parentId')))
    return None if truncated and len(targets)<count else targets[:count]


async def collected_reply_targets(api, source_id: str, count: int, *, previous: list[str] | None = None) -> list[str]:
    """Select root CIDs, optionally restoring an exact selection from an older draft."""
    if not VALID_ID.fullmatch(source_id) or not 1 <= count <= MAX_COLLECTED_REPLY_TARGETS:
        raise ValueError('Проверь исходный сбор и количество комментариев.')
    if previous is not None and (len(previous) != count or any(not isinstance(x, str) or not x for x in previous)):
        raise ValueError('Не удалось восстановить выбранные комментарии. Открой исходный сбор.')
    if previous is None and count<=COLLECTED_TARGETS_LIMIT:
        selected=await collected_root_targets(api,source_id,count)
        if selected is not None:
            return selected
    remaining = set(previous or [])
    matched = {}
    targets = {}
    seen_pages = set()
    offset = 0
    while True:
        for attempt in range(2):
            try:
                page = await api.call('GET', '/v1/tasks/' + source_id + '/entries',
                                      params={'kind': 'comment', 'offset': offset, 'limit': 100})
                break
            except ApiError as exc:
                if exc.status!=429 or attempt or exc.retry_after>60:
                    raise
                await asyncio.sleep(max(1,exc.retry_after))
        items = page.get('items')
        more = page.get('more')
        if (not isinstance(items,list) or len(items)>100 or type(more) is not bool
                or (more and not items) or page.get('offset',offset)!=offset):
            raise ApiError('invalid_response')
        signature=tuple(str(item.get('entryId') or item.get('cid') or '') for item in items if isinstance(item,dict))
        if signature in seen_pages or (more and not signature):
            raise ApiError('invalid_response')
        seen_pages.add(signature)
        for item in items:
            if not isinstance(item,dict) or item.get('kind')!='comment' or item.get('replyId'):
                continue
            video, comment = item.get('awemeId'), item.get('cid')
            if not isinstance(comment,str) or not VALID_LONG_ID.fullmatch(comment):
                continue
            if previous is None:
                targets[comment] = None
                if len(targets) >= count:
                    return list(targets)
            else:
                for key in (item.get('entryId'),comment,f'{video}:{comment}'):
                    if isinstance(key,str) and key in remaining:
                        matched[key] = comment
                        remaining.remove(key)
                if not remaining:
                    return list(dict.fromkeys(matched[key] for key in previous))
        if not more:
            break
        offset += len(items)
    if previous is not None:
        raise ValueError('Не удалось восстановить все выбранные комментарии. Открой исходный сбор.')
    return list(targets)


async def resolve_payload_targets(api,payload:dict)->dict:
    """Resolve targets only in the worker, before freezing any launch request."""
    result=dict(payload)
    if payload.get('awemeIds'):
        ids=[]
        for target in validate_targets(payload['awemeIds']):
            value=video_target(target)
            video_id=value if VALID_LONG_ID.fullmatch(value) else await api.resolve(value)
            if not isinstance(video_id,str) or not VALID_LONG_ID.fullmatch(video_id):
                raise ValueError('Не удалось определить видео по ссылке.')
            if video_id not in ids:ids.append(video_id)
        result['awemeIds']=ids
    if payload.get('sourceJob') and 'replyLinks' in payload:
        raise ValueError('Выбери исходный сбор или ссылки на комментарии.')
    if 'targetIds' in payload:
        if not payload.get('sourceJob'):
            raise ValueError('Для выбранных комментариев нужен исходный сбор.')
        if payload.get('replySourceMode') is None and not valid_collection_targets(payload['targetIds']):
            raise ValueError('Укажи от 1 до 100 000 ID комментариев из сбора.')
    if 'replyLinks' in payload:
        links = validate_reply_links(payload['replyLinks'])
        if all(COMMENT_IDS.fullmatch(link) for link in links):
            result['replyLinks'] = distinct_reply_links(links)
        else:
            result['replyLinks'] = await resolve_reply_targets(api,links)
        # The API takes one ceiling for all videos. Count distinct, resolved
        # comment IDs per video, preserving any lower limit already confirmed.
        settings=result.get('settings') or {}
        per_comment=settings.get('repliesPerComment')
        ceiling=settings.get('repliesPerVideo')
        if type(per_comment) is int and type(ceiling) is int:
            per_video=Counter(pair.split(':',1)[0] for pair in result['replyLinks'])
            result['settings']={**settings,'repliesPerVideo':min(ceiling,max(per_video.values())*per_comment)}
    if 'likeLinks' in payload:
        result['likeLinks']=validate_like_links(payload['likeLinks'])
    if 'commentTargets' in payload:
        if payload.get('kind')!='commentlike' or 'likeLinks' in payload or not payload['commentTargets']:
            raise ValueError('Для лайков выбери цели сбора или ссылки на комментарии.')
        result['commentTargets']=validate_comment_targets(payload['commentTargets'])
    return result


async def build_payload(api,mode:str,data:dict,account_ids:list[str],*,defer_resolution:bool=False)->dict:
    if mode not in MODES:raise ValueError('Неизвестный вид задачи')
    if not account_ids:raise ValueError('Нет назначенных аккаунтов')
    options=order_settings(mode,data)
    assets={'accountIds':account_ids}
    submitted_targets={}
    payload={'kind':MODE_KIND[mode],'name':data['name'],'assets':assets,
             **task_photo_fields(mode,data)}
    if mode in ('publish','reply_links','keyword_reply'):
        from .order_form import publication_blocks
        comments,replies=publication_blocks(mode,data)
        assets['replyTexts']=(data.get('replies') or []) if replies and options.get('repliesPerComment')!=0 else []
        if mode=='publish':
            assets['commentTexts']=(data.get('comments') or []) if comments else []
            if not assets['commentTexts'] and not assets['replyTexts'] and not data.get('order_photos'):
                raise ValueError('Нужны комментарии или ответы.')
        elif not assets['replyTexts'] and not data.get('order_photos'):
            raise ValueError('Добавь тексты ответов.')
    if photos:=data.get('order_photos'):
        payload.update(orderPhotos=photos,usePhoto=True,disableCommentPhotos='comments' not in photos,
                       disableReplyPhotos='replies' not in photos)
    if mode in ('publish','fetch','usernames','keyword_reply'):
        if mode=='keyword_reply' and not data.get('videos'):
            raise ValueError('Добавь видео, под которыми нужно искать комментарии по фразам.')
        ids=[]
        targets = (validate_username_targets if mode=='usernames' else validate_targets)(data.get('videos'))
        for t in targets:
            value=video_target(t)
            vid=value if VALID_LONG_ID.fullmatch(value) or defer_resolution else await api.resolve(value)
            if vid not in ids:ids.append(vid)
        payload['awemeIds']=ids
        submitted_targets['awemeIds']=targets
    if mode=='reply_links':
        links=validate_reply_links(data['reply_links'])
        payload['replyLinks']=links if defer_resolution else await resolve_reply_targets(api,links)
        submitted_targets['replyLinks']=links
    if mode=='commentlike':
        likes=data['likes']
        if type(likes) is not int or not 1<=likes<=100:raise ValueError('Укажи 1–100 лайков.')
        if data['like_links'] and isinstance(data['like_links'][0],dict):
            payload['commentTargets']=validate_comment_targets(data['like_links'])
        else:
            payload['likeLinks']=validate_like_links(data['like_links'])
            submitted_targets['likeLinks']=data.get('like_links_input') or data['like_links']
        payload['likesPerComment']=likes
    if mode=='keyword_reply':
        keywords=data.get('keywords')
        if not isinstance(keywords,list) or not keywords or any(
                not isinstance(word,str) or not word.strip() for word in keywords):
            raise ValueError('Добавь ключевые фразы для ответов.')
        options={**options,'fetchKeywords':keywords}
        validate_task_options(options)
    if mode=='fetch':
        options['fetchKeywords']=data.get('fetch_keywords') or []
    if mode=='feedwarm':payload['feedWarm']=video_search_settings(data.get('warm_json'),account_count=len(account_ids))
    options.update(delaySeconds=DEFAULT_ACCOUNT_DELAY,uniqueText=False)
    payload['settings']=options
    submitted_targets={key:values for key,values in submitted_targets.items() if values!=payload[key]}
    if defer_resolution and submitted_targets:
        payload['submittedTargets']=submitted_targets
    # Texts are sent verbatim; AI rewriting is disabled by the order policy.
    return payload
