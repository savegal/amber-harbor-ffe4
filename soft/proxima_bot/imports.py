"""Import account files and bind only IDs confirmed by the provider."""
from __future__ import annotations

import asyncio
import gzip
import io
import json
import math
import re
import tarfile
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from hashlib import sha256
from pathlib import PurePosixPath
from zipfile import BadZipFile, ZipFile

from jsonschema import Draft202012Validator

from .accounts import session_state
from .api import ACCOUNT_PAGE_SIZE, ApiError, ImportResponseTimeout, Tokora
from .db import MAX_USER_ID, Store
from .operations import VALID_ID, load_spec
from .provider_alerts import request_diagnostic
from .proxy_traffic import member_account_proxies, personal_binding_ready, tokora_account_ready


MAX_UNPACKED_BYTES = 20 * 1024 * 1024
MAX_ACCOUNT_FILE_BYTES = 10 * 1024 * 1024
MAX_ARCHIVE_FILES = 2000
ACCOUNT_FILE_SUFFIXES = {'.json', '.txt', '.zip', '.tar', '.gz', '.gzip'}


def _json_accounts(text:str)->list[dict]:
    value=json.loads(text)
    if isinstance(value,dict) and 'accounts' in value:
        value=value['accounts']
        if not isinstance(value,list):raise ValueError('Поле accounts должно быть массивом.')
    elif isinstance(value,dict):
        value=[value]
    elif isinstance(value,list) and value and all(
            isinstance(cookie,dict) and 'name' in cookie and 'value' in cookie for cookie in value):
        value=[value]
    if not isinstance(value,list):raise ValueError('Нужен JSON с аккаунтами или cookies.')
    return [{'cookies':entry} if isinstance(entry,list) else entry for entry in value]


def _text_accounts(text:str)->list[dict]:
    lines=[line.strip(' ') for line in text.splitlines()
           if line.strip() and (not line.lstrip().startswith('#') or line.lstrip().startswith('#HttpOnly_'))]
    if any('\t' in line for line in lines):
        cookies=[]
        for line in lines:
            fields=line.split('\t',6)
            if len(fields)!=7:raise ValueError('Некорректная строка Netscape cookies.txt.')
            domain,subdomains,path,secure,expires,name,value=fields
            if (subdomains not in ('TRUE','FALSE') or secure not in ('TRUE','FALSE')
                    or not expires.isascii() or not expires.isdecimal()):
                raise ValueError('Некорректный формат Netscape cookies.txt.')
            cookies.append({'domain':domain.removeprefix('#HttpOnly_'),'path':path,'hostOnly':subdomains=='FALSE',
                            'secure':secure=='TRUE','httpOnly':domain.startswith('#HttpOnly_'),
                            'expirationDate':int(expires),'name':name,'value':value})
        return [{'cookies':cookies}]
    accounts=[]
    for line in lines:
        if line.lower().startswith('cookie:'):line=line[7:].strip()
        cookies=[]
        for item in line.rstrip(';').split(';'):
            name,separator,value=item.strip().partition('=')
            if not separator or not name.strip():raise ValueError('В TXT нужна одна строка Cookie на аккаунт.')
            cookies.append({'name':name.strip(),'value':value.strip()})
        accounts.append({'cookies':cookies})
    return accounts


def _plain_accounts(content:bytes,suffix:str)->list[dict]:
    text=content.decode('utf-8-sig')
    if suffix!='.json' and not text.lstrip().startswith(('[','{')):
        return _text_accounts(text)
    try:return _json_accounts(text)
    except json.JSONDecodeError:
        accounts=[]
        for number,line in enumerate(text.splitlines(),1):
            if not line.strip():continue
            try:entries=_json_accounts(line)
            except (json.JSONDecodeError,ValueError):
                raise ValueError(f'Не удалось прочитать JSON в строке {number}.') from None
            if len(entries)!=1:raise ValueError(f'В строке {number} должен быть один аккаунт.')
            accounts.extend(entries)
        return accounts


def _tar_accounts(content: bytes) -> list[dict]:
    accounts = []
    size = files = 0
    with tarfile.open(fileobj=io.BytesIO(content), mode='r:') as archive:
        for member in archive:
            if member.isdir():
                continue
            extension = PurePosixPath(member.name).suffix.lower()
            if not member.isfile() or extension not in ('.json','.txt'):
                raise ValueError('TAR должен содержать обычные JSON и TXT файлы.')
            size += member.size
            files += 1
            if size>MAX_UNPACKED_BYTES or files>MAX_ARCHIVE_FILES:
                raise ValueError('Архив превышает допустимый объём или число файлов.')
            with archive.extractfile(member) as file:
                accounts.extend(_plain_accounts(file.read(), extension))
    return accounts


def parse_account_file(content:bytes,suffix:str)->list[dict]:
    """Validate the complete file before sending the first account."""
    try:
        if suffix=='.zip':
            accounts=[]
            with ZipFile(io.BytesIO(content)) as archive:
                files=[item for item in archive.infolist() if not item.is_dir()]
                if len(files)>MAX_ARCHIVE_FILES or sum(item.file_size for item in files)>MAX_UNPACKED_BYTES:
                    raise ValueError('Архив превышает допустимый объём или число файлов.')
                for item in files:
                    extension=PurePosixPath(item.filename).suffix.lower()
                    if extension not in ('.json','.txt'):
                        raise ValueError('Для назначения ZIP должен содержать только JSON и TXT.')
                    accounts.extend(_plain_accounts(archive.read(item),extension))
        elif suffix == '.tar':
            accounts = _tar_accounts(content)
        elif suffix in ('.gz','.gzip'):
            with gzip.GzipFile(fileobj=io.BytesIO(content)) as stream:
                data = stream.read(MAX_UNPACKED_BYTES+1)
            if len(data)>MAX_UNPACKED_BYTES:
                raise ValueError('Распакованное содержимое превышает 20 МиБ.')
            try:
                accounts = _tar_accounts(data)
            except tarfile.ReadError:
                accounts = _plain_accounts(data,'.txt')
        elif suffix in ('.json','.txt'):
            accounts=_plain_accounts(content,suffix)
        else:
            raise ValueError('Используй JSON, TXT, ZIP, TAR или GZIP.')
    except (BadZipFile,RuntimeError,NotImplementedError,UnicodeError,json.JSONDecodeError,
            tarfile.TarError,EOFError,OSError):
        raise ValueError('Файл не удалось прочитать. Проверь формат и кодировку UTF-8.') from None
    components=load_spec()['components']
    schema=components['schemas']['AccountImport']
    validator=Draft202012Validator({**schema,'components':components})
    if not accounts:raise ValueError('Файл не содержит аккаунтов.')
    for number,entry in enumerate(accounts,1):
        cookies=entry.get('cookies') if isinstance(entry,dict) else None
        if not isinstance(cookies,list) or not cookies:
            raise ValueError(f'Некорректные cookies у записи №{number}.')
        for cookie in cookies:
            expires=cookie.get('expirationDate') if isinstance(cookie,dict) else None
            if isinstance(expires,float) and math.isfinite(expires):cookie['expirationDate']=int(expires)
        if not validator.is_valid(entry):
            raise ValueError(f'Некорректные cookies у записи №{number}.')
        if 'proxy' in entry and 'proxyId' in entry:
            raise ValueError(f'У записи №{number} укажи один способ привязки прокси.')
        accounts[number-1] = {key:value for key,value in entry.items() if key in schema['properties']
                              and key not in ('mode','folderGuard','proxySource')}
    return accounts


MAX_IMPORT_CONCURRENCY = 8
MAX_IMPORT_RETRY_AFTER = 300
_FATAL_CODES = ('missing_proxies', 'plan_account_limit', 'isolation_unavailable', 'isolation_proxy_required')
_STOP_MESSAGES = {
    'missing_proxies': 'в кабинете нет рабочих прокси',
    'plan_account_limit': 'достигнут лимит аккаунтов кабинета',
    'isolation_unavailable': 'Сервис ещё не поддерживает безопасный импорт в личный пул. Повтори позже.',
    'isolation_proxy_required': 'Для безопасного импорта нужен подтверждённый источник прокси.',
}


@dataclass
class ImportSummary:
    total:int
    attempted:int=0
    assigned:int=0
    pending:int=0
    duplicates:int=0
    conflicts:int=0
    rejected:int=0
    unverified:int=0
    created:int=0
    updated:int=0
    uncertain:int=0
    isolated_timeout:int=0
    retry_at:int=0
    stopped:str=''
    diagnostic:dict=field(default_factory=dict)


class ImportWriteUnconfirmed(ApiError):
    def __init__(self, *, receipt_id: str = '', verification_error: ApiError | None = None):
        super().__init__('import_write_unconfirmed')
        self.receipt_id = receipt_id
        self.verification_error = verification_error


class _ImportPacer:
    """After a 429, drain the current wave and retry one request at a time."""

    def __init__(self, on_wait) -> None:
        self._lock = asyncio.Lock()
        self._limited = False
        self._blocked_until = 0.0
        self._on_wait = on_wait
        self.renew = None

    async def call(self, api: Tokora, method: str, path: str, *, payload: dict | None = None) -> dict:
        return await self.run(lambda: api.call(method,path,payload=payload,retries=0,background=True))

    def defer(self, exc:ApiError, attempt:int) -> None:
        delay=max(1,exc.retry_after)
        if exc.from_provider and exc.code=='upstream_error' and not exc.rate_scope:
            # A throttled gateway may return HTTP 429 with no usable body or
            # Retry-After. Wait long enough for its rolling limit to recover.
            delay=max(delay,min(30 * 2**attempt,120))
        if delay>MAX_IMPORT_RETRY_AFTER:
            raise exc
        self._limited=True
        self._blocked_until=max(self._blocked_until,time.monotonic()+delay)

    async def run(self, request):
        if not self._limited:
            try:
                return await request()
            except ApiError as exc:
                if exc.status!=429:
                    raise
                self.defer(exc,0)
        async with self._lock:
            for attempt in range(6):
                while self._blocked_until:
                    deadline=self._blocked_until
                    delay=math.ceil(deadline-time.monotonic())
                    if delay<=0:
                        self._blocked_until=0.0
                        break
                    if self.renew is not None:
                        self.renew()
                    self._on_wait(delay)
                    try:
                        await asyncio.sleep(delay)
                    finally:
                        self._on_wait(0)
                    if self._blocked_until==deadline:
                        self._blocked_until=0.0
                if self.renew is not None:
                    self.renew()
                try:
                    return await request()
                except ApiError as exc:
                    if exc.status!=429 or attempt==5:
                        raise
                    self.defer(exc,attempt+1)


def _cookie_identity_key(entry: dict) -> bytes:
    # Include the full cookie payload so a session for a different domain or path
    # never inherits the check result. Keep only the digest between batches.
    return sha256(json.dumps(entry['cookies'],sort_keys=True,separators=(',',':')).encode()).digest()


def _is_fatal_import_error(exc: ApiError) -> bool:
    return exc.status in (0, 401, 402, 403, 429) or exc.status >= 500 or exc.code in _FATAL_CODES


async def _precheck_entry(pacer: _ImportPacer, api: Tokora, db: Store, uid: int, entry: dict,
                          *, self_service: bool = False, guarded: bool = False) -> tuple[str, bool | None, str | None, str | None]:
    check = await pacer.call(api, 'POST', '/v1/accounts/import/check', payload={'cookies': entry['cookies']})
    exists, aid = check.get('exists'), check.get('accountId')
    if 'exists' not in check or 'accountId' not in check or (exists is not None and type(exists) is not bool):
        raise ApiError('invalid_response')
    identified_uid = check.get('uid') if isinstance(check.get('uid'), str) else None
    if not identified_uid or not identified_uid.isascii() or not identified_uid.isdecimal():
        identified_uid = None
    if self_service and exists is False:
        if not identified_uid or check.get('hidden') is not False:
            # A hidden existing account is never eligible for a guarded update.
            if not guarded or check.get('hidden') is True:
                return 'unverified', exists, None, None
    if exists is True:
        if not isinstance(aid, str) or not VALID_ID.fullmatch(aid):
            raise ApiError('invalid_response')
        assignee = db.account_assignee(aid)
        if assignee != uid and (self_service or assignee is not None):
            return 'conflicts', exists, aid, identified_uid
    elif aid is not None:
        raise ApiError('invalid_response')
    elif exists is None and (self_service or db.has_other_account_assignees(uid)):
        # Only the new atomic createOnly + strict import can safely handle
        # an unknown UID. Do not relax this check for older/unmanaged imports.
        if not guarded or check.get('hidden') is True:
            return 'unverified', exists, None, None
    return '', exists, aid, identified_uid


async def _write_entry(pacer: _ImportPacer, api: Tokora, entry: dict, *,
                       exists: bool | None = None, aid: str | None = None, self_service: bool = False) -> dict:
    try:
        result = await pacer.call(api, 'POST', '/v1/accounts/import', payload=entry)
    except ApiError as exc:
        if exc.status == 0 or exc.status >= 500:
            raise ImportWriteUnconfirmed() from exc
        raise
    account = result.get('account')
    account_id = account.get('accountId') if isinstance(account, dict) else None
    if (not isinstance(account_id, str) or not VALID_ID.fullmatch(account_id)
            or type(result.get('ready')) is not bool or type(result.get('created')) is not bool
            or (exists is True and (account_id != aid or result['created']))):
        raise ImportWriteUnconfirmed()
    if self_service and (not entry.get('folderId') or
                         ((exists is False or entry.get('mode')=='createOnly') and not result['created'])):
        raise ImportWriteUnconfirmed()
    return result


async def read_import_inventory(api: Tokora, wanted: set[str], *, folder: str = '',
                                pacer: _ImportPacer | None = None) -> tuple[dict[str, dict], int]:
    """Read only the provider's visible list. A direct lookup may include hidden IDs."""
    seen = set()
    found = {}
    total = None
    while True:
        params = {'offset': len(seen), 'limit': ACCOUNT_PAGE_SIZE}
        if folder:
            params['folder'] = folder

        async def read():
            return await api.call('GET', '/v1/accounts', params=params, retries=0, background=True)

        page = await pacer.run(read) if pacer else await read()
        if pacer and pacer.renew:
            pacer.renew()
        items = page.get('accounts') if isinstance(page, dict) else None
        count = page.get('total') if isinstance(page, dict) else None
        if (type(count) is not int or count < 0 or (total is not None and total != count)
                or not isinstance(items, list) or len(items) > ACCOUNT_PAGE_SIZE
                or len(seen) + len(items) > count or (not items and len(seen) < count)):
            raise ApiError('invalid_inventory')
        total = count
        for item in items:
            aid = item.get('accountId') if isinstance(item, dict) else None
            if not isinstance(aid, str) or not VALID_ID.fullmatch(aid) or aid in seen:
                raise ApiError('invalid_inventory')
            seen.add(aid)
            if aid in wanted:
                found[aid] = item
        if len(seen) == total or len(found) == len(wanted):
            return found, total


async def _verify_wave(api, pacer, batch, outcomes, *, self_service, require_tokora):
    # Keep POST receipts separate from the authoritative list. Never replay a write.
    receipts = {i: value['account']['accountId'] for i, (kind, value) in enumerate(outcomes)
                if kind == 'result'}
    if not receipts:
        return
    wanted = set(receipts.values())
    folders = {batch[i][1].get('folderId') for i in receipts}
    folder = (next(iter(folders)) or '') if len(folders) == 1 else ''
    failure = None
    visible = {}
    for attempt in range(2):
        try:
            visible, _ = await read_import_inventory(api, wanted, folder=folder, pacer=pacer)
            failure = None
            if len(visible) == len(wanted):
                break
        except ApiError as exc:
            failure = exc
            if exc.code != 'connection_unavailable' and exc.status < 500:
                break
        except ValueError:
            # A lost reservation after POST must never mark a submitted row as unsent.
            failure = ApiError('import_reservation_lost')
            break
        if not attempt:
            await asyncio.sleep(1)

    for i, aid in receipts.items():
        entry = batch[i][1]
        item = visible.get(aid) if failure is None else None
        result = outcomes[i][1]
        expected = entry.get('folderId')
        error = failure
        if error is None:
            if item is None:
                error = ApiError('import_not_visible')
            elif expected and (item.get('folderId') != expected
                               or result['account'].get('folderId', expected) != expected):
                error = ApiError('import_folder_mismatch')
            elif self_service and (('proxyId' in entry and not personal_binding_ready(item, {entry['proxyId']}))
                                   or (require_tokora and not tokora_account_ready(item))):
                error = ApiError('import_proxy_mismatch')
        if error is not None:
            outcomes[i] = ('err', ImportWriteUnconfirmed(receipt_id=aid, verification_error=error))
        else:
            outcomes[i] = ('result', {**result, 'account': item})


def _commit_account_result(db: Store, uid: int, summary: ImportSummary, seen: set[str], result: dict, *,
                           allowed: Callable[[], bool] | None,
                           on_assignment: Callable[[str, bool], None] | None) -> tuple[str, dict]:
    account = result.get('account')
    aid = account.get('accountId') if isinstance(account, dict) else None
    if not isinstance(aid, str) or not VALID_ID.fullmatch(aid):
        summary.rejected += 1
        return 'rejected', {}
    if aid in seen:
        summary.duplicates += 1
        return 'duplicates', {}
    seen.add(aid)
    if allowed and not allowed():
        raise ImportWriteUnconfirmed()
    try:
        assigned = db.assign(uid, aid, allow_transfer=False)
    except ValueError as exc:
        raise ImportWriteUnconfirmed() from exc
    if not assigned:
        raise ImportWriteUnconfirmed()
    ready = result.get('ready') is True
    outcome = 'assigned' if ready else 'pending'
    profile = account.get('profile')
    username = profile.get('username') if isinstance(profile, dict) else None
    status = session_state(account)
    detail = {
        'id': aid,
        'created': result['created'],
        'status': status if status != 'unknown' else '',
        'username': (username if isinstance(username, str) and username.isascii()
                     and 1 <= len(username) <= 32 and username.replace('_', 'a').replace('.', 'a').isalnum() else ''),
    }
    summary.assigned += 1
    if result['created']:
        summary.created += 1
    else:
        summary.updated += 1
    if not ready:
        summary.pending += 1
    if on_assignment:
        on_assignment(aid, ready)
    return outcome, detail


def _record_api_failure(summary: ImportSummary, exc: ApiError) -> tuple[str, dict, bool]:
    if isinstance(exc, ImportWriteUnconfirmed):
        summary.uncertain += 1
        summary.stopped = 'Сервис не подтвердил зачисление аккаунта. Для сверки обратись к владельцу.'
        actual = exc.verification_error or (exc.__cause__ if isinstance(exc.__cause__, ApiError) else exc)
        summary.diagnostic = request_diagnostic(actual)
        detail = {'error': exc.code, 'diagnostic': summary.diagnostic}
        if exc.receipt_id:
            detail['receipt_id'] = exc.receipt_id
            summary.stopped = ('Список аккаунтов не подтвердил результат импорта. Для сверки открой отчёт. '
                               'Повторно загружать эти записи пока не нужно.')
        return 'uncertain', detail, True
    code = 'rate_limited' if exc.status==429 else exc.code
    detail = {
        'error': (code if isinstance(code, str) and code.isascii() and 1 <= len(code) <= 64
                  and code.replace('_', 'a').isalnum() else 'invalid_response'),
        'diagnostic': request_diagnostic(exc),
    }
    if exc.status==409 and code in ('account_exists','account_folder_conflict'):
        summary.conflicts += 1
        return 'conflicts',detail,False
    if exc.status==422 and code=='uid_unresolved':
        summary.unverified += 1
        return 'unverified',detail,False
    fatal = _is_fatal_import_error(exc)
    if fatal:
        summary.stopped = ('Сервис ограничил число запросов. Оставшиеся записи можно загрузить позже.'
                           if exc.status==429 else _STOP_MESSAGES.get(code) or 'Импорт временно недоступен. Обратись к владельцу.')
        summary.diagnostic = detail['diagnostic']
    if exc.status==429:
        return 'unprocessed',detail,True
    summary.rejected += 1
    return 'rejected', detail, fatal


async def import_and_assign(api:Tokora,db:Store,uid:int,accounts:list[dict],*,
                            on_progress:Callable[[ImportSummary],None]|None=None,
                            on_assignment:Callable[[str,bool],None]|None=None,
                            on_entry:Callable[[int,str,dict],None]|None=None,
                            on_write:Callable[[list[int]],None]|None=None,
                            should_stop:Callable[[],bool]|None=None,
                            self_service:bool=False,allowed:Callable[[],bool]|None=None,
                            concurrency:int=1)->ImportSummary:
    if not 0<uid<=MAX_USER_ID:raise ValueError('Некорректный Telegram ID.')
    summary=ImportSummary(len(accounts))
    seen:set[str]=set()
    seen_cookies:set[bytes]=set()
    def wait_progress(delay):
        summary.retry_at=int(time.time())+delay if delay else 0
        if on_progress:
            on_progress(summary)
    pacer=_ImportPacer(wait_progress)
    batch_size=max(1,min(concurrency,MAX_IMPORT_CONCURRENCY))
    guarded = self_service and bool(getattr(db,'owned_proxies_only',False) or getattr(db,'paid_tokora_only',False))
    # Never trust a folder or protection mode from the uploaded file.
    if guarded and any(not isinstance(entry.get('folderId'),str) or
                       not re.fullmatch(r'[0-9a-f]{8}',entry['folderId']) for entry in accounts):
        summary.stopped='Не подтверждена личная папка для безопасного импорта.'
        return summary

    # Retain only an in-memory identifier for a timeout. Never replay its POST.
    isolated_uid = None
    start = 0
    while start < len(accounts):
        if should_stop and should_stop():
            summary.stopped='Остановлено пользователем' if self_service else 'остановлено владельцем'
            break
        batch=list(enumerate(accounts[start:start+batch_size],start+1))
        start += len(batch)
        signatures=[_cookie_identity_key(entry) for _,entry in batch]
        checked_uids = {}
        # outcomes[idx] -> (kind, value): ('skip', outcome) | ('result', dict) | ('err', exc) | ('unstarted', None)
        outcomes:list[tuple[str,object]]=[('unstarted',None)]*len(batch)
        aborted_value_error:ValueError|None=None
        try:
            with db.account_action(None,user_id=uid) as renew:
                pacer.renew=renew
                if allowed and not allowed():
                    raise ValueError('Доступ или пул аккаунтов изменился. Открой импорт заново.')
                if db.account_check_pending():
                    raise ValueError('Дождись окончания общей проверки аккаунтов.')
                skip_precheck=(not isolated_uid and not self_service and getattr(db,'owner_id',None)==uid
                               and not db.has_other_account_assignees(uid))
                check_meta:list[tuple[bool|None,str|None]]=[(None,None)]*len(batch)
                write_indices:list[int]=[]
                wave_aids:set[str]=set()
                wave_cookies:set[bytes]=set()
                fatal_check: tuple[int, ApiError] | None = None
                checks={}
                if not skip_precheck:
                    representatives={}
                    for idx,signature in enumerate(signatures):
                        if signature not in seen_cookies:
                            representatives.setdefault(signature,idx)
                    results=await asyncio.gather(*(
                        _precheck_entry(pacer,api,db,uid,batch[idx][1],self_service=self_service,guarded=guarded)
                        for idx in representatives.values()
                    ),return_exceptions=True)
                    checks=dict(zip(representatives,results))
                for idx,signature in enumerate(signatures):
                    if signature in seen_cookies:
                        outcomes[idx]=('skip','duplicates')
                        continue
                    exists,aid=None,None
                    if not skip_precheck:
                        res=checks[signature]
                        if isinstance(res,Exception):
                            if isinstance(res,ApiError):
                                outcomes[idx]=('err',res)
                                if _is_fatal_import_error(res):
                                    fatal_check=(idx,res)
                                    break
                                continue
                            raise res
                        skipped,exists,aid,checked_uid=res
                        checked_uids[idx] = checked_uid
                        if isolated_uid and not skipped:
                            if not checked_uid:
                                skipped = 'unverified'
                            elif checked_uid == isolated_uid:
                                skipped = 'duplicates'
                        if skipped:
                            outcomes[idx]=('skip',skipped)
                            continue
                        if exists is True and (aid in seen or aid in wave_aids):
                            outcomes[idx]=('skip','duplicates')
                            continue
                    if signature in wave_cookies:
                        outcomes[idx]=('skip','duplicates')
                        continue
                    if aid:wave_aids.add(aid)
                    wave_cookies.add(signature)
                    check_meta[idx]=(exists,aid)
                    write_indices.append(idx)

                if write_indices and fatal_check is None:
                    require_tokora=False
                    if self_service:
                        try:
                            importing_new=any(check_meta[idx][0] is not True for idx in write_indices)
                            ready,existing=await pacer.run(lambda:member_account_proxies(
                                api,db,uid,wave_aids,importing_new=importing_new))
                        except ApiError as exc:
                            if exc.status==429:
                                summary.stopped='Сервис ограничил число запросов. Оставшиеся записи можно загрузить позже.'
                                summary.diagnostic=request_diagnostic(exc)
                                break
                            raise ValueError('Не удалось проверить прокси. Повтори импорт позже.') from exc
                        require_tokora=not ready and getattr(db,'paid_tokora_only',False)
                        for idx in write_indices:
                            number,entry=batch[idx]
                            entry={k:v for k,v in entry.items() if k not in
                                   ('proxy','proxyId','proxySource','mode','folderGuard')}
                            if ready:
                                previous=existing.get(check_meta[idx][1])
                                entry['proxyId']=previous['proxyId'] if previous else ready[(number-1)%len(ready)]
                            elif require_tokora:
                                entry['proxySource']='tokora'
                            if guarded:
                                if not ready and not require_tokora:
                                    raise ValueError('Для безопасного импорта нужен подтверждённый источник прокси.')
                                entry['folderGuard']='strict'
                                if check_meta[idx][0] is not True:
                                    entry['mode']='createOnly'
                            batch[idx]=(number,entry)
                    if should_stop and should_stop():
                        summary.stopped='Остановлено пользователем' if self_service else 'остановлено владельцем'
                        break
                    if allowed and not allowed():
                        raise ValueError('Доступ или пул аккаунтов изменился. Открой импорт заново.')
                    renew()
                    if on_write:
                        on_write([batch[idx][0] for idx in write_indices])
                    writes=await asyncio.gather(*[
                        _write_entry(pacer,api,batch[idx][1],exists=check_meta[idx][0],aid=check_meta[idx][1],
                                     self_service=self_service)
                        for idx in write_indices
                    ],return_exceptions=True)
                    for idx,res in zip(write_indices,writes):
                        if isinstance(res,Exception):
                            if isinstance(res,ApiError):
                                outcomes[idx]=('err',res)
                            else:
                                outcomes[idx]=('err',ImportWriteUnconfirmed())
                        else:
                            outcomes[idx]=('result',res)
                    await _verify_wave(api,pacer,batch,outcomes,self_service=self_service,
                                       require_tokora=require_tokora)
        except ValueError as exc:
            aborted_value_error=exc

        if aborted_value_error is not None:
            summary.stopped=str(aborted_value_error)
            if on_entry:on_entry(batch[0][0],'stopped',{})
            if on_progress:on_progress(summary)
            break

        if fatal_check is not None:
            fatal_idx, fatal_exc = fatal_check
            for idx in range(fatal_idx):
                kind, val = outcomes[idx]
                if kind == 'skip':
                    summary.attempted += 1
                    outcome = str(val)
                    setattr(summary, outcome, getattr(summary, outcome) + 1)
                    if on_entry:on_entry(batch[idx][0], outcome, {})
                elif kind == 'err':
                    summary.attempted += 1
                    outcome, detail, _ = _record_api_failure(summary, val)
                    if on_entry:on_entry(batch[idx][0], outcome, detail)
            if fatal_exc.status == 0 or fatal_exc.status >= 500:
                # Preflight has no side effects. No POST in this wave was started.
                summary.stopped = 'Не удалось проверить список перед импортом. Записи этой группы не отправлены.'
                summary.diagnostic = request_diagnostic(fatal_exc)
                outcome, detail = 'unprocessed', {'diagnostic': summary.diagnostic}
            else:
                if fatal_exc.status != 429:
                    summary.attempted += 1
                outcome, detail, _ = _record_api_failure(summary, fatal_exc)
            if on_entry:on_entry(batch[fatal_idx][0], outcome, detail)
            if on_progress:on_progress(summary)
            break

        fatal_stop=False
        timeout_idx=None
        assigned_before=summary.assigned
        for idx,(number,_) in enumerate(batch):
            kind,val=outcomes[idx]
            if kind=='unstarted':
                break
            summary.attempted+=1
            outcome,detail=('uncertain' if kind=='result' else 'rejected'),{}
            try:
                if kind=='skip':
                    outcome=str(val)
                    setattr(summary,outcome,getattr(summary,outcome)+1)
                elif kind=='result':
                    outcome,detail=_commit_account_result(
                        db,uid,summary,seen,val,allowed=allowed,on_assignment=on_assignment)
                    if outcome in ('assigned','pending'):
                        seen_cookies.add(signatures[idx])
                elif kind=='err':
                    outcome,detail,fatal=_record_api_failure(summary,val)
                    if outcome=='unprocessed':
                        summary.attempted-=1
                    if fatal:
                        fatal_stop=True
                        if isinstance(val, ImportWriteUnconfirmed) and isinstance(val.__cause__, ImportResponseTimeout):
                            timeout_idx=idx
            except ImportWriteUnconfirmed as exc:
                outcome,detail,fatal=_record_api_failure(summary,exc)
                fatal_stop = fatal_stop or fatal
            finally:
                if on_entry:on_entry(number,outcome,detail)
        # Finish accounting for the entire batch before deciding whether to stop.
        # Only isolate one timed-out POST with a known identity, when the
        # other writes in this wave were confirmed by a fresh inventory read.
        # A second timeout, failed verification or wider outage always stops.
        if (timeout_idx is not None and summary.uncertain == 1 and start < len(accounts)
                and checked_uids.get(timeout_idx) and summary.assigned > assigned_before
                and all(kind != 'err' or i == timeout_idx for i, (kind, _) in enumerate(outcomes))):
            isolated_uid = checked_uids[timeout_idx]
            seen_cookies.add(signatures[timeout_idx])
            if known_id := check_meta[timeout_idx][1]:
                seen.add(known_id)
            summary.isolated_timeout = batch[timeout_idx][0]
            summary.stopped = ''
            batch_size = min(2, batch_size)
            fatal_stop = False
        if on_progress:on_progress(summary)
        if fatal_stop:
            break
    return summary
