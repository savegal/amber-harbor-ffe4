from __future__ import annotations
import asyncio
import json
import logging
import math
import sqlite3
import time
import uuid
from collections.abc import Callable
from typing import TYPE_CHECKING
from urllib.parse import quote
from .accounts import account_counts,account_health_summary,check_status,session_state,summary_from_preflight,valid_task_folder
from .updates import HubUnavailable
from .api import ACCOUNT_FOLDER_ID,ApiError,TASK_STATE_MAP,Tokora,Telegram,read_task_slots,task_finish_pending
from .order_images import upload_order_images, valid_order_images
from .catalog import (TASK_EXECUTION_DEFAULTS, order_task_options, validate_feedwarm, validate_task_options, resolve_payload_targets,
                      is_collection_reply, collected_reply_targets, valid_collection_targets,
                      ReplyLinkResolutionError, video_search_settings,
                      validate_username_targets, username_scan_settings)
from .db import (QUEUED_POOL_CHANGE, RECONCILE_HOLD_CODES, TERMINAL_STATES, UNKNOWN_TASK_POOL, PER_LINK_EXECUTION_SECONDS,
                 Store, now, payload_account_ids, remote_task_name, task_execution_limit_seconds)
from .config import Config, TOKORA_TASK_SLOTS
from .operations import VALID_ID
from .brand import soft_notice
from .presentation import h, keyboard, public_system_text
from .provider_alerts import request_diagnostic
from .proxy_traffic import (assign_personal_proxies, ensure_proxy_workspace_idle, personal_account_has_proxy, personal_proxy_inventory,
                            PROXY_BUDGET_HOLD, PROXY_FINDINGS, personal_binding_ready, proxy_row_status, shared_proxy_remaining,
                            tokora_account_ready, verify_shared_proxy_inventory, verify_tokora_accounts, verify_owned_pinned_accounts)

if TYPE_CHECKING:
    from .flash_lite import ManagedLiteProxies

log=logging.getLogger(__name__)
BUSY={'job_busy','rate_limited'}
UNCERTAIN={'service_unavailable','connection_unavailable','invalid_response'}
AUTH_ERRORS={'subscription_required','api_scope_denied','api_key_invalid'}
RECONCILE_POLL_SECONDS = 30
RECONCILE_PAGE_SIZE = 100
RECONCILE_PAGE_LIMIT = 3
RECONCILE_RETRY_LIMIT = 3
EXECUTION_LIMIT_SECONDS = PER_LINK_EXECUTION_SECONDS
STATUS_RETRY_SECONDS = 30
SHORT_LINK_ATTEMPTS = 3
SHORT_LINK_RETRY_SECONDS = 15
FOLDER_RETRY_SECONDS = 30
ALERT_REPEAT_SECONDS = 1800
ALERT_RETRY_SECONDS = 60
INVALID_TARGET_CODES = {'video_not_resolved','invalid_link','invalid_links','invalid_url',
                        'invalid_reply_link','invalid_reply_links','too_many_reply_links','link_not_resolved'}


def snapshot_state(snapshot: dict, previous: str='running') -> str | None:
    raw_state = snapshot.get('state')
    if not isinstance(raw_state,str) or not raw_state:
        return None
    state = TASK_STATE_MAP.get(raw_state.strip().lower(),previous)
    if task_finish_pending(snapshot):
        return previous if previous in TERMINAL_STATES else 'stopping'
    if previous in TERMINAL_STATES and state not in TERMINAL_STATES:
        return previous
    if state not in TERMINAL_STATES and (previous=='stopping' or snapshot.get('stopRequested') is True):
        return 'stopping'
    return state


def marked_task_name(job: dict) -> str | None:
    try:
        payload = json.loads(job['payload_json'])
    except (TypeError, ValueError):
        return None
    if not isinstance(payload, dict):
        return None
    name = remote_task_name(job['request_id'],job['display_name'])
    if payload.get('requestId')==job['request_id'] and payload.get('name')==name:
        return name
    return None


def matches_reconciliation(job: dict, snapshot: dict) -> bool:
    name = marked_task_name(job)
    upstream_id = snapshot.get('id')
    return bool(name and snapshot.get('name')==name and snapshot.get('kind')==job['kind']
                and isinstance(upstream_id,str) and VALID_ID.fullmatch(upstream_id)
                and (not job['upstream_id'] or job['upstream_id']==upstream_id))


def verified_launch_folder(job: dict, owner_id: int | None = None) -> str | None:
    """Return the persisted launch accountFolder, allowing cabinet scopes only for the owner."""
    try:
        payload = json.loads(job.get('launch_payload_json') or '')
    except (TypeError, ValueError):
        return None
    folder = payload.get('accountFolder') if isinstance(payload,dict) else None
    allow_workspace = owner_id is not None and job.get('user_id') == owner_id
    return folder if valid_task_folder(folder, allow_workspace=allow_workspace) else None


async def proxy_resume_allowed(job,store,api,config,dispatch_allowed=None,member_dispatch_allowed=None):
    """Manual and automatic resume must recheck the same cabinet and frozen launch scope."""
    uid,mode=job['user_id'],job['proxy_mode']
    def allowed():
        return (config.dispatch_enabled and not store.dispatch_paused() and store.is_active(uid,config.owner_id)
                and store.proxy_can_launch(uid,config.owner_id,mode) and (not dispatch_allowed or dispatch_allowed()))
    if not allowed() or job['error_code']=='manual_stop_requested':
        return False
    try:
        if member_dispatch_allowed and not await member_dispatch_allowed(uid):
            return False
        if store.owner_requires_pinned_proxies(uid):
            ids=payload_account_ids(json.loads(job['launch_payload_json'] or '{}'))
            folder=verified_launch_folder(job,config.owner_id)
            if not folder or store.owner_pool_conflict(uid,ids,folder):
                return False
            versions=store.account_action_versions(ids)
            accounts=await api.accounts_in_folder(folder,expected_count=len(ids))
            if set(accounts)!=set(ids):
                return False
            bindings=await verify_owned_pinned_accounts(api,store,uid,ids)
            if (bindings!=store.launch_proxy_bindings(job['task_id'])
                    or store.account_actions_pending(ids) or store.account_check_pending()
                    or store.account_action_versions(ids)!=versions):
                return False
        if mode=='purchased' or store.requires_paid_tokora(uid,mode) or mode=='personal':
            folder=verified_launch_folder(job,config.owner_id)
            if not folder:
                return False
            ids=payload_account_ids(json.loads(job['launch_payload_json']))
            versions=store.account_action_versions(ids)
            accounts=await api.accounts_in_folder(folder,expected_count=len(ids))
            if not ids or set(accounts)!=set(ids):
                return False
            if mode=='personal':
                bindings=store.launch_proxy_bindings(job['task_id'])
                rows,_=await personal_proxy_inventory(api,require_idle=True)
                owned=store.owned_personal_proxies(uid,rows)
                if (not bindings or set(bindings)!=set(ids) or any(
                        row.get('accountId')!=aid or not personal_binding_ready(row,{bindings[aid]})
                        or proxy_row_status(owned.get(bindings[aid],{}))!='valid' for aid,row in accounts.items())):
                    return False
            elif await verify_tokora_accounts(api,ids,accounts=accounts):
                return False
            slots=await read_task_slots(api,background=True)
            if ((slots is not None and slots.blocked_reason not in ('','job_busy'))
                    or store.account_actions_pending(ids) or store.account_check_pending()
                    or store.account_action_versions(ids)!=versions
                    or any(store.account_assignee(aid)!=uid for aid in ids)):
                return False
        return allowed()
    except (ApiError,ValueError,HubUnavailable):
        return False


def remote_only_tasks(active: list[dict], running: list[dict]) -> list[dict]:
    running_ids = {job['upstream_id'] for job in running if job['upstream_id']}
    return [job for job in active if job.get('kind') != 'import' and job['id'] not in running_ids]


class Worker:
    def __init__(self,store:Store,tokora:Tokora,tg:Telegram,config:Config,
                 *, dispatch_allowed: Callable[[], bool] | None = None,
                 member_dispatch_allowed=None,
                 report_task_error: Callable[[str,dict,dict|None],None] | None = None,
                 report_launch_error: Callable[...,None] | None = None,
                 managed_proxies: ManagedLiteProxies | None = None):
        self.store,self.tokora,self.tg,self.config=store,tokora,tg,config
        self.store.owner_id=config.owner_id
        self.dispatch_allowed = dispatch_allowed
        self.member_dispatch_allowed = member_dispatch_allowed
        self.report_task_error = report_task_error
        self.report_launch_error = report_launch_error
        self.managed_proxies = managed_proxies
        self.warned:dict[tuple[str,str],float]={}
        self.next_dispatch_at=0.0
        self.next_reconcile_at=0.0
        self.next_account_check_at=0.0
        self.next_balance_check_at=0.0
        self.status_retry_at: dict[str, float] = {}
        self.proxy_pause_retry_at: dict[str,float] = {}

    def report_finished_task(self, job:dict, state:str, snapshot:dict)->None:
        if self.report_task_error and state in TERMINAL_STATES:
            previous = json.loads(job.get('snapshot_json') or '{}') if job['state'] in TERMINAL_STATES else None
            self.report_task_error(job['task_id'],snapshot,previous)

    async def alert(self, code:str,task_id:str='',detail:str='',*,event_key:str|None=None)->bool:
        timestamp=time.monotonic()
        key = (code, task_id)
        if event_key is None:
            if timestamp-self.warned.get(key,float('-inf'))<ALERT_REPEAT_SECONDS:return False
            self.warned[key]=timestamp
        text='<b>Диагностика</b>\nНужна проверка · <code>'+h(public_system_text(code)[:100])+'</code>'
        headline='Диагностика заказа'
        if code=='reconcile_scope_unknown':
            text+='\n'+h(UNKNOWN_TASK_POOL)
        elif code.startswith('account_folder_mismatch'):
            text+='\nПул трафера в боте не совпадает с папкой в кабинете. Открой /admin → Траферы → Аккаунты → «Собрать личную папку».'
        elif code.startswith('no_active_accounts'):
            text+='\nУ трафера нет активных сессий для запуска заказа.'
        elif code=='proxy_balance_low':
            headline='Заканчивается трафик прокси'
            text='<b>⚠️ Трафик прокси заканчивается</b>\nПроверь остаток общего пакета прокси.'
        elif code=='proxy_balance_exhausted':
            headline='Трафик прокси исчерпан'
            text='<b>⚠️ Трафик прокси исчерпан</b>\nЗаказы на общем пакете прокси требуют пополнения.'
        elif code=='missing_proxies':
            text+='\nНе хватает прокси для запуска. Проверь раздел прокси в /admin.'
        elif code.startswith('binding_'):
            headline='Проверка привязок прокси'
            text='<b>⚠️ '+headline+'</b>'
        if detail:
            text+='\n'+h(public_system_text(detail)[:250])
        if task_id:text+='\nЗаказ: <code>'+h(task_id)+'</code> · /admin'
        outbox = getattr(self, 'notification_outbox', None)
        if outbox is not None:
            route = f"ws:adm-job:{self.notification_workspace}:{task_id}"
            markup = keyboard([("Открыть заказ", route, "primary")]) if task_id else None
            outbox.enqueue(event_key or f"worker:{self.notification_workspace}:{code}:{task_id}:{now() // ALERT_REPEAT_SECONDS}",
                           self.config.owner_id, "operations", headline, text=soft_notice(text),
                           markup=markup, workspace=self.notification_workspace)
            return True
        try:
            await asyncio.wait_for(self.tg.send(self.config.owner_id,soft_notice(text)),timeout=5)
        except Exception:
            if event_key is None:
                self.warned[key]=time.monotonic()-ALERT_REPEAT_SECONDS+ALERT_RETRY_SECONDS
            log.exception('Failed to deliver admin alert')
            return False
        return True

    async def check_proxy_balance(self)->None:
        if (not self.config.dispatch_enabled
                or self.store.personal_proxy_config()['member_id'] is not None
                or (hasattr(self.store,'dispatch_paused') and self.store.dispatch_paused())
                or not hasattr(self.tokora,'call')):
            return
        timestamp=time.monotonic()
        if timestamp<self.next_balance_check_at:
            return
        self.next_balance_check_at=timestamp+600.0
        try:
            data=await self.tokora.call('GET','/v1/proxies/balance',retries=0)
        except Exception:
            return
        if not isinstance(data,dict) or data.get('hasPackage') is not True:
            return
        status=data.get('status')
        remaining=data.get('remainingBytes')
        episode, notified = self.store.proxy_balance_alert_state()
        if status == 'ok':
            # Rearm only after confirmed recovery, not on errors or a partial refill
            # that still leaves the package in a low/exhausted state.
            if episode and type(remaining) is int and remaining > 0:
                self.store.set_proxy_balance_alert_state('')
            return
        if status not in ('low','exhausted'):
            return
        if notified == 'exhausted' or notified == status:
            return
        if not episode:
            episode = uuid.uuid4().hex
            # Persist the episode before sending so outbox retries reuse the same key.
            self.store.set_proxy_balance_alert_state(episode)
        detail=''
        if type(remaining) is int and remaining>=0:
            detail=f'Осталось: {remaining/1_000_000_000:.2f} ГБ' if remaining>=1_000_000_000 else f'Осталось: {remaining/1_000_000:.1f} МБ'
        workspace = getattr(self, 'notification_workspace', 'main')
        if await self.alert('proxy_balance_'+status,detail=detail,
                            event_key=f'proxy-balance:{workspace}:{episode}:{status}'):
            self.store.set_proxy_balance_alert_state(episode,status)

    async def refresh(self)->None:
        timestamp = time.monotonic()
        self.status_retry_at = {task_id: retry_at for task_id, retry_at in self.status_retry_at.items()
                                if retry_at > timestamp}
        self.proxy_pause_retry_at = {tid: deadline for tid, deadline in self.proxy_pause_retry_at.items() if deadline > timestamp}
        await asyncio.gather(*(self.refresh_job(job, allow_resume=False) for job in self.store.running() if job['upstream_id']))
        # A different order's latest (possibly final) sample can empty the wallet.
        # Pause every affected order without waiting for its next status poll.
        await asyncio.gather(*(self.pause_depleted_order(job) for job in self.store.running()
            if job['state']=='running' and job['upstream_id'] and
            self.store.proxy_budget_depleted(job['user_id'],self.config.owner_id,job['proxy_mode'])))
        await asyncio.gather(*(self.resume_funded_order(job) for job in self.store.running()
            if job['state']=='paused' and job['error_code']==PROXY_BUDGET_HOLD and job['upstream_id']
            and time.monotonic()>=self.status_retry_at.get(job['task_id'],0)))

    async def pause_depleted_order(self, job):
        try:
            await self.apply_proxy_budget(job,'running',json.loads(job['snapshot_json']),job['error_code'])
        except ApiError as exc:
            log.warning('Could not confirm proxy pause: %s',exc.code)

    async def resume_funded_order(self,job):
        try:
            await self.apply_proxy_budget(job,'paused',json.loads(job['snapshot_json']),job['error_code'])
        except ApiError as exc:
            self.status_retry_at[job['task_id']]=time.monotonic()+max(STATUS_RETRY_SECONDS,exc.retry_after)
            log.warning('Could not confirm proxy resume: %s',exc.code)

    async def report_bindings(self,job,issues,state):
        fresh=[]
        for reason,ids in issues.items():
            aid=ids[0] if ids else ''
            inserted=self.store.conn.execute('INSERT OR IGNORE INTO proxy_findings VALUES (?,?,?,?,?)',
                (job['task_id'],reason,aid,len(ids),now())).rowcount
            if inserted:
                fresh.append((reason,PROXY_FINDINGS[reason]+(f' · {len(ids)} акк.' if ids else '')))
        if fresh:
            status={'paused':'На паузе','running':'В работе','unconfirmed':'Пауза не подтверждена'}.get(state,'Завершён')
            fresh.sort(key=lambda item:item[0] not in ('foreign','tokora','outside','unknown','paid_source'))
            await self.alert('binding_'+fresh[0][0],job['task_id'],
                             f'Трафер {job["user_id"]} · {status}\n'+'\n'.join(text for _,text in fresh))

    async def refresh_job(self, job:dict, *, allow_resume=True)->None:
        task_id = job['task_id']
        if time.monotonic() < self.status_retry_at.get(task_id, 0):
            return
        started = job.get('execution_started_at') or 0
        limit_seconds = task_execution_limit_seconds(job)
        deadline = started + limit_seconds if started else 0
        managed = self.managed_proxies if job['proxy_mode'] == 'personal' else None
        personal_bindings = self.store.launch_proxy_bindings(task_id) if job['proxy_mode']=='personal' else None
        own_run = (getattr(self.store,'owned_proxies_only',False) and personal_bindings is not None
                   and (not managed or not set(personal_bindings.values()).intersection(managed.managed_ids(job['user_id']))))
        if own_run:
            managed = None
        hold = managed.task_hold(task_id) if managed else None
        budget=job['proxy_mode'] in ('shared','purchased')
        if budget:
            hold=self.store.proxy_budget_timing(task_id)
            if job['state']=='paused' and job['error_code']==PROXY_BUDGET_HOLD and (not hold or not hold['since']):
                self.store.begin_proxy_budget_pause(task_id,min(now(),job['updated_at'] or now()))
                hold=self.store.proxy_budget_timing(task_id)
        if deadline and hold:
            deadline += hold['elapsed']
            if hold['since'] and job['state']=='paused':
                deadline += max(0,now()-hold['since'])
        summary_only = False
        proxy_error = ''
        try:
            try:
                result=await self.tokora.task(job['upstream_id'],background=True)
            except ApiError as exc:
                if (not deadline or now() < deadline or exc.status == 404 or job['state']=='stopping'
                        or (budget and hold and hold['since'] and job['error_code']==PROXY_BUDGET_HOLD)):
                    raise
                result={'id':job['upstream_id'],'state':job['state']}
            if result.get('id')!=job['upstream_id'] or result.get('kind',job['kind'])!=job['kind']:
                raise ApiError('invalid_response')
            state=snapshot_state(result,job['state'])
            if deadline and hold and hold['since'] and state=='paused' and job['state']!='paused':
                deadline += max(0,now()-hold['since'])
            if budget and job['error_code']==PROXY_BUDGET_HOLD and state=='paused' and (not hold or not hold['since']):
                self.store.begin_proxy_budget_pause(task_id,now())
            if managed and hold and hold['reason'] and not hold['since'] and state=='paused':
                managed.confirm_task_pause(task_id)
                await managed.notify_hold(job['user_id'],hold['reason'],task_id)
            if managed and state in ('running', 'paused') and (not deadline or now() < deadline):
                result, proxy_error = await managed.check_active_task(job, state, result, hold)
                state = snapshot_state(result, state)
            issues={}
            paid_run=(job['proxy_mode']=='purchased' or self.store.requires_paid_tokora(job['user_id'],job['proxy_mode']))
            hold_code=''
            if self.store.owner_requires_pinned_proxies(job['user_id']) and state=='running' and (not deadline or now()<deadline):
                try:
                    ids=payload_account_ids(json.loads(job.get('launch_payload_json') or '{}'))
                    bindings=await verify_owned_pinned_accounts(self.tokora,self.store,job['user_id'],ids)
                    if bindings!=self.store.launch_proxy_bindings(task_id):
                        raise ValueError('Изменилась подтверждённая привязка.')
                except (ApiError,ValueError):
                    issues={'unknown':[]}
                    hold_code='owner_proxy_unverified'
            elif own_run and (state in TERMINAL_STATES or state=='running' and (not deadline or now()<deadline)):
                try:
                    inventory,_=await personal_proxy_inventory(self.tokora)
                    accounts=await self.tokora.accounts_for(list(personal_bindings))
                    issues=self.store.inspect_bindings(job['user_id'],personal_bindings,accounts,inventory)
                    if self.store.proxy_mode_for(job['user_id'])!='personal':
                        issues['unknown']=[]
                except (ValueError,ApiError):
                    issues={'unknown':[]}
                if issues.keys()-{'failed','changed'}:
                    hold_code='personal_proxy_required'
            elif paid_run and state=='running':
                previous=json.loads(job.get('snapshot_json') or '{}').get('proxyRebinds')
                rebinds=result.get('proxyRebinds')
                watching_expired=self.store.conn.execute(
                    "SELECT 1 FROM proxy_findings WHERE task_id=? AND reason='paid_expired_source'",(task_id,)
                ).fetchone()
                if (watching_expired or job['error_code']=='purchased_proxy_required'
                        or type(rebinds) is int and rebinds>0 and (type(previous) is not int or rebinds>previous)):
                    folder=verified_launch_folder(job)
                    ids=payload_account_ids(json.loads(job.get('launch_payload_json') or '{}'))
                    try:
                        accounts=await self.tokora.accounts_in_folder(folder,expected_count=len(ids)) if folder and ids else {}
                        if (not ids or set(accounts)!=set(ids)
                                or any(row.get('accountId')!=aid or self.store.account_assignee(aid)!=job['user_id']
                                       for aid,row in accounts.items())):
                            issues={'unknown':[]}
                        else:
                            working=any(tokora_account_ready(row) and session_state(row) in ('active','web_only')
                                        for row in accounts.values())
                            for aid,row in accounts.items():
                                if tokora_account_ready(row):
                                    continue
                                reason='paid_expired_source' if working and session_state(row)=='expired' else 'paid_source'
                                issues.setdefault(reason,[]).append(aid)
                    except ApiError:
                        issues={'unknown':[]}
                    if issues.keys()-{'paid_expired_source'}:
                        hold_code='purchased_proxy_required'
            if hold_code and state=='running' and (not deadline or now()<deadline):
                try:
                    stopped=await self.tokora.call('POST',f'/v1/tasks/{quote(job["upstream_id"],safe="")}/pause',retries=0)
                    if stopped.get('id')!=job['upstream_id']:
                        raise ApiError('invalid_response')
                except ApiError:
                    self.store.transition(task_id,state,snapshot=result,error_code=hold_code,
                        expected_state=job['state'],expected_snapshot=job['snapshot_json'])
                    await self.report_bindings(job,issues,'unconfirmed')
                    raise
                if 'proxyBytesAtLeast' in stopped and 'proxyBytes' not in stopped:
                    result.pop('proxyBytes',None)
                result={**result,**stopped}
                state=snapshot_state(result,state)
                proxy_error=hold_code
            elif state=='paused' and job['error_code'] in ('personal_proxy_required','purchased_proxy_required','owner_proxy_unverified'):
                proxy_error=job['error_code']
            if deadline and now() >= deadline and state not in TERMINAL_STATES and state!='stopping':
                result=await self.tokora.stop(job['upstream_id'])
                result={**result,'stopRequested':True,'executionTimeLimit':True,'executionLimitSeconds':limit_seconds}
                summary_only = True
                state=snapshot_state(result,'stopping')
            if result.get('id')!=job['upstream_id'] or not state:
                raise ApiError('invalid_response')
            if managed and state in TERMINAL_STATES:
                managed.finish_hold(task_id)
                proxy_error = ''
            prev_snap=json.loads(job.get('snapshot_json') or '{}')
            if prev_snap.get('executionTimeLimit'):
                result={**result,'executionTimeLimit':True,'executionLimitSeconds':prev_snap.get('executionLimitSeconds') or limit_seconds}
            budget_resumed=budget and state=='running' and job['state']=='paused' and hold and hold['since']
            if state in ('running','paused') and job['error_code']==PROXY_BUDGET_HOLD and not budget_resumed:
                proxy_error=PROXY_BUDGET_HOLD
            if state in ('running','paused') and job['error_code']=='manual_stop_requested':
                proxy_error='manual_stop_requested'
                result={**result,'manualStopRequested':True}
            changed=self.store.transition(job['task_id'],state,snapshot=result,
                error_code='execution_failed' if state=='failed' else proxy_error,expected_state=job['state'],
                expected_snapshot=job['snapshot_json'],summary_only=summary_only)
            if changed:self.report_finished_task(job,state,result)
            if own_run:
                if type(result.get('proxyRebinds')) is int and result['proxyRebinds']>0:
                    issues['rebind']=[]
            if issues:
                await self.report_bindings(job,issues,state)
            if changed and budget:
                if state in ('running',*TERMINAL_STATES) and hold and hold['since']:
                    self.store.end_proxy_budget_pause(task_id,now(),accrue=job['state']=='paused')
                if state=='running' or (state=='paused' and allow_resume):
                    await self.apply_proxy_budget(job,state,result,proxy_error)
            self.status_retry_at.pop(task_id, None)
        except ApiError as exc:
            if exc.status==404 or exc.code in ('job_not_found','not_found'):
                if job['state']!='reconcile':
                    changed = self.store.transition(job['task_id'],'reconcile',error_code='job_not_found',
                                                    expected_state=job['state'],expected_snapshot=job['snapshot_json'])
                    if not changed:
                        return
                await self.alert('job_not_found',job['task_id'])
            else:
                delay = max(STATUS_RETRY_SECONDS, exc.retry_after)
                if deadline > now():
                    delay = min(delay, deadline - now())
                self.status_retry_at[task_id] = time.monotonic() + delay
                log.warning('Refresh upstream job failed: %s',exc.code)

    async def apply_proxy_budget(self,job,state,snapshot,error):
        uid=job['user_id']
        mode=job['proxy_mode']
        depleted=self.store.proxy_budget_depleted(uid,self.config.owner_id,mode)
        if state=='running' and depleted:
            if time.monotonic()<self.proxy_pause_retry_at.get(job['task_id'],0):
                return
            action='pause'
        elif (state=='paused' and error==PROXY_BUDGET_HOLD and not depleted
              and await proxy_resume_allowed(job,self.store,self.tokora,self.config,
                                             self.dispatch_allowed,self.member_dispatch_allowed)):
            action='resume'
        else:
            return
        current=self.store.task(job['task_id'],uid)
        if (not current or current['state']!=state or current['upstream_id']!=job['upstream_id']
                or current['error_code']!=error or json.loads(current['snapshot_json'])!=snapshot):
            return
        task_path=quote(job['upstream_id'],safe='')
        requested_at=now()
        try:
            result=await self.tokora.call('POST',f'/v1/tasks/{task_path}/{action}',retries=0)
        except ApiError as exc:
            if action=='pause':
                self.proxy_pause_retry_at[job['task_id']]=time.monotonic()+max(self.config.poll_seconds,exc.retry_after)
            if action=='pause' and error!='manual_stop_requested' and (exc.status>=500 or exc.code in UNCERTAIN):
                if self.store.transition(job['task_id'],state,error_code=PROXY_BUDGET_HOLD,
                        expected_state=state,expected_snapshot=current['snapshot_json']):
                    self.store.begin_proxy_budget_pause(job['task_id'],requested_at)
            raise
        if result.get('id')!=job['upstream_id']:
            if action=='pause':
                self.proxy_pause_retry_at[job['task_id']]=time.monotonic()+STATUS_RETRY_SECONDS
            raise ApiError('invalid_response')
        confirmed=snapshot_state(result,state)
        if confirmed in TERMINAL_STATES:
            if self.store.transition(job['task_id'],confirmed,snapshot=result,summary_only=True,
                    error_code='execution_failed' if confirmed=='failed' else '',
                    expected_state=state,expected_snapshot=current['snapshot_json']):
                self.store.end_proxy_budget_pause(job['task_id'],now(),accrue=state=='paused')
                self.report_finished_task(job,confirmed,result)
            return
        if confirmed not in ('running','paused'):
            return
        measured={**snapshot,**result}
        if 'proxyBytesAtLeast' in result and 'proxyBytes' not in result:
            measured.pop('proxyBytes',None)
        hold_error=error if error=='manual_stop_requested' else PROXY_BUDGET_HOLD
        changed=self.store.transition(job['task_id'],confirmed,snapshot=measured,
            error_code=hold_error if action=='pause' or confirmed=='paused' else '',expected_state=state,
            expected_snapshot=current['snapshot_json'])
        if changed and action=='pause' and error!='manual_stop_requested':
            self.store.begin_proxy_budget_pause(job['task_id'],requested_at)
            if confirmed=='running':
                self.proxy_pause_retry_at[job['task_id']]=time.monotonic()+self.config.poll_seconds
        if changed and action=='resume' and confirmed=='running':
            self.store.end_proxy_budget_pause(job['task_id'],now())

    async def refresh_settlement(self,job:dict)->None:
        observed=now()
        try:
            result=await self.tokora.task(job['upstream_id'],background=True)
            state=snapshot_state(result,job['state'])
            if result.get('id')!=job['upstream_id'] or not state:
                raise ApiError('invalid_response')
            previous = json.loads(job['snapshot_json'])
            for key in ('stopRequested','executionTimeLimit','executionLimitSeconds'):
                if key in previous:
                    result.setdefault(key,previous[key])
            changed=self.store.transition(job['task_id'],state,snapshot=result,observed_at=observed,
                                  expected_state=job['state'],expected_snapshot=job['snapshot_json'],
                                  error_code='execution_failed' if state=='failed' else '')
            if changed:self.report_finished_task(job,state,result)
        except ApiError as exc:
            retry_at=0 if exc.status==404 else now()+max(15,exc.retry_after)
            self.store.defer_settlement(job,retry_at)

    async def refresh_settlements(self)->None:
        jobs=self.store.due_settlements(now())
        await asyncio.gather(*(self.refresh_settlement(job) for job in jobs))

    async def run_settlements(self)->None:
        while True:
            try:await self.refresh_settlements()
            except Exception:log.exception('Could not refresh late publication confirmations')
            await asyncio.sleep(self.config.poll_seconds)

    async def reconcile(self)->None:
        if time.monotonic()<self.next_reconcile_at:return
        jobs=self.store.unresolved_tasks()
        if not jobs:return
        self.next_reconcile_at=time.monotonic()+RECONCILE_POLL_SECONDS

        pending=[]
        for job in jobs:
            if job['upstream_id']:
                await self.refresh_job(job)
                continue
            if (not self.store.is_active(job['user_id'],self.config.owner_id)
                    and job['error_code'] not in RECONCILE_HOLD_CODES):
                self.store.transition(job['task_id'],'reconcile',error_code='reconcile_access_revoked',
                                      expected_state='reconcile')
                job['error_code']='reconcile_access_revoked'
            pending.append(job)

        # The read API has no requestId filter. Match only our persisted unique name,
        # and keep an unmatched task unresolved even if the recent pages are empty.
        by_name:dict[str,list[dict]]={}
        names={name for job in pending if (name:=marked_task_name(job))}
        if names:
            for page_number in range(RECONCILE_PAGE_LIMIT):
                try:
                    page=await self.tokora.task_page(offset=page_number*RECONCILE_PAGE_SIZE,limit=RECONCILE_PAGE_SIZE)
                except ApiError as exc:
                    log.warning('Read-only task reconciliation failed: %s',exc.code)
                    break
                for result in page['items']:
                    name=result.get('name')
                    if isinstance(name,str) and name in names:
                        by_name.setdefault(name,[]).append(result)
                if not page['more']:
                    break

        for job in pending:
            candidates={result['id']:result for result in by_name.get(marked_task_name(job),[])
                        if matches_reconciliation(job,result)}
            if len(candidates)==1:
                result=next(iter(candidates.values()))
                state=snapshot_state(result)
                if state:
                    try:
                        if self.store.transition(job['task_id'],state,upstream_id=result['id'],snapshot=result,
                                error_code='execution_failed' if state=='failed' else '',expected_state='reconcile',summary_only=True):
                            self.report_finished_task(job,state,result)
                            continue
                    except sqlite3.IntegrityError:
                        self.store.hold_reconciliation(job['task_id'])
                        await self.alert('upstream_task_already_bound',job['task_id'])
            elif len(candidates)>1:
                self.store.hold_reconciliation(job['task_id'])
                await self.alert('multiple_reconciliation_matches',job['task_id'])
            elif verified_launch_folder(job, self.config.owner_id) is None and job['error_code'] not in RECONCILE_HOLD_CODES:
                self.store.hold_reconciliation(job['task_id'])
                await self.alert('reconcile_scope_unknown',job['task_id'])
            if job['error_code'] in RECONCILE_HOLD_CODES:
                await self.alert(job['error_code'],job['task_id'])

    async def member_can_launch(self, job: dict) -> bool:
        if self.member_dispatch_allowed is None:
            return True
        try:
            allowed = await self.member_dispatch_allowed(job['user_id'])
        except HubUnavailable:
            allowed = False
        if not allowed:
            self.store.defer_launch(job['task_id'], job['state'], 'hub_access_required', now()+60, {})
        return allowed

    async def tick(self)->None:
        await self.refresh()
        await self.reconcile()
        if self.dispatch_allowed is not None and not self.dispatch_allowed():
            return
        if await self.account_check_blocks_dispatch():return
        limit = min(self.config.max_active_external,TOKORA_TASK_SLOTS)
        paused = hasattr(self.store,'dispatch_paused') and self.store.dispatch_paused()
        if not self.config.dispatch_enabled or paused or time.monotonic()<self.next_dispatch_at:
            return
        if len(self.store.running()) >= limit:
            self.store.remember_dispatch_capacity(True)
            return
        queued=self.store.next_eligible(self.config.owner_id)
        if not queued:return
        if not await self.member_can_launch(queued):
            return
        if not self.store.check_queued_volume(queued):return
        task_id=queued['task_id']
        previous=queued['state']
        purchased=queued['proxy_mode']=='purchased'
        if queued['proxy_mode']=='personal':
            uid = queued['user_id']
            assigned = self.store.account_ids(uid)
            try:
                ids = payload_account_ids(json.loads(queued['launch_payload_json'] or queued['payload_json']))
                reason, _ = await self.personal_proxy_readiness(uid, ids if ids and set(ids).issubset(assigned) else assigned,
                                                            autofill=previous=='queued')
            except (ApiError,ValueError):
                reason = 'personal_proxy_required'
            if reason:
                self.store.defer_launch(task_id,previous,reason,now()+60,{})
                if self.managed_proxies:
                    await self.managed_proxies.notify_hold(uid, reason, task_id)
                return
        elif (queued['user_id']!=self.config.owner_id and not purchased
                and not self.store.requires_paid_tokora(queued['user_id'],queued['proxy_mode'])):
            traffic=self.store.proxy_overview(queued['user_id'])
            if traffic['allowance'] is not None and (self.store.proxy_config()['sales_enabled'] or traffic['credit']):
                try:
                    await verify_shared_proxy_inventory(self.tokora)
                    stock=await self.tokora.call('GET','/v1/proxies/balance',retries=0)
                    available=shared_proxy_remaining(stock)
                except (ApiError,ValueError):
                    self.store.defer_launch(task_id,previous,'shared_proxy_check_pending',now()+60,{})
                    return
                if available==0:
                    self.store.defer_launch(task_id,previous,'shared_proxy_stock_empty',now()+60,{})
                    return
        try:
            slots=await read_task_slots(self.tokora,background=True)
            if slots is None:
                active=await self.tokora.active_tasks()
            elif slots.blocked_reason=='subscription_required':
                raise ApiError(slots.blocked_reason,402)
            elif slots.blocked_reason not in ('','job_busy'):
                raise ApiError('invalid_response')
        except ApiError as exc:
            auth=exc.code in AUTH_ERRORS or exc.status in (401,402,403)
            self.next_dispatch_at=time.monotonic()+max(60 if auth else 15,self.config.poll_seconds,exc.retry_after)
            if auth:
                if previous=='queued':
                    self.store.transition(task_id,'queued',error_code='admin_action_required',expected_state=previous)
                await self.alert(exc.code,task_id)
            elif previous=='queued' and (exc.status>=500 or exc.code=='connection_unavailable'):
                self.store.defer_launch(task_id,previous,'slots_unavailable',
                                        now()+max(15,self.config.poll_seconds,math.ceil(exc.retry_after)),{})
            return
        # An idempotent replay can create the first remote job. Apply the same
        # workspace and subscription guards as on a fresh launch.
        running = self.store.running()
        if slots is None:
            local_limit=limit-len(remote_only_tasks(active,running))
        else:
            local_limit=len(running)+slots.launches_available(limit,len(running))
        self.store.remember_dispatch_capacity(len(running)>=local_limit)
        if len(running) >= local_limit:
            return
        # Website tasks consume slots. For bot jobs we also protect pools used by other users.
        if any(job['user_id']!=queued['user_id'] and verified_launch_folder(job,self.config.owner_id) is None
               for job in (*running,*self.store.unresolved_tasks())):
            if previous=='queued' and queued['error_code']!='local_pool_unknown':
                self.store.transition(task_id,'queued',error_code='local_pool_unknown',expected_state='queued')
            return
        if previous=='reconcile' and queued['reconcile_attempts']>=RECONCILE_RETRY_LIMIT:
            self.store.hold_reconciliation(task_id)
            await self.alert('reconcile_review',task_id)
            return
        current=self.store.task(task_id,queued['user_id'])
        if not current or current['state']!=previous or not self.store.is_active(queued['user_id'],self.config.owner_id):
            return
        frozen=current.get('launch_payload_json')
        folder = verified_launch_folder(current, self.config.owner_id)
        if previous=='reconcile' and folder is None:
            self.store.hold_reconciliation(task_id)
            await self.alert('reconcile_scope_unknown',task_id)
            return
        try:
            payload=json.loads(frozen or current['payload_json'])
            requested=payload_account_ids(payload)
        except (TypeError, ValueError):
            requested=[]
        if requested and previous=='queued' and not frozen and current['user_id']!=self.config.owner_id:
            assigned=self.store.account_ids(current['user_id'])
            confirmed=json.loads(current['queued_pool_json']) if current['queued_pool_json'] else requested
            if assigned and (set(requested)!=set(assigned) or set(confirmed)!=set(assigned)):
                self.store.defer_launch(task_id,'queued',QUEUED_POOL_CHANGE,0,{})
                return
        if (current['user_id']==self.config.owner_id and requested
                and self.store.owner_pool_conflict(current['user_id'],requested,payload.get('accountFolder'))):
            if previous=='reconcile':
                self.store.hold_reconciliation(task_id)
                await self.alert('owner_pool_conflict',task_id)
            else:
                self.store.defer_launch(task_id,previous,'owner_pool_conflict',now()+FOLDER_RETRY_SECONDS,{})
            return
        if not requested or requested != self.store.eligible_task_accounts(current['user_id'],requested,self.config.owner_id):
            if previous=='reconcile':
                self.store.hold_reconciliation(task_id)
                await self.alert('account_assignment_changed' if requested else 'reconcile_scope_unknown',task_id)
            else:
                self.store.transition(task_id,'failed',error_code='account_assignment_changed',expected_state=previous)
            return
        if self.store.account_actions_pending(requested):return
        try:
            if frozen:
                validate_task_options(payload.get('settings'))
            else:
                payload['settings']={**order_task_options(payload.get('settings')),
                                     **TASK_EXECUTION_DEFAULTS,'uniqueText':False}
            is_owner = current['user_id'] == self.config.owner_id
            saved_folder = payload.get('accountFolder')
            if ((folder is None and 'accountFolder' in payload
                 and (not is_owner or not valid_task_folder(saved_folder, allow_workspace=True)))
                    or any(payload.get(key) for key in ('checkerFolder','likerFolder','likersOnly'))
                    or payload.get('assets',{}).get('folderIds')):
                raise ValueError('Launch requires explicit assigned account IDs')
            photo_allowed=(self.store.can_use_photos(queued['user_id'])
                           if hasattr(self.store,'can_use_photos') else queued['user_id']==self.config.owner_id)
            personal_images = json.loads(current['payload_json']).get('orderPhotos')
            if personal_images is not None and not valid_order_images(personal_images):
                raise ValueError('Invalid private images')
            if payload.get('usePhoto') and not (photo_allowed or personal_images):
                raise ValueError('Shared photos require owner access')
            if 'feedWarm' in payload:
                validate_feedwarm(payload['feedWarm'],account_count=len(requested))
        except ValueError:
            if previous=='reconcile':
                self.store.hold_reconciliation(task_id)
            else:
                self.store.transition(task_id,'failed',error_code='task_limits',expected_state=previous)
            await self.alert('task_limits',task_id)
            return
        if not frozen:
            try:
                if previous == 'queued' and is_collection_reply(payload):
                    payload = await self.prepare_collected_reply(current, payload)
                if current['kind'] == 'usernames':
                    validate_username_targets(payload.get('awemeIds'))
                    payload['settings'] = username_scan_settings(payload.get('settings') or {})
                if current['kind'] == 'feedwarm':
                    payload['feedWarm'] = video_search_settings(payload.get('feedWarm'), account_count=len(requested))
                payload=await resolve_payload_targets(self.tokora,payload)
            except ApiError as exc:
                if previous == 'queued' and exc.status == 400 and exc.code == 'short_link_unresolved':
                    attempt = current['target_resolution_attempts'] + 1
                    delay = max(SHORT_LINK_RETRY_SECONDS * attempt, exc.retry_after)
                    retry_at = now() + math.ceil(delay) if attempt < SHORT_LINK_ATTEMPTS else 0
                    self.store.record_target_resolution_failure(task_id, attempt, retry_at)
                    log.info('Short link resolution for order %s: attempt %d/%d, request_id=%s',
                             task_id, attempt, SHORT_LINK_ATTEMPTS, exc.request_id)
                elif exc.status == 429 or exc.code in BUSY:
                    self.next_dispatch_at=time.monotonic()+max(15,exc.retry_after)
                elif exc.code in AUTH_ERRORS or exc.status in (401,402,403):
                    retry_at=now()+max(60,self.config.poll_seconds,math.ceil(exc.retry_after))
                    self.store.defer_launch(task_id,previous,'admin_action_required',retry_at,{})
                    await self.alert(exc.code,task_id)
                elif exc.status in (400,404) or exc.code in INVALID_TARGET_CODES:
                    if previous == 'reconcile':
                        self.store.hold_reconciliation(task_id)
                    else:
                        self.store.transition(task_id,'failed',error_code='invalid_order_targets',expected_state=previous)
                else:
                    retry_at=now()+max(15,self.config.poll_seconds,math.ceil(exc.retry_after))
                    self.store.defer_launch(task_id,previous,'connection_unavailable',retry_at,{})
                    log.warning('Deferred target resolution: HTTP %s code=%s request_id=%s',
                                exc.status,exc.code,exc.request_id)
                return
            except ReplyLinkResolutionError as exc:
                self.store.transition(task_id,'failed',error_code='invalid_order_targets',
                                      preflight={'reply_link_error_lines':exc.lines,'reply_link_diagnostics':exc.diagnostics},
                                      expected_state=previous)
                return
            except ValueError:
                if previous == 'reconcile':
                    self.store.hold_reconciliation(task_id)
                else:
                    self.store.transition(task_id,'failed',error_code='invalid_order_targets',expected_state=previous)
                return
        account_versions = self.store.account_action_versions(requested)
        launch = await self.check_launch_pool(current,payload,requested,folder,account_versions)
        if launch is None:return
        if self.dispatch_allowed is not None and not self.dispatch_allowed():
            return
        payload, replay_scope, health = launch
        if previous=='queued' and not frozen:
            payload['accountIds']=payload_account_ids(payload)
        if current['proxy_mode']=='personal' and not set(payload_account_ids(payload)).issubset(assigned):
            self.store.defer_launch(task_id,previous,'personal_proxy_required',now()+60,{})
            return
        payload.pop('orderTemplate',None)
        payload.pop('orderTemplateId',None)
        payload.pop('submittedTargets',None)
        if 'orderPhotos' in payload:
            try:
                payload = await upload_order_images(self.tokora,self.tg,payload,db=self.store,task_id=task_id)
            except ApiError as exc:
                if exc.status in (400,404,413,415,422) or exc.code in ('invalid_media','media_too_large'):
                    self.store.transition(task_id,'failed',error_code='invalid_photo',expected_state=previous)
                else:
                    retry_at=now()+max(30,math.ceil(exc.retry_after))
                    self.store.defer_launch(task_id,previous,'admin_action_required' if exc.status in (401,402,403)
                                            else 'connection_unavailable',retry_at,{})
                return
            except ValueError:
                self.store.transition(task_id,'failed',error_code='invalid_photo',expected_state=previous)
                return
        if purchased or self.store.requires_paid_tokora(current['user_id'],current['proxy_mode']):
            try:
                reason=await verify_tokora_accounts(self.tokora,payload_account_ids(payload))
            except (ApiError,ValueError):
                reason='shared_proxy_check_pending'
            if reason:
                self.store.defer_launch(task_id,previous,reason,now()+60,{})
                return
        proxy_bindings = None
        if self.store.owner_requires_pinned_proxies(current['user_id']):
            try:
                proxy_bindings=await verify_owned_pinned_accounts(self.tokora,self.store,current['user_id'],payload_account_ids(payload))
            except (ApiError,ValueError):
                self.store.defer_launch(task_id,previous,'owner_proxy_unverified',now()+60,{})
                return
        elif current['proxy_mode'] == 'personal':
            try:
                reason, bindings = await self.personal_proxy_readiness(current['user_id'], payload_account_ids(payload), check=False)
            except (ApiError, ValueError):
                reason = 'personal_proxy_required'
            if reason:
                self.store.defer_launch(task_id, previous, reason, now()+60, {})
                if self.managed_proxies:
                    await self.managed_proxies.notify_hold(current['user_id'], reason, task_id)
                return
            proxy_bindings = bindings
        if not await self.member_can_launch(current):
            return
        if not self.store.claim_start(task_id,previous,self.config.owner_id,launch_payload=payload,
                                      account_versions=account_versions,max_active=local_limit,
                                      replay_scope=replay_scope,proxy_bindings=proxy_bindings):
            return
        try:
            result=await self.tokora.start(payload)
            upstream_id=result.get('id')
            if not isinstance(upstream_id,str) or not VALID_ID.fullmatch(upstream_id):
                raise ApiError('missing_response_id')
            if (result.get('kind',payload['kind'])!=payload['kind']
                    or result.get('name',payload['name'])!=payload['name']):
                # A mismatched success may still have created our task. Reconcile
                # by the persisted request and never bind a different order.
                raise ApiError('invalid_response')
            state=snapshot_state(result) or 'running'
            if self.store.transition(task_id,state,upstream_id=upstream_id,snapshot=result,
                                     error_code='execution_failed' if state=='failed' else '',expected_state='starting',summary_only=True):
                self.report_finished_task(current,state,result)
        except ApiError as exc:
            await self.start_failed(task_id,previous,exc,health=health)
        except sqlite3.IntegrityError:
            self.store.transition(task_id,'reconcile',error_code='reconcile_review',expected_state='starting')
            await self.alert('upstream_task_already_bound',task_id)
        except Exception:
            log.exception('Worker error')
            self.store.transition(task_id,'reconcile',error_code='connection_unavailable',expected_state='starting')

    async def personal_proxy_readiness(self, uid, ids, *, autofill=False, check=True):
        if (not ids or self.store.proxy_mode_for(uid)!='personal'
                or not all(self.store.account_assignee(aid)==uid for aid in ids)):
            return 'personal_proxy_required', {}
        rows, _ = await personal_proxy_inventory(self.tokora,
            require_idle=check and getattr(self.store,'owned_proxies_only',False))
        rows = self.store.owned_personal_proxies(uid,rows)
        accounts = await self.tokora.accounts_for(ids)
        managed = None if getattr(self.store,'owned_proxies_only',False) else self.managed_proxies
        if managed:
            rows, reason = await managed.dispatch_inventory(uid, rows, accounts, check=check)
            if reason:
                return reason, {}
        ready = {pid for pid, row in rows.items() if proxy_row_status(row) == 'valid'}
        if autofill and ready and any(not personal_account_has_proxy(row) for row in accounts.values()):
            with self.store.account_action(None):
                await ensure_proxy_workspace_idle(self.tokora)
                rows, _ = await personal_proxy_inventory(self.tokora)
                rows = self.store.owned_personal_proxies(uid,rows)
                if managed:
                    failures, _ = await managed.issues(uid, rows)
                    ids_managed = managed.managed_ids(uid)
                    rows = {pid: row for pid, row in rows.items()
                            if pid not in failures and (not ids_managed or pid in ids_managed)}
                    await managed.bind_empty(uid, rows)
                else:
                    await assign_personal_proxies(self.tokora, self.store, uid, rows,
                        lambda: self.store.proxy_mode_for(uid)=='personal' and self.store.is_active(uid,self.config.owner_id)
                        and (self.dispatch_allowed is None or self.dispatch_allowed()),targets=ids)
                ready = {pid for pid,row in rows.items() if proxy_row_status(row)=='valid'}
            accounts = await self.tokora.accounts_for(ids)
        if set(accounts) != set(ids) or any(row.get('accountId')!=aid or not personal_binding_ready(row,ready)
                or self.store.account_assignee(aid)!=uid for aid,row in accounts.items()):
            return 'personal_proxy_required', {}
        return '', {aid: row['proxyId'] for aid,row in accounts.items()}

    async def prepare_collected_reply(self, job: dict, payload: dict) -> dict:
        source_id=payload['sourceJob']
        source=self.store.task_by_upstream(source_id,job['user_id'])
        if not source and job['user_id']==self.config.owner_id and VALID_ID.fullmatch(source_id):
            remote=await self.tokora.task(source_id)
            if remote.get('id')!=source_id or remote.get('kind')!='fetch' or snapshot_state(remote,'unknown')!='completed':
                raise ValueError('Доступен только завершённый сбор комментариев.')
            source={'kind':'fetch','state':'completed'}
        if not source:
            raise ValueError('Исходный сбор недоступен.')
        if source['kind'] != 'fetch':
            if source['kind']=='publish' and payload.get('replySourceMode')=='all':
                return payload
            raise ValueError('Выбранные комментарии должны относиться к заданию на сбор.')
        if source['state'] != 'completed':
            raise ValueError('Исходный сбор ещё не завершён.')
        if payload.get('replyLinks'):
            raise ValueError('Выбери исходный сбор или ссылки на комментарии.')
        targets=payload['targetIds']
        if payload.get('replySourceMode')=='all':
            targets=await collected_reply_targets(self.tokora,source_id,len(targets),previous=targets)
        if not valid_collection_targets(targets):
            raise ValueError('Не удалось проверить ID комментариев из сбора.')
        result={**payload,'targetIds':targets}
        result.pop('replySourceMode',None)
        return result

    async def account_check_blocks_dispatch(self)->bool:
        if self.store.workspace_action_active():
            return True
        marker = self.store.account_check_marker()
        if marker is None:
            return False
        if time.monotonic() < self.next_account_check_at:
            return True
        self.next_account_check_at = time.monotonic() + self.config.poll_seconds
        try:
            status = await self.tokora.call('GET','/v1/accounts/check',retries=0)
        except ApiError as exc:
            delay = 60 if exc.status in (401,402,403) else 15
            self.next_account_check_at = time.monotonic() + max(delay,self.config.poll_seconds,exc.retry_after)
            log.warning('Account check status unavailable: %s',exc.code)
            return True
        if check_status(status) != 'idle':
            return True
        self.store.clear_account_check_pending(marker)
        return self.store.account_check_pending() or self.store.workspace_action_active()

    async def _defer_pool_api_error(self,task_id:str,state:str,stage:dict,exc:ApiError)->None:
        auth = exc.code in AUTH_ERRORS or exc.status in (401,402,403)
        delay=max(60 if auth else FOLDER_RETRY_SECONDS,self.config.poll_seconds,math.ceil(exc.retry_after))
        self.store.defer_launch(task_id,state,'account_check_unavailable',now()+delay,{**stage,'phase':'waiting'})
        if auth:await self.alert(exc.code,task_id)

    async def _fail_no_active(self,job:dict,state:str,requested_count:int,result:dict)->None:
        task_id=job['task_id']
        role='Владелец' if job['user_id']==self.config.owner_id else 'Трафер'
        self.store.transition(task_id,'failed',error_code='no_active_accounts',preflight=result,expected_state=state)
        await self.alert(f'no_active_accounts:{task_id}',task_id,detail=f'{role} ID {job["user_id"]} · активных 0 из {requested_count}')

    async def _confirm_owner_cabinet_scope(self,job:dict,payload:dict,requested:list[str],explicit_folder:str,
                                           scoped:dict[str,dict],account_versions:dict[str,str],
                                           stage:dict)->tuple[list[str],dict[str,dict],dict]|None:
        """Refresh live cabinet/folder accounts when owner membership drifted while queued."""
        task_id=job['task_id']
        state=job['state']
        live_ids=sorted(scoped)
        if not live_ids:
            await self._fail_no_active(job,state,0,{'phase':'checked','requested':0,'active':0,'expired':0,'error':0,'total':0})
            return None
        if set(live_ids)!=set(requested):
            refreshed_versions=self.store.account_action_versions(live_ids)
            try:
                scoped=await self.tokora.accounts_in_folder(explicit_folder,expected_count=None)
            except ApiError as exc:
                await self._defer_pool_api_error(task_id,state,stage,exc)
                return None
            live_ids2=sorted(scoped)
            if not live_ids2:
                await self._fail_no_active(job,state,0,{'phase':'checked','requested':0,'active':0,'expired':0,'error':0,'total':0})
                return None
            if (live_ids2!=live_ids
                    or self.store.account_action_versions(live_ids2)!=refreshed_versions):
                self.store.transition(task_id,state,preflight={**stage,'requested':len(live_ids2),'phase':'waiting'},expected_state=state)
                return None
            # Mutate caller's dict in place so claim_start verifies versions across the refreshed scope.
            account_versions.clear()
            account_versions.update(refreshed_versions)
            requested=live_ids2
            if 'feedWarm' in payload:
                try:
                    validate_feedwarm(payload['feedWarm'],account_count=len(requested))
                except ValueError:
                    self.store.transition(task_id,'failed',error_code='task_limits',expected_state=state)
                    await self.alert('task_limits',task_id)
                    return None
            payload={**payload,'assets':{**payload.get('assets',{}),'accountIds':requested},'accountFolder':explicit_folder}
        return requested,scoped,payload

    async def check_launch_pool(self,job:dict,payload:dict,requested:list[str],folder:str|None,
                                account_versions:dict[str,str])->tuple[dict, list[str] | None, dict[str,int]] | None:
        """Verify live Tokora folder/cabinet scope before claim_start; mutates account_versions if owner scope drifts."""
        task_id=job['task_id']
        state=job['state']
        is_owner=job['user_id']==self.config.owner_id
        explicit_folder=folder if folder is not None else (
            payload.get('accountFolder') if is_owner and 'accountFolder' in payload else None
        )
        owner_cabinet=is_owner and explicit_folder is not None
        replay_scope = None
        stage={'phase':'checking','requested':len(requested)}
        if state=='queued' and not self.store.transition(task_id,state,error_code='',preflight=stage,expected_state=state):
            return None
        try:
            if owner_cabinet:
                scoped=await self.tokora.accounts_in_folder(explicit_folder,expected_count=None)
                folder=explicit_folder
            else:
                if folder is None and not is_owner and state=='queued':
                    bound=getattr(self.store,'member_import_folder',lambda _:None)(job['user_id'])
                    if isinstance(bound,str) and ACCOUNT_FOLDER_ID.fullmatch(bound):
                        folder=bound
                if folder is None:
                    accounts=await self.tokora.accounts_for(requested)
                    folders={account.get('folderId') or ('none' if is_owner else None)
                             for account in accounts.values()}
                    if len(folders)==1:
                        candidate=next(iter(folders))
                        if isinstance(candidate,str) and (
                                ACCOUNT_FOLDER_ID.fullmatch(candidate) or (is_owner and candidate=='none')):
                            folder=candidate
                scoped=await self.tokora.accounts_in_folder(folder,expected_count=len(requested)) if folder is not None else {}
                # The fast count check returns {} when the folder size differs.
                # Read its actual membership before reporting the number missing.
                if folder is not None and not scoped and requested:
                    scoped=await self.tokora.accounts_in_folder(folder,expected_count=None)
        except ApiError as exc:
            await self._defer_pool_api_error(task_id,state,stage,exc)
            return None
        if is_owner and self.store.owner_pool_conflict(job['user_id'],list(scoped),explicit_folder):
            if state=='reconcile':
                self.store.hold_reconciliation(task_id)
                await self.alert('owner_pool_conflict',task_id)
            else:
                self.store.defer_launch(task_id,state,'owner_pool_conflict',now()+FOLDER_RETRY_SECONDS,{**stage,'phase':'waiting'})
            return None
        if owner_cabinet and state=='queued':
            refreshed=await self._confirm_owner_cabinet_scope(job,payload,requested,explicit_folder,scoped,account_versions,stage)
            if refreshed is None:
                return None
            requested,scoped,payload=refreshed
            if self.store.owner_pool_conflict(job['user_id'],requested,explicit_folder):
                self.store.defer_launch(task_id,state,'owner_pool_conflict',now()+FOLDER_RETRY_SECONDS,{**stage,'phase':'waiting'})
                return None
            stage={'phase':'checking','requested':len(requested)}
        elif owner_cabinet and state=='reconcile':
            if not scoped:
                self.store.defer_launch(task_id,state,'account_folder_mismatch',now()+FOLDER_RETRY_SECONDS,
                                        {**stage,'phase':'waiting'})
                return None
            extra = sorted(set(scoped) - set(requested))
            if extra:
                extra_versions = self.store.account_action_versions(extra)
                account_versions.update({account_id: extra_versions[account_id] for account_id in extra})
                try:
                    refreshed_scope = await self.tokora.accounts_in_folder(explicit_folder,expected_count=None)
                except ApiError as exc:
                    await self._defer_pool_api_error(task_id,state,stage,exc)
                    return None
                if refreshed_scope.keys() != scoped.keys():
                    self.store.defer_launch(task_id,state,'account_folder_mismatch',now()+FOLDER_RETRY_SECONDS,
                                            {**stage,'phase':'waiting'})
                    return None
                replay_scope = sorted(scoped)
                requested = sorted(set(requested).union(extra))
        if (self.store.account_actions_pending(requested) or self.store.account_check_pending()
                or self.store.account_action_versions(requested)!=account_versions):
            self.store.transition(task_id,state,preflight={**stage,'phase':'waiting'},expected_state=state)
            return None
        if owner_cabinet:
            wait=self.store.account_pool_wait(job,requested)
            if wait:
                self.store.transition(task_id,state,error_code=wait if state=='queued' else job['error_code'],
                                      preflight={**stage,'phase':'waiting'},expected_state=state)
                return None
        elif set(scoped)!=set(requested):
            self.store.defer_launch(task_id,state,'account_folder_mismatch',now()+FOLDER_RETRY_SECONDS,
                                    {**stage,'phase':'waiting'})
            extra_in_folder=len(set(scoped)-set(requested))
            missing_from_folder=len(set(requested)-set(scoped))
            detail=f'Трафер ID {job["user_id"]} · папка {folder or "не найдена"} · не хватает в папке: {missing_from_folder}, лишних в папке: {extra_in_folder}'
            event_key=None
            if getattr(self,'notification_outbox',None) is not None:
                from hashlib import sha256
                fingerprint=sha256(repr((folder,sorted(set(requested)-set(scoped)),
                                         sorted(set(scoped)-set(requested)))).encode()).hexdigest()[:20]
                event_key=f'worker:{self.notification_workspace}:folder-mismatch:{task_id}:{fingerprint}'
            await self.alert(f'account_folder_mismatch:{task_id}',task_id,detail=detail,event_key=event_key)
            return None
        if state=='queued':
            result={'phase':'checked','requested':len(requested),**account_counts(requested,scoped)}
            active=result['active']
            if not active and job['kind']!='check':
                await self._fail_no_active(job,state,len(requested),result)
                return None
            if 'feedWarm' in payload and payload['feedWarm'].get('accounts',0)>active:
                self.store.transition(task_id,'failed',error_code='not_enough_active_accounts',preflight=result,expected_state=state)
                return None
            if not self.store.transition(task_id,state,preflight=result,expected_state=state):return None
        return {**payload,'accountFolder':folder}, replay_scope, account_health_summary(scoped)

    async def start_failed(self, task_id:str, previous:str, exc:ApiError,*,health:dict[str,int]|None=None)->None:
        if exc.status==409 and exc.code=='accounts_burned':
            return await self.reject_account_pool(task_id,previous,exc,health=health)
        delay=0.0
        alert=''
        if exc.status==429 or exc.code in BUSY:
            state,error=previous,exc.code
            delay=max(self.config.poll_seconds,exc.retry_after)
            if exc.status==409 and exc.code=='job_busy' and exc.slots and exc.slots.free==0:
                self.store.remember_dispatch_capacity(True)
        elif exc.code in UNCERTAIN or exc.status==0 or exc.status>=500:
            state,error='reconcile',exc.code
            delay=max(self.config.poll_seconds,15,exc.retry_after)
        elif exc.code in AUTH_ERRORS or exc.status in (401,402,403):
            state,error=previous,'admin_action_required'
            delay=300
            alert=exc.code
        elif previous=='reconcile':
            # A later rejection does not disprove an earlier successful start.
            state,error='reconcile','reconcile_review'
            alert=error
        elif previous=='queued' and exc.status==409 and exc.code=='account_list_unavailable':
            state,error='queued','account_list_unavailable'
            delay=300
            alert=exc.code
        elif exc.status==409 and exc.code=='job_duplicate':
            state,error='failed','job_duplicate'
        elif exc.status==400 and exc.code=='missing_proxies':
            state,error='queued','missing_proxies'
            delay=60
            alert=exc.code
        elif (exc.status in (400,409) and exc.code in
              {'invalid_target','invalid_source','missing_source','empty_job','invalid_reply_links','too_many_reply_links'}):
            state,error='failed',exc.code
        else:
            state,error='failed',exc.code
            alert=exc.code
        # A definite rejection of the first launch leaves no remote task.
        # Recheck readiness on the next attempt, while preserving ambiguous replays.
        self.store.transition(task_id,state,error_code=error,expected_state='starting',
                              clear_launch_payload=previous=='queued' and state=='queued')
        if error in ('missing_proxies','account_list_unavailable') and state=='queued':
            self.store.defer_launch(task_id,state,error,now()+math.ceil(delay),{})
        elif delay:self.next_dispatch_at=time.monotonic()+delay
        if alert:await self.alert(alert,task_id)

    async def reject_account_pool(self,task_id:str,previous:str,exc:ApiError,*,health:dict[str,int]|None=None)->None:
        job=self.store.task(task_id)
        if not job:return
        preflight=json.loads(job['preflight_json'] or '{}')
        preflight['launch_diagnostic']=request_diagnostic(exc)
        if health is not None:
            preflight['pool_health']=health
        # A rejected replay cannot rule out the earlier launch with an unknown outcome.
        state,error=('reconcile','reconcile_review') if previous=='reconcile' else ('failed',exc.code)
        if not self.store.transition(task_id,state,error_code=error,expected_state='starting',preflight=preflight):
            return
        if self.report_launch_error and exc.from_provider:
            summary=summary_from_preflight(preflight,health=health)
            self.report_launch_error(task_id,exc,summary=summary)
        else:
            await self.alert(error,task_id)

    async def run(self)->None:
        self.store.recover()
        while True:
            started=time.monotonic()
            try:
                await self.tick()
                await self.check_proxy_balance()
            except asyncio.CancelledError:raise
            except Exception:log.exception('Uncaught worker exception')
            await asyncio.sleep(max(0.5,self.config.poll_seconds-(time.monotonic()-started)))
