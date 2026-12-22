"""Private diagnostics for failed cabinet requests and completed orders."""
from __future__ import annotations

import asyncio
import logging
import re
import time
from collections import OrderedDict
from html import escape as h

from .accounts import format_pool_line, pool_burn_warnings
from .api import ApiError, Telegram, TelegramError
from .message_privacy import CREDENTIAL
from .brand import soft_notice
from .proxy_traffic import PROXY_BALANCE_PATH, shared_proxy_remaining


log = logging.getLogger(__name__)
REPEAT_SECONDS = 120
QUEUE_LIMIT = 100
URL = re.compile(r"""(?:https?|socks[45]h?)://[^\s<>"']+""",re.I)
TOKEN = re.compile(r'\b(?:tk_[A-Za-z0-9_-]{12,}|[0-9]{6,}:[A-Za-z0-9_-]{20,}|Bearer[ \t]+\S+)',re.I)
SENSITIVE_FIELD = re.compile(
    r'\b(?:set[-_ ]?cookie|cookies?|session[_-]?id(?:_ss)?|sid_guard|sid_tt|multi_sids|ttwid|mstoken|odin_tt|passport_csrf_token|'
    r'authorization|(?:x[-_ ]?)?api[-_ ]?key|(?:access|refresh)[-_ ]?token|'
    r'token|password|passwd|secret|proxy[-_ ]?(?:user(?:name)?|pass(?:word)?))'
    r"""["']?\s*[:=]""", re.I)
PROXY_LOGIN = re.compile(r'\b[A-Za-z0-9.-]+:[0-9]{1,5}:[^:\s]+:[^\s]+')


def diagnostic_value(value:object, limit:int=1000)->str:
    if not isinstance(value,str):return ''
    if match := SENSITIVE_FIELD.search(value):
        value = value[:match.start()]+'[реквизиты скрыты]'
    value = URL.sub('[ссылка скрыта]',value)
    value = TOKEN.sub('[токен скрыт]',value)
    value = CREDENTIAL.sub('[ключ скрыт]',value)
    cleaned = ' '.join(PROXY_LOGIN.sub('[прокси скрыт]',value).split())
    return cleaned if len(cleaned)<=limit else cleaned[:limit-1]+'…'


def diagnostic_text(value:object, limit:int=1000)->str:
    return h(diagnostic_value(value,limit))


def request_diagnostic(error:ApiError)->dict:
    fields={
        'code':diagnostic_value(error.code,100),
        'message':diagnostic_value(error.provider_message,650),
        'request_id':diagnostic_value(error.request_id,128),
        'scope':diagnostic_value(error.required_scope,65),
        'status':error.status,
    }
    return {key:value for key,value in fields.items() if value}


def execution_diagnostics(snapshot:dict)->list[tuple[str,str]]:
    rows=[]
    if detail:=diagnostic_value(snapshot.get('error'),650):
        rows.append(('Описание',detail))
    breakdown=snapshot.get('errorCounts')
    if isinstance(breakdown,list):
        for item in breakdown[:10]:
            if not isinstance(item,dict):continue
            code=diagnostic_value(item.get('code'),100)
            count=item.get('count')
            if code and type(count) is int and 0<count<=2**63-1:
                rows.append(('Код',f'{code} · {count}'))
    return rows


def diagnostic_section(rich:str,plain:str,rows:list[tuple[str,str]])->tuple[str,str]:
    if not rows:return rich,plain
    details=[h(label)+' · '+h(value) for label,value in rows[:6]]
    rich+='<details><summary>Диагностика API</summary>'+''.join('<p>'+line+'</p>' for line in details)+'</details>'
    plain+='\n\n<b>Диагностика API</b>\n'+'\n'.join(details)
    return rich,plain


def report_diagnostics(report:dict)->list[tuple[str,str]]:
    errors=report.get('errors')
    if not isinstance(errors,list):return []
    rows=[]
    for entry in errors[:6]:
        if not isinstance(entry,dict):continue
        detail=' · '.join(value for key in ('label','help') if (value:=diagnostic_value(entry.get(key),140)))
        code=diagnostic_value(entry.get('code'),70)
        if code or detail:rows.append((code or 'Описание',detail or '—'))
    return rows


class ProviderAlerts:
    def __init__(self, tg:Telegram, owner_id:int, *, outbox=None):
        self.tg = tg
        self.owner_id = owner_id
        self.outbox = outbox
        self.pending:asyncio.Queue[tuple[str,dict|None]] = asyncio.Queue(maxsize=QUEUE_LIMIT)
        self.recent:OrderedDict[tuple,float] = OrderedDict()
        self.proxy_balance_outages: set[str] = set()

    def offer(self, key:tuple, message:str, markup:dict|None=None, *, repeat_seconds:int=REPEAT_SECONDS)->None:
        now = time.monotonic()
        for expired, until in list(self.recent.items()):
            if until<=now:
                self.recent.pop(expired,None)
        if key in self.recent or (self.outbox is None and self.pending.full()):return
        # Bound memory even if many distinct requests fail during the cooldown.
        if len(self.recent)>=QUEUE_LIMIT*4:self.recent.popitem(last=False)
        self.recent[key] = now+repeat_seconds
        if self.outbox is not None:
            from hashlib import sha256
            digest = sha256(repr(key).encode()).hexdigest()
            self.outbox.enqueue(f"provider:{digest}:{int(time.time()) // repeat_seconds}",
                                self.owner_id, "operations", "Диагностика TikTok",
                                text=soft_notice(message), markup=markup)
        else:
            self.pending.put_nowait((message, markup))

    def proxy_balance_recovered(self, workspace: str, data: dict) -> None:
        try:
            shared_proxy_remaining(data)
        except ValueError:
            return
        if self.outbox is not None:
            self.outbox.clear_proxy_balance_outage(workspace)
        else:
            self.proxy_balance_outages.discard(workspace)

    def proxy_balance_failed(self, workspace: str, cabinet: str, error: ApiError) -> None:
        headline = 'Остаток прокси временно недоступен'
        detail = f'HTTP · {error.status}' if error.status else 'Нет ответа на запрос'
        text = f'<b>{headline}</b>\nКабинет · {h(cabinet)}\n{detail}'
        if self.outbox is not None:
            self.outbox.enqueue_proxy_balance_outage(workspace, self.owner_id, headline, soft_notice(text))
        elif workspace not in self.proxy_balance_outages and not self.pending.full():
            self.pending.put_nowait((text, None))
            self.proxy_balance_outages.add(workspace)

    def request(self, cabinet:str, method:str, path:str, error:ApiError, *, task_id:str='', workspace:str='',
                markup:dict|None=None, extra_lines:tuple[str,...]=())->None:
        if not error.from_provider and error.code!='connection_unavailable':return
        if (workspace and method.upper()=='GET' and path==PROXY_BALANCE_PATH
                and (500<=error.status<600 or error.code=='connection_unavailable')):
            self.proxy_balance_failed(workspace,cabinet,error)
            return
        operation = diagnostic_text(' '.join(filter(None,(method,path))),420)
        detail = diagnostic_text(error.provider_message,1500)
        code = diagnostic_text(error.code,128)
        rows = ['<b>Ошибка API Tokora</b>', 'Кабинет · '+h(cabinet),
                'Операция · <code>'+operation+'</code>', 'Код · <code>'+code+'</code>']
        if task_id:rows.insert(2,'Заказ · <code>'+h(task_id)+'</code>')
        if error.status:rows.append('HTTP · '+str(error.status))
        if request_id:=diagnostic_text(error.request_id,200):
            rows.append('ID запроса · <code>'+request_id+'</code>')
        if scope:=diagnostic_text(error.required_scope,100):
            rows.append('Нужно право · <code>'+scope+'</code>')
        if error.status==429 and error.rate_scope:
            rows.append('Лимит · <code>'+h(error.rate_scope)+'</code>')
        if extra_lines:
            rows.extend(extra_lines)
        if detail:rows.append('\n'+detail)
        key = (cabinet,operation,error.status,code,task_id,detail,error.required_scope,error.rate_scope)
        if method.upper()=='GET' and path=='/v1/tasks/slots' and (500<=error.status<600 or error.code=='connection_unavailable'):
            # A single slots outage can alternate between 502, 530 and timeouts.
            # Retain its first diagnostic; never treat the outage as free capacity.
            key = (workspace or cabinet, 'slots_gateway_unavailable')
            rows.append('Очередь приостановлена до восстановления ответа сервиса.')
            self.offer(key,'\n'.join(rows),markup=markup,repeat_seconds=1800)
            return
        if method.upper()=='POST' and path=='/v1/links/resolve' and error.status==400 and error.code=='short_link_unresolved':
            # This is actionable in the user's own order, not a cabinet failure.
            return
        self.offer(key,'\n'.join(rows),markup=markup)

    def launch(self,cabinet:str,task_id:str,error:ApiError,*,summary:dict[str,int]|None=None,markup:dict|None=None)->None:
        extra:list[str]=[]
        if error.status==409 and error.code=='accounts_burned':
            if summary and summary.get('total'):
                extra.append(f'Пул · <b>{h(format_pool_line(summary))}</b>')
                if summary.get('has_health'):
                    extra.append(f'Активных без текущих ошибок · <b>{summary.get("active_healthy", 0)}</b>')
                if warnings:=pool_burn_warnings(summary):
                    extra.append('На что обратить внимание · '+h(' · '.join(warnings)))
            extra.append('Открой заказ и проверь сессии. При повторном отказе передай в поддержку ID запроса.')
        self.request(cabinet,'POST','/v1/tasks',error,task_id=task_id,markup=markup,extra_lines=tuple(extra))

    def task(self, cabinet:str, task_id:str, snapshot:dict, previous_snapshot:dict|None=None)->None:
        if previous_snapshot and all(snapshot.get(key)==previous_snapshot.get(key)
                                     for key in ('state','error','errorCounts','failed')):
            return
        detail = diagnostic_text(snapshot.get('error'),900)
        codes = []
        breakdown = snapshot.get('errorCounts')
        if isinstance(breakdown,list):
            for item in breakdown:
                if not isinstance(item,dict):continue
                code = diagnostic_text(item.get('code'),100)
                count = item.get('count')
                if code and type(count) is int and 0<count<=2**63-1:
                    codes.append(f'<code>{code}</code> · {count}')
        failed = snapshot.get('failed')
        failed = failed if type(failed) is int and 0<failed<=2**63-1 else 0
        raw_state = snapshot.get('state')
        state = raw_state.strip().lower() if isinstance(raw_state,str) else ''
        if not (detail or codes or failed or state in ('failed','error','interrupted','completed_with_errors')):
            return
        rows = ['<b>Ошибки выполнения Tokora</b>', 'Кабинет · '+h(cabinet),
                'Заказ · <code>'+h(task_id)+'</code>']
        if upstream:=diagnostic_text(snapshot.get('id'),180):
            rows.append('ID выполнения · <code>'+upstream+'</code>')
        if detail:rows.append(detail)
        rows.extend(codes[:15])
        if len(codes)>15:rows.append(f'Других кодов · {len(codes)-15}')
        if not codes and failed:rows.append(f'Ошибок · {failed}')
        rendered = '\n'.join(rows)
        self.offer((cabinet,task_id,rendered),rendered)

    async def run(self)->None:
        while True:
            message, markup = await self.pending.get()
            message = soft_notice(message)
            for attempt in range(2):
                try:
                    if markup is not None:
                        await self.tg.send(self.owner_id,message,markup)
                    else:
                        await self.tg.send(self.owner_id,message)
                    break
                except TelegramError as error:
                    if not attempt and (error.code==429 or error.code>=500) and error.retry_after<=60:
                        await asyncio.sleep(max(1,error.retry_after))
                        continue
                    log.warning('Provider alert delivery failed: HTTP %d',error.code)
                    break
            await asyncio.sleep(1)
