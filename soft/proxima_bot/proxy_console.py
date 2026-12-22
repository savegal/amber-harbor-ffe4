"""Proxy inventory and maintenance controls for the owner of the shared cabinet."""
from __future__ import annotations

from dataclasses import dataclass
from hashlib import blake2s
import json
import re
from secrets import token_hex

from .accounts import check_status, has_proxy_binding, session_state
from .api import ACCOUNT_PAGE_SIZE, ApiError
from .bot import safe_api_error
from .db import now
from .flash import FLASH_STORE_TITLE
from .message_privacy import neutral_text
from .operations import VALID_ID
from .presentation import error_breakdown, h, keyboard, number, pagination, public_system_text, table_html
from .proxy_traffic import (PROXY_CHECK, PROXY_LIST, PROXY_SOURCE_LABELS, ensure_proxy_workspace_idle, format_proxy_bytes,
                            free_proxy_allowance, proxy_endpoint as _endpoint, proxy_row_status as _proxy_status,
                            require_check_idle)
from .proxy_upload import CabinetProxyUploadMixin, PROBE_BUTTON, UPLOAD
from .proxy_ui import FILTERS, MARKERS, PAGE_SIZE, ProxyPage, short_name
from .rich_ui import HOME_BACK, screen

PROXY_MENU = 'proxies'
FLASH_USAGE = ('Трафик Flash', 'flash:usage:0', None)
OWNER_REPORTS = [FLASH_USAGE]
OWNER_TRAFFIC = [('Баланс кабинета','px:balance',None), ('Трафик команды','traffic:admin:0',None)]
OWNER_TOOLS = [('↑ Импортировать','px:import','primary'), ('Личные прокси','pp:admin',None)]
SELECTION_LIMIT = 50
DRAFT_LIFETIME = 300
STATUS_LABELS = {'valid':'Работает', 'failed':'Ошибка подключения', 'unknown':'Без результата'}
CHECK_FINISHED = {
    'idle':'Ожидает запуска', 'unchecked':'Ожидает запуска',
    'done':'Завершена', 'finished':'Завершена', 'completed':'Завершена',
    'complete':'Завершена', 'success':'Завершена', 'stopped':'Остановлена', 'canceled':'Отменена',
    'cancelled':'Отменена', 'failed':'Ошибка проверки', 'error':'Ошибка проверки',
}


@dataclass(frozen=True)
class ProxyInventory:
    rows: dict[str,dict]
    own_only: bool
    tokora_lines: int


def valid_proxy_id(value:object)->bool:
    return isinstance(value,str) and bool(VALID_ID.fullmatch(value))


def _page_key(ids):
    return blake2s(':'.join(ids).encode(), digest_size=6).hexdigest()


def _check_state(status:dict)->str:
    state = status.get('state')
    return state.strip().lower() if isinstance(state,str) else ''


async def execute_pool_operation(api, db, plan:dict)->dict:
    operation=plan['operation']
    with db.account_action(None):
        if operation=='deleteAccountFoldersById':
            folder=plan['path'].rsplit('/',1)[-1]
            if db.member_import_folder_assignee(folder) is not None:
                raise ValueError('Сначала выбери другую папку импорта для трафера, которому назначена эта папка.')
        if operation in ('postAccountsDistributeProxies','postAccountsRebindProxies','deleteAccountsExpired'):
            if operation!='deleteAccountsExpired':
                db.require_unmanaged_proxies()
            if db.account_check_pending():
                raise ValueError('Дождись завершения проверки аккаунтов.')
            await ensure_proxy_workspace_idle(api,include_proxy_check=operation!='deleteAccountsExpired')
        if operation=='deleteAccountsExpired':
            assigned={row[0] for row in db.conn.execute('SELECT account_id FROM accounts')}
            if assigned:
                accounts=await api.accounts_in_folder(plan['params'].get('folder','all'))
                if any(session_state(accounts[aid])=='expired' for aid in assigned.intersection(accounts)):
                    raise ValueError('Сначала отвяжи истёкшие аккаунты из выбранной области от участников.')
        return await api.call(plan['method'],plan['path'],payload=plan['payload'],params=plan['params'],retries=0)


def _proxy_origin(row:dict, own_only:bool)->str:
    return 'Свой' if own_only or row.get('address') else 'Адрес скрыт'


def _country(row:dict)->str:
    country = row.get('countryCode')
    return country.upper() if isinstance(country,str) and re.fullmatch(r'[A-Za-z]{2}',country) else '—'


def _latency(row:dict)->str:
    latency = row.get('latencyMs')
    return f'{number(latency)} мс' if type(latency) is int and latency>=0 else '—'


def _date(app, stamp:object)->str:
    if type(stamp) is int and 0<stamp<32_503_680_000_000:
        return app.format_date(stamp//1000)
    return '—'


def proxy_details(app, row):
    details = [('Страна',_country(row)),('Задержка',_latency(row)),('Проверен',_date(app,row.get('checkedAt')))]
    return [(label,value) for label,value in details if value != '—']


def check_progress(status):
    checked,total = status.get('checked'),status.get('total')
    if type(checked) is int and type(total) is int and 0 <= checked <= total and total:
        return f'{number(checked)} из {number(total)}'
    return 'В работе'


def _check_started_at(status:dict)->int|None:
    stamp = status.get('startedAt')
    return stamp if type(stamp) is int and stamp>0 else None


async def proxy_inventory(api)->ProxyInventory:
    data = await api.call('GET',PROXY_LIST,retries=0)
    items = data.get('items')
    if not isinstance(items,list):
        raise ApiError('invalid_response')
    result = {}
    for item in items:
        if not isinstance(item,dict) or not valid_proxy_id(item.get('id')) or item['id'] in result:
            raise ApiError('invalid_response')
        result[item['id']] = item
    lines = data.get('tokoraLines')
    return ProxyInventory(result, data.get('ownOnly') is True, lines if type(lines) is int and lines>0 else 0)


async def request_proxy_check(api, ids:list[str]|None)->tuple[dict,bool]:
    status = await api.call('GET',PROXY_CHECK,retries=0)
    if check_status(status)=='active':
        return status,False
    require_check_idle(status,'прокси')
    inventory = await proxy_inventory(api)
    if not inventory.rows and not inventory.tokora_lines:
        raise ValueError('Добавь прокси перед проверкой.')
    if ids is not None and (not ids or not set(ids).issubset(inventory.rows)):
        raise ValueError('Список прокси изменился. Выбери записи заново.')
    payload = {'ids':ids} if ids is not None else {}
    result = await api.call('POST',PROXY_CHECK,payload=payload,retries=0)
    return result,True


async def account_for_proxy(api, aid:str)->dict:
    result = await api.call('GET','/v1/accounts/'+aid,retries=0)
    if result.get('accountId')!=aid:
        raise ApiError('invalid_response')
    return result


def proxy_assignee(db, aid:str)->int|None:
    return db.account_assignee(aid)


async def bind_account_proxy(api, db, aid:str, proxy_id:str|None, expected_assignee:int|None)->dict:
    if not valid_proxy_id(aid) or (proxy_id is not None and not valid_proxy_id(proxy_id)):
        raise ValueError('Проверь идентификаторы аккаунта и прокси.')
    with db.account_action(aid):
        db.require_unmanaged_account(aid)
        account = await account_for_proxy(api,aid)
        db.require_unmanaged_proxies([account.get('proxyId'),proxy_id])
        if proxy_id is not None:
            inventory = await proxy_inventory(api)
            if proxy_id not in inventory.rows:
                raise ValueError('Прокси больше нет в списке.')
            if db.managed_account_isolation():
                registered=db.conn.execute('SELECT user_id FROM personal_proxy_lines WHERE proxy_id=?',(proxy_id,)).fetchone()
                if registered and registered[0]!=expected_assignee:
                    raise ValueError('Этот прокси закреплён за другим пользователем.')
        await ensure_proxy_workspace_idle(api,include_proxy_check=False)
        if proxy_assignee(db,aid)!=expected_assignee:
            raise ValueError('Назначение аккаунта изменилось. Открой актуальную карточку.')
        body = {'proxyId':proxy_id} if proxy_id is not None else {'proxy':None}
        result = await api.call('PUT',f'/v1/accounts/{aid}/proxy',payload=body,retries=0)
        if result.get('accountId')!=aid:
            raise ApiError('invalid_response')
        return result


async def ensure_proxies_unbound(api, inventory:dict[str,dict], ids:list[str])->None:
    """Check documented account proxy values, refusing ambiguous bindings."""
    values = [inventory[pid].get('address') for pid in ids]
    endpoints = {_endpoint(value) for value in values}
    if None in endpoints:
        raise ValueError('У этих прокси адрес скрыт или не распознан. Проверь привязки в кабинете.')
    raw_values = {value.strip() for value in values}
    selected = set(ids)
    offset = 0
    seen = set()
    total = None
    while total is None or offset<total:
        page = await api.account_page(offset,ACCOUNT_PAGE_SIZE)
        items, page_total = page.get('accounts'), page.get('total')
        if (type(page_total) is not int or page_total<offset or not isinstance(items,list)
                or len(items)>ACCOUNT_PAGE_SIZE or offset+len(items)>page_total
                or (offset<page_total and not items)):
            raise ApiError('invalid_response')
        if total is not None and total!=page_total:
            raise ValueError('Список аккаунтов изменился. Проверь привязки и повтори удаление.')
        total = page_total
        for item in items:
            if not isinstance(item,dict) or not valid_proxy_id(item.get('accountId')):
                raise ApiError('invalid_response')
            aid = item['accountId']
            if aid in seen:
                raise ValueError('Список аккаунтов изменился. Проверь привязки и повтори удаление.')
            seen.add(aid)
            pid = item.get('proxyId')
            if pid is not None:
                if not valid_proxy_id(pid):raise ApiError('invalid_response')
                if pid in selected:
                    raise ValueError(f'Прокси привязан к аккаунту {aid}. Сначала измени или сними привязку.')
                continue
            if 'proxy' not in item:
                raise ApiError('invalid_response')
            value = item['proxy']
            if value is None or value=='':
                if 'proxyId' in item or not item.get('proxySource'):
                    continue
                raise ValueError('Часть привязок скрыта. Проверь эти прокси в кабинете.')
            if not isinstance(value,str):
                raise ApiError('invalid_response')
            value = value.strip()
            endpoint = _endpoint(value)
            if value in selected or value in raw_values or endpoint in endpoints:
                raise ValueError(f'Прокси привязан к аккаунту {aid}. Сначала измени или сними привязку.')
            if endpoint is None and value not in inventory:
                raise ValueError('Привязка пришла в неизвестном формате. Проверь её в кабинете.')
        offset += len(items)


class ProxyConsoleMixin(CabinetProxyUploadMixin):
    def proxy_store_controls(self, uid:int, *, purchase_source:str|None=None)->list[tuple[str,str,str|None]]:
        if getattr(self,'flash_store_hidden',False):
            return []
        controls=self.flash_shop_controls(uid)
        if not purchase_source:
            return controls
        checkout=[button for button in controls if button[1]=='pay:budget' or button[1].startswith('ws:budget:')]
        return checkout+[('Мои покупки',f'ws:proxy-purchases:{purchase_source}',None)]

    async def proxies(self, uid:int)->None:
        if self.owner(uid):
            draft = self.db.draft(uid)
            if draft and draft['mode']==UPLOAD:
                self.forget_proxy_preview()
                self.db.clear_draft(uid)
            elif draft and draft['mode']=='proxy_console' and draft['step']=='find':
                self.db.clear_draft(uid)
            try:
                return await self._proxy_list(uid,'all',0)
            except ApiError:
                rich,plain = screen('◈ Прокси кабинета',subtitle='Список прокси сейчас недоступен.')
                return await self.section_screen(uid,'proxies',rich,plain,self.owner_keyboard(
                    OWNER_REPORTS, [PROBE_BUTTON], OWNER_TRAFFIC, OWNER_TOOLS,
                    [('↻ Обновить список','proxies','primary'),('Ход проверки','px:status',None)], [HOME_BACK]))
        if not self.db.is_active(uid,self.cfg.owner_id):
            return await self.access(uid)
        if self.db.proxy_mode_for(uid)=='personal' and hasattr(self,'personal_proxy_callback'):
            return await self.personal_proxy_callback(uid,'pp:mine')
        try:
            accounts = await self.assigned_accounts(self.db.account_ids(uid))
        except ApiError:
            accounts = {}
        if not self.db.is_active(uid,self.cfg.owner_id):
            return await self.access(uid)
        assigned = set(self.db.account_ids(uid))
        available = [row for aid,row in accounts.items() if aid in assigned]
        mode = self.db.order_proxy_mode(uid)
        source = PROXY_SOURCE_LABELS.get(mode, 'Прокси кабинета')
        selected = getattr(self,'proxy_source_selected',lambda _uid:True)(uid)
        strict = self.db.requires_paid_tokora(uid,mode)
        rows = [('Для новых заказов' if selected else 'Просмотр', source), ('Назначено аккаунтов',number(len(assigned)))]
        workspace_aware=hasattr(self,'open_personal_import')
        if workspace_aware:
            rows.insert(1,('Кабинет',neutral_text(self.cabinet_name)))
        hints = []
        if available and strict:
            connected=sum(row.get('proxySource')=='tokora' for row in available)
            rows.append(('С обычными прокси',f'{connected} из {len(assigned)}'))
            if connected<len(available):
                hints.append('Часть аккаунтов без обычных прокси. Попроси владельца проверить привязки.')
        elif available:
            bound = sum(has_proxy_binding(row) for row in available)
            rows.append(('С привязкой прокси',number(bound)))
            if bound < len(available):
                rows.append(('Без привязки',number(len(available)-bound)))
        if len(assigned) != len(available):
            rows.append(('Данные по аккаунтам недоступны',number(len(assigned)-len(available))))
        elif not assigned:
            hints.append('Для первого заказа добавь аккаунты в разделе «Мои аккаунты».')
        stats = self.db.proxy_overview(uid)
        allowance = free_proxy_allowance(stats,mode)
        credit = stats['credit']
        pending = self.pending_invoice(uid,'proxy')
        purchases = self.pending_proxy_purchases(uid)
        waiting = sum(row['proxy_bytes'] for row in purchases if row['state']=='waiting')
        can_buy = pending or (self.proxy_payment_available(uid) and self.payment_client())
        if allowance is None and mode == 'purchased':
            rows.append(('Трафик на месяц','Без лимита'))
        elif allowance is not None:
            remaining = max(0,allowance-(stats['used']-stats['personal']))
            if allowance:
                rows.append(('Остаток на месяц',f'{format_proxy_bytes(remaining)} из {format_proxy_bytes(allowance)}'))
            if waiting:
                hints.append('Оплата получена. Сообщим, когда пакет станет доступен.')
            elif not remaining and not credit and not purchases:
                hints.append('Трафик закончился. ' + ('Открой счёт для пополнения.' if pending else
                    'Пополни трафик для новых заказов.' if can_buy else 'Обратись к владельцу для пополнения.'))
        if credit or can_buy or mode == 'purchased':
            rows.insert(1,('Доступно' if strict else 'Купленный трафик',format_proxy_bytes(credit)))
        if strict:
            rows.insert(2,('Расход за месяц',format_proxy_bytes(stats['used']-stats['personal'])))
        if stats['debt']:
            rows.append(('К погашению',format_proxy_bytes(stats['debt'])))
        if waiting:
            rows.append(('Ждёт зачисления',format_proxy_bytes(waiting)))
        if any(row['state']=='refund_requested' for row in purchases):
            rows.append(('Возврат','Заявка принята'))
        controls = []
        if purchases:
            controls.append([('Ожидающие покупки','pay:proxy:waiting','primary')])
        if can_buy:
            controls.append([('Открыть счёт за трафик' if pending else 'Купить обычные прокси','pay:proxy',None if purchases else 'success')])
        if not selected:
            hints.append('Покупка не меняет источник новых заказов.')
            controls.append([('Использовать обычные',f'ws:proxy-source:{self.proxy_workspace_id}','primary')])
        personal = getattr(self,'proxy_workspace_for',lambda _uid,_mode:None)(uid,'personal')
        allowed = (self.proxy_upload_enabled_for(uid,personal) if personal and hasattr(self,'proxy_upload_enabled_for')
                   else getattr(self,'proxy_import_policy',lambda _uid:True)(uid))
        if not selected:
            controls.append([('↶ Мои прокси','ws:proxy-home',None)])
        elif personal:
            controls.append([('Свои прокси',f'ws:proxy:{personal}',None)] +
                            ([('↑ Добавить свои',f'ws:proxy-import:{personal}',None)] if allowed else []))
        elif hasattr(self,'open_personal_import'):
            controls.append([('↑ Добавить свои','ws:proxy-import',None)])
        elif allowed:
            controls.append([('↑ Добавить свои','pp:import_info',None)])
        if workspace_aware and personal and not allowed:
            controls.append([('Статус импорта','ws:proxy-help',None)])
        elif not workspace_aware and not allowed:
            hints.append('Загрузка личных прокси выключена. Доступ может открыть владелец.')
        shop = [(label,route,None) for label,route,_ in self.proxy_store_controls(uid)]
        if can_buy and any(label==FLASH_STORE_TITLE for label,_,_ in shop):
            hints.append('Пакет прокси добавляет свои подключения. Пополнение трафика действует в этом кабинете.')
        controls.append(shop)
        controls.append([('▥ Расход','traffic:report',None)]+([('Мои аккаунты','accounts',None)] if selected else []))
        options = [('Выбрать источник','ws:proxy-source',None)] if selected and (workspace_aware or hasattr(self,'proxy_import_policy')) else []
        controls.append(options + [('↻ Обновить','proxies',None)])
        rich,plain = table_html('◈ Мои прокси',rows,'\n'.join(hints))
        navigation=[('↶ Назад','hub:back',None),('⌂ Главная','hub:main',None)] if self.cfg.hub_mode else [HOME_BACK]
        await self.section_screen(uid,'proxies',rich,plain,keyboard(*controls,navigation if selected or self.cfg.hub_mode else []))

    async def _proxy_list(self, uid:int, status:str, page:int, selection:dict|None = None, *, mark='')->None:
        inventory = await proxy_inventory(self.api)
        if not inventory.rows and selection:
            self.db.clear_draft(uid)
            selection = None
        states = {pid:_proxy_status(row) for pid,row in inventory.rows.items()}
        view = ProxyPage(states,status,page)
        selected = set(selection['ids']) if selection else set()
        if selection:
            token = selection['token']
            prefix = f'px:selection:{token}:'
            ids = [pid for _,pid in view.visible]
            if mark:
                if mark != _page_key(ids):
                    raise ValueError('Страница изменилась. Открой список и выбери прокси заново.')
                if selected.issuperset(ids):
                    selected.difference_update(ids)
                elif len(selected.union(ids)) <= SELECTION_LIMIT:
                    selected.update(ids)
                else:
                    raise ValueError(f'За один раз можно выбрать до {SELECTION_LIMIT} прокси.')
                selection['ids'] = [pid for pid in states if pid in selected]
                self.db.save_draft(uid,'proxy_console','select',selection)
            rich,plain = screen('◈ Выбор прокси',
                subtitle=f'Выбрано {len(selected)} из {SELECTION_LIMIT} возможных. Выбор сохраняется между страницами.')
            actions = []
            if ids:
                label = 'Снять выбор на странице' if selected.issuperset(ids) else 'Выбрать всю страницу'
                actions.append([(label,f'px:mark:{token}:{status}:{view.page}:{_page_key(ids)}',None)])
            before = []
            if selected:
                actions.append([('✓ Проверить выбранные','px:check_selected:'+token,'success')])
                if (all(_endpoint(inventory.rows.get(pid,{}).get('address')) for pid in selected)
                        and not self.db.purchased_proxy_count(json.dumps(selection['ids']))):
                    actions.append([('× Удалить выбранные','px:delete_selected:'+token+view.suffix,'danger')])
                else:
                    message = 'Удаление доступно только для своих прокси с открытым адресом.'
                    rich += '<footer>'+message+'</footer>'
                    plain += '\n'+message
            actions.append([('↶ Отменить выбор','px:cancel:'+token,None)])
        else:
            prefix = 'px:list:'
            summary = []
            notice = ''
            if self.db.owner_requires_pinned_proxies(uid):
                owned=self.db.owned_personal_proxies(uid,inventory.rows)
                summary.append(('Твои подтверждённые',number(len(owned))))
                summary.append(('Для твоих заказов','Только твои закреплённые прокси'))
            if inventory.rows:
                summary.append(('Рабочие', f'{number(view.counts["valid"])} из {number(len(states))}'))
                if status == 'failed' and view.total:
                    notice = 'Открой прокси для повторной проверки или нажми «Выбрать несколько».'
                elif status in ('all','unknown') and view.counts['unknown']:
                    notice = 'Статус «Без результата» относится к отдельной проверке соединения. Нажми «Проверить все».'
                elif status == 'all' and view.counts['failed']:
                    notice = 'Открой «Проблемы», чтобы проверить эти прокси по одному или выбрать несколько.'
            if inventory.tokora_lines:
                summary.append(('Линии общего пула',number(inventory.tokora_lines)))
                if not inventory.rows:
                    notice = 'Для этих линий доступна проверка всего пула. Результаты смотри в «Ход проверки».'
            checks = []
            if inventory.rows or inventory.tokora_lines:
                try:
                    progress = await self.api.call('GET',PROXY_CHECK,retries=0)
                except ApiError:
                    progress = {}
                if self.proxy_check_active(progress):
                    summary.append(('Проверка',check_progress(progress)))
                    notice = 'Открой «Ход проверки», чтобы следить за результатом.'
                    checks = [('↻ Ход проверки','px:status','primary')]
                else:
                    checks = [('✓ Проверить все','px:check','primary'),('Ход проверки','px:status',None)]
            else:
                notice = 'В кабинете пока нет прокси. Нажми «Импортировать» и пришли TXT или CSV.'
            if summary:
                rich,plain = table_html('◈ Прокси кабинета',summary,notice)
            else:
                rich,plain = screen('◈ Прокси кабинета',subtitle=notice)
            before = [OWNER_REPORTS,checks,[PROBE_BUTTON]]
            refresh = f'px:list:{status}:{view.page}' if view.suffix else 'proxies'
            tools = [('⌕ Найти по ID','px:find',None)] if len(states)>PAGE_SIZE else []
            if view.visible:
                tools.append(('▤ Выбрать несколько','px:select'+view.suffix,None))
            actions = [tools,OWNER_TRAFFIC,OWNER_TOOLS,[('↻ Обновить',refresh,None),HOME_BACK]]
            if not inventory.rows:
                return await self.section_screen(uid,'proxies',rich,plain,self.owner_keyboard(*before,*actions))

        cards = []
        for _,pid in view.visible:
            row = inventory.rows[pid]
            state = states[pid]
            if selection:
                marker = '✓' if pid in selected else '○'
                route = f'px:toggle:{token}:{status}:{view.page}:{pid}'
                label = f'{marker} {short_name(pid,16)} · {STATUS_LABELS[state]}'
                style = 'primary' if pid in selected else None
            else:
                route = 'px:item:'+pid+view.suffix
                details = [field for field in (_country(row),_latency(row)) if field != '—']
                if state != 'valid':
                    details = ['Ошибка' if state == 'failed' else 'Без результата']
                label = MARKERS[state]+' '+' · '.join([short_name(pid,18), *details])
                style = None
            if len(route.encode()) > 64:
                route = self.pack_owner_route(route)
            cards.append((label,route,style))
        items,text,rows = view.render(prefix,cards,selecting=bool(selection))
        await self.section_screen(uid,'proxies',rich+items,plain+text,self.owner_keyboard(*before,*actions),
                                  fallback_keyboard=self.owner_keyboard(*before,*rows,*actions))

    async def proxy_find(self,uid):
        if not self.owner(uid):
            return
        self.db.save_draft(uid,'proxy_console','find',{})
        rich,plain = screen('⌕ Поиск по ID',subtitle='Пришли ID прокси целиком или несколько символов из него.',
                            caption='Поиск идёт по всему кабинету. Логин, пароль и адрес присылать не нужно.')
        await self.tg.rich(uid,rich,plain,keyboard([('↶ Отмена','proxies',None)]))

    async def proxy_find_input(self,uid,draft,text):
        if not self.owner(uid):
            return
        back = [('↶ Прокси','proxies',None)]
        if now()-draft['updated_at']>DRAFT_LIFETIME:
            self.db.clear_draft(uid)
            return await self.say(uid,'Время поиска истекло.',keyboard([('⌕ Найти по ID','px:find',None)],back))
        query = text.strip()
        if not valid_proxy_id(query):
            return await self.say(uid,'Для поиска введи только ID или его часть. Подойдут латинские буквы, цифры, дефис и подчёркивание.',keyboard(back))
        try:
            inventory = await proxy_inventory(self.api)
        except ApiError:
            return await self.say(uid,'Список прокси временно недоступен. Повтори поиск позже.',keyboard(back))
        matches = [(index,pid) for index,pid in enumerate(inventory.rows) if query.lower() in pid.lower()]
        if query in inventory.rows or len(matches)==1:
            index,pid = (list(inventory.rows).index(query),query) if query in inventory.rows else matches[0]
            return await self._proxy_card(uid,pid,page=index//PAGE_SIZE,inventory=inventory)
        if not matches:
            return await self.say(uid,'Совпадений нет. Проверь ID или пришли более короткий фрагмент.',keyboard(back))
        hint = f'Показаны первые {PAGE_SIZE}. Пришли больше символов, чтобы уточнить поиск.' if len(matches)>PAGE_SIZE else 'Выбери прокси или уточни поиск.'
        rows = []
        for index,pid in matches[:PAGE_SIZE]:
            state = _proxy_status(inventory.rows[pid])
            rows.append([(f'{MARKERS[state]} {short_name(pid,32)}',f'px:item:{pid}:all:{index//PAGE_SIZE}',None)])
        rich,plain = screen('⌕ Поиск по ID',[('Совпадений',number(len(matches)))],caption=hint)
        await self.tg.rich(uid,rich,plain,self.owner_keyboard(*rows,back))

    async def show_proxy_balance(self,uid:int)->None:
        data = await self.api.call('GET','/v1/proxies/balance',retries=0)
        statuses = {'ok':'Доступен','low':'Заканчивается','exhausted':'Исчерпан','none':'Нет пакета'}
        status = data.get('status')
        if type(data.get('hasPackage')) is not bool or not isinstance(status,str) or status not in statuses:
            raise ApiError('invalid_response')
        rows = [('Пакет трафика',statuses[status])]
        if data['hasPackage']:
            for key,label in (('remainingBytes','Осталось'),('usedBytes','Использовано'),('limitBytes','Объём пакета')):
                amount = data.get(key)
                if type(amount) is not int or amount<0:raise ApiError('invalid_response')
                value = f'{amount/1_000_000_000:.2f} ГБ' if amount>=1_000_000_000 else f'{amount/1_000_000:.2f} МБ'
                rows.append((label,value.replace('.',',')))
        rich,plain = table_html('◈ Баланс кабинета',rows,
            'Здесь учтены пакеты кабинета. Остатки по отдельным тарифам смотри в разделе «Трафик Flash».')
        await self.tg.rich(uid,rich,plain,self.owner_keyboard(
            [FLASH_USAGE,('Трафик команды','traffic:admin:0',None)],
            [('↻ Обновить','px:balance',None),('↶ Прокси',PROXY_MENU,None)]))

    async def _proxy_card(self, uid:int, pid:str, status='all', page=0, *, inventory=None)->None:
        draft = self.db.draft(uid)
        if draft and draft['mode']=='proxy_console' and draft['step']=='find':
            self.db.clear_draft(uid)
        inventory = inventory or await proxy_inventory(self.api)
        row = inventory.rows.get(pid)
        if row is None:
            raise ValueError('Прокси больше нет в списке. Обнови раздел.')
        state = _proxy_status(row)
        values = [('Статус',STATUS_LABELS[state]),('ID',pid),('Источник',_proxy_origin(row,inventory.own_only))]
        values.extend(proxy_details(self,row))
        values.append(('Реквизиты','Настроены' if row.get('hasCredentials') is True else 'Нет данных'))
        managed = self.db.purchased_proxy_count(json.dumps([pid]))
        notice = 'Подключение из купленного пакета. Замену подтверждает покупатель.' if managed else ''
        if not notice and state != 'valid':
            notice = 'Нажми «Проверить», чтобы получить свежий результат для этого прокси.'
        rich,plain = table_html('◈ Карточка прокси',values,notice)
        suffix = '' if status == 'all' and not page else f':{status}:{page}'
        remove = [('× Удалить','px:delete:'+pid+suffix,'danger')] if not managed and _endpoint(row.get('address')) else []
        await self.tg.rich(uid,rich,plain,self.owner_keyboard(
            [('✓ Проверить','px:check_one:'+pid,'primary')],remove,
            [('↶ К списку',f'px:list:{status}:{page}',None)]))

    @staticmethod
    def proxy_check_active(status:dict)->bool:
        state = check_status(status)
        if state=='active':
            return True
        if state=='idle':
            return False
        checked,total = status.get('checked'),status.get('total')
        return bool(status.get('startedAt') and type(checked) is int and type(total) is int and 0<=checked<total)

    def render_proxy_check(self, status:dict)->tuple[str,str,dict]:
        active = self.proxy_check_active(status)
        check_state = _check_state(status)
        state = 'В работе' if active else CHECK_FINISHED.get(check_state,'Состояние уточняется')
        rows = [('Статус',state)]
        checked,total = status.get('checked'),status.get('total')
        if type(checked) is int and type(total) is int and 0 <= checked <= total and total:
            rows.append(('Проверено',f'{number(checked)} / {number(total)} · {checked*100//total}%'))
        for key,label in (('valid','Рабочие'),('failed','Ошибки'),('expired','Недоступны'),
                          ('waiting','Ожидают'),('averageMs','Среднее время · мс')):
            if type(status.get(key)) is int:
                rows.append((label,number(status[key])))
        started = _date(self,status.get('startedAt'))
        if started!='—':
            rows.append(('Начата',started))
        errors = status.get('errors')
        if isinstance(errors,dict):
            grouped = error_breakdown([{'code':code,'count':amount} for code,amount in errors.items()])
            if grouped:
                rows.append(('Причины',' · '.join(f'{label} {number(total)}' for label,total in grouped.items())))
        caption = ('Прогресс обновляется автоматически.' if active else
                   'В кабинете пока нет результатов проверки прокси.' if check_state=='unchecked' else
                   'Здесь показана сводка последней проверки.')
        rich,plain = table_html('✓ Проверка прокси',rows,caption)
        if active:
            controls = [('■ Остановить','px:stop','danger')] if _check_started_at(status) is not None else []
            if not controls:
                note = 'Для остановки этой проверки открой кабинет.'
                rich += f'<p>{note}</p>'
                plain += '\n\n'+note
        else:
            controls = [('✓ Проверить все','px:check','primary')]
        failed = status.get('failed')
        problems = [('! Проблемы','px:list:failed:0',None)] if not active and type(failed) is int and failed > 0 else []
        return rich,plain,keyboard(controls,problems,[('↻ Обновить','px:status',None),('↶ Прокси',PROXY_MENU,None)])

    async def show_proxy_check(self, uid:int)->None:
        if not self.owner(uid):
            return
        status = await self.api.call('GET',PROXY_CHECK,retries=0)
        await self.live_cards.open_proxy_check(uid,status)

    async def start_proxy_check(self, uid:int, ids:list[str]|None = None)->None:
        if not self.owner(uid):
            return
        try:
            with self.db.account_action(None):
                result,started = await request_proxy_check(self.api,ids)
        except ApiError as exc:
            if (exc.status, exc.code) != (409, 'bot_proxies_check_unavailable'):
                raise
            return await self.say(uid, '<b>Tokora не запустил проверку</b>\n\n'
                'Данные для подключения к этим прокси хранятся в TT-боте. '
                'Если у тебя есть адреса и данные для входа, загрузи их в «Проверить по списку».',
                keyboard([PROBE_BUTTON], [('↶ Прокси',PROXY_MENU,None)]))
        if started:
            self.db.log(uid,'proxies_check',str(len(ids)) if ids is not None else 'all')
        await self.live_cards.open_proxy_check(uid,result)

    async def prompt_stop_proxy_check(self, uid:int)->None:
        if not self.owner(uid):
            return
        status = await self.api.call('GET',PROXY_CHECK,retries=0)
        if not self.proxy_check_active(status):
            return await self.live_cards.open_proxy_check(uid,status)
        started_at = _check_started_at(status)
        if started_at is None:
            return await self.live_cards.open_proxy_check(uid,status)
        await self._proxy_confirmation(uid,'stop',{'started_at':started_at},
                                       'Остановить текущую проверку прокси?',danger=True)

    def _proxy_draft(self, uid:int, token:str, step:str)->dict:
        draft = self.db.draft(uid)
        if (not draft or draft['mode']!='proxy_console' or draft['step']!=step
                or draft['data'].get('token')!=token or now()-draft['updated_at']>DRAFT_LIFETIME):
            raise ValueError('Экран устарел. Открой раздел и повтори действие.')
        return draft['data']

    async def _proxy_confirmation(self, uid:int, action:str, data:dict, text:str, *, danger:bool = False)->None:
        token = token_hex(8)
        self.db.save_draft(uid,'proxy_console','confirm',{**data,'token':token,'action':action})
        label = {'stop':'Остановить проверку','delete':f'Удалить · {len(data.get("ids",[]))}',
                 'bind':'Снять привязку' if danger else 'Привязать прокси'}[action]
        await self.say(uid,'<b>Подтверждение</b>\n\n'+text,keyboard(
            [(label,'px:confirm:'+token,'danger' if danger else 'primary')],
            [('↶ Отмена','px:cancel:'+token,None)]))

    async def _prompt_delete_proxies(self, uid:int, ids:list[str], *, multiple=False, status='all', page=0)->None:
        inventory = (await proxy_inventory(self.api)).rows
        if not ids or not set(ids).issubset(inventory):
            raise ValueError('Список прокси изменился. Выбери записи заново.')
        if any(not _endpoint(inventory[pid].get('address')) for pid in ids):
            raise ValueError('У части выбранных прокси адрес скрыт. Их удаление доступно в кабинете.')
        self.db.require_unmanaged_proxies(ids)
        shown = ', '.join(h(short_name(pid,32)) for pid in ids[:5])
        remainder = f' и ещё {len(ids)-5}' if len(ids)>5 else ''
        await self._proxy_confirmation(uid,'delete',dict(ids=ids,multiple=multiple,status=status,page=page),
            f'Удалить прокси ({number(len(ids))})?\n<code>{shown}</code>{remainder}\n\n'
            'Перед удалением проверю активные задачи и привязки аккаунтов.',danger=True)

    async def _proxy_bind_picker(self, uid:int, aid:str, page:int)->None:
        account = await account_for_proxy(self.api,aid)
        if self.db.account_in_use(aid):
            raise ValueError('Аккаунт участвует в задаче. Дождись завершения.')
        inventory = await proxy_inventory(self.api)
        proxies = sorted(inventory.rows, key=lambda pid: _proxy_status(inventory.rows[pid])!='valid')
        page = min(page,max(0,(len(proxies)-1)//PAGE_SIZE))
        rows = []
        for pid in proxies[page*PAGE_SIZE:(page+1)*PAGE_SIZE]:
            proxy = inventory.rows[pid]
            state = _proxy_status(proxy)
            title = f'{MARKERS[state]} {short_name(pid,16)} · {STATUS_LABELS[state]}'
            if account.get('proxyId') == pid:
                title += ' · Текущий'
            rows.append([(title,f'px:bind_to:{aid}:{pid}',None)])
        rows.append(pagination(f'px:bind:{aid}:',page,(page+1)*PAGE_SIZE<len(proxies)))
        if has_proxy_binding(account):
            rows.append([('× Снять привязку','px:unbind:'+aid,'danger')])
        rows.append([('↶ Аккаунт','account:'+aid,None)])
        text = f'<b>◈ Прокси аккаунта</b>\n\nАккаунт <code>{h(aid)}</code> · страница {page+1}\n\n'
        if proxies:
            text += 'Выбери прокси из кабинета.'
        elif inventory.tokora_lines:
            text += 'Доступен общий пул. Его линии показаны без отдельных ID.'
        else:
            text += 'В кабинете пока нет доступных прокси.'
        await self.say(uid,text,self.owner_keyboard(*rows))

    async def set_account_proxy(self, uid:int, aid:str, proxy_id:str|None)->None:
        """Show a one-use confirmation for both the button flow and /accountproxy."""
        if not self.owner(uid):
            return
        if not valid_proxy_id(aid) or (proxy_id is not None and not valid_proxy_id(proxy_id)):
            raise ValueError('Проверь идентификаторы аккаунта и прокси.')
        await account_for_proxy(self.api,aid)
        if self.db.account_in_use(aid):
            raise ValueError('Аккаунт участвует в задаче. Дождись завершения.')
        if proxy_id is not None:
            inventory = (await proxy_inventory(self.api)).rows
            if proxy_id not in inventory:
                raise ValueError('Прокси больше нет в списке.')
        action = f'Привязать прокси <code>{h(proxy_id)}</code>' if proxy_id is not None else 'Снять привязку прокси'
        await self._proxy_confirmation(uid,'bind',
            {'aid':aid,'proxy_id':proxy_id,'assignee':proxy_assignee(self.db,aid)},
            f'{action} для аккаунта <code>{h(aid)}</code>?',danger=proxy_id is None)

    async def _apply_proxy_confirmation(self, uid:int, token:str)->None:
        data = self._proxy_draft(uid,token,'confirm')
        self.db.clear_draft(uid)
        if data['action']=='stop':
            with self.db.account_action(None,allow_in_flight=True):
                status = await self.api.call('GET',PROXY_CHECK,retries=0)
                active = self.proxy_check_active(status)
                if active:
                    if _check_started_at(status)!=data['started_at']:
                        raise ValueError('Запущена другая проверка. Открой её карточку.')
                    await self.api.call('DELETE',PROXY_CHECK,retries=0)
            if not active:
                return await self.live_cards.open_proxy_check(uid,status)
            self.db.log(uid,'proxies_check_stop')
            return await self.show_proxy_check(uid)
        if data['action']=='bind':
            aid,proxy_id = data['aid'],data['proxy_id']
            result = await bind_account_proxy(self.api,self.db,aid,proxy_id,data['assignee'])
            self.db.log(uid,'account_proxy_changed',aid)
            return await self.account_info(uid,aid,result)
        if data['action']=='delete':
            await self._delete_proxies(uid,data['ids'])

    async def _delete_proxies(self, uid:int, ids:list[str])->None:
        with self.db.account_action(None):
            self.db.require_unmanaged_proxies(ids)
            if self.db.account_check_pending():
                raise ValueError('Проверка аккаунтов ещё выполняется или ожидает подтверждения.')
            inventory = (await proxy_inventory(self.api)).rows
            if not ids or not set(ids).issubset(inventory):
                raise ValueError('Список прокси изменился. Выбери записи заново.')
            await ensure_proxies_unbound(self.api,inventory,ids)
            await ensure_proxy_workspace_idle(self.api)
            await self.api.call('DELETE',PROXY_LIST,payload={'ids':ids},retries=0)
        self.db.log(uid,'proxies_delete',str(len(ids)))
        await self.say(uid,f'✓ Удалено прокси: <b>{number(len(ids))}</b>.',keyboard([('↶ Прокси',PROXY_MENU,None)]))

    async def proxy_console_callback(self, uid:int, data:str)->bool:
        if not data.startswith('px:'):
            return False
        if not self.owner(uid):
            return True
        _,action,*args = data.split(':')
        try:
            await self._proxy_action(uid,action,args)
        except ApiError as exc:
            message = safe_api_error(exc.code)
            if exc.status==403:
                message = 'У ключа API нет права на эту операцию или на одну из проверок перед ней.'
            if exc.request_id:
                message += f'\nID запроса · <code>{h(public_system_text(exc.request_id))}</code>'
            await self.say(uid,message,keyboard([('↶ Прокси',PROXY_MENU,None)]))
        except ValueError as exc:
            await self.say(uid,h(exc),keyboard([('↶ Прокси',PROXY_MENU,None)]))
        return True

    async def _proxy_action(self, uid:int, action:str, args:list[str])->None:
        if not args:
            handlers = {'status':self.show_proxy_check,'check':self.start_proxy_check,'find':self.proxy_find,
                        'stop':self.prompt_stop_proxy_check,'cli':self.prompt_proxy_upload,'import':self.prompt_proxy_upload,
                        'balance':self.show_proxy_balance,'probe':self.prompt_proxy_probe}
            if action in handlers:
                return await handlers[action](uid)
        if action=='save_import' and len(args)==1:
            return await self.confirm_proxy_upload(uid,args[0])
        if action in ('list','select') and len(args)==2 and args[0] in FILTERS and re.fullmatch(r'[0-9]{1,5}',args[1]):
            if action=='select':
                return await self._start_proxy_selection(uid,args[0],int(args[1]))
            return await self._proxy_list(uid,args[0],int(args[1]))
        if (action in ('item','delete','delete_selected') and len(args)==3 and valid_proxy_id(args[0])
                and args[1] in FILTERS and re.fullmatch(r'[0-9]{1,5}',args[2])):
            if action!='item':
                multiple = action=='delete_selected'
                ids = self._proxy_draft(uid,args[0],'select')['ids'] if multiple else [args[0]]
                return await self._prompt_delete_proxies(uid,ids,multiple=multiple,status=args[1],page=int(args[2]))
            return await self._proxy_card(uid,args[0],args[1],int(args[2]))
        if action in ('item','check_one','delete','unbind') and len(args)==1 and valid_proxy_id(args[0]):
            pid = args[0]
            if action=='item':
                return await self._proxy_card(uid,pid)
            if action=='check_one':
                return await self.start_proxy_check(uid,[pid])
            if action=='delete':
                return await self._prompt_delete_proxies(uid,[pid])
            return await self.set_account_proxy(uid,pid,None)
        if action=='bind' and len(args) in (1,2) and valid_proxy_id(args[0]):
            if len(args)==1 or re.fullmatch(r'[0-9]{1,5}',args[1]):
                return await self._proxy_bind_picker(uid,args[0],int(args[1]) if len(args)==2 else 0)
        if action=='bind_to' and len(args)==2 and all(valid_proxy_id(arg) for arg in args):
            return await self.set_account_proxy(uid,args[0],args[1])
        if action=='confirm' and len(args)==1:
            return await self._apply_proxy_confirmation(uid,args[0])
        if action=='cancel' and len(args)==1:
            draft = self.db.draft(uid)
            if draft and draft['mode']=='proxy_console' and draft['data'].get('token')==args[0]:
                self.db.clear_draft(uid)
                if draft['step']=='select':
                    return await self._proxy_list(uid,*draft['data'].get('origin',('all',0)))
                if draft['data'].get('action')=='bind':
                    return await self._proxy_bind_picker(uid,draft['data']['aid'],0)
                if draft['data'].get('action')=='stop':
                    return await self.show_proxy_check(uid)
                if draft['data'].get('action')=='delete':
                    data = draft['data']
                    status,page = data.get('status','all'),data.get('page',0)
                    if data.get('multiple'):
                        return await self._start_proxy_selection(uid,status,page,data['ids'])
                    return await self._proxy_card(uid,data['ids'][0],status,page)
            return await self.proxies(uid)
        await self._proxy_selection(uid,action,args)

    async def _start_proxy_selection(self, uid, status, page, ids=None):
        data = {'token':token_hex(8),'ids':ids or [],'origin':[status,page]}
        self.db.save_draft(uid,'proxy_console','select',data)
        return await self._proxy_list(uid,status,page,data)

    async def _proxy_selection(self, uid:int, action:str, args:list[str])->None:
        if action=='select' and not args:
            return await self._start_proxy_selection(uid,'all',0)
        if action in ('selection','toggle','mark') and len(args)==(3 if action=='selection' else 4):
            token,status,page = args[:3]
            if status not in FILTERS or not re.fullmatch(r'[0-9]{1,5}',page):
                return
            data = self._proxy_draft(uid,token,'select')
            if action=='mark':
                if re.fullmatch(r'[0-9a-f]{12}',args[3]):
                    return await self._proxy_list(uid,status,int(page),data,mark=args[3])
                return
            if action=='toggle':
                pid = args[3]
                if not valid_proxy_id(pid):
                    return
                if pid in data['ids']:
                    data['ids'].remove(pid)
                elif len(data['ids'])<SELECTION_LIMIT:
                    data['ids'].append(pid)
                else:
                    raise ValueError(f'За один раз можно выбрать до {SELECTION_LIMIT} прокси.')
                self.db.save_draft(uid,'proxy_console','select',data)
            return await self._proxy_list(uid,status,int(page),data)
        if action in ('check_selected','delete_selected') and len(args)==1:
            data = self._proxy_draft(uid,args[0],'select')
            if action=='delete_selected':
                return await self._prompt_delete_proxies(uid,data['ids'],multiple=True)
            self.db.clear_draft(uid)
            await self.start_proxy_check(uid,data['ids'])
