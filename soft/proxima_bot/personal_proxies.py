import asyncio
from collections import Counter
from datetime import datetime
from hashlib import blake2s
from ipaddress import ip_address
import re
from secrets import token_hex
from zoneinfo import ZoneInfo
from .proxy_upload import parse_proxy_list, proxy_versions, read_proxy_input

from .accounts import check_status
from .api import ApiError, Telegram, TelegramError
from .db import MAX_USER_ID, OPEN_STATES, now
from .message_privacy import FLASH_PROVIDER_URL, PROXY_IMPORT_TIP, neutral_text
from .presentation import h, keyboard, pagination, rich_table, table_html
from .proxy_console import DRAFT_LIFETIME, check_progress, ensure_proxies_unbound, proxy_details, valid_proxy_id
from .proxy_traffic import (LITE_ACTIVATING, LITE_CHECKING, LITE_EXHAUSTED, LITE_FAILED, assign_personal_proxies,
                            ensure_proxy_workspace_idle, format_proxy_bytes, personal_account_has_proxy, personal_binding_ready, personal_proxy_inventory,
                            proxy_endpoint, proxy_row_status)
from .proxy_ui import FILTERS, MARKERS, ProxyPage, short_name
from .rich_ui import HOME_BACK, screen


IMPORT_LIMIT = 5000
FILE_LIMIT = 3 * 1024 * 1024
IMPORT_BATCH = 100
INPUT_TTL = 600
STATUS = {'valid':'Работает','failed':'Ошибка подключения','unknown':'Нет результата',
          LITE_CHECKING:'Уточняем статус', LITE_EXHAUSTED:'Трафик закончился', LITE_FAILED:'Прокси не работает',
          LITE_ACTIVATING:'Трафик ждёт активации'}
GROUP = {LITE_FAILED:'failed', LITE_EXHAUSTED:'failed', LITE_CHECKING:'unknown', LITE_ACTIVATING:'unknown'}
REMOVE_DRAFT = 'personal_proxy_remove'


def _proxy_ref(pid):
    # Reserve room for the current filter and page within a 64-byte callback.
    return pid if len(pid) <= 36 else '~' + blake2s(pid.encode(),digest_size=12).hexdigest()


def _resolve_ref(inventory, ref):
    if not ref.startswith('~'):
        return ref if ref in inventory else None
    return next((pid for pid in inventory if _proxy_ref(pid)==ref),None)


def _personal_route(status, page):
    return 'pp:mine' if status == 'all' and not page else f'pp:list:{status}:{page}'


def _address(row):
    host,port = proxy_endpoint(row['address'])
    return f'[{host}]:{port}' if ':' in host else f'{host}:{port}'


def _proxy_version(row):
    identity = f'{row.get("createdAt")}:{row["address"]}'
    return blake2s(identity.encode(),digest_size=16).hexdigest()


def parse_personal_proxies(text):
    return parse_proxy_list(text, IMPORT_LIMIT)


class PersonalProxiesMixin:
    _personal_bind_retry = None
    def personal_proxy_access(self, uid):
        return (self.db.proxy_mode_for(uid)=='personal' and self.db.is_active(uid,self.cfg.owner_id)
                and getattr(self,'personal_proxy_target_allowed',lambda _uid:False)(uid))

    def personal_proxy_viewable(self, uid, member):
        return self.personal_proxy_access(uid) or (self.owner(uid) and member is not None
            and getattr(self,'personal_proxy_target_allowed',lambda _uid:False)(member))

    def personal_proxy_uploads_enabled(self,uid):
        legacy=bool(self.db.personal_proxy_config()['uploads_enabled'])
        policy=getattr(self,'proxy_import_policy',None)
        return policy(uid,legacy) if policy else legacy

    async def personal_proxy_admin(self, uid):
        if not self.owner(uid):
            return
        cfg=self.db.personal_proxy_config()
        member=cfg['member_id']
        enabled=bool(member and self.personal_proxy_uploads_enabled(member))
        values=[('Трафер',self._member_label(member) if member else 'Пул пока не подключён'),
                ('Загрузка личных прокси','Разрешена' if enabled else 'Выключена')]
        rows=[]
        if member:
            imports=self.db.conn.execute('''SELECT COUNT(*),COALESCE(SUM(added),0),COALESCE(SUM(duplicates),0),
                COALESCE(SUM(invalid),0) FROM personal_proxy_imports WHERE user_id=?''',(member,)).fetchone()
            stats=self.db.proxy_overview(member)
            values.extend(zip(('Загрузок','Добавлено','Дубликатов','Ошибок формата'),imports))
            values.append(('Подтверждённый личный расход за месяц',format_proxy_bytes(stats['personal'])))
            policy_route=(f'ws:proxy-policy:{member}' if hasattr(self,'proxy_import_policy')
                          else f'pp:uploads:{int(not enabled)}')
            rows=[[('Правило трафера' if hasattr(self,'proxy_import_policy') else
                    ('Запретить загрузку' if enabled else 'Разрешить загрузку'),policy_route,'primary')],
                  [('Состояние личных прокси','pp:mine',None)]]
        elif getattr(self,'personal_proxy_workspace_ready',lambda:False)():
            rows.append([('Подключить трафера','pp:attach','primary')])
        elif hasattr(self,'proxy_import_policy'):
            values=[('Подключение и импорт','Открой список траферов')]
        else:
            values.append(('Для подключения','Открой отдельный кабинет через /workspaces'))
        if hasattr(self,'proxy_import_policy'):
            rows.insert(0,[('Выбрать трафера','ws:proxy-policy:members:0','primary'),
                           ('Общее правило','ws:proxy-policy',None)])
        rich,plain=screen('Личные прокси · управление',values,caption='Личный кабинет обслуживает одного трафера.')
        await self.tg.rich(uid,rich,plain,keyboard(*rows,[('↶ Прокси','proxies',None),('Трафик команды','traffic:admin:0',None)]))

    async def personal_proxy_accounts(self, uid):
        ids = self.db.account_ids(uid)
        if not ids:
            return {},0
        try:
            accounts = await self.api.accounts_for(ids)
        except ApiError:
            return None,len(ids)
        if set(self.db.account_ids(uid)) != set(ids) or any(
                accounts.get(aid,{}).get('accountId') != aid for aid in ids):
            return None,len(ids)
        return accounts,len(ids)

    async def personal_package_rows(self, uid, managed, accounts, inventory, purchased, limit, page):
        groups = {}
        tracked = self.db.conn.execute('''SELECT i.source,i.plan_id,l.proxy_id
                FROM flash_lite_imports i JOIN flash_lite_lines l USING(client_id)
                WHERE i.user_id=? AND i.registered=1 ORDER BY l.created_at,i.client_id,l.proxy_id''',(uid,)) if managed else ()
        for row in tracked:
            groups.setdefault((row['source'],row['plan_id']),set()).add(row['proxy_id'])
        bindings = (Counter(row['proxyId'] for row in accounts.values() if isinstance(row.get('proxyId'),str))
                    if accounts is not None else None)

        def connected(ids):
            return sum(bindings[pid] for pid in ids) if bindings is not None else '—'

        packages = list(enumerate(groups.items(),1))
        page=min(page,max(0,(len(packages)-1)//limit))
        rows = []
        for index, ((source,plan),ids) in packages[::-1][page*limit:(page+1)*limit]:
            usage = await managed.usage(source,plan)
            balance = 'Уточняется'
            connected_count=connected(ids)
            if usage and usage.remaining is not None:
                balance = format_proxy_bytes(usage.remaining)
                if usage.limit is not None:
                    balance += ' / ' + format_proxy_bytes(usage.limit)
                if usage.queued:
                    balance += ' · ждёт '+format_proxy_bytes(usage.queued)
                elif type(connected_count) is int and connected_count>0 and usage.limit and 0 < usage.remaining*5 <= usage.limit:
                    balance += ' · мало трафика'
            rows.append((f'Flash №{index}',balance,connected_count))
        if own := inventory.keys()-purchased:
            rows.append(('Свои прокси','—',connected(own)))
        return rows,len(packages),page

    async def personal_proxy_screen(self, uid, page=0, *, status='all', note='', return_workspace='', listing=True,
                                    packages=False, cached=False, render_only=False):
        owner = self.owner(uid)
        selected = getattr(self,'proxy_source_selected',lambda _uid:True)(uid)
        trial=self.db.proxy_trial(uid)
        member = uid if trial else self.db.personal_proxy_config()['member_id']
        if not self.personal_proxy_viewable(uid,member):
            if owner or member == uid:
                return await self.say(uid,'Личные прокси сейчас недоступны. Проверь подключение кабинета.',keyboard([HOME_BACK]))
            return
        summary = not listing and not packages and not return_workspace and not note
        if not hasattr(self,'_personal_proxy_cache'):
            self._personal_proxy_cache={}
        cached_view=self._personal_proxy_cache.get(uid) if summary and cached else None
        if selected and cached_view and isinstance(self.tg,Telegram) and 0 <= now()-cached_view[0] <=120 and not self.home_cover('proxies'):
            stamp,(rich,plain,markup)=cached_view
            freshness=f'Данные из кеша · {now()-stamp} сек. назад. Обновляем…'
            view=(rich+'<footer>'+h(freshness)+'</footer>',plain+'\n\n'+h(freshness),markup)
            return await self.live_cards.open_personal_proxy_summary(uid,view)
        back = ('↶ Управление','pp:admin',None) if owner else HOME_BACK
        return_row=[('↶ Мои прокси','ws:proxy-home',None)] if not selected and not owner else []
        enabled = not owner and self.personal_proxy_uploads_enabled(uid)
        hide_flash = getattr(self,'flash_store_hidden',False)
        imports,finance,source = [],[],[]
        if not owner:
            if enabled:
                imports = [('Проверить файл' if trial and trial['permit_until']<=now() else '↑ Добавить свои','pp:upload',None)]
            finance = [('Мой трафик','traffic',None)]+([('Мои аккаунты','accounts',None)] if selected else [])
            traffic = getattr(self,'proxy_workspace_for',lambda _uid,_mode:None)(uid,'shared')
            if traffic and selected:
                source.append(('Обычные прокси',f'ws:proxy:{traffic}',None))
            if hasattr(self,'proxy_import_policy'):
                source.append(('Выбрать источник','ws:proxy-source',None))
                if not enabled:
                    imports = [('Статус импорта','ws:proxy-help',None)]
        managed = getattr(self, 'flash_lite', None)
        purchased = managed.managed_ids(member) if managed else set()
        sources = managed.purchase_sources(uid) if purchased and not owner else []
        shop = [] if owner else self.proxy_store_controls(uid,purchase_source=sources[0] if len(sources)==1 else None)
        async def read_check():
            try:
                return await self.api.call('GET','/v1/proxies/check',retries=0)
            except ApiError:
                return {}

        try:
            (inventory,only),check,account_state=await asyncio.gather(
                personal_proxy_inventory(self.api,require_only=bool(trial)),read_check(),self.personal_proxy_accounts(uid)
                if not owner else asyncio.sleep(0,result=(None,0)))
        except (ApiError,ValueError):
            if render_only:
                raise ApiError('proxy_summary_unavailable') from None
            rich,plain = screen('Свои прокси',subtitle=note or ('Тест · только проверка файла без загрузки в кабинет.' if trial else ''),
                caption='Покупать прокси для проверки не нужно. Для запуска заказов пока не подтверждена изоляция.' if trial else
                        'Не удалось проверить личный кабинет. Запуск доступен только в режиме «Только свои прокси».')
            controls=keyboard([('↻ Обновить список',_personal_route(status,page),'primary')],
                              shop,imports,finance,source,return_row,[back])
            if not owner and not trial:
                rich+='<p>'+PROXY_IMPORT_TIP+'</p>'
                plain+='\n\n'+PROXY_IMPORT_TIP
                controls['inline_keyboard'].insert(-1,[{'text':'🌐 Сайт Flash','url':FLASH_PROVIDER_URL}])
            return await self.section_screen(uid,'proxies',rich,plain,controls)
        if not owner:
            size=len(inventory)
            inventory = self.db.owned_personal_proxies(uid,inventory)
            if len(inventory)<size and not note and not trial:
                note='Старые прокси без подтверждения импорта исключены из списка и новых заказов.'
        if hide_flash and not owner:
            purchased = set()
        unavailable,_ = await managed.issues(member,inventory) if purchased else ({},[])
        statuses = {pid:unavailable.get(pid,proxy_row_status(row)) for pid,row in inventory.items()}
        groups = {pid:GROUP.get(state,state) for pid,state in statuses.items()}
        counts = Counter(statuses.values())
        view = ProxyPage(groups,status,page)
        refresh = _personal_route(status,view.page)
        values = []
        if not owner:
            cabinet=neutral_text(getattr(self,'cabinet_name','') or 'Личный')
            values.append(('Кабинет',cabinet))
            values.append(('Импорт','Закрыт' if not enabled else 'Только проверка файла'
                           if trial and trial['permit_until']<=now() else 'Доступен'))
            values.append(('Режим','Только свои прокси' if only else 'Не подтверждён'))
            values.append(('Расход за месяц',format_proxy_bytes(self.db.proxy_overview(uid)['personal'])))
            if not listing:
                values.append(('Обновлено',datetime.fromtimestamp(now(),ZoneInfo(self.cfg.timezone_name)).strftime('%H:%M')))
        if inventory:
            values.extend([('Всего',len(inventory)),('Готовы к работе' if only else 'Прошли проверку',counts['valid'])])
            if purchased:
                values.append(('Из пакетов',len(purchased.intersection(inventory))))
        check_state = check_status(check)
        checking, idle = check_state == 'active', check_state == 'idle'
        bound,total = None,0
        accounts = None
        if checking:
            values.append(('Проверка выполняется',check_progress(check)))
        if not owner and (not listing or (idle and inventory and only and counts['valid'])):
            accounts,total = account_state
            if accounts is not None:
                bound = sum(personal_account_has_proxy(row) for row in accounts.values())
            if not listing:
                ready_ids={pid for pid,state in statuses.items() if state=='valid'}
                healthy = (sum(personal_binding_ready(row,ready_ids) for row in accounts.values())
                           if accounts is not None else None)
                values.append(('Аккаунты с рабочим прокси',f'{healthy} из {total}' if healthy is not None else 'Нет данных'))
                ready=healthy and healthy==total and only and idle
                values.append(('Новые заказы',('✓ Прокси готовы' if selected else 'Источник не выбран') if ready else 'Нужна настройка'))
                if bound is not None and bound>healthy and only and idle:
                    note=note or 'Есть аккаунты с нерабочей или чужой привязкой. Проверь их в разделе «Мои аккаунты».'
            elif total:
                values.append(('Аккаунты с прокси',f'{bound} из {total}' if bound is not None else 'Нет данных'))
        if not self.personal_proxy_viewable(uid,member):
            return
        replacement,actions = [],[]
        affected = {row.get('proxyId') for row in (accounts or {}).values() if isinstance(row.get('proxyId'),str)}
        affected_failures = {unavailable[pid] for pid in affected if pid in unavailable}
        if LITE_EXHAUSTED in affected_failures:
            values.append(('Трафик закончился','Есть подключённые аккаунты'))
        if LITE_ACTIVATING in affected_failures:
            values.append(('Трафик ждёт активации','Проверяем остаток автоматически'))
        if not owner and idle:
            if affected_failures & {LITE_EXHAUSTED,LITE_FAILED}:
                replacement.append(('Проверить и выбрать замену','pp:lite-replace','primary'))
            if inventory:
                can_bind = counts['valid'] and only and bound is not None and bound < total
                actions.append(('✓ Проверить все','pp:check','primary' if not can_bind and not replacement else None))
                if can_bind:
                    actions.append(('Привязать','pp:bind',None if replacement else 'primary'))
        if checking:
            actions = [('↻ Обновить проверку',refresh,'primary')]
        hint = ''
        if not only:
            hint = 'Режим «Только личные прокси» ещё не подтверждён. Новые заказы ждут. '
            hint += 'Проверь настройки кабинета.' if owner else 'Обратись к владельцу.'
        elif checking:
            hint = 'Дождись окончания проверки, затем обнови результат.'
        elif not idle and inventory:
            hint = 'Не удалось узнать ход проверки. Обнови список чуть позже.'
        elif replacement and counts[LITE_EXHAUSTED]:
            hint = 'Трафик части купленных прокси закончился. Когда новый пакет пройдёт проверку, нажми «Проверить и выбрать замену».'
        elif replacement:
            hint = 'Часть купленных прокси недоступна. Подбери замену и проверь её перед подтверждением.'
        elif not inventory:
            shop_action=next((label for label,route,_ in shop if route=='pay:budget' or route.startswith('ws:budget:')),'')
            hint = 'Список пока пуст. '
            if enabled:
                hint += 'Нажми «Добавить свои» и отправь список текстом, TXT или CSV.'
                if shop_action:
                    hint += f' Для покупки доступна кнопка «{shop_action}».'
            elif shop_action:
                hint += f' Открой «{shop_action}».'
            elif owner:
                hint += 'Здесь появятся прокси участника.'
            else:
                hint += 'Загрузка личных прокси выключена. Обратись к владельцу.'
        elif not owner:
            if counts['valid'] and not total:
                hint = 'Добавь аккаунты в разделе «Мои аккаунты», чтобы подключить прокси.'
            elif status == 'failed' and counts['failed']:
                hint = 'Открой прокси с ошибкой и нажми «Проверить этот прокси».'
            elif counts['valid'] and bound is not None and bound < total:
                hint = 'Нажми «Привязать», чтобы подключить рабочие прокси к аккаунтам без привязки.'
            elif counts['unknown'] or counts['failed']:
                hint = 'Нажми «Проверить все», чтобы обновить статус подключения.'
            elif counts[LITE_CHECKING]:
                hint = 'Уточняем доступность пакета. Обнови список чуть позже.'
        title='Свои прокси' if getattr(self,'flash_store_hidden',False) and not owner else (
            '◈ Прокси' if not listing else 'Личные прокси')
        rich,plain = screen(title,subtitle=note or hint)
        if values:
            rich += rich_table(('Состояние','Сейчас'),values)
            plain += '\n\n'+'\n'.join(f'{h(label)} · <b>{h(value)}</b>' for label,value in values)
        if note and hint and (not only or replacement or not owner):
            rich += '<p>'+h(hint)+'</p>'
            plain += '\n\n'+h(hint)
        def member_controls(markup):
            if not owner and not listing and not trial:
                markup['inline_keyboard'].insert(-1,[{'text':'🌐 Сайт Flash','url':FLASH_PROVIDER_URL}])
            return markup
        remove=[]
        if not owner:
            if not listing and not trial:
                rich += '<p>'+PROXY_IMPORT_TIP+'</p>'
                plain += '\n\n'+PROXY_IMPORT_TIP
            if inventory:
                remove=[('Удалить все свои','pp:clear-own','danger')]
        rows = []
        if not listing:
            buy = next(((label,route,None) for label,route,_ in shop
                        if route=='pay:budget' or route.startswith('ws:budget:')),None)
            purchases = next((('▣ Мои покупки',route,None) for _,route,_ in shop if 'purchases' in route or route.startswith('flash:mine:')),None)
            package_limit=8 if packages else 3
            package_rows,package_count,package_page = ([],0,0)
            if not hide_flash:
                package_rows,package_count,package_page = await self.personal_package_rows(
                    uid,managed,accounts,inventory,purchased,package_limit,page if packages else 0)
            if package_rows:
                rich += '<h3>Мои пакеты</h3>'+rich_table(('Пакет','Остаток','Подключено'),package_rows)
                plain += '\n\n<b>Мои пакеты</b>\n'+'\n'.join(' · '.join(map(h,row)) for row in package_rows)
            package_button = [('Все пакеты','pp:packages:0',None)] if package_count>3 and not packages else []
            check_button = [('↻ Обновить проверку','pp:mine','primary')] if checking else [button for button in actions if button[1]=='pp:check']
            if packages:
                return await self.section_screen(uid,'proxies',rich,plain,keyboard(
                    pagination('pp:packages:',package_page,(package_page+1)*package_limit<package_count),[('↶ Прокси','pp:mine',None)]))
            bind=[button for button in actions if button[1]=='pp:bind']
            workspace=getattr(self,'proxy_workspace_id','')
            use_own=[('Использовать свои',f'ws:proxy-use-own:{workspace}','primary')
                     ] if not owner and not selected and workspace and only and idle and counts['valid'] else []
            navigation=[('↶ Назад','hub:back',None),('⌂ Главная','hub:main',None)] if self.cfg.hub_mode else [back]
            markup=member_controls(keyboard(
                replacement, bind+check_button, use_own, imports+([buy] if buy else []),
                ([('◈ Список прокси','pp:list:all:0',None)] if inventory else [])+([purchases] if purchases else []),
                [('▥ Расход','traffic:report',None)]+finance[1:], package_button, source, return_row or navigation))
            if summary and selected:
                self._personal_proxy_cache[uid]=now(),(rich,plain,markup)
            if render_only:
                return rich,plain,markup
            return await self.section_screen(uid,'proxies',rich,plain,markup)
        if inventory:
            cards = []
            for index,pid in view.visible:
                if pid in purchased and not owner:
                    name = f'Из пакета №{index}'
                else:
                    address = _address(inventory[pid])
                    name = f'{index}. ' + short_name(address if owner else neutral_text(address))
                state = statuses[pid]
                state_label = {'failed':'Ошибка',LITE_FAILED:'Ошибка',LITE_EXHAUSTED:'Нет трафика'}.get(state,STATUS[state])
                label = f'{MARKERS[groups[pid]]} {name} · {state_label}'
                cards.append((label,'pp:item:'+_proxy_ref(pid)+view.suffix,None))
            items,text,rows = view.render('pp:list:',cards,pending_label='Ожидают')
            rich += items
            plain += text
        controls = [replacement,actions,imports,shop]
        list_back=back if owner else ('↶ Прокси','pp:mine',None)
        nav = [finance,source,remove,return_row,[list_back] if checking else [('↻ Обновить',refresh,None),list_back]]
        await self.section_screen(uid,'proxies',rich,plain,member_controls(keyboard(*controls,*nav)),
                                  fallback_keyboard=member_controls(keyboard(*controls,*rows,*nav)))

    async def personal_proxy_attach(self, uid, text):
        if not self.owner(uid):
            return
        back=keyboard([('↶ Личные прокси','pp:admin',None)])
        if not re.fullmatch(r'[1-9][0-9]{0,18}',text.strip()) or int(text)>MAX_USER_ID:
            return await self.say(uid,'Введи Telegram ID трафера.',back)
        target=int(text)
        eligible=getattr(self,'personal_proxy_target_allowed',lambda _target:False)
        if target==uid or not self.db.user(target) or not eligible(target):
            return await self.say(uid,'Подключи одного трафера к отдельному кабинету через /workspaces и выдай ему доступ.',back)
        try:
            await self.connect_personal_proxy(uid,target,eligible)
        except (ApiError,ValueError):
            return await self.say(uid,'Не удалось подтвердить отдельный кабинет без общего пакета и незавершённых заказов.',back)
        self.db.clear_draft(uid)
        await self.personal_proxy_admin(uid)

    async def connect_personal_proxy(self, uid, target, eligible):
        if not self.owner(uid) or target==uid:
            raise ValueError('Подключить личные прокси может владелец.')
        with self.db.account_action(None):
            await personal_proxy_inventory(self.api,require_only=False)
            await ensure_proxy_workspace_idle(self.api)
            with self.db._write_transaction():
                if not eligible(target) or self.db.personal_proxy_config()['member_id'] is not None:
                    raise ValueError('Подключение кабинета изменилось. Открой карточку трафера заново.')
                open_tasks=','.join('?' for _ in OPEN_STATES)
                if (self.db.conn.execute(f'SELECT 1 FROM tasks WHERE state IN ({open_tasks}) LIMIT 1',OPEN_STATES).fetchone()
                        or self.db.conn.execute('SELECT 1 FROM accounts WHERE user_id<>? LIMIT 1',(target,)).fetchone()
                        or self.db.outstanding_proxy_credit()
                        or self.db.conn.execute("SELECT 1 FROM proxy_fulfillments WHERE state IN ('waiting','refund_requested') LIMIT 1").fetchone()
                        or self.db.conn.execute("SELECT 1 FROM payment_invoices WHERE product='proxy' AND state='open' LIMIT 1").fetchone()):
                    raise ValueError('Для личного пула нужен кабинет без чужих аккаунтов, открытых заказов и пакетов.')
                self.db.register(target)
                self.db.conn.execute('UPDATE personal_proxy_config SET member_id=? WHERE id=1',(target,))
                self.db.conn.execute('UPDATE proxy_traffic_config SET sales_enabled=0 WHERE id=1')
        self.db.log(uid,'personal_proxy_connected',str(target))

    async def personal_proxy_callback(self, uid, data, *, return_workspace=''):
        if not data.startswith('pp:'):
            return False
        cfg=self.db.personal_proxy_config()
        owner=self.owner(uid)
        if owner and data in ('pp:admin','pp:attach','pp:uploads:0','pp:uploads:1'):
            draft=self.db.draft(uid)
            if draft and draft['mode']=='personal_proxy_attach':
                self.db.clear_draft(uid)
            if data=='pp:attach' and not cfg['member_id'] and getattr(self,'personal_proxy_workspace_ready',lambda:False)():
                self.db.save_draft(uid,'personal_proxy_attach','member',{})
                await self.say(uid,'Отправь Telegram ID трафера. Он должен быть единственным участником этого кабинета.',
                               keyboard([('↶ Отмена','pp:admin',None)]))
            else:
                if data.startswith('pp:uploads:') and cfg['member_id']:
                    enabled=int(data[-1])
                    if setter:=getattr(self,'set_proxy_import_exception',None):
                        setter(cfg['member_id'],bool(enabled))
                    else:
                        self.db.conn.execute('UPDATE personal_proxy_config SET uploads_enabled=? WHERE id=1',(enabled,))
                    self.db.log(uid,'personal_proxy_uploads',str(enabled))
                await self.personal_proxy_admin(uid)
            return True
        if not owner and data in ('pp:upload','pp:import_info'):
            if not self.db.is_active(uid,self.cfg.owner_id):
                await self.access(uid)
                return True
            connected=self.personal_proxy_access(uid)
            if not connected and (entry:=getattr(self,'open_personal_import',None)):
                await entry(uid)
                return True
            if not connected or not self.personal_proxy_uploads_enabled(uid):
                text=('Владелец выключил загрузку личных прокси.' if connected else
                      'Для твоего аккаунта импорт пока не подключён. '
                      'Попроси владельца открыть твою карточку и нажать «Подключить личные прокси».')
                rich,plain=screen('Импорт прокси',subtitle=text)
                await self.tg.rich(uid,rich,plain,keyboard([('↶ Мои прокси','proxies',None)]))
                return True
            data='pp:upload'
        if not self.personal_proxy_viewable(uid,cfg['member_id']):
            if data=='pp:mine':
                await self.personal_proxy_screen(uid)
            return True
        draft=self.db.draft(uid)
        if data=='pp:upload' and not return_workspace and draft and draft['mode']=='personal_proxy_upload':
            return_workspace=draft['data'].get('return_workspace','')
        if match:=re.fullmatch(r'pp:confirm:([0-9a-f]{16})',data):
            await self.confirm_personal_proxy_removal(uid,draft,match[1])
            return True
        if not owner and (data=='pp:clear-own' or data.startswith('pp:clear-own:')):
            await self.clear_own_proxies(uid,data,draft)
            return True
        if not owner and data=='pp:finish-upload':
            if draft and draft['mode']=='personal_proxy_upload':
                if closer:=getattr(self,'close_personal_import',None):
                    closer(uid)
                self.db.clear_draft(uid)
                await self.personal_proxy_operation(uid,'pp:check')
            return True
        if draft and draft['mode'] in ('personal_proxy_upload',REMOVE_DRAFT):
            self.db.clear_draft(uid)
        if data=='pp:mine':
            await self.personal_proxy_screen(uid,listing=owner,return_workspace=return_workspace,cached=True)
        elif not owner and not getattr(self,'flash_store_hidden',False) and (page_match:=re.fullmatch(r'pp:packages:([0-9]{1,6})',data)):
            await self.personal_proxy_screen(uid,int(page_match[1]),listing=False,packages=True)
        elif re.fullmatch(r'pp:page:[0-9]{1,6}',data):
            await self.personal_proxy_screen(uid,int(data.rsplit(':',1)[1]))
        elif match:=re.fullmatch(r'pp:list:([a-z]+):([0-9]{1,6})',data):
            if match[1] in FILTERS:
                await self.personal_proxy_screen(uid,int(match[2]),status=match[1])
        elif not owner and data=='pp:upload':
            trial=self.db.proxy_trial(uid)
            draft_data={'return_workspace':return_workspace} if return_workspace else {}
            if trial:
                draft_data['permit_until']=trial['permit_until']
            self.db.save_draft(uid,'personal_proxy_upload','lines',draft_data)
            cabinet=neutral_text(getattr(self,'cabinet_name',''))
            preview=trial and trial['permit_until']<=now()
            rich,plain=screen('Проверка файла' if preview else 'Импорт прокси',[('Куда загрузим',cabinet)] if cabinet and not preview else (),
                subtitle='Пришли TXT, CSV или вставь список сообщением.')
            formats=['host:port','host:port:login:password','login:password@host:port',
                     'http://host:port','https://host:port','socks5://host:port']
            hint=f'Один прокси на строку. До {IMPORT_LIMIT} строк, файл до 3 МБ. Без префикса используется HTTP.'
            result='Можно отправить несколько файлов подряд. После последнего нажми «Завершить и проверить».'
            if trial:
                result=('Тест · разрешена загрузка одного файла в кабинет. После загрузки нажми «Завершить и проверить».'
                        if trial['permit_until']>now() else 'Тест · проверим формат локально. Файл не отправится поставщику. Можно использовать вымышленные данные.')
            rich+='<p>'+hint+'</p><pre>'+h('\n'.join(formats))+'</pre><footer>'+result+'</footer>'
            plain+='\n\n'+hint+'\n<pre>'+h('\n'.join(formats))+'</pre>\n'+result
            back=[('↶ Мои прокси','ws:proxy-home',None)] if return_workspace else [('↶ Свои прокси','pp:mine',None)]
            await self.tg.rich(uid,rich,plain,keyboard(back))
        elif not owner and (data in ('pp:check','pp:bind') or re.fullmatch(r'pp:bind-retry:[0-9a-f]{12}',data)):
            await self.personal_proxy_operation(uid,data)
        elif not owner and not getattr(self,'flash_store_hidden',False) and (data in ('pp:lite-replace','pp:lite-cancel')
                            or re.fullmatch(r'pp:lite-confirm:[0-9a-f]{12}', data)):
            await self.personal_proxy_replacement(uid, data)
        elif match:=re.fullmatch(r'pp:(item|remove|test):([A-Za-z0-9_-]{1,48}|~[0-9a-f]{24})(?::([a-z]+):([0-9]{1,6}))?',data):
            status = match[3] or 'all'
            page = int(match[4] or 0)
            if status in FILTERS:
                if match[1]=='test':
                    if not owner:
                        await self.personal_proxy_operation(uid,'pp:check',ref=match[2],status=status,page=page)
                else:
                    await self.personal_proxy_item(uid,match[2],remove=match[1]=='remove',status=status,page=page)
        return True

    async def personal_proxy_item(self, uid, ref, *, remove=False, status='all', page=0):
        member = uid if self.db.proxy_trial(uid) else self.db.personal_proxy_config()['member_id']
        if not self.personal_proxy_viewable(uid,member):
            return
        back = [('↶ К списку',_personal_route(status,page),None)]
        try:
            inventory,_ = await personal_proxy_inventory(self.api,require_only=False)
        except (ApiError,ValueError):
            return await self.say(uid,'Не удалось открыть карточку. Обнови список и попробуй снова.',keyboard(back))
        if not self.personal_proxy_viewable(uid,member):
            return
        if not self.owner(uid):
            inventory=self.db.owned_personal_proxies(uid,inventory)
        pid = _resolve_ref(inventory,ref)
        if pid is None:
            return await self.say(uid,'Прокси больше нет в списке. Обнови раздел.',keyboard(back))
        row = inventory[pid]
        managed = getattr(self,'flash_lite',None)
        purchased = managed and pid in managed.managed_ids(member)
        suffix = '' if status == 'all' and not page else f':{status}:{page}'
        index = list(inventory).index(pid)+1
        address = _address(row)
        name = address if self.owner(uid) else neutral_text(address)
        if remove and not purchased:
            nonce = token_hex(8)
            self.db.save_draft(uid,REMOVE_DRAFT,'confirm',dict(pid=pid,member=member,nonce=nonce,
                               version=_proxy_version(row),status=status,page=page))
            rich,plain = screen(f'Удалить личный прокси №{index}?', [('Адрес',name)],
                caption='Для восстановления понадобится повторный импорт. Перед удалением бот проверит привязки и активные задачи.')
            return await self.tg.rich(uid,rich,plain,keyboard(
                [('× Удалить прокси','pp:confirm:'+nonce,'danger')],[('↶ Отмена','pp:item:'+_proxy_ref(pid)+suffix,None)]))
        state = proxy_row_status(row)
        rows = []
        if purchased:
            failures,_ = await managed.issues(member,inventory,focus={pid})
            state = failures.get(pid,state)
            available = await managed.line_remaining(member,pid)
            values = [('Источник','Купленный пакет'),
                      ('Остаток пакета','Уточняется' if available is None else format_proxy_bytes(available))]
            caption = 'Остаток общий для всех подключений пакета.'
            if not self.owner(uid):
                if state in (LITE_FAILED,LITE_EXHAUSTED):
                    rows.append([('Проверить и выбрать замену','pp:lite-replace','primary')])
                sources = managed.purchase_sources(uid)
                controls = self.proxy_store_controls(uid,purchase_source=sources[0] if len(sources)==1 else None)
                rows.append([btn for btn in controls if btn[0]=='Мои покупки'])
        else:
            values = [('Источник','Импорт')]
            caption = 'Для своих прокси доступны результаты проверки подключения.'
            rows.append([('× Удалить из списка','pp:remove:'+_proxy_ref(pid)+suffix,'danger')])
        if not self.owner(uid) and state not in (LITE_EXHAUSTED,LITE_FAILED):
            rows.insert(0,[('✓ Проверить этот прокси','pp:test:'+_proxy_ref(pid)+suffix,'primary')])
        if self.owner(uid) or not purchased:
            values.append(('Адрес',name))
        values.insert(0,('Статус',STATUS[state]))
        values.extend(proxy_details(self,row))
        if isinstance(row.get('egressIp'),str):
            try:
                exit_ip = ip_address(row['egressIp'])
            except ValueError:
                pass
            else:
                if exit_ip.is_global and not exit_ip.is_multicast and '%' not in str(exit_ip):
                    values.append(('Выходной IP при проверке', str(exit_ip)))
        rich,plain = screen(f'Личный прокси №{index}',values,caption=caption)
        await self.tg.rich(uid,rich,plain,keyboard(*rows,back))

    async def confirm_personal_proxy_removal(self, uid, draft, nonce):
        back = keyboard([('↶ Личные прокси','pp:mine',None)])
        if not draft or draft['mode'] != REMOVE_DRAFT or draft['data'].get('nonce') != nonce:
            return await self.say(uid,'Подтверждение уже недействительно. Открой карточку заново.',back)
        data = draft['data']
        self.db.clear_draft(uid)
        if now()-draft['updated_at'] > DRAFT_LIFETIME:
            return await self.say(uid,'Время подтверждения истекло. Открой карточку заново.',back)
        pid,member = data['pid'],data['member']
        back = keyboard([('↶ К списку',_personal_route(data['status'],data['page']),None)])
        try:
            with self.db.account_action(None):
                self.db.require_unmanaged_proxies([pid])
                inventory,_ = await personal_proxy_inventory(self.api,require_only=False)
                allowed = inventory if self.owner(uid) else self.db.owned_personal_proxies(uid,inventory)
                if pid not in allowed or _proxy_version(allowed[pid]) != data['version']:
                    return await self.say(uid,'Прокси изменился или уже удалён. Обнови список.',back)
                await ensure_proxy_workspace_idle(self.api)
                await ensure_proxies_unbound(self.api,inventory,[pid])
                if (self.db.personal_proxy_config()['member_id'] != member and not (member==uid and self.db.proxy_trial(uid))
                        or not self.personal_proxy_viewable(uid,member)):
                    return
                await self.api.call('DELETE','/v1/proxies',payload={'ids':[pid]},retries=0)
                self.db.conn.execute('DELETE FROM personal_proxy_lines WHERE proxy_id=? AND user_id=?',(pid,member))
        except ValueError:
            return await self.say(uid,'Удаление недоступно. Проверь привязки и дождись завершения задач и проверок.',back)
        except ApiError:
            return await self.say(uid,'Удаление не подтверждено. Обнови список перед повтором.',back)
        self.db.log(uid,'personal_proxy_removed',pid)
        await self.personal_proxy_screen(uid,data['page'],status=data['status'],note='Прокси удалён из списка.')

    async def clear_own_proxies(self,uid,action,draft):
        back=keyboard([('Назад','pp:mine',None)])
        if not self.personal_proxy_access(uid):
            return
        if action=='pp:clear-own':
            token=token_hex(8)
            self.db.save_draft(uid,REMOVE_DRAFT,'all',{'nonce':token})
            return await self.say(uid,'Удалить все добавленные тобой прокси? Их привязки к твоим аккаунтам будут сняты.',
                keyboard([('Удалить свои прокси','pp:clear-own:'+token,'danger')],[('Отмена','pp:mine',None)]))
        if (not draft or draft['mode']!=REMOVE_DRAFT or draft['step']!='all'
                or draft['data'].get('nonce')!=action.rsplit(':',1)[1] or now()-draft['updated_at']>DRAFT_LIFETIME):
            return await self.say(uid,'Подтверждение устарело. Открой список заново.',back)
        self.db.clear_draft(uid)
        getattr(self,'_personal_proxy_cache',{}).pop(uid,None)
        deleted=0
        try:
            with self.db.account_action(None) as renew:
                await ensure_proxy_workspace_idle(self.api)
                inventory,_=await personal_proxy_inventory(self.api,require_only=False)
                owned=self.db.owned_personal_proxies(uid,inventory)
                managed=getattr(self,'flash_lite',None)
                protected=managed.managed_ids(uid) if managed else set()
                ids=sorted(set(owned)-protected)
                self.db.require_unmanaged_proxies(ids)
                account_ids=self.db.account_ids(uid)
                accounts=await self.api.accounts_for(account_ids) if account_ids else {}
                for aid,row in accounts.items():
                    if row.get('proxyId') not in owned or row.get('proxyId') in protected:
                        continue
                    renew()
                    if not self.personal_proxy_access(uid) or self.db.account_assignee(aid)!=uid or row.get('accountId')!=aid:
                        raise ValueError('Привязка изменилась.')
                    result=await self.api.call('PUT',f'/v1/accounts/{aid}/proxy',payload={'proxy':None},retries=0)
                    if result.get('accountId')!=aid or result.get('proxyId') or result.get('proxy'):
                        raise ValueError('Tokora не подтвердила снятие привязки.')
                await ensure_proxies_unbound(self.api,inventory,ids)
                for offset in range(0,len(ids),IMPORT_BATCH):
                    renew()
                    if not self.personal_proxy_access(uid):
                        raise ValueError('Доступ изменился.')
                    batch=ids[offset:offset+IMPORT_BATCH]
                    await self.api.call('DELETE','/v1/proxies',payload={'ids':batch},retries=0)
                    remaining,_=await personal_proxy_inventory(self.api,require_only=False)
                    removed=set(batch)-set(remaining)
                    self.db.conn.executemany('DELETE FROM personal_proxy_lines WHERE proxy_id=? AND user_id=?',
                                             [(pid,uid) for pid in removed])
                    deleted+=len(removed)
                    if len(removed)!=len(batch):
                        raise ValueError('Tokora подтвердила не все удаления.')
        except (ApiError,ValueError):
            return await self.say(uid,f'Удалено · {deleted}. Проверь список, привязки и активные заказы перед повтором.',back)
        await self.personal_proxy_screen(uid,note=f'Свои прокси удалены · {deleted}.',listing=False)

    async def personal_proxy_operation(self, uid, action, *, ref=None, status='all', page=0):
        getattr(self,'_personal_proxy_cache',{}).pop(uid,None)
        note=''
        targets=None
        if action.startswith('pp:bind-retry:'):
            retry=self._personal_bind_retry
            if not retry or retry[:2]!=(uid,action.rsplit(':',1)[1]) or retry[2]<=now():
                return await self.say(uid,'Срок повторной привязки истёк.',keyboard([('↶ Прокси','pp:mine',None)]))
            targets=retry[3]
        progress,finish=self.proxy_batch_message(uid,'Подключаем прокси')
        try:
            with self.db.account_action(None) as renew:
                inventory,_=await personal_proxy_inventory(self.api,require_only=action!='pp:check' and getattr(self.db,'owned_proxies_only',False))
                await ensure_proxy_workspace_idle(self.api)
                if not self.personal_proxy_access(uid):
                    return
                owned=self.db.owned_personal_proxies(uid,inventory)
                if action=='pp:check':
                    if not owned:
                        raise ValueError('Список пуст.')
                    payload = {'ids':list(owned)} if getattr(self.db,'owned_proxies_only',False) else {}
                    if ref is not None:
                        pid = _resolve_ref(owned,ref)
                        if pid is None:
                            raise ValueError('Список изменился.')
                        payload = {'ids':[pid]}
                    await self.api.call('POST','/v1/proxies/check',payload=payload,retries=0)
                    note='Проверка запущена. Обнови раздел, чтобы посмотреть результат.'
                else:
                    failed_ids=set()
                    bound,unchanged,failed,_=await self.bind_personal_proxies(
                        uid,owned,progress=progress,targets=targets,failed_ids=failed_ids,renew=renew)
                    token=token_hex(6)
                    self._personal_bind_retry=(uid,token,now()+INPUT_TTL,failed_ids) if failed else None
                    return await finish(bound,bound+unchanged+failed,'pp:bind-retry:'+token if failed else '',unchanged)
        except (ApiError,ValueError):
            note='Операция сейчас недоступна. Проверь список и дождись завершения текущих задач или проверок.'
        await self.personal_proxy_screen(uid,page,status=status,note=note,listing=ref is not None)

    async def bind_personal_proxies(self, uid, inventory, **options):
        if managed := getattr(self, 'flash_lite', None):
            failures, _ = await managed.issues(uid, inventory, fresh_balance=True)
            ready = {pid: row for pid, row in inventory.items() if pid not in failures}
            bound,unchanged,failed,remaining=await managed.bind_empty(uid, ready,limit=None,**options)
        else:
            bound,unchanged,failed,remaining=await assign_personal_proxies(
                self.api,self.db,uid,inventory,lambda:self.personal_proxy_access(uid),limit=None,**options)
        self.db.log(uid,'personal_proxy_bind',str(bound))
        if bound:
            self.db.conn.execute("""UPDATE tasks SET target_retry_at=0 WHERE user_id=? AND state='queued'
                AND error_code='personal_proxy_required'""",(uid,))
        return bound,unchanged,failed,remaining

    def proxy_batch_message(self,uid,title):
        message_id=None

        async def show(text,markup):
            nonlocal message_id
            if message_id and hasattr(self.tg,'edit'):
                try:
                    return await self.tg.edit(uid,message_id,text,markup)
                except TelegramError as exc:
                    if 'not modified' in exc.description.lower():
                        return
                    message_id=None
            try:
                result=await self.say(uid,text,markup)
            except TelegramError:
                return
            if isinstance(result,dict):
                message_id=result.get('message_id')

        async def progress(done,total):
            await show(f'<b>{title}</b>\n\nОбработано {done} из {total} аккаунтов.',keyboard())

        async def finish(changed,total,retry='',unchanged=0):
            result=(f'<b>✓ Подключено {changed} из {total}</b>' if total else '<b>Нет аккаунтов, которым нужно подключение</b>')
            if unchanged:
                result+=f'\nУже настроено · {unchanged}'
            if total>changed+unchanged:
                result+=f'\nТребуют внимания · {total-changed-unchanged}'
            await show(result,keyboard([('Повторить неудачные',retry,'primary')] if retry else [],[('↶ Прокси','pp:mine',None)]))

        return progress,finish

    async def personal_proxy_replacement(self, uid, action):
        managed = getattr(self, 'flash_lite', None)
        if not managed or not self.personal_proxy_access(uid):
            return
        back = [('↶ Личные прокси', 'pp:mine', None)]
        try:
            if action == 'pp:lite-cancel':
                managed.cancel_replacement(uid)
                return await self.personal_proxy_screen(uid, note='Замена отменена.')
            if action.startswith('pp:lite-confirm:'):
                getattr(self,'_personal_proxy_cache',{}).pop(uid,None)
                nonce=action.rsplit(':',1)[1]
                progress,finish=self.proxy_batch_message(uid,'Заменяем прокси')
                changed,total=await managed.confirm_replacement(uid,nonce,progress=progress)
                return await finish(changed,total,'pp:lite-confirm:'+nonce if managed.replacement else '')
            affected, nonce, count = await managed.propose_replacement(uid)
        except (ApiError, ValueError):
            return await self.say(uid, 'Прокси или состояние аккаунтов изменились. Дождись завершения задач и открой подбор снова.',
                                  keyboard(back))
        if not affected:
            return await self.say(uid, 'Сейчас нет привязок, для которых подтверждена необходимость замены.', keyboard(back))
        held_order=next((task for task in self.db.running() if task['user_id']==uid
                         and (hold:=managed.task_hold(task['task_id'])) and hold['reason']),None)
        if held_order:
            return await self.say(uid,'Аккаунты ещё заняты этим заказом. Для замены прокси сначала останови его. '
                                  'При пополнении действующего пакета заказ сможет продолжиться на прежних прокси.',
                                  keyboard([('Открыть ожидающий заказ','task:'+held_order['task_id'],'primary')],
                                           self.proxy_store_controls(uid),back))
        if not nonce:
            shop = self.proxy_store_controls(uid)
            return await self.say(uid,'Для замены нужен рабочий пакет с остатком трафика. Проверь «Мои покупки» '
                                  'или выбери новый пакет.',keyboard(shop,back))
        rich, plain = screen('Заменить прокси?', [('Аккаунтов в этой замене', count), ('Всего ждут замену', affected)],
            caption='Подключим проверенные прокси партиями и покажем итог по всем аккаунтам.')
        await self.tg.rich(uid, rich, plain, keyboard(
            [('Подтвердить замену', 'pp:lite-confirm:'+nonce, 'primary')],
            [('Отмена', 'pp:lite-cancel', None)]))

    async def personal_proxy_message(self, uid, msg, draft):
        getattr(self,'_personal_proxy_cache',{}).pop(uid,None)
        return_workspace=draft['data'].get('return_workspace','')
        return_row=[('↶ В прежний кабинет','ws:proxy-return:'+return_workspace,None)] if (
            return_workspace and return_workspace!=getattr(self,'proxy_workspace_id','')) else []
        back=keyboard([('↶ Личные прокси','pp:mine',None)],return_row)
        retry=keyboard([('Форматы загрузки','pp:upload',None),('↶ Отмена','pp:mine',None)],return_row)
        message_id=msg.get('message_id')
        try:
            if not self.personal_proxy_access(uid) or not self.personal_proxy_uploads_enabled(uid):
                self.db.clear_draft(uid)
                return await self.say(uid,'Загрузка личных прокси сейчас выключена.',back)
            if now()-draft['updated_at']>INPUT_TTL:
                self.db.clear_draft(uid)
                return await self.say(uid,'Время загрузки истекло. Открой импорт заново.',retry)
            text=await read_proxy_input(self.tg,msg,FILE_LIMIT)
            try:
                lines,invalid,duplicates,received=parse_personal_proxies(text)
            except ValueError as exc:
                return await self.say(uid,h(exc),retry)
        except (ValueError,KeyError,TelegramError):
            return await self.say(uid,'Не удалось прочитать список. Отправь текст, TXT или CSV до 3 МБ и 5000 строк.',retry)
        finally:
            if type(message_id) is int and hasattr(self.tg,'call'):
                try:
                    await self.tg.call('deleteMessage',{'chat_id':uid,'message_id':message_id})
                except TelegramError:
                    pass
        if not lines:
            examples=', '.join(map(str,invalid[:12]))
            problem = f' Проверь строки {examples}.' if examples else ''
            return await self.say(uid,'Подходящие прокси не найдены.'+problem+' Отправь исправленный список ещё раз.',retry)
        trial=self.db.proxy_trial(uid)
        if trial and (trial['permit_until']<=now() or trial['permit_until']!=draft['data'].get('permit_until')):
            self.db.log(uid,'proxy_trial_preview',f'{len(lines)}/{received}')
            rich,plain=screen('Проверка файла',[('Получено',received),('Подходит',len(lines)),
                ('Повторы',duplicates),('Ошибки формата',len(invalid))],
                subtitle='Тест · ничего не загружено в кабинет.',
                caption='Проверен только формат строк. Доступность прокси не проверялась.')
            return await self.tg.rich(uid,rich,plain,keyboard([('Проверить ещё','pp:upload',None),('↶ Свои прокси','pp:mine',None)]))
        check_ids=[]
        write_started=False
        multi_file=bool(getattr(self,'proxy_workspace_id',''))
        added=skipped=rejected=0
        imported_ids=[]
        pending_sync=False
        incomplete=False
        try:
            with self.db.account_action(None) as renew:
                before,_=await personal_proxy_inventory(self.api,require_only=bool(trial))
                await ensure_proxy_workspace_idle(self.api)
                if not self.personal_proxy_access(uid) or not self.personal_proxy_uploads_enabled(uid):
                    self.db.clear_draft(uid)
                    return await self.say(uid,'Загрузка личных прокси сейчас выключена.',back)
                own=self.db.owned_personal_proxies(uid,before)
                if len(own)+len(lines)>IMPORT_LIMIT:
                    raise ValueError(f'В личном списке можно хранить до {IMPORT_LIMIT} прокси. Свободно мест · {IMPORT_LIMIT-len(own)}.')
                if trial and not self.db.conn.execute("""UPDATE proxy_trials SET permit_until=0
                        WHERE user_id=? AND permit_until=? AND permit_until>?""",(uid,trial['permit_until'],now())).rowcount:
                    raise ValueError('Разрешение на файл истекло.')
                seen=set(before)
                baseline=proxy_versions(before)
                for offset in range(0,len(lines),IMPORT_BATCH):
                    renew()
                    if not self.personal_proxy_access(uid) or not self.personal_proxy_uploads_enabled(uid):
                        raise ValueError('Доступ к импорту изменился.')
                    batch=lines[offset:offset+IMPORT_BATCH]
                    write_started=True
                    result=await self.api.call('POST','/v1/proxies',payload={'lines':batch,'replaceEngine':False},retries=0)
                    summary=result.get('import')
                    if not isinstance(summary,dict):
                        raise ValueError('Некорректный результат импорта.')
                    n_added,n_skipped=summary.get('added'),summary.get('duplicates')
                    if any(type(v) is not int or v<0 for v in (n_added,n_skipped)) or n_added+n_skipped>len(batch):
                        raise ValueError('Некорректный результат импорта.')
                    added+=n_added
                    skipped+=n_skipped
                    rejected+=len(batch)-n_added-n_skipped
                    pending_sync |= result.get('engineSync')=='pending'
                    items=result.get('items')
                    if not isinstance(items,list) or any(not isinstance(item,dict) or not valid_proxy_id(item.get('id')) for item in items):
                        raise ValueError('Список добавленных прокси не подтверждён.')
                    new=[item for item in items if item['id'] not in seen]
                    if getattr(self.db,'owned_proxies_only',False):
                        endpoints=Counter(proxy_endpoint(line) for line in batch)
                        if (len(new)!=n_added or len({item['id'] for item in new})!=len(new)
                                or any(type(item.get('createdAt')) is not int for item in new)
                                or Counter(proxy_endpoint(item.get('address')) for item in new)-endpoints):
                            raise ValueError('Tokora не подтвердила принадлежность всех добавленных прокси.')
                        # POST can return a delta. Only the subsequent inventory proves that old rows survived.
                        after,_=await personal_proxy_inventory(self.api,require_only=bool(trial))
                        renew()
                        versions=proxy_versions(after)
                        if any(versions.get(pid)!=previous for pid,previous in baseline.items()):
                            raise ValueError('Изменился прежний список прокси.')
                        if (pending_sync or set(after)-seen!={row['id'] for row in new}
                                or any(self.db.personal_line_identity(after[row['id']])!=self.db.personal_line_identity(row)
                                       for row in new)):
                            raise ValueError('Синхронизация добавленных прокси не подтверждена.')
                        baseline=versions
                    seen.update(item['id'] for item in items)
                    if len(new)==n_added:
                        with self.db._write_transaction():
                            for row in new:
                                if not self.db.conn.execute('INSERT OR IGNORE INTO personal_proxy_lines VALUES (?,?,?)',
                                        (row['id'],uid,self.db.personal_line_identity(row))).rowcount:
                                    raise ValueError('Этот идентификатор уже зарегистрирован.')
                        imported_ids.extend(row['id'] for row in new)
                self.db.conn.execute('''INSERT INTO personal_proxy_imports(user_id,created_at,received,added,duplicates,invalid)
                    VALUES (?,?,?,?,?,?)''',(uid, now(), received, added, skipped+duplicates,len(invalid)+rejected))
                if not multi_file and added and len(imported_ids)==added and not pending_sync and self.personal_proxy_access(uid):
                    try:
                        await self.api.call('POST','/v1/proxies/check',payload={'ids':imported_ids},retries=0)
                        check_ids=imported_ids
                    except ApiError:
                        pass
        except (ApiError,ValueError) as exc:
            if isinstance(exc,ApiError) and write_started and not added:
                if exc.code=='plan_proxy_limit':
                    return await self.say(uid,'Достигнут лимит прокси твоего тарифа. Освободи место или измени тариф.',retry)
                if exc.code=='proxy_duplicate':
                    return await self.say(uid,'Такие прокси уже добавлены. Открой список или пришли другие прокси.',retry)
            if not write_started:
                reason=str(exc) if isinstance(exc,ValueError) else 'Не удалось проверить состояние личного пула.'
                return await self.say(uid,h(reason)+' Когда пул будет готов, отправь список повторно.',retry)
            if getattr(self.db,'owned_proxies_only',False):
                self.db.clear_draft(uid)
                self.db.log(uid,'proxy_import_unconfirmed',str(len(imported_ids)))
                notice=(f'⚠️ Импорт прокси остановлен · трафер {uid}. Не удалось подтвердить сохранность списка. '
                        'Сверь прокси и привязки в кабинете до повтора.')
                outbox=getattr(self,'notification_outbox',None)
                if outbox is not None:
                    outbox.enqueue(f'proxy-import:{self.notification_workspace}:{uid}:{now()}',self.cfg.owner_id,
                                   'operations','Проверка импорта прокси',text=notice,workspace=self.notification_workspace)
                else:
                    try:
                        await self.tg.send(self.cfg.owner_id,notice)
                    except TelegramError:
                        pass
                return await self.say(uid,'⚠️ Импорт остановлен. Не удалось подтвердить весь список. '
                                      'Не отправляй файл повторно до сверки с владельцем.',back)
            if not added:
                return await self.say(uid,'Загрузка не подтверждена. Обнови список перед повтором.',back)
            incomplete=True
        if multi_file:
            self.db.save_draft(uid,'personal_proxy_upload','lines',{'return_workspace':return_workspace})
        else:
            self.db.clear_draft(uid)
        rows=[('Получено',received),('Добавлено',added),('Уже существуют',duplicates+skipped),('Ошибки формата',len(invalid))]
        hints=[]
        if invalid:
            hints.append('Проверь строки '+', '.join(map(str,invalid[:12]))+(' и другие' if len(invalid)>12 else '')+'.')
        if rejected:
            rows.append(('Не принято',rejected))
        if pending_sync:
            hints.append('Синхронизация ещё выполняется.')
        if incomplete:
            hints.append(f'Подтверждено собственных записей · {len(imported_ids)}. Остальные проверь перед повторной загрузкой.')
        if multi_file:
            hints.append('Разрешение использовано. Заверши загрузку и проверь прокси.' if trial else
                         'Можно отправить следующий файл или завершить загрузку и проверить прокси.')
            if imported_ids and not trial:
                hints.append('Использовать свои прокси для новых заказов?')
        elif added and not check_ids:
            hints.append('Открой список и нажми «Проверить все», чтобы узнать статус подключений.')
        report={'rows':rows,'hints':hints,'ids':check_ids,'return_row':return_row,'added':len(imported_ids),
                'workspace':getattr(self,'proxy_workspace_id',''),'trial':bool(trial)}
        view=self.render_personal_proxy_import(report)
        if check_ids:
            return await self.live_cards.open_personal_proxy_import(uid,view,report)
        await self.tg.rich(uid,*view)

    def render_personal_proxy_import(self,report,*,finished=False,passed=None,summary=''):
        rows=list(report['rows'])
        hints=list(report['hints'])
        if report['ids']:
            if finished:
                rows.append(('Прошли проверку',passed if passed is not None else 'Нет данных'))
            else:
                hints.append('Проверяем доступность подключений.'+(f' {summary}' if summary else ''))
        title='✓ Прокси добавлены' if report['added'] else 'Итог импорта прокси'
        rich,plain=table_html(title,rows,' '.join(hints))
        bind=[('Подключить к аккаунтам','pp:bind','primary')] if passed else []
        workspace=report.get('workspace','')
        choice=[('Использовать свои',f'ws:proxy-use-own:{workspace}','primary'),
                ('Оставить текущие','ws:proxy-home',None)] if workspace and report['added'] and not report.get('trial') else []
        finish=[('Завершить и проверить','pp:finish-upload','success')] if workspace else []
        controls=keyboard(finish,choice,bind,[('◈ Список прокси','pp:list:all:0',None),('Добавить ещё','pp:upload',None)],
                          [] if choice else report['return_row'],[('↶ Прокси','pp:mine',None)])
        return rich,plain,controls

    async def refresh_personal_proxy_import(self,uid,report):
        if not self.personal_proxy_access(uid):
            return self.render_personal_proxy_import(report,finished=True),False
        status=await self.api.call('GET','/v1/proxies/check',retries=0)
        active=self.proxy_check_active(status)
        if active:
            return self.render_personal_proxy_import(report,summary=check_progress(status)),True
        inventory,_=await personal_proxy_inventory(self.api,require_only=False)
        passed=sum(proxy_row_status(inventory[pid])=='valid' for pid in report['ids'] if pid in inventory)
        return self.render_personal_proxy_import(report,finished=True,passed=passed),False
