"""Run isolated Tokora cabinets behind one Telegram bot and update inbox."""
from __future__ import annotations

import asyncio
import logging
import re
import time
from dataclasses import dataclass, replace
from functools import partial
from html import unescape
from itertools import combinations
from secrets import token_hex
from weakref import WeakValueDictionary

from aiohttp import ClientError, ClientTimeout
from cryptography.fernet import InvalidToken

from .advanced_db import ExtendedStore
from .admission import BotAdmission, ENTRY_OPEN, ENTRY_PANEL, ENTRY_ROUTE
from .api import hub_screen
from .api import ApiError, Telegram, TelegramError, Tokora, UpstreamIpCooldown
from .bot import MAIN_MENU_TEXT
from .notification_outbox import NotificationOutbox, response_workspace
from .flash import FLASH_KEY_PAGE, FLASH_KEY_PROMPT, FLASH_LITE_PRODUCT, FLASH_STORE_PRODUCT, FLASH_TOKEN, FlashError
from .flash_lite import LiteImportUnconfirmed, ManagedLiteProxies, lite_proxy_lines
from .flash_ui import FLASH_DELIVERY, INVOICE_ID
from .likes_api import CP_TOKEN_RE
from .likes_service import LikesService
from .likes_store import LikesStore
from .likes_ui import BOOST_KEY_PROMPT, CP_KEY_PROMPT
from .message_privacy import FLASH_PROVIDER_URL, PROXY_IMPORT_TIP, neutral_telegram_payload, neutral_text
from .payments import ROCKET_KEY_COMMAND, ROCKET_KEY_PROMPT, ROCKET_JWT, ROCKET_TOKEN
from .config import TOKORA_TASK_SLOTS
from .db import MAX_USER_ID, OPEN_STATES, now
from .extended import ProximaApp
from .presentation import h, keyboard, number
from .provider_alerts import ProviderAlerts
from .proxy_upload import PROBE_BUTTON, PROBE_ROUTE, PROBE_STEP, UPLOAD, proxy_document
from .proxy_traffic import PROXY_SOURCE_LABELS, free_proxy_allowance, personal_proxy_inventory
from .proxy_console import proxy_inventory
from .rich_ui import screen
from .updates import HubUnavailable, TOKEN_TEXT, UpdateInbox, hub_image_message
from .worker import Worker
from .workspace_api import CabinetAPI, cabinet_witnesses, has_task_witness, same_cabinet, task_witnesses
from .workspace_registry import (CREATE_COMMAND, KEY_COMMAND, KEY_FORMAT, LEGACY_COMMANDS, MEMBER_COMMAND,
                                 PRIMARY_WORKSPACE, WorkspaceRegistry, workspace_database)

log = logging.getLogger(__name__)
RICH_BUTTON = re.compile(r'(<tg-button(?=\s)[^>]*>)(.*?)</tg-button>', re.DOTALL)
_READ_SCREEN = re.compile(
    r'(?:tasks(?:_page:[0-9]+)?|local_orders:(?:all|open|history|queued|failed):[0-9]+'
    r'|accounts(?:_page:[0-9]+|_summary)?|access|settings|proxies|stats|templates|images|tools'
    r'|order_help|schedules|materials|admin|posts|traffic|health'
    r'|adm:(?:users:(?:all|active|expired|blocked):[0-9]+|result:[0-9]+'
    r'|uaccess:[0-9]+|u:[0-9]+(?::(?:all|active|expired|blocked|search):[0-9]+)?'
    r'|uaccounts:[0-9]+(?::[0-9]+)?|usubs:[0-9]+(?::[0-9]+)?'
    r'|utasks:[0-9]+(?::[a-z_]+)?:[0-9]+|jobs:[a-z_]+:[0-9]+'
    r'|job:[0-9a-f]{8}|liveq:[0-9]+|section:[a-z_]+|attention|readiness)'
    r'|pl:(?:wallet|ledger:[0-9]+|o:[0-9]+(?::[a-z]+:[0-9]+)?|inv:[0-9]+|invchk:[0-9]+'
    r'|adm:(?:dash|orders:[a-z]+:[0-9]+|o:[0-9]+(?::[a-z]+:[0-9]+)?|topups:[a-z]+:[0-9]+'
    r'|t:[0-9]+(?::[a-z]+:[0-9]+)?|bals:[0-9]+|u:[0-9]+|ul:[0-9]+:[0-9]+|uo:[0-9]+:[0-9]+'
    r'|ut:[0-9]+:[0-9]+|stats:[a-z0-9]+|set))'
    r'|job:[0-9a-f]{8}|owner_show:(?:stats|overview))\Z'
)
RICH_CALLBACK_DATA = re.compile(r'(?<=\s)data="([^"]*)"')
IMPORT_STATES = {
    'import':'Импорт доступен',
    'permission':'Импорт выключен',
    'access':'Нужен доступ',
    'attach':'Нужно подключить пул',
    'key':'Нужен ключ Tokora',
    'verify':'Кабинет проверяется',
    'configuration':'Нужно проверить кабинет',
    'missing':'Личный пул не подключён',
}
IMPORT_PRIORITY = tuple(IMPORT_STATES)
MEMBER_IMPORT_STATES = {**IMPORT_STATES,'key':'Владелец подключает кабинет',
                        'configuration':'Владелец проверяет настройки'}


class CabinetTelegram(Telegram):
    def __init__(self, session, token: str, transport: Telegram, registry: WorkspaceRegistry,
                 workspace: str, owner_id: int, *, hub_mode: bool = False):
        super().__init__(session, token)
        self.transport = transport
        self.registry = registry
        self.workspace = workspace
        self.owner_id = owner_id
        self.member_privacy_owner = owner_id
        self.hub_mode = hub_mode

    async def call(self, method: str, data: dict, *, timeout: int = 25, photo:bytes|None=None):
        if method in ('sendMessage','sendRichMessage','editMessageText','editMessageReplyMarkup','editMessageCaption',
                      'sendPhoto','sendDocument','sendVideo','sendAnimation'):
            data = self.scope_buttons(data)
        if data.get('chat_id') != self.owner_id:
            data = neutral_telegram_payload(data)
        extra={'photo':photo} if photo is not None else {}
        origin = response_workspace.set(self.workspace)
        try:
            result = await self.transport.call(method, data, timeout=timeout, **extra)
        finally:
            response_workspace.reset(origin)
        if method in ('sendMessage','sendRichMessage','editMessageText','sendPhoto','sendVideo','sendAnimation') and isinstance(result,dict):
            message_id = result.get('message_id')
            chat_id = data.get('chat_id')
            if type(message_id) is int and message_id > 0 and type(chat_id) is int:
                self.registry.bind_message(chat_id, message_id, self.workspace)
                screen = hub_screen.get()
                if screen is not None and screen["chat_id"] == chat_id:
                    screen["message_id"] = message_id
        return result

    def scope_buttons(self, data: dict) -> dict:
        def scoped(callback: str, label: str) -> str:
            if self.hub_mode and callback == 'home':
                route = 'hub:soft'
            elif callback.startswith('hub:'):
                route = callback
            elif self.hub_mode and _READ_SCREEN.fullmatch(callback):
                route = self.registry.pack_callback(self.workspace, callback, readable=True)
            else:
                return self.registry.pack_callback(self.workspace, callback)
            label = label.removeprefix('◇ ')
            back_label = label.lstrip('‹←↶⟵«').strip().casefold()
            if (self.hub_mode and route != 'hub:back' and label.startswith(('‹', '←', '↶', '⟵', '«'))
                    and back_label not in ('', 'первая', 'ранее', 'отмена', 'отменить')
                    and len(route.encode('utf-8')) <= 61):
                return 'hb:' + route
            return route

        result = data.copy()
        markup = data.get('reply_markup') or {}
        if 'inline_keyboard' in markup:
            result['reply_markup'] = {**markup, 'inline_keyboard': [
                [{**button, 'callback_data': scoped(button['callback_data'], button.get('text', ''))}
                 if 'callback_data' in button else button for button in row]
                for row in markup['inline_keyboard']
            ]}
        rich = data.get('rich_message') or {}
        if 'html' in rich:
            def rewrite(match: re.Match[str]) -> str:
                tag, label = match.groups()
                if ' type="callback_data"' not in tag:
                    return match[0]
                tag = RICH_CALLBACK_DATA.sub(
                    lambda value: f'data="{scoped(unescape(value[1]), unescape(label))}"', tag, count=1,
                )
                return tag + label + '</tg-button>'

            result['rich_message'] = {**rich, 'html': RICH_BUTTON.sub(rewrite, rich['html'])}
        return result


@dataclass
class Cabinet:
    app: ProximaApp
    api: CabinetAPI
    worker: Worker


class WorkspaceApp:
    credential_command = KEY_COMMAND
    credential_commands = (KEY_COMMAND, *(alias for alias, command in LEGACY_COMMANDS.items() if command == KEY_COMMAND))

    def __init__(self, config, db: ExtendedStore, tg: Telegram, session):
        self.cfg, self.db, self.tg, self.session = config, db, tg, session
        if isinstance(tg,Telegram):
            tg.member_privacy_owner=config.owner_id
        self.registry = WorkspaceRegistry(db.conn, config.database_path, config.upstream_key)
        self.admission = BotAdmission(db,tg,config.owner_id)
        self.notification_outbox = NotificationOutbox(self)
        self.provider_alerts = ProviderAlerts(tg, config.owner_id, outbox=self.notification_outbox if config.hub_mode else None)
        self.provider_ip_cooldown=UpstreamIpCooldown()
        self.cabinets: dict[str, Cabinet] = {}
        self.flash_balances = {}
        self.flash_balance_locks = WeakValueDictionary()
        self.payment_cooldowns = {}
        self.inbox: UpdateInbox | None = None
        self.services: asyncio.TaskGroup | None = None
        self.key_confirmation: tuple[tuple[str, str, str, str], float] | None = None
        self.key_input: tuple[str, float, int | None] | None = None
        self.rocket_key_input: tuple[str, float, int] | None = None
        self.flash_key_input: tuple[str, float, int] | None = None
        self.likes_key_input: tuple[str, float, int] | None = None
        self.likes_store = LikesStore(self.db, cipher_provider=self.registry.cipher)
        self.likes_service = LikesService(
            self.likes_store,
            session=self.session,
            owner_id=config.owner_id,
            tg=self.tg,
            outbox=self.notification_outbox,
            is_hub_mode=lambda: self.cfg.hub_mode,
        )
        for workspace in self.registry.workspaces():
            self.open_cabinet(workspace)
        if not config.hub_mode:
            self.admission.migrate_members(cabinet.app.db for cabinet in self.cabinets.values())

    def open_cabinet(self, workspace: dict) -> Cabinet:
        workspace_id = workspace['id']
        if workspace_id in self.cabinets:
            return self.cabinets[workspace_id]
        path = workspace_database(self.cfg.database_path, workspace_id)
        config = replace(self.cfg, database_path=path, upstream_key='', max_active_external=min(
            self.cfg.max_active_external, TOKORA_TASK_SLOTS))
        store = self.db if workspace_id == PRIMARY_WORKSPACE else ExtendedStore(path, timezone_name=config.timezone_name)
        tg = CabinetTelegram(self.session, config.telegram_token, self.tg, self.registry,
                             workspace_id, config.owner_id, hub_mode=config.hub_mode)
        api = CabinetAPI(self.session,config.base_url,config.upstream_timeout,
                         report_error=partial(self.provider_alerts.request,workspace['name'],workspace=workspace_id),
                         report_proxy_balance_ok=partial(self.provider_alerts.proxy_balance_recovered,workspace_id),
                         ip_cooldown=self.provider_ip_cooldown)
        try:
            api.set_keys(self.registry.credentials(workspace_id))
        except ValueError as exc:
            # Keep access to the owner panel if the key file needs to be restored.
            log.error('Cannot load Tokora credentials for cabinet %s: %s', workspace_id, exc)
        app = ProximaApp(config, store, tg, api)
        app.home_cover_store = self.db
        app.payment_session = self.session
        app.payment_cipher = self.registry.cipher
        app.payment_cooldowns = self.payment_cooldowns
        app.request_rocket_key = partial(self.prompt_rocket_key,workspace_id)
        app.request_flash_key = partial(self.prompt_flash_key,workspace_id)
        app.request_likes_key = partial(self.prompt_likes_key, workspace_id)
        app.mount_likes_system(self.likes_store, self.likes_service)
        app.flash_order_route = f'ws:flash-order:{workspace_id}'
        app.flash_shop_workspace = partial(self.flash_shop_workspace,workspace_id)
        app.flash_lite = ManagedLiteProxies(app, self.flash_supplier, balances=self.flash_balances,
                                          balance_locks=self.flash_balance_locks)
        app.flash_lite_source = workspace_id
        app.flash_plan_available = self.flash_plan_available
        app.flash_order_traffic = partial(self.flash_order_traffic, workspace_id)
        app.flash_personal_count = self.flash_personal_count
        app.flash_personal_target = partial(self.flash_personal_target, workspace_id)
        app.flash_personal_targets = self.flash_personal_targets
        app.flash_target_name = self.flash_target_name
        app.flash_verify_target = partial(self.flash_verify_target, workspace_id)
        app.bot_admission = None if self.cfg.hub_mode else self.admission
        app.cabinet_name = workspace['name']
        app.proxy_stock_route = f'ws:proxy-stock:{workspace_id}'
        app.proxy_workspace_id = workspace_id
        app.proxy_source_selected = lambda uid: self.registry.selected(uid,config.owner_id)==workspace_id
        app.flash_store_hidden = True
        store.paid_tokora_only = True
        store.owned_proxies_only = True
        app.order_alert_route = f'ws:adm-job:{workspace_id}'
        app.template_notice_route = f'ws:template-review:{workspace_id}'
        app.notification_home_route = f'ws:open:{workspace_id}'
        app.notification_access_route = f'ws:subscription:{workspace_id}'
        if self.cfg.hub_mode:
            app.notification_outbox = self.notification_outbox
            app.notification_workspace = workspace_id
        app.personal_proxy_workspace_ready = lambda: (workspace_id != PRIMARY_WORKSPACE and bool(api.clients)
                                                       and self.can_dispatch(workspace_id))
        app.personal_proxy_target_allowed = lambda target: (
            workspace_id==PRIMARY_WORKSPACE and bool(store.proxy_trial(target)) and self.can_dispatch(workspace_id)
            or app.personal_proxy_workspace_ready()
            and {row[0] for row in self.db.conn.execute('SELECT user_id FROM tokora_workspace_members WHERE workspace=?',
                                                       (workspace_id,))} == {target})
        def dispatch_allowed():
            member=store.personal_proxy_config()['member_id']
            return app.personal_proxy_target_allowed(member) if member is not None else self.can_dispatch(workspace_id)
        app.cabinet_dispatch_allowed = dispatch_allowed
        app.member_dispatch_allowed = self.hub_entitled if self.cfg.hub_mode else None
        app.can_switch_cabinet = lambda uid: workspace_id != PRIMARY_WORKSPACE or any(
            row['id'] != PRIMARY_WORKSPACE and self.registry.can_open(row['id'], uid, config.owner_id)
            for row in self.registry.workspaces()
        )
        app.proxy_workspace_for = partial(self.proxy_workspace_for,workspace_id)
        app.open_personal_import = self.open_personal_import
        app.close_personal_import = self.close_personal_upload
        app.proxy_import_policy = self.registry.proxy_import_allowed
        app.proxy_upload_enabled_for = lambda uid,workspace: (
            self.can_open_proxy_workspace(uid,workspace,'personal')
            and self.cabinets[workspace].app.personal_proxy_uploads_enabled(uid))
        app.set_proxy_import_exception = self.registry.set_proxy_import_exception
        store.uses_proxy_packages = lambda uid: (self.registry.proxy_source(uid,workspace_id)=='purchased'
                                                or app.has_paid_proxy_package(uid))
        cabinet = Cabinet(app, api, Worker(store, api, tg, config,
                          dispatch_allowed=app.cabinet_dispatch_allowed,
                          member_dispatch_allowed=self.hub_entitled if self.cfg.hub_mode else None,
                          report_task_error=partial(self.provider_alerts.task,workspace['name']),
                          report_launch_error=partial(self.report_launch_alert,workspace_id,workspace['name']),
                          managed_proxies=app.flash_lite))
        if self.cfg.hub_mode:
            cabinet.worker.notification_outbox = self.notification_outbox
            cabinet.worker.notification_workspace = workspace_id
        self.cabinets[workspace_id] = cabinet
        if self.services is not None:
            self.start_cabinet(cabinet)
        return cabinet

    def start_cabinet(self, cabinet: Cabinet) -> None:
        self.services.create_task(cabinet.worker.run())
        self.services.create_task(cabinet.worker.run_settlements())
        self.services.create_task(cabinet.app.live_cards.run())
        self.services.create_task(cabinet.app.run_payment_checks())
        self.services.create_task(self.run_flash_lite(cabinet.app.flash_lite_source))
        self.services.create_task(cabinet.app.run_order_quality_alerts())

    def can_dispatch(self, workspace: str) -> bool:
        return all(other == workspace or not cabinet.api.clients or self.registry.distinct(workspace, other)
                   for other, cabinet in self.cabinets.items())

    async def verify_existing_cabinets(self) -> None:
        active = [(workspace, cabinet.api) for workspace, cabinet in self.cabinets.items() if cabinet.api.clients]
        for (left_id, left), (right_id, right) in combinations(active, 2):
            if self.registry.distinct(left_id, right_id):
                continue
            before = (tuple(left.clients.values()), tuple(right.clients.values()))
            try:
                left_evidence, right_evidence = await asyncio.gather(cabinet_witnesses(left), cabinet_witnesses(right))
                match = await same_cabinet(left, left_evidence, right, right_evidence)
            except ApiError:
                continue
            if match is False and before == (tuple(left.clients.values()), tuple(right.clients.values())):
                self.registry.confirm_distinct(left_id, right_id)

    async def run_cabinet_verification(self) -> None:
        while True:
            await self.verify_existing_cabinets()
            await asyncio.sleep(30)

    async def run(self) -> None:
        try:
            self.inbox = self.inbox or UpdateInbox(self)
            async with asyncio.TaskGroup() as services:
                self.services = services
                for cabinet in self.cabinets.values():
                    self.start_cabinet(cabinet)
                services.create_task(self.inbox.run(enable_polling=not self.cfg.hub_mode))
                services.create_task(self.run_cabinet_verification())
                services.create_task(self.provider_alerts.run())
                services.create_task(self.likes_service.run())
                if self.cfg.hub_mode:
                    services.create_task(self.notification_outbox.run())
        finally:
            self.services = None

    async def close(self) -> None:
        await asyncio.gather(*(service.close() for cabinet in self.cabinets.values()
                               for service in (cabinet.app.account_imports, cabinet.app.pool_checks)),
                             return_exceptions=True)
        for cabinet in self.cabinets.values():
            if cabinet.app.db is not self.db:
                cabinet.app.db.close()

    async def menu(self, uid: int) -> None:
        is_owner = uid == self.cfg.owner_id
        selected = self.registry.selected(uid, self.cfg.owner_id)
        rows = []
        for item in self.registry.workspaces():
            workspace = item['id']
            if self.registry.can_open(workspace, uid, self.cfg.owner_id):
                prefix = '✓' if workspace == selected else '◇'
                command = 'view' if is_owner else 'open'
                name=item['name'] if is_owner else neutral_text(item['name'])
                label = f'{prefix} {name}'
                if is_owner:
                    counts = self.cabinets[workspace].app.db.counts()
                    label += f' · {counts["queued"]} / {counts["running"]}'
                rows.append([(label, f'ws:{command}:{workspace}', None)])
        if is_owner:
            rows.append([('＋ Добавить кабинет', 'ws:new', 'success')])
        rows.append([('↶ К текущему кабинету', f'ws:open:{selected}', None)])
        title = '▦ Кабинеты и ключи' if is_owner else '▦ Рабочие пулы'
        hint = 'У каждого кабинета показано число заказов в очереди и в работе.' if is_owner else 'Выбери пул для своих заказов.'
        await self.tg.rich(uid, *screen(title, subtitle=hint), keyboard(*rows))

    async def cabinet_screen(self, uid: int, workspace: str) -> None:
        workspace_info = self.registry.workspace(workspace)
        keys = self.registry.keys(workspace)
        online = len(self.cabinets[workspace].api.clients)
        counts = self.cabinets[workspace].app.db.counts()
        awaiting_verification = online > 0 and not self.can_dispatch(workspace)
        caption = ('Запуск ждёт сверки кабинетов. Проверь, что ключи относятся к разным кабинетам.'
                   if awaiting_verification
                   else f'Лимит кабинета · до {self.cabinets[workspace].app.cfg.max_active_external} задач одновременно.')
        rich, plain = screen('▦ ' + workspace_info['name'], [
            ('Код кабинета', workspace), ('Активных ключей', online),
            ('Заказы в очереди / в работе', f'{counts["queued"]} / {counts["running"]}'),
        ], caption=caption)
        rows = []
        for key in keys:
            label = 'Основной ключ' if key['id'] == 'env' else 'Ключ ' + key['id']
            prefix = '✓' if key['enabled'] else '○'
            rows.append([(f'{prefix} {label}', f'ws:key:{workspace}:{key["id"]}', None)])
        rows.extend([
            [('＋ Добавить ключ', f'ws:addkey:{workspace}', 'success')],
            [('▷ Открыть админку кабинета', f'ws:open:{workspace}', 'primary')],
            [('＋ Подключить трафера', f'ws:member:{workspace}', None)],
            [('↶ Кабинеты', 'ws:menu', None)],
        ])
        await self.tg.rich(uid, rich, plain, keyboard(*rows))

    async def key_screen(self, uid: int, workspace: str, key_id: str) -> None:
        key = next((entry for entry in self.registry.keys(workspace) if entry['id'] == key_id), None)
        if key is None:
            return await self.cabinet_screen(uid, workspace)
        action, label = ('disable', 'Выключить') if key['enabled'] else ('enable', 'Включить')
        rows = [[(('× ' if key['enabled'] else '✓ ') + label, f'ws:confirm:{workspace}:{key_id}:{action}', None)]]
        if key_id != 'env':
            rows.append([('× Удалить из бота', f'ws:confirm:{workspace}:{key_id}:delete', 'danger')])
        rows.append([('↶ К кабинету', f'ws:view:{workspace}', None)])
        title = 'Основной ключ' if key_id == 'env' else 'Ключ ' + key_id
        await self.tg.rich(uid, *screen(title, subtitle='Включён' if key['enabled'] else 'Выключен'), keyboard(*rows))

    def known_cabinet_witnesses(self, workspace: str) -> set[str]:
        known = self.registry.witnesses(workspace)
        store = self.cabinets[workspace].app.db
        known.update(f'task:{row[0]}' for row in store.conn.execute(
            'SELECT upstream_id FROM tasks WHERE upstream_id IS NOT NULL ORDER BY updated_at DESC LIMIT 100'))
        return known

    async def add_key(self, uid: int, workspace: str, token: str) -> None:
        if uid != self.cfg.owner_id:
            return
        if not self.registry.workspace(workspace):
            raise ValueError('Кабинет не найден.')
        if self.registry.duplicate_key(token):
            raise ValueError('Этот ключ уже подключён.')
        candidate = Tokora(self.session,self.cfg.base_url,token,self.cfg.upstream_timeout,ip_cooldown=self.provider_ip_cooldown)
        observed = await cabinet_witnesses(candidate)
        cabinets = self.registry.workspaces()
        known_by_cabinet = {item['id']: self.known_cabinet_witnesses(item['id']) for item in cabinets}
        for item in cabinets:
            if item['id'] != workspace and observed.markers.intersection(known_by_cabinet[item['id']]):
                raise ValueError(f'Ключ относится к кабинету «{item["name"]}». Добавь его туда.')
        known = known_by_cabinet[workspace]
        existing = bool(known or self.registry.keys(workspace))
        target = self.cabinets[workspace].api
        if existing and not observed.markers.intersection(known):
            matches = False
            if target.clients:
                try:
                    current = await cabinet_witnesses(target)
                    matches = await same_cabinet(candidate, observed, target, current) is True
                except ApiError:
                    pass
            if not matches:
                for marker in task_witnesses(known)[:3]:
                    if await has_task_witness(candidate, marker):
                        matches = True
                        break
            if not matches:
                raise ValueError('Не удалось подтвердить общий кабинет. Проверь папку аккаунтов или задачу в кабинете.')
        distinct = []
        for item in cabinets:
            current = item['id']
            if current == workspace:
                continue
            peer = self.cabinets[current].api
            if existing and self.registry.distinct(workspace, current):
                continue
            if not peer.clients:
                if self.registry.keys(current):
                    raise ValueError(f'Для сверки включи действующий ключ кабинета «{item["name"]}».')
                continue
            try:
                peer_evidence = await cabinet_witnesses(peer)
                match = await same_cabinet(candidate, observed, peer, peer_evidence)
            except ApiError:
                match = None
            if match is True:
                raise ValueError(f'Ключ относится к кабинету «{item["name"]}». Добавь его туда.')
            if match is None:
                raise ValueError(f'Не удалось отличить этот кабинет от «{item["name"]}». '
                                 'Проверь доступ обоих ключей и создай папку в одном из кабинетов.')
            distinct.append(current)
        self.registry.store_key(workspace, token, observed.markers, distinct_from=tuple(distinct),
                                new_identity=not existing)
        target.set_keys(self.registry.credentials(workspace))
        self.db.log(uid, 'tokora_key_added', workspace)
        if self.key_input and self.key_input[0]==workspace and len(self.key_input)>2 and self.key_input[2]:
            return await self.personal_proxy_setup(uid,[str(self.key_input[2]),workspace],note='Ключ проверен и подключён.')
        await self.cabinet_screen(uid, workspace)

    async def callback(self, uid: int, query: dict) -> None:
        await self.acknowledge(query)
        _, action, *parts = query.get('data', '').split(':')
        is_owner = uid == self.cfg.owner_id
        if action=='personal-setup' and is_owner:
            self.key_input=None
            return await self.personal_proxy_setup(uid,parts)
        if action=='proxy-policy' and is_owner:
            return await self.proxy_policy(uid,parts)
        if action=='proxy-source' and not is_owner and len(parts)<=1:
            return await self.proxy_sources(uid,parts[0] if parts else None)
        if action=='proxy-import' and not is_owner and not parts:
            return await self.open_personal_import(uid)
        if action=='proxy-request' and not is_owner and not parts:
            return await self.request_personal_cabinet(uid)
        if action=='proxy-help' and not is_owner and not parts:
            return await self.personal_import_help(uid)
        if action=='proxy-home' and not is_owner and not parts:
            self.close_personal_upload(uid)
            return await self.cabinets[self.registry.selected(uid,self.cfg.owner_id)].app.proxies(uid)
        if action == 'menu' and not parts:
            return await self.menu(uid)
        if action == 'new' and is_owner and not parts:
            return await self.tg.send(uid, f'Отправь <code>{CREATE_COMMAND} Название</code>.')
        if not parts or not self.registry.can_open(parts[0], uid, self.cfg.owner_id):
            return await self.tg.send(uid, "Этот экран больше недоступен. Открой «Рабочие пулы» заново.")
        workspace = parts[0]
        if action in ('proxy-use-own','proxy-confirm-own','proxy-ready') and not is_owner and len(parts)==1:
            target=self.cabinets[workspace].app
            if action=='proxy-ready':
                if target.db.proxy_mode_for(uid)=='shared' and target.db.is_active(uid,self.cfg.owner_id):
                    if workspace != self.registry.selected(uid,self.cfg.owner_id):
                        return await self.proxy_sources(uid)
                    return await target.create(uid)
                return
            if not target.personal_proxy_access(uid):
                return await self.personal_import_help(uid)
            if action=='proxy-use-own':
                count=len(target.db.account_ids(uid))
                rich,plain=screen('Использовать свои прокси',[
                    ('Кабинет',neutral_text(target.cabinet_name)),('Назначенные аккаунты',count)],
                    caption='Новые заказы будут брать аккаунты из этого кабинета. Уже созданные заказы сохранят источник.')
                return await target.tg.rich(uid,rich,plain,keyboard(
                    [('Использовать свои',f'ws:proxy-confirm-own:{workspace}','success')],
                    [('Оставить текущий источник','ws:proxy-home',None)]))
            return await self.proxy_sources(uid,workspace)
        if action=='proxy-return' and not is_owner and len(parts)==1:
            current=self.registry.selected(uid,self.cfg.owner_id)
            self.close_personal_upload(uid)
            app=self.cabinets[current].app
            return await app.proxies(uid)
        if action=='personal-view' and is_owner and len(parts)==1:
            if self.cabinets[workspace].app.db.personal_proxy_config()['member_id'] is not None:
                self.registry.select(uid,workspace)
                return await self.cabinets[workspace].app.personal_proxy_screen(uid)
            return
        if action=='proxy-stock' and is_owner:
            app=self.cabinets[workspace].app
            if len(parts)==2 and parts[1] in ('check','queue'):
                self.registry.select(uid,workspace)
                return await app.proxy_traffic_callback(uid,'traffic:stock:check' if parts[1]=='check' else 'traffic:fulfill:0')
            if len(parts)==1:
                self.registry.select(uid,workspace)
                return await app.proxy_stock_screen(uid)
            if len(parts)==2 and re.fullmatch(r'[1-9][0-9]{0,18}',parts[1]):
                target=int(parts[1])
                if target<=MAX_USER_ID and app.can_view_proxy_traffic(uid,target):
                    self.registry.select(uid,workspace)
                    return await app.proxy_traffic_member(uid,target)
            return
        if action=='flash-order' and len(parts)==2 and INVOICE_ID.fullmatch(parts[1]):
            app=self.cabinets[workspace].app
            if app.flash_can_view_order(uid, app.flash_order(parts[1])):
                if is_owner:
                    self.registry.select(uid,workspace)
                return await app.flash_order_screen(uid,parts[1])
            return
        if action in ('budget','proxy-purchases') and len(parts)==1 and not is_owner:
            app=self.cabinets[workspace].app
            if app.flash_shop_visible(uid):
                if action=='proxy-purchases':
                    return await app.flash_orders_screen(uid,0)
                return await app.payment_screen(uid,FLASH_STORE_PRODUCT)
            return
        if action in ('proxy','proxy-import') and len(parts) == 1 and not is_owner:
            if action=='proxy-import':
                return await self.open_personal_import(uid,choice=workspace)
            app=self.cabinets[workspace].app
            mode=app.db.proxy_mode_for(uid)
            if not self.can_open_proxy_workspace(uid,workspace,mode):
                return await self.tg.send(uid,'Раздел прокси сейчас недоступен. Открой «Прокси» заново.')
            if mode=='personal':
                return await app.personal_proxy_screen(uid,listing=False,
                    return_workspace=self.registry.selected(uid,self.cfg.owner_id))
            return await app.proxies(uid)
        if action == 'open' and len(parts) == 1:
            if is_owner:
                self.key_input = None
            app = self.cabinets[workspace].app
            if is_owner:
                await app.admin_dashboard(uid)
            else:
                await app.show_home(uid)
            self.registry.select(uid, workspace)
            return
        if action == 'member-job' and len(parts) == 2:
            app = self.cabinets[workspace].app
            if not app.db.task(parts[1], uid):
                return await self.tg.send(uid, "Заказ больше не доступен.")
            self.registry.select(uid, workspace)
            return await app.task(uid, parts[1])
        if action=='account-import' and len(parts)==2 and re.fullmatch(r'[0-9a-f]{12}',parts[1]):
            importer=self.cabinets[workspace].app.account_imports
            if importer.get_job(uid,import_id=parts[1]):
                self.registry.select(uid,workspace)
                return await importer.show(uid,import_id=parts[1])
            return
        if action == 'subscription' and len(parts) == 1:
            self.registry.select(uid, workspace)
            return await self.cabinets[workspace].app.access(uid)
        if not is_owner:
            return
        if action == 'adm-job' and len(parts) == 2 and re.fullmatch(r'[0-9a-f]{8}', parts[1]):
            self.registry.select(uid, workspace)
            return await self.cabinets[workspace].app.admin_job(uid, parts[1])
        if action == 'template-review' and len(parts) == 2 and re.fullmatch(r'[0-9a-f]{12}', parts[1]):
            self.registry.select(uid, workspace)
            return await self.cabinets[workspace].app.template_review_action(uid, 'tr:view:'+parts[1])
        if action == 'accounts' and len(parts) == 1:
            self.registry.select(uid, workspace)
            return await self.cabinets[workspace].app.accounts(uid)
        if action == 'folders' and len(parts) == 1:
            self.registry.select(uid, workspace)
            return await self.cabinets[workspace].app.account_folders(uid, 0)
        if action == 'view' and len(parts) == 1:
            return await self.cabinet_screen(uid, workspace)
        if action == 'addkey' and len(parts) == 1:
            self.key_input = (workspace, time.monotonic() + 600, None)
            name = self.registry.workspace(workspace)['name']
            return await self.tg.send(uid, f'Вставь ключ доступа для кабинета «{h(name)}» одним сообщением. '
                                      'Нужны права чтения задач и аккаунтов.')
        if action == 'member' and len(parts) == 1:
            return await self.tg.send(uid, f'Отправь <code>{MEMBER_COMMAND} {workspace} ID</code>, '
                                      'затем выдай подписку и назначь аккаунты в админке этого кабинета.')
        if action == 'key' and len(parts) == 2:
            self.key_confirmation = None
            return await self.key_screen(uid, workspace, parts[1])
        if (action == 'confirm' and len(parts) == 3) or (action == 'apply' and len(parts) == 4):
            key_id, change = parts[1:3]
            labels = {'disable': 'Выключить', 'enable': 'Включить', 'delete': 'Удалить'}
            if change not in labels or not any(key['id'] == key_id for key in self.registry.keys(workspace)):
                return
            if key_id == 'env' and change == 'delete':
                return
            if action == 'confirm':
                nonce = token_hex(6)
                self.key_confirmation = ((workspace, key_id, change, nonce), time.monotonic() + 600)
                return await self.tg.send(uid, f'<b>{labels[change]} ключ?</b>', keyboard(
                    [(f'✓ {labels[change]}', f'ws:apply:{workspace}:{key_id}:{change}:{nonce}', 'danger')],
                    [('↶ Отмена', f'ws:key:{workspace}:{key_id}', None)]))
            confirmation = self.key_confirmation
            if not confirmation or confirmation[0] != tuple(parts) or time.monotonic() > confirmation[1]:
                return await self.tg.send(uid, 'Открой карточку ключа и подтверди действие заново.')
            self.key_confirmation = None
            self.registry.change_key(workspace, key_id, change)
            self.cabinets[workspace].api.set_keys(self.registry.credentials(workspace))
            self.db.log(uid, 'tokora_key_' + change, f'{workspace}:{key_id}')
            return await self.cabinet_screen(uid, workspace)

    def report_launch_alert(self, workspace_id: str, cabinet_name: str, task_id: str, error: ApiError,
                            *, summary: dict[str, int] | None = None) -> None:
        markup = None
        if error.status == 409 and error.code == 'accounts_burned':
            rows = [
                [('Открыть заказ', f'ws:adm-job:{workspace_id}:{task_id}', 'primary')],
                [('Аккаунты кабинета', f'ws:accounts:{workspace_id}', None),
                 ('Папки кабинета', f'ws:folders:{workspace_id}', None)],
            ]
            markup = keyboard(*rows)
        self.provider_alerts.launch(cabinet_name, task_id, error, summary=summary, markup=markup)

    async def hub_get(self, path: str) -> dict:
        try:
            async with self.session.get(
                f'{self.cfg.hub_traffic_url}/internal/hub/{path}',
                headers={'X-Hub-Token': self.cfg.hub_internal_token},
                timeout=ClientTimeout(total=2),
            ) as response:
                response.raise_for_status()
                data = await response.json()
                if not isinstance(data, dict):
                    raise ValueError('Invalid Hub reply')
                return data
        except (ClientError, TimeoutError, ValueError) as exc:
            raise HubUnavailable from exc

    async def hub_entitled(self, actor: int) -> bool:
        if actor == self.cfg.owner_id:
            return True
        return self.can_user_enter_soft(actor, {'_hub_access': await self.hub_get(f'access/{actor}')})

    async def suspend_section(self, actor: int) -> None:
        self.leave_section(actor)
        for cabinet in self.cabinets.values():
            live = cabinet.app.live_cards
            card = live.cards.get(actor)
            if card is not None:
                await live.leave_message(actor, card.message_id)

    def leave_section(self, actor: int) -> None:
        self.close_personal_upload(actor)
        selected = self.registry.selected(actor, self.cfg.owner_id)
        self.cabinets[selected].app.leave_for_home(actor)
        if actor == self.cfg.owner_id:
            self.key_input = self.rocket_key_input = self.flash_key_input = self.likes_key_input = None
            self.key_confirmation = None
            self.likes_store.clear_pending_key_prompt()

    def can_user_enter_soft(self, actor: int, update: dict | None = None) -> bool:
        """Verify entry to Soft: Hub mode uses verified Traffic entitlement (fail-closed)."""
        if not self.cfg.hub_mode:
            return self.admission.can_enter(actor)
        if not isinstance(update, dict):
            return False
        hub_access = update.get('_hub_access')
        if not isinstance(hub_access, dict):
            return False
        return bool(
            type(hub_access.get('tg_id')) is int
            and hub_access.get('tg_id') == actor
            and hub_access.get('allowed') is True
            and hub_access.get('soft_access') is True
            and hub_access.get('is_approved') is True
            and hub_access.get('is_blocked') is False
        )

    def can_open_proxy_workspace(self,uid,workspace,mode):
        entered = (uid == self.cfg.owner_id) or (
            self.cabinets[workspace].app.db.is_active(uid, self.cfg.owner_id)
            if self.cfg.hub_mode
            else self.admission.can_enter(uid)
        )
        if not entered or not self.registry.can_open(workspace,uid,self.cfg.owner_id):
            return False
        app=self.cabinets[workspace].app
        if not app.db.is_active(uid,self.cfg.owner_id):
            return False
        if mode=='personal':
            return app.personal_proxy_access(uid)
        return mode=='shared' and bool(app.proxy_payment_available(uid) and app.payment_client()
                                       or app.pending_invoice(uid,'proxy') or app.pending_proxy_purchases(uid)
                                       or app.db.proxy_overview(uid)['credit'])

    def flash_shop_workspace(self, current, uid):
        sellers = [(workspace,cabinet.app) for workspace,cabinet in self.cabinets.items() if workspace!=current
                   and self.registry.can_open(workspace,uid,self.cfg.owner_id) and cabinet.app.flash_shop_visible(uid)]
        return next(((workspace,app) for workspace,app in sellers
                     if app.pending_invoice(uid,FLASH_STORE_PRODUCT)
                     or app.flash_shop_available(uid) and app.payment_client()),sellers[0] if sellers else None)

    def flash_supplier(self, workspace):
        cabinet = self.cabinets.get(workspace)
        return cabinet.app.flash_client() if cabinet else None

    def flash_plan_available(self, plan):
        return all(not cabinet.app.db.conn.execute('SELECT 1 FROM flash_orders WHERE plan_id=?', (plan,)).fetchone()
                   for cabinet in self.cabinets.values())

    def flash_order_traffic(self, source, target, buyer, purchase_id):
        if cabinet := self.cabinets.get(target):
            return cabinet.app.db.proxy_package_orders(buyer,source,purchase_id)
        return None

    def flash_personal_count(self):
        return sum(bool((uid := cabinet.app.db.personal_proxy_config()['member_id'])
                        and self.can_open_proxy_workspace(uid,wid,'personal'))
                   for wid,cabinet in self.cabinets.items())

    def flash_personal_target(self, source, uid):
        options = list(self.flash_personal_targets(uid))
        return source if source in options else options[0] if len(options)==1 else None

    def flash_target_name(self,workspace):
        record=self.registry.workspace(workspace) if workspace else None
        return record['name'] if record else 'Личный кабинет'

    def flash_personal_targets(self,uid):
        return {wid:self.flash_target_name(wid) for wid in self.cabinets if self.can_open_proxy_workspace(uid,wid,'personal')}

    async def flash_verify_target(self, source, uid, expected_target=None):
        target = expected_target if expected_target is not None else self.flash_personal_target(source, uid)
        if target not in self.cabinets or not self.can_open_proxy_workspace(uid, target, 'personal'):
            raise ValueError('Personal proxy workspace unavailable.')
        await personal_proxy_inventory(self.cabinets[target].api)
        if target not in self.cabinets or not self.can_open_proxy_workspace(uid, target, 'personal'):
            raise ValueError('Personal proxy workspace unavailable.')
        return target

    async def run_flash_lite(self, source):
        while True:
            try:
                await self.provision_flash_lite(source)
            except Exception as exc:
                log.error('Lite provisioning in workspace %s: %s', source, type(exc).__name__)
            await asyncio.sleep(20)

    async def provision_flash_lite(self, source):
        seller = self.cabinets[source].app
        db = seller.db.conn
        db.execute('''INSERT OR IGNORE INTO flash_lite_delivery(client_id)
            SELECT f.client_id FROM flash_orders f JOIN payment_invoices p USING(client_id)
            WHERE f.purchase_product=? AND f.plan_id IS NOT NULL AND f.fulfilled_at IS NULL
            AND p.state='paid' AND p.product=? AND p.testnet=0''', (FLASH_LITE_PRODUCT, FLASH_STORE_PRODUCT))
        pending = db.execute("""SELECT client_id FROM flash_lite_delivery WHERE stage!='connected'
            AND retry_at<=? ORDER BY retry_at,client_id LIMIT 5""", (now(),)).fetchall()
        for (client_id,) in pending:
            async with seller.invoice_locks.setdefault(client_id, asyncio.Lock()):
                order = seller.flash_order(client_id)
                if not order or order['purchase_product'] != FLASH_LITE_PRODUCT or not order['plan_id']:
                    db.execute("UPDATE flash_lite_delivery SET stage='review',reason='review',retry_at=? WHERE client_id=?",
                               (now()+300, client_id))
                    continue
                uid, plan = order['user_id'], order['plan_id']
                assigned=order['flash_target']
                delivery=order['lite_target']
                target=assigned or delivery
                stage, reason, delay = 'setup', 'target_unavailable' if target else 'target_unassigned', 60
                if target and (not delivery or delivery==target) and self.can_open_proxy_workspace(uid, target, 'personal'):
                    db.execute('UPDATE flash_lite_delivery SET target=? WHERE client_id=?', (target, client_id))
                    stage, reason = 'checking', 'supplier'
                    personal = self.cabinets[target].app.flash_lite
                    try:
                        remaining = await personal.remaining(source,plan)
                        if not remaining:
                            reason = 'quota' if remaining==0 else 'supplier'
                            db.execute('UPDATE flash_lite_delivery SET stage=?,reason=?,retry_at=? WHERE client_id=?',
                                       (stage,reason,now()+delay,client_id))
                            continue
                        if not order['proxy_data']:
                            client = seller.flash_client()
                            if not client:
                                raise FlashError()
                            lines = lite_proxy_lines(await client.proxy_lines(plan, lite=True))
                            seller.save_flash_delivery(client_id, '\n'.join(lines))
                        else:
                            data = seller.payment_cipher().decrypt(order['proxy_data']).decode('utf-8')
                            lines = lite_proxy_lines(data)
                        reason = 'check'
                        stage = await personal.install(uid, source, client_id, plan, lines)
                        if stage=='connected':
                            reason = ''
                    except (ApiError, FlashError) as exc:
                        # Keep the paid order retryable during rate limits or upstream downtime.
                        delay = max(60, int(exc.retry_after))
                    except LiteImportUnconfirmed:
                        stage, reason, delay = 'review', 'review', 300
                    except (InvalidToken, UnicodeError, OSError) as exc:
                        stage, reason, delay = 'review', 'review', 300
                        log.warning('Could not read protected Lite delivery for %s (%s)', client_id, type(exc).__name__)
                    except ValueError:
                        reason = 'busy' if reason=='check' else 'supplier'
                db.execute('UPDATE flash_lite_delivery SET stage=?,reason=?,retry_at=? WHERE client_id=?',
                           (stage, reason, now()+delay, client_id))

    def proxy_workspace_for(self,current,uid,mode):
        matches=[workspace for workspace in self.cabinets if workspace!=current
                 and self.can_open_proxy_workspace(uid,workspace,mode)]
        return matches[0] if len(matches)==1 else None

    def personal_import_states(self) -> dict[int,list[tuple[str,str]]]:
        states = {}
        main=self.cabinets[PRIMARY_WORKSPACE].app
        for (member,) in self.db.conn.execute('SELECT user_id FROM proxy_trials'):
            if not main.personal_proxy_access(member):
                status='access'
            else:
                status='import' if main.personal_proxy_uploads_enabled(member) else 'permission'
            states[member]=[(PRIMARY_WORKSPACE,status)]
        reservations = self.registry.personal_setups()
        for workspace,cabinet in self.cabinets.items():
            if workspace==PRIMARY_WORKSPACE:
                continue
            app=cabinet.app
            attached=app.db.personal_proxy_config()['member_id']
            member=attached or reservations.get(workspace)
            if member is None:
                continue
            if not cabinet.api.clients:
                status='key'
            elif not app.personal_proxy_workspace_ready():
                status='verify'
            elif not attached:
                status='attach'
            elif not (True if self.cfg.hub_mode else self.admission.can_enter(member)) or not app.personal_proxy_target_allowed(member):
                status='configuration'
            elif not app.db.is_active(member,self.cfg.owner_id):
                status='access'
            elif not app.personal_proxy_uploads_enabled(member):
                status='permission'
            else:
                status='import'
            states.setdefault(member,[]).append((workspace,status))
        for pools in states.values():
            pools.sort(key=lambda pair:IMPORT_PRIORITY.index(pair[1]))
        return states

    async def personal_import_help(self, uid, *, notice=''):
        selected=self.registry.selected(uid,self.cfg.owner_id)
        app=self.cabinets[selected].app
        pools=self.personal_import_states().get(uid,[])
        state=pools[0][1] if pools else 'missing'
        hints = {
            'import':'Импорт доступен. Готовность заказов проверяется отдельно в разделе «Свои прокси».',
            'permission':'Владелец выключил загрузку для твоего аккаунта. Попроси разрешить импорт.',
            'access':'Попроси владельца выдать доступ в личном кабинете.',
            'missing':'Попроси владельца открыть твою карточку и нажать «Подключить личные прокси».',
        }
        values=[('Импорт',MEMBER_IMPORT_STATES[state]),
                ('Сейчас для заказов',PROXY_SOURCE_LABELS.get(app.db.order_proxy_mode(uid),'Прокси кабинета'))]
        rows=[]
        if state=='import':
            rows.append([('↑ Импортировать прокси','ws:proxy-import','primary')])
        elif state in ('missing','key','attach','access','configuration','verify'):
            rows.append([('Запросить подключение','ws:proxy-request','primary')])
        if state in ('import','permission'):
            rows.extend([[('Личные прокси · '+neutral_text(self.cabinets[workspace].app.cabinet_name)[:25],
                           f'ws:proxy:{workspace}',None)] for workspace,status in pools if status in ('import','permission')])
        rows.append([('Выбрать источник','ws:proxy-source',None),('↶ Прокси','proxies',None)])
        rich,plain=screen('Личные прокси и импорт',values,subtitle=notice,
            caption=hints.get(state,'Попроси владельца открыть твою карточку и завершить настройку личного кабинета.'))
        markup=keyboard(*rows)
        markup['inline_keyboard'].insert(-1,[{'text':'🌐 Сайт Flash','url':FLASH_PROVIDER_URL}])
        await app.tg.rich(uid,rich+'<p>'+PROXY_IMPORT_TIP+'</p>',plain+'\n\n'+PROXY_IMPORT_TIP,markup)

    async def request_personal_cabinet(self,uid):
        current=self.registry.selected(uid,self.cfg.owner_id)
        app=self.cabinets[current].app
        if not app.db.is_active(uid,self.cfg.owner_id):
            return await app.access(uid)
        if any(status=='import' for _,status in self.personal_import_states().get(uid,())):
            return await self.open_personal_import(uid)
        day=int(time.time())//86400
        key=f'personal-cabinet-request:{uid}'
        saved=self.db.conn.execute('SELECT value FROM metadata WHERE key=?',(key,)).fetchone()
        if not saved or saved[0]!=str(day):
            text=f'<b>Запрос на свои прокси</b>\nТрафер · {uid}\nНужно подключить его отдельный кабинет Tokora.'
            markup=keyboard([('Настроить личный кабинет',f'ws:personal-setup:{uid}','primary')])
            if self.cfg.hub_mode:
                self.notification_outbox.enqueue(f'{key}:{day}',self.cfg.owner_id,'operations',
                    'Запрос на свои прокси',text=text,markup=markup,workspace=current)
            else:
                await self.tg.send(self.cfg.owner_id,text,markup)
            self.db.conn.execute('INSERT OR REPLACE INTO metadata VALUES (?,?)',(key,str(day)))
        return await self.personal_import_help(uid,notice='Запрос отправлен. После подключения кабинета откроется загрузка.')

    def personal_upload_workspace(self,uid):
        row=self.db.conn.execute("SELECT value FROM metadata WHERE key=?",(f'personal_upload:{uid}',)).fetchone()
        return row[0] if row else None

    def close_personal_upload(self,uid):
        workspace=self.personal_upload_workspace(uid)
        if workspace is None:
            return
        self.db.conn.execute("DELETE FROM metadata WHERE key=?",(f'personal_upload:{uid}',))
        if workspace in self.cabinets:
            db=self.cabinets[workspace].app.db
            if (draft:=db.draft(uid)) and draft['mode']=='personal_proxy_upload':
                db.clear_draft(uid)

    async def open_personal_import(self, uid, *, choice=None):
        current=self.registry.selected(uid,self.cfg.owner_id)
        app=self.cabinets[current].app
        allowed=[workspace for workspace,status in self.personal_import_states().get(uid,[]) if status=='import']
        if choice is not None:
            if choice not in allowed:
                return await self.personal_import_help(uid,notice='Этот кабинет сейчас недоступен для загрузки.')
            allowed=[choice]
        elif current in allowed:
            allowed=[current]
        if len(allowed)==1:
            workspace=allowed[0]
            if self.personal_upload_workspace(uid)!=workspace:
                self.close_personal_upload(uid)
            self.db.conn.execute('INSERT OR REPLACE INTO metadata VALUES (?,?)',(f'personal_upload:{uid}',workspace))
            return await self.cabinets[workspace].app.personal_proxy_callback(uid,'pp:upload',return_workspace=current)
        back=[('↶ Прокси','proxies',None)]
        if allowed:
            rows=[[(neutral_text(self.cabinets[workspace].app.cabinet_name)[:36],f'ws:proxy-import:{workspace}',None)]
                  for workspace in allowed]
            rich,plain=screen('Импорт прокси',subtitle='Выбери, куда загрузить прокси.')
            return await app.tg.rich(uid,rich,plain,keyboard(*rows,back))
        return await self.personal_import_help(uid)

    def personal_setup_candidate(self, workspace, target):
        if workspace==PRIMARY_WORKSPACE or workspace not in self.cabinets:
            return False
        store=self.cabinets[workspace].app.db
        members={row[0] for row in self.db.conn.execute(
            'SELECT user_id FROM tokora_workspace_members WHERE workspace=?',(workspace,))}
        return (members<={target} and self.registry.personal_setup_owner(workspace) in (None,target)
                and store.personal_proxy_config()['member_id'] in (None,target)
                and not store.conn.execute('SELECT 1 FROM accounts WHERE user_id<>? LIMIT 1',(target,)).fetchone())

    async def personal_proxy_setup(self, uid, parts, *, note=''):
        if (uid!=self.cfg.owner_id or not 1<=len(parts)<=3 or not re.fullmatch(r'[1-9][0-9]{0,18}',parts[0])):
            return
        target=int(parts[0])
        if target==uid or target>MAX_USER_ID:
            return
        if self.cfg.hub_mode:
            profile = await self.hub_get(f'access/{target}')
            if not self.can_user_enter_soft(target, {'_hub_access': profile}):
                return await self.tg.send(uid, 'Доступ трафера к Soft закрыт.')
        else:
            if not self.admission.can_enter(target):
                return
            profile=self.db.conn.execute(
                'SELECT first_name,last_name,username FROM bot_admissions WHERE user_id=?',(target,)).fetchone()
        name=(' '.join(filter(None,(profile['first_name'],profile['last_name']))) or profile['username']) if profile else ''
        name=name or str(target)
        route=f'ws:personal-setup:{target}'
        back=[('↶ Карточка трафера',f'ws:proxy-policy:{target}',None)]
        workspace=parts[1] if len(parts)>1 else ''
        candidates=[item for item in self.registry.workspaces() if self.personal_setup_candidate(item['id'],target)]
        if workspace=='new' and len(parts)==2:
            waiting=next((entry['id'] for entry in candidates if self.registry.can_open(entry['id'],target,self.cfg.owner_id)
                          and not self.cabinets[entry['id']].api.clients),None)
            if waiting:
                return await self.personal_proxy_setup(uid,[parts[0],waiting])
            label=f'Личные прокси {target}'
            existing={entry['name'].casefold() for entry in self.registry.workspaces()}
            suffix=1
            while label.casefold() in existing:
                suffix+=1
                label=f'Личные прокси {target} · {suffix}'[:36]
            workspace=self.registry.create_workspace(label)
            self.open_cabinet(self.registry.workspace(workspace))
            self.registry.reserve_personal_setup(workspace,target)
            self.registry.allow_member(workspace,target)
            self.db.log(uid,'tokora_workspace_added',workspace)
            return await self.personal_proxy_setup(uid,[parts[0],workspace])
        if not workspace:
            rich,plain=screen('Личные прокси · '+name,subtitle=note or 'Выбери отдельный кабинет для этого трафера.')
            rows=[[(entry['name'],f'{route}:{entry["id"]}',None)] for entry in candidates]
            return await self.tg.rich(uid,rich,plain,keyboard(*rows,
                [('＋ Создать личный кабинет',route+':new','primary')],back))
        if not self.personal_setup_candidate(workspace,target):
            return await self.personal_proxy_setup(uid,[parts[0]],note='Этот кабинет нельзя использовать для личного пула.')
        cabinet=self.cabinets[workspace]
        app=cabinet.app
        prefix=f'{route}:{workspace}'
        action=parts[2] if len(parts)==3 else ''
        connected=app.db.personal_proxy_config()['member_id']==target
        if action=='key':
            self.registry.reserve_personal_setup(workspace,target)
            self.key_input=(workspace,time.monotonic()+600,target)
            return await self.tg.send(uid,'Пришли одним сообщением API-ключ отдельного кабинета Tokora для '+h(name)+
                '. Для отмены нажми «К настройке» или отправь /cancel.',
                keyboard([('↶ К настройке',prefix,None)]))
        if action=='access' and connected:
            self.registry.select(uid,workspace)
            return await app.admin_user(uid,target)
        if action=='confirm' and app.personal_proxy_workspace_ready():
            try:
                if not connected:
                    await app.connect_personal_proxy(uid,target,lambda member: self.personal_setup_candidate(workspace,member)
                                                     and app.personal_proxy_workspace_ready())
                self.registry.allow_member(workspace,target)
                connected=True
                note='Личный пул подключён.'
            except ApiError:
                note='Кабинет Tokora не подтвердил проверку прокси. Проверь права ключа и повтори.'
            except ValueError as exc:
                note=str(exc)
        values=[('Кабинет',app.cabinet_name)]
        if not cabinet.api.clients:
            status='Нужен API-ключ отдельного кабинета Tokora.'
            primary=[('Подключить ключ',prefix+':key','primary')]
        elif not app.personal_proxy_workspace_ready():
            status='Бот ещё проверяет, что это отдельный кабинет Tokora.'
            primary=[('↻ Проверить снова',prefix,'primary'),('Ключи кабинета',f'ws:view:{workspace}',None)]
        elif not connected or not self.registry.can_open(workspace,target,self.cfg.owner_id):
            status='Можно подключить личные прокси. Этот кабинет будет закреплён за одним трафером.'
            primary=[('Подключить личные прокси',prefix+':confirm','primary')]
        elif not app.db.is_active(target,self.cfg.owner_id):
            status='Личный пул подключён. Осталось выдать траферу доступ к этому кабинету.'
            primary=[('Выдать доступ',prefix+':access','primary')]
        elif not app.personal_proxy_uploads_enabled(target):
            status='Личный пул готов. Загрузка выключена правилом импорта.'
            primary=[('Разрешить импорт',f'ws:proxy-policy:{target}:allow','primary')]
        else:
            status='Готово. Трафер может нажать «Импортировать прокси» в разделе «Прокси».'
            primary=[]
        rich,plain=screen('Личные прокси · '+name,values,subtitle=note or status,caption=status if note else '')
        await self.tg.rich(uid,rich,plain,keyboard(primary,[('Выбрать кабинет',route,None)],back))

    async def proxy_trial_panel(self,uid,target,action):
        """Owner opt-in for a single member. No file writes by default."""
        if uid!=self.cfg.owner_id:
            return
        main=self.cabinets[PRIMARY_WORKSPACE].app
        route=f'ws:proxy-policy:{target}:'
        trial=self.db.proxy_trial(target)
        note=''
        if action in ('trial-on','trial-off'):
            busy=self.db.conn.execute(f"SELECT 1 FROM tasks WHERE user_id=? AND state IN ({','.join('?' for _ in OPEN_STATES)})",
                                      (target,*OPEN_STATES)).fetchone()
            if busy or self.db.account_actions_pending(self.db.account_ids(target)) or self.db.account_check_pending():
                note='Дождись окончания заказов и операций с аккаунтами.'
            elif action=='trial-off':
                self.close_personal_upload(target)
                self.db.conn.execute('DELETE FROM proxy_trials WHERE user_id=?',(target,))
                self.db.log(uid,'proxy_trial_off',str(target))
                return await self.proxy_policy(uid,[str(target)])
            elif (not self.db.is_active(target,uid) or self.db.personal_proxy_config()['member_id'] is not None
                  or main.pending_invoice(target,'proxy') or main.pending_proxy_purchases(target)
                  or self.db.proxy_overview(target)['credit'] or self.personal_import_states().get(target)):
                note='Нужен активный трафер без покупок в ожидании, остатка пакета и другого личного пула.'
            else:
                self.db.conn.execute('INSERT INTO proxy_trials(user_id) VALUES (?)',(target,))
                self.db.log(uid,'proxy_trial_on',str(target))
                trial=self.db.proxy_trial(target)
        rows=[]
        values=[('Трафер',main._member_label(target)),('Тест в основном кабинете','Включён' if trial else 'Выключен')]
        if trial:
            accounts,total=await main.personal_proxy_accounts(target)
            verified=False
            inventory=None
            try:
                inventory,_=await personal_proxy_inventory(main.api)
                verified=True
            except ValueError:
                # A mixed cabinet can be inspected, even when a live upload isn't safe.
                try:
                    inventory=(await proxy_inventory(main.api)).rows
                except ApiError:
                    pass
            except ApiError:
                pass
            values.extend([('Режим кабинета','Подтверждён' if verified else 'Не подтверждён'),
                           ('Свои прокси',len(self.db.owned_personal_proxies(target,inventory))
                            if inventory is not None else 'Нет данных'),
                           ('Аккаунты с ID прокси',f'{sum(bool(a.get("proxyId")) for a in accounts.values())} из {total}'
                            if accounts is not None else 'Нет данных')])
            if inventory is not None and accounts:
                current={aid:row.get('proxyId') for aid,row in accounts.items()}
                issues=self.db.inspect_bindings(target,current,accounts,inventory)
                for reason,label in [('foreign','Чужая привязка подтверждена'),('outside','Вне списка трафера'),
                                     ('tokora','Назначен общий пакет'),('unknown','Не подтверждены'),
                                     ('failed','Недоступны'),('empty','Нет рабочих прокси')]:
                    if reason in issues:
                        values.append((label,len(issues[reason])))
            last=self.db.conn.execute("""SELECT target FROM audit WHERE user_id=? AND action='proxy_trial_preview'
                                         ORDER BY rowid DESC LIMIT 1""",(target,)).fetchone()
            if last:
                values.append(('Последний файл · подходят / всего',last[0]))
            if not self.db.proxy_trial(target):
                return
            if verified and main.personal_proxy_access(target) and main.personal_proxy_uploads_enabled(target):
                if action=='trial-file':
                    self.db.conn.execute('UPDATE proxy_trials SET permit_until=? WHERE user_id=?',(now()+600,target))
                    self.db.log(uid,'proxy_trial_file',str(target))
                    note='Разрешён один файл на 10 минут. Траферу нужно заново открыть загрузку.'
                rows.append([('Разрешить один файл на 10 мин',route+'trial-file','danger')])
                caption='Это запись в Tokora. Сохрани резервную копию исходных прокси до разрешения. Бот проверит сохранность списка после каждой порции.'
            else:
                caption='Доступна только проверка формата. Для записи нужны разрешённый импорт, подтверждённый ownOnly и отсутствие общего пакета.'
            rows.append([('↻ Обновить',route+'trial',None),('Завершить тест',route+'trial-off',None)])
        else:
            caption='Режим личных прокси только для этого трафера. Сначала файл проверяется без отправки в Tokora. Обычные пакеты для него будут недоступны на время теста.'
            rows.append([('Включить тест',route+'trial-on','primary')])
        rows.append([('↶ К импорту',f'ws:proxy-policy:{target}',None)])
        rich,plain=screen('Тест личных прокси',values,subtitle=note,caption=caption)
        await self.cabinets[self.registry.selected(uid,uid)].app.tg.rich(uid,rich,plain,keyboard(*rows))

    async def proxy_policy(self,uid,parts):
        if not parts or parts in (['on'],['off']):
            if parts:
                self.registry.set_proxy_import_default(parts[0]=='on')
                self.db.log(uid,'proxy_import_default',parts[0])
            default=self.registry.proxy_import_default()
            current='Запрещён' if default is False else 'Разрешён'
            rich,plain=screen('Общее правило импорта',[('Доступ по умолчанию',current)],
                caption='Чтобы подключить личный пул или проверить доступ конкретного человека, нажми «Выбрать трафера».')
            rows=[
                [('Выбрать трафера','ws:proxy-policy:members:0','primary')],
                [('Разрешить по умолчанию','ws:proxy-policy:on',None),
                 ('Запретить по умолчанию','ws:proxy-policy:off',None)],
                [('↶ Личные прокси','pp:admin',None)],
            ]
        elif (len(parts) in (2,3) and parts[0]=='members' and re.fullmatch(r'[0-9]{1,6}',parts[1])
                and (len(parts)==2 or parts[2] in ('all','issues','ready'))):
            page=int(parts[1])
            if self.cfg.hub_mode:
                members = (await self.hub_get('members'))['members']
            else:
                members=self.db.conn.execute("""SELECT user_id,first_name,last_name,username FROM bot_admissions
                    WHERE state='approved' AND user_id<>? ORDER BY first_name COLLATE NOCASE,last_name,user_id""",(uid,)).fetchall()
            states=self.personal_import_states()
            current_filter=parts[2] if len(parts)==3 else 'all'
            ready_count=sum(bool(states.get(member['user_id']) and states[member['user_id']][0][1]=='import')
                            for member in members)
            if current_filter!='all':
                members=[member for member in members
                         if bool(states.get(member['user_id']) and states[member['user_id']][0][1]=='import')
                         == (current_filter=='ready')]
            page=min(page,max(0,(len(members)-1)//8))
            rich,plain=screen('Личные прокси команды',
                subtitle='Открой карточку трафера, чтобы увидеть статус и следующий шаг.' if members else 'В этой группе траферов нет.')
            filters=[('Все','all'),('Нужно настроить','issues'),(f'Импорт открыт · {ready_count}','ready')]
            rows=[[(label,'ws:proxy-policy:members:0:'+key,'primary' if key==current_filter else None)
                   for label,key in filters]]
            for member in members[page*8:(page+1)*8]:
                target=member['user_id']
                pools=states.get(target,[])
                status=IMPORT_STATES[pools[0][1] if pools else 'missing']
                name=(' '.join(filter(None,(member['first_name'],member['last_name']))) or
                      ('@'+member['username'] if member['username'] else str(target)))
                rows.append([(f'{name[:34]} · {status}',f'ws:proxy-policy:{target}',None)])
            nav=[]
            if page:
                nav.append(('← Назад',f'ws:proxy-policy:members:{page-1}:{current_filter}',None))
            if (page+1)*8<len(members):
                nav.append(('Дальше →',f'ws:proxy-policy:members:{page+1}:{current_filter}',None))
            rows.extend([nav,[('Общее правило','ws:proxy-policy',None),('↶ Прокси','proxies',None)]])
        else:
            if (len(parts)>2 or not re.fullmatch(r'[1-9][0-9]{0,18}',parts[0])
                    or not 0<int(parts[0])<=MAX_USER_ID or int(parts[0])==uid):
                return
            target=int(parts[0])
            apps=[cabinet.app for workspace,cabinet in self.cabinets.items()
                  if self.registry.can_open(workspace,target,self.cfg.owner_id) and cabinet.app.db.user(target)]
            if self.cfg.hub_mode:
                profile = await self.hub_get(f'access/{target}')
                if not self.can_user_enter_soft(target, {'_hub_access': profile}):
                    return await self.tg.send(uid, 'Доступ трафера к Soft закрыт.')
            elif not apps and not self.admission.state(target):
                return
            if len(parts)==2:
                if parts[1] in ('trial','trial-on','trial-off','trial-file'):
                    return await self.proxy_trial_panel(uid,target,parts[1])
                values={'allow':True,'deny':False,'default':None}
                if parts[1] not in values:return
                self.registry.set_proxy_import_exception(target,values[parts[1]])
                self.db.log(uid,'proxy_import_exception',f'{target}:{parts[1]}')
            rule=self.registry.proxy_import_exception(target)
            pools=self.personal_import_states().get(target,[])
            current,state=pools[0] if pools else ('','missing')
            ready=state=='import'
            status='Разрешён' if rule is True else 'Запрещён' if rule is False else 'По общему правилу'
            label = apps[0]._member_label(target) if apps else str(target)
            if self.cfg.hub_mode and not apps:
                label = profile['first_name'] or profile['username'] or label
            next_steps={
                'missing':'Подключи личный пул, чтобы трафер мог загружать прокси.',
                'import':'Трафер может нажать «Импортировать прокси» в разделе «Прокси».',
                'permission':'Личный кабинет готов. Нажми «Разрешить импорт».',
                'access':'Выдай траферу доступ в личном кабинете.',
            }
            trial=self.db.proxy_trial(target)
            if trial:
                next_steps['import']='Выбран тест. Для проверки формата достаточно примера с вымышленными данными.'
            rich,plain=screen('Импорт прокси · '+label,[
                ('Загрузка','Проверка формата' if ready and trial and trial['permit_until']<=now() else 'Доступна' if ready else IMPORT_STATES[state]),
                *[('Кабинет',self.cabinets[workspace].app.cabinet_name+' · '+IMPORT_STATES[pool_state])
                  for workspace,pool_state in pools[:3]],
                ('Разрешение трафера',status),
            ],subtitle=next_steps.get(state,'Заверши настройку личного кабинета.'))
            route=f'ws:proxy-policy:{target}:'
            setup=f'ws:personal-setup:{target}'
            can_set_up=current and self.personal_setup_candidate(current,target)
            if can_set_up:
                setup+=':'+current
            if state=='access' and can_set_up:
                primary=[('Выдать доступ',setup+':access','primary')]
            elif state=='import':
                primary=[('Открыть личные прокси',f'ws:personal-view:{current}','primary')]
            elif state=='permission':
                primary=[]
            else:
                label='Подключить личные прокси' if state=='missing' else 'Продолжить настройку'
                primary=[(label,setup,'primary')]
            rows=[] if trial else [primary]
            if not current or current==PRIMARY_WORKSPACE:
                rows.append([('Тест в основном кабинете',route+'trial','primary' if current else None)])
            rows.extend([
                [('Разрешить импорт',route+'allow','primary' if state=='permission' else None),
                 ('Запретить импорт',route+'deny',None)],
                [('По общему правилу',route+'default','primary' if rule is None else None)],
                [('↶ Правила импорта','ws:proxy-policy',None),('↶ Траферы','ws:proxy-policy:members:0',None)],
            ])
        current=self.registry.selected(uid,self.cfg.owner_id)
        await self.cabinets[current].app.tg.rich(uid,rich,plain,keyboard(*rows))

    async def proxy_sources(self,uid,choice=None):
        current=self.registry.selected(uid,self.cfg.owner_id)
        app=self.cabinets[current].app
        options={}
        for workspace,cabinet in self.cabinets.items():
            if not self.registry.can_open(workspace,uid,self.cfg.owner_id):continue
            candidate=cabinet.app
            if not candidate.db.is_active(uid,self.cfg.owner_id):continue
            if candidate.personal_proxy_access(uid):
                options[workspace]='personal'
            elif candidate.db.proxy_mode_for(uid)=='shared':
                stats=candidate.db.proxy_overview(uid)
                allowance=free_proxy_allowance(stats,'purchased')
                package_cabinet=(candidate.db.proxy_config()['sales_enabled']
                                 or candidate.db.order_proxy_mode(uid)=='purchased')
                sponsored=package_cabinet and (allowance is None or allowance>0)
                if sponsored or stats['credit'] or candidate.pending_invoice(uid,'proxy') or (
                        candidate.proxy_payment_available(uid) and candidate.payment_client()):
                    options[workspace]='purchased'
                else:
                    options[workspace]=candidate.db.order_proxy_mode(uid)
        if not options and not app.db.is_active(uid,self.cfg.owner_id):
            return await app.access(uid)
        notice=''
        if choice is not None:
            if choice in options:
                if options[choice]=='personal':
                    try:
                        await personal_proxy_inventory(self.cabinets[choice].app.api)
                    except (ApiError,ValueError):
                        return await self.personal_import_help(uid,notice='Режим «Только свои прокси» пока не подтверждён. Источник не изменён.')
                    if not self.can_open_proxy_workspace(uid,choice,'personal'):
                        return await self.personal_import_help(uid)
                self.close_personal_upload(uid)
                if options[choice]=='shared':
                    self.registry.select(uid,choice)
                else:
                    self.registry.select_proxy_source(uid,choice,options[choice])
                current=choice
                app=self.cabinets[choice].app
                notice='Источник выбран для новых заказов.'
            else:
                notice='Этот источник сейчас недоступен. Выбери из списка.'
        source=app.db.order_proxy_mode(uid)
        values=[('Для новых заказов',PROXY_SOURCE_LABELS.get(source,'Прокси кабинета')),
                ('Кабинет',neutral_text(app.cabinet_name))]
        rows=[]
        for workspace,mode in options.items():
            name=PROXY_SOURCE_LABELS.get(mode,'Прокси кабинета')
            if list(options.values()).count(mode)>1:
                name+=' · '+neutral_text(self.cabinets[workspace].app.cabinet_name)[:24]
            selected=workspace==current and mode==source
            count=len(self.cabinets[workspace].app.db.account_ids(uid))
            rows.append([(('✓ ' if selected else '')+name+' · '+number(count)+' акк.',
                          f'ws:proxy-source:{workspace}','primary' if selected else None)])
        if 'personal' not in options.values():
            pools=self.personal_import_states().get(uid,[])
            values.append(('Личные прокси',MEMBER_IMPORT_STATES[pools[0][1] if pools else 'missing']))
        rich,plain=screen('Источник для заказов',values,subtitle=notice,
            caption='При смене кабинета меняется список аккаунтов и заказов на экране. Уже созданные заказы остаются в своём кабинете.')
        rows.append([('Личные прокси и импорт','ws:proxy-help',None)])
        rows.append([('↶ Настройки','settings',None),('Прокси','proxies',None)])
        await app.tg.rich(uid,rich,plain,keyboard(*rows))

    async def command(self, uid: int, message: dict, command: str, args: str) -> None:
        if command == '/workspaces':
            return await self.menu(uid)
        if uid != self.cfg.owner_id:
            return
        if command == KEY_COMMAND and message.get('message_id'):
            try:
                await self.tg.call('deleteMessage', {'chat_id': uid, 'message_id': message['message_id']}, timeout=5)
            except TelegramError:
                await self.tg.send(uid, 'Telegram не удалил сообщение с ключом. Удали его из чата вручную.')
        try:
            if command == CREATE_COMMAND:
                workspace = self.registry.create_workspace(args)
                self.open_cabinet(self.registry.workspace(workspace))
                self.db.log(uid, 'tokora_workspace_added', workspace)
                return await self.cabinet_screen(uid, workspace)
            if command == KEY_COMMAND:
                parts = args.split()
                if len(parts) != 2 or not KEY_FORMAT.fullmatch(parts[1]):
                    raise ValueError('Открой «Кабинеты и ключи», выбери кабинет и нажми «Добавить ключ».')
                await self.add_key(uid, *parts)
                self.key_input = None
                return
            fields = args.split()
            if len(fields) != 2:
                raise ValueError('Укажи код кабинета и числовой Telegram ID.')
            workspace, member = fields
            if (not self.registry.workspace(workspace) or not member.isascii() or not member.isdecimal()
                    or len(member) > 19 or not 0 < int(member) <= MAX_USER_ID):
                raise ValueError('Укажи код кабинета и числовой Telegram ID.')
            target = int(member)
            store=self.cabinets[workspace].app.db
            dedicated=store.personal_proxy_config()['member_id']
            if dedicated is not None and dedicated!=target:
                raise ValueError('Этот кабинет уже подключён как личный пул другого трафера.')
            store.register(target)
            self.registry.allow_member(workspace, target)
            self.db.log(uid, 'tokora_workspace_member', f'{workspace}:{target}')
            return await self.tg.send(uid, '✓ Пул доступен участнику через /workspaces.', keyboard(
                [('▷ Открыть админку кабинета', f'ws:open:{workspace}', 'primary')]))
        except ValueError as exc:
            await self.tg.send(uid, h(exc))
        except ApiError as exc:
            self.provider_alerts.request('Подключение кабинета','Проверка ключа','',exc)
            message = 'Не удалось подтвердить ключ. Проверь его права и подключение.'
            if exc.status == 429:
                message = 'Превышена частота запросов. Добавь ключ чуть позже.'
            await self.tg.send(uid, message)

    async def acknowledge(self, query: dict) -> None:
        if query_id := query.get('id'):
            try:
                await self.tg.answer_callback(query_id)
            except TelegramError:
                pass

    async def entry_callback(self, actor: int, profile: dict, query: dict, data: str) -> None:
        await self.acknowledge(query)
        if self.cfg.hub_mode:
            await self.tg.send(actor, '⊘ Доступ к Proxima Soft выдаётся только через основное меню Proxima Hub.')
            return
        if (data==ENTRY_OPEN and self.admission.can_enter(actor)) or (data==ENTRY_PANEL and actor==self.cfg.owner_id):
            selected = self.registry.selected(actor,self.cfg.owner_id)
            app = self.cabinets[selected].app
            if data==ENTRY_PANEL:
                return await app.admin_dashboard(actor)
            app.db.touch_user(actor,profile.get('first_name',''),profile.get('last_name',''),profile.get('username',''))
            return await app.command(actor,'/start')
        await self.admission.callback(actor,data,profile)

    async def prompt_rocket_key(self, workspace: str, uid: int) -> None:
        if uid!=self.cfg.owner_id or self.registry.selected(uid,self.cfg.owner_id)!=workspace:
            return
        self.key_input=None
        self.flash_key_input=None
        prompt=await self.cabinets[workspace].app.tg.send(uid,
            ROCKET_KEY_PROMPT+'\nДля отмены отправь /cancel.',
            {'force_reply':True,'input_field_placeholder':'API-токен xRocket'})
        self.rocket_key_input=(workspace,time.monotonic()+300,prompt['message_id'])

    def is_rocket_key_message(self, uid: int, message: dict) -> bool:
        if uid!=self.cfg.owner_id or (message.get('chat') or {}).get('type')!='private':
            return False
        text=(message.get('text') or '').strip()
        if not text or text.startswith('/') or text==MAIN_MENU_TEXT:
            return False
        reply=message.get('reply_to_message') or {}
        return (bool(ROCKET_JWT.fullmatch(text.removeprefix('Bearer ')))
                or ((reply.get('from') or {}).get('is_bot') is True
                    and (reply.get('text') or '').startswith(ROCKET_KEY_PROMPT)))

    async def receive_rocket_key(self, uid: int, message: dict, token: str, *, command: bool=False) -> None:
        if uid!=self.cfg.owner_id:
            return
        token=token.removeprefix('Bearer ').strip()
        selected=self.registry.selected(uid,self.cfg.owner_id)
        pending=self.rocket_key_input
        expired=not pending or pending[0]!=selected or time.monotonic()>pending[1]
        reply=message.get('reply_to_message') or {}
        wrong_prompt=not expired and bool(reply) and reply.get('message_id')!=pending[2]
        mid=message.get('message_id')
        if type(mid) is int and ROCKET_TOKEN.fullmatch(token):
            try:
                await self.tg.call('deleteMessage',{'chat_id':uid,'message_id':mid},timeout=5)
            except TelegramError:
                pass
        if not command:
            if expired:
                self.rocket_key_input=None
                return await self.tg.send(uid,'Открой «Оплата и выручка → API-токен xRocket» и вставь токен заново.')
            if wrong_prompt:
                return await self.tg.send(uid,'Ответь на последний запрос API-токена в текущем кабинете.')
        if await self.cabinets[selected].app.set_rocket_key(uid,token):
            self.rocket_key_input=None

    async def prompt_flash_key(self, workspace, uid):
        if uid!=self.cfg.owner_id or self.registry.selected(uid,self.cfg.owner_id)!=workspace:
            return
        self.key_input=None
        self.rocket_key_input=None
        prompt=await self.cabinets[workspace].app.tg.send(uid,
            FLASH_KEY_PROMPT+f'\n<a href="{FLASH_KEY_PAGE}">Открыть ключи Flash</a>\nДля отчёта достаточно права usage. Для выкупа и выдачи нужны purchase и proxies.\nДля отмены отправь /cancel.',
            {'force_reply':True,'input_field_placeholder':'Ключ Flash API'})
        self.flash_key_input=(workspace,time.monotonic()+300,prompt['message_id'])

    def is_flash_key_message(self, uid, message):
        if uid!=self.cfg.owner_id or (message.get('chat') or {}).get('type')!='private':
            return False
        text=(message.get('text') or '').strip()
        if not text or text.startswith('/') or text==MAIN_MENU_TEXT:
            return False
        reply=message.get('reply_to_message') or {}
        return bool(FLASH_TOKEN.fullmatch(text.removeprefix('Bearer ').strip()) or
                    ((reply.get('from') or {}).get('is_bot') is True and (reply.get('text') or '').startswith(FLASH_KEY_PROMPT)))

    async def receive_flash_key(self, uid, message):
        text=(message.get('text') or '').strip().removeprefix('Bearer ').strip()
        mid=message.get('message_id')
        if type(mid) is int:
            try:
                await self.tg.call('deleteMessage',{'chat_id':uid,'message_id':mid},timeout=5)
            except TelegramError:
                if FLASH_TOKEN.search(text):
                    await self.tg.send(uid,'Telegram не удалил сообщение с ключом. Удали его вручную.')
        selected=self.registry.selected(uid,self.cfg.owner_id)
        pending=self.flash_key_input
        if not pending or pending[0]!=selected or time.monotonic()>pending[1]:
            self.flash_key_input=None
            return await self.tg.send(uid,'Открой «Flash · учёт и продажи → Добавить API-ключ» и вставь ключ заново.')
        reply=message.get('reply_to_message') or {}
        if reply and reply.get('message_id')!=pending[2]:
            return await self.tg.send(uid,'Ответь на последний запрос ключа Flash в текущем кабинете.')
        if await self.cabinets[selected].app.set_flash_key(uid,text):
            self.flash_key_input=None

    async def prompt_likes_key(self, workspace: str, kind: str, uid: int) -> None:
        if uid != self.cfg.owner_id:
            return
        self.key_input = self.rocket_key_input = self.flash_key_input = None
        target_ws = workspace if workspace in self.cabinets else self.registry.selected(uid, self.cfg.owner_id)
        prompt_text = BOOST_KEY_PROMPT if kind == 'boost' else CP_KEY_PROMPT
        placeholder = 'Ключ Boost API' if kind == 'boost' else 'Токен Crypto Pay'
        prompt = await self.cabinets[target_ws].app.tg.send(
            uid,
            prompt_text + '\nМожешь ответить на это сообщение или просто отправить ключ следующим сообщением.\nДля отмены отправь /cancel.',
            {'force_reply': True, 'input_field_placeholder': placeholder},
        )
        msg_id = prompt.get('message_id') if isinstance(prompt, dict) else None
        self.likes_key_input = (kind, time.monotonic() + 600, msg_id)
        self.likes_store.set_pending_key_prompt(kind, expires_at=int(time.time()) + 600, msg_id=msg_id)

    def is_likes_key_message(self, uid: int, message: dict) -> bool:
        if uid != self.cfg.owner_id or (message.get('chat') or {}).get('type') != 'private':
            return False
        text = (message.get('text') or '').strip()
        if not text or text.startswith('/') or text == MAIN_MENU_TEXT:
            return False
        reply = message.get('reply_to_message') or {}
        reply_text = reply.get('text') or ''
        if (reply.get('from') or {}).get('is_bot') is True and (
            reply_text.startswith(BOOST_KEY_PROMPT) or reply_text.startswith(CP_KEY_PROMPT)
        ):
            return True
        if self.likes_key_input and time.monotonic() <= self.likes_key_input[1]:
            return True
        pending_db = self.likes_store.pending_key_prompt(int(time.time()))
        if pending_db is not None:
            return True
        return bool(CP_TOKEN_RE.fullmatch(text))

    async def receive_likes_key(self, uid: int, message: dict) -> None:
        if uid != self.cfg.owner_id:
            return
        selected = self.registry.selected(uid, self.cfg.owner_id)
        pending = self.likes_key_input
        kind_override = pending[0] if (pending and time.monotonic() <= pending[1]) else None
        if not kind_override:
            pending_db = self.likes_store.pending_key_prompt(int(time.time()))
            if pending_db:
                kind_override = pending_db['kind']
        self.likes_key_input = None
        await self.cabinets[selected].app.likes_ui.receive_secret_key(uid, message, kind_override=kind_override)

    def is_personal_proxy_upload_action(self, data: str) -> bool:
        if data.startswith('wc:'):
            route=self.registry.callback_route(data)
            data=route[1] if route else ''
        return data in ('pp:upload','pp:import_info','px:import','px:cli',PROBE_ROUTE,'ws:proxy-import') or data.startswith(('ws:proxy-import:','flash:manual:'))

    def is_direct_proxy_file(self, uid, document):
        if uid!=self.cfg.owner_id or not proxy_document(document):
            return False
        cabinet=self.cabinets.get(self.registry.selected(uid,self.cfg.owner_id))
        draft=cabinet.app.db.draft(uid) if cabinet else None
        return not draft or draft['mode']=='suspended_order'

    def is_personal_proxy_upload_waiting(self, uid: int) -> bool:
        cabinet=self.cabinets.get(self.personal_upload_workspace(uid) or self.registry.selected(uid,self.cfg.owner_id))
        draft=cabinet.app.db.draft(uid) if cabinet else None
        return bool(draft and draft['mode'] in ('personal_proxy_upload',FLASH_DELIVERY,UPLOAD))

    async def notify_chat_failure(self, uid: int) -> None:
        cabinet=self.cabinets.get(self.registry.selected(uid,self.cfg.owner_id))
        if cabinet:
            await cabinet.app.tg.send(uid,'Не удалось показать результат действия. Проверь текущий статус в меню.',
                keyboard([('Главное меню','home',None)]))

    async def handle_chat_update(self, update: dict) -> None:
        query = update.get('callback_query')
        if not self.cfg.hub_mode or update.get('_hub_visit') is not True or not query:
            return await self._handle_chat_update(update)
        actor = query['from']['id']
        old_id = query['message']['message_id']
        rendered = {'chat_id': actor}
        token = hub_screen.set(rendered)
        try:
            await self._handle_chat_update(update)
        finally:
            hub_screen.reset(token)
        new_id = rendered.get('message_id')
        if new_id and new_id != old_id and self.session is not None:
            await self._report_navigation_delivery(actor, update['update_id'], new_id)

    async def _report_navigation_delivery(self, actor: int, update_id: int, message_id: int) -> None:
        try:
            async with self.session.post(
                f'{self.cfg.hub_traffic_url}/internal/hub/navigation-delivery',
                headers={'X-Hub-Token': self.cfg.hub_internal_token},
                json={'tg_id': actor, 'update_id': update_id, 'message_id': message_id},
                timeout=ClientTimeout(total=1.5),
            ) as response:
                response.raise_for_status()
        except (ClientError, TimeoutError):
            log.debug('Could not confirm replacement Hub screen for chat %s', actor)

    async def _handle_chat_update(self, update: dict) -> None:
        query = update.get('callback_query')
        message = (query.get('message') if query else update.get('message')) or {}
        profile = (query or message).get('from') or {}
        actor = profile.get('id')
        chat = message.get('chat') or {}
        if type(actor) is not int or not 0<actor<=MAX_USER_ID or chat.get('type') != 'private' or chat.get('id') != actor:
            return
        data = str(query.get('data','')) if query else ''
        if query and actor==self.cfg.owner_id:
            self.rocket_key_input=None
            self.flash_key_input=None
            cb_inner = data
            if cb_inner.startswith('wc:'):
                cb_inner = (self.registry.callback_route(cb_inner) or (None, cb_inner))[1]
            if not cb_inner.startswith(('pl:adm:sboost', 'pl:adm:scp', 'pl:adm:stest', 'pl:adm:set')):
                self.likes_key_input = None
                self.likes_store.clear_pending_key_prompt()
        origin = None
        if query and data.startswith(ENTRY_ROUTE):
            return await self.entry_callback(actor,profile,query,data)
        allowed = self.can_user_enter_soft(actor, update)
        if allowed and self.cfg.hub_mode:
            allowed = await self.hub_entitled(actor)
        if not allowed:
            if query:await self.acknowledge(query)
            if self.cfg.hub_mode:
                return await self.tg.send(actor, '⊘ Раздел TikTok · Proxima Soft закрыт или доступ к боту ограничен. Обратись к администратору.')
            return await self.admission.status(actor)
        if self.cfg.hub_mode:
            selected_ws = self.registry.selected(actor, self.cfg.owner_id)
            selected_app = self.cabinets[selected_ws].app
            selected_app.db.touch_user(actor, profile.get('first_name', ''), profile.get('last_name', ''), profile.get('username', ''))
        if update.get('_personal_proxy_input_lost') is True:
            if type(message.get('message_id')) is int:
                try:
                    await self.tg.call('deleteMessage',{'chat_id':actor,'message_id':message['message_id']},timeout=5)
                except TelegramError:
                    pass
            selected=self.registry.selected(actor,self.cfg.owner_id)
            app=self.cabinets[selected].app
            draft=app.db.draft(actor)
            if actor==self.cfg.owner_id and draft and draft['mode']==FLASH_DELIVERY:
                return await app.tg.send(actor,'Загрузка прервалась. Открой заявку и отправь список повторно.',
                    keyboard([('↶ К заявке','flash:order:'+draft['step'],None)]))
            if actor==self.cfg.owner_id and draft and (draft['mode'],draft['step'])==(UPLOAD,PROBE_STEP):
                return await app.tg.send(actor,'Загрузка прервалась. Открой проверку и отправь файл повторно.',
                    keyboard([PROBE_BUTTON]))
            if actor==self.cfg.owner_id:
                return await app.tg.send(actor,'Загрузка прервалась. Отправь файл повторно.',
                    keyboard([('↑ Импортировать прокси','px:import',None)]))
            self.close_personal_upload(actor)
            return await app.tg.send(actor,
                'Данные загрузки не сохранились после перезапуска. Открой «Прокси» и отправь список заново.',
                keyboard([('Личные прокси','pp:mine',None),('Главное меню','home',None)]))
        if not query:
            text = message.get('text') or ''
            if actor!=self.cfg.owner_id and (upload:=self.personal_upload_workspace(actor)) is not None:
                if text.startswith('/') or text==MAIN_MENU_TEXT:
                    self.close_personal_upload(actor)
                elif upload in self.cabinets and self.registry.can_open(upload,actor,self.cfg.owner_id):
                    target=self.cabinets[upload].app
                    draft=target.db.draft(actor)
                    if draft and draft['mode']=='personal_proxy_upload' and (text or message.get('document')):
                        return await target.personal_proxy_message(actor,message,draft)
            if actor==self.cfg.owner_id and (update.get('_flash_key_input') is True or self.is_flash_key_message(actor,message)):
                return await self.receive_flash_key(actor,message)
            if actor==self.cfg.owner_id and (update.get('_likes_key_input') is True or self.is_likes_key_message(actor,message)):
                return await self.receive_likes_key(actor,message)
            if update.get('_rocket_key_input') is True or self.is_rocket_key_message(actor,message):
                return await self.receive_rocket_key(actor,message,text.strip())
            if actor==self.cfg.owner_id and (text.startswith('/') or text==MAIN_MENU_TEXT):
                self.rocket_key_input=None
                self.flash_key_input=None
                self.likes_key_input=None
                if text in ('/cancel', '/start', '/home', MAIN_MENU_TEXT):
                    self.likes_store.clear_pending_key_prompt()
            words = text.split(maxsplit=1)
            if words:
                command = words[0].split('@', 1)[0].lower()
                command = LEGACY_COMMANDS.get(command, command)
                if actor==self.cfg.owner_id and command=='/cancel':
                    self.key_input=None
                if command == ROCKET_KEY_COMMAND:
                    return await self.receive_rocket_key(actor,message,words[1].strip() if len(words)>1 else '',command=True)
                if command == KEY_COMMAND:
                    return await self.command(actor, message, command, words[1].strip() if len(words) == 2 else '')
                if actor == self.cfg.owner_id and (tokens := set(TOKEN_TEXT.findall(text))):
                    pending = self.key_input
                    args = ''
                    if pending and time.monotonic() <= pending[1] and len(tokens) == 1:
                        args = f'{pending[0]} {next(iter(tokens))}'
                    return await self.command(actor, message, KEY_COMMAND, args)
                if command in ('/workspaces', CREATE_COMMAND, MEMBER_COMMAND):
                    return await self.command(actor, message, command, words[1].strip() if len(words) == 2 else '')
        selected = self.registry.selected(actor, self.cfg.owner_id)
        album = message.get('media_group_id') if self.cfg.hub_mode and not query and hub_image_message(message) else None
        album_route = self.registry.image_album(actor, album) if album else None
        unknown_origin = PRIMARY_WORKSPACE if len(self.cabinets) == 1 else None
        flash_shop_route = False
        if query:
            if data.startswith('ws:'):
                return await self.callback(actor, query)
            if data.startswith('wc:'):
                restoring = update.get('_hub_back') is True and data.startswith('wc:r:')
                route = self.registry.callback_route(data)
                origin, data = route if route else (None, '')
                if (restoring and origin and origin != selected and data not in ('proxies','traffic') and _READ_SCREEN.fullmatch(data)
                        and self.registry.can_open(origin, actor, self.cfg.owner_id)):
                    self.leave_section(actor)
                    self.registry.select(actor, origin)
                    selected = origin
            else:
                origin = self.registry.message_workspace(actor, message.get('message_id', 0)) or unknown_origin
            if data.startswith(ENTRY_ROUTE):
                return await self.entry_callback(actor,profile,query,data)
            if origin and origin != selected and actor==self.cfg.owner_id:
                if match:=re.fullmatch(r'adm:job:([0-9a-f]{8})',data):
                    data=f'ws:adm-job:{origin}:{match[1]}'
                elif match:=re.fullmatch(r'tr:view:([0-9a-f]{12})',data):
                    data=f'ws:template-review:{origin}:{match[1]}'
            route=data.split(':',3)
            notification_routes={'open','subscription','flash-order','member-job','account-import'}
            if actor==self.cfg.owner_id:
                notification_routes.update(('adm-job','template-review','proxy-stock'))
            opens_origin=(len(route)>=3 and route[0]=='ws' and route[1] in notification_routes and route[2]==origin)
            opens_personal_proxy=actor!=self.cfg.owner_id and (
                (len(route)==3 and route[:2]==['ws','proxy']) or data in ('ws:proxy-home','ws:proxy-source','ws:proxy-help')
                or (len(route)==3 and route[:2]==['ws','proxy-return'] and route[2]==selected)
                or (len(route)==3 and route[0]=='ws' and route[2]==origin
                    and route[1] in ('proxy-use-own','proxy-confirm-own','proxy-ready','proxy-import','proxy-source')))
            proxy_view = data in ('proxies','traffic') or data.startswith(('traffic:report','traffic:mine:','traffic:orders:','traffic:orderstop:'))
            personal_route = (actor!=self.cfg.owner_id and origin in self.cabinets
                              and (data.startswith('pp:') or proxy_view)
                              and self.can_open_proxy_workspace(actor,origin,'personal'))
            tokora_purchase_route = (actor!=self.cfg.owner_id and origin in self.cabinets
                                     and (data=='pay:proxy' or data.startswith('pay:proxy:') or proxy_view)
                                     and self.registry.can_open(origin,actor,self.cfg.owner_id)
                                     and self.cabinets[origin].app.db.proxy_mode_for(actor)=='shared')
            if data=='pp:upload' and personal_route:
                await self.acknowledge(query)
                return await self.open_personal_import(actor,choice=origin)
            flash_shop_route=bool(actor!=self.cfg.owner_id and origin in self.cabinets
                and self.registry.can_open(origin,actor,self.cfg.owner_id)
                and (data=='pay:budget' or data.startswith(('pay:budget:','flash:mine:','flash:order:','flash:file:','flash:extendcheck:'))))
            global_likes_route = (
                data.startswith(('pl:o:', 'pl:oref:', 'pl:ocxl:', 'pl:wallet', 'pl:ledger:', 'pl:inv:', 'pl:invchk:', 'pl:quote', 'pl:intro', 'pl:menu'))
                or (actor == self.cfg.owner_id and data.startswith('pl:adm:'))
            )
            if origin != selected and not (opens_origin or opens_personal_proxy or personal_route
                                           or tokora_purchase_route or global_likes_route or flash_shop_route):
                try:
                    await self.tg.answer_callback(query['id'], 'Открой экран в текущем пуле через /workspaces.')
                except TelegramError:
                    pass
                return
            if actor!=self.cfg.owner_id and not data.startswith(('pp:','ws:proxy-')):
                self.close_personal_upload(actor)
            if data.startswith('ws:'):
                return await self.callback(actor, {**query, 'data': data})
            preserve_message = self.cfg.hub_mode and self.notification_outbox.is_notification_message(
                actor, message.get('message_id'),
            )
            update = {**update, 'callback_query': {**query, 'data': data, '_preserve_message': preserve_message}}
        elif reply := message.get('reply_to_message'):
            if (reply.get('from') or {}).get('id') != actor:
                origin = self.registry.message_workspace(actor, reply.get('message_id', 0)) or unknown_origin
                if origin != (album_route[0] if album_route else selected):
                    return await self.tg.send(actor, 'Открой нужное поле в текущем пуле через /workspaces.')
        app = self.cabinets[selected].app
        is_global_likes = bool(
            query and (
                data.startswith(('pl:o:', 'pl:oref:', 'pl:ocxl:', 'pl:wallet', 'pl:ledger:', 'pl:inv:', 'pl:invchk:', 'pl:quote', 'pl:intro', 'pl:menu'))
                or (actor == self.cfg.owner_id and data.startswith('pl:adm:'))
            )
        )
        if (flash_shop_route or (query and (personal_route or tokora_purchase_route)) or
                (is_global_likes and origin and origin in self.cabinets and self.registry.can_open(origin, actor, self.cfg.owner_id))):
            app = self.cabinets[origin].app
        if album:
            if album_route is None:
                draft = app.db.draft(actor)
                token = None
                if draft and draft['mode'] == 'image_upload':
                    token = 'library' if draft['step'] == 'file' else draft['data'].get('token')
                self.registry.bind_image_album(actor, album, selected, token)
            else:
                workspace, token = album_route
                if not self.registry.can_open(workspace, actor, self.cfg.owner_id):
                    return
                app = self.cabinets[workspace].app
                if token == 'library':
                    return await app.receive_order_image(actor, message, library_only=True)
                if token:
                    return await app.receive_bound_image(actor, message, token)
                if workspace != selected:
                    return
        has_active_likes_input = bool(
            not query and (form := app.likes_store.get_form(actor, selected)) and form['awaiting_step']
        )
        if actor != self.cfg.owner_id and not is_global_likes and not has_active_likes_input and app.db.proxy_mode_for(actor) is None:
            if query:await self.acknowledge(query)
            return await self.tg.send(actor,'Открой доступный тебе пул через /workspaces.')
        await app.handle_chat_update(update)
