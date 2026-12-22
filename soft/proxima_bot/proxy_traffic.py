import json
from collections import Counter
from heapq import heapify, heappop, heappush
from hashlib import sha256
import re
import time
from datetime import datetime
from ipaddress import ip_address
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

from .accounts import check_status, has_proxy_binding
from .api import ApiError
from .operations import VALID_ID


GB = 1_000_000_000
MAX_BYTES = (1 << 63) - 1
PROXY_LIST = '/v1/proxies'
PROXY_BALANCE_PATH = '/v1/proxies/balance'
TOKORA_STOCK_DELAY = 35
PROXY_CHECK = '/v1/proxies/check'
ACCOUNT_CHECK = '/v1/accounts/check'
BIND_BATCH = 50
BIND_PROGRESS_BATCH = 10
PROXY_SOURCE_LABELS = {'personal':'Свои прокси','purchased':'Обычные прокси'}
LITE_CHECKING = 'personal_proxy_checking'
LITE_EXHAUSTED = 'personal_proxy_exhausted'
LITE_FAILED = 'personal_proxy_replacement'
LITE_HOLDS = (LITE_CHECKING, LITE_EXHAUSTED, LITE_FAILED)
LITE_ACTIVATING = 'personal_proxy_activating'
PROXY_BUDGET_HOLD = 'proxy_budget_exhausted'
PROXY_FINDINGS = {
    'foreign':'Подтверждена привязка к прокси другого трафера',
    'tokora':'Вместо личного прокси назначен общий пакет Tokora',
    'paid_source':'У аккаунта в платном заказе изменилась привязка к пакету Tokora',
    'paid_expired_source':'Прокси изменился у аккаунта с истёкшей сессией',
    'outside':'Прокси за пределами личного списка. Владелец неизвестен',
    'unknown':'API не подтвердил привязку прокси',
    'changed':'Изменилась привязка внутри личного списка',
    'failed':'Часть личных прокси недоступна',
    'empty':'Нет подтверждённых рабочих прокси',
    'rebind':'Tokora сообщила о перепривязках. Источник замены неизвестен',
}


class ProxySaleInventoryError(ValueError):
    def __init__(self,message,code='shared_proxy_check_pending'):
        super().__init__(message)
        self.code=code


def proxy_measurement(snapshot):
    exact = snapshot.get('proxyBytes')
    minimum = snapshot.get('proxyBytesAtLeast')
    if type(exact) is int and 0 <= exact <= MAX_BYTES:
        return exact, True
    if type(minimum) is int and 0 < minimum <= MAX_BYTES:
        return minimum, False
    return None, False


def format_proxy_bytes(value):
    if value is None:
        return 'Нет данных'
    for size, unit in ((GB, 'ГБ'), (10**6, 'МБ'), (1000, 'КБ')):
        if value >= size:
            whole, remainder = divmod(value,size)
            fraction = f'{remainder*1000//size:03d}'.rstrip('0')
            return f'{whole},{fraction} {unit}' if fraction else f'{whole} {unit}'
    return f'{value} Б'


def proxy_amount(value, exact):
    if not exact and value == 0:
        return format_proxy_bytes(None)
    return ('От ' if value is not None and not exact else '') + format_proxy_bytes(value)


def free_proxy_allowance(stats,mode):
    allowance=stats['allowance']
    if mode=='purchased' and allowance is None and stats['inherited'] and not stats['default_configured']:
        return 0
    return allowance


def shared_proxy_remaining(data):
    if not isinstance(data,dict):
        raise ValueError('Общий остаток прокси недоступен.')
    status, available = data.get('status'), data.get('hasPackage')
    if type(available) is not bool or status not in ('ok','low','exhausted','none'):
        raise ValueError('Общий остаток прокси недоступен.')
    if not available:
        if status != 'none':
            raise ValueError('Общий остаток прокси недоступен.')
        return 0
    amount = data.get('remainingBytes')
    if type(amount) is not int or not 0 <= amount <= MAX_BYTES or status == 'none':
        raise ValueError('Общий остаток прокси недоступен.')
    return 0 if status == 'exhausted' else amount


def proxy_refill_amount(value):
    step = 10**6 if value >= GB else 1000 if value >= 10**6 else 1
    return format_proxy_bytes((value + step - 1)//step*step)


def proxy_row_status(row):
    value = row.get('status')
    status = value.lower() if isinstance(value,str) else ''
    if status in ('valid','active','ok','working','online','alive','ready','good'):
        return 'valid'
    if status in ('failed','error','invalid','expired','offline','dead','unavailable','broken'):
        return 'failed'
    return 'unknown'


def proxy_endpoint(value:object)->tuple[str,int]|None:
    if not isinstance(value,str) or not value.strip():
        return None
    value=value.strip()
    if any(ch.isspace() or ord(ch)<32 for ch in value):
        return None
    try:
        parsed=urlsplit(value if '://' in value else '//'+value)
        if parsed.hostname and parsed.port and parsed.path in ('','/') and not parsed.query and not parsed.fragment:
            host=parsed.hostname.lower().rstrip('.')
            try:
                return str(ip_address(host)),parsed.port
            except ValueError:
                if re.fullmatch(r'[a-z0-9.-]+',host):
                    return host,parsed.port
    except ValueError:
        pass
    # The inventory can return host:port:user:pass. Only keep host and port.
    fields=value.split(':',3)
    if (len(fields)==4 and re.fullmatch(r'[A-Za-z0-9.-]+',fields[0])
            and re.fullmatch(r'[0-9]{1,5}',fields[1]) and 0<int(fields[1])<=65535):
        return fields[0].lower().rstrip('.'),int(fields[1])
    return None


async def verify_shared_proxy_inventory(api):
    inventory=await api.call('GET','/v1/proxies',retries=0)
    rows=inventory.get('items') if isinstance(inventory,dict) else None
    if not isinstance(rows,list) or any(not isinstance(row,dict) for row in rows):
        raise ProxySaleInventoryError('Не удалось подтвердить состав прокси кабинета.')
    own_only=inventory.get('ownOnly')
    if own_only is True:
        raise ProxySaleInventoryError('Для кабинета включён режим работы только со своими прокси.','shared_proxy_mode_conflict')
    lines=inventory.get('tokoraLines')
    # The engine backend lists manual proxies alongside the cabinet's package.
    # Its legacy response has mode and tokoraLines instead of ownOnly. tokoraLines
    # may be zero even when /proxies/balance reports a paid package.
    engine_response=('ownOnly' not in inventory and inventory.get('mode')=='engine'
                     and type(lines) is int and lines>=0)
    if own_only is not False and not engine_response:
        raise ProxySaleInventoryError('API не подтвердил режим работы с пакетными прокси.')
    return sum(bool(row.get('address') or row.get('hasCredentials')) for row in rows)


async def verify_tokora_accounts(api, ids, *, accounts=None):
    try:
        manual_count = await verify_shared_proxy_inventory(api)
    except ProxySaleInventoryError as exc:
        return exc.code
    if not shared_proxy_remaining(await api.call('GET', PROXY_BALANCE_PATH, retries=0)):
        return 'shared_proxy_stock_empty'
    if accounts is None:
        accounts = await api.accounts_for(ids) if ids else {}
    if (not ids or set(accounts) != set(ids)
            or any(row.get('accountId') != aid or not tokora_account_ready(row)
                   for aid, row in accounts.items())):
        return 'purchased_proxy_required'
    # In a mixed cabinet the current binding alone is insufficient: an
    # account with policy any may be reassigned to a different user's proxy.
    if manual_count and any(row.get('proxyPolicy')!='shop' for row in accounts.values()):
        return 'purchased_proxy_policy_required'
    return ''


async def personal_proxy_inventory(api, *, require_only=True, require_idle=False):
    if require_idle:
        require_check_idle(await api.call('GET',PROXY_CHECK,retries=0),'прокси')
    inventory = await api.call('GET','/v1/proxies',retries=0)
    balance = await api.call('GET','/v1/proxies/balance',retries=0)
    shared_proxy_remaining(balance)
    if not isinstance(inventory,dict):
        raise ValueError('Список личных прокси недоступен.')
    items = inventory.get('items')
    lines = inventory.get('tokoraLines',0)
    if (balance['hasPackage'] or type(lines) is not int or lines != 0 or type(inventory.get('ownOnly')) is not bool
            or (require_only and inventory.get('ownOnly') is not True) or not isinstance(items,list)):
        raise ValueError('Изоляция личного пула не подтверждена.')
    rows = {}
    for row in items:
        proxy_id = row.get('id') if isinstance(row,dict) else None
        address=row.get('address') if isinstance(row,dict) else None
        if (not isinstance(proxy_id,str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,128}',proxy_id) or proxy_id in rows
                or proxy_endpoint(address) is None):
            raise ValueError('Список личных прокси недоступен.')
        rows[proxy_id] = row
    return rows, inventory.get('ownOnly') is True


def require_check_idle(status:dict,label:str)->None:
    state=check_status(status)
    if state=='active':
        raise ValueError(f'Дождись завершения проверки {label}.')
    if state!='idle':
        raise ValueError(f'Не удалось подтвердить, что проверка {label} завершена.')


async def ensure_proxy_workspace_idle(api, *, include_proxy_check:bool=True, paused_tasks=())->None:
    """Check remote activity while the caller holds the local maintenance lease."""
    if any(task.get('id') not in paused_tasks or task.get('state') != 'paused' for task in await api.active_tasks()):
        raise ValueError('Дождись завершения активных задач.')
    require_check_idle(await api.call('GET',ACCOUNT_CHECK,retries=0),'аккаунтов')
    if include_proxy_check:
        require_check_idle(await api.call('GET',PROXY_CHECK,retries=0),'прокси')
    queue=await api.call('GET','/v1/posts/queue',retries=0)
    if type(queue.get('active')) is not int or queue['active']<0:
        raise ApiError('invalid_response')
    if queue['active']:
        raise ValueError('Дождись завершения активных публикаций.')


def personal_account_has_proxy(account):
    return has_proxy_binding(account) or bool(account.get('proxySource') not in (None,'','none'))


def personal_binding_ready(account, ready_ids):
    pid=account.get('proxyId')
    return (isinstance(pid,str) and pid in ready_ids
            and account.get('proxySource') in (None,'own','personal')
            and account.get('proxyPolicy') in (None,'pinned'))


def tokora_account_ready(account):
    return account.get('proxySource')=='tokora' and not account.get('proxy') and not account.get('proxyId')


async def verify_owned_pinned_accounts(api,db,uid,ids):
    """Read-only proof: each account is assigned to uid and pinned to a proxy
    imported by uid, with the same identity as recorded at import time.
    Unknown or legacy identities and policies cannot authorize spending.
    """
    if not ids or any(db.account_assignee(aid)!=uid for aid in ids):
        raise ValueError('Не подтверждён личный пул аккаунтов.')
    data=await api.call('GET',PROXY_LIST,retries=0)
    items=data.get('items') if isinstance(data,dict) else None
    if not isinstance(items,list):
        raise ValueError('Список прокси недоступен.')
    rows={}
    for row in items:
        pid=row.get('id') if isinstance(row,dict) else None
        if (not isinstance(pid,str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,128}',pid)
                or pid in rows):
            raise ValueError('Список прокси недоступен.')
        rows[pid]=row
    registered=dict(db.conn.execute('SELECT proxy_id,identity FROM personal_proxy_lines WHERE user_id=?',(uid,)))
    owned={pid:row for pid,row in rows.items()
           if registered.get(pid)==db.personal_line_identity(row)}
    ready={pid for pid,row in owned.items() if proxy_row_status(row)=='valid'
           and proxy_endpoint(row.get('address')) and type(row.get('createdAt')) is int}
    accounts=await api.accounts_for(ids)
    if (set(accounts)!=set(ids) or any(row.get('accountId')!=aid
            or row.get('proxySource') not in ('own','personal') or row.get('proxyPolicy')!='pinned'
            or not personal_binding_ready(row,ready) for aid,row in accounts.items())):
        raise ValueError('Не подтверждены твои личные прокси и их закрепление за аккаунтами.')
    return {aid:row['proxyId'] for aid,row in accounts.items()}


async def member_account_proxies(api,db,uid,ids=(),*,importing_new=False):
    """Account imports and session checks can use a proxy before a task exists."""
    if not getattr(db,'owned_proxies_only',False) and not getattr(db,'paid_tokora_only',False):
        return (),{}
    mode=db.proxy_mode_for(uid)
    if not db.proxy_can_launch(uid,db.owner_id,mode):
        raise ValueError('Нет доступного трафика. Открой «Прокси» и проверь баланс или выбери свои прокси.')
    if mode=='shared':
        manual=await verify_shared_proxy_inventory(api)
        if manual and importing_new:
            # Without an explicit proxy, Tokora may pick a manual line during import.
            raise ValueError('Изоляция источников прокси при импорте в смешанном кабинете не подтверждена. Попроси владельца проверить настройки.')
        if not shared_proxy_remaining(await api.call('GET',PROXY_BALANCE_PATH,retries=0)):
            raise ValueError('Общий запас закончился. Дождись пополнения кабинета.')
        ready=()
    else:
        rows,_=await personal_proxy_inventory(api,require_idle=True)
        ready=sorted(pid for pid,row in db.owned_personal_proxies(uid,rows).items() if proxy_row_status(row)=='valid')
        if not ready:
            raise ValueError('Сначала добавь и проверь свои прокси.')
    accounts=await api.accounts_for(list(ids)) if ids else {}
    if set(accounts)!=set(ids) or any(db.account_assignee(aid)!=uid or row.get('accountId')!=aid or
            (not personal_binding_ready(row,ready) if ready else not tokora_account_ready(row))
            for aid,row in accounts.items()):
        raise ValueError('Проверь привязки аккаунтов в разделе «Прокси».')
    if mode=='shared' and manual and any(row.get('proxyPolicy')!='shop' for row in accounts.values()):
        raise ValueError('В кабинете несколько источников прокси. Нужна подтверждённая изоляция пакетных прокси.')
    return ready,accounts


async def assign_personal_proxies(api,db,uid,inventory,allowed,*,protected=(),on_bound=None,limit=BIND_BATCH,
                                  targets=None,failed_ids=None,progress=None,renew=None):
    """Fill empty bindings while preserving existing assignments, even when a proxy failed."""
    ready=[key for key,row in inventory.items() if proxy_row_status(row)=='valid']
    ids=[aid for aid in db.account_ids(uid) if VALID_ID.fullmatch(aid)]
    if not ready or not ids:
        raise ValueError('Нужны проверенные прокси и аккаунты.')
    accounts=await api.accounts_for(ids)
    assigned = Counter(account['proxyId'] for aid,account in accounts.items()
                       if aid in ids and isinstance(account.get('proxyId'),str))
    choices = [(assigned[pid],pid) for pid in ready]
    heapify(choices)
    if targets is not None:
        ids=[aid for aid in ids if aid in targets]
    if progress and targets is None:
        ids=[aid for aid in ids if not personal_account_has_proxy(accounts.get(aid) or {}) and aid not in protected]
    if progress:
        await progress(0,len(ids))
    bound=unchanged=failed=index=remaining=0
    for position,aid in enumerate(ids):
        if progress and position%BIND_PROGRESS_BATCH==0:
            try:
                if renew:
                    renew()
                if position:
                    await ensure_proxy_workspace_idle(api)
                accounts=await api.accounts_for(ids[position:position+BIND_PROGRESS_BATCH])
                if renew:
                    renew()
            except (ApiError,ValueError):
                failed+=len(ids)-position
                if failed_ids is not None:
                    failed_ids.update(ids[position:])
                break
        account=accounts.get(aid)
        if not account or account.get('accountId')!=aid or db.account_assignee(aid)!=uid or not allowed():
            failed+=1
            if failed_ids is not None:
                failed_ids.add(aid)
            continue
        if personal_account_has_proxy(account) or aid in protected:
            unchanged+=1
            continue
        if limit is not None and index>=limit:
            remaining+=1
            continue
        count,pid=heappop(choices)
        heappush(choices,(count+1,pid))
        index+=1
        try:
            row=await api.call('PUT','/v1/accounts/'+aid+'/proxy',payload={'proxyId':pid},retries=0)
        except ApiError as exc:
            if progress and exc.status==429:
                failed+=len(ids)-position
                if failed_ids is not None:
                    failed_ids.update(ids[position:])
                break
            row={}
        if row.get('accountId')==aid and personal_binding_ready(row,{pid}):
            bound+=1
            if on_bound:
                on_bound(aid,pid)
        else:
            failed+=1
            if failed_ids is not None:
                failed_ids.add(aid)
        if progress and (position+1)%BIND_PROGRESS_BATCH==0:
            await progress(position+1,len(ids))
    return bound,unchanged,failed,remaining


class ProxyTrafficStore:
    def init_proxy_traffic(self):
        self.conn.executescript('''
            CREATE TABLE IF NOT EXISTS proxy_traffic_config (
                id INTEGER PRIMARY KEY CHECK(id=1), default_limit INTEGER,
                sales_enabled INTEGER NOT NULL DEFAULT 0, price_gb TEXT,
                default_configured INTEGER NOT NULL DEFAULT 0
            );
            INSERT OR IGNORE INTO proxy_traffic_config(id) VALUES(1);
            CREATE TABLE IF NOT EXISTS proxy_traffic_limits (
                user_id INTEGER PRIMARY KEY, monthly_limit INTEGER
            );
            CREATE TABLE IF NOT EXISTS proxy_traffic_wallets (
                user_id INTEGER PRIMARY KEY, balance INTEGER NOT NULL DEFAULT 0 CHECK(balance>=0)
            );
            CREATE TABLE IF NOT EXISTS proxy_traffic_debts (
                user_id INTEGER PRIMARY KEY, bytes INTEGER NOT NULL CHECK(bytes>=0)
            );
            CREATE TABLE IF NOT EXISTS tokora_stock_usage (
                observed_at INTEGER PRIMARY KEY, bytes INTEGER NOT NULL CHECK(bytes>=0)
            );
            CREATE TABLE IF NOT EXISTS proxy_task_usage (
                task_id TEXT PRIMARY KEY REFERENCES tasks(task_id), bytes INTEGER NOT NULL,
                exact INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS proxy_task_usage_monthly (
                month TEXT NOT NULL, task_id TEXT NOT NULL REFERENCES tasks(task_id),
                bytes INTEGER NOT NULL, PRIMARY KEY(month,task_id)
            );
            CREATE TABLE IF NOT EXISTS proxy_monthly_usage (
                month TEXT NOT NULL, user_id INTEGER NOT NULL, bytes INTEGER NOT NULL,
                paid_bytes INTEGER NOT NULL, excess_bytes INTEGER NOT NULL,
                PRIMARY KEY(month,user_id)
            );
            CREATE TABLE IF NOT EXISTS personal_proxy_config (
                id INTEGER PRIMARY KEY CHECK(id=1), member_id INTEGER, uploads_enabled INTEGER NOT NULL DEFAULT 0
            );
            INSERT OR IGNORE INTO personal_proxy_config(id) VALUES(1);
            CREATE TABLE IF NOT EXISTS personal_proxy_imports (
                id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL, created_at INTEGER NOT NULL,
                received INTEGER NOT NULL, added INTEGER NOT NULL, duplicates INTEGER NOT NULL, invalid INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS personal_proxy_lines (
                proxy_id TEXT PRIMARY KEY, user_id INTEGER NOT NULL, identity TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS proxy_trials (
                user_id INTEGER PRIMARY KEY, permit_until INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS proxy_findings (
                task_id TEXT NOT NULL, reason TEXT NOT NULL, account_id TEXT NOT NULL,
                affected INTEGER NOT NULL, observed_at INTEGER NOT NULL,
                PRIMARY KEY(task_id,reason)
            );
            CREATE INDEX IF NOT EXISTS ix_personal_proxy_imports_member ON personal_proxy_imports(user_id,id);
            CREATE TABLE IF NOT EXISTS flash_lite_imports (
                client_id TEXT PRIMARY KEY, source TEXT NOT NULL, plan_id TEXT NOT NULL,
                user_id INTEGER NOT NULL, baseline TEXT, registered INTEGER NOT NULL DEFAULT 0,
                checked_after INTEGER NOT NULL DEFAULT 0,
                UNIQUE(source,plan_id)
            );
            CREATE TABLE IF NOT EXISTS flash_lite_lines (
                proxy_id TEXT PRIMARY KEY, client_id TEXT NOT NULL REFERENCES flash_lite_imports(client_id),
                created_at INTEGER
            );
            CREATE TABLE IF NOT EXISTS flash_lite_pins (
                user_id INTEGER NOT NULL, account_id TEXT NOT NULL, proxy_id TEXT NOT NULL,
                PRIMARY KEY(user_id,account_id)
            );
            CREATE TABLE IF NOT EXISTS flash_lite_task_holds (
                task_id TEXT PRIMARY KEY REFERENCES tasks(task_id), reason TEXT NOT NULL DEFAULT '',
                since INTEGER NOT NULL DEFAULT 0, elapsed INTEGER NOT NULL DEFAULT 0,
                retry_at INTEGER NOT NULL DEFAULT 0, bindings TEXT NOT NULL DEFAULT '{}'
            );
            CREATE TABLE IF NOT EXISTS flash_lite_task_bindings (
                task_id TEXT PRIMARY KEY REFERENCES tasks(task_id), bindings TEXT NOT NULL
            );
        ''')
        with self._write_transaction():
            if 'checked_after' not in {row['name'] for row in self.conn.execute('PRAGMA table_info(flash_lite_imports)')}:
                self.conn.execute('ALTER TABLE flash_lite_imports ADD COLUMN checked_after INTEGER NOT NULL DEFAULT 0')
            if 'created_at' not in {row['name'] for row in self.conn.execute('PRAGMA table_info(flash_lite_lines)')}:
                self.conn.execute('ALTER TABLE flash_lite_lines ADD COLUMN created_at INTEGER')
            if 'default_configured' not in {row['name'] for row in self.conn.execute('PRAGMA table_info(proxy_traffic_config)')}:
                self.conn.execute('ALTER TABLE proxy_traffic_config ADD COLUMN default_configured INTEGER NOT NULL DEFAULT 0')
            if 'personal_bytes' not in {row['name'] for row in self.conn.execute('PRAGMA table_info(proxy_monthly_usage)')}:
                self.conn.execute('ALTER TABLE proxy_monthly_usage ADD COLUMN personal_bytes INTEGER NOT NULL DEFAULT 0')
            if 'proxy_mode' not in {row['name'] for row in self.conn.execute('PRAGMA table_info(tasks)')}:
                self.conn.execute("ALTER TABLE tasks ADD COLUMN proxy_mode TEXT NOT NULL DEFAULT 'shared'")
            marker = 'proxy_traffic_backfill_v1'
            if self.conn.execute('SELECT 1 FROM metadata WHERE key=?', (marker,)).fetchone():
                return
            snapshots = self.conn.execute('''SELECT task_id,snapshot_json,updated_at FROM tasks
                WHERE upstream_id IS NOT NULL AND snapshot_json LIKE '%"proxyBytes%' ''')
            for row in snapshots:
                self.record_proxy_snapshot(row['task_id'],json.loads(row['snapshot_json']),row['updated_at'])
            self.conn.execute('INSERT INTO metadata(key,value) VALUES (?,?)',(marker,'1'))

    def proxy_month(self, timestamp=None):
        return datetime.fromtimestamp(time.time() if timestamp is None else timestamp,
                                      ZoneInfo(self.timezone_name)).strftime('%Y-%m')

    def proxy_config(self):
        return self.conn.execute('SELECT * FROM proxy_traffic_config WHERE id=1').fetchone()

    def personal_proxy_config(self):
        return self.conn.execute('SELECT * FROM personal_proxy_config WHERE id=1').fetchone()

    def require_unmanaged_proxies(self, ids=None):
        managed = {row[0] for row in self.conn.execute('SELECT proxy_id FROM flash_lite_lines')}
        if ids is None:
            protected = managed or self.conn.execute('''SELECT 1 FROM flash_lite_imports
                WHERE registered=0 AND baseline IS NOT NULL LIMIT 1''').fetchone()
        else:
            protected = managed.intersection(ids)
        if protected:
            raise ValueError('Прокси из купленного пакета управляются в разделе «Личные прокси».')

    def require_unmanaged_account(self, aid):
        if self.conn.execute('''SELECT 1 FROM flash_lite_pins p JOIN accounts a
             ON a.account_id=p.account_id AND a.user_id=p.user_id WHERE a.account_id=?''', (aid,)).fetchone():
            raise ValueError('У этого аккаунта прокси из купленного пакета. Для замены нужно подтверждение трафера.')

    def launch_proxy_bindings(self, task_id):
        row = self.conn.execute('SELECT bindings FROM flash_lite_task_bindings WHERE task_id=?',(task_id,)).fetchone()
        return json.loads(row[0]) if row else None

    def purchased_proxy_count(self, bindings):
        return self.conn.execute('''SELECT COUNT(*) FROM flash_lite_lines
            WHERE proxy_id IN (SELECT value FROM json_each(?))''', (bindings,)).fetchone()[0]

    def proxy_package_orders(self, buyer, source, purchase_id):
        # Charge attribution is only meaningful for a launch whose entire known
        # proxy set belongs to this package. The task meter is still a separate source.
        return self.conn.execute('''SELECT COUNT(*) AS orders,COUNT(u.task_id) AS measured,
            COALESCE(SUM(u.bytes),0) AS bytes,COALESCE(SUM(u.exact=0),0) AS partial
            FROM flash_lite_task_bindings b JOIN tasks t USING(task_id)
            LEFT JOIN proxy_task_usage u USING(task_id)
            WHERE t.user_id=? AND t.upstream_id IS NOT NULL
            AND EXISTS (SELECT 1 FROM json_each(b.bindings))
            AND NOT EXISTS (
                SELECT 1 FROM json_each(b.bindings) p
                WHERE NOT EXISTS (
                    SELECT 1 FROM flash_lite_lines l JOIN flash_lite_imports i USING(client_id)
                    WHERE l.proxy_id=p.value AND i.source=? AND i.client_id=? AND i.user_id=t.user_id
                )
            )''', (buyer,source,purchase_id)).fetchone()

    def proxy_trial(self, user_id):
        return self.conn.execute('SELECT * FROM proxy_trials WHERE user_id=?',(user_id,)).fetchone()

    def proxy_mode_for(self, user_id):
        member = self.personal_proxy_config()['member_id']
        if member is None:
            return 'personal' if self.proxy_trial(user_id) else 'shared'
        return 'personal' if member == user_id else None

    def order_proxy_mode(self,user_id):
        mode=self.proxy_mode_for(user_id)
        if mode=='shared' and (self.requires_paid_tokora(user_id, mode)
                              or getattr(self,'uses_proxy_packages',lambda _uid:False)(user_id)):
            return 'purchased'
        return mode

    def requires_paid_tokora(self, uid, mode):
        return (mode in ('shared','purchased') and uid != getattr(self,'owner_id',None)
                and getattr(self,'paid_tokora_only',False))

    def proxy_debt(self, uid):
        row = self.conn.execute('SELECT bytes FROM proxy_traffic_debts WHERE user_id=?',(uid,)).fetchone()
        return row[0] if row else 0

    def verified_tokora_capacity(self, amount, requested_at):
        # The provider refreshes the cabinet balance every 30s. A task debit may
        # arrive earlier. Reserve those bytes for a full refresh window, even if
        # an earlier decrease in the cabinet balance could explain some of them.
        recent = self.conn.execute('SELECT COALESCE(SUM(bytes),0) FROM tokora_stock_usage WHERE observed_at>=?',
                                   (requested_at-TOKORA_STOCK_DELAY,)).fetchone()[0]
        return max(0,amount-recent)

    @staticmethod
    def personal_line_identity(row):
        # Tokora masks credentials. Retain only a hash of its stable row identity.
        value = (proxy_endpoint(row.get('address')), row.get('createdAt'))
        return sha256(repr(value).encode()).hexdigest()

    def owner_requires_pinned_proxies(self,uid):
        return (uid==getattr(self,'owner_id',None) and self.managed_account_isolation()
                and (self.has_other_account_assignees(uid)
                     or self.conn.execute('SELECT 1 FROM personal_proxy_lines LIMIT 1').fetchone() is not None
                     or bool(getattr(self,'has_member_import_folders',lambda:False)())))

    def owned_personal_proxies(self, uid, rows):
        if not getattr(self,'owned_proxies_only',False):
            return rows
        owned = dict(self.conn.execute('SELECT proxy_id,identity FROM personal_proxy_lines WHERE user_id=?',(uid,)))
        return {pid:row for pid,row in rows.items()
                if pid in owned and owned[pid] == self.personal_line_identity(row)}

    def inspect_bindings(self,uid,expected,accounts,rows):
        """Classify a binding, never infer the proxy owner from a shared host or a counter."""
        known={r['proxy_id']:r for r in self.conn.execute('SELECT * FROM personal_proxy_lines')}
        issues={}
        usable=0
        for aid,original in expected.items():
            account=accounts.get(aid) or {}
            pid=account.get('proxyId')
            if account.get('accountId')!=aid or self.account_assignee(aid)!=uid:
                reason='unknown'
            elif account.get('proxySource')=='tokora':
                reason='tokora'
            elif not isinstance(pid,str) or not pid or pid not in rows:
                reason='unknown'
            elif not personal_binding_ready(account,{pid}):
                reason='unknown'
            elif pid not in known:
                reason='outside'
            elif known[pid]['identity']!=self.personal_line_identity(rows[pid]):
                reason='unknown'
            elif known[pid]['user_id']!=uid:
                reason='foreign'
            elif proxy_row_status(rows[pid])!='valid':
                reason='failed'
            else:
                usable+=1
                if original==pid:
                    continue
                reason='changed'
            issues.setdefault(reason,[]).append(aid)
        if not usable and not (issues.keys()-{'failed'}):
            issues={'empty':list(expected)}
        return issues

    def proxy_findings(self,task_id):
        return self.conn.execute('SELECT * FROM proxy_findings WHERE task_id=? ORDER BY observed_at DESC',
                                 (task_id,)).fetchall()

    def outstanding_proxy_credit(self):
        return self.conn.execute('SELECT COALESCE(SUM(balance),0) FROM proxy_traffic_wallets').fetchone()[0]

    def proxy_metering_counts(self, start, end, user_id=None):
        scope=' AND t.user_id=?' if user_id is not None else ''
        params=(start,end,self.proxy_month(start))
        if scope:
            params=(*params,user_id)
        total,exact,minimum=self.conn.execute('''SELECT COUNT(*), COALESCE(SUM(p.exact=1),0),
            COALESCE(SUM(p.exact=0 AND p.bytes>0),0)
            FROM tasks t LEFT JOIN proxy_task_usage p ON p.task_id=t.task_id
            WHERE t.upstream_id IS NOT NULL AND
            (COALESCE(NULLIF(t.execution_started_at,0),t.created_at)>=?
             AND COALESCE(NULLIF(t.execution_started_at,0),t.created_at)<?
             OR EXISTS (SELECT 1 FROM proxy_task_usage_monthly m WHERE m.month=? AND m.task_id=t.task_id))
            '''+scope,params).fetchone()
        return exact,minimum,total-exact-minimum

    def set_proxy_limit(self, user_id, limit, *, inherit=False):
        if user_id is None:
            self.conn.execute('UPDATE proxy_traffic_config SET default_limit=?,default_configured=1 WHERE id=1',(limit,))
        elif inherit:
            self.conn.execute('DELETE FROM proxy_traffic_limits WHERE user_id=?', (user_id,))
        else:
            self.conn.execute('INSERT OR REPLACE INTO proxy_traffic_limits VALUES (?,?)', (user_id, limit))

    def proxy_overview(self, user_id, month=None):
        row = self.conn.execute('''SELECT
              CASE WHEN l.user_id IS NULL THEN c.default_limit ELSE l.monthly_limit END allowance,
              l.user_id IS NULL inherited, c.default_configured, COALESCE(w.balance,0) credit,
              COALESCE(u.bytes,0) used, COALESCE(u.paid_bytes,0) paid, COALESCE(u.excess_bytes,0) excess,
              COALESCE(u.personal_bytes,0) personal
            FROM proxy_traffic_config c
            LEFT JOIN proxy_traffic_limits l ON l.user_id=?
            LEFT JOIN proxy_traffic_wallets w ON w.user_id=?
            LEFT JOIN proxy_monthly_usage u ON u.user_id=? AND u.month=? WHERE c.id=1''',
            (user_id, user_id, user_id, month or self.proxy_month())).fetchone()
        stats = dict(row)
        stats['debt'] = self.proxy_debt(user_id)
        if self.requires_paid_tokora(user_id,self.proxy_mode_for(user_id)):
            stats.update(allowance=0,default_configured=1)
        return stats

    def proxy_can_launch(self, user_id, owner_id, mode=None):
        configured = self.proxy_mode_for(user_id)
        required='shared' if mode=='purchased' else mode
        if configured is None or (required is not None and required != configured):
            return False
        return not self.proxy_budget_depleted(user_id,owner_id,mode or configured)

    def proxy_budget_depleted(self,user_id,owner_id,mode):
        if user_id==owner_id or mode not in ('shared','purchased'):
            return False
        stats = self.proxy_overview(user_id)
        allowance=free_proxy_allowance(stats,mode)
        return allowance is not None and stats['used']-stats['personal']>=allowance and stats['credit']==0

    def proxy_budget_timing(self,task_id):
        return self.conn.execute('SELECT since,elapsed FROM flash_lite_task_holds WHERE task_id=?',(task_id,)).fetchone()

    def begin_proxy_budget_pause(self,task_id,timestamp):
        self.conn.execute('''INSERT INTO flash_lite_task_holds(task_id,reason,since) VALUES (?,?,?)
            ON CONFLICT(task_id) DO UPDATE SET reason=excluded.reason,
                since=CASE WHEN since=0 THEN excluded.since ELSE since END''',
            (task_id,PROXY_BUDGET_HOLD,timestamp))

    def end_proxy_budget_pause(self,task_id,timestamp,*,accrue=True):
        self.conn.execute('''UPDATE flash_lite_task_holds SET elapsed=elapsed+CASE WHEN ? THEN MAX(0,?-since) ELSE 0 END,
            since=0,reason='' WHERE task_id=? AND reason=? AND since>0''',(accrue,timestamp,task_id,PROXY_BUDGET_HOLD))

    def grant_proxy_bytes(self, user_id, amount):
        self.conn.execute('''INSERT INTO proxy_traffic_wallets(user_id,balance) VALUES (?,?)
            ON CONFLICT(user_id) DO UPDATE SET balance=balance+excluded.balance''', (user_id, amount))

    def record_proxy_snapshot(self, task_id, snapshot, observed_at):
        """Record each confirmed byte once, in the month when it became visible."""
        measured, exact = proxy_measurement(snapshot)
        if measured is None:
            return
        previous = self.conn.execute('SELECT bytes,exact FROM proxy_task_usage WHERE task_id=?', (task_id,)).fetchone()
        watermark = previous['bytes'] if previous else 0
        if measured < watermark:
            return
        current = measured
        exact = exact or bool(previous and previous['exact'] and current == watermark)
        if not previous or current != watermark or exact != bool(previous['exact']):
            self.conn.execute('INSERT OR REPLACE INTO proxy_task_usage VALUES (?,?,?)', (task_id, current, exact))
        delta = current - watermark
        if delta == 0:
            return
        user_id, mode = self.conn.execute('SELECT user_id,proxy_mode FROM tasks WHERE task_id=?', (task_id,)).fetchone()
        # An owner task with a recorded per-account binding proof was launched
        # on registered personal proxies, not on the purchased package. Keep
        # the original scheduling mode for compatibility with already queued jobs.
        if user_id==getattr(self,'owner_id',None) and self.launch_proxy_bindings(task_id):
            mode='personal'
        month = self.proxy_month(observed_at)
        self.conn.execute('''INSERT INTO proxy_task_usage_monthly VALUES (?,?,?)
            ON CONFLICT(month,task_id) DO UPDATE SET bytes=bytes+excluded.bytes''', (month, task_id, delta))
        stats = self.proxy_overview(user_id, month)
        if mode in ('shared','purchased'):
            recorded_at=int(time.time())
            self.conn.execute('DELETE FROM tokora_stock_usage WHERE observed_at<?',(recorded_at-300,))
            self.conn.execute('''INSERT INTO tokora_stock_usage VALUES (?,?)
                ON CONFLICT(observed_at) DO UPDATE SET bytes=bytes+excluded.bytes''',(recorded_at,delta))
        allowance = (free_proxy_allowance(stats,mode) if user_id != getattr(self,'owner_id',None)
                     and mode in ('shared','purchased') else None)
        billable = max(0, delta - max(0, allowance - (stats['used']-stats['personal']))) if allowance is not None else 0
        paid = min(billable, stats['credit'])
        if paid:
            self.conn.execute('UPDATE proxy_traffic_wallets SET balance=balance-? WHERE user_id=?', (paid, user_id))
        if billable > paid:
            self.conn.execute('''INSERT INTO proxy_traffic_debts VALUES (?,?)
                ON CONFLICT(user_id) DO UPDATE SET bytes=bytes+excluded.bytes''',(user_id,billable-paid))
        self.conn.execute('''INSERT INTO proxy_monthly_usage(month,user_id,bytes,paid_bytes,excess_bytes,personal_bytes)
            VALUES (?,?,?,?,?,?)
            ON CONFLICT(month,user_id) DO UPDATE SET bytes=bytes+excluded.bytes,
                paid_bytes=paid_bytes+excluded.paid_bytes, excess_bytes=excess_bytes+excluded.excess_bytes,
                personal_bytes=personal_bytes+excluded.personal_bytes''',
            (month, user_id, delta, paid, billable - paid, delta if mode=='personal' else 0))

    def proxy_members(self, month, limit, offset):
        return self.conn.execute('''SELECT u.user_id,u.full_name,u.username,
                COALESCE(m.bytes,0) used,COALESCE(m.paid_bytes,0) paid,COALESCE(m.excess_bytes,0) excess,
                CASE WHEN l.user_id IS NULL THEN c.default_limit ELSE l.monthly_limit END allowance,
                COALESCE(w.balance,0) credit
            FROM users u CROSS JOIN proxy_traffic_config c
            LEFT JOIN proxy_monthly_usage m ON m.user_id=u.user_id AND m.month=?
            LEFT JOIN proxy_traffic_limits l ON l.user_id=u.user_id
            LEFT JOIN proxy_traffic_wallets w ON w.user_id=u.user_id
            WHERE c.id=1 ORDER BY used DESC,u.user_id LIMIT ? OFFSET ?''', (month, limit, offset)).fetchall()

    def proxy_orders(self, user_id, limit, offset, *, largest=False, period=None):
        """Scope the ranking and its numbers to the same observed deltas as the monthly ledger."""
        order=('bytes DESC,' if largest else '')+'t.created_at DESC,t.rowid DESC'
        volume,join,scope='p.bytes','',''
        params=[user_id]
        if period:
            start,end=period
            join='LEFT JOIN proxy_task_usage_monthly m ON m.task_id=t.task_id AND m.month=?'
            volume='CASE WHEN p.bytes=0 THEN 0 ELSE m.bytes END'
            scope='''AND (m.task_id IS NOT NULL OR
                (COALESCE(NULLIF(t.execution_started_at,0),t.created_at)>=?
                 AND COALESCE(NULLIF(t.execution_started_at,0),t.created_at)<?))'''
            params=[self.proxy_month(start),user_id,start,end]
        return self.conn.execute(f'''SELECT t.task_id,t.display_name,t.state,t.proxy_mode,{volume} AS bytes,p.exact
            FROM tasks t LEFT JOIN proxy_task_usage p ON p.task_id=t.task_id {join}
            WHERE t.user_id=? AND t.upstream_id IS NOT NULL {scope}
            ORDER BY {order} LIMIT ? OFFSET ?''', (*params,limit,offset)).fetchall()
