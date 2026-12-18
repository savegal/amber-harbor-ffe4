"""Provision and guard the residential proxy plans bought through the bot."""
import asyncio
import json
from secrets import token_hex
from urllib.parse import urlsplit
from weakref import WeakValueDictionary

from .api import ApiError, TelegramError
from .db import now, payload_account_ids
from .flash import FLASH_LITE_GATEWAY, FlashError
from .personal_proxies import parse_personal_proxies
from .operations import VALID_ID
from .presentation import keyboard
from .brand import soft_notice
from .proxy_traffic import (BIND_BATCH, LITE_CHECKING, LITE_EXHAUSTED, LITE_FAILED, LITE_HOLDS,
                            LITE_ACTIVATING, PROXY_CHECK, PROXY_LIST, assign_personal_proxies,
                            ensure_proxy_workspace_idle, personal_account_has_proxy,
                            personal_proxy_inventory, proxy_endpoint, proxy_row_status)


HEALTH_TTL = 300
BALANCE_TTL = 30
REPLACEMENT_TTL = 300
ASSIGN_LIMIT = 10


class LiteImportUnconfirmed(ValueError):
    pass


def lite_proxy_lines(text):
    lines, invalid, duplicates, _ = parse_personal_proxies(text)
    if (not lines or invalid or duplicates or any(proxy_endpoint(line) != FLASH_LITE_GATEWAY
            or not urlsplit(line).password or '-session-' not in (urlsplit(line).username or '')
            for line in lines)):
        raise ValueError('Unexpected residential proxy list.')
    return lines


def checked_at(row):
    value = row.get('checkedAt')
    if type(value) is not int:
        return 0
    return value // 1000 if value > 100_000_000_000 else value


class ManagedLiteProxies:
    def __init__(self, app, supplier, *, balances=None, balance_locks=None):
        self.app, self.db, self.api = app, app.db, app.api
        self.supplier = supplier
        self.balances = {} if balances is None else balances
        self.balance_locks = WeakValueDictionary() if balance_locks is None else balance_locks
        self.next_check = 0
        self.replacement = None

    async def remaining(self, source, plan):
        usage = await self.usage(source, plan)
        return usage.remaining if usage else None

    async def usage(self, source, plan):
        key = source, plan
        # Serialise lookups for a supplier and share fresh plan balances across cabinets.
        lock = self.balance_locks.setdefault(source, asyncio.Lock())
        async with lock:
            cached = self.balances.get(key)
            if cached and now() < cached[0]:
                return cached[1]
            cooldown = self.balances.get((source,None))
            if cooldown and now() < cooldown[0]:
                return None
            usage = None
            delay = BALANCE_TTL
            if supplier := self.supplier(source):
                try:
                    usage = await supplier.lite_plan_usage(plan)
                except FlashError as exc:
                    delay = max(delay, exc.retry_after)
                    if exc.status == 429:
                        delay = max(delay,60)
                        self.balances[(source,None)] = now()+delay, None
            self.balances[key] = now() + delay, usage
            return usage

    async def warm_usage(self, plans, *, fresh=False):
        sources = {}
        for source,plan in plans:
            sources.setdefault(source,set()).add(plan)
        for source, wanted in sources.items():
            async with self.balance_locks.setdefault(source, asyncio.Lock()):
                stamp=now()
                if fresh:
                    for plan in wanted:
                        self.balances.pop((source,plan),None)
                else:
                    wanted={plan for plan in wanted if self.balances.get((source,plan),(0,None))[0]<=stamp}
                supplier = self.supplier(source)
                load = getattr(supplier,'lite_usage_multiple',None)
                if len(wanted)<2 or not load or self.balances.get((source,None),(0,None))[0]>stamp:
                    continue
                try:
                    records=await load(wanted)
                except FlashError as exc:
                    if exc.status==429:
                        self.balances[(source,None)]=(now()+max(60,exc.retry_after),None)
                else:
                    for plan,usage in records.items():
                        if plan in wanted:
                            self.balances[source,plan]=(now()+BALANCE_TTL,usage)

    def pins(self, uid):
        return dict(self.db.conn.execute('SELECT account_id,proxy_id FROM flash_lite_pins WHERE user_id=?', (uid,)))

    def pin(self, uid, aid, pid):
        self.db.conn.execute('INSERT OR REPLACE INTO flash_lite_pins VALUES (?,?,?)', (uid, aid, pid))

    def wake_orders(self, uid):
        self.db.conn.execute("""UPDATE tasks SET target_retry_at=0 WHERE user_id=? AND state='queued'
            AND error_code IN (?,?,?,?,?)""", (uid, 'personal_proxy_required', LITE_ACTIVATING, *LITE_HOLDS))

    async def install(self, uid, source, client_id, plan, lines):
        if not self.app.personal_proxy_access(uid):
            raise ValueError('Personal access unavailable.')
        with self.db.account_action(None):
            await ensure_proxy_workspace_idle(self.api)
            inventory, _ = await personal_proxy_inventory(self.api)
            if not self.app.personal_proxy_access(uid):
                raise ValueError('Personal access unavailable.')
            state = self.db.conn.execute('SELECT * FROM flash_lite_imports WHERE client_id=?', (client_id,)).fetchone()
            if not state:
                self.db.conn.execute('INSERT INTO flash_lite_imports(client_id,source,plan_id,user_id) VALUES (?,?,?,?)',
                                     (client_id, source, plan, uid))
                state = self.db.conn.execute('SELECT * FROM flash_lite_imports WHERE client_id=?', (client_id,)).fetchone()
            if (state['source'], state['plan_id'], state['user_id']) != (source, plan, uid):
                raise ValueError('The package belongs to a different purchase.')
            if not state['registered']:
                new_rows, checked_after = await self.import_lines(client_id, lines, inventory, state['baseline'])
                with self.db._write_transaction():
                    created = {pid:row.get('createdAt') for pid,row in new_rows.items()}
                    self.db.conn.executemany('INSERT INTO flash_lite_lines VALUES (?,?,?)',
                        [(pid,client_id,stamp if type(stamp) is int and 0 <= stamp < 2**63 else None)
                         for pid,stamp in created.items()])
                    self.db.conn.execute('UPDATE flash_lite_imports SET registered=1,checked_after=? WHERE client_id=?',
                                         (checked_after,client_id))
                inventory, _ = await personal_proxy_inventory(self.api)
            ids = {row[0] for row in self.db.conn.execute('SELECT proxy_id FROM flash_lite_lines WHERE client_id=?',
                                                         (client_id,))}
            if not ids.intersection(inventory):
                raise LiteImportUnconfirmed('No registered proxy is present.')
            failures, stale = await self.issues(uid, inventory, focus=ids)
            ready = {pid: inventory[pid] for pid in sorted(ids.intersection(inventory)) if pid not in failures}
            if self.db.account_ids(uid) and ready:
                bound, _, failed, more = await self.bind_empty(uid, ready, limit=ASSIGN_LIMIT)
                if bound:
                    self.wake_orders(uid)
                if failed or more:
                    return 'checking'
        if stale:
            await self.request_check(stale)
        return 'connected' if ready else 'checking'

    async def import_lines(self, client_id, lines, inventory, baseline):
        before = set(json.loads(baseline)) if baseline is not None else set(inventory)
        if set(inventory) != before:
            # After an uncertain import, only the original exact connection strings
            # can prove membership. Gateway addresses are shared by many purchases.
            matches = {}
            for pid in set(inventory) - before:
                address = inventory[pid].get('address', '')
                if isinstance(address, str) and address in lines:
                    matches.setdefault(address, []).append(pid)
            if len(matches) == len(lines) and all(len(ids) == 1 for ids in matches.values()):
                return {ids[0]:inventory[ids[0]] for ids in matches.values()}, now()-2
            raise LiteImportUnconfirmed('The import could not be attributed to the package.')
        self.db.conn.execute('UPDATE flash_lite_imports SET baseline=? WHERE client_id=?',
                             (json.dumps(sorted(before)), client_id))
        result = await self.api.call('POST', PROXY_LIST, payload={'lines': lines, 'replaceEngine': False}, retries=0)
        summary, items = result.get('import'), result.get('items')
        if (not isinstance(summary, dict) or type(summary.get('added')) is not int or summary['added'] != len(lines)
                or type(summary.get('duplicates')) is not int or summary['duplicates'] != 0 or not isinstance(items, list)):
            raise LiteImportUnconfirmed('The proxy import was not fully confirmed.')
        if any(not isinstance(item, dict) or not isinstance(item.get('id'), str) for item in items):
            raise LiteImportUnconfirmed('The proxy import returned malformed entries.')
        added = [item for item in items if item['id'] not in before]
        if (len(added) != len(lines) or any(item.get('hasCredentials') is not True
                or proxy_endpoint(item.get('address')) != FLASH_LITE_GATEWAY for item in added)):
            raise LiteImportUnconfirmed('The proxy import did not identify its new entries.')
        ids = sorted({item['id'] for item in added})
        verified, _ = await personal_proxy_inventory(self.api)
        if (len(ids) != len(lines) or not set(ids).issubset(verified)
                or any(proxy_endpoint(verified[pid].get('address')) != FLASH_LITE_GATEWAY
                       or verified[pid].get('hasCredentials') is not True for pid in ids)):
            raise LiteImportUnconfirmed('The imported proxy list is incomplete.')
        # A pending write may not be usable by the execution engine yet. Demand
        # a later successful check even if its inventory row already exists.
        checked_after = now()+15 if result.get('engineSync')=='pending' else now()-2
        return {pid:verified[pid] for pid in ids}, checked_after

    async def issues(self, uid, inventory, *, focus=None, fresh_balance=False):
        """Return unavailable purchased lines and the subset needing a health check."""
        tracked = self.db.conn.execute('''SELECT l.proxy_id,i.source,i.plan_id,l.created_at,i.checked_after FROM flash_lite_lines l
            JOIN flash_lite_imports i USING(client_id) WHERE i.user_id=?''', (uid,)).fetchall()
        await self.warm_usage(((source,plan) for pid,source,plan,_,_ in tracked if focus is None or pid in focus),fresh=fresh_balance)
        failures, stale = {}, []
        for pid, source, plan, created, after in tracked:
            if focus is not None and pid not in focus:
                continue
            row = inventory.get(pid)
            if (not row or proxy_endpoint(row.get('address')) != FLASH_LITE_GATEWAY
                    or row.get('hasCredentials') is not True or created is not None and row.get('createdAt')!=created):
                failures[pid] = LITE_FAILED
                continue
            usage = await self.usage(source, plan)
            count = usage.remaining if usage else None
            if count is None:
                failures[pid] = LITE_CHECKING
            elif count == 0:
                failures[pid] = LITE_ACTIVATING if usage.status=='active' and usage.queued else LITE_EXHAUSTED
            else:
                status = proxy_row_status(row)
                outdated = not max(after,now()-HEALTH_TTL) <= checked_at(row) <= now()+60 or now() < after
                if (outdated or status == 'unknown') and now() >= after:
                    stale.append(pid)
                if status == 'failed' and (checked_at(row) >= after or after == 0):
                    failures[pid] = LITE_FAILED
                elif outdated or status != 'valid':
                    failures[pid] = LITE_CHECKING
        # A lost import response must never turn newly seen rows into ordinary proxies.
        for row in self.db.conn.execute('''SELECT baseline FROM flash_lite_imports
                WHERE user_id=? AND registered=0 AND baseline IS NOT NULL''', (uid,)):
            for pid in set(inventory) - set(json.loads(row['baseline'])):
                if proxy_endpoint(inventory[pid].get('address')) == FLASH_LITE_GATEWAY:
                    failures.setdefault(pid, LITE_CHECKING)
        return failures, stale

    async def request_check(self, stale, *, during_hold=False):
        if not stale or now() < self.next_check:
            return
        self.next_check = now() + 60
        try:
            with self.db.account_action(None, allow_in_flight=during_hold):
                paused = set()
                if during_hold:
                    for task in self.db.running():
                        hold = self.task_hold(task['task_id'])
                        if task['state'] != 'paused' or not hold or not hold['reason'] or not task['upstream_id']:
                            return
                        paused.add(task['upstream_id'])
                await ensure_proxy_workspace_idle(self.api, paused_tasks=paused)
                member = self.db.personal_proxy_config()['member_id']
                if member and self.app.personal_proxy_access(member):
                    await self.api.call('POST', PROXY_CHECK, payload={'ids': stale[:100]}, retries=0)
        except (ApiError, ValueError):
            return

    def managed_ids(self, uid):
        return {row[0] for row in self.db.conn.execute('''SELECT proxy_id FROM flash_lite_lines
            JOIN flash_lite_imports USING(client_id) WHERE user_id=?''', (uid,))}

    async def line_remaining(self, uid, pid):
        row = self.db.conn.execute('''SELECT source,plan_id FROM flash_lite_lines JOIN flash_lite_imports
            USING(client_id) WHERE user_id=? AND proxy_id=?''', (uid,pid)).fetchone()
        return await self.remaining(*row) if row else None

    def purchase_sources(self, uid):
        return [row[0] for row in self.db.conn.execute('''SELECT DISTINCT source FROM flash_lite_imports
            WHERE user_id=? AND registered=1 ORDER BY source''', (uid,))]

    def remember_bindings(self, uid, accounts):
        managed = self.managed_ids(uid)
        if not managed:
            return
        known = self.pins(uid)
        changes = []
        for aid, account in accounts.items():
            pid = account.get('proxyId')
            if (pid in managed and known.get(aid) != pid
                    and account.get('accountId') == aid and self.db.account_assignee(aid) == uid):
                changes.append((uid, aid, pid))
        if changes:
            with self.db._write_transaction():
                self.db.conn.executemany('INSERT OR REPLACE INTO flash_lite_pins VALUES (?,?,?)', changes)

    async def bind_empty(self, uid, ready, *, limit=BIND_BATCH, **options):
        managed = self.managed_ids(uid)
        return await assign_personal_proxies(self.api, self.db, uid, ready,
            lambda: self.app.personal_proxy_access(uid), protected=self.pins(uid),
            on_bound=lambda aid, pid: self.pin(uid, aid, pid) if pid in managed else None, limit=limit, **options)

    async def dispatch_inventory(self, uid, inventory, accounts, *, check=True, during_hold=False):
        self.remember_bindings(uid, accounts)
        failures, stale = await self.issues(uid, inventory)
        pins = self.pins(uid)
        holds = set()
        for aid, account in accounts.items():
            pid = account.get('proxyId')
            if pid in failures:
                holds.add(failures[pid])
            elif not personal_account_has_proxy(account) and aid in pins:
                holds.add(LITE_FAILED)
        if check and stale:
            await self.request_check(stale, during_hold=during_hold)
        reason = next((code for code in (LITE_EXHAUSTED, LITE_FAILED, LITE_ACTIVATING, LITE_CHECKING) if code in holds), '')
        ready = {pid: row for pid, row in inventory.items() if pid not in failures}
        return ready, reason

    async def notify_hold(self, uid, reason, task_id=None):
        if reason not in (LITE_EXHAUSTED, LITE_FAILED):
            return
        key = f'flash_lite_notice:{uid}:{task_id or ""}:{reason}'
        stamp = self.db.conn.execute('SELECT value FROM metadata WHERE key=?', (key,)).fetchone()
        if stamp and int(stamp[0]) > now() - 6 * 3600:
            return
        text = ('На привязанном прокси закончился трафик.' if reason == LITE_EXHAUSTED
                else 'Один или несколько привязанных прокси не работают.')
        title=f'Заказ №{task_id} ждёт прокси' if task_id else 'Заказ ждёт прокси'
        message = soft_notice(f'<b>{title}</b>\n\n{text} Замена возможна после твоего подтверждения.')
        markup = keyboard([('Проверить и выбрать замену', 'pp:lite-replace', 'primary')])
        outbox = getattr(self.app, 'notification_outbox', None)
        workspace = getattr(self.app,'notification_workspace','')
        if task_id:
            route=f'ws:member-job:{workspace}:{task_id}' if workspace else f'task:{task_id}'
            markup=keyboard([('Как продолжить заказ',route,'primary')])
        if outbox is not None:
            outbox.enqueue(f"hold:{workspace}:{uid}:{task_id or ''}:{reason}:{now() // (6 * 3600)}", uid, "orders",
                           title, text=message, markup=markup, workspace=workspace)
        else:
            try:
                await self.app.tg.send(uid, message, markup)
            except TelegramError:
                return
        self.db.conn.execute('INSERT OR REPLACE INTO metadata VALUES (?,?)', (key, str(now())))

    def task_hold(self, task_id):
        return self.db.conn.execute('SELECT * FROM flash_lite_task_holds WHERE task_id=?', (task_id,)).fetchone()

    def confirm_task_pause(self, task_id):
        self.db.conn.execute("""UPDATE flash_lite_task_holds SET since=?
            WHERE task_id=? AND since=0 AND reason<>''""", (now(),task_id))

    def finish_hold(self, task_id):
        self.db.conn.execute("""UPDATE flash_lite_task_holds
            SET elapsed=elapsed+CASE WHEN since>0 THEN MAX(0,?-since) ELSE 0 END,since=0,reason='',retry_at=0
            WHERE task_id=? AND (since>0 OR reason<>'')""",
                             (now(), task_id))

    async def check_active_task(self, job, state, snapshot, hold):
        uid, task_id, upstream = job['user_id'], job['task_id'], job['upstream_id']
        retained = hold['reason'] if hold else ''
        if (not self.managed_ids(uid) or state not in ('running', 'paused')
                or state == 'paused' and not retained or hold and hold['retry_at'] > now()
                or not VALID_ID.fullmatch(upstream) or not self.app.personal_proxy_access(uid)):
            return snapshot, retained
        try:
            ids = payload_account_ids(json.loads(job['launch_payload_json'] or '{}'))
            if not ids or not all(self.db.account_assignee(aid) == uid for aid in ids):
                return snapshot, retained
            rows, _ = await personal_proxy_inventory(self.api)
            accounts = await self.api.accounts_for(ids)
            if set(accounts) != set(ids):
                return snapshot, retained
            rows, reason = await self.dispatch_inventory(uid, rows, accounts,
                                                        check=state == 'paused', during_hold=True)
        except (ApiError, ValueError):
            return snapshot, retained
        current = self.db.task(task_id, uid)
        if (not current or current['state'] != job['state'] or current['snapshot_json'] != job['snapshot_json']
                or not self.app.personal_proxy_access(uid)):
            return snapshot, retained
        observed = {aid: account.get('proxyId') for aid, account in accounts.items()}
        if state=='running' and not reason:
            await self.notify_low_plan(uid,task_id,observed.values())
        launched = self.db.launch_proxy_bindings(task_id)
        if launched is not None and launched != observed:
            reason = LITE_FAILED
        bindings = json.dumps(launched if launched is not None else observed, sort_keys=True)
        if reason in (LITE_EXHAUSTED, LITE_FAILED, LITE_ACTIVATING):
            if state == 'paused':
                return snapshot, retained
            self.db.conn.execute("""INSERT INTO flash_lite_task_holds(task_id,reason,retry_at,bindings) VALUES (?,?,?,?)
                ON CONFLICT(task_id) DO UPDATE SET
                bindings=CASE WHEN reason='' THEN excluded.bindings ELSE bindings END,
                reason=excluded.reason,retry_at=excluded.retry_at""", (task_id,reason,now()+30,bindings))
            action = 'pause'
        elif (not reason and retained and bindings == hold['bindings'] and all(account.get('proxyId') in rows
                and proxy_row_status(rows[account['proxyId']]) == 'valid' for account in accounts.values())):
            if state == 'running':
                self.finish_hold(task_id)
                return snapshot, ''
            action = 'resume'
        else:
            return snapshot, retained
        try:
            result = await self.api.call('POST', f'/v1/tasks/{upstream}/{action}', retries=0)
            if result.get('id') != upstream:
                raise ApiError('invalid_response')
        except ApiError as exc:
            if action == 'pause' and 400 <= exc.status < 500 and exc.status not in (409,429):
                self.finish_hold(task_id)
                self.db.conn.execute('UPDATE flash_lite_task_holds SET retry_at=? WHERE task_id=?',
                                     (now()+30,task_id))
                return snapshot, ''
            self.db.conn.execute('UPDATE flash_lite_task_holds SET retry_at=? WHERE task_id=?',
                                 (now()+max(30,int(exc.retry_after)), task_id))
            return snapshot, reason or retained
        if action == 'pause':
            raw_state = result.get('state')
            if isinstance(raw_state,str) and raw_state.strip().lower() == 'paused':
                self.confirm_task_pause(task_id)
                await self.notify_hold(uid, reason, task_id)
            return {**snapshot, **result}, reason
        self.db.conn.execute('UPDATE flash_lite_task_holds SET retry_at=? WHERE task_id=?', (now()+30, task_id))
        if result.get('state') in ('running', 'active'):
            self.finish_hold(task_id)
            return {**snapshot, **result}, ''
        return {**snapshot, **result}, retained

    async def notify_low_plan(self,uid,task_id,proxy_ids):
        tracked = self.db.conn.execute('''SELECT l.proxy_id,i.source,i.plan_id FROM flash_lite_lines l
            JOIN flash_lite_imports i USING(client_id) WHERE i.user_id=? AND i.registered=1''',(uid,))
        used={pid for pid in proxy_ids if isinstance(pid,str)}
        keys={(source,plan) for pid,source,plan in tracked if pid in used}
        for source,plan in keys:
            usage=await self.usage(source,plan)
            if not usage or usage.queued or not usage.limit or usage.remaining is None:
                continue
            key=f'flash_low:{uid}:{source}:{plan}'
            if usage.remaining*20>usage.limit:
                self.db.conn.execute('DELETE FROM metadata WHERE key=?',(key,))
                continue
            if usage.remaining==0 or self.db.conn.execute('SELECT 1 FROM metadata WHERE key=?',(key,)).fetchone():
                continue
            from .proxy_traffic import format_proxy_bytes
            workspace=getattr(self.app,'notification_workspace','')
            route=f'ws:member-job:{workspace}:{task_id}' if workspace else f'task:{task_id}'
            title='На прокси осталось не больше 5% трафика'
            message=soft_notice(f'<b>{title}</b>\n\nОстаток · {format_proxy_bytes(usage.remaining)}')
            markup=keyboard([('Открыть заказ',route,'primary')])
            if outbox:=getattr(self.app,'notification_outbox',None):
                outbox.enqueue(f'{key}:{now()//3600}',uid,'orders',title,text=message,markup=markup,workspace=workspace)
            else:
                try:
                    await self.app.tg.send(uid,message,markup)
                except TelegramError:
                    continue
            self.db.conn.execute('INSERT OR REPLACE INTO metadata VALUES (?,?)',(key,str(now())))

    async def replacement_choices(self, uid, *, check=True):
        inventory, _ = await personal_proxy_inventory(self.api)
        ids = self.db.account_ids(uid)
        accounts = await self.api.accounts_for(ids) if ids else {}
        self.remember_bindings(uid, accounts)
        failures, stale = await self.issues(uid, inventory, fresh_balance=not check)
        if check and stale:
            await self.request_check(stale)
        pins = self.pins(uid)
        used = {row.get('proxyId') for row in accounts.values() if isinstance(row.get('proxyId'),str)}
        managed = self.managed_ids(uid)
        ready = sorted((pid for pid,row in inventory.items() if pid not in failures and proxy_row_status(row)=='valid'),
                       key=lambda pid:(pid in used,pid not in managed,pid))
        affected = {}
        for aid in ids:
            account = accounts.get(aid)
            if not account or account.get('accountId') != aid:
                continue
            pid = account.get('proxyId')
            if pid in failures and failures[pid] in (LITE_EXHAUSTED, LITE_FAILED):
                affected[aid] = pid
            elif not personal_account_has_proxy(account) and aid in pins:
                affected[aid] = pins[aid]
        return affected, ready

    async def propose_replacement(self, uid):
        self.cancel_replacement(uid)
        affected, ready = await self.replacement_choices(uid)
        if not affected or not ready:
            return len(affected), None, 0
        pairs = [(aid, old, ready[i % len(ready)]) for i, (aid, old) in enumerate(
                 affected.items())]
        nonce = token_hex(6)
        self.replacement = uid, nonce, now() + REPLACEMENT_TTL, pairs
        return len(affected), nonce, len(pairs)

    def cancel_replacement(self, uid):
        if self.replacement and self.replacement[0] == uid:
            self.replacement = None

    async def confirm_replacement(self, uid, nonce, *, progress=None):
        proposal = self.replacement
        if not proposal or proposal[:2] != (uid, nonce) or now() >= proposal[2]:
            raise ValueError('Replacement confirmation expired.')
        changed = 0
        failed = []
        with self.db.account_action(None) as renew:
            await ensure_proxy_workspace_idle(self.api)
            affected, ready = await self.replacement_choices(uid, check=False)
            pairs = proposal[3]
            if not self.app.personal_proxy_access(uid):
                raise ValueError('Replacement conditions changed.')
            self.replacement = None
            if progress:
                await progress(0,len(pairs))
            managed_ids=self.managed_ids(uid)
            ready=set(ready)
            accounts={}
            for index, (aid, old, new) in enumerate(pairs):
                if index%ASSIGN_LIMIT==0:
                    try:
                        renew()
                        if index:
                            await ensure_proxy_workspace_idle(self.api)
                        batch=pairs[index:index+ASSIGN_LIMIT]
                        accounts=await self.api.accounts_for([item[0] for item in batch])
                        renew()
                    except (ApiError,ValueError):
                        failed.extend(pairs[index:])
                        break
                if not self.app.personal_proxy_access(uid):
                    break
                account=accounts.get(aid,{})
                if self.db.account_assignee(aid)!=uid or account.get('accountId')!=aid:
                    failed.append((aid,old,new))
                    continue
                actual=account.get('proxyId')
                row=account
                if actual!=new and affected.get(aid)==old and new in ready and (
                        actual==old or not personal_account_has_proxy(account)):
                    try:
                        row = await self.api.call('PUT', '/v1/accounts/' + aid + '/proxy',
                                                  payload={'proxyId': new}, retries=0)
                    except ApiError as exc:
                        if exc.status==429:
                            failed.extend(pairs[index:])
                            break
                        try:
                            row = (await self.api.accounts_for([aid])).get(aid,{})
                        except ApiError:
                            row = {}
                if row.get('accountId') == aid and row.get('proxyId') == new:
                    if new in managed_ids:
                        self.pin(uid, aid, new)
                    else:
                        self.db.conn.execute('DELETE FROM flash_lite_pins WHERE user_id=? AND account_id=?',(uid,aid))
                    changed += 1
                elif affected.get(aid)==old and new in ready and (actual==old or not personal_account_has_proxy(account)):
                    failed.append((aid,old,new))
                if progress and (index+1)%ASSIGN_LIMIT==0:
                    await progress(index+1,len(pairs))
        if failed and self.app.personal_proxy_access(uid):
            self.replacement = uid,nonce,now()+REPLACEMENT_TTL,failed
        if changed:
            self.wake_orders(uid)
        return changed, len(proposal[3])
