"""Tests for Soft HubHttpServer auth, single-inbox UpdateInbox split, replay protection, and secrets."""
from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
import time
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import aiohttp

from proxima_bot.advanced_db import ExtendedStore
from proxima_bot.config import Config
from proxima_bot.db import now
from proxima_bot.flash import FlashUsage
from proxima_bot.hub_server import HubHttpServer
from proxima_bot.updates import UpdateInbox
from proxima_bot.workspace_app import WorkspaceApp
from test_workspaces import Transport, message, query


TOKEN = "synthetic-hub-secret-for-tests-123456"
OWNER = 99
MEMBER = 5001


def test_workspace_proxy_summary_distinguishes_flash_activation_from_exhaustion(tmp_path):
    async def run():
        with closing(ExtendedStore(str(tmp_path / 'workspace.sqlite3'))) as store:
            store.register(MEMBER)
            store.conn.execute('UPDATE personal_proxy_config SET member_id=?', (MEMBER,))
            store.conn.execute('''INSERT INTO flash_lite_imports(client_id,source,plan_id,user_id,registered)
                VALUES ('purchase','main','plan',?,1)''', (MEMBER,))
            store.conn.execute("INSERT INTO flash_lite_lines(proxy_id,client_id) VALUES ('proxy','purchase')")
            managed = SimpleNamespace(balances={}, warm_usage=AsyncMock(), usage=AsyncMock())
            cabinet = SimpleNamespace(db=store, flash_lite=managed)
            server = HubHttpServer(None, TOKEN)
            plan = ('main', 'plan')

            managed.balances[plan] = (now()+60, FlashUsage('plan', 'Flash', 0, 0, 0, 1_000_000_000))
            pending = await server._workspace_proxy_summary(cabinet, MEMBER)
            assert pending == {'state': 'warning', 'text': 'Личные прокси · 1 ГБ ждёт активации'}

            managed.balances[plan] = (now()+60, FlashUsage('plan', 'Flash', 0, 340_000_000, 340_000_000, 1_000_000_000))
            partial = await server._workspace_proxy_summary(cabinet, MEMBER)
            assert partial == {'state': 'warning', 'text': 'Личные прокси · осталось 340 МБ · ждёт активации 1 ГБ'}

            managed.balances[plan] = (now()+60, FlashUsage('plan', 'Flash', 1_000_000_000, 0, 1_000_000_000, 0))
            exhausted = await server._workspace_proxy_summary(cabinet, MEMBER)
            assert exhausted == {'state': 'error', 'text': 'Личные прокси · осталось 0 Б'}

    asyncio.run(run())


def test_parent_dotenv_is_never_loaded(tmp_path):
    parent = tmp_path / 'parent'
    child = parent / 'soft_child'
    parent.mkdir()
    child.mkdir()
    (parent / '.env').write_text('TOKORA_API_KEY=PARENT_POISON_KEY\nTELEGRAM_BOT_TOKEN=999:POISON\n', encoding='utf-8')
    env = {
        **os.environ,
        'PYTHONPATH': str(Path(__file__).resolve().parents[1]),
        'PROXIMA_DISABLE_DOTENV': 'false',
    }
    env.pop('TOKORA_API_KEY', None)
    env.pop('PROXIMA_ENV_FILE', None)
    # Run with CWD in child and import proxima_bot.config; parent/.env must NOT be discovered.
    code = (
        "import os; from proxima_bot.config import tokora_credentials; "
        "url, key = tokora_credentials(); "
        "assert key == '', f'Leaked parent key: {key!r}'"
    )
    proc = subprocess.run([sys.executable, '-c', code], cwd=str(child), env=env, capture_output=True, text=True)
    assert proc.returncode == 0, proc.stdout + '\n' + proc.stderr


def test_hub_http_auth_single_poller_replay_and_sensitive_input_redaction(tmp_path):
    async def run():
        db_path = str(tmp_path / 'hub_server.sqlite3')
        transport = Transport()
        poll_called = False

        async def fail_if_polled(*_a, **_kw):
            nonlocal poll_called
            poll_called = True
            raise AssertionError('Soft must never call getUpdates in hub_mode')

        transport.updates = fail_if_polled
        cfg = Config(
            'fake', '', OWNER, database_path=db_path, dispatch_enabled=False,
            hub_mode=True, hub_host='127.0.0.1', hub_port=0, hub_internal_token=TOKEN,
        )
        store = ExtendedStore(db_path)
        store.register(MEMBER)
        store.grant(MEMBER, 14)
        app = WorkspaceApp(cfg, store, transport, None)
        app.hub_entitled = lambda _: asyncio.sleep(0, result=True)
        processed_updates = []
        orig_handle = app.handle_chat_update

        async def spy_handle(upd):
            processed_updates.append(upd.get('update_id'))
            return await orig_handle(upd)

        app.handle_chat_update = spy_handle
        server = HubHttpServer(app, cfg.hub_internal_token, host='127.0.0.1', port=0)
        port = await server.start()
        base = f'http://127.0.0.1:{port}'
        run_task = asyncio.create_task(app.run())
        try:
            async with aiohttp.ClientSession() as http:
                # 1. /healthz works unauthenticated; /internal/hub/* rejects missing/wrong token
                async with http.get(f'{base}/healthz') as r:
                    assert r.status == 200
                async with http.get(f'{base}/internal/hub/health') as r:
                    assert r.status == 401
                async with http.get(f'{base}/internal/hub/traffic-link-subscriptions') as r:
                    assert r.status == 401
                store.register(MEMBER + 1)
                store.register(MEMBER + 2)
                timestamp = int(time.time())
                store.conn.execute("UPDATE users SET expires_at=? WHERE user_id=?", (timestamp - 30, MEMBER + 1))
                store.conn.execute("UPDATE users SET expires_at=?, blocked=1 WHERE user_id=?", (timestamp + 7200, MEMBER + 2))
                store.conn.commit()
                async with http.get(f'{base}/internal/hub/traffic-link-subscriptions', headers={'X-Hub-Token': TOKEN}) as r:
                    assert r.status == 200
                    subscriptions = (await r.json())['subscriptions']
                    assert subscriptions[str(MEMBER)] > timestamp
                    assert subscriptions[str(MEMBER + 1)] == timestamp - 30
                    assert str(MEMBER + 2) not in subscriptions
                async with http.get(f'{base}/internal/hub/health', headers={'X-Hub-Token': 'wrong'}) as r:
                    assert r.status == 401
                async with http.get(f'{base}/internal/hub/health', headers={'X-Hub-Token': TOKEN}) as r:
                    payload = await r.json()
                    assert r.status == 200 and payload['hub_mode'] is True
                    assert payload['queues'][0]['status'] == 'Выключен в .env'
                cab = app.cabinets['main'].app
                cab.db.set_dispatch_paused(True)
                async with http.get(f'{base}/internal/hub/health', headers={'X-Hub-Token': TOKEN}) as r:
                    assert r.status == 200 and (await r.json())['queues'][0]['status'] == 'На паузе'
                cab.db.set_dispatch_paused(False)

                # 2. Read-only member summary returns active subscription + workspace
                async with http.get(
                    f'{base}/internal/hub/member/{MEMBER}',
                    headers={'X-Hub-Token': TOKEN},
                ) as r:
                    assert r.status == 200
                    summary = await r.json()
                    assert summary['is_active'] is True
                    assert summary['subscription_label'].startswith('до ')
                    assert summary['workspace_label']
                cab.db.grant_proxy_bytes(MEMBER, 340_000_000)
                async with http.get(f'{base}/internal/hub/member/{MEMBER}?view=workspace',
                                    headers={'X-Hub-Token': TOKEN}) as r:
                    assert r.status == 200
                    workspace = await r.json()
                    assert workspace['running_orders'] == workspace['paused_orders'] == 0
                    assert workspace['workspace_proxy']['state'] == 'warning'
                    assert workspace['workspace_proxy']['text'] == 'Кабинет · осталось 340 МБ'
                async with http.get(f'{base}/internal/hub/member/{MEMBER + 2}?view=workspace',
                                    headers={'X-Hub-Token': TOKEN}) as r:
                    assert 'workspace_proxy' not in await r.json()

                # 3. Spoofed / unauthorized update fails closed with 403
                bad_upd = message(100, MEMBER, '/start')
                bad_upd['_hub_access'] = {'tg_id': MEMBER, 'allowed': True, 'soft_access': False, 'is_approved': True, 'is_blocked': False}
                async with http.post(
                    f'{base}/internal/hub/update',
                    headers={'X-Hub-Token': TOKEN},
                    json={'update': bad_upd},
                ) as r:
                    assert r.status == 403

                group_upd = message(105, MEMBER, '/tasks')
                group_upd['message']['chat'] = {'id': -1001234, 'type': 'supergroup'}
                async with http.post(
                    f'{base}/internal/hub/update', headers={'X-Hub-Token': TOKEN},
                    json={'update': group_upd},
                ) as r:
                    assert r.status == 400

                # 4. Valid forwarded update executes once; replay with same update_id is ignored cleanly
                ok_upd = message(101, MEMBER, '/tasks')
                ok_upd['_hub_access'] = {'tg_id': MEMBER, 'allowed': True, 'soft_access': True, 'is_approved': True, 'is_blocked': False}
                async with http.post(
                    f'{base}/internal/hub/update',
                    headers={'X-Hub-Token': TOKEN},
                    json={'update': ok_upd},
                ) as r:
                    assert r.status == 200 and (await r.json()) == {'ok': True, 'duplicate': False}

                for _ in range(30):
                    if 101 in processed_updates:
                        break
                    await asyncio.sleep(0.05)
                assert processed_updates == [101]

                # Even after deletion from telegram_inbox, duplicate update_id 101 must NOT replay
                async with http.post(
                    f'{base}/internal/hub/update',
                    headers={'X-Hub-Token': TOKEN},
                    json={'update': ok_upd},
                ) as r:
                    assert r.status == 200 and (await r.json()) == {'ok': True, 'duplicate': True}
                await asyncio.sleep(0.1)
                assert processed_updates == [101]

                # 5. Action open_home & open_member_profile & suspend_draft
                async with http.post(
                    f'{base}/internal/hub/action',
                    headers={'X-Hub-Token': TOKEN},
                    json={'action': 'open_home', 'tg_id': MEMBER, 'hub_access': ok_upd['_hub_access'], 'profile': {'first_name': 'Mem'}},
                ) as r:
                    assert r.status == 200 and (await r.json())['message_id'] > 0
                from unittest.mock import AsyncMock, patch

                # An uncached home returns promptly. The refresh updates that exact message.
                cache_key = f'user:{MEMBER}'
                cab._home_stats_cache.pop(cache_key, None)
                claim = ok_upd['_hub_access']
                async def action(payload):
                    async with http.post(f'{base}/internal/hub/action', headers={'X-Hub-Token': TOKEN},
                                         json=payload) as response:
                        assert response.status == 200, await response.text()
                        return await response.json()

                with patch.object(cab, 'get_main_menu_data', wraps=cab.get_main_menu_data) as load:
                    opened = await action({'action': 'open_home', 'tg_id': MEMBER, 'hub_access': claim, 'quick': True})
                    assert opened['refresh_pending'] is True
                    load.assert_not_awaited()
                    panel = {'tg_id': MEMBER, 'message_id': opened['message_id'], 'workspace': opened['workspace']}
                    await action({'action': 'prepare_home_refresh', **panel})
                    load.assert_awaited_once_with(MEMBER)
                    before = len(transport.calls)
                    await action({'action': 'apply_home_refresh', **panel})
                    calls = transport.calls[before:]
                    assert [method for method, _ in calls] == ['editMessageText']
                    assert calls[0][1]['message_id'] == opened['message_id']

                await action({'action': 'open_member_access', 'owner_tg_id': OWNER,
                              'target_tg_id': MEMBER, 'return_to': 'adm_wr:42:pg:3'})
                method, payload = transport.calls[-1]
                assert method in ('sendRichMessage', 'editMessageText')
                routes = {button.get('callback_data') for row in payload['reply_markup']['inline_keyboard'] for button in row}
                assert 'hb:hub:worker-access:42:pg:3' in routes
                assert any((cab.tg.registry.callback_route(route) or ('', ''))[1] == f'adm:ae:extend:{MEMBER}:7'
                           for route in routes if route.startswith('wc:'))
                before = len(transport.calls)
                await cab.admin_callback(OWNER, f'adm:ae:limit_daily:{MEMBER}:3')
                draft = cab.db.draft(OWNER)
                await cab.admin_apply(OWNER, draft['data']['nonce'])
                assert cab.db.user(MEMBER)['daily_limit'] == 3
                assert len(transport.calls) > before
                await cab.admin_callback(OWNER, f'adm:uaccess:{MEMBER}')
                assert 'hb:hub:worker-access:42:pg:3' in str(transport.calls[-1][1]['reply_markup'])

                with patch.object(cab, 'show_home', new=AsyncMock()):
                    async with http.post(
                        f'{base}/internal/hub/action', headers={'X-Hub-Token': TOKEN},
                        json={'action': 'open_home', 'tg_id': MEMBER, 'hub_access': ok_upd['_hub_access']},
                    ) as r:
                        assert r.status == 503
                        assert (await r.json())['error'] == 'telegram_delivery_failed'
                async with http.post(
                    f'{base}/internal/hub/action',
                    headers={'X-Hub-Token': TOKEN},
                    json={'action': 'open_member_profile', 'owner_tg_id': OWNER, 'target_tg_id': MEMBER},
                ) as r:
                    assert r.status == 200
                first = transport.calls[-1][1]['reply_markup']['inline_keyboard'][0]
                assert [(b['text'], b['callback_data']) for b in first] == [
                    ('◈ Тип доступа', f'hub:worker-type:{MEMBER}')]
                async with http.post(
                    f'{base}/internal/hub/action',
                    headers={'X-Hub-Token': TOKEN},
                    json={'action': 'open_member_profile', 'owner_tg_id': MEMBER, 'target_tg_id': MEMBER},
                ) as r:
                    assert r.status == 403

            assert not poll_called
        finally:
            run_task.cancel()
            try:
                await run_task
            except asyncio.CancelledError:
                pass
            # Sensitive input redaction: owner Flash/Tokora token is redacted in SQLite payload & stays in RAM private_updates
            secret_val = 'tk_SuperSecretLiveToken123456'
            cred_upd = {
                'update_id': 102,
                'message': {
                    'message_id': 102,
                    'text': f'/key main {secret_val}',
                    'chat': {'type': 'private', 'id': OWNER},
                    'from': {'id': OWNER},
                },
            }
            inbox = UpdateInbox(app)
            inbox.persist_hub_update(cred_upd)
            row = app.db.conn.execute('SELECT payload FROM telegram_inbox WHERE update_id=102').fetchone()
            assert row is not None
            assert secret_val not in row['payload']
            assert 102 in inbox.private_updates
            await server.stop()
            await app.close()
            store.close()

    asyncio.run(run())
