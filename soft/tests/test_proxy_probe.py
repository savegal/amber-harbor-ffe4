import asyncio
from contextlib import asynccontextmanager, closing
from types import SimpleNamespace

import aiohttp
import pytest

from proxima_bot import proxy_probe, proxy_upload
from proxima_bot.api import ApiError
from proxima_bot.updates import UpdateInbox
from test_cabinet_proxy_upload import message
from test_extended import button_callback, new_app
from test_proxy_console import ProxyApi
from test_workspaces import make_app, query


def test_tokora_409_opens_owner_only_independent_check(monkeypatch):
    class TTOnly(ProxyApi):
        async def call(self, method, path, **kwargs):
            if (method, path) == ('POST', '/v1/proxies/check'):
                raise ApiError('bot_proxies_check_unavailable', 409)
            return await super().call(method, path, **kwargs)

    async def run():
        app = new_app()
        app.api = TTOnly()
        deleted = []

        async def fetch(file_id, limit):
            assert (file_id, limit) == ('private-file', proxy_upload.PROBE_BYTES)
            return b'# export\n8.8.8.8:8080:login:test-password\nbad\n8.8.8.8:8080:login:test-password\n8.8.4.4:8080', ''

        async def call(method, payload):
            deleted.append((method, payload))

        async def probe(rows):
            assert rows == {'http://login:test-password@8.8.8.8:8080': 2, 'http://8.8.4.4:8080': 5}
            return [(True, 'HTTPS работает · 12 мс'), (False, 'Время ожидания истекло')]

        app.tg.fetch_upload = fetch
        app.tg.call = call
        monkeypatch.setattr(proxy_upload, 'probe_proxy_list', probe)
        with closing(app.db):
            await app.callback(99, {'data': 'proxies'})
            assert button_callback(app, 'px:probe')
            await app.callback(99, {'data': button_callback(app, 'px:check')})
            assert 'TT-боте' in app.tg.out[-1][1]
            assert button_callback(app, 'px:probe') == 'px:probe'
            await app.callback(7, {'data': 'px:probe'})
            assert app.db.draft(7) is None
            app.db.save_draft(99, 'fetch', 'videos', {'name': 'Мой заказ'})
            await app.callback(99, {'data': 'px:probe'})
            assert 'TXT или CSV' in app.tg.out[-1][1]
            await app.handle(message())
            assert deleted == [('deleteMessage', {'chat_id': 99, 'message_id': 1})]
            assert not app.api.writes
            assert app.db.draft(99)['data'] == {'name': 'Мой заказ'}
            result = app.tg.out[-1][1]
            assert '1 из 2' in result and 'строках 3' in result and 'Повторы пропущены · 1' in result
            assert 'Строка 2 · HTTPS работает' in result and 'Строка 5 · Время ожидания' in result
            assert 'test-password' not in repr(app.tg.out)

    asyncio.run(run())


def test_workspace_keeps_probe_document_reference_out_of_plaintext_inbox():
    async def run():
        app = make_app()
        try:
            inbox = UpdateInbox(app)
            route = app.registry.pack_callback(app.registry.selected(99, 99), 'px:probe')
            click = dict(query(99, 1, route), update_id=1)
            upload = dict(message(), update_id=2)
            inbox.persist([click, upload])
            stored = str([row[0] for row in app.db.conn.execute('SELECT payload FROM telegram_inbox')])
            assert 'private-file' not in stored and '"_personal_proxy_input_lost": true' in stored
            assert inbox.private_updates == {2: upload}
            await app.handle_chat_update(click)
            assert app.is_personal_proxy_upload_waiting(99)
        finally:
            await app.close()
            app.db.close()

    asyncio.run(run())


@pytest.mark.parametrize('status', [204, 302])
def test_probe_auth_is_sent_to_proxy_and_only_expected_http_response_succeeds(status):
    @asynccontextmanager
    async def get(url, *, proxy, proxy_headers, allow_redirects):
        assert url == proxy_probe.PROBE_TARGET
        assert str(proxy) == 'https://proxy.example:8443' and proxy.user is None
        assert proxy_headers == {'Proxy-Authorization': aiohttp.encode_basic_auth('me', 'a@b')}
        assert not allow_redirects
        yield SimpleNamespace(status=status)

    async def run():
        ok, detail = await proxy_probe.probe_proxy(SimpleNamespace(get=get), None, 'https://me:a%40b@proxy.example:8443')
        if status == 204:
            assert ok and detail.startswith('HTTPS работает')
        else:
            assert not ok and detail == 'Контрольный запрос · HTTP 302'

    asyncio.run(run())


def test_probe_rejects_private_dns_targets_for_all_proxy_protocols(monkeypatch):
    async def resolve(self, host, *_, **__):
        assert host == 'proxy.example'
        return [{'host': '8.8.8.8'}, {'host': '127.0.0.1'}]

    monkeypatch.setattr(proxy_probe.ThreadedResolver, 'resolve', resolve)
    results = asyncio.run(proxy_probe.probe_proxy_list([
        'http://proxy.example:8080', 'http://169.254.169.254:80', 'socks5://proxy.example:1080',
    ]))
    assert results == [(False, 'Нужен публичный IP-адрес')] * 3


def test_socks5_checker_negotiates_authentication_and_reports_rejection(monkeypatch):
    # The fixture is a local SOCKS server that deliberately refuses test credentials.
    monkeypatch.setattr(proxy_probe, 'require_public_proxy_ip', lambda host: None)

    async def run():
        received = []

        async def reject_auth(reader, writer):
            try:
                version, count = await reader.readexactly(2)
                received.append((version, await reader.readexactly(count)))
                writer.write(b'\x05\x02')
                auth_version, login_size = await reader.readexactly(2)
                login = await reader.readexactly(login_size)
                password_size, = await reader.readexactly(1)
                received.append((auth_version, login, await reader.readexactly(password_size)))
                writer.write(b'\x01\x01')
                await writer.drain()
            finally:
                writer.close()
                await writer.wait_closed()

        async with await asyncio.start_server(reject_auth, '127.0.0.1', 0) as server:
            port = server.sockets[0].getsockname()[1]
            results = await proxy_probe.probe_proxy_list([f'socks5://me:test@127.0.0.1:{port}'])
        assert received[0][0] == 5 and 2 in received[0][1]
        assert received[1] == (1, b'me', b'test')
        assert results == [(False, 'SOCKS5 отклонил подключение или авторизацию')]

    asyncio.run(run())
