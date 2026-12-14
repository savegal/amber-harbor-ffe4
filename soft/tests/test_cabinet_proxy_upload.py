import asyncio
from contextlib import closing

import pytest

from proxima_bot.proxy_upload import MAX_BYTES, parse_proxy_list
from test_extended import button_callback, new_app
from test_personal_proxy_sales import PersonalProvider


def test_proxy_export_rows_normalize_before_deduplication():
    rows = ['\ufeffhost;port;login;password', '', '# supplier', 'a.example;8080;login;pass',
            'http://login:pass@A.EXAMPLE:8080/', 'socks5://8.8.8.8:1080:me:my@pass',
            'login:pass@a.example:8080', 'localhost:42', '127.0.0.1:8080', 'bad',
            'https://[2606:4700:4700::1111]:443', '8.8.4.4,3128']
    lines, bad, duplicates, received = parse_proxy_list('\r\n'.join(rows), 1000)
    assert lines == ['http://login:pass@a.example:8080', 'socks5://me:my%40pass@8.8.8.8:1080',
                     'https://[2606:4700:4700::1111]:443', 'http://8.8.4.4:3128']
    assert (bad, duplicates, received) == ([8, 9, 10], 2, 9)
    with pytest.raises(ValueError):
        parse_proxy_list('8.8.8.8:1234\n'*1001, 1000)


def message(uid=99):
    return {'message':{'message_id':1, 'chat':{'type':'private','id':uid}, 'from':{'id':uid},
            'document':{'file_name':'list.CSV','file_id':'private-file'}}}


def test_workspace_keeps_direct_file_and_prompted_paste_out_of_inbox_storage():
    from proxima_bot.updates import UpdateInbox
    from test_workspaces import make_app, query

    async def run():
        app = make_app()
        try:
            inbox = UpdateInbox(app)
            workspace = app.registry.selected(99,99)
            route = app.registry.pack_callback(workspace,'px:import')
            assert app.is_personal_proxy_upload_action(route)
            upload = dict(message(),update_id=1)
            click = dict(query(99,2,route),update_id=2)
            paste = dict(message(),update_id=3)
            paste['message'].pop('document')
            paste['message']['text'] = '8.8.8.8;1234;me;private-password'
            inbox.persist([upload, click, paste])
            stored = str([row[0] for row in app.db.conn.execute('SELECT payload FROM telegram_inbox')])
            assert 'private-file' not in stored and 'private-password' not in stored
            assert inbox.private_updates == {1:upload,3:paste}
            await app.handle_chat_update(click)
            assert app.is_personal_proxy_upload_waiting(99)
        finally:
            await app.close()
            app.db.close()
    asyncio.run(run())


@pytest.mark.parametrize('route', [None, 'px:import', 'px:cli'])
def test_owner_can_drop_file_or_open_import_and_confirm_once(route):
    async def run():
        app = new_app()
        app.api = PersonalProvider()
        deleted = []

        async def fetch(file_id, limit):
            assert (file_id, limit) == ('private-file', MAX_BYTES)
            return '8.8.8.8;80;me;secret\nbad\nhttp://me:secret@8.8.8.8:80'.encode('utf-16'), ''

        async def call(method, payload):
            deleted.append((method, payload))

        app.tg.fetch_upload = fetch
        app.tg.call = call
        with closing(app.db):
            if route:
                app.db.save_draft(99,'fetch','videos',{'name':'Мой заказ'})
                await app.callback(99,{'data':route})
                assert 'TXT' in app.tg.out[-1][1]
            await app.handle(message())
            assert not app.api.writes
            assert deleted == [('deleteMessage', {'chat_id':99,'message_id':1})]
            assert 'Проверь строки 2' in app.tg.out[-1][1] and 'Повторов в файле · 1' in app.tg.out[-1][1]
            assert 'secret' not in str(app.db.draft(99)) + str(app.tg.out)
            confirm = button_callback(app,'px:save_import:')
            await app.callback(7,{'data':confirm})
            assert not app.api.writes
            await app.callback(99,{'data':confirm})
            assert 'Добавлено · 1' in app.tg.out[-1][1]
            await app.callback(99,{'data':confirm})
            assert app.api.writes == [('POST','/v1/proxies',{'lines':['http://me:secret@8.8.8.8:80'],'replaceEngine':False})]
            assert app._proxy_preview is None
            if route:
                assert app.db.draft(99)['data']['name']=='Мой заказ'
    asyncio.run(run())


def test_replaced_or_cancelled_file_cannot_be_imported():
    async def run():
        app = new_app()
        app.api = PersonalProvider()
        with closing(app.db):
            await app.callback(99,{'data':'px:import'})
            msg = message()
            msg['message'].pop('document')
            msg['message']['text'] = '8.8.8.8:8080'
            await app.handle(msg)
            first = button_callback(app,'px:save_import:')
            msg['message']['text'] = '8.8.4.4:1234'
            await app.handle(msg)
            second = button_callback(app,'px:save_import:')
            await app.callback(99,{'data':first})
            await app.callback(99,{'data':'proxies'})
            await app.callback(99,{'data':second})
            assert not app.api.writes and app._proxy_preview is None
    asyncio.run(run())
