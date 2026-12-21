"""Regression tests with synthetic records only. No external HTTP requests."""
import asyncio
import json
from contextlib import closing

import aiohttp
import pytest

from proxima_bot.api import ApiError, Tokora
from proxima_bot.db import Store
from proxima_bot.imports import import_and_assign, read_import_inventory
from test_extended import new_app


def entries(count):
    return [{'cookies': [{'name': 'example', 'value': str(i)}]} for i in range(1, count + 1)]


class Inventory:
    def __init__(self, pages=(), *, fail_at=None):
        self.pages = list(pages)
        self.fail_at = fail_at
        self.posts = []
        self.reads = []
        self.items = []

    async def call(self, method, path, **kwargs):
        if method == 'GET':
            assert path == '/v1/accounts' and 'payload' not in kwargs
            self.reads.append(kwargs['params'])
            if self.pages:
                result = self.pages.pop(0)
                if isinstance(result, Exception):
                    raise result
                return result
            return {'accounts': self.items.copy(), 'total': len(self.items)}
        assert kwargs['retries'] == 0 and method == 'POST'
        n = int(kwargs['payload']['cookies'][0]['value'])
        if path == '/v1/accounts/import/check':
            return {'exists': False, 'accountId': None, 'uid': str(n), 'hidden': False}
        assert path == '/v1/accounts/import'
        self.posts.append(n)
        if n == self.fail_at:
            raise ApiError('connection_unavailable')
        item = {'accountId': f'id{n}', 'folderId': kwargs['payload'].get('folderId')}
        self.items.append(item)
        return {'account': item, 'ready': True, 'created': True}


EMPTY = {'accounts': [], 'total': 0}


@pytest.mark.parametrize('failure', [25, 32])
def test_history_can_compare_old_receipts_with_empty_cabinet_without_reupload(failure):
    async def run():
        app = new_app()
        api = Inventory(fail_at=failure)
        app.api = api
        try:
            ui = app.account_imports
            await ui.launch(99, 7, entries(199))
            await ui.task
            job = ui.get_job(99, target_id=7)
            summary = job['summary']
            assert summary['attempted'] == 32 and summary['assigned'] == 31
            assert summary['uncertain'] == 1 and not summary['rejected']
            assert len(api.reads) == 4
            iid = job['import_id']
            assert 'acctimp:audit:' + iid in str(ui.render(99, job)[2])
            await ui.send_unprocessed(99, iid)
            assert list(map(int, app.tg.documents[-1][1].splitlines())) == list(range(33, 200))
            old = app.db.account_ids(7)
            api.pages.append(EMPTY)
            await app.callback(7, {'data': 'acctimp:audit:' + iid})
            assert len(api.reads) == 4
            await app.callback(99, {'data': 'acctimp:audit:' + iid})
            message = app.tg.out[-1][1]
            assert 'Всего в Tokora</td><td>0' in message
            assert 'Не найдено в списке</td><td>31' in message
            assert f'Без ID · номера записей</td><td>{failure}' in message
            assert old == app.db.account_ids(7) and job == ui.get_job(99, import_id=iid)
            assert api.posts == list(range(1, 33)) and len(api.reads) == 5
            api.pages.append(ApiError('connection_unavailable'))
            await ui.audit_import(99, iid)
            assert 'неизвестно' in app.tg.out[-1][1] and not ui.auditing
        finally:
            await app.account_imports.close()
            app.db.close()
    asyncio.run(run())


@pytest.mark.parametrize('pages,code', [
    ([EMPTY, EMPTY], 'import_not_visible'),
    ([ApiError('connection_unavailable')] * 2, 'connection_unavailable'),
    ([ApiError('rate_limited', 429, 600)], 'rate_limited'),
    ([{'accounts': [], 'total': 1}], 'invalid_inventory'),
    ([{'accounts': [{'accountId': 'id1', 'folderId': 'ab00ff00'}], 'total': 1}], 'import_folder_mismatch'),
])
def test_invisible_or_unverified_receipts_are_never_assigned(monkeypatch, pages, code):
    async def run():
        async def skip_delay(_):
            pass
        monkeypatch.setattr(asyncio, 'sleep', skip_delay)
        api = Inventory(pages)
        journal = {}
        with closing(Store(':memory:')) as db:
            data = [{**e, 'folderId': '1234abcd'} for e in entries(2)]
            summary = await import_and_assign(api, db, 7, data, self_service=True,
                on_entry=lambda n, state, detail: journal.update({n: (state, detail)}))
            assert not db.account_ids(7) and not summary.created
            assert summary.uncertain == summary.attempted == 1 and api.posts == [1]
            assert summary.diagnostic['code'] == code
            assert journal[1][0] == 'uncertain' and journal[1][1]['receipt_id'] == 'id1'
            assert 'cookies' not in json.dumps(journal)
    asyncio.run(run())


@pytest.mark.parametrize('first', [EMPTY, ApiError('connection_unavailable')])
def test_transient_list_lag_retries_only_get(monkeypatch, first):
    async def run():
        async def skip_delay(_):
            pass
        monkeypatch.setattr(asyncio, 'sleep', skip_delay)
        api = Inventory([first])
        with closing(Store(':memory:')) as db:
            summary = await import_and_assign(api, db, 7, entries(8), concurrency=8)
            assert summary.assigned == 8 and summary.uncertain == 0
            assert api.posts == list(range(1, 9)) and len(api.reads) == 2
    asyncio.run(run())


def test_failed_preflight_keeps_all_unsent():
    async def run():
        class Offline:
            async def call(self, method, path, **kwargs):
                assert path.endswith('/check')
                raise ApiError('connection_unavailable')
        with closing(Store(':memory:')) as db:
            summary = await import_and_assign(Offline(), db, 7, entries(9), concurrency=8)
            assert summary.stopped and not (summary.rejected or summary.attempted or summary.uncertain)
    asyncio.run(run())


def test_inventory_scans_multiple_pages_and_rejects_unstable_results():
    async def run():
        page = {'accounts': [{'accountId': 'a'}], 'total': 2}
        last = {'accounts': [{'accountId': 'b'}], 'total': 2}
        api = Inventory([page, last])
        found, count = await read_import_inventory(api, {'b'})
        assert set(found) == {'b'} and count == 2
        assert [p['offset'] for p in api.reads] == [0, 1]
        for invalid in (page, dict(last, total=3), {'accounts': [], 'total': True}):
            with pytest.raises(ApiError):
                await read_import_inventory(Inventory([page, invalid]), {'b'})
    asyncio.run(run())


@pytest.mark.parametrize('failure,label', [(TimeoutError, 'время ожидания'),
                                           (aiohttp.ServerDisconnectedError, 'разорвал')])
def test_transport_diagnostics_hide_exception_text(failure, label, caplog):
    class Offline:
        def request(self, *args, **kwargs):
            raise failure('sensitive-data')
    api = Tokora(Offline(), 'https://example.invalid', 'private-key')
    with pytest.raises(ApiError) as error:
        asyncio.run(api.call('POST', '/v1/accounts/import'))
    assert error.value.code == 'connection_unavailable' and label in error.value.provider_message
    for secret in ('sensitive-data', 'private-key'):
        assert secret not in error.value.provider_message + caplog.text


def test_audit_legacy_report_without_saved_ids_is_inconclusive():
    async def run():
        app = new_app()
        try:
            app.api = Inventory([EMPTY])
            iid = '123456abcdef'
            summary = {'total': 2, 'assigned': 1, 'uncertain': 1}
            app.db.create_account_import(iid, 99, 7, summary)
            app.db.save_account_import(iid, 'finished', summary)
            await app.account_imports.audit_import(99, iid)
            message = app.tg.out[-1][1]
            assert 'Без сохранённого ID</td><td>2' in message and 'Список подтверждён' not in message
        finally:
            app.db.close()
    asyncio.run(run())


def test_mixed_visibility_does_not_grant_missing_account_or_replay_it(monkeypatch):
    async def run():
        async def skip_delay(_):
            pass
        monkeypatch.setattr(asyncio, 'sleep', skip_delay)
        page = {'accounts': [{'accountId': 'id1'}, {'accountId': 'id3'}], 'total': 2}
        api = Inventory([page, page])
        with closing(Store(':memory:')) as db:
            summary = await import_and_assign(api, db, 7, entries(5), concurrency=3)
            assert db.account_ids(7) == ['id1', 'id3']
            assert summary.uncertain == 1 and summary.created == 2
            assert api.posts == [1, 2, 3] and len(api.reads) == 2
    asyncio.run(run())


@pytest.mark.parametrize('configured,expected', [(25, 90), (120, 120)])
def test_import_http_timeout_applies_only_to_write(configured, expected):
    from test_transport_and_routes import Session

    async def run():
        client = Session([(200, {})] * 4)
        api = Tokora(client, 'https://example.invalid', 'test', timeout=configured)
        for method, path in [('POST', '/v1/accounts/import'), ('POST', '/v1/accounts/import/check'),
                             ('GET', '/v1/accounts'), ('POST', '/v1/tasks')]:
            await api.call(method, path)
        budgets = [kw['timeout'] for _, _, kw in client.history]
        assert [b.total for b in budgets] == [expected, configured, configured, configured]
        assert budgets[0].connect == configured
    asyncio.run(run())


class SlowInventory(Inventory):
    def __init__(self, timeouts, *, connect=False, unknown=False):
        super().__init__()
        self.timeouts = timeouts
        self.connect = connect
        self.unknown = unknown

    async def call(self, method, path, **kwargs):
        if path == '/v1/accounts/import/check':
            result = await super().call(method, path, **kwargs)
            if self.unknown:
                result['uid'] = None
            return result
        if path == '/v1/accounts/import':
            n = int(kwargs['payload']['cookies'][0]['value'])
            if n in self.timeouts:
                class Delayed:
                    def request(inner, *args, **opts):
                        self.posts.append(n)
                        if self.connect:
                            raise aiohttp.ConnectionTimeoutError()
                        raise TimeoutError()
                api = Tokora(Delayed(), 'https://example.invalid', 'test')
                return await api.call(method, path, retries=2)
        return await super().call(method, path, **kwargs)


@pytest.mark.parametrize('n', [33, 40])
def test_one_slow_response_does_not_drop_unrelated_rows(n):
    async def run():
        api = SlowInventory({n})
        app = new_app()
        app.api = api
        try:
            ui = app.account_imports
            await ui.launch(99, 7, entries(199))
            await ui.task
            job = ui.get_job(99, target_id=7)
            summary = job['summary']
            assert summary['attempted'] == 199 and summary['assigned'] == 198
            assert summary['uncertain'] == 1 and summary['isolated_timeout'] == n
            assert not summary['stopped'] and api.posts == list(range(1, 200))
            assert '90 с' in summary['diagnostic']['message']
            assert f'№{n}' in ui.render(99, job)[1]
            assert app.db.account_assignee(f'id{n}') is None
            await ui.send_details(99, job['import_id'], issues_only=True)
            assert f'{n}. Требуется сверка' in app.tg.documents[-1][1].decode('utf-8-sig')
        finally:
            await app.account_imports.close()
            app.db.close()
    asyncio.run(run())


@pytest.mark.parametrize('timeouts,connect,unknown,end', [
    ({3, 10}, False, False, 10), ({3, 7}, False, False, 8),
    ({3}, True, False, 8), ({3}, False, True, 8),
])
def test_repeated_or_unidentified_failure_stops_safely(timeouts, connect, unknown, end):
    async def run():
        api = SlowInventory(timeouts, connect=connect, unknown=unknown)
        with closing(Store(':memory:')) as db:
            summary = await import_and_assign(api, db, 7, entries(20), concurrency=8)
            assert summary.stopped and summary.attempted == end
            assert summary.uncertain == len(timeouts) and api.posts == list(range(1, end+1))
            if connect:
                assert '25 с' in summary.diagnostic['message']
    asyncio.run(run())


def test_timeout_never_replays_same_record_or_same_prechecked_identity():
    async def run():
        class Repeated(SlowInventory):
            async def call(self, method, path, **kwargs):
                result = await super().call(method, path, **kwargs)
                if path.endswith('/check') and result['uid'] == '10':
                    result['uid'] = '3'
                return result
        api = Repeated({3})
        items = entries(11)
        items[8] = items[2]
        with closing(Store(':memory:')) as db:
            summary = await import_and_assign(api, db, 7, items, concurrency=8)
            assert api.posts == [1, 2, 3, 4, 5, 6, 7, 8, 11]
            assert summary.duplicates == 2 and summary.uncertain == 1 and summary.assigned == 8
    asyncio.run(run())
