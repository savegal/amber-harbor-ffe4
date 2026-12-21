import asyncio
import io
import json
import sys
from contextlib import closing
from zipfile import ZipFile

import pytest

from import_inventory_fake import with_inventory

from proxima_bot.api import ApiError
from proxima_bot.db import Store
from proxima_bot.imports import import_and_assign, parse_account_file
from proxima_bot.manage import main


def account(value):
    return {'cookies': [{'name': 'sessionid', 'value': value}]}


def test_zip_keeps_account_boundaries_in_json_and_txt():
    stream = io.BytesIO()
    with ZipFile(stream, 'w') as archive:
        archive.writestr('accounts.json', json.dumps({'accounts': [account('one'), account('two')]}))
        archive.writestr('headers.txt', 'Cookie: sessionid=three; test=value\nsessionid=four\n')
        archive.writestr('netscape.txt', '# Netscape HTTP Cookie File\n'
                         '#HttpOnly_.tiktok.com\tTRUE\t/\tTRUE\t0\tsessionid\tfive\n'
                         '.tiktok.com\tTRUE\t/\tFALSE\t0\tother\t\n')
    parsed = parse_account_file(stream.getvalue(), '.zip')
    assert [entry['cookies'][0]['value'] for entry in parsed] == ['one', 'two', 'three', 'four', 'five']
    assert parsed[-1]['cookies'][0]['httpOnly'] is True
    assert parsed[-1]['cookies'][1]['value'] == ''


def test_plain_json_cookie_array_is_one_account():
    cookies = [{'name': 'sessionid', 'value': 'one', 'expirationDate': 1800000000.5},
               {'name': 'other', 'value': 'two'}]
    parsed = parse_account_file(json.dumps(cookies).encode(), '.json')
    assert len(parsed) == 1 and len(parsed[0]['cookies']) == 2
    assert parsed[0]['cookies'][0]['expirationDate'] == 1800000000


def test_malformed_file_is_rejected_before_any_import():
    with pytest.raises(ValueError, match='№2'):
        parse_account_file(json.dumps({'accounts': [account('ok'), {'cookies': []}]}).encode(), '.json')
    with pytest.raises(ValueError, match='Netscape'):
        parse_account_file(b'.tiktok.com\tTRUE\t/\tTRUE\tbad\tsessionid\tvalue', '.txt')


def test_assignment_only_uses_verified_ids_and_never_transfers_other_users_accounts():
    async def run():
        imported=[]

        class API:
            @with_inventory
            async def call(self, method, path, *, payload, retries, background):
                assert method=='POST' and retries==0
                assert background
                value = payload['cookies'][0]['value']
                if path=='/v1/accounts/import/check':
                    if value=='unknown':
                        return {'exists':None,'accountId':None,'uid':None,'hidden':False}
                    exists=value=='other' or value in imported
                    return {'exists':exists,'accountId':value if exists else None,'uid':'123','hidden':False}
                assert path=='/v1/accounts/import'
                imported.append(value)
                if value == 'invalid':
                    raise ApiError('invalid_cookies', 400)
                if value == 'missing-id':
                    return {'account': {}}
                return {'account': {'accountId': value}, 'created': True, 'ready': value != 'waiting'}

        db = Store(':memory:')
        db.assign(8, 'other')
        try:
            summary = await import_and_assign(API(), db, 7, [
                account(value) for value in ('ok', 'ok', 'waiting', 'other', 'invalid', 'missing-id', 'unknown')
            ])
            assert (summary.total, summary.assigned, summary.pending, summary.duplicates,
                    summary.conflicts, summary.rejected, summary.unverified,summary.uncertain) == (7, 2, 1, 1, 1, 1, 0, 1)
            assert 'Для сверки' in summary.stopped
            assert imported==['ok','waiting','invalid','missing-id']
            assert db.account_ids(7) == ['ok', 'waiting']
            assert db.account_ids(8) == ['other']
        finally:
            db.close()

    asyncio.run(run())


def test_rate_limit_waits_and_retries_only_the_throttled_record(monkeypatch):
    async def run():
        calls = []
        sleeps = []

        class API:
            @with_inventory
            async def call(self, method, path, *, payload, retries, background):
                value = payload['cookies'][0]['value']
                calls.append((path,value))
                if len(calls)==1:
                    raise ApiError('rate_limited', 429, 3)
                if value == 'second':
                    raise ApiError('api_key_invalid', 401)
                if path=='/v1/accounts/import/check':
                    return {'exists':False,'accountId':None,'uid':'123','hidden':False}
                return {'account': {'accountId': value}, 'created': True, 'ready': True}

        async def sleep(delay):
            sleeps.append(delay)

        monkeypatch.setattr('proxima_bot.imports.asyncio.sleep', sleep)
        db = Store(':memory:')
        try:
            summary = await import_and_assign(API(), db, 7, [account(v) for v in ('first', 'second', 'third')])
            assert sleeps == [3] and calls == [('/v1/accounts/import/check','first'),('/v1/accounts/import/check','first'),
                                               ('/v1/accounts/import','first'),('/v1/accounts/import/check','second')]
            assert 'Обратись к владельцу' in summary.stopped and summary.attempted == 2
            assert summary.diagnostic['status']==401
            assert db.account_ids(7) == ['first']
        finally:
            db.close()

    asyncio.run(run())


def test_two_hundred_member_accounts_survive_long_and_generic_rate_limits(monkeypatch):
    async def run():
        check_attempts={}
        written=set()
        delays=[]
        progress=[]
        class API:
            @with_inventory
            async def call(self,method,path,*,payload,retries,background):
                identifier=payload['cookies'][0]['value']
                if path=='/v1/accounts/import/check':
                    check_attempts[identifier]=check_attempts.get(identifier,0)+1
                    if check_attempts[identifier]==1 and identifier in ('1','120'):
                        if identifier=='1':
                            raise ApiError('upstream_error',429,3,from_provider=True)
                        raise ApiError('rate_limited',429,75,from_provider=True)
                    return {'exists':False,'accountId':None,'uid':identifier,'hidden':False}
                assert identifier not in written
                written.add(identifier)
                return {'account':{'accountId':'account_'+identifier,'folderId':'01234567'},
                        'created':True,'ready':True}
        async def sleep(delay):
            delays.append(delay)
        monkeypatch.setattr('proxima_bot.imports.asyncio.sleep',sleep)
        with closing(Store(':memory:')) as db:
            data=[{**account(str(i)),'folderId':'01234567'} for i in range(1,201)]
            result=await import_and_assign(API(),db,7,data,self_service=True,concurrency=8,
                on_progress=lambda summary:progress.append(summary.retry_at))
            assert result.total==result.assigned==result.attempted==len(written)==200
            assert result.retry_at==0 and not result.rejected and not result.unverified
            assert delays==[30,75] and len([stamp for stamp in progress if stamp])==2
    asyncio.run(run())


def test_long_provider_throttle_keeps_unwritten_accounts_unprocessed():
    async def run():
        class API:
            @with_inventory
            async def call(self,method,path,*,payload,retries,background):
                if path=='/v1/accounts/import/check':
                    return {'exists':False,'accountId':None,'uid':'123','hidden':False}
                raise ApiError('rate_limited',429,301,from_provider=True)
        entries=[]
        with closing(Store(':memory:')) as db:
            result=await import_and_assign(API(),db,7,[account('123'),account('456')],self_service=True,
                on_entry=lambda number,outcome,_:entries.append((number,outcome)))
            assert result.total==2 and result.attempted==result.rejected==result.assigned==0
            assert entries==[(1,'unprocessed')]
            assert 'ограничил число запросов' in result.stopped
    asyncio.run(run())


@pytest.mark.parametrize('case',['old_account','wrong_pool','revoked_during_request'])
def test_member_import_requires_confirmed_new_account_in_owned_pool(case):
    async def run():
        allowed=True
        folder='1234abcd'
        class API:
            @with_inventory
            async def call(self,method,path,**kwargs):
                nonlocal allowed
                if path=='/v1/accounts/import/check':
                    return {'exists':False,'accountId':None,'uid':'123','hidden':False}
                if method=='GET':
                    assert path=='/v1/accounts/remote-new'
                    return {'accountId':'remote-new','folderId':'ab01ff23'}
                if case=='revoked_during_request':
                    allowed=False
                value={'accountId':'remote-new'}
                value['folderId']='ab01ff23' if case=='wrong_pool' else folder
                return {'created':case!='old_account','ready':True,'account':value}
        db=Store(':memory:')
        try:
            summary=await import_and_assign(API(),db,7,[{**account('one'),'folderId':folder}],
                                            self_service=True,allowed=lambda:allowed)
            assert 'Для сверки' in summary.stopped
            assert summary.diagnostic['code']==('import_not_visible' if case=='wrong_pool' else 'import_write_unconfirmed')
            assert not db.account_ids(7)
        finally:
            db.close()
    asyncio.run(run())


def test_cli_assigns_all_valid_accounts_from_one_file(monkeypatch, tmp_path, capsys):
    source = tmp_path / 'accounts.txt'
    source.write_text('sessionid=first\nsessionid=second\n', encoding='utf-8')
    database = tmp_path / 'bot.sqlite3'

    class API:
        def __init__(self, *args):
            pass

        @with_inventory
        async def call(self, method, path, *, payload=None, retries, background=False, params=None):
            if method=='GET' and path=='/v1/tasks':
                return {'items':[]}
            if method=='GET' and path=='/v1/accounts/check':
                return {'state':'idle'}
            if path=='/v1/accounts/import/check':
                return {'exists':False,'accountId':None,'uid':'123','hidden':False}
            return {'account': {'accountId': payload['cookies'][0]['value']}, 'created': True, 'ready': True}

    monkeypatch.setattr('proxima_bot.manage.Tokora', API)
    monkeypatch.setattr('proxima_bot.manage.tokora_credentials', lambda: ('https://example.invalid', 'test'))
    monkeypatch.setenv('DATABASE_PATH', str(database))
    monkeypatch.setattr(sys, 'argv', ['manage', 'import-accounts-file', str(source), '--user-id', '7'])
    asyncio.run(main())
    db = Store(str(database))
    try:
        assert db.account_ids(7) == ['first', 'second']
        output = capsys.readouterr().out
        assert 'Закреплено за участником: 2.' in output and 'sessionid' not in output
    finally:
        db.close()


def test_concurrent_wave_import_overlaps_writes_and_shares_rate_limit_backoff(monkeypatch):
    async def run():
        in_flight = 0
        max_in_flight = 0
        sleeps = []
        throttled_once = False
        import_calls = []
        check_calls = []

        class API:
            @with_inventory
            async def call(self, method, path, *, payload=None, retries=0, background=False):
                nonlocal in_flight, max_in_flight, throttled_once
                value = payload['cookies'][0]['value']
                if path == '/v1/accounts/import/check':
                    check_calls.append(value)
                    return {'exists': value == 'other', 'accountId': 'acc_other' if value == 'other' else None, 'uid': 'uid_' + value, 'hidden': False}
                assert path == '/v1/accounts/import'
                import_calls.append(value)
                if not throttled_once and value == 'a1':
                    throttled_once = True
                    await asyncio.sleep(0)
                    raise ApiError('rate_limited', 429, 2)
                in_flight += 1
                max_in_flight = max(max_in_flight, in_flight)
                try:
                    await asyncio.sleep(0.02)
                    return {'account': {'accountId': 'acc_' + value}, 'created': True, 'ready': True}
                finally:
                    in_flight -= 1

        real_sleep = asyncio.sleep

        async def tracked_sleep(delay):
            if delay >= 1:
                sleeps.append(delay)
                return
            await real_sleep(delay)

        monkeypatch.setattr('proxima_bot.imports.asyncio.sleep', tracked_sleep)
        db = Store(':memory:')
        db.assign(8, 'acc_other')
        try:
            entries = [account(v) for v in ('a1', 'a2', 'a3', 'a3', 'other', 'a4')]
            summary = await import_and_assign(API(), db, 7, entries, concurrency=5)
            assert max_in_flight >= 3
            assert sleeps == [2]
            assert (summary.total, summary.assigned, summary.duplicates, summary.conflicts) == (6, 4, 1, 1)
            assert db.account_ids(7) == ['acc_a1', 'acc_a2', 'acc_a3', 'acc_a4']
            # Intra-wave duplicate 'a3' and conflicting 'other' never even hit POST /v1/accounts/import.
            assert sorted(import_calls) == ['a1', 'a1', 'a2', 'a3', 'a4']
            assert sorted(check_calls) == ['a1', 'a2', 'a3', 'a4', 'other']
        finally:
            db.close()

    asyncio.run(run())


def test_member_import_skips_already_checked_duplicates_but_checks_distinct_cookie_scopes():
    async def run():
        checks = []
        folder = 'abcd1234'
        first = {'cookies': [{'name':'sessionid','value':'same','domain':'.tiktok.com'}],'folderId':folder}
        other = {'cookies': [{'name':'sessionid','value':'same','domain':'www.tiktok.com'}],'folderId':folder}

        class API:
            @with_inventory
            async def call(self,method,path,*,payload,**kwargs):
                domain=payload['cookies'][0]['domain']
                if path.endswith('/check'):
                    checks.append(domain)
                    return {'exists':False,'accountId':None,'uid':'123' if domain.startswith('.') else '124','hidden':False}
                aid='first' if domain.startswith('.') else 'other'
                return {'account':{'accountId':aid,'folderId':folder},'created':True,'ready':True}

        db=Store(':memory:')
        try:
            summary=await import_and_assign(API(),db,7,[first,first,first,other],concurrency=2,self_service=True)
            assert checks==['.tiktok.com','www.tiktok.com']
            assert (summary.assigned,summary.duplicates)==(2,2)
            assert db.account_ids(7)==['first','other']
        finally:
            db.close()

    asyncio.run(run())


def test_import_records_all_already_confirmed_writes_when_one_result_is_uncertain():
    async def run():
        entries=[]
        class API:
            @with_inventory
            async def call(self,method,path,*,payload,**kwargs):
                value=payload['cookies'][0]['value']
                if path.endswith('/check'):
                    return {'exists':False,'accountId':None}
                if value=='bad':raise ApiError('connection_unavailable',503)
                return {'account':{'accountId':value},'created':True,'ready':True}
        db=Store(':memory:')
        try:
            summary=await import_and_assign(API(),db,7,[account(x) for x in ('bad','ok1','ok2','later')],
                concurrency=3,on_entry=lambda n,state,_:entries.append((n,state)))
            assert summary.stopped and summary.attempted==3 and summary.assigned==2
            assert entries==[(1,'uncertain'),(2,'assigned'),(3,'assigned')]
            assert db.account_ids(7)==['ok1','ok2']
        finally:db.close()
    asyncio.run(run())


def test_owner_import_without_other_assignees_skips_precheck_and_still_deduplicates():
    async def run():
        paths = []

        class API:
            @with_inventory
            async def call(self, method, path, *, payload=None, retries=0, background=False):
                paths.append(path)
                assert path == '/v1/accounts/import'
                value = payload['cookies'][0]['value']
                return {'account': {'accountId': 'own_' + value}, 'created': True, 'ready': True}

        db = Store(':memory:')
        db.owner_id = 99
        try:
            summary = await import_and_assign(API(), db, 99, [account('one'), account('two'), account('one')], concurrency=5)
            assert paths == ['/v1/accounts/import', '/v1/accounts/import']
            assert (summary.assigned, summary.duplicates) == (2, 1)
            assert db.account_ids(99) == ['own_one', 'own_two']
        finally:
            db.close()

    asyncio.run(run())
