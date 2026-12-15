import asyncio
from contextlib import suppress
import json
import sqlite3
from types import SimpleNamespace
from unittest.mock import AsyncMock

from cryptography.fernet import Fernet
import pytest

from proxima_bot.advanced_db import ExtendedStore
from proxima_bot.bot import BotApp
from proxima_bot.config import Config
from proxima_bot.updates import UpdateInbox


class TelegramStub:
    def __init__(self):
        self.incoming = asyncio.Queue()

    async def updates(self, offset):
        return await self.incoming.get()


def app_for(db):
    return BotApp(Config('fake', 'fake', 99), db, TelegramStub(), object())


def message(update_id, uid=7):
    return {'update_id': update_id, 'message': {'chat': {'type': 'private'}, 'from': {'id': uid}, 'text': '/start'}}


def test_updates_are_ordered_per_actor_without_blocking_other_actors():
    async def run():
        db = ExtendedStore(':memory:')
        app = app_for(db)
        inbox = UpdateInbox(app)
        first_started = asyncio.Event()
        release_first = asyncio.Event()
        other_processed = asyncio.Event()
        next_processed = asyncio.Event()

        async def handle(update):
            if update['update_id'] == 10:
                first_started.set()
                await release_first.wait()
            elif update['update_id'] == 11:
                next_processed.set()
            else:
                other_processed.set()

        app.handle_chat_update = handle
        app.tg.incoming.put_nowait([message(10), message(11), message(12, 8)])
        runner = asyncio.create_task(inbox.run())
        try:
            await asyncio.wait_for(first_started.wait(), timeout=2)
            await asyncio.wait_for(other_processed.wait(), timeout=2)
            assert not next_processed.is_set()
            assert db.get_offset() == 13
            release_first.set()
            await asyncio.wait_for(next_processed.wait(), timeout=2)
        finally:
            runner.cancel()
            with suppress(asyncio.CancelledError):
                await runner
            db.close()

    asyncio.run(run())


def test_intake_and_offset_rollback_together(monkeypatch):
    db = ExtendedStore(':memory:')
    try:
        db.update_offset(11)
        inbox = UpdateInbox(app_for(db))

        def fail_offset(value):
            raise sqlite3.OperationalError('simulated offset write failure')

        monkeypatch.setattr(db, 'update_offset', fail_offset)
        with pytest.raises(sqlite3.OperationalError):
            inbox.persist([message(11)])
        assert db.get_offset() == 11
        assert inbox.ready(1) == []
    finally:
        db.close()


def test_unstarted_chat_update_survives_restart(tmp_path):
    db = ExtendedStore(str(tmp_path / 'bot.db'))
    inbox = UpdateInbox(app_for(db))
    inbox.persist([message(10), message(11)])
    db.conn.execute('UPDATE telegram_inbox SET started=1 WHERE update_id=10')
    db.close()

    db = ExtendedStore(str(tmp_path / 'bot.db'))
    try:
        inbox = UpdateInbox(app_for(db))
        interrupted, = inbox.ready(2)
        assert interrupted['update_id'] == 10
        assert json.loads(interrupted['payload']) == {'_interrupted_chat_action': True}
        inbox.conn.execute('DELETE FROM telegram_inbox WHERE update_id=10')
        assert [row['update_id'] for row in inbox.ready(2)] == [11]
        assert db.get_offset() == 12
    finally:
        db.close()


def test_proxy_credentials_and_file_ids_are_memory_only_even_when_prompt_is_queued():
    db=ExtendedStore(':memory:')
    try:
        app=app_for(db)
        app.is_personal_proxy_upload_action=lambda data:data=='routed-upload'
        inbox=UpdateInbox(app)
        actors={7:{'id':7},8:{'id':8}}
        click={'update_id':21,'callback_query':{'from':actors[7],'data':'routed-upload'}}
        file={'update_id':22,'message':{'message_id':1,'chat':{'type':'private','id':7},'from':actors[7],
              'document':{'file_id':'secret-file-id','file_name':'my-proxies.txt'}}}
        paste={'update_id':23,'message':{'message_id':2,'chat':{'type':'private','id':8},'from':actors[8],
               'text':'socks5://sample-user:sample-password@8.8.8.8:9000'}}
        inbox.persist([file,click,paste])
        rows={r['update_id']:r['payload'] for r in db.conn.execute('SELECT update_id,payload FROM telegram_inbox')}
        assert 'secret-file-id' not in rows[22] and 'sample-password' not in rows[23]
        assert all(json.loads(rows[n])['_personal_proxy_input_lost'] is True for n in (22,23))
        assert inbox.private_updates=={22:file,23:paste}
    finally:
        db.close()


@pytest.mark.parametrize('kind', ['video', 'animation', 'document'])
def test_queued_cover_media_keeps_its_file_reference_across_restart(tmp_path, kind):
    path = str(tmp_path / 'media.db')
    media = {'file_id': 'telegram-media', 'file_unique_id': 'unique-media'}
    if kind == 'document':
        media.update(file_name='cover.gif', mime_type='image/gif')
    forwarded = message(42, uid=99)
    forwarded['message'].update(message_id=12, **{kind: media})
    del forwarded['message']['text']

    db = ExtendedStore(path)
    try:
        UpdateInbox(app_for(db)).persist_hub_update(forwarded)
    finally:
        db.close()
    db = ExtendedStore(path)
    try:
        item, = UpdateInbox(app_for(db)).ready(1)
        assert json.loads(item['payload'])['message'][kind] == media
    finally:
        db.close()


def test_hub_document_reference_is_encrypted_and_usable_after_restart(tmp_path):
    path = str(tmp_path / 'document.db')
    cipher = Fernet(Fernet.generate_key())
    forwarded = message(43)
    forwarded['message']['document'] = {'file_id': 'unique-document-proof', 'file_name': 'upload.txt'}
    del forwarded['message']['text']

    db = ExtendedStore(path)
    try:
        app = app_for(db)
        app.registry = SimpleNamespace(cipher=lambda: cipher)
        UpdateInbox(app).persist_hub_update(forwarded)
        stored = db.conn.execute('SELECT payload FROM telegram_inbox WHERE update_id=43').fetchone()[0]
        assert 'unique-document-proof' not in stored and 'upload.txt' not in stored
    finally:
        db.close()

    async def consume():
        db = ExtendedStore(path)
        try:
            app = app_for(db)
            app.registry = SimpleNamespace(cipher=lambda: cipher)
            app.handle_chat_update = AsyncMock()
            inbox = UpdateInbox(app)
            row, = inbox.ready(1)
            await inbox.process(row)
            app.handle_chat_update.assert_awaited_once_with(forwarded)
        finally:
            db.close()

    asyncio.run(consume())
