"""Durable Telegram intake with ordered processing per chat actor."""
from __future__ import annotations

import asyncio
import json
import logging
import re
import time
from contextlib import asynccontextmanager, nullcontext

from .api import TelegramError, defer_chat_response
from .flash import FLASH_TOKEN
from .likes_api import BOOST_KEY_QUERY_RE, CP_TOKEN_RE
from .payments import ROCKET_JWT

log = logging.getLogger(__name__)
CHAT_CONCURRENCY = 8
OFFSET_IDLE_LIMIT = 7*86400-60
TOKEN_TEXT = re.compile(r'tk_[A-Za-z0-9_-]{12,}')
PAYMENT_TOKEN_COMMAND = '/rocketkey'
PROXY_ENDPOINT = r'(?:\[[0-9a-f:]+\]|[a-z0-9.-]+):[0-9]{1,5}'
PROXY_INPUT_LINE = re.compile(
    r'^\s*(?:(?:https?|socks5)://(?:[^\s@]+@)?'+PROXY_ENDPOINT+r'/?|'
    r'[^\s@]+@'+PROXY_ENDPOINT+r'|'+PROXY_ENDPOINT+r':[\w%.-]+:\S+)\s*$',re.IGNORECASE|re.MULTILINE)


class HubUnavailable(RuntimeError):
    pass


def hub_image_message(message: dict) -> bool:
    document = message.get('document') or {}
    return bool(message.get('photo') or (
        str(document.get('mime_type', '')).lower() in {'image/jpeg', 'image/png', 'image/webp'}
        and str(document.get('file_name', '')).lower().endswith(('.jpg', '.jpeg', '.png', '.webp'))
    ))


def cover_document(message: dict) -> bool:
    document = message.get('document') or {}
    return str(document.get('mime_type', '')).lower() in {'video/mp4', 'image/gif'} or str(
        document.get('file_name', '')).lower().endswith(('.mp4', '.gif'))


def message_identity(message: dict) -> dict:
    return {key: message[key] for key in ('message_id', 'chat', 'from') if key in message}


def durable_message(message: dict) -> dict:
    keys = ('date', 'text', 'caption', 'photo', 'video', 'animation', 'media_group_id', 'entities', 'caption_entities')
    result = {**message_identity(message), **{key: message[key] for key in keys if key in message}}
    if message.get('document') and (hub_image_message(message) or cover_document(message)):
        doc = message['document']
        result['document'] = {key: doc[key] for key in ('file_id', 'file_unique_id', 'file_size', 'mime_type', 'file_name') if key in doc}
    if isinstance(reply := message.get('reply_to_message'), dict):
        result['reply_to_message'] = message_identity(reply)
    return result


class UpdateInbox:
    def __init__(self, app):
        self.app = app
        self.conn = app.db.conn
        self.changed = asyncio.Event()
        self.active: set[int] = set()
        self.retry_at: dict[int, float] = {}
        self.private_updates: dict[int, dict] = {}
        self.conn.executescript('''
            CREATE TABLE IF NOT EXISTS telegram_inbox (
                update_id INTEGER PRIMARY KEY, lane TEXT NOT NULL, actor INTEGER NOT NULL,
                payload TEXT NOT NULL, received REAL NOT NULL, started INTEGER NOT NULL DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS telegram_inbox_actor ON telegram_inbox(lane,actor,update_id);
            CREATE TABLE IF NOT EXISTS hub_seen_updates (
                update_id INTEGER PRIMARY KEY, seen_at REAL NOT NULL
            );
            CREATE INDEX IF NOT EXISTS hub_seen_updates_seen_at ON hub_seen_updates(seen_at);
        ''')
        self.conn.execute('PRAGMA secure_delete=ON')
        with app.db._write_transaction():
            for row in self.conn.execute("SELECT update_id, actor, payload, started FROM telegram_inbox WHERE lane='chat'").fetchall():
                payload = json.loads(row['payload'])
                message = payload.get('message')
                if message:
                    if message.get('document') and not (hub_image_message(message) or cover_document(message) or payload.get('_encrypted_message')):
                        payload['_private_document_lost'] = True
                    payload['message'] = durable_message(message)
                if query := payload.get('callback_query'):
                    payload['callback_query'] = {**query, 'message': message_identity(query.get('message') or {})}
                # Only image ingestion is replayable after a handler may have acted.
                if row['started'] and not (message and hub_image_message(message)):
                    payload = {'_interrupted_chat_action': True}
                redacted = self.redact(payload, owner=row['actor'] == app.cfg.owner_id)
                if row['started'] or redacted != row['payload']:
                    self.conn.execute('UPDATE telegram_inbox SET payload=?,started=0 WHERE update_id=?',
                                      (redacted, row['update_id']))

    @staticmethod
    def actor(update: dict) -> int:
        message = update.get('message') or {}
        sender = ((update.get('callback_query') or message).get('from') or {}).get('id')
        return int(sender or 0)

    def _persist_batch(self, updates: list[dict], *, hub_mode: bool = False) -> tuple[int, int]:
        offset = max(update['update_id'] for update in updates) + 1
        received = time.time()
        inserted_count = 0
        credential_command = getattr(self.app, 'credential_command', '')
        credential_commands = getattr(self.app, 'credential_commands', (credential_command,))
        rocket_key_message = getattr(self.app, 'is_rocket_key_message', None)
        flash_key_message = getattr(self.app, 'is_flash_key_message', None)
        likes_key_message = getattr(self.app, 'is_likes_key_message', None)
        proxy_upload_action = getattr(self.app, 'is_personal_proxy_upload_action', lambda _data: False)
        proxy_upload_waiting = getattr(self.app, 'is_personal_proxy_upload_waiting', lambda _actor: False)
        direct_proxy_file = getattr(self.app, 'is_direct_proxy_file', lambda _actor, _doc: False)
        opening_upload = {}
        for update in updates:
            callback = update.get('callback_query') or {}
            if callback and proxy_upload_action(str(callback.get('data', ''))):
                actor = self.actor(update)
                opening_upload[actor] = min(update['update_id'], opening_upload.get(actor, update['update_id']))
        private = {}
        self.conn.execute('BEGIN IMMEDIATE')
        try:
            for update in updates:
                uid = int(update['update_id'])
                actor = self.actor(update)
                if not actor:
                    continue
                if hub_mode:
                    seen = self.conn.execute(
                        'INSERT OR IGNORE INTO hub_seen_updates(update_id,seen_at) VALUES (?,?)',
                        (uid, received),
                    ).rowcount
                    if not seen:
                        continue
                message = update.get('message') or {}
                text = message.get('text') or ''
                words = text.split(maxsplit=1)
                is_owner = credential_command and actor == self.app.cfg.owner_id
                is_rocket_paste = bool(rocket_key_message and rocket_key_message(actor, message))
                is_flash_paste = bool(flash_key_message and flash_key_message(actor, message))
                is_likes_paste = bool(likes_key_message and likes_key_message(actor, message))
                is_payment_key = is_rocket_paste or (words and words[0].split('@', 1)[0].lower() == PAYMENT_TOKEN_COMMAND)
                is_credential = credential_command and words and (
                    words[0].split('@', 1)[0].lower() in credential_commands
                    or (is_owner and TOKEN_TEXT.search(text)))
                in_proxy_prompt = (message and (text or message.get('document')) and not text.startswith('/')
                    and (proxy_upload_waiting(actor) or opening_upload.get(actor, uid) < uid))
                direct_upload = message.get('document') and direct_proxy_file(actor, message['document'])
                is_proxy_input = in_proxy_prompt or direct_upload or any(PROXY_INPUT_LINE.search(value) for value in (
                    text, message.get('caption') or '', (message.get('quote') or {}).get('text') or '',
                    (message.get('reply_to_message') or {}).get('text') or '',
                    (message.get('reply_to_message') or {}).get('caption') or ''))
                # Retain only context used by the handlers. Imports and secrets stay in RAM.
                private_document = bool(message.get('document') and not (hub_image_message(message) or cover_document(message)))
                safe = {**update, 'message': durable_message(message)} if message else dict(update)
                if query := update.get('callback_query'):
                    safe['callback_query'] = {**query, 'message': message_identity(query.get('message') or {})}
                if is_flash_paste:
                    redacted = {key: message[key] for key in ('message_id', 'from', 'chat') if key in message}
                    safe = {**update, 'message': redacted, '_flash_key_input': True}
                elif is_likes_paste:
                    redacted = {key: message[key] for key in ('message_id', 'from', 'chat') if key in message}
                    safe = {**update, 'message': redacted, '_likes_key_input': True}
                elif is_payment_key:
                    redacted = {key: message[key] for key in ('message_id', 'from', 'chat') if key in message}
                    safe = {**update, 'message': {**redacted, 'text': PAYMENT_TOKEN_COMMAND}}
                elif is_credential:
                    safe = {**update, 'message': {**message_identity(message), 'text': credential_command}}
                elif is_proxy_input:
                    safe = {**update, 'message': {key: message[key] for key in ('message_id', 'from', 'chat') if key in message},
                            '_personal_proxy_input_lost': True}
                elif private_document:
                    safe = {**update, 'message': message_identity(message), '_private_document_lost': True}
                if (hub_mode and (safe.get('_private_document_lost') or safe.get('_personal_proxy_input_lost'))
                        and (registry := getattr(self.app, 'registry', None)) is not None):
                    retained = durable_message(message)
                    if doc := message.get('document'):
                        retained['document'] = {key: doc[key] for key in
                            ('file_id', 'file_unique_id', 'file_size', 'mime_type', 'file_name') if key in doc}
                    safe['_encrypted_message'] = registry.cipher().encrypt(json.dumps(retained).encode()).decode()
                    safe.pop('_private_document_lost', None)
                    safe.pop('_personal_proxy_input_lost', None)
                payload = self.redact(safe, owner=is_owner or is_credential)
                result = self.conn.execute(
                    '''INSERT OR IGNORE INTO telegram_inbox(update_id,lane,actor,payload,received)
                       VALUES (?,'chat',?,?,?)''',
                    (uid, actor, payload, received),
                )
                if result.rowcount:
                    inserted_count += 1
                if (result.rowcount and (is_credential or is_payment_key or is_flash_paste or is_likes_paste) and actor == self.app.cfg.owner_id
                        and (message.get('chat') or {}).get('type') == 'private'):
                    private[uid] = ({**update, '_flash_key_input': True} if is_flash_paste else
                                    {**update, '_likes_key_input': True} if is_likes_paste else
                                    {**update, '_rocket_key_input': True} if is_rocket_paste else update)
                elif (result.rowcount and (is_proxy_input or private_document) and not safe.get('_encrypted_message')
                      and (message.get('chat') or {}).get('type') == 'private'):
                    private[uid] = update
            if not hub_mode:
                self.app.db.update_offset(offset)
                self.conn.execute("""INSERT INTO metadata(key,value) VALUES ('telegram_offset_at',?)
                    ON CONFLICT(key) DO UPDATE SET value=excluded.value""", (str(received),))
            else:
                self.conn.execute('''DELETE FROM hub_seen_updates WHERE seen_at < ?
                    AND NOT EXISTS (SELECT 1 FROM telegram_inbox WHERE telegram_inbox.update_id=hub_seen_updates.update_id)''',
                    (received - 7 * 86400,))
            self.conn.execute('COMMIT')
        except Exception:
            self.conn.execute('ROLLBACK')
            raise
        self.private_updates.update(private)
        self.changed.set()
        return offset, inserted_count

    @staticmethod
    def redact(payload: dict, *, owner: bool) -> str:
        encrypted = payload.get('_encrypted_message')
        data = json.dumps({key: value for key, value in payload.items() if key != '_encrypted_message'}, ensure_ascii=False)
        for pattern in ((FLASH_TOKEN, TOKEN_TEXT, ROCKET_JWT, CP_TOKEN_RE) if owner else (FLASH_TOKEN, ROCKET_JWT, CP_TOKEN_RE)):
            data = pattern.sub('[ключ скрыт]', data)
        data = BOOST_KEY_QUERY_RE.sub(r'\1[ключ скрыт]', data)
        if encrypted:
            return json.dumps({**json.loads(data), '_encrypted_message': encrypted}, ensure_ascii=False)
        return data

    @asynccontextmanager
    async def ordered_action(self, actor: int):
        while (actor in self.active or self.conn.execute(
            "SELECT 1 FROM telegram_inbox WHERE lane='chat' AND actor=? LIMIT 1", (actor,),
        ).fetchone()):
            await asyncio.sleep(0.025)
        self.active.add(actor)
        try:
            yield
        finally:
            self.active.discard(actor)
            self.changed.set()

    def persist(self, updates: list[dict]) -> int:
        offset, _inserted = self._persist_batch(updates, hub_mode=False)
        return offset

    def persist_hub_update(self, update: dict) -> dict[str, bool]:
        """Durably enqueue one private update forwarded by Traffic with replay protection."""
        if not isinstance(update, dict) or not isinstance(update.get('update_id'), int):
            raise ValueError('Invalid forwarded update payload')
        _offset, inserted = self._persist_batch([update], hub_mode=True)
        return {'ok': True, 'duplicate': inserted == 0}

    async def poll(self) -> None:
        offset = self.app.db.get_offset()
        stamp=self.conn.execute("SELECT value FROM metadata WHERE key='telegram_offset_at'").fetchone()
        last_update_at=float(stamp['value']) if stamp else time.time()
        connected = False
        while True:
            try:
                if time.time()-last_update_at>=OFFSET_IDLE_LIMIT:
                    offset=None
                updates = await self.app.tg.updates(offset)
                if not connected:
                    log.info('Telegram polling ready')
                    connected = True
                if updates:
                    offset = self.persist(updates)
                    last_update_at=time.time()
            except TelegramError as exc:
                log.warning('Telegram polling failed: HTTP %d',exc.code)
                await asyncio.sleep(max(3,exc.retry_after))
            except Exception:
                log.exception('Telegram update intake failed')
                await asyncio.sleep(3)

    def ready(self, limit: int):
        timestamp = time.monotonic()
        excluded = self.active | {actor for actor, retry in self.retry_at.items() if retry > timestamp}
        placeholders = ','.join('?' for _ in excluded)
        skip = f' AND item.actor NOT IN ({placeholders})' if excluded else ''
        return self.conn.execute('''SELECT item.* FROM telegram_inbox item
            WHERE item.lane='chat' AND item.started=0'''+skip+'''
            AND NOT EXISTS (SELECT 1 FROM telegram_inbox earlier WHERE earlier.lane=item.lane
                            AND earlier.actor=item.actor AND earlier.update_id<item.update_id)
            ORDER BY item.update_id LIMIT ?''',(*excluded,limit)).fetchall()

    async def process(self, row) -> None:
        uid,update_id = row['actor'],row['update_id']
        update=None
        self.retry_at.pop(uid, None)
        try:
            update = self.private_updates.get(update_id) or json.loads(row['payload'])
            if encrypted := update.pop('_encrypted_message', None):
                update['message'] = json.loads(self.app.registry.cipher().decrypt(encrypted.encode()))
            self.conn.execute('UPDATE telegram_inbox SET started=1 WHERE update_id=?',(update_id,))
            if update.get('_interrupted_chat_action'):
                await self.app.tg.send(uid, 'Последнее действие прервалось. Проверь его результат в боте перед повтором.')
            elif update.get('_private_document_lost'):
                await self.app.tg.send(uid, 'Импорт прервался при перезапуске. Открой форму и отправь файл снова.')
            else:
                outbox = getattr(self.app, 'notification_outbox', None)
                defer = (lambda method, payload, exc: outbox.defer_response(uid, update_id, method, payload, exc)) if outbox else None
                token = defer_chat_response.set(defer)
                try:
                    query = update.get("callback_query") or {}
                    diagnostics = getattr(getattr(self.app, "tg", None), "diagnostics", None)
                    guard = diagnostics.watch(query.get("id"), uid, query.get("data"), update_id) if diagnostics else nullcontext()
                    with guard:
                        await self.app.handle_chat_update(update)
                finally:
                    defer_chat_response.reset(token)
        except HubUnavailable:
            self.conn.execute('UPDATE telegram_inbox SET started=0 WHERE update_id=?', (update_id,))
            self.retry_at[uid] = time.monotonic()+2
            return
        except Exception as exc:
            log.warning('Telegram chat update %d failed: %s',update_id,type(exc).__name__)
            if update is not None and not isinstance(exc,TelegramError):
                callback=update.get('callback_query') or {}
                message=callback.get('message') or update.get('message') or {}
                chat=message.get('chat') or {}
                notify=getattr(self.app,'notify_chat_failure',None)
                if notify and chat.get('id')==uid and chat.get('type')=='private':
                    try:
                        await notify(uid)
                    except TelegramError:
                        pass
        finally:
            self.active.discard(uid)
            self.changed.set()
        self.private_updates.pop(update_id, None)
        self.conn.execute('DELETE FROM telegram_inbox WHERE update_id=?',(update_id,))

    async def consume(self) -> None:
        """Process queued chat updates sequentially per actor without polling Telegram."""
        async with asyncio.TaskGroup() as tasks:
            while True:
                self.changed.clear()
                available = CHAT_CONCURRENCY - len(self.active)
                if available:
                    for row in self.ready(available):
                        self.active.add(row['actor'])
                        tasks.create_task(self.process(row))
                try:
                    await asyncio.wait_for(self.changed.wait(), timeout=0.5)
                except TimeoutError:
                    pass

    async def run(self, *, enable_polling: bool = True) -> None:
        if not enable_polling or getattr(self.app.cfg, 'hub_mode', False):
            return await self.consume()
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(self.poll())
            await self.consume()
