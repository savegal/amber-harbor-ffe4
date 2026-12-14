"""Durable Telegram intake with ordered processing per chat actor."""
from __future__ import annotations

import asyncio
import json
import logging
import re
import time

from .api import TelegramError
from .flash import FLASH_TOKEN

log = logging.getLogger(__name__)
CHAT_CONCURRENCY = 8
OFFSET_IDLE_LIMIT = 7*86400-60
TOKEN_TEXT = re.compile(r'tk_[A-Za-z0-9_-]{12,}')
PAYMENT_TOKEN_COMMAND = '/rocketkey'
PROXY_ENDPOINT = r'(?:\[[0-9a-f:]+\]|[a-z0-9.-]+):[0-9]{1,5}'
PROXY_INPUT_LINE = re.compile(
    r'^\s*(?:(?:https?|socks5)://(?:[^\s@]+@)?'+PROXY_ENDPOINT+r'/?|'
    r'[^\s@]+@'+PROXY_ENDPOINT+r'|'+PROXY_ENDPOINT+r':[\w%.-]+:\S+)\s*$',re.IGNORECASE|re.MULTILINE)


class UpdateInbox:
    def __init__(self, app):
        self.app = app
        self.conn = app.db.conn
        self.changed = asyncio.Event()
        self.active: set[int] = set()
        self.private_updates: dict[int, dict] = {}
        self.conn.executescript('''
            CREATE TABLE IF NOT EXISTS telegram_inbox (
                update_id INTEGER PRIMARY KEY, lane TEXT NOT NULL, actor INTEGER NOT NULL,
                payload TEXT NOT NULL, received REAL NOT NULL, started INTEGER NOT NULL DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS telegram_inbox_actor ON telegram_inbox(lane,actor,update_id);
        ''')
        # Ordinary callbacks may have issued a non-idempotent external write before a crash.
        # Leave the last chat action for the operator/user to verify instead of replaying it.
        interrupted = self.conn.execute("DELETE FROM telegram_inbox WHERE lane='chat' AND started=1").rowcount
        if interrupted:
            log.warning('Interrupted chat updates require checking their outcome: %d',interrupted)

    @staticmethod
    def actor(update: dict) -> int:
        message = update.get('message') or {}
        sender = ((update.get('callback_query') or message).get('from') or {}).get('id')
        return int(sender or 0)

    def persist(self, updates: list[dict]) -> int:
        offset = max(update['update_id'] for update in updates)+1
        received = time.time()
        credential_command = getattr(self.app, 'credential_command', '')
        credential_commands = getattr(self.app, 'credential_commands', (credential_command,))
        rocket_key_message = getattr(self.app,'is_rocket_key_message',None)
        flash_key_message = getattr(self.app,'is_flash_key_message',None)
        proxy_upload_action = getattr(self.app,'is_personal_proxy_upload_action',lambda _data:False)
        proxy_upload_waiting = getattr(self.app,'is_personal_proxy_upload_waiting',lambda _actor:False)
        direct_proxy_file = getattr(self.app,'is_direct_proxy_file',lambda _actor,_doc:False)
        opening_upload = {}
        for update in updates:
            callback=update.get('callback_query') or {}
            if callback and proxy_upload_action(str(callback.get('data',''))):
                actor=self.actor(update)
                opening_upload[actor]=min(update['update_id'],opening_upload.get(actor,update['update_id']))
        private = {}
        self.conn.execute('BEGIN IMMEDIATE')
        try:
            for update in updates:
                actor = self.actor(update)
                if not actor:continue
                message = update.get('message') or {}
                text = message.get('text') or ''
                words = text.split(maxsplit=1)
                is_owner = credential_command and actor == self.app.cfg.owner_id
                is_rocket_paste=bool(rocket_key_message and rocket_key_message(actor,message))
                is_flash_paste=bool(flash_key_message and flash_key_message(actor,message))
                is_payment_key = is_rocket_paste or (words and words[0].split('@',1)[0].lower()==PAYMENT_TOKEN_COMMAND)
                is_credential = credential_command and words and (
                    words[0].split('@', 1)[0].lower() in credential_commands
                    or (is_owner and TOKEN_TEXT.search(text)))
                in_proxy_prompt = (message and (text or message.get('document')) and not text.startswith('/')
                    and (proxy_upload_waiting(actor) or opening_upload.get(actor,update['update_id'])<update['update_id']))
                direct_upload = message.get('document') and direct_proxy_file(actor,message['document'])
                is_proxy_input = in_proxy_prompt or direct_upload or any(PROXY_INPUT_LINE.search(value) for value in (
                    text, message.get('caption') or '', (message.get('quote') or {}).get('text') or '',
                    (message.get('reply_to_message') or {}).get('text') or '',
                    (message.get('reply_to_message') or {}).get('caption') or ''))
                # Handle credentials in memory while keeping durable update offsets safe to replay.
                safe = update
                if is_flash_paste:
                    redacted={key:message[key] for key in ('message_id','from','chat') if key in message}
                    safe={**update,'message':redacted,'_flash_key_input':True}
                elif is_payment_key:
                    redacted={key:message[key] for key in ('message_id','from','chat') if key in message}
                    safe={**update,'message':{**redacted,'text':PAYMENT_TOKEN_COMMAND}}
                elif is_credential:
                    safe={**update,'message':{**message,'text':credential_command}}
                elif is_proxy_input:
                    safe={**update,'message':{key:message[key] for key in ('message_id','from','chat') if key in message},
                          '_personal_proxy_input_lost':True}
                payload = json.dumps(safe, ensure_ascii=False)
                payload = FLASH_TOKEN.sub('[ключ скрыт]', payload)
                if is_credential or is_owner:
                    payload = TOKEN_TEXT.sub('[ключ скрыт]', payload)
                result = self.conn.execute('''INSERT OR IGNORE INTO telegram_inbox(update_id,lane,actor,payload,received)
                                     VALUES (?,'chat',?,?,?)''',
                                  (update['update_id'],actor,payload,received))
                if (result.rowcount and (is_credential or is_payment_key or is_flash_paste) and actor==self.app.cfg.owner_id
                        and (message.get('chat') or {}).get('type') == 'private'):
                    private[update['update_id']] = ({**update,'_flash_key_input':True} if is_flash_paste else
                        {**update,'_rocket_key_input':True} if is_rocket_paste else update)
                elif result.rowcount and is_proxy_input and (message.get('chat') or {}).get('type')=='private':
                    private[update['update_id']]=update
            self.app.db.update_offset(offset)
            self.conn.execute("""INSERT INTO metadata(key,value) VALUES ('telegram_offset_at',?)
                ON CONFLICT(key) DO UPDATE SET value=excluded.value""",(str(received),))
            self.conn.execute('COMMIT')
        except Exception:
            self.conn.execute('ROLLBACK')
            raise
        self.private_updates.update(private)
        self.changed.set()
        return offset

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
        excluded = self.active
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
        try:
            self.conn.execute('UPDATE telegram_inbox SET started=1 WHERE update_id=?',(update_id,))
            update = self.private_updates.pop(update_id, None) or json.loads(row['payload'])
            await self.app.handle_chat_update(update)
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
        self.conn.execute('DELETE FROM telegram_inbox WHERE update_id=?',(update_id,))

    async def run(self) -> None:
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(self.poll())
            while True:
                self.changed.clear()
                available = CHAT_CONCURRENCY-len(self.active)
                if available:
                    for row in self.ready(available):
                        self.active.add(row['actor'])
                        tasks.create_task(self.process(row))
                try:
                    await asyncio.wait_for(self.changed.wait(),timeout=0.5)
                except TimeoutError:
                    pass
