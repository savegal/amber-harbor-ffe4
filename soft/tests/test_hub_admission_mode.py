"""Tests proving Soft Hub mode blocks BotAdmission bypasses and entry: callbacks."""
from __future__ import annotations

import asyncio

from proxima_bot.advanced_db import ExtendedStore
from proxima_bot.config import Config
from proxima_bot.workspace_app import WorkspaceApp
from test_workspaces import Transport, message, query


OWNER = 99
MEMBER = 5001


def _sent_to(transport: Transport, uid: int) -> list[dict]:
    return [
        data for method, data in transport.calls
        if method in ('sendMessage', 'sendRichMessage', 'editMessageText') and data.get('chat_id') == uid
    ]


def test_hub_mode_blocks_entry_and_migrate_members_and_enforces_fail_closed(tmp_path):
    async def run():
        db_path = str(tmp_path / 'soft_hub.sqlite3')
        # Pre-seed an existing Soft user record before Hub startup to prove
        # migrate_members() cannot auto-approve it into bot_admissions.
        pre = ExtendedStore(db_path)
        pre.register(MEMBER)
        pre.close()

        transport = Transport()
        cfg = Config('fake', '', OWNER, database_path=db_path, dispatch_enabled=False, hub_mode=True)
        app = WorkspaceApp(cfg, ExtendedStore(db_path), transport, None)
        fresh_access = True

        async def entitled(actor):
            assert actor == MEMBER
            return fresh_access

        app.hub_entitled = entitled
        try:
            assert app.db.conn.execute('SELECT COUNT(*) FROM bot_admissions').fetchone()[0] == 0
            primary = next(iter(app.cabinets.values())).app
            assert primary.bot_admission is None

            # Unauthenticated / missing _hub_access fails closed
            await app.handle_chat_update(message(1, MEMBER, '/start'))
            assert _sent_to(transport, MEMBER)[-1]['text'] == 'Пока недоступно.'
            assert app.db.conn.execute('SELECT COUNT(*) FROM bot_admissions').fetchone()[0] == 0

            # entry: callbacks are blocked even if called directly
            for idx, cb in enumerate(
                ('entry:request', 'entry:status', f'entry:allow:{MEMBER}:pending', 'entry:list:pending:0'),
                start=2,
            ):
                await app.handle_chat_update(query(MEMBER, idx, cb))
            assert app.db.conn.execute('SELECT COUNT(*) FROM bot_admissions').fetchone()[0] == 0

            # Spoofed/incomplete _hub_access fails closed
            bad_cases = (
                {'tg_id': MEMBER, 'allowed': True, 'soft_access': False, 'is_approved': True, 'is_blocked': False},
                {'tg_id': MEMBER, 'allowed': True, 'soft_access': True, 'is_approved': False, 'is_blocked': False},
                {'tg_id': MEMBER, 'allowed': True, 'soft_access': True, 'is_approved': True, 'is_blocked': True},
                {'tg_id': 9999, 'allowed': True, 'soft_access': True, 'is_approved': True, 'is_blocked': False},
            )
            for idx, claim in enumerate(bad_cases, start=10):
                upd = message(idx, MEMBER, '/start')
                upd['_hub_access'] = claim
                await app.handle_chat_update(upd)
                assert _sent_to(transport, MEMBER)[-1]['text'] == 'Пока недоступно.'

            # Valid Hub entitlement opens Soft home cleanly without bot_admissions rows
            transport.calls.clear()
            ok_upd = message(20, MEMBER, '/start')
            ok_upd['_hub_access'] = {
                'tg_id': MEMBER,
                'allowed': True,
                'soft_access': True,
                'is_approved': True,
                'is_blocked': False,
            }
            await app.handle_chat_update(ok_upd)
            sent = _sent_to(transport, MEMBER)
            assert sent, 'expected Soft home screen to render'
            rendered = str(sent[-1].get('html') or sent[-1].get('text') or '')
            assert 'Пока недоступно.' not in rendered
            fresh_access = False
            await app.handle_chat_update(ok_upd)
            assert _sent_to(transport, MEMBER)[-1]['text'] == 'Пока недоступно.'
            assert app.db.conn.execute('SELECT COUNT(*) FROM bot_admissions').fetchone()[0] == 0
        finally:
            await app.close()
            app.db.close()

    asyncio.run(run())
