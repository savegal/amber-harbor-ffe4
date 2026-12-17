"""Tests for Proxima Hub Soft menus, bottom keyboard, and draft/20-photo album preservation across switches."""
from __future__ import annotations

import asyncio
import io
import json
from types import SimpleNamespace

from PIL import Image

from proxima_bot.advanced_db import ExtendedStore
from proxima_bot.config import Config
from proxima_bot.hub_server import HubHttpServer
from proxima_bot.updates import UpdateInbox
from proxima_bot.workspace_app import WorkspaceApp
from test_extended import seed_approved_template
from test_workspaces import Transport


TOKEN = "synthetic-hub-secret-for-tests-123456"
OWNER = 99
MEMBER = 5001
MEMBER_ACCESS = {
    'tg_id': MEMBER,
    'allowed': True,
    'is_approved': True,
    'is_blocked': False,
    'soft_access': True,
}


def _png_bytes() -> bytes:
    buf = io.BytesIO()
    Image.new('RGB', (16, 16), (20, 120, 220)).save(buf, format='PNG')
    return buf.getvalue()


def _callback_texts(sent_calls: list[tuple[str, dict]]) -> list[tuple[str, str]]:
    out = []
    for method, payload in sent_calls:
        if method not in ('sendMessage', 'editMessageText', 'sendRichMessage'):
            continue
        rm = payload.get('reply_markup') or payload.get('keyboard') or {}
        if isinstance(rm, str):
            rm = json.loads(rm)
        for row in rm.get('inline_keyboard') or []:
            for btn in row:
                out.append((btn.get('text', ''), btn.get('callback_data', '')))
    return out


def test_soft_hub_menus_and_bottom_keyboard(tmp_path):
    async def run():
        db_path = str(tmp_path / 'menus.sqlite3')
        transport = Transport()
        cfg = Config(
            'fake', '', OWNER, database_path=db_path, dispatch_enabled=False,
            hub_mode=True, hub_host='127.0.0.1', hub_port=0, hub_internal_token=TOKEN,
        )
        store = ExtendedStore(db_path)
        store.register(MEMBER)
        store.grant(MEMBER, 14)
        app = WorkspaceApp(cfg, store, transport, None)
        try:
            cab = app.cabinets['main'].app
            assert cab.bottom_keyboard()['keyboard'] == [
                [{'text': '🏠 Меню'}],
                [{'text': '💼 Офферы и доход'}, {'text': '🎬 Кабинет TikTok'}],
            ]

            transport.calls.clear()
            await cab.show_home(MEMBER)
            cbs = dict((cb, txt) for txt, cb in _callback_texts(transport.calls))
            assert cbs.get('hub:traffic') == '💼 Офферы и доход'
            assert cbs.get('hub:main') == '⌂ Главная'
            assert 'hub:traffic_admin' not in cbs

            transport.calls.clear()
            await cab.admin_dashboard(OWNER)
            adm_cbs = dict((cb, txt) for txt, cb in _callback_texts(transport.calls))
            assert adm_cbs.get('hub:traffic_admin') == '▣ Управление офферами'
            assert adm_cbs.get('hub:owner') == '◈ Панель владельца'
        finally:
            await app.close()
            store.close()

    asyncio.run(run())


def test_draft_and_20_photo_two_album_switch_preserves_workspace_order_and_stale_isolation(tmp_path):
    async def run():
        db_path = str(tmp_path / 'drafts.sqlite3')
        transport = Transport()
        png = _png_bytes()

        async def fetch_upload(file_id, limit):
            return png, f'{file_id}.png'

        transport.fetch_upload = fetch_upload
        cfg = Config(
            'fake', '', OWNER, database_path=db_path, dispatch_enabled=False,
            hub_mode=True, hub_host='127.0.0.1', hub_port=0, hub_internal_token=TOKEN,
        )
        store = ExtendedStore(db_path)
        store.register(MEMBER)
        store.grant(MEMBER, 14)
        app = WorkspaceApp(cfg, store, transport, None)
        app.hub_entitled = lambda _: asyncio.sleep(0, result=True)
        app.inbox = UpdateInbox(app)
        ws2_id = app.registry.create_workspace('Второй пул')
        app.registry.allow_member(ws2_id, MEMBER)
        ws2_cab = app.open_cabinet(app.registry.workspace(ws2_id)).app
        main_cab = app.cabinets['main'].app
        ws2_cab.tg.fetch_upload = fetch_upload
        ws2_cab.db.register(MEMBER)
        ws2_cab.db.grant(MEMBER, 14)
        app.registry.select(MEMBER, ws2_id)

        # Fake server-backed templates/options + photo upload API on ws2
        ws2_cab.api = SimpleNamespace()
        async def ws2_api_call(method, path, **kwargs):
            if method == 'GET' and path == '/v1/accounts':
                return {'items': [{'id': 'acc1', 'status': 'active', 'ready': True}]}
            if method == 'GET' and path == '/v1/proxies/summary':
                return {'ready': 1, 'total': 1}
            if method == 'GET' and path == '/v1/posts/drafts/media':
                return {'id': 'media_1', 'kind': 'video', 'name': 'Clip'}
            return {'ok': True}
        ws2_cab.api.call = ws2_api_call

        ws2_cab.set_mode_restricted('publish', False)
        ws2_cab.set_mode_restricted('commentlike', False)
        ws2_cab.set_mode_restricted('reply_links', False)
        ws2_cab.set_mode_restricted('video_post', False)

        server = HubHttpServer(app, cfg.hub_internal_token, host='127.0.0.1', port=0)
        try:
            # 1. All non-batch order draft types preserve step/text/template across Traffic switch
            ws2_cab.db.save_draft(MEMBER, 'publish', 'options', {
                'wizard_token': 'tok_c',
                'approved_template': {'id': 7, 'title': 'Tpl7'},
                'comments': ['Первый коммент', 'Второй коммент'],
                'options': {'commentsPerVideo': 2},
            })
            ws2_cab.leave_for_home(MEMBER)
            await ws2_cab.show_home(MEMBER)
            resumed_c = ws2_cab.resumable_order(MEMBER)
            assert resumed_c['mode'] == 'publish' and resumed_c['step'] == 'options'
            assert resumed_c['data']['comments'] == ['Первый коммент', 'Второй коммент']

            ws2_cab.db.save_draft(MEMBER, 'commentlike', 'options', {
                'wizard_token': 'tok_cl',
                'likeLinks': ['https://tiktok.com/@a/video/1'],
                'options': {'likesPerComment': 3},
            })
            ws2_cab.leave_for_home(MEMBER)
            resumed_cl = ws2_cab.resumable_order(MEMBER)
            assert resumed_cl['mode'] == 'commentlike' and resumed_cl['data']['likeLinks'] == ['https://tiktok.com/@a/video/1']

            ws2_cab.db.save_draft(OWNER, 'media_order', 'launch', {
                'kind': 'video', 'draft': {'description': 'Описание ролика', 'hashtags': '#hub'},
            })
            ws2_cab.leave_for_home(OWNER)
            resumed_m = ws2_cab.resumable_order(OWNER)
            assert resumed_m['mode'] == 'media_order' and resumed_m['data']['draft']['description'] == 'Описание ролика'

            ws2_cab.db.save_draft(MEMBER, 'source_reply', 'replies', {'sourceJob': 'job_1', 'replies': ['Ответ 1']})
            ws2_cab.leave_for_home(MEMBER)
            resumed_sr = ws2_cab.resumable_order(MEMBER)
            assert resumed_sr['mode'] == 'source_reply' and resumed_sr['data']['replies'] == ['Ответ 1']

            # 2. Stale non-order side prompt (without _return_draft) is cleared cleanly on switch
            ws2_cab.db.clear_draft(MEMBER)
            ws2_cab.db.save_draft(MEMBER, 'flash_setting', 'price', {'provider': 'flash'})
            ws2_cab.leave_for_home(MEMBER)
            assert ws2_cab.db.draft(MEMBER) is None

            # 3. Real 20-photo 2-album batch upload during 'publish' order + switch to Traffic & back
            tid = seed_approved_template(ws2_cab, MEMBER, 'PromoTpl', 'publish', {
                'comments': ['Текст коммента 1', 'Текст коммента 2'],
                'replies': ['Ответ 1'],
            })
            tpl_item = ws2_cab.db.template(MEMBER, tid)
            ws2_cab.db.save_draft(MEMBER, 'publish', 'review', {
                'wizard_token': 'tok_pub_20',
                'videos': ['https://www.tiktok.com/@creator/video/7123456789012345678'],
                'approved_template': [tid, tpl_item['approved_revision']],
                'comments': ['Текст коммента 1', 'Текст коммента 2'],
                'replies': ['Ответ 1'],
                'disabled_fields': [],
                'options': {'commentsPerVideo': 10, 'repliesPerComment': 1},
            })
            await ws2_cab.begin_order_image_batch(MEMBER, 'comments', 'tok_pub_20')
            draft_b = ws2_cab.db.draft(MEMBER)
            assert draft_b['mode'] == 'image_upload' and draft_b['step'] == 'batch'
            batch_token = draft_b['data']['token']

            async def enqueue_photo(i):
                update = {'update_id': i, '_hub_access': MEMBER_ACCESS, 'message': {
                    'message_id': i,
                    'chat': {'type': 'private', 'id': MEMBER}, 'from': {'id': MEMBER},
                    'media_group_id': 'album_1' if i <= 10 else 'album_2',
                    'photo': [{'file_id': f'fid_{i:02d}', 'file_unique_id': f'uid_{i:02d}', 'file_size': 1024}],
                }}
                return app.inbox.persist_hub_update(update)

            for i in range(1, 12):
                await enqueue_photo(i)

            # Start switching with accepted photos still in the queue.
            consumer = asyncio.create_task(app.inbox.consume())
            # Switch to Traffic -> suspend_draft & back to Soft -> open_home
            req_susp = SimpleNamespace(
                headers={'X-Hub-Token': TOKEN},
                json=lambda: asyncio.sleep(0, result={'action': 'suspend_draft', 'tg_id': MEMBER}),
            )
            r1 = await server.handle_action(req_susp)
            assert r1.status == 200
            assert app.registry.selected(MEMBER, OWNER) == ws2_id
            assert ws2_cab.db.draft(MEMBER)['mode'] == 'suspended_order'
            assert ws2_cab.resumable_order(MEMBER)['mode'] == 'image_upload'
            assert len(ws2_cab.resumable_order(MEMBER)['data']['files']) == 11
            for i in range(12, 21):
                await enqueue_photo(i)
            assert (await enqueue_photo(20))['duplicate']

            req_open = SimpleNamespace(
                headers={'X-Hub-Token': TOKEN},
                json=lambda: asyncio.sleep(0, result={'action': 'open_home', 'tg_id': MEMBER, 'hub_access': MEMBER_ACCESS, 'profile': {'first_name': 'M'}}),
            )
            r2 = await server.handle_action(req_open)
            assert r2.status == 200 and app.registry.selected(MEMBER, OWNER) == ws2_id
            assert main_cab.db.draft(MEMBER) is None

            before_resume = ws2_cab.db.draft(MEMBER)
            save_draft = ws2_cab.db.save_draft

            def fail_save(*_args):
                raise OSError('simulated write failure')

            ws2_cab.db.save_draft = fail_save
            try:
                await ws2_cab.wizard_action(MEMBER, 'wiz_continue')
            except OSError:
                pass
            finally:
                ws2_cab.db.save_draft = save_draft
            assert ws2_cab.db.draft(MEMBER) == before_resume

            # User taps "Продолжить заказ" and sees the complete batch.
            transport.calls.clear()
            await ws2_cab.wizard_action(MEMBER, 'wiz_continue')
            resumed_b = ws2_cab.db.draft(MEMBER)
            assert resumed_b['mode'] == 'image_upload' and resumed_b['step'] == 'batch'
            assert [f[1] for f in resumed_b['data']['files']] == [f'fid_{i:02d}' for i in range(1, 21)]
            assert any('Получено · 20 из' in payload.get('text', '') for m, payload in transport.calls if m == 'sendMessage')
            consumer.cancel()
            await asyncio.gather(consumer, return_exceptions=True)

            # Finish batch ("✓ Готово") -> restores 'publish' options draft with all 20 images in exact order & comments preserved
            await ws2_cab.finish_order_image_batch(MEMBER, 'batch_done', batch_token)
            final_draft = ws2_cab.db.draft(MEMBER)
            assert final_draft['mode'] == 'publish' and final_draft['step'] == 'review'
            assert final_draft['data']['comments'] == ['Текст коммента 1', 'Текст коммента 2']
            assert final_draft['data']['replies'] == ['Ответ 1']
            assert final_draft['data']['order_image_files']['comments'] == [f'fid_{i:02d}' for i in range(1, 21)]
            assert final_draft['data']['approved_template'] == [tid, tpl_item['approved_revision']]

            app.registry.select(OWNER, 'main')
            for key in ('key_input', 'rocket_key_input', 'flash_key_input'):
                setattr(app, key, (ws2_id, float('inf'), 123))
            req_profile = SimpleNamespace(
                headers={'X-Hub-Token': TOKEN},
                json=lambda: asyncio.sleep(0, result={
                    'action': 'open_member_profile', 'owner_tg_id': OWNER, 'target_tg_id': MEMBER,
                }),
            )
            assert (await server.handle_action(req_profile)).status == 200
            assert app.registry.selected(OWNER, OWNER) == ws2_id
            assert app.key_input is None and app.rocket_key_input is None and app.flash_key_input is None

            ws2_cab.db.save_draft(MEMBER, 'image_upload', 'file', {})
            for i in range(31, 33):
                await app.handle_chat_update({'update_id': i, '_hub_access': MEMBER_ACCESS, 'message': {
                    'message_id': i, 'chat': {'id': MEMBER, 'type': 'private'}, 'from': {'id': MEMBER},
                    'media_group_id': 'library_album',
                    'photo': [{'file_id': f'library_{i}', 'file_unique_id': f'library_unique_{i}'}],
                }})
                app.registry.select(MEMBER, 'main')
            assert {image['file_id'] for image in ws2_cab.personal_images(MEMBER)} == {'library_31', 'library_32'}
            assert not main_cab.personal_images(MEMBER)
        finally:
            await app.close()
            store.close()

    asyncio.run(run())
