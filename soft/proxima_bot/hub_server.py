"""Authenticated internal HTTP server exposing Proxima Soft to Traffic Hub."""
from __future__ import annotations

import asyncio
import hmac
import logging
from typing import Any

from aiohttp import web

from .api import TelegramError
from .db import MAX_USER_ID
from .updates import HubUnavailable, UpdateInbox

log = logging.getLogger(__name__)


class HubHttpServer:
    """Serve internal Hub update forwarding, actions, and member summaries."""

    def __init__(
        self,
        app: Any,
        internal_token: str,
        *,
        host: str = '0.0.0.0',
        port: int = 8081,
    ) -> None:
        self.workspace_app = app
        self.internal_token = str(internal_token or '').strip()
        self.host = host
        self.port = int(port)
        self._runner: web.AppRunner | None = None
        self._site: web.TCPSite | None = None

    def _check_auth(self, request: web.Request) -> web.Response | None:
        provided = request.headers.get('X-Hub-Token', '')
        if not self.internal_token or not provided or not hmac.compare_digest(provided.encode(), self.internal_token.encode()):
            return web.json_response({'ok': False, 'error': 'unauthorized'}, status=401)
        return None

    def _inbox(self) -> UpdateInbox:
        inbox = getattr(self.workspace_app, 'inbox', None)
        if inbox is None:
            inbox = UpdateInbox(self.workspace_app)
            self.workspace_app.inbox = inbox
        return inbox

    def _member_summary(self, tg_id: int) -> dict[str, Any]:
        app = self.workspace_app
        selected_ws = app.registry.selected(tg_id, app.cfg.owner_id)
        cab = app.cabinets[selected_ws].app
        is_owner = tg_id == app.cfg.owner_id
        member = cab.db.user(tg_id) or {}
        is_active = cab.db.is_active(tg_id, app.cfg.owner_id)
        if is_owner:
            sub_label = 'владелец'
        elif is_active and member.get('expires_at'):
            sub_label = 'до ' + cab.format_date(member['expires_at'])
        elif is_active:
            sub_label = 'активна'
        elif member.get('blocked'):
            sub_label = 'ограничена в Soft'
        else:
            sub_label = 'не активна'
        return {
            'tg_id': int(tg_id),
            'workspace_id': selected_ws,
            'workspace_label': cab.cabinet_name,
            'subscription_label': sub_label,
            'is_active': bool(is_active),
            'has_draft': bool(cab.db.draft(tg_id)),
        }

    async def handle_healthz(self, _request: web.Request) -> web.Response:
        return web.json_response({'ok': True, 'mode': 'hub'})

    async def handle_hub_health(self, request: web.Request) -> web.Response:
        if (denied := self._check_auth(request)) is not None:
            return denied
        return web.json_response({
            'ok': True,
            'hub_mode': bool(self.workspace_app.cfg.hub_mode),
            'cabinets': len(self.workspace_app.cabinets),
        })

    async def handle_member_summary(self, request: web.Request) -> web.Response:
        if (denied := self._check_auth(request)) is not None:
            return denied
        raw_id = request.match_info.get('tg_id', '')
        if not raw_id.isascii() or not raw_id.isdigit():
            return web.json_response({'ok': False, 'error': 'invalid_tg_id'}, status=400)
        tg_id = int(raw_id)
        if not 0 < tg_id <= MAX_USER_ID:
            return web.json_response({'ok': False, 'error': 'invalid_tg_id'}, status=400)
        return web.json_response(self._member_summary(tg_id))

    async def handle_update(self, request: web.Request) -> web.Response:
        if (denied := self._check_auth(request)) is not None:
            return denied
        try:
            body = await request.json()
        except Exception:
            return web.json_response({'ok': False, 'error': 'invalid_json'}, status=400)
        update = body.get('update') if isinstance(body, dict) else None
        if not isinstance(update, dict) or type(update.get('update_id')) is not int or not 0 <= update['update_id'] <= MAX_USER_ID:
            return web.json_response({'ok': False, 'error': 'invalid_update'}, status=400)
        message, query = update.get('message'), update.get('callback_query')
        if (message is None) == (query is None) or not isinstance(event := query if query is not None else message, dict):
            return web.json_response({'ok': False, 'error': 'invalid_event'}, status=400)
        sender = event.get('from')
        message = query.get('message') if query is not None else message
        chat = message.get('chat') if isinstance(message, dict) else None
        actor = sender.get('id') if isinstance(sender, dict) else None
        if (type(actor) is not int or not 0 < actor <= MAX_USER_ID or not isinstance(chat, dict)
                or chat.get('type') != 'private' or type(chat.get('id')) is not int or chat['id'] != actor
                or type(message.get('message_id')) is not int
                or (query is not None and (not isinstance(query.get('data'), str) or not isinstance(query.get('id'), str)))):
            return web.json_response({'ok': False, 'error': 'invalid_private_event'}, status=400)
        # Keep transport-only metadata outside the forwarded Telegram payload.
        update = {'update_id': update['update_id'], '_hub_access': update.get('_hub_access'),
                  'callback_query' if query is not None else 'message': event}
        if not self.workspace_app.can_user_enter_soft(actor, update):
            return web.json_response({'ok': False, 'error': 'forbidden'}, status=403)
        try:
            res = self._inbox().persist_hub_update(update)
        except Exception:
            log.exception('[hub-http] Failed to persist forwarded update')
            return web.json_response({'ok': False, 'error': 'persist_failed'}, status=500)
        return web.json_response(res)

    async def handle_action(self, request: web.Request) -> web.Response:
        if (denied := self._check_auth(request)) is not None:
            return denied
        try:
            body = await request.json()
        except Exception:
            return web.json_response({'ok': False, 'error': 'invalid_json'}, status=400)
        if not isinstance(body, dict):
            return web.json_response({'ok': False, 'error': 'invalid_payload'}, status=400)
        action = body.get('action')
        if action not in ('open_home', 'open_admin', 'open_member_profile', 'suspend_draft'):
            return web.json_response({'ok': False, 'error': 'unknown_action'}, status=400)
        actor = body.get('owner_tg_id' if action == 'open_member_profile' else 'tg_id')
        if type(actor) is not int or not 0 < actor <= MAX_USER_ID:
            return web.json_response({'ok': False, 'error': 'invalid_tg_id'}, status=400)
        try:
            async with asyncio.timeout(8), self._inbox().ordered_action(actor):
                return await self._handle_ordered_action(action, body, actor)
        except (HubUnavailable, TimeoutError):
            return web.json_response({'ok': False, 'error': 'temporarily_unavailable'}, status=503)

    async def _handle_ordered_action(self, action: str, body: dict, tg_id: int) -> web.Response:
        app = self.workspace_app
        if action == 'open_home':
            claim = body.get('hub_access')
            if not app.can_user_enter_soft(tg_id, {'_hub_access': claim}) or not await app.hub_entitled(tg_id):
                return web.json_response({'ok': False, 'error': 'forbidden'}, status=403)
            selected = app.registry.selected(tg_id, app.cfg.owner_id)
            cab = app.cabinets[selected].app
            profile = body.get('profile') if isinstance(body.get('profile'), dict) else {}
            cab.db.touch_user(
                tg_id,
                str(profile.get('first_name') or ''),
                str(profile.get('last_name') or ''),
                str(profile.get('username') or ''),
            )
            if body.get('quick') is True:
                try:
                    await cab.show_home(tg_id,quick=True)
                except TelegramError as exc:
                    log.warning('[hub-http] Telegram did not deliver the home screen: HTTP %d',exc.code)
                    return web.json_response({'ok': False, 'error': 'telegram_delivery_failed'}, status=503)
                app.leave_section(tg_id)
            else:
                app.leave_section(tg_id)
                if body.get('install_bottom_keyboard'):
                    await cab.say(tg_id, '◆ Раздел TikTok · Proxima Soft.', cab.bottom_keyboard())
                await cab.show_home(tg_id)
            return web.json_response({'ok': True, 'workspace': selected})

        if action == 'open_admin':
            if tg_id != app.cfg.owner_id:
                return web.json_response({'ok': False, 'error': 'forbidden'}, status=403)
            app.leave_section(tg_id)
            selected = app.registry.selected(tg_id, app.cfg.owner_id)
            cab = app.cabinets[selected].app
            if body.get('install_bottom_keyboard'):
                await cab.say(tg_id, '◆ Раздел TikTok · Proxima Soft.', cab.bottom_keyboard())
            await cab.admin_dashboard(tg_id)
            return web.json_response({'ok': True, 'workspace': selected})

        if action == 'open_member_profile':
            owner_tg_id = body.get('owner_tg_id')
            target_tg_id = body.get('target_tg_id')
            if (
                type(owner_tg_id) is not int
                or owner_tg_id != app.cfg.owner_id
                or type(target_tg_id) is not int
                or not 0 < target_tg_id <= MAX_USER_ID
            ):
                return web.json_response({'ok': False, 'error': 'forbidden'}, status=403)
            selected = app.registry.selected(target_tg_id, app.cfg.owner_id)
            cab = app.cabinets[selected].app
            app.leave_section(owner_tg_id)
            if body.get('install_bottom_keyboard'):
                await cab.say(owner_tg_id, '◆ Раздел TikTok · Proxima Soft.', cab.bottom_keyboard())
            await cab.admin_user(owner_tg_id, target_tg_id)
            app.registry.select(owner_tg_id, selected)
            return web.json_response({'ok': True, 'workspace': selected})

        app.leave_section(tg_id)
        return web.json_response({'ok': True})

    def build_web_app(self) -> web.Application:
        web_app = web.Application()
        web_app.add_routes([
            web.get('/healthz', self.handle_healthz),
            web.get('/internal/hub/health', self.handle_hub_health),
            web.get('/internal/hub/member/{tg_id}', self.handle_member_summary),
            web.post('/internal/hub/update', self.handle_update),
            web.post('/internal/hub/action', self.handle_action),
        ])
        return web_app

    async def start(self) -> int:
        if len(self.internal_token) < 32 or self.internal_token.upper().startswith(('PUT_', 'CHANGE_ME')):
            raise ValueError('Set PROXIMA_HUB_INTERNAL_TOKEN to at least 32 random characters')
        web_app = self.build_web_app()
        self._runner = web.AppRunner(web_app, access_log=None, handler_cancellation=True)
        await self._runner.setup()
        self._site = web.TCPSite(self._runner, self.host, self.port)
        await self._site.start()
        bound_port = self.port
        if self._site._server and self._site._server.sockets:
            bound_port = int(self._site._server.sockets[0].getsockname()[1])
        log.info('[hub-http] Listening on %s:%d', self.host, bound_port)
        return bound_port

    async def stop(self) -> None:
        if self._runner is not None:
            await self._runner.cleanup()
            self._runner = None
            self._site = None
