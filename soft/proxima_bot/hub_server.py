"""Authenticated internal HTTP server exposing Proxima Soft to Traffic Hub."""
from __future__ import annotations

import asyncio
import hmac
import logging
import time
from typing import Any

from aiohttp import web

from .api import ApiError, TelegramError, hub_screen
from .db import ACTIVE_STATES, MAX_USER_ID, now
from .message_privacy import neutral_text
from .proxy_traffic import GB, format_proxy_bytes, free_proxy_allowance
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
        counts = cab.db.task_counts(tg_id)
        has_pool=cab.has_order_pool(tg_id)
        cached = cab._home_stats_cache.get('owner' if is_owner else f'user:{tg_id}')
        return {
            'tg_id': int(tg_id),
            'workspace_id': selected_ws,
            'workspace_label': cab.cabinet_name if is_owner else neutral_text(cab.cabinet_name),
            'member_exists': bool(member),
            'subscription_label': sub_label,
            'is_active': bool(is_active),
            'is_blocked': bool(member.get('blocked')),
            'has_draft': has_pool and bool(cab.resumable_order(tg_id)),
            'can_create_order': (is_active and has_pool) or cab.likes_available_for_user(tg_id),
            'queued_orders': counts.get('queued', 0),
            'account_count': len(cab.db.account_ids(tg_id)),
            'available_accounts': cached[1].get('available_accounts') if cached else None,
            'active_orders': sum(counts.get(state, 0) for state in ACTIVE_STATES),
        }

    async def handle_healthz(self, _request: web.Request) -> web.Response:
        return web.json_response({'ok': True, 'mode': 'hub'})

    async def handle_hub_health(self, request: web.Request) -> web.Response:
        if (denied := self._check_auth(request)) is not None:
            return denied
        app = self.workspace_app
        attention = {}
        queues = []
        timestamp = now()
        for cabinet in app.cabinets.values():
            cabinet_app = cabinet.app
            queues.append({
                'workspace': cabinet_app.cabinet_name,
                'status': cabinet_app._queue_status(cabinet_app.db.dispatch_paused()),
            })
            for key, count in cabinet_app.attention_counts(timestamp).items():
                if key != 'entry':
                    attention[key] = attention.get(key, 0) + count
        return web.json_response({
            'ok': True,
            'dispatch': app.cfg.dispatch_enabled,
            'queues': queues,
            'attention': attention,
            'hub_mode': bool(self.workspace_app.cfg.hub_mode),
            'cabinets': len(self.workspace_app.cabinets),
            'delivery': (self.workspace_app.notification_outbox.delivery_summary()
                         if hasattr(self.workspace_app, 'notification_outbox') else {}),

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
        summary = self._member_summary(tg_id)
        if request.query.get('view') == 'workspace' and summary['is_active']:
            cabinet = self.workspace_app.cabinets[summary['workspace_id']].app
            async def account_metrics():
                try:
                    return await asyncio.wait_for(cabinet.get_main_menu_data(tg_id), timeout=2.6)
                except (ApiError, TimeoutError):
                    return {}

            metrics, proxy = await asyncio.gather(account_metrics(), self._workspace_proxy_summary(cabinet, tg_id))
            if metrics.get('total_accounts') is not None and not metrics.get('accounts_unavailable'):
                summary['account_count'] = metrics['total_accounts']
                summary['available_accounts'] = metrics.get('available_accounts')
            counts = cabinet.db.task_counts(tg_id)
            summary['running_orders'] = sum(counts.get(state, 0) for state in ('running', 'starting'))
            summary['paused_orders'] = counts.get('paused', 0)
            summary['workspace_proxy'] = proxy
        return web.json_response(summary)

    async def _workspace_proxy_summary(self, cabinet, uid):
        mode = cabinet.db.order_proxy_mode(uid)
        if mode == 'personal':
            if getattr(cabinet,'flash_store_hidden',False):
                used = cabinet.db.proxy_overview(uid)['personal']
                return {'state':'neutral','text':'Свои прокси · расход за месяц '+format_proxy_bytes(used)}
            managed = getattr(cabinet, 'flash_lite', None)
            plans = [(row['source'], row['plan_id']) for row in cabinet.db.conn.execute('''
                SELECT DISTINCT i.source,i.plan_id FROM flash_lite_imports i
                JOIN flash_lite_lines l USING(client_id) WHERE i.user_id=? AND i.registered=1''', (uid,))] if managed else []
            if not plans:
                return {'state': 'neutral', 'text': 'Личные прокси · остаток не измеряется'}

            async def refresh_balances():
                await managed.warm_usage(plans)
                slots = asyncio.Semaphore(4)

                async def read(plan):
                    async with slots:
                        await managed.usage(*plan)

                await asyncio.gather(*(read(plan) for plan in plans))

            try:
                await asyncio.wait_for(refresh_balances(), timeout=1.8)
            except (ApiError, TimeoutError):
                pass
            balances = [managed.balances.get(plan, (0, None)) for plan in plans]
            if any(expires <= now() or not usage or usage.remaining is None for expires, usage in balances):
                return {'state': 'warning', 'text': 'Уточняем остаток личного трафика'}
            active = [usage for _, usage in balances if usage.status == 'active']
            if not active:
                return {'state': 'warning', 'text': 'Нет активных пакетов личного трафика'}
            remaining = sum(usage.remaining for usage in active)
            label = 'Личные прокси · осталось ' + format_proxy_bytes(remaining)
            queued = sum(usage.queued or 0 for usage in active)
            if queued and not remaining:
                return {'state': 'warning', 'text': f'Личные прокси · {format_proxy_bytes(queued)} ждёт активации'}
            if queued:
                label += f' · ждёт активации {format_proxy_bytes(queued)}'
        elif mode in ('shared', 'purchased'):
            if cabinet.owner(uid):
                return {'state': 'neutral', 'text': 'Прокси кабинета'}
            stats = cabinet.db.proxy_overview(uid)
            allowance = free_proxy_allowance(stats, mode)
            if allowance is None:
                return {'state': 'neutral', 'text': 'Прокси кабинета · без месячного лимита'}
            remaining = max(0, allowance - (stats['used'] - stats['personal'])) + stats['credit']
            if not remaining and (purchases:=getattr(cabinet,'pending_proxy_purchases',lambda _uid:())(uid)):
                text='оплачены, ждут пополнения' if any(row['state']=='waiting' for row in purchases) else 'запрошен возврат'
                return {'state':'warning','text':'Обычные прокси · '+text}
            label = 'Кабинет · осталось ' + format_proxy_bytes(remaining)
        else:
            return {'state': 'warning', 'text': 'Нужно выбрать источник прокси'}
        return {'state': 'error' if not remaining else 'warning' if remaining < GB // 2 else 'ready', 'text': label}

    async def handle_traffic_link_subscriptions(self, request: web.Request) -> web.Response:
        if (denied := self._check_auth(request)) is not None:
            return denied
        cutoff = int(time.time()) - 3600
        subscriptions = {}
        for workspace, cabinet in self.workspace_app.cabinets.items():
            for row in cabinet.app.db.conn.execute(
                "SELECT user_id, expires_at FROM users WHERE blocked=0 AND expires_at>?", (cutoff,)
            ):
                if not self.workspace_app.registry.can_open(workspace, row["user_id"], self.workspace_app.cfg.owner_id):
                    continue
                uid = str(row["user_id"])
                subscriptions[uid] = max(subscriptions.get(uid, 0), row["expires_at"])
        return web.json_response({"subscriptions": subscriptions})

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
        visit = query is not None and query['data'].startswith('wc:') and update.get('_hub_visit') is True
        restore = visit and query['data'].startswith('wc:r:') and update.get('_hub_back') is True
        update = {'update_id': update['update_id'], '_hub_access': update.get('_hub_access'),
                  'callback_query' if query is not None else 'message': event}
        if visit:
            update['_hub_visit'] = True
        if restore:
            update['_hub_back'] = True
        if not self.workspace_app.can_user_enter_soft(actor, update):
            return web.json_response({'ok': False, 'error': 'forbidden'}, status=403)
        try:
            res = self._inbox().persist_hub_update(update)
        except Exception:
            log.exception('[hub-http] Failed to persist forwarded update')
            return web.json_response({'ok': False, 'error': 'persist_failed'}, status=500)
        return web.json_response(res)

    async def _render_hub_screen(self, cab, actor, message_id, render, *, edit_only=False):
        old_id = message_id if type(message_id) is int and message_id > 0 else None
        if old_id and not edit_only:
            for cabinet in self.workspace_app.cabinets.values():
                await cabinet.app.live_cards.leave_message(actor, old_id)
        screen = {"chat_id": actor}
        scope = hub_screen.set(screen)
        target = cab.tg.edit_in_place(actor, old_id, edit_only=True) if old_id and edit_only else (
            cab.tg.edit_in_place(actor, old_id) if old_id else None
        )
        try:
            await render()
        finally:
            if target is not None:
                cab.tg.reset_edit(target)
            hub_screen.reset(scope)
        new_id = screen.get("message_id")
        if not new_id:
            raise TelegramError(503, "Hub screen was not delivered")
        if old_id and new_id != old_id:
            try:
                await cab.tg.call("deleteMessage", {"chat_id": actor, "message_id": old_id}, timeout=1.5)
            except TelegramError:
                log.debug("Previous Hub screen could not be removed")
        return new_id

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
        if action not in ('open_home', 'open_admin', 'open_member_profile', 'open_member_access', 'suspend_draft', 'grant_subscription',
                          'open_create', 'resume_order', 'open_accounts', 'open_subscription', 'open_attention',
                          'open_billing', 'open_analytics', 'open_account_list', 'open_proxies',
                          'prepare_home_refresh', 'apply_home_refresh'):
            return web.json_response({'ok': False, 'error': 'unknown_action'}, status=400)
        actor = body.get('owner_tg_id' if action in ('open_member_profile', 'open_member_access') else 'tg_id')
        if type(actor) is not int or not 0 < actor <= MAX_USER_ID:
            return web.json_response({'ok': False, 'error': 'invalid_tg_id'}, status=400)
        try:
            if action == 'prepare_home_refresh':
                async with asyncio.timeout(7):
                    return await self._refresh_home(body, actor, prepare=True)
            async with asyncio.timeout(8), self._inbox().ordered_action(actor):
                return await self._handle_ordered_action(action, body, actor)
        except (ApiError, HubUnavailable, TimeoutError):
            return web.json_response({'ok': False, 'error': 'temporarily_unavailable'}, status=503)
        except TelegramError as exc:
            log.warning("Hub screen delivery failed with Telegram status %s", exc.code)
            return web.json_response({'ok': False, 'error': 'telegram_delivery_failed'}, status=503)

    async def _refresh_home(self, body: dict, tg_id: int, *, prepare: bool) -> web.Response:
        app = self.workspace_app
        workspace = app.registry.selected(tg_id, app.cfg.owner_id)
        message_id = body.get('message_id')
        if (body.get('workspace') != workspace or type(message_id) is not int or message_id <= 0
                or app.registry.message_workspace(tg_id, message_id) != workspace):
            return web.json_response({'ok': False, 'error': 'screen_changed'}, status=409)
        if not await app.hub_entitled(tg_id):
            return web.json_response({'ok': False, 'error': 'forbidden'}, status=403)
        cabinet = app.cabinets[workspace].app
        if prepare:
            try:
                await asyncio.wait_for(cabinet.get_main_menu_data(tg_id), timeout=6.0)
            except (ApiError, TimeoutError):
                cache_key = 'owner' if tg_id == app.cfg.owner_id else f'user:{tg_id}'
                if not cabinet._home_stats_cache.get(cache_key):
                    cabinet._home_stats_cache[cache_key] = (
                        time.monotonic(),
                        {
                            'total_accounts': len(cabinet.db.account_ids(tg_id)),
                            'available_accounts': None,
                            'accounts_unavailable': tg_id == app.cfg.owner_id,
                            'stats_unavailable': True,
                        },
                    )
        else:
            await self._render_hub_screen(
                cabinet, tg_id, message_id, lambda: cabinet.show_home(tg_id, quick=True), edit_only=True,
            )
        return web.json_response({'ok': True})

    async def _handle_ordered_action(self, action: str, body: dict, tg_id: int) -> web.Response:
        app = self.workspace_app
        if action == 'apply_home_refresh':
            return await self._refresh_home(body, tg_id, prepare=False)
        if action == 'grant_subscription':
            owner, revision, workspace, days = (body.get(key) for key in ('owner_tg_id', 'revision', 'workspace', 'days'))
            if type(owner) is not int or owner != app.cfg.owner_id or tg_id == owner:
                return web.json_response({'ok': False, 'error': 'forbidden'}, status=403)
            if (type(revision) is not int or revision < 0 or type(days) is not int
                    or days not in (7, 30, 90) or not isinstance(workspace, str)):
                return web.json_response({'ok': False, 'error': 'invalid_payload'}, status=400)
            claim = await app.hub_get(f'access/{tg_id}')
            if (claim.get('is_approved') is not True or claim.get('is_blocked') is not False
                    or claim.get('soft_access_revision') != revision
                    or not app.registry.can_open(workspace, tg_id, owner)):
                return web.json_response({'ok': False, 'error': 'access_changed'}, status=409)
            cabinet = app.cabinets[workspace].app
            try:
                until = cabinet.db.grant_hub_subscription(tg_id, owner, revision, days)
            except (ValueError, PermissionError):
                return web.json_response({'ok': False, 'error': 'subscription_conflict'}, status=409)
            return web.json_response({'ok': True, 'until': cabinet.format_date(until)})
        if action in ('open_home', 'open_create', 'resume_order', 'open_accounts', 'open_subscription',
                      'open_account_list', 'open_proxies'):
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
            quick = body.get('quick') is True
            cache_key = 'owner' if tg_id == app.cfg.owner_id else f'user:{tg_id}'
            cached = cab._home_stats_cache.get(cache_key)
            refresh_pending = action == 'open_home' and quick and (
                not cached or time.monotonic() - cached[0] >= 20
            )
            render = {
                'open_create': lambda: cab.create(tg_id),
                'resume_order': lambda: cab.wizard_action(tg_id, 'wiz_continue'),
                'open_accounts': lambda: cab.account_imports.start(tg_id, tg_id)
                if cab.db.is_active(tg_id, app.cfg.owner_id) else cab.access(tg_id),
                'open_subscription': lambda: cab.access(tg_id),
                'open_account_list': lambda: cab.accounts(tg_id),
                'open_proxies': lambda: cab.proxies(tg_id),
            }.get(action, lambda: cab.show_home(tg_id, quick=quick))
            if body.get('install_bottom_keyboard'):
                await cab.say(tg_id, '🎬 Кабинет TikTok', cab.bottom_keyboard())
            message_id = await self._render_hub_screen(cab, tg_id, body.get('message_id'), render)
            if action == 'open_home':
                app.leave_section(tg_id)
            return web.json_response({'ok': True, 'workspace': selected, 'message_id': message_id,
                                      'refresh_pending': refresh_pending})

        if action in ('open_admin', 'open_attention', 'open_billing', 'open_analytics'):
            if tg_id != app.cfg.owner_id:
                return web.json_response({'ok': False, 'error': 'forbidden'}, status=403)
            selected = app.registry.selected(tg_id, app.cfg.owner_id)
            cab = app.cabinets[selected].app
            render = {
                'open_attention': cab.admin_attention, 'open_billing': cab.payment_admin,
                'open_analytics': cab.analysis_screen,
            }.get(action, cab.admin_dashboard)
            message_id = await self._render_hub_screen(cab, tg_id, body.get('message_id'), lambda: render(tg_id))
            app.leave_section(tg_id)
            return web.json_response({'ok': True, 'workspace': selected, 'message_id': message_id})

        if action in ('open_member_profile', 'open_member_access'):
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
            if not cab.db.user(target_tg_id):
                return web.json_response({'ok': False, 'error': 'member_not_found'}, status=404)
            render_member = cab.admin_user_access if action == 'open_member_access' else cab.admin_user
            message_id = await self._render_hub_screen(
                cab, owner_tg_id, body.get('message_id'),
                lambda: render_member(owner_tg_id, target_tg_id, hub_return=body.get('return_to')),
            )
            app.leave_section(owner_tg_id)
            app.registry.select(owner_tg_id, selected)
            return web.json_response({'ok': True, 'workspace': selected, 'message_id': message_id})

        await app.suspend_section(tg_id)
        return web.json_response({'ok': True})

    async def handle_notifications(self, request: web.Request) -> web.Response:
        if (denied := self._check_auth(request)) is not None:
            return denied
        raw_id = request.match_info['tg_id']
        if not raw_id.isascii() or not raw_id.isdigit() or len(raw_id) > 19 or not 0 < int(raw_id) <= MAX_USER_ID:
            raise web.HTTPBadRequest()
        uid = int(raw_id)
        try:
            if not await self.workspace_app.hub_entitled(uid):
                raise web.HTTPForbidden()
        except HubUnavailable:
            raise web.HTTPServiceUnavailable()
        outbox = self.workspace_app.notification_outbox
        if request.method == 'POST':
            outbox.mark_read(uid)
            return web.json_response({'ok': True})
        try:
            if 'id' in request.query:
                notice_id = int(request.query['id'])
                if not 0 < notice_id < 2**63:
                    raise ValueError("Invalid notification id")
                return web.json_response({'notice': outbox.detail_for(uid, notice_id)})
            page = max(0, min(10_000, int(request.query.get('page', 0))))
            raw_offset = request.query.get('offset')
            offset = max(0, min(80_000, int(raw_offset))) if raw_offset is not None else None
            raw_ceiling = request.query.get('through_id')
            ceiling = int(raw_ceiling) if raw_ceiling is not None else None
            if ceiling is not None and not 0 <= ceiling < 2**63:
                raise ValueError("Invalid notification upper bound")
        except (ValueError, OverflowError):
            raise web.HTTPBadRequest()
        return web.json_response({'notices': outbox.list_for(uid, page, offset=offset, through_id=ceiling)})

    def build_web_app(self) -> web.Application:
        web_app = web.Application()
        web_app.add_routes([
            web.get('/healthz', self.handle_healthz),
            web.get('/internal/hub/health', self.handle_hub_health),
            web.get('/internal/hub/member/{tg_id}', self.handle_member_summary),
            web.get('/internal/hub/traffic-link-subscriptions', self.handle_traffic_link_subscriptions),
            web.get('/internal/hub/notifications/{tg_id}', self.handle_notifications),
            web.post('/internal/hub/notifications/{tg_id}', self.handle_notifications),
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
