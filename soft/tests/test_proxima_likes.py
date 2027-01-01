"""Comprehensive unit and integration tests for Proxima Likes & Soft commentlike."""
from __future__ import annotations

import asyncio
import json
import sqlite3
import tempfile
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import aiohttp
import pytest

from proxima_bot.advanced_db import ExtendedStore
from proxima_bot.config import Config
from proxima_bot.extended import ProximaApp
from proxima_bot.hub_server import HubHttpServer
from proxima_bot.likes_api import (
    BoostAddResult,
    BoostClient,
    CryptoPayClient,
    InputValidationError,
    extract_canonical_video,
    redact_likes_text,
    resolve_tiktok_video_input,
    validate_comment_author,
)
from proxima_bot.likes_service import LikesService
from proxima_bot.likes_store import (
    AccountSwitchBlockedError,
    DuplicateUnknownTargetError,
    LikesStore,
    LikesStoreError,
    LossRateConfirmationRequired,
    exact_rub_k,
    price_k,
    rub_display,
)
from proxima_bot.updates import UpdateInbox
from proxima_bot.workspace_app import WorkspaceApp
from test_extended import FakeAPI, FakeTG, new_app, seed_approved_template
from test_workspaces import Transport


OWNER = 99
U1 = 11
U2 = 22
VIDEO = 'https://www.tiktok.com/@creator/video/7400000000000000001'
COMMENT = f'{VIDEO}?comment_id=7400000000000000999'
REPLY = f'{VIDEO}?comment_id=7400000000000000999&reply_id=7400000000000000888'
SHORT_VIDEO = 'https://vm.tiktok.com/ZMTestShort1/'
VT_SHORT_VIDEO = 'https://vt.tiktok.com/ZMTestShort2/'
ANONYMOUS_VIDEO = 'https://www.tiktok.com/@/video/7400000000000000001'
SHARE_VIDEO = 'https://www.tiktok.com/share/video/7400000000000000001'


class FakeShortResponse:
    status = 302

    def __init__(self, location):
        self.headers = {'Location': location}

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        pass


class FakeShortSession:
    def __init__(self, *targets):
        self.targets = list(targets)
        self.urls = []

    def get(self, url, **kwargs):
        assert kwargs['allow_redirects'] is False
        self.urls.append(url)
        return FakeShortResponse(self.targets.pop(0))


class FakeBoost:
    def __init__(self, balance_rub: str = '400.00', *, currency: str = 'RUB', sup_rate: str = '45', min_q: int = 50, max_q: int = 1000000):
        self.balance_rub = balance_rub
        self.currency = currency
        self.sup_rate = sup_rate
        self.min_q = min_q
        self.max_q = max_q
        self.service_name = 'TikTok Comment Likes'
        self.balance_fail = False
        self.add_calls: list[dict] = []
        self.add_mode = 'accept'  # 'accept' | 'reject' | 'unknown' | 'raise'
        self.next_ext_id = 5001
        self.statuses: dict[int, dict] = {}
        self.recent: list[dict] = []

    async def balance(self, token: str):
        if self.balance_fail:
            from proxima_bot.likes_api import BoostApiError
            raise BoostApiError(f'network failed for ?key={token}')
        if self.currency != 'RUB':
            from proxima_bot.likes_api import BoostApiError
            raise BoostApiError(f'Баланс в {self.currency}')
        dec = (Decimal(self.balance_rub) * 100).to_integral_value()
        return int(dec), 'RUB'

    async def validated_comment_likes_service(self, token: str, *, service_id: int = 5):
        if 'likes' not in self.service_name.lower() or 'tiktok' not in self.service_name.lower():
            from proxima_bot.likes_api import BoostApiError
            raise BoostApiError('Услуга не соответствует лайкам комментариев')
        return {
            'service_id': service_id,
            'name': self.service_name,
            'rate_k': exact_rub_k(self.sup_rate),
            'min_qty': self.min_q,
            'max_qty': self.max_q,
            'currency': 'RUB',
        }

    async def add_once(self, token: str, claimed_order: dict) -> BoostAddResult:
        self.add_calls.append(dict(claimed_order))
        if self.add_mode == 'raise':
            raise RuntimeError(f'crash with ?key={token}')
        if self.add_mode == 'reject':
            return BoostAddResult('definitely_rejected', safe_reason='invalid_username')
        if self.add_mode == 'unknown':
            return BoostAddResult('unknown', safe_reason='gateway_timeout')
        ext_id = self.next_ext_id
        self.next_ext_id += 1
        return BoostAddResult('accepted', external_id=ext_id, metadata_json=json.dumps({'order': ext_id}))

    async def status(self, token: str, external_id: int, *, ordered_quantity: int, expected_currency: str = 'RUB'):
        st = self.statuses.get(external_id, {'status': 'In progress', 'charge': None})
        raw_status = str(st.get('status', 'In progress'))
        mapped = {
            'Pending': 'accepted', 'In progress': 'running', 'Completed': 'completed',
            'Partial': 'partial', 'Canceled': 'canceled', 'Error': 'error',
        }[raw_status]
        deliv = None
        prov = 'unknown'
        if 'delivered' in st and st['delivered'] is not None:
            deliv = int(st['delivered'])
            prov = 'reported'
        elif 'remains' in st and st['remains'] is not None:
            deliv = ordered_quantity - int(st['remains'])
            prov = 'reported'
        charge_k = exact_rub_k(str(st['charge'])) if st.get('charge') is not None else None
        return {
            'provider_status': mapped,
            'raw_status': raw_status,
            'charge_k': charge_k,
            'delivered': deliv,
            'delivered_provenance': prov,
            'raw_json': json.dumps({'order': external_id, **st}),
        }

    async def recent_orders(self, token: str, *, limit: int = 50):
        return list(self.recent)


class FakeCryptoPay:
    def __init__(self):
        self.next_inv_id = 8000
        self.invoices: dict[int, dict] = {}
        self.create_mode = 'ok'  # 'ok' | 'timeout' | 'reject' | 'timeout_created'
        self.create_calls = 0

    async def get_me(self, token: str, *, testnet: bool = False):
        return {'app_id': 9001 if testnet else 1001, 'name': 'LikesPay', 'payment_processing_bot_username': 'CryptoTestnetBot' if testnet else 'CryptoBot'}

    async def create_invoice(self, token: str, *, testnet: bool, amount_k: int, opaque_payload: str, expires_in: int = 1800):
        self.create_calls += 1
        if self.create_mode == 'reject':
            from proxima_bot.likes_api import CryptoPayRejected
            raise CryptoPayRejected('AMOUNT_TOO_SMALL')
        bot_path = 'CryptoTestnetBot' if testnet else 'CryptoBot'
        inv_id = self.next_inv_id
        self.next_inv_id += 1
        inv = {
            'invoice_id': inv_id,
            'status': 'active',
            'currency_type': 'fiat',
            'fiat': 'RUB',
            'amount': f'{amount_k // 100}.{amount_k % 100:02d}',
            'payload': opaque_payload,
            'bot_invoice_url': f'https://t.me/{bot_path}?start=IV{inv_id}',
            'expiration_date': '2030-01-01T00:00:00Z',
        }
        if self.create_mode in ('timeout', 'timeout_created'):
            if self.create_mode == 'timeout_created':
                self.invoices[inv_id] = inv
            from proxima_bot.likes_api import CryptoPayUnavailable
            raise CryptoPayUnavailable('timeout')
        self.invoices[inv_id] = inv
        return inv

    async def get_invoices(self, token: str, *, testnet: bool, invoice_ids=None, offset: int = 0, count: int = 50):
        items = list(self.invoices.values())
        if invoice_ids:
            wanted = set(invoice_ids)
            return [it for it in items if it['invoice_id'] in wanted]
        return items[offset:offset + count]


async def setup_configured_app(*, boost_balance='400.00', pool_for_member=True):
    db = ExtendedStore(':memory:')
    tg = FakeTG()
    api = FakeAPI()
    if pool_for_member:
        db.assign(U1, 'acc1')
        db.assign(U2, 'acc2')
    db.grant(U1, 30)
    db.grant(U2, 30)
    db.touch_user(OWNER, 'Owner', '', 'owner')
    db.touch_user(U1, 'WorkerOne', '', 'worker1')
    db.touch_user(U2, 'WorkerTwo', '', 'worker2')
    app = ProximaApp(Config('bot_tok', 'up_tok', OWNER), db, tg, api)
    boost = FakeBoost(boost_balance)
    cp = FakeCryptoPay()
    app.likes_service.boost = boost
    app.likes_service.crypto_pay = cp

    await app.likes_service.verify_and_save_boost_key('boost_secret_abc123')
    await app.likes_service.verify_and_save_cp_key('12345:AAFakeCryptoPaySecretTokenValue12345', network='mainnet')
    app.likes_store.set_enabled(True, 1000)
    return app, boost, cp


def buttons_of(app) -> list[tuple[str, str]]:
    out = []
    kb = app.tg.out[-1][2] or {}
    for row in kb.get('inline_keyboard', []):
        for b in row:
            out.append((b['text'], b.get('callback_data') or b.get('url', '')))
    return out


def cb_matching(app, prefix: str) -> str:
    return next(cb for _, cb in buttons_of(app) if cb.startswith(prefix))


# 1. Navigation & Draft Preservation
def test_navigation_pool_vs_no_pool_and_soft_draft_preservation():
    async def run():
        app, _, _ = await setup_configured_app(pool_for_member=False)
        # No pool: New Order offers comment likes without pool AND account upload
        await app.create(U1)
        cbs = {cb for _, cb in buttons_of(app)}
        assert {'new:commentlike', 'acctimp:self'} <= cbs

        await app.callback(U1, {'data': 'new:commentlike'})
        assert 'Proxima Likes' in app.tg.out[-1][1]
        assert {cb for _, cb in buttons_of(app)} >= {'pl:intro', 'pl:soft', 'create'}

        # Clicking Soft without pool shows pool-needed + link to Proxima Likes
        await app.callback(U1, {'data': 'pl:soft'})
        assert {'acctimp:self', 'pl:intro', 'pl:menu'} <= {cb for _, cb in buttons_of(app)}

        # Grant pool to U1, start Soft draft, then switch to Proxima Likes topup and back -> Soft draft intact!
        app.db.assign(U1, 'acc1')
        app.save_wizard_step(U1, 'publish', 'comments', {'name': 'KeepMe', 'videos': [VIDEO]})
        await app.callback(U1, {'data': 'pl:intro'})
        await app.callback(U1, {'data': 'pl:new'})
        await app.handle({'update_id': 1, 'message': {'message_id': 1, 'chat': {'id': U1, 'type': 'private'}, 'from': {'id': U1}, 'text': VIDEO}})
        await app.handle({'update_id': 2, 'message': {'message_id': 2, 'chat': {'id': U1, 'type': 'private'}, 'from': {'id': U1}, 'text': '@comment_author'}})
        await app.callback(U1, {'data': 'pl:pickq:50'})
        assert '2,50 ₽' in app.tg.out[-1][1]
        # Insufficient balance -> open topup -> return to same quote
        await app.callback(U1, {'data': 'pl:topup:quote'})
        await app.callback(U1, {'data': 'pl:backtop'})
        assert 'Проверь заказ' in app.tg.out[-1][1]
        # Soft draft untouched!
        assert app.db.draft(U1)['data']['name'] == 'KeepMe'
        # Back from Soft selector returns to method selector
        await app.callback(U1, {'data': 'pl:soft'})
        assert '↶ Способ заказа' in {lbl for lbl, _ in buttons_of(app)}
        back_cb = cb_matching(app, 'wiz:back:')
        await app.callback(U1, {'data': back_cb})
        assert 'Лайки комментариев' in app.tg.out[-1][1]
        assert {'pl:intro', 'pl:soft', 'create'} <= {cb for _, cb in buttons_of(app)}

    asyncio.run(run())


# 2. Tokora payload, likesPerItem cap & proxy copy decision
def test_tokora_commentlike_caps_proxy_copy_and_bypasses():
    async def run():
        app, _, _ = await setup_configured_app(pool_for_member=True)
        # Personal vs Purchased vs Shared proxy label rules
        app.db.proxy_mode_for = lambda uid: 'personal'
        app.db.order_proxy_mode = lambda uid: 'personal'
        assert app.soft_proxy_source_label(U1) == 'Твои прокси'
        app.db.order_proxy_mode = lambda uid: 'purchased'
        assert app.soft_proxy_source_label(U1) == 'Твой пакет прокси'
        assert 'твои прокси' not in app.soft_proxy_source_label(U1).lower()
        app.db.order_proxy_mode = lambda uid: 'shared'
        assert 'твои прокси' not in app.soft_proxy_source_label(U1).lower()

        # Lower likesPerItem cap enforced
        app.db.set_order_volume_cap(OWNER, 'likesPerItem', 25)
        await app.callback(U1, {'data': 'pl:soft'})
        assert 'До 25 лайков на комментарий' in app.tg.out[-1][1]
        await app.handle({'update_id': 3, 'message': {'message_id': 3, 'chat': {'id': U1, 'type': 'private'}, 'from': {'id': U1}, 'text': COMMENT}})
        # Try above cap -> rejected
        await app.handle({'update_id': 4, 'message': {'message_id': 4, 'chat': {'id': U1, 'type': 'private'}, 'from': {'id': U1}, 'text': '30'}})
        assert '30' != str(app.db.draft(U1)['data'].get('likes'))
        await app.handle({'update_id': 5, 'message': {'message_id': 5, 'chat': {'id': U1, 'type': 'private'}, 'from': {'id': U1}, 'text': '20'}})
        await app.callback(U1, {'data': cb_matching(app, 'wiz:skip:')})
        await app.callback(U1, {'data': cb_matching(app, 'wiz:skip:')})
        await app.callback(U1, {'data': cb_matching(app, 'wiz:submit:')})
        # Check queued Tokora task payload respects 25 cap and single target representation
        task = app.db.recent_tasks(U1, 1)[0]
        payload = json.loads(task['payload_json'])
        assert payload['kind'] == 'commentlike'
        assert payload['likeLinks'] == [COMMENT]
        assert 'commentTargets' not in payload
        assert payload['likesPerComment'] == 20
        assert task['task_id']  # requestId exists on TaskStart via worker

    asyncio.run(run())


# 3. URL & Author validation + bounded short links + single wire add_once
def test_validation_short_link_resolver_and_single_wire_add():
    async def run():
        assert validate_comment_author('@Comment_Author1') == ('comment_author1', '@Comment_Author1')
        for bad in ('@@double', 'two words', 'https://tiktok.com/@a', 'a/b', 'x'):
            with pytest.raises(InputValidationError):
                validate_comment_author(bad)

        canon, vid, _ = extract_canonical_video(VIDEO + '?is_from_webapp=1')
        assert vid == '7400000000000000001'
        for bad_url in (
            'http://www.tiktok.com/@a/video/7400000000000000001',
            COMMENT,
            REPLY,
            'https://evil.example/@a/video/7400000000000000001',
            'https://user:pass@www.tiktok.com/@a/video/7400000000000000001',
            'https://127.0.0.1/@a/video/7400000000000000001',
            VIDEO + '#fragment',
        ):
            with pytest.raises(InputValidationError):
                extract_canonical_video(bad_url)

        # Standard video links and anonymous TikTok redirects identify the same video.
        assert extract_canonical_video(ANONYMOUS_VIDEO) == (
            SHARE_VIDEO, vid, f'video/{vid}',
        )
        good_sess = FakeShortSession(VIDEO)
        assert await resolve_tiktok_video_input(SHORT_VIDEO, session=good_sess) == (
            VIDEO, vid, '@creator/video/' + vid,
        )
        assert good_sess.urls == [SHORT_VIDEO]

        vt_sess = FakeShortSession(ANONYMOUS_VIDEO + '?_r=1&_t=share')
        assert await resolve_tiktok_video_input(VT_SHORT_VIDEO, session=vt_sess) == (
            SHARE_VIDEO, vid, 'video/' + vid,
        )
        assert vt_sess.urls == [VT_SHORT_VIDEO]
        # Relative and scheme-relative Location headers are resolved on allowed hosts.
        mid = 'https://www.tiktok.com/t/ZMTestShort3/'
        chain = FakeShortSession('//www.tiktok.com/t/ZMTestShort3/', '/@/video/' + vid)
        assert (await resolve_tiktok_video_input(VT_SHORT_VIDEO, session=chain))[0] == SHARE_VIDEO
        assert chain.urls == [VT_SHORT_VIDEO, mid]

        # No external redirect, credentials, malformed port, or comment target may be followed.
        for target in ('https://evil.example/steal', '//evil.example/steal',
                       'https://www.tiktok.com:invalid/video/' + vid,
                       'https://@www.tiktok.com/video/' + vid, COMMENT,
                       REPLY, 'https://www.tiktok.com/?video_id=' + vid):
            bad_sess = FakeShortSession(target)
            with pytest.raises(InputValidationError):
                await resolve_tiktok_video_input(SHORT_VIDEO, session=bad_sess)
            assert bad_sess.urls == [SHORT_VIDEO]
        # Hostile arbitrary domain fails BEFORE any session.get call.
        hostile_sess = FakeShortSession(VIDEO)
        with pytest.raises(InputValidationError):
            await resolve_tiktok_video_input('https://internal.local/admin', session=hostile_sess)
        assert hostile_sess.urls == []

        # Prove real aiohttp.ClientSession on BoostClient.add_once performs STRICTLY 1 attempt on disconnect!
        hits = 0
        async def handle_conn(reader, writer):
            nonlocal hits
            hits += 1
            await reader.readuntil(b'\r\n\r\n')
            writer.close()
            await writer.wait_closed()

        srv = await asyncio.start_server(handle_conn, '127.0.0.1', 0)
        port = srv.sockets[0].getsockname()[1]
        async with srv, aiohttp.ClientSession() as real_sess:
            client = BoostClient(real_sess, api_url=f'http://127.0.0.1:{port}/api/v1')
            res = await client.add_once('secret_token', {
                'service_id': 5, 'video_url': VIDEO, 'normalized_username': 'author1', 'quantity': 50,
            })
        assert hits == 1
        assert res.outcome == 'unknown'

    asyncio.run(run())


# 4. Money rounding, repricing, catalog safety & loss margin guard
def test_pricing_rounding_repricing_and_catalog_guard():
    assert price_k(5000, 50) == 250  # 2.50 RUB
    assert price_k(4500, 50) == 225  # 2.25 RUB -> 0.25 RUB margin
    assert price_k(1, 500) == 1      # round half up tie (0.5 kopeck -> 1 kopeck)
    assert exact_rub_k('125.00') == 12500
    with pytest.raises(ValueError):
        exact_rub_k('12.345')
    with pytest.raises(ValueError):
        exact_rub_k(True)  # type: ignore

    async def run_reprice():
        app, boost, _ = await setup_configured_app(boost_balance='400.00')
        store = app.likes_store
        # Rate too small causing 0-price minimum order rejected
        with pytest.raises(LikesStoreError):
            store.set_retail_rate(1, now_ts=100)  # 1 * 50 < 500 -> 0 kopecks
        # Loss-making rate requires confirm_loss
        with pytest.raises(LossRateConfirmationRequired):
            store.set_retail_rate(4000, confirm_loss=False, now_ts=100)
        store.set_retail_rate(4000, confirm_loss=True, now_ts=100)
        store.set_retail_rate(5000, now_ts=101)
        app.likes_store.admin_adjust_wallet(
            U1, 10000, action_id='seed_u1', actor_id=OWNER, reason='seed',
            snapshot={'cred_rev': app.likes_store.settings()['boost_cred_rev'], 'balance_k': 40000, 'currency': 'RUB'},
            now_ts=100,
        )
        await app.callback(U1, {'data': 'pl:new'})
        await app.handle({'update_id': 1, 'message': {'message_id': 1, 'chat': {'id': U1, 'type': 'private'}, 'from': {'id': U1}, 'text': VIDEO}})
        await app.handle({'update_id': 2, 'message': {'message_id': 2, 'chat': {'id': U1, 'type': 'private'}, 'from': {'id': U1}, 'text': '@author_one'}})
        await app.callback(U1, {'data': 'pl:pickq:50'})
        confirm_cb = cb_matching(app, 'pl:ok:')
        # Owner raises rate before confirm!
        store.set_retail_rate(6000, now_ts=200)
        await app.callback(U1, {'data': confirm_cb})
        assert '3,00 ₽' in app.tg.out[-1][1]
        assert store.wallet_balance_k(U1) == 10000  # Not debited on repricing!
        # Supplier service invalidated -> blocks orders
        boost.service_name = 'Instagram Followers'
        await app.likes_service.refresh_catalog_and_balance()
        assert not store.likes_available_for_workers()

    asyncio.run(run_reprice())


# 5. Coverage scenarios 1..4, concurrency, restart, external refund & testnet isolation
def test_coverage_four_scenarios_reconciliation_and_testnet():
    async def seed_wallet_pair(store: LikesStore, cred_rev: int):
        snap = {'cred_rev': cred_rev, 'balance_k': 40000, 'currency': 'RUB'}
        store.admin_adjust_wallet(U1, 25000, action_id='w1', actor_id=OWNER, reason='seed', snapshot=snap, now_ts=10)
        store.admin_adjust_wallet(U2, 5000, action_id='w2', actor_id=OWNER, reason='seed', snapshot=snap, now_ts=10)

    async def run():
        app1, b1, cp1 = await setup_configured_app(boost_balance='400.00')
        await seed_wallet_pair(app1.likes_store, app1.likes_store.settings()['boost_cred_rev'])
        inv = await app1.likes_service.create_topup_invoice(U1, 'main', 10000)
        cp1.invoices[inv['external_invoice_id']].update({'status': 'paid', 'paid_asset': 'USDT', 'paid_amount': '1.05', 'fee_asset': 'USDT', 'fee_amount': '0.03'})
        res1 = await app1.likes_service.check_topup(int(inv['id']))
        assert res1['state'] == 'credited'
        assert app1.likes_store.wallet_balance_k(U1) == 35000
        cov1 = app1.likes_store.coverage_summary()
        assert cov1['required_provider_k'] == 40000 and cov1['free_coverage_k'] == 0
        user_texts = [t for chat, t, _ in app1.tg.out if chat == U1]
        assert any('Баланс пополнен' in t for t in user_texts)
        assert not any('ждёт зачисления' in t for t in user_texts)
        await app1.likes_service.check_topup(int(inv['id']), bypass_cooldown=True)
        assert app1.likes_store.wallet_balance_k(U1) == 35000

        app2, b2, cp2 = await setup_configured_app(boost_balance='400.00')
        await seed_wallet_pair(app2.likes_store, app2.likes_store.settings()['boost_cred_rev'])
        inv2 = await app2.likes_service.create_topup_invoice(U2, 'main', 15000)
        cp2.invoices[inv2['external_invoice_id']].update({'status': 'paid', 'paid_asset': 'USDT', 'paid_amount': '1.60'})
        res2 = await app2.likes_service.check_topup(int(inv2['id']))
        assert res2['state'] == 'paid_waiting_coverage'
        cov2 = app2.likes_store.coverage_summary()
        assert cov2['pending_shortage_k'] == 5000
        assert any('50,00 ₽' in t for chat, t, _ in app2.tg.out if chat == OWNER)
        b2.balance_rub = '450.00'
        await app2.likes_service.refresh_balance_and_allocate()
        assert app2.likes_store.get_topup(int(inv2['id']))['state'] == 'credited'
        assert app2.likes_store.wallet_balance_k(U2) == 20000

        app3, _, cp3 = await setup_configured_app(boost_balance='280.00')
        snap3 = {'cred_rev': app3.likes_store.settings()['boost_cred_rev'], 'balance_k': 28000, 'currency': 'RUB'}
        app3.likes_store.admin_adjust_wallet(U1, 25000, action_id='a1', actor_id=OWNER, reason='seed', snapshot={'cred_rev': snap3['cred_rev'], 'balance_k': 40000, 'currency': 'RUB'}, now_ts=1)
        app3.likes_store.admin_adjust_wallet(U2, 5000, action_id='a2', actor_id=OWNER, reason='seed', snapshot={'cred_rev': snap3['cred_rev'], 'balance_k': 40000, 'currency': 'RUB'}, now_ts=1)
        inv3 = await app3.likes_service.create_topup_invoice(U1, 'main', 10000)
        cp3.invoices[inv3['external_invoice_id']].update({'status': 'paid', 'paid_asset': 'USDT', 'paid_amount': '1.05'})
        await app3.likes_service.check_topup(int(inv3['id']))
        cov3 = app3.likes_store.coverage_summary()
        assert cov3['current_shortage_k'] == 2000 and cov3['pending_shortage_k'] == 12000

        app4, _, cp4 = await setup_configured_app(boost_balance='400.00')
        await seed_wallet_pair(app4.likes_store, app4.likes_store.settings()['boost_cred_rev'])
        i4a = await app4.likes_service.create_topup_invoice(U1, 'main', 7000)
        i4b = await app4.likes_service.create_topup_invoice(U2, 'main', 7000)
        cp4.invoices[i4a['external_invoice_id']].update({'status': 'paid', 'paid_asset': 'USDT', 'paid_amount': '0.75', 'paid_at': '2026-01-01T10:00:00Z'})
        cp4.invoices[i4b['external_invoice_id']].update({'status': 'paid', 'paid_asset': 'USDT', 'paid_amount': '0.75', 'paid_at': '2026-01-01T10:01:00Z'})
        await app4.likes_service.check_topup(int(i4a['id']))
        await app4.likes_service.check_topup(int(i4b['id']))
        assert app4.likes_store.get_topup(int(i4a['id']))['state'] == 'credited'
        assert app4.likes_store.get_topup(int(i4b['id']))['state'] == 'paid_waiting_coverage'
        cov4 = app4.likes_store.coverage_summary()
        assert cov4['free_coverage_k'] == 3000 and cov4['pending_shortage_k'] == 4000

        app5, _, cp5 = await setup_configured_app(boost_balance='400.00')
        await app5.likes_service.verify_and_save_cp_key('99999:AAFakeTestnetTokenValue123456789', network='testnet')
        t_inv = await app5.likes_service.create_topup_invoice(U1, 'main', 10000)
        cp5.invoices[t_inv['external_invoice_id']].update({'status': 'paid', 'paid_asset': 'USDT', 'paid_amount': '1.05'})
        await app5.likes_service.check_topup(int(t_inv['id']))
        assert app5.likes_store.wallet_balance_k(U1) == 0
        await app5.likes_service.verify_and_save_cp_key('12345:AAFakeMainnetTokenValue123456789', network='mainnet')
        cp5.create_mode = 'timeout_created'
        with pytest.raises(LikesStoreError):
            await app5.likes_service.create_topup_invoice(U2, 'main', 10000)
        unk_row = app5.likes_store.list_topups(filter_key='review', user_id=U2)[0][0]
        assert unk_row['state'] == 'creation_unknown'
        app5.db.modify_access(U2, OWNER, 'revoke')
        assert not app5.db.is_active(U2, OWNER)
        reconciled = await app5.likes_service.check_topup(int(unk_row['id']), by_user_id=U2)
        assert reconciled['state'] == 'open'
        cp5.invoices[reconciled['external_invoice_id']].update({'status': 'paid', 'paid_asset': 'TON', 'paid_amount': '0.5'})
        mismatch = await app5.likes_service.check_topup(int(unk_row['id']), by_user_id=U2, bypass_cooldown=True)
        assert mismatch['state'] == 'review'
        assert app5.likes_store.wallet_balance_k(U2) == 0
        app5.db.grant(U2, 5)
        cp5.create_mode = 'ok'
        m_inv = await app5.likes_service.create_topup_invoice(U2, 'main', 10000)
        app5.db.modify_access(U2, OWNER, 'revoke')
        cp5.invoices[m_inv['external_invoice_id']].update({'status': 'paid', 'paid_asset': 'USDT', 'paid_amount': '1.05'})
        assert (await app5.likes_service.check_topup(int(m_inv['id']), by_user_id=U2))['state'] == 'credited'
        assert app5.likes_store.wallet_balance_k(U2) == 10000

    asyncio.run(run())


# 6. Order concurrency, submission_unknown, crash recovery, partial, and owner switch guard
def test_orders_concurrency_unknown_partial_and_account_switch():
    async def run():
        app, boost, _ = await setup_configured_app(boost_balance='500.00')
        cred_rev = app.likes_store.settings()['boost_cred_rev']
        app.likes_store.admin_adjust_wallet(
            U1, 20000, action_id='seed', actor_id=OWNER, reason='seed',
            snapshot={'cred_rev': cred_rev, 'balance_k': 50000, 'currency': 'RUB'}, now_ts=100,
        )
        # Cannot switch supplier account_scope if unbacked liabilities exist
        with pytest.raises(AccountSwitchBlockedError):
            app.likes_store.save_boost_credential(
                'other_secret_123', account_scope='other_boost', fingerprint='sha256:x',
                verified_balance_k=10000, verified_currency='RUB',
                catalog_service={'service_id': 5, 'name': 'TikTok Comment Likes', 'rate_k': 4500, 'min_qty': 50, 'max_qty': 1000000},
                now_ts=105,
            )

        # Concurrent/duplicate confirm on same nonce -> 1 order, 1 debit
        kw = dict(
            uid=U1, origin_workspace='main', confirm_nonce='nonce-1',
            video_url=VIDEO, canonical_video_id='7400000000000000001',
            normalized_username='author_a', display_username='@author_a', quantity=50,
            expected_quote_revision=app.likes_store.settings()['quote_revision'],
            expected_rate_k=5000, expected_total_k=250, expected_service_id=5, now_ts=200,
        )
        o1, c1 = app.likes_store.create_order_reservation(**kw)
        o2, c2 = app.likes_store.create_order_reservation(**kw)
        assert c1 and not c2 and o1['id'] == o2['id']
        assert app.likes_store.wallet_balance_k(U1) == 19750

        # Two different authors on same video are allowed & distinct
        o3, c3 = app.likes_store.create_order_reservation(**{**kw, 'confirm_nonce': 'nonce-2', 'normalized_username': 'author_b', 'display_username': '@author_b'})
        assert c3 and o3['id'] != o1['id']

        # Make add_once return unknown for order 1 and order 3 -> budgets both unresolved costs (2 * 225 = 450), blocks duplicate!
        boost.add_mode = 'unknown'
        await app.likes_service.dispatch_due_orders()
        row1 = app.likes_store.get_order(o1['id'])
        assert row1['state'] == 'submission_unknown'
        cov = app.likes_store.coverage_summary()
        assert cov['unresolved_exposure_k'] == 450  # 2 unresolved orders * 225 kopecks supplier estimate
        with pytest.raises(DuplicateUnknownTargetError):
            app.likes_store.create_order_reservation(**{**kw, 'confirm_nonce': 'nonce-dup'})

        # Order 3 completed with Partial + verified remains=20 -> retains price_k(5000, 30)=150, releases 100
        row3 = app.likes_store.get_order(o3['id'])
        assert row3['state'] == 'submission_unknown'  # boost was still 'unknown', bind verified ID via owner!
        boost.recent = [{'order': 5555, 'link': VIDEO, 'username': 'author_b', 'quantity': 50}]
        boost.statuses[5555] = {'status': 'Partial', 'remains': 20, 'charge': '1.35'}
        insp = await app.likes_service.inspect_candidate_external_order(row3['id'], 5555)
        assert insp['target_verified'] and insp['qty_verified'] and insp['unused']
        app.likes_store.bind_receipt_once(row3['id'], 5555, metadata_json=insp['status_obs']['raw_json'], charge_k=135, now_ts=210)
        settled = await app.likes_service.sync_order(row3['id'])
        assert settled['state'] == 'partial_settled' and settled['retained_k'] == 150 and settled['refunded_k'] == 100 and settled['delivered'] == 30
        assert app.likes_store.wallet_balance_k(U1) == 19600  # 20000 - 250(o1) - 150(o3 retained)
        # Re-observing terminal order cannot double-refund
        app.likes_store.apply_status_observation(row3['id'], provider_status='canceled', raw_json='{}', charge_k=0, delivered=0, delivered_provenance='reported', owner_id=OWNER, now_ts=220)
        assert app.likes_store.wallet_balance_k(U1) == 19600

        # Order 1 owner confirms rejection -> releases 250, permitting a later explicit order on author_a!
        app.likes_store.release_rejected_order_once(o1['id'], 'Not submitted', owner_id=OWNER, actor_id=OWNER, now_ts=230, from_states=('submission_unknown',))
        assert app.likes_store.wallet_balance_k(U1) == 19850
        boost.add_mode = 'accept'
        o4, _ = app.likes_store.create_order_reservation(**{**kw, 'confirm_nonce': 'nonce-retry'})
        await app.likes_service.dispatch_due_orders()
        assert app.likes_store.get_order(o4['id'])['state'] == 'accepted'

        # Partial without delivered/remains enters review and keeps hold
        ext4 = app.likes_store.get_order(o4['id'])['external_id']
        boost.statuses[ext4] = {'status': 'Partial', 'charge': '1.00'}
        rev4 = await app.likes_service.sync_order(o4['id'])
        assert rev4['state'] == 'review' and app.likes_store.wallet_balance_k(U1) == 19600

        # Waiting supplier balance + pre-submit cancel
        boost.balance_rub = '0.50'
        o5, _ = app.likes_store.create_order_reservation(**{**kw, 'confirm_nonce': 'nonce-wait', 'normalized_username': 'author_c', 'display_username': '@author_c'})
        await app.likes_service.dispatch_due_orders()
        assert app.likes_store.get_order(o5['id'])['state'] == 'waiting_supplier_balance'
        app.likes_store.cancel_queued_order(o5['id'], uid=U1, actor_id=U1, reason='user cancel', now_ts=250)
        assert app.likes_store.wallet_balance_k(U1) == 19600

    asyncio.run(run())


# 7. Unified history pagination, tie-breakers, RBAC, Hub multi-cabinet, statistics & zero secret leaks
def test_unified_history_rbac_hub_stats_and_redaction():
    with tempfile.TemporaryDirectory() as tmp:
        db_path = str(Path(tmp) / 'hub.db')
        db = ExtendedStore(db_path, timezone_name='Asia/Jerusalem')
        tg = Transport()
        ws = WorkspaceApp(Config('bot_tok', 'up_tok', OWNER, hub_mode=False, timezone_name='Asia/Jerusalem'), db, tg, None)
        ws.registry.create_workspace('Second Pool')
        ws.open_cabinet(ws.registry.workspaces()[-1])
        boost = FakeBoost('500.00')
        cp = FakeCryptoPay()
        ws.likes_service.boost = boost
        ws.likes_service.crypto_pay = cp

        async def run():
            db.grant(U1, 10)
            db.assign(U1, 'acc1')
            db.touch_user(U1, 'User', 'One', 'u1')
            c1, c2 = ws.cabinets['main'].app, list(ws.cabinets.values())[1].app
            assert c1.likes_store is c2.likes_store
            assert c1.likes_service is c2.likes_service

            await ws.likes_service.verify_and_save_boost_key('secret_boost_key_XYZ')
            await ws.likes_service.verify_and_save_cp_key('12345:AAFakeCryptoTokenValueForTest123456', network='mainnet')
            ws.likes_store.set_enabled(True, 1000)
            snap = {'cred_rev': ws.likes_store.settings()['boost_cred_rev'], 'balance_k': 50000, 'currency': 'RUB'}
            ws.likes_store.admin_adjust_wallet(U1, 30000, action_id='hub1', actor_id=OWNER, reason='seed', snapshot=snap, now_ts=1000)

            # UpdateInbox must redact Boost & Crypto Pay secrets before inserting into telegram_inbox!
            inbox = UpdateInbox(ws)
            ws.likes_key_input = ('boost', 9999999999.0, 1)
            inbox.persist([{'update_id': 9001, 'message': {'message_id': 50, 'chat': {'id': OWNER, 'type': 'private'}, 'from': {'id': OWNER}, 'text': 'super_secret_boost_key_12345'}}])
            inbox_row = db.conn.execute('SELECT payload FROM telegram_inbox WHERE update_id=9001').fetchone()[0]
            assert 'super_secret_boost_key_12345' not in inbox_row

            # Interleaved equal-timestamp Soft & Likes rows sort deterministically across pages 0 & 1 without duplicates/gaps
            for i in range(7):
                db.queue_task(U1, f'Soft {i}', 'commentlike', {'assets': {'accountIds': ['acc1']}}, max_open=20)
            db.conn.execute("UPDATE tasks SET created_at=5000, state='completed' WHERE user_id=?", (U1,))
            db.conn.commit()
            q_rev = ws.likes_store.settings()['quote_revision']
            for i in range(7):
                ws.likes_store.create_order_reservation(
                    uid=U1, origin_workspace='main', confirm_nonce=f'eq-{i}',
                    video_url=VIDEO, canonical_video_id='7400000000000000001',
                    normalized_username=f'author_{i}', display_username=f'@author_{i}',
                    quantity=50, expected_quote_revision=q_rev, expected_rate_k=5000,
                    expected_total_k=250, expected_service_id=5, now_ts=5000,
                )

            import re as _re
            await c1.tasks(U1, page=0)
            p0_html = tg.calls[-1][1]['rich_message']['html']
            p0_cbs = [ws.registry.callback_route(tok)[1] for tok in _re.findall(r'data="(wc:[^"]+)"', p0_html)]
            p0_orders = [x for x in p0_cbs if x.startswith(('task:', 'pl:o:'))]
            await c1.tasks(U1, page=1)
            p1_html = tg.calls[-1][1]['rich_message']['html']
            p1_cbs = [ws.registry.callback_route(tok)[1] for tok in _re.findall(r'data="(wc:[^"]+)"', p1_html)]
            p1_orders = [x for x in p1_cbs if x.startswith(('task:', 'pl:o:'))]
            assert len(p0_orders) == 10 and len(p1_orders) == 4
            assert len(set(p0_orders) | set(p1_orders)) == 14  # Zero missing, zero duplicated!

            # Open filtered view ('open') and detail card -> verifies member privacy (no Boost/external ID) & exact Back link
            await c1.callback(U1, {'data': 'pl:o:1:open:0'})
            detail_payload = tg.calls[-1][1]
            detail_html = detail_payload['rich_message']['html']
            assert 'Заказ №1' in detail_html and 'boost' not in detail_html.lower() and 'api' not in detail_html.lower()
            kb_tokens = [b['callback_data'].removeprefix('hb:') for row in detail_payload['reply_markup']['inline_keyboard'] for b in row if 'wc:' in b.get('callback_data', '')]
            back_routes = [ws.registry.callback_route(tok)[1] for tok in kb_tokens]
            assert 'local_orders:open:0' in back_routes

            # Security / RBAC: U2 cannot view U1's order, cannot open admin screens
            await c1.callback(U2, {'data': 'pl:o:1:all:0'})
            assert 'нет доступа' in tg.calls[-1][1]['rich_message']['html'].lower()
            before_calls = len(tg.calls)
            await c1.callback(U2, {'data': 'pl:adm:dash'})
            assert len(tg.calls) == before_calls  # Blocked silently!

            # Complete one Likes order & compute statistics
            await ws.likes_service.dispatch_due_orders()
            ext1 = ws.likes_store.get_order(1)['external_id']
            boost.statuses[ext1] = {'status': 'Completed', 'charge': '2.10'}
            await ws.likes_service.sync_order(1)
            stats = ws.likes_store.statistics(period='all', timezone_name='Asia/Jerusalem')
            assert stats['created_orders'] == 7
            assert stats['ordered_likes'] == 350
            assert stats['delivered_reported'] == 0 and stats['delivered_estimated'] == 50  # status.quantity NOT misread as reported!
            assert stats['revenue_k'] == 250 and stats['confirmed_cost_k'] == 210 and stats['confirmed_margin_k'] == 40

            # Also verify crypto pay token redaction before inbox
            ws.likes_key_input = ('cp', 9999999999.0, 2)
            inbox.persist([{'update_id': 9002, 'message': {'message_id': 51, 'chat': {'id': OWNER, 'type': 'private'}, 'from': {'id': OWNER}, 'text': '987654:AAFakeCryptoTokenMustNotPersistInInbox'}}])
            cp_inbox_row = db.conn.execute('SELECT payload FROM telegram_inbox WHERE update_id=9002').fetchone()[0]
            assert 'AAFakeCryptoTokenMustNotPersistInInbox' not in cp_inbox_row

            # Cross-workspace global Likes routing while owner switched to second-pool
            ws.registry.select(OWNER, ws.registry.workspaces()[-1]['id'])
            packed = ws.registry.pack_callback('main', 'pl:adm:o:1:all:0', readable=True)
            await ws._handle_chat_update({'update_id': 9003, 'callback_query': {
                'id': 'q1', 'from': {'id': OWNER, 'username': 'owner'}, 'message': {'message_id': 1, 'chat': {'id': OWNER, 'type': 'private'}}, 'data': packed,
            }})
            assert 'Заказ Boost Likes №1' in tg.calls[-1][1]['rich_message']['html']

        async def run_and_close():
            try:
                await run()
            finally:
                await ws.close()
                db.close()

        asyncio.run(run_and_close())
        db2 = ExtendedStore(db_path, timezone_name='Asia/Jerusalem')
        try:
            reopened = LikesStore(db2)
            assert reopened.wallet_balance_k(U1) == 28250
            assert reopened.get_order(1)['state'] == 'completed'
            assert 'secret_boost_key_XYZ' not in str(redact_likes_text('https://boost-project.pro/api/v1?key=secret_boost_key_XYZ'))
        finally:
            db2.close()


# 8. Owner Boost Likes console workflows (dashboard, settings, loss confirmation, wallet adj, stats)
def test_owner_console_end_to_end_controls():
    async def run():
        app, boost, _ = await setup_configured_app(boost_balance='500.00')
        # Owner dashboard entry from panel & billing
        await app.admin_dashboard(OWNER)
        assert 'pl:adm:dash' in {cb for _, cb in buttons_of(app)}
        await app.callback(OWNER, {'data': 'pl:adm:dash'})
        assert 'Boost Likes' in app.tg.out[-1][1] and '500,00 ₽' in app.tg.out[-1][1]

        # Settings: retail rate loss warning requires confirmation token
        await app.callback(OWNER, {'data': 'pl:adm:set'})
        await app.callback(OWNER, {'data': 'pl:adm:srate'})
        await app.handle({'update_id': 10, 'message': {'message_id': 10, 'chat': {'id': OWNER, 'type': 'private'}, 'from': {'id': OWNER}, 'text': '40'}})
        assert 'убыточной/нулевой маржи' in app.tg.out[-1][1]
        cfm_cb = cb_matching(app, 'pl:adm:cfm:')
        await app.callback(OWNER, {'data': cfm_cb})
        assert app.likes_store.settings()['retail_rate_k'] == 4000
        # Raise back to 50 RUB
        await app.callback(OWNER, {'data': 'pl:adm:srate'})
        await app.handle({'update_id': 11, 'message': {'message_id': 11, 'chat': {'id': OWNER, 'type': 'private'}, 'from': {'id': OWNER}, 'text': '50'}})
        assert app.likes_store.settings()['retail_rate_k'] == 5000

        # Worker balance adjust (+100 RUB with coverage check, and -500 RUB overdraft rejected cleanly)
        await app.callback(OWNER, {'data': f'pl:adm:u:{U1}'})
        await app.callback(OWNER, {'data': f'pl:adm:uadj:{U1}'})
        await app.handle({'update_id': 12, 'message': {'message_id': 12, 'chat': {'id': OWNER, 'type': 'private'}, 'from': {'id': OWNER}, 'text': '+100'}})
        await app.handle({'update_id': 13, 'message': {'message_id': 13, 'chat': {'id': OWNER, 'type': 'private'}, 'from': {'id': OWNER}, 'text': 'Бонус тест'}})
        await app.callback(OWNER, {'data': cb_matching(app, 'pl:adm:cfm:')})
        assert app.likes_store.wallet_balance_k(U1) == 10000

        await app.callback(OWNER, {'data': f'pl:adm:uadj:{U1}'})
        await app.handle({'update_id': 14, 'message': {'message_id': 14, 'chat': {'id': OWNER, 'type': 'private'}, 'from': {'id': OWNER}, 'text': '-500'}})
        await app.handle({'update_id': 15, 'message': {'message_id': 15, 'chat': {'id': OWNER, 'type': 'private'}, 'from': {'id': OWNER}, 'text': 'Overdraft test'}})
        await app.callback(OWNER, {'data': cb_matching(app, 'pl:adm:cfm:')})
        assert app.likes_store.wallet_balance_k(U1) == 10000  # Unchanged on overdraft attempt!

        # Pause toggle blocks new confirmations while preserving wallet/history reads
        await app.callback(OWNER, {'data': 'pl:adm:stoggle'})
        assert not app.likes_store.settings()['enabled']
        ok, _ = app.likes_store.can_accept_new_orders()
        assert not ok
        await app.callback(U1, {'data': 'pl:wallet'})
        assert '100,00 ₽' in app.tg.out[-1][1]
        await app.callback(OWNER, {'data': 'pl:adm:stats:today'})
        assert 'Оборот и маржа' in app.tg.out[-1][1]

    asyncio.run(run())


# 9. Crash recovery, concurrent dispatch/credit, stale/foreign balance & Soft bypass paths
def test_crash_recovery_concurrency_and_bypass_paths():
    async def run():
        app, boost, cp = await setup_configured_app(boost_balance='400.00')
        cred_rev = app.likes_store.settings()['boost_cred_rev']
        snap = {'cred_rev': cred_rev, 'balance_k': 40000, 'currency': 'RUB'}
        app.likes_store.admin_adjust_wallet(U1, 10000, action_id='c1', actor_id=OWNER, reason='seed', snapshot=snap, now_ts=100)

        # Simulated process crash mid-'submitting' -> recovers to 'submission_unknown' WITHOUT calling add_once!
        app.likes_store.create_order_reservation(
            uid=U1, origin_workspace='main', confirm_nonce='crash-1',
            video_url=VIDEO, canonical_video_id='7400000000000000001',
            normalized_username='crashed_user', display_username='@crashed_user',
            quantity=50, expected_quote_revision=app.likes_store.settings()['quote_revision'],
            expected_rate_k=5000, expected_total_k=250, expected_service_id=5, now_ts=100,
        )
        with app.db._write_transaction():
            app.likes_store.conn.execute("UPDATE likes_orders SET state='submitting', started_at=90 WHERE id=1")
        recovered = app.likes_store.recover_stale_submitting_orders(active_order_ids=set(), owner_id=OWNER, now_ts=110)
        assert recovered == 1 and app.likes_store.get_order(1)['state'] == 'submission_unknown'
        await app.likes_service.dispatch_due_orders()
        assert boost.add_calls == []  # Zero duplicate sends!

        # Concurrent check_topup + failed Boost check -> unverified notice, then recovery when Boost comes back
        inv = await app.likes_service.create_topup_invoice(U1, 'main', 10000)
        cp.invoices[inv['external_invoice_id']].update({'status': 'paid', 'paid_asset': 'USDT', 'paid_amount': '1.05'})
        boost.balance_fail = True
        await asyncio.gather(
            app.likes_service.check_topup(int(inv['id'])),
            app.likes_service.check_topup(int(inv['id']), bypass_cooldown=True),
        )
        assert app.likes_store.get_topup(int(inv['id']))['state'] == 'paid_waiting_coverage'
        assert any('Баланс Boost пока не подтверждён' in t for c, t, _ in app.tg.out if c == OWNER)

        # Foreign currency rejected without crediting
        boost.balance_fail = False
        boost.currency = 'USD'
        await app.likes_service.refresh_balance_and_allocate()
        assert app.likes_store.get_topup(int(inv['id']))['state'] == 'paid_waiting_coverage'

        # Boost restored in RUB -> step_once allocates pending top-up once
        boost.currency = 'RUB'
        await app.likes_service.step_once()
        assert app.likes_store.get_topup(int(inv['id']))['state'] == 'credited'
        assert app.likes_store.wallet_balance_k(U1) == 19750  # 10000 - 250(crash hold) + 10000(topup)

        # Switching supplier account_scope SUCCEEDS when new account explicitly covers all liabilities (20000)
        app.likes_store.save_boost_credential(
            'new_boost_secret_456', account_scope='boost_backup', fingerprint='sha256:new',
            verified_balance_k=25000, verified_currency='RUB',
            catalog_service={'service_id': 5, 'name': 'TikTok Comment Likes', 'rate_k': 4500, 'min_qty': 50, 'max_qty': 1000000},
            now_ts=200,
        )
        assert app.likes_store.credential_meta(app.likes_store.settings()['boost_cred_rev'])['account_scope'] == 'boost_backup'

        # Direct internal begin(U1, 'commentlike') & retry/collection bypass method selector
        app.db.assign(U1, 'acc1')
        await app.begin(U1, 'commentlike')
        assert app.db.draft(U1)['mode'] == 'commentlike' and not app.db.draft(U1)['data'].get('from_likes_selector')

        # Expired user can still use the separately paid Likes wallet.
        app.db.modify_access(U1, OWNER, 'revoke')
        await app.callback(U1, {'data': 'pl:wallet'})
        assert '197,50 ₽' in app.tg.out[-1][1]
        await app.callback(U1, {'data': 'pl:buy:100'})
        assert 'Счёт на пополнение' in app.tg.out[-1][1]
        assert not app.db.is_active(U1, OWNER)

    asyncio.run(run())


# 10. Full Worker Interactive Click-Through + Privacy / No-Third-Party-Branding Audit
@pytest.mark.parametrize('subscription', ['active', 'expired', 'never_purchased'])
def test_full_worker_clickthrough_no_leaks_and_leave_for_home(subscription):
    FORBIDDEN_WORKER_TERMS = ('boost', 'поставщик', 'внешн', 'каталог', 'поставщ')

    async def run():
        app, boost, cp = await setup_configured_app(boost_balance='500.00', pool_for_member=False)
        worker = 33 if subscription == 'never_purchased' else U1
        if subscription == 'expired':
            app.db.modify_access(worker, OWNER, 'revoke')
        if subscription == 'never_purchased':
            assert app.db.user(worker) is None

        async def ack(*args):
            pass

        app.tg.answer_callback = ack

        async def click(data):
            await app.handle({'callback_query': {'id': 'press', 'data': data,
                'from': {'id': worker}, 'message': {'message_id': 1,
                'chat': {'id': worker, 'type': 'private'}}}})

        worker_out_start = len(app.tg.out)

        # Home without pool keeps main TikTok menu clean (no Proxima Likes · NEW shortcut button)
        await app.show_home(worker)
        assert 'pl:intro' not in {cb for _, cb in buttons_of(app)}
        assert 'Proxima Likes · NEW' not in ' '.join(lbl for lbl, _ in buttons_of(app))

        # Full wizard + preset filtering when live min_qty=200 (hides 50 & 100 presets, keeps 500)
        boost.min_q = 200
        await app.likes_service.refresh_catalog_and_balance()
        assert app.likes_ui._filtered_qty_presets(app.likes_store.settings()) == [500]
        boost.min_q = 50
        await app.likes_service.refresh_catalog_and_balance()

        # Click through Create -> method selector -> NEW intro -> new order -> 3 steps -> top-up -> invoice -> paid -> confirm!
        await click('create')
        if subscription == 'active':
            assert any('NEW' in lbl and cb == 'new:commentlike' for lbl, cb in buttons_of(app))
            await click('new:commentlike')
        else:
            assert 'Подписка неактивна' in app.tg.out[-1][1]
            assert {cb for _, cb in buttons_of(app)} == {'pl:intro', 'access', 'home'}
            for gated in ('new:publish', 'pl:soft', 'submit'):
                await click(gated)
                assert 'pl:new' not in {cb for _, cb in buttons_of(app)}
                assert not app.db.draft(worker)
            await click('new:commentlike')
            assert 'Подписка неактивна' in app.tg.out[-1][1]
        assert any('NEW' in lbl and cb == 'pl:intro' for lbl, cb in buttons_of(app))
        await app.callback(worker, {'data': 'pl:intro'})
        assert 'Proxima Likes · NEW' in app.tg.out[-1][1]
        await app.callback(worker, {'data': 'pl:new'})
        assert 'vt.tiktok.com' in app.tg.out[-1][1] and 'vm.tiktok.com' in app.tg.out[-1][1]
        # Both ordinary links and the mobile app's short-link variants enter the same wizard.
        input_link = VIDEO
        expected_link = VIDEO
        if subscription == 'expired':
            input_link, expected_link = VT_SHORT_VIDEO, SHARE_VIDEO
            app.likes_service.session = FakeShortSession(ANONYMOUS_VIDEO)
        elif subscription == 'never_purchased':
            input_link = SHORT_VIDEO
            app.likes_service.session = FakeShortSession(VIDEO)
        await app.handle({'update_id': 1, 'message': {'message_id': 1, 'chat': {'id': worker, 'type': 'private'}, 'from': {'id': worker}, 'text': input_link}})
        form = app.likes_store.get_form(worker, 'main')
        assert form['video_url'] == expected_link and form['canonical_video_id'] == '7400000000000000001'
        assert form['awaiting_step'] == 'username'
        await app.handle({'update_id': 2, 'message': {'message_id': 2, 'chat': {'id': worker, 'type': 'private'}, 'from': {'id': worker}, 'text': '@comment_author'}})
        # Keep/back preservation check: go back to username, keep it, pick qty 50
        await app.callback(worker, {'data': 'pl:step:username'})
        await app.callback(worker, {'data': 'pl:keep:username'})
        await app.callback(worker, {'data': 'pl:pickq:50'})
        assert 'Не хватает' in app.tg.out[-1][1] and '2,50 ₽' in app.tg.out[-1][1]

        # Open custom top-up, test invalid & valid amount, create invoice, then check & pay
        await app.callback(worker, {'data': 'pl:topup:quote'})
        await app.callback(worker, {'data': 'pl:buy:custom'})
        await app.handle({'update_id': 3, 'message': {'message_id': 3, 'chat': {'id': worker, 'type': 'private'}, 'from': {'id': worker}, 'text': '5'}})
        assert 'От 10 до' in app.tg.out[-1][1] or 'от 10 до' in app.tg.out[-1][1].lower()
        await app.callback(worker, {'data': 'pl:buy:100'})
        assert 'Crypto Bot' not in app.tg.out[-1][1] and 'USDT' in app.tg.out[-1][1]
        assert any('Оплатить в USDT' in label and cb.startswith('https://t.me/CryptoBot') for label, cb in buttons_of(app))
        inv_id = int(cb_matching(app, 'pl:invchk:').split(':')[-1])
        cp.invoices[app.likes_store.get_topup(inv_id)['external_invoice_id']].update({
            'status': 'paid', 'paid_asset': 'USDT', 'paid_amount': '1.05',
        })
        await app.callback(worker, {'data': f'pl:invchk:{inv_id}'})
        assert 'Баланс пополнен' in app.tg.out[-1][1]
        assert any(cb == 'pl:quote' for _, cb in buttons_of(app))
        await app.callback(worker, {'data': 'pl:quote'})
        confirm_cb = cb_matching(app, 'pl:ok:')

        # Saved confirmation and top-up buttons must not bypass admin restrictions.
        if subscription != 'active':
            calls = cp.create_calls
            app.db.set_order_mode_access(OWNER, 'commentlike', True)
            await click(confirm_cb)
            await click('pl:buy:200')
            assert cp.create_calls == calls
            assert not app.likes_store.list_orders(user_id=worker)[0]
            app.db.set_order_mode_access(OWNER, 'commentlike', False)
            app.db.block(worker)
            await click(confirm_cb)
            await click('pl:buy:200')
            assert cp.create_calls == calls
            assert not app.likes_store.list_orders(user_id=worker)[0]
            assert app.likes_store.wallet_balance_k(worker) == 10000
            app.db.modify_access(worker, OWNER, 'unblock')

        # Concurrent double-click confirm -> strictly 1 order & 1 hold!
        await asyncio.gather(
            app.callback(worker, {'data': confirm_cb}),
            app.callback(worker, {'data': confirm_cb}),
        )
        assert app.likes_store.wallet_balance_k(worker) == 9750
        orders = app.likes_store.list_orders(user_id=worker)[0]
        assert len(orders) == 1 and orders[0]['video_url'] == expected_link
        assert app.db.is_active(worker, OWNER) == (subscription == 'active')
        assert app.db.conn.execute('SELECT COUNT(*) FROM tasks WHERE user_id=?', (worker,)).fetchone()[0] == 0

        # Open from Мои заказы, cancel pre-submit order -> full 2.50 RUB refunded!
        await app.tasks(worker, page=0)
        assert 'create' in {cb for _, cb in buttons_of(app)}
        order_cb = cb_matching(app, 'pl:o:')
        await app.callback(worker, {'data': order_cb})
        cxl_cb = cb_matching(app, 'pl:ocxl:')
        await app.callback(worker, {'data': cxl_cb})
        assert app.likes_store.wallet_balance_k(worker) == 10000
        assert 'Отменён · сумма возвращена' in app.tg.out[-1][1]

        # Open ledger screen
        await app.callback(worker, {'data': 'pl:ledger:0'})
        assert 'Пополнение' in app.tg.out[-1][1] and 'Возврат' in app.tg.out[-1][1]

        # Wallet stays reachable through Subscription even after access expires.
        app.db.modify_access(worker, OWNER, 'revoke')
        await app.show_home(worker)
        assert 'pl:wallet' not in {cb for _, cb in buttons_of(app)}
        await app.callback(worker, {'data': cb_matching(app, 'access')})
        assert 'pl:wallet' in {cb for _, cb in buttons_of(app)}
        await app.callback(worker, {'data': cb_matching(app, 'pl:wallet')})
        assert '100,00 ₽' in app.tg.out[-1][1]
        app.db.block(worker)
        await app.callback(worker, {'data': 'pl:wallet'})
        assert 'Обратись' in app.tg.out[-1][1] or 'ограничен' in app.tg.out[-1][1].lower()

        # Verify duplicate leave_for_home fix: '🏠 Главное меню' clears likes_form.awaiting_step while keeping suspended Tokora draft!
        app.db.grant(U2, 5)
        app.save_wizard_step(U2, 'publish', 'comments', {'name': 'TokDraft'})
        app.likes_store.save_form(U2, 'main', awaiting_step='video', video_url='')
        await app.handle({'update_id': 99, 'message': {'message_id': 99, 'chat': {'id': U2, 'type': 'private'}, 'from': {'id': U2}, 'text': '🏠 Главное меню'}})
        assert app.likes_store.get_form(U2, 'main')['awaiting_step'] == ''
        assert app.db.draft(U2)['mode'] == 'suspended_order'

        # Audit ALL worker messages produced in worker & U2 screens: ZERO third-party wording!
        for chat, text, kb in app.tg.out[worker_out_start:]:
            if chat in (worker, U2):
                blob = (str(text) + ' ' + json.dumps(kb or {}, ensure_ascii=False)).lower()
                for forbidden in FORBIDDEN_WORKER_TERMS:
                    assert forbidden not in blob, f'Worker output leaked term "{forbidden}": {text}'

    asyncio.run(run())


# 11. Direct HTTP Adapter Contract Tests (BoostClient & CryptoPayClient)
def test_direct_http_adapters_validation_and_edge_cases():
    class FakeHttpResponse:
        def __init__(self, status: int, body: object, headers: dict | None = None):
            self.status = status
            self._body = body
            self.headers = headers or {}
        async def json(self):
            if isinstance(self._body, Exception):
                raise self._body
            return self._body
        async def text(self):
            if isinstance(self._body, str):
                return self._body
            return json.dumps(self._body)
        async def __aenter__(self): return self
        async def __aexit__(self, *a): pass

    class FakeHttpSession:
        def __init__(self):
            self.post_queue: list = []
            self.get_queue: list = []
            self.post_calls: list = []
            self.get_calls: list = []
        def post(self, url, **kw):
            self.post_calls.append((url, kw))
            nxt = self.post_queue.pop(0)
            if isinstance(nxt, Exception):
                raise nxt
            return nxt
        def get(self, url, **kw):
            self.get_calls.append((url, kw))
            nxt = self.get_queue.pop(0)
            if isinstance(nxt, Exception):
                raise nxt
            return nxt

    async def run():
        sess = FakeHttpSession()
        cp = CryptoPayClient(sess)
        boost = BoostClient(sess)

        # CryptoPayClient: getInvoices supports list wrapper + dict{'items': [...]} AND retries on 429; createInvoice NEVER retries!
        sess.post_queue = [
            FakeHttpResponse(429, {'ok': False}, headers={'Retry-After': '0'}),
            FakeHttpResponse(200, {'ok': True, 'result': {'items': [{'invoice_id': 77, 'status': 'active'}]}}),
        ]
        items = await cp.get_invoices('tok', testnet=False, invoice_ids=[77])
        assert len(items) == 1 and len(sess.post_calls) == 2

        # Reject bad bot_invoice_url on createInvoice
        sess.post_calls.clear()
        sess.post_queue = [FakeHttpResponse(200, {'ok': True, 'result': {
            'invoice_id': 88, 'payload': 'pl:abc', 'currency_type': 'fiat', 'fiat': 'RUB',
            'amount': '100.00', 'bot_invoice_url': 'https://evil.example/CryptoBot?start=1',
        }})]
        from proxima_bot.likes_api import CryptoPayUnavailable, BoostApiError, BoostStatusUncertain
        with pytest.raises(CryptoPayUnavailable):
            await cp.create_invoice('tok', testnet=False, amount_k=10000, opaque_payload='pl:abc')
        assert len(sess.post_calls) == 1  # Strictly 1 call, no retry!

        # BoostClient: balance floors down fractional kopecks and rejects USD
        sess.get_queue = [FakeHttpResponse(200, {'balance': '400.999', 'currency': 'RUB'})]
        assert await boost.balance('boost_key') == (40099, 'RUB')
        sess.get_queue = [FakeHttpResponse(200, {'balance': '100.00', 'currency': 'USD'})]
        with pytest.raises(BoostApiError):
            await boost.balance('boost_key')

        # BoostClient: catalog rejects wrong product/type or reused ID for video likes / custom comments
        sess.get_queue = [FakeHttpResponse(200, [{'service': 5, 'name': 'TikTok Video Likes', 'rate': '45', 'min': 50, 'max': 1000, 'currency': 'RUB'}])]
        with pytest.raises(BoostApiError):
            await boost.validated_comment_likes_service('boost_key', service_id=5)

        # BoostClient: add_once marks order+error, order_id+error, conflicting order_id, or ok without ID as unknown!
        for bad_reply in (
            {'order': 123, 'error': 'partial failure'},
            {'order_id': 777, 'error': 'invalid_username'},
            {'id': 777, 'error': 'invalid_username'},
            {'order': 123, 'order_id': 456},
            {'ok': True},
            'not-json{{{',
        ):
            sess.get_queue = [FakeHttpResponse(200, bad_reply)]
            r = await boost.add_once('k', {'service_id': 5, 'video_url': VIDEO, 'normalized_username': 'u', 'quantity': 50})
            assert r.outcome == 'unknown'

        # BoostClient: status does NOT misread status.quantity as delivered; checks order identity mismatch; scrubs secret
        sess.get_queue = [FakeHttpResponse(200, {'order': 10, 'status': 'Completed', 'quantity': '50', 'charge': '2.25'})]
        st = await boost.status('secret_key', 10, ordered_quantity=50)
        assert st['delivered'] is None and st['delivered_provenance'] == 'unknown' and st['charge_k'] == 225

        sess.get_queue = [FakeHttpResponse(200, {'order': 999, 'status': 'Completed', 'quantity': '50'})]
        with pytest.raises(BoostStatusUncertain):
            await boost.status('secret_key', 10, ordered_quantity=50)

    asyncio.run(run())


# 12. Owner Manual Audit Binding (Unverified Target), External Refund & Hub Outbox Settlement
def test_owner_audit_unverified_bind_external_refund_and_hub_outbox():
    async def run():
        app, boost, cp = await setup_configured_app(boost_balance='500.00')
        cred_rev = app.likes_store.settings()['boost_cred_rev']
        app.likes_store.admin_adjust_wallet(
            U1, 20000, action_id='init', actor_id=OWNER, reason='seed',
            snapshot={'cred_rev': cred_rev, 'balance_k': 50000, 'currency': 'RUB'}, now_ts=100,
        )
        o, _ = app.likes_store.create_order_reservation(
            uid=U1, origin_workspace='main', confirm_nonce='n1',
            video_url=VIDEO, canonical_video_id='7400000000000000001',
            normalized_username='unverified_author', display_username='@unverified_author',
            quantity=50, expected_quote_revision=app.likes_store.settings()['quote_revision'],
            expected_rate_k=5000, expected_total_k=250, expected_service_id=5, now_ts=100,
        )
        boost.add_mode = 'unknown'
        await app.likes_service.dispatch_due_orders()
        assert app.likes_store.get_order(o['id'])['state'] == 'submission_unknown'

        # Owner opens review -> binds candidate ID 7777 which is OMITTED from recent_orders -> requires documented note!
        boost.recent = []
        boost.statuses[7777] = {'status': 'In progress', 'charge': '2.25'}
        await app.callback(OWNER, {'data': f'pl:adm:obind:{o["id"]}'})
        await app.handle({'update_id': 20, 'message': {'message_id': 20, 'chat': {'id': OWNER, 'type': 'private'}, 'from': {'id': OWNER}, 'text': '7777'}})
        assert 'Ручное подтверждение ID' in app.tg.out[-1][1] and 'НЕ подтверждена API' in app.tg.out[-1][1]
        await app.handle({'update_id': 21, 'message': {'message_id': 21, 'chat': {'id': OWNER, 'type': 'private'}, 'from': {'id': OWNER}, 'text': 'Сверено по ЛК Boost'}})
        await app.callback(OWNER, {'data': cb_matching(app, 'pl:adm:cfm:')})
        bound = app.likes_store.get_order(o['id'])
        assert bound['external_id'] == 7777 and bound['settle_note'] == 'Сверено по ЛК Boost'

        # Owner partial audit resolution via UI
        await app.callback(OWNER, {'data': f'pl:adm:ores:{o["id"]}:partial'})
        await app.handle({'update_id': 22, 'message': {'message_id': 22, 'chat': {'id': OWNER, 'type': 'private'}, 'from': {'id': OWNER}, 'text': '1.50'}})
        await app.handle({'update_id': 23, 'message': {'message_id': 23, 'chat': {'id': OWNER, 'type': 'private'}, 'from': {'id': OWNER}, 'text': '30'}})
        await app.handle({'update_id': 24, 'message': {'message_id': 24, 'chat': {'id': OWNER, 'type': 'private'}, 'from': {'id': OWNER}, 'text': 'Частичное по сверке'}})
        await app.callback(OWNER, {'data': cb_matching(app, 'pl:adm:cfm:')})
        final_o = app.likes_store.get_order(o['id'])
        assert final_o['state'] == 'partial_settled' and final_o['retained_k'] == 150 and final_o['refunded_k'] == 100
        assert app.likes_store.wallet_balance_k(U1) == 19850  # 20000 - 150 (held 250, refunded 100)

        # Owner external refund audit for waiting topup
        boost.balance_rub = '100.00'
        inv = await app.likes_service.create_topup_invoice(U1, 'main', 30000)
        cp.invoices[inv['external_invoice_id']].update({'status': 'paid', 'paid_asset': 'USDT', 'paid_amount': '3.10'})
        await app.likes_service.check_topup(int(inv['id']))
        await app.callback(OWNER, {'data': f'pl:adm:tref:{inv["id"]}'})
        await app.handle({'update_id': 25, 'message': {'message_id': 25, 'chat': {'id': OWNER, 'type': 'private'}, 'from': {'id': OWNER}, 'text': 'tx-refund-99'}})
        await app.callback(OWNER, {'data': cb_matching(app, 'pl:adm:cfm:')})
        assert app.likes_store.get_topup(int(inv['id']))['state'] == 'refunded_external'
        assert app.likes_store.wallet_balance_k(U1) == 19850  # Never entered wallet!

        # Hub NotificationOutbox: delivers 'pl:' settlement even when hub_entitled(U1) is False, unless U1 is blocked!
        db_hub = ExtendedStore(':memory:')
        tg_hub = FakeTG()
        ws = WorkspaceApp(Config('bot_tok', 'up_tok', OWNER, hub_mode=True), db_hub, tg_hub, None)
        db_hub.register(U1)
        async def deny_hub(_uid): return False
        ws.hub_entitled = deny_hub  # Subscription expired in Hub
        from unittest.mock import AsyncMock
        ws.hub_get = AsyncMock(return_value={"soft_visible": True})
        ws.notification_outbox.enqueue('pl:test_credit:1', U1, 'orders', 'Credit', text='Баланс пополнен')
        row = dict(db_hub.conn.execute("SELECT * FROM hub_notifications WHERE event_key='pl:test_credit:1'").fetchone())
        tg_sent = []
        async def fake_outbox_call(method, data, **kw):
            tg_sent.append((method, data))
            return {'message_id': 1}
        ws.tg.call = fake_outbox_call
        await ws.notification_outbox.deliver(row)
        assert len(tg_sent) == 1  # Delivered to expired-access user!
        ws.hub_get.return_value = {"soft_visible": False}
        ws.notification_outbox.enqueue('pl:hidden:1', U1, 'orders', 'Credit', text='Баланс пополнен')
        hidden = dict(db_hub.conn.execute("SELECT * FROM hub_notifications WHERE event_key='pl:hidden:1'").fetchone())
        await ws.notification_outbox.deliver(hidden)
        assert len(tg_sent) == 1
        assert db_hub.conn.execute("SELECT status FROM hub_notifications WHERE event_key='pl:hidden:1'").fetchone()[0] == 'superseded'
        # Blocked user's outbox item is superseded
        db_hub.block(U1)
        ws.notification_outbox.enqueue('pl:test_credit:2', U1, 'orders', 'Credit', text='Баланс пополнен')
        row2 = dict(db_hub.conn.execute("SELECT * FROM hub_notifications WHERE event_key='pl:test_credit:2'").fetchone())
        await ws.notification_outbox.deliver(row2)
        assert len(tg_sent) == 1
        assert db_hub.conn.execute("SELECT status FROM hub_notifications WHERE event_key='pl:test_credit:2'").fetchone()[0] == 'superseded'
        await ws.close()
        db_hub.close()

    asyncio.run(run())


# 13. Exhaustive Screen & Button Walker across Worker + Owner Consoles (Rich HTML & callback <=64B checks)
def test_every_screen_route_and_volume_bridge_with_real_cabinet_telegram():
    async def run():
        db = ExtendedStore(':memory:', timezone_name='Asia/Jerusalem')
        tg = Transport()
        ws = WorkspaceApp(Config('bot_tok', 'up_tok', OWNER, hub_mode=True, timezone_name='Asia/Jerusalem'), db, tg, None)
        boost = FakeBoost('500.00')
        cp = FakeCryptoPay()
        ws.likes_service.boost = boost
        ws.likes_service.crypto_pay = cp

        async def allow_all(_uid): return True
        ws.hub_entitled = allow_all

        try:
            db.grant(U1, 10)
            db.assign(U1, 'acc1')
            db.touch_user(U1, 'Worker', 'One', 'w1')
            c = ws.cabinets['main'].app
            await ws.likes_service.verify_and_save_boost_key('boost_key_walker_123')
            await ws.likes_service.verify_and_save_cp_key('12345:AAFakeCryptoTokenWalker1234567890', network='mainnet')
            ws.likes_store.set_enabled(True, 1000)
            snap = {'cred_rev': ws.likes_store.settings()['boost_cred_rev'], 'balance_k': 50000, 'currency': 'RUB'}
            ws.likes_store.admin_adjust_wallet(U1, 20000, action_id='walk', actor_id=OWNER, reason='seed', snapshot=snap, now_ts=1000)

            # Seed one active order and one invoice (both open & paid_waiting)
            inv = await ws.likes_service.create_topup_invoice(U1, 'main', 10000)
            o, _ = ws.likes_store.create_order_reservation(
                uid=U1, origin_workspace='main', confirm_nonce='walk-ord',
                video_url=VIDEO, canonical_video_id='7400000000000000001',
                normalized_username='walk_user', display_username='@walk_user',
                quantity=50, expected_quote_revision=ws.likes_store.settings()['quote_revision'],
                expected_rate_k=5000, expected_total_k=250, expected_service_id=5, now_ts=1000,
            )

            # Hub entry entitlement is separate from a paid Soft subscription.
            # A new, approved member may create a prepaid Likes order, but a denied
            # member must not reach the balance wizard.
            from test_workspaces import query
            access = {'tg_id': U2, 'allowed': True, 'soft_access': False,
                      'is_approved': True, 'is_blocked': False}
            press = query(U2, 123, 'create')
            await ws._handle_chat_update({**press, '_hub_access': access})
            assert db.user(U2) is None
            assert tg.calls[-1][1]['text'] == 'Пока недоступно.'
            await ws._handle_chat_update({**press, '_hub_access': {**access, 'soft_access': True}})
            assert 'Подписка неактивна' in str(tg.calls[-1][1])
            summary = HubHttpServer(ws, '')._member_summary(U2)
            assert not summary['is_active'] and summary['can_create_order']
            db.block(U2)
            assert not HubHttpServer(ws, '')._member_summary(U2)['can_create_order']

            # Walk every worker route through real CabinetTelegram.scope_buttons
            worker_routes = [
                'create', 'new:commentlike', 'pl:menu', 'pl:soft', 'pl:intro', 'pl:new',
                'pl:step:video', 'pl:step:username', 'pl:step:qty',
                'pl:wallet', 'pl:topup:intro', f'pl:inv:{inv["id"]}', f'pl:invchk:{inv["id"]}',
                'pl:ledger:0', 'local_orders:all:0', 'local_orders:open:0',
                'local_orders:history:0', 'local_orders:queued:0', 'local_orders:failed:0',
                f'pl:o:{o["id"]}:all:0', f'pl:o:{o["id"]}:open:0',
            ]
            for route in worker_routes:
                await c.callback(U1, {'data': route})

            # Walk every owner route + likesPerItem Soft cap bridge!
            owner_routes = [
                'admin', 'adm:section:billing', 'adm:section:orders',
                'pl:adm:dash', 'pl:adm:refresh',
                'pl:adm:orders:all:0', 'pl:adm:orders:active:0', 'pl:adm:orders:completed:0',
                'pl:adm:orders:review:0', 'pl:adm:orders:canceled:0',
                f'pl:adm:o:{o["id"]}:all:0', f'pl:adm:orev:{o["id"]}:all:0', f'pl:adm:obind:{o["id"]}',
                'pl:adm:topups:waiting:0', 'pl:adm:topups:credited:0', 'pl:adm:topups:open:0',
                'pl:adm:topups:review:0', 'pl:adm:topups:expired:0',
                f'pl:adm:t:{inv["id"]}:open:0', f'pl:adm:tchk:{inv["id"]}:open:0',
                'pl:adm:bals:0', 'pl:adm:bsearch', f'pl:adm:u:{U1}',
                f'pl:adm:ul:{U1}:0', f'pl:adm:uo:{U1}:0', f'pl:adm:ut:{U1}:0', f'pl:adm:uadj:{U1}',
                'pl:adm:stats:today', 'pl:adm:stats:7d', 'pl:adm:stats:30d', 'pl:adm:stats:all',
                'pl:adm:set', 'pl:adm:srate', 'adm:vfield:likesPerItem', 'pl:adm:stest', 'pl:adm:stoggle',
            ]
            for route in owner_routes:
                await c.callback(OWNER, {'data': route})
                if route == 'adm:vfield:likesPerItem':
                    assert 'likesPerItem' == c.db.draft(OWNER)['step']

            # Validate EVERY emitted inline button & Rich button stays strictly <= 64 UTF-8 bytes
            import re as _re
            for method, payload in tg.calls:
                markup = payload.get('reply_markup') or {}
                for row in markup.get('inline_keyboard', []):
                    for btn in row:
                        if 'callback_data' in btn:
                            assert 1 <= len(btn['callback_data'].encode('utf-8')) <= 64, btn
                        if 'url' in btn:
                            assert btn['url'].startswith('https://')
                rich_html = (payload.get('rich_message') or {}).get('html', '')
                for tok in _re.findall(r'type="callback_data" data="([^"]+)"', rich_html):
                    assert 1 <= len(tok.encode('utf-8')) <= 64, tok
        finally:
            await ws.close()
            db.close()

    asyncio.run(run())


# 14. Plain Fallback Mode, /cancel Draft Isolation, Boost 'Error' Review, Stale Open Invoice Check & Owner Local Orders
def test_plain_fallback_cancel_isolation_error_status_and_owner_local_orders():
    from html.parser import HTMLParser
    from proxima_bot.api import Telegram

    class _HTMLValidator(HTMLParser):
        def __init__(self):
            super().__init__()
            self.stack = []
        def handle_starttag(self, tag, attrs):
            if tag not in ('br', 'hr'):
                self.stack.append(tag)
        def handle_endtag(self, tag):
            assert self.stack and self.stack[-1] == tag, f'Unbalanced HTML tag </{tag}> with stack {self.stack}'
            self.stack.pop()

    class PlainMockSession:
        def __init__(self):
            self.requests = []
        def post(self, url, json=None, **kw):
            self.requests.append((url.rsplit('/', 1)[-1], json))
            idx = len(self.requests)
            payload_bytes = __import__('json').dumps({'ok': True, 'result': {'message_id': idx}}).encode()
            class Content:
                async def iter_chunked(self, _n):
                    yield payload_bytes
            class Resp:
                status = 200
                headers = {}
                content = Content()
                async def __aenter__(self_inner): return self_inner
                async def __aexit__(self_inner, *a): pass
            return Resp()

    async def run():
        db = ExtendedStore(':memory:', timezone_name='Asia/Jerusalem')
        sess = PlainMockSession()
        tg = Telegram(sess, 'bot_token')
        tg._rich_supported = False  # Force plain Telegram fallback on EVERY screen!
        tg.member_privacy_owner = OWNER
        api = FakeAPI()
        db.grant(U1, 10)
        db.assign(U1, 'acc1')
        db.touch_user(U1, 'User', 'One', 'u1')
        app = ProximaApp(Config('bot_token', 'up', OWNER), db, tg, api)
        boost = FakeBoost('500.00')
        cp = FakeCryptoPay()
        app.likes_service.boost = boost
        app.likes_service.crypto_pay = cp
        app.payment_session = sess
        await app.likes_service.verify_and_save_boost_key('secret_plain_test_123')
        await app.likes_service.verify_and_save_cp_key('12345:AAFakePlainCryptoPayToken123456', network='mainnet')
        app.likes_store.set_enabled(True, 1000)

        # Configure owner local Likes order + Soft task; check owner's Мои заказы ('bot_tasks:0')
        snap = {'cred_rev': app.likes_store.settings()['boost_cred_rev'], 'balance_k': 50000, 'currency': 'RUB'}
        app.likes_store.admin_adjust_wallet(OWNER, 10000, action_id='o1', actor_id=OWNER, reason='seed', snapshot=snap, now_ts=100)
        app.likes_store.admin_adjust_wallet(U1, 10000, action_id='u1', actor_id=OWNER, reason='seed', snapshot=snap, now_ts=100)
        owner_ord, _ = app.likes_store.create_order_reservation(
            uid=OWNER, origin_workspace='main', confirm_nonce='own-1',
            video_url=VIDEO, canonical_video_id='7400000000000000001',
            normalized_username='own_author', display_username='@own_author',
            quantity=50, expected_quote_revision=app.likes_store.settings()['quote_revision'],
            expected_rate_k=5000, expected_total_k=250, expected_service_id=5, now_ts=100,
        )
        await app.callback(OWNER, {'data': 'bot_tasks:0'})
        assert f'pl:o:{owner_ord["id"]}:all:0' in {b['callback_data'] for r in sess.requests[-1][1]['reply_markup']['inline_keyboard'] for b in r if 'callback_data' in b}

        # Invoke plain fallback screens (invoice, order, admin dash, stats) & validate balanced HTML tags + URL button
        cp.invoices[7999] = {
            'invoice_id': 7999, 'status': 'active', 'currency_type': 'fiat', 'fiat': 'RUB',
            'amount': '100.00', 'payload': 'pl:stale', 'bot_invoice_url': 'https://t.me/CryptoBot?start=IV7999',
            'expiration_date': '2020-01-01T00:00:00Z',
        }
        await app.callback(U1, {'data': 'pl:buy:100'})
        inv_msg = sess.requests[-1][1]
        assert any(b.get('url', '').startswith('https://t.me/CryptoBot') for r in inv_msg['reply_markup']['inline_keyboard'] for b in r)
        # Simulate local past-expiry on invoice -> replacement checks stale invoice first before creating a new one!
        app.likes_store.conn.execute("UPDATE likes_topups SET expires_at=500 WHERE user_id=?", (U1,))
        app.likes_store.conn.commit()
        cp.invoices[app.likes_store.get_topup(1)['external_invoice_id']]['status'] = 'expired'
        inv2 = await app.likes_service.create_topup_invoice(U1, 'main', 10000)
        assert app.likes_store.get_topup(1)['state'] == 'expired' and inv2['id'] == 2

        # /cancel inside Proxima Likes input clears awaiting_step WITHOUT erasing Soft draft!
        app.save_wizard_step(U1, 'publish', 'comments', {'name': 'PreserveMySoftDraft'})
        await app.callback(U1, {'data': 'pl:new'})
        assert app.likes_store.get_form(U1, 'main')['awaiting_step'] == 'video'
        await app.command(U1, '/cancel')
        assert app.likes_store.get_form(U1, 'main')['awaiting_step'] == ''
        assert app.db.draft(U1)['data']['name'] == 'PreserveMySoftDraft'

        # Boost status='Error' moves accepted order into 'review' keeping hold & notifying owner!
        await app.likes_service.dispatch_due_orders()
        ext_own = app.likes_store.get_order(owner_ord['id'])['external_id']
        boost.statuses[ext_own] = {'status': 'Error'}
        err_o = await app.likes_service.sync_order(owner_ord['id'])
        assert err_o['state'] == 'review' and app.likes_store.wallet_balance_k(OWNER) == 9750

        # Render admin & stats screens in plain fallback & validate ALL emitted HTML tags
        await app.callback(OWNER, {'data': 'pl:adm:dash'})
        await app.callback(OWNER, {'data': 'pl:adm:stats:today'})
        await app.callback(U1, {'data': 'pl:intro'})
        for method, req in sess.requests:
            text_body = req.get('text') or ''
            if text_body and req.get('parse_mode') == 'HTML':
                v = _HTMLValidator()
                v.feed(text_body)
                assert not v.stack, f'Unclosed tags {v.stack} in: {text_body}'
                assert len(text_body) <= 4096

        db.close()

    asyncio.run(run())


# 15. Regression suite for all 6 critical pre-launch fixes
def test_prelaunch_critical_fixes_regression():
    async def run():
        clock = [10_000]
        app, boost, cp = await setup_configured_app(boost_balance='500.00')
        app.likes_service._now = lambda: clock[0]

        cred_rev = app.likes_store.settings()['boost_cred_rev']
        snap = {'cred_rev': cred_rev, 'balance_k': 50000, 'currency': 'RUB'}
        app.likes_store.admin_adjust_wallet(
            U1, 25000, action_id='seed-u1', actor_id=OWNER, reason='seed', snapshot=snap, now_ts=clock[0],
        )

        # (1) Stale 'creating' top-up recovery after crash (both background poll & user retry recover via payload)
        creating_row, is_new = app.likes_store.prepare_topup_attempt(U2, 'main', 10000, clock[0])
        assert is_new and creating_row['state'] == 'creating'
        # Simulate Crypto Pay having created the invoice right as our process crashed before activate_topup
        cp.invoices[9101] = {
            'invoice_id': 9101,
            'status': 'active',
            'currency_type': 'fiat',
            'fiat': 'RUB',
            'amount': '100.00',
            'payload': creating_row['invoice_payload'],
            'bot_invoice_url': 'https://t.me/CryptoBot?start=IV9101',
            'expiration_date': '2030-01-01T00:00:00Z',
        }
        # Immediate retry from user recovers orphaned creating row instead of returning a broken creating card
        recovered_retry = await app.likes_service.create_topup_invoice(U2, 'main', 10000)
        assert recovered_retry['id'] == creating_row['id']
        assert recovered_retry['state'] == 'open'
        assert recovered_retry['external_invoice_id'] == 9101
        assert recovered_retry['bot_invoice_url'] == 'https://t.me/CryptoBot?start=IV9101'

        # Also verify background poll_due_topups recovers an aged 'creating' row and credits if already paid
        app.likes_store.conn.execute(
            "UPDATE likes_topups SET state='creating', external_invoice_id=NULL, bot_invoice_url='', created_at=?, next_check_at=? WHERE id=?",
            (clock[0] - 30, clock[0] - 15, creating_row['id']),
        )
        app.likes_store.conn.commit()
        cp.invoices[9101].update({'status': 'paid', 'paid_asset': 'USDT', 'paid_amount': '1.05'})
        await app.likes_service.poll_due_topups()
        assert app.likes_store.get_topup(int(creating_row['id']))['state'] == 'credited'
        assert app.likes_store.wallet_balance_k(U2) == 10000

        # (2) Replacing funded Boost key with 10 RUB token rejected even when same admin flow is used
        # Create liabilities of ~197.50 RUB total
        app.likes_store.admin_adjust_wallet(
            U1, -5250, action_id='adj-19750', actor_id=OWNER, reason='exact-19750', snapshot=snap, now_ts=clock[0],
        )
        # U1=197.50, U2=100.00 -> trim U2 down to 0 so exact liability = 197.50 RUB
        app.likes_store.admin_adjust_wallet(
            U2, -10000, action_id='zero-u2-bal', actor_id=OWNER, reason='trim', snapshot=snap, now_ts=clock[0],
        )
        assert app.likes_store.wallet_liability_k() == 19750

        low_key = 'low_balance_token_10rub'
        boost.balance_rub = '10.00'
        await app.callback(OWNER, {'data': 'pl:adm:sboost'})
        await app.handle({'update_id': 901, 'message': {'message_id': 901, 'chat': {'id': OWNER, 'type': 'private'}, 'from': {'id': OWNER}, 'text': low_key}})
        assert 'превышают этот баланс' in app.tg.out[-1][1]
        assert app.likes_store.settings()['boost_cred_rev'] == cred_rev  # Unchanged!

        # Different funded token (>= 197.50 RUB) triggers explicit confirmation instead of silent overwrite
        boost.balance_rub = '250.00'
        good_new_key = 'new_funded_token_250rub'
        await app.callback(OWNER, {'data': 'pl:adm:sboost'})
        await app.handle({'update_id': 902, 'message': {'message_id': 902, 'chat': {'id': OWNER, 'type': 'private'}, 'from': {'id': OWNER}, 'text': good_new_key}})
        assert 'Подтверждение смены токена Boost' in app.tg.out[-1][1]
        assert app.likes_store.settings()['boost_cred_rev'] == cred_rev  # Still old until confirmed
        cfm_switch = cb_matching(app, 'pl:adm:cfm:')
        await app.callback(OWNER, {'data': cfm_switch})
        assert app.likes_store.settings()['boost_cred_rev'] != cred_rev

        # (3) Canceled after prior charge OR Canceled without charge goes to 'review' (no false auto-refund / 'reported')
        boost.balance_rub = '500.00'
        await app.likes_service.refresh_catalog_and_balance()
        q_rev = app.likes_store.settings()['quote_revision']
        ord_paid_then_cxl, _ = app.likes_store.create_order_reservation(
            uid=U1, origin_workspace='main', confirm_nonce='cxl-prior-charge',
            video_url=VIDEO, canonical_video_id='7400000000000000001',
            normalized_username='cxl_a', display_username='@cxl_a', quantity=50,
            expected_quote_revision=q_rev, expected_rate_k=5000, expected_total_k=250, expected_service_id=5, now_ts=clock[0],
        )
        ord_bare_cxl, _ = app.likes_store.create_order_reservation(
            uid=U1, origin_workspace='main', confirm_nonce='cxl-bare',
            video_url=VIDEO, canonical_video_id='7400000000000000001',
            normalized_username='cxl_b', display_username='@cxl_b', quantity=50,
            expected_quote_revision=q_rev, expected_rate_k=5000, expected_total_k=250, expected_service_id=5, now_ts=clock[0],
        )
        ord_zero_cxl, _ = app.likes_store.create_order_reservation(
            uid=U1, origin_workspace='main', confirm_nonce='cxl-zero',
            video_url=VIDEO, canonical_video_id='7400000000000000001',
            normalized_username='cxl_c', display_username='@cxl_c', quantity=50,
            expected_quote_revision=q_rev, expected_rate_k=5000, expected_total_k=250, expected_service_id=5, now_ts=clock[0],
        )
        await app.likes_service.dispatch_due_orders()
        ext_a = app.likes_store.get_order(ord_paid_then_cxl['id'])['external_id']
        ext_b = app.likes_store.get_order(ord_bare_cxl['id'])['external_id']
        ext_c = app.likes_store.get_order(ord_zero_cxl['id'])['external_id']

        bal_before_cancel_checks = app.likes_store.wallet_balance_k(U1)
        boost.statuses[ext_a] = {'status': 'In progress', 'charge': '2.25'}
        await app.likes_service.sync_order(ord_paid_then_cxl['id'])
        boost.statuses[ext_a] = {'status': 'Canceled'}  # No charge field in final cancel after prior 2.25!
        res_a = await app.likes_service.sync_order(ord_paid_then_cxl['id'])
        assert res_a['state'] == 'review' and res_a['refunded_k'] == 0 and res_a['delivered_provenance'] == 'unknown'

        boost.statuses[ext_b] = {'status': 'Canceled'}  # Missing charge entirely
        res_b = await app.likes_service.sync_order(ord_bare_cxl['id'])
        assert res_b['state'] == 'review' and res_b['refunded_k'] == 0 and res_b['delivered_provenance'] == 'unknown'

        boost.statuses[ext_c] = {'status': 'Canceled', 'charge': '0'}  # Explicit zero charge, no remains/delivered
        res_c = await app.likes_service.sync_order(ord_zero_cxl['id'])
        assert res_c['state'] == 'canceled' and res_c['refunded_k'] == 250
        assert res_c['delivered_provenance'] == 'unknown'  # Not forged as 'reported'
        assert app.likes_store.wallet_balance_k(U1) == bal_before_cancel_checks + 250

        # (4) 'review' orders with external_id re-sync automatically AND via manual refresh button
        ord_err, _ = app.likes_store.create_order_reservation(
            uid=U1, origin_workspace='main', confirm_nonce='err-to-comp',
            video_url=VIDEO, canonical_video_id='7400000000000000001',
            normalized_username='err_recover', display_username='@err_recover', quantity=50,
            expected_quote_revision=q_rev, expected_rate_k=5000, expected_total_k=250, expected_service_id=5, now_ts=clock[0],
        )
        await app.likes_service.dispatch_due_orders()
        ext_err = app.likes_store.get_order(ord_err['id'])['external_id']
        boost.statuses[ext_err] = {'status': 'Error'}
        assert (await app.likes_service.sync_order(ord_err['id']))['state'] == 'review'
        # Verify admin order detail shows manual refresh button while in review
        await app.callback(OWNER, {'data': f'pl:adm:o:{ord_err["id"]}:all:0'})
        assert any(cb.startswith(f'pl:adm:osync:{ord_err["id"]}') for _, cb in buttons_of(app))
        # When Boost later transitions Error -> Completed, background poll (after 120s delay) settles it!
        boost.statuses[ext_err] = {'status': 'Completed', 'delivered': 50, 'charge': '2.25'}
        clock[0] += 130
        await app.likes_service.poll_due_orders()
        settled_err = app.likes_store.get_order(ord_err['id'])
        assert settled_err['state'] == 'completed' and settled_err['delivered'] == 50 and settled_err['charge_k'] == 225

        # Clean up earlier non-terminal review orders via owner audit so queue test is clean
        for rev_id in (ord_paid_then_cxl['id'], ord_bare_cxl['id']):
            app.likes_store.resolve_order_review(
                rev_id, outcome='cancel', retained_k=0, delivered=0, actual_charge_k=0,
                actor_id=OWNER, note='cleanup', now_ts=clock[0],
            )

        # (5) First 20 unaffordable 100-like orders do NOT starve 21st affordable 50-like order on 3.00 RUB balance
        boost.balance_rub = '3.00'
        boost.add_calls.clear()
        await app.likes_service.refresh_catalog_and_balance()
        big_ids = []
        for idx in range(20):
            big_o, _ = app.likes_store.create_order_reservation(
                uid=U1, origin_workspace='main', confirm_nonce=f'big-{idx}',
                video_url=VIDEO, canonical_video_id='7400000000000000001',
                normalized_username=f'big_{idx}', display_username=f'@big_{idx}', quantity=100,
                expected_quote_revision=q_rev, expected_rate_k=5000, expected_total_k=500, expected_service_id=5, now_ts=clock[0],
            )
            big_ids.append(big_o['id'])
        small_o, _ = app.likes_store.create_order_reservation(
            uid=U1, origin_workspace='main', confirm_nonce='small-21',
            video_url=VIDEO, canonical_video_id='7400000000000000001',
            normalized_username='small_21', display_username='@small_21', quantity=50,
            expected_quote_revision=q_rev, expected_rate_k=5000, expected_total_k=250, expected_service_id=5, now_ts=clock[0],
        )
        await app.likes_service.dispatch_due_orders()
        assert app.likes_store.get_order(small_o['id'])['state'] == 'accepted'
        assert all(app.likes_store.get_order(bid)['state'] == 'waiting_supplier_balance' for bid in big_ids)
        assert [c['id'] for c in boost.add_calls] == [small_o['id']]

        # (6) Background catalog refresh updates 45->60 RUB and min 50->100, blocking queued 50-like order BEFORE add_once!
        q50, _ = app.likes_store.create_order_reservation(
            uid=U1, origin_workspace='main', confirm_nonce='cat-change-50',
            video_url=VIDEO, canonical_video_id='7400000000000000001',
            normalized_username='cat_change_user', display_username='@cat_change_user', quantity=50,
            expected_quote_revision=q_rev, expected_rate_k=5000, expected_total_k=250, expected_service_id=5, now_ts=clock[0],
        )
        boost.balance_rub = '500.00'
        boost.sup_rate = '60'
        boost.min_q = 100
        boost.add_calls.clear()
        clock[0] += 70  # Exceeds CATALOG_REFRESH_SECONDS=60 and backoff
        await app.likes_service.step_once()
        s_after = app.likes_store.settings()
        assert s_after['catalog_supplier_rate_k'] == 6000 and s_after['catalog_min_qty'] == 100
        q50_row = app.likes_store.get_order(q50['id'])
        assert q50_row['state'] == 'waiting_supplier_balance' and q50_row['external_id'] is None
        assert q50['id'] not in [c['id'] for c in boost.add_calls]
        # Meanwhile raising retail rate to 70 RUB lets new >=100 orders dispatch, while old 50-like order remains safely held!
        app.likes_store.set_retail_rate(7000, now_ts=clock[0])
        q_new_100, _ = app.likes_store.create_order_reservation(
            uid=U1, origin_workspace='main', confirm_nonce='new-100-70rub',
            video_url=VIDEO, canonical_video_id='7400000000000000001',
            normalized_username='new_100_user', display_username='@new_100_user', quantity=100,
            expected_quote_revision=app.likes_store.settings()['quote_revision'],
            expected_rate_k=7000, expected_total_k=700, expected_service_id=5, now_ts=clock[0],
        )
        clock[0] += 70
        await app.likes_service.step_once()
        assert app.likes_store.get_order(q_new_100['id'])['state'] == 'accepted'
        assert app.likes_store.get_order(q50['id'])['state'] == 'waiting_supplier_balance'
        assert q50['id'] not in [c['id'] for c in boost.add_calls]

        app.db.close()

    asyncio.run(run())


# 16. Hub Boost Token Intake Persistence, Error Retention, Cancel & Numeric Float Parsing
def test_boost_key_hub_flow_persistence_and_errors(tmp_path):
    from proxima_bot.likes_api import (
        BoostApiError,
        BoostClient,
        _ceil_or_half_up_kopecks,
        _floor_kopecks,
    )

    assert _floor_kopecks(250.5) == 25050
    assert _floor_kopecks('250,55') == 25055
    assert _ceil_or_half_up_kopecks('45.125') == 4513
    assert _ceil_or_half_up_kopecks(45.5) == 4550

    class _FakeResp:
        def __init__(self, status: int, body: bytes):
            self.status = status
            self._body = body

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            return False

        async def read(self):
            return self._body

        async def text(self):
            return self._body.decode('utf-8')

    class _FakeSession:
        def __init__(self, responder):
            self._responder = responder

        def get(self, url, params=None, **_kw):
            return self._responder(url, params or {})

    async def check_direct_boost_client():
        def resp_401(_url, _params):
            return _FakeResp(401, b'{"error": "Invalid API key"}')

        client_err = BoostClient(_FakeSession(resp_401))
        with pytest.raises(BoostApiError) as ei:
            await client_err.balance('bad_key')
        assert '401' in str(ei.value) and 'Invalid API key' in str(ei.value)

        def resp_float(_url, params):
            if params.get('action') == 'balance':
                return _FakeResp(200, b'{"balance": 1500.00, "currency": "RUB"}')
            return _FakeResp(200, json.dumps([{
                'service': 7, 'name': 'TikTok Comment Likes', 'category': 'TikTok',
                'rate': 45.125, 'min': 50, 'max': 1000, 'currency': 'RUB',
            }]).encode())

        client_ok = BoostClient(_FakeSession(resp_float))
        bal = await client_ok.balance('good_key')
        assert bal == (150000, 'RUB')
        picked = await client_ok.validated_comment_likes_service('good_key', service_id=7)
        assert picked['rate_k'] == 4513 and picked['service_id'] == 7

    asyncio.run(check_direct_boost_client())

    async def run():
        db_path = str(tmp_path / 'hub_boost_keys.sqlite3')
        tg = Transport()
        db1 = ExtendedStore(db_path, timezone_name='Asia/Jerusalem')
        ws1 = WorkspaceApp(Config('bot_tok', 'up_tok', OWNER, hub_mode=True, timezone_name='Asia/Jerusalem'), db1, tg, None)
        boost = FakeBoost('500.00')
        cp = FakeCryptoPay()
        ws1.likes_service.boost = boost
        ws1.likes_service.crypto_pay = cp

        async def allow_all(_uid):
            return True

        ws1.hub_entitled = allow_all
        inbox1 = UpdateInbox(ws1)

        async def _drain(inbox):
            rows = inbox.ready(20)
            for row in rows:
                await inbox.process(row)

        def _hub_push(inbox, upd: dict):
            payload = dict(upd)
            payload['_hub_access'] = {
                'tg_id': OWNER, 'allowed': True, 'soft_access': True,
                'is_approved': True, 'is_blocked': False, 'is_owner': True,
            }
            return inbox.persist_hub_update(payload)

        def _last_payload() -> dict:
            return tg.calls[-1][1]

        def _last_text() -> str:
            p = _last_payload()
            return str(p.get('text') or (p.get('rich_message') or {}).get('html') or '')

        def _btn_cb(label_part: str) -> str:
            kb = _last_payload().get('reply_markup') or {}
            for row in kb.get('inline_keyboard', []):
                for btn in row:
                    if label_part in str(btn.get('text') or ''):
                        return btn['callback_data']
            raise AssertionError(f'Button {label_part!r} not found in {kb}')

        try:
            # 1) Render settings -> click Токен Boost -> click Проверить API (`pl:adm:stest`) via real Hub wc: tokens
            await ws1.cabinets['main'].app.likes_ui.admin_settings(OWNER)
            boost_cb = _btn_cb('Токен Boost')
            chk_cb = _btn_cb('Проверить API')

            _hub_push(inbox1, {'update_id': 502, 'callback_query': {
                'id': 'cb502', 'from': {'id': OWNER}, 'message': {'chat': {'id': OWNER, 'type': 'private'}, 'message_id': 2},
                'data': boost_cb,
            }})
            await _drain(inbox1)
            assert (ws1.likes_store.pending_key_prompt() or {}).get('kind') == 'boost'

            _hub_push(inbox1, {'update_id': 503, 'callback_query': {
                'id': 'cb503', 'from': {'id': OWNER}, 'message': {'chat': {'id': OWNER, 'type': 'private'}, 'message_id': 3},
                'data': chk_cb,
            }})
            await _drain(inbox1)
            # Pending Boost prompt must stay armed across Settings checks and show cancel button!
            assert (ws1.likes_store.pending_key_prompt() or {}).get('kind') == 'boost'
            last_text = _last_text()
            assert 'Boost:' in last_text and 'Crypto Pay:' in last_text
            assert 'Ожидается API-ключ Boost' in last_text
            cxl_cb = _btn_cb('Отменить ввод токена')

            # 2) Rejected Boost key keeps prompt armed and surfaces HTTP detail
            orig_balance = boost.balance
            async def bad_balance(key):
                if key == 'wrong_key_1':
                    raise BoostApiError('Boost вернул HTTP 401: Invalid API key')
                return await orig_balance(key)
            boost.balance = bad_balance

            _hub_push(inbox1, {'update_id': 504, 'message': {
                'message_id': 504, 'chat': {'id': OWNER, 'type': 'private'}, 'from': {'id': OWNER},
                'text': 'wrong_key_1',
            }})
            await _drain(inbox1)
            assert 'Ключ Boost не принят' in _last_text() and 'Invalid API key' in _last_text()
            assert (ws1.likes_store.pending_key_prompt() or {}).get('kind') == 'boost'

            # 3) Plain message WITHOUT reply_to_message, wrapped in backticks + Boost URL, is accepted & extracted!
            raw_wrapped = '`https://boost-project.pro/api/v1?key=new_boost_token_987`'
            _hub_push(inbox1, {'update_id': 505, 'message': {
                'message_id': 505, 'chat': {'id': OWNER, 'type': 'private'}, 'from': {'id': OWNER},
                'text': raw_wrapped,
            }})
            stored_row = ws1.db.conn.execute('SELECT payload FROM telegram_inbox WHERE update_id=505').fetchone()
            assert 'new_boost_token_987' not in stored_row['payload']
            await _drain(inbox1)
            assert ws1.likes_store.pending_key_prompt() is None
            assert ws1.likes_store.decrypt_credential(ws1.likes_store.settings()['boost_cred_rev'])[1] == 'new_boost_token_987'
            assert 'Настроен' in _last_text()

            # 4) Cancel button `pl:adm:scxl` disarms prompt cleanly
            boost_cb2 = _btn_cb('Токен Boost')
            chk_cb2 = _btn_cb('Проверить API')
            _hub_push(inbox1, {'update_id': 506, 'callback_query': {
                'id': 'cb506', 'from': {'id': OWNER}, 'message': {'chat': {'id': OWNER, 'type': 'private'}, 'message_id': 4},
                'data': boost_cb2,
            }})
            await _drain(inbox1)
            _hub_push(inbox1, {'update_id': 507, 'callback_query': {
                'id': 'cb507', 'from': {'id': OWNER}, 'message': {'chat': {'id': OWNER, 'type': 'private'}, 'message_id': 5},
                'data': chk_cb2,
            }})
            await _drain(inbox1)
            assert (ws1.likes_store.pending_key_prompt() or {}).get('kind') == 'boost'
            cxl_cb2 = _btn_cb('Отменить ввод токена')
            _hub_push(inbox1, {'update_id': 508, 'callback_query': {
                'id': 'cb508', 'from': {'id': OWNER}, 'message': {'chat': {'id': OWNER, 'type': 'private'}, 'message_id': 6},
                'data': cxl_cb2,
            }})
            await _drain(inbox1)
            assert ws1.likes_store.pending_key_prompt() is None
            assert 'Ввод токена отменён' in _last_text()

            # 5) Restart persistence: arm Boost prompt -> close ws1 -> fresh ws2 accepts plain Boost key!
            boost_cb3 = _btn_cb('Токен Boost')
            _hub_push(inbox1, {'update_id': 509, 'callback_query': {
                'id': 'cb509', 'from': {'id': OWNER}, 'message': {'chat': {'id': OWNER, 'type': 'private'}, 'message_id': 7},
                'data': boost_cb3,
            }})
            await _drain(inbox1)
            assert (ws1.likes_store.pending_key_prompt() or {}).get('kind') == 'boost'
        finally:
            await ws1.close()
            db1.close()

        db2 = ExtendedStore(db_path, timezone_name='Asia/Jerusalem')
        ws2 = WorkspaceApp(Config('bot_tok', 'up_tok', OWNER, hub_mode=True, timezone_name='Asia/Jerusalem'), db2, tg, None)
        ws2.likes_service.boost = boost
        ws2.likes_service.crypto_pay = cp
        ws2.hub_entitled = allow_all
        inbox2 = UpdateInbox(ws2)
        try:
            assert (ws2.likes_store.pending_key_prompt() or {}).get('kind') == 'boost'
            _hub_push(inbox2, {'update_id': 510, 'message': {
                'message_id': 510, 'chat': {'id': OWNER, 'type': 'private'}, 'from': {'id': OWNER},
                'text': 'restarted_boost_secret_456',
            }})
            await _drain(inbox2)
            assert 'Подтверждение смены токена Boost' in _last_text()
            assert ws2.likes_store.pending_key_prompt() is None
            confirm_switch_cb = _btn_cb('Новый токен того же аккаунта')
            _hub_push(inbox2, {'update_id': 511, 'callback_query': {
                'id': 'cb511', 'from': {'id': OWNER}, 'message': {'chat': {'id': OWNER, 'type': 'private'}, 'message_id': 8},
                'data': confirm_switch_cb,
            }})
            await _drain(inbox2)
            assert ws2.likes_store.decrypt_credential(ws2.likes_store.settings()['boost_cred_rev'])[1] == 'restarted_boost_secret_456'
            assert ws2.likes_store.pending_key_prompt() is None
        finally:
            await ws2.close()
            db2.close()

    asyncio.run(run())


# 17. Rich & Plain Tables, Callouts, Balanced HTML & Worker Term Hygiene
def test_ui_tables_callouts_and_html_balance():
    from html.parser import HTMLParser
    from proxima_bot.api import Telegram

    FORBIDDEN_WORKER_TERMS = ('boost', 'поставщик', 'внешн', 'каталог', 'поставщ')

    class _HTMLValidator(HTMLParser):
        def __init__(self):
            super().__init__()
            self.stack = []

        def handle_starttag(self, tag, attrs):
            if tag not in ('br', 'hr'):
                self.stack.append(tag)

        def handle_endtag(self, tag):
            assert self.stack and self.stack[-1] == tag, f'Unbalanced </{tag}> with stack {self.stack}'
            self.stack.pop()

    class DualMockSession:
        def __init__(self):
            self.requests = []

        def post(self, url, json=None, **kw):
            self.requests.append((url.rsplit('/', 1)[-1], json))
            idx = len(self.requests)
            payload_bytes = json_dumps_bytes({'ok': True, 'result': {'message_id': idx}})

            class Content:
                async def iter_chunked(self, _n):
                    yield payload_bytes

            class Resp:
                status = 200
                headers = {}
                content = Content()

                async def __aenter__(self_inner):
                    return self_inner

                async def __aexit__(self_inner, *a):
                    pass

            return Resp()

    def json_dumps_bytes(obj):
        return json.dumps(obj).encode()

    async def run_mode(*, rich_enabled: bool):
        db = ExtendedStore(':memory:', timezone_name='Asia/Jerusalem')
        sess = DualMockSession()
        tg = Telegram(sess, 'tok')
        tg._rich_supported = rich_enabled
        ws = WorkspaceApp(Config('bot_tok', 'up_tok', OWNER, hub_mode=True, timezone_name='Asia/Jerusalem'), db, tg, None)
        boost = FakeBoost('500.00')
        cp = FakeCryptoPay()
        ws.likes_service.boost = boost
        ws.likes_service.crypto_pay = cp

        async def allow_all(_uid):
            return True

        ws.hub_entitled = allow_all
        try:
            db.grant(U1, 10)
            db.assign(U1, 'acc1')
            db.touch_user(U1, 'Worker', 'One', 'w1')
            c = ws.cabinets['main'].app
            c.tg._rich_supported = rich_enabled
            await ws.likes_service.verify_and_save_boost_key('boost_key_tbl_123')
            await ws.likes_service.verify_and_save_cp_key('12345:AAFakeCryptoTokenTbl1234567890', network='mainnet')
            ws.likes_store.set_enabled(True, 1000)
            snap = {'cred_rev': ws.likes_store.settings()['boost_cred_rev'], 'balance_k': 50000, 'currency': 'RUB'}
            ws.likes_store.admin_adjust_wallet(U1, 20000, action_id='tbl-seed', actor_id=OWNER, reason='Подарок траферу', snapshot=snap, now_ts=1000)

            inv = await ws.likes_service.create_topup_invoice(U1, 'main', 10000)
            o, _ = ws.likes_store.create_order_reservation(
                uid=U1, origin_workspace='main', confirm_nonce='tbl-ord',
                video_url=VIDEO, canonical_video_id='7400000000000000001',
                normalized_username='tbl_user', display_username='@tbl_user',
                quantity=50, expected_quote_revision=ws.likes_store.settings()['quote_revision'],
                expected_rate_k=5000, expected_total_k=250, expected_service_id=5, now_ts=1000,
            )

            worker_start = len(sess.requests)
            for route in [
                'create', 'new:commentlike', 'pl:menu', 'pl:intro', 'pl:new',
                'pl:step:video', 'pl:wallet', 'pl:topup:intro', f'pl:inv:{inv["id"]}',
                'pl:ledger:0', f'pl:o:{o["id"]}:all:0',
            ]:
                await c.callback(U1, {'data': route})
            await c.handle({'update_id': 701, 'message': {'message_id': 701, 'chat': {'id': U1, 'type': 'private'}, 'from': {'id': U1}, 'text': VIDEO}})
            await c.handle({'update_id': 702, 'message': {'message_id': 702, 'chat': {'id': U1, 'type': 'private'}, 'from': {'id': U1}, 'text': '@tbl_user'}})
            await c.callback(U1, {'data': 'pl:pickq:50'})

            owner_start = len(sess.requests)
            for route in [
                'pl:adm:dash', 'pl:adm:orders:all:0', f'pl:adm:o:{o["id"]}:all:0',
                f'pl:adm:orev:{o["id"]}:all:0', 'pl:adm:topups:open:0', f'pl:adm:t:{inv["id"]}:open:0',
                'pl:adm:bals:0', f'pl:adm:u:{U1}', f'pl:adm:ul:{U1}:0',
                'pl:adm:stats:today', 'pl:adm:set', 'pl:adm:stest', 'pl:adm:srate',
            ]:
                await c.callback(OWNER, {'data': route})

            assert sess.requests
            saw_rich_table = False
            saw_plain_table = False
            for idx, (method, payload) in enumerate(sess.requests):
                if 'text' in payload:
                    txt = payload['text']
                    assert len(txt) <= 4096
                    v = _HTMLValidator()
                    v.feed(txt)
                    v.close()
                    assert not v.stack, f'Unclosed tags {v.stack} in {method}: {txt}'
                    if '├' in txt or '<pre>' in txt:
                        saw_plain_table = True
                    if worker_start <= idx < owner_start and payload.get('chat_id') == U1:
                        low = txt.lower()
                        for forbidden in FORBIDDEN_WORKER_TERMS:
                            assert forbidden not in low, f'Forbidden term {forbidden} in worker screen: {txt}'
                rich_html = (payload.get('rich_message') or {}).get('html', '')
                if rich_html:
                    v = _HTMLValidator()
                    v.feed(rich_html)
                    v.close()
                    assert not v.stack, f'Unclosed rich tags {v.stack} in {method}: {rich_html}'
                    if '<table' in rich_html:
                        saw_rich_table = True
                    if worker_start <= idx < owner_start and payload.get('chat_id') == U1:
                        low = rich_html.lower()
                        for forbidden in FORBIDDEN_WORKER_TERMS:
                            assert forbidden not in low, f'Forbidden term {forbidden} in worker rich screen: {rich_html}'
            if rich_enabled:
                assert saw_rich_table
            else:
                assert saw_plain_table, f'No plain table found; methods={[m for m, _ in sess.requests[:6]]}, samples={[p for _, p in sess.requests[:2]]}'
        finally:
            await ws.close()
            db.close()

    asyncio.run(run_mode(rich_enabled=True))
    asyncio.run(run_mode(rich_enabled=False))


def test_boost_inprogress_status_order_id_lookup_and_error_classification():
    class MockResp:
        def __init__(self, status: int, body):
            self.status = status
            self._body = body

        async def __aenter__(self):
            return self

        async def __aexit__(self, *a):
            pass

        async def text(self):
            return self._body if isinstance(self._body, str) else json.dumps(self._body)

    class MockSession:
        def __init__(self):
            self.get_queue = []

        def get(self, url, params=None, headers=None, timeout=None, allow_redirects=True):
            return self.get_queue.pop(0)

    async def run():
        sess = MockSession()
        boost = BoostClient(sess)

        # (6a) Official Boost docs status 'InProgress' maps to 'running' (not unknown status error!)
        sess.get_queue = [FakeHttpResponse(200, {'order_id': 777, 'status': 'InProgress', 'charge': '2.25', 'remains': '10'})]
        st = await boost.status('boost_k', 777, ordered_quantity=50)
        assert st['provider_status'] == 'running'
        assert st['charge_k'] == 225 and st['delivered'] == 40 and st['delivered_provenance'] == 'reported'

        # (7) Words containing 'min'/'max' substrings ('administrator', 'minutes') must NOT misclassify as definitely_rejected!
        for ambiguous_err in (
            'Request queued for manual processing',
            'Request queued for administrator review',
            'Processing. Check status in 5 minutes',
            '5 min queued for retry',
        ):
            sess.get_queue = [FakeHttpResponse(200, {'error': ambiguous_err})]
            r = await boost.add_once('k', {'service_id': 5, 'video_url': VIDEO, 'normalized_username': 'u', 'quantity': 50})
            assert r.outcome == 'unknown', f'Expected unknown for {ambiguous_err!r}, got {r.outcome}'

        for definite_err in (
            {'error': 'invalid_username'},
            {'error': 'min_quantity'},
            {'error': 'Below minimum quantity (50)'},
            {'error': 'Min quantity is 50'},
            {'error': 'Above max limit 1000'},
            {'error': 'insufficient_funds'},
            {'error': 'Invalid link'},
        ):
            sess.get_queue = [FakeHttpResponse(200, definite_err)]
            r = await boost.add_once('k', {'service_id': 5, 'video_url': VIDEO, 'normalized_username': 'u', 'quantity': 50})
            assert r.outcome == 'definitely_rejected', f'Expected reject for {definite_err!r}, got {r.outcome}'

        # (6b) inspect_candidate_external_order matches official action=orders 'order_id' field
        app, fake_boost, _ = await setup_configured_app(boost_balance='500.00')
        cred_rev = app.likes_store.settings()['boost_cred_rev']
        app.likes_store.admin_adjust_wallet(
            U1, 20000, action_id='ordid-seed', actor_id=OWNER, reason='seed',
            snapshot={'cred_rev': cred_rev, 'balance_k': 50000, 'currency': 'RUB'}, now_ts=100,
        )
        o, _ = app.likes_store.create_order_reservation(
            uid=U1, origin_workspace='main', confirm_nonce='ordid-bind',
            video_url=VIDEO, canonical_video_id='7400000000000000001',
            normalized_username='docauthor', display_username='@docauthor', quantity=50,
            expected_quote_revision=app.likes_store.settings()['quote_revision'],
            expected_rate_k=5000, expected_total_k=250, expected_service_id=5, now_ts=100,
        )
        fake_boost.add_mode = 'unknown'
        await app.likes_service.dispatch_due_orders()
        fake_boost.statuses[9009] = {'status': 'In progress', 'charge': '2.25'}
        fake_boost.recent = [{
            'order_id': 9009, 'status': 'InProgress', 'quantity': 50,
            'charge': 2.25, 'link': VIDEO, 'username': '@docauthor',
        }]
        cand = await app.likes_service.inspect_candidate_external_order(o['id'], 9009)
        assert cand['has_listing'] is True
        assert cand['target_verified'] is True
        assert cand['qty_verified'] is True

    asyncio.run(run())


class FakeHttpResponse:
    def __init__(self, status: int, body):
        self.status = status
        self._body = body

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        pass

    async def text(self):
        return self._body if isinstance(self._body, str) else json.dumps(self._body)


def test_token_rotation_resolves_same_app_and_same_boost_account_without_cross_mixing():
    async def run():
        app, _, _ = await setup_configured_app(boost_balance='500.00')
        active_cp = {'tok': '12345:AAFakeCryptoPaySecretTokenValue12345'}
        active_boost = {'tok': 'boost_secret_abc123'}
        cp_apps = {'12345:AAFakeCryptoPaySecretTokenValue12345': 1001, '12345:AA_CP_ROTATED_SAME_APP_222222222': 1001, '99999:AA_CP_OTHER_APP_3333333333333': 2002}
        token_calls = {'cp': [], 'boost': []}

        class StrictCryptoPay:
            def __init__(self):
                self.next_inv = 8100
                self.invoices: dict[int, dict] = {}
                self.create_mode = 'ok'

            async def get_me(self, token: str, *, testnet: bool = False):
                if token != active_cp['tok'] and token not in cp_apps:
                    from proxima_bot.likes_api import CryptoPayRejected
                    raise CryptoPayRejected('UNAUTHORIZED')
                return {'app_id': cp_apps[token], 'name': 'LikesPay', 'payment_processing_bot_username': 'CryptoBot'}

            async def create_invoice(self, token: str, *, testnet: bool, amount_k: int, opaque_payload: str, expires_in: int = 1800):
                assert token == active_cp['tok']
                inv_id = self.next_inv
                self.next_inv += 1
                inv = {
                    'invoice_id': inv_id, 'status': 'active', 'currency_type': 'fiat', 'fiat': 'RUB',
                    'amount': f'{amount_k // 100}.{amount_k % 100:02d}', 'payload': opaque_payload,
                    'bot_invoice_url': f'https://t.me/CryptoBot?start=IV{inv_id}', 'expiration_date': '2030-01-01T00:00:00Z',
                }
                if self.create_mode == 'timeout_created':
                    self.invoices[inv_id] = inv
                    from proxima_bot.likes_api import CryptoPayUnavailable
                    raise CryptoPayUnavailable('timeout')
                self.invoices[inv_id] = inv
                return inv

            async def get_invoices(self, token: str, *, testnet: bool, invoice_ids=None, offset: int = 0, count: int = 50):
                token_calls['cp'].append(token)
                if token != active_cp['tok']:
                    from proxima_bot.likes_api import CryptoPayRejected
                    raise CryptoPayRejected('REVOKED_OLD_CP_TOKEN')
                items = list(self.invoices.values())
                if invoice_ids:
                    wanted = set(invoice_ids)
                    return [it for it in items if it['invoice_id'] in wanted]
                return items[offset:offset + count]

        class StrictBoost(FakeBoost):
            async def balance(self, token: str):
                if token != active_boost['tok'] and token not in ('boost_rotated_same_1', 'boost_other_acct_2'):
                    from proxima_bot.likes_api import BoostApiError
                    raise BoostApiError('HTTP 401')
                return await super().balance(token)

            async def status(self, token: str, external_id: int, *, ordered_quantity: int, expected_currency: str = 'RUB'):
                token_calls['boost'].append(token)
                if token != active_boost['tok']:
                    from proxima_bot.likes_api import BoostStatusUncertain
                    raise BoostStatusUncertain('REVOKED_OLD_BOOST_TOKEN')
                return await super().status(token, external_id, ordered_quantity=ordered_quantity, expected_currency=expected_currency)

            async def recent_orders(self, token: str, *, limit: int = 50):
                token_calls['boost'].append(token)
                if token != active_boost['tok']:
                    from proxima_bot.likes_api import BoostApiError
                    raise BoostApiError('REVOKED_OLD_BOOST_TOKEN')
                return await super().recent_orders(token, limit=limit)

        cp = StrictCryptoPay()
        boost = StrictBoost('500.00')
        app.likes_service.crypto_pay = cp
        app.likes_service.boost = boost

        # Create 1 normal open topup + 1 creation_unknown topup under CP token #1 (app_id=1001)
        inv_open = await app.likes_service.create_topup_invoice(U1, 'main', 10000)
        cp.create_mode = 'timeout_created'
        with pytest.raises(LikesStoreError):
            await app.likes_service.create_topup_invoice(U2, 'main', 10000)
        cp.create_mode = 'ok'
        inv_unknown = dict(app.likes_store.conn.execute(
            'SELECT * FROM likes_topups WHERE user_id=? ORDER BY id DESC LIMIT 1', (U2,),
        ).fetchone())
        assert inv_unknown['state'] == 'creation_unknown'
        ext_unk_id = max(cp.invoices)

        # Pay both invoices, rotate CP token to token #2 for the SAME app_id=1001 and revoke token #1
        cp.invoices[inv_open['external_invoice_id']].update({
            'status': 'paid', 'paid_asset': 'USDT', 'paid_amount': '1.05', 'paid_at': '2026-12-17T12:00:00Z',
        })
        cp.invoices[ext_unk_id].update({
            'status': 'paid', 'paid_asset': 'USDT', 'paid_amount': '1.05', 'paid_at': '2026-12-17T12:00:00Z',
        })
        # Same-app token rotation preserves matching open topup reuse without duplicating invoice
        inv_reuse_1 = await app.likes_service.create_topup_invoice(U1, 'main', 12000)
        new_cp = '12345:AA_CP_ROTATED_SAME_APP_222222222'
        active_cp['tok'] = new_cp
        await app.likes_service.verify_and_save_cp_key(new_cp, network='mainnet')
        inv_reuse_2 = await app.likes_service.create_topup_invoice(U1, 'main', 12000)
        assert inv_reuse_2['id'] == inv_reuse_1['id']
        # Pay reused invoice + inv_open + inv_unknown and verify poll_due_topups credits all via new_cp
        cp.invoices[inv_reuse_1['external_invoice_id']].update({
            'status': 'paid', 'paid_asset': 'USDT', 'paid_amount': '1.25', 'paid_at': '2026-12-17T12:00:00Z',
        })
        app.likes_store.conn.execute('UPDATE likes_topups SET next_check_at=0')
        await app.likes_service.poll_due_topups()
        assert app.likes_store.get_topup(inv_open['id'])['state'] == 'credited'
        assert app.likes_store.get_topup(inv_unknown['id'])['state'] == 'credited'
        assert app.likes_store.get_topup(inv_reuse_1['id'])['state'] == 'credited'
        assert app.likes_store.wallet_balance_k(U1) == 22000
        assert app.likes_store.wallet_balance_k(U2) == 10000

        inv_manual = await app.likes_service.create_topup_invoice(U1, 'main', 10000)
        active_cp['tok'] = new_cp
        cp.invoices[inv_manual['external_invoice_id']].update({
            'status': 'paid', 'paid_asset': 'USDT', 'paid_amount': '1.05', 'paid_at': '2026-12-17T12:00:00Z',
        })
        assert (await app.likes_service.check_topup(inv_manual['id'], by_user_id=U1, bypass_cooldown=True))['state'] == 'credited'

        # Negative check: switching to a DIFFERENT Crypto Pay app (app_id=2002) must NOT query an old app's topup with the new app's token
        inv_app1 = await app.likes_service.create_topup_invoice(U1, 'main', 5000)
        other_app_tok = '99999:AA_CP_OTHER_APP_3333333333333'
        active_cp['tok'] = other_app_tok
        await app.likes_service.verify_and_save_cp_key(other_app_tok, network='mainnet')
        cp.invoices[inv_app1['external_invoice_id']].update({'status': 'paid', 'paid_asset': 'USDT', 'paid_amount': '0.55'})
        token_calls['cp'].clear()
        assert app.likes_store.resolve_credential(int(inv_app1['cred_rev']))[1] == new_cp
        res_app1 = await app.likes_service.check_topup(inv_app1['id'], by_user_id=U1, bypass_cooldown=True)
        assert res_app1['state'] == 'open'
        assert other_app_tok not in token_calls['cp']
        assert new_cp in token_calls['cp']

        # Boost orders: running order + submission_unknown order under Boost token #1
        await app.likes_service.refresh_catalog_and_balance()
        q_rev = app.likes_store.settings()['quote_revision']
        ord_run, _ = app.likes_store.create_order_reservation(
            uid=U1, origin_workspace='main', confirm_nonce='rot-b1',
            video_url=VIDEO, canonical_video_id='7400000000000000001',
            normalized_username='rot_run', display_username='@rot_run', quantity=50,
            expected_quote_revision=q_rev, expected_rate_k=5000, expected_total_k=250, expected_service_id=5, now_ts=100,
        )
        await app.likes_service.dispatch_due_orders()
        ext_run = app.likes_store.get_order(ord_run['id'])['external_id']

        boost.add_mode = 'unknown'
        ord_unk, _ = app.likes_store.create_order_reservation(
            uid=U1, origin_workspace='main', confirm_nonce='rot-b2',
            video_url=VIDEO, canonical_video_id='7400000000000000001',
            normalized_username='rot_unk', display_username='@rot_unk', quantity=50,
            expected_quote_revision=q_rev, expected_rate_k=5000, expected_total_k=250, expected_service_id=5, now_ts=100,
        )
        await app.likes_service.dispatch_due_orders()
        boost.add_mode = 'accept'

        # Rotate Boost token for the SAME account and revoke old token
        rev1 = int(app.likes_store.get_order(ord_run['id'])['boost_cred_rev'])
        active_boost['tok'] = 'boost_rotated_same_1'
        await app.likes_service.verify_and_save_boost_key('boost_rotated_same_1', confirm_switch=True, same_account=True)
        boost.statuses[ext_run] = {'status': 'Completed', 'charge': '2.25'}
        boost.statuses[9500] = {'status': 'In progress', 'charge': '2.25'}
        boost.recent = [{'order_id': 9500, 'status': 'InProgress', 'quantity': 50, 'charge': 2.25, 'link': VIDEO, 'username': '@rot_unk'}]

        # Auto poll completes ord_run and inspect_candidate + sync_order work under rotated same-account Boost token!
        token_calls['boost'].clear()
        app.likes_store.conn.execute('UPDATE likes_orders SET next_check_at=0')
        await app.likes_service.poll_due_orders()
        assert app.likes_store.get_order(ord_run['id'])['state'] == 'completed'
        cand = await app.likes_service.inspect_candidate_external_order(ord_unk['id'], 9500)
        assert cand['has_listing'] is True and cand['target_verified'] is True
        assert 'boost_rotated_same_1' in token_calls['boost']
        assert 'boost_secret_abc123' not in token_calls['boost']

        # Negative check: once closed and switched to a DIFFERENT Boost account (same_account=False), resolving rev1 stays on account 1!
        app.likes_store.resolve_order_review(
            ord_unk['id'], outcome='cancel', retained_k=0, delivered=0,
            actual_charge_k=0, actor_id=OWNER, note='close before switch', now_ts=200,
        )
        active_boost['tok'] = 'boost_other_acct_2'
        await app.likes_service.verify_and_save_boost_key('boost_other_acct_2', confirm_switch=True, same_account=False)
        _, resolved_old = app.likes_store.resolve_credential(rev1)
        assert resolved_old == 'boost_rotated_same_1' and resolved_old != 'boost_other_acct_2'

    asyncio.run(run())


def test_boost_disputed_cancellation_preserves_prior_charge_and_blocks_auto_refund():
    async def run():
        app, boost, _ = await setup_configured_app(boost_balance='500.00')
        cred_rev = app.likes_store.settings()['boost_cred_rev']
        app.likes_store.admin_adjust_wallet(
            U1, 20000, action_id='disp-cxl', actor_id=OWNER, reason='seed',
            snapshot={'cred_rev': cred_rev, 'balance_k': 50000, 'currency': 'RUB'}, now_ts=100,
        )
        q_rev = app.likes_store.settings()['quote_revision']
        o, _ = app.likes_store.create_order_reservation(
            uid=U1, origin_workspace='main', confirm_nonce='disp-cxl-1',
            video_url=VIDEO, canonical_video_id='7400000000000000001',
            normalized_username='disp_cxl', display_username='@disp_cxl', quantity=100,
            expected_quote_revision=q_rev, expected_rate_k=5000, expected_total_k=500, expected_service_id=5, now_ts=100,
        )
        await app.likes_service.dispatch_due_orders()
        ext_id = app.likes_store.get_order(o['id'])['external_id']
        bal_after_hold = app.likes_store.wallet_balance_k(U1)

        # 1) Boost reports InProgress with charge=4.50 RUB (450k)
        boost.statuses[ext_id] = {'status': 'In progress', 'charge': '4.50'}
        o1 = await app.likes_service.sync_order(o['id'])
        assert o1['state'] == 'running' and o1['charge_k'] == 450 and o1['max_charge_k'] == 450

        # 2) Boost sends Canceled with charge=0 -> enters 'review' and MUST preserve charge_k=450 & max_charge_k=450!
        boost.statuses[ext_id] = {'status': 'Canceled', 'charge': '0'}
        o2 = await app.likes_service.sync_order(o['id'])
        assert o2['state'] == 'review'
        assert o2['disputed_cancel'] == 1
        assert o2['charge_k'] == 450 and o2['max_charge_k'] == 450
        assert o2['refunded_k'] == 0
        assert app.likes_store.wallet_balance_k(U1) == bal_after_hold

        # 3) Repeated identical Canceled charge=0 poll MUST NOT overwrite charge_k or auto-refund!
        for _ in range(3):
            o3 = await app.likes_service.sync_order(o['id'])
            assert o3['state'] == 'review'
            assert o3['disputed_cancel'] == 1
            assert o3['charge_k'] == 450 and o3['max_charge_k'] == 450
            assert o3['refunded_k'] == 0
            assert app.likes_store.wallet_balance_k(U1) == bal_after_hold

        hist = json.loads(app.likes_store.get_order(o['id'])['charge_history_json'])
        assert any(e['charge_k'] == 450 for e in hist)
        assert any(e['status'] == 'canceled' and e['charge_k'] == 0 for e in hist)

        # Owner audit UI clearly surfaces the dispute
        await app.callback(OWNER, {'data': f'pl:adm:o:{o["id"]}:all:0'})
        assert 'Спорная отмена' in app.tg.out[-1][1]

        # Only explicit owner resolution can release funds
        final = app.likes_store.resolve_order_review(
            o['id'], outcome='cancel', retained_k=0, delivered=0,
            actual_charge_k=450, actor_id=OWNER, note='Проверено вручную', now_ts=500,
        )
        assert final['state'] == 'canceled' and final['refunded_k'] == 500
        assert app.likes_store.wallet_balance_k(U1) == bal_after_hold + 500

    asyncio.run(run())
