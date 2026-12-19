"""Single shared background coverage, payment verification, dispatch, and settlement service."""
from __future__ import annotations

import asyncio
import json
import logging
import time
from secrets import token_hex
from urllib.parse import parse_qs, urlparse

from .likes_api import (
    BoostApiError,
    BoostClient,
    BoostStatusUncertain,
    CryptoPayClient,
    CryptoPayRejected,
    CryptoPayUnavailable,
    classify_crypto_pay_receipt,
    key_fingerprint,
    parse_iso_unix,
    redact_likes_text,
    sanitize_payload_dict,
    validate_crypto_pay_bot_url,
)
from .likes_store import (
    AccountSwitchBlockedError,
    BoostSwitchConfirmationRequired,
    INVOICE_EXPIRES_SECONDS,
    LikesStore,
    LikesStoreError,
    exact_rub_k,
    rub_display,
)
from .presentation import h, keyboard


log = logging.getLogger(__name__)
CATALOG_REFRESH_SECONDS = 60


def _normalize_boost_secret(raw: str) -> str:
    clean = (raw or '').strip()
    if len(clean) >= 2 and clean[0] == clean[-1] and clean[0] in ('`', '"', "'"):
        clean = clean[1:-1].strip()
    if 'key=' in clean and (clean.startswith(('http://', 'https://', '?', 'key=')) or 'boost' in clean.lower()):
        parsed = urlparse(clean if '://' in clean else ('https://boost.local/?' + clean.lstrip('?')))
        vals = parse_qs(parsed.query).get('key')
        if vals and vals[0].strip():
            clean = vals[0].strip()
    return clean


class LikesService:
    """Shared Proxima Likes background coordinator bound to the primary DB and HTTP session."""

    def __init__(
        self,
        store: LikesStore,
        *,
        session,
        owner_id: int,
        tg=None,
        outbox=None,
        is_hub_mode=None,
        boost_client: BoostClient | None = None,
        crypto_pay_client: CryptoPayClient | None = None,
        now_fn=None,
    ):
        self.store = store
        self.session = session
        self.owner_id = int(owner_id)
        self.tg = tg
        self.outbox = outbox
        self._is_hub_mode = is_hub_mode
        self.boost = boost_client or BoostClient(session)
        self.crypto_pay = crypto_pay_client or CryptoPayClient(session)
        self._now = now_fn or (lambda: int(time.time()))
        self._cash_lock = asyncio.Lock()
        self._wake = asyncio.Event()
        self._lease_owner = f'svc:{token_hex(8)}'
        self._active_submitting: set[int] = set()
        self._active_topup_creations: set[int] = set()
        self._user_check_cooldowns: dict[int, float] = {}

    def wake(self) -> None:
        self._wake.set()

    def _hub_mode_active(self) -> bool:
        if callable(self._is_hub_mode):
            return bool(self._is_hub_mode())
        return bool(self._is_hub_mode)

    def _worker_label(self, uid: int) -> str:
        row = self.store.conn.execute(
            'SELECT username, full_name FROM users WHERE user_id=?',
            (int(uid),),
        ).fetchone()
        if not row:
            return f'Трафер {uid}'
        if row['username']:
            return '@' + str(row['username']).lstrip('@')
        if row['full_name']:
            return str(row['full_name'])
        return f'Трафер {uid}'

    def _resolve_tz_timestamp(self) -> int:
        return int(self._now())

    async def _acquire_lease_or_wait(self) -> int | None:
        now_ts = self._resolve_tz_timestamp()
        return self.store.acquire_or_renew_lease(self._lease_owner, now_ts)

    async def verify_and_save_boost_key(
        self,
        secret: str,
        *,
        account_scope: str | None = None,
        confirm_switch: bool = False,
        same_account: bool = False,
    ) -> dict:
        clean = _normalize_boost_secret(secret)
        if not clean or len(clean) < 6 or any(ch.isspace() for ch in clean):
            raise LikesStoreError('Ключ Boost не должен содержать пробелов и должен быть длиной от 6 символов.')
        s = self.store.settings()
        try:
            bal_k, curr = await self.boost.balance(clean)
            service = await self.boost.validated_comment_likes_service(clean, service_id=int(s['service_id']))
        except BoostApiError as exc:
            raise LikesStoreError(redact_likes_text(str(exc), extra_secret=clean)) from None
        fp = key_fingerprint(clean)
        now_ts = self._resolve_tz_timestamp()
        async with self._cash_lock:
            cur_settings = self.store.settings()
            old_rev = cur_settings['boost_cred_rev']
            old_meta = self.store.credential_meta(old_rev) if old_rev is not None else None
            liab = self.store.wallet_liability_k() + self.store.reserved_liability_k()
            if old_meta and old_meta['fingerprint'] != fp[:48]:
                target_scope = (
                    account_scope.strip()[:64] if account_scope and account_scope.strip()
                    else (old_meta['account_scope'] if same_account else f'boost_{fp[:12]}')
                )
                if liab > 0 and bal_k < liab:
                    raise AccountSwitchBlockedError(
                        f'Нельзя заменить токен Boost ({old_meta["account_scope"]} → {target_scope}): '
                        f'на новом ключе {rub_display(bal_k)}, а текущие обязательства '
                        f'({rub_display(liab)}) превышают этот баланс.'
                    )
                if not confirm_switch:
                    raise BoostSwitchConfirmationRequired(
                        'Подтверди замену токена Boost и выбор аккаунта.',
                        {
                            'old_scope': old_meta['account_scope'],
                            'old_fingerprint': old_meta['fingerprint'],
                            'old_balance_k': cur_settings['balance_k'],
                            'new_fingerprint': fp[:48],
                            'new_balance_k': int(bal_k),
                            'required_k': int(liab),
                            'service_id': int(service['service_id']),
                        },
                    )
            updated = self.store.save_boost_credential(
                clean,
                account_scope=account_scope,
                fingerprint=fp,
                verified_balance_k=bal_k,
                verified_currency=curr,
                catalog_service=service,
                now_ts=now_ts,
                same_account=same_account,
            )
        self.wake()
        return updated

    async def verify_and_save_cp_key(self, secret: str, *, network: str) -> dict:
        clean = (secret or '').strip()
        if not clean or ':' not in clean or any(ch.isspace() for ch in clean):
            raise LikesStoreError('Токен Crypto Pay должен иметь формат app_id:secret.')
        testnet = network == 'testnet'
        try:
            me = await self.crypto_pay.get_me(clean, testnet=testnet)
        except CryptoPayUnavailable as exc:
            raise LikesStoreError(redact_likes_text(str(exc), extra_secret=clean)) from None
        app_id = str(me.get('app_id') or network)
        bot_name = str(me.get('payment_processing_bot_username') or me.get('name') or '')
        fp = key_fingerprint(clean)
        now_ts = self._resolve_tz_timestamp()
        return self.store.save_crypto_pay_credential(
            clean,
            network=network,
            account_scope=f'{network}:app:{app_id}',
            fingerprint=fp,
            bot_name=bot_name,
            now_ts=now_ts,
        )

    async def test_connections(self) -> dict:
        """Test both active connections (Boost balance+services and Crypto Pay getMe) and save health."""
        now_ts = self._resolve_tz_timestamp()
        s = self.store.settings()
        report = {'boost_ok': False, 'boost_msg': 'Не настроен', 'cp_ok': False, 'cp_msg': 'Не настроен'}
        if s['boost_cred_rev']:
            try:
                _, secret = self.store.decrypt_credential(int(s['boost_cred_rev']))
                bal_k, curr = await self.boost.balance(secret)
                service = await self.boost.validated_comment_likes_service(secret, service_id=int(s['service_id']))
                self.store.update_boost_health(
                    cred_rev=int(s['boost_cred_rev']),
                    balance_k=bal_k,
                    balance_currency=curr,
                    catalog_service=service,
                    catalog_error='',
                    now_ts=now_ts,
                )
                report['boost_ok'] = True
                report['boost_msg'] = f'{rub_display(bal_k)} · услуга {service["service_id"]}'
            except (LikesStoreError, BoostApiError) as exc:
                err = str(exc)
                self.store.update_boost_health(
                    cred_rev=int(s['boost_cred_rev']),
                    balance_error=err,
                    catalog_error=err if 'каталог' in err.lower() or 'услуга' in err.lower() else None,
                    now_ts=now_ts,
                    stale_if_error=True,
                )
                report['boost_msg'] = err

        if s['cp_cred_rev']:
            try:
                meta, secret = self.store.decrypt_credential(int(s['cp_cred_rev']))
                me = await self.crypto_pay.get_me(secret, testnet=(meta['network'] == 'testnet'))
                bot_name = str(me.get('payment_processing_bot_username') or me.get('name') or '')
                self.store.update_crypto_pay_health(
                    cred_rev=int(s['cp_cred_rev']),
                    bot_name=bot_name,
                    now_ts=now_ts,
                )
                report['cp_ok'] = True
                report['cp_msg'] = f'{meta["network"]} · {bot_name or "OK"}'
            except (LikesStoreError, CryptoPayUnavailable) as exc:
                err = str(exc)
                self.store.update_crypto_pay_health(
                    cred_rev=int(s['cp_cred_rev']),
                    error=err,
                    now_ts=now_ts,
                )
                report['cp_msg'] = err
        return report

    async def _fetch_fresh_balance_locked(self, now_ts: int) -> dict | None:
        """Fetch live RUB Boost balance under cash-lane lock, recording epoch & snapshot."""
        s = self.store.settings()
        cred_rev = s['boost_cred_rev']
        if not cred_rev:
            return None
        try:
            _, secret = self.store.decrypt_credential(int(cred_rev))
            bal_k, curr = await self.boost.balance(secret)
        except (LikesStoreError, BoostApiError) as exc:
            self.store.update_boost_health(
                cred_rev=int(cred_rev),
                balance_error=str(exc),
                now_ts=now_ts,
                stale_if_error=True,
            )
            return None
        updated = self.store.update_boost_health(
            cred_rev=int(cred_rev),
            balance_k=bal_k,
            balance_currency=curr,
            now_ts=now_ts,
        )
        if updated['boost_cred_rev'] != cred_rev:
            return None
        return {
            'cred_rev': int(cred_rev),
            'balance_k': int(bal_k),
            'currency': curr,
            'checked_at': now_ts,
            'epoch': int(updated['balance_epoch']),
        }

    async def refresh_balance_and_allocate(self, *, notify_shortfall: bool = True) -> dict:
        """Run balance refresh + FIFO coverage allocation under the fenced cash lane."""
        async with self._cash_lock:
            now_ts = self._resolve_tz_timestamp()
            lease_epoch = await self._acquire_lease_or_wait()
            if lease_epoch is None:
                return {'credited': [], 'coverage': self.store.coverage_summary()}
            try:
                self.store.recover_stale_submitting_orders(
                    active_order_ids=set(self._active_submitting),
                    owner_id=self.owner_id,
                    now_ts=now_ts,
                )
                snapshot = await self._fetch_fresh_balance_locked(now_ts)
                if snapshot is None:
                    self.store.finalize_paid_topups_waiting_notice(
                        owner_id=self.owner_id,
                        reason='Баланс Boost недоступен для проверки',
                        now_ts=now_ts,
                    )
                    return {'credited': [], 'coverage': self.store.coverage_summary(), 'snapshot_ok': False}

                credited = self.store.credit_covered_topups(
                    snapshot,
                    owner_id=self.owner_id,
                    lease_owner=self._lease_owner,
                    lease_epoch=lease_epoch,
                    now_ts=now_ts,
                )
                self.store.finalize_paid_topups_waiting_notice(
                    owner_id=self.owner_id,
                    reason='Недостаточно свободного резерва Boost',
                    now_ts=now_ts,
                )
                cov = self.store.coverage_summary()
                if notify_shortfall and cov['current_shortage_k'] > 0:
                    with self.store.db._write_transaction():
                        self.store.maybe_insert_shortfall_alert_locked(
                            owner_id=self.owner_id,
                            shortage_k=cov['current_shortage_k'],
                            now_ts=now_ts,
                        )
                return {'credited': credited, 'coverage': cov, 'snapshot_ok': True}
            finally:
                await self.deliver_pending_intents()

    async def refresh_catalog(self, *, force: bool = False) -> None:
        now_ts = self._resolve_tz_timestamp()
        s = self.store.settings()
        cred_rev = s['boost_cred_rev']
        if cred_rev and (force or now_ts - (s['catalog_checked_at'] or 0) >= CATALOG_REFRESH_SECONDS):
            try:
                _, secret = self.store.decrypt_credential(int(cred_rev))
                service = await self.boost.validated_comment_likes_service(secret, service_id=int(s['service_id']))
                self.store.update_boost_health(
                    cred_rev=int(cred_rev),
                    catalog_service=service,
                    catalog_error='',
                    now_ts=now_ts,
                )
            except (LikesStoreError, BoostApiError) as exc:
                self.store.update_boost_health(
                    cred_rev=int(cred_rev),
                    catalog_error=str(exc),
                    now_ts=now_ts,
                )
    async def refresh_catalog_and_balance(self) -> dict:
        await self.refresh_catalog(force=True)
        return await self.refresh_balance_and_allocate()

    # ---- Crypto Pay Invoices ----

    async def create_topup_invoice(self, uid: int, origin_workspace: str, amount_k: int) -> dict:
        now_ts = self._resolve_tz_timestamp()
        net = self.store.settings()['cp_network']
        for stale_open in self.store.stale_open_topups_for_user(uid, net, now_ts):
            await self.check_topup(int(stale_open['id']), by_user_id=uid, bypass_cooldown=True)
        row, is_new = self.store.prepare_topup_attempt(uid, origin_workspace, amount_k, now_ts)
        if not is_new:
            checked = await self.check_topup(
                int(row['id']), by_user_id=uid, bypass_cooldown=True, recover_creating=True,
            )
            if checked['state'] in ('expired', 'creation_failed', 'review'):
                row, is_new = self.store.prepare_topup_attempt(uid, origin_workspace, amount_k, self._resolve_tz_timestamp())
                if not is_new:
                    return await self.check_topup(
                        int(row['id']), by_user_id=uid, bypass_cooldown=True, recover_creating=True,
                    )
            else:
                return checked

        topup_id = int(row['id'])
        self._active_topup_creations.add(topup_id)
        try:
            meta, secret = self.store.resolve_credential(int(row['cred_rev']))
            testnet = meta['network'] == 'testnet'
            inv = await self.crypto_pay.create_invoice(
                secret,
                testnet=testnet,
                amount_k=int(row['amount_k']),
                opaque_payload=row['invoice_payload'],
                expires_in=INVOICE_EXPIRES_SECONDS,
            )
        except asyncio.CancelledError:
            self.store.mark_topup_creation_unknown(topup_id, 'Создание счёта прервано', self._resolve_tz_timestamp())
            raise
        except CryptoPayRejected as exc:
            self.store.mark_topup_creation_failed(int(row['id']), str(exc), self._resolve_tz_timestamp())
            raise LikesStoreError('Не удалось выставить счёт. Попробуй другую сумму.') from None
        except Exception as exc:
            self.store.mark_topup_creation_unknown(int(row['id']), redact_likes_text(str(exc)), self._resolve_tz_timestamp())
            self.wake()
            raise LikesStoreError('Создание счёта ещё не подтверждено. Проверяем статус автоматически.') from None
        finally:
            self._active_topup_creations.discard(topup_id)

        exp_ts = parse_iso_unix(inv.get('expiration_date')) or (now_ts + INVOICE_EXPIRES_SECONDS)
        activated = self.store.activate_topup(
            int(row['id']),
            external_invoice_id=int(inv['invoice_id']),
            bot_invoice_url=str(inv['bot_invoice_url']),
            expires_at=exp_ts,
            raw_json=sanitize_payload_dict(inv),
            now_ts=now_ts,
        )
        self.wake()
        return activated

    async def reconcile_creation_unknown_topup(self, row: dict) -> dict:
        """Recover lost createInvoice response by matching exact payload under original credentials."""
        now_ts = self._resolve_tz_timestamp()
        tid = int(row['id'])
        try:
            meta, secret = self.store.resolve_credential(int(row['cred_rev']))
            testnet = meta['network'] == 'testnet'
            invoices = await self.crypto_pay.get_invoices(secret, testnet=testnet, offset=0, count=100)
        except (LikesStoreError, CryptoPayUnavailable, CryptoPayRejected) as exc:
            log.warning('Crypto Pay reconcile_creation_unknown failed for topup=%s: %s', tid, exc)
            self.store.mark_topup_checked(tid, next_check_at=now_ts + 20, now_ts=now_ts)
            return self.store.get_topup(tid) or row

        matches = [inv for inv in invoices if inv.get('payload') == row['invoice_payload']]
        if len(matches) > 1:
            self.store.mark_topup_review(
                tid,
                'Обнаружено несколько счетов для одного запроса пополнения',
                sanitize_payload_dict({'count': len(matches)}),
                now_ts,
            )
            return self.store.get_topup(tid) or row

        if len(matches) == 1:
            inv = matches[0]
            try:
                inv_id = inv.get('invoice_id')
                bot_url = str(inv.get('bot_invoice_url') or '')
                amt_ok = exact_rub_k(str(inv.get('amount') or '')) == int(row['amount_k'])
                fields_ok = (
                    type(inv_id) is int and inv_id > 0
                    and inv.get('currency_type') == 'fiat'
                    and inv.get('fiat') == 'RUB'
                    and amt_ok
                    and validate_crypto_pay_bot_url(bot_url, testnet=testnet)
                )
            except (ValueError, TypeError):
                fields_ok = False
            if not fields_ok:
                self.store.mark_topup_review(
                    tid,
                    'Найденный счёт не совпадает с параметрами запроса',
                    sanitize_payload_dict(inv),
                    now_ts,
                )
                return self.store.get_topup(tid) or row

            exp_ts = parse_iso_unix(inv.get('expiration_date')) or (int(row['created_at']) + INVOICE_EXPIRES_SECONDS)
            activated = self.store.activate_topup(
                tid,
                external_invoice_id=int(inv['invoice_id']),
                bot_invoice_url=str(inv['bot_invoice_url']),
                expires_at=exp_ts,
                raw_json=sanitize_payload_dict(inv),
                now_ts=now_ts,
            )
            return await self._apply_invoice_observation(activated, inv, now_ts=now_ts)

        # Zero matches found after reasonable propagation grace -> escalate to manual review
        if now_ts - int(row['created_at']) >= 60:
            self.store.mark_topup_review(
                tid,
                'Счёт не найден после таймаута создания. Требуется сверка.',
                sanitize_payload_dict({'missing': True}),
                now_ts,
            )
        else:
            self.store.mark_topup_checked(tid, next_check_at=now_ts + 15, now_ts=now_ts)
        return self.store.get_topup(tid) or row

    async def _apply_invoice_observation(self, row: dict, inv: dict, *, now_ts: int) -> dict:
        tid = int(row['id'])
        verdict = classify_crypto_pay_receipt(row, inv, now_ts=now_ts)
        if verdict == 'paid':
            paid_at = parse_iso_unix(inv.get('paid_at')) or now_ts
            recorded = self.store.record_verified_topup_payment(
                tid,
                owner_id=self.owner_id,
                paid_asset=str(inv.get('paid_asset') or ''),
                paid_amount=str(inv.get('paid_amount') or ''),
                fee_asset=str(inv.get('fee_asset') or ''),
                fee_amount=str(inv.get('fee_amount') or ''),
                fee_in_usd=str(inv.get('fee_in_usd') or ''),
                usd_rate=str(inv.get('usd_rate') or ''),
                paid_at=paid_at,
                raw_json=sanitize_payload_dict(inv),
                now_ts=now_ts,
            )
            if recorded and row['network'] == 'mainnet':
                await self.refresh_balance_and_allocate()
            return self.store.get_topup(tid) or row
        if verdict == 'expired':
            self.store.mark_topup_expired(tid, now_ts)
            return self.store.get_topup(tid) or row
        if verdict == 'mismatch':
            self.store.mark_topup_review(tid, 'Несовпадение параметров квитанции Crypto Pay', sanitize_payload_dict(inv), now_ts)
            return self.store.get_topup(tid) or row
        self.store.mark_topup_checked(tid, next_check_at=now_ts + 15, now_ts=now_ts)
        return self.store.get_topup(tid) or row

    async def check_topup(
        self,
        topup_id: int,
        *,
        by_user_id: int | None = None,
        bypass_cooldown: bool = False,
        recover_creating: bool = False,
    ) -> dict:
        row = self.store.get_topup(topup_id)
        if not row or (by_user_id is not None and int(row['user_id']) != int(by_user_id)):
            raise LikesStoreError('Счёт не найден.')
        if row['state'] == 'paid_waiting_coverage':
            if row['network'] == 'mainnet':
                await self.refresh_balance_and_allocate()
            return self.store.get_topup(topup_id) or row
        if row['state'] in ('credited', 'refunded_external', 'review', 'creation_failed'):
            return row
        if by_user_id is not None and not bypass_cooldown:
            now_mono = time.monotonic()
            if now_mono - self._user_check_cooldowns.get(topup_id, 0.0) < 4.0:
                return row
            self._user_check_cooldowns[topup_id] = now_mono

        if row['state'] == 'creating':
            recovered = self.store.recover_stale_creating_topups(
                self._resolve_tz_timestamp(),
                active_topup_ids=self._active_topup_creations,
                min_age=(0 if recover_creating else 15),
                topup_id=topup_id,
            )
            row = recovered[0] if recovered else self.store.get_topup(topup_id) or row
        if row['state'] == 'creation_unknown':
            return await self.reconcile_creation_unknown_topup(row)
        if row['external_invoice_id'] is None:
            return row

        now_ts = self._resolve_tz_timestamp()
        try:
            meta, secret = self.store.resolve_credential(int(row['cred_rev']))
            items = await self.crypto_pay.get_invoices(
                secret,
                testnet=(meta['network'] == 'testnet'),
                invoice_ids=[int(row['external_invoice_id'])],
            )
        except (LikesStoreError, CryptoPayUnavailable, CryptoPayRejected) as exc:
            log.warning('Crypto Pay check_topup failed for topup=%s: %s', topup_id, exc)
            self.store.mark_topup_checked(topup_id, next_check_at=now_ts + 20, now_ts=now_ts)
            return self.store.get_topup(topup_id) or row

        match = next((it for it in items if it.get('invoice_id') == row['external_invoice_id']), None)
        if match is None:
            # Missing row is NEVER treated as paid, expired, or rejected
            self.store.mark_topup_checked(topup_id, next_check_at=now_ts + 25, now_ts=now_ts)
            return self.store.get_topup(topup_id) or row
        return await self._apply_invoice_observation(row, match, now_ts=now_ts)

    async def poll_due_topups(self) -> None:
        now_ts = self._resolve_tz_timestamp()
        self.store.recover_stale_creating_topups(now_ts, active_topup_ids=self._active_topup_creations)
        due = self.store.due_topups_for_poll(now_ts)
        if not due:
            return
        by_cred: dict[int, list[dict]] = {}
        for row in due:
            if row['state'] == 'creating':
                continue
            if row['state'] == 'creation_unknown' or row['external_invoice_id'] is None:
                await self.reconcile_creation_unknown_topup(row)
            else:
                resolved_rev = self.store.resolve_credential_rev(int(row['cred_rev']))
                by_cred.setdefault(resolved_rev, []).append(row)

        for cred_rev, group in by_cred.items():
            try:
                meta, secret = self.store.resolve_credential(cred_rev)
            except LikesStoreError:
                continue
            ext_ids = [int(r['external_invoice_id']) for r in group if r['external_invoice_id'] is not None]
            for start in range(0, len(ext_ids), 50):
                batch_ids = ext_ids[start:start + 50]
                try:
                    items = await self.crypto_pay.get_invoices(
                        secret,
                        testnet=(meta['network'] == 'testnet'),
                        invoice_ids=batch_ids,
                    )
                except (CryptoPayUnavailable, CryptoPayRejected) as exc:
                    log.warning('Crypto Pay poll_due_topups failed for cred_rev=%s: %s', cred_rev, exc)
                    backoff = 120 if isinstance(exc, CryptoPayRejected) else 25
                    for r in group:
                        self.store.mark_topup_checked(int(r['id']), next_check_at=now_ts + backoff, now_ts=now_ts)
                    break
                by_ext = {it.get('invoice_id'): it for it in items}
                for r in group:
                    ext = r['external_invoice_id']
                    if ext not in batch_ids:
                        continue
                    inv = by_ext.get(ext)
                    if inv is None:
                        self.store.mark_topup_checked(int(r['id']), next_check_at=now_ts + 25, now_ts=now_ts)
                    else:
                        await self._apply_invoice_observation(r, inv, now_ts=now_ts)

    # ---- Orders Dispatch & Status Sync ----

    async def dispatch_due_orders(self) -> None:
        """Dispatch funded queued orders across batches under fenced provider cash lane."""
        initial_due = self.store.due_orders_for_dispatch(self._resolve_tz_timestamp())
        if not initial_due:
            return
        async with self._cash_lock:
            await self.refresh_catalog()
            seen_ids: set[int] = set()
            snapshot: dict | None = None
            while len(seen_ids) < 500:
                due = [r for r in self.store.due_orders_for_dispatch(self._resolve_tz_timestamp()) if int(r['id']) not in seen_ids]
                if not due:
                    break
                for queued in due:
                    oid = int(queued['id'])
                    seen_ids.add(oid)
                    now_ts = self._resolve_tz_timestamp()
                    lease_epoch = await self._acquire_lease_or_wait()
                    if lease_epoch is None:
                        return
                    self.store.recover_stale_submitting_orders(
                        active_order_ids=set(self._active_submitting),
                        owner_id=self.owner_id,
                        now_ts=now_ts,
                    )
                    cur_settings = self.store.settings()
                    need_refresh = (
                        snapshot is None
                        or bool(cur_settings['balance_stale'])
                        or snapshot.get('cred_rev') != cur_settings['boost_cred_rev']
                        or snapshot.get('epoch') != cur_settings['balance_epoch']
                        or now_ts - int(snapshot.get('checked_at', 0)) > 30
                    )
                    if need_refresh:
                        snapshot = await self._fetch_fresh_balance_locked(now_ts)
                    if snapshot is None:
                        due = []
                        break
                    claimed = self.store.claim_order_for_dispatch(
                        oid,
                        snapshot,
                        owner_id=self.owner_id,
                        lease_owner=self._lease_owner,
                        lease_epoch=lease_epoch,
                        now_ts=now_ts,
                    )
                    if claimed is None:
                        continue
                    snapshot = None
                    self._active_submitting.add(oid)
                    try:
                        _, secret = self.store.resolve_credential(int(claimed['boost_cred_rev']))
                        reply = await self.boost.add_once(secret, claimed)
                    except Exception as exc:
                        self.store.mark_submission_unknown(
                            oid,
                            redact_likes_text(f'Сбой при отправке: {type(exc).__name__}'),
                            owner_id=self.owner_id,
                            now_ts=self._resolve_tz_timestamp(),
                        )
                        continue
                    finally:
                        self._active_submitting.discard(oid)

                    finish_ts = self._resolve_tz_timestamp()
                    if reply.outcome == 'accepted' and reply.external_id is not None:
                        charge_k = None
                        try:
                            if reply.metadata_json:
                                charge_k = json.loads(reply.metadata_json).get('_parsed_charge_k')
                        except (ValueError, TypeError):
                            charge_k = None
                        self.store.bind_receipt_once(
                            oid,
                            int(reply.external_id),
                            attempt_nonce=claimed['attempt_nonce'],
                            metadata_json=reply.metadata_json,
                            charge_k=charge_k,
                            now_ts=finish_ts,
                        )
                    elif reply.outcome == 'definitely_rejected':
                        self.store.release_rejected_order_once(
                            oid,
                            reply.safe_reason or 'Отклонено поставщиком',
                            owner_id=self.owner_id,
                            now_ts=finish_ts,
                        )
                    else:
                        self.store.mark_submission_unknown(
                            oid,
                            reply.safe_reason or 'Неподтверждённая отправка',
                            owner_id=self.owner_id,
                            now_ts=finish_ts,
                        )
                if not due:
                    break
        await self.deliver_pending_intents()

    async def sync_order(self, order_id: int) -> dict:
        order = self.store.get_order(order_id)
        if not order:
            raise LikesStoreError('Заказ не найден.')
        if order['external_id'] is None or order['state'] not in ('accepted', 'running', 'review'):
            return order
        now_ts = self._resolve_tz_timestamp()
        try:
            _, secret = self.store.resolve_credential(int(order['boost_cred_rev']))
            obs = await self.boost.status(
                secret,
                int(order['external_id']),
                ordered_quantity=int(order['quantity']),
                expected_currency=order['supplier_currency'],
            )
        except (LikesStoreError, BoostStatusUncertain, BoostApiError) as exc:
            self.store.mark_order_status_error(
                order_id,
                str(exc),
                next_check_at=now_ts + 45,
                now_ts=now_ts,
            )
            return self.store.get_order(order_id) or order

        updated = self.store.apply_status_observation(
            order_id,
            provider_status=obs['provider_status'],
            raw_json=obs['raw_json'],
            charge_k=obs['charge_k'],
            delivered=obs['delivered'],
            delivered_provenance=obs['delivered_provenance'],
            owner_id=self.owner_id,
            now_ts=now_ts,
        )
        await self.deliver_pending_intents()
        return updated

    async def inspect_candidate_external_order(self, order_id: int, external_id: int) -> dict:
        """Inspect a candidate Boost order ID under the order's original credentials before binding."""
        order = self.store.get_order(order_id)
        if not order:
            raise LikesStoreError('Заказ не найден.')
        dup = self.store.conn.execute(
            'SELECT id FROM likes_orders WHERE supplier_account=? AND external_id=? AND id != ?',
            (order['supplier_account'], int(external_id), int(order_id)),
        ).fetchone()
        unused = dup is None
        _, secret = self.store.resolve_credential(int(order['boost_cred_rev']))
        status_obs = await self.boost.status(
            secret,
            int(external_id),
            ordered_quantity=int(order['quantity']),
            expected_currency=order['supplier_currency'],
        )
        recent = await self.boost.recent_orders(secret, limit=100)
        listed = next(
            (
                r for r in recent
                if str(next((r[k] for k in ('order_id', 'order', 'id') if r.get(k) is not None), '')) == str(external_id)
            ),
            None,
        )
        target_verified = False
        qty_verified = False
        if listed:
            link_val = str(listed.get('link') or '')
            user_val = str(listed.get('username') or '').lstrip('@').lower()
            qty_val = listed.get('quantity')
            if order['canonical_video_id'] in link_val and user_val == order['normalized_username']:
                target_verified = True
            try:
                if int(qty_val) == int(order['quantity']):
                    qty_verified = True
            except (TypeError, ValueError):
                pass
        return {
            'external_id': int(external_id),
            'unused': unused,
            'duplicate_order_id': int(dup['id']) if dup else None,
            'status_obs': status_obs,
            'target_verified': target_verified,
            'qty_verified': qty_verified,
            'has_listing': listed is not None,
        }

    async def poll_due_orders(self) -> None:
        now_ts = self._resolve_tz_timestamp()
        for row in self.store.due_orders_for_sync(now_ts):
            await self.sync_order(int(row['id']))

    # ---- Notifications ----

    def _format_intent(self, row: dict) -> tuple[str, str, str, list[list[tuple[str, str, str | None]]]]:
        kind = row['kind']
        p = json.loads(row['payload_json'])
        if kind in ('owner_paid_waiting', 'owner_paid_unverified', 'owner_paid_auto'):
            uid = int(p['user_id'])
            tid = int(p['topup_id'])
            label = h(self._worker_label(uid))
            paid_usdt = h(p.get('paid_amount') or '—')
            rub = h(rub_display(int(p['amount_k'])))
            inv_num = h(p.get('external_invoice_id') or tid)
            if kind == 'owner_paid_auto':
                free_after = h(rub_display(int(p.get('free_after_k', 0))))
                text = (
                    f'✅ <b>Пополнение Proxima Likes зачислено</b>\n'
                    f'{label} · Telegram ID <code>{uid}</code>\n'
                    f'Получено {paid_usdt} USDT · зачислено {rub}\n'
                    f'Счёт №{inv_num}. Свободный резерв Boost {free_after}.'
                )
                btns = [[('Открыть платёж', f'pl:adm:topup:{tid}', 'primary')]]
                return 'operations', 'Пополнение Proxima Likes зачислено', text, btns
            if kind == 'owner_paid_unverified':
                text = (
                    f'💳 <b>Оплата Proxima Likes получена</b>\n'
                    f'{label} · Telegram ID <code>{uid}</code>\n'
                    f'Получено {paid_usdt} USDT · к зачислению {rub}\n'
                    f'Счёт №{inv_num}. Баланс Boost пока не подтверждён. Проверь подключение или обнови баланс.'
                )
                btns = [[('Проверить Boost и зачислить', f'pl:adm:topup_credit:{tid}', 'primary')], [('Открыть платёж', f'pl:adm:topup:{tid}', None)]]
                return 'operations', 'Оплата Proxima Likes ждёт проверки Boost', text, btns
            free_rub = h(rub_display(int(p.get('free_coverage_k', 0))))
            short_rub = h(rub_display(int(p.get('pending_shortage_k', 0))))
            text = (
                f'💳 <b>Оплата Proxima Likes получена</b>\n'
                f'{label} · Telegram ID <code>{uid}</code>\n'
                f'Получено {paid_usdt} USDT · к зачислению {rub}\n'
                f'Счёт №{inv_num}. Свободный резерв {free_rub}.\n'
                f'Чтобы зачислить платёж, пополни Boost минимум на {short_rub}.'
            )
            btns = [[('Проверить Boost и зачислить', f'pl:adm:topup_credit:{tid}', 'primary'), ('Открыть платёж', f'pl:adm:topup:{tid}', None)]]
            return 'operations', 'Оплата Proxima Likes ждёт зачисления', text, btns

        if kind == 'owner_reserve_shortfall':
            short_rub = h(rub_display(int(p['shortage_k'])))
            pend_rub = h(rub_display(int(p.get('pending_topups_k', 0))))
            text = f'⚠️ На Boost не хватает {short_rub} под текущие обязательства. Оплачено и ждёт зачисления {pend_rub}.'
            btns = [[('Проверить баланс', 'pl:adm:refresh', 'primary')]]
            return 'operations', 'Не хватает резерва на Boost', text, btns

        if kind == 'owner_order_review':
            oid = int(p['order_id'])
            reason = h(p.get('reason') or 'нужна сверка')
            text = f'⚠️ Заказ Boost Likes №{oid} требует сверки · {reason}.'
            btns = [[('Открыть заказ', f'pl:adm:o:{oid}', 'primary')]]
            return 'operations', f'Сверка заказа Boost Likes №{oid}', text, btns

        if kind == 'user_paid_waiting':
            tid = int(p['topup_id'])
            rub = h(rub_display(int(p['amount_k'])))
            text = (
                f'⏳ <b>Оплата получена</b>\n'
                f'{rub} ждёт зачисления. Обычно это занимает до 15–30 минут. '
                f'Ночью зачисление может занять время до утра. Сообщим, когда сумма появится на балансе.'
            )
            btns = [[('Обновить статус', f'pl:inv:{tid}', 'primary'), ('Баланс', 'pl:wallet', None)]]
            return 'orders', 'Оплата получена и ждёт зачисления', text, btns

        if kind == 'user_paid_credited':
            rub = h(rub_display(int(p['amount_k'])))
            bal = h(rub_display(int(p['wallet_balance_k'])))
            ws_form = p.get('origin_workspace') or 'main'
            saved_form = self.store.get_form(int(p['user_id']), ws_form)
            has_quote = bool(
                saved_form and saved_form['canonical_video_id']
                and saved_form['normalized_username'] and saved_form['quantity']
            )
            first_btn = ('Вернуться к заказу', 'pl:quote', 'primary') if has_quote else ('Открыть Proxima Likes', 'pl:intro', 'primary')
            text = f'✅ <b>Баланс пополнен</b>\nЗачислено {rub}. Доступно {bal}.'
            btns = [[first_btn, ('Баланс', 'pl:wallet', None)]]
            return 'orders', 'Баланс Proxima Likes пополнен', text, btns

        if kind == 'user_order_result':
            oid = int(p['order_id'])
            st = p['state']
            user = h(p['display_username'])
            qty = int(p['quantity'])
            if st == 'completed':
                deliv = p.get('delivered')
                deliv_str = ('—' if deliv is None else str(deliv) if p.get('delivered_provenance') in ('reported','owner_verified')
                             else f'{deliv} (оценка по статусу)')
                text = f'✅ <b>Заказ №{oid} завершён</b>\nProxima Likes · {user} · {qty} лайков. Доставлено: {h(deliv_str)}.'
            elif st == 'partial_settled':
                deliv = p.get('delivered')
                ret = h(rub_display(int(p['retained_k'])))
                ref = h(rub_display(int(p['refunded_k'])))
                text = (
                    f'✓ <b>Заказ №{oid} выполнен частично</b>\n'
                    f'Proxima Likes · {user} · {deliv} из {qty} лайков.\n'
                    f'Списано {ret}, возвращено на баланс {ref}.'
                )
            elif st == 'canceled':
                tot = h(rub_display(int(p['total_k'])))
                text = f'↷ <b>Заказ №{oid} отменён</b>\nProxima Likes · {user}. Сумма {tot} возвращена на баланс.'
            else:
                tot = h(rub_display(int(p['total_k'])))
                text = f'× <b>Заказ №{oid} не запущен</b>\nProxima Likes · {user}. Сумма {tot} возвращена на баланс.'
            btns = [[('Открыть заказ', f'pl:o:{oid}:all:0', 'primary')]]
            return 'orders', f'Статус заказа №{oid}', text, btns

        return 'operations', 'Уведомление Proxima Likes', redact_likes_text(row['payload_json']), []

    async def deliver_pending_intents(self) -> None:
        now_ts = self._resolve_tz_timestamp()
        # Flush expired immediate paid checks if worker process missed the allocation pass
        expired_pending = self.store.conn.execute(
            "SELECT 1 FROM likes_outbox_intents WHERE kind='pending_paid_check' AND relayed_at IS NULL AND grace_until <= ? LIMIT 1",
            (now_ts,),
        ).fetchone()
        if expired_pending is not None:
            self.store.finalize_paid_topups_waiting_notice(
                owner_id=self.owner_id,
                reason='Автозачисление задержалось, ожидается проверка Boost',
                now_ts=now_ts,
            )

        rows = self.store.pending_outbox_intents(now_ts)
        for row in rows:
            if row['kind'] == 'pending_paid_check':
                continue
            category, headline, text, btns = self._format_intent(row)
            markup = keyboard(*btns) if btns else None
            ws = row['origin_workspace'] or 'main'
            delivered_ok = False
            if self.outbox is not None and self._hub_mode_active():
                try:
                    self.outbox.enqueue(
                        'pl:' + row['event_key'],
                        int(row['chat_id']),
                        category,
                        headline,
                        text=text,
                        markup=markup,
                        workspace=ws,
                    )
                    delivered_ok = True
                except Exception as exc:
                    log.warning('Failed to enqueue likes notification %s: %s', row['event_key'], exc)
            elif self.tg is not None:
                try:
                    await self.tg.send(int(row['chat_id']), text, markup)
                    delivered_ok = True
                except Exception as exc:
                    log.warning('Failed to send direct likes notification %s: %s', row['event_key'], exc)
            if delivered_ok:
                self.store.mark_outbox_relayed(row['event_key'], now_ts)

    async def step_once(self) -> None:
        """Execute one bounded maintenance tick (recovery, top-ups, allocation, dispatch, sync, outbox)."""
        now_ts = self._resolve_tz_timestamp()
        async with self._cash_lock:
            self.store.recover_stale_submitting_orders(
                active_order_ids=set(self._active_submitting),
                owner_id=self.owner_id,
                now_ts=now_ts,
            )
        await self.poll_due_topups()
        await self.refresh_catalog()
        if self.store.has_pending_topup_to_credit():
            await self.refresh_balance_and_allocate()
        await self.dispatch_due_orders()
        await self.poll_due_orders()
        await self.deliver_pending_intents()

    async def run(self) -> None:
        """Background service loop running once per WorkspaceApp / standalone app."""
        while True:
            try:
                await self.step_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.exception('Unhandled exception in LikesService loop: %s', redact_likes_text(str(exc)))
            try:
                await asyncio.wait_for(self._wake.wait(), timeout=15.0)
            except asyncio.TimeoutError:
                pass
            finally:
                self._wake.clear()
