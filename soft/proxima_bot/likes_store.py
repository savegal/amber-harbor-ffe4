"""Persistent RUB wallet, immutable ledger, Boost Likes orders, Crypto Pay top-ups, and reporting."""
from __future__ import annotations

import json
import os
import time
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from secrets import token_hex
from zoneinfo import ZoneInfo

from cryptography.fernet import Fernet, InvalidToken


RUB_LIMIT = Decimal('1000000000')
DEFAULT_RETAIL_RATE_K = 5000
DEFAULT_SUPPLIER_RATE_K = 4500
DEFAULT_SERVICE_ID = 5
DEFAULT_MIN_QTY = 50
DEFAULT_MAX_QTY = 1000000
QUANTITY_PRESETS = (50, 100, 500)
TOPUP_PRESETS_RUB = (100, 300, 500)
MIN_TOPUP_RUB = 10
MAX_TOPUP_RUB = 1000000
INVOICE_EXPIRES_SECONDS = 1800
SNAPSHOT_FRESH_SECONDS = 90
LEASE_TTL_SECONDS = 45

ORDER_STATUS_LABELS = {
    'reserved': 'В очереди',
    'waiting_supplier_balance': 'Ожидает запуска',
    'submitting': 'Отправляется',
    'submission_unknown': 'Уточняем отправку',
    'accepted': 'Заказ принят',
    'running': 'В работе',
    'completed': 'Завершён',
    'review': 'Идёт проверка',
    'partial_settled': 'Частично выполнен',
    'canceled': 'Отменён · сумма возвращена',
    'rejected': 'Не запущен · сумма возвращена',
}

TERMINAL_ORDER_STATES = frozenset({'completed', 'partial_settled', 'canceled', 'rejected'})
NONTERMINAL_ORDER_STATES = frozenset({
    'reserved', 'waiting_supplier_balance', 'submitting',
    'submission_unknown', 'accepted', 'running', 'review',
})
AMBIGUOUS_ORDER_STATES = frozenset({'submitting', 'submission_unknown'})
ORDER_VIEW_STATES = {
    'all': (),
    'open': ('reserved', 'waiting_supplier_balance', 'submitting', 'submission_unknown', 'accepted', 'running', 'review'),
    'history': ('completed', 'partial_settled', 'canceled', 'rejected'),
    'queued': ('reserved', 'waiting_supplier_balance'),
    'failed': ('rejected', 'review'),
}

LEDGER_KIND_LABELS = {
    'topup': 'Пополнение',
    'hold': 'Резерв под заказ',
    'release': 'Возврат по заказу',
    'adjustment': 'Корректировка',
}


class LikesStoreError(ValueError):
    """Domain error raised for invalid Likes wallet/order transitions."""


class LossRateConfirmationRequired(LikesStoreError):
    """Raised when retail rate is at or below supplier rate without confirmation."""


class QuoteChangedError(LikesStoreError):
    """Raised when prices, service contract, or margin acknowledgement changed."""


class DuplicateUnknownTargetError(LikesStoreError):
    """Raised when an unresolved submitting/unknown order exists for the same target."""

    def __init__(self, existing_order_id: int):
        super().__init__(f'Заказ №{existing_order_id} по этому комментарию ещё уточняется.')
        self.existing_order_id = existing_order_id


class AccountSwitchBlockedError(LikesStoreError):
    """Raised when switching supplier funding scope while unbacked liabilities exist."""


class BoostSwitchConfirmationRequired(LikesStoreError):
    """Raised when replacing an active Boost token requires explicit same/new account confirmation."""

    def __init__(self, message: str, summary: dict):
        super().__init__(message)
        self.summary = summary


def price_k(rate_k: int, quantity: int) -> int:
    """Compute exact round-half-up kopecks for ``rate_k * quantity / 1000``."""
    if type(rate_k) is not int or rate_k <= 0 or type(quantity) is not int or quantity <= 0:
        raise ValueError('Invalid rate or quantity')
    return (rate_k * quantity + 500) // 1000


def exact_rub_k(value: str | Decimal | int) -> int:
    """Parse finite RUB value with exact whole kopecks (rejecting bool, float, fractions)."""
    if isinstance(value, (bool, float)):
        raise ValueError('Invalid RUB amount')
    try:
        rub = Decimal(str(value).strip().replace(',', '.') if isinstance(value, str) else value)
    except (InvalidOperation, TypeError, ValueError):
        raise ValueError('Invalid RUB amount') from None
    if not rub.is_finite() or not Decimal('0') <= rub <= RUB_LIMIT:
        raise ValueError('Invalid RUB amount')
    kopecks = rub * 100
    if kopecks != kopecks.to_integral_value():
        raise ValueError('RUB amount must be whole kopecks')
    return int(kopecks)


def rub_text(amount_k: int) -> str:
    """Format non-negative kopecks as dot-decimal string for payment APIs (e.g. '125.00')."""
    if type(amount_k) is not int or amount_k < 0:
        raise ValueError('Invalid RUB amount')
    rubles, kopecks = divmod(amount_k, 100)
    return f'{rubles}.{kopecks:02d}'


def rub_number(amount_k: int) -> str:
    """Format signed integer kopecks in Russian UI notation without currency sign."""
    if type(amount_k) is not int:
        raise ValueError('Invalid RUB amount')
    sign = '-' if amount_k < 0 else ''
    rubles, kopecks = divmod(abs(amount_k), 100)
    grouped = f'{rubles:,}'.replace(',', ' ')
    return f'{sign}{grouped},{kopecks:02d}'


def rub_display(amount_k: int) -> str:
    """Format signed kopecks in Russian UI notation (e.g. '125,00 ₽')."""
    return f'{rub_number(amount_k)} ₽'


def rate_display(rate_k: int) -> str:
    """Format per-1000 rate cleanly ('50 ₽' when whole rubles, else '50,50 ₽')."""
    if type(rate_k) is not int:
        raise ValueError('Invalid rate')
    if rate_k % 100 == 0:
        rubles = rate_k // 100
        return f"{rubles:,}".replace(',', ' ') + ' ₽'
    return rub_display(rate_k)


def append_wallet_event_locked(
    conn,
    event_key: str,
    uid: int,
    delta_k: int,
    kind: str,
    source_id: str,
    now_ts: int,
    *,
    actor_id: int | None = None,
    reason: str = '',
) -> bool:
    """Atomically apply an idempotent wallet delta and append its ledger record."""
    if type(delta_k) is not int:
        raise ValueError('delta_k must be integer kopecks')
    if conn.execute('SELECT 1 FROM likes_ledger WHERE event_key=?', (event_key,)).fetchone():
        return False
    conn.execute(
        'INSERT INTO likes_wallets (user_id, available_k) VALUES (?, 0) ON CONFLICT(user_id) DO NOTHING',
        (uid,),
    )
    update = conn.execute(
        'UPDATE likes_wallets SET available_k = available_k + ? WHERE user_id = ? AND available_k + ? >= 0',
        (delta_k, uid, delta_k),
    )
    if update.rowcount != 1:
        raise ValueError('Insufficient available balance')
    row = conn.execute('SELECT available_k FROM likes_wallets WHERE user_id=?', (uid,)).fetchone()
    available_k = int(row[0])
    conn.execute(
        '''INSERT INTO likes_ledger
           (event_key, user_id, kind, delta_k, resulting_available_k, source_id, actor_id, reason, created_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)''',
        (event_key, uid, kind, delta_k, available_k, str(source_id), actor_id, reason[:240], int(now_ts)),
    )
    return True


def _local_cipher_factory(db_path: str):
    """Fallback Fernet key factory mirroring WorkspaceRegistry.cipher for standalone stores."""
    state: dict[str, Fernet] = {}

    def get_cipher() -> Fernet:
        if 'f' in state:
            return state['f']
        if db_path == ':memory:':
            secret = Fernet.generate_key()
        else:
            path = Path(db_path + '.keys')
            try:
                secret = path.read_bytes()
            except FileNotFoundError:
                secret = Fernet.generate_key()
                try:
                    flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY | getattr(os, 'O_BINARY', 0)
                    fd = os.open(path, flags, 0o600)
                except FileExistsError:
                    secret = path.read_bytes()
                else:
                    with os.fdopen(fd, 'wb') as f:
                        f.write(secret)
                        f.flush()
                        os.fsync(f.fileno())
        state['f'] = Fernet(secret)
        return state['f']

    return get_cipher


class LikesStore:
    """Single source of truth for Proxima Likes wallets, orders, top-ups, settings, and lease."""

    def __init__(self, db, *, cipher_provider=None):
        self.db = db
        self._cipher_provider = cipher_provider or _local_cipher_factory(getattr(db, 'path', ':memory:'))
        self.ensure_schema()

    @property
    def conn(self):
        return self.db.conn

    def ensure_schema(self) -> None:
        now_ts = int(time.time())
        statements = (
            '''CREATE TABLE IF NOT EXISTS likes_credentials (
                    rev INTEGER PRIMARY KEY AUTOINCREMENT,
                    kind TEXT NOT NULL CHECK (kind IN ('boost', 'crypto_pay')),
                    network TEXT NOT NULL DEFAULT 'mainnet' CHECK (network IN ('mainnet', 'testnet')),
                    account_scope TEXT NOT NULL,
                    fingerprint TEXT NOT NULL,
                    secret_enc BLOB NOT NULL,
                    created_at INTEGER NOT NULL
                )''',
            '''CREATE TABLE IF NOT EXISTS likes_settings (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    enabled INTEGER NOT NULL DEFAULT 0,
                    retail_rate_k INTEGER NOT NULL DEFAULT 5000,
                    quote_revision INTEGER NOT NULL DEFAULT 1,
                    service_id INTEGER NOT NULL DEFAULT 5,
                    boost_cred_rev INTEGER,
                    cp_cred_rev INTEGER,
                    cp_network TEXT NOT NULL DEFAULT 'mainnet' CHECK (cp_network IN ('mainnet', 'testnet')),
                    margin_ack_retail_k INTEGER,
                    margin_ack_supplier_k INTEGER,
                    margin_ack_at INTEGER,
                    catalog_valid INTEGER NOT NULL DEFAULT 0,
                    catalog_service_name TEXT NOT NULL DEFAULT '',
                    catalog_supplier_rate_k INTEGER,
                    catalog_min_qty INTEGER NOT NULL DEFAULT 50,
                    catalog_max_qty INTEGER NOT NULL DEFAULT 1000000,
                    catalog_checked_at INTEGER,
                    catalog_error TEXT NOT NULL DEFAULT '',
                    balance_k INTEGER,
                    balance_currency TEXT NOT NULL DEFAULT '',
                    balance_checked_at INTEGER,
                    balance_epoch INTEGER NOT NULL DEFAULT 0,
                    balance_stale INTEGER NOT NULL DEFAULT 1,
                    balance_error TEXT NOT NULL DEFAULT '',
                    cp_checked_at INTEGER,
                    cp_bot_name TEXT NOT NULL DEFAULT '',
                    cp_error TEXT NOT NULL DEFAULT '',
                    last_shortfall_alert_k INTEGER,
                    last_shortfall_alert_at INTEGER,
                    updated_at INTEGER NOT NULL
                )''',
            '''CREATE TABLE IF NOT EXISTS likes_wallets (
                    user_id INTEGER PRIMARY KEY,
                    available_k INTEGER NOT NULL CHECK (available_k >= 0)
                )''',
            '''CREATE TABLE IF NOT EXISTS likes_ledger (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    event_key TEXT NOT NULL UNIQUE,
                    user_id INTEGER NOT NULL,
                    kind TEXT NOT NULL CHECK (kind IN ('topup', 'hold', 'release', 'adjustment')),
                    delta_k INTEGER NOT NULL,
                    resulting_available_k INTEGER NOT NULL CHECK (resulting_available_k >= 0),
                    source_id TEXT NOT NULL,
                    actor_id INTEGER,
                    reason TEXT NOT NULL DEFAULT '',
                    created_at INTEGER NOT NULL
                )''',
            'CREATE INDEX IF NOT EXISTS idx_likes_ledger_user ON likes_ledger(user_id, id DESC)',
            '''CREATE TABLE IF NOT EXISTS likes_topups (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id INTEGER NOT NULL,
                    origin_workspace TEXT NOT NULL DEFAULT 'main',
                    amount_k INTEGER NOT NULL CHECK (amount_k > 0),
                    invoice_payload TEXT NOT NULL UNIQUE,
                    cred_rev INTEGER NOT NULL,
                    network TEXT NOT NULL CHECK (network IN ('mainnet', 'testnet')),
                    external_invoice_id INTEGER,
                    state TEXT NOT NULL CHECK (state IN (
                        'creating', 'open', 'creation_unknown', 'creation_failed',
                        'paid_waiting_coverage', 'credited', 'expired', 'review', 'refunded_external'
                    )),
                    bot_invoice_url TEXT NOT NULL DEFAULT '',
                    created_at INTEGER NOT NULL,
                    expires_at INTEGER,
                    paid_at INTEGER,
                    credited_at INTEGER,
                    refunded_at INTEGER,
                    paid_asset TEXT NOT NULL DEFAULT '',
                    paid_amount TEXT NOT NULL DEFAULT '',
                    fee_asset TEXT NOT NULL DEFAULT '',
                    fee_amount TEXT NOT NULL DEFAULT '',
                    fee_in_usd TEXT NOT NULL DEFAULT '',
                    usd_rate TEXT NOT NULL DEFAULT '',
                    review_reason TEXT NOT NULL DEFAULT '',
                    provider_raw_json TEXT NOT NULL DEFAULT '',
                    last_checked_at INTEGER,
                    next_check_at INTEGER,
                    check_attempts INTEGER NOT NULL DEFAULT 0,
                    refund_actor_id INTEGER,
                    refund_note TEXT NOT NULL DEFAULT ''
                )''',
            '''CREATE UNIQUE INDEX IF NOT EXISTS idx_likes_topups_ext_unique
                    ON likes_topups(cred_rev, network, external_invoice_id)
                    WHERE external_invoice_id IS NOT NULL''',
            '''CREATE UNIQUE INDEX IF NOT EXISTS idx_likes_topups_one_creating
                    ON likes_topups(user_id, network)
                    WHERE state IN ('creating', 'creation_unknown')''',
            'CREATE INDEX IF NOT EXISTS idx_likes_topups_user ON likes_topups(user_id, id DESC)',
            'CREATE INDEX IF NOT EXISTS idx_likes_topups_state ON likes_topups(state, paid_at, id)',
            '''CREATE TABLE IF NOT EXISTS likes_orders (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id INTEGER NOT NULL,
                    origin_workspace TEXT NOT NULL DEFAULT 'main',
                    confirm_nonce TEXT NOT NULL UNIQUE,
                    canonical_video_id TEXT NOT NULL,
                    video_url TEXT NOT NULL,
                    normalized_username TEXT NOT NULL,
                    display_username TEXT NOT NULL,
                    quantity INTEGER NOT NULL CHECK (quantity > 0),
                    retail_rate_k INTEGER NOT NULL CHECK (retail_rate_k > 0),
                    total_k INTEGER NOT NULL CHECK (total_k > 0),
                    supplier_rate_k INTEGER,
                    estimated_supplier_cost_k INTEGER NOT NULL CHECK (estimated_supplier_cost_k >= 0),
                    supplier_currency TEXT NOT NULL DEFAULT 'RUB',
                    service_id INTEGER NOT NULL,
                    supplier_account TEXT NOT NULL,
                    boost_cred_rev INTEGER NOT NULL,
                    state TEXT NOT NULL CHECK (state IN (
                        'reserved', 'waiting_supplier_balance', 'submitting', 'submission_unknown',
                        'accepted', 'running', 'completed', 'review', 'partial_settled', 'canceled', 'rejected'
                    )),
                    attempt_nonce TEXT NOT NULL DEFAULT '',
                    snapshot_epoch INTEGER,
                    created_at INTEGER NOT NULL,
                    started_at INTEGER,
                    settled_at INTEGER,
                    external_id INTEGER,
                    last_provider_json TEXT NOT NULL DEFAULT '',
                    last_checked_at INTEGER,
                    next_check_at INTEGER,
                    check_attempts INTEGER NOT NULL DEFAULT 0,
                    charge_k INTEGER,
                    max_charge_k INTEGER,
                    max_delivered INTEGER,
                    disputed_cancel INTEGER NOT NULL DEFAULT 0,
                    charge_history_json TEXT NOT NULL DEFAULT '[]',
                    delivered INTEGER,
                    delivered_provenance TEXT NOT NULL DEFAULT 'unknown'
                        CHECK (delivered_provenance IN ('unknown', 'reported', 'status_estimate', 'owner_verified')),
                    retained_k INTEGER NOT NULL DEFAULT 0 CHECK (retained_k >= 0),
                    refunded_k INTEGER NOT NULL DEFAULT 0 CHECK (refunded_k >= 0),
                    review_reason TEXT NOT NULL DEFAULT '',
                    last_error TEXT NOT NULL DEFAULT '',
                    settled_by INTEGER,
                    settle_note TEXT NOT NULL DEFAULT ''
                )''',
            '''CREATE UNIQUE INDEX IF NOT EXISTS idx_likes_orders_ext_unique
                    ON likes_orders(supplier_account, external_id)
                    WHERE external_id IS NOT NULL''',
            '''CREATE UNIQUE INDEX IF NOT EXISTS idx_likes_orders_target_unknown
                    ON likes_orders(user_id, canonical_video_id, normalized_username)
                    WHERE state IN ('submitting', 'submission_unknown')''',
            'CREATE INDEX IF NOT EXISTS idx_likes_orders_user ON likes_orders(user_id, created_at DESC, id DESC)',
            'CREATE INDEX IF NOT EXISTS idx_likes_orders_poll ON likes_orders(state, next_check_at, id)',
            '''CREATE TABLE IF NOT EXISTS likes_form (
                    user_id INTEGER NOT NULL,
                    origin_workspace TEXT NOT NULL DEFAULT 'main',
                    video_url TEXT NOT NULL DEFAULT '',
                    canonical_video_id TEXT NOT NULL DEFAULT '',
                    display_username TEXT NOT NULL DEFAULT '',
                    normalized_username TEXT NOT NULL DEFAULT '',
                    quantity INTEGER,
                    awaiting_step TEXT NOT NULL DEFAULT '',
                    return_target TEXT NOT NULL DEFAULT '',
                    quote_nonce TEXT NOT NULL DEFAULT '',
                    quote_revision INTEGER,
                    quoted_rate_k INTEGER,
                    quoted_total_k INTEGER,
                    quoted_supplier_rate_k INTEGER,
                    quoted_service_id INTEGER,
                    quoted_at INTEGER,
                    updated_at INTEGER NOT NULL,
                    PRIMARY KEY (user_id, origin_workspace)
                )''',
            '''CREATE TABLE IF NOT EXISTS likes_service_lease (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    owner_token TEXT NOT NULL,
                    lease_epoch INTEGER NOT NULL,
                    expires_at INTEGER NOT NULL
                )''',
            '''CREATE TABLE IF NOT EXISTS likes_outbox_intents (
                    event_key TEXT PRIMARY KEY,
                    kind TEXT NOT NULL,
                    chat_id INTEGER NOT NULL,
                    origin_workspace TEXT NOT NULL DEFAULT 'main',
                    source_kind TEXT NOT NULL,
                    source_id INTEGER NOT NULL,
                    payload_json TEXT NOT NULL,
                    created_at INTEGER NOT NULL,
                    grace_until INTEGER NOT NULL DEFAULT 0,
                    relayed_at INTEGER
                )''',
            'CREATE INDEX IF NOT EXISTS idx_likes_outbox_pending ON likes_outbox_intents(relayed_at, grace_until, created_at)',
        )
        with self.db._write_transaction():
            for stmt in statements:
                self.conn.execute(stmt)
            cols = {row[1] for row in self.conn.execute('PRAGMA table_info(likes_orders)').fetchall()}
            if 'max_charge_k' not in cols:
                self.conn.execute('ALTER TABLE likes_orders ADD COLUMN max_charge_k INTEGER')
            if 'max_delivered' not in cols:
                self.conn.execute('ALTER TABLE likes_orders ADD COLUMN max_delivered INTEGER')
            if 'disputed_cancel' not in cols:
                self.conn.execute('ALTER TABLE likes_orders ADD COLUMN disputed_cancel INTEGER NOT NULL DEFAULT 0')
            if 'charge_history_json' not in cols:
                self.conn.execute("ALTER TABLE likes_orders ADD COLUMN charge_history_json TEXT NOT NULL DEFAULT '[]'")
            self.conn.execute(
                'UPDATE likes_orders SET max_charge_k=charge_k WHERE max_charge_k IS NULL AND charge_k IS NOT NULL'
            )
            self.conn.execute(
                'INSERT OR IGNORE INTO likes_settings (id, updated_at) VALUES (1, ?)',
                (now_ts,),
            )

    @staticmethod
    def _row_dict(row) -> dict | None:
        return dict(row) if row is not None else None

    def settings(self) -> dict:
        row = self.conn.execute('SELECT * FROM likes_settings WHERE id=1').fetchone()
        return dict(row)

    def credential_meta(self, rev: int | None) -> dict | None:
        if rev is None:
            return None
        row = self.conn.execute(
            'SELECT rev, kind, network, account_scope, fingerprint, created_at FROM likes_credentials WHERE rev=?',
            (int(rev),),
        ).fetchone()
        return self._row_dict(row)

    def decrypt_credential(self, rev: int) -> tuple[dict, str]:
        row = self.conn.execute(
            'SELECT rev, kind, network, account_scope, fingerprint, secret_enc, created_at FROM likes_credentials WHERE rev=?',
            (int(rev),),
        ).fetchone()
        if row is None:
            raise LikesStoreError('Учётные данные не найдены.')
        try:
            secret = self._cipher_provider().decrypt(bytes(row['secret_enc'])).decode('ascii')
        except (InvalidToken, UnicodeDecodeError, ValueError):
            raise LikesStoreError('Не удалось расшифровать сохранённый ключ. Проверь файл ключей.') from None
        meta = {k: row[k] for k in ('rev', 'kind', 'network', 'account_scope', 'fingerprint', 'created_at')}
        return meta, secret

    def _effective_provider_k_locked(self, balance_k: int | None, balance_epoch: int, balance_stale: bool) -> int | None:
        if balance_k is None or balance_stale:
            return None
        ambiguous_rows = self.conn.execute(
            '''SELECT id, state, estimated_supplier_cost_k, snapshot_epoch, external_id
               FROM likes_orders
               WHERE supplier_currency='RUB'
                 AND (
                     state IN ('submitting', 'submission_unknown')
                     OR (state IN ('accepted', 'running', 'review') AND (snapshot_epoch IS NULL OR snapshot_epoch >= ?))
                 )''',
            (balance_epoch,),
        ).fetchall()
        deduct = 0
        for row in ambiguous_rows:
            cost_k = int(row['estimated_supplier_cost_k'] or 0)
            if cost_k <= 0:
                return None
            if row['state'] == 'review' and row['external_id'] is not None and (row['snapshot_epoch'] or 0) < balance_epoch:
                continue
            deduct += cost_k
        return int(balance_k) - deduct

    def wallet_liability_k(self) -> int:
        return int(self.conn.execute('SELECT COALESCE(SUM(available_k), 0) FROM likes_wallets').fetchone()[0])

    def reserved_liability_k(self) -> int:
        return int(
            self.conn.execute(
                '''SELECT COALESCE(SUM(total_k), 0) FROM likes_orders
                   WHERE state IN ('reserved', 'waiting_supplier_balance', 'submitting',
                                   'submission_unknown', 'accepted', 'running', 'review')'''
            ).fetchone()[0]
        )

    def pending_topups_sum_k(self, *, network: str = 'mainnet') -> tuple[int, int]:
        row = self.conn.execute(
            '''SELECT COALESCE(SUM(amount_k), 0), COUNT(*)
               FROM likes_topups
               WHERE network=? AND state='paid_waiting_coverage' ''',
            (network,),
        ).fetchone()
        return int(row[0]), int(row[1])

    def coverage_summary(self, *, network: str | None = None) -> dict:
        s = self.settings()
        net = network or s['cp_network']
        available_k = self.wallet_liability_k()
        reserved_k = self.reserved_liability_k()
        required_k = available_k + reserved_k
        pending_k, pending_count = self.pending_topups_sum_k(network=net)

        ambiguous_rows = self.conn.execute(
            '''SELECT id, state, estimated_supplier_cost_k, snapshot_epoch, external_id
               FROM likes_orders
               WHERE supplier_currency='RUB'
                 AND (
                     state IN ('submitting', 'submission_unknown')
                     OR (state IN ('accepted', 'running', 'review') AND (snapshot_epoch IS NULL OR snapshot_epoch >= ?))
                 )''',
            (int(s['balance_epoch']),),
        ).fetchall()
        unresolved_exposure_k = 0
        unbounded = False
        for row in ambiguous_rows:
            cost_k = int(row['estimated_supplier_cost_k'] or 0)
            if cost_k <= 0:
                unbounded = True
            elif not (row['state'] == 'review' and row['external_id'] is not None and (row['snapshot_epoch'] or 0) < int(s['balance_epoch'])):
                unresolved_exposure_k += cost_k

        raw_balance_k = s['balance_k']
        balance_known = raw_balance_k is not None and s['balance_currency'] == 'RUB' and not unbounded
        effective_k = None if not balance_known else (int(raw_balance_k) - unresolved_exposure_k)
        allocation_ready = balance_known and not bool(s['balance_stale'])

        free_k = 0 if effective_k is None else max(0, effective_k - required_k)
        current_shortage_k = 0 if effective_k is None else max(0, required_k - effective_k)
        pending_shortage_k = 0 if effective_k is None else max(0, required_k + pending_k - effective_k)

        return {
            'balance_k': raw_balance_k,
            'balance_currency': s['balance_currency'],
            'balance_checked_at': s['balance_checked_at'],
            'balance_stale': bool(s['balance_stale']),
            'balance_error': s['balance_error'],
            'balance_known': balance_known,
            'allocation_ready': allocation_ready,
            'unbounded_exposure': unbounded,
            'unresolved_exposure_k': unresolved_exposure_k,
            'effective_provider_k': effective_k,
            'available_liability_k': available_k,
            'reserved_liability_k': reserved_k,
            'required_provider_k': required_k,
            'free_coverage_k': free_k,
            'current_shortage_k': current_shortage_k,
            'pending_topups_k': pending_k,
            'pending_topups_count': pending_count,
            'pending_shortage_k': pending_shortage_k,
        }

    def save_boost_credential(
        self,
        secret: str,
        *,
        account_scope: str | None = None,
        fingerprint: str,
        verified_balance_k: int,
        verified_currency: str,
        catalog_service: dict,
        now_ts: int,
        same_account: bool = False,
    ) -> dict:
        if verified_currency != 'RUB' or type(verified_balance_k) is not int or verified_balance_k < 0:
            raise LikesStoreError('Баланс Boost должен быть подтверждён в RUB.')
        encrypted = self._cipher_provider().encrypt(secret.encode('ascii'))
        with self.db._write_transaction():
            s = self.settings()
            old_rev = s['boost_cred_rev']
            old_meta = self.credential_meta(old_rev) if old_rev is not None else None
            if account_scope and account_scope.strip():
                scope_clean = account_scope.strip()[:64]
            elif same_account and old_meta:
                scope_clean = old_meta['account_scope']
            elif old_meta and old_meta['fingerprint'] != fingerprint[:48]:
                scope_clean = f'boost_{fingerprint[:12]}'
            elif old_meta:
                scope_clean = old_meta['account_scope']
            else:
                scope_clean = 'boost_main'
            scope_switched = bool(old_meta and old_meta['account_scope'] != scope_clean)
            if old_meta and (old_meta['fingerprint'] != fingerprint[:48] or scope_switched):
                liab = self.wallet_liability_k() + self.reserved_liability_k()
                if liab > 0 and verified_balance_k < liab:
                    raise AccountSwitchBlockedError(
                        f'Нельзя заменить токен Boost ({old_meta["account_scope"]} → {scope_clean}): '
                        f'на новом ключе {rub_display(verified_balance_k)}, а текущие обязательства '
                        f'({rub_display(liab)}) превышают этот баланс.'
                    )
            cur = self.conn.execute(
                '''INSERT INTO likes_credentials (kind, network, account_scope, fingerprint, secret_enc, created_at)
                   VALUES ('boost', 'mainnet', ?, ?, ?, ?)''',
                (scope_clean, fingerprint[:48], encrypted, int(now_ts)),
            )
            new_rev = int(cur.lastrowid)
            old_sup_rate = s['catalog_supplier_rate_k']
            new_sup_rate = int(catalog_service['rate_k'])
            rev_bump = 1 if (old_sup_rate != new_sup_rate or s['service_id'] != catalog_service['service_id']) else 0
            self.conn.execute(
                '''UPDATE likes_settings
                   SET boost_cred_rev=?, service_id=?,
                       catalog_valid=1, catalog_service_name=?, catalog_supplier_rate_k=?,
                       catalog_min_qty=?, catalog_max_qty=?, catalog_checked_at=?, catalog_error='',
                       balance_k=?, balance_currency='RUB', balance_checked_at=?, balance_epoch=balance_epoch+1,
                       balance_stale=0, balance_error='', quote_revision=quote_revision+?, updated_at=?
                   WHERE id=1''',
                (
                    new_rev,
                    int(catalog_service['service_id']),
                    str(catalog_service['name'])[:120],
                    new_sup_rate,
                    int(catalog_service['min_qty']),
                    int(catalog_service['max_qty']),
                    int(now_ts),
                    verified_balance_k,
                    int(now_ts),
                    rev_bump,
                    int(now_ts),
                ),
            )
            if scope_switched:
                self.conn.execute(
                    '''UPDATE likes_orders
                       SET supplier_account=?, next_check_at=NULL
                       WHERE state IN ('reserved', 'waiting_supplier_balance') AND external_id IS NULL''',
                    (scope_clean,),
                )
            else:
                self.conn.execute(
                    "UPDATE likes_orders SET next_check_at=NULL WHERE state='waiting_supplier_balance'",
                )
            return self.settings()

    def save_crypto_pay_credential(
        self,
        secret: str,
        *,
        network: str,
        account_scope: str,
        fingerprint: str,
        bot_name: str,
        now_ts: int,
    ) -> dict:
        if network not in ('mainnet', 'testnet'):
            raise ValueError('Invalid Crypto Pay network')
        encrypted = self._cipher_provider().encrypt(secret.encode('ascii'))
        with self.db._write_transaction():
            cur = self.conn.execute(
                '''INSERT INTO likes_credentials (kind, network, account_scope, fingerprint, secret_enc, created_at)
                   VALUES ('crypto_pay', ?, ?, ?, ?, ?)''',
                (network, (account_scope or network)[:64], fingerprint[:48], encrypted, int(now_ts)),
            )
            new_rev = int(cur.lastrowid)
            self.conn.execute(
                '''UPDATE likes_settings
                   SET cp_cred_rev=?, cp_network=?, cp_checked_at=?, cp_bot_name=?, cp_error='', updated_at=?
                   WHERE id=1''',
                (new_rev, network, int(now_ts), (bot_name or '')[:80], int(now_ts)),
            )
            return self.settings()

    def update_boost_health(
        self,
        *,
        cred_rev: int,
        balance_k: int | None = None,
        balance_currency: str | None = None,
        balance_error: str = '',
        catalog_service: dict | None = None,
        catalog_error: str | None = None,
        now_ts: int,
        stale_if_error: bool = False,
    ) -> dict:
        with self.db._write_transaction():
            s = self.settings()
            if s['boost_cred_rev'] != cred_rev:
                return s
            updates = ['updated_at=?']
            params: list = [int(now_ts)]
            if balance_error:
                updates.append('balance_error=?')
                params.append(balance_error[:240])
                if stale_if_error:
                    updates.append('balance_stale=1')
            elif balance_k is not None:
                updates.extend([
                    'balance_k=?', 'balance_currency=?', 'balance_checked_at=?',
                    'balance_epoch=balance_epoch+1', 'balance_stale=0', "balance_error=''",
                ])
                params.extend([int(balance_k), balance_currency or 'RUB', int(now_ts)])
            if catalog_error is not None:
                if catalog_error:
                    updates.extend(['catalog_valid=0', 'catalog_error=?', 'catalog_checked_at=?'])
                    params.extend([catalog_error[:240], int(now_ts)])
                elif catalog_service is not None:
                    rev_bump = 1 if (
                        s['catalog_supplier_rate_k'] != int(catalog_service['rate_k'])
                        or s['catalog_min_qty'] != int(catalog_service['min_qty'])
                        or s['catalog_max_qty'] != int(catalog_service['max_qty'])
                    ) else 0
                    updates.extend([
                        'catalog_valid=1', 'catalog_service_name=?', 'catalog_supplier_rate_k=?',
                        'catalog_min_qty=?', 'catalog_max_qty=?', 'catalog_checked_at=?', "catalog_error=''",
                        'quote_revision=quote_revision+?',
                    ])
                    params.extend([
                        str(catalog_service['name'])[:120],
                        int(catalog_service['rate_k']),
                        int(catalog_service['min_qty']),
                        int(catalog_service['max_qty']),
                        int(now_ts),
                        rev_bump,
                    ])
            params.append(1)
            self.conn.execute(f"UPDATE likes_settings SET {', '.join(updates)} WHERE id=?", params)
            old_bal = s['balance_k']
            bal_rose = balance_k is not None and (old_bal is None or int(balance_k) > int(old_bal))
            cat_restored = (not bool(s['catalog_valid'])) and (catalog_error == '' and catalog_service is not None)
            if bal_rose or cat_restored:
                self.conn.execute(
                    "UPDATE likes_orders SET next_check_at=NULL WHERE state='waiting_supplier_balance'",
                )
            return self.settings()

    def invalidate_boost_balance(self, now_ts: int) -> None:
        with self.db._write_transaction():
            self.conn.execute(
                'UPDATE likes_settings SET balance_stale=1, balance_epoch=balance_epoch+1, updated_at=? WHERE id=1',
                (int(now_ts),),
            )

    def update_crypto_pay_health(self, *, cred_rev: int, bot_name: str = '', error: str = '', now_ts: int) -> None:
        with self.db._write_transaction():
            s = self.settings()
            if s['cp_cred_rev'] != cred_rev:
                return
            if error:
                self.conn.execute(
                    'UPDATE likes_settings SET cp_checked_at=?, cp_error=?, updated_at=? WHERE id=1',
                    (int(now_ts), error[:240], int(now_ts)),
                )
            else:
                self.conn.execute(
                    "UPDATE likes_settings SET cp_checked_at=?, cp_bot_name=?, cp_error='', updated_at=? WHERE id=1",
                    (int(now_ts), bot_name[:80], int(now_ts)),
                )

    def set_retail_rate(self, rate_k: int, *, confirm_loss: bool = False, now_ts: int) -> dict:
        if type(rate_k) is not int or rate_k <= 0:
            raise LikesStoreError('Тариф должен быть положительным.')
        with self.db._write_transaction():
            s = self.settings()
            min_qty = max(1, int(s['catalog_min_qty'] or DEFAULT_MIN_QTY))
            if price_k(rate_k, min_qty) < 1:
                raise LikesStoreError('Тариф слишком мал: минимальный заказ не может стоить 0,00 ₽.')
            sup_rate = s['catalog_supplier_rate_k']
            ack_ret = s['margin_ack_retail_k']
            ack_sup = s['margin_ack_supplier_k']
            ack_at = s['margin_ack_at']
            if sup_rate is not None and rate_k <= int(sup_rate):
                if not confirm_loss:
                    raise LossRateConfirmationRequired(
                        f'Тариф {rate_display(rate_k)} не превышает тариф Boost ({rate_display(int(sup_rate))}).'
                    )
                ack_ret, ack_sup, ack_at = rate_k, int(sup_rate), int(now_ts)
            self.conn.execute(
                '''UPDATE likes_settings
                   SET retail_rate_k=?, quote_revision=quote_revision+1,
                       margin_ack_retail_k=?, margin_ack_supplier_k=?, margin_ack_at=?, updated_at=?
                   WHERE id=1''',
                (rate_k, ack_ret, ack_sup, ack_at, int(now_ts)),
            )
            self.conn.execute(
                "UPDATE likes_orders SET next_check_at=NULL WHERE state='waiting_supplier_balance'",
            )
            return self.settings()

    def acknowledge_current_margin(self, now_ts: int) -> dict:
        with self.db._write_transaction():
            s = self.settings()
            if s['catalog_supplier_rate_k'] is None:
                raise LikesStoreError('Сначала обнови каталог Boost.')
            self.conn.execute(
                '''UPDATE likes_settings
                   SET margin_ack_retail_k=retail_rate_k,
                       margin_ack_supplier_k=catalog_supplier_rate_k,
                       margin_ack_at=?, quote_revision=quote_revision+1, updated_at=?
                   WHERE id=1''',
                (int(now_ts), int(now_ts)),
            )
            self.conn.execute(
                "UPDATE likes_orders SET next_check_at=NULL WHERE state='waiting_supplier_balance'",
            )
            return self.settings()

    def set_enabled(self, enabled: bool, now_ts: int) -> dict:
        with self.db._write_transaction():
            s = self.settings()
            if enabled:
                if not s['boost_cred_rev'] or not s['cp_cred_rev']:
                    raise LikesStoreError('Сначала подключи и проверь оба токена (Boost и Crypto Pay).')
                if not s['catalog_valid'] or not s['catalog_supplier_rate_k']:
                    raise LikesStoreError('Каталог Boost не подтверждён. Сначала проверь подключения.')
                if price_k(int(s['retail_rate_k']), max(1, int(s['catalog_min_qty']))) < 1:
                    raise LikesStoreError('Текущий тариф даёт нулевую минимальную цену заказа.')
            self.conn.execute(
                'UPDATE likes_settings SET enabled=?, updated_at=? WHERE id=1',
                (1 if enabled else 0, int(now_ts)),
            )
            return self.settings()

    def set_cp_network(self, network: str, now_ts: int) -> dict:
        if network not in ('mainnet', 'testnet'):
            raise ValueError('Invalid network')
        with self.db._write_transaction():
            s = self.settings()
            if s['cp_network'] != network:
                self.conn.execute(
                    "UPDATE likes_settings SET cp_network=?, cp_cred_rev=NULL, cp_bot_name='', cp_checked_at=NULL, cp_error='', enabled=0, updated_at=? WHERE id=1",
                    (network, int(now_ts)),
                )
            return self.settings()

    def margin_requires_ack(self, settings: dict | None = None) -> bool:
        s = settings or self.settings()
        sup = s['catalog_supplier_rate_k']
        if sup is None:
            return False
        if int(s['retail_rate_k']) > int(sup):
            return False
        return not (
            s['margin_ack_retail_k'] == int(s['retail_rate_k'])
            and s['margin_ack_supplier_k'] == int(sup)
        )

    def can_accept_new_orders(self) -> tuple[bool, str]:
        s = self.settings()
        if not s['enabled']:
            return False, 'Приём новых заказов Proxima Likes сейчас приостановлен.'
        if not s['boost_cred_rev'] or not s['cp_cred_rev']:
            return False, 'Модуль Proxima Likes ещё не настроен.'
        if not s['catalog_valid'] or not s['catalog_supplier_rate_k']:
            return False, 'Раздел Proxima Likes временно недоступен. Попробуй позже.'
        min_qty = int(s['catalog_min_qty'] or DEFAULT_MIN_QTY)
        if price_k(int(s['retail_rate_k']), min_qty) < 1:
            return False, 'Текущий тариф некорректен. Обратись к администратору.'
        if self.margin_requires_ack(s):
            return False, 'Оформление Proxima Likes временно на технической проверке. Попробуй позже.'
        return True, ''

    def user_has_wallet_activity(self, uid: int) -> bool:
        uid = int(uid)
        return bool(
            self.wallet_balance_k(uid) > 0
            or self.conn.execute('SELECT 1 FROM likes_wallets WHERE user_id=? AND available_k>0', (uid,)).fetchone()
            or self.conn.execute('SELECT 1 FROM likes_topups WHERE user_id=? LIMIT 1', (uid,)).fetchone()
            or self.conn.execute('SELECT 1 FROM likes_orders WHERE user_id=? LIMIT 1', (uid,)).fetchone()
            or self.conn.execute('SELECT 1 FROM likes_ledger WHERE user_id=? LIMIT 1', (uid,)).fetchone()
        )

    def stale_open_topups_for_user(self, uid: int, network: str, now_ts: int) -> list[dict]:
        rows = self.conn.execute(
            '''SELECT * FROM likes_topups
               WHERE user_id=? AND network=? AND state='open' AND expires_at IS NOT NULL AND expires_at <= ?
               ORDER BY id ASC''',
            (int(uid), network, int(now_ts)),
        ).fetchall()
        return [dict(r) for r in rows]

    def can_create_invoices(self) -> tuple[bool, str]:
        s = self.settings()
        if not s['enabled']:
            return False, 'Новые пополнения Proxima Likes сейчас приостановлены.'
        if not s['cp_cred_rev']:
            return False, 'Оплата временно не настроена.'
        return True, ''

    def likes_available_for_workers(self) -> bool:
        ok, _ = self.can_accept_new_orders()
        return ok

    def resolve_credential_rev(self, cred_rev: int) -> int:
        """Resolve a stored credential revision to the latest confirmed token for the same app/account."""
        base = self.credential_meta(int(cred_rev))
        if not base:
            return int(cred_rev)
        s = self.settings()
        active_rev = s['cp_cred_rev'] if base['kind'] == 'crypto_pay' else s['boost_cred_rev']
        if active_rev is not None:
            active = self.credential_meta(int(active_rev))
            if (
                active
                and active['kind'] == base['kind']
                and active['network'] == base['network']
                and active['account_scope'] == base['account_scope']
            ):
                return int(active['rev'])
        latest = self.conn.execute(
            '''SELECT rev FROM likes_credentials
               WHERE kind=? AND network=? AND account_scope=?
               ORDER BY rev DESC LIMIT 1''',
            (base['kind'], base['network'], base['account_scope']),
        ).fetchone()
        if latest and int(latest[0]) > int(cred_rev):
            return int(latest[0])
        return int(cred_rev)

    def resolve_credential(self, cred_rev: int) -> tuple[dict, str]:
        """Decrypt the active confirmed credential for the same app/account as cred_rev."""
        return self.decrypt_credential(self.resolve_credential_rev(int(cred_rev)))

    # ---- Wallets & Ledger ----

    def wallet_balance_k(self, uid: int) -> int:
        row = self.conn.execute('SELECT available_k FROM likes_wallets WHERE user_id=?', (int(uid),)).fetchone()
        return int(row[0]) if row else 0

    def wallet_summary(self, uid: int) -> dict:
        uid = int(uid)
        s = self.settings()
        avail = self.wallet_balance_k(uid)
        reserved = int(
            self.conn.execute(
                '''SELECT COALESCE(SUM(total_k), 0) FROM likes_orders
                   WHERE user_id=? AND state IN (
                       'reserved', 'waiting_supplier_balance', 'submitting',
                       'submission_unknown', 'accepted', 'running', 'review'
                   )''',
                (uid,),
            ).fetchone()[0]
        )
        pending_topup = int(
            self.conn.execute(
                "SELECT COALESCE(SUM(amount_k), 0) FROM likes_topups WHERE user_id=? AND network=? AND state='paid_waiting_coverage'",
                (uid, s['cp_network']),
            ).fetchone()[0]
        )
        credited_total = int(
            self.conn.execute(
                "SELECT COALESCE(SUM(delta_k), 0) FROM likes_ledger WHERE user_id=? AND kind='topup'",
                (uid,),
            ).fetchone()[0]
        )
        spent_orders = int(
            self.conn.execute(
                "SELECT COALESCE(SUM(-delta_k), 0) FROM likes_ledger WHERE user_id=? AND kind='hold'",
                (uid,),
            ).fetchone()[0]
        )
        refunded_total = int(
            self.conn.execute(
                "SELECT COALESCE(SUM(delta_k), 0) FROM likes_ledger WHERE user_id=? AND kind='release'",
                (uid,),
            ).fetchone()[0]
        )
        return {
            'user_id': uid,
            'available_k': avail,
            'reserved_k': reserved,
            'pending_topup_k': pending_topup,
            'credited_total_k': credited_total,
            'spent_orders_k': spent_orders,
            'refunded_total_k': refunded_total,
        }

    def list_ledger(self, uid: int, *, limit: int = 10, offset: int = 0) -> tuple[list[dict], bool]:
        rows = self.conn.execute(
            'SELECT * FROM likes_ledger WHERE user_id=? ORDER BY id DESC LIMIT ? OFFSET ?',
            (int(uid), int(limit) + 1, int(offset)),
        ).fetchall()
        items = [dict(r) for r in rows[:limit]]
        return items, len(rows) > limit

    def list_worker_wallets(self, *, search: str = '', limit: int = 10, offset: int = 0) -> tuple[list[dict], bool]:
        q = (search or '').strip().lstrip('@').lower()
        user_rows = self.conn.execute(
            '''SELECT DISTINCT user_id FROM (
                   SELECT user_id FROM likes_wallets
                   UNION SELECT user_id FROM likes_topups
                   UNION SELECT user_id FROM likes_orders
                   UNION SELECT user_id FROM likes_ledger
               )'''
        ).fetchall()
        uids = [int(r[0]) for r in user_rows]
        if not uids:
            return [], False
        meta = {}
        placeholders = ','.join('?' for _ in uids)
        for row in self.conn.execute(
            f'SELECT user_id, username, full_name FROM users WHERE user_id IN ({placeholders})',
            uids,
        ).fetchall():
            meta[int(row['user_id'])] = dict(row)
        summaries = []
        for uid in uids:
            m = meta.get(uid, {})
            if q:
                hay = f"{uid} {(m.get('username') or '').lower()} {(m.get('full_name') or '').lower()}"
                if q not in hay:
                    continue
            item = self.wallet_summary(uid)
            item['username'] = m.get('username') or ''
            item['full_name'] = m.get('full_name') or ''
            summaries.append(item)
        summaries.sort(
            key=lambda x: (x['available_k'] + x['reserved_k'] + x['pending_topup_k'], x['credited_total_k'], -x['user_id']),
            reverse=True,
        )
        sliced = summaries[offset:offset + limit]
        return sliced, len(summaries) > offset + limit

    def admin_adjust_wallet(
        self,
        uid: int,
        delta_k: int,
        *,
        action_id: str,
        actor_id: int,
        reason: str,
        snapshot: dict | None,
        now_ts: int,
    ) -> dict:
        if type(delta_k) is not int or delta_k == 0:
            raise LikesStoreError('Укажи ненулевую сумму корректировки.')
        clean_reason = (reason or '').strip()
        if not clean_reason:
            raise LikesStoreError('Укажи причину корректировки.')
        event_key = f'adjustment:{action_id}'
        with self.db._write_transaction():
            if self.conn.execute('SELECT 1 FROM likes_ledger WHERE event_key=?', (event_key,)).fetchone():
                raise LikesStoreError('Эта корректировка уже выполнена.')
            if delta_k > 0:
                if not snapshot or snapshot.get('currency') != 'RUB' or type(snapshot.get('balance_k')) is not int:
                    raise LikesStoreError('Невозможно увеличить баланс без свежего баланса Boost.')
                s = self.settings()
                if s['boost_cred_rev'] != snapshot.get('cred_rev'):
                    raise LikesStoreError('Учётные данные Boost изменились во время операции.')
                eff_k = self._effective_provider_k_locked(int(snapshot['balance_k']), int(s['balance_epoch']), False)
                req_k = self.wallet_liability_k() + self.reserved_liability_k()
                free_k = 0 if eff_k is None else max(0, eff_k - req_k)
                if free_k < delta_k:
                    raise LikesStoreError(
                        f'Недостаточно свободного резерва Boost для увеличения баланса: '
                        f'доступно {rub_display(free_k)}, нужно {rub_display(delta_k)}.'
                    )
            try:
                append_wallet_event_locked(
                    self.conn,
                    event_key,
                    int(uid),
                    delta_k,
                    'adjustment',
                    action_id,
                    now_ts,
                    actor_id=int(actor_id),
                    reason=clean_reason,
                )
            except ValueError:
                raise LikesStoreError('Недостаточно доступных средств для списания (бронь не может быть затронута).') from None
            return self.wallet_summary(uid)

    # ---- Independent Likes Wizard Form ----

    def get_form(self, uid: int, origin_workspace: str = 'main') -> dict | None:
        row = self.conn.execute(
            'SELECT * FROM likes_form WHERE user_id=? AND origin_workspace=?',
            (int(uid), origin_workspace),
        ).fetchone()
        return self._row_dict(row)

    def save_form(
        self,
        uid: int,
        origin_workspace: str = 'main',
        *,
        video_url: str | None = None,
        canonical_video_id: str | None = None,
        display_username: str | None = None,
        normalized_username: str | None = None,
        quantity: int | None = ...,
        awaiting_step: str | None = None,
        return_target: str | None = None,
        quote_nonce: str | None = None,
        quote_revision: int | None = ...,
        quoted_rate_k: int | None = ...,
        quoted_total_k: int | None = ...,
        quoted_supplier_rate_k: int | None = ...,
        quoted_service_id: int | None = ...,
        quoted_at: int | None = ...,
        now_ts: int | None = None,
    ) -> dict:
        ts = int(now_ts if now_ts is not None else time.time())
        with self.db._write_transaction():
            cur = self.get_form(uid, origin_workspace) or {
                'user_id': int(uid),
                'origin_workspace': origin_workspace,
                'video_url': '',
                'canonical_video_id': '',
                'display_username': '',
                'normalized_username': '',
                'quantity': None,
                'awaiting_step': '',
                'return_target': '',
                'quote_nonce': '',
                'quote_revision': None,
                'quoted_rate_k': None,
                'quoted_total_k': None,
                'quoted_supplier_rate_k': None,
                'quoted_service_id': None,
                'quoted_at': None,
            }
            if video_url is not None:
                cur['video_url'] = video_url
            if canonical_video_id is not None:
                cur['canonical_video_id'] = canonical_video_id
            if display_username is not None:
                cur['display_username'] = display_username
            if normalized_username is not None:
                cur['normalized_username'] = normalized_username
            if quantity is not ...:
                cur['quantity'] = quantity
            if awaiting_step is not None:
                cur['awaiting_step'] = awaiting_step
            if return_target is not None:
                cur['return_target'] = return_target
            if quote_nonce is not None:
                cur['quote_nonce'] = quote_nonce
            if quote_revision is not ...:
                cur['quote_revision'] = quote_revision
            if quoted_rate_k is not ...:
                cur['quoted_rate_k'] = quoted_rate_k
            if quoted_total_k is not ...:
                cur['quoted_total_k'] = quoted_total_k
            if quoted_supplier_rate_k is not ...:
                cur['quoted_supplier_rate_k'] = quoted_supplier_rate_k
            if quoted_service_id is not ...:
                cur['quoted_service_id'] = quoted_service_id
            if quoted_at is not ...:
                cur['quoted_at'] = quoted_at
            self.conn.execute(
                '''INSERT INTO likes_form (
                       user_id, origin_workspace, video_url, canonical_video_id,
                       display_username, normalized_username, quantity,
                       awaiting_step, return_target, quote_nonce, quote_revision,
                       quoted_rate_k, quoted_total_k, quoted_supplier_rate_k,
                       quoted_service_id, quoted_at, updated_at
                   ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                   ON CONFLICT(user_id, origin_workspace) DO UPDATE SET
                       video_url=excluded.video_url,
                       canonical_video_id=excluded.canonical_video_id,
                       display_username=excluded.display_username,
                       normalized_username=excluded.normalized_username,
                       quantity=excluded.quantity,
                       awaiting_step=excluded.awaiting_step,
                       return_target=excluded.return_target,
                       quote_nonce=excluded.quote_nonce,
                       quote_revision=excluded.quote_revision,
                       quoted_rate_k=excluded.quoted_rate_k,
                       quoted_total_k=excluded.quoted_total_k,
                       quoted_supplier_rate_k=excluded.quoted_supplier_rate_k,
                       quoted_service_id=excluded.quoted_service_id,
                       quoted_at=excluded.quoted_at,
                       updated_at=excluded.updated_at''',
                (
                    int(uid), origin_workspace, cur['video_url'], cur['canonical_video_id'],
                    cur['display_username'], cur['normalized_username'], cur['quantity'],
                    cur['awaiting_step'], cur['return_target'], cur['quote_nonce'], cur['quote_revision'],
                    cur['quoted_rate_k'], cur['quoted_total_k'], cur['quoted_supplier_rate_k'],
                    cur['quoted_service_id'], cur['quoted_at'], ts,
                ),
            )
            return self.get_form(uid, origin_workspace)

    def clear_form_awaiting(self, uid: int, origin_workspace: str = 'main', now_ts: int | None = None) -> None:
        ts = int(now_ts if now_ts is not None else time.time())
        with self.db._write_transaction():
            self.conn.execute(
                "UPDATE likes_form SET awaiting_step='', updated_at=? WHERE user_id=? AND origin_workspace=?",
                (ts, int(uid), origin_workspace),
            )

    def clear_form(self, uid: int, origin_workspace: str = 'main') -> None:
        with self.db._write_transaction():
            self.conn.execute(
                'DELETE FROM likes_form WHERE user_id=? AND origin_workspace=?',
                (int(uid), origin_workspace),
            )

    # ---- Top-Ups / Crypto Pay Invoices ----

    def get_topup(self, topup_id: int) -> dict | None:
        return self._row_dict(self.conn.execute('SELECT * FROM likes_topups WHERE id=?', (int(topup_id),)).fetchone())

    def get_topup_by_payload(self, payload: str) -> dict | None:
        return self._row_dict(
            self.conn.execute('SELECT * FROM likes_topups WHERE invoice_payload=?', (payload,)).fetchone()
        )

    def active_open_topup_for_user(
        self, uid: int, network: str, cred_rev: int, amount_k: int | None = None, *, now_ts: int | None = None,
    ) -> dict | None:
        ts = int(now_ts if now_ts is not None else time.time())
        meta = self.credential_meta(int(cred_rev))
        scope = meta['account_scope'] if meta else None
        params: list = [int(uid), network]
        cred_sql = (
            " AND cred_rev IN (SELECT rev FROM likes_credentials WHERE kind='crypto_pay' AND network=? AND account_scope=?)"
            if scope
            else ' AND cred_rev=?'
        )
        params.extend([network, scope] if scope else [int(cred_rev)])
        params.append(ts)
        amt_sql = ''
        if amount_k is not None:
            amt_sql = ' AND amount_k=?'
            params.append(int(amount_k))
        row = self.conn.execute(
            f'''SELECT * FROM likes_topups
                WHERE user_id=? AND network=?{cred_sql} AND state='open'
                  AND (expires_at IS NULL OR expires_at > ?){amt_sql}
                ORDER BY id DESC LIMIT 1''',
            params,
        ).fetchone()
        return self._row_dict(row)

    def prepare_topup_attempt(self, uid: int, origin_workspace: str, amount_k: int, now_ts: int) -> tuple[dict, bool]:
        """Return existing active/open invoice for same amount or create an exclusive 'creating' intent."""
        if type(amount_k) is not int or amount_k < MIN_TOPUP_RUB * 100 or amount_k > MAX_TOPUP_RUB * 100:
            raise LikesStoreError(f'Допустимая сумма пополнения — от {MIN_TOPUP_RUB} до {MAX_TOPUP_RUB} ₽.')
        with self.db._write_transaction():
            s = self.settings()
            if not s['enabled']:
                raise LikesStoreError('Новые пополнения Proxima Likes сейчас приостановлены.')
            if not s['cp_cred_rev']:
                raise LikesStoreError('Пополнение баланса Proxima Likes временно недоступно.')
            cred_rev = int(s['cp_cred_rev'])
            net = s['cp_network']

            creating = self.conn.execute(
                '''SELECT * FROM likes_topups
                   WHERE user_id=? AND network=? AND state IN ('creating', 'creation_unknown')
                   ORDER BY id DESC LIMIT 1''',
                (int(uid), net),
            ).fetchone()
            if creating is not None:
                return dict(creating), False

            existing_open = self.active_open_topup_for_user(uid, net, cred_rev, amount_k=amount_k, now_ts=now_ts)
            if existing_open is not None:
                return existing_open, False

            active_open_count = int(
                self.conn.execute(
                    '''SELECT COUNT(*) FROM likes_topups
                       WHERE user_id=? AND network=? AND state='open' AND (expires_at IS NULL OR expires_at > ?)''',
                    (int(uid), net, int(now_ts)),
                ).fetchone()[0]
            )
            if active_open_count >= 3:
                raise LikesStoreError('У тебя уже открыто несколько счетов. Оплати один из них или дождись истечения срока.')

            payload = f'pl:{token_hex(12)}'
            cur = self.conn.execute(
                '''INSERT INTO likes_topups (
                       user_id, origin_workspace, amount_k, invoice_payload,
                       cred_rev, network, state, created_at, next_check_at
                   ) VALUES (?, ?, ?, ?, ?, ?, 'creating', ?, ?)''',
                (int(uid), origin_workspace, amount_k, payload, cred_rev, net, int(now_ts), int(now_ts) + 15),
            )
            return self.get_topup(int(cur.lastrowid)), True

    def activate_topup(
        self,
        topup_id: int,
        *,
        external_invoice_id: int,
        bot_invoice_url: str,
        expires_at: int | None,
        raw_json: str,
        now_ts: int,
    ) -> dict:
        with self.db._write_transaction():
            res = self.conn.execute(
                '''UPDATE likes_topups
                   SET external_invoice_id=?, bot_invoice_url=?, expires_at=?,
                       state='open', provider_raw_json=?, last_checked_at=?, next_check_at=?
                   WHERE id=? AND state IN ('creating', 'creation_unknown')''',
                (
                    int(external_invoice_id),
                    bot_invoice_url,
                    expires_at,
                    raw_json,
                    int(now_ts),
                    int(now_ts) + 10,
                    int(topup_id),
                ),
            )
            if res.rowcount != 1:
                row = self.get_topup(topup_id)
                if row and row['external_invoice_id'] == int(external_invoice_id):
                    return row
                raise LikesStoreError('Состояние счёта изменилось при активации.')
            return self.get_topup(topup_id)

    def mark_topup_creation_failed(self, topup_id: int, reason: str, now_ts: int) -> None:
        with self.db._write_transaction():
            self.conn.execute(
                '''UPDATE likes_topups
                   SET state='creation_failed', review_reason=?, last_checked_at=?
                   WHERE id=? AND state IN ('creating', 'creation_unknown')''',
                ((reason or '')[:240], int(now_ts), int(topup_id)),
            )

    def mark_topup_creation_unknown(self, topup_id: int, reason: str, now_ts: int) -> None:
        with self.db._write_transaction():
            self.conn.execute(
                '''UPDATE likes_topups
                   SET state='creation_unknown', review_reason=?, last_checked_at=?, next_check_at=?
                   WHERE id=? AND state IN ('creating', 'creation_unknown')''',
                ((reason or '')[:240], int(now_ts), int(now_ts) + 10, int(topup_id)),
            )

    def mark_topup_expired(self, topup_id: int, now_ts: int) -> bool:
        with self.db._write_transaction():
            res = self.conn.execute(
                "UPDATE likes_topups SET state='expired', last_checked_at=? WHERE id=? AND state='open'",
                (int(now_ts), int(topup_id)),
            )
            return res.rowcount == 1

    def mark_topup_review(self, topup_id: int, reason: str, raw_json: str, now_ts: int) -> bool:
        with self.db._write_transaction():
            res = self.conn.execute(
                '''UPDATE likes_topups
                   SET state='review', review_reason=?, provider_raw_json=?, last_checked_at=?
                   WHERE id=? AND state IN ('creating', 'open', 'creation_unknown', 'expired', 'creation_failed')''',
                ((reason or '')[:240], raw_json, int(now_ts), int(topup_id)),
            )
            return res.rowcount == 1

    def record_verified_topup_payment(
        self,
        topup_id: int,
        *,
        owner_id: int,
        paid_asset: str,
        paid_amount: str,
        fee_asset: str,
        fee_amount: str,
        fee_in_usd: str,
        usd_rate: str,
        paid_at: int,
        raw_json: str,
        now_ts: int,
    ) -> bool:
        """Transition verified paid invoice into paid_waiting_coverage and persist pending notification."""
        with self.db._write_transaction():
            res = self.conn.execute(
                '''UPDATE likes_topups
                   SET state='paid_waiting_coverage',
                       paid_at=?, paid_asset=?, paid_amount=?,
                       fee_asset=?, fee_amount=?, fee_in_usd=?, usd_rate=?,
                       provider_raw_json=?, last_checked_at=?
                   WHERE id=? AND state IN ('open', 'creation_unknown', 'expired', 'creation_failed')''',
                (
                    int(paid_at), paid_asset[:16], paid_amount[:32],
                    fee_asset[:16], fee_amount[:32], fee_in_usd[:32], usd_rate[:32],
                    raw_json, int(now_ts), int(topup_id),
                ),
            )
            if res.rowcount != 1:
                return False
            row = self.get_topup(topup_id)
            if row and row['network'] == 'mainnet':
                payload = json.dumps({
                    'topup_id': int(topup_id),
                    'user_id': int(row['user_id']),
                    'owner_id': int(owner_id),
                    'amount_k': int(row['amount_k']),
                    'paid_asset': paid_asset,
                    'paid_amount': paid_amount,
                    'external_invoice_id': row['external_invoice_id'],
                    'origin_workspace': row['origin_workspace'],
                }, ensure_ascii=False)
                self._insert_outbox_intent_locked(
                    event_key=f'topup_paid:{topup_id}',
                    kind='pending_paid_check',
                    chat_id=int(row['user_id']),
                    origin_workspace=row['origin_workspace'],
                    source_kind='topup',
                    source_id=int(topup_id),
                    payload_json=payload,
                    now_ts=now_ts,
                    grace_until=int(now_ts) + 15,
                )
            return True

    def finalize_paid_topups_waiting_notice(self, *, owner_id: int, reason: str, now_ts: int) -> None:
        """Convert pending immediate payment notices to waiting owner/worker alerts when Boost cannot cover yet."""
        with self.db._write_transaction():
            cov = self.coverage_summary(network='mainnet')
            rows = self.conn.execute(
                '''SELECT i.event_key, i.source_id, i.payload_json, t.state, t.user_id, t.origin_workspace,
                          t.amount_k, t.paid_asset, t.paid_amount, t.external_invoice_id
                   FROM likes_outbox_intents i
                   JOIN likes_topups t ON t.id = i.source_id
                   WHERE i.kind='pending_paid_check' AND i.relayed_at IS NULL AND t.state='paid_waiting_coverage' ''',
            ).fetchall()
            for r in rows:
                tid = int(r['source_id'])
                self.conn.execute(
                    'UPDATE likes_outbox_intents SET relayed_at=? WHERE event_key=?',
                    (int(now_ts), r['event_key']),
                )
                payload = json.dumps({
                    'topup_id': tid,
                    'user_id': int(r['user_id']),
                    'amount_k': int(r['amount_k']),
                    'paid_asset': r['paid_asset'],
                    'paid_amount': r['paid_amount'],
                    'external_invoice_id': r['external_invoice_id'],
                    'free_coverage_k': cov['free_coverage_k'],
                    'pending_shortage_k': cov['pending_shortage_k'],
                    'reason': reason,
                }, ensure_ascii=False)
                owner_kind = 'owner_paid_unverified' if not cov['allocation_ready'] else 'owner_paid_waiting'
                self._insert_outbox_intent_locked(
                    event_key=f'topup_owner_wait:{tid}',
                    kind=owner_kind,
                    chat_id=int(owner_id),
                    origin_workspace='main',
                    source_kind='topup',
                    source_id=tid,
                    payload_json=payload,
                    now_ts=now_ts,
                )
                self._insert_outbox_intent_locked(
                    event_key=f'topup_user_wait:{tid}',
                    kind='user_paid_waiting',
                    chat_id=int(r['user_id']),
                    origin_workspace=r['origin_workspace'],
                    source_kind='topup',
                    source_id=tid,
                    payload_json=payload,
                    now_ts=now_ts,
                )

    def credit_covered_topups(self, snapshot: dict, *, owner_id: int, lease_owner: str, lease_epoch: int, now_ts: int) -> list[int]:
        """Credit oldest pending paid topups that fit free Boost reserve in a single immediate txn."""
        if not snapshot or snapshot.get('currency') != 'RUB' or type(snapshot.get('balance_k')) is not int:
            return []
        if int(now_ts) - int(snapshot.get('checked_at', 0)) > SNAPSHOT_FRESH_SECONDS:
            return []

        credited_ids: list[int] = []
        with self.db._write_transaction():
            self._assert_lease_locked(lease_owner, lease_epoch, now_ts)
            s = self.settings()
            if s['boost_cred_rev'] != snapshot.get('cred_rev'):
                raise LikesStoreError('Учётные данные Boost изменились во время зачисления.')
            if snapshot.get('epoch') != s['balance_epoch'] or s['balance_stale']:
                raise LikesStoreError('Снимок баланса Boost устарел.')

            # Only production (mainnet) wallets are credited by the mainnet RUB Boost reserve,
            # or allow explicit testnet only in isolated testnet wallet? Spec explicitly says:
            # "Testnet uses separate records and cannot credit production wallets."
            # Credit strictly network='mainnet' invoices here; testnet paid receipts stay isolated.
            effective_k = self._effective_provider_k_locked(
                int(snapshot['balance_k']), int(s['balance_epoch']), False
            )
            if effective_k is None:
                return []
            required_k = self.wallet_liability_k() + self.reserved_liability_k()
            free_k = max(0, effective_k - required_k)
            if free_k <= 0:
                return []

            candidates = self.conn.execute(
                '''SELECT * FROM likes_topups
                   WHERE state='paid_waiting_coverage' AND network='mainnet' AND amount_k <= ?
                   ORDER BY COALESCE(paid_at, created_at) ASC, id ASC
                   LIMIT 50''',
                (free_k,),
            ).fetchall()

            for row in candidates:
                tid = int(row['id'])
                amt_k = int(row['amount_k'])
                if amt_k > free_k:
                    continue
                res = self.conn.execute(
                    "UPDATE likes_topups SET state='credited', credited_at=? WHERE id=? AND state='paid_waiting_coverage' AND network='mainnet'",
                    (int(now_ts), tid),
                )
                if res.rowcount != 1:
                    continue
                applied = append_wallet_event_locked(
                    self.conn,
                    f'topup:{tid}',
                    int(row['user_id']),
                    amt_k,
                    'topup',
                    str(tid),
                    int(now_ts),
                )
                if not applied:
                    raise RuntimeError('Duplicate wallet credit for a pending invoice')
                free_k -= amt_k
                credited_ids.append(tid)

                pending_row = self.conn.execute(
                    "SELECT event_key FROM likes_outbox_intents WHERE event_key=? AND relayed_at IS NULL",
                    (f'topup_paid:{tid}',),
                ).fetchone()
                coalesced_immediate = pending_row is not None
                if coalesced_immediate:
                    self.conn.execute(
                        'UPDATE likes_outbox_intents SET relayed_at=? WHERE event_key=?',
                        (int(now_ts), pending_row['event_key']),
                    )
                new_wallet_k = self.wallet_balance_k(int(row['user_id']))
                payload = json.dumps({
                    'topup_id': tid,
                    'user_id': int(row['user_id']),
                    'amount_k': amt_k,
                    'wallet_balance_k': new_wallet_k,
                    'paid_asset': row['paid_asset'],
                    'paid_amount': row['paid_amount'],
                    'external_invoice_id': row['external_invoice_id'],
                    'free_after_k': free_k,
                    'origin_workspace': row['origin_workspace'],
                }, ensure_ascii=False)
                self._insert_outbox_intent_locked(
                    event_key=f'topup_user_credited:{tid}',
                    kind='user_paid_credited',
                    chat_id=int(row['user_id']),
                    origin_workspace=row['origin_workspace'],
                    source_kind='topup',
                    source_id=tid,
                    payload_json=payload,
                    now_ts=now_ts,
                )
                # Suppress duplicate owner notification if already notified of waiting vs combined immediate auto credit
                if coalesced_immediate or self.conn.execute(
                    'SELECT 1 FROM likes_outbox_intents WHERE event_key=?',
                    (f'topup_owner_wait:{tid}',),
                ).fetchone() is None:
                    self._insert_outbox_intent_locked(
                        event_key=f'topup_owner_credited:{tid}',
                        kind='owner_paid_auto',
                        chat_id=int(owner_id),
                        origin_workspace='main',
                        source_kind='topup',
                        source_id=tid,
                        payload_json=payload,
                        now_ts=now_ts,
                    )
        return credited_ids

    def mark_topup_external_refund(self, topup_id: int, *, actor_id: int, note: str, now_ts: int) -> dict:
        clean_note = (note or '').strip()
        if not clean_note:
            raise LikesStoreError('Укажи комментарий о внешнем возврате.')
        with self.db._write_transaction():
            res = self.conn.execute(
                '''UPDATE likes_topups
                   SET state='refunded_external', refunded_at=?, refund_actor_id=?, refund_note=?
                   WHERE id=? AND state IN ('paid_waiting_coverage', 'review')''',
                (int(now_ts), int(actor_id), clean_note[:240], int(topup_id)),
            )
            if res.rowcount != 1:
                raise LikesStoreError('Возврат можно зафиксировать только для ожидающего или спорного платежа.')
            return self.get_topup(topup_id)

    def mark_topup_checked(self, topup_id: int, *, next_check_at: int, now_ts: int) -> None:
        with self.db._write_transaction():
            self.conn.execute(
                'UPDATE likes_topups SET last_checked_at=?, next_check_at=?, check_attempts=check_attempts+1 WHERE id=?',
                (int(now_ts), int(next_check_at), int(topup_id)),
            )

    def list_topups(self, *, filter_key: str = 'waiting', user_id: int | None = None, limit: int = 10, offset: int = 0) -> tuple[list[dict], bool]:
        filters = {
            'waiting': "state='paid_waiting_coverage'",
            'credited': "state='credited'",
            'open': "state IN ('creating', 'open')",
            'review': "state IN ('creation_unknown', 'review', 'refunded_external')",
            'expired': "state IN ('expired', 'creation_failed')",
            'all': '1=1',
        }
        where = [filters.get(filter_key, '1=1')]
        params: list = []
        if user_id is not None:
            where.append('user_id=?')
            params.append(int(user_id))
        rows = self.conn.execute(
            f"SELECT * FROM likes_topups WHERE {' AND '.join(where)} ORDER BY id DESC LIMIT ? OFFSET ?",
            (*params, int(limit) + 1, int(offset)),
        ).fetchall()
        return [dict(r) for r in rows[:limit]], len(rows) > limit

    def recover_stale_creating_topups(
        self,
        now_ts: int,
        *,
        active_topup_ids: set[int] | None = None,
        min_age: int = 15,
        topup_id: int | None = None,
    ) -> list[dict]:
        """Move orphaned or overdue 'creating' topups into 'creation_unknown' for Crypto Pay reconciliation."""
        active_ids = set(active_topup_ids or ())
        recovered: list[dict] = []
        with self.db._write_transaction():
            sql = "SELECT * FROM likes_topups WHERE state='creating'"
            params: list = []
            if topup_id is not None:
                sql += ' AND id=?'
                params.append(int(topup_id))
            rows = self.conn.execute(sql, params).fetchall()
            for row in rows:
                tid = int(row['id'])
                if tid in active_ids:
                    continue
                due_at = int(row['next_check_at']) if row['next_check_at'] is not None else (int(row['created_at']) + int(min_age))
                is_stale = (
                    int(min_age) <= 0
                    or due_at <= int(now_ts)
                    or int(row['created_at']) <= int(now_ts) - int(min_age)
                )
                if not is_stale:
                    continue
                res = self.conn.execute(
                    '''UPDATE likes_topups
                       SET state='creation_unknown', review_reason=?, last_checked_at=?, next_check_at=?
                       WHERE id=? AND state='creating' ''',
                    ('Незавершённое создание счёта при перезапуске', int(now_ts), int(now_ts), tid),
                )
                if res.rowcount == 1:
                    updated = self.get_topup(tid)
                    if updated:
                        recovered.append(updated)
        return recovered

    def due_topups_for_poll(self, now_ts: int, *, limit: int = 40) -> list[dict]:
        rows = self.conn.execute(
            '''SELECT * FROM likes_topups
               WHERE (
                   state IN ('open', 'creation_unknown')
                   AND (next_check_at IS NULL OR next_check_at <= ?)
               ) OR (
                   state='creating'
                   AND COALESCE(next_check_at, created_at + 15) <= ?
               )
               ORDER BY COALESCE(next_check_at, created_at) ASC, id ASC
               LIMIT ?''',
            (int(now_ts), int(now_ts), int(limit)),
        ).fetchall()
        return [dict(r) for r in rows]

    def has_pending_topup_to_credit(self, *, network: str = 'mainnet') -> bool:
        return bool(
            self.conn.execute(
                "SELECT 1 FROM likes_topups WHERE state='paid_waiting_coverage' AND network=? LIMIT 1",
                (network,),
            ).fetchone()
        )

    # ---- Orders Lifecycle ----

    def get_order(self, order_id: int) -> dict | None:
        return self._row_dict(self.conn.execute('SELECT * FROM likes_orders WHERE id=?', (int(order_id),)).fetchone())

    def target_warnings_for_user(self, uid: int, canonical_video_id: str, normalized_username: str) -> dict:
        rows = self.conn.execute(
            '''SELECT id, state FROM likes_orders
               WHERE user_id=? AND canonical_video_id=? AND normalized_username=?
               ORDER BY id DESC LIMIT 5''',
            (int(uid), canonical_video_id, normalized_username),
        ).fetchall()
        ambiguous = [int(r['id']) for r in rows if r['state'] in AMBIGUOUS_ORDER_STATES]
        in_flight = [int(r['id']) for r in rows if r['state'] in NONTERMINAL_ORDER_STATES and r['state'] not in AMBIGUOUS_ORDER_STATES]
        return {
            'ambiguous_ids': ambiguous,
            'in_flight_ids': in_flight,
            'has_previous': bool(rows),
        }

    def create_order_reservation(
        self,
        *,
        uid: int,
        origin_workspace: str,
        confirm_nonce: str,
        video_url: str,
        canonical_video_id: str,
        normalized_username: str,
        display_username: str,
        quantity: int,
        expected_quote_revision: int,
        expected_rate_k: int,
        expected_total_k: int,
        expected_service_id: int,
        now_ts: int,
    ) -> tuple[dict, bool]:
        with self.db._write_transaction():
            existing = self.conn.execute(
                'SELECT * FROM likes_orders WHERE confirm_nonce=?',
                (confirm_nonce,),
            ).fetchone()
            if existing is not None:
                if int(existing['user_id']) != int(uid):
                    raise LikesStoreError('Чужой токен подтверждения заказа.')
                return dict(existing), False

            amb = self.conn.execute(
                '''SELECT id FROM likes_orders
                   WHERE user_id=? AND canonical_video_id=? AND normalized_username=?
                     AND state IN ('submitting', 'submission_unknown')
                   LIMIT 1''',
                (int(uid), canonical_video_id, normalized_username),
            ).fetchone()
            if amb is not None:
                raise DuplicateUnknownTargetError(int(amb['id']))

            s = self.settings()
            if not s['enabled']:
                raise LikesStoreError('Приём новых заказов Proxima Likes сейчас приостановлен.')
            if not s['boost_cred_rev'] or not s['catalog_valid'] or not s['catalog_supplier_rate_k']:
                raise LikesStoreError('Раздел Proxima Likes временно недоступен. Попробуй позже.')
            min_qty = int(s['catalog_min_qty'])
            max_qty = int(s['catalog_max_qty'])
            if not min_qty <= int(quantity) <= max_qty:
                raise QuoteChangedError(f'Допустимое количество изменилось: от {min_qty} до {max_qty}.')
            retail_rate_k = int(s['retail_rate_k'])
            supplier_rate_k = int(s['catalog_supplier_rate_k'])
            service_id = int(s['service_id'])
            total_k = price_k(retail_rate_k, int(quantity))
            if (
                int(s['quote_revision']) != int(expected_quote_revision)
                or retail_rate_k != int(expected_rate_k)
                or total_k != int(expected_total_k)
                or service_id != int(expected_service_id)
            ):
                raise QuoteChangedError('Условия или стоимость заказа обновились. Проверь новый расчёт.')
            if total_k < 1 or price_k(retail_rate_k, min_qty) < 1:
                raise LikesStoreError('Тариф некорректен для оформления заказа.')
            if self.margin_requires_ack(s):
                raise LikesStoreError('Оформление Proxima Likes временно на технической проверке.')

            boost_meta = self.credential_meta(int(s['boost_cred_rev']))
            if not boost_meta:
                raise LikesStoreError('Раздел Proxima Likes временно недоступен.')
            est_cost_k = price_k(supplier_rate_k, int(quantity))
            cur = self.conn.execute(
                '''INSERT INTO likes_orders (
                       user_id, origin_workspace, confirm_nonce, canonical_video_id, video_url,
                       normalized_username, display_username, quantity, retail_rate_k, total_k,
                       supplier_rate_k, estimated_supplier_cost_k, supplier_currency,
                       service_id, supplier_account, boost_cred_rev, state, created_at
                   ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?, 'RUB', ?, ?, ?, 'reserved', ?)''',
                (
                    int(uid), origin_workspace, confirm_nonce, canonical_video_id, video_url,
                    normalized_username, display_username, int(quantity), retail_rate_k, total_k,
                    supplier_rate_k, est_cost_k, service_id, boost_meta['account_scope'],
                    int(s['boost_cred_rev']), int(now_ts),
                ),
            )
            order_id = int(cur.lastrowid)
            append_wallet_event_locked(
                self.conn,
                f'hold:{order_id}',
                int(uid),
                -total_k,
                'hold',
                str(order_id),
                int(now_ts),
            )
            self.conn.execute(
                'DELETE FROM likes_form WHERE user_id=? AND origin_workspace=?',
                (int(uid), origin_workspace),
            )
            return self.get_order(order_id), True

    def cancel_queued_order(self, order_id: int, *, uid: int | None = None, actor_id: int, reason: str, now_ts: int) -> dict:
        """Cancel an order BEFORE it reaches 'submitting', releasing its full hold once."""
        with self.db._write_transaction():
            order = self.get_order(order_id)
            if not order:
                raise LikesStoreError('Заказ не найден.')
            if uid is not None and int(order['user_id']) != int(uid):
                raise LikesStoreError('Заказ не найден.')
            res = self.conn.execute(
                '''UPDATE likes_orders
                   SET state='canceled', settled_at=?, retained_k=0, refunded_k=total_k,
                       delivered=0, delivered_provenance='unknown',
                       settled_by=?, settle_note=?, last_error=?
                   WHERE id=? AND state IN ('reserved', 'waiting_supplier_balance')''',
                (int(now_ts), int(actor_id), reason[:240], reason[:240], int(order_id)),
            )
            if res.rowcount != 1:
                raise LikesStoreError('Отменить можно только заказ в очереди, пока он ещё не взят в работу.')
            append_wallet_event_locked(
                self.conn,
                f'release:{order_id}',
                int(order['user_id']),
                int(order['total_k']),
                'release',
                str(order_id),
                int(now_ts),
                actor_id=int(actor_id),
                reason=reason,
            )
            return self.get_order(order_id)

    def claim_order_for_dispatch(
        self,
        order_id: int,
        snapshot: dict,
        *,
        owner_id: int,
        lease_owner: str,
        lease_epoch: int,
        now_ts: int,
    ) -> dict | None:
        """Claim a queued order into 'submitting' under the fenced cash lane if supplier balance covers it."""
        if not snapshot or snapshot.get('currency') != 'RUB' or type(snapshot.get('balance_k')) is not int:
            return None
        if int(now_ts) - int(snapshot.get('checked_at', 0)) > SNAPSHOT_FRESH_SECONDS:
            return None
        with self.db._write_transaction():
            self._assert_lease_locked(lease_owner, lease_epoch, now_ts)
            s = self.settings()
            order = self.get_order(order_id)
            if not order or order['state'] not in ('reserved', 'waiting_supplier_balance'):
                return None
            boost_meta = self.credential_meta(s['boost_cred_rev'])
            if not boost_meta or order['supplier_account'] != boost_meta['account_scope']:
                self._mark_order_waiting_locked(
                    order_id, 'Аккаунт Boost изменился', owner_id=owner_id,
                    shortage_k=0, now_ts=now_ts, notify=False,
                )
                return None
            if snapshot.get('cred_rev') != int(s['boost_cred_rev']) or snapshot.get('epoch') != int(s['balance_epoch']):
                return None
            if not s['catalog_valid'] or self.margin_requires_ack(s):
                reason = 'Требуется проверка каталога и маржи'
                prev_err = order['last_error'] or ''
                self._mark_order_waiting_locked(
                    order_id, reason, owner_id=owner_id,
                    shortage_k=0, now_ts=now_ts, notify=False,
                )
                if prev_err != reason:
                    self._queue_owner_order_review_locked(order_id, reason, owner_id=owner_id, now_ts=now_ts)
                return None
            qty = int(order['quantity'])
            if not int(s['catalog_min_qty']) <= qty <= int(s['catalog_max_qty']):
                reason = f'Количество ({qty}) вне лимитов Boost ({s["catalog_min_qty"]}–{s["catalog_max_qty"]})'
                prev_err = order['last_error'] or ''
                self._mark_order_waiting_locked(
                    order_id, reason, owner_id=owner_id,
                    shortage_k=0, now_ts=now_ts, notify=False,
                )
                if prev_err != reason[:240]:
                    self._queue_owner_order_review_locked(order_id, reason, owner_id=owner_id, now_ts=now_ts)
                return None
            amb = self.conn.execute(
                '''SELECT id FROM likes_orders
                   WHERE user_id=? AND canonical_video_id=? AND normalized_username=?
                     AND state IN ('submitting', 'submission_unknown') AND id != ?
                   LIMIT 1''',
                (int(order['user_id']), order['canonical_video_id'], order['normalized_username'], int(order_id)),
            ).fetchone()
            if amb is not None:
                self._mark_order_waiting_locked(
                    order_id, 'Ожидается сверка предыдущей отправки', owner_id=owner_id,
                    shortage_k=0, now_ts=now_ts, notify=False,
                )
                return None

            sup_rate_live = int(s['catalog_supplier_rate_k'] or order['supplier_rate_k'] or 0)
            live_cost_k = price_k(sup_rate_live, qty)
            if live_cost_k > int(order['total_k']) and not (
                s['margin_ack_retail_k'] == order['retail_rate_k'] and s['margin_ack_supplier_k'] == sup_rate_live
            ):
                reason = 'Требуется подтверждение новой себестоимости Boost'
                prev_err = order['last_error'] or ''
                self._mark_order_waiting_locked(
                    order_id, reason, owner_id=owner_id,
                    shortage_k=0, now_ts=now_ts, notify=False,
                )
                if prev_err != reason:
                    self._queue_owner_order_review_locked(order_id, reason, owner_id=owner_id, now_ts=now_ts)
                return None
            needed_cost_k = max(int(order['estimated_supplier_cost_k']), live_cost_k)
            effective_for_dispatch = self._effective_provider_k_locked(
                int(snapshot['balance_k']), int(s['balance_epoch']), False
            )
            if effective_for_dispatch is None:
                self._mark_order_waiting_locked(
                    order_id, 'Резерв Boost требует сверки', owner_id=owner_id,
                    shortage_k=0, now_ts=now_ts, notify=False,
                )
                return None
            if effective_for_dispatch < needed_cost_k:
                shortage_k = max(0, self.wallet_liability_k() + self.reserved_liability_k() - effective_for_dispatch)
                self._mark_order_waiting_locked(
                    order_id,
                    'Недостаточно баланса на Boost',
                    owner_id=owner_id,
                    shortage_k=shortage_k or (needed_cost_k - max(0, effective_for_dispatch)),
                    now_ts=now_ts,
                    notify=True,
                )
                return None

            attempt_nonce = token_hex(8)
            new_epoch = int(s['balance_epoch']) + 1
            res = self.conn.execute(
                '''UPDATE likes_orders
                   SET state='submitting', boost_cred_rev=?, attempt_nonce=?, snapshot_epoch=?, started_at=?,
                       estimated_supplier_cost_k=?, next_check_at=NULL, last_error=''
                   WHERE id=? AND state IN ('reserved', 'waiting_supplier_balance') AND external_id IS NULL''',
                (int(s['boost_cred_rev']), attempt_nonce, new_epoch, int(now_ts), needed_cost_k, int(order_id)),
            )
            if res.rowcount != 1:
                return None
            self.conn.execute(
                'UPDATE likes_settings SET balance_epoch=?, balance_stale=1, updated_at=? WHERE id=1',
                (new_epoch, int(now_ts)),
            )
            return self.get_order(order_id)

    def _mark_order_waiting_locked(
        self, order_id: int, reason: str, *, owner_id: int, shortage_k: int, now_ts: int, notify: bool
    ) -> None:
        self.conn.execute(
            '''UPDATE likes_orders
               SET state='waiting_supplier_balance', last_error=?, next_check_at=?
               WHERE id=? AND state IN ('reserved', 'waiting_supplier_balance')''',
            ((reason or '')[:240], int(now_ts) + 30, int(order_id)),
        )
        if notify and shortage_k > 0:
            self.maybe_insert_shortfall_alert_locked(owner_id=owner_id, shortage_k=shortage_k, now_ts=now_ts)

    def maybe_insert_shortfall_alert_locked(self, *, owner_id: int, shortage_k: int, now_ts: int) -> None:
        s = self.settings()
        last_at = int(s['last_shortfall_alert_at'] or 0)
        last_k = s['last_shortfall_alert_k']
        if shortage_k <= 0:
            return
        if last_k is not None and abs(int(last_k) - shortage_k) == 0 and int(now_ts) - last_at < 3600:
            return
        cov = self.coverage_summary(network='mainnet')
        self.conn.execute(
            'UPDATE likes_settings SET last_shortfall_alert_k=?, last_shortfall_alert_at=? WHERE id=1',
            (int(shortage_k), int(now_ts)),
        )
        payload = json.dumps({
            'shortage_k': int(shortage_k),
            'pending_topups_k': cov['pending_topups_k'],
            'pending_shortage_k': cov['pending_shortage_k'],
        }, ensure_ascii=False)
        bucket = int(now_ts) // 3600
        self._insert_outbox_intent_locked(
            event_key=f'shortfall:{bucket}:{shortage_k}',
            kind='owner_reserve_shortfall',
            chat_id=int(owner_id),
            origin_workspace='main',
            source_kind='shortfall',
            source_id=0,
            payload_json=payload,
            now_ts=now_ts,
        )

    def bind_receipt_once(
        self,
        order_id: int,
        external_id: int,
        *,
        attempt_nonce: str | None = None,
        metadata_json: str = '',
        charge_k: int | None = None,
        note: str = '',
        now_ts: int,
    ) -> dict:
        with self.db._write_transaction():
            order = self.get_order(order_id)
            if not order:
                raise LikesStoreError('Заказ не найден.')
            if order['external_id'] is not None:
                if int(order['external_id']) == int(external_id):
                    return order
                raise LikesStoreError('У заказа уже привязан другой внешний ID.')
            if order['state'] not in ('submitting', 'submission_unknown'):
                raise LikesStoreError('Привязка ID допустима только для отправляемого или неизвестного заказа.')
            if attempt_nonce is not None and order['state'] == 'submitting' and order['attempt_nonce'] != attempt_nonce:
                raise LikesStoreError('Истекшая попытка отправки не может обновить заказ.')
            dup = self.conn.execute(
                'SELECT id FROM likes_orders WHERE supplier_account=? AND external_id=? AND id != ?',
                (order['supplier_account'], int(external_id), int(order_id)),
            ).fetchone()
            if dup is not None:
                raise LikesStoreError(f'Внешний заказ №{external_id} уже привязан к заказу №{dup["id"]}.')
            obs_meta = self._order_observation_meta(
                order,
                provider_status='accepted',
                charge_k=charge_k,
                delivered=None,
                delivered_provenance='unknown',
                now_ts=now_ts,
            )
            res = self.conn.execute(
                '''UPDATE likes_orders
                   SET state='accepted', external_id=?, last_provider_json=?,
                       charge_k=?, max_charge_k=?, charge_history_json=?,
                       next_check_at=?, last_error='',
                       settle_note=CASE WHEN ?!='' THEN ? ELSE settle_note END
                   WHERE id=? AND state IN ('submitting', 'submission_unknown') AND external_id IS NULL''',
                (
                    int(external_id), metadata_json,
                    obs_meta['preserved_charge_k'], obs_meta['new_max_charge_k'], obs_meta['history_json'],
                    int(now_ts) + 15, note.strip()[:240], note.strip()[:240], int(order_id),
                ),
            )
            if res.rowcount != 1:
                raise LikesStoreError('Не удалось привязать внешний ID.')
            return self.get_order(order_id)

    def release_rejected_order_once(
        self,
        order_id: int,
        reason: str,
        *,
        owner_id: int,
        actor_id: int | None = None,
        now_ts: int,
        from_states: tuple[str, ...] = ('submitting',),
    ) -> dict:
        with self.db._write_transaction():
            order = self.get_order(order_id)
            if not order:
                raise LikesStoreError('Заказ не найден.')
            if order['state'] in TERMINAL_ORDER_STATES:
                return order
            if order['state'] not in from_states:
                raise LikesStoreError('Нельзя отклонить заказ в текущем статусе.')
            if order['external_id'] is not None:
                raise LikesStoreError('Заказ с внешним ID требует проверки, а не слепого возврата.')
            placeholders = ','.join('?' for _ in from_states)
            res = self.conn.execute(
                f'''UPDATE likes_orders
                    SET state='rejected', settled_at=?, retained_k=0, refunded_k=total_k,
                        delivered=0, delivered_provenance='unknown',
                        last_error=?, settled_by=?, settle_note=?
                    WHERE id=? AND external_id IS NULL AND state IN ({placeholders})''',
                (
                    int(now_ts),
                    (reason or '')[:240],
                    actor_id,
                    (reason or '')[:240],
                    int(order_id),
                    *from_states,
                ),
            )
            if res.rowcount != 1:
                return self.get_order(order_id)
            append_wallet_event_locked(
                self.conn,
                f'release:{order_id}',
                int(order['user_id']),
                int(order['total_k']),
                'release',
                str(order_id),
                int(now_ts),
                actor_id=actor_id,
                reason=reason,
            )
            self._queue_user_order_result_locked(order_id, 'rejected', now_ts=now_ts)
            return self.get_order(order_id)

    def mark_submission_unknown(
        self,
        order_id: int,
        reason: str,
        *,
        owner_id: int,
        now_ts: int,
    ) -> dict:
        with self.db._write_transaction():
            order = self.get_order(order_id)
            if not order:
                raise LikesStoreError('Заказ не найден.')
            if order['state'] != 'submitting' or order['external_id'] is not None:
                return order
            res = self.conn.execute(
                '''UPDATE likes_orders
                   SET state='submission_unknown', review_reason=?, last_error=?
                   WHERE id=? AND state='submitting' AND external_id IS NULL''',
                ((reason or 'Неподтверждённый ответ поставщика')[:240], (reason or '')[:240], int(order_id)),
            )
            if res.rowcount == 1:
                self._queue_owner_order_review_locked(order_id, reason or 'Требуется сверка отправки', owner_id=owner_id, now_ts=now_ts)
            return self.get_order(order_id)

    def recover_stale_submitting_orders(self, *, active_order_ids: set[int], owner_id: int, now_ts: int, min_age: int = 0) -> int:
        cutoff = int(now_ts) - int(min_age)
        rows = self.conn.execute(
            "SELECT id, started_at FROM likes_orders WHERE state='submitting'",
        ).fetchall()
        recovered = 0
        for row in rows:
            oid = int(row['id'])
            if oid in active_order_ids:
                continue
            if min_age and int(row['started_at'] or 0) > cutoff:
                continue
            self.mark_submission_unknown(oid, 'Незавершённая отправка при перезапуске', owner_id=owner_id, now_ts=now_ts)
            recovered += 1
        return recovered

    @staticmethod
    def _order_observation_meta(
        order: dict,
        *,
        provider_status: str,
        charge_k: int | None,
        delivered: int | None,
        delivered_provenance: str,
        now_ts: int,
    ) -> dict:
        try:
            raw_hist = json.loads(order.get('charge_history_json') or '[]')
            history = [e for e in raw_hist if isinstance(e, dict)] if isinstance(raw_hist, list) else []
        except (TypeError, ValueError):
            history = []

        charge_priors: list[int] = []
        if order.get('charge_k') is not None:
            charge_priors.append(int(order['charge_k']))
        if order.get('max_charge_k') is not None:
            charge_priors.append(int(order['max_charge_k']))
        for item in history:
            if item.get('charge_k') is not None:
                charge_priors.append(int(item['charge_k']))
        prior_max_charge_k = max(charge_priors) if charge_priors else 0

        deliv_priors: list[int] = []
        if order.get('max_delivered') is not None:
            deliv_priors.append(int(order['max_delivered']))
        if order.get('delivered_provenance') == 'reported' and order.get('delivered') is not None:
            deliv_priors.append(int(order['delivered']))
        for item in history:
            if item.get('delivered') is not None:
                deliv_priors.append(int(item['delivered']))
        prior_max_delivered = max(deliv_priors) if deliv_priors else 0

        rep_deliv = int(delivered) if (delivered is not None and delivered_provenance == 'reported') else None
        cur_charge = int(charge_k) if charge_k is not None else None
        if cur_charge is not None or rep_deliv is not None or provider_status in ('canceled', 'refunded', 'partial', 'error', 'completed'):
            entry = {
                'ts': int(now_ts),
                'status': str(provider_status),
                'charge_k': cur_charge,
                'delivered': rep_deliv,
            }
            last = history[-1] if history else None
            if not (
                last
                and last.get('status') == entry['status']
                and last.get('charge_k') == entry['charge_k']
                and last.get('delivered') == entry['delivered']
            ):
                history.append(entry)
                if len(history) > 30:
                    history = history[-30:]

        all_charges = list(charge_priors)
        if cur_charge is not None:
            all_charges.append(cur_charge)
        new_max_charge_k = max(all_charges) if all_charges else None

        all_delivs = list(deliv_priors)
        if rep_deliv is not None:
            all_delivs.append(rep_deliv)
        new_max_delivered = max(all_delivs) if all_delivs else None

        existing_charge = int(order['charge_k']) if order.get('charge_k') is not None else None
        if cur_charge is None:
            preserved_charge_k = existing_charge
        elif (existing_charge is not None and existing_charge > 0 and cur_charge == 0) or (
            prior_max_charge_k > 0 and cur_charge == 0 and provider_status in ('canceled', 'refunded', 'error')
        ):
            preserved_charge_k = max(existing_charge or 0, prior_max_charge_k)
        else:
            preserved_charge_k = cur_charge

        return {
            'history_json': json.dumps(history, ensure_ascii=False),
            'prior_max_charge_k': prior_max_charge_k,
            'prior_max_delivered': prior_max_delivered,
            'new_max_charge_k': new_max_charge_k,
            'new_max_delivered': new_max_delivered,
            'preserved_charge_k': preserved_charge_k,
        }

    def apply_status_observation(
        self,
        order_id: int,
        *,
        provider_status: str,
        raw_json: str,
        charge_k: int | None,
        delivered: int | None,
        delivered_provenance: str,
        owner_id: int,
        now_ts: int,
    ) -> dict:
        """Apply validated Boost status payload; terminal states cannot reopen or double-settle."""
        with self.db._write_transaction():
            order = self.get_order(order_id)
            if not order:
                raise LikesStoreError('Заказ не найден.')
            if order['state'] in TERMINAL_ORDER_STATES or order['external_id'] is None:
                return order

            obs_meta = self._order_observation_meta(
                order,
                provider_status=provider_status,
                charge_k=charge_k,
                delivered=delivered,
                delivered_provenance=delivered_provenance,
                now_ts=now_ts,
            )
            preserved_charge_k = obs_meta['preserved_charge_k']
            hist_json = obs_meta['history_json']
            new_max_charge_k = obs_meta['new_max_charge_k']
            new_max_deliv = obs_meta['new_max_delivered']

            if provider_status in ('accepted', 'pending', 'awaiting'):
                new_state = 'review' if order['state'] == 'review' else ('accepted' if order['state'] == 'accepted' else order['state'])
                delay = 120 if new_state == 'review' else 30
                self.conn.execute(
                    '''UPDATE likes_orders
                       SET state=?, last_provider_json=?, last_checked_at=?,
                           next_check_at=?, check_attempts=check_attempts+1,
                           charge_k=?, max_charge_k=?, max_delivered=?, charge_history_json=?
                       WHERE id=? AND state IN ('accepted', 'running', 'review')''',
                    (
                        new_state, raw_json, int(now_ts), int(now_ts) + delay,
                        preserved_charge_k, new_max_charge_k, new_max_deliv, hist_json, int(order_id),
                    ),
                )
                return self.get_order(order_id)

            if provider_status in ('running', 'in_progress', 'processing'):
                new_state = 'review' if order['state'] == 'review' else 'running'
                delay = 120 if new_state == 'review' else 30
                self.conn.execute(
                    '''UPDATE likes_orders
                       SET state=?, last_provider_json=?, last_checked_at=?,
                           next_check_at=?, check_attempts=check_attempts+1,
                           charge_k=?, max_charge_k=?, max_delivered=?, charge_history_json=?
                       WHERE id=? AND state IN ('accepted', 'running', 'review')''',
                    (
                        new_state, raw_json, int(now_ts), int(now_ts) + delay,
                        preserved_charge_k, new_max_charge_k, new_max_deliv, hist_json, int(order_id),
                    ),
                )
                return self.get_order(order_id)

            if provider_status == 'completed':
                qty = int(order['quantity'])
                total_k = int(order['total_k'])
                final_deliv = delivered if (delivered is not None and delivered_provenance == 'reported') else qty
                final_prov = 'reported' if (delivered is not None and delivered_provenance == 'reported') else 'status_estimate'
                prev_state = order['state']
                if charge_k is not None and charge_k > total_k:
                    # Anomalous supplier charge exceeding retail revenue -> flag review
                    res = self.conn.execute(
                        '''UPDATE likes_orders
                           SET state='review', review_reason='Фактическая стоимость Boost превышает цену заказа',
                               last_provider_json=?, last_checked_at=?, next_check_at=?, check_attempts=check_attempts+1,
                               charge_k=?, max_charge_k=?, max_delivered=?, charge_history_json=?,
                               delivered=?, delivered_provenance=?
                           WHERE id=? AND state IN ('accepted', 'running', 'review')''',
                        (
                            raw_json, int(now_ts), int(now_ts) + 120,
                            preserved_charge_k, new_max_charge_k, new_max_deliv, hist_json,
                            final_deliv, final_prov, int(order_id),
                        ),
                    )
                    if res.rowcount == 1 and prev_state != 'review':
                        self._queue_owner_order_review_locked(order_id, 'Превышение себестоимости Boost', owner_id=owner_id, now_ts=now_ts)
                    return self.get_order(order_id)

                res = self.conn.execute(
                    '''UPDATE likes_orders
                       SET state='completed', settled_at=?, retained_k=?, refunded_k=0,
                           delivered=?, delivered_provenance=?,
                           charge_k=?, max_charge_k=?, max_delivered=?, charge_history_json=?,
                           disputed_cancel=0,
                           last_provider_json=?, last_checked_at=?, check_attempts=check_attempts+1,
                           review_reason='', last_error=''
                       WHERE id=? AND state IN ('accepted', 'running', 'review')''',
                    (
                        int(now_ts), total_k, final_deliv, final_prov,
                        preserved_charge_k, new_max_charge_k, new_max_deliv, hist_json,
                        raw_json, int(now_ts), int(order_id),
                    ),
                )
                if res.rowcount == 1:
                    self._queue_user_order_result_locked(order_id, 'completed', now_ts=now_ts)
                return self.get_order(order_id)

            if provider_status == 'partial':
                qty = int(order['quantity'])
                if delivered is not None and delivered_provenance == 'reported' and 0 <= delivered <= qty:
                    total_k = int(order['total_k'])
                    if delivered == 0:
                        retained_k = 0
                    elif delivered == qty:
                        retained_k = total_k
                    else:
                        retained_k = min(total_k, price_k(int(order['retail_rate_k']), int(delivered)))
                    refunded_k = total_k - retained_k
                    res = self.conn.execute(
                        '''UPDATE likes_orders
                           SET state='partial_settled', settled_at=?, retained_k=?, refunded_k=?,
                               delivered=?, delivered_provenance='reported',
                               charge_k=?, max_charge_k=?, max_delivered=?, charge_history_json=?,
                               disputed_cancel=0,
                               last_provider_json=?,
                               last_checked_at=?, check_attempts=check_attempts+1, review_reason='', last_error=''
                           WHERE id=? AND state IN ('accepted', 'running', 'review')''',
                        (
                            int(now_ts), retained_k, refunded_k, int(delivered),
                            preserved_charge_k, new_max_charge_k, new_max_deliv, hist_json,
                            raw_json, int(now_ts), int(order_id),
                        ),
                    )
                    if res.rowcount == 1:
                        if refunded_k > 0:
                            append_wallet_event_locked(
                                self.conn,
                                f'release:{order_id}',
                                int(order['user_id']),
                                refunded_k,
                                'release',
                                str(order_id),
                                int(now_ts),
                                reason=f'Частичное выполнение ({delivered}/{qty})',
                            )
                        self._queue_user_order_result_locked(order_id, 'partial_settled', now_ts=now_ts)
                    return self.get_order(order_id)

                # Disputed or missing delivered count -> enter review, keeping hold
                prev_state = order['state']
                res = self.conn.execute(
                    '''UPDATE likes_orders
                       SET state='review', review_reason='Частичный статус без подтверждённого остатка',
                           last_provider_json=?, last_checked_at=?, next_check_at=?, check_attempts=check_attempts+1,
                           charge_k=?, max_charge_k=?, max_delivered=?, charge_history_json=?
                       WHERE id=? AND state IN ('accepted', 'running', 'review')''',
                    (
                        raw_json, int(now_ts), int(now_ts) + 120,
                        preserved_charge_k, new_max_charge_k, new_max_deliv, hist_json, int(order_id),
                    ),
                )
                if res.rowcount == 1 and prev_state != 'review':
                    self._queue_owner_order_review_locked(order_id, 'Частичное выполнение без количества', owner_id=owner_id, now_ts=now_ts)
                return self.get_order(order_id)

            if provider_status in ('canceled', 'refunded'):
                prior_max_charge_k = obs_meta['prior_max_charge_k']
                prior_max_delivered = obs_meta['prior_max_delivered']
                was_disputed = bool(order.get('disputed_cancel'))
                has_charge = (charge_k is not None and int(charge_k) > 0) or prior_max_charge_k > 0
                has_delivery = (delivered is not None and int(delivered) > 0) or prior_max_delivered > 0
                confirmed_zero_charge = (
                    (charge_k is not None and int(charge_k) == 0)
                    and prior_max_charge_k == 0
                    and prior_max_delivered == 0
                    and not was_disputed
                )
                if has_charge or has_delivery or not confirmed_zero_charge:
                    if charge_k is not None and int(charge_k) == 0 and prior_max_charge_k > 0:
                        rev_reason = f'Спорная отмена: ранее списание {rub_display(prior_max_charge_k)}, в отмене 0,00 ₽'
                    elif was_disputed:
                        rev_reason = 'Спорная отмена требует подтверждения владельца'
                    elif has_charge or has_delivery:
                        rev_reason = 'Отмена с ненулевым списанием или доставкой'
                    else:
                        rev_reason = 'Отмена без подтверждённого нулевого списания'
                    prev_state = order['state']
                    res = self.conn.execute(
                        '''UPDATE likes_orders
                           SET state='review', review_reason=?, disputed_cancel=1,
                               last_provider_json=?, last_checked_at=?, next_check_at=?, check_attempts=check_attempts+1,
                               charge_k=?, max_charge_k=?, max_delivered=?, charge_history_json=?
                           WHERE id=? AND state IN ('accepted', 'running', 'review')''',
                        (
                            rev_reason[:240], raw_json, int(now_ts), int(now_ts) + 120,
                            preserved_charge_k, new_max_charge_k, new_max_deliv, hist_json, int(order_id),
                        ),
                    )
                    if res.rowcount == 1 and prev_state != 'review':
                        self._queue_owner_order_review_locked(order_id, 'Спорная или неполная отмена у поставщика', owner_id=owner_id, now_ts=now_ts)
                    return self.get_order(order_id)

                zero_confirmed_deliv = delivered == 0 and delivered_provenance == 'reported'
                final_prov = 'reported' if zero_confirmed_deliv else 'unknown'
                final_deliv = 0 if zero_confirmed_deliv else None
                res = self.conn.execute(
                    '''UPDATE likes_orders
                       SET state='canceled', settled_at=?, retained_k=0, refunded_k=total_k,
                           delivered=?, delivered_provenance=?,
                           charge_k=?, max_charge_k=?, max_delivered=?, charge_history_json=?,
                           last_provider_json=?,
                           last_checked_at=?, check_attempts=check_attempts+1, review_reason='', last_error=''
                       WHERE id=? AND state IN ('accepted', 'running', 'review')''',
                    (
                        int(now_ts), final_deliv, final_prov,
                        preserved_charge_k, new_max_charge_k, new_max_deliv, hist_json,
                        raw_json, int(now_ts), int(order_id),
                    ),
                )
                if res.rowcount == 1:
                    append_wallet_event_locked(
                        self.conn,
                        f'release:{order_id}',
                        int(order['user_id']),
                        int(order['total_k']),
                        'release',
                        str(order_id),
                        int(now_ts),
                        reason='Отмена заказа · полный возврат',
                    )
                    self._queue_user_order_result_locked(order_id, 'canceled', now_ts=now_ts)
                return self.get_order(order_id)

            if provider_status == 'error':
                prev_state = order['state']
                res = self.conn.execute(
                    '''UPDATE likes_orders
                       SET state='review', review_reason='Ошибка выполнения по статусу API',
                           last_provider_json=?, last_checked_at=?, next_check_at=?, check_attempts=check_attempts+1,
                           charge_k=?, max_charge_k=?, max_delivered=?, charge_history_json=?
                       WHERE id=? AND state IN ('accepted', 'running', 'review')''',
                    (
                        raw_json, int(now_ts), int(now_ts) + 120,
                        preserved_charge_k, new_max_charge_k, new_max_deliv, hist_json, int(order_id),
                    ),
                )
                if res.rowcount == 1 and prev_state != 'review':
                    self._queue_owner_order_review_locked(order_id, 'Ошибка выполнения (Error/Failed)', owner_id=owner_id, now_ts=now_ts)
                return self.get_order(order_id)

            # Unmapped provider status -> keep prior state or send to review
            prev_state = order['state']
            res = self.conn.execute(
                '''UPDATE likes_orders
                   SET state='review', review_reason=?, last_provider_json=?, last_checked_at=?, next_check_at=?, check_attempts=check_attempts+1,
                       charge_k=?, max_charge_k=?, max_delivered=?, charge_history_json=?
                   WHERE id=? AND state IN ('accepted', 'running', 'review')''',
                (
                    f'Неизвестный статус API: {provider_status}'[:240], raw_json, int(now_ts), int(now_ts) + 120,
                    preserved_charge_k, new_max_charge_k, new_max_deliv, hist_json, int(order_id),
                ),
            )
            if res.rowcount == 1 and prev_state != 'review':
                self._queue_owner_order_review_locked(order_id, f'Статус {provider_status}', owner_id=owner_id, now_ts=now_ts)
            return self.get_order(order_id)

    def resolve_order_review(
        self,
        order_id: int,
        *,
        outcome: str,
        retained_k: int,
        delivered: int | None,
        actual_charge_k: int | None,
        actor_id: int,
        note: str,
        now_ts: int,
    ) -> dict:
        """Explicit audited owner resolution of a 'review' or 'accepted'/'running' disputed order."""
        clean_note = (note or '').strip()
        if not clean_note:
            raise LikesStoreError('Для финансового решения нужен комментарий аудита.')
        with self.db._write_transaction():
            order = self.get_order(order_id)
            if not order:
                raise LikesStoreError('Заказ не найден.')
            if order['state'] in TERMINAL_ORDER_STATES:
                raise LikesStoreError('Заказ уже закрыт.')
            total_k = int(order['total_k'])
            if outcome == 'complete':
                retained_k = total_k
                new_state = 'completed'
            elif outcome == 'cancel':
                retained_k = 0
                new_state = 'canceled'
            elif outcome == 'partial':
                if type(retained_k) is not int or not 0 <= retained_k <= total_k:
                    raise LikesStoreError('Удержанная сумма вне допустимых границ заказа.')
                new_state = 'partial_settled'
            else:
                raise ValueError('Invalid review outcome')

            refunded_k = total_k - retained_k
            prov = 'owner_verified' if delivered is not None else order['delivered_provenance']
            if outcome == 'cancel' and delivered is None:
                delivered = 0
            resolved_charge = actual_charge_k if actual_charge_k is not None else order['charge_k']
            new_max_charge = (
                max(int(order['max_charge_k'] or 0), int(resolved_charge))
                if resolved_charge is not None
                else order.get('max_charge_k')
            )
            res = self.conn.execute(
                '''UPDATE likes_orders
                   SET state=?, settled_at=?, retained_k=?, refunded_k=?,
                       delivered=?, delivered_provenance=?,
                       charge_k=?, max_charge_k=?, disputed_cancel=0,
                       settled_by=?, settle_note=?, review_reason=''
                   WHERE id=? AND state IN ('accepted', 'running', 'review', 'submission_unknown')''',
                (
                    new_state, int(now_ts), retained_k, refunded_k,
                    delivered, prov, resolved_charge, new_max_charge, int(actor_id), clean_note[:240], int(order_id),
                ),
            )
            if res.rowcount != 1:
                raise LikesStoreError('Заказ нельзя закрыть в текущем статусе.')
            if refunded_k > 0:
                append_wallet_event_locked(
                    self.conn,
                    f'release:{order_id}',
                    int(order['user_id']),
                    refunded_k,
                    'release',
                    str(order_id),
                    int(now_ts),
                    actor_id=int(actor_id),
                    reason=clean_note,
                )
            self._queue_user_order_result_locked(order_id, new_state, now_ts=now_ts)
            return self.get_order(order_id)

    def mark_order_status_error(self, order_id: int, error: str, *, next_check_at: int, now_ts: int) -> None:
        with self.db._write_transaction():
            self.conn.execute(
                '''UPDATE likes_orders
                   SET last_checked_at=?, next_check_at=?, check_attempts=check_attempts+1, last_error=?
                   WHERE id=? AND state NOT IN ('completed', 'partial_settled', 'canceled', 'rejected')''',
                (int(now_ts), int(next_check_at), (error or '')[:240], int(order_id)),
            )

    def due_orders_for_dispatch(self, now_ts: int, *, limit: int = 50) -> list[dict]:
        rows = self.conn.execute(
            '''SELECT * FROM likes_orders
               WHERE state IN ('reserved', 'waiting_supplier_balance')
                 AND (next_check_at IS NULL OR next_check_at <= ?)
               ORDER BY created_at ASC, id ASC
               LIMIT ?''',
            (int(now_ts), int(limit)),
        ).fetchall()
        return [dict(r) for r in rows]

    def due_orders_for_sync(self, now_ts: int, *, limit: int = 25) -> list[dict]:
        rows = self.conn.execute(
            '''SELECT * FROM likes_orders
               WHERE state IN ('accepted', 'running', 'review') AND external_id IS NOT NULL
                 AND (next_check_at IS NULL OR next_check_at <= ?)
               ORDER BY COALESCE(next_check_at, created_at) ASC, id ASC
               LIMIT ?''',
            (int(now_ts), int(limit)),
        ).fetchall()
        return [dict(r) for r in rows]

    def list_orders(
        self,
        *,
        user_id: int | None = None,
        view: str = 'all',
        owner_filter: str | None = None,
        limit: int = 10,
        offset: int = 0,
    ) -> tuple[list[dict], bool]:
        where = []
        params: list = []
        if user_id is not None:
            where.append('user_id=?')
            params.append(int(user_id))
        if owner_filter is not None:
            owner_groups = {
                'all': (),
                'active': ('reserved', 'waiting_supplier_balance', 'submitting', 'accepted', 'running'),
                'completed': ('completed', 'partial_settled'),
                'review': ('submission_unknown', 'review'),
                'canceled': ('canceled', 'rejected'),
            }
            states = owner_groups.get(owner_filter, ())
        else:
            states = ORDER_VIEW_STATES.get(view, ())
        if states:
            placeholders = ','.join('?' for _ in states)
            where.append(f'state IN ({placeholders})')
            params.extend(states)
        clause = f"WHERE {' AND '.join(where)}" if where else ''
        rows = self.conn.execute(
            f'SELECT * FROM likes_orders {clause} ORDER BY created_at DESC, id DESC LIMIT ? OFFSET ?',
            (*params, int(limit) + 1, int(offset)),
        ).fetchall()
        return [dict(r) for r in rows[:limit]], len(rows) > limit

    # ---- Fenced Lease ----

    def acquire_or_renew_lease(self, owner_token: str, now_ts: int, *, ttl: int = LEASE_TTL_SECONDS) -> int | None:
        """Acquire or renew exclusive fenced lease in primary DB; return lease epoch or None."""
        expires = int(now_ts) + int(ttl)
        with self.db._write_transaction():
            row = self.conn.execute('SELECT * FROM likes_service_lease WHERE id=1').fetchone()
            if row is None:
                self.conn.execute(
                    'INSERT INTO likes_service_lease (id, owner_token, lease_epoch, expires_at) VALUES (1, ?, 1, ?)',
                    (owner_token, expires),
                )
                return 1
            if row['owner_token'] == owner_token:
                self.conn.execute(
                    'UPDATE likes_service_lease SET expires_at=? WHERE id=1 AND owner_token=?',
                    (expires, owner_token),
                )
                return int(row['lease_epoch'])
            if int(row['expires_at']) <= int(now_ts):
                new_epoch = int(row['lease_epoch']) + 1
                self.conn.execute(
                    'UPDATE likes_service_lease SET owner_token=?, lease_epoch=?, expires_at=? WHERE id=1',
                    (owner_token, new_epoch, expires),
                )
                return new_epoch
            return None

    def release_lease(self, owner_token: str) -> None:
        with self.db._write_transaction():
            self.conn.execute(
                'UPDATE likes_service_lease SET expires_at=0 WHERE id=1 AND owner_token=?',
                (owner_token,),
            )

    def _assert_lease_locked(self, lease_owner: str, lease_epoch: int, now_ts: int) -> None:
        row = self.conn.execute('SELECT * FROM likes_service_lease WHERE id=1').fetchone()
        if (
            row is None
            or row['owner_token'] != lease_owner
            or int(row['lease_epoch']) != int(lease_epoch)
            or int(row['expires_at']) <= int(now_ts)
        ):
            raise LikesStoreError('Потеряна монопольная блокировка кассового цикла.')

    # ---- Outbox Intents ----

    def _insert_outbox_intent_locked(
        self,
        *,
        event_key: str,
        kind: str,
        chat_id: int,
        origin_workspace: str,
        source_kind: str,
        source_id: int,
        payload_json: str,
        now_ts: int,
        grace_until: int = 0,
    ) -> None:
        self.conn.execute(
            '''INSERT OR IGNORE INTO likes_outbox_intents
               (event_key, kind, chat_id, origin_workspace, source_kind, source_id, payload_json, created_at, grace_until)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)''',
            (event_key, kind, int(chat_id), origin_workspace, source_kind, int(source_id), payload_json, int(now_ts), int(grace_until)),
        )

    def _queue_owner_order_review_locked(self, order_id: int, reason: str, *, owner_id: int, now_ts: int) -> None:
        payload = json.dumps({'order_id': int(order_id), 'reason': reason[:240]}, ensure_ascii=False)
        self._insert_outbox_intent_locked(
            event_key=f'order_review:{order_id}:{now_ts // 300}',
            kind='owner_order_review',
            chat_id=int(owner_id),
            origin_workspace='main',
            source_kind='order',
            source_id=int(order_id),
            payload_json=payload,
            now_ts=now_ts,
        )

    def _queue_user_order_result_locked(self, order_id: int, state: str, *, now_ts: int) -> None:
        order = self.get_order(order_id)
        if not order:
            return
        payload = json.dumps({
            'order_id': int(order_id),
            'state': state,
            'display_username': order['display_username'],
            'quantity': int(order['quantity']),
            'total_k': int(order['total_k']),
            'retained_k': int(order['retained_k']),
            'refunded_k': int(order['refunded_k']),
            'delivered': order['delivered'],
            'delivered_provenance': order['delivered_provenance'],
        }, ensure_ascii=False)
        self._insert_outbox_intent_locked(
            event_key=f'order_result:{order_id}:{state}',
            kind='user_order_result',
            chat_id=int(order['user_id']),
            origin_workspace=order['origin_workspace'],
            source_kind='order',
            source_id=int(order_id),
            payload_json=payload,
            now_ts=now_ts,
        )

    def pending_outbox_intents(self, now_ts: int, *, limit: int = 30) -> list[dict]:
        rows = self.conn.execute(
            '''SELECT * FROM likes_outbox_intents
               WHERE relayed_at IS NULL AND grace_until <= ?
               ORDER BY created_at ASC, event_key ASC
               LIMIT ?''',
            (int(now_ts), int(limit)),
        ).fetchall()
        return [dict(r) for r in rows]

    def mark_outbox_relayed(self, event_key: str, now_ts: int) -> None:
        with self.db._write_transaction():
            self.conn.execute(
                'UPDATE likes_outbox_intents SET relayed_at=? WHERE event_key=? AND relayed_at IS NULL',
                (int(now_ts), event_key),
            )

    # ---- Statistics & Reporting ----

    @staticmethod
    def period_bounds(period: str, timezone_name: str, now_ts: int | None = None) -> tuple[int | None, int, str]:
        tz = ZoneInfo(timezone_name or 'UTC')
        cur = datetime.fromtimestamp(int(now_ts if now_ts is not None else time.time()), tz)
        if period == 'today':
            start = cur.replace(hour=0, minute=0, second=0, microsecond=0)
            return int(start.timestamp()), int(cur.timestamp()) + 1, 'Сегодня'
        if period == '7d':
            start = (cur - timedelta(days=6)).replace(hour=0, minute=0, second=0, microsecond=0)
            return int(start.timestamp()), int(cur.timestamp()) + 1, '7 дней'
        if period == '30d':
            start = (cur - timedelta(days=29)).replace(hour=0, minute=0, second=0, microsecond=0)
            return int(start.timestamp()), int(cur.timestamp()) + 1, '30 дней'
        return None, int(cur.timestamp()) + 1, 'Всё время'

    def statistics(self, *, period: str, timezone_name: str, now_ts: int | None = None) -> dict:
        start_ts, end_ts, period_label = self.period_bounds(period, timezone_name, now_ts)

        def window(col: str) -> tuple[str, tuple]:
            if start_ts is None:
                return f'{col} IS NOT NULL', ()
            return f'{col} >= ? AND {col} < ?', (start_ts, end_ts)

        w_created, p_created = window('created_at')
        w_settled, p_settled = window('settled_at')
        w_paid, p_paid = window('paid_at')
        w_credited, p_credited = window('credited_at')

        created_count, ordered_likes, turnover_k = self.conn.execute(
            f'''SELECT COUNT(*), COALESCE(SUM(quantity), 0), COALESCE(SUM(total_k), 0)
                FROM likes_orders WHERE {w_created}''',
            p_created,
        ).fetchone()

        deliv_reported, deliv_estimated = self.conn.execute(
            f'''SELECT
                    COALESCE(SUM(CASE WHEN delivered_provenance IN ('reported', 'owner_verified') THEN delivered ELSE 0 END), 0),
                    COALESCE(SUM(CASE WHEN delivered_provenance='status_estimate' THEN delivered ELSE 0 END), 0)
                FROM likes_orders WHERE {w_created}''',
            p_created,
        ).fetchone()

        settled_rows = self.conn.execute(
            f'''SELECT total_k, retained_k, refunded_k, charge_k, estimated_supplier_cost_k, state, supplier_currency
                FROM likes_orders
                WHERE state IN ('completed', 'partial_settled', 'canceled', 'rejected') AND {w_settled}''',
            p_settled,
        ).fetchall()

        revenue_k = 0
        refunds_k = 0
        confirmed_cost_k = 0
        estimated_only_cost_k = 0
        confirmed_rev_k = 0
        estimated_rev_k = 0
        missing_cost_orders = 0
        for row in settled_rows:
            ret_k = int(row['retained_k'])
            revenue_k += ret_k
            refunds_k += int(row['refunded_k'])
            if row['state'] in ('canceled', 'rejected'):
                # Zero revenue; confirm zero or reported charge
                if row['charge_k'] is not None:
                    confirmed_cost_k += int(row['charge_k'])
                continue
            if row['charge_k'] is not None and row['supplier_currency'] == 'RUB':
                confirmed_cost_k += int(row['charge_k'])
                confirmed_rev_k += ret_k
            elif int(row['estimated_supplier_cost_k']) > 0:
                estimated_only_cost_k += int(row['estimated_supplier_cost_k'])
                estimated_rev_k += ret_k
            else:
                missing_cost_orders += 1

        paid_topups_count, paid_topups_rub_k = self.conn.execute(
            f'''SELECT COUNT(*), COALESCE(SUM(amount_k), 0)
                FROM likes_topups
                WHERE network='mainnet' AND state IN ('paid_waiting_coverage', 'credited') AND {w_paid}''',
            p_paid,
        ).fetchone()
        fee_rows = self.conn.execute(
            f'''SELECT paid_asset, paid_amount, fee_asset, fee_amount
                FROM likes_topups
                WHERE network='mainnet' AND state IN ('paid_waiting_coverage', 'credited') AND {w_paid}''',
            p_paid,
        ).fetchall()
        paid_by_asset: dict[str, Decimal] = {}
        fees_by_asset: dict[str, Decimal] = {}
        for fr in fee_rows:
            if fr['paid_asset'] and fr['paid_amount']:
                try:
                    paid_by_asset[fr['paid_asset']] = paid_by_asset.get(fr['paid_asset'], Decimal('0')) + Decimal(fr['paid_amount'])
                except (InvalidOperation, ValueError):
                    pass
            if fr['fee_asset'] and fr['fee_amount']:
                try:
                    val = Decimal(fr['fee_amount'])
                    if val > 0:
                        fees_by_asset[fr['fee_asset']] = fees_by_asset.get(fr['fee_asset'], Decimal('0')) + val
                except (InvalidOperation, ValueError):
                    pass

        credited_count, credited_k = self.conn.execute(
            f'''SELECT COUNT(*), COALESCE(SUM(amount_k), 0)
                FROM likes_topups
                WHERE network='mainnet' AND state='credited' AND {w_credited}''',
            p_credited,
        ).fetchone()

        review_orders_count, review_orders_k = self.conn.execute(
            "SELECT COUNT(*), COALESCE(SUM(total_k), 0) FROM likes_orders WHERE state IN ('submission_unknown', 'review')"
        ).fetchone()
        review_topups_count, review_topups_k = self.conn.execute(
            "SELECT COUNT(*), COALESCE(SUM(amount_k), 0) FROM likes_topups WHERE network='mainnet' AND state IN ('creation_unknown', 'review')"
        ).fetchone()

        return {
            'period': period,
            'period_label': period_label,
            'timezone': timezone_name,
            'created_orders': int(created_count),
            'ordered_likes': int(ordered_likes),
            'delivered_reported': int(deliv_reported),
            'delivered_estimated': int(deliv_estimated),
            'paid_topups_count': int(paid_topups_count),
            'paid_topups_rub_k': int(paid_topups_rub_k),
            'paid_by_asset': {k: str(v.normalize()) for k, v in paid_by_asset.items()},
            'credited_count': int(credited_count),
            'credited_k': int(credited_k),
            'turnover_k': int(turnover_k),
            'refunds_k': int(refunds_k),
            'revenue_k': int(revenue_k),
            'confirmed_cost_k': int(confirmed_cost_k),
            'estimated_cost_k': int(estimated_only_cost_k),
            'total_cost_with_est_k': int(confirmed_cost_k + estimated_only_cost_k),
            'confirmed_margin_k': int(confirmed_rev_k - confirmed_cost_k),
            'indicative_margin_k': int(revenue_k - confirmed_cost_k - estimated_only_cost_k),
            'missing_cost_orders': int(missing_cost_orders),
            'fees_by_asset': {k: str(v.normalize()) for k, v in fees_by_asset.items()},
            'review_orders_count': int(review_orders_count),
            'review_orders_k': int(review_orders_k),
            'review_topups_count': int(review_topups_count),
            'review_topups_k': int(review_topups_k),
        }

    # ---- Pending Secret Key Intake State ----

    def set_pending_key_prompt(self, kind: str, *, expires_at: int, msg_id: int | None = None) -> None:
        if kind not in ('boost', 'cp'):
            raise ValueError('Invalid secret prompt kind')
        payload = json.dumps(
            {'kind': kind, 'expires_at': int(expires_at), 'msg_id': int(msg_id) if type(msg_id) is int else None},
            ensure_ascii=False,
        )
        with self.db._write_transaction():
            self.conn.execute(
                "INSERT OR REPLACE INTO metadata(key, value) VALUES ('likes_pending_key', ?)",
                (payload,),
            )

    def pending_key_prompt(self, now_ts: int | None = None) -> dict | None:
        row = self.conn.execute("SELECT value FROM metadata WHERE key='likes_pending_key'").fetchone()
        if not row:
            return None
        try:
            data = json.loads(row['value'])
        except (TypeError, ValueError):
            return None
        if not isinstance(data, dict) or data.get('kind') not in ('boost', 'cp'):
            return None
        ts = int(now_ts if now_ts is not None else time.time())
        if int(data.get('expires_at') or 0) < ts:
            return None
        return data

    def clear_pending_key_prompt(self) -> None:
        with self.db._write_transaction():
            self.conn.execute("DELETE FROM metadata WHERE key='likes_pending_key'")
