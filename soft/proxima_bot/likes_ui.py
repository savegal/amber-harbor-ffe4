"""Worker and Owner UI screens and handlers for Proxima Likes (pl: routes)."""
from __future__ import annotations

import json
import time
from datetime import datetime
from secrets import token_hex
from zoneinfo import ZoneInfo

from .likes_api import (
    BoostApiError,
    CP_TOKEN_RE,
    InputValidationError,
    redact_likes_text,
    resolve_tiktok_video_input,
    validate_comment_author,
)
from .likes_service import LikesService
from .likes_store import (
    BoostSwitchConfirmationRequired,
    LEDGER_KIND_LABELS,
    LikesStore,
    LikesStoreError,
    LossRateConfirmationRequired,
    ORDER_STATUS_LABELS,
    QUANTITY_PRESETS,
    QuoteChangedError,
    DuplicateUnknownTargetError,
    TOPUP_PRESETS_RUB,
    exact_rub_k,
    price_k,
    rate_display,
    rub_display,
)
from .order_limits import volume_maximum
from .presentation import h, keyboard, number, pagination, rich_table
from .rich_ui import HOME_BACK, disclosure, screen as _raw_screen, stage_html


def _clip(value: object, width: int) -> str:
    txt = ' '.join(str(value if value is not None else '—').split())
    if len(txt) <= width:
        return txt
    return txt[:max(1, width - 1)] + '…'


def _kv_section(
    title: str | None,
    headers: tuple[str, str],
    rows: list[tuple[str, object]],
    *,
    code_values: bool = False,
) -> tuple[str, str]:
    clean = [(str(k), str(v if v is not None else '—')) for k, v in rows]
    rich = (f'<h3>{h(title)}</h3>' if title else '') + rich_table(headers, clean)
    plain_lines = [f'<b>{h(title)}</b>'] if title else []
    for idx, (k, v) in enumerate(clean):
        branch = '└' if idx == len(clean) - 1 else '├'
        val_html = f'<code>{h(v)}</code>' if code_values else f'<b>{h(v)}</b>'
        plain_lines.append(f'{branch} {h(k)} · {val_html}')
    return rich, '\n'.join(plain_lines)


def _grid_section(
    title: str | None,
    headers: tuple[str, ...],
    rows: list[tuple[object, ...]],
    *,
    empty: str = 'Пока записей нет.',
    widths: tuple[int, ...] | None = None,
) -> tuple[str, str]:
    if not rows:
        rich = (f'<h3>{h(title)}</h3>' if title else '') + f'<p>{h(empty)}</p>'
        plain = (f'<b>{h(title)}</b>\n' if title else '') + h(empty)
        return rich, plain
    str_rows = [[str(c if c is not None else '—') for c in r] for r in rows]
    rich = (f'<h3>{h(title)}</h3>' if title else '') + rich_table(headers, str_rows)
    col_widths: list[int] = []
    for i, hdr in enumerate(headers):
        cap = widths[i] if (widths and i < len(widths)) else 18
        w = min(cap, max([len(hdr), *(len(' '.join(r[i].split())) for r in str_rows)]))
        col_widths.append(max(2, w))
    clipped_rows = [[_clip(r[i], col_widths[i]) for i in range(len(headers))] for r in str_rows]
    hdr_line = ' │ '.join(_clip(headers[i], col_widths[i]).ljust(col_widths[i]) for i in range(len(headers)))
    sep_line = '─┼─'.join('─' * w for w in col_widths)
    body_lines = [
        ' │ '.join(r[i].ljust(col_widths[i]) for i in range(len(headers)))
        for r in clipped_rows
    ]
    pre = '\n'.join([hdr_line, sep_line, *body_lines])
    plain = (f'<b>{h(title)}</b>\n' if title else '') + f'<pre>{h(pre)}</pre>'
    return rich, plain


def _callout(text: str, *, prefix: str = '') -> tuple[str, str]:
    lines = [ln.strip() for ln in str(text or '').split('\n') if ln.strip()]
    if not lines:
        return '', ''
    if prefix and not lines[0].startswith(('⚠️', 'ℹ️', '✅', '❌', '🔑', '⏳')):
        lines[0] = f'{prefix} {lines[0]}'
    escaped = [h(ln) for ln in lines]
    rich = '<blockquote>' + '<br>'.join(escaped) + '</blockquote>'
    plain = '<blockquote>' + '\n'.join(escaped) + '</blockquote>'
    return rich, plain


def compose_screen(
    title: str,
    *,
    subtitle: str = '',
    stage: int | None = None,
    blocks: list[tuple[str, str]] = (),
    callouts: list[tuple[str, str]] = (),
    footer: str = '',
) -> tuple[str, str]:
    """Build cohesive native Bot API 10.3 Rich + crisp standard Telegram HTML screens."""
    rich_parts = [f'<h2>{h(title)}</h2>']
    plain_parts = [f'<b>{h(title)}</b>']
    if stage is not None:
        rich_parts.append(stage_html(stage))
        plain_parts.append(f'Шаг {stage} из 3')
    if subtitle:
        rich_parts.append(f'<p>{h(subtitle)}</p>')
        plain_parts.append(h(subtitle))
    for r_blk, p_blk in blocks:
        if r_blk:
            rich_parts.append(r_blk)
        if p_blk:
            plain_parts.append(p_blk)
    for r_call, p_call in callouts:
        if r_call:
            rich_parts.append(r_call)
        if p_call:
            plain_parts.append(p_call)
    if footer:
        f_lines = [h(ln.strip()) for ln in footer.split('\n') if ln.strip()]
        if f_lines:
            rich_parts.append('<footer>' + '<br>'.join(f_lines) + '</footer>')
            plain_parts.append('<i>' + '\n'.join(f_lines) + '</i>')
    return ''.join(rich_parts), '\n\n'.join(plain_parts)


def screen(title: str, items=(), *, subtitle: str = '', body: str = '', caption: str = '') -> tuple[str, str]:
    """Wrap rich_ui.screen with optional body block formatted cleanly for both Rich and plain Telegram."""
    rich, plain = _raw_screen(title, items, subtitle=subtitle, caption='')
    if body:
        for para in body.split('\n\n'):
            chunk = para.strip()
            if chunk:
                if chunk.startswith(('<blockquote', '<details', '<pre', '<table', '<h3')):
                    rich += chunk
                else:
                    rich += '<p>' + chunk.replace('\n', '<br>') + '</p>'
        plain += '\n\n' + body
    if caption:
        lines = [h(ln.strip()) for ln in str(caption).split('\n') if ln.strip()]
        if lines:
            rich += '<footer>' + '<br>'.join(lines) + '</footer>'
            plain += '\n\n<i>' + '\n'.join(lines) + '</i>'
    return rich, plain


BOOST_KEY_PROMPT = '🔑 Отправь новый API-ключ Boost отдельным сообщением.'
CP_KEY_PROMPT = '🔑 Отправь API-токен приложения Crypto Pay отдельным сообщением.'
POLICY_NOTE = 'TikTok ограничивает искусственное увеличение вовлечённости и может удалить такие лайки.'
AMBIGUITY_NOTE = 'Если автор оставил несколько комментариев под одним видео, лайки могут попасть на любой из них. Для точного выбора используй Proxima Soft.'

TOPUPS_FILTERS = (
    ('waiting', 'Ждут зачисления'),
    ('credited', 'Зачислены'),
    ('open', 'Открыты'),
    ('review', 'Нужна сверка'),
    ('expired', 'Истекли'),
)
ORDERS_FILTERS = (
    ('all', 'Все'),
    ('active', 'В работе'),
    ('completed', 'Завершены'),
    ('review', 'Нужна проверка'),
    ('canceled', 'Отменены'),
)
STATS_PERIODS = (
    ('today', 'Сегодня'),
    ('7d', '7 дней'),
    ('30d', '30 дней'),
    ('all', 'Всё время'),
)
TOPUP_STATE_LABELS = {
    'creating': 'Создаётся',
    'open': 'Ожидает оплаты',
    'creation_unknown': 'Уточняем счёт',
    'creation_failed': 'Ошибка создания',
    'paid_waiting_coverage': 'Оплачен · ждёт зачисления',
    'credited': 'Зачислен',
    'expired': 'Истёк',
    'review': 'Нужна сверка',
    'refunded_external': 'Возвращён внешне',
}


class LikesUI:
    """Renders and handles Proxima Likes worker and owner screens via the app's rich transport."""

    def __init__(self, app, store: LikesStore, service: LikesService):
        self.app = app
        self.store = store
        self.service = service
        self._secret_prompt: tuple[str, float, int | None] | None = None
        self._admin_drafts: dict[int, dict] = {}
        self._pending_confirm_tokens: dict[tuple[int, str], dict] = {}

    def _ws(self) -> str:
        return getattr(self.app, 'notification_workspace', None) or 'main'

    def _tz(self) -> ZoneInfo:
        return ZoneInfo(getattr(self.app.cfg, 'timezone_name', 'UTC') or 'UTC')

    def _fmt_time(self, ts: int | None) -> str:
        if not ts:
            return '—'
        return datetime.fromtimestamp(int(ts), self._tz()).strftime('%d.%m.%Y %H:%M')

    def _owner(self, uid: int) -> bool:
        return bool(self.app.owner(uid))

    def _is_blocked(self, uid: int) -> bool:
        if self._owner(uid):
            return False
        row = self.app.db.user(uid)
        return bool(row and row['blocked'])

    def _is_active_for_new_work(self, uid: int) -> bool:
        if self._is_blocked(uid):
            return False
        return bool(self.app.db.is_active(uid, self.app.cfg.owner_id))

    def _new_orders_restricted(self, uid: int) -> bool:
        if self._owner(uid):
            return False
        return bool(self.app.mode_restricted(uid, 'commentlike'))

    def _filtered_qty_presets(self, s: dict) -> list[int]:
        lo = int(s['catalog_min_qty'] or 50)
        hi = int(s['catalog_max_qty'] or 1000000)
        return [n for n in QUANTITY_PRESETS if lo <= n <= hi]

    def _short_video_label(self, video_url: str, canon_id: str) -> str:
        if '/@' in video_url and '/video/' in video_url:
            tail = video_url.split('tiktok.com/', 1)[-1]
            if len(tail) <= 44:
                return tail
        return f'video/{canon_id}' if canon_id else video_url[:40]

    def _back_target_route(self, form: dict | None) -> str:
        rt = (form or {}).get('return_target') or ''
        if rt == 'quote':
            return 'pl:quote'
        if rt == 'intro':
            return 'pl:intro'
        if rt == 'wallet':
            return 'pl:wallet'
        return 'pl:wallet'

    def _safe_expired_return(self, uid: int) -> tuple:
        if self._is_active_for_new_work(uid):
            return [('↶ Главное меню', 'home', None)]
        return [('↶ Мои заказы', 'tasks', None)]

    # ---- Credential Intake Helpers (for standalone & WorkspaceApp delegation) ----

    def is_pending_key_message(self, uid: int, message: dict) -> bool:
        if not self._owner(uid) or (message.get('chat') or {}).get('type') != 'private':
            return False
        text = (message.get('text') or '').strip()
        if not text or text.startswith('/'):
            return False
        reply = message.get('reply_to_message') or {}
        reply_text = reply.get('text') or ''
        if (reply.get('from') or {}).get('is_bot') is True and (
            reply_text.startswith(BOOST_KEY_PROMPT) or reply_text.startswith(CP_KEY_PROMPT)
        ):
            return True
        if self._secret_prompt and time.monotonic() <= self._secret_prompt[1]:
            return True
        if self.store.pending_key_prompt(int(time.time())) is not None:
            return True
        return bool(CP_TOKEN_RE.fullmatch(text))

    async def prompt_secret_key(self, kind: str, uid: int) -> None:
        if not self._owner(uid):
            return
        if hasattr(self.app, 'request_likes_key') and callable(self.app.request_likes_key):
            return await self.app.request_likes_key(kind, uid)
        prompt_text = BOOST_KEY_PROMPT if kind == 'boost' else CP_KEY_PROMPT
        placeholder = 'Ключ Boost API' if kind == 'boost' else 'Токен Crypto Pay'
        sent = await self.app.tg.send(
            uid,
            prompt_text + '\nМожешь ответить на это сообщение или просто отправить ключ следующим сообщением.\nДля отмены отправь /cancel.',
            {'force_reply': True, 'input_field_placeholder': placeholder},
        )
        msg_id = sent.get('message_id') if isinstance(sent, dict) else None
        self._secret_prompt = (kind, time.monotonic() + 600, msg_id)
        self.store.set_pending_key_prompt(kind, expires_at=int(time.time()) + 600, msg_id=msg_id)

    async def receive_secret_key(self, uid: int, message: dict, *, kind_override: str | None = None) -> bool:
        if not self._owner(uid):
            return False
        text = (message.get('text') or '').strip()
        mid = message.get('message_id')
        if type(mid) is int:
            try:
                await self.app.tg.call('deleteMessage', {'chat_id': uid, 'message_id': mid}, timeout=5)
            except Exception:
                pass
        reply = message.get('reply_to_message') or {}
        reply_text = reply.get('text') or ''
        kind = kind_override
        pending_db = self.store.pending_key_prompt(int(time.time()))
        if not kind:
            if reply_text.startswith(BOOST_KEY_PROMPT):
                kind = 'boost'
            elif reply_text.startswith(CP_KEY_PROMPT):
                kind = 'cp'
            elif self._secret_prompt and time.monotonic() <= self._secret_prompt[1]:
                kind = self._secret_prompt[0]
            elif pending_db:
                kind = pending_db['kind']
            elif CP_TOKEN_RE.fullmatch(text):
                kind = 'cp'
        if not kind:
            self._secret_prompt = None
            self.store.clear_pending_key_prompt()
            await self.app.tg.send(uid, 'Открой «Boost Likes → Настройки» и выбери токен заново.')
            return True

        self._secret_prompt = None
        self.store.clear_pending_key_prompt()
        s = self.store.settings()
        try:
            if kind == 'boost':
                await self.service.verify_and_save_boost_key(text)
                await self.admin_settings(uid, notice='✅ Токен Boost проверен и сохранён.')
            else:
                await self.service.verify_and_save_cp_key(text, network=s['cp_network'])
                await self.admin_settings(uid, notice=f'✅ Токен Crypto Pay ({s["cp_network"]}) проверен и сохранён.')
        except BoostSwitchConfirmationRequired as exc:
            enc_secret = self.store._cipher_provider().encrypt(text.encode('utf-8'))
            tok_same = token_hex(6)
            tok_new = token_hex(6)
            info = exc.summary
            expires = time.monotonic() + 300
            self._pending_confirm_tokens[(uid, tok_same)] = {
                'kind': 'boost_switch', 'secret_enc': enc_secret, 'same_account': True, 'expires': expires,
            }
            self._pending_confirm_tokens[(uid, tok_new)] = {
                'kind': 'boost_switch', 'secret_enc': enc_secret, 'same_account': False, 'expires': expires,
            }
            old_bal = rub_display(int(info['old_balance_k'])) if info.get('old_balance_k') is not None else '—'
            rows_tbl = [
                ('Текущий аккаунт Boost', f'{info["old_scope"]} · {info["old_fingerprint"]} · {old_bal}'),
                ('Новый токен', f'{info["new_fingerprint"]} · баланс {rub_display(int(info["new_balance_k"]))}'),
                ('Текущие обязательства', rub_display(int(info['required_k']))),
            ]
            rich, plain = compose_screen(
                '⚠️ Подтверждение смены токена Boost',
                blocks=[_kv_section(None, ('Параметр', 'Значение'), rows_tbl)],
                callouts=[_callout('Обнаружен другой токен Boost. Подтверди, это новый ключ от того же аккаунта или переключение на другой аккаунт.', prefix='ℹ️')],
            )
            await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard(
                [('✓ Новый токен того же аккаунта', f'pl:adm:cfm:{tok_same}', 'primary')],
                [('⇄ Переключить на другой аккаунт', f'pl:adm:cfm:{tok_new}', 'danger')],
                [('↶ Отмена', 'pl:adm:set', None)],
            ))
        except LikesStoreError as exc:
            # Keep pending state on failed attempt so owner can immediately re-send corrected token or cancel.
            self._secret_prompt = (kind, time.monotonic() + 600, None)
            self.store.set_pending_key_prompt(kind, expires_at=int(time.time()) + 600, msg_id=None)
            await self.admin_settings(uid, notice=f'❌ Ключ {"Boost" if kind == "boost" else "Crypto Pay"} не принят: {exc}')
        return True

    def has_active_input(self, uid: int) -> bool:
        if uid in self._admin_drafts:
            return True
        if self._owner(uid) and (
            (self._secret_prompt and time.monotonic() <= self._secret_prompt[1])
            or self.store.pending_key_prompt(int(time.time())) is not None
        ):
            return True
        form = self.store.get_form(uid, self._ws())
        return bool(form and form['awaiting_step'])

    def clear_ephemeral_inputs(self, uid: int) -> None:
        self._admin_drafts.pop(uid, None)
        if self._owner(uid):
            self._secret_prompt = None
            self.store.clear_pending_key_prompt()
        form = self.store.get_form(uid, self._ws())
        if form and form['awaiting_step']:
            self.store.clear_form_awaiting(uid, self._ws())

    # ---- Worker Method Selector & Wizard ----

    async def method_menu(self, uid: int) -> None:
        if not self._is_active_for_new_work(uid):
            return await self.app.access(uid)
        self.clear_ephemeral_inputs(uid)
        likes_ok = self.store.likes_available_for_workers() and not self._new_orders_restricted(uid)
        soft_ok = (not self.app.mode_restricted(uid, 'commentlike')) and self.app.has_order_pool(uid)
        if not likes_ok and not soft_ok:
            if not self.app.mode_restricted(uid, 'commentlike') and not self.app.has_order_pool(uid):
                return await self.app.create(uid)
            rich, plain = screen(
                '♡ Лайки комментариев',
                subtitle='Сейчас оба способа заказа лайков комментариев недоступны.',
            )
            return await self.app.tg.rich(uid, rich, plain, keyboard([('↶ Новый заказ', 'create', None)], [HOME_BACK]))

        if not likes_ok and soft_ok:
            return await self.app.begin(uid, 'commentlike', auto_name=True)

        rows = []
        if likes_ok:
            rows.append([('♡ Proxima Likes · NEW · видео и @username', 'pl:intro', 'primary')])
        if not self.app.mode_restricted(uid, 'commentlike'):
            rows.append([('♡ Proxima Soft · ссылки на комментарии', 'pl:soft', None)])
        rows.append([('↶ Новый заказ', 'create', None)])

        compare_rows = [
            ('Цель', 'Видео + @username', 'Ссылка на комм.'),
            ('Минимум', f'От {self.store.settings()["catalog_min_qty"]} лайков', 'Любой от 1'),
            ('Баланс / прокси', 'Отдельный, без прокси', 'Аккаунты и прокси'),
        ]
        blocks = [
            _grid_section(None, ('Критерий', 'Proxima Likes · NEW', 'Proxima Soft'), compare_rows, widths=(15, 19, 19)),
        ]
        callouts = [
            _callout('Proxima Likes · NEW\nДля одного главного комментария, найденного вручную. Оплата с отдельного баланса без прокси и аккаунтов.'),
            _callout('Proxima Soft\nДля главных комментариев и ответов по точным ссылкам. Используется настроенный пул аккаунтов и прокси.'),
        ]
        rich, plain = compose_screen(
            '♡ Лайки комментариев',
            subtitle='Выбери способ запуска лайков на комментарии.',
            blocks=blocks,
            callouts=callouts,
        )
        await self.app.tg.rich(uid, rich, plain, keyboard(*rows))

    async def soft_unavailable(self, uid: int) -> None:
        if not self._is_active_for_new_work(uid):
            return await self.app.access(uid)
        if self.app.mode_restricted(uid, 'commentlike'):
            rich, plain = screen('♡ Proxima Soft', subtitle='Этот вид заказа сейчас ограничен владельцем.')
            return await self.app.tg.rich(uid, rich, plain, keyboard([('↶ Способ заказа', 'pl:menu', None)], [HOME_BACK]))
        rich, plain = screen(
            '◇ Нужны аккаунты для Proxima Soft',
            subtitle='Чтобы запускать лайки по ссылкам через Proxima Soft, добавь аккаунты в свой пул.',
        )
        buttons = [[('↑ Загрузить аккаунты', 'acctimp:self', 'primary')]]
        if self.store.likes_available_for_workers():
            buttons.append([('♡ Перейти к Proxima Likes', 'pl:intro', None)])
        buttons.append([('↶ Способ заказа', 'pl:menu', None)])
        await self.app.tg.rich(uid, rich, plain, keyboard(*buttons))

    async def provider_intro(self, uid: int, *, notice: str = '') -> None:
        if not self._is_active_for_new_work(uid):
            return await self.app.access(uid)
        if self._new_orders_restricted(uid):
            return await self.soft_unavailable(uid)
        self.clear_ephemeral_inputs(uid)
        s = self.store.settings()
        wallet_k = self.store.wallet_balance_k(uid)
        ok, err_msg = self.store.can_accept_new_orders()
        min_q = number(int(s['catalog_min_qty']))
        max_q = number(int(s['catalog_max_qty']))
        fields = [
            ('Цена', f'{rate_display(int(s["retail_rate_k"]))} за 1 000 лайков'),
            ('Доступный баланс', rub_display(wallet_k)),
            ('Количество', f'От {min_q} до {max_q}'),
        ]
        rows = []
        callouts = []
        if ok:
            form = self.store.get_form(uid, self._ws())
            if form and form['canonical_video_id'] and form['normalized_username'] and form['quantity']:
                rows.append([('▶ Продолжить оформление', 'pl:quote', 'success')])
                rows.append([('＋ Начать новый заказ', 'pl:new', None)])
            else:
                rows.append([('＋ Создать заказ', 'pl:new', 'success')])
        else:
            callouts.append(_callout(err_msg, prefix='⚠️'))
        topup_ok, _ = self.store.can_create_invoices()
        bal_row = []
        if topup_ok:
            bal_row.append(('💳 Пополнить баланс', 'pl:topup:intro', 'primary'))
        else:
            bal_row.append(('💳 Баланс', 'pl:wallet', None))
        bal_row.append(('▤ Операции', 'pl:ledger:0', None))
        rows.append(bal_row)
        rows.append([('↶ Способ заказа', 'pl:menu', None)])
        if notice:
            callouts.append(_callout(notice, prefix='ℹ️'))
        callouts.append(_callout(AMBIGUITY_NOTE, prefix='ℹ️'))
        rich, plain = compose_screen(
            '♡ Proxima Likes · NEW',
            subtitle='Найди главный комментарий в TikTok, пришли ссылку на видео и @username автора.',
            blocks=[_kv_section('Условия и баланс', ('Параметр', 'Значение'), fields)],
            callouts=callouts,
            footer=POLICY_NOTE,
        )
        rich += disclosure('Точность и ограничения', f'<p>{h(AMBIGUITY_NOTE)}</p><p>{h(POLICY_NOTE)}</p>')
        await self.app.tg.rich(uid, rich, plain, keyboard(*rows))

    async def start_new_form(self, uid: int) -> None:
        if not self._is_active_for_new_work(uid):
            return await self.app.access(uid)
        ok, err_msg = self.store.can_accept_new_orders()
        if not ok or self._new_orders_restricted(uid):
            return await self.provider_intro(uid, notice=err_msg or 'Заказ временно недоступен.')
        self.store.save_form(
            uid,
            self._ws(),
            video_url='',
            canonical_video_id='',
            display_username='',
            normalized_username='',
            quantity=None,
            awaiting_step='video',
            return_target='',
            quote_nonce='',
            quote_revision=None,
            quoted_rate_k=None,
            quoted_total_k=None,
            quoted_supplier_rate_k=None,
            quoted_service_id=None,
            quoted_at=None,
        )
        await self.show_step(uid, 'video')

    async def show_step(self, uid: int, step: str, *, error: str = '') -> None:
        if not self._is_active_for_new_work(uid):
            return await self.app.access(uid)
        ok, err_msg = self.store.can_accept_new_orders()
        if not ok or self._new_orders_restricted(uid):
            return await self.provider_intro(uid, notice=err_msg or 'Заказ временно недоступен.')
        ws = self._ws()
        form = self.store.save_form(uid, ws, awaiting_step=step)
        s = self.store.settings()

        if step == 'video':
            fields = []
            if form['video_url']:
                fields.append(('Ранее введено', self._short_video_label(form['video_url'], form['canonical_video_id'])))
            rows = []
            if form['canonical_video_id']:
                rows.append([('✓ Оставить текущее видео', 'pl:keep:video', 'primary')])
            rows.append([('↶ Назад', 'pl:intro', None), ('× Отменить', 'pl:cancel', None)])
            rich, plain = compose_screen(
                '♡ Proxima Likes',
                stage=1,
                subtitle='Материалы · Ссылка на видео',
                blocks=[_kv_section('Текущий выбор', ('Поле', 'Значение'), fields)] if fields else [],
                callouts=[
                    _callout('Пришли HTTPS-ссылку на видео TikTok, под которым находится главный комментарий.\nПример: https://www.tiktok.com/@author/video/7400000000000000001'),
                    *([_callout(error, prefix='⚠️')] if error else []),
                ],
            )
            return await self.app.tg.rich(uid, rich, plain, keyboard(*rows))

        if step == 'username':
            fields = [('Видео', self._short_video_label(form['video_url'], form['canonical_video_id']))]
            if form['display_username']:
                fields.append(('Ранее введено', form['display_username']))
            rows = []
            if form['normalized_username']:
                rows.append([('✓ Оставить автора', 'pl:keep:username', 'primary')])
            rows.append([('↶ Назад', 'pl:step:video', None), ('× Отменить', 'pl:cancel', None)])
            rich, plain = compose_screen(
                '♡ Proxima Likes',
                stage=2,
                subtitle='Материалы · Автор комментария',
                blocks=[_kv_section('Текущий выбор', ('Поле', 'Значение'), fields)],
                callouts=[
                    _callout('Пришли @username автора главного комментария.\nПример: @comment_author'),
                    *([_callout(error, prefix='⚠️')] if error else []),
                ],
            )
            return await self.app.tg.rich(uid, rich, plain, keyboard(*rows))

        if step == 'qty':
            lo = int(s['catalog_min_qty'])
            hi = int(s['catalog_max_qty'])
            presets = self._filtered_qty_presets(s)
            fields = [
                ('Видео', self._short_video_label(form['video_url'], form['canonical_video_id'])),
                ('Автор', form['display_username']),
                ('Тариф', f'{rate_display(int(s["retail_rate_k"]))} за 1 000'),
            ]
            if form['quantity']:
                fields.append(('Ранее выбрано', number(int(form['quantity']))))
            rows = []
            if presets:
                rows.append([(number(n), f'pl:pickq:{n}', 'primary' if form['quantity'] == n else None) for n in presets])
            if form['quantity'] and lo <= int(form['quantity']) <= hi:
                rows.append([('✓ Оставить количество', 'pl:keep:qty', 'primary')])
            rows.append([('↶ Назад', 'pl:step:username', None), ('× Отменить', 'pl:cancel', None)])
            rich, plain = compose_screen(
                '♡ Proxima Likes',
                stage=3,
                subtitle='Объём · Количество лайков',
                blocks=[_kv_section('Параметры заказа', ('Параметр', 'Значение'), fields, code_values=True)],
                callouts=[
                    _callout(f'Выбери количество или введи своё целое число. Минимум — {number(lo)}, максимум — {number(hi)}.'),
                    *([_callout(error, prefix='⚠️')] if error else []),
                ],
            )
            return await self.app.tg.rich(uid, rich, plain, keyboard(*rows))

    async def show_quote(self, uid: int, *, notice: str = '', reuse_nonce: bool = False) -> None:
        if not self._is_active_for_new_work(uid):
            return await self.app.access(uid)
        ws = self._ws()
        form = self.store.get_form(uid, ws)
        if not form or not form['canonical_video_id']:
            return await self.show_step(uid, 'video')
        if not form['normalized_username']:
            return await self.show_step(uid, 'username')
        if not form['quantity']:
            return await self.show_step(uid, 'qty')

        ok, err_msg = self.store.can_accept_new_orders()
        if not ok or self._new_orders_restricted(uid):
            return await self.provider_intro(uid, notice=err_msg or 'Оформление временно недоступно.')

        s = self.store.settings()
        lo = int(s['catalog_min_qty'])
        hi = int(s['catalog_max_qty'])
        qty = int(form['quantity'])
        if not lo <= qty <= hi:
            self.store.save_form(uid, ws, awaiting_step='qty', quote_nonce='')
            return await self.show_step(uid, 'qty', error=f'Количество должно быть от {number(lo)} до {number(hi)}.')

        rate_k = int(s['retail_rate_k'])
        total_k = price_k(rate_k, qty)
        if total_k < 1 or price_k(rate_k, lo) < 1:
            return await self.provider_intro(uid, notice='Текущий тариф некорректен.')

        repriced = (
            form['quote_revision'] is not None
            and (
                int(form['quote_revision']) != int(s['quote_revision'])
                or int(form['quoted_total_k'] or 0) != total_k
                or int(form['quoted_rate_k'] or 0) != rate_k
                or int(form['quoted_service_id'] or 0) != int(s['service_id'])
            )
        )
        nonce = form['quote_nonce'] if (reuse_nonce and not repriced and form['quote_nonce']) else token_hex(8)
        now_ts = int(time.time())
        form = self.store.save_form(
            uid,
            ws,
            awaiting_step='',
            return_target='quote',
            quote_nonce=nonce,
            quote_revision=int(s['quote_revision']),
            quoted_rate_k=rate_k,
            quoted_total_k=total_k,
            quoted_supplier_rate_k=int(s['catalog_supplier_rate_k']),
            quoted_service_id=int(s['service_id']),
            quoted_at=now_ts,
        )
        wallet_k = self.store.wallet_balance_k(uid)
        warnings = self.store.target_warnings_for_user(uid, form['canonical_video_id'], form['normalized_username'])

        params_tbl = [
            ('Способ', 'Proxima Likes'),
            ('Видео', self._short_video_label(form['video_url'], form['canonical_video_id'])),
            ('Автор комментария', form['display_username']),
            ('Лайков', number(qty)),
        ]
        pay_tbl = [
            ('Тариф', f'{rate_display(rate_k)} за 1 000'),
            ('К списанию', rub_display(total_k)),
            ('Текущий баланс', rub_display(wallet_k)),
            (('После заказа', rub_display(wallet_k - total_k)) if wallet_k >= total_k else ('Не хватает', rub_display(total_k - wallet_k))),
        ]

        callouts = []
        if warnings['ambiguous_ids']:
            callouts.append(_callout(f'Заказ №{warnings["ambiguous_ids"][0]} по этому комментарию ещё уточняется. Новый заказ на ту же цель временно недоступен до завершения проверки.', prefix='⚠️'))
        elif warnings['in_flight_ids']:
            callouts.append(_callout(f'По этому видео и автору уже выполняется заказ №{warnings["in_flight_ids"][0]}.', prefix='ℹ️'))
        elif warnings['has_previous']:
            callouts.append(_callout('Ранее ты уже оформлял заказ на этого автора под этим видео.', prefix='ℹ️'))
        if notice or (repriced and not notice):
            msg = notice or f'Цена обновилась по актуальному тарифу: {rub_display(total_k)}. Проверь и подтверди заказ заново.'
            callouts.append(_callout(msg, prefix='ℹ️'))
        callouts.append(_callout(AMBIGUITY_NOTE))

        rows = []
        if not warnings['ambiguous_ids']:
            if wallet_k >= total_k:
                rows.append([(f'✓ Подтвердить · {rub_display(total_k)}', f'pl:ok:{nonce}', 'success')])
            else:
                rows.append([(f'💳 Пополнить баланс · {rub_display(total_k - wallet_k)}', 'pl:topup:quote', 'primary')])
        rows.append([('✎ Изменить данные', 'pl:step:video', None), ('↶ Количество', 'pl:step:qty', None)])
        rich, plain = compose_screen(
            '♡ Проверь заказ',
            stage=3,
            blocks=[
                _kv_section('Параметры заказа', ('Параметр', 'Значение'), params_tbl),
                _kv_section('Расчёт и баланс', ('Статья', 'Сумма'), pay_tbl, code_values=True),
            ],
            callouts=callouts,
            footer=POLICY_NOTE,
        )
        await self.app.tg.rich(uid, rich, plain, keyboard(*rows))

    async def confirm_quote(self, uid: int, nonce: str) -> None:
        if not self._is_active_for_new_work(uid):
            return await self.app.access(uid)
        ws = self._ws()
        now_ts = int(time.time())
        # Check idempotency if order already exists for this confirm nonce (even after likes_form cleared)
        existing = self.store.conn.execute('SELECT * FROM likes_orders WHERE confirm_nonce=?', (nonce,)).fetchone()
        if existing is not None:
            if int(existing['user_id']) != uid:
                return
            return await self.render_post_confirm(uid, dict(existing))

        form = self.store.get_form(uid, ws)
        if not form or not form['quote_nonce'] or form['quote_nonce'] != nonce:
            if form and form['canonical_video_id'] and form['normalized_username'] and form['quantity']:
                return await self.show_quote(uid, notice='Расчёт устарел. Сформирован новый расчёт — подтверди ещё раз.')
            return await self.provider_intro(uid, notice='Черновик заказа не найден или устарел.')

        if form['quoted_at'] and now_ts - int(form['quoted_at']) > 900:
            return await self.show_quote(uid, notice='Расчёт устарел (прошло более 15 минут). Подтверди заново.')

        qty = int(form['quantity'])
        wallet_k = self.store.wallet_balance_k(uid)
        expected_total = int(form['quoted_total_k'] or 0)
        try:
            order, created = self.store.create_order_reservation(
                uid=uid,
                origin_workspace=ws,
                confirm_nonce=nonce,
                video_url=form['video_url'],
                canonical_video_id=form['canonical_video_id'],
                normalized_username=form['normalized_username'],
                display_username=form['display_username'],
                quantity=qty,
                expected_quote_revision=int(form['quote_revision'] or 0),
                expected_rate_k=int(form['quoted_rate_k'] or 0),
                expected_total_k=expected_total,
                expected_service_id=int(form['quoted_service_id'] or 0),
                now_ts=now_ts,
            )
        except QuoteChangedError as exc:
            return await self.show_quote(uid, notice=str(exc))
        except DuplicateUnknownTargetError as exc:
            return await self.show_quote(uid, notice=str(exc), reuse_nonce=True)
        except LikesStoreError as exc:
            return await self.show_quote(uid, notice=str(exc), reuse_nonce=True)
        except ValueError as exc:
            if 'Insufficient' in str(exc):
                shortage = max(0, expected_total - wallet_k)
                rich, plain = screen(
                    'Не хватает средств',
                    [
                        ('К списанию', rub_display(expected_total)),
                        ('На балансе', rub_display(wallet_k)),
                        ('Не хватает', rub_display(shortage)),
                    ],
                    body=f'К списанию {rub_display(expected_total)}. На балансе {rub_display(wallet_k)}. Не хватает {rub_display(shortage)}. Данные заказа сохранены.',
                )
                return await self.app.tg.rich(
                    uid, rich, plain,
                    keyboard([('💳 Пополнить баланс', 'pl:topup:quote', 'primary')], [('↶ Проверить заказ', 'pl:quote', None)]),
                )
            return await self.show_quote(uid, notice=str(exc), reuse_nonce=True)

        if created:
            self.service.wake()
        await self.render_post_confirm(uid, order)

    async def render_post_confirm(self, uid: int, order: dict) -> None:
        oid = int(order['id'])
        if order['state'] == 'submission_unknown':
            rich, plain = screen(
                '⏳ Уточняем отправку',
                body=(
                    f'Заказ №{oid} проверяется. Сумма {rub_display(int(order["total_k"]))} зарезервирована. '
                    'Повторная отправка сейчас недоступна.'
                ),
            )
        else:
            rich, plain = screen(
                f'✅ Заказ №{oid} принят',
                body=(
                    f'Proxima Likes · {order["display_username"]} · {number(int(order["quantity"]))} лайков. '
                    f'Сумма {rub_display(int(order["total_k"]))}. Статус появится в «Моих заказах».'
                ),
            )
        await self.app.tg.rich(
            uid, rich, plain,
            keyboard([('Открыть заказ', f'pl:o:{oid}:all:0', 'primary')], [('Мои заказы', 'tasks', None)]),
        )

    # ---- Worker Wallet, Top-Ups & History ----

    async def show_wallet(self, uid: int, *, return_target: str = 'wallet', topup_mode: bool = False, notice: str = '') -> None:
        if self._is_blocked(uid):
            return await self.app.access(uid)
        ws = self._ws()
        form = self.store.get_form(uid, ws)
        if topup_mode:
            if not self._is_active_for_new_work(uid):
                return await self.app.access(uid)
            ok, err = self.store.can_create_invoices()
            if not ok:
                notice = notice or err
            self.store.save_form(uid, ws, awaiting_step='', return_target=return_target)
        else:
            return_target = (form or {}).get('return_target') or return_target

        summary = self.store.wallet_summary(uid)
        fields = [
            ('Доступно', rub_display(summary['available_k'])),
            ('Зарезервировано', rub_display(summary['reserved_k'])),
            ('Оплачено и ждёт зачисления', rub_display(summary['pending_topup_k'])),
        ]
        rows = []
        active = self._is_active_for_new_work(uid) and not self._new_orders_restricted(uid)
        can_pay, _ = self.store.can_create_invoices()
        if active and can_pay:
            preset_btns = [(f'{n} ₽', f'pl:buy:{n}', 'primary' if n == 300 else None) for n in TOPUP_PRESETS_RUB]
            preset_btns.append(('Другая сумма', 'pl:buy:custom', None))
            rows.append(preset_btns)
        rows.append([('▤ Операции по балансу', 'pl:ledger:0', None)])
        if topup_mode and return_target in ('quote', 'intro'):
            rows.append([('↶ Назад', 'pl:backtop', None)])
        elif active and self.store.likes_available_for_workers() and not self._new_orders_restricted(uid):
            rows.append([('♡ Proxima Likes · NEW', 'pl:intro', None), HOME_BACK])
        else:
            rows.append(self._safe_expired_return(uid))

        subtitle = (
            'Выбери, сколько рублей зачислить. Crypto Bot покажет сумму оплаты в USDT. '
            'Если планируешь несколько заказов, удобнее пополнить баланс один раз.'
            if (active and can_pay) else 'Состояние твоего баланса Proxima Likes.'
        )
        callouts = [_callout(notice, prefix='ℹ️')] if notice else []
        rich, plain = compose_screen(
            '💳 Баланс Proxima Likes',
            subtitle=subtitle,
            blocks=[_kv_section('Состояние счёта', ('Счёт', 'Сумма'), fields, code_values=True)],
            callouts=callouts,
        )
        await self.app.tg.rich(uid, rich, plain, keyboard(*rows))

    async def prompt_custom_topup(self, uid: int) -> None:
        if not self._is_active_for_new_work(uid):
            return await self.app.access(uid)
        ok, err = self.store.can_create_invoices()
        if not ok or self._new_orders_restricted(uid):
            return await self.show_wallet(uid, notice=err or 'Пополнение недоступно.')
        self.store.save_form(uid, self._ws(), awaiting_step='topup_amount')
        rich, plain = screen(
            '💳 Сумма пополнения',
            subtitle='Отправь сумму в рублях (от 10 до 1 000 000 ₽). Например: 250 или 150.50.',
        )
        await self.app.tg.rich(uid, rich, plain, keyboard([('↶ Назад', 'pl:topup:wallet', None)]))

    async def create_and_show_invoice(self, uid: int, amount_k: int) -> None:
        if not self._is_active_for_new_work(uid):
            return await self.app.access(uid)
        if self._new_orders_restricted(uid):
            return await self.show_wallet(uid, notice='Новые пополнения для этой функции ограничены.')
        try:
            row = await self.service.create_topup_invoice(uid, self._ws(), amount_k)
        except LikesStoreError as exc:
            return await self.show_wallet(uid, topup_mode=True, notice=str(exc))
        await self.render_invoice(uid, int(row['id']))

    async def render_invoice(self, uid: int, topup_id: int, *, refresh: bool = False) -> None:
        if self._is_blocked(uid):
            return await self.app.access(uid)
        row = self.store.get_topup(topup_id)
        if not row or int(row['user_id']) != uid:
            rich, plain = screen('Счёт не найден', subtitle='Этот платёж недоступен.')
            return await self.app.tg.rich(uid, rich, plain, keyboard(self._safe_expired_return(uid)))

        if refresh:
            try:
                row = await self.service.check_topup(topup_id, by_user_id=uid)
            except LikesStoreError as exc:
                return await self.show_wallet(uid, notice=str(exc))

        state = row['state']
        rub = rub_display(int(row['amount_k']))
        form = self.store.get_form(uid, self._ws())

        if state == 'paid_waiting_coverage':
            rich, plain = compose_screen(
                '⏳ Оплата получена',
                blocks=[_kv_section('Детали платежа', ('Поле', 'Значение'), [
                    ('К зачислению', rub),
                    ('Оплачено', f'{row["paid_amount"]} {row["paid_asset"]}'.strip() or 'USDT'),
                    ('Статус', 'Ждёт зачисления'),
                ], code_values=True)],
                callouts=[_callout(
                    f'{rub} ждёт зачисления. Обычно это занимает до 15–30 минут.\n'
                    'Ночью зачисление может занять время до утра. Сообщим, когда сумма появится на балансе.',
                    prefix='ℹ️',
                )],
            )
            return await self.app.tg.rich(
                uid, rich, plain,
                keyboard([('↻ Обновить статус', f'pl:invchk:{topup_id}', 'primary')], [('↶ Баланс', 'pl:wallet', None)]),
            )

        if state == 'credited':
            bal_k = self.store.wallet_balance_k(uid)
            btns = []
            if self._is_active_for_new_work(uid) and form and form['canonical_video_id'] and form['normalized_username'] and form['quantity']:
                btns.append([('▶ Вернуться к заказу', 'pl:quote', 'success')])
            btns.append([('💳 Баланс', 'pl:wallet', None)])
            rich, plain = compose_screen(
                '✅ Баланс пополнен',
                blocks=[_kv_section('Итог зачисления', ('Показатель', 'Сумма'), [
                    ('Зачислено', rub),
                    ('Доступно сейчас', rub_display(bal_k)),
                ], code_values=True)],
                callouts=[_callout(f'Зачислено {rub}. Доступно {rub_display(bal_k)}.', prefix='✅')],
            )
            return await self.app.tg.rich(uid, rich, plain, keyboard(*btns))

        if state in ('expired', 'creation_failed'):
            title = '⌛ Счёт истёк' if state == 'expired' else '× Не удалось создать счёт'
            safe_sub = 'Срок оплаты счёта истёк. Создай новый счёт, если пополнение ещё актуально.' if state == 'expired' else 'Платёжный запрос не подтвердился. Попробуй выставить счёт ещё раз.'
            btns = []
            if self._is_active_for_new_work(uid):
                btns.append([('＋ Создать новый счёт', 'pl:topup:quote' if (form and form['return_target'] == 'quote') else 'pl:topup:wallet', 'primary')])
            btns.append([('↶ Баланс', 'pl:wallet', None)])
            rich, plain = compose_screen(
                title,
                blocks=[_kv_section('Счёт', ('Поле', 'Значение'), [
                    ('Сумма', rub),
                    ('Статус', TOPUP_STATE_LABELS.get(state, state)),
                ], code_values=True)],
                callouts=[_callout(safe_sub, prefix='ℹ️')],
            )
            return await self.app.tg.rich(uid, rich, plain, keyboard(*btns))

        if state in ('review', 'refunded_external'):
            lbl = TOPUP_STATE_LABELS.get(state, state)
            rich, plain = compose_screen(
                f'💳 Счёт №{topup_id}',
                blocks=[_kv_section('Детали счёта', ('Поле', 'Значение'), [
                    ('Статус', lbl),
                    ('Сумма', rub),
                ], code_values=True)],
                callouts=[_callout('Платёж находится на дополнительной проверке. Обратись к администратору.', prefix='ℹ️')],
            )
            return await self.app.tg.rich(uid, rich, plain, keyboard([('↶ Баланс', 'pl:wallet', None)]))

        if state in ('creating', 'creation_unknown') and not row['bot_invoice_url']:
            rich, plain = compose_screen(
                '⏳ Оформляем счёт на пополнение',
                blocks=[_kv_section('Детали счёта', ('Поле', 'Значение'), [
                    ('Сумма', rub),
                    ('Статус', TOPUP_STATE_LABELS.get(state, state)),
                ], code_values=True)],
                callouts=[_callout('Платёжный сервис ещё подтверждает счёт. Нажми «Проверить оплату» через несколько секунд.', prefix='ℹ️')],
            )
            return await self.app.tg.rich(
                uid, rich, plain,
                keyboard([('↻ Проверить оплату', f'pl:invchk:{topup_id}', 'primary')], [('↶ Назад', 'pl:backtop', None)]),
            )

        # open / reconciled creation_unknown with URL
        exp_local = self._fmt_time(row['expires_at'])
        markup = keyboard(
            [('↻ Проверить оплату', f'pl:invchk:{topup_id}', None)],
            [('↶ Назад', 'pl:backtop', None)],
        )
        if row['bot_invoice_url']:
            markup['inline_keyboard'].insert(
                0, [{'text': '↗ Оплатить в Crypto Bot', 'url': row['bot_invoice_url'], 'style': 'success'}],
            )
        rich, plain = compose_screen(
            '💳 Счёт на пополнение',
            blocks=[_kv_section('Параметры оплаты', ('Поле', 'Значение'), [
                ('К зачислению', rub),
                ('Способ оплаты', 'USDT · Crypto Bot'),
                ('Действует до', exp_local),
            ])],
            callouts=[_callout(f'На баланс поступит {rub}. Оплата в USDT через Crypto Bot. Счёт действует до {exp_local}.', prefix='ℹ️')],
        )
        await self.app.tg.rich(uid, rich, plain, markup)

    async def show_ledger(self, uid: int, page: int = 0) -> None:
        if self._is_blocked(uid):
            return await self.app.access(uid)
        items, more = self.store.list_ledger(uid, limit=10, offset=page * 10)
        tbl_rows = []
        for item in items:
            sign = '+' if int(item['delta_k']) > 0 else ''
            dt = self._fmt_time(item['created_at'])
            klabel = LEDGER_KIND_LABELS.get(item['kind'], item['kind'])
            tbl_rows.append((
                dt[:5] + dt[10:],
                klabel,
                f'{sign}{rub_display(int(item["delta_k"]))}',
                rub_display(int(item['resulting_available_k'])),
            ))
        nav = pagination('pl:ledger:', page, more)
        rows = [nav] if nav else []
        rows.append([('↶ Баланс', 'pl:wallet', None)])
        rich, plain = compose_screen(
            '▤ Операции по балансу',
            blocks=[_grid_section(None, ('Дата', 'Операция', 'Сумма', 'Баланс'), tbl_rows, empty='Операций по балансу пока нет.', widths=(11, 16, 11, 10))],
        )
        await self.app.tg.rich(uid, rich, plain, keyboard(*rows))

    async def render_user_order(self, uid: int, order_id: int, *, view: str = 'all', page: int = 0, refresh: bool = False) -> None:
        if self._is_blocked(uid):
            return await self.app.access(uid)
        order = self.store.get_order(order_id)
        if not order or int(order['user_id']) != uid:
            rich, plain = screen('Заказ не найден', subtitle='У тебя нет доступа к этому заказу.')
            return await self.app.tg.rich(uid, rich, plain, keyboard([('↶ Мои заказы', 'tasks', None)]))
        if refresh and order['state'] in ('accepted', 'running', 'review') and order['external_id'] is not None:
            order = await self.service.sync_order(order_id)

        state = order['state']
        status_label = ORDER_STATUS_LABELS.get(state, state)
        deliv = order['delivered']
        if order['delivered_provenance'] in ('reported', 'owner_verified') and deliv is not None:
            deliv_text = number(int(deliv))
        elif order['delivered_provenance'] == 'status_estimate' and deliv is not None:
            deliv_text = f'≈ {number(int(deliv))} (оценка)'
        else:
            deliv_text = '—'
        refund_text = rub_display(int(order['refunded_k'])) if int(order['refunded_k']) > 0 else '—'
        order_tbl = [
            ('Способ', 'Proxima Likes'),
            ('Статус', status_label),
            ('Автор', order['display_username']),
            ('Видео', self._short_video_label(order['video_url'], order['canonical_video_id'])),
        ]
        pay_tbl = [
            ('Заказано', f'{number(int(order["quantity"]))} лайков'),
            ('По данным сервиса', deliv_text),
            ('Сумма заказа', rub_display(int(order['total_k']))),
            ('Возврат', refund_text),
        ]
        rows = []
        if state in ('accepted', 'running') or (state == 'review' and order['external_id'] is not None):
            rows.append([('↻ Обновить', f'pl:oref:{order_id}:{view}:{page}', 'primary')])
        elif state in ('reserved', 'waiting_supplier_balance'):
            rows.append([('× Отменить и вернуть', f'pl:ocxl:{order_id}:{view}:{page}', 'danger')])
        back_cb = f'local_orders:{view}:{page}' if view != 'all' else (
            f'bot_tasks:{page}' if self._owner(uid) else (f'tasks_page:{page}' if page else 'tasks')
        )
        rows.append([('↶ Мои заказы', back_cb, None)])
        rich, plain = compose_screen(
            f'♡ Заказ №{order_id}',
            subtitle=f'Создан: {self._fmt_time(order["created_at"])}',
            blocks=[
                _kv_section('Параметры заказа', ('Параметр', 'Значение'), order_tbl),
                _kv_section('Выполнение и оплата', ('Показатель', 'Итог'), pay_tbl, code_values=True),
            ],
        )
        await self.app.tg.rich(uid, rich, plain, keyboard(*rows))

    # ---- Worker Text Input ----

    async def handle_user_input(self, uid: int, text: str) -> bool:
        """Consume text when likes_form.awaiting_step is active; leave Tokora drafts untouched."""
        ws = self._ws()
        form = self.store.get_form(uid, ws)
        step = (form or {}).get('awaiting_step') or ''
        if not step:
            return False
        if not self._is_active_for_new_work(uid):
            self.store.clear_form_awaiting(uid, ws)
            await self.app.access(uid)
            return True

        if step == 'topup_amount':
            if self._new_orders_restricted(uid):
                self.store.clear_form_awaiting(uid, ws)
                await self.show_wallet(uid, notice='Пополнение недоступно.')
                return True
            try:
                amt_k = exact_rub_k(text)
            except ValueError:
                await self.show_wallet(uid, topup_mode=True, notice='Укажи корректную сумму в рублях (например, 150 или 250.50).')
                return True
            self.store.clear_form_awaiting(uid, ws)
            await self.create_and_show_invoice(uid, amt_k)
            return True

        if step == 'video':
            try:
                canon_url, canon_id, _ = await resolve_tiktok_video_input(text, session=self.service.session)
            except InputValidationError as exc:
                await self.show_step(uid, 'video', error=str(exc))
                return True
            self.store.save_form(
                uid, ws,
                video_url=canon_url, canonical_video_id=canon_id,
                awaiting_step='username' if not (form and form['normalized_username']) else '',
                quote_nonce='',
            )
            if form and form['normalized_username'] and form['quantity']:
                await self.show_quote(uid)
            else:
                await self.show_step(uid, 'username')
            return True

        if step == 'username':
            try:
                norm, disp = validate_comment_author(text)
            except InputValidationError as exc:
                await self.show_step(uid, 'username', error=str(exc))
                return True
            self.store.save_form(
                uid, ws,
                display_username=disp, normalized_username=norm,
                awaiting_step='qty' if not (form and form['quantity']) else '',
                quote_nonce='',
            )
            if form and form['canonical_video_id'] and form['quantity']:
                await self.show_quote(uid)
            else:
                await self.show_step(uid, 'qty')
            return True

        if step == 'qty':
            clean = text.strip().replace(' ', '')
            if not clean.isdigit():
                await self.show_step(uid, 'qty', error='Введи целое число лайков.')
                return True
            qty = int(clean)
            s = self.store.settings()
            lo, hi = int(s['catalog_min_qty']), int(s['catalog_max_qty'])
            if not lo <= qty <= hi:
                await self.show_step(uid, 'qty', error=f'Допустимо от {number(lo)} до {number(hi)}.')
                return True
            self.store.save_form(uid, ws, quantity=qty, awaiting_step='', quote_nonce='')
            await self.show_quote(uid)
            return True

        return False

    # ---- Owner Console (Boost Likes) ----

    async def admin_dashboard(self, uid: int, *, notice: str = '') -> None:
        if not self._owner(uid):
            return
        self._admin_drafts.pop(uid, None)
        self._secret_prompt = None
        self.store.clear_pending_key_prompt()
        s = self.store.settings()
        cov = self.store.coverage_summary()
        bal_str = 'Не проверен'
        if cov['balance_k'] is not None:
            bal_str = f'{rub_display(cov["balance_k"])} · {self._fmt_time(cov["balance_checked_at"])}'
            if cov['balance_stale']:
                bal_str += ' (устарел)'

        res_rows = [
            ('Баланс Boost', bal_str),
            ('На балансах траферов', rub_display(cov['available_liability_k'])),
            ('В бронях заказов', rub_display(cov['reserved_liability_k'])),
            ('Нужно держать на Boost', rub_display(cov['required_provider_k'])),
            ('Свободный резерв', rub_display(cov['free_coverage_k'])),
        ]
        if cov['unresolved_exposure_k'] > 0:
            res_rows.append(('В отправке / сверке', rub_display(cov['unresolved_exposure_k'])))

        rate_rows = [
            ('Ждут зачисления', f'{rub_display(cov["pending_topups_k"])} · {cov["pending_topups_count"]} плат.'),
            ('Не хватает для зачисл.', rub_display(cov['pending_shortage_k'])),
            ('Цена траферу', f'{rate_display(int(s["retail_rate_k"]))} / 1 000'),
            ('Тариф Boost', f'{rate_display(int(s["catalog_supplier_rate_k"]))} / 1 000' if s['catalog_supplier_rate_k'] else 'Не проверен'),
            ('Приём заказов', 'Включён' if s['enabled'] else 'Приостановлен'),
        ]

        warnings = []
        if cov['current_shortage_k'] > 0:
            warnings.append(f'⚠️ На Boost не хватает {rub_display(cov["current_shortage_k"])} под текущие обязательства.')
        if cov['pending_shortage_k'] > 0:
            warnings.append(f'⚠️ Для зачисления всех оплаченных пополнений нужно добавить {rub_display(cov["pending_shortage_k"])}.')
        if not cov['allocation_ready']:
            warnings.append('⚠️ Баланс Boost не проверен. Автозачисление ждёт сверки.')
        if s['balance_error']:
            warnings.append(f'⚠️ Последняя ошибка Boost: {s["balance_error"]}')
        if self.store.margin_requires_ack(s):
            warnings.append('⚠️ Розничная цена не превышает тариф Boost. Подтверди маржу в настройках.')

        callouts = []
        if warnings:
            callouts.append(_callout('\n'.join(warnings)))
        if notice:
            callouts.append(_callout(notice, prefix='ℹ️'))

        rows = [
            [('Заказы', 'pl:adm:orders:all:0', 'primary'), ('Пополнения', 'pl:adm:topups:waiting:0', None)],
            [('Балансы траферов', 'pl:adm:bals:0', None), ('Оборот и маржа', 'pl:adm:stats:today', None)],
            [('Настройки', 'pl:adm:set', None), ('↻ Проверить баланс', 'pl:adm:refresh', None)],
            [('↶ Панель TikTok', 'admin', None)],
        ]
        rich, plain = compose_screen(
            '♡ Boost Likes',
            blocks=[
                _kv_section('Баланс и резерв', ('Показатель', 'Сумма'), res_rows, code_values=True),
                _kv_section('Пополнения и тарифы', ('Параметр', 'Значение'), rate_rows, code_values=True),
            ],
            callouts=callouts,
        )
        await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard(*rows))

    async def admin_orders(self, uid: int, *, flt: str = 'all', page: int = 0, user_id: int | None = None) -> None:
        if not self._owner(uid):
            return
        self._admin_drafts.pop(uid, None)
        self._secret_prompt = None
        self.store.clear_pending_key_prompt()
        items, more = self.store.list_orders(user_id=user_id, owner_filter=flt, limit=10, offset=page * 10)
        if user_id is not None:
            rows = []
            nav_prefix = f'pl:adm:uo:{user_id}:'
            back_btn = ('↶ К балансу трафера', f'pl:adm:u:{user_id}', None)
            title = f'Заказы трафера · {self.service._worker_label(user_id)}'
        else:
            flt_row = [(label, f'pl:adm:orders:{key}:0', 'primary' if key == flt else None) for key, label in ORDERS_FILTERS]
            rows = [flt_row[:3], flt_row[3:]]
            nav_prefix = f'pl:adm:orders:{flt}:'
            back_btn = ('↶ Boost Likes', 'pl:adm:dash', None)
            title = '▤ Заказы Boost Likes'
        tbl_rows = []
        for it in items:
            st_label = ORDER_STATUS_LABELS.get(it['state'], it['state'])
            w_label = self.service._worker_label(int(it['user_id']))
            tbl_rows.append((
                f'№{it["id"]}',
                f'{w_label} · {it["display_username"]}',
                f'{number(int(it["quantity"]))} · {rub_display(int(it["total_k"]))}',
                st_label,
            ))
            rows.append([(f'№{it["id"]} · {it["display_username"]} · {st_label}', f'pl:adm:o:{it["id"]}:{flt}:{page}', None)])
        nav = pagination(nav_prefix, page, more)
        if nav:
            rows.append(nav)
        rows.append([back_btn])
        rich, plain = compose_screen(
            title,
            blocks=[_grid_section(None, ('№', 'Трафер · Автор', 'Кол-во / ₽', 'Статус'), tbl_rows, empty='Заказов в этом фильтре нет.', widths=(5, 13, 11, 10))],
        )
        await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard(*rows))

    async def admin_order_detail(self, uid: int, order_id: int, *, flt: str = 'all', page: int = 0, notice: str = '') -> None:
        if not self._owner(uid):
            return
        self._admin_drafts.pop(uid, None)
        order = self.store.get_order(order_id)
        if not order:
            return await self.admin_orders(uid, flt=flt, page=page)
        worker_label = self.service._worker_label(int(order['user_id']))
        deliv_str = '—'
        if order['delivered'] is not None:
            tag = 'API' if order['delivered_provenance'] == 'reported' else ('аудит' if order['delivered_provenance'] == 'owner_verified' else '≈ оценка')
            deliv_str = f'{number(int(order["delivered"]))} ({tag})'
        if order['charge_k'] is not None:
            cost_str = f'{rub_display(int(order["charge_k"]))} (факт)'
            cost_val = int(order['charge_k'])
        else:
            cost_str = f'≈ {rub_display(int(order["estimated_supplier_cost_k"]))} (оценка)'
            cost_val = int(order['estimated_supplier_cost_k'])

        margin_str = '—'
        if order['state'] in ('completed', 'partial_settled'):
            margin_k = int(order['retained_k']) - cost_val
            prefix = '' if order['charge_k'] is not None else '≈ '
            margin_str = prefix + rub_display(margin_k)

        price_ref = rub_display(int(order['total_k']))
        if int(order['refunded_k']) > 0:
            price_ref += f' · возврат {rub_display(int(order["refunded_k"]))}'

        order_rows = [
            ('Локальный №', str(order['id'])),
            ('Трафер и ID', f'{worker_label} · {order["user_id"]}'),
            ('Создан', self._fmt_time(order['created_at'])),
            ('Статус', ORDER_STATUS_LABELS.get(order['state'], order['state'])),
            ('Видео', self._short_video_label(order['video_url'], order['canonical_video_id'])),
            ('Автор', order['display_username']),
        ]
        fin_rows = [
            ('Запрошено', number(int(order['quantity']))),
            ('Подтверждено API', deliv_str),
            ('Цена и возврат', price_ref),
            ('Внешний ID', str(order['external_id']) if order['external_id'] is not None else '—'),
            ('Стоимость Boost', cost_str),
            ('Маржа', margin_str),
            ('Последняя сверка', self._fmt_time(order['last_checked_at'])),
        ]
        callouts = []
        if order['review_reason'] or order['last_error']:
            callouts.append(_callout(f'Причина / заметка: {order["review_reason"] or order["last_error"]}', prefix='⚠️'))
        if order['settle_note']:
            callouts.append(_callout(f'Решение аудита: {order["settle_note"]}', prefix='ℹ️'))
        if notice:
            callouts.append(_callout(notice, prefix='ℹ️'))

        rows = []
        st = order['state']
        if order['external_id'] is not None and st in ('accepted', 'running', 'review'):
            rows.append([('Обновить статус', f'pl:adm:osync:{order_id}:{flt}:{page}', 'primary')])
        if st in ('submission_unknown', 'review', 'accepted', 'running'):
            rows.append([('Сверить отправку / решить', f'pl:adm:orev:{order_id}:{flt}:{page}', None)])
        if st in ('reserved', 'waiting_supplier_balance'):
            rows.append([('× Отменить и вернуть', f'pl:adm:ocxl:{order_id}:{flt}:{page}', 'danger')])
        rows.append([('↶ Заказы', f'pl:adm:orders:{flt}:{page}', None)])
        rich, plain = compose_screen(
            f'♡ Заказ Boost Likes №{order_id}',
            blocks=[
                _kv_section('Параметры заказа', ('Поле', 'Значение'), order_rows),
                _kv_section('Выполнение и расчёт', ('Показатель', 'Итог'), fin_rows, code_values=True),
            ],
            callouts=callouts,
        )
        await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard(*rows))

    async def admin_order_review_menu(self, uid: int, order_id: int, flt: str = 'all', page: int = 0) -> None:
        if not self._owner(uid):
            return
        order = self.store.get_order(order_id)
        if not order:
            return await self.admin_orders(uid, flt=flt, page=page)
        rows = []
        if order['external_id'] is None:
            rows.append([('🔗 Привязать внешний ID', f'pl:adm:obind:{order_id}', 'primary')])
            rows.append([('× Подтвердить отклонение и возврат', f'pl:adm:ores:{order_id}:cancel', 'danger')])
        else:
            rows.append([('✓ Закрыть как выполненный', f'pl:adm:ores:{order_id}:complete', 'primary')])
            rows.append([('◐ Закрыть частично', f'pl:adm:ores:{order_id}:partial', None)])
            rows.append([('× Закрыть с полным возвратом', f'pl:adm:ores:{order_id}:cancel', 'danger')])
        rows.append([('↶ К заказу', f'pl:adm:o:{order_id}:{flt}:{page}', None)])
        rich, plain = compose_screen(
            f'Сверка заказа №{order_id}',
            blocks=[_kv_section('Сводка заказа', ('Поле', 'Значение'), [
                ('Статус', ORDER_STATUS_LABELS.get(order['state'], order['state'])),
                ('Сумма', rub_display(int(order['total_k']))),
                ('Внешний ID', str(order['external_id']) if order['external_id'] is not None else '—'),
            ], code_values=True)],
            callouts=[_callout('Все финансовые решения требуют явного подтверждения и комментария аудита.', prefix='⚠️')],
        )
        await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard(*rows))

    async def admin_topups(self, uid: int, *, flt: str = 'waiting', page: int = 0, user_id: int | None = None) -> None:
        if not self._owner(uid):
            return
        self._admin_drafts.pop(uid, None)
        self._secret_prompt = None
        self.store.clear_pending_key_prompt()
        items, more = self.store.list_topups(filter_key=flt, user_id=user_id, limit=10, offset=page * 10)
        if user_id is not None:
            rows = []
            nav_prefix = f'pl:adm:ut:{user_id}:'
            back_row = [('↶ К балансу трафера', f'pl:adm:u:{user_id}', None)]
            title = f'Пополнения трафера · {self.service._worker_label(user_id)}'
        else:
            flt_row = [(label, f'pl:adm:topups:{key}:0', 'primary' if key == flt else None) for key, label in TOPUPS_FILTERS]
            rows = [flt_row[:3], flt_row[3:]]
            nav_prefix = f'pl:adm:topups:{flt}:'
            back_row = [('↶ Boost Likes', 'pl:adm:dash', None)]
            title = '💳 Пополнения Proxima Likes'
        tbl_rows = []
        for it in items:
            w_label = self.service._worker_label(int(it['user_id']))
            st_lbl = TOPUP_STATE_LABELS.get(it['state'], it['state'])
            net_tag = ' [T]' if it['network'] == 'testnet' else ''
            tbl_rows.append((
                f'№{it["id"]}{net_tag}',
                w_label,
                rub_display(int(it['amount_k'])),
                st_lbl,
            ))
            rows.append([(f'№{it["id"]} · {rub_display(int(it["amount_k"]))} · {st_lbl}', f'pl:adm:t:{it["id"]}:{flt}:{page}', None)])
        nav = pagination(nav_prefix, page, more)
        if nav:
            rows.append(nav)
        if user_id is None:
            rows.append([('↻ Проверить Boost и зачислить', 'pl:adm:refresh', None)])
        rows.append(back_row)
        rich, plain = compose_screen(
            title,
            blocks=[_grid_section(None, ('№', 'Трафер', 'Сумма', 'Статус'), tbl_rows, empty='Платежей в этом фильтре нет.', widths=(7, 11, 9, 10))],
        )
        await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard(*rows))

    async def admin_topup_detail(self, uid: int, topup_id: int, *, flt: str = 'waiting', page: int = 0, notice: str = '') -> None:
        if not self._owner(uid):
            return
        self._admin_drafts.pop(uid, None)
        row = self.store.get_topup(topup_id)
        if not row:
            return await self.admin_topups(uid, flt=flt, page=page)
        cov = self.store.coverage_summary(network=row['network'])
        w_label = self.service._worker_label(int(row['user_id']))
        fee_str = f'{row["fee_amount"]} {row["fee_asset"]}'.strip() if row['fee_amount'] else 'Неизвестна'
        paid_str = f'{row["paid_amount"]} {row["paid_asset"]}'.strip() if row['paid_amount'] else '—'
        pay_rows = [
            ('Трафер и ID', f'{w_label} · {row["user_id"]}'),
            ('Сумма в рублях', rub_display(int(row['amount_k']))),
            ('Оплачено', paid_str),
            ('Комиссия Crypto Pay', fee_str),
        ]
        state_rows = [
            ('ID счёта / сеть', f'{row["external_invoice_id"] or "—"} · {row["network"]}'),
            ('Оплачен', self._fmt_time(row['paid_at'])),
            ('Статус', TOPUP_STATE_LABELS.get(row['state'], row['state'])),
            ('Свободный резерв Boost', rub_display(cov['free_coverage_k'])),
        ]
        callouts = []
        if row['review_reason']:
            callouts.append(_callout(f'Причина сверки: {row["review_reason"]}', prefix='⚠️'))
        if row['refund_note']:
            callouts.append(_callout(f'Внешний возврат: {row["refund_note"]}', prefix='ℹ️'))
        if notice:
            callouts.append(_callout(notice, prefix='ℹ️'))
        rows = []
        if row['state'] in ('open', 'creation_unknown', 'expired'):
            rows.append([('Проверить оплату', f'pl:adm:tchk:{topup_id}:{flt}:{page}', 'primary')])
        if row['state'] == 'paid_waiting_coverage':
            rows.append([('Проверить Boost и зачислить', f'pl:adm:tcred:{topup_id}:{flt}:{page}', 'primary')])
        if row['state'] in ('paid_waiting_coverage', 'review'):
            rows.append([('Зафиксировать внешний возврат', f'pl:adm:tref:{topup_id}', 'danger')])
        rows.append([('↶ Пополнения', f'pl:adm:topups:{flt}:{page}', None)])
        rich, plain = compose_screen(
            f'💳 Пополнение №{topup_id}',
            blocks=[
                _kv_section('Данные платежа', ('Поле', 'Значение'), pay_rows, code_values=True),
                _kv_section('Состояние и резерв', ('Параметр', 'Значение'), state_rows, code_values=True),
            ],
            callouts=callouts,
        )
        await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard(*rows))

    async def admin_balances(self, uid: int, *, search: str = '', page: int = 0) -> None:
        if not self._owner(uid):
            return
        self._admin_drafts.pop(uid, None)
        self._secret_prompt = None
        self.store.clear_pending_key_prompt()
        items, more = self.store.list_worker_wallets(search=search, limit=10, offset=page * 10)
        tbl_rows = []
        rows = [[('🔍 Поиск по ID / @handle', 'pl:adm:bsearch', 'primary')]]
        for item in items:
            lbl = '@' + item['username'].lstrip('@') if item['username'] else (item['full_name'] or f'ID {item["user_id"]}')
            tbl_rows.append((
                lbl,
                str(item['user_id']),
                rub_display(item['available_k']),
                rub_display(item['reserved_k']),
            ))
            rows.append([(f'{lbl} · {rub_display(item["available_k"])}', f'pl:adm:u:{item["user_id"]}', None)])
        nav = pagination('pl:adm:bals:', page, more)
        if nav:
            rows.append(nav)
        rows.append([('↶ Boost Likes', 'pl:adm:dash', None)])
        title = f'👛 Балансы траферов · поиск: {search}' if search else '👛 Балансы траферов'
        rich, plain = compose_screen(
            title,
            blocks=[_grid_section(None, ('Трафер', 'ID', 'Доступно', 'Бронь'), tbl_rows, empty='Балансы ещё пусты.', widths=(11, 10, 9, 9))],
        )
        await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard(*rows))

    async def admin_worker_card(self, uid: int, target_uid: int, *, notice: str = '') -> None:
        if not self._owner(uid):
            return
        self._admin_drafts.pop(uid, None)
        summary = self.store.wallet_summary(target_uid)
        w_label = self.service._worker_label(target_uid)
        fields = [
            ('Трафер и ID', f'{w_label} · {target_uid}'),
            ('Доступно', rub_display(summary['available_k'])),
            ('Зарезервировано', rub_display(summary['reserved_k'])),
            ('Оплачено и ждёт', rub_display(summary['pending_topup_k'])),
            ('Зачислено всего', rub_display(summary['credited_total_k'])),
            ('Потрачено на заказы', rub_display(summary['spent_orders_k'])),
            ('Возвраты', rub_display(summary['refunded_total_k'])),
        ]
        ledger, _ = self.store.list_ledger(target_uid, limit=5, offset=0)
        led_rows = [
            (
                self._fmt_time(l['created_at'])[:5] + self._fmt_time(l['created_at'])[10:],
                LEDGER_KIND_LABELS.get(l['kind'], l['kind']),
                ('+' if l['delta_k'] > 0 else '') + rub_display(int(l['delta_k'])),
            )
            for l in ledger
        ]
        rows = [
            [('± Корректировка баланса', f'pl:adm:uadj:{target_uid}', 'primary')],
            [('Операции', f'pl:adm:ul:{target_uid}:0', None), ('Заказы', f'pl:adm:uo:{target_uid}:0', None), ('Пополнения', f'pl:adm:ut:{target_uid}:0', None)],
            [('↶ Балансы траферов', 'pl:adm:bals:0', None)],
        ]
        callouts = [_callout(notice, prefix='ℹ️')] if notice else []
        rich, plain = compose_screen(
            f'💳 Баланс · {w_label}',
            blocks=[
                _kv_section('Финансовая сводка', ('Показатель', 'Сумма'), fields, code_values=True),
                _grid_section('Последние операции', ('Дата', 'Операция', 'Сумма'), led_rows, empty='Нет операций.', widths=(11, 14, 10)),
            ],
            callouts=callouts,
        )
        await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard(*rows))

    async def admin_worker_ledger(self, uid: int, target_uid: int, *, page: int = 0) -> None:
        if not self._owner(uid):
            return
        w_label = self.service._worker_label(target_uid)
        items, more = self.store.list_ledger(target_uid, limit=10, offset=page * 10)
        tbl_rows = []
        notes = []
        for item in items:
            sign = '+' if int(item['delta_k']) > 0 else ''
            dt = self._fmt_time(item['created_at'])
            klabel = LEDGER_KIND_LABELS.get(item['kind'], item['kind'])
            tbl_rows.append((
                dt[:5] + dt[10:],
                klabel,
                f'{sign}{rub_display(int(item["delta_k"]))}',
                rub_display(int(item['resulting_available_k'])),
            ))
            if item['reason']:
                notes.append(f'{dt}: {item["reason"]}')
        nav = pagination(f'pl:adm:ul:{target_uid}:', page, more)
        rows = [nav] if nav else []
        rows.append([('↶ К балансу трафера', f'pl:adm:u:{target_uid}', None)])
        callouts = [_callout('\n'.join(notes[:5]), prefix='ℹ️')] if notes else []
        rich, plain = compose_screen(
            f'▤ Операции · {w_label}',
            blocks=[_grid_section(None, ('Дата', 'Операция', 'Сумма', 'Баланс'), tbl_rows, empty='Операций пока нет.', widths=(11, 13, 10, 9))],
            callouts=callouts,
        )
        await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard(*rows))

    async def admin_statistics(self, uid: int, *, period: str = 'today') -> None:
        if not self._owner(uid):
            return
        self._admin_drafts.pop(uid, None)
        self._secret_prompt = None
        self.store.clear_pending_key_prompt()
        stats = self.store.statistics(period=period, timezone_name=self.app.cfg.timezone_name)
        deliv_str = f'{number(stats["delivered_reported"])} API / ≈ {number(stats["delivered_estimated"])}'
        paid_str = f'{stats["paid_topups_count"]} · {rub_display(stats["paid_topups_rub_k"])}'
        if stats['paid_by_asset']:
            paid_str += ' (' + ', '.join(f'{v} {k}' for k, v in stats['paid_by_asset'].items()) + ')'
        cost_str = f'{rub_display(stats["confirmed_cost_k"])} факт'
        if stats['estimated_cost_k'] > 0:
            cost_str += f' + ≈ {rub_display(stats["estimated_cost_k"])} оц.'
        if stats['missing_cost_orders'] > 0:
            cost_str += f' (без данных: {stats["missing_cost_orders"]})'
        margin_str = f'{rub_display(stats["confirmed_margin_k"])} факт / ≈ {rub_display(stats["indicative_margin_k"])}'
        fees_str = ', '.join(f'{v} {k}' for k, v in stats['fees_by_asset'].items()) if stats['fees_by_asset'] else 'Нет данных'

        vol_rows = [
            ('Создано заказов', number(stats['created_orders'])),
            ('Заказано лайков', number(stats['ordered_likes'])),
            ('Подтверждено / оц.', deliv_str),
            ('Оплачены пополн.', paid_str),
            ('Зачислено траферам', f'{stats["credited_count"]} · {rub_display(stats["credited_k"])}'),
        ]
        fin_rows = [
            ('Оборот до возвратов', rub_display(stats['turnover_k'])),
            ('Возвраты', rub_display(stats['refunds_k'])),
            ('Выручка закрытых', rub_display(stats['revenue_k'])),
            ('Себестоимость Boost', cost_str),
            ('Валовая маржа', margin_str),
            ('Комиссии Crypto Pay', fees_str),
        ]
        rev_rows = [
            ('Заказы к сверке', f'{stats["review_orders_count"]} · {rub_display(stats["review_orders_k"])}'),
            ('Пополнения к сверке', f'{stats["review_topups_count"]} · {rub_display(stats["review_topups_k"])}'),
        ]
        p_row = [(label, f'pl:adm:stats:{key}', 'primary' if key == period else None) for key, label in STATS_PERIODS]
        rows = [p_row, [('↶ Boost Likes', 'pl:adm:dash', None)]]
        rich, plain = compose_screen(
            f'📊 Оборот и маржа · {stats["period_label"]}',
            subtitle=f'Часовой пояс: {stats["timezone"]}',
            blocks=[
                _kv_section('Заказы и пополнения', ('Показатель', 'Значение'), vol_rows, code_values=True),
                _kv_section('Выручка и маржа', ('Показатель', 'Сумма'), fin_rows, code_values=True),
                _kv_section('Требуют сверки', ('Раздел', 'Объём'), rev_rows, code_values=True),
            ],
        )
        await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard(*rows))

    async def admin_settings(self, uid: int, *, notice: str = '') -> None:
        if not self._owner(uid):
            return
        self._admin_drafts.pop(uid, None)
        now_ts = int(time.time())
        s = self.store.settings()
        boost_meta = self.store.credential_meta(s['boost_cred_rev'])
        cp_meta = self.store.credential_meta(s['cp_cred_rev'])
        soft_cap = volume_maximum(self.app.db.order_volume_caps(), 'likesPerItem')
        boost_state = f'Настроен ({boost_meta["fingerprint"]} · {boost_meta["account_scope"]})' if boost_meta else 'Отсутствует'
        cp_state = f'Настроен ({cp_meta["fingerprint"]} · {s["cp_bot_name"] or cp_meta["network"]})' if cp_meta else 'Отсутствует'
        cat_range = f'{number(int(s["catalog_min_qty"]))} – {number(int(s["catalog_max_qty"]))}'
        sup_rate = f'{rate_display(int(s["catalog_supplier_rate_k"]))} / 1 000' if s['catalog_supplier_rate_k'] else 'Не проверен'
        last_check = max(int(s['catalog_checked_at'] or 0), int(s['cp_checked_at'] or 0))
        tariffs_rows = [
            ('Приём заказов', 'Включён' if s['enabled'] else 'Приостановлен'),
            ('Цена траферу', f'{rate_display(int(s["retail_rate_k"]))} / 1 000'),
            ('Тариф Boost', sup_rate),
            ('Объём (каталог)', cat_range),
            ('Лимит Proxima Soft', f'{soft_cap} на комм.'),
        ]
        conn_rows = [
            ('API Boost', boost_state),
            ('API Crypto Pay', cp_state),
            ('Сеть Crypto Pay', s['cp_network']),
            ('Проверка API', self._fmt_time(last_check)),
        ]
        toggle_label = '⏸ Приостановить заказы' if s['enabled'] else '▶ Включить приём заказов'
        other_net = 'testnet' if s['cp_network'] == 'mainnet' else 'mainnet'
        rows = [
            [('Цена для трафера', 'pl:adm:srate', None), ('Предел Proxima Soft', 'adm:vfield:likesPerItem', None)],
            [('Токен Boost', 'pl:adm:sboost', None), ('Токен Crypto Pay', 'pl:adm:scp', None)],
            [('↻ Проверить API', 'pl:adm:stest', 'primary'), (f'Сеть → {other_net}', f'pl:adm:snet:{other_net}', None)],
        ]
        callouts = []
        pending_db = self.store.pending_key_prompt(now_ts)
        if pending_db and pending_db.get('kind') in ('boost', 'cp'):
            kname = 'API-ключ Boost' if pending_db['kind'] == 'boost' else 'токен Crypto Pay'
            callouts.append(_callout(f'Ожидается {kname}. Просто отправь его следующим сообщением в этот чат.', prefix='🔑'))
            rows.append([('× Отменить ввод токена', 'pl:adm:scxl', None)])
        if self.store.margin_requires_ack(s):
            callouts.append(_callout('Розничная цена не превышает тариф Boost. Подтверди маржу перед включением приёма.', prefix='⚠️'))
            rows.append([('⚠️ Подтвердить текущую маржу', 'pl:adm:sack', 'danger')])
        if notice:
            callouts.append(_callout(notice, prefix='ℹ️'))
        rows.append([(toggle_label, 'pl:adm:stoggle', None)])
        rows.append([('↶ Boost Likes', 'pl:adm:dash', None)])
        rich, plain = compose_screen(
            '⚙️ Boost Likes · настройки',
            blocks=[
                _kv_section('Тарифы и лимиты', ('Параметр', 'Значение'), tariffs_rows),
                _kv_section('Подключения и сеть', ('Сервис', 'Состояние'), conn_rows),
            ],
            callouts=callouts,
        )
        await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard(*rows))

    # ---- Owner Text Input & Confirmations ----

    async def handle_admin_input(self, uid: int, text: str) -> bool:
        if not self._owner(uid):
            return False
        draft = self._admin_drafts.get(uid)
        if not draft:
            return False
        kind = draft.get('kind')
        raw = text.strip()

        if kind == 'rate':
            try:
                rate_k = exact_rub_k(raw)
                s = self.store.set_retail_rate(rate_k, confirm_loss=False, now_ts=int(time.time()))
            except LossRateConfirmationRequired as exc:
                tok = token_hex(6)
                self._pending_confirm_tokens[(uid, tok)] = {'kind': 'rate_loss', 'rate_k': rate_k}
                self._admin_drafts.pop(uid, None)
                rich, plain = screen('⚠️ Низкий или отрицательный тариф', body=h(str(exc)) + '\n\nПодтвердить установку убыточной/нулевой маржи?')
                await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard(
                    [('Подтвердить тариф', f'pl:adm:cfm:{tok}', 'danger')],
                    [('↶ Назад', 'pl:adm:set', None)],
                ))
                return True
            except LikesStoreError as exc:
                rich, plain = screen('Цена для трафера', subtitle=str(exc))
                await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard([('↶ Назад', 'pl:adm:set', None)]))
                return True
            self._admin_drafts.pop(uid, None)
            await self.admin_settings(uid, notice=f'Тариф обновлён: {rate_display(int(s["retail_rate_k"]))} за 1 000.')
            return True

        if kind == 'bsearch':
            self._admin_drafts.pop(uid, None)
            await self.admin_balances(uid, search=raw, page=0)
            return True

        if kind == 'obind':
            oid = int(draft['order_id'])
            if not raw.isdigit() or int(raw) <= 0:
                rich, plain = screen(f'Привязка ID к заказу №{oid}', subtitle='Введи положительный целочисленный внешний ID заказа.')
                await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard([('↶ К заказу', f'pl:adm:o:{oid}', None)]))
                return True
            ext_id = int(raw)
            self._admin_drafts.pop(uid, None)
            try:
                info = await self.service.inspect_candidate_external_order(oid, ext_id)
            except (LikesStoreError, BoostApiError) as exc:
                await self.admin_order_detail(uid, oid, notice=str(exc))
                return True
            if not info['unused']:
                await self.admin_order_detail(uid, oid, notice=f'ID {ext_id} уже привязан к заказу №{info["duplicate_order_id"]}.')
                return True
            tok = token_hex(6)
            t_msg = 'Цель подтверждена списком API' if info['target_verified'] else 'Цель НЕ подтверждена API (требуется документированный аудит)'
            q_msg = 'Количество совпадает' if info['qty_verified'] else 'Количество не проверено'
            if not info['target_verified']:
                self._admin_drafts[uid] = {
                    'kind': 'obind_note', 'order_id': oid, 'ext_id': ext_id,
                    'obs': info['status_obs'], 't_msg': t_msg, 'q_msg': q_msg,
                }
                fields = [
                    ('Внешний ID', str(ext_id)),
                    ('Статус Boost', info['status_obs']['raw_status']),
                    ('Совпадение цели', t_msg),
                    ('Совпадение количества', q_msg),
                ]
                rich, plain = screen(
                    f'⚠️ Ручное подтверждение ID для №{oid}',
                    fields,
                    subtitle='Цель не подтверждена списком API. Введи комментарий аудита (минимум 3 символа) перед привязкой.',
                )
                await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard([('↶ Отмена', f'pl:adm:o:{oid}', None)]))
                return True
            self._pending_confirm_tokens[(uid, tok)] = {'kind': 'bind', 'order_id': oid, 'ext_id': ext_id, 'obs': info['status_obs'], 'note': ''}
            fields = [
                ('Внешний ID', str(ext_id)),
                ('Статус Boost', info['status_obs']['raw_status']),
                ('Совпадение цели', t_msg),
                ('Совпадение количества', q_msg),
            ]
            rich, plain = screen(f'Подтвердить привязку к №{oid}', fields)
            await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard(
                [('✓ Привязать внешний ID', f'pl:adm:cfm:{tok}', 'danger')],
                [('↶ Отмена', f'pl:adm:o:{oid}', None)],
            ))
            return True

        if kind == 'obind_note':
            oid = int(draft['order_id'])
            if len(raw) < 3:
                rich, plain = screen(f'Аудит привязки к №{oid}', subtitle='Укажи осмысленный комментарий (минимум 3 символа).')
                await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard([('↶ Отмена', f'pl:adm:o:{oid}', None)]))
                return True
            tok = token_hex(6)
            self._pending_confirm_tokens[(uid, tok)] = {
                'kind': 'bind', 'order_id': oid, 'ext_id': int(draft['ext_id']),
                'obs': draft['obs'], 'note': raw,
            }
            self._admin_drafts.pop(uid, None)
            fields = [
                ('Внешний ID', str(draft['ext_id'])),
                ('Статус Boost', draft['obs']['raw_status']),
                ('Совпадение цели', draft['t_msg']),
                ('Комментарий аудита', raw),
            ]
            rich, plain = screen(f'Подтвердить привязку к №{oid}', fields)
            await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard(
                [('✓ Привязать внешний ID', f'pl:adm:cfm:{tok}', 'danger')],
                [('↶ Отмена', f'pl:adm:o:{oid}', None)],
            ))
            return True

        if kind == 'oresolve':
            oid = int(draft['order_id'])
            outcome = draft['outcome']
            step = draft.get('step', 'note')
            if outcome == 'partial' and step == 'retained':
                try:
                    ret_k = exact_rub_k(raw)
                except ValueError:
                    rich, plain = screen(f'Частичное закрытие №{oid}', subtitle='Введи удержанную сумму в рублях (например: 1.50).')
                    await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard([('↶ Назад', f'pl:adm:o:{oid}', None)]))
                    return True
                draft['retained_k'] = ret_k
                draft['step'] = 'delivered'
                rich, plain = screen(f'Частичное закрытие №{oid}', subtitle='Укажи доставленное количество лайков (целое число или "-" если неизвестно).')
                await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard([('↶ Назад', f'pl:adm:o:{oid}', None)]))
                return True
            if outcome == 'partial' and step == 'delivered':
                if raw != '-' and (not raw.isdigit()):
                    rich, plain = screen(f'Частичное закрытие №{oid}', subtitle='Введи целое число доставленных лайков или "-".')
                    await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard([('↶ Назад', f'pl:adm:o:{oid}', None)]))
                    return True
                draft['delivered'] = None if raw == '-' else int(raw)
                draft['step'] = 'note'
                rich, plain = screen(f'Решение по №{oid}', subtitle='Введи комментарий аудита (обязательно) для сохранения финансового результата.')
                await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard([('↶ Назад', f'pl:adm:o:{oid}', None)]))
                return True
            # audit note step
            if len(raw) < 3:
                rich, plain = screen(f'Аудит заказа №{oid}', subtitle='Укажи осмысленный комментарий (минимум 3 символа).')
                await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard([('↶ Назад', f'pl:adm:o:{oid}', None)]))
                return True
            tok = token_hex(6)
            self._pending_confirm_tokens[(uid, tok)] = {
                'kind': 'resolve_order',
                'order_id': oid,
                'outcome': outcome,
                'retained_k': draft.get('retained_k', 0),
                'delivered': draft.get('delivered'),
                'note': raw,
            }
            self._admin_drafts.pop(uid, None)
            rich, plain = screen(
                f'Подтвердить решение по №{oid}',
                [('Итог', outcome), ('Удержано', rub_display(int(draft.get('retained_k', 0))) if outcome == 'partial' else outcome), ('Аудит', raw)],
            )
            await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard(
                [('✓ Выполнить', f'pl:adm:cfm:{tok}', 'danger')],
                [('↶ Отмена', f'pl:adm:o:{oid}', None)],
            ))
            return True

        if kind == 'topup_refund':
            tid = int(draft['topup_id'])
            if len(raw) < 3:
                rich, plain = screen(f'Внешний возврат №{tid}', subtitle='Введи комментарий аудита (минимум 3 символа).')
                await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard([('↶ Назад', f'pl:adm:t:{tid}', None)]))
                return True
            tok = token_hex(6)
            self._pending_confirm_tokens[(uid, tok)] = {'kind': 'topup_refund', 'topup_id': tid, 'note': raw}
            self._admin_drafts.pop(uid, None)
            rich, plain = screen(f'Подтвердить внешний возврат №{tid}', [('Комментарий', raw)])
            await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard(
                [('✓ Подтвердить возврат', f'pl:adm:cfm:{tok}', 'danger')],
                [('↶ Отмена', f'pl:adm:t:{tid}', None)],
            ))
            return True

        if kind == 'uadj':
            target_uid = int(draft['target_uid'])
            if draft.get('step', 'amount') == 'amount':
                try:
                    sign = 1
                    val = raw
                    if val.startswith('+'):
                        val = val[1:]
                    elif val.startswith('-'):
                        sign = -1
                        val = val[1:]
                    delta_k = sign * exact_rub_k(val)
                    if delta_k == 0:
                        raise ValueError('zero')
                except ValueError:
                    rich, plain = screen('Корректировка баланса', subtitle='Введи сумму со знаком, например +100 или -50.50.')
                    await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard([('↶ Назад', f'pl:adm:u:{target_uid}', None)]))
                    return True
                draft['delta_k'] = delta_k
                draft['step'] = 'reason'
                rich, plain = screen('Причина корректировки', subtitle='Введи причину корректировки для аудита.')
                await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard([('↶ Назад', f'pl:adm:u:{target_uid}', None)]))
                return True

            if len(raw) < 3:
                rich, plain = screen('Причина корректировки', subtitle='Укажи причину (минимум 3 символа).')
                await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard([('↶ Назад', f'pl:adm:u:{target_uid}', None)]))
                return True
            tok = token_hex(6)
            self._pending_confirm_tokens[(uid, tok)] = {
                'kind': 'uadj',
                'target_uid': target_uid,
                'delta_k': int(draft['delta_k']),
                'reason': raw,
                'action_id': token_hex(8),
            }
            self._admin_drafts.pop(uid, None)
            d_k = int(draft['delta_k'])
            rich, plain = screen(
                'Подтвердить корректировку',
                [('Трафер', str(target_uid)), ('Изменение', ('+' if d_k > 0 else '') + rub_display(d_k)), ('Причина', raw)],
            )
            await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard(
                [('✓ Применить', f'pl:adm:cfm:{tok}', 'danger')],
                [('↶ Отмена', f'pl:adm:u:{target_uid}', None)],
            ))
            return True

        return False

    # ---- Central pl: Callback Router ----

    async def callback(self, uid: int, data: str) -> None:
        if not data.startswith('pl:'):
            return
        parts = data.split(':')
        action = parts[1] if len(parts) > 1 else ''

        if action == 'adm':
            return await self._admin_callback(uid, parts[2:])

        # Read-only worker routes remain available even when subscription access is expired (unless blocked)
        if action == 'wallet':
            return await self.show_wallet(uid, return_target='wallet', topup_mode=False)
        if action == 'ledger':
            page = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else 0
            return await self.show_ledger(uid, page)
        if action in ('inv', 'invchk'):
            tid = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else 0
            return await self.render_invoice(uid, tid, refresh=True)
        if action == 'backtop':
            if not self._is_active_for_new_work(uid):
                return await self.show_wallet(uid)
            ws = self._ws()
            form = self.store.get_form(uid, ws)
            self.store.clear_form_awaiting(uid, ws)
            target = self._back_target_route(form)
            if target == 'pl:quote':
                return await self.show_quote(uid, reuse_nonce=True)
            if target == 'pl:intro':
                return await self.provider_intro(uid)
            return await self.show_wallet(uid)
        if action in ('o', 'oref', 'ocxl'):
            oid = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else 0
            view = parts[3] if len(parts) > 3 else 'all'
            page = int(parts[4]) if len(parts) > 4 and parts[4].isdigit() else 0
            if action == 'ocxl':
                if self._is_blocked(uid):
                    return await self.app.access(uid)
                try:
                    self.store.cancel_queued_order(oid, uid=uid, actor_id=uid, reason='Отменено до начала работы', now_ts=int(time.time()))
                except LikesStoreError:
                    pass
                return await self.render_user_order(uid, oid, view=view, page=page)
            return await self.render_user_order(uid, oid, view=view, page=page, refresh=(action == 'oref'))

        # Mutating / new order / new invoice worker routes require active access
        if not self._is_active_for_new_work(uid):
            return await self.app.access(uid)

        if action == 'menu':
            return await self.method_menu(uid)
        if action == 'soft':
            self.clear_ephemeral_inputs(uid)
            if self.app.mode_restricted(uid, 'commentlike') or not self.app.has_order_pool(uid):
                return await self.soft_unavailable(uid)
            return await self.app.begin(uid, 'commentlike', auto_name=True, from_likes_selector=True)
        if action == 'intro':
            return await self.provider_intro(uid)
        if action == 'new':
            return await self.start_new_form(uid)
        if action == 'cancel':
            self.store.clear_form(uid, self._ws())
            return await self.provider_intro(uid, notice='Черновик Proxima Likes отменён.')
        if action == 'step':
            step = parts[2] if len(parts) > 2 else 'video'
            return await self.show_step(uid, step if step in ('video', 'username', 'qty') else 'video')
        if action == 'keep':
            step = parts[2] if len(parts) > 2 else ''
            form = self.store.get_form(uid, self._ws())
            if step == 'video' and form and form['canonical_video_id']:
                if form['normalized_username'] and form['quantity']:
                    return await self.show_quote(uid, reuse_nonce=True)
                return await self.show_step(uid, 'username')
            if step == 'username' and form and form['normalized_username']:
                if form['quantity']:
                    return await self.show_quote(uid, reuse_nonce=True)
                return await self.show_step(uid, 'qty')
            if step == 'qty' and form and form['quantity']:
                return await self.show_quote(uid, reuse_nonce=True)
            return await self.show_step(uid, 'video')
        if action == 'pickq' and len(parts) > 2 and parts[2].isdigit():
            qty = int(parts[2])
            s = self.store.settings()
            if int(s['catalog_min_qty']) <= qty <= int(s['catalog_max_qty']):
                self.store.save_form(uid, self._ws(), quantity=qty, awaiting_step='', quote_nonce='')
                return await self.show_quote(uid)
            return await self.show_step(uid, 'qty', error='Выбранное количество больше не попадает в лимиты.')
        if action == 'quote':
            return await self.show_quote(uid, reuse_nonce=True)
        if action == 'ok' and len(parts) > 2:
            return await self.confirm_quote(uid, parts[2])
        if action == 'topup':
            ret = parts[2] if len(parts) > 2 else 'intro'
            return await self.show_wallet(uid, return_target=ret, topup_mode=True)
        if action == 'buy':
            val = parts[2] if len(parts) > 2 else ''
            if val == 'custom':
                return await self.prompt_custom_topup(uid)
            if val.isdigit():
                return await self.create_and_show_invoice(uid, int(val) * 100)

    async def _admin_callback(self, uid: int, parts: list[str]) -> None:
        if not self._owner(uid):
            return
        sub = parts[0] if parts else 'dash'
        now_ts = int(time.time())

        if sub == 'dash':
            return await self.admin_dashboard(uid)
        if sub == 'refresh':
            res = await self.service.refresh_catalog_and_balance()
            credited = len(res.get('credited') or [])
            msg = f'Баланс Boost обновлён. Зачислено пополнений: {credited}.' if res.get('snapshot_ok') else 'Не удалось обновить баланс Boost.'
            return await self.admin_dashboard(uid, notice=msg)
        if sub == 'orders':
            flt = parts[1] if len(parts) > 1 else 'all'
            page = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else 0
            return await self.admin_orders(uid, flt=flt, page=page)
        if sub in ('o', 'osync', 'ocxl', 'orev'):
            oid = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 0
            flt = parts[2] if len(parts) > 2 else 'all'
            page = int(parts[3]) if len(parts) > 3 and parts[3].isdigit() else 0
            if sub == 'osync':
                await self.service.sync_order(oid)
                return await self.admin_order_detail(uid, oid, flt=flt, page=page, notice='Статус заказа обновлён.')
            if sub == 'ocxl':
                try:
                    self.store.cancel_queued_order(oid, actor_id=uid, reason='Отменено владельцем до отправки', now_ts=now_ts)
                    return await self.admin_order_detail(uid, oid, flt=flt, page=page, notice='Заказ отменён, средства возвращены.')
                except LikesStoreError as exc:
                    return await self.admin_order_detail(uid, oid, flt=flt, page=page, notice=str(exc))
            if sub == 'orev':
                return await self.admin_order_review_menu(uid, oid, flt=flt, page=page)
            return await self.admin_order_detail(uid, oid, flt=flt, page=page)
        if sub == 'obind' and len(parts) > 1 and parts[1].isdigit():
            self._secret_prompt = None
            self.store.clear_pending_key_prompt()
            oid = int(parts[1])
            self._admin_drafts[uid] = {'kind': 'obind', 'order_id': oid}
            rich, plain = screen(f'Привязать внешний ID · №{oid}', subtitle='Отправь числовой ID заказа Boost из панели поставщика.')
            return await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard([('↶ Назад', f'pl:adm:o:{oid}', None)]))
        if sub == 'ores' and len(parts) > 2 and parts[1].isdigit():
            self._secret_prompt = None
            self.store.clear_pending_key_prompt()
            oid = int(parts[1])
            outcome = parts[2]
            if outcome not in ('cancel', 'complete', 'partial'):
                return
            step = 'retained' if outcome == 'partial' else 'note'
            self._admin_drafts[uid] = {'kind': 'oresolve', 'order_id': oid, 'outcome': outcome, 'step': step}
            prompt = 'Введи удержанную сумму в рублях (например: 1.50).' if outcome == 'partial' else 'Введи комментарий аудита (причину решения).'
            rich, plain = screen(f'Решение по заказу №{oid}', subtitle=prompt)
            return await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard([('↶ Отмена', f'pl:adm:o:{oid}', None)]))
        if sub == 'topups':
            flt = parts[1] if len(parts) > 1 else 'waiting'
            page = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else 0
            return await self.admin_topups(uid, flt=flt, page=page)
        if sub in ('t', 'topup', 'tchk', 'tcred', 'topup_credit'):
            tid = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 0
            flt = parts[2] if len(parts) > 2 else 'waiting'
            page = int(parts[3]) if len(parts) > 3 and parts[3].isdigit() else 0
            notice = ''
            if sub in ('tchk', 'topup_credit', 'tcred'):
                if sub in ('tcred', 'topup_credit'):
                    await self.service.refresh_balance_and_allocate()
                    trow = self.store.get_topup(tid)
                    notice = 'Зачислено на баланс трафера.' if (trow and trow['state'] == 'credited') else 'Недостаточно свободного резерва Boost.'
                else:
                    await self.service.check_topup(tid, bypass_cooldown=True)
                    notice = 'Статус оплаты проверен в Crypto Pay.'
            return await self.admin_topup_detail(uid, tid, flt=flt, page=page, notice=notice)
        if sub == 'tref' and len(parts) > 1 and parts[1].isdigit():
            self._secret_prompt = None
            self.store.clear_pending_key_prompt()
            tid = int(parts[1])
            self._admin_drafts[uid] = {'kind': 'topup_refund', 'topup_id': tid}
            rich, plain = screen(f'Внешний возврат · №{tid}', subtitle='Введи комментарий аудита (ссылка/номер возврата). Баланс трафера не будет увеличен.')
            return await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard([('↶ Назад', f'pl:adm:t:{tid}', None)]))
        if sub == 'bals':
            page = int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else 0
            return await self.admin_balances(uid, page=page)
        if sub == 'bsearch':
            self._secret_prompt = None
            self.store.clear_pending_key_prompt()
            self._admin_drafts[uid] = {'kind': 'bsearch'}
            rich, plain = screen('Поиск трафера', subtitle='Отправь Telegram ID или @username трафера.')
            return await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard([('↶ Назад', 'pl:adm:bals:0', None)]))
        if sub == 'u' and len(parts) > 1 and parts[1].isdigit():
            return await self.admin_worker_card(uid, int(parts[1]))
        if sub == 'ul' and len(parts) > 1 and parts[1].isdigit():
            page = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else 0
            return await self.admin_worker_ledger(uid, int(parts[1]), page=page)
        if sub == 'uo' and len(parts) > 1 and parts[1].isdigit():
            page = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else 0
            return await self.admin_orders(uid, flt='all', page=page, user_id=int(parts[1]))
        if sub == 'ut' and len(parts) > 1 and parts[1].isdigit():
            page = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else 0
            return await self.admin_topups(uid, flt='all', page=page, user_id=int(parts[1]))
        if sub == 'uadj' and len(parts) > 1 and parts[1].isdigit():
            self._secret_prompt = None
            self.store.clear_pending_key_prompt()
            target_uid = int(parts[1])
            self._admin_drafts[uid] = {'kind': 'uadj', 'target_uid': target_uid, 'step': 'amount'}
            rich, plain = screen('Корректировка баланса', subtitle='Отправь сумму в рублях со знаком, например +100 или -50.50.')
            return await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard([('↶ Назад', f'pl:adm:u:{target_uid}', None)]))
        if sub == 'stats':
            period = parts[1] if len(parts) > 1 and parts[1] in ('today', '7d', '30d', 'all') else 'today'
            return await self.admin_statistics(uid, period=period)
        if sub == 'set':
            return await self.admin_settings(uid)
        if sub == 'srate':
            self._secret_prompt = None
            self.store.clear_pending_key_prompt()
            self._admin_drafts[uid] = {'kind': 'rate'}
            s = self.store.settings()
            rich, plain = compose_screen(
                'Цена за 1 000 лайков',
                blocks=[_kv_section('Текущий тариф', ('Поле', 'Значение'), [('Сейчас', rate_display(int(s['retail_rate_k'])))], code_values=True)],
                callouts=[_callout('Введи новую розничную цену в рублях (например: 50 или 49.50).', prefix='ℹ️')],
            )
            return await self.app.tg.rich(uid, rich, plain, self.app.owner_keyboard([('↶ Назад', 'pl:adm:set', None)]))
        if sub == 'sboost':
            return await self.prompt_secret_key('boost', uid)
        if sub == 'scp':
            return await self.prompt_secret_key('cp', uid)
        if sub == 'scxl':
            self._secret_prompt = None
            self.store.clear_pending_key_prompt()
            return await self.admin_settings(uid, notice='Ввод токена отменён.')
        if sub == 'snet' and len(parts) > 1 and parts[1] in ('mainnet', 'testnet'):
            self.store.set_cp_network(parts[1], now_ts)
            return await self.admin_settings(uid, notice=f'Выбрана сеть Crypto Pay: {parts[1]}. Вставь токен для этой сети и включи приём.')
        if sub == 'stest':
            rep = await self.service.test_connections()
            notice = f'Boost: {rep["boost_msg"]}\nCrypto Pay: {rep["cp_msg"]}'
            return await self.admin_settings(uid, notice=notice)
        if sub == 'sack':
            try:
                self.store.acknowledge_current_margin(now_ts)
                return await self.admin_settings(uid, notice='Текущие тарифы и маржа подтверждены.')
            except LikesStoreError as exc:
                return await self.admin_settings(uid, notice=str(exc))
        if sub == 'stoggle':
            s = self.store.settings()
            try:
                updated = self.store.set_enabled(not bool(s['enabled']), now_ts)
                return await self.admin_settings(uid, notice='Приём заказов включён.' if updated['enabled'] else 'Приём заказов приостановлен.')
            except LikesStoreError as exc:
                return await self.admin_settings(uid, notice=str(exc))
        if sub == 'cfm' and len(parts) > 1:
            tok = parts[1]
            spec = self._pending_confirm_tokens.pop((uid, tok), None)
            if not spec:
                return await self.admin_dashboard(uid, notice='Запрос подтверждения устарел.')
            return await self._execute_admin_confirm(uid, spec, now_ts)

    async def _execute_admin_confirm(self, uid: int, spec: dict, now_ts: int) -> None:
        kind = spec['kind']
        try:
            if kind == 'rate_loss':
                s = self.store.set_retail_rate(int(spec['rate_k']), confirm_loss=True, now_ts=now_ts)
                return await self.admin_settings(uid, notice=f'Тариф сохранён: {rate_display(int(s["retail_rate_k"]))}.')
            if kind == 'boost_switch':
                if spec.get('expires') and time.monotonic() > float(spec['expires']):
                    return await self.admin_settings(uid, notice='Запрос смены токена Boost устарел. Отправь ключ заново.')
                secret = self.store._cipher_provider().decrypt(bytes(spec['secret_enc'])).decode('utf-8')
                await self.service.verify_and_save_boost_key(
                    secret, confirm_switch=True, same_account=bool(spec.get('same_account')),
                )
                return await self.admin_settings(uid, notice='Токен Boost проверен, подтверждён и сохранён.')
            if kind == 'bind':
                oid = int(spec['order_id'])
                obs = spec['obs']
                self.store.bind_receipt_once(
                    oid,
                    int(spec['ext_id']),
                    metadata_json=obs['raw_json'],
                    charge_k=obs.get('charge_k'),
                    note=spec.get('note', ''),
                    now_ts=now_ts,
                )
                await self.service.sync_order(oid)
                return await self.admin_order_detail(uid, oid, notice=f'Внешний ID {spec["ext_id"]} привязан.')
            if kind == 'resolve_order':
                oid = int(spec['order_id'])
                order = self.store.get_order(oid)
                if spec['outcome'] == 'cancel' and order and order['external_id'] is None and order['state'] in ('submitting', 'submission_unknown'):
                    self.store.release_rejected_order_once(
                        oid,
                        spec['note'],
                        owner_id=uid,
                        actor_id=uid,
                        now_ts=now_ts,
                        from_states=('submitting', 'submission_unknown'),
                    )
                else:
                    self.store.resolve_order_review(
                        oid,
                        outcome=spec['outcome'],
                        retained_k=int(spec.get('retained_k') or 0),
                        delivered=spec.get('delivered'),
                        actual_charge_k=None,
                        actor_id=uid,
                        note=spec['note'],
                        now_ts=now_ts,
                    )
                await self.service.deliver_pending_intents()
                return await self.admin_order_detail(uid, oid, notice='Решение по заказу применено.')
            if kind == 'topup_refund':
                tid = int(spec['topup_id'])
                self.store.mark_topup_external_refund(tid, actor_id=uid, note=spec['note'], now_ts=now_ts)
                return await self.admin_topup_detail(uid, tid, notice='Зафиксирован внешний возврат.')
            if kind == 'uadj':
                target_uid = int(spec['target_uid'])
                delta_k = int(spec['delta_k'])
                snapshot = None
                if delta_k > 0:
                    async with self.service._cash_lock:
                        snapshot = await self.service._fetch_fresh_balance_locked(now_ts)
                        self.store.admin_adjust_wallet(
                            target_uid,
                            delta_k,
                            action_id=spec['action_id'],
                            actor_id=uid,
                            reason=spec['reason'],
                            snapshot=snapshot,
                            now_ts=now_ts,
                        )
                else:
                    self.store.admin_adjust_wallet(
                        target_uid,
                        delta_k,
                        action_id=spec['action_id'],
                        actor_id=uid,
                        reason=spec['reason'],
                        snapshot=None,
                        now_ts=now_ts,
                    )
                return await self.admin_worker_card(uid, target_uid, notice='Баланс скорректирован.')
        except (LikesStoreError, ValueError) as exc:
            await self.admin_dashboard(uid, notice=str(exc))
