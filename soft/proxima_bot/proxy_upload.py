"""Private proxy uploads. Credentials are held only until confirmation or expiry."""
import asyncio
import csv
from collections import Counter
from ipaddress import ip_address
import re
from secrets import token_hex
from urllib.parse import quote, urlsplit

from .api import ApiError, TelegramError
from .db import now
from .presentation import h, keyboard
from .proxy_probe import PROBE_LIMIT, probe_proxy_list
from .proxy_traffic import ensure_proxy_workspace_idle, proxy_endpoint
from .operations import VALID_ID

MAX_BYTES = 1024 * 1024
MAX_ROWS = 1000
PREVIEW_TTL = 600
UPLOAD = 'cabinet_proxy_upload'
PROBE_STEP = 'probe'
PROBE_ROUTE = 'px:probe'
PROBE_BUTTON = ('✓ Проверить по списку', PROBE_ROUTE, None)
PROBE_BYTES = 16 * 1024
BACK = ('↶ Прокси', 'proxies', None)
RETRY = ('↑ Другой файл', 'px:import', None)


def proxy_document(doc):
    name = str(doc.get('file_name') or '').lower()
    return name.endswith(('.txt', '.csv')) or not name and doc.get('mime_type') in ('text/plain', 'text/csv')


async def read_proxy_input(tg, msg, limit):
    doc = msg.get('document')
    if not doc:
        return msg.get('text', '')
    if not proxy_document(doc) or (doc.get('file_size') or 0) > limit:
        raise ValueError()
    data, _ = await tg.fetch_upload(doc['file_id'], limit)
    if len(data) > limit:
        raise ValueError()
    if data.startswith((b'\xff\xfe', b'\xfe\xff')):
        return data.decode('utf-16')
    try:
        return data.decode('utf-8-sig')
    except UnicodeDecodeError:
        return data.decode('cp1251')


def _normalize(line):
    if len(line) > 500 or '\\' in line:
        raise ValueError()
    # Parse delimited exports without splitting punctuation inside URL credentials.
    if '://' not in line and not re.match(r'^(?:\[[^]]+\]|[^:]+):\d+:', line):
        sep = next((s for s in ('\t', ';', ',') if s in line), None)
        if sep and not re.search(r'@[^@]+:\d+$', line):
            fields = [v.strip() for v in next(csv.reader([line], delimiter=sep, strict=True))]
            if len(fields) not in (2, 4):
                raise ValueError()
            line = ':'.join(fields)
    scheme, marker, address = line.partition('://')
    if not marker:
        scheme, address = 'http', line
    match = re.fullmatch(r'(\[[0-9a-fA-F:]+\]|[a-zA-Z0-9.-]+):([0-9]+):([^:]+):(.+)', address)
    if match:
        host, port, login, password = match.groups()
        address = f'{quote(login,safe="")}:{quote(password,safe="")}@{host}:{port}'
    if any(ch.isspace() or ord(ch) < 32 for ch in line):
        raise ValueError()
    url = urlsplit(scheme + '://' + address)
    host, port = url.hostname, url.port
    if (url.scheme not in ('http', 'socks5', 'https') or not host or not port or url.path not in ('', '/')
            or url.query or url.fragment or (url.username is not None and not url.username)
            or '%' in host or url.netloc.count('@') > 1):
        raise ValueError()
    try:
        address = ip_address(host)
    except ValueError:
        if (not re.fullmatch(r'[a-z0-9-]+(?:\.[a-z0-9-]+)+', host)
                or host.endswith(('.localhost', '.local', '.internal'))
                or not re.search(r'[a-z]', host.rsplit('.', 1)[-1])):
            raise ValueError() from None
    else:
        if not address.is_global or address.is_multicast:
            raise ValueError()
        host = f'[{address}]' if address.version == 6 else str(address)
    auth = url.netloc.rpartition('@')[0]
    return f'{url.scheme}://{auth+"@" if auth else ""}{host}:{port}'


def _proxy_rows(text, limit):
    unique, invalid = {}, []
    received = duplicates = 0
    for index, line in enumerate(text.lstrip('\ufeff').splitlines(), 1):
        line = line.strip()
        if not line or line.startswith(('#', '//')):
            continue
        if not received and re.match(r'^(ip|host|адрес)[;,\t] *(port|порт)([;,\t]|$)', line, re.I):
            continue
        received += 1
        if received > limit:
            raise ValueError(f'В одной загрузке можно отправить до {limit} прокси.')
        try:
            proxy = _normalize(line)
        except (ValueError, csv.Error):
            invalid.append(index)
            continue
        if proxy in unique:
            duplicates += 1
        unique.setdefault(proxy, index)
    return unique, invalid, duplicates, received


def parse_proxy_list(text, limit):
    rows, invalid, duplicates, received = _proxy_rows(text, limit)
    return list(rows), invalid, duplicates, received


def proxy_versions(rows):
    """Compare inventory in memory. Ignore status changes caused by health checks."""
    return {pid:(r.get('address'),r.get('createdAt'),r.get('hasCredentials')) for pid,r in rows.items()}


async def cabinet_versions(api):
    items=(await api.call('GET','/v1/proxies',retries=0)).get('items')
    if not isinstance(items,list):
        raise ApiError('invalid_response')
    rows={}
    for row in items:
        pid=row.get('id') if isinstance(row,dict) else None
        if not isinstance(pid,str) or not VALID_ID.fullmatch(pid) or pid in rows:
            raise ApiError('invalid_response')
        rows[pid]=row
    return proxy_versions(rows)


def register_owner_proxy_import(db,uid,lines,result,before,after):
    """Record only new identities proven by the completed import and readback.
    Do not adopt duplicates or reinterpret existing cabinet proxies as the owner's.
    """
    info=result.get('import') if isinstance(result,dict) else None
    added=info.get('added') if isinstance(info,dict) else None
    skipped=info.get('duplicates') if isinstance(info,dict) else None
    if (type(added) is not int or type(skipped) is not int or min(added,skipped)<0 or added+skipped>len(lines)
            or result.get('engineSync')=='pending' or len(after)!=len(before)+added
            or any(after.get(pid)!=version for pid,version in before.items())):
        return None
    new={pid:version for pid,version in after.items() if pid not in before}
    items=result.get('items')
    if not isinstance(items,list) or any(not isinstance(row,dict) or not isinstance(row.get('id'),str) for row in items):
        return None
    returned={row['id']:row for row in items if row['id'] in new}
    if len(returned)!=len(new) or len({row['id'] for row in items})!=len(items):
        return None
    requested=Counter(proxy_endpoint(line) for line in lines)
    if (None in requested or any(type(v[1]) is not int or proxy_endpoint(v[0]) is None for v in new.values())
            or Counter(proxy_endpoint(v[0]) for v in new.values())-requested
            or any(proxy_versions({pid:returned[pid]})[pid]!=v for pid,v in new.items())):
        return None
    with db._write_transaction():
        if any(db.conn.execute('SELECT 1 FROM personal_proxy_lines WHERE proxy_id=?',(pid,)).fetchone() for pid in new):
            return None
        for pid,row in returned.items():
            db.conn.execute('INSERT INTO personal_proxy_lines VALUES (?,?,?)',(pid,uid,db.personal_line_identity(row)))
    return len(new)


class CabinetProxyUploadMixin:
    _proxy_preview = None

    def forget_proxy_preview(self, token=None):
        if self._proxy_preview and (token is None or self._proxy_preview[0] == token):
            self._proxy_preview = None

    async def prompt_proxy_upload(self, uid):
        if not self.owner(uid):
            return
        self.forget_proxy_preview()
        self.db.save_draft(uid, UPLOAD, 'file', {})
        await self.say(uid, '<b>↑ Импорт прокси в кабинет</b>\n\n'
            'Пришли TXT или CSV до 1 МБ либо вставь список сообщением. До 1 000 прокси, по одному на строку.\n\n'
            '<pre>host:port\nhost:port:login:password\nlogin:password@host:port\n'
            'socks5://login:password@host:port\nhost;port;login;password</pre>\n'
            'Без префикса используется HTTP. Можно указать HTTPS или SOCKS5.\n\n'
            'Сначала покажу результат разбора. Перед добавлением сохрани исходные файлы прокси.',
            keyboard([('↶ Отмена', 'proxies', None)]))

    async def prompt_proxy_probe(self, uid):
        if not self.owner(uid):
            return
        self.forget_proxy_preview()
        self.db.save_draft(uid, UPLOAD, PROBE_STEP, {})
        await self.say(uid, '<b>✓ Проверка по списку</b>\n\n'
            f'Пришли файл TXT или CSV до 16 КБ. До {PROBE_LIMIT} прокси, по одному на строку. '
            'Логины и пароли укажи внутри файла, без подписи к нему.\n\n'
            '<pre>host:port\nhost:port:login:password\nsocks5://login:password@host:port</pre>\n'
            'Поддерживаются HTTP, HTTPS и SOCKS5. Без префикса используется HTTP. '
            'Результат появится здесь и не изменит список прокси в кабинете.',
            keyboard([('↶ Отмена', 'proxies', None)]))

    async def receive_proxy_probe(self, uid, msg):
        draft = self.db.draft(uid)
        if not self.owner(uid) or not draft or (draft['mode'], draft['step']) != (UPLOAD, PROBE_STEP):
            return
        retry = keyboard([PROBE_BUTTON, BACK])
        rows, invalid, duplicates = {}, [], 0
        error = ''
        try:
            if not msg.get('document'):
                raise ValueError()
            text = await read_proxy_input(self.tg, msg, PROBE_BYTES)
            try:
                rows, invalid, duplicates, _ = _proxy_rows(text, PROBE_LIMIT)
            except ValueError as exc:
                error = h(exc)
        except (ValueError, KeyError, TelegramError):
            error = 'Пришли прокси файлом TXT или CSV до 16 КБ.'
        finally:
            if type(msg.get('message_id')) is int:
                try:
                    await self.tg.call('deleteMessage', {'chat_id': uid, 'message_id': msg['message_id']})
                except TelegramError:
                    pass
        if error:
            return await self.say(uid, error, retry)
        invalid_note = ('\nОшибки формата в строках ' + ', '.join(map(str, invalid))) if invalid else ''
        if not rows:
            return await self.say(uid, 'В файле нет прокси для проверки.' + invalid_note, retry)
        self.db.clear_draft(uid)
        await self.say(uid, f'⏳ Проверяю прокси · <b>{len(rows)}</b>')
        results = await probe_proxy_list(rows)
        working = sum(ok for ok, _ in results)
        details = '\n'.join(f'{"✅" if ok else "⚠️"} Строка {line} · {h(status)}'
                            for line, (ok, status) in zip(rows.values(), results, strict=True))
        summary = f'HTTPS работает · <b>{working} из {len(rows)}</b>\nПовторы пропущены · {duplicates}'
        await self.say(uid, '<b>✓ Проверка по списку завершена</b>\n\n' + summary + invalid_note + '\n\n' + details, retry)

    async def cabinet_proxy_message(self, uid, msg, *, prompted):
        if not self.owner(uid):
            return
        if prompted:
            self.forget_proxy_preview()
            self.db.save_draft(uid, UPLOAD, 'file', {})
        retry = keyboard([RETRY, BACK])
        lines = []
        try:
            text = await read_proxy_input(self.tg, msg, MAX_BYTES)
            try:
                lines, invalid, duplicates, received = await asyncio.to_thread(parse_proxy_list, text, MAX_ROWS)
            except ValueError as exc:
                return await self.say(uid, h(exc)+' Раздели файл на части.', retry)
        except (ValueError, KeyError, TelegramError):
            return await self.say(uid, 'Не удалось прочитать файл. Пришли TXT или CSV до 1 МБ в UTF-8, UTF-16 или Windows-1251.', retry)
        finally:
            if (prompted or lines) and type(msg.get('message_id')) is int and hasattr(self.tg, 'call'):
                try:
                    await self.tg.call('deleteMessage', {'chat_id': uid, 'message_id': msg['message_id']})
                except TelegramError:
                    pass
        summary = (f'Строк с данными · {received}\nУникальных прокси · {len(lines)}\n'
                   f'Повторов в файле · {duplicates}\nОшибок формата · {len(invalid)}')
        if invalid:
            summary += '\nПроверь строки ' + ', '.join(map(str, invalid[:20])) + (' и другие' if len(invalid)>20 else '')
        if not lines:
            return await self.say(uid, '<b>Прокси не найдены</b>\n\n'+summary+'\nПришли исправленный файл.', retry)
        token = token_hex(8)
        self._proxy_preview = (token, lines)
        asyncio.get_running_loop().call_later(PREVIEW_TTL, self.forget_proxy_preview, token)
        self.db.save_draft(uid, UPLOAD, 'preview', {'token': token})
        await self.say(uid, '<b>Импорт прокси в кабинет</b>\n\n'+summary+
            '\n\nПроверим сохранность прежних записей после отправки. Для восстановления нужны исходные файлы. Подтверждение действует 10 минут.',
            keyboard([(f'Добавить · {len(lines)}', 'px:save_import:'+token, 'success')], [RETRY, BACK]))

    async def confirm_proxy_upload(self, uid, token):
        if not self.owner(uid):
            return
        draft = self.db.draft(uid)
        if (not draft or draft['mode'] != UPLOAD or draft['data'].get('token') != token
                or not self._proxy_preview or self._proxy_preview[0] != token or now()-draft['updated_at'] >= PREVIEW_TTL):
            return await self.say(uid, 'Этот список уже закрыт. Отправь файл заново.', keyboard([RETRY, BACK]))
        lines = self._proxy_preview[1]
        registered=None
        try:
            with self.db.account_action(None):
                if (self.db.proxy_config()['sales_enabled'] or self.db.outstanding_proxy_credit()
                        or (getattr(self,'proxy_waiting_totals',lambda:(0,0))()[1])):
                    raise ValueError('В кабинете продаётся трафик Tokora. Для своих прокси выбери отдельный кабинет.')
                if self.db.account_check_pending():
                    raise ValueError('Дождись завершения проверки аккаунтов.')
                await ensure_proxy_workspace_idle(self.api)
                before=await cabinet_versions(self.api)
                if not self._proxy_preview or self._proxy_preview[0] != token:
                    return await self.say(uid, 'Срок подтверждения истёк. Пришли файл ещё раз.', keyboard([RETRY, BACK]))
                self.forget_proxy_preview(token)
                self.db.clear_draft(uid)
                try:
                    result = await self.api.call('POST', '/v1/proxies', payload={'lines':lines,'replaceEngine':False}, retries=0)
                    after=await cabinet_versions(self.api)
                    if self.db.managed_account_isolation():
                        registered=register_owner_proxy_import(self.db,uid,lines,result,before,after)
                except (ValueError, ApiError):
                    return await self.say(uid, 'Импорт не подтверждён. Проверь список в кабинете перед повторной загрузкой.', keyboard([BACK]))
        except ValueError as exc:
            return await self.say(uid, h(exc), keyboard([('Повторить', 'px:save_import:'+token, 'primary'), BACK]))
        except ApiError:
            return await self.say(uid, 'Не удалось проверить занятость кабинета. Прокси не отправлены.',
                                  keyboard([('Повторить', 'px:save_import:'+token, 'primary'), BACK]))
        info = result.get('import') if isinstance(result, dict) else None
        added, skipped = (info.get('added'), info.get('duplicates')) if isinstance(info, dict) else (None, None)
        if any(type(n) is not int or n < 0 for n in (added, skipped)) or added+skipped > len(lines):
            return await self.say(uid, 'Кабинет не подтвердил количество добавленных прокси. Обнови список.', keyboard([BACK]))
        if len(after)!=len(before)+added or any(after.get(pid)!=v for pid,v in before.items()):
            self.db.log(uid,'cabinet_proxy_import_unconfirmed',str(len(before)))
            return await self.say(uid,'⚠️ Состав прокси не совпал. Проверь старые записи и привязки в кабинете до повтора.',keyboard([BACK]))
        summary = f'Добавлено · {added}\nУже в кабинете · {skipped}\nНе принято · {len(lines)-added-skipped}'
        if result.get('engineSync') == 'pending':
            return await self.say(uid,'Синхронизация ещё выполняется. Проверь список перед следующей загрузкой.',keyboard([BACK]))
        if self.db.managed_account_isolation():
            summary+='\nЛичных прокси подтверждено · '+str(registered) if registered is not None else (
                '\nПринадлежность новых прокси не подтверждена. Они не будут использоваться для личных заказов.')
        await self.say(uid, '<b>Импорт завершён</b>\n\n'+summary,
            keyboard([('✓ Проверить все', 'px:check', 'primary')], [RETRY, BACK]))
