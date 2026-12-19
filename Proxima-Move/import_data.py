"""One-off container tasks. Never starts any Telegram worker."""
import contextlib
import hashlib
import os
from pathlib import Path
import pwd
import shutil
import sqlite3
import sys

sys.path.insert(0, str(Path.cwd()))
HERE = Path(__file__).resolve().parent
phase = 'проверка'


def check(ok, message):
    if not ok:
        raise SystemExit('СТОП. ' + message)


def digest(p):
    with p.open('rb') as fd:
        return hashlib.file_digest(fd, 'sha256').hexdigest()


def restore_files(src, dst, uid, gid):
    expected = {p.name: p for p in src.iterdir()} if src.is_dir() else {}
    dst.mkdir(mode=0o700, exist_ok=True)
    check(not dst.is_symlink(), 'Недопустимая ссылка на каталог.')
    for p in dst.iterdir():
        check(p.is_file() and not p.is_symlink() and p.name in expected
              and digest(p) == digest(expected[p.name]), 'На сервере есть другие данные. Перезапись запрещена.')
    for name, p in expected.items():
        target = dst / name
        check(p.is_file() and not p.is_symlink(), 'В резервной копии неожиданный объект.')
        if not target.exists():
            with target.open('xb') as out, p.open('rb') as inp:
                shutil.copyfileobj(inp, out)
                out.flush()
                os.fsync(out.fileno())
        check(digest(p) == digest(target), 'Ошибка сверки файлов после копирования.')
        os.chmod(target, 0o600)
        os.chown(target, uid, gid)
    os.chmod(dst, 0o700)
    os.chown(dst, uid, gid)


def soft():
    from cryptography.fernet import Fernet
    data = HERE / 'soft'
    key = data / 'proxima.sqlite3.keys'
    cipher = Fernet(key.read_bytes()) if key.exists() else None
    check((data / 'proxima.sqlite3').is_file(), 'Не найдена основная база Soft.')
    bases = sorted(data.glob('*.sqlite3'))
    for path in bases:
        with contextlib.closing(sqlite3.connect(path.as_uri() + '?mode=ro&immutable=1', uri=True)) as con:
            check(con.execute('PRAGMA integrity_check').fetchall() == [('ok',)], 'Повреждена копия Soft.')
            tables = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            for t, field in [('tokora_keys', 'secret'), ('payment_config', 'api_key'), ('flash_config', 'api_key'),
                             ('likes_credentials', 'secret_enc'), ('flash_orders', 'proxy_data')]:
                if t in tables:
                    for (value,) in con.execute(f'SELECT {field} FROM {t} WHERE length({field})>0'):
                        check(cipher is not None, 'Не найден ключ ' + t)
                        try:
                            cipher.decrypt(value)
                        except Exception:
                            raise SystemExit('СТОП. Не подошёл ключ ' + t + '. Проверьте файл .keys.') from None
    check(os.environ.get('DATABASE_PATH') == '/app/data/proxima.sqlite3', 'Путь Soft изменён.')
    restore_files(data, Path('/app/data'), 65532, 65532)
    print('SOFT OK · баз', len(bases), '· файлы и ключи сверены')


def restore_inbox():
    user = pwd.getpwnam('bot')
    runtime = Path('/app/.runtime')
    check(not any((runtime / name).exists() for name in ['bot.pid.json','bot.heartbeat']), 'Traffic уже работал.')
    os.chown(runtime, user.pw_uid, user.pw_gid)
    restore_files(HERE / 'inbox', runtime / 'transition-post-inbox', user.pw_uid, user.pw_gid)


def traffic():
    global phase
    import db
    import autoresponder_models, recruitment_models, funnel_models
    from scripts.migrate_sqlite_to_postgres import _normalize_row
    from sqlalchemy import create_engine, inspect, MetaData, select, text, func, insert
    from notifier_control import decrypt_token
    check(db.engine.dialect.name == 'postgresql', 'Назначение должно быть PostgreSQL.')
    source = HERE / 'traffic.db'
    check(source.is_file(), 'Нет копии Traffic.')
    sqlite = create_engine('sqlite://', creator=lambda: sqlite3.connect(source.as_uri()+'?mode=ro&immutable=1', uri=True))
    src = MetaData()
    src.reflect(bind=sqlite)
    dest = db.Base.metadata
    extra = sorted(set(src.tables) - set(dest.tables))
    missing = sorted(set(dest.tables) - set(src.tables))
    check(not extra and not missing, 'Различаются таблицы SQLite и моделей. ' + str((extra, missing))[:450])
    for t in dest.sorted_tables:
        diff = set(t.c.keys()) ^ set(src.tables[t.name].c.keys())
        check(not diff, 'Различаются поля ' + t.name + ' ' + str(sorted(diff))[:300])
    print('Модели Traffic ·', len(dest.tables), 'таблиц')
    total = 0
    with sqlite.connect() as a, db.engine.begin() as b:
        check(not inspect(b).get_table_names(), 'В PostgreSQL уже есть таблицы. Импорт отменён.')
        check(a.scalar(text("SELECT value FROM settings WHERE key='prices_in_cents'")) == '1', 'Неизвестные денежные единицы.')
        for (value,) in a.execute(text("SELECT ciphertext FROM funnel_bots WHERE status != 'archived' AND ciphertext <> ''")):
            try:
                decrypt_token(value, os.environ['BOT_TOKEN'])
            except Exception:
                raise SystemExit('СТОП. BOT_TOKEN не подошёл к сохранённой воронке.') from None
        phase = 'создание таблиц'
        dest.create_all(b)
        for t in dest.sorted_tables:
            phase = t.name
            s = src.tables[t.name]
            keys = [c.name for c in t.primary_key]
            check(keys, 'Нет ключа у таблицы ' + phase)
            def ident(row):
                return tuple(row[k] for k in keys)
            rows = a.execute(select(s).order_by(*[s.c[k] for k in keys])).mappings()
            n = 0
            for batch in rows.partitions(1 if phase == 'funnel_media' else 100):
                payload = [_normalize_row(dict(r), t) for r in batch]
                returned = b.execute(insert(t).returning(*t.columns), payload).mappings().all()
                index = {ident(r):dict(r) for r in returned}
                check(len(index) == len(payload), 'Не совпадают ключи ' + phase)
                for row in payload:
                    stored = index.get(ident(row), {})
                    bad = [k for k in row if k not in stored or stored[k] != row[k]]
                    check(not bad, 'Не совпали значения ' + phase + ' ' + str(bad[:5]))
                n += len(payload)
            check(n == a.scalar(select(func.count()).select_from(s)) == b.scalar(select(func.count()).select_from(t)),
                  'Не совпало количество строк ' + phase)
            for column in t.primary_key:
                seq = b.scalar(text('SELECT pg_get_serial_sequence(:tbl, :col)'), dict(tbl=t.name,col=column.name))
                if seq:
                    last = int(b.scalar(select(func.max(column))) or 0)
                    b.execute(text('SELECT setval(CAST(:s AS regclass), :n, :used)'),
                              dict(s=seq, n=max(1,last), used=last>0))
            if n:
                print(' ', t.name, n)
            total += n
        phase = 'проверка состава таблиц'
        check(set(inspect(b).get_table_names()) == set(src.tables), 'Не все таблицы созданы.')
        print('COPY OK · таблиц', len(src.tables), '· строк', total)
    phase = 'проверка схемы PostgreSQL'
    sqlite.dispose()
    db.ensure_schema()
    print('TRAFFIC OK · схема сервера проверена')


if __name__ == '__main__':
    try:
        if sys.argv[1:] == ['soft']:
            soft()
        elif sys.argv[1:] == ['traffic']:
            restore_inbox()
            traffic()
        else:
            raise SystemExit('Неверный режим')
    except Exception as exc:
        root = getattr(exc, 'orig', exc)
        print('СТОП. Этап', phase, '· ошибка', type(root).__name__, getattr(root,'sqlstate',''))
        sys.exit(1)
