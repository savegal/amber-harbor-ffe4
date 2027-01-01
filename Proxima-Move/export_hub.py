"""Offline export for Proxima Hub, launched via run_local.cmd. No network access."""
import contextlib
import hashlib
import importlib.util
import os
from pathlib import Path
import re
import secrets
import shutil
import sqlite3
import sys
import tempfile
import zipfile

HERE = Path(__file__).resolve().parent
ROOT = next((p for p in (HERE, *HERE.parents) if (p / 'scripts/run_local_hub.py').is_file()), None)
MAIN = 'proxima-local.sqlite3'
NEW = 'proxima.sqlite3'


def require(ok, message):
    if not ok:
        raise SystemExit('СТОП. ' + message)


def snapshot(source, target):
    require(source.is_file() and source.stat().st_size, 'Нет базы ' + str(source))
    with contextlib.closing(sqlite3.connect(source.resolve().as_uri() + '?mode=ro', uri=True, timeout=5)) as src:
        with contextlib.closing(sqlite3.connect(target)) as dest:
            src.backup(dest)
            dest.execute('PRAGMA journal_mode=DELETE')
            require(dest.execute('PRAGMA integrity_check').fetchall() == [('ok',)], 'Ошибка SQLite в ' + source.name)
            require(not dest.execute('PRAGMA foreign_key_check').fetchone(), 'Нарушены связи в ' + source.name)
            return {r[0] for r in dest.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")}


def private_config(launcher, compose):
    path = Path(os.environ.get('PROXIMA_ENV_FILE') or ROOT / '.env').resolve()
    data, meta = launcher._validate_and_merge_env(path, traffic_only=False)
    # Only the variables actually consumed by this Compose stack.
    used = set(re.findall(r'\$\{([A-Z_0-9]+)', compose))
    env = {name: data[name] for name in used if data.get(name)}
    env.update(BOT_TOKEN=meta['bot_token'], SOFT_OWNER_ID=str(meta['owner_id']),
               ADMIN_IDS=str(meta['owner_id']), PROXIMA_HUB_INTERNAL_TOKEN=meta['internal_token'],
               ENABLE_TASK_DISPATCH='true' if meta['dispatch_enabled'] else 'false')
    for new, old in [('BOT_USERNAME', 'TELEGRAM_BOT_USERNAME'), ('NOTIFIER_BOT_TOKEN', 'LEAD_NOTIFIER_BOT_TOKEN')]:
        if not env.get(new) and data.get(old):
            env[new] = data[old]
    # This is a brand new, isolated PostgreSQL database. Never reuse a sample password.
    if not re.fullmatch(r'[a-zA-Z0-9_-]{20,}', env.get('POSTGRES_PASSWORD', '')) or launcher._is_placeholder(env.get('POSTGRES_PASSWORD', '')):
        env['POSTGRES_PASSWORD'] = secrets.token_hex(32)
    for key in ('POSTGRES_USER', 'POSTGRES_DB'):
        if key in env:
            require(re.fullmatch(r'[a-zA-Z_][a-zA-Z0-9_]{0,62}', env[key]), 'Проверьте ' + key + ' в .env.')
    for name, value in env.items():
        require(not set(value).intersection("\r\n'\\\x00"), 'Неподдерживаемый символ в ' + name + '. Значение не выводится.')
    print('Владелец', meta['owner_id'], '| Отправка заказов', env['ENABLE_TASK_DISPATCH'])
    return ''.join(f"{k}='{v}'\n" for k, v in sorted(env.items()))


def export_state(z, work):
    directory = ROOT / 'traffic/.runtime'
    traffic = work / 'traffic.db'
    tables = snapshot(directory / 'local-hub.db', traffic)
    require({'settings', 'workers', 'offers', 'funnels', 'funnel_bots', 'ar_accounts'} <= tables,
            'Не найдены рабочие таблицы Traffic. Проверьте каталог и версию.')
    with contextlib.closing(sqlite3.connect(traffic)) as con:
        require(con.execute("SELECT value FROM settings WHERE key='prices_in_cents'").fetchone() == ('1',),
                'Не подтверждены единицы денежных сумм. Перенос остановлен.')
        print('Traffic · таблиц', len(tables))
        for name in ['workers', 'offers', 'worker_offer_links', 'leads', 'payments', 'funnel_bots', 'funnel_viewers', 'ar_accounts']:
            if name in tables:
                print(' ', name, con.execute('SELECT count(*) FROM ' + name).fetchone()[0])
    z.write(traffic, 'state/traffic.db')
    inbox = directory / 'transition-post-inbox'
    if inbox.is_dir():
        for path in sorted(inbox.iterdir()):
            if path.is_file() and path.suffix in {'.json', '.invalid'}:
                z.write(path, 'state/inbox/' + path.name)
    folder = ROOT / 'soft/data'
    databases = [folder / MAIN]
    databases += sorted(p for p in folder.iterdir() if re.fullmatch(re.escape(MAIN) + r'\.[a-f0-9]{12}\.sqlite3', p.name))
    main_key = folder / (MAIN + '.keys')
    for src in databases:
        dest = work / src.name.replace(MAIN, NEW, 1)
        tables = snapshot(src, dest)
        require('tasks' in tables and 'metadata' in tables, 'Нет таблиц Soft в ' + src.name)
        with contextlib.closing(sqlite3.connect(dest)) as con:
            if src.name == MAIN:
                require('tokora_workspaces' in tables, 'Не найден реестр кабинетов.')
                for (ws,) in con.execute("SELECT id FROM tokora_workspaces WHERE id!='main'"):
                    require((folder / (MAIN + '.' + ws + '.sqlite3')) in databases, 'Отсутствует база дополнительного кабинета ' + ws)
            pending = con.execute("SELECT count(*) FROM tasks WHERE state IN ('queued','starting','running','reconcile','paused','stopping')").fetchone()[0]
            print('Soft ·', src.name, '· таблиц', len(tables), '· незавершённых заказов', pending)
            for table, column in [('tokora_keys','secret'), ('payment_config','api_key'), ('flash_config','api_key'),
                                  ('flash_orders','proxy_data'), ('likes_credentials','secret_enc')]:
                if table in tables and con.execute(f'SELECT 1 FROM {table} WHERE {column} IS NOT NULL AND length({column})>0 LIMIT 1').fetchone():
                    require(main_key.is_file(), 'Не найден основной файл .keys. Нужна копия с ключами.')
        z.write(dest, 'state/soft/' + dest.name)
        key = src.with_name(src.name + '.keys')
        if key.is_file():
            require(key.stat().st_size > 0, 'Пустой файл ключей ' + key.name)
            z.write(key, 'state/soft/' + dest.name + '.keys')


def main():
    require(ROOT, 'Распакуйте Proxima-Move в папку проекта рядом с run_local.cmd.')
    os.chdir(ROOT)
    out = ROOT.parent / 'Proxima-Transfer'
    require(not out.exists(), 'Папка уже существует. Сначала переименуйте старый экспорт ' + str(out))
    spec = importlib.util.spec_from_file_location('local_hub', ROOT / 'scripts/run_local_hub.py')
    launcher = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = launcher
    spec.loader.exec_module(launcher)
    launcher._configure_stdio()
    compose = (ROOT / 'compose.yaml').read_text(encoding='utf-8-sig')
    require(all(word in compose for word in ('name: proxima-hub','postgres_data:', 'soft_data:', '/app/data/proxima.sqlite3','traffic_runtime:', 'funnel_bots:')), 'Структура compose.yaml отличается от ожидаемой.')
    config = private_config(launcher, compose)
    lock = launcher._LocalSupervisorLock(launcher.SUPERVISOR_LOCK_PATH)
    try:
        lock.acquire()
    except RuntimeError:
        raise SystemExit('СТОП. Выключите локальный Hub через Ctrl+C и дождитесь завершения.')
    try:
        with tempfile.TemporaryDirectory(prefix='proxima-copy-', dir=ROOT.parent) as tmp:
            work = Path(tmp)
            ready = work / 'Proxima-Transfer'
            ready.mkdir(mode=0o700)
            archive = ready / 'hub.zip'
            with zipfile.ZipFile(archive, 'x', compression=zipfile.ZIP_DEFLATED, compresslevel=4) as z:
                for name in ('compose.yaml', 'soft/Dockerfile', 'soft/.dockerignore',
                             'soft/Dockerfile.hub', 'soft/Dockerfile.hub.dockerignore', 'soft/requirements.txt',
                             'soft/docs/tokora-openapi.json', 'traffic/Dockerfile','traffic/.dockerignore',
                             'traffic/requirements.txt'):
                    z.write(ROOT / name, 'app/' + name)
                z.writestr('app/deploy/backup.sh', (ROOT / 'deploy/backup.sh').read_text(encoding='utf-8-sig'))
                for pattern in ('soft/proxima_bot/**/*.py','traffic/*.py','traffic/scripts/**/*.py'):
                    for src in sorted(ROOT.glob(pattern)):
                        if src.is_file() and not src.is_symlink() and '__pycache__' not in src.parts:
                            z.write(src, 'app/' + src.relative_to(ROOT).as_posix())
                z.writestr('app/.env', config)
                z.write(HERE / 'import_data.py', 'state/import_data.py')
                export_state(z, work)
            with zipfile.ZipFile(archive) as z:
                require(z.testzip() is None, 'Ошибка при проверке архива.')
                for name in ['traffic/app.py','traffic/db.py','traffic/funnel_runner.py','traffic/scripts/healthcheck.py',
                             'traffic/scripts/migrate_sqlite_to_postgres.py','soft/proxima_bot/__main__.py']:
                    require('app/' + name in z.namelist(), 'Нет файла ' + name)
            with archive.open('rb') as fh:
                checksum = hashlib.file_digest(fh, 'sha256').hexdigest()
            server = (HERE / 'restore.py').read_text(encoding='utf-8').replace('BUNDLE_SHA256', checksum)
            (ready / 'restore.py').write_text(server, encoding='utf-8', newline='\n')
            ready.rename(out)
    finally:
        lock.release()
    print('\nEXPORT OK · Готово:', out)
    print('Внутри закрытые данные и ключи. Переносите только на свой VPS через SFTP.')
    print('Не запускайте локального бота, пока не завершите перенос.')


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        print('СТОП. Экспорт прерван.', type(error).__name__)
        if isinstance(error, (OSError, sqlite3.Error, ValueError)):
            print(error)
        sys.exit(1)
