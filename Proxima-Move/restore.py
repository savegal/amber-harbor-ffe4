"""First deployment only. Run 'python3 restore.py', then 'python3 restore.py start'."""
import fcntl
import hashlib
import os
from pathlib import Path, PurePosixPath
import shutil
import subprocess
import sys
import time
import zipfile

ID = 'BUNDLE_SHA256'
SRC = Path(__file__).resolve().parent
ZIP = SRC / 'hub.zip'
APP = SRC.parent / 'proxima-hub'
DATA = SRC / 'state'
OWNER = SRC / '.prepared'
READY = SRC / '.verified'
PROJECT = 'proxima-hub'
ENV = {k: v for k, v in os.environ.items() if k in {'PATH','HOME','TERM','LANG','DOCKER_CONFIG','XDG_RUNTIME_DIR'}}
SERVICES = ('postgres','soft','traffic','funnel_bots')


def check(ok, why):
    if not ok:
        raise SystemExit('СТОП. ' + why)


def docker(*args, capture=False, compose=False):
    prefix = ['docker']
    if compose:
        prefix += ['compose','-p',PROJECT,'--env-file','.env','-f','compose.yaml']
    result = subprocess.run(prefix + list(args), cwd=APP if compose else SRC, env=ENV,
                            stdout=subprocess.PIPE if capture else None, text=True)
    check(result.returncode == 0, 'Docker вернул ошибку на этапе ' + args[0] + '. Сервисы бота не запускайте повторно вслепую.')
    return result.stdout.strip() if capture else ''


def dc(*args, **kw):
    return docker(*args, compose=True, **kw)


def checksum(path):
    h = hashlib.sha256()
    with path.open('rb') as f:
        for block in iter(lambda: f.read(1024 * 1024), b''):
            h.update(block)
    return h.hexdigest()


def owned(file):
    return file.is_file() and not file.is_symlink() and file.read_text().strip() == ID


def secure_dir(folder):
    check(not folder.is_symlink(), 'Недопустимая ссылка вместо каталога.')
    folder.mkdir(mode=0o700, exist_ok=True)
    os.chmod(folder, 0o700)


def unpack():
    check(ZIP.is_file() and not ZIP.is_symlink(), 'Нет hub.zip рядом со скриптом.')
    os.chmod(ZIP, 0o600)
    print('Проверяю комплект…', flush=True)
    check(checksum(ZIP) == ID, 'Контрольная сумма не совпала. Заново передайте оба файла в двоичном режиме.')
    if not owned(OWNER):
        check(not APP.exists() and not DATA.exists() and not OWNER.exists(), 'Каталог уже существует. Ничего не заменено.')
        check(not docker('ps','-aq','--filter','label=com.docker.compose.project=' + PROJECT,capture=True),
              'Уже есть контейнеры Proxima Hub. Не перезаписываю.')
        volumes = set(docker('volume','ls','-q',capture=True).splitlines())
        check(not any(x.startswith(PROJECT + '_') for x in volumes), 'Уже есть тома Proxima Hub. Не перезаписываю.')
        OWNER.write_text(ID)
    secure_dir(APP)
    secure_dir(DATA)
    with zipfile.ZipFile(ZIP) as z:
        for member in z.infolist():
            p = PurePosixPath(member.filename)
            check(len(p.parts) > 1 and p.parts[0] in ('state','app') and '..' not in p.parts, 'Неожиданный путь в архиве.')
            base = APP if p.parts[0] == 'app' else DATA
            dest = base.joinpath(*p.parts[1:])
            private = base == DATA or dest.name == '.env'
            for parent in reversed(dest.parents):
                if base in parent.parents:
                    check(not parent.is_symlink(), 'Неожиданная ссылка в пути.')
                    parent.mkdir(exist_ok=True)
                    os.chmod(parent, 0o700 if private else 0o755)
            check(not dest.is_symlink(), 'Файл не должен быть символьной ссылкой.')
            if dest.exists():
                h = hashlib.sha256()
                with z.open(member) as src:
                    for chunk in iter(lambda: src.read(1048576), b''):
                        h.update(chunk)
                check(dest.is_file() and h.hexdigest() == checksum(dest), 'Имеющийся файл отличается. Не перезаписываю ' + dest.name)
            else:
                with z.open(member) as src, dest.open('xb') as out:
                    shutil.copyfileobj(src, out, 1024 * 1024)
            os.chmod(dest, 0o600 if private else 0o644)


def status(service):
    item = dc('ps','-q',service,capture=True)
    if not item:
        return 'absent'
    return docker('inspect','--format','{{if .State.Running}}{{if .State.Health}}{{.State.Health.Status}}{{else}}running{{end}}{{else}}stopped{{end}}',item,capture=True)


def stage(service):
    dc('run','--rm','--no-deps','-T','--user','0:0','--volume',str(DATA) + ':/transfer:ro',
       '--entrypoint','python',service,'/transfer/import_data.py',service)


def prepare():
    if owned(READY):
        print('IMPORT OK · проверенный перенос уже выполнен. Повторной записи нет.')
        return
    check(not READY.exists(), 'В каталоге другой перенос.')
    unpack()
    dc('config','-q')
    check(set(dc('config','--services',capture=True).splitlines()) == set(SERVICES), 'Неподдерживаемый состав сервисов.')
    check(not set(dc('ps','--services','--status','running',capture=True).splitlines()) - {'postgres'},
          'Бот уже работает на VPS. Остановитесь и проверьте сервер.')
    print('Собираю образы. Telegram пока не запускается.', flush=True)
    dc('build','soft','traffic','funnel_bots')
    dc('up','-d','--no-deps','postgres')
    for _ in range(65):
        if status('postgres') == 'healthy':
            break
        time.sleep(2)
    else:
        raise SystemExit('СТОП. PostgreSQL не готов. Проверьте docker compose ps.')
    stage('soft')
    stage('traffic')
    READY.write_text(ID)
    print('IMPORT OK · базы и ключи перенесены. Работает только PostgreSQL.')
    print('Если бот на ПК выключен, для запуска выполните python3 restore.py start')


def start():
    check(owned(READY) and owned(OWNER) and APP.is_dir(), 'Сначала нужен успешный перенос с IMPORT OK.')
    check((APP/'.env').is_file(), 'Нет конфигурации.')
    dc('config','-q')
    dc('up','-d','--no-build')
    for _ in range(55):
        states = {s: status(s) for s in SERVICES}
        if all(states[s] == 'healthy' for s in ('postgres','soft','traffic')) and states['funnel_bots'] == 'running':
            dc('ps')
            print('START OK · контейнеры запущены. Проверьте бота в Telegram. Каталог проекта:', APP)
            return
        time.sleep(3)
    dc('ps')
    raise SystemExit('Пуск не подтверждён. Проверьте docker compose ps в каталоге проекта. ПК пока не запускайте.')


def main():
    check(os.geteuid() == 0, 'Войдите на VPS под root.')
    check(shutil.which('docker'), 'На VPS не найден Docker. Сначала установите Docker Engine и плагин Compose.')
    check(sys.argv[1:] in ([], ['start']), 'Команды: python3 restore.py или python3 restore.py start')
    os.umask(0o077)
    secure_dir(SRC)
    docker('compose','version')
    docker('info','--format','{{.ServerVersion}}',capture=True)
    with (SRC/'.lock').open('a') as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        if sys.argv[1:]:
            start()
        else:
            prepare()


if __name__ == '__main__':
    try:
        main()
    except (OSError,zipfile.BadZipFile) as exc:
        print('СТОП. Ошибка файла или процесса:', type(exc).__name__, getattr(exc, 'errno', None))
        sys.exit(1)
