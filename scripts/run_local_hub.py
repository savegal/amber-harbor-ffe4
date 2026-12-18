"""Local Windows/cross-platform launcher for running Proxima Hub in cmd."""
from __future__ import annotations

import argparse
import atexit
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import ctypes
from ctypes import wintypes
from hashlib import sha256
from ipaddress import IPv4Address
import os
from pathlib import Path
import secrets
import re
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from urllib.parse import urlsplit


HUB_ROOT = Path(__file__).resolve().parents[1]
TRAFFIC_DIR = HUB_ROOT / "traffic"
SOFT_DIR = HUB_ROOT / "soft"
VENV_PYTHON = Path("Scripts/python.exe") if os.name == "nt" else Path("bin/python")

LOCAL_TRAFFIC_DB = TRAFFIC_DIR / ".runtime" / "local-hub.db"
LOCAL_SOFT_DB = SOFT_DIR / "data" / "proxima-local.sqlite3"
SUPERVISOR_LOCK_PATH = HUB_ROOT / ".runtime" / "local-hub.lock"

DEFAULT_SOFT_PORT = 8081
DEFAULT_ACCESS_PORT = 8082
TELEGRAM_API_FALLBACK_IPV4S = ("149.154.167.220", "149.154.167.99")

SYSTEM_ENV_KEYS = frozenset("""
PATH SYSTEMROOT WINDIR SYSTEMDRIVE COMSPEC PATHEXT TEMP TMP TMPDIR USERPROFILE
LOCALAPPDATA APPDATA NUMBER_OF_PROCESSORS SSL_CERT_FILE SSL_CERT_DIR
""".split())
TRAFFIC_ENV_KEYS = frozenset("""
BOT_USERNAME TELEGRAM_BOT_USERNAME NOTIFIER_BOT_TOKEN LEAD_NOTIFIER_BOT_TOKEN
RECRUITMENT_OWNER_ID ALLOW_LEGACY_START_MARK_BOOTSTRAP BOT_TIMEZONE
PROXIMA_HUB_BRIDGE_TIMEOUT_SECONDS DB_POOL_SIZE DB_MAX_OVERFLOW DB_POOL_TIMEOUT_SECONDS
CHANNEL_ADMIN_REPORT_QUERY_TIMEOUT_SECONDS CHANNEL_ADMIN_SCAN_INTERVAL_SECONDS
LEAD_INGEST_DRAIN_SECONDS LEAD_INGEST_HEALTH_MAX_AGE_SECONDS LEAD_INGEST_MAX_ATTEMPTS
LEAD_INGEST_RETENTION_DAYS LEAD_INGEST_SHUTDOWN_SECONDS LEAD_INGEST_WORKERS
LEAD_NOTIFIER_BATCH_SIZE LEAD_NOTIFIER_CHAT_INTERVAL_MS LEAD_NOTIFIER_HEALTH_MAX_AGE_SECONDS
LEAD_NOTIFIER_MESSAGES_PER_SECOND LEAD_NOTIFIER_REQUEST_TIMEOUT_SECONDS LEAD_NOTIFIER_RETENTION_DAYS
LEAD_NOTIFIER_SEND_WORKERS LEAD_NOTIFIER_WAITING_MAX_PER_WORKER LEAD_NOTIFIER_WAITING_RETENTION_HOURS
RUNTIME_HEARTBEAT_MAX_AGE_SECONDS TRAFFIC_QUALITY_ALERT_COOLDOWN_MINUTES TRAFFIC_QUALITY_ALERT_PERCENT
TRAFFIC_QUALITY_ESCALATION_MIN_MINUTES TRAFFIC_QUALITY_MIN_KNOWN TRAFFIC_QUALITY_MIN_NONSTANDARD
TRAFFIC_QUALITY_MIN_TOTAL TRAFFIC_QUALITY_MIN_UNKNOWN TRAFFIC_QUALITY_PEER_GAP_PERCENT
TRAFFIC_QUALITY_UNKNOWN_ALERT_PERCENT TRAFFIC_QUALITY_UNKNOWN_PEER_GAP_PERCENT TRAFFIC_QUALITY_WINDOW_MINUTES
TRANSITION_ACCESS_CHECK_INTERVAL_MINUTES TRANSITION_ACCESS_RETRY_MINUTES TRANSITION_JOB_BATCH_SIZE
TRANSITION_JOB_MAX_ATTEMPTS TRANSITION_TELEGRAM_DELAY_MS
""".split())
SOFT_ENV_KEYS = frozenset("""
TOKORA_BASE_URL TOKORA_API_KEY MAX_ACTIVE_TASKS MAX_TASKS_PER_DAY MAX_OPEN_TASKS BOT_TIMEZONE
POLL_SECONDS UPSTREAM_TIMEOUT XROCKET_API_TOKEN XROCKET_TESTNET RESTRICTED_MODES ENABLE_TASK_DISPATCH
""".split())

def _configure_stdio() -> None:
    if os.name == "nt" and sys.stdout.isatty():
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        previous_cp = kernel32.GetConsoleOutputCP()
        # Legacy conhost replaces Cyrillic under CP437 and can fail writes
        # under CP65001. CP866 keeps Russian console output readable.
        if previous_cp and previous_cp != 866 and kernel32.SetConsoleOutputCP(866):
            atexit.register(kernel32.SetConsoleOutputCP, previous_cp)

    for stream in (sys.stdout, sys.stderr):
        if stream is not None and hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")


def _print_lock_factory() -> threading.Lock:
    return threading.Lock()


_PRINT_LOCK = _print_lock_factory()


def _log(prefix: str, message: str) -> None:
    line = f"[{prefix}] {message}"
    with _PRINT_LOCK:
        try:
            print(line, flush=True)
        except OSError:
            safe = line.encode("ascii", errors="replace").decode("ascii")
            print(safe, flush=True)


def _is_placeholder(value: str) -> bool:
    upper = value.strip().upper()
    return not upper or upper.startswith(("CHANGE_ME", "PUT_"))


def _parse_dotenv_fallback(env_path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    for raw_line in env_path.read_text(encoding="utf-8-sig").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[7:].lstrip()
        if "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        if not key:
            continue
        val = val.strip()
        if len(val) >= 2 and val[0] == val[-1] and val[0] in ('"', "'"):
            val = val[1:-1]
        elif " #" in val:
            val = val.split(" #", 1)[0].rstrip()
        values[key] = val
    return values


def load_env_file(env_path: Path) -> dict[str, str]:
    try:
        from dotenv import dotenv_values

        raw = dotenv_values(env_path)
        return {str(k): str(v) for k, v in raw.items() if k and v is not None}
    except ImportError:
        return _parse_dotenv_fallback(env_path)


def _resolve_python(explicit_env_name: str, default_path: Path, component_name: str, setup_dir: Path) -> Path:
    explicit = os.environ.get(explicit_env_name, "").strip()
    if explicit:
        candidate = Path(explicit).expanduser()
        if not candidate.is_file():
            raise RuntimeError(f"Путь из {explicit_env_name} не найден: {candidate}")
        return candidate.resolve()

    venv_dir = setup_dir / ".venv"
    setup_pending = venv_dir / ".proxima-setup-pending"
    requirements_stamp = venv_dir / ".proxima-requirements-sha256"
    requirements_hash = sha256((setup_dir / "requirements.txt").read_bytes()).hexdigest()
    valid_python = False
    if default_path.is_file():
        try:
            probe = subprocess.run(
                [str(default_path), "-c", "import sys; sys.exit(sys.version_info < (3, 12))"],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=10,
            )
        except (OSError, subprocess.TimeoutExpired):
            pass
        else:
            valid_python = probe.returncode == 0
            if valid_python and not setup_pending.exists() and requirements_stamp.is_file() and (
                    requirements_stamp.read_bytes().strip() == requirements_hash.encode("ascii")):
                return default_path.resolve()

    if not valid_python and sys.version_info < (3, 12):
        raise RuntimeError("Для создания локальных окружений установите Python 3.12 или новее.")
    venv_dir.mkdir(parents=True, exist_ok=True)
    setup_pending.touch()
    _log("local", f"Готовлю окружение {component_name} и устанавливаю зависимости из requirements.txt…")
    try:
        if not valid_python:
            subprocess.run([sys.executable, "-m", "venv", str(venv_dir)], cwd=setup_dir, check=True)
        subprocess.run(
            [str(default_path), "-m", "pip", "install", "-r", "requirements.txt"], cwd=setup_dir, check=True,
        )
        requirements_stamp.write_text(requirements_hash+"\n",encoding="ascii")
    except (OSError, subprocess.CalledProcessError) as exc:
        raise RuntimeError(f"Не удалось подготовить Python-окружение {component_name}: {exc}") from exc
    setup_pending.unlink()
    return default_path.resolve()


def _validate_timezone(python: Path, timezone_name: str) -> None:
    # On Windows the timezone database is provided by the service's tzdata package.
    result = subprocess.run(
        [str(python), "-c", "from zoneinfo import ZoneInfo; import sys; ZoneInfo(sys.argv[1])", timezone_name],
        capture_output=True, text=True, timeout=10,
    )
    if result.returncode:
        raise ValueError(f"Не удалось загрузить часовой пояс BOT_TIMEZONE={timezone_name!r}.")


def _parse_admin_ids(raw_value: str) -> list[int]:
    raw = raw_value.strip()
    if not raw or _is_placeholder(raw):
        raise ValueError("Укажите ваш числовой Telegram ID в ADMIN_IDS в файле .env.")
    chunks = [chunk.strip() for chunk in raw.split(",")]
    if any(not chunk.isascii() or not chunk.isdigit() or int(chunk) <= 0 for chunk in chunks):
        raise ValueError("ADMIN_IDS должен содержать положительные числовые Telegram ID через запятую.")
    ids = [int(chunk) for chunk in chunks]
    if len(ids) != len(set(ids)):
        raise ValueError("ADMIN_IDS не должен содержать повторяющихся Telegram ID.")
    return ids


def _validate_and_merge_env(
    env_path: Path,
    *,
    traffic_only: bool,
) -> tuple[dict[str, str], dict[str, object]]:
    if not env_path.is_file():
        raise RuntimeError(
            f"Не найден файл настроек: {env_path}\n"
            f"Скопируйте .env.example в .env в корне проекта и заполните хотя бы:\n"
            f"  BOT_TOKEN=<токен от @BotFather>\n"
            f"  ADMIN_IDS=<ваш числовой Telegram ID>\n"
            f"  SOFT_OWNER_ID=<ваш числовой Telegram ID>"
        )

    file_values = load_env_file(env_path)
    merged = {**file_values, **os.environ}
    # Always treat .env values as primary when OS env has empty strings.
    for key, val in file_values.items():
        if not os.environ.get(key):
            merged[key] = val

    bot_token = (merged.get("BOT_TOKEN") or merged.get("TELEGRAM_BOT_TOKEN") or "").strip()
    if _is_placeholder(bot_token) or ":" not in bot_token or not bot_token.split(":", 1)[0].isdigit():
        raise ValueError("Укажите рабочий токен бота в BOT_TOKEN в файле .env (получить можно у @BotFather).")

    admin_ids = _parse_admin_ids(merged.get("ADMIN_IDS", ""))
    soft_owner_raw = (merged.get("SOFT_OWNER_ID") or merged.get("OWNER_ID") or "").strip()

    if not traffic_only:
        if len(admin_ids) != 1:
            raise ValueError("В режиме Proxima Hub укажите ровно один числовой Telegram ID в ADMIN_IDS.")
        if _is_placeholder(soft_owner_raw) or not soft_owner_raw.isascii() or not soft_owner_raw.isdigit():
            raise ValueError("Укажите тот же числовой Telegram ID в SOFT_OWNER_ID в файле .env.")
        if int(soft_owner_raw) != admin_ids[0]:
            raise ValueError("ADMIN_IDS и SOFT_OWNER_ID в .env должны совпадать (один и тот же владелец).")

    timezone_name = (merged.get("BOT_TIMEZONE") or "Asia/Jerusalem").strip()
    if not traffic_only:
        tokora_url = (merged.get("TOKORA_BASE_URL") or "https://tokora.online").strip().rstrip("/")
        parsed = urlsplit(tokora_url)
        if parsed.scheme != "https" or not parsed.hostname or parsed.username is not None or parsed.query or parsed.fragment:
            raise ValueError("TOKORA_BASE_URL должен быть корректным HTTPS URL без логина, query и fragment.")

    raw_internal_token = (merged.get("PROXIMA_HUB_INTERNAL_TOKEN") or "").strip()
    ephemeral_token = False
    if len(raw_internal_token) >= 32 and not _is_placeholder(raw_internal_token):
        internal_token = raw_internal_token
    else:
        internal_token = secrets.token_hex(32)
        ephemeral_token = True

    dispatch_enabled = (merged.get("ENABLE_TASK_DISPATCH") or "false").strip().lower() == "true"

    meta: dict[str, object] = {
        "bot_token": bot_token,
        "admin_ids": admin_ids,
        "owner_id": admin_ids[0],
        "internal_token": internal_token,
        "ephemeral_token": ephemeral_token,
        "dispatch_enabled": dispatch_enabled,
        "timezone_name": timezone_name,
    }
    return merged, meta


def _port_available(host: str, port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        try:
            sock.bind((host, port))
        except OSError:
            return False
    return True


def _pick_free_port(host: str, *, exclude: set[int] | tuple[int, ...] = ()) -> int:
    for _ in range(10):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind((host, 0))
            port = int(sock.getsockname()[1])
        if port not in exclude:
            return port
    raise RuntimeError("Не удалось выделить свободный локальный порт.")


def _resolve_port(
    raw_value: str | None,
    default_port: int,
    *,
    name: str,
    exclude: set[int] | tuple[int, ...] = (),
) -> tuple[int, bool]:
    raw = (raw_value or "").strip()
    if raw:
        if not raw.isdigit() or not (1 <= int(raw) <= 65535):
            raise ValueError(f"{name} должен быть числом от 1 до 65535 (сейчас {raw!r}).")
        port = int(raw)
        if port in exclude or not _port_available("127.0.0.1", port):
            raise RuntimeError(f"Заданный порт {name}=127.0.0.1:{port} уже занят.")
        return port, False
    if default_port not in exclude and _port_available("127.0.0.1", default_port):
        return default_port, False
    return _pick_free_port("127.0.0.1", exclude=set(exclude)), True


def _build_child_envs(
    base_env: dict[str, str],
    meta: dict[str, object],
    *,
    traffic_db: Path,
    soft_db: Path,
    soft_port: int | None,
    access_port: int,
    traffic_only: bool,
) -> tuple[dict[str, str], dict[str, str] | None]:
    common = {k: str(v) for k, v in base_env.items() if k.upper() in SYSTEM_ENV_KEYS}
    telegram_ipv4 = (base_env.get("TELEGRAM_API_IPV4") or "").strip()
    if telegram_ipv4:
        try:
            common["TELEGRAM_API_IPV4"] = str(IPv4Address(telegram_ipv4))
        except ValueError as exc:
            raise ValueError("TELEGRAM_API_IPV4 должен содержать один IPv4-адрес без порта.") from exc
    common["PROXIMA_DISABLE_DOTENV"] = "true"
    common["PYTHONUTF8"] = "1"
    common["PYTHONIOENCODING"] = "utf-8"

    owner_id = str(meta["owner_id"])
    bot_token = str(meta["bot_token"])
    internal_token = str(meta["internal_token"])

    traffic_env = {**common, **{k: v for k, v in base_env.items() if k in TRAFFIC_ENV_KEYS}}
    traffic_env["APP_ENV"] = "development"
    traffic_env["ALLOW_SQLITE_IN_PRODUCTION"] = "false"
    traffic_env["DATABASE_URL"] = "sqlite:///" + traffic_db.resolve().as_posix()
    traffic_env["BOT_TOKEN"] = bot_token
    traffic_env["ADMIN_IDS"] = ",".join(str(x) for x in meta["admin_ids"])
    traffic_env["SOFT_OWNER_ID"] = owner_id
    traffic_env["PROXIMA_HUB_ACCESS_HOST"] = "127.0.0.1"
    traffic_env["PROXIMA_HUB_ACCESS_PORT"] = str(access_port)
    if traffic_only or soft_port is None:
        traffic_env["PROXIMA_HUB_TRAFFIC_ONLY"] = "1"
        traffic_env["PROXIMA_HUB_SOFT_URL"] = ""
        traffic_env["PROXIMA_HUB_INTERNAL_TOKEN"] = ""
        return traffic_env, None

    traffic_env["PROXIMA_HUB_SOFT_URL"] = f"http://127.0.0.1:{soft_port}"
    traffic_env["PROXIMA_HUB_INTERNAL_TOKEN"] = internal_token

    soft_env = {**common, **{k: v for k, v in base_env.items() if k in SOFT_ENV_KEYS}}
    soft_env["TELEGRAM_BOT_TOKEN"] = bot_token
    soft_env["OWNER_ID"] = owner_id
    soft_env["ADMIN_IDS"] = owner_id
    soft_env["DATABASE_PATH"] = str(soft_db.resolve())
    soft_env["PROXIMA_HUB_MODE"] = "true"
    soft_env["PROXIMA_HUB_HOST"] = "127.0.0.1"
    soft_env["PROXIMA_HUB_PORT"] = str(soft_port)
    soft_env["PROXIMA_HUB_INTERNAL_TOKEN"] = internal_token
    soft_env["PROXIMA_HUB_TRAFFIC_URL"] = f"http://127.0.0.1:{access_port}"
    return traffic_env, soft_env


class _LocalSupervisorLock:
    """Ensure only one local Hub supervisor runs at a time."""

    def __init__(self, lock_path: Path) -> None:
        self.lock_path = lock_path
        self._handle = None

    def acquire(self) -> None:
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        handle = open(self.lock_path, "a+", encoding="utf-8")
        try:
            handle.seek(0, os.SEEK_END)
            if handle.tell() == 0:
                handle.write("1")
                handle.flush()
            handle.seek(0)
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            handle.close()
            raise RuntimeError(
                "Локальный Proxima Hub уже запущен в другом окне cmd.\n"
                "Закройте или остановите запущенный экземпляр (Ctrl+C), затем попробуйте снова."
            ) from exc
        self._handle = handle

    def release(self) -> None:
        handle, self._handle = self._handle, None
        if handle is None:
            return
        try:
            if os.name == "nt":
                import msvcrt

                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        finally:
            handle.close()


class _WindowsJobGuard:
    """Kill child processes automatically if the cmd window or supervisor closes."""

    def __init__(self) -> None:
        self._handle = None
        if os.name != "nt":
            return
        try:
            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)

            class _IO_COUNTERS(ctypes.Structure):
                _fields_ = [
                    ("ReadOperationCount", ctypes.c_uint64),
                    ("WriteOperationCount", ctypes.c_uint64),
                    ("OtherOperationCount", ctypes.c_uint64),
                    ("ReadTransferCount", ctypes.c_uint64),
                    ("WriteTransferCount", ctypes.c_uint64),
                    ("OtherTransferCount", ctypes.c_uint64),
                ]

            class _BASIC_LIMIT_INFO(ctypes.Structure):
                _fields_ = [
                    ("PerProcessUserTimeLimit", ctypes.c_int64),
                    ("PerJobUserTimeLimit", ctypes.c_int64),
                    ("LimitFlags", wintypes.DWORD),
                    ("MinimumWorkingSetSize", ctypes.c_size_t),
                    ("MaximumWorkingSetSize", ctypes.c_size_t),
                    ("ActiveProcessLimit", wintypes.DWORD),
                    ("Affinity", ctypes.c_size_t),
                    ("PriorityClass", wintypes.DWORD),
                    ("SchedulingClass", wintypes.DWORD),
                ]

            class _EXTENDED_LIMIT_INFO(ctypes.Structure):
                _fields_ = [
                    ("BasicLimitInformation", _BASIC_LIMIT_INFO),
                    ("IoInfo", _IO_COUNTERS),
                    ("ProcessMemoryLimit", ctypes.c_size_t),
                    ("JobMemoryLimit", ctypes.c_size_t),
                    ("PeakProcessMemoryUsed", ctypes.c_size_t),
                    ("PeakJobMemoryUsed", ctypes.c_size_t),
                ]

            job = kernel32.CreateJobObjectW(None, None)
            if not job:
                return
            info = _EXTENDED_LIMIT_INFO()
            info.BasicLimitInformation.LimitFlags = 0x00002000  # JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
            ok = kernel32.SetInformationJobObject(
                job,
                9,  # JobObjectExtendedLimitInformation
                ctypes.byref(info),
                ctypes.sizeof(info),
            )
            if not ok:
                kernel32.CloseHandle(job)
                return
            self._kernel32 = kernel32
            self._handle = job
        except Exception:
            self._handle = None

    def assign(self, proc: subprocess.Popen[str]) -> None:
        if self._handle is None or os.name != "nt":
            return
        try:
            process_handle = getattr(proc, "_handle", None)
            if process_handle:
                self._kernel32.AssignProcessToJobObject(self._handle, int(process_handle))
        except Exception:
            pass

    def close(self) -> None:
        if self._handle is not None and os.name == "nt":
            try:
                self._kernel32.CloseHandle(self._handle)
            except Exception:
                pass
            self._handle = None


@contextmanager
def _supervisor_lock():
    lock = _LocalSupervisorLock(SUPERVISOR_LOCK_PATH)
    lock.acquire()
    try:
        yield lock
    finally:
        lock.release()


def _stream_output(
    proc: subprocess.Popen[str],
    prefix: str,
    recent_lines: deque[str] | None = None,
) -> threading.Thread:
    def _reader() -> None:
        assert proc.stdout is not None
        try:
            with proc.stdout as pipe:
                for raw_line in pipe:
                    line = raw_line.rstrip("\r\n")
                    if recent_lines is not None:
                        recent_lines.append(line)
                    _log(prefix, line)
        except Exception:
            pass

    thread = threading.Thread(target=_reader, name=f"log-{prefix}", daemon=True)
    thread.start()
    return thread


def _spawn_service(
    cmd: list[str],
    *,
    cwd: Path,
    env: dict[str, str],
    job_guard: _WindowsJobGuard,
) -> subprocess.Popen[str]:
    kwargs: dict[str, object] = {
        "cwd": str(cwd),
        "env": env,
        "stdout": subprocess.PIPE,
        "stderr": subprocess.STDOUT,
        "stdin": subprocess.DEVNULL,
        "text": True,
        "encoding": "utf-8",
        "errors": "replace",
        "bufsize": 1,
    }
    if os.name == "nt":
        kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
    else:
        kwargs["start_new_session"] = True
    proc = subprocess.Popen(cmd, **kwargs)
    job_guard.assign(proc)
    return proc


def _stop_service(proc: subprocess.Popen[str] | None, name: str, *, timeout: float = 12.0) -> None:
    if proc is None or proc.poll() is not None:
        return
    _log("local", f"Останавливаю {name}…")
    try:
        if os.name == "nt":
            proc.send_signal(signal.CTRL_BREAK_EVENT)
        else:
            proc.terminate()
    except Exception:
        pass
    try:
        proc.wait(timeout=timeout)
        return
    except subprocess.TimeoutExpired:
        pass
    _log("local", f"{name} не завершился за {int(timeout)}с — принудительная остановка.")
    try:
        proc.terminate()
        proc.wait(timeout=4.0)
        return
    except subprocess.TimeoutExpired:
        pass
    except Exception:
        return
    try:
        proc.kill()
        proc.wait(timeout=3.0)
    except Exception:
        pass


def _wait_soft_health(
    soft_proc: subprocess.Popen[str],
    port: int,
    recent_lines: deque[str],
    stop_requested: threading.Event,
    *,
    timeout: float = 20.0,
) -> None:
    deadline = time.monotonic() + timeout
    url = f"http://127.0.0.1:{port}/healthz"
    while time.monotonic() < deadline and not stop_requested.is_set():
        code = soft_proc.poll()
        if code is not None:
            tail = "\n".join(recent_lines)
            raise RuntimeError(f"Soft завершился при запуске (код {code}).\n{tail}".strip())
        try:
            with urllib.request.urlopen(url, timeout=1.0) as resp:
                if resp.status == 200:
                    return
        except Exception:
            time.sleep(0.15)
    if stop_requested.is_set():
        raise KeyboardInterrupt()
    raise TimeoutError(f"Soft HTTP-сервер не ответил на {url} за {int(timeout)}с.")


def _run_dry_check(
    *,
    traffic_python: Path,
    soft_python: Path | None,
    base_env: dict[str, str],
    meta: dict[str, object],
    traffic_only: bool,
) -> int:
    _log("check", "Проверка окружения и схем (без подключения к Telegram)…")
    with tempfile.TemporaryDirectory(prefix="proxima_local_check_", ignore_cleanup_errors=True) as tmp:
        tmp_path = Path(tmp)
        traffic_env, soft_env = _build_child_envs(
            base_env,
            meta,
            traffic_db=tmp_path / "traffic-check.db",
            soft_db=tmp_path / "soft-check.sqlite3",
            soft_port=DEFAULT_SOFT_PORT if not traffic_only else None,
            access_port=DEFAULT_ACCESS_PORT,
            traffic_only=traffic_only,
        )

        if soft_env is not None and soft_python is not None:
            soft_code = (
                "from proxima_bot.config import Config; "
                "from proxima_bot.advanced_db import ExtendedStore; "
                "from proxima_bot.hub_server import HubHttpServer; "
                "from proxima_bot.workspace_app import WorkspaceApp; "
                "cfg = Config.from_env(); "
                "db = ExtendedStore(cfg.database_path, timezone_name=cfg.timezone_name); "
                "app = WorkspaceApp(cfg, db, None, None); "
                "HubHttpServer(app, cfg.hub_internal_token, host=cfg.hub_host, port=cfg.hub_port).build_web_app(); "
                "db.close(); "
                "print('SOFT_CHECK_OK')"
            )
            soft_res = subprocess.run(
                [str(soft_python), "-c", soft_code],
                cwd=str(SOFT_DIR),
                env=soft_env,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=30,
            )
            if soft_res.returncode != 0 or "SOFT_CHECK_OK" not in soft_res.stdout:
                _log("check", f"Ошибка проверки Soft:\n{soft_res.stdout}\n{soft_res.stderr}".strip())
                return 1
            _log("check", "Soft: конфиг, зависимости, шифрование и SQLite-схема OK")

        traffic_code = (
            "import asyncio; "
            "import app, db, hub_bridge; "
            "hub_bridge.validate_hub_config(); "
            "db.ensure_schema(); "
            "assert app.bot is not None; "
            "hub_bridge.access_web_app(app.CFG.HUB_INTERNAL_TOKEN or 'local-check-unused', app.CFG.ADMIN_IDS); "
            "db.engine.dispose(); "
            "asyncio.run(db.async_engine.dispose()); "
            "print('TRAFFIC_CHECK_OK')"
        )
        traffic_res = subprocess.run(
            [str(traffic_python), "-c", traffic_code],
            cwd=str(TRAFFIC_DIR),
            env=traffic_env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=45,
        )
        if traffic_res.returncode != 0 or "TRAFFIC_CHECK_OK" not in traffic_res.stdout:
            _log("check", f"Ошибка проверки Traffic:\n{traffic_res.stdout}\n{traffic_res.stderr}".strip())
            return 1
        _log("check", "Traffic: конфиг, зависимости, Hub-мост и SQLite-схема OK")

    _print_summary(meta, traffic_only=traffic_only, soft_port=None, access_port=None, dry_check=True)
    _log("check", "Всё готово. Для запуска бота выполните: run_local.cmd")
    return 0


def _reset_local_databases() -> int:
    with _supervisor_lock():
        removed: list[Path] = []
        workspace = HUB_ROOT.resolve()
        sqlite_suffixes = ("", "-wal", "-shm", "-journal")
        candidates = [db.with_name(db.name + suffix) for db in (LOCAL_TRAFFIC_DB, LOCAL_SOFT_DB) for suffix in sqlite_suffixes]
        candidates.append(LOCAL_SOFT_DB.with_name(LOCAL_SOFT_DB.name + ".keys"))
        cabinet = re.compile(re.escape(LOCAL_SOFT_DB.name) + r"\.[0-9a-f]{12}\.sqlite3(?:-wal|-shm|-journal|\.keys)?")
        if LOCAL_SOFT_DB.parent.is_dir():
            candidates.extend(path for path in LOCAL_SOFT_DB.parent.iterdir() if cabinet.fullmatch(path.name))
        for path in candidates:
            if not path.is_symlink() and path.is_file() and path.resolve().is_relative_to(workspace):
                path.unlink()
                removed.append(path)
        if removed:
            for path in removed:
                _log("reset", f"Удалено: {path.relative_to(HUB_ROOT)}")
        else:
            _log("reset", "Локальные тестовые базы уже чистые.")
        return 0


def _print_summary(
    meta: dict[str, object],
    *,
    traffic_only: bool,
    soft_port: int | None,
    access_port: int | None,
    dry_check: bool = False,
) -> None:
    mode_label = "Traffic-only (без Soft)" if traffic_only else "Proxima Hub (Traffic + Soft)"
    _log("local", f"Режим: {mode_label}")
    _log("local", f"Владелец (ADMIN_IDS / SOFT_OWNER_ID): {meta['owner_id']}")
    _log("local", f"БД Traffic (SQLite): {LOCAL_TRAFFIC_DB.relative_to(HUB_ROOT)}")
    if not traffic_only:
        _log("local", f"БД Soft (SQLite): {LOCAL_SOFT_DB.relative_to(HUB_ROOT)}")
        if meta["ephemeral_token"]:
            _log(
                "local",
                "PROXIMA_HUB_INTERNAL_TOKEN не задан в .env — сгенерирован временный токен для этой сессии.",
            )
        if not dry_check and soft_port is not None and access_port is not None:
            _log("local", f"Локальный мост: Traffic 127.0.0.1:{access_port} <-> Soft 127.0.0.1:{soft_port}")
    if meta["dispatch_enabled"]:
        _log("local", "ВНИМАНИЕ: ENABLE_TASK_DISPATCH=true — отправка заказов в Tokora ВКЛЮЧЕНА.")
    else:
        _log("local", "Безопасный тест: ENABLE_TASK_DISPATCH=false (реальные заказы не отправляются).")


def _probe_telegram_endpoint(ip: str, timeout: float) -> float | None:
    """Measure TLS+HTTP reachability of api.telegram.org through a candidate IPv4."""
    started = time.monotonic()
    context = ssl.create_default_context()
    try:
        with socket.create_connection((ip, 443), timeout=timeout) as raw_sock:
            raw_sock.settimeout(timeout)
            with context.wrap_socket(raw_sock, server_hostname="api.telegram.org") as tls_sock:
                tls_sock.settimeout(timeout)
                tls_sock.sendall(
                    b"GET /bot0:probe/getMe HTTP/1.1\r\n"
                    b"Host: api.telegram.org\r\n"
                    b"Connection: close\r\n\r\n"
                )
                head = tls_sock.recv(64)
        status_line = head.split(b"\r\n", 1)[0]
        parts = status_line.split(b" ", 2)
        if not status_line.startswith(b"HTTP/") or len(parts) < 2 or not parts[1].isdigit():
            return None
        if int(parts[1]) >= 500:
            return None
        return time.monotonic() - started
    except (OSError, ssl.SSLError, ValueError):
        return None


def _auto_select_telegram_ipv4(base_env: dict[str, str]) -> tuple[str | None, str | None]:
    """Return a fast official Telegram IPv4 when OS DNS resolves to an unreachable IP."""
    if (base_env.get("TELEGRAM_API_IPV4") or "").strip():
        return None, None
    try:
        infos = socket.getaddrinfo("api.telegram.org", 443, socket.AF_INET, socket.SOCK_STREAM)
        dns_ips = list(dict.fromkeys(str(info[4][0]) for info in infos if info and info[4]))
    except OSError:
        dns_ips = []

    if dns_ips:
        with ThreadPoolExecutor(max_workers=min(len(dns_ips), 4)) as pool:
            dns_results = list(pool.map(lambda ip: (ip, _probe_telegram_endpoint(ip, 0.9)), dns_ips))
        if any(latency is not None for _ip, latency in dns_results):
            return None, None

    candidates = [ip for ip in TELEGRAM_API_FALLBACK_IPV4S if ip not in dns_ips]
    if not candidates:
        return None, None
    with ThreadPoolExecutor(max_workers=len(candidates)) as pool:
        probed = [
            (ip, latency)
            for ip, latency in pool.map(lambda ip: (ip, _probe_telegram_endpoint(ip, 1.5)), candidates)
            if latency is not None
        ]
    if not probed:
        return None, None
    best_ip, best_latency = min(probed, key=lambda item: item[1])
    dns_label = ", ".join(dns_ips) if dns_ips else "не определён"
    note = (
        f"DNS api.telegram.org ({dns_label}) не отвечает — "
        f"выбран быстрый Telegram IPv4 {best_ip} ({int(best_latency * 1000)} мс)."
    )
    return best_ip, note


def run_live(
    *,
    traffic_python: Path,
    soft_python: Path | None,
    base_env: dict[str, str],
    meta: dict[str, object],
    traffic_only: bool,
) -> int:
    with _supervisor_lock():
        LOCAL_TRAFFIC_DB.parent.mkdir(parents=True, exist_ok=True)
        if not traffic_only:
            LOCAL_SOFT_DB.parent.mkdir(parents=True, exist_ok=True)

        auto_ip, auto_ip_note = _auto_select_telegram_ipv4(base_env)
        effective_env = {**base_env, "TELEGRAM_API_IPV4": auto_ip} if auto_ip else base_env

        soft_port: int | None = None
        if not traffic_only:
            soft_port, soft_reassigned = _resolve_port(
                effective_env.get("PROXIMA_HUB_PORT"),
                DEFAULT_SOFT_PORT,
                name="PROXIMA_HUB_PORT",
            )
            if soft_reassigned:
                _log("local", f"Порт 8081 занят, для Soft выбран свободный порт {soft_port}.")

        access_port, access_reassigned = _resolve_port(
            effective_env.get("PROXIMA_HUB_ACCESS_PORT"),
            DEFAULT_ACCESS_PORT,
            name="PROXIMA_HUB_ACCESS_PORT",
            exclude={soft_port} if soft_port is not None else set(),
        )
        if access_reassigned:
            _log("local", f"Порт 8082 занят, для Traffic выбран свободный порт {access_port}.")

        traffic_env, soft_env = _build_child_envs(
            effective_env,
            meta,
            traffic_db=LOCAL_TRAFFIC_DB,
            soft_db=LOCAL_SOFT_DB,
            soft_port=soft_port,
            access_port=access_port,
            traffic_only=traffic_only,
        )

        _print_summary(meta, traffic_only=traffic_only, soft_port=soft_port, access_port=access_port)
        if auto_ip_note:
            _log("local", auto_ip_note)
        elif effective_env.get("TELEGRAM_API_IPV4"):
            _log("local", f"Telegram API IPv4 из .env: {effective_env['TELEGRAM_API_IPV4']}")

        stop_requested = threading.Event()

        def _handle_signal(_signum, _frame) -> None:
            stop_requested.set()

        for sig_name in ("SIGINT", "SIGTERM", "SIGBREAK"):
            sig = getattr(signal, sig_name, None)
            if sig is not None:
                try:
                    signal.signal(sig, _handle_signal)
                except (OSError, RuntimeError, ValueError):
                    pass

        job_guard = _WindowsJobGuard()
        soft_proc: subprocess.Popen[str] | None = None
        traffic_proc: subprocess.Popen[str] | None = None
        funnel_proc: subprocess.Popen[str] | None = None
        next_funnel_start = 0.0
        threads: list[threading.Thread] = []
        exit_code = 0

        try:
            if soft_env is not None and soft_python is not None and soft_port is not None:
                soft_tail: deque[str] = deque(maxlen=40)
                _log("local", "Запускаю Soft…")
                try:
                    soft_proc = _spawn_service(
                        [str(soft_python), "-u", "-m", "proxima_bot"],
                        cwd=SOFT_DIR,
                        env=soft_env,
                        job_guard=job_guard,
                    )
                    threads.append(_stream_output(soft_proc, "soft", soft_tail))
                    _wait_soft_health(soft_proc, soft_port, soft_tail, stop_requested)
                except (OSError, RuntimeError) as exc:
                    _log("local", f"Не удалось запустить Soft. Traffic запускается отдельно.\n{exc}")
                    _stop_service(soft_proc, "Soft")
                    soft_proc = None
                else:
                    _log("local", f"Soft готов на http://127.0.0.1:{soft_port}")

            _log("local", "Запускаю Traffic (Telegram polling)…")
            traffic_proc = _spawn_service(
                [str(traffic_python), "-u", "app.py"],
                cwd=TRAFFIC_DIR,
                env=traffic_env,
                job_guard=job_guard,
            )
            threads.append(_stream_output(traffic_proc, "traffic"))
            _log("local", "Бот запускается. Нажмите Ctrl+C для остановки.")

            while not stop_requested.is_set():
                if soft_proc is not None:
                    soft_code = soft_proc.poll()
                    if soft_code is not None:
                        _log("local", f"Soft завершился (код {soft_code}). Traffic продолжает работать.")
                        soft_proc = None
                traffic_code = traffic_proc.poll()
                if traffic_code is not None:
                    if traffic_code == 0:
                        _log("local", "Traffic завершился. Останавливаю Soft…")
                    else:
                        _log("local", f"Traffic неожиданно завершился (код {traffic_code}). Останавливаю Soft…")
                        exit_code = traffic_code
                    break
                if funnel_proc is not None and funnel_proc.poll() is not None:
                    _log("local", "Раннер ботов-воронок завершился. Повторный запуск через 10 секунд.")
                    funnel_proc = None
                    next_funnel_start = time.monotonic() + 10
                if funnel_proc is None and time.monotonic() >= next_funnel_start:
                    try:
                        funnel_proc = _spawn_service(
                            [str(traffic_python), "-u", "funnel_runner.py"],
                            cwd=TRAFFIC_DIR,
                            env=traffic_env,
                            job_guard=job_guard,
                        )
                        threads = [thread for thread in threads if thread.is_alive()]
                        threads.append(_stream_output(funnel_proc, "funnels"))
                    except OSError as exc:
                        _log("local", f"Не удалось запустить боты-воронки. Повтор через 10 секунд. {exc}")
                        next_funnel_start = time.monotonic() + 10
                time.sleep(0.2)
        except KeyboardInterrupt:
            stop_requested.set()
        except Exception as exc:
            _log("ERROR", str(exc))
            exit_code = 1
        finally:
            _stop_service(funnel_proc, "Боты-воронки")
            _stop_service(traffic_proc, "Traffic")
            _stop_service(soft_proc, "Soft")
            for thread in threads:
                thread.join(timeout=1.5)
            job_guard.close()
            _log("local", "Остановлено.")
        return exit_code


def main(argv: list[str] | None = None) -> int:
    _configure_stdio()
    parser = argparse.ArgumentParser(
        prog="run_local.cmd",
        description="Локальный тестовый запуск Proxima Hub (Traffic + Soft) на SQLite.",
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="Проверить .env, окружения Python и инициализацию схем без подключения к Telegram.",
    )
    parser.add_argument(
        "--reset-db",
        action="store_true",
        help="Удалить локальные тестовые SQLite-базы (local-hub.db и proxima-local.sqlite3) и выйти.",
    )
    parser.add_argument(
        "--traffic-only",
        action="store_true",
        help="Запустить только Traffic без Soft.",
    )
    parser.add_argument(
        "--env",
        dest="env_file",
        default=os.environ.get("PROXIMA_ENV_FILE", ""),
        help="Путь к .env файлу (по умолчанию .env в корне проекта).",
    )
    args = parser.parse_args(argv)

    if args.reset_db:
        try:
            return _reset_local_databases()
        except Exception as exc:
            _log("ERROR", str(exc))
            return 1

    env_path = Path(args.env_file).expanduser().resolve() if args.env_file else (HUB_ROOT / ".env")
    try:
        base_env, meta = _validate_and_merge_env(env_path, traffic_only=args.traffic_only)
        traffic_python = _resolve_python(
            "HUB_TRAFFIC_PYTHON",
            TRAFFIC_DIR / ".venv" / VENV_PYTHON,
            "Traffic",
            TRAFFIC_DIR,
        )
        _validate_timezone(traffic_python, str(meta["timezone_name"]))
        soft_python = (
            None
            if args.traffic_only
            else _resolve_python(
                "HUB_SOFT_PYTHON",
                SOFT_DIR / ".venv" / VENV_PYTHON,
                "Soft",
                SOFT_DIR,
            )
        )
    except Exception as exc:
        _log("ERROR", str(exc))
        return 1

    if args.check:
        try:
            return _run_dry_check(
                traffic_python=traffic_python,
                soft_python=soft_python,
                base_env=base_env,
                meta=meta,
                traffic_only=args.traffic_only,
            )
        except Exception as exc:
            _log("ERROR", str(exc))
            return 1

    try:
        return run_live(
            traffic_python=traffic_python,
            soft_python=soft_python,
            base_env=base_env,
            meta=meta,
            traffic_only=args.traffic_only,
        )
    except Exception as exc:
        _log("ERROR", str(exc))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
