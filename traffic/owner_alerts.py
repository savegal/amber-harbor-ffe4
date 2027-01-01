"""Owner-only diagnostics. Stdlib only: also used by the VPS updater and Soft."""
from __future__ import annotations

import asyncio
import http.client
import json
import logging
import os
import queue
import re
import secrets
import sys
import threading
import time
import traceback
from collections import deque
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

_SECRET_KEY = re.compile(r"token|secret|password|passwd|credential|cookie|session|api.?key|private.?key|database_url|^(?:https?_|all_)?proxy$", re.IGNORECASE)
_SENSITIVE = re.compile(
    r"""(?ix)(?:\b[\w.-]*(?:token|secret|password|passwd|authorization|cookie|session(?:id)?|"""
    r"""api[_-]?key|private[_-]?key|signature|proxy|credential|callback_data|payload|raw_update|"""
    r"""first_name|last_name|phone|caption|text|jwt|auth|parameters|params|headers)\b['"]?\s*[:=]|"""
    r"""\b(?:bearer|basic)\s+|\[sql:|\b(?:select\s+.+?\s+from|insert\s+into|update\s+\w+\s+set|delete\s+from)\b).*"""
)
_URL = re.compile(r"(?i)(?:[a-z][a-z0-9+.-]{1,20}://|(?:telegram\.me|t\.me)/)\S+")
_TOKEN = re.compile(r"(?i)(?:(?<!\d)\d{5,16}[:%](?:3a)?[\w-]{18,}|\b(?:tk_|gh[pousr]_|github_pat_|sk-|eyJ)[\w.=-]{8,}|(?<!\S)[\w.-]+:\d{2,5}:[^\s:]+:\S+|(?<!\S)[^\s:@]+:[^\s@]+@[\w.-]+:\d+)")
_FAULT = re.compile(
    r"error|fail|fatal|exception|conflict|timeout|timed out|unavailable|invalid|rejected|"
    r"could not|cannot|unable|not responding|too old|too many requests|retry after|unexpected|unhandled|stalled|"
    r"\b[45]\d\d\b|ошиб|конфликт|не удалось|недоступ|не отвеч|сбой|тайм.?аут|отклони", re.IGNORECASE,
)
_CODES = {"TelegramConflictError": 409, "TelegramBadRequest": 400, "TelegramForbiddenError": 403,
          "TelegramRetryAfter": 429, "TelegramUnauthorizedError": 401, "TelegramNotFound": 404}


def secret_values(env):
    return tuple(sorted({str(v) for k, v in env.items() if v and _SECRET_KEY.search(k)}, key=len, reverse=True))


def clean(text, secrets_to_hide=()):
    for value in secrets_to_hide:
        if value:
            text = text.replace(value, "***")
    text = _URL.sub("[ссылка]", text)
    text = _TOKEN.sub("***", text)
    return _SENSITIVE.sub("[скрыто]", text).replace("\x00", "")


def _post(token, chat_id, text):
    # No redirects, token in logs, or logging via the monitored application.
    if len(text.encode("utf-16-le")) <= 7900:
        method = "sendMessage"
        content_type = "application/json"
        body = json.dumps({"chat_id": chat_id, "text": text, "protect_content": True,
                           "link_preview_options": {"is_disabled": True}}).encode()
    else:
        method = "sendDocument"
        boundary = secrets.token_hex(24)
        content_type = "multipart/form-data; boundary=" + boundary
        parts = []
        for key, value in (("chat_id", chat_id), ("protect_content", "true"), ("caption", text[:460] + "…")):
            parts.append(f'--{boundary}\r\nContent-Disposition: form-data; name="{key}"\r\n\r\n{value}\r\n')
        parts.append(f'--{boundary}\r\nContent-Disposition: form-data; name="document"; '
                     f'filename="proxima-error.txt"\r\nContent-Type: text/plain\r\n\r\n{text}\r\n--{boundary}--\r\n')
        body = "".join(parts).encode()
    conn = http.client.HTTPSConnection("api.telegram.org", timeout=5)
    try:
        conn.request("POST", f"/bot{token}/{method}", body, {"Content-Type": content_type})
        response = conn.getresponse()
        result = json.loads(response.read(65536))
        if response.status == 200 and result.get("ok"):
            return 0
        if response.status == 429:
            return max(1, int(result.get("parameters", {}).get("retry_after", 2)))
        return 2 if response.status >= 500 else -1
    finally:
        conn.close()


def deliver(token, owners, text):
    success = True
    for uid in owners:
        for attempt in range(3):
            try:
                retry = _post(token, uid, text)
            except (OSError, http.client.HTTPException, ValueError, AttributeError, TypeError):
                retry = 2
            if retry == 0:
                break
            if retry < 0 or retry > 30 or attempt == 2:
                print("[owner-alerts] Telegram delivery failed", file=sys.stderr)
                success = False
                break
            time.sleep(retry)
    return success


def _detail(record):
    # Most existing warning sites log just the type inside an except block.
    # Read the active traceback synchronously without retaining any stack frames.
    info = record.exc_info or sys.exc_info()
    exc = info[1]
    original = getattr(exc, "orig", exc)
    db = any(type(e).__module__.startswith(("sqlalchemy", "psycopg", "sqlite3")) for e in (exc, original))
    if str(record.msg).startswith("[unhandled-update "):
        # app.errors_handler has already redacted SQL and included the traceback.
        return record.getMessage()
    message = "Ошибка базы данных" if db else record.getMessage()
    if exc is not None:
        kind = type(exc).__name__
        code = (getattr(original, "sqlstate", None) or getattr(original, "sqlite_errorcode", None)
                or getattr(exc, "errno", None) or getattr(exc, "status", None)
                or getattr(exc, "code", None) or _CODES.get(kind))
        message += f"\n{kind}" + (f" · код {code}" if code else "")
        if not db and str(exc) not in message:
            message += f" · {exc}"
        # Never include local variables, SQL statements, or bound parameters.
        message += "\n" + "".join(traceback.format_tb(info[2]))
    elif record.stack_info:
        message += "\n" + record.stack_info
    return message


class OwnerAlerts(logging.Handler):
    """The event loop never waits on Telegram. Coalesce repeats for one minute."""
    def __init__(self, service, token, owners):
        super().__init__(logging.INFO)
        self.service, self.token = service, token
        self.owners = tuple(dict.fromkeys(int(uid) for uid in owners if int(uid) > 0))
        self.hidden = (token, *secret_values(os.environ))
        self.events = queue.Queue(maxsize=128)
        self.history = deque(maxlen=5)
        self.recent = {}
        self.overflow = 0
        self.stop = threading.Event()
        self.worker = threading.Thread(target=self._run, name="owner-alerts", daemon=True)
        self.worker.start()

    def emit(self, record):
        try:
            stamp = datetime.fromtimestamp(record.created, timezone.utc).strftime("%H:%M:%S")  # noqa: UP017 - system Python 3.10
            where = f"{stamp} {record.levelname} {record.name} · {record.filename}:{record.lineno} {record.funcName}"
            if record.levelno >= logging.ERROR or (record.levelno >= logging.WARNING and
                    (record.exc_info or _FAULT.search(record.getMessage()))):
                message = clean(_detail(record), self.hidden)
                if len(message) > 128000:
                    message = message[:64000] + "\n… середина журнала сокращена …\n" + message[-64000:]
                key = (record.name, record.lineno, re.sub(r"PH-\d+", "PH-*", message.splitlines()[0][:300] if message else ""))
                if key in self.recent and self.recent[key][0] > time.monotonic():
                    self.recent[key][1] += 1
                else:
                    ref = re.search(r"\bPH-[0-9a-f]+\b", message)
                    code = ref.group() if ref else "PH-" + secrets.token_hex(4)
                    label = "🔴 Ошибка" if record.levelno >= logging.ERROR else "⚠️ Предупреждение"
                    text = f"{label} · {self.service} · {code}\n{where} UTC\n\n{message}"
                    if self.history:
                        text += "\n\nПеред событием · UTC\n" + "\n".join(self.history)
                    if self.enqueue(text):
                        self.recent[key] = [time.monotonic() + 60, 0, code]
            # Never retain raw user input, callback payloads, or exception objects.
            self.history.append(where)
        except Exception:  # noqa: BLE001 - faulty log arguments must never break the handler
            print("[owner-alerts] Could not format diagnostic", file=sys.stderr)

    def enqueue(self, text):
        try:
            self.events.put_nowait(text)
            return True
        except queue.Full:
            self.overflow += 1
            return False

    def _summaries(self):
        self.acquire()
        try:
            now = time.monotonic()
            for key, (deadline, count, code) in list(self.recent.items()):
                if now >= deadline or self.stop.is_set():
                    self.recent.pop(key)
                    if count:
                        self.enqueue(f"⚠️ {self.service} · {code}\nПовторов за минуту · {count}")
            if self.overflow and not self.events.full():
                self.enqueue(f"⚠️ {self.service} · очередь заполнена\nПропущено событий · {self.overflow}. Проверь журнал.")
                self.overflow = 0
        finally:
            self.release()

    def _run(self):
        while True:
            self._summaries()
            if self.stop.is_set() and self.events.empty():
                return
            try:
                text = self.events.get(timeout=0.5)
            except queue.Empty:
                continue
            try:
                deliver(self.token, self.owners, text)
            except Exception:  # noqa: BLE001 - keep the delivery thread alive
                print("[owner-alerts] Delivery unavailable", file=sys.stderr)
            finally:
                self.events.task_done()
            self.stop.wait(1.1)

    def close(self):
        if not self.stop.is_set():
            self.stop.set()
            self.worker.join(timeout=6)
        super().close()


active = None
polling_ready = False
_started = time.monotonic()
_updating = False


def install(service, token, owners, marker=None):
    global active, _updating, polling_ready, _started
    if not token or not owners or active:
        return
    polling_ready = False
    _started = time.monotonic()
    _updating = False
    if marker:
        try:
            _updating = 0 <= time.time() - marker.stat().st_mtime < 1800
        except OSError:
            _updating = False
    active = OwnerAlerts(service, token, owners)
    logging.getLogger().addHandler(active)


def shutdown():
    global active
    if active:
        logging.getLogger().removeHandler(active)
        active.close()
        active = None


def ready():
    global polling_ready
    if not polling_ready:
        polling_ready = True
        if active and not _updating:
            active.enqueue("✅ Proxima Hub · бот запущен\nTelegram отвечает. Приём сообщений работает."
                           f"\nЗапуск занял {time.monotonic() - _started:.0f} с.")


@dataclass
class Button:
    query_id: str
    chat: int
    route: str
    update_id: int
    answered: bool = False
    reported: bool = False

    def check(self, reason, task=None):
        if not self.answered and not self.reported:
            self.reported = True
            if task is not None:
                for frame in task.get_stack(limit=4):
                    reason += f"\n{Path(frame.f_code.co_filename).name}:{frame.f_lineno} · {frame.f_code.co_name}"
            logging.getLogger("buttons").warning("[PH-%s] Кнопка %s не отвечает · %s", self.update_id, self.route, reason)


_button = ContextVar("owner_button", default=None)


@contextmanager
def watch(query_id, chat, data, update_id, timeout=10):
    if not query_id or not active:
        yield
        return
    prefix = str(data or "").removeprefix("hb:").split(":")[0]
    route = prefix if re.fullmatch("[a-zA-Z_]{1,32}", prefix) else "?"
    button = Button(str(query_id), chat, route, update_id)
    token = _button.set(button)
    timer = asyncio.get_running_loop().call_later(timeout, button.check, f"нет ответа {timeout} с", asyncio.current_task())
    try:
        yield
        button.check("обработка завершилась без ответа")
    finally:
        timer.cancel()
        _button.reset(token)


def responded(method, chat=None, query_id=None):
    button = _button.get()
    if button and ((method == "answerCallbackQuery" and str(query_id) == button.query_id)
                   or (chat == button.chat and method.startswith(("send", "editMessage", "deleteMessage", "copyMessage")))):
        button.answered = True


async def observe_request(make_request, bot, method):
    result = await make_request(bot, method)
    if result:
        responded(method.__api_method__, getattr(method, "chat_id", None), getattr(method, "callback_query_id", None))
    return result


def deployment_notice(event, revision, elapsed, stage, status, log_path):
    """Invoked by systemd outside Docker, including while the bot is stopped."""
    services = json.load(sys.stdin)["services"]
    env = services["traffic"]["environment"]
    ids = [uid.strip() for uid in env["ADMIN_IDS"].split(",")]
    if not all(uid.isascii() and uid.isdigit() and int(uid) > 0 for uid in ids):
        return False
    owners = list(dict.fromkeys(map(int, ids)))
    if not env["BOT_TOKEN"]:
        return False
    commit = f"\nВерсия · {revision[:9]}" if revision else ""
    if event == "start":
        text = "🔄 Proxima Hub · бот обновляется\nОбнаружены изменения в experiment/proxima-hub." + commit
    elif event == "done":
        text = "✅ Proxima Hub · бот обновлён\nСервисы прошли проверку." + commit
    else:
        with Path(log_path).open("rb") as stream:
            stream.seek(max(0, os.fstat(stream.fileno()).st_size - 65536))
            lines = stream.read().decode("utf-8", "replace").splitlines()
        hidden = tuple(value for service in services.values()
                       for value in secret_values(service.get("environment") or {}))
        tail = clean("\n".join(lines[-35:]), hidden)
        text = (f"🔴 Proxima Hub · ошибка обновления{commit}\nЭтап · {stage}\nКод выхода · {status}"
                f"\n\nЖурнал обновления\n{tail or 'Нет вывода. Проверь журнал systemd.'}")
    if event != "start":
        minutes, seconds = divmod(int(elapsed), 60)
        text += f"\nВремя · {minutes} мин {seconds} с"
    return deliver(env["BOT_TOKEN"], owners, text)


if __name__ == "__main__":
    try:
        ok = deployment_notice(*sys.argv[1:])
    except Exception:  # noqa: BLE001 - never echo Compose environment values
        ok = False
    sys.exit(0 if ok else 1)
