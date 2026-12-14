"""One-process guard and cooperative replacement for the Telegram bot."""

from __future__ import annotations

import atexit
import hmac
import json
import os
import secrets
import signal
import time
from pathlib import Path
from typing import TextIO


class InstanceAlreadyRunningError(RuntimeError):
    """The active process could not be replaced safely."""


class SingleInstanceGuard:
    """Keep exactly one running copy of one application script.

    The OS-owned lock is released even when Windows closes a console window or
    a VPS process is terminated abruptly. A newer launch asks the old process
    to finish, then waits for this lock before it starts polling.
    """

    def __init__(self, application_path: str | Path) -> None:
        self.application_path = Path(application_path).resolve()
        self.runtime_dir = self.application_path.parent / ".runtime"
        self.lock_path = self.runtime_dir / "bot.lock"
        self.pid_path = self.runtime_dir / "bot.pid.json"
        self.stop_request_path = self.runtime_dir / "bot.stop.request.json"
        self._lock_handle: TextIO | None = None
        self._is_owner = False
        self._owner_token: str | None = None

    def acquire_or_replace(
        self,
        *,
        graceful_timeout: float = 12.0,
        forced_timeout: float = 5.0,
        poll_interval: float = 0.2,
    ) -> None:
        """Acquire the lock, replacing the prior instance of this app if needed."""
        self.runtime_dir.mkdir(parents=True, exist_ok=True)
        if self._try_acquire():
            self._write_owner_metadata()
            return

        owner = self._read_json(self.pid_path)
        if not self._metadata_belongs_to_this_app(owner):
            raise InstanceAlreadyRunningError(
                "Не удалось безопасно заменить уже запущенный процесс: "
                "файл блокировки занят неизвестным экземпляром."
            )

        pid = self._parse_pid(owner)
        if pid is None:
            raise InstanceAlreadyRunningError(
                "Не удалось безопасно определить PID уже запущенного экземпляра."
            )
        self._write_stop_request(pid, owner["owner_token"])
        if os.name != "nt" and self._read_json(self.pid_path) == owner:
            self._send_posix_termination_signal(pid)

        if self._wait_for_lock(graceful_timeout, poll_interval):
            self._write_owner_metadata()
            return

        # Windows has no reliable cross-console graceful signal. The running
        # bot sees the request file above; this is only a timeout fallback.
        # Another launch may have acquired the lock during the grace period.
        if self._read_json(self.pid_path) == owner:
            self._force_stop(pid)
        if self._wait_for_lock(forced_timeout, poll_interval):
            self._write_owner_metadata()
            return

        self.release()
        raise InstanceAlreadyRunningError(
            "Предыдущий экземпляр бота не завершился за отведённое время."
        )

    def stop_requested_for_current_process(self) -> bool:
        """Return True only for a replacement request intended for this process."""
        return self._matches_current_owner(self._read_json(self.stop_request_path))

    def _matches_current_owner(self, payload: dict | None) -> bool:
        token = self._parse_token(payload)
        return bool(
            self._parse_pid(payload) == os.getpid()
            and token
            and self._owner_token
            and hmac.compare_digest(token, self._owner_token)
        )

    def release(self) -> None:
        """Remove this process metadata and release the OS lock."""
        if self._is_owner:
            if self._matches_current_owner(self._read_json(self.pid_path)):
                self._safe_unlink(self.pid_path)
            if self._matches_current_owner(self._read_json(self.stop_request_path)):
                self._safe_unlink(self.stop_request_path)

        handle, self._lock_handle = self._lock_handle, None
        self._is_owner = False
        self._owner_token = None
        if handle is None:
            return
        try:
            self._unlock(handle)
        finally:
            handle.close()

    def _try_acquire(self) -> bool:
        if self._is_owner:
            return True

        handle = open(self.lock_path, "a+", encoding="utf-8")
        try:
            handle.seek(0, os.SEEK_END)
            if handle.tell() == 0:
                handle.write("1")
                handle.flush()
            handle.seek(0)
            self._lock_nonblocking(handle)
        except OSError:
            handle.close()
            return False

        self._lock_handle = handle
        self._is_owner = True
        atexit.register(self.release)
        return True

    def _wait_for_lock(self, timeout: float, poll_interval: float) -> bool:
        deadline = time.monotonic() + max(timeout, 0.0)
        while time.monotonic() < deadline:
            if self._try_acquire():
                return True
            time.sleep(max(poll_interval, 0.05))
        return self._try_acquire()

    def _write_owner_metadata(self) -> None:
        self._owner_token = secrets.token_urlsafe(32)
        self._write_json(
            self.pid_path,
            {
                "pid": os.getpid(),
                "application_path": str(self.application_path),
                "started_at": time.time(),
                "owner_token": self._owner_token,
            },
        )
        self._safe_unlink(self.stop_request_path)

    def _write_stop_request(self, pid: int, owner_token: object) -> None:
        payload = {"pid": pid, "requested_at": time.time()}
        if isinstance(owner_token, str) and owner_token:
            payload["owner_token"] = owner_token
        self._write_json(
            self.stop_request_path,
            payload,
        )

    def _metadata_belongs_to_this_app(self, metadata: object) -> bool:
        if not isinstance(metadata, dict):
            return False
        try:
            pid = self._parse_pid(metadata)
            recorded_path = Path(str(metadata.get("application_path", ""))).resolve()
        except (OSError, TypeError, ValueError):
            return False
        return bool(pid and self._parse_token(metadata) and recorded_path == self.application_path)

    @staticmethod
    def _parse_pid(payload: object) -> int | None:
        if not isinstance(payload, dict):
            return None
        pid = payload.get("pid")
        return pid if type(pid) is int and pid > 0 else None

    @staticmethod
    def _parse_token(payload: object) -> str | None:
        if not isinstance(payload, dict):
            return None
        token = payload.get("owner_token")
        return token if isinstance(token, str) and token.isascii() and token else None

    @staticmethod
    def _read_json(path: Path) -> dict | None:
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
        except (FileNotFoundError, OSError, UnicodeDecodeError, json.JSONDecodeError):
            return None
        return value if isinstance(value, dict) else None

    @staticmethod
    def _safe_unlink(path: Path) -> None:
        try:
            path.unlink()
        except FileNotFoundError:
            pass
        except OSError:
            pass

    @staticmethod
    def _write_json(path: Path, value: dict) -> None:
        # Every contender uses its own temporary filename.  A fixed ``.tmp``
        # name would let two nearly simultaneous launches move or overwrite
        # each other's file before either process acquires the lock.
        temporary_path = path.with_suffix(
            f"{path.suffix}.{os.getpid()}.{time.time_ns()}.tmp"
        )
        try:
            temporary_path.write_text(
                json.dumps(value, ensure_ascii=False, sort_keys=True), encoding="utf-8"
            )
            os.replace(temporary_path, path)
        finally:
            SingleInstanceGuard._safe_unlink(temporary_path)

    @staticmethod
    def _lock_nonblocking(handle: TextIO) -> None:
        if os.name == "nt":
            import msvcrt

            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            return
        import fcntl

        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)

    @staticmethod
    def _unlock(handle: TextIO) -> None:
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

    @staticmethod
    def _send_posix_termination_signal(pid: int) -> None:
        try:
            os.kill(pid, signal.SIGTERM)
        except (ProcessLookupError, PermissionError, OSError):
            pass

    @staticmethod
    def _force_stop(pid: int) -> None:
        try:
            # Windows maps SIGTERM to TerminateProcess. On POSIX, the graceful
            # SIGTERM was already sent and its grace period expired, so the
            # actual force-stop fallback must be SIGKILL.
            final_signal = signal.SIGTERM if os.name == "nt" else signal.SIGKILL
            os.kill(pid, final_signal)
        except (ProcessLookupError, PermissionError, OSError):
            pass
