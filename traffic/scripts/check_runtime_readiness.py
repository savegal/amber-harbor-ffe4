"""Regressions for production runtime safety discovered by the final audit."""

from __future__ import annotations

import asyncio
from io import StringIO
import logging
import os
from pathlib import Path
import sys
import tempfile
import time
from unittest.mock import patch


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app
from config import CFG
from process_guard import InstanceAlreadyRunningError, SingleInstanceGuard
from scripts import healthcheck


def check_instance_replacement():
    with tempfile.TemporaryDirectory(prefix="admin_bot_instance_") as temp_dir:
        guard = SingleInstanceGuard(Path(temp_dir) / "bot.py")
        guard.runtime_dir.mkdir()
        old_owner = {"pid": 7701, "owner_token": "old-token",
                     "application_path": str(guard.application_path)}
        guard._write_json(guard.pid_path, old_owner)

        def owner_was_replaced(*_):
            guard._write_json(guard.pid_path, {**old_owner, "pid": 7702, "owner_token": "new-token"})
            return False

        with (
            patch.object(guard, "_try_acquire", return_value=False),
            patch.object(guard, "_wait_for_lock", side_effect=owner_was_replaced),
            patch.object(guard, "_send_posix_termination_signal"),
            patch.object(guard, "_force_stop") as force_stop,
        ):
            try:
                guard.acquire_or_replace()
            except InstanceAlreadyRunningError:
                pass
            else:
                raise AssertionError("A second launch took an occupied instance lock")
            force_stop.assert_not_called()

        guard._write_json(guard.pid_path, old_owner)
        with (
            patch.object(guard, "_try_acquire", return_value=False),
            patch.object(guard, "_wait_for_lock", side_effect=(False, True)),
            patch.object(guard, "_send_posix_termination_signal"),
            patch.object(guard, "_force_stop") as force_stop,
        ):
            guard.acquire_or_replace()
            force_stop.assert_called_once_with(old_owner["pid"])

        for invalid_pid in (True, 7701.5, "7701"):
            assert guard._parse_pid({"pid": invalid_pid}) is None
        guard._owner_token = "valid-token"
        guard._write_json(guard.stop_request_path, {"pid": os.getpid(), "owner_token": "битый"})
        assert not guard.stop_requested_for_current_process()
        guard._write_json(guard.stop_request_path, {"pid": os.getpid(), "owner_token": "valid-token"})
        assert guard.stop_requested_for_current_process()


def main() -> int:
    check_instance_replacement()
    secret_link = "https://t.me/+SecretInviteCode123"
    secret_code = "SecretInviteCode123"
    reference = app._invite_link_log_ref(secret_link)
    assert reference.startswith("sha256:")
    assert secret_code not in reference
    redacted = app._redact_invite_link_error(
        f"Telegram failed for {secret_link}", secret_link
    )
    assert secret_link not in redacted and secret_code not in redacted

    class _FailingBot:
        async def revoke_chat_invite_link(self, **_kwargs):
            raise RuntimeError(f"simulated failure for {secret_link}")

    captured_logs = StringIO()
    handler = logging.StreamHandler(captured_logs)
    root_logger = logging.getLogger()
    root_logger.addHandler(handler)
    try:
        result_details: dict[str, object] = {}
        revoked = asyncio.run(
            app._revoke_chat_invite_link_safe(
                _FailingBot(),
                -100123,
                secret_link,
                max_retries=1,
                result_details=result_details,
            )
        )
    finally:
        root_logger.removeHandler(handler)
    assert revoked is False
    assert secret_link not in captured_logs.getvalue()
    assert secret_code not in captured_logs.getvalue()
    assert secret_link not in str(result_details)

    answers: list[tuple[str, bool]] = []

    class _StaleCallback:
        async def answer(self, text: str, *, show_alert: bool = False):
            answers.append((text, show_alert))

    asyncio.run(app._stale_callback_fallback(_StaleCallback()))
    assert answers and answers[-1][1] is False
    assert "устар" in answers[-1][0].lower()
    assert app.dp.sub_routers[-1] is app._stale_callback_router

    with tempfile.TemporaryDirectory(prefix="admin_bot_heartbeat_") as temp_dir:
        heartbeat_path = Path(temp_dir) / "bot.heartbeat"
        app._write_runtime_heartbeat_sync(heartbeat_path)
        assert healthcheck.runtime_heartbeat_error(heartbeat_path) is None
        old_timestamp = time.time() - int(CFG.RUNTIME_HEARTBEAT_MAX_AGE_SECONDS) - 10
        os.utime(heartbeat_path, (old_timestamp, old_timestamp))
        assert "old" in str(healthcheck.runtime_heartbeat_error(heartbeat_path))
        assert "missing" in str(
            healthcheck.runtime_heartbeat_error(Path(temp_dir) / "missing.heartbeat")
        )

    import funnel_runner

    with tempfile.TemporaryDirectory(prefix="funnel_heartbeat_") as temp_dir:
        path = Path(temp_dir) / "funnel.heartbeat"
        with (patch.object(healthcheck, "FUNNEL_RUNTIME_HEARTBEAT_PATH", path),
              patch.object(funnel_runner, "FUNNEL_RUNTIME_HEARTBEAT_PATH", path),
              patch.object(funnel_runner, "publish_runner_heartbeat", side_effect=RuntimeError)):
            assert healthcheck.main(funnel=True) == 1
            try:
                funnel_runner._publish_heartbeat()
            except RuntimeError:
                pass
            else:
                raise AssertionError("Runner published readiness despite a failed DB heartbeat")
            assert not path.exists()
            with patch.object(funnel_runner, "publish_runner_heartbeat"):
                funnel_runner._publish_heartbeat()
            assert healthcheck.main(funnel=True) == 0
            old_timestamp = time.time() - int(CFG.RUNTIME_HEARTBEAT_MAX_AGE_SECONDS) - 10
            os.utime(path, (old_timestamp, old_timestamp))
            assert healthcheck.main(funnel=True) == 1
            path.touch()
            with patch.object(funnel_runner, "wait_for_schema", side_effect=RuntimeError):
                try:
                    funnel_runner.main()
                except RuntimeError:
                    pass
            assert not path.exists()

    source = Path(app.__file__).read_text(encoding="utf-8")
    assert "link_url={link_url[:50]}" not in source
    assert "code='{invite_code_normalized}'" not in source
    assert "queued for background revocation: %s\",\n                    created_invite" not in source

    print("OK: production runtime readiness checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
