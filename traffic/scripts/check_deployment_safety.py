#!/usr/bin/env python3
"""Regression checks for production preflight and PostgreSQL recovery scripts."""

from __future__ import annotations

import importlib.util
from pathlib import Path
import shutil
import subprocess
import tempfile


ROOT = Path(__file__).resolve().parents[1]
PREFLIGHT_PATH = ROOT / "scripts" / "preflight_production.py"


def _load_preflight_module():
    spec = importlib.util.spec_from_file_location("preflight_production", PREFLIGHT_PATH)
    if spec is None or spec.loader is None:
        raise AssertionError("Could not load production preflight module")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _find_bash() -> str | None:
    bash = shutil.which("bash")
    if bash and "system32" not in bash.lower():
        return bash
    for candidate in (
        Path(r"C:\Program Files\Git\bin\bash.exe"),
        Path(r"C:\Program Files\Git\usr\bin\bash.exe"),
    ):
        if candidate.is_file():
            return str(candidate)
    return bash


def main() -> None:
    preflight = _load_preflight_module()
    secure_dir = tempfile.TemporaryDirectory(prefix="adminbot-preflight-permissions-")
    secure_env = Path(secure_dir.name) / ".env"
    secure_env.write_text("# Test configuration only\n", encoding="utf-8")
    secure_env.chmod(0o600)
    valid_values = {
        "BOT_TOKEN": "123456789:" + "A" * 35,
        "NOTIFIER_BOT_TOKEN": "987654321:" + "B" * 35,
        "ADMIN_IDS": "123456789,987654321",
        "POSTGRES_DB": "admin_bot",
        "POSTGRES_USER": "admin_bot",
        "POSTGRES_PASSWORD": "A1" * 16,
        "APP_ENV": "production",
        "ALLOW_SQLITE_IN_PRODUCTION": "false",
        "DATABASE_URL": "postgresql://admin_bot:secret@postgres/admin_bot",
        "RCLONE_REMOTE": "remote:admin-bot",
    }
    errors, warnings = preflight.validate(valid_values, secure_env)
    assert not errors, errors
    assert not warnings, warnings

    invalid_values = dict(valid_values)
    invalid_values["POSTGRES_PASSWORD"] = "CHANGE_ME"
    invalid_values["ADMIN_IDS"] = "1,1"
    invalid_values["ALLOW_SQLITE_IN_PRODUCTION"] = "true"
    invalid_values["NOTIFIER_BOT_TOKEN"] = invalid_values["BOT_TOKEN"]
    errors, _warnings = preflight.validate(invalid_values, secure_env)
    assert any("POSTGRES_PASSWORD" in error for error in errors)
    assert any("повторяющиеся" in error for error in errors)
    assert any("ALLOW_SQLITE" in error for error in errors)
    assert any("отдельному Telegram-боту" in error for error in errors)
    for invalid_admins in ("1,,2", "1,", ",1"):
        errors, _ = preflight.validate({**valid_values, "ADMIN_IDS": invalid_admins}, secure_env)
        assert any("ADMIN_IDS" in error for error in errors), invalid_admins
    errors, _ = preflight.validate({**valid_values, "POSTGRES_PASSWORD": "пароль" * 5}, secure_env)
    assert any("POSTGRES_PASSWORD" in error for error in errors)

    production_example_values, production_example_parse_errors = preflight.read_env_file(
        ROOT / ".env.example"
    )
    assert not production_example_parse_errors, production_example_parse_errors
    for secret_key in (
        "BOT_TOKEN",
        "ADMIN_IDS",
        "POSTGRES_PASSWORD",
        "RCLONE_REMOTE",
    ):
        assert preflight._is_placeholder(production_example_values.get(secret_key, "")), (
            f"{secret_key} must remain a placeholder in the committed production template"
        )
    assert not production_example_values.get("NOTIFIER_BOT_TOKEN")

    with tempfile.TemporaryDirectory(prefix="admin_bot_preflight_") as temp_dir:
        env_path = Path(temp_dir) / ".env"
        env_path.write_text("BOT_TOKEN=one\nBOT_TOKEN=two\nBROKEN_LINE\n", encoding="utf-8")
        _values, parse_errors = preflight.read_env_file(env_path)
        assert len(parse_errors) == 2, parse_errors

    backup_text = (ROOT / "deploy" / "backup_postgres.sh").read_text(encoding="utf-8")
    assert 'cd "${BACKUP_DIR}"' in backup_text
    assert 'sha256sum "$(basename "${final_path}")"' in backup_text

    restore_text = (ROOT / "deploy" / "restore_test_postgres.sh").read_text(encoding="utf-8")
    assert 'restore_db="admin_bot_restore_' in restore_text
    assert 'dropdb -h 127.0.0.1 -U "${POSTGRES_USER}" --if-exists "${restore_db}"' in restore_text
    assert "--exit-on-error" in restore_text
    assert 'sha256sum -c "$(basename "${checksum_path}")"' in restore_text
    assert 'dropdb -h 127.0.0.1 -U "${POSTGRES_USER}" --if-exists "${POSTGRES_DB}"' not in restore_text

    start_text = (ROOT / "deploy" / "start.sh").read_text(encoding="utf-8")
    assert "run --rm" not in start_text
    assert "up -d --no-deps --wait --wait-timeout 180 bot" in start_text
    import_text = (ROOT / "deploy" / "start_with_subscribers.sh").read_text(encoding="utf-8")
    assert import_text.index("--validate-only") < import_text.index("stop bot")
    assert import_text.index("stop bot") < import_text.rindex("run --rm")
    app_bootstrap = (ROOT / "app.py").read_text(encoding="utf-8").rsplit(
        'if __name__ == "__main__":', 1
    )[1]
    assert (
        app_bootstrap.index("if not acquire_distributed_runtime_lock():")
        < app_bootstrap.index("_RUNTIME_HEARTBEAT_PATH.unlink(missing_ok=True)")
        < app_bootstrap.index("ensure_schema()")
    )

    demo_text = (ROOT / "scripts" / "demo_data.py").read_text(encoding="utf-8")
    assert 'reconfigure(encoding="utf-8", errors="replace")' in demo_text

    requirement_lines = [
        line.strip()
        for line in (ROOT / "requirements.txt").read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    ]
    assert requirement_lines
    assert all("==" in line for line in requirement_lines), (
        "Production dependencies must be exactly pinned for reproducible Docker builds"
    )

    bash = _find_bash()
    if bash:
        for script_name in (
            "backup_postgres.sh", "restore_test_postgres.sh", "start.sh",
            "start_with_subscribers.sh",
        ):
            result = subprocess.run(
                [bash, "-n", str(ROOT / "deploy" / script_name)],
                capture_output=True,
                text=True,
                check=False,
            )
            assert result.returncode == 0, result.stderr or result.stdout

    secure_dir.cleanup()
    print("OK: production deployment safety checks passed")


if __name__ == "__main__":
    main()
