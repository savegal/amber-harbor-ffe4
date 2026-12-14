#!/usr/bin/env python3
"""Fail-closed production configuration checks without printing secrets."""

from __future__ import annotations

import argparse
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys


BOT_TOKEN_RE = re.compile(r"^[1-9][0-9]{4,14}:[A-Za-z0-9_-]{30,}$")
PG_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
PLACEHOLDER_MARKERS = ("change_me", "changeme", "example", "placeholder")


def _unquote(value: str) -> str:
    value = value.strip()
    if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
        return value[1:-1]
    return value


def read_env_file(path: Path) -> tuple[dict[str, str], list[str]]:
    values: dict[str, str] = {}
    errors: list[str] = []
    for line_number, raw_line in enumerate(path.read_text(encoding="utf-8-sig").splitlines(), start=1):
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[7:].lstrip()
        if "=" not in line:
            errors.append(f"строка {line_number}: ожидается KEY=VALUE")
            continue
        key, raw_value = line.split("=", 1)
        key = key.strip()
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key):
            errors.append(f"строка {line_number}: некорректное имя переменной")
            continue
        if key in values:
            errors.append(f"строка {line_number}: переменная {key} задана повторно")
            continue
        values[key] = _unquote(raw_value)
    return values, errors


def _is_placeholder(value: str) -> bool:
    lowered = value.strip().lower()
    return not lowered or any(marker in lowered for marker in PLACEHOLDER_MARKERS)


def validate(values: dict[str, str], env_path: Path) -> tuple[list[str], list[str]]:
    errors: list[str] = []
    warnings: list[str] = []

    token = values.get("BOT_TOKEN") or values.get("TELEGRAM_BOT_TOKEN") or ""
    if _is_placeholder(token) or not BOT_TOKEN_RE.fullmatch(token):
        errors.append("BOT_TOKEN отсутствует, является шаблоном или имеет неверный формат")

    notifier_token = values.get("NOTIFIER_BOT_TOKEN", "").strip()
    if notifier_token and (
        _is_placeholder(notifier_token) or not BOT_TOKEN_RE.fullmatch(notifier_token)
    ):
        errors.append(
            "NOTIFIER_BOT_TOKEN задан, но является шаблоном или имеет неверный формат"
        )
    if notifier_token and token and notifier_token == token:
        errors.append("NOTIFIER_BOT_TOKEN должен принадлежать отдельному Telegram-боту")
    if not notifier_token:
        warnings.append(
            "Токен бота отстука задаётся в админ-панели; NOTIFIER_BOT_TOKEN больше не обязателен"
        )

    raw_admin_ids = values.get("ADMIN_IDS", "")
    admin_parts = [part.strip() for part in raw_admin_ids.split(",")]
    if not admin_parts or any(not part.isdigit() or int(part) <= 0 for part in admin_parts):
        errors.append("ADMIN_IDS должен содержать положительные Telegram ID через запятую")
    elif len(admin_parts) != len(set(admin_parts)):
        errors.append("ADMIN_IDS содержит повторяющиеся ID")

    for key in ("POSTGRES_DB", "POSTGRES_USER"):
        value = values.get(key, "")
        if _is_placeholder(value) or not PG_NAME_RE.fullmatch(value):
            errors.append(f"{key} отсутствует либо содержит небезопасные символы")

    password = values.get("POSTGRES_PASSWORD", "")
    if _is_placeholder(password) or len(password) < 24:
        errors.append("POSTGRES_PASSWORD должен быть случайным и длиной не менее 24 символов")
    elif not re.fullmatch(r"[A-Za-z0-9]+", password):
        errors.append(
            "POSTGRES_PASSWORD должен состоять из букв и цифр: compose формирует DATABASE_URL без URL-encoding"
        )

    database_url = values.get("DATABASE_URL", "").strip().lower()
    if database_url.startswith("sqlite:"):
        warnings.append(
            "DATABASE_URL в env-файле указывает на SQLite; Docker Compose переопределит его PostgreSQL, "
            "но напрямую запускать приложение с этим файлом нельзя"
        )

    app_env = values.get("APP_ENV", "").strip().lower()
    if app_env and app_env != "production":
        warnings.append("APP_ENV в env-файле не production; Docker Compose переопределит его")

    allow_sqlite = values.get("ALLOW_SQLITE_IN_PRODUCTION", "false").strip().lower()
    if allow_sqlite in {"1", "true", "yes"}:
        errors.append("ALLOW_SQLITE_IN_PRODUCTION должен быть false")

    if _is_placeholder(values.get("RCLONE_REMOTE", "")):
        warnings.append("RCLONE_REMOTE не задан: резервные копии останутся на том же VPS")

    if os.name != "nt":
        mode = stat.S_IMODE(env_path.stat().st_mode)
        if mode & (stat.S_IRWXG | stat.S_IRWXO):
            errors.append(
                f"права {mode:03o} слишком широкие; выполни chmod 600 {env_path}"
            )

    return errors, warnings


def check_compose(project_dir: Path, env_path: Path) -> str | None:
    docker = shutil.which("docker.exe" if os.name == "nt" else "docker")
    if not docker:
        return "docker CLI не найден"
    command = [
        docker,
        "compose",
        "--env-file",
        str(env_path),
        "config",
        "--quiet",
    ]
    compose_env = dict(os.environ)
    compose_env["BOT_ENV_FILE"] = str(env_path)
    result = subprocess.run(
        command,
        cwd=project_dir,
        env=compose_env,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    if result.returncode == 0:
        return None
    # Compose diagnostics can contain interpolated environment values.
    return "docker compose config не прошёл; проверь структуру compose.yaml и имена переменных"


def main() -> int:
    # Windows may still expose a legacy single-byte console encoding. Never let
    # diagnostics crash merely because they contain Russian text.
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if callable(reconfigure):
            reconfigure(encoding="utf-8", errors="replace")

    parser = argparse.ArgumentParser()
    parser.add_argument("--env-file", default=".env")
    parser.add_argument("--check-compose", action="store_true")
    args = parser.parse_args()

    project_dir = Path(__file__).resolve().parents[1]
    env_path = Path(args.env_file).expanduser()
    if not env_path.is_absolute():
        env_path = (project_dir / env_path).resolve()
    if not env_path.is_file():
        print(f"FAIL: env-файл не найден: {env_path}")
        return 1

    values, parse_errors = read_env_file(env_path)
    errors, warnings = validate(values, env_path)
    errors = parse_errors + errors
    if args.check_compose:
        compose_error = check_compose(project_dir, env_path)
        if compose_error:
            errors.append(compose_error)

    for warning in warnings:
        print(f"WARN: {warning}")
    for error in errors:
        print(f"FAIL: {error}")
    if errors:
        print(f"PREFLIGHT_FAILED errors={len(errors)} warnings={len(warnings)}")
        return 1
    print(f"PREFLIGHT_OK warnings={len(warnings)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
