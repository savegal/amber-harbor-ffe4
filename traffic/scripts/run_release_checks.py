"""Run isolated regression processes without reading production credentials."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import monotonic

ROOT = Path(__file__).resolve().parents[1]

BOOTSTRAP = """
import runpy, sys
from pathlib import Path
from aiogram.client.session.aiohttp import AiohttpSession
async def no_network(*args, **kwargs):
    raise AssertionError('UNEXPECTED_LIVE_TELEGRAM_REQUEST')
AiohttpSession.make_request = no_network
target = sys.argv[1]
sys.path.insert(0, str(Path(target).resolve().parent))
sys.argv = [target] + sys.argv[2:]
runpy.run_path(target, run_name='__main__')
"""


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--pattern", default="check_*.py")
    parser.add_argument("--jobs", type=int, default=1)
    parser.add_argument("--timeout", type=int, default=240)
    parser.add_argument("--output", default=".runtime/release-checks")
    args = parser.parse_args()
    tests = sorted((ROOT / "scripts").glob(args.pattern))
    if not tests:
        raise SystemExit("No checks matched")
    output = ROOT / args.output
    output.mkdir(parents=True, exist_ok=True)

    def run(path: Path) -> dict:
        started = monotonic()
        with TemporaryDirectory(prefix="adminbot-check-") as tmp:
            env = {key: value for key, value in os.environ.items()
                   if not key.endswith("_TEST_DATABASE_URL") and key != "RELEASE_POSTGRES_ADMIN_URL"}
            env.update({
                "DATABASE_URL": "sqlite:///" + (Path(tmp) / "bootstrap.db").as_posix(),
                "APP_ENV": "development", "ALLOW_SQLITE_IN_PRODUCTION": "false",
                "BOT_TOKEN": "123456789:" + "A" * 35,
                "TELEGRAM_BOT_TOKEN": "", "BOT_USERNAME": "release_test_bot",
                "TELEGRAM_BOT_USERNAME": "", "ADMIN_IDS": "999",
                "NOTIFIER_BOT_TOKEN": "", "LEAD_NOTIFIER_BOT_TOKEN": "",
                "PYTHONUTF8": "1", "PYTHONIOENCODING": "utf-8",
                "PYTHONDONTWRITEBYTECODE": "1",
            })
            try:
                bootstrap = subprocess.run(
                    [sys.executable, "-c", "import db; db.ensure_schema()"],
                    cwd=ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                    timeout=60, check=False,
                )
                if bootstrap.returncode:
                    raise RuntimeError(bootstrap.stdout.decode("utf-8", errors="replace"))
                result = subprocess.run(
                    [sys.executable, "-u", "-c", BOOTSTRAP, str(path)], cwd=ROOT, env=env,
                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                    timeout=max(args.timeout, 10), check=False,
                )
                log = result.stdout.decode("utf-8", errors="replace")
                code = result.returncode
            except subprocess.TimeoutExpired as exc:
                log = (exc.stdout or b"").decode("utf-8", errors="replace") + "\nTIMEOUT"
                code = 124
            except (OSError, RuntimeError) as exc:
                # A broken bootstrap must be reported alongside the other
                # checks rather than discard the entire run's results.
                log = f"BOOTSTRAP ERROR: {exc}"
                code = 1
        (output / (path.stem + ".log")).write_text(log, encoding="utf-8")
        return {"name": path.name, "exit_code": code, "skipped": log.startswith("SKIP:"),
                "seconds": round(monotonic()-started, 2)}

    rows = []
    with ThreadPoolExecutor(max_workers=max(1, min(args.jobs, 4))) as pool:
        for future in as_completed([pool.submit(run, path) for path in tests]):
            row = future.result()
            rows.append(row)
            status = "SKIP" if row["skipped"] else "PASS" if row["exit_code"] == 0 else "FAIL"
            print(f"{status} {row['name']} ({row['seconds']}s)", flush=True)
    rows.sort(key=lambda row: row["name"])
    (output / "results.json").write_text(json.dumps(rows, indent=2), encoding="utf-8")
    failed = sum(row["exit_code"] != 0 for row in rows)
    skipped = sum(row["skipped"] for row in rows)
    print(f"Checked {len(rows)}: passed={len(rows)-failed-skipped}, failed={failed}, skipped={skipped}")
    return int(bool(failed))


if __name__ == "__main__":
    raise SystemExit(main())
