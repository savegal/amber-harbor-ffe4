"""Run the existing main-bot acceptance checks with strictly isolated inputs."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
CASES = (
    "check_join_request_flow",
    "check_lead_ingest_queue",
    "check_reopened_offer_attribution",
    "check_channel_admin_scope",
    "check_channel_observation_lifecycle",
    "check_audience_collection",
    "check_owner_stats_screens",
    "check_owner_profit_rate_repricing",
    "check_optional_payout_wallet",
    "check_offer_stop_flow",
    "check_group_message_routing",
    "check_group_stopwords",
    "check_notifier_self_service",
    "check_teamlead_access",
    "check_runtime_readiness",
    "check_deployment_safety",
)

BOOTSTRAP = """
import runpy, sys
from aiogram.client.session.aiohttp import AiohttpSession
async def no_network(*args, **kwargs):
    raise AssertionError('UNEXPECTED_LIVE_TELEGRAM_REQUEST')
AiohttpSession.make_request = no_network
runpy.run_path(sys.argv[1], run_name='__main__')
"""


def check(name):
    with TemporaryDirectory(prefix="automation_compat_") as scratch:
        env = {
            key: value
            for key, value in os.environ.items()
            if not key.endswith("_TEST_DATABASE_URL")
            and key != "RELEASE_POSTGRES_ADMIN_URL"
        }
        # Existing acceptance files can set their own disposable database.
        # Those that don't get a fresh one, never the project's .env values.
        env.update(
            DATABASE_URL="sqlite:///" + (Path(scratch) / "check.db").as_posix(),
            APP_ENV="development",
            BOT_TOKEN="111111111:" + "A" * 35,
            ADMIN_IDS="999",
            NOTIFIER_BOT_TOKEN="",
            LEAD_NOTIFIER_BOT_TOKEN="",
            PYTHONIOENCODING="utf-8",
        )
        result = subprocess.run(
            [
                sys.executable,
                "-u",
                "-c",
                BOOTSTRAP,
                str(ROOT / "scripts" / (name + ".py")),
            ],
            cwd=ROOT,
            env=env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=240,
        )
        output = result.stdout + result.stderr
        (ROOT / ".runtime").mkdir(exist_ok=True)
        (ROOT / ".runtime" / ("compat_" + name + ".log")).write_text(
            output, encoding="utf-8"
        )
        ok = result.returncode == 0 and "UNEXPECTED_LIVE_TELEGRAM_REQUEST" not in output
        print(("PASS " if ok else "FAIL ") + name, flush=True)
        if not ok:
            print(output[-2500:], flush=True)
        return ok


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8", errors="backslashreplace")
    sys.stderr.reconfigure(encoding="utf-8", errors="backslashreplace")
    with ThreadPoolExecutor(max_workers=3) as pool:
        results = list(pool.map(check, CASES))
    if not all(results):
        raise SystemExit(1)
    print(f"MAIN_BOT_COMPATIBILITY_OK {len(results)} checks", flush=True)
