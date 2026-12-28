"""Offline checks of the Windows/local Hub supervisor using disposable data."""
from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import run_local_hub as launcher


META = {
    "owner_id": 99,
    "admin_ids": [99],
    "bot_token": "123456:TEST_TOKEN",
    "internal_token": "test-internal-token" * 2,
    "ephemeral_token": False,
    "dispatch_enabled": False,
}


class LocalLauncherChecks(unittest.TestCase):
    def test_first_run_installs_dependencies_and_resumes_after_failure(self):
        with TemporaryDirectory(prefix="hub-setup-check-") as tmp:
            root = Path(tmp)
            python = root / ".venv" / launcher.VENV_PYTHON
            marker = root / ".venv" / ".proxima-setup-pending"
            (root / "requirements.txt").write_text("example==1\n", encoding="ascii")

            def simulate_creation(cmd, **kwargs):
                if cmd[1:3] == ["-m", "venv"]:
                    self.assertEqual(kwargs["cwd"], root)
                    python.parent.mkdir(parents=True, exist_ok=True)
                    python.touch()
                elif fail_install:
                    raise subprocess.CalledProcessError(1, cmd)
                return subprocess.CompletedProcess(cmd, 0)

            with patch.dict(os.environ, {"HUB_TRAFFIC_PYTHON": ""}), \
                 patch.object(launcher.subprocess, "run", side_effect=simulate_creation) as run:
                fail_install = True
                with self.assertRaisesRegex(RuntimeError, "Python-окружение Traffic"):
                    launcher._resolve_python("HUB_TRAFFIC_PYTHON", python, "Traffic", root)
                self.assertTrue(marker.exists())
                fail_install = False
                self.assertEqual(launcher._resolve_python("HUB_TRAFFIC_PYTHON", python, "Traffic", root), python.resolve())
                self.assertFalse(marker.exists())
                self.assertEqual(run.call_args.args[0], [str(python), "-m", "pip", "install", "-r", "requirements.txt"])
                run.reset_mock()
                launcher._resolve_python("HUB_TRAFFIC_PYTHON", python, "Traffic", root)
                run.assert_called_once()
                self.assertEqual(run.call_args.args[0][:2], [str(python), "-c"])
                (root / "requirements.txt").write_text("example==2\n", encoding="ascii")
                launcher._resolve_python("HUB_TRAFFIC_PYTHON", python, "Traffic", root)
                self.assertEqual(run.call_args.args[0][1:], ["-m", "pip", "install", "-r", "requirements.txt"])

    def test_child_envs_are_service_specific(self):
        base = {"PATH": os.environ.get("PATH", ""), "PRIVATE_API_KEY": "outside-project",
                "TOKORA_API_KEY": "soft-only", "POSTGRES_PASSWORD": "unused-by-local-sqlite",
                "NOTIFIER_BOT_TOKEN": "traffic-only", "XROCKET_API_TOKEN": "soft-payment",
                "TELEGRAM_API_IPV4": "192.0.2.10"}
        args = {"traffic_db": Path("traffic.db"), "soft_db": Path("soft.sqlite3"),
                "soft_port": 8081, "access_port": 8082}
        traffic, soft = launcher._build_child_envs(base, META, traffic_only=False, **args)
        for env in (traffic, soft):
            self.assertNotIn("PRIVATE_API_KEY", env)
            self.assertNotIn("POSTGRES_PASSWORD", env)
            self.assertIn("PATH", env)
            self.assertEqual(env["TELEGRAM_API_IPV4"], "192.0.2.10")
        self.assertNotIn("TOKORA_API_KEY", traffic)
        self.assertNotIn("XROCKET_API_TOKEN", traffic)
        self.assertNotIn("NOTIFIER_BOT_TOKEN", soft)
        self.assertEqual(soft["TOKORA_API_KEY"], "soft-only")
        self.assertEqual(traffic["NOTIFIER_BOT_TOKEN"], "traffic-only")
        traffic, soft = launcher._build_child_envs(base, META, traffic_only=True, **args)
        self.assertIsNone(soft)
        self.assertEqual(traffic["PROXIMA_HUB_TRAFFIC_ONLY"], "1")
        with self.assertRaisesRegex(ValueError, "TELEGRAM_API_IPV4"):
            launcher._build_child_envs({**base, "TELEGRAM_API_IPV4": "192.0.2.10:443"}, META,
                                       traffic_only=False, **args)

    def test_reset_preserves_backups_and_directories(self):
        with TemporaryDirectory(prefix="hub-reset-check-") as tmp:
            root = Path(tmp)
            removed = ("traffic.db", "traffic.db-wal", "soft.sqlite3", "soft.sqlite3.keys",
                       "soft.sqlite3.123456abcdef.sqlite3", "soft.sqlite3.123456abcdef.sqlite3-shm")
            backups = ("traffic.db.backup", "soft.sqlite3.keys.bak", "soft.sqlite3.123456abcdef.sqlite3.backup")
            for name in (*removed, *backups):
                (root/name).write_text("fixture")
            (root/"soft.sqlite3-journal").mkdir()
            with self._local_paths(root):
                self.assertEqual(launcher._reset_local_databases(), 0)
            self.assertTrue(all(not (root/name).exists() for name in removed))
            self.assertTrue(all((root/name).is_file() for name in backups))
            self.assertTrue((root/"soft.sqlite3-journal").is_dir())

    def _local_paths(self, root):
        return patch.multiple(launcher, HUB_ROOT=root, LOCAL_TRAFFIC_DB=root/"traffic.db",
                              LOCAL_SOFT_DB=root/"soft.sqlite3", SUPERVISOR_LOCK_PATH=root/"hub.lock",
                              SOFT_DIR=root, TRAFFIC_DIR=root)

    def test_traffic_completes_if_soft_exits_before_or_after_readiness(self):
        for healthy_once in (False, True):
            with self.subTest(healthy_once=healthy_once), TemporaryDirectory(prefix="hub-failure-check-") as tmp:
                root = Path(tmp)
                marker = root/"traffic-finished"
                spawn = launcher._spawn_service

                def simulated_service(cmd, *, cwd, env, job_guard):
                    if cmd[-1] == "proxima_bot":
                        program = "import sys; sys.exit(7)"
                        if healthy_once:
                            program = """
from http.server import BaseHTTPRequestHandler, HTTPServer
import os, time
class Health(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
with HTTPServer(('127.0.0.1', int(os.environ['PROXIMA_HUB_PORT'])), Health) as server:
    server.handle_request()
time.sleep(0.1)
raise SystemExit(7)
"""
                    else:
                        program = f"import time; from pathlib import Path; time.sleep(1); Path({str(marker)!r}).touch()"
                    return spawn([sys.executable, "-u", "-c", program], cwd=cwd, env=env, job_guard=job_guard)

                with self._local_paths(root), patch.object(launcher, "_spawn_service", side_effect=simulated_service), \
                     patch.object(launcher.signal, "signal"), \
                     patch.object(launcher, "_auto_select_telegram_ipv4", return_value=(None, None)):
                    result = launcher.run_live(traffic_python=Path(sys.executable), soft_python=Path(sys.executable),
                                               base_env=dict(os.environ), meta=META, traffic_only=False)
                self.assertEqual(result, 0)
                self.assertTrue(marker.is_file())

    def test_auto_select_telegram_ipv4(self):
        self.assertEqual(launcher._auto_select_telegram_ipv4({"TELEGRAM_API_IPV4": "192.0.2.10"}), (None, None))
        dns = [(launcher.socket.AF_INET, launcher.socket.SOCK_STREAM, 6, "", ("149.154.166.110", 443))]
        with patch.object(launcher.socket, "getaddrinfo", return_value=dns):
            with patch.object(launcher, "_probe_telegram_endpoint", side_effect=[0.05]):
                self.assertEqual(launcher._auto_select_telegram_ipv4({}), (None, None))
            with patch.object(launcher, "_probe_telegram_endpoint", side_effect=[None, 0.25, 0.04]):
                ip, note = launcher._auto_select_telegram_ipv4({})
                self.assertEqual(ip, "149.154.167.99")
                self.assertIn("149.154.166.110", note)


if __name__ == "__main__":
    launcher._configure_stdio()
    unittest.main()
