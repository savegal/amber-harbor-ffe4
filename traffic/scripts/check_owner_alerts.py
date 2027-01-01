"""Offline tests of Telegram fault delivery, startup and button diagnostics."""
from __future__ import annotations

import asyncio
import json
import logging
import os
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import owner_alerts as alerts


async def buttons():
    with alerts.watch("1", 21, "hub:never-include-raw", 321):
        alerts.responded("answerCallbackQuery", query_id="other")
        alerts.responded("sendMessage", chat=22)
    with alerts.watch("2", 21, "workers:123", 322, timeout=0.001):
        await asyncio.sleep(0.02)
    with alerts.watch("3", 21, "hub:ok", 323):
        alerts.responded("answerCallbackQuery", query_id="3")
    with alerts.watch("4", 21, "hub:edited", 324):
        alerts.responded("editMessageText", chat=21)
    try:
        with alerts.watch("5", 21, "hub:raises", 325):
            raise RuntimeError("Reported by exception handler")
    except RuntimeError:
        pass


def diagnostics(marker):
    logger = logging.getLogger("ops-test")
    logger.setLevel(logging.INFO)
    reports = []
    token = "123456789:" + "A" * 35
    def receive(key, owners, body):
        assert owners == (42,) and key == token
        reports.append(body)
        return True
    with patch.object(alerts, "deliver", receive), patch.dict(os.environ, API_KEY="key_should_stay_private"):
        alerts.install("Hub", token, [42, -1, 42], marker)
        try:
            alerts.ready()
            alerts.ready()
            logger.info("Secret from previous log")
            logger.warning("Regular warning")
            for _ in range(3):
                logger.error("TelegramConflictError 409: getUpdates")
            try:
                raise OSError(28, "key_should_stay_private " + token)
            except OSError:
                logger.exception("[PH-456] write failed")
            logger.warning("Network timeout")
            asyncio.run(buttons())
        finally:
            alerts.shutdown()
        assert sum("бот запущен" in x for x in reports) == 1, reports
        assert sum("409" in x and "getUpdates" in x for x in reports) == 1, reports
        text = "\n".join(reports)
        assert "Повторов за минуту · 2" in text and "Network timeout" in text
        assert all(word in text for word in ("PH-456", "код 28", "OSError", "check_owner_alerts.py", "Перед событием"))
        assert all(x not in text for x in ("key_should_stay_private", token, "Secret from", "Regular warning",
                                           "never-include-raw", "PH-323", "PH-324", "PH-325"))
        assert text.count("Кнопка") == 2 and "PH-321" in text and "PH-322" in text, reports
        before = len(reports)
        marker.touch()
        alerts.install("Hub", token, [42], marker)
        alerts.ready()
        alerts.shutdown()
        assert len(reports) == before
        os.utime(marker, (0, 0))
        alerts.install("Hub", token, [42], marker)
        alerts.ready()
        alerts.shutdown()
        assert len(reports) == before + 1


def transport():
    conn = MagicMock()
    conn.getresponse.return_value.status = 200
    conn.getresponse.return_value.read.return_value = b'{"ok":true}'
    with patch.object(alerts.http.client, "HTTPSConnection", return_value=conn):
        assert alerts.deliver("fake", [42], "oops")
        method, endpoint, body, _ = conn.request.call_args.args
        assert method == "POST" and endpoint.endswith("/sendMessage") and json.loads(body)["chat_id"] == 42
        assert alerts.deliver("fake", [42], "🔴" * 2500 + "END")
        _, endpoint, body, _ = conn.request.call_args.args
        assert endpoint.endswith("/sendDocument") and b"proxima-error.txt" in body and b"END" in body
    with patch.object(alerts, "_post", side_effect=[2, 0]) as post, patch.object(alerts.time, "sleep") as wait:
        assert alerts.deliver("fake", [42], "retry")
        assert post.call_count == 2
        wait.assert_called_once_with(2)


def main():
    sample = ("123456789:" + "B" * 35 + "\nhttps://t.me/+private\nAuthorization: Bearer private\n"
              'headers={"Cookie":"private"}\nPOSTGRES_PASSWORD=private\n[SQL: private]\n'
              "postgresql://user:private@db/db\n127.0.0.1:8080:user:private\n"
              "tk_privateabcdef\ntext='private'\n[parameters: private]\nsessionid=private")
    assert "private" not in alerts.clean(sample) and "B" * 35 not in alerts.clean(sample)
    with TemporaryDirectory() as folder:
        diagnostics(Path(folder) / "updating")
    transport()
    print("Owner diagnostics OK")


if __name__ == "__main__":
    main()
