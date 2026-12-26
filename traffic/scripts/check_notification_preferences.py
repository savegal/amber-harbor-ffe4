"""Notification policy and delivery regression checks in a disposable DB."""
from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from uuid import uuid4

from sqlalchemy import select
from sqlalchemy.exc import DataError, IntegrityError

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


@contextmanager
def isolated_database():
    url = os.environ.get("RELEASE_POSTGRES_ADMIN_URL")
    if not url:
        with TemporaryDirectory() as tmp:
            yield "sqlite:///" + (Path(tmp) / "notifications.db").as_posix()
        return
    from sqlalchemy.engine import make_url
    import psycopg
    from psycopg import sql

    admin = make_url(url).set(drivername="postgresql")
    name = "proxima_notice_" + uuid4().hex[:16]
    with psycopg.connect(admin.render_as_string(hide_password=False), autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE DATABASE {} TEMPLATE template0 ENCODING 'UTF8'").format(sql.Identifier(name)))
        try:
            yield admin.set(database=name).render_as_string(hide_password=False)
        finally:
            conn.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))


async def checks(db):
    import app
    import hub_notifications as hub

    uid = 7_300_000_001
    key = hub.preference_key(uid)
    with db.session() as s, s.begin():
        worker = db.Worker(tg_id=uid, display_name="Test", is_approved=True)
        s.add(worker)
        s.flush()
        # Must read the flushed but not yet committed value in this very session.
        s.add(db.Setting(key=key, value=json.dumps({"offers": False, "daily": True, "digest": "15"})))
        s.flush()
        policy = hub.policy_for(uid, database=s)
        assert not policy["offers"] and policy["digest"] == "15"
        assert hub.preferences(uid + 1, database=s)["offers"]
        assert s.scalar(select(db.Worker.id).where(db.Worker.tg_id == uid)) == worker.id
    with db.session() as s:
        assert hub.preferences(uid) == hub.preferences(uid, database=s)
    assert hub.preferences(uid)["offers"] is False
    for raw in ("{", "[]", "false", "42", "null", '{"daily":"false","digest":[]}', "9" * 5000):
        assert not hub.parse_preferences(raw)["daily"]
        assert hub.parse_preferences(raw)["digest"] == "0"
    assert hub.parse_preferences('{"offers":false,"digest":"garbage"}')["offers"] is False
    assert hub.seen_ids('[5, 7, -1, true, {}, null, "3"]') == [5, 7]
    assert hub.seen_ids("not-json") == []
    assert hub.read_cutoff("123") == 123 and hub.read_cutoff("9" * 100) == 0

    with ThreadPoolExecutor(max_workers=2) as pool:
        pending = [pool.submit(hub.set_preference, uid + 2, field, False) for field in ("offers", "payments")]
        for result in pending:
            result.result()
    policy = hub.preferences(uid + 2)
    assert not policy["offers"] and not policy["payments"]
    db.set_setting(hub.preference_key(uid + 1), "not-json")
    db.set_setting(hub.preference_key("9" * 38), '{"daily":true}')
    assert [w.tg_id for w in app._hub_daily_candidates("daily:test")] == [uid]
    db.set_setting("hub_notice_seen:" + str(uid), "[{}]")
    db.set_setting("hub_notice_read:" + str(uid), "bad")
    with patch.object(app, "_worker_can_enter", return_value=False):
        await app._hub_notice_view(worker, "traffic:0")
        await app._hub_notice_view(worker, "toggle:payments")
    assert hub.preferences(uid)["payments"] is False
    with db.session() as s, s.begin():
        ids = [app._queue_worker_notification_id_tx(s, worker.id, "Test", category=c)
               for c in ("offer_news", "payment_notice", "daily:test", "system")]
    assert not app._hub_daily_candidates("daily:test")
    sent = AsyncMock()
    with patch.object(app, "bot", SimpleNamespace(send_message=sent)):
        assert await app._deliver_worker_notification_ids(ids) == 2
        assert not await app._deliver_worker_notification(ids[0])
        assert sent.await_count == 2
    with db.session() as s:
        assert [s.get(db.WorkerNotification, i).status for i in ids] == ["muted", "muted", "sent", "sent"]
    hub.set_preference(uid, "quiet", True)
    with patch.object(hub, "datetime", wraps=datetime) as clock:
        clock.now.return_value = datetime(2026, 1, 10, 23, tzinfo=hub.get_ukraine_tz())
        until = hub.policy_for(uid)["quiet_until"]
        assert datetime.fromtimestamp(until, hub.get_ukraine_tz()).day == 11
        assert datetime.fromtimestamp(until, hub.get_ukraine_tz()).hour == 8

    # No raw statement, bound parameter or database text in Telegram or in the default log.
    original = ValueError("private-value")
    original.sqlstate = "22P02"
    failure = DataError("SELECT private_value FROM settings", {"pk_1": key}, original)
    reply = AsyncMock()
    update = SimpleNamespace(update_id=123, callback_query=None,
                             message=SimpleNamespace(chat=SimpleNamespace(type="private"), answer=reply))
    with patch.object(app, "notify_admins", AsyncMock()) as admin, patch.object(app.logging, "error") as log:
        await app.errors_handler(SimpleNamespace(update=update, exception=failure))
        for call in (admin.call_args, reply.call_args, log.call_args):
            assert "PH-123" in str(call) and all(x not in str(call) for x in ("SELECT", key, "private-value", "pk_1"))
        assert "22P02" in str(log.call_args)
        with patch.object(app, "_deliver_worker_notification", AsyncMock(side_effect=[failure, True])) as deliver:
            assert await app._deliver_worker_notification_ids([11, 12]) == 1
            assert deliver.await_count == 2
    actor = SimpleNamespace(id=999)
    message = SimpleNamespace(text="source", from_user=actor, answer=AsyncMock())
    state = SimpleNamespace(get_data=AsyncMock(return_value={}), clear=AsyncMock())
    conflict = IntegrityError("INSERT INTO private_table", {"secret": key}, original)
    with (patch.object(app, "is_admin", return_value=True), patch.object(app, "has_permission", return_value=True),
          patch.object(app, "_lead_count_permission_tx", return_value=True),
          patch.object(app, "_assert_subscriber_offer_financial_decision_allowed_tx"),
          patch.object(app, "_confirm_subscriber_source", side_effect=conflict)):
        await app.subscriber_source_comment(message, state)
    assert "Обнови данные" in message.answer.call_args.args[0]
    assert key not in str(message.answer.call_args)
    state.clear.assert_awaited_once()
    with (patch.object(app, "_hub_daily_candidates", return_value=[worker, worker]),
          patch.object(app, "_queue_hub_daily_summary", AsyncMock(side_effect=[failure, None])) as daily,
          patch.object(app.logging, "error"), patch.object(app, "datetime", wraps=datetime) as clock):
        clock.now.return_value = datetime(2026, 1, 10, 19, tzinfo=hub.get_ukraine_tz())
        await app._queue_hub_daily_summaries()
        assert daily.await_count == 2
    print("PASS", db.engine.dialect.name, "notice settings, transactions, concurrent toggles, muted/active "
          "delivery, digest, quiet hours, daily candidates, history, safe errors and batch isolation")


if __name__ == "__main__":
    with isolated_database() as url:
        os.environ.update(PROXIMA_DISABLE_DOTENV="true", APP_ENV="development", DATABASE_URL=url,
                          BOT_TOKEN="123456:" + "A" * 35, ADMIN_IDS="999")
        import db

        try:
            db.ensure_schema()
            asyncio.run(checks(db))
        finally:
            db.engine.dispose()
            asyncio.run(db.async_engine.dispose())
