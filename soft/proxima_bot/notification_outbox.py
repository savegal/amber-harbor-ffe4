"""Durable notifications and replies for the shared Telegram chat."""
from __future__ import annotations

import asyncio
from contextvars import ContextVar
from hashlib import sha256
import json
import logging
import re
from html import unescape
from uuid import uuid4

from .api import TelegramError
from .brand import soft_notice
from .db import now
from .message_privacy import neutral_telegram_payload, neutral_text
from .presentation import h, keyboard
from .updates import HubUnavailable

log = logging.getLogger(__name__)
response_workspace: ContextVar[str | None] = ContextVar("response_workspace", default=None)
DAY = 86400

TASK_STATES = {
    "running": ("Заказ запущен", "orders_started"),
    "completed": ("Заказ завершён", "orders"),
    "failed": ("Заказ завершился с ошибкой", "orders"),
    "stopped": ("Заказ остановлен", "orders"),
}


class NotificationOutbox:
    def __init__(self, workspace_app):
        self.app = workspace_app
        self.conn = workspace_app.db.conn
        self.conn.executescript("""
            CREATE TABLE IF NOT EXISTS hub_notifications (
                id INTEGER PRIMARY KEY, event_key TEXT UNIQUE NOT NULL,
                chat_id INTEGER NOT NULL, category TEXT NOT NULL,
                headline TEXT NOT NULL, ciphertext TEXT NOT NULL,
                workspace TEXT, created_at INTEGER NOT NULL, due_at INTEGER NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL DEFAULT 'pending',
                seen_at INTEGER,
                telegram_message_id INTEGER
            );
            CREATE INDEX IF NOT EXISTS hub_notifications_due ON hub_notifications(status,due_at);
            CREATE INDEX IF NOT EXISTS hub_notifications_chat ON hub_notifications(chat_id,id);
        """)
        columns = {row[1] for row in self.conn.execute("PRAGMA table_info(hub_notifications)")}
        if "telegram_message_id" not in columns:
            self.conn.execute("ALTER TABLE hub_notifications ADD COLUMN telegram_message_id INTEGER")
        self.conn.execute(
            "CREATE INDEX IF NOT EXISTS hub_notifications_message ON hub_notifications(chat_id,telegram_message_id)"
        )

    def is_notification_message(self, chat_id: int, message_id: int | None) -> bool:
        return message_id is not None and self.conn.execute(
            """SELECT 1 FROM hub_notifications WHERE chat_id=? AND telegram_message_id=?
               AND category != 'reply' LIMIT 1""",
            (chat_id, message_id),
        ).fetchone() is not None

    def enqueue(self, key, chat_id, category, headline, *, text=None, markup=None,
                method="sendMessage", payload=None, workspace=None, delay=0):
        if payload is None:
            if workspace and markup and workspace in getattr(self.app, 'cabinets', {}):
                markup = self.app.cabinets[workspace].app.tg.scope_buttons({"reply_markup": markup})["reply_markup"]
            payload = {"chat_id": chat_id, "text": text, "parse_mode": "HTML"}
            if markup:
                payload["reply_markup"] = markup
        timestamp = now()
        if chat_id != self.app.cfg.owner_id:
            headline = neutral_text(headline)
        ciphertext = self.app.registry.cipher().encrypt(json.dumps([method, payload]).encode()).decode()
        self.conn.execute(
            """INSERT OR IGNORE INTO hub_notifications
               (event_key,chat_id,category,headline,ciphertext,workspace,created_at,due_at)
               VALUES (?,?,?,?,?,?,?,?)""",
            (str(key), chat_id, category, headline, ciphertext, workspace, timestamp, timestamp + delay),
        )

    def enqueue_proxy_balance_outage(self, workspace: str, owner_id: int, headline: str, text: str) -> None:
        state_key = f'proxy-balance-outage:{workspace}'
        with self.app.db._write_transaction():
            if self.conn.execute("SELECT 1 FROM metadata WHERE key=?", (state_key,)).fetchone():
                return
            event_key = f'{state_key}:{uuid4().hex}'
            self.enqueue(event_key, owner_id, 'operations', headline, text=text, workspace=workspace)
            self.conn.execute("INSERT INTO metadata (key,value) VALUES (?,?)", (state_key, event_key))

    def clear_proxy_balance_outage(self, workspace: str) -> None:
        state_key = f'proxy-balance-outage:{workspace}'
        if not self.conn.execute("SELECT 1 FROM metadata WHERE key=?", (state_key,)).fetchone():
            return
        with self.app.db._write_transaction():
            row = self.conn.execute("SELECT value FROM metadata WHERE key=?", (state_key,)).fetchone()
            if row is None:
                return
            self.conn.execute("DELETE FROM metadata WHERE key=?", (state_key,))
            self.conn.execute(
                "UPDATE hub_notifications SET status='superseded' WHERE event_key=? AND status='pending'",
                (row['value'],),
            )

    def defer_response(self, actor, update_id, method, payload, exc):
        if payload.get("chat_id") != actor or method not in (
            "sendMessage", "sendRichMessage", "sendPhoto", "sendVideo", "sendAnimation",
            "editMessageText", "editMessageCaption", "editMessageReplyMarkup",
        ):
            return False
        if exc.code != 429 and exc.code < 500:
            return False
        # A delayed edit can overwrite a screen opened since the original click.
        # A new message can display the result without touching newer screens.
        if method == "editMessageReplyMarkup":
            return False
        if method.startswith("editMessage"):
            method = ("sendRichMessage" if "rich_message" in payload else "sendMessage")
            if not (payload.get("text") or "rich_message" in payload):
                return False
            payload = {key: value for key, value in payload.items() if key != "message_id"}
        digest = sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()[:16]
        self.enqueue(f"reply:{update_id}:{digest}", actor, "reply", "Ответ TikTok",
                     method=method, payload=payload, workspace=response_workspace.get(),
                     delay=max(2, exc.retry_after))
        return True

    def delivery_summary(self) -> dict[str, int]:
        return {row["status"]: row["count"] for row in self.conn.execute(
            "SELECT status,count(*) AS count FROM hub_notifications GROUP BY status"
        )}

    def list_for(self, chat_id, page=0, *, offset=None, through_id=None):
        params = [chat_id]
        ceiling = ""
        if through_id is not None:
            ceiling = " AND id <= ?"
            params.append(through_id)
        params.append(max(0, page) * 8 if offset is None else offset)
        rows = self.conn.execute(
            """SELECT id,category,headline,status,created_at,seen_at FROM hub_notifications
               WHERE chat_id=? AND category NOT IN ('reply','operations')
               AND status != 'superseded'""" + ceiling + " ORDER BY id DESC LIMIT 9 OFFSET ?",
            params,
        )
        result = [dict(row) for row in rows]
        if chat_id != self.app.cfg.owner_id:
            for item in result:
                item["headline"] = neutral_text(item["headline"])
        return result

    def detail_for(self, chat_id, notice_id):
        row = self.conn.execute(
            """SELECT * FROM hub_notifications WHERE chat_id=? AND id=?
               AND category NOT IN ('reply','operations') AND status != 'superseded'""",
            (chat_id, notice_id),
        ).fetchone()
        if not row:
            return None
        self.conn.execute("UPDATE hub_notifications SET seen_at=? WHERE id=?", (now(), notice_id))
        _, payload = json.loads(self.app.registry.cipher().decrypt(row["ciphertext"].encode()))
        result = dict(row)
        del result["ciphertext"]
        if chat_id != self.app.cfg.owner_id:
            result["headline"] = neutral_text(result["headline"])
            payload = neutral_telegram_payload(payload)
        result["text"] = payload.get("text", "")
        result["markup"] = payload.get("reply_markup")
        return result

    def mark_read(self, chat_id):
        self.conn.execute("UPDATE hub_notifications SET seen_at=? WHERE chat_id=? AND seen_at IS NULL", (now(), chat_id))

    async def deliver(self, row):
        uid = row["chat_id"]
        if row["created_at"] + (900 if row["category"] == "reply" else 7 * DAY) < now():
            self.finish(row, "expired")
            return
        try:
            event_key = row["event_key"]
            parts = event_key.split(":")
            if len(parts)==4 and parts[0]=='proxy-fulfillment':
                cabinet=self.app.cabinets.get(row['workspace'])
                if not cabinet or not cabinet.app.db.conn.execute(
                        'SELECT 1 FROM proxy_fulfillments WHERE client_id=? AND state=?',(parts[1],parts[3])).fetchone():
                    self.finish(row,'superseded')
                    return
            if len(parts) == 4 and parts[0] == "proxy-balance":
                _, workspace_id, episode, status = parts
                cabinet = self.app.cabinets.get(workspace_id)
                current_episode, notified = cabinet.app.db.proxy_balance_alert_state() if cabinet else ("", "")
                if current_episode != episode or (status == "low" and notified == "exhausted"):
                    self.finish(row, "superseded")
                    return
            # Do not deliver the old, periodically generated balance reminders
            # left in the outbox from before state-based deduplication.
            if (len(parts) == 5 and parts[0] == "worker" and not parts[3]
                    and parts[2] in ("proxy_balance_low", "proxy_balance_exhausted")):
                self.finish(row, "superseded")
                return
            if len(parts)==5 and parts[0]=='worker' and parts[2]=='folder-mismatch':
                cabinet=self.app.cabinets.get(parts[1])
                current=cabinet.app.db.task(parts[3]) if cabinet else None
                if (not current or current['state'] not in ('queued','reconcile')
                        or current['error_code']!='account_folder_mismatch'):
                    self.finish(row,'superseded')
                    return
            is_likes_notice = event_key.startswith("pl:")
            if is_likes_notice:
                user_row = self.app.db.user(uid) if hasattr(self.app, "db") else None
                if user_row and user_row["blocked"]:
                    self.finish(row, "superseded")
                    return
                if self.app.cfg.hub_mode and uid != self.app.cfg.owner_id:
                    visibility = await self.app.hub_get(f"notification-policy/{uid}")
                    if visibility.get("soft_visible") is not True:
                        self.finish(row, "superseded")
                        return
            elif self.app.cfg.hub_mode and not await self.app.hub_entitled(uid):
                self.finish(row, "superseded")
                return
            if self.app.cfg.hub_mode and not is_likes_notice and uid != self.app.cfg.owner_id and row["category"] not in {"reply", "access"}:
                policy = await self.app.hub_get(f"notification-policy/{uid}")
                category = row["category"]
                if policy.get(category) is False:
                    self.finish(row, "muted")
                    return
                if policy.get("quiet_until", 0) > now():
                    self.conn.execute("UPDATE hub_notifications SET due_at=? WHERE id=?",
                                      (policy["quiet_until"], row["id"]))
                    return
            if row["event_key"].startswith("task:"):
                _, workspace_id, task_id, expected_state = row["event_key"].split(":")
                cabinet = self.app.cabinets.get(workspace_id)
                current = cabinet.app.db.task(task_id, uid) if cabinet else None
                if not current or current["state"] != expected_state:
                    self.finish(row, "superseded")
                    return
            if row["event_key"].startswith("access-state:"):
                _, workspace_id, _, event_id = row["event_key"].split(":")
                cabinet = self.app.cabinets.get(workspace_id)
                changes = cabinet.app.db.subscriptions(uid, limit=1) if cabinet else []
                if not changes or str(changes[0]["event_id"]) != event_id:
                    self.finish(row, "superseded")
                    return
            if row["event_key"].startswith("template:"):
                _, workspace_id, revision = row["event_key"].split(":")
                cabinet = self.app.cabinets.get(workspace_id)
                review = cabinet.app.db.pending_template_review(revision) if cabinet else None
                if not review:
                    self.finish(row, "superseded")
                    return
            if row["category"] == "subscription":
                workspace = self.app.cabinets.get(row["workspace"])
                member = workspace.app.db.user(uid) if workspace else None
                end = row["event_key"].split(":")[-2]
                if not member or member["blocked"] or str(member["expires_at"]) != end:
                    self.finish(row, "superseded")
                    return
            method, payload = json.loads(self.app.registry.cipher().decrypt(row["ciphertext"].encode()))
            if uid != self.app.cfg.owner_id:
                payload = neutral_telegram_payload(payload)
            response = await self.app.tg.call(method, payload, timeout=8)
        except HubUnavailable:
            self.defer(row, 15)
        except TelegramError as exc:
            if exc.code == 400 and method == "sendMessage" and payload.get("parse_mode"):
                simple = {**payload, "text": unescape(re.sub(r"<[^>]+>", "", payload["text"]))}
                simple.pop("parse_mode", None)
                try:
                    response = await self.app.tg.call("sendMessage", simple, timeout=8)
                except TelegramError as fallback_error:
                    if fallback_error.code == 429 or fallback_error.code >= 500:
                        self.defer(row, max(15, fallback_error.retry_after))
                    else:
                        self.finish(row, "undeliverable")
                else:
                    self._finish_delivery(row, response)
                return
            if exc.code == 429 or exc.code >= 500:
                self.defer(row, max(exc.retry_after, min(3600, 10 * (2 ** min(row["attempts"], 9)))))
            else:
                self.finish(row, "undeliverable")
        else:
            self._finish_delivery(row, response)

    def _finish_delivery(self, row, response):
        message_id = response.get("message_id") if isinstance(response, dict) else None
        if type(message_id) is int and message_id > 0:
            if row["workspace"]:
                self.app.registry.bind_message(row["chat_id"], message_id, row["workspace"])
            if row["category"] != "reply":
                self.conn.execute(
                    "UPDATE hub_notifications SET telegram_message_id=? WHERE id=?", (message_id, row["id"]),
                )
        self.finish(row, "sent")

    def defer(self, row, delay):
        self.conn.execute("UPDATE hub_notifications SET due_at=?,attempts=attempts+1 WHERE id=?",
                          (now() + delay, row["id"]))

    def finish(self, row, status):
        self.conn.execute("UPDATE hub_notifications SET status=? WHERE id=?", (status, row["id"]))
        if row["workspace"] and row["event_key"].startswith("proxy-payment:"):
            cabinet = self.app.cabinets.get(row["workspace"])
            if cabinet:
                cabinet.app.db.conn.execute(
                    "UPDATE proxy_sale_alerts SET delivery_state=?,sent_at=? WHERE client_id=?",
                    (status, now() if status == "sent" else 0, row["event_key"].split(":", 1)[1]),
                )
        if row["workspace"] and row["event_key"].startswith("subscription-payment:"):
            cabinet = self.app.cabinets.get(row["workspace"])
            if cabinet:
                invoice = row["event_key"].split(":", 1)[1]
                cabinet.app.db.conn.execute(
                    "UPDATE subscription_payment_alerts SET delivery_state=?,sent_at=? WHERE client_id=?",
                    (status, now() if status == "sent" else 0, invoice),
                )

    def collect_activity(self):
        for workspace, cabinet in self.app.cabinets.items():
            store = cabinet.app.db
            store.conn.execute("""CREATE TABLE IF NOT EXISTS hub_task_notices (
                                task_id TEXT NOT NULL,state TEXT NOT NULL,PRIMARY KEY(task_id,state))""")
            floor = store.conn.execute("SELECT value FROM metadata WHERE key='hub_notice_start'").fetchone()
            if floor is None:
                store.conn.execute("INSERT INTO metadata VALUES ('hub_notice_start',?)", (str(now()),))
                floor = (now(),)
            rows = store.conn.execute("""
                SELECT t.task_id,t.user_id,t.display_name,t.state,t.snapshot_json,t.created_at,t.updated_at FROM tasks t
                WHERE t.updated_at>=? AND NOT EXISTS (
                    SELECT 1 FROM hub_task_notices n WHERE n.task_id=t.task_id AND n.state=t.state
                ) AND (
                    (state IN ('completed','stopped','failed') AND settle_poll_at=0) OR
                    (state='running' AND created_at>=?) OR
                    (state='queued' AND fire_at<=? AND created_at BETWEEN ? AND ?))
                ORDER BY updated_at LIMIT 40
            """, (int(floor[0]), int(floor[0]), now()-1800, max(int(floor[0]), now()-7*DAY), now()-1800)).fetchall()
            for row in rows:
                state = row["state"]
                if state == "queued":
                    headline, category = "Заказ ожидает запуска больше 30 минут", "orders"
                else:
                    headline, category = TASK_STATES[state]
                snapshot = json.loads(row["snapshot_json"] or "{}")
                if not isinstance(snapshot, dict):
                    snapshot = {}
                if state == "completed" and snapshot.get("failed"):
                    headline = "Заказ завершён с ошибками"
                display_name = h(row["display_name"])
                counts = ""
                if state == "completed":
                    fields = [f"{label} · {snapshot[key]}" for key, label in
                              (("published", "Опубликовано"), ("failed", "Ошибок"))
                              if type(snapshot.get(key)) is int]
                    if fields:
                        counts = "\n" + "\n".join(fields)
                key = f"task:{workspace}:{row['task_id']}:{state}"
                self.enqueue(key, row["user_id"], category, headline,
                             text=soft_notice(f"<b>{headline}</b>\n\n{display_name}{counts}"),
                             markup=keyboard([("Открыть заказ", f"ws:member-job:{workspace}:{row['task_id']}", "primary")]),
                             workspace=workspace)
                store.conn.execute("INSERT OR IGNORE INTO hub_task_notices VALUES (?,?)",
                                   (row["task_id"], state))
            members = store.conn.execute("""
                SELECT user_id,expires_at FROM users WHERE blocked=0 AND expires_at BETWEEN ? AND ?
                AND user_id!=? ORDER BY expires_at LIMIT 300
            """, (max(int(floor[0]), now()-DAY), now()+3*DAY, self.app.cfg.owner_id)).fetchall()
            for member in members:
                uid, end = member["user_id"], member["expires_at"]
                remaining = end - now()
                days = 3 if remaining > DAY else 1 if remaining > 0 else 0
                headline = {3: "Подписка заканчивается в ближайшие 3 дня", 1: "Подписка заканчивается в течение суток",
                            0: "Подписка закончилась"}[days]
                until = h(cabinet.app.format_date(end))
                self.enqueue(f"term:{workspace}:{uid}:{end}:{days}", uid, "subscription", headline,
                             text=soft_notice(f"<b>{headline}</b>\n\nСрок подписки · {until}"),
                             markup=keyboard([("Моя подписка", f"ws:subscription:{workspace}", "primary")]),
                             workspace=workspace)

    async def run(self):
        while True:
            try:
                self.collect_activity()
                rows = self.conn.execute("""SELECT * FROM hub_notifications WHERE status='pending' AND due_at<=?
                                           ORDER BY due_at,id LIMIT 20""", (now(),)).fetchall()
                for row in rows:
                    try:
                        await self.deliver(row)
                    except Exception:
                        self.defer(row, 60)
                        log.exception("Could not deliver Soft notification %s", row["id"])
                    await asyncio.sleep(0.12)
                self.conn.execute("DELETE FROM hub_notifications WHERE category='reply' AND created_at<?", (now()-DAY,))
            except Exception:
                log.exception("Soft notification cycle failed")
            await asyncio.sleep(10)
