import asyncio
from decimal import Decimal
from unittest.mock import AsyncMock

from proxima_bot.advanced_db import ExtendedStore
from proxima_bot.api import Telegram, TelegramError
from proxima_bot.config import Config
from proxima_bot.db import now
from proxima_bot.workspace_app import WorkspaceApp


def test_saved_notifications_show_member_wording_and_keep_owner_details():
    async def check():
        store = ExtendedStore(':memory:')
        transport = AsyncMock()
        transport.call.return_value = {'message_id': 22}
        cfg = Config('fake', '', 99, database_path=':memory:')
        app = WorkspaceApp(cfg, store, transport, None)
        raw = 'Папка · Tokora · /v1/accounts'
        public = 'Группа · сервис · служебный адрес'
        try:
            outbox = app.notification_outbox
            for uid, expected in ((7, public), (99, raw)):
                outbox.enqueue(f'old:{uid}', uid, 'orders', raw, text=f'<b>{raw}</b>')
                # Older versions wrote technical headings to storage directly.
                store.conn.execute('UPDATE hub_notifications SET headline=? WHERE chat_id=?', (raw, uid))
                row = store.conn.execute('SELECT * FROM hub_notifications WHERE chat_id=?', (uid,)).fetchone()
                assert outbox.list_for(uid)[0]['headline'] == expected
                assert outbox.detail_for(uid, row['id'])['text'] == f'<b>{expected}</b>'
                await outbox.deliver(row)
                assert transport.call.await_args.args[1]['text'] == f'<b>{expected}</b>'
        finally:
            await app.close()
            store.close()

    asyncio.run(check())


def test_telegram_reply_is_retried_without_replaying_the_update(tmp_path):
    async def check():
        app = None
        path = str(tmp_path / "soft.sqlite")
        store = ExtendedStore(path)
        class FailingSession:
            def post(self, *args, **kwargs):
                raise TimeoutError
        try:
            app = WorkspaceApp(Config("fake", "", 99, database_path=path, hub_mode=True),
                               store, Telegram(FailingSession(), "fake"), None)
            outbox = app.notification_outbox
            app.hub_entitled = AsyncMock(return_value=True)
            app.handle_chat_update = AsyncMock(side_effect=lambda _: None)
            calls = 0

            async def action(_update):
                nonlocal calls
                calls += 1
                await app.cabinets["main"].app.say(7, "Заказ уже создан")

            app.handle_chat_update.side_effect = action
            from proxima_bot.updates import UpdateInbox
            inbox = UpdateInbox(app)
            update = {"update_id": 21, "message": {"message_id": 8, "from": {"id": 7},
                                                  "chat": {"id": 7, "type": "private"}, "text": "Ввод"}}
            inbox.persist_hub_update(update)
            await inbox.process(inbox.ready(1)[0])
            row = store.conn.execute("SELECT * FROM hub_notifications").fetchone()
            assert row["status"] == "pending"
            assert "Заказ уже создан".encode() not in row["ciphertext"].encode()
            assert inbox.ready(1) == []
            app.tg.call = AsyncMock(return_value={"message_id": 22})
            await outbox.deliver(row)
            assert calls == 1
            assert app.tg.call.await_args.args[1]["text"] == "Заказ уже создан"
            assert store.conn.execute("SELECT status FROM hub_notifications").fetchone()[0] == "sent"
        finally:
            if app:
                await app.close()
            store.close()
    asyncio.run(check())


def test_opening_a_task_from_a_notice_keeps_the_notice_in_chat(tmp_path):
    async def check():
        path = str(tmp_path / "soft.sqlite")
        store = ExtendedStore(path)
        transport = AsyncMock()
        config = Config("fake", "", 99, database_path=path, hub_mode=True)
        app = WorkspaceApp(config, store, transport, None)
        actor = 7
        app.hub_entitled = AsyncMock(return_value=True)
        app.hub_get = AsyncMock(return_value={})
        transport.call.return_value = {"message_id": 22}
        store.register(actor)
        store.grant(actor, 7)
        try:
            outbox = app.notification_outbox
            outbox.enqueue("test-keep", actor, "orders", "Готовые заказы", text="Готовые заказы",
                           workspace="main", markup={"inline_keyboard": [[
                               {"text": "Открыть заказы", "callback_data": "tasks"},
                           ]]})
            row = store.conn.execute("SELECT * FROM hub_notifications").fetchone()
            await outbox.deliver(row)
            assert outbox.is_notification_message(actor, 22)
            button = transport.call.await_args.args[1]["reply_markup"]["inline_keyboard"][0][0]
            transport.call.reset_mock()
            transport.call.return_value = {"message_id": 23}
            claim = {"tg_id": actor, "allowed": True, "is_approved": True, "is_blocked": False, "soft_access": True}
            await app.handle_chat_update({
                "_hub_access": claim,
                "callback_query": {
                    "id": "notice", "from": {"id": actor}, "data": button["callback_data"],
                    "message": {"message_id": 22, "chat": {"type": "private", "id": actor}},
                },
            })
            assert any(call.args[0] == "sendRichMessage" for call in transport.call.await_args_list)
            assert all(call.args[0] not in {"editMessageText", "deleteMessage"} for call in transport.call.await_args_list)
        finally:
            await app.close()
            store.close()

    asyncio.run(check())


def test_subscription_delivery_failure_is_not_marked_as_sent(tmp_path):
    async def check():
        path = str(tmp_path / "soft.sqlite")
        store = ExtendedStore(path)
        transport = AsyncMock()
        cfg = Config("fake", "", 99, database_path=path, hub_mode=True)
        app = WorkspaceApp(cfg, store, transport, None)
        try:
            cab = app.cabinets["main"].app
            store.conn.execute("UPDATE payment_config SET application_id='sample' WHERE id=1")
            store.conn.execute(
                """INSERT INTO payment_invoices(client_id,user_id,days,amount,testnet,application_id,state,created_at)
                   VALUES ('invoice',7,7,'12',0,'sample','open',?)""", (now(),),
            )
            invoice = store.conn.execute("SELECT * FROM payment_invoices").fetchone()
            cab.confirm_receipt(invoice, Decimal("12"))
            await cab.notify_subscription_payments()
            app.hub_entitled = AsyncMock(return_value=True)
            transport.call.side_effect = TelegramError(403, "bot was blocked")
            outbox = app.notification_outbox
            row = store.conn.execute("SELECT * FROM hub_notifications WHERE event_key='subscription-payment:invoice'").fetchone()
            await outbox.deliver(row)
            state = store.conn.execute("SELECT sent_at,delivery_state FROM subscription_payment_alerts").fetchone()
            assert tuple(state) == (0, "undeliverable")
            assert store.user(7)["expires_at"] > now()
            assert outbox.detail_for(8, row["id"]) is None
            assert outbox.detail_for(7, row["id"])["status"] == "undeliverable"
        finally:
            await app.close()
            store.close()
    asyncio.run(check())



def test_admin_subscription_notice_survives_failed_confirmation_and_supersedes_old_state(tmp_path):
    import pytest

    async def check():
        path = str(tmp_path / "soft.sqlite")
        store = ExtendedStore(path)
        transport = AsyncMock()
        app = WorkspaceApp(Config("fake", "", 99, database_path=path, hub_mode=True), store, transport, None)
        try:
            cabinet = app.cabinets["main"].app
            cabinet.say = AsyncMock(side_effect=TelegramError(503, "temporary failure"))
            for action, value in (("extend", "7"), ("revoke", "")):
                store.save_draft(99, "admin_edit", "confirm",
                                 {"nonce": action, "action": action, "target": 7, "value": value})
                with pytest.raises(TelegramError):
                    await cabinet.admin_apply(99, action)
            app.hub_entitled = AsyncMock(return_value=True)
            transport.call.return_value = {"message_id": 17}
            rows = store.conn.execute(
                "SELECT * FROM hub_notifications WHERE event_key LIKE 'access-state:%' ORDER BY id"
            ).fetchall()
            assert len(rows) == 2
            for row in rows:
                await app.notification_outbox.deliver(row)
            assert [row[0] for row in store.conn.execute(
                "SELECT status FROM hub_notifications ORDER BY id"
            )] == ["superseded", "sent"]
            transport.call.assert_awaited_once()
            assert "Подписка отключена" in transport.call.await_args.args[1]["text"]
        finally:
            await app.close()
            store.close()

    asyncio.run(check())
