"""Real cross-process Hub end-to-end verification (Traffic venv <-> Soft venv over HTTP)."""
from __future__ import annotations

import asyncio
import json
import os
import socket
import sqlite3
from datetime import datetime, timedelta, timezone
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import aiohttp
from aiohttp import web
from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.base import StorageKey
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import Chat, Update, User
from sqlalchemy import select

TRAFFIC_ROOT = Path(__file__).resolve().parents[1]
HUB_ROOT = TRAFFIC_ROOT.parent
SOFT_ROOT = HUB_ROOT / "soft"
VENV_PYTHON = Path("Scripts/python.exe") if os.name == "nt" else Path("bin/python")
SOFT_PYTHON = Path(os.environ.get("HUB_SOFT_PYTHON") or SOFT_ROOT / ".venv" / VENV_PYTHON).absolute()  # Preserve the venv symlink on Linux.
if str(TRAFFIC_ROOT) not in sys.path:
    sys.path.insert(0, str(TRAFFIC_ROOT))


_SOFT_RUNNER_CODE = """
import asyncio, json, os, sys
from pathlib import Path
import aiohttp
sys.path.insert(0, str(Path.cwd()))
from proxima_bot.advanced_db import ExtendedStore
from proxima_bot.config import Config
from proxima_bot.db import now
from proxima_bot.hub_server import HubHttpServer
from proxima_bot.workspace_app import WorkspaceApp

db_path = sys.argv[1]
port = int(sys.argv[2])
token = sys.argv[3]
log_path = Path(sys.argv[4])

class RecorderTransport:
    async def call(self, method, data, *, timeout=25):
        if method == 'getUpdates':
            raise AssertionError('Soft must never poll getUpdates in hub_mode')
        with log_path.open('a', encoding='utf-8') as f:
            f.write(json.dumps({'method': method, 'data': data}, ensure_ascii=False) + '\\n')
        if method in ('sendMessage', 'sendRichMessage', 'editMessageText'):
            return {'message_id': data.get('message_id', 100)}
        return True
    async def rich(self, uid, rich, plain, markup=None):
        return await self.call('sendRichMessage', {'chat_id': uid, 'html': rich, 'reply_markup': markup})
    async def send(self, uid, text, markup=None):
        return await self.call('sendMessage', {'chat_id': uid, 'text': text, 'reply_markup': markup})

async def main():
    store = ExtendedStore(db_path)
    store.register(5001)
    if not store.user(5001)['expires_at']:
        store.grant(5001, 30)
    store.register(5002)
    if not store.user(5002)['expires_at']:
        store.grant(5002, 30)
    http = aiohttp.ClientSession()
    cfg = Config(
        'fake', '', 9001, database_path=db_path, dispatch_enabled=False,
        hub_mode=True, hub_host='127.0.0.1', hub_port=port, hub_internal_token=token,
        hub_traffic_url=os.environ["PROXIMA_HUB_TRAFFIC_URL"],
    )
    app = WorkspaceApp(cfg, store, RecorderTransport(), http)
    store.conn.execute("UPDATE payment_config SET application_id='e2e' WHERE id=1")
    store.conn.execute("INSERT OR IGNORE INTO payment_invoices "
        "(client_id,user_id,days,amount,testnet,application_id,state,created_at) "
        "VALUES ('px_hub_test',5001,7,'5',0,'e2e','open',?)", (now(),))

    class FakeRocket:
        testnet = False

        async def invoice(self, client_id):
            return {'clientInvoiceId': client_id, 'priceCurrency': 'USDT', 'priceAmount': '5', 'status': 'paid'}

        async def receipt(self, client_id, amount):
            return amount

    cabinet = app.cabinets['main'].app
    cabinet.payment_client = FakeRocket
    cabinet.run_payment_checks = asyncio.Event().wait
    server = HubHttpServer(app, token, host='127.0.0.1', port=port)
    await server.start()
    run_task = asyncio.create_task(app.run())
    try:
        while True:
            await asyncio.sleep(0.25)
    finally:
        run_task.cancel()
        try:
            await run_task
        except asyncio.CancelledError:
            pass
        await server.stop()
        await app.close()
        store.close()
        await http.close()

asyncio.run(main())
"""


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _wait_health(port: int, timeout: float = 15.0) -> None:
    import urllib.request

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz", timeout=1.0) as r:
                if r.status == 200:
                    return
        except Exception:
            time.sleep(0.15)
    raise TimeoutError(f"Soft HTTP server on port {port} did not become healthy")


def _spawn_soft(runner_script: Path, soft_db: Path, port: int, token: str, tg_log: Path) -> subprocess.Popen:
    env = dict(os.environ)
    env["PROXIMA_DISABLE_DOTENV"] = "true"
    env["ENABLE_TASK_DISPATCH"] = "false"
    env["XROCKET_TESTNET"] = "false"
    proc = subprocess.Popen(
        [str(SOFT_PYTHON), str(runner_script), str(soft_db), str(port), token, str(tg_log)],
        cwd=str(SOFT_ROOT),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        _wait_health(port)
    except Exception:
        proc.kill()
        out, _ = proc.communicate(timeout=5)
        raise RuntimeError(f"Soft failed to start:\n{out}")
    return proc


def main() -> int:
    assert SOFT_PYTHON.exists(), f"Missing Soft python at {SOFT_PYTHON}"

    with tempfile.TemporaryDirectory(prefix="hub_e2e_", ignore_cleanup_errors=True) as tmp:
        tmp_path = Path(tmp)
        runner_script = tmp_path / "soft_e2e_server.py"
        runner_script.write_text(_SOFT_RUNNER_CODE, encoding="utf-8")
        soft_db = tmp_path / "soft.sqlite3"
        tg_log = tmp_path / "soft_tg_calls.jsonl"
        hub_token = "e2e-internal-hub-token-for-local-test-987654"
        access_port = _free_port()
        os.environ["PROXIMA_HUB_TRAFFIC_URL"] = f"http://127.0.0.1:{access_port}"
        soft_port = _free_port()

        soft_proc = _spawn_soft(runner_script, soft_db, soft_port, hub_token, tg_log)
        try:
            os.environ["PROXIMA_DISABLE_DOTENV"] = "true"
            os.environ["APP_ENV"] = "development"
            os.environ["DATABASE_URL"] = "sqlite:///" + (tmp_path / "traffic.db").as_posix()
            os.environ["BOT_TOKEN"] = "123456:E2E_TOKEN"
            os.environ["ADMIN_IDS"] = "9001"
            os.environ["SOFT_OWNER_ID"] = "9001"
            os.environ["ENABLE_TASK_DISPATCH"] = "false"
            os.environ["ALLOW_LEGACY_START_MARK_BOOTSTRAP"] = "false"
            os.environ["PROXIMA_HUB_SOFT_URL"] = f"http://127.0.0.1:{soft_port}"
            os.environ["PROXIMA_HUB_INTERNAL_TOKEN"] = hub_token

            import app
            import db
            import hub_bridge

            db.ensure_schema()

            with db.session() as s, s.begin():
                s.add_all([
                    db.Worker(tg_id=9001, username="owner", display_name="Owner", is_approved=True, is_blocked=False, soft_access=True, last_section="traffic"),
                    db.Worker(tg_id=5001, username="softy", display_name="Softy", is_approved=True, is_blocked=False, soft_access=True, last_section="traffic"),
                    db.Worker(tg_id=5002, username="tronly", display_name="TrOnly", is_approved=True, is_blocked=False, soft_access=False, last_section="traffic"),
                    db.Worker(tg_id=5003, username="pend", display_name="Pending", is_approved=False, is_blocked=False, soft_access=True, last_section="traffic"),
                    db.Worker(tg_id=5004, username="blk", display_name="Blocked", is_approved=True, is_blocked=True, soft_access=True, last_section="traffic"),
                ])

            async def run():
                runner = web.AppRunner(hub_bridge.access_web_app(hub_token, app.CFG.ADMIN_IDS))
                await runner.setup()
                try:
                    await web.TCPSite(runner, "127.0.0.1", access_port).start()
                    await checks()
                finally:
                    await runner.cleanup()

            async def checks():
                nonlocal soft_proc
                storage = MemoryStorage()
                st_5001 = FSMContext(storage=storage, key=StorageKey(bot_id=123456, chat_id=5001, user_id=5001))
                st_9001 = FSMContext(storage=storage, key=StorageKey(bot_id=123456, chat_id=9001, user_id=9001))

                # 1. Cross-process health & auth check
                assert await hub_bridge.check_soft_health() is True
                async with aiohttp.ClientSession() as http:
                    async with http.get(f"http://127.0.0.1:{soft_port}/internal/hub/health", headers={"X-Hub-Token": "bad"}) as r:
                        assert r.status == 401

                # 2. Live member summary over HTTP
                summary = await hub_bridge.fetch_soft_member_summary(5001)
                assert summary is not None and summary["is_active"] is True

                # 3. Access matrix over real HTTP
                u_owner = User(id=9001, is_bot=False, first_name="Owner", username="owner")
                u_5001 = User(id=5001, is_bot=False, first_name="Softy", username="softy")
                u_5002 = User(id=5002, is_bot=False, first_name="TrOnly", username="tronly")
                u_5003 = User(id=5003, is_bot=False, first_name="Pend", username="pend")
                u_5004 = User(id=5004, is_bot=False, first_name="Blk", username="blk")

                for uid, usr in [(5002, u_5002), (5003, u_5003), (5004, u_5004)]:
                    cb = SimpleNamespace(
                        data="hub:soft", from_user=usr,
                        message=SimpleNamespace(chat=Chat(id=uid, type="private"), message_id=1, answer=AsyncMock()),
                        answer=AsyncMock(),
                    )
                    assert await app._hub_open_soft(cb, state=None, admin=False) is False
                    assert cb.answer.await_args.kwargs.get("show_alert") is True

                # 4. Concurrent open_home for 5001 and 9001 over live HTTP
                c_5001 = SimpleNamespace(
                    data="hub:soft", from_user=u_5001,
                    message=SimpleNamespace(chat=Chat(id=5001, type="private"), message_id=10, answer=AsyncMock()),
                    answer=AsyncMock(),
                )
                c_9001 = SimpleNamespace(
                    data="hub:soft", from_user=u_owner,
                    message=SimpleNamespace(chat=Chat(id=9001, type="private"), message_id=11, answer=AsyncMock()),
                    answer=AsyncMock(),
                )
                ok1, ok2 = await asyncio.gather(
                    app._hub_open_soft(c_5001, state=st_5001, admin=False),
                    app._hub_open_soft(c_9001, state=st_9001, admin=False),
                )
                assert ok1 is True and ok2 is True
                with db.session() as s:
                    assert s.scalar(select(db.Worker).where(db.Worker.tg_id == 5001)).last_section == "soft"
                    assert s.scalar(select(db.Worker).where(db.Worker.tg_id == 9001)).last_section == "soft"

                # A section switch edits the same home card and keeps the shared keyboard.
                await asyncio.sleep(0.4)
                events = [json.loads(line) for line in tg_log.read_text(encoding="utf-8").splitlines() if line.strip()]
                assert not any(e["data"].get("reply_markup", {}).get("keyboard") for e in events)
                assert any(e["method"] == "editMessageText" and e["data"].get("chat_id") == 5001
                           and e["data"].get("message_id") == 10
                           and "hub:traffic" in json.dumps(e["data"], ensure_ascii=False) for e in events)
                assert not any(e["method"] == "sendRichMessage" and e["data"].get("chat_id") in (5001, 9001)
                               for e in events)
                owner_home = next(e["data"] for e in events if e["method"] == "editMessageText"
                                  and e["data"].get("chat_id") == 9001 and e["data"].get("message_id") == 11)
                owner_html = owner_home["rich_message"]["html"]
                assert "🎬 Кабинет TikTok" in owner_html
                description = "Заказы и аккаунты TikTok."
                assert owner_html.index(description) < owner_html.index("<table")
                first_row = owner_home["reply_markup"]["inline_keyboard"][0]
                assert len(first_row) == 1
                new_order = first_row[0]
                assert new_order["text"] == "＋ Новый заказ"
                assert new_order["style"] == "success" and new_order["callback_data"]
                offers_home, offers_menu = app._main_menu_view(await asyncio.to_thread(app._load_hub_worker, 5001))
                assert "💼 Офферы и доход" in offers_home
                assert any(button.callback_data == "hub:workspace"
                           for row in offers_menu.inline_keyboard for button in row)

                for update_id, label, handler in (
                    (8790, "🎬 Кабинет TikTok", "_hub_open_soft"),
                    (8791, "💼 Офферы и доход", "_hub_open_traffic"),
                    (8789, "💼 Оферы и доход", "_hub_open_traffic"),
                ):
                    update = Update.model_validate({
                        "update_id": update_id,
                        "message": {"message_id": update_id, "date": int(time.time()),
                                    "chat": {"id": 5001, "type": "private"},
                                    "from": u_5001.model_dump(), "text": label},
                    })
                    with patch.object(app, handler, AsyncMock()) as switch:
                        await app.dp.feed_update(app.bot, update)
                        switch.assert_awaited_once()

                # 5. Live forwarded update /tasks -> Soft inbox + duplicate update_id protection
                upd_8801 = Update.model_validate({
                    "update_id": 8801,
                    "message": {
                        "message_id": 88,
                        "date": int(time.time()),
                        "chat": {"id": 5001, "type": "private"},
                        "from": {"id": 5001, "is_bot": False, "first_name": "Softy", "username": "softy"},
                        "text": "/tasks",
                    },
                })
                await app.dp.feed_update(app.bot, upd_8801)
                await asyncio.sleep(0.5)
                events_after = [json.loads(line) for line in tg_log.read_text(encoding="utf-8").splitlines() if line.strip()]
                assert len(events_after) > len(events), "Soft consumer must process forwarded /tasks update"

                # Route /menu in Soft and select a Soft command from Traffic through the dispatcher.
                calls = AsyncMock(return_value=True)
                with patch.object(app.bot.session, "make_request", calls):
                    await asyncio.to_thread(app._set_worker_last_section_sync, 5001, "soft")
                    start = upd_8801.message.model_copy(update={"text": "/start", "message_id": 87})
                    await app.dp.feed_update(app.bot, Update(update_id=8799, message=start))
                    assert (await asyncio.to_thread(app._load_hub_worker, 5001)).last_section == "traffic"
                    assert any("Proxima Hub" in str(call.args[1]) for call in calls.await_args_list)
                    menu = upd_8801.message.model_copy(update={"text": "/menu", "message_id": 89})
                    await app.dp.feed_update(app.bot, Update(update_id=8802, message=menu))
                    assert (await asyncio.to_thread(app._load_hub_worker, 5001)).last_section == "traffic"
                    await asyncio.to_thread(app._set_worker_last_section_sync, 5001, "traffic")
                    myid = upd_8801.message.model_copy(update={"text": "/myid", "message_id": 90})
                    await app.dp.feed_update(app.bot, Update(update_id=8803, message=myid))
                    assert (await asyncio.to_thread(app._load_hub_worker, 5001)).last_section == "soft"

                # Replay exact update_id 8801 directly over HTTP -> duplicate: True
                with db.session() as s:
                    w_5001 = s.scalar(select(db.Worker).where(db.Worker.tg_id == 5001))
                    claim_5001 = hub_bridge.build_hub_access_claim(w_5001, tg_id=5001, owner_ids=app.CFG.ADMIN_IDS)
                ok_dup, err_dup = await hub_bridge.forward_update_to_soft(
                    upd_8801.model_dump(mode="json", by_alias=True, exclude_none=True),
                    claim_5001,
                )
                assert ok_dup is True and err_dup is None

                def callback(update_id, data, user=u_5001):
                    message = upd_8801.message.model_dump(mode="json", by_alias=True, exclude_none=True)
                    message["chat"]["id"] = user.id
                    return Update.model_validate({
                        "update_id": update_id,
                        "callback_query": {
                            "id": str(update_id), "chat_instance": "hub-test", "data": data,
                            "from": user.model_dump(mode="json", exclude_none=True),
                            "message": message,
                        },
                    })

                def private_text(update_id, text, user):
                    message = upd_8801.message.model_dump(mode="json", by_alias=True, exclude_none=True)
                    message.update(text=text, message_id=update_id)
                    message["chat"]["id"] = user.id
                    message["from"] = user.model_dump(mode="json", exclude_none=True)
                    return Update.model_validate({"update_id": update_id, "message": message})

                def soft_payment():
                    with sqlite3.connect(soft_db) as conn:
                        return conn.execute(
                            "SELECT users.expires_at,payment_invoices.state,payment_invoices.received "
                            "FROM payment_invoices JOIN users USING (user_id) WHERE client_id='px_hub_test'"
                        ).fetchone()

                # Create a synthetic payout in Traffic, then settle a Soft invoice.
                worker = await asyncio.to_thread(app._load_hub_worker, 5001)
                with db.session() as s, s.begin():
                    now = datetime.now(timezone.utc)
                    offer = db.Offer(title="E2E payout", description="", channel_id=-10054321,
                        price_uah=100, is_open=False, payment_enabled=True,
                        start_at=now-timedelta(days=1), stop_at=now)
                    s.add(offer)
                    s.flush()
                    payout_offer = offer.id
                    s.add(db.OfferWorkerFinal(worker_id=worker.id, offer_id=offer.id,
                        raw_leads=2, final_earned_cents=200, snapshot_complete=False))
                payout_state = FSMContext(storage=app.dp.storage,
                    key=StorageKey(bot_id=123456, chat_id=5001, user_id=5001))
                from aiogram.exceptions import TelegramNetworkError
                from aiogram.methods import GetUpdates, SendMessage
                from aiohttp import ConnectionTimeoutError

                c_switch = SimpleNamespace(
                    data="hub:traffic", from_user=u_5001,
                    message=SimpleNamespace(chat=Chat(id=5001, type="private"), message_id=14, answer=AsyncMock()),
                    answer=AsyncMock(),
                )
                request = SendMessage(chat_id=5001, text="test")
                dropped = TelegramNetworkError(method=request, message="connection unavailable")
                dropped.__cause__ = ConnectionTimeoutError()
                startup_bot = SimpleNamespace(id=123456, me=AsyncMock(side_effect=[dropped, SimpleNamespace(username="testbot")]))
                with (
                    patch.object(app.dp, "start_polling", AsyncMock()) as polling,
                    patch.object(app, "_configure_main_bot_commands", AsyncMock()),
                ):
                    await app._run_main_bot_polling(startup_bot, app.dp, asyncio.Event())
                    assert startup_bot.me.await_count == 2
                    polling.assert_awaited_once()
                    assert polling.await_args.kwargs["handle_as_tasks"] is False

                # Slow handlers in one private chat do not delay another user's updates.
                from hub_forward_store import store_private_update
                slow_started, fast_done, release_slow, same_chat_done = (asyncio.Event() for _ in range(4))
                for update_id, uid in ((8760, 5001), (8761, 5001), (8762, 5002)):
                    receipt = private_text(update_id, "test receipt", u_5001 if uid == 5001 else User(
                        id=5002, is_bot=False, first_name="Second",
                    ))
                    store_private_update(app.bot.id, uid, receipt.model_dump(mode="json", by_alias=True))

                async def dispatch_receipt(_bot, raw, *, hub_receipt_processing):
                    assert hub_receipt_processing
                    if raw["update_id"] == 8760:
                        slow_started.set()
                        await release_slow.wait()
                    elif raw["update_id"] == 8761:
                        assert release_slow.is_set()
                        same_chat_done.set()
                    else:
                        fast_done.set()

                receipt_consumer = asyncio.create_task(app._consume_private_updates(
                    app.bot, SimpleNamespace(feed_raw_update=dispatch_receipt), asyncio.Event(),
                ))
                try:
                    await asyncio.wait_for(slow_started.wait(), 4)
                    await asyncio.wait_for(fast_done.wait(), 4)
                    assert not same_chat_done.is_set()
                    release_slow.set()
                    await asyncio.wait_for(same_chat_done.wait(), 4)
                    async with asyncio.timeout(4):
                        while True:
                            with db.session() as receipt_session:
                                receipts = receipt_session.scalars(select(db.HubPrivateUpdate)).all()
                                if len(receipts) == 3 and all(row.status == "done" and row.payload is None for row in receipts):
                                    break
                            await asyncio.sleep(0.02)
                finally:
                    receipt_consumer.cancel()
                    await asyncio.gather(receipt_consumer, return_exceptions=True)

                shutdown = asyncio.Event()

                async def stop_during_connect():
                    shutdown.set()
                    raise dropped

                with patch.object(app.dp, "start_polling", AsyncMock()) as polling:
                    await app._run_main_bot_polling(SimpleNamespace(me=stop_during_connect), app.dp, shutdown)
                    polling.assert_not_awaited()

                transport = AsyncMock(side_effect=[dropped, True])
                assert await app._retry_bot_connection(transport, app.bot, request) is True
                assert transport.await_count == 2
                for non_retryable in (GetUpdates(), request):
                    failure = TelegramNetworkError(method=non_retryable, message="timeout")
                    failure.__cause__ = ConnectionTimeoutError() if isinstance(non_retryable, GetUpdates) else TimeoutError()
                    transport = AsyncMock(side_effect=failure)
                    try:
                        await app._retry_bot_connection(transport, app.bot, non_retryable)
                    except TelegramNetworkError:
                        transport.assert_awaited_once()
                    else:
                        raise AssertionError("Unexpected retry or suppression of a Telegram error")

                await payout_state.set_state("Traffic:wallet")
                with (
                    patch.object(app, "_edit_main_menu_panel", AsyncMock(side_effect=dropped)),
                    patch.object(app, "_dispatch_soft_action", AsyncMock()) as soft_action,
                ):
                    assert not await app._hub_open_traffic(c_switch, state=payout_state)
                    soft_action.assert_not_awaited()
                    c_switch.message.answer.assert_not_awaited()
                    assert (await asyncio.to_thread(app._load_hub_worker, 5001)).last_section == "soft"
                    assert await payout_state.get_state() == "Traffic:wallet"

                with (
                    patch.object(app, "_edit_main_menu_panel", AsyncMock(return_value=True)),
                    patch.object(app, "_dispatch_soft_action", AsyncMock(return_value=(True, None))) as soft_action,
                    patch.object(c_switch.message, "answer", AsyncMock(side_effect=dropped)),
                ):
                    assert await app._hub_open_traffic(c_switch, state=payout_state)
                    soft_action.assert_awaited_once()
                    assert (await asyncio.to_thread(app._load_hub_worker, 5001)).last_section == "traffic"
                    assert await payout_state.get_state() is None
                await asyncio.to_thread(app._set_worker_last_section_sync, 5001, "soft")

                async def telegram_with_failed_receipt(_bot, method, **_kwargs):
                    if isinstance(method, SendMessage) and method.chat_id == 9001 and "Новый чек" in method.text:
                        raise TelegramNetworkError(method=method, message="simulated lost connection")
                    return True

                with (
                    patch.object(app.bot.session, "make_request", AsyncMock(side_effect=telegram_with_failed_receipt)) as telegram,
                    patch.object(app, "edit_panel", AsyncMock()),
                    patch.object(app, "get_profile", return_value={}),
                ):
                    await app.dp.feed_update(app.bot, callback(8804, "hub:traffic"))
                    assert (await asyncio.to_thread(app._load_hub_worker, 5001)).last_section == "traffic"
                    await app._start_payout_requisites_flow(worker, payout_state,
                        selected_offer_ids=[payout_offer], allow_adjustment_only=False, message=None)
                    preview_id = (await payout_state.get_data())["payout_preview_id"]
                    await app.dp.feed_update(app.bot, callback(8791, "pyt_send:outdated"))
                    with db.session() as session:
                        assert session.scalar(select(db.Payment).where(db.Payment.worker_id == worker.id)) is None
                    queue_notice = app._queue_direct_admin_notice_tx

                    def fail_after_queuing_notice(*args, **kwargs):
                        queue_notice(*args, **kwargs)
                        raise RuntimeError("simulated failure before committing check and notice")

                    with patch.object(app, "_queue_direct_admin_notice_tx", fail_after_queuing_notice):
                        await app.dp.feed_update(app.bot, callback(8820, f"pyt_send:{preview_id}"))
                    with db.session() as s:
                        assert s.scalar(select(db.Payment).where(db.Payment.worker_id == worker.id)) is None
                        assert s.scalar(select(db.AdminNotification).where(
                            db.AdminNotification.category.like("direct:payout:%"))) is None
                    await app.dp.feed_update(app.bot, callback(8805, f"pyt_send:{preview_id}"))
                    await app.dp.feed_update(app.bot, callback(8806, "hub:soft"))
                    expiry_before = soft_payment()[0]
                    await app.dp.feed_update(app.bot, callback(8807, "pay:check:px_hub_test"))
                async with asyncio.timeout(5):
                    while soft_payment()[1] != "paid":
                        await asyncio.sleep(0.05)
                settled_payment = soft_payment()
                assert settled_payment == (expiry_before+7*86400, "paid", "5")
                with db.session() as s:
                    payout = s.scalar(select(db.Payment).where(db.Payment.worker_id == worker.id))
                    assert (payout.amount_uah, payout.status) == (200, "pending")
                    payout_id = payout.id
                    notice = s.scalar(select(db.AdminNotification).where(
                        db.AdminNotification.category == f"direct:payout:{payout_id}"))
                    assert (notice.tg_id, notice.status, notice.attempts) == (9001, "retry", 1)
                    notice.next_attempt_at = datetime.now(timezone.utc) - timedelta(seconds=1)
                    s.commit()

                with (
                    patch.object(app.bot.session, "make_request", AsyncMock(return_value=True)) as telegram,
                    patch.object(app, "edit_panel", AsyncMock()) as edit_panel,
                ):
                    await app._retry_queued_admin_notifications()
                    receipt = next(entry.args[1] for entry in telegram.await_args_list
                                   if isinstance(entry.args[1], SendMessage) and "Новый чек" in entry.args[1].text)
                    assert receipt.chat_id == 9001 and receipt.text.startswith("Офферы и статистика")
                    approve = next(b.callback_data for row in receipt.reply_markup.inline_keyboard
                                   for b in row if (b.callback_data or "").startswith("pay_approve:"))
                    await app.dp.feed_update(app.bot, callback(8821, approve, u_owner))
                    confirmation = next(b.callback_data for row in edit_panel.await_args.args[3].inline_keyboard
                                        for b in row if (b.callback_data or "").startswith("pcf:"))
                    # The admin processes the same notice after switching sections.
                    await asyncio.to_thread(app._set_worker_last_section_sync, 9001, "traffic")
                    await app.dp.feed_update(app.bot, callback(8822, confirmation, u_owner))
                    await app.dp.feed_update(app.bot, callback(8823, confirmation, u_owner))
                    paid_messages = [entry.args[1] for entry in telegram.await_args_list
                                     if isinstance(entry.args[1], SendMessage) and "Выплата проведена" in entry.args[1].text]
                    assert len(paid_messages) == 1 and paid_messages[0].chat_id == 5001
                    assert paid_messages[0].text.startswith("Офферы и статистика")
                    assert (await asyncio.to_thread(app._load_hub_worker, 5001)).last_section == "soft"
                    assert (await asyncio.to_thread(app._load_hub_worker, 9001)).last_section == "traffic"

                # A Traffic broadcast form must accept input while the admin is in Soft.
                await asyncio.to_thread(app._set_worker_last_section_sync, 9001, "soft")
                with db.session() as s, s.begin():
                    workers = s.scalars(select(db.Worker).where(db.Worker.tg_id.in_([5001, 5002, 5004]))).all()
                    for broadcast_worker in workers:
                        broadcast_worker.last_started_bot_username = "hub_e2e_bot"
                broadcast_text = "E2E broadcast in both sections"
                with (
                    patch.object(app, "_BOT_USERNAME_CACHE", "hub_e2e_bot"),
                    patch.object(app.bot.session, "make_request", AsyncMock(return_value=SimpleNamespace(message_id=30))) as telegram,
                ):
                    await app.dp.feed_update(app.bot, callback(8824, "adm_broadcast", u_owner))
                    await app.dp.feed_update(app.bot, callback(8825, "adm_broadcast_segment:all", u_owner))
                    await app.dp.feed_update(app.bot, private_text(8826, broadcast_text, u_owner))
                    broadcast_state = app.dp.fsm.get_context(bot=app.bot, chat_id=9001, user_id=9001)
                    preview_id = (await broadcast_state.get_data())["broadcast_draft_id"]
                    await app.dp.feed_update(app.bot, callback(8792, "adm_broadcast_confirm:outdated", u_owner))
                    assert app._BROADCAST_TASK is None
                    assert await broadcast_state.get_state() == app.BroadcastState.confirm.state
                    await app.dp.feed_update(app.bot, callback(8827, f"adm_broadcast_confirm:{preview_id}", u_owner))
                    assert app._BROADCAST_TASK is not None
                    await asyncio.wait_for(app._BROADCAST_TASK, timeout=10)
                    deliveries = [entry.args[1].chat_id for entry in telegram.await_args_list
                                  if isinstance(entry.args[1], SendMessage)
                                  and entry.args[1].text == f"Офферы и статистика\n\n{broadcast_text}"]
                    assert sorted(deliveries) == [5001, 5002]
                    assert (await asyncio.to_thread(app._load_hub_worker, 9001)).last_section == "soft"

                # Owner uploads a TikTok section video cover through Traffic -> Soft inbox.
                with patch.object(app.bot.session, "make_request", AsyncMock(return_value=True)):
                    c_adm = SimpleNamespace(
                        data="hub:soft_admin", from_user=u_owner,
                        message=SimpleNamespace(chat=Chat(id=9001, type="private"), message_id=20, answer=AsyncMock()),
                        answer=AsyncMock(),
                    )
                    assert await app._hub_open_soft(c_adm, state=st_9001, admin=True) is True
                await asyncio.sleep(0.3)
                events_adm = [json.loads(line) for line in tg_log.read_text(encoding="utf-8").splitlines() if line.strip()]
                cover_menu_cb = next(
                    btn["callback_data"]
                    for e in reversed(events_adm)
                    if e["data"].get("chat_id") == 9001 and "Обложки разделов" in json.dumps(e["data"], ensure_ascii=False)
                    for row in (e["data"].get("reply_markup") or {}).get("inline_keyboard", [])
                    for btn in row
                    if "Обложки" in btn.get("text", "")
                )
                with patch.object(app.bot.session, "make_request", AsyncMock(return_value=True)):
                    await app.dp.feed_update(app.bot, callback(8828, cover_menu_cb, u_owner))
                await asyncio.sleep(0.3)
                events_sec = [json.loads(line) for line in tg_log.read_text(encoding="utf-8").splitlines() if line.strip()]
                open_home_cover_cb = next(
                    btn["callback_data"]
                    for e in reversed(events_sec)
                    if e["data"].get("chat_id") == 9001 and "Главное меню" in json.dumps(e["data"], ensure_ascii=False)
                    for row in (e["data"].get("reply_markup") or {}).get("inline_keyboard", [])
                    for btn in row
                    if "Главное меню" in btn.get("text", "")
                )
                with patch.object(app.bot.session, "make_request", AsyncMock(return_value=True)):
                    await app.dp.feed_update(app.bot, callback(8829, open_home_cover_cb, u_owner))
                await asyncio.sleep(0.3)
                events_open = [json.loads(line) for line in tg_log.read_text(encoding="utf-8").splitlines() if line.strip()]
                upload_cover_cb = next(
                    btn["callback_data"]
                    for e in reversed(events_open)
                    if e["data"].get("chat_id") == 9001 and "Загрузить обложку" in json.dumps(e["data"], ensure_ascii=False)
                    for row in (e["data"].get("reply_markup") or {}).get("inline_keyboard", [])
                    for btn in row
                    if "Загрузить обложку" in btn.get("text", "")
                )
                with patch.object(app.bot.session, "make_request", AsyncMock(return_value=True)):
                    await app.dp.feed_update(app.bot, callback(8830, upload_cover_cb, u_owner))
                await asyncio.sleep(0.3)
                video_msg = {
                    "message_id": 95,
                    "date": int(time.time()),
                    "chat": {"id": 9001, "type": "private"},
                    "from": u_owner.model_dump(mode="json", exclude_none=True),
                    "video": {
                        "file_id": "e2e-cover-video-id",
                        "file_unique_id": "e2e-cover-video-uniq",
                        "width": 720,
                        "height": 1280,
                        "duration": 5,
                    },
                }
                with patch.object(app.bot.session, "make_request", AsyncMock(return_value=True)):
                    await app.dp.feed_update(app.bot, Update.model_validate({"update_id": 8831, "message": video_msg}))
                async with asyncio.timeout(5):
                    while True:
                        with sqlite3.connect(soft_db) as conn:
                            cover_row = conn.execute(
                                "SELECT value FROM metadata WHERE key='home_cover_photo'"
                            ).fetchone()
                        if cover_row is not None:
                            break
                        await asyncio.sleep(0.05)
                assert cover_row == ("video:e2e-cover-video-id",), cover_row
                async with asyncio.timeout(5):
                    while True:
                        events_saved = [json.loads(line) for line in tg_log.read_text(encoding="utf-8").splitlines() if line.strip()]
                        if any(e["data"].get("chat_id") == 9001 and
                               "Обложка сохранена" in json.dumps(e["data"], ensure_ascii=False)
                               for e in events_saved):
                            break
                        await asyncio.sleep(0.05)

                # Soft crash and downtime preserve both payment state and unforwarded photos.
                soft_proc.terminate()
                soft_proc.wait(timeout=10)
                soft_proc = None

                c_down = SimpleNamespace(
                    data="hub:soft", from_user=u_5001,
                    message=SimpleNamespace(chat=Chat(id=5001, type="private"), message_id=15, answer=AsyncMock()),
                    answer=AsyncMock(),
                )
                await st_5001.set_state("Traffic:wallet")
                await st_5001.set_data({"amount": 120})
                assert await app._hub_open_soft(c_down, state=st_5001, admin=False) is False
                assert await st_5001.get_state() == "Traffic:wallet" and await st_5001.get_data() == {"amount": 120}
                c_down.answer.assert_awaited_once_with()
                c_down.message.answer.assert_awaited_once()
                assert "недоступен" in c_down.message.answer.await_args.args[0].lower()

                photo = upd_8801.message.model_dump(mode="json", by_alias=True, exclude_none=True)
                photo.pop("text")
                photo.update(message_id=91, photo=[{"file_id": "photo-proof", "file_unique_id": "album-proof",
                                                   "width": 16, "height": 16}], caption="caption-proof",
                             reply_to_message={"message_id": 6, "chat": photo["chat"], "date": photo["date"]})
                photo_update = Update.model_validate({"update_id": 8810, "message": photo})
                doc = {**photo, "message_id": 92, "document": {"file_id": "file-proof", "file_unique_id": "file-proof-id",
                       "file_name": "payload-proof.txt"}}
                for key in ("photo", "caption", "reply_to_message"):
                    doc.pop(key)
                text = {key:value for key,value in doc.items() if key != "document"}
                text.update(message_id=93, text="text-proof")
                await st_5001.clear()
                with patch.object(app.bot.session, "make_request", AsyncMock(return_value=True)):
                    await app.dp.feed_update(app.bot, photo_update)
                    await app.dp.feed_update(app.bot, Update.model_validate({"update_id": 8812, "message": doc}))
                    await app.dp.feed_update(app.bot, Update.model_validate({"update_id": 8813, "message": text}))
                with db.session() as s:
                    entries = s.scalars(select(db.HubForward).order_by(db.HubForward.id)).all()
                    assert [entry.update_id for entry in entries] == [8810, 8812, 8813]
                    assert all("proof" not in entry.ciphertext for entry in entries)
                retries = list(app._HUB_FORWARD_TASKS)
                for task in retries:
                    task.cancel()
                await asyncio.gather(*retries, return_exceptions=True)
                app._HUB_FORWARD_PENDING.clear()
                recovered = [data["message"] for _, _, data, _ in app.load_forwards()]
                assert recovered[0]["caption"] == "caption-proof" and recovered[0]["reply_to_message"]["message_id"] == 6
                assert recovered[1]["document"]["file_id"] == "file-proof"
                assert recovered[2]["text"] == "text-proof"
                await app._recover_hub_forwards()

                # Restart Soft and verify the persistent outbox and invoice deduplication.
                soft_proc = _spawn_soft(runner_script, soft_db, soft_port, hub_token, tg_log)
                assert await hub_bridge.check_soft_health() is True
                async with aiohttp.ClientSession() as http:
                    dumped = upd_8801.model_dump(mode="json", by_alias=True, exclude_none=True)
                    dumped["_hub_access"] = claim_5001
                    async with http.post(
                        f"http://127.0.0.1:{soft_port}/internal/hub/update",
                        headers={"X-Hub-Token": hub_token},
                        json={"update": dumped},
                    ) as r:
                        assert r.status == 200
                        assert (await r.json()) == {"ok": True, "duplicate": True}
                await asyncio.wait_for(asyncio.gather(*app._HUB_FORWARD_TASKS), timeout=10)
                with db.session() as s:
                    assert not s.scalars(select(db.HubForward)).all()
                    assert s.get(db.Payment, payout_id).status == "paid"
                    assert len(list(s.scalars(select(db.Payment).where(db.Payment.worker_id == worker.id)))) == 1
                with sqlite3.connect(soft_db) as conn:
                    assert conn.execute("SELECT COUNT(*) FROM hub_seen_updates WHERE update_id IN (8810,8812,8813)").fetchone() == (3,)
                with patch.object(app.bot.session, "make_request", AsyncMock(return_value=True)):
                    await app.dp.feed_update(app.bot, callback(8811, "pay:check:px_hub_test"))
                await asyncio.sleep(0.25)
                assert soft_payment() == settled_payment

                # The menu saves an offer in progress. Resume restores the exact step.
                owner_state = app.dp.fsm.get_context(bot=app.bot, chat_id=9001, user_id=9001)
                await owner_state.set_state(app.CreateOffer.desc)
                await owner_state.update_data(
                    title="Saved offer", channel=-1001234567890, billing_basis="join_request",
                    worker_price="1.20", customer_price="1.50",
                )
                with patch.object(app.bot.session, "make_request", AsyncMock(return_value=True)):
                    await app.dp.feed_update(app.bot, private_text(8850, "/menu", u_owner))
                    assert await owner_state.get_state() is None
                    assert app._read_hub_draft(9001, "offer")["data"]["title"] == "Saved offer"
                    await app.dp.feed_update(app.bot, callback(8851, "hub:resume_offer", u_owner))
                    assert await owner_state.get_state() == app.CreateOffer.desc.state
                    assert (await owner_state.get_data())["customer_price"] == "1.50"
                    await app.dp.feed_update(app.bot, private_text(8852, "/cancel", u_owner))
                    assert await owner_state.get_state() is None
                    await owner_state.set_state(app.CreateOffer.preview)
                    await owner_state.update_data(offer_preview_id="current", title="Current preview")
                    await app.dp.feed_update(app.bot, callback(8853, "adm_offer_confirm_create:stale", u_owner))
                    assert await owner_state.get_state() == app.CreateOffer.preview.state
                    assert (await owner_state.get_data())["title"] == "Current preview"
                    await owner_state.clear()

                # The same subscription receipt can be retrieved after a lost HTTP response.
                member = await asyncio.to_thread(app._load_hub_worker, 5002)
                options = app._soft_bundle_buttons(member.id, 9001, "main", None)
                token = options[0][1].split(":", 1)[1]
                worker_id, context = app._load_soft_bundle_confirmation(token, 9001)
                args = dict(owner_tg_id=9001, tg_id=5002, revision=context["revision"], workspace="main", days=7)
                result, error = await hub_bridge.grant_soft_subscription(**args)
                assert result and not error
                again, error = await hub_bridge.grant_soft_subscription(**args)
                assert again == result and not error
                assert (await hub_bridge.grant_soft_subscription(**{**args, "days": 30}))[1] == "http_409"
                with sqlite3.connect(soft_db) as connection:
                    events = connection.execute("SELECT days FROM subscription_events WHERE user_id=5002").fetchall()
                    assert events == [(7,)]
                notice_id = app._commit_soft_bundle(worker_id, token, u_owner, context, result["until"])
                assert notice_id and app._load_soft_bundle_confirmation(token, 9001) is None
                assert (await asyncio.to_thread(app._load_hub_worker, 5002)).soft_access
                with db.session() as session:
                    notice = session.get(db.WorkerNotification, notice_id)
                    assert notice is not None and "Подписка действует до" in notice.text

                # Regressions called out in the UX audit. Execute actual callback routes.
                from aiogram.exceptions import TelegramBadRequest
                from aiogram.types import Message

                fresh = User(id=5010, is_bot=False, first_name="New")
                now_utc = datetime.now(timezone.utc)
                with db.session() as database, database.begin():
                    database.add(db.Worker(tg_id=fresh.id, is_approved=True, is_blocked=False, soft_access=False))
                    owner_id = database.scalar(select(db.Worker.id).where(db.Worker.tg_id == u_owner.id))
                    active_offer = db.Offer(title="Owner earnings", channel_id=-100330000001,
                                            price_uah=222, customer_rate_cents=250, is_open=True,
                                            start_at=now_utc - timedelta(hours=1), description="")
                    database.add(active_offer)
                    database.flush()
                    link = "https://t.me/+ownerEconomicsFixture"
                    database.add(db.WorkerOfferLink(
                        worker_id=owner_id, offer_id=active_offer.id, invite_link=link,
                        invite_code="ownerEconomicsFixture", link_name="Owner fixture", is_active=True,
                    ))
                    for source_uid in (5532, 5533):
                        database.add(db.Lead(worker_id=owner_id, offer_id=active_offer.id,
                                             user_tg_id=source_uid, source_channel_id=active_offer.channel_id,
                                             worker_price_uah=222, invited_by_link=link, created_at=now_utc))
                _, _, hub_today = app._hub_home_snapshot(owner_id)
                owner_stats = app._build_worker_my_stats_view_sync(
                    owner_id, page="overview", list_page=0, old_total_leads=None, owner_view=True,
                )["snapshot"]
                assert hub_today["total_earned_cents"] == owner_stats["today"]["total_earned_cents"] == 500
                fresh_state = app.dp.fsm.get_context(bot=app.bot, chat_id=fresh.id, user_id=fresh.id)
                calls = []
                reject_rich = False
                reject_video = False

                async def record_telegram(_bot, method, **_kwargs):
                    calls.append(method)
                    if method.__api_method__ in {"sendMessage", "editMessageText", "sendRichMessage", "sendVideo"}:
                        if reject_rich and getattr(method, "rich_message", None):
                            raise TelegramBadRequest(method=method, message="Rich formatting unavailable")
                        if reject_video and method.__api_method__ == "sendVideo":
                            raise TelegramBadRequest(method=method, message="Wrong file identifier")
                        return Message(chat=Chat(id=method.chat_id, type="private"),
                                       message_id=getattr(method, "message_id", None) or 90,
                                       date=int(time.time()), text="Test screen")
                    return True

                def current_keyboard():
                    return [(button.text, button.callback_data)
                            for method in calls if getattr(method, "reply_markup", None)
                            for row in getattr(method.reply_markup, "inline_keyboard", [])
                            for button in row]

                with patch.object(app.bot.session, "make_request", AsyncMock(side_effect=record_telegram)):
                    await app.dp.feed_update(app.bot, callback(8860, "payout", fresh))
                    assert await fresh_state.get_state() is None
                    await app.dp.feed_update(app.bot, callback(8861, "hub:main", fresh))
                    assert app._read_hub_draft(fresh.id, "payout") is None
                    await app.dp.feed_update(app.bot, callback(8862, "hub:funds", fresh))
                    assert any("Выплата по всем доступным проектам" in (getattr(method, "text", None) or "")
                               for method in calls)

                    await fresh_state.set_state(app.PayForm.preview)
                    await fresh_state.set_data({"sel": [123], "payout_return_callback": "menu"})
                    await app.dp.feed_update(app.bot, callback(8863, "pyt_cancel", fresh))
                    assert await fresh_state.get_state() is None
                    assert app._read_hub_draft(fresh.id, "payout") is None
                    await fresh_state.set_state(app.PayForm.selecting)
                    await fresh_state.set_data({"sel": [123]})
                    await app.dp.feed_update(app.bot, callback(8864, "help:start", fresh))
                    assert app._read_hub_draft(fresh.id, "payout")["sel"] == [123]

                    calls.clear()
                    reject_rich = True
                    await app.dp.feed_update(app.bot, callback(8865, "my_stats:overview:pg:0:h", fresh))
                    assert any("Общая статистика" in (getattr(method, "text", None) or "") for method in calls)
                    assert ("‹ Назад", "hub:main") in current_keyboard()
                    reject_rich = False

                    calls.clear()
                    await app.dp.feed_update(app.bot, callback(8866, "hub:owner:attention", u_owner))
                    pending_route = next(route for label, route in current_keyboard()
                                         if label.startswith("Заявки на выплату"))
                    assert pending_route.endswith("adm_payments:pending:0")
                    calls.clear()
                    await app.dp.feed_update(app.bot, callback(8867, pending_route, u_owner))
                    assert ("← Назад", "hub:owner:attention") in current_keyboard()
                    # Simulate a restart while the owner is inside a nested screen.
                    app._owner_screen_origins.clear()
                    calls.clear()
                    await app.dp.feed_update(app.bot, callback(8876, "adm_payments:pending:0", u_owner))
                    assert ("← Назад", "hub:owner:attention") in current_keyboard()
                    await app.dp.feed_update(app.bot, callback(8868, "hub:owner:offers", u_owner))

                    member = app._load_hub_worker(fresh.id)
                    await app.dp.feed_update(app.bot, callback(8869, f"adm_soft_profile:{member.id}:pg:0", u_owner))
                    assert any("Кабинет TikTok ещё не создан" in (getattr(method, "text", None) or "") for method in calls)
                    assert app._load_hub_worker(u_owner.id).last_section == "traffic"

                    # A notification stays in chat when used to open a working panel.
                    app.set_ui_state(member.id, {"chat_id": fresh.id, "last_message_id": 120})
                    from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup

                    for update_id, route, label in (
                        (8870, "history_ops:notice", "Открыть выплаты"),
                        (8871, "history_ops", "Открыть выплаты"),
                        (8872, "hub:main:notice", "Открыть Proxima Hub"),
                        (8873, "hub:main", "Открыть Proxima Hub"),
                    ):
                        request = callback(update_id, route, fresh)
                        notification = request.callback_query.message.model_copy(update={
                            "message_id": 91,
                            "reply_markup": InlineKeyboardMarkup(inline_keyboard=[
                                [InlineKeyboardButton(text=label, callback_data=route)],
                            ]),
                        })
                        request = request.model_copy(update={"callback_query":
                            request.callback_query.model_copy(update={"message": notification})
                        })
                        calls.clear()
                        await app.dp.feed_update(app.bot, request)
                        edits = [method.message_id for method in calls
                                 if method.__api_method__ == "editMessageText"]
                        assert edits == [120]
                        assert all(getattr(method, "message_id", None) != 91 for method in calls)

                    calls.clear()
                    await app.dp.feed_update(app.bot, callback(8874, "hub:owner:analytics", u_owner))
                    assert ("Аналитика TikTok", "hub:soft:analytics") in current_keyboard()
                    await app.dp.feed_update(app.bot, callback(8875, "hub:soft:analytics", u_owner))
                    assert app._load_hub_worker(u_owner.id).last_section == "soft"

                    # Follow the real Back button from TikTok analysis to its Hub parent.
                    soft_events = [json.loads(line) for line in tg_log.read_text(encoding="utf-8").splitlines()]
                    soft_analysis = next(entry["data"] for entry in reversed(soft_events)
                                         if entry["data"].get("chat_id") == u_owner.id
                                         and entry["data"].get("reply_markup"))
                    analytics_back = next(button for row in soft_analysis["reply_markup"]["inline_keyboard"]
                                          for button in row if button.get("callback_data", "").startswith("hb:"))
                    panel_id = app.get_ui_state(owner_id)["last_message_id"]
                    back_request = callback(8880, analytics_back["callback_data"], u_owner)
                    back_query = back_request.callback_query
                    back_query = back_query.model_copy(update={"message": back_query.message.model_copy(update={
                        "message_id": panel_id, "reply_markup": InlineKeyboardMarkup(inline_keyboard=[[analytics_back]]),
                    })})
                    calls.clear()
                    await app.dp.feed_update(app.bot, back_request.model_copy(update={"callback_query": back_query}))
                    assert ("Аналитика TikTok", "hub:soft:analytics") in current_keyboard()
                    assert app._load_hub_worker(u_owner.id).last_section == "traffic"

                    # A slow summary cannot overwrite a different screen opened in the meantime.
                    preparing = asyncio.Event()
                    release = asyncio.Event()
                    actions = []
                    real_action = app._dispatch_soft_action

                    async def slow_home(action, payload, **kwargs):
                        actions.append(action)
                        if action == "open_home":
                            kwargs["result"].update(message_id=88, workspace="main", refresh_pending=True)
                            return True, None
                        if action == "prepare_home_refresh":
                            preparing.set()
                            await release.wait()
                            return True, None
                        return await real_action(action, payload, **kwargs)

                    with patch.object(app, "_dispatch_soft_action", side_effect=slow_home):
                        await app.dp.feed_update(app.bot, callback(8881, "hub:soft", u_owner))
                        await asyncio.wait_for(preparing.wait(), timeout=2)
                        refresh_task = app._HUB_HOME_REFRESH[u_owner.id]
                        calls.clear()
                        await app.dp.feed_update(app.bot, callback(8882, "hub:back", u_owner))
                        release.set()
                        await asyncio.gather(refresh_task, return_exceptions=True)
                        assert "apply_home_refresh" not in actions
                        assert ("Аналитика TikTok", "hub:soft:analytics") in current_keyboard()

                    # The reply keyboard sends a new panel and leaves the previous one in chat.
                    app.set_ui_state(member.id, {"chat_id": fresh.id, "last_message_id": 120})
                    calls.clear()
                    with patch.object(app, "_main_menu_photo_file_id", return_value="tg-video:"):
                        await app.dp.feed_update(app.bot, private_text(8890, "🏠 Меню", fresh))
                    sends = [method for method in calls if method.__api_method__ == "sendRichMessage"]
                    assert len(sends) == 1 and "<h2>Proxima Hub</h2>" in sends[0].rich_message["html"]
                    assert "media" not in sends[0].rich_message
                    assert all(method.__api_method__ not in {"editMessageText", "editMessageMedia", "deleteMessage"}
                               for method in calls)
                    assert app.get_ui_state(member.id)["last_message_id"] == 90
                    assert (app.BTN_HUB_OFFERS, "hub:traffic") in current_keyboard()

                    calls.clear()
                    reject_rich = reject_video = True
                    with patch.object(app, "_main_menu_photo_file_id", return_value="tg-video:outdated_cover"):
                        await app.dp.feed_update(app.bot, private_text(8891, "🏠 Меню", fresh))
                    assert [method.__api_method__ for method in calls] == ["sendRichMessage", "sendVideo", "sendMessage"]
                    assert "Proxima Hub" in calls[-1].text and (app.BTN_HUB_OFFERS, "hub:traffic") in current_keyboard()
                    reject_rich = reject_video = False

                    calls.clear()
                    with patch.object(app, "_interface_image_photo_file_id", return_value=None):
                        await app.dp.feed_update(app.bot, private_text(8892, app.BTN_HUB_OFFERS, fresh))
                        assert [method.__api_method__ for method in calls] == ["sendRichMessage"]
                        assert app.BTN_HUB_OFFERS in calls[0].rich_message["html"]
                        assert "media" not in calls[0].rich_message
                        assert ("⌂ Главная", "hub:main") in current_keyboard()
                        calls.clear()
                        inline = callback(8893, "hub:traffic", fresh)
                        query = inline.callback_query
                        inline = inline.model_copy(update={"callback_query": query.model_copy(update={
                            "message": query.message.model_copy(update={"message_id": 90}),
                        })})
                        await app.dp.feed_update(app.bot, inline)
                        edits = [method.message_id for method in calls if method.__api_method__ == "editMessageText"]
                        assert edits == [90]

                    reader = app._load_hub_worker(u_5001.id)
                    app.set_ui_state(reader.id, {"chat_id": u_5001.id, "last_message_id": 190})
                    with patch.object(app, "_dispatch_soft_action", AsyncMock(wraps=real_action)) as reply_actions:
                        await app.dp.feed_update(app.bot, private_text(8894, app.BTN_HUB_TIKTOK, u_5001))
                        opened = [call for call in reply_actions.await_args_list if call.args[0] == "open_home"]
                        assert len(opened) == 1 and "message_id" not in opened[0].args[1]
                        assert app.get_ui_state(reader.id)["last_message_id"] != 190

                latest = {"traffic": 16, "soft": 16}

                def sample_notices(uid, page=0, *, offset=None, notice_id=None, through_id=None):
                    offset = offset or page * 8
                    end = min(latest["traffic"], through_id) if through_id is not None else latest["traffic"]
                    return [
                        {"id": index, "category": "offer_test", "status": "sent", "text": f"Оффер {index}",
                         "created_at": index * 20, "parse_mode": None}
                        for index in range(end - offset, max(end - offset - 9, 0), -1)
                    ]

                async def sample_soft(uid, *, offset=0, page=0, mark=False, notice_id=None, through_id=None):
                    end = min(latest["soft"], through_id) if through_id is not None else latest["soft"]
                    return {"notices": [
                        {"id": index, "category": "order_done", "status": "sent", "headline": f"Заказ {index}",
                         "created_at": index * 20 + 10, "seen_at": None}
                        for index in range(end - offset, max(end - offset - 9, 0), -1)
                    ]}

                def notice_page(markup):
                    return [(b.text, b.callback_data) for row in markup.inline_keyboard for b in row]

                reader = app._load_hub_worker(5001)
                with (patch.object(app, "_traffic_notices", side_effect=sample_notices),
                      patch.object(app, "_fetch_soft_notifications", AsyncMock(side_effect=sample_soft)) as soft_notices):
                    _, first_page = await app._hub_notice_view(reader, "all")
                    next_route = next(route for title, route in notice_page(first_page) if title == "Далее ›")
                    refresh_route = next(route for title, route in notice_page(first_page) if title == "↻ Обновить")
                    latest.update(traffic=18, soft=19)
                    _, second_page = await app._hub_notice_view(reader, next_route.removeprefix("hub:n:"))
                    previous_route = next(route for title, route in notice_page(second_page) if title == "‹ Назад")
                    _, previous_page = await app._hub_notice_view(reader, previous_route.removeprefix("hub:n:"))
                    def items(markup):
                        return [route for _, route in notice_page(markup) if "-item:" in route]
                    assert items(previous_page) == items(first_page)
                    assert set(items(first_page)).isdisjoint(items(second_page))
                    assert sorted(int(route.rsplit(":", 1)[1]) for route in items(second_page)) == [9, 9, 10, 10, 11, 11, 12, 12]
                    _, refreshed_page = await app._hub_notice_view(reader, refresh_route.removeprefix("hub:n:"))
                    assert "hub:n:soft-item:19" in items(refreshed_page)
                    assert "hub:n:traffic-item:18" in items(refreshed_page)
                    for source in ("traffic", "soft"):
                        _, initial = await app._hub_notice_view(reader, source + ":0")
                        next_tab_page = next(route for title, route in notice_page(initial) if title == "Далее ›")
                        latest[source] += 1
                        _, next_tab = await app._hub_notice_view(reader, next_tab_page.removeprefix("hub:n:"))
                        assert set(items(initial)).isdisjoint(items(next_tab))
                    soft_notices.reset_mock()
                    await app._hub_notice_view(reader, "read:traffic", return_route="hub:n:traffic:0")
                    soft_notices.assert_not_awaited()

                calls.clear()
                with patch.object(app.bot.session, "make_request", AsyncMock(side_effect=record_telegram)):
                    await app.dp.feed_update(app.bot, callback(8895, "hub:workspace", u_5001))
                workspace = next(method for method in calls if getattr(method, "rich_message", None))
                assert "Состояние трафика" in workspace.rich_message["html"]
                assert "TikTok" not in workspace.rich_message["html"] and "Прокси" not in workspace.rich_message["html"]
                assert ("↻ Обновить", "hub:workspace") in current_keyboard()

                async def press_workspace_panel(update_id, route):
                    trail = app._navigation.load(u_5001.id)
                    incoming = callback(update_id, route, u_5001)
                    query = incoming.callback_query
                    message = query.message.model_copy(update={"message_id": trail.message_id})
                    await app.dp.feed_update(app.bot, incoming.model_copy(update={
                        "callback_query": query.model_copy(update={"message": message}),
                    }))

                with patch.object(app.bot.session, "make_request", AsyncMock(side_effect=record_telegram)):
                    assert app._navigation.load(u_5001.id).current == "hub:workspace"
                    await press_workspace_panel(8896, "hub:workspace:transition:0")
                    transition_panel = app._navigation.load(u_5001.id)
                    assert transition_panel.current == "hub:workspace:transition:0"
                    assert transition_panel.previous[-1] == "hub:workspace"
                    calls.clear()
                    await press_workspace_panel(8897, "hub:back")
                    assert app._navigation.load(u_5001.id).current == "hub:workspace"
                    assert any("Состояние трафика" in method.rich_message["html"]
                               for method in calls if getattr(method, "rich_message", None))

                # A customer can send the survey before getting worker access.
                customer = User(id=77921, first_name="Customer <test>", username="traffic_customer", is_bot=False)
                customer_state = app.dp.fsm.get_context(bot=app.bot, chat_id=customer.id, user_id=customer.id)
                survey_updates = (
                    (8921, "/start buy_traffic"), (8922, "Проект <A>"), (8923, "500 в неделю"),
                    (8924, "Видео → канал"), (8925, "0"), (8926, "12,50"), (8927, "  "),
                    (8928, "Нужны заявки & согласуем сроки"),
                )
                calls.clear()
                with patch.object(app.bot.session, "make_request", AsyncMock(side_effect=record_telegram)):
                    for number, answer in survey_updates[:7]:
                        await app.dp.feed_update(app.bot, private_text(number, answer, customer))
                    assert (await customer_state.get_data())["inquiry_index"] == 4
                    assert any("обязательное" in (getattr(method, "text", None) or "") for method in calls)
                    await app.dp.feed_update(app.bot, private_text(*survey_updates[-1], customer))
                    assert await customer_state.get_state() == app.TrafficInquiry.preview.state
                    send = next(route for _, route in current_keyboard() if route.startswith("traffic_inquiry:send:"))
                    await app.dp.feed_update(app.bot, callback(8929, send, customer))
                    await app.dp.feed_update(app.bot, callback(8930, send, customer))
                    await asyncio.gather(*list(app._ADMIN_NOTIFICATION_BACKGROUND_TASKS))
                    assert await customer_state.get_state() is None
                    assert any("Заявка отправлена" in (getattr(method, "text", None) or "") for method in calls)
                with db.session() as s:
                    inquiries = s.scalars(select(db.AdminNotification).where(
                        db.AdminNotification.category.startswith(f"direct:traffic_inquiry:{customer.id}:"),
                    )).all()
                    assert len(inquiries) == 1 and inquiries[0].status == "sent" and inquiries[0].tg_id == u_owner.id
                    for value in ("@traffic_customer", "Customer &lt;test&gt;", str(customer.id), "Проект &lt;A&gt;",
                                  "500 в неделю", "Видео → канал", "12,5", "заявки &amp; согласуем сроки"):
                        assert value in inquiries[0].text, value
                    assert not s.scalar(select(db.Worker.is_approved).where(db.Worker.tg_id == customer.id))
                    assert not s.scalar(select(db.AdminNotification.id).where(
                        db.AdminNotification.category.startswith(f"worker_approval:{customer.id}:"),
                    ))

            asyncio.run(run())
        finally:
            if soft_proc is not None and soft_proc.poll() is None:
                soft_proc.terminate()
                try:
                    soft_proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    soft_proc.kill()
            try:
                db.engine.dispose()
                asyncio.run(db.async_engine.dispose())
            except Exception:
                pass

    print("OK: Cross-process Hub verification passed (routing, payout, broadcast, inbox, replay, downtime & restart)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
