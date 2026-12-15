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
SOFT_PYTHON = Path(os.environ.get("HUB_SOFT_PYTHON") or SOFT_ROOT / ".venv" / VENV_PYTHON).resolve()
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

                # Wait briefly so Soft async sends home cards & bottom keyboard to JSONL
                await asyncio.sleep(0.4)
                events = [json.loads(line) for line in tg_log.read_text(encoding="utf-8").splitlines() if line.strip()]
                assert any(e["method"] == "sendMessage" and e["data"].get("chat_id") == 5001 and "◆ Офферы" in json.dumps(e["data"], ensure_ascii=False) for e in events)
                assert any(e["method"] == "sendRichMessage" and e["data"].get("chat_id") == 5001 and "hub:traffic" in json.dumps(e["data"], ensure_ascii=False) for e in events)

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
                    assert (await asyncio.to_thread(app._load_hub_worker, 5001)).last_section == "soft"
                    assert any("◆ Офферы" in str(call.args[1]) for call in calls.await_args_list)
                    menu = upd_8801.message.model_copy(update={"text": "/menu", "message_id": 89})
                    await app.dp.feed_update(app.bot, Update(update_id=8802, message=menu))
                    assert (await asyncio.to_thread(app._load_hub_worker, 5001)).last_section == "soft"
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

                def callback(update_id, data):
                    return Update.model_validate({
                        "update_id": update_id,
                        "callback_query": {
                            "id": str(update_id), "chat_instance": "hub-test", "data": data,
                            "from": u_5001.model_dump(mode="json", exclude_none=True),
                            "message": upd_8801.message.model_dump(mode="json", by_alias=True, exclude_none=True),
                        },
                    })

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
                startup_bot = SimpleNamespace(me=AsyncMock(side_effect=[dropped, SimpleNamespace(username="testbot")]))
                with (
                    patch.object(app.dp, "start_polling", AsyncMock()) as polling,
                    patch.object(app, "_configure_main_bot_commands", AsyncMock()),
                ):
                    await app._run_main_bot_polling(startup_bot, app.dp, asyncio.Event())
                    assert startup_bot.me.await_count == 2
                    polling.assert_awaited_once()
                    assert polling.await_args.kwargs["handle_as_tasks"] is False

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

                with (
                    patch.object(app.bot.session, "make_request", AsyncMock(return_value=True)) as telegram,
                    patch.object(app, "edit_panel", AsyncMock()),
                    patch.object(app, "get_profile", return_value={}),
                    patch.object(app, "notify_admins", AsyncMock(return_value=1)),
                    patch.object(app, "_deliver_worker_notification", AsyncMock(return_value=True)),
                ):
                    await app.dp.feed_update(app.bot, callback(8804, "hub:traffic"))
                    assert (await asyncio.to_thread(app._load_hub_worker, 5001)).last_section == "traffic"
                    assert any("◆ TikTok" in str(entry.args[1]) for entry in telegram.await_args_list)
                    await app._start_payout_requisites_flow(worker, payout_state,
                        selected_offer_ids=[payout_offer], allow_adjustment_only=False, message=None)
                    await app.dp.feed_update(app.bot, callback(8805, "pyt_send"))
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
                assert c_down.answer.await_args.kwargs.get("show_alert") is True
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
                    assert s.get(db.Payment, payout_id).status == "pending"
                    assert len(list(s.scalars(select(db.Payment).where(db.Payment.worker_id == worker.id)))) == 1
                with sqlite3.connect(soft_db) as conn:
                    assert conn.execute("SELECT COUNT(*) FROM hub_seen_updates WHERE update_id IN (8810,8812,8813)").fetchone() == (3,)
                with patch.object(app.bot.session, "make_request", AsyncMock(return_value=True)):
                    await app.dp.feed_update(app.bot, callback(8811, "pay:check:px_hub_test"))
                await asyncio.sleep(0.25)
                assert soft_payment() == settled_payment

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

    print("OK: Cross-process Proxima Hub E2E verification passed (health, auth, concurrency, inbox, replay, downtime & restart)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
