"""Mixed connected-account traffic and real attribution, disposable SQL/fake API.

Use AUTORESPONDER_TEST_DATABASE_URL for an empty throwaway PostgreSQL database.
The main bot is never started and no Telegram network request is allowed.
"""
# ruff: noqa: E402 -- fixture isolates credentials before importing application.
from __future__ import annotations

import argparse
import asyncio
from collections import Counter
from datetime import timedelta
import json
import logging
import os
from pathlib import Path
import sys
from time import perf_counter
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import check_autoresponder_regressions as fixture
from aiogram import Bot
from aiogram.methods import SendMessage
from aiogram.types import Message
from sqlalchemy import func, insert, select

import app
import db
from autoresponder_admin_store import STORE
from autoresponder_analytics import backfill
from autoresponder_models import ReplyContact, ReplyInbox, ReplyJob, ReplyOutgoing
from autoresponder_service import AUTOMATION, now, run_ingress_db

OWNER, CHANNEL = 999, -100990000001
ACCOUNTS = [(991000 + i, 992000 + i, f"load-{i}") for i in range(10)]


def distribution(values):
    ordered = sorted(values)
    if not ordered:
        return {"n": 0}
    return {"n": len(ordered), **{label: round(ordered[min(len(ordered) - 1,
        int((len(ordered) - 1) * q))] * 1000, 2)
        for label, q in [("p50_ms", .5), ("p95_ms", .95), ("max_ms", 1)]}}


class API(fixture.fixture.API):
    async def make_request(self, bot, method, timeout=None):
        if isinstance(method, SendMessage) and method.business_connection_id:
            await asyncio.sleep(.02)  # Simulated network; the real Pacer stays enabled.
        return await super().make_request(bot, method, timeout)


async def measure(args):
    logging.getLogger().setLevel(logging.WARNING)
    api = API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    app.bot = bot
    repo = AUTOMATION.repo
    with db.session() as s, s.begin():
        assert not s.scalar(select(func.count()).select_from(db.Worker)), "Requires an empty test DB"
        s.add(db.Worker(tg_id=OWNER, display_name="Load owner", is_approved=True))
        offer = db.Offer(title="Mixed load", description="", channel_id=CHANNEL,
                         price_uah=100, is_open=True, start_at=now() - timedelta(hours=1))
        s.add(offer)
        s.flush()
        offer_id = offer.id
    workers = {}
    for index, (actor, account, key) in enumerate(ACCOUNTS):
        fixture.bind(api, actor, account, key)
        repo.change(actor, "use_button", index % 2 == 0)
        repo.change(actor, "delay_seconds", 5)
        repo.change(actor, "button_url", f"https://t.me/+LOAD{index}")
        with db.session() as s, s.begin():
            worker = s.scalar(select(db.Worker).where(db.Worker.tg_id == actor))
            workers[index] = worker.id
            s.add(db.WorkerOfferLink(worker_id=worker.id, offer_id=offer_id,
                invite_link=f"https://t.me/+LOAD{index}", invite_code=f"LOAD{index}", link_name=key))

    # Existing history exercises the same indexes used by the active queues.
    stamp = now() - timedelta(days=2)
    with db.engine.begin() as c:
        for offset in range(0, args.history, 1000):
            data = list(range(offset, min(args.history, offset + 1000)))
            c.execute(insert(ReplyOutgoing), [dict(id=uuid4().hex,
                worker_id=workers[i % 10], account_id=ACCOUNTS[i % 10][1],
                peer_id=800000000 + i, connection_id=ACCOUNTS[i % 10][2],
                source="auto", status="sent", content="[]", created_at=stamp,
                available_at=stamp, finished_at=stamp, telegram_date=stamp,
                message_ids="[1]", attempts=1, error="") for i in data])
            c.execute(insert(ReplyInbox), [dict(id=f"old:{i}", payload="{}",
                status="done", available_at=stamp, attempts=0) for i in data])
            c.execute(insert(ReplyContact), [dict(account_id=ACCOUNTS[i % 10][1],
                peer_id=800000000 + i, incoming_at=stamp, name="Old contact") for i in data])

    expected, timings, errors = {}, {key: [] for key in
        ("ingress", "auto_capture", "lead_complete", "stats", "loop_lag")}, []
    received_at = {}
    stopping = asyncio.Event()
    lead_tasks = set()

    async def project(row):
        try:
            started = perf_counter()
            result = await asyncio.to_thread(app._process_lead_sync, CHANNEL,
                row["link_url"], row["invite_code"], row["user_id"], row["event_at"], "ru",
                raise_on_failure=True, ingest_event_id=row["id"], telegram_update_id=row["telegram_update_id"])
            await asyncio.to_thread(app._complete_lead_ingest_sync, row["id"], result[0])
            timings["lead_complete"].append(perf_counter() - received_at.get(row["id"], started))
        except Exception as exc:
            errors.append(repr(exc))

    async def consume():
        while not stopping.is_set():
            lead_tasks.difference_update({t for t in lead_tasks if t.done()})
            capacity = max(0, 12 - len(lead_tasks))
            if capacity:
                for row in await asyncio.to_thread(app._claim_lead_ingest_batch_sync, capacity):
                    lead_tasks.add(asyncio.create_task(project(row)))
            await asyncio.sleep(.02)

    def report_stats():
        with db.session() as s:
            return s.execute(select(db.Lead.worker_id, db.Lead.invited_by_link, func.count())
                .where(db.Lead.offer_id == offer_id).group_by(db.Lead.worker_id, db.Lead.invited_by_link)).all()

    async def probe():
        while not stopping.is_set():
            started = perf_counter()
            await asyncio.to_thread(report_stats)
            timings["stats"].append(perf_counter() - started)
            await asyncio.sleep(1)

    async def heartbeat():
        while not stopping.is_set():
            started = perf_counter()
            await asyncio.sleep(.05)
            timings["loop_lag"].append(max(0, perf_counter() - started - .05))

    def snapshot():
        with db.session() as s:
            return {"inbox": int(s.scalar(select(func.count()).select_from(ReplyInbox).where(
                ReplyInbox.status.in_(("queued", "processing")))) or 0),
                "reply_jobs": dict(s.execute(select(ReplyJob.status, func.count()).group_by(ReplyJob.status)).all()),
                "lead_events": dict(s.execute(select(db.LeadIngestEvent.status, func.count())
                    .group_by(db.LeadIngestEvent.status)).all())}

    tasks = [asyncio.create_task(consume()), asyncio.create_task(probe()), asyncio.create_task(heartbeat())]
    if args.mode == "mixed":
        # All normal background loops, real throttling, no actual Telegram.
        tasks.append(asyncio.create_task(AUTOMATION.run(bot)))
    input_seconds = perf_counter()
    total = round(args.seconds * args.rate)
    try:
        for i in range(total):
            await asyncio.sleep(max(0, input_seconds + i / args.rate - perf_counter()))
            index = i % 10
            peer = 700000000 + (i - 1 if i and i % 10 == 0 else i)
            link, code = f"https://t.me/+LOAD{index}", f"LOAD{index}"
            event_at = now()
            began = perf_counter()
            event_id, created = await asyncio.to_thread(app._enqueue_lead_ingest_once_sync,
                CHANNEL, link, code, peer, event_at, "ru", 3000000 + i)
            timings["ingress"].append(perf_counter() - began)
            assert created
            received_at[event_id] = began
            expected[peer] = (workers[index], link)
            if i % 10 == 0:
                duplicate, fresh = await asyncio.to_thread(app._enqueue_lead_ingest_once_sync,
                    CHANNEL, link, code, peer, event_at, "ru", 3000000 + i)
                assert duplicate == event_id and not fresh
            if args.mode == "mixed":
                actor, account, key = ACCOUNTS[index]
                auto_peer = 600000000 + i
                message = Message(message_id=i + 1, date=now(),
                    chat={"id": auto_peer, "type": "private"},
                    from_user={"id": auto_peer, "is_bot": False, "first_name": "Load lead"},
                    text="Hello", business_connection_id=key)
                began = perf_counter()
                assert await run_ingress_db(repo.capture, message, 4000000 + i)
                timings["auto_capture"].append(perf_counter() - began)
        await asyncio.sleep(max(0, input_seconds + args.seconds - perf_counter()))
        intake_elapsed = perf_counter() - input_seconds
        at_stop = await asyncio.to_thread(snapshot)
        print(f"INPUT_DONE mode={args.mode} {json.dumps(at_stop)}", flush=True)
        deadline = perf_counter() + args.drain
        while perf_counter() < deadline:
            state = await asyncio.to_thread(snapshot)
            lead_left = sum(v for k, v in state["lead_events"].items() if k != "done")
            reply_left = state["inbox"] + sum(v for k, v in state["reply_jobs"].items() if k != "sent")
            if not lead_left and (args.mode == "baseline" or not reply_left):
                break
            await asyncio.sleep(.25)
        final = await asyncio.to_thread(snapshot)
        with db.session() as s:
            actual = {r.user_tg_id: (r.worker_id, r.invited_by_link) for r in s.scalars(
                select(db.Lead).where(db.Lead.offer_id == offer_id))}
            assert actual == expected, "Lost, duplicated or incorrectly attributed applications"
            assert final["lead_events"] == {"done": total}, final
            expected_counts = Counter(expected.values())
            assert Counter({(wid, link): count for wid, link, count in report_stats()}) == expected_counts
        if args.mode == "mixed":
            assert final["inbox"] == 0 and final["reply_jobs"] == {"sent": total}, final
        result = {"mode": args.mode, "database": db.engine.dialect.name,
            "input_rate": args.rate, "input_seconds": round(intake_elapsed, 2),
            "actual_join_updates_per_second": round(total / intake_elapsed, 3),
            "incoming_people": total if args.mode == "mixed" else 0,
            "join_updates": total, "unique_leads": len(expected), "history_rows_per_table": args.history,
            "half_button_half_separate_url": True, "at_input_stop": at_stop, "final": final,
            "drain_seconds": round(perf_counter() - input_seconds - intake_elapsed, 2),
            "measurements": {k: distribution(v) for k, v in timings.items()},
            "errors": errors, "all_link_attribution_exact": True,
            "real_telegram": False, "vps": False}
        assert not errors, errors
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf8")
        print(json.dumps(result, ensure_ascii=False), flush=True)
    finally:
        stopping.set()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await asyncio.gather(*lead_tasks, return_exceptions=True)
        await bot.session.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=["baseline", "mixed"], required=True)
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--rate", type=int, default=5)
    parser.add_argument("--history", type=int, default=20000)
    parser.add_argument("--drain", type=int, default=180)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    assert 1 <= args.seconds <= 600 and 1 <= args.rate <= 20 and 0 <= args.history <= 100000
    db.ensure_schema()
    asyncio.run(measure(args))


if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    try:
        main()
    finally:
        db.engine.dispose()
        fixture.fixture.scratch.cleanup()
