"""Offline check for the team group's all-time /top command."""
from __future__ import annotations

import asyncio
import os
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
scratch = tempfile.TemporaryDirectory(prefix="statbot_group_top_")
os.environ["DATABASE_URL"] = "sqlite:///" + (Path(scratch.name) / "check.db").as_posix()
os.environ["APP_ENV"] = "development"
os.environ["ADMIN_IDS"] = "123"
os.environ.setdefault("BOT_TOKEN", "123456:TESTTOKEN")

import db  # noqa: E402
import group_guard  # noqa: E402
import group_top  # noqa: E402


class FakeMessage:
    def __init__(self, chat_id: int, chat_type: str = "supergroup"):
        self.chat = SimpleNamespace(id=chat_id, type=chat_type)
        self.sent = []

    async def answer(self, text: str, **kwargs):
        self.sent.append((text, kwargs))


async def checks():
    db.ensure_schema()
    chat_id = -100321
    with db.session() as s, s.begin():
        s.add(db.TeamGroupConfig(id=1, chat_id=chat_id, title="Команда", enabled=True,
                                 updated_at=datetime.now(timezone.utc)))
        s.add_all([
            db.Offer(title="Текущий", channel_id=-100501, price_uah=100,
                     description="", is_open=True),
            db.Offer(title="Завершённый", channel_id=-100502, price_uah=100,
                     description="", is_open=False),
        ])
        s.flush()
        offers = s.query(db.Offer).order_by(db.Offer.id).all()
        workers = []
        for index in range(1, 23):
            worker = db.Worker(tg_id=10000 + index,
                               display_name="Первый <тест>" if index == 1 else f"Траффер {index}",
                               is_approved=True, is_blocked=False)
            s.add(worker)
            workers.append(worker)
        blocked = db.Worker(tg_id=20000, display_name="Заблокированный",
                            is_approved=True, is_blocked=True)
        owner = db.Worker(tg_id=123, display_name="Владелец",
                          is_approved=True, is_blocked=False)
        s.add_all([blocked, owner])
        s.flush()
        for index, worker in enumerate(workers, start=1):
            for number in range(index):
                s.add(db.Lead(offer_id=offers[0].id, worker_id=worker.id,
                              user_tg_id=worker.tg_id * 1000 + number,
                              invited_by_link="https://t.me/+test"))
        for worker in (blocked, owner):
            for number in range(60):
                s.add(db.Lead(offer_id=offers[0].id, worker_id=worker.id,
                              user_tg_id=worker.tg_id * 1000 + number,
                              invited_by_link="https://t.me/+test"))
        # A final snapshot replaces any remaining live rows for this pair.
        final = db.OfferWorkerFinal(offer_id=offers[1].id,
                                    worker_id=workers[0].id, raw_leads=50,
                                    snapshot_complete=True)
        s.add(final)
        s.flush()
        s.add(db.OfferWorkerLinkLeadOverride(
            offer_id=offers[1].id, worker_id=workers[0].id,
            link_key="test", source_snapshot_hash="test", final_snapshot_id=final.id,
            final_snapshot_created_at=datetime.now(timezone.utc),
            baseline_count=50, baseline_amount_cents=5000,
            accepted_count=45, updated_by_admin_id=123,
        ))

    message = FakeMessage(chat_id)
    await group_top.team_top(message)
    assert not message.sent, "A disabled public top must stay silent"
    db.set_setting("project_top_enabled", "1")
    await group_top.team_top(message)
    assert len(message.sent) == 1
    text, kwargs = message.sent[0]
    assert kwargs["parse_mode"] == "HTML"
    assert text.count("\n") < 30 and text.count("Траффер ") == 19
    assert "🥇 Первый &lt;тест&gt;" in text
    assert "🥈 " in text and "🥉 " in text and "\n4. " in text
    assert "Траффер 22" in text and "Траффер 3" not in text
    assert "Заблокированный" not in text and "Владелец" not in text
    assert "45 заявок" not in text and "50 заявок" not in text

    await group_top.team_top(FakeMessage(-100999))
    await group_top.team_top(FakeMessage(chat_id, "private"))
    db.set_setting("project_top_enabled", "0")
    await group_top.team_top(message)
    assert len(message.sent) == 1, "Disabling must take effect even with a cached ranking"
    with db.session() as s, s.begin():
        s.get(db.TeamGroupConfig, 1).enabled = False
    db.set_setting("project_top_enabled", "1")
    group_guard._invalidate_config_cache()
    await group_top.team_top(message)
    assert len(message.sent) == 1


try:
    asyncio.run(checks())
    print("OK: team group all-time top")
finally:
    db.engine.dispose()
    asyncio.run(db.async_engine.dispose())
    scratch.cleanup()
