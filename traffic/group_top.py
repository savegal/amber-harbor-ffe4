"""Public all-time application ranking for the configured team group."""
from __future__ import annotations

import asyncio
import html
import logging
import time
from collections import defaultdict

from aiogram import Router
from aiogram.filters import Command
from aiogram.types import Message
from sqlalchemy import select

from config import CFG
from db import Worker, get_setting, session
from group_guard import get_config
from stats_service import get_effective_leads_by_pair
from utils import get_worker_display_name

router = Router(name="team_group_top")
_TOP_SETTING_KEY = "project_top_enabled"
_CACHE_SECONDS = 30.0
_CACHE_LOCK = asyncio.Lock()
_CACHE_UNTIL = 0.0
_CACHE_TEXT: str | None = None


def _top_enabled() -> bool:
    value = str(get_setting(_TOP_SETTING_KEY, "0") or "").strip().lower()
    return value in {"1", "true", "yes", "on"}


def _ranking_text() -> str:
    """Rank effective application totals; final snapshots replace live rows."""
    with session() as s:
        totals: dict[int, int] = defaultdict(int)
        for (worker_id, _offer_id), count in get_effective_leads_by_pair(s).items():
            if count > 0:
                totals[int(worker_id)] += int(count)
        if not totals:
            return "✦ <b>Топ трафферов за всё время</b>\n\nПока нет учтённых заявок."

        owners = {int(user_id) for user_id in CFG.ADMIN_IDS}
        workers = s.scalars(select(Worker).where(
            Worker.id.in_(totals),
            Worker.is_approved.is_(True),
            Worker.is_blocked.is_(False),
        )).all()
        ranked = sorted(
            (worker for worker in workers if int(worker.tg_id) not in owners),
            key=lambda worker: (-totals[int(worker.id)], int(worker.id)),
        )[:20]

        lines = ["✦ <b>Топ трафферов за всё время</b>",
                 "Места по количеству учтённых заявок. Результаты скрыты.", ""]
        medals = {1: "🥇", 2: "🥈", 3: "🥉"}
        for place, worker in enumerate(ranked, start=1):
            name = get_worker_display_name(worker)[:80]
            lines.append(f"{medals.get(place, f'{place}.')} {html.escape(name)}")
        if not ranked:
            lines.append("Пока нет учтённых заявок от активных трафферов.")
        return "\n".join(lines)


async def _cached_ranking_text() -> str:
    global _CACHE_TEXT, _CACHE_UNTIL
    async with _CACHE_LOCK:
        if _CACHE_TEXT is not None and time.monotonic() < _CACHE_UNTIL:
            return _CACHE_TEXT
        text = await asyncio.to_thread(_ranking_text)
        _CACHE_TEXT, _CACHE_UNTIL = text, time.monotonic() + _CACHE_SECONDS
        return text


@router.message(Command("top"))
async def team_top(message: Message) -> None:
    """Answer only in the enabled team group while the public top is on."""
    chat_type = str(getattr(getattr(message.chat, "type", ""), "value", message.chat.type))
    if chat_type not in {"group", "supergroup"}:
        return
    try:
        config = await asyncio.to_thread(get_config)
        if not config or not config["enabled"] or int(config["chat_id"]) != int(message.chat.id):
            return
        if not await asyncio.to_thread(_top_enabled):
            return
        text = await _cached_ranking_text()
    except Exception:
        logging.exception("[team-group] Could not build all-time top")
        await message.answer("Не удалось обновить топ. Попробуйте немного позже.")
        return
    await message.answer(text, parse_mode="HTML")
