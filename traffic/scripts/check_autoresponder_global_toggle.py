"""Global owner toggle disabling autoresponder everywhere for traffers except owner."""

# ruff: noqa: E402 -- isolated fixture configuration precedes app imports.
from __future__ import annotations

import asyncio
import os
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import check_autoresponder_regressions as fixture
from aiogram import Bot
from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.base import StorageKey
from aiogram.methods import AnswerCallbackQuery, EditMessageText, SendMessage
from aiogram.types import Update
from sqlalchemy import select
from autoresponder_models import (
    ReplyJob,
    ReplyLinkAutomation,
    ReplyNotice,
    ReplyPairing,
    ReplyProfile,
)
from autoresponder_presentation import worker_home
from autoresponder_service import (
    GLOBAL_DISABLED_TEXT,
    HELPER_GLOBAL_DISABLED_TEXT,
    Automation,
    now,
    traffer_autoresponder_feature_enabled,
    traffers_autoresponder_enabled,
)
from autoresponder_ui import ReplyInput, helper_text

db, app, repo = fixture.db, fixture.fixture.app, fixture.repo


def panel_callbacks(call):
    markup = getattr(call, "reply_markup", None)
    if not markup:
        return set()
    return {
        button.callback_data
        for row in markup.inline_keyboard
        for button in row
        if button.callback_data
    }


def panel_text(call):
    if getattr(call, "rich_message", None):
        return call.rich_message.get("html") or ""
    return getattr(call, "text", None) or getattr(call, "caption", None) or ""


def last_panel(api):
    return next(
        call
        for call in reversed(api.calls)
        if getattr(call, "reply_markup", None) is not None
    )


async def send_text_update(bot, user_id, text, serial=900):
    update = Update.model_validate(
        dict(
            update_id=serial,
            message=dict(
                message_id=serial,
                date=int(now().timestamp()),
                chat=dict(id=user_id, type="private"),
                from_user=dict(id=user_id, is_bot=False, first_name=f"U{user_id}"),
                text=text,
            ),
        ),
        context={"bot": bot},
    )
    await app.dp.feed_update(bot, update)


async def checks():
    api = fixture.fixture.API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    old_app_bot = app.bot
    app.bot = bot
    engine = Automation(repo)
    engine.pacer.wait = fixture.no_wait
    engine.notice_pacer.wait = fixture.no_wait
    serial = 910

    def next_serial():
        nonlocal serial
        serial += 1
        return serial

    with db.session() as s, s.begin():
        s.add(db.Worker(tg_id=61002, display_name="Traffer Two", is_approved=True))
        # Connected helper account might even have an unapproved Worker row.
        s.add(db.Worker(tg_id=62001, display_name="Helper", is_approved=False))

    traffer_conn = fixture.bind(api, 61001, 62001, "traffer-global-toggle")
    owner_conn = fixture.bind(api, 999, 62999, "owner-global-toggle")
    while stale_notice := repo.claim(ReplyNotice):
        repo.notice_result(stale_notice["id"], "sent")
    repo.change(999, "reply_text", "Привет от владельца")
    repo.change(999, "button_url", "https://t.me/owner_example")
    repo.change(999, "enabled", True)

    with db.session() as s, s.begin():
        traffer = s.scalar(select(db.Worker).where(db.Worker.tg_id == 61001))
        s.add(
            ReplyJob(
                id="job-global-toggle-1",
                worker_id=traffer.id,
                account_id=62001,
                connection_id=traffer_conn.id,
                peer_id=77001,
                incoming_id=1,
                revision=repo.snapshot(61001)["revision"],
                settings='{"reply_text":"x","button_url":"https://example.com","button_text":"b","use_button":true}',
                status="queued",
                due_at=now(),
                available_at=now(),
                created_at=now(),
            )
        )
        s.add(
            ReplyPairing(
                id="pair-global-toggle-1",
                token_hash="pair-global-toggle-hash",
                worker_id=traffer.id,
                revision=1,
                owner_approved=True,
                status="waiting",
                expires_at=now(),
            )
        )
        s.add(
            ReplyLinkAutomation(
                worker_id=traffer.id,
                enabled=True,
                version=1,
                status="ready",
                updated_at=now(),
            )
        )
        s.add(
            ReplyNotice(
                id="notice-global-toggle-1",
                chat_id=61001,
                text="Тестовое уведомление автоответчика",
                callback="ar:home",
                status="queued",
                available_at=now(),
            )
        )

    # 1. Verify "6th method" copy is completely removed.
    first_visit_text, _ = worker_home({**repo.snapshot(61002), "active_account_id": None})
    for forbidden in ("шестого", "6 способа", "4430969931"):
        assert forbidden not in helper_text().lower()
        assert forbidden not in first_visit_text.lower()

    # 2. Before disabling, traffer sees profile/help buttons and helper sees helper_text.
    assert traffers_autoresponder_enabled() is True
    await fixture.feed(bot, 61001, "profile")
    assert "ar:home" in panel_callbacks(last_panel(api))
    await fixture.feed(bot, 61001, "hub:help")
    assert "ar:help" in panel_callbacks(last_panel(api))
    await send_text_update(bot, 62001, "привет", serial=next_serial())
    assert "Как подключить автоответчик" in api.calls[-1].text

    # 3. Non-owner cannot use global toggle; owner can toggle via adm_settings.
    await fixture.feed(bot, 61001, "adm_settings:autoresponder_traffers_set:0")
    assert traffers_autoresponder_enabled() is True
    assert isinstance(api.calls[-1], AnswerCallbackQuery)
    assert "Нет доступа" in (api.calls[-1].text or "")

    await fixture.feed(bot, 999, "adm_settings")
    assert "adm_settings:autoresponder_traffers_confirm:0" in panel_callbacks(last_panel(api))
    await fixture.feed(bot, 999, "adm_settings:autoresponder_traffers_confirm:0")
    assert "adm_settings:autoresponder_traffers_set:0" in panel_callbacks(last_panel(api))
    await fixture.feed(bot, 999, "adm_settings:autoresponder_traffers_set:0")

    # 4. Disabled state checks: backend stopped & hidden, owner kept active.
    assert traffers_autoresponder_enabled() is False
    assert traffer_autoresponder_feature_enabled(61001) is False
    assert traffer_autoresponder_feature_enabled(61002) is False
    assert traffer_autoresponder_feature_enabled(999) is True

    with db.session() as s:
        traffer = s.scalar(select(db.Worker).where(db.Worker.tg_id == 61001))
        owner_w = s.scalar(select(db.Worker).where(db.Worker.tg_id == 999))
        p_traffer = s.get(ReplyProfile, traffer.id)
        p_owner = s.get(ReplyProfile, owner_w.id)
        assert p_traffer.enabled is False
        assert p_traffer.active_account_id == 62001  # binding retained so helper is recognized
        assert s.get(ReplyJob, "job-global-toggle-1").status == "cancelled"
        assert s.get(ReplyPairing, "pair-global-toggle-1").status == "cancelled"
        assert s.get(ReplyLinkAutomation, traffer.id).enabled is False
        assert s.get(ReplyNotice, "notice-global-toggle-1").status == "cancelled"
        assert p_owner.enabled is True

    # Profile & Help completely hide autoresponder for traffers.
    await fixture.feed(bot, 61001, "profile")
    assert "ar:home" not in panel_callbacks(last_panel(api))
    assert "Автоответчик" not in panel_text(last_panel(api))
    await fixture.feed(bot, 61001, "hub:help")
    assert "ar:help" not in panel_callbacks(last_panel(api))
    assert "Автоответчик" not in str(last_panel(api).reply_markup)
    await fixture.feed(bot, 61001, "help:start")
    assert "ar:help" not in panel_callbacks(last_panel(api))

    # Direct autoresponder routes & stats are blocked for traffers.
    for route in ("ar:home", "ar:help", "ar:guide", "ar:rules", "ar:settings", "ar:toggle", "ars:all:0:0"):
        await fixture.feed(bot, 61001, route)
        assert isinstance(api.calls[-1], AnswerCallbackQuery)
        assert GLOBAL_DISABLED_TEXT in (api.calls[-1].text or "")

    # Stale ReplyInput state clears without sending ar:home button.
    fsm = FSMContext(app.dp.storage, StorageKey(bot_id=bot.id, chat_id=61001, user_id=61001))
    await fsm.set_state(ReplyInput.value)
    await fsm.set_data({"ar_field": "reply_text"})
    await send_text_update(bot, 61001, "Новый текст", serial=next_serial())
    assert await fsm.get_state() is None
    assert GLOBAL_DISABLED_TEXT in api.calls[-1].text
    assert getattr(api.calls[-1], "reply_markup", None) is None

    # Stale queued ar:home notice is suppressed if picked up.
    with db.session() as s, s.begin():
        s.add(
            ReplyNotice(
                id="notice-global-toggle-2",
                chat_id=61001,
                text="Запоздалое уведомление",
                callback="ar:home",
                status="queued",
                available_at=now(),
            )
        )
    queued_notice = repo.claim(ReplyNotice)
    assert queued_notice and queued_notice["id"] == "notice-global-toggle-2"
    sent_before = len(api.calls)
    await engine.process_notice(bot, queued_notice)
    assert len(api.calls) == sent_before
    with db.session() as s:
        assert s.get(ReplyNotice, "notice-global-toggle-2").status == "cancelled"

    # Idempotent repeated disable returns changed=False
    second_disable = repo.set_traffers_autoresponder_enabled(999, False)
    assert second_disable["changed"] is False and second_disable["stopped_profiles"] == 0

    # Connected autoresponder helper of traffer gets exact block message on message, pairing link and callback.
    await send_text_update(bot, 62001, "/start", serial=next_serial())
    assert api.calls[-1].text == HELPER_GLOBAL_DISABLED_TEXT
    await send_text_update(bot, 62001, "/start ar_invalidpairingtoken", serial=next_serial())
    assert api.calls[-1].text == HELPER_GLOBAL_DISABLED_TEXT
    await send_text_update(bot, 62001, "как дела?", serial=next_serial())
    assert api.calls[-1].text == HELPER_GLOBAL_DISABLED_TEXT
    await fixture.feed(bot, 62001, "menu")
    assert isinstance(api.calls[-1], AnswerCallbackQuery)
    assert api.calls[-1].text == HELPER_GLOBAL_DISABLED_TEXT

    # Owner worker card and access card reflect global disable cleanly.
    with db.session() as s:
        traffer_id = s.scalar(select(db.Worker.id).where(db.Worker.tg_id == 61001))
    await fixture.feed(bot, 999, f"adm_w:{traffer_id}")
    assert "отключён для трафферов" in panel_text(last_panel(api))
    await fixture.feed(bot, 999, f"adm_wr:{traffer_id}")
    assert "отключён глобально" in panel_text(last_panel(api))

    # Meanwhile owner retains full personal autoresponder, control center, help & helper account!
    await fixture.feed(bot, 999, "hub:help")
    assert "ar:help" in panel_callbacks(last_panel(api))
    await fixture.feed(bot, 999, "ar:home")
    assert "Автоответчик" in panel_text(last_panel(api))
    assert "ar:settings" in panel_callbacks(last_panel(api))
    await fixture.feed(bot, 999, "ara:home")
    assert "отключён" in panel_text(last_panel(api)).lower()
    await send_text_update(bot, 62999, "/start", serial=next_serial())
    assert "Как подключить автоответчик" in api.calls[-1].text

    # Incoming lead to traffer's connection creates no job; incoming lead to owner's connection does!
    fixture.capture(traffer_conn.id, 77901)
    fixture.capture(owner_conn.id, 77902)
    await fixture.apply_all(bot, engine)
    with db.session() as s:
        jobs = s.scalars(select(ReplyJob).where(ReplyJob.status == "queued")).all()
        assert [j.peer_id for j in jobs] == [77902], [j.peer_id for j in jobs]

    # 5. Re-enabling from ara:help restores UI while keeping traffer paused manually.
    await fixture.feed(bot, 999, "ara:help")
    assert "ara:traffers_set:1" in panel_callbacks(last_panel(api))
    await fixture.feed(bot, 999, "ara:traffers_set:1")
    assert traffers_autoresponder_enabled() is True
    assert repo.snapshot(61001)["enabled"] is False
    assert repo.snapshot(61001)["active_account_id"] == 62001
    await fixture.feed(bot, 61001, "profile")
    assert "ar:home" in panel_callbacks(last_panel(api))
    await send_text_update(bot, 62001, "проверка", serial=next_serial())
    assert "Как подключить автоответчик" in api.calls[-1].text

    await old_app_bot.session.close()
    app.bot = old_app_bot
    await bot.session.close()
    print(
        "AUTORESPONDER_GLOBAL_TOGGLE_OK: disabled for traffers, helpers blocked, owner unaffected",
        flush=True,
    )


if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

    async def run():
        try:
            await checks()
        finally:
            await db.async_engine.dispose()

    try:
        db.ensure_schema()
        asyncio.run(run())
    finally:
        db.engine.dispose()
        fixture.fixture.scratch.cleanup()
