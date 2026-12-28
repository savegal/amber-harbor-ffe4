"""Offline dispatcher, configuration, visitor and link-isolation checks."""
import asyncio
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
scratch = TemporaryDirectory(ignore_cleanup_errors=True)
os.environ.update(PROXIMA_DISABLE_DOTENV="true", DATABASE_URL=f"sqlite:///{scratch.name}/platform.db",
                  APP_ENV="development", BOT_TOKEN="123456:TESTTOKEN", ADMIN_IDS="9000")

from aiogram.types import Update
from sqlalchemy import select

import app
import db
import platform_access as access
import platform_ui as ui
import funnel_hub_ui as hub
from funnel_dialog import admin_action, admin_prompt, due_reminders, viewer_action
from funnel_delivery import _claim_outbox, update_outbox_result
from funnel_models import Funnel, FunnelViewer, FunnelTemplate, FunnelExposure
from funnel_runner import desired_bots
from funnel_service import cohort_metrics, save_identity, route, default_config, settings
from offer_tool_links import active_slots, channel_routes, transition_offer

OWNER = SimpleNamespace(id=9000)
USER = 9101
BOT = 777001
URL = "https://t.me/+private_external"


def update(scope, op, value):
    with db.session() as s:
        rev = access.load(s)["rev"]
    return ui.modify(OWNER, scope, op, str(value), rev, commit=True)


def routes(markup):
    result = [b.callback_data for row in markup.inline_keyboard for b in row if b.callback_data]
    assert all(len(key.encode()) <= 64 for key in result)
    return result


def seed():
    db.ensure_schema()
    with db.session() as s, s.begin():
        workers = [db.Worker(tg_id=i, display_name=f"Worker {i}", is_approved=True, soft_access=True)
                   for i in (9000, USER, USER + 1)]
        offer = db.Offer(title="Закрытая команда", description="", channel_id=-12345, is_open=True,
                         start_at=datetime.now(timezone.utc))
        s.add_all([*workers, offer])
        s.flush()
        return workers[1].id, workers[2].id, offer.id


async def check_ui():
    serial = 1
    responses = []

    async def panel(bot, worker, text, markup, **kwargs):
        assert worker.tg_id in {USER, OWNER.id}
        responses.append((str(text), routes(markup)))

    async def api(bot, method, timeout=None):
        responses.append((getattr(method, "text", "") or "", routes(method.reply_markup)
                          if hasattr(getattr(method, "reply_markup", None), "inline_keyboard") else []))
        return True

    async def event(uid, *, data=None, text=None):
        nonlocal serial
        serial += 1
        actor = {"id": uid, "is_bot": False, "first_name": "Worker"}
        msg = {"message_id": serial, "chat": {"type": "private", "id": uid},
               "from": actor, "date": 1, "text": text or "Panel"}
        body = {"message": msg} if data is None else {"callback_query": {
            "id": str(serial), "chat_instance": str(uid), "from": actor, "message": msg, "data": data}}
        responses.clear()
        await app.dp.feed_update(app.bot, Update.model_validate({"update_id": serial, **body}))
        assert responses, (data, text)
        return responses[-1]

    with (patch.object(app, "edit_panel", panel), patch.object(hub, "edit_panel", panel),
          patch.object(ui, "edit_panel", panel), patch.object(app.bot.session, "make_request", api),
          patch.object(app, "_leave_hub_soft", AsyncMock()), patch.object(app, "_get_bot_username", AsyncMock(return_value="hub_bot")),
          patch.object(app, "_main_menu_photo_file_id", return_value=None)):
        _, keys = await event(9000, data="pa:view:all")
        target = next(k for k in keys if ":preset:funnel:" in k)
        _, keys = await event(9000, data=target)
        apply = keys[0]
        assert access.for_user(USER) == access.DEFAULT
        await event(USER, data=apply)
        assert access.for_user(USER) == access.DEFAULT
        await event(9000, data=apply)
        assert access.for_user(USER).mode == access.PRESETS["funnel"][1]
        with db.session() as s, s.begin():
            wid = s.scalar(select(db.Worker.id).where(db.Worker.tg_id == USER))
            notice = app._queue_worker_notification_id_tx(s, wid, app.APPROVED, category="access_approved")
        with patch.object(app.bot, "send_message", AsyncMock()) as send:
            assert await app._deliver_worker_notification(notice, reply_markup=app.kb_bottom_main_menu(show_soft=True))
            assert [b.text for row in send.await_args.kwargs["reply_markup"].keyboard for b in row] == ["⌂ Главная"]
            assert "Офферы" not in send.await_args.args[1]
        text, _ = await event(9000, data=apply)
        assert "изменились" in text
        text, keys = await event(USER, text="/start stats")
        assert "fb:home" in keys and "hub:traffic" not in keys and "hub:soft" not in keys, (text, keys)
        _, keys = await event(USER, text="/start buy_traffic")
        assert "fb:home" in keys and "traffic_inquiry:start" not in keys
        await event(USER, data="fb:token")
        text, keys = await event(USER, text="⌂ Главная")
        assert "fb:home" in keys, (text, keys)
        for route in ("hb:offers", "offer_take:1", "hub:soft", "wc:r:abc", "hub:links", "ar:home",
                      "transition:bind", "my_stats", "hub:workspace", "fb:target:1:b:777001"):
            text, _ = await event(USER, data=route)
            assert access.DENIED in text, (route, text)
        text, keys = await event(USER, data="profile")
        assert "Профиль" in text and "hub:funds" not in keys
        assert save_identity(USER, BOT, "test_external", "encrypted", 0) is None
        assert save_identity(USER, BOT + 1, "second", "encrypted", 0, add=True)
        _, keys = await event(USER, data="fb:home")
        assert f"fb:own:b:{BOT}" in keys and "fb:add" not in keys and not any("offers" in k for k in keys), keys
        await event(USER, data=f"fb:own:b:{BOT}")
        text, _ = await event(USER, text="http://invalid.example.org")
        assert "HTTPS" in text
        _, keys = await event(USER, text=URL)
        confirm = keys[0]
        assert confirm.startswith("fb:external:")
        await event(USER, data=confirm)
        text, _ = await event(USER, data=confirm)
        assert "устарело" in text
        assert URL in hub.worker_card(USER, "home")[1]
        update("all", "preset", "offers")
        _, keys = await event(USER, data="hub:main")
        assert "hub:traffic" in keys and "fb:home" not in keys and "hub:soft" not in keys
        for route in ("fb:home", "transition:menu:traffic", "hub:workspace", "wc:home", "ar:home"):
            assert access.DENIED in (await event(USER, data=route))[0]
        update("all", "preset", "soft")
        with patch.object(app, "_soft_section_enabled", return_value=True):
            _, keys = await event(USER, data="hub:main")
            assert "hub:soft" in keys and "hub:traffic" not in keys and "fb:home" not in keys, keys
            assert access.DENIED in (await event(USER, data="offers"))[0]
        update("all", "preset", "funnel")
        assert URL in hub.worker_card(USER, "home")[1]
        print("PASS: actual owner and worker dispatcher, stale controls, restricted routes and URL confirmation")
        _, keys = await event(OWNER.id, data="pa:groups:all")
        await event(OWNER.id, data=next(k for k in keys if ":create:" in k))
        _, keys = await event(OWNER.id, text="Проект A")
        await event(OWNER.id, data=keys[0])
        assert access.groups() == {"1": "Проект A"}
        state = app.dp.fsm.get_context(bot=app.bot, chat_id=OWNER.id, user_id=OWNER.id)
        await state.set_state(app.CreateOffer.preview)
        await state.set_data({"offer_preview_id": "a" * 16, "channel": -202020, "title": "Запуск проекта",
                              "billing_basis": "join_request", "worker_price": "10", "customer_price": "11",
                              "creation_mode": "immediate"})
        text, keys = await event(OWNER.id, data="adm_offer_group:" + "a" * 16 + ":list:0")
        assert any(k.endswith(":set:1") for k in keys), (text, keys)
        text, keys = await event(OWNER.id, data=next(k for k in keys if k.endswith(":set:1")))
        assert "Проект A" in text
        with (patch.object(app, "_validate_offer_channel_id_for_creation", AsyncMock(return_value=(True, -202020, "Канал"))),
              patch.object(app, "_schedule_worker_notification_delivery")):
            await event(OWNER.id, data=next(k for k in keys if k.startswith("adm_offer_confirm_create:")))
        with db.session() as s:
            new_id = s.scalar(select(db.Offer.id).where(db.Offer.channel_id == -202020))
            assert new_id and access.load(s)["groups"]["1"]["offers"] == [new_id]
            assert not access.for_user(USER).accepts(new_id)
        print("PASS: owner group creation, audience preview and actual private offer creation")


def check_external(wid):
    assert BOT in desired_bots()
    assert not hub.mutate_worker(USER, "target:1")
    assert not admin_prompt(BOT, 1, USER, ["broadcast"])
    assert "отключены" in admin_action(BOT, 1, USER, ["broadcast_menu"]).text
    assert "отключена" in admin_action(BOT, 1, USER, ["preview", "success"]).text
    assert "Проверка займет" not in admin_action(BOT, 1, USER, ["preview", "final"]).text
    with db.session() as s, s.begin():
        f = s.get(Funnel, wid)
        assert route(s, f) == (None, None) and not active_slots(s, wid)[0]
        cfg = settings(f)
        cfg["gate"] = "offer"
        cfg["stages"] = [{"text": "Далее", "photos": 0, "phrases": []}]
        f.config = cfg
        rev = f.config_version
    admin_action(BOT, 1, USER, ["save_template"], expected=rev)
    with db.session() as s:
        assert access.DESTINATION not in s.get(FunnelTemplate, wid).config
    guest = 303
    screen = viewer_action(BOT, 1, guest, 1, "start", outbox=True)
    assert URL in screen.text and screen.invitation is None and routes(screen.markup) == ["fv:next:0"]
    with db.session() as s:
        assert cohort_metrics(s, wid, [BOT], 7)[BOT].shown == 0
    update_outbox_result(screen.outbox_id, status="retry")
    with db.session() as s, s.begin():
        from funnel_models import FunnelOutbox
        s.get(FunnelOutbox, screen.outbox_id).retry_at = datetime.now(timezone.utc) - timedelta(seconds=2)
    retried = _claim_outbox(BOT, 1)
    assert URL in retried[-1].text and retried[-1].markup.inline_keyboard[0][0].url == URL
    update_outbox_result(screen.outbox_id, status="sent")
    assert viewer_action(BOT, 1, guest, 2, "verify:1").alert
    with db.session() as s, s.begin():
        row = s.get(FunnelViewer, (BOT, guest, False))
        assert row.offer_id is None and row.assigned_link_id is None
        row.reminder_at = datetime.now(timezone.utc) - timedelta(seconds=1)
    assert due_reminders(BOT, 1)[0][1] is None
    assert routes(viewer_action(BOT, 1, guest, 3, "next:0").markup) == ["fv:done:0:3"]
    last = viewer_action(BOT, 1, guest, 4, "done:0:3")
    assert "Проверка" not in last.text and "добавит" not in last.text
    assert not routes(last.markup) and last.markup.inline_keyboard[0][0].url == URL
    with db.session() as s:
        data = cohort_metrics(s, wid, [BOT], 7)[BOT]
        assert data.starts == data.entered == data.finished == data.shown == 1 and data.confirmed == 0
        assert not s.scalar(select(FunnelExposure))
        assert s.get(FunnelViewer, (BOT, guest, False)).reminder_at is None
    expected = hub.personal_target(USER, BOT)
    assert hub.personal_target(USER, BOT, expected=expected, url=URL + "2") == "saved"
    assert not hub.personal_target(USER, BOT, expected=expected, url=URL + "3")
    assert URL + "2" in viewer_action(BOT, 1, 304, 1, "start").text
    assert viewer_action(BOT, 1, guest, 5, "start").markup.inline_keyboard[0][0].url == URL
    with db.session() as s:
        rev = s.get(Funnel, wid).config_version
    admin_action(BOT, 1, USER, ["reset"], expected=rev)
    with db.session() as s:
        assert s.get(Funnel, wid).config == {**default_config(), access.DESTINATION: URL + "2"}
    print("PASS: external delivery retry, reminders, completion, exposures, frozen URL and templates")


def check_scopes(wid, other_id, oid):
    group = update("all", "create", "Команда")
    update(group, "members", USER)
    update(group, "offer", oid)
    update("all", "preset", "full")
    assert access.for_user(USER).allowed == {oid}
    assert access.for_user(USER).mode.links and not access.for_user(USER).mode.offers
    assert not access.for_user(USER + 1).accepts(oid)
    assert save_identity(USER + 1, BOT + 1, "other_bot", "encrypted", 0) is None
    assert not hub.mutate_worker(USER + 1, f"target:{oid}")
    assert "Закрытая команда" not in hub.worker_card(USER + 1, "offers")[1]
    with db.session() as s:
        assert route(s, s.get(Funnel, other_id)) == (None, None)
    assert hub.mutate_worker(USER, f"target:{oid}")
    with db.session() as s:
        f = s.get(Funnel, wid)
        assert access.DESTINATION not in f.config and route(s, f)[0].id == oid
    update(f"u{wid}", "preset", "soft")
    assert BOT not in desired_bots() and BOT + 1 in desired_bots()
    assert admin_action(BOT, 1, USER, ["home"]).alert
    update(f"u{wid}", "reset", 0)
    assert BOT in desired_bots()
    update(group, "limit", "2")
    assert save_identity(USER, BOT + 2, "new_bot", "encrypted", 0, add=True) is None
    update(group, "limit", "1")
    assert BOT + 2 in desired_bots()
    assert save_identity(USER, BOT + 3, "no_more", "encrypted", 0, add=True)
    for scope in ("all", group, f"u{wid}"):
        for page in ("view", "options", "limit"):
            routes(ui.view(scope, page)[1])
    for page in ("offers", "people"):
        routes(ui.view(group, page)[1])
    assert access.for_user(9000) == access.DEFAULT
    print("PASS: team isolation, private offers, no fallback, overrides, limits and owner access")
    check_offer_launch(group, wid, other_id, oid)


def check_offer_launch(group, wid, other_id, oid):
    update(group, "preset", "full")
    with db.session() as s, s.begin():
        private = db.Offer(title="Новый", channel_id=-6020, is_open=True, description="")
        public = db.Offer(title="Общий", channel_id=-6021, is_open=True, description="")
        s.add_all([private, public])
        s.flush()
        before = access.load(s)["rev"]
        assert not access.bind_new_offer(s, "999", private.id)
        assert access.bind_new_offer(s, group[1:], private.id)
        assert access.load(s)["rev"] == before + 1
        assert not access.policy(s, other_id).accepts(private.id)
        assert not access.policy(s, wid).accepts(public.id)
        for current, allowed, denied in ((private, wid, other_id), (public, other_id, wid)):
            result = app._prepare_offer_activation_tx(s, current, None)
            audience = set(s.scalars(select(db.WorkerNotification.worker_id).where(
                db.WorkerNotification.id.in_(result["notification_ids"]))))
            assert allowed in audience and denied not in audience, audience
        for key in ("offer_take", "project_top:offer", "offer_open", "link_req_submit", "offer_newlink"):
            assert not access.callback_allowed(f"{key}:{oid}", access.policy(s, other_id))
        channel = SimpleNamespace(worker_id=other_id, id=331, version=1,
                                  current_offer_id=oid, current_source_url="", snapshot_json="{}")
        assert transition_offer(s, channel).id == public.id
        assert channel_routes(s, [channel])[channel.id][0].id == public.id
    update(group, "toggle", "own")
    try:
        update(group, "toggle", "links")
    except ValueError:
        pass
    else:
        raise AssertionError("A funnel needs at least one link source")
    assert access.for_user(USER).mode.links
    print("PASS: atomic private launch, scoped notifications, transition fallback and invalid settings")


if __name__ == "__main__":
    try:
        if os.name == "nt" and db.engine.dialect.name == "postgresql":
            asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
        worker, other, offer = seed()
        asyncio.run(check_ui())
        check_external(worker)
        check_scopes(worker, other, offer)
    finally:
        db.engine.dispose()
        scratch.cleanup()

