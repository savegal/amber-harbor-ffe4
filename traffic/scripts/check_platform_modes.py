"""Offline dispatcher, configuration, visitor and link-isolation checks."""
import asyncio
from datetime import datetime, timedelta, timezone
import os
import re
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
from funnel_runner import desired_bots, reminder_link_current
from funnel_service import cohort_metrics, save_identity, route, default_config, settings
from offer_tool_links import active_slots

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


def check_upgrade():
    import json
    old = {"rev": 1, "members": {"42": "9"}, "groups": {"9": {
        "mode": {"offers": False, "soft": False}, "offers": [99], "token": "discard-me"}}}
    settings = access.decode(json.dumps(old))
    assert access.auto_mode(settings) == "off"
    assert access.auto_mode({"auto": "typo"}) == "off"
    with patch.dict(os.environ, PROXIMA_HUB_TRAFFIC_ONLY="1"):
        assert access.auto_mode({"auto": "full"}) == "off"
        assert "full" not in access.auto_choices()
    assert not {"groups", "members", "catalog"}.intersection(settings)
    assert "discard-me" not in json.dumps(settings)
    assert not access.resolve(settings, 42).mode.offers
    assert not access.resolve(settings, 43).can_open_offer(99)
    assert access.resolve(settings, 43).can_open_offer(100)
    _, extras = hub.personal_links("\n".join(f"@channel_{i}" for i in range(25)))
    assert len(extras) == 24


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
    connection_edits = []

    async def panel(bot, worker, text, markup, **kwargs):
        assert worker.tg_id in {USER, OWNER.id} or 9200 <= worker.tg_id < 9210
        responses.append((str(text), routes(markup)))

    async def api(bot, method, timeout=None):
        if method.__api_method__ == "sendMessage" and "Подключаем бота" in method.text:
            responses.append((method.text, []))
            return SimpleNamespace(message_id=88000)
        if method.__api_method__ == "editMessageText" and method.message_id == 88000:
            connection_edits.append(method)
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
        # Some handlers acknowledge the callback after rendering the keyboard.
        return next((item for item in reversed(responses) if item != ("", [])), responses[-1])

    with (patch.object(app, "edit_panel", panel), patch.object(hub, "edit_panel", panel),
          patch.object(ui, "edit_panel", panel), patch.object(app.bot.session, "make_request", api),
          patch.object(app, "_leave_hub_soft", AsyncMock()), patch.object(app, "_get_bot_username", AsyncMock(return_value="hub_bot")),
          patch.object(app, "_main_menu_photo_file_id", return_value=None),
          patch.object(app, "_fetch_soft_member_summary", AsyncMock(return_value=None))):
        _, keys = await event(9000, data="pa:view:all")
        target = next(k for k in keys if ":type:funnel:" in k)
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
        for cmd in ("/start stats", "/start buy_traffic", "/stats", "/offers", "/tiktok", "/admin", "/home", "/accounts@hub_bot"):
            assert access.DENIED in (await event(USER, text=cmd))[0], cmd
        text, keys = await event(USER, text="/start")
        assert "fb:home" in keys and "hub:traffic" not in keys and "hub:soft" not in keys
        assert "TikTok" not in text and "оффер" not in text.lower()
        await event(USER, data="fb:token")
        text, keys = await event(USER, text="⌂ Главная")
        assert "fb:home" in keys, (text, keys)
        for route in ("pa:view:all", "adm_workers", "hub:owner", "afb:home", "hb:offers", "offer_take:1", "hub:soft", "wc:r:abc", "hub:links", "ar:home",
                      "transition:bind", "my_stats", "hub:workspace", "fb:target:1:b:777001",
                      "fb:offers:0", "fb:links:1:b:777001", "fb:use:1:b:777001", "fb:breakdown:0",
                      "hub:notifications", "hub:n:traffic-item:1", "hub:n:soft-item:1",
                      "hub:resume_payout", "adm_wt:1:f:0:0:n", "hub:worker-type:9101",
                      "history_ops:notice", "transition:home", "notifier:mode"):
            text, _ = await event(USER, data=route)
            assert access.DENIED in text, (route, text)
        # Inline or channel queries have no private-chat permission context.
        for shape in ({"inline_message_id": "old_inline_message"}, {"message": {
            "message_id": 1, "date": 1, "chat": {"id": -100123456, "type": "channel", "title": "Test"},
            "text": "Old button"}}):
            responses.clear()
            await app.dp.feed_update(app.bot, Update.model_validate({
                "update_id": 990001, "callback_query": {
                    "id": "bad_context", "chat_instance": "bad_chat", "from": {
                        "id": USER, "is_bot": False, "first_name": "Worker"},
                    "data": "offer_take:1", **shape,
                }}))
            assert responses and access.DENIED in responses[-1][0]
        stale_form = app.dp.fsm.get_context(bot=app.bot, chat_id=USER, user_id=USER)
        await stale_form.set_state(app.LinkRequestFlow.note)
        assert access.DENIED in (await event(USER, text="Старая форма оффера"))[0]
        assert await stale_form.get_state() is None
        text, keys = await event(USER, data="profile")
        assert "Профиль" in text and "hub:funds" not in keys
        assert save_identity(USER, BOT, "test_external", "encrypted", 0) is None
        preview = admin_action(BOT, 1, USER, ["preview"])
        assert not {"fa:preview:success", "fa:preview:reminder"}.intersection(routes(preview.markup))
        intro = admin_action(BOT, 1, USER, ["preview", "intro"]).text
        assert "своя ссылка" in intro and "Подать заявку" not in intro
        assert access.for_user(USER).mode.limit == 2 and access.for_user(USER).mode.broadcast
        _, keys = await event(USER, data="fb:home")
        assert f"fb:own:b:{BOT}" in keys and "fb:add" in keys and not any("offers" in k for k in keys), keys
        await event(USER, data=f"fb:own:b:{BOT}")
        text, _ = await event(USER, text="http://invalid.example.org")
        assert "HTTPS" in text
        _, keys = await event(USER, text=URL + "\nМой канал | @channel_name | старт\nПомощь | t.me/support_bot | 1")
        confirm = keys[0]
        assert confirm.startswith("fb:external:")
        await event(USER, data=confirm)
        text, _ = await event(USER, data=confirm)
        assert "устарело" in text
        assert URL in hub.worker_card(USER, "home")[1]
        assert "Мой канал" in admin_action(BOT, 1, USER, ["preview", "intro"]).text
        # One existing worker can move between all three types without reapproval.
        _, keys = await event(OWNER.id, data="hub:owner:people")
        people_route = next(k for k in keys if k.endswith(":adm_workers"))
        text, keys = await event(OWNER.id, data=people_route)
        assert "Тип доступа" in text and f"adm_w:{wid}:pg:0" in keys, (text, keys)
        _, keys = await event(OWNER.id, data=f"adm_w:{wid}:pg:0")
        assert keys[0] == f"pa:view:u{wid}:pg:0"
        for profile in (f"adm_worker_profile:{wid}:pg:7", f"adm_worker_profile_by_tg:{USER}"):
            _, keys = await event(OWNER.id, data=profile)
            assert keys[0].startswith(f"pa:view:u{wid}"), keys
        assert access.DENIED in (await event(USER, data=f"hub:worker-type:{USER}"))[0]
        assert "нельзя" in (await event(OWNER.id, data=f"hub:worker-type:{OWNER.id}"))[0]
        assert "не зарегистрирован" in (await event(OWNER.id, data="hub:worker-type:9900000000"))[0]
        text, keys = await event(OWNER.id, data=f"hub:worker-type:{USER}")
        assert str(USER) in text and f"adm_soft_profile:{wid}" in keys, (text, keys)
        assert [k.split(":")[4] for k in keys if ":type:" in k] == ["full", "offers", "funnel"]
        _, soft_confirm = await event(OWNER.id, data=next(k for k in keys if ":type:funnel:" in k))
        assert soft_confirm[1] == f"pa:view:u{wid}:soft"
        _, soft_keys = await event(OWNER.id, data=soft_confirm[0])
        assert f"adm_soft_profile:{wid}" in soft_keys and access.for_user(USER).mode.limit == 2
        _, keys = await event(OWNER.id, data=f"adm_w:{wid}:pg:7")
        picker = f"pa:view:u{wid}:pg:7"
        assert keys[0] == picker, (keys, responses)
        _, keys = await event(OWNER.id, data=picker)
        with db.session() as s, s.begin():
            history_ids = []
            for category, content in (("soft_access:1:1", "Soft"), ("access_approved", "Доступ к TikTok"),
                                      ("daily:1", "Заказов TikTok в работе · 1"), ("payment_paid:1", "Выплата")):
                row = db.WorkerNotification(worker_id=wid, tg_id=USER, text=content, status="sent", category=category)
                s.add(row)
                s.flush()
                history_ids.append(row.id)
        for name in ("full", "offers", "funnel", "full", "funnel"):
            choices = [k for k in keys if ":type:" in k]
            assert [k.split(":")[4] for k in choices] == ["full", "offers", "funnel"], choices
            assert f"adm_w:{wid}:pg:7" in keys
            before = access.for_user(USER)
            target = next(k for k in choices if f":type:{name}:" in k)
            _, confirm_keys = await event(OWNER.id, data=target)
            assert confirm_keys[1] == picker and access.for_user(USER) == before
            confirm = confirm_keys[0]
            assert access.DENIED in (await event(USER, data=confirm))[0]
            assert access.for_user(USER) == before
            _, keys = await event(OWNER.id, data=confirm)
            mode = access.for_user(USER).mode
            assert mode == access.PRESETS[name][1] and mode.funnels and mode.own and mode.broadcast
            assert mode.limit == (2 if name == "funnel" else 0)
            assert mode.offers == mode.links == mode.replies == mode.transitions == (name != "funnel")
            assert mode.soft == (name == "full")
            assert access.for_user(USER + 1).mode == access.PRESETS["funnel"][1]
            assert "изменились" in (await event(OWNER.id, data=confirm))[0]
            with db.session() as s:
                w = s.get(db.Worker, wid)
                assert w.is_approved and w.soft_access == mode.soft
                assert s.get(Funnel, wid).config[access.DESTINATION] == URL
            for index, notice_id in enumerate(history_ids):
                visible = app._traffic_notices(USER, notice_id=notice_id)
                assert bool(visible) == (mode.soft or index == 3 and mode.offers), (name, visible)
            assert BOT in desired_bots()
            _, home = await event(USER, data="hub:main")
            assert ("hub:traffic" in home) == mode.offers, home
            assert ("hub:soft" in home) == mode.soft, home
            if mode.offers:
                _, tools = await event(USER, data="hub:traffic")
                assert {"fb:home", "my_stats", "hub:funds"} <= set(tools), tools
            else:
                assert "fb:home" in home
                assert access.DENIED in (await event(USER, data="hub:traffic"))[0]
            if not mode.soft:
                for route in ("wc:home", "pl:wallet", "hub:n:soft:0", "hub:soft", "help:tiktok"):
                    assert access.DENIED in (await event(USER, data=route))[0]
                assert access.DENIED in (await event(USER, text="/tiktok"))[0]
            if name == "offers":
                _, help_buttons = await event(USER, text="/help")
                assert "help:links" in help_buttons and "help:tiktok" not in help_buttons
        update(f"u{wid}", "reset", 0)
        assert URL in hub.worker_card(USER, "home")[1]
        print("PASS: actual owner and worker dispatcher, stale controls, restricted routes and URL confirmation")
        _, keys = await event(OWNER.id, data="pa:view:all")
        assert not any(k.startswith(("pa:groups", "pa:invite")) for k in keys)
        assert "Активность" in (await event(OWNER.id, data="pa:metrics:all"))[0]
        update("all", "preset", "full")
        for i, (slug, mode) in enumerate((("approve_funnel", "funnel"), ("approve", "offers"), ("approve_soft", "full"))):
            uid = USER + 10 + i
            with patch.object(app, "_schedule_admin_notification_delivery"):
                await event(uid, text="/start")
            with db.session() as s:
                pending = s.scalar(select(db.Worker).where(db.Worker.tg_id == uid))
                assert not pending.is_approved
                notice = s.scalar(select(db.AdminNotification.id).where(
                    db.AdminNotification.category == f"worker_approval:{uid}:0"))
            _, card_keys = await event(OWNER.id, data=f"adm_w:{pending.id}")
            assert card_keys[0] == f"pa:view:u{pending.id}"
            _, pending_keys = await event(OWNER.id, data=card_keys[0])
            assert pending_keys[:3] == [f"{action}:{uid}:e:p" for action in ("approve_soft", "approve", "approve_funnel")]
            for callback in ("fb:home", "offer_take:1", "pa:view:all"):
                result, _ = await event(uid, data=callback)
                assert access.DENIED in result, (uid, callback, result)
            with patch.object(app.bot, "send_message", AsyncMock()) as send, patch.object(app, "_soft_section_enabled", return_value=True):
                assert notice and await app._deliver_admin_notification(notice)
                buttons = routes(send.await_args.kwargs["reply_markup"])
                assert buttons == [f"{action}:{uid}:e:p" for action in ("approve_soft", "approve", "approve_funnel", "reject")]
            approve = f"{slug}:{uid}:e:p"
            await event(USER, data=approve)
            with db.session() as s:
                assert not s.get(db.Worker, pending.id).is_approved
            with (patch.object(app, "reset_panel", AsyncMock()) as first, patch.object(app, "_soft_section_enabled", return_value=True),
                  patch.object(app, "_safe_edit", AsyncMock())):
                await event(OWNER.id, data=approve)
                assert first.await_count == 1, responses
                initial = routes(first.await_args.args[4])
                assert "fb:home" in initial, initial
                assert ("hub:funds" in initial) == (mode != "funnel"), initial
                assert ("hub:soft" in initial) == (mode == "full"), initial
                await event(OWNER.id, data=f"approve_soft:{uid}:e:p")
                assert first.await_count == 1
            assert access.for_user(uid).mode == access.PRESETS[mode][1]
            with db.session() as s:
                w = s.get(db.Worker, pending.id)
                assert w.is_approved and w.soft_access == (mode == "full")
        update("all", "preset", "funnel")
        print("PASS: three explicit approval paths, correct first menu, stale approvals and owner-only controls")

        update("all", "preset", "full")
        with patch("hub_bridge.fetch_soft_owner_summary", AsyncMock(return_value=None)):
            _, keys = await event(OWNER.id, text="/admin")
            assert "pa:auto:all" in keys, keys
        assert "выкл." in ui.auto_button()
        with db.session() as s, s.begin():
            s.add_all([db.Worker(tg_id=9204, is_blocked=True, is_approved=False),
                       db.Worker(tg_id=9205, rejected_at=datetime.now(timezone.utc), is_approved=False)])
        with patch.object(app, "_schedule_admin_notification_delivery") as scheduled:
            await event(9206, text="/start")
            scheduled.assert_called_once()
        _, blocked = await event(OWNER.id, data="hub:worker-type:9204")
        assert not any(":type:" in k or k.startswith("approve") for k in blocked)
        assert "adm_approval_worker:9204:rejected:0" in blocked
        for i, slug in enumerate(("funnel", "offers", "full", "off")):
            uid = 9200 + i
            _, keys = await event(OWNER.id, data="pa:auto:all")
            target = next(key for key in keys if f":auto:{slug}:" in key)
            _, keys = await event(OWNER.id, data=target)
            confirm = keys[0]
            assert keys[1] == "pa:auto:all"
            await event(USER, data=confirm)
            with db.session() as s:
                assert access.auto_mode(access.load(s)) != slug
            if slug == "off":
                # A registration between preview and confirmation must not prevent closing.
                await event(9207, text="/start")
            await event(OWNER.id, data=confirm)
            assert "изменились" in (await event(OWNER.id, data=confirm))[0]
            with db.session() as s:
                assert access.auto_mode(access.load(s)) == slug
            with patch.object(app, "_schedule_admin_notification_delivery") as scheduled:
                text, menu = await event(uid, text="/start")
                scheduled.assert_called_once()
                if slug == "off":
                    assert text == app.PENDING
                scheduled_ids = scheduled.call_args.args[0]
            category = f"direct:worker_auto_admitted:{uid}"
            with db.session() as s:
                worker = s.scalar(select(db.Worker).where(db.Worker.tg_id == uid))
                assert worker and worker.is_approved == (slug != "off")
                assert bool(worker.approved_at) == worker.is_approved
                notices = s.scalars(select(db.AdminNotification).where(db.AdminNotification.category == category)).all()
                if slug == "off":
                    assert not notices
                    break
                assert worker.soft_access == (slug == "full")
                assert not s.scalar(select(db.AdminNotification.id).where(
                    db.AdminNotification.category.like(f"worker_approval:{uid}:%")))
                assert {n.tg_id for n in notices} == set(app.CFG.ADMIN_IDS)
                assert {n.id for n in notices} == set(scheduled_ids)
                assert all(access.PRESETS[slug][0] in n.text and str(uid) in n.text for n in notices)
                worker_id = worker.id
            with patch.object(app.bot, "send_message", AsyncMock()) as send:
                for notice_id in scheduled_ids:
                    assert await app._deliver_admin_notification(notice_id)
                    assert routes(send.await_args.kwargs["reply_markup"]) == [f"adm_w:{worker_id}"]
                assert send.await_count == len(scheduled_ids)
            with patch.object(app, "_schedule_admin_notification_delivery") as scheduled:
                await event(uid, text="/start")
                scheduled.assert_not_called()
            with db.session() as s:
                assert len(s.scalars(select(db.AdminNotification.id).where(
                    db.AdminNotification.category == category)).all()) == len(scheduled_ids)
            mode = access.for_user(uid).mode
            assert mode == access.PRESETS[slug][1]
            assert ("hub:traffic" in menu) == mode.offers and ("hub:soft" in menu) == mode.soft, (text, menu)
            if slug == "funnel":
                assert "fb:home" in menu and "TikTok" not in text and "оффер" not in text.lower()
                assert "fb:home" in (await event(9206, text="/start"))[1]
                with db.session() as s, s.begin():
                    notice = s.scalar(select(db.AdminNotification.id).where(
                        db.AdminNotification.category == "worker_approval:9206:0"))
                    entrants = [db.Worker(tg_id=uid) for uid in (9208, 9209)]
                    s.add_all(entrants)
                    revision = access.load(s)["rev"]
                with patch.object(app.bot, "send_message", AsyncMock()) as send:
                    assert notice and not await app._deliver_admin_notification(notice)
                    send.assert_not_called()
                # Concurrent starts must neither grant twice nor lose a different user's grant.
                results = await asyncio.gather(*(asyncio.to_thread(
                    access.auto_admit, w.id, w.tg_id, queue_notice=app._queue_auto_admission_notice_tx)
                    for w in entrants * 2))
                assert all(w.is_approved and rights.mode == mode for w, rights, _ in results)
                assert sum(bool(ids) for _, _, ids in results) == len(entrants)
                with db.session() as s:
                    assert access.load(s)["rev"] == revision + len(entrants)
                    assert all(access.policy(s, w.id).mode == mode for w in entrants)
                    for w in entrants:
                        notices = s.scalars(select(db.AdminNotification).where(
                            db.AdminNotification.category == f"direct:worker_auto_admitted:{w.tg_id}")).all()
                        assert {n.tg_id for n in notices} == set(app.CFG.ADMIN_IDS)
                        assert len(notices) == len(set(app.CFG.ADMIN_IDS))
                assert access.DENIED in (await event(uid, data="hub:traffic"))[0]
                assert access.DENIED in (await event(uid, text="/tiktok"))[0]
            assert "fb:home" in (await event(9200, text="/start"))[1]
            assert access.for_user(9200).mode == access.PRESETS["funnel"][1]
            with patch.object(app, "_schedule_admin_notification_delivery"):
                for refused in (9204, 9205):
                    await event(refused, text="/start")
                    with db.session() as s:
                        assert not s.scalar(select(db.Worker.is_approved).where(db.Worker.tg_id == refused))
                        assert not s.scalar(select(db.AdminNotification.id).where(
                            db.AdminNotification.category == f"direct:worker_auto_admitted:{refused}"))
        assert access.for_user(9200).mode == access.PRESETS["funnel"][1]
        update("all", "preset", "funnel")
        print("PASS: automatic entry, first menu, manual fallback, pending, stale and blocked starts")
        await check_funnel_launch(event, connection_edits)
        await check_worker_tools(event)


async def check_worker_tools(event):
    """Owner can inspect all current bindings, even if the worker is restricted."""
    from admin_worker_tools import callback, view
    from autoresponder_models import ReplyAccount, ReplyProfile
    from funnel_models import ExtraFunnel, FunnelBot
    from transition_cleanup import totals

    with db.session() as s, s.begin():
        a = db.Worker(tg_id=9750, display_name="<Test & worker>", is_approved=True, is_blocked=True)
        b = db.Worker(tg_id=9751, display_name="Another worker", is_approved=True)
        s.add_all([a, b])
        s.flush()
        wid, other = a.id, b.id
        transitions = [db.TransitionChannel(worker_id=wid, channel_id=-1009750000-i,
                                           channel_title=f"Test <{i}>", channel_username=f"test_transition_{i}",
                                           message_id=1, current_source_url=f"https://t.me/test_destination_{i}")
                       for i in range(9)]
        foreign = db.TransitionChannel(worker_id=other, channel_id=-1009751999, message_id=1)
        s.add_all([*transitions, foreign])
        cfg = default_config()
        cfg[access.DESTINATION] = "https://t.me/test_primary"
        cfg["_buttons"] = [{"label": "Другой канал", "url": "https://t.me/test_secondary", "where": "final"}]
        cfg["stages"][0]["phrases"] = [f"test phrase {i}" for i in range(15)]
        cfg["stages"][0]["text"] = "Тестовый этап " + "🧪" * 1570
        s.add_all([Funnel(worker_id=wid, bot_id=9750001, config=cfg),
                   Funnel(worker_id=other, bot_id=9751001, config=default_config())])
        s.flush()
        tid, foreign_tid = transitions[-1].id, foreign.id
        s.add(db.TransitionCleanup(transition_id=tid, channel_id=transitions[-1].channel_id, mode="scan", generation="test"))
        for i in range(8):
            bid = 9750001 + i
            if i:
                s.add(ExtraFunnel(worker_id=wid, bot_id=bid, config=default_config()))
            s.add(FunnelBot(bot_id=bid, worker_id=wid, username=f"test_bot_{i}",
                            ciphertext="NEVER_SHOW_TEST_SECRET", status="online"))
        s.add(FunnelBot(bot_id=9751999, worker_id=wid, username="archived_bot", status="archived"))
        s.add(FunnelBot(bot_id=9751001, worker_id=other, username="another_bot", status="online"))
        s.add(ReplyAccount(tg_id=9750999, worker_id=wid, username="test_reply"))
        s.flush()
        s.add(ReplyProfile(worker_id=wid, active_account_id=9750999, enabled=True,
                           reply_text="Тестовый автоответ", button_url="https://t.me/test_reply_link"))
    origin = "p100007"
    def key(kind, obj=0, pos=0):
        return callback(wid, kind, obj, pos, origin)
    def assert_screen(text, keys):
        assert "NEVER_SHOW_TEST_SECRET" not in text and len(text.encode("utf-16-le")) // 2 <= 4096
        assert f"adm_w:{wid}:pg:100007" in keys
    text, keys = await event(OWNER.id, data=f"adm_w:{wid}:pg:100007")
    assert keys[0] == f"pa:view:u{wid}:pg:100007" and key("t") in keys and key("f") in keys and key("r") in keys
    for kind, count in (("t", 9), ("f", 8)):
        text, keys = await event(OWNER.id, data=key(kind))
        assert str(count) in text and "доступ закрыт" in text and key(kind, pos=1) in keys
        assert_screen(text, keys)
        text, keys = await event(OWNER.id, data=key(kind, pos=1))
        assert "2/2" in text
        assert_screen(text, keys)
    text, keys = await event(OWNER.id, data=key("td", tid))
    assert "Premium-фильтр · наблюдение" in text and "test_destination_8" in text and key("t", pos=1) in keys
    assert_screen(text, keys)
    diag = f"adm_transition:{tid}:tools:{wid}:{origin}"
    assert diag in keys
    text, keys = await event(OWNER.id, data=diag)
    assert key("td", tid) in keys and f"adm_w:{wid}:pg:100007" in keys
    text, keys = await event(OWNER.id, data=key("fd", 9750001))
    assert "test_bot_0" in text and "test_primary" in text and "доступ траффера закрыт" in text
    assert "Подтверждено по офферу" not in text
    assert_screen(text, keys)
    text, keys = await event(OWNER.id, data=key("fu", 9750001, 1))
    assert "test_secondary" in text
    text, keys = await event(OWNER.id, data=key("fs", 9750001))
    assert "Тестовый этап" in text
    assert_screen(text, keys)
    text, keys = await event(OWNER.id, data=key("fc", 9750001, 2))
    assert "test phrase 14" in text and "test phrase 0" not in text
    text, keys = await event(OWNER.id, data=key("ft", 9750001, 1000))
    assert "Ссылка доступна по кнопке ниже" in text
    text, keys = await event(OWNER.id, data=key("r"))
    assert "test_reply" in text and "Тестовый автоответ" in text
    text, keys = await event(OWNER.id, data=key("rt", pos=1000))
    assert "test_reply_link" in text
    for invalid in (key("td", foreign_tid), key("fd", 9751001), key("fd", 9751999),
                    key("fd", 2**63), key("fs", 9750001, 999), key("r", 1), "adm_wt:bad"):
        assert view(OWNER.id, invalid) is None
    for kind in ("t", "f", "r", "rt"):
        assert view(USER, key(kind)) is None
        assert access.DENIED in (await event(USER, data=key(kind)))[0]
    team = callback(wid, "f", origin="t12")
    assert f"adm_w:{wid}:team:12" in routes(view(OWNER.id, team).markup)
    with db.session() as s:
        assert s.get(FunnelBot, 9750001).ciphertext == "NEVER_SHOW_TEST_SECRET"
        assert s.get(db.TransitionCleanup, tid).mode == "scan"
        assert s.get(ReplyProfile, wid).enabled
    assert totals(tid, -1009750008) == (0, 0, 0, 0, 0)
    print("PASS: complete owner tool lists, pages, settings, read-only and ownership isolation")


async def check_funnel_launch(event, connection_edits):
    from funnel_models import FunnelBot, FunnelBroadcast, FunnelOutbox, worker_funnels
    from funnel_service import change_status

    uid, bot, other = 9200, 888001, 888002
    with db.session() as s:
        wid = s.scalar(select(db.Worker.id).where(db.Worker.tg_id == uid))

    async def click(keys, prefix):
        return await event(uid, data=next(k for k in keys if k.startswith(prefix)))

    async def links(*path, text=None):
        _, keys = await event(uid, data=f"fb:own:b:{bot}")
        for step in path:
            _, keys = await click(keys, "fb:link:" + step + ":")
        if text is not None:
            _, keys = await event(uid, text=text)
        assert keys[0].startswith("fb:external:"), keys
        await event(uid, data=keys[0])

    async def confirmation(target, op):
        if op == "erase":
            text, keys = await event(uid, data=f"fb:unlink:b:{target}")
            assert "безвозвратно" in text
        else:
            _, keys = await event(uid, data=f"fb:tpl:b:{target}")
            _, keys = await click(keys, f"fb:tpl:{op}:b:")
        assert keys[0].startswith(f"fb:confirm:{op}:")
        return keys[0]

    await event(uid, data="fb:token")
    with (patch.object(hub, "create_telegram_bot") as make_bot, patch.object(hub, "encrypt_token", return_value="encrypted")):
        candidate = make_bot.return_value.context.return_value.__aenter__.return_value
        candidate.get_me = AsyncMock(return_value=SimpleNamespace(id=bot, username="first_bot"))
        candidate.get_webhook_info = AsyncMock(return_value=SimpleNamespace(url="https://example.org"))
        await event(uid, text=f"{bot}:" + "C" * 35)
        assert "webhook" in connection_edits[-1].text and uid not in app._HUB_HOME_REFRESH
        candidate.get_webhook_info = AsyncMock(return_value=SimpleNamespace(url=""))
        text, keys = await event(uid, text=f"{bot}:" + "C" * 35)
    assert "Подключаем бота" in text and connection_edits[-1].text == text
    assert "Пришли сюда ссылку" in text, text
    task = app._HUB_HOME_REFRESH[uid]
    assert change_status(bot, 1, "online")
    await asyncio.wait_for(task, 5)
    ready = connection_edits[-1]
    assert ready.chat_id == uid and "✓ Бот подключён" in ready.text and "Добавь одну или несколько ссылок" in ready.text
    assert "Проверь весь шаблон" in ready.text and "Обязательно задай свои" in ready.text
    assert "этапы · 1, 2, 3" in ready.text and "с другого аккаунта" in ready.text
    assert "Запускай трафик только после" in ready.text
    urls = {b.url for row in ready.reply_markup.inline_keyboard for b in row}
    assert {f"https://t.me/first_bot?start=admin_{key}" for key in ("preview", "comments")} <= urls
    assert "оффер" not in ready.text.lower() and "Подключаем" not in ready.text and uid not in app._HUB_HOME_REFRESH
    assert routes(ready.reply_markup) == keys and "Пришли сюда ссылку" in ready.text
    assert len(connection_edits) == 3 and all("C" * 35 not in edit.text for edit in connection_edits)
    assert "Комментарии" in text and "Проверьте" not in text and keys[0] == f"fb:own:b:{bot}"
    assert hub.personal_url("t.me/") is None
    _, keys = await event(uid, text="@first_channel")
    await click(keys, "fb:external:")
    assert hub.personal_target(uid, bot, read=True)["url"] == "https://t.me/first_channel"
    # Navigating off the pending card must cancel its asynchronous edit.
    assert change_status(bot, 1, "starting")
    await event(uid, data=f"fb:home:b:{bot}")
    pending = app._HUB_HOME_REFRESH[uid]
    await event(uid, data=f"fb:tpl:b:{bot}")
    await asyncio.gather(pending, return_exceptions=True)
    assert pending.cancelled() and uid not in app._HUB_HOME_REFRESH
    assert change_status(bot, 1, "online")
    await check_connection_updates(uid, bot)
    await links("add", text="@more_links")
    await links("edit:0", "label", text="Чат")
    await links("edit:0", "where", "place:4")
    await links("edit:0", "address", text="t.me/chat_bot?start=go")
    _, keys = await event(uid, data=f"fb:own:b:{bot}")
    await click(keys, "fb:link:main:")
    assert "уже есть" in (await event(uid, text="t.me/chat_bot?start=go"))[0]
    assert "устарела" in (await click(keys, "fb:link:add:"))[0]
    stale = await confirmation(bot, "erase")
    await links("main", text=URL)
    assert "изменились" in (await event(uid, data=stale))[0]
    state = hub.personal_target(uid, bot, read=True)
    assert state["url"] == URL and state["extras"] == [
        {"label": "Чат", "url": "https://t.me/chat_bot?start=go", "where": "2"}]
    with db.session() as s:
        cfg = s.get(Funnel, wid).config
        assert cfg == {**default_config(), access.DESTINATION: URL, "_buttons": state["extras"]}
    guest = 551122
    start = viewer_action(bot, 1, guest, 1, "start")
    assert URL in start.text and "Получение бесплатного видео" in start.text
    with db.session() as s:
        assert s.get(FunnelViewer, (bot, guest, False)).reminder_kind == "start"
    step = viewer_action(bot, 1, guest, 2, "next:0")
    number = 2
    for index, stage in enumerate(default_config()["stages"]):
        assert stage["phrases"][0] in step.text and f"Этап {index + 1} из 3" in step.text
        if index == 1:
            assert step.markup.inline_keyboard[0][0].text == "Чат"
        for _ in range(stage["photos"]):
            number += 1
            step = viewer_action(bot, 1, guest, number, "photo", photo=str(number))
    assert number == 18 and "Все задания выполнены" in step.text and "автоматически" not in step.text
    assert step.markup.inline_keyboard[0][0].url == URL
    rev = check_personal_comments(uid, bot, state["revision"][1], guest + 100)
    assert "перенеси" in admin_action(bot, 1, uid, ["drop", "1"], expected=rev).text
    admin_action(bot, 1, uid, ["move", "1", "up"], expected=rev)
    assert hub.personal_target(uid, bot, read=True)["extras"][0]["where"] == "1"
    admin_action(bot, 1, uid, ["move", "0", "down"], expected=rev + 1)
    rev += 2
    assert "Сохранено" in admin_action(bot, 1, uid, ["intro"], expected=rev, value="Мой сценарий {offer_link}").text
    with db.session() as s, s.begin():
        f = s.get(Funnel, wid)
        f.config = {**f.config, "broadcast": "Черновик", "custom_url": "https://example.org"}
    stale_save = routes(admin_action(bot, 1, uid, ["template"]).markup)[0].split(":")
    await event(uid, data=await confirmation(bot, "save"))
    assert "изменился" in admin_action(bot, 1, uid, stale_save[1:-2], expected=int(stale_save[-1])).text
    assert save_identity(uid, other, "second_bot", "encrypted", 0, add=True) is None
    assert save_identity(uid, other + 1, "limit_bot", "encrypted", 0, add=True)
    with db.session() as s:
        saved = s.get(FunnelTemplate, wid).config
        assert saved == {**default_config(), "intro": "Мой сценарий {offer_link}"}
        assert worker_funnels(s, wid)[1].config == saved
    await event(uid, data=await confirmation(bot, "base"))
    with db.session() as s:
        cfg = s.get(Funnel, wid).config
        assert cfg["intro"] == default_config()["intro"] and cfg["_buttons"] == state["extras"]
        assert cfg[access.DESTINATION] == URL and cfg["broadcast"] == "Черновик"
    await event(uid, data=await confirmation(bot, "apply"))
    await links("edit:0", "drop")
    assert not hub.personal_target(uid, bot, read=True)["extras"]
    assert "Мой сценарий" in viewer_action(bot, 1, guest + 1, 1, "start", outbox=True).text
    with db.session() as s, s.begin():
        s.add(FunnelBroadcast(bot_id=bot, generation=1, started_at=datetime.now(timezone.utc), text="Test"))
    erase = await confirmation(bot, "erase")
    assert not hub.mutate_worker(USER, erase.removeprefix("fb:"))
    assert bot in desired_bots()
    await event(uid, data=erase)
    assert bot not in desired_bots() and other in desired_bots()
    with db.session() as s:
        assert not s.get(FunnelBot, bot) and not s.get(FunnelBroadcast, bot)
        assert not s.get(FunnelViewer, (bot, guest, False))
        assert not s.scalar(select(FunnelOutbox.id).where(FunnelOutbox.bot_id == bot))
        assert s.get(FunnelTemplate, wid).config == saved
        assert worker_funnels(s, wid)[1].config == saved
    assert save_identity(uid, bot, "first_bot", "fresh", 0, add=True) is None
    assert not change_status(bot, 1, "invalid")
    assert "изменились" in (await event(uid, data=erase))[0]
    assert desired_bots()[bot][0] > 1
    with db.session() as s:
        assert s.get(Funnel, wid).config == saved and len(worker_funnels(s, wid)) == 2
    await event(uid, data=await confirmation(other, "erase"))
    assert bot in desired_bots() and other not in desired_bots()
    await event(uid, data=await confirmation(bot, "forget"))
    await event(uid, data=await confirmation(bot, "erase"))
    assert save_identity(9208, bot, "first_bot", "new_owner", 0) is None
    assert not hub.mutate_worker(uid, erase.removeprefix("fb:"))
    assert not hub.personal_target(9208, bot, read=True)["url"]
    with db.session() as s:
        assert not s.get(FunnelTemplate, wid)
        assert s.get(Funnel, s.get(FunnelBot, bot).worker_id).config == default_config()
    print("PASS: auto-admitted worker, 16 screenshots, single link edits, templates, removal, stale actions and slot reuse")


def check_personal_comments(uid, bot, rev, guest):
    # Follow the actual versioned buttons, then run as a new non-owner with a separate snapshot.
    screen = admin_action(bot, 1, uid, ["comments"])
    for idx in range(3):
        prefix = f"fa:field:{idx}:phrases:"
        route = next(key for key in routes(screen.markup) if key.startswith(prefix))
        args = route.split(":")[1:-2]
        assert int(route.split(":")[-1]) == rev
        assert not admin_prompt(bot, 1, guest, args, expected=rev)
        prompt = admin_prompt(bot, 1, uid, args, expected=rev)[1]
        assert f"Этап {idx + 1}" in prompt.text and "Один вариант на строку" in prompt.text
        screen = admin_action(bot, 1, uid, args, expected=rev, value=f"Вариант {idx + 1}А\nВариант {idx + 1}Б")
        rev += 1
        assert "✓ Сохранено" in screen.text
        card = hub.worker_card(uid, f"home:b:{bot}")[1]
        if idx < 2:
            assert "Осталось настроить этапы · " + ", ".join(str(k) for k in range(idx + 2, 4)) in card
            assert "Для трафика" not in card
    assert "fa:preview" in routes(screen.markup)
    assert "Свои комментарии заданы" in card and "с другого аккаунта" in card
    assert "Осталось настроить" not in card and "Для трафика после проверки" in card
    menu = admin_action(bot, 1, uid, ["comments"])
    assert f"fa:field:1:phrases:add:v:{rev}" in routes(menu.markup)
    append = ["field", "1", "phrases", "add"]
    prompt = admin_prompt(bot, 1, uid, append, expected=rev)[1]
    assert "Новые строки дополнят" in prompt.text and f"fa:field:1:phrases:v:{rev}" in routes(prompt.markup)
    admin_action(bot, 1, uid, append, expected=rev, value="Ещё один вариант")
    rev += 1
    prompt = admin_prompt(bot, 1, uid, append[:-1], expected=rev)[1]
    assert all(p in prompt.text for p in ("Вариант 2А", "Вариант 2Б", "Ещё один вариант", "заменит весь список"))
    admin_action(bot, 1, uid, append[:-1], expected=rev, value="Вариант 2А\nВариант 2Б")
    rev += 1
    assert "Ещё один вариант" not in admin_prompt(bot, 1, uid, append, expected=rev)[1].text
    assert "уже изменились" in admin_action(bot, 1, uid, args, expected=rev-1, value="Устаревшее").text
    assert admin_action(bot, 1, guest, ["comments"]).alert
    start = viewer_action(bot, 1, guest, 1, "start")
    assert URL in start.text and "fv:next:0" in routes(start.markup)
    step = viewer_action(bot, 1, guest, 2, "next:0")
    seq = 2
    for idx, photos in enumerate((1, 10, 5), 1):
        assert f"Этап {idx} из 3" in step.text and "{comment}" not in step.text
        assert all((f"Вариант {k}{letter}" in step.text) == (k == idx) for k in (1, 2, 3) for letter in "АБ")
        assert all(stage["phrases"][0] not in step.text for stage in default_config()["stages"])
        if idx == 2:
            assert step.markup.inline_keyboard[0][0].url == "https://t.me/chat_bot?start=go"
        for _ in range(photos):
            seq += 1
            step = viewer_action(bot, 1, guest, seq, "photo", photo=f"fresh-{seq}")
    assert seq == 18 and "Все задания выполнены" in step.text and step.markup.inline_keyboard[0][0].url == URL
    with db.session() as s:
        assert s.get(FunnelViewer, (bot, guest, False)).finished_at
        assert not s.get(FunnelViewer, (bot, guest, True))
    admin_action(bot, 1, uid, ["reset"], expected=rev)
    assert "этапы · 1, 2, 3" in hub.worker_card(uid, f"home:b:{bot}")[1]
    print("PASS: three personal lists, isolated visitor, correct link buttons, 16 screenshots, finish and reset")
    return rev + 1


async def check_connection_updates(uid, bot):
    from funnel_service import change_status

    async def refresh(initial, final, *, stale=False):
        assert change_status(bot, 1, initial)
        card = hub._ConnectionCard(prompt_link=True)
        hub.worker_card(uid, f"home:b:{bot}", connection=card)
        if stale:
            card.generation -= 1
        assert change_status(bot, 1, final)
        client = SimpleNamespace(edit_message_text=AsyncMock())
        with patch.object(hub, "_CONNECTION_DELAYS", (0, 0)):
            await hub._refresh_connection(client, uid, 77, card, asyncio.Lock())
        if stale:
            client.edit_message_text.assert_not_awaited()
            return
        client.edit_message_text.assert_awaited_once()
        call = client.edit_message_text.await_args
        assert call.kwargs["chat_id"] == uid and call.kwargs["message_id"] == 77
        return call.args[0]

    client = SimpleNamespace(edit_message_text=AsyncMock(side_effect=[TimeoutError(), True]))
    await hub._edit_connection(client, uid, 77, "Проверка")
    assert [call.kwargs["message_id"] for call in client.edit_message_text.await_args_list] == [77, 77]
    assert "не подтверждено" in await refresh("starting", "starting")
    assert "занят другим сервисом" in await refresh("starting", "conflict")
    assert "сбой связи" in await refresh("starting", "network")
    assert "недействителен" in await refresh("starting", "invalid")
    await refresh("starting", "online", stale=True)
    ready = await refresh("network", "online")
    assert "Для проверки" in ready and "Для трафика" not in ready
    assert "first_channel" in ready and "Пришли сюда" not in ready
    print("PASS: same-message connection status, timeout, errors, recovery, stale generation and navigation")


def check_external(wid):
    assert BOT in desired_bots()
    assert not hub.mutate_worker(USER, "target:1")
    assert admin_prompt(BOT, 1, USER, ["broadcast"])
    update("all", "toggle", "broadcast")
    assert not admin_prompt(BOT, 1, USER, ["broadcast"])
    assert access.DENIED in admin_action(BOT, 1, USER, ["broadcast_menu"]).text
    update("all", "toggle", "broadcast")
    assert "отключена" in admin_action(BOT, 1, USER, ["preview", "success"]).text
    assert "Проверка займет" not in admin_action(BOT, 1, USER, ["preview", "final"]).text
    with db.session() as s, s.begin():
        f = s.get(Funnel, wid)
        assert route(s, f) == (None, None) and not active_slots(s, wid)[0]
        cfg = settings(f)
        cfg["gate"] = "offer"
        cfg["start_delay"] = 10
        cfg["stages"] = [{"text": "Далее", "photos": 0, "phrases": []}]
        f.config = cfg
        rev = f.config_version
    admin_action(BOT, 1, USER, ["save_template"], expected=rev)
    with db.session() as s:
        assert access.DESTINATION not in s.get(FunnelTemplate, wid).config
    guest = 303
    screen = viewer_action(BOT, 1, guest, 1, "start", outbox=True)
    assert "видео" not in screen.text and "подайте заявку" not in screen.text.lower()
    assert URL in screen.text and screen.invitation is None and routes(screen.markup) == ["fv:next:0"]
    assert screen.markup.inline_keyboard[1][0].url == "https://t.me/channel_name"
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
    assert reminder_link_current(BOT, 1, None, guest)
    update("all", "preset", "offers")
    assert reminder_link_current(BOT, 1, None, guest)
    update("all", "toggle", "funnels")
    assert not reminder_link_current(BOT, 1, None, guest)
    update("all", "preset", "funnel")
    stage = viewer_action(BOT, 1, guest, 3, "next:0")
    assert routes(stage.markup) == ["fv:done:0:3"]
    assert stage.markup.inline_keyboard[0][0].url == "https://t.me/support_bot"
    last = viewer_action(BOT, 1, guest, 4, "done:0:3")
    assert "Проверка" not in last.text and "добавит" not in last.text
    assert not routes(last.markup) and last.markup.inline_keyboard[0][0].url == URL
    with db.session() as s:
        data = cohort_metrics(s, wid, [BOT], 7)[BOT]
        assert data.starts == data.entered == data.finished == data.shown == data.external == 1 and data.confirmed == 0
        assert "Финал" in hub.owner_view("analytics:7:0")[0]
        assert "Заявки" not in hub.owner_view(f"worker:{wid}:{BOT}")[0]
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


def check_link_retries():
    from funnel_models import FunnelOutbox
    from traffic_link_policy import fallback_offer_url

    uid, bid, guest = USER + 20, BOT + 20, 312
    with db.session() as s, s.begin():
        worker = db.Worker(tg_id=uid, display_name="Retry", is_approved=True)
        offer = db.Offer(title="Перенос", channel_id=-128800, description="", is_open=True)
        s.add_all([worker, offer])
        s.flush()
        wid, oid = worker.id, offer.id
        links = [db.WorkerOfferLink(worker_id=wid, offer_id=oid, invite_link=f"https://t.me/+Rotate{i}",
                                   invite_code=f"Rotate{i}", link_name=f"Rotate{i}") for i in range(3)]
        s.add_all(links)
        s.flush()
        ids = [link.id for link in links]
    assert save_identity(uid, bid, "retry_bot", "encrypted", 0) is None
    for url in ("https://t.me/+Rotate0", "https://telegram.me/joinchat/Rotate0", "https://t.me/%2BRotate0/?single"):
        assert hub.personal_target(uid, bid, expected=hub.personal_target(uid, bid), url=url) == "offer"
    with db.session() as s, s.begin():
        funnel = s.get(Funnel, wid)
        funnel.config = {**default_config(), "offer_button": "Мой канал", "intro_button": "Мои задания",
                         "stages": [{"text": "Далее", "photos": 0, "phrases": []}]}
    assert hub.mutate_worker(uid, f"use:{ids[0]}")
    for index, kind in enumerate(("next", "resume")):
        if index:
            with db.session() as s, s.begin():
                viewer = s.get(FunnelViewer, (bid, guest, False))
                viewer.stage, viewer.switch_gate_pending = 0, True
        item = viewer_action(bid, 1, guest, index + 1, "start", outbox=True)
        assert item.invitation[0] == ids[index]
        update_outbox_result(item.outbox_id, status="retry")
        with db.session() as s, s.begin():
            s.get(FunnelOutbox, item.outbox_id).retry_at = None
            s.get(db.WorkerOfferLink, ids[index]).is_active = False
        assert hub.mutate_worker(uid, f"use:{ids[index + 1]}")
        rebuilt = _claim_outbox(bid, 1)[-1]
        button = rebuilt.markup.inline_keyboard[0][0]
        assert button.url == f"https://t.me/+Rotate{index + 1}" and button.text == "Мой канал"
        assert f"fv:{kind}:{ids[index + 1]}" in routes(rebuilt.markup)
        update_outbox_result(item.outbox_id, status="sent")
    with db.session() as s:
        assert fallback_offer_url(s, wid, "transition") == "https://t.me/+Rotate2"
    update("all", "preset", "funnel")
    with db.session() as s:
        assert not fallback_offer_url(s, wid, "transition", "https://t.me/+Rotate2")
        assert not reminder_link_current(bid, 1, ids[2], guest)
    print("PASS: rotated links, button labels, aliases and disabled fallback")


def check_metrics():
    from funnel_metrics import membership, activity, button_report, owner_summary, reachable
    from funnel_models import FunnelEvent
    from sqlalchemy import func

    now = datetime.now(timezone.utc)
    membership(BOT, 1, 303, 21, now, True)
    membership(BOT, 1, 303, 21, now, True)
    membership(BOT, 1, 303, 20, now, False)
    with db.session() as s:
        assert s.scalar(select(func.count()).select_from(FunnelEvent).where(FunnelEvent.kind == "block")) == 1
        assert not s.scalar(select(FunnelViewer.user_id).where(FunnelViewer.user_id == 303, reachable()))
        text, more = button_report(s, BOT, "all", 0)
        assert not more and "Мой канал" in text and URL in text
        assert URL not in button_report(s, BOT+1, "all", 0)[0]
        assert "Заблокировали · 1" in activity(s, BOT, "all")
        assert "Повторно открыли /start · 1" in activity(s, BOT, "all")
        assert "Завершили · 1" in activity(s, BOT, "all")
    membership(BOT, 1, 303, 22, now, False)
    for key in ("y", "1", "7", "30", "all"):
        panel = hub.worker_card(USER, f"activity:{key}:b:{BOT}")[1]
        assert "Заблокировали" in panel
        assert "Оффер" not in panel and "TikTok" not in panel
        assert "Заблокировали" in admin_action(BOT, 1, USER, ["activity", key]).text
    assert "Разблокировали · 1" in admin_action(BOT, 1, USER, ["activity", "all"]).text
    assert "Зарегистрировано" in owner_summary()
    assert "Недоступ" not in hub.worker_card(USER, "views:7:0")[1]
    print("PASS: per-bot deliveries, repeat starts, block/unblock, time ranges and owner summary")


def check_broadcast():
    from funnel_delivery import _claim_broadcast, _broadcast_result
    from funnel_metrics import membership

    membership(BOT, 1, 303, 23, datetime.now(timezone.utc), True)
    assert admin_prompt(BOT, 1, USER+1, ["broadcast"]) is None
    assert not hub.personal_target(USER+1, BOT)
    rev, _ = admin_prompt(BOT, 1, USER, ["broadcast"])
    admin_action(BOT, 1, USER, ["broadcast"], expected=rev, value="Новости {offer_link}")
    rev, _ = admin_prompt(BOT, 1, USER, ["broadcast"])
    assert "Получателей · 1" in admin_action(BOT, 1, USER, ["publish_confirm"], expected=rev).text
    admin_action(BOT, 1, USER, ["publish"], expected=rev)
    run, uid, screen, _ = _claim_broadcast(BOT, 1)
    assert uid == 304 and URL + "2" in screen.text
    _broadcast_result(BOT, 1, run, uid, status="sent")
    assert _claim_broadcast(BOT, 1) is None
    rev, _ = admin_prompt(BOT, 1, USER, ["broadcast"])
    admin_action(BOT, 1, USER, ["publish"], expected=rev)
    update("all", "toggle", "broadcast")
    assert _claim_broadcast(BOT, 1) is None
    update("all", "toggle", "broadcast")
    assert _claim_broadcast(BOT, 1) is None
    print("PASS: broadcast ownership, recipient filter, deduplication and revocation")


def check_scopes(wid, other_id, oid):
    key = f"u{wid}"
    assert save_identity(USER, BOT + 2, "new_bot", "encrypted", 0, add=True) is None
    assert save_identity(USER, BOT + 3, "no_more", "encrypted", 0, add=True)
    update(key, "limit", "1")
    assert BOT + 2 in desired_bots()
    try:
        update(key, "preset", "soft")
    except ValueError:
        pass
    else:
        raise AssertionError("Removed access type accepted")
    update(key, "reset", 0)
    update("all", "preset", "offers")
    update("all", "toggle", "funnels")
    assert BOT not in desired_bots() and admin_action(BOT, 1, USER, ["home"]).alert
    update("all", "preset", "funnel")
    assert BOT in desired_bots() and access.for_user(USER).mode.limit == 2
    with db.session() as s, s.begin():
        offer = s.get(db.Offer, oid)
        update_result = app._prepare_offer_activation_tx(s, offer, None)
        assert wid not in set(s.scalars(select(db.WorkerNotification.worker_id).where(
            db.WorkerNotification.id.in_(update_result["notification_ids"]))))
    update("all", "preset", "full")
    with db.session() as s, s.begin():
        stale = [app._queue_worker_notification_id_tx(s, wid, "hidden", category=name) for name in
                 ("offer_announcement:1", "offer_stopped:1", "link_limit_changed:2", "daily:1", "payment_paid:1",
                  "soft_access:1:1", "transition_access_lost:1", "lead_notifier_mode:all", "traffic_tools_status")]
    update(key, "preset", "funnel")
    async def retry():
        with patch.object(app.bot, "send_message", AsyncMock()) as send:
            for item in stale:
                assert item and not await app._deliver_worker_notification(item)
            send.assert_not_called()
    asyncio.run(retry())
    assert access.for_user(USER + 1).mode.offers and not access.for_user(USER).mode.offers
    assert not hub.mutate_worker(USER, f"target:{oid}:b:{BOT}")
    update(key, "sources", "both")
    assert hub.mutate_worker(USER, f"target:{oid}:b:{BOT}")
    update(key, "sources", "offers")
    rev, _ = admin_prompt(BOT, 1, USER, ["intro"])
    for bad in ("Чужой адрес https://example.org", "Телеграм @unknown_channel", "t.me/unknown_bot"):
        result = admin_action(BOT, 1, USER, ["intro"], expected=rev, value=bad)
        assert result.retry_input and access.DENIED in result.text
    with db.session() as s:
        from traffic_link_policy import funnel_allows
        w = s.get(db.Worker, wid)
        assert not funnel_allows(s, w, ("неизвестная https://example.org",))
        assert not funnel_allows(s, w, ("@someone",))
        assert not funnel_allows(s, w, ("https://t.me/test_external",))
        assert access.DESTINATION not in s.get(Funnel, wid).config
    update(key, "reset", 0)
    assert access.for_user(USER) == access.for_user(USER + 1)
    assert access.for_user(9000) == access.DEFAULT
    for scope in ("all", key):
        for page in ("view", "options", "limit", "sources"):
            routes(ui.view(scope, page)[1])
    print("PASS: limit, offers, strict link mode, private overrides and stale outbox")


async def check_notification_boundaries():
    """Real producers/delivery, including old records and mode changes."""
    from aiogram.exceptions import TelegramRetryAfter
    from aiogram.methods import SendMessage
    from funnel_models import FunnelBot
    from funnel_service import change_status
    from hub_notifications import traffic_notices
    from autoresponder_models import ReplyAccount, ReplyNotice, ReplyProfile
    from autoresponder_service import Automation, PAIRING_CONFIRMED_TEXT

    funnel_uid, earnings_uid, full_uid, blocked_uid, pending_uid, later_uid = range(9760, 9766)
    uids = (funnel_uid, earnings_uid, full_uid, blocked_uid, pending_uid, later_uid)
    with db.session() as s, s.begin():
        recipients = [db.Worker(tg_id=uid, is_approved=uid != pending_uid,
                                is_blocked=uid == blocked_uid, last_started_bot_username="notice_test_bot")
                      for uid in uids]
        s.add_all(recipients)
        s.flush()
        ids = [row.id for row in recipients]
        for row, slug in zip(recipients, ("funnel", "offers", "full", "funnel", "funnel", "full")):
            access.assign_on_approval(s, row, slug)
        fw, ew, sw, bw, pw, lw = ids
        offer = db.Offer(title="Test notification project", description="Test announcement",
                         channel_id=-1009760750, is_open=True, start_at=datetime.now(timezone.utc))
        s.add(offer)
        s.flush()
        oid = offer.id
        # Direct producer and durable queue must not target a funnel-only worker.
        activation = app._prepare_offer_activation_tx(s, offer, "notice_test_bot")
        audience_ids = set(s.scalars(select(db.WorkerNotification.worker_id).where(
            db.WorkerNotification.id.in_(activation["notification_ids"]))))
        assert fw not in audience_ids and bw not in audience_ids and pw not in audience_ids
        assert ew in audience_ids and sw in audience_ids and lw in audience_ids
        excluded = (
            f"offer_announcement:{oid}", f"offer_stopped:{oid}", f"offer_payment_state:{oid}",
            "payment_paid:1", "lead_limit_changed:1", "link_limit_changed:1", "invite_link_revoked:1",
            "daily:2026-12-29", "traffic_tools_status", "soft_delivery_failed:1", "hub_home_fallback",
            "soft_access:1:0", "transition_ready:1:1", "transition_access_lost:1:1",
            "transition_select_offer:1:1", "reply_link_changed:1", "autoresponder_disabled:1",
            "lead_notifier_mode:every", "notifier_bot_changed:1", "teamlead_access:1:1",
            "funnel_link_required:22", f"funnel_offer_changed:{oid}:22:1",
            "funnel_unknown:22", "access_unknown", "system", "broadcast_retry:9000",
            "broadcast_retry:9000:inactive_clean", "broadcast_retry:9000:active_open",
        )
        for category in excluded:
            assert app._queue_worker_notification_id_tx(s, fw, "MUST NOT SEND", category=category) is None, category
        # Rows inserted directly by older processes must also be checked at delivery.
        legacy = [db.WorkerNotification(worker_id=fw, tg_id=funnel_uid,
                                        category=category, text="MUST NOT SEND")
                  for category in excluded]
        legacy += [
            db.WorkerNotification(worker_id=bw, tg_id=blocked_uid, category="funnel_invalid:22:1", text="blocked"),
            db.WorkerNotification(worker_id=fw, tg_id=earnings_uid, category="broadcast_retry:9000:all", text="mismatched recipient"),
            db.WorkerNotification(worker_id=fw, tg_id=funnel_uid, category="funnel_invalid:malformed", text="invalid bot"),
        ]
        s.add_all(legacy)
        stale = app._queue_worker_notification_id_tx(s, lw, "old targeted broadcast",
                                                    category="broadcast_retry:9000:active_open", parse_mode=None)
        fresh = app._queue_worker_notification_id_tx(s, lw, "general after downgrade",
                                                    category="broadcast_retry:9000:all", parse_mode=None)
        obsolete_admin = db.AdminNotification(tg_id=funnel_uid, category="worker_approval:12345:0",
                                              text="old administrator notice")
        s.add(obsolete_admin)
        payment = db.Payment(worker_id=fw, usdt_trc20="test-wallet", amount_uah=100)
        s.add(payment)
        # The separate autoresponder queue used to recheck only ar: callbacks.
        # Include callback-free notices, a former owner and work accounts.
        reply_cases = [
            (funnel_uid, None, "old autoresponder access change", False),
            (funnel_uid, "ar:home", "old autoresponder stop", False),
            (funnel_uid, "ara:card:1", "old owner alert", False),
            (blocked_uid, None, "old worker notice", False),
            (pending_uid, None, "old pending notice", False),
            (earnings_uid, None, "current autoresponder access change", True),
            (OWNER.id, "ara:card:1", "current owner alert", True),
            (9760801, None, PAIRING_CONFIRMED_TEXT, True),
            (9760802, None, PAIRING_CONFIRMED_TEXT, False),
            (9760803, None, PAIRING_CONFIRMED_TEXT, False),
        ]
        s.add_all([ReplyAccount(tg_id=9760801, worker_id=ew),
                   ReplyAccount(tg_id=9760802, worker_id=lw)])
        s.flush()
        s.add_all([ReplyProfile(worker_id=ew, active_account_id=9760801),
                   ReplyProfile(worker_id=lw, active_account_id=9760802)])
        reply_jobs = []
        for i, (uid, callback, message, permitted) in enumerate(reply_cases):
            row = ReplyNotice(id=f"notice-boundary-{i}", chat_id=uid, callback=callback,
                              text=message, available_at=datetime.now(timezone.utc), status="processing")
            s.add(row)
            reply_jobs.append((dict(id=row.id, chat_id=uid, callback=callback, text=message), permitted))
        s.add_all([Funnel(worker_id=fw, bot_id=9760001, config=default_config()),
                   Funnel(worker_id=ew, bot_id=9761001, config=default_config())])
        s.flush()
        s.add_all([FunnelBot(bot_id=9760001, worker_id=fw, username="own_notice_bot", status="online"),
                   FunnelBot(bot_id=9761001, worker_id=ew, username="foreign_notice_bot", status="invalid")])
        foreign = db.WorkerNotification(worker_id=fw, tg_id=funnel_uid,
                                        category="funnel_invalid:9761001:0", text="foreign bot")
        wrong_generation = db.WorkerNotification(worker_id=fw, tg_id=funnel_uid,
                                        category="funnel_invalid:9760001:1", text="old binding")
        s.add_all([foreign, wrong_generation])
        s.add(db.TrafferNotifierSubscription(worker_id=fw, mode="every", notifier_chat_id=funnel_uid))
        control = app._read_notifier_control_tx(s)
        service = db.NotifierControlNotice(worker_id=fw, chat_id=funnel_uid,
                                           bot_id=control["bot_id"] or 0, policy_epoch=control["epoch"])
        s.add(service)
        raw_lead = db.TrafferLeadNotification(ingest_event_id=9760777, worker_id=fw, offer_id=oid,
                    recipient_tg_id=funnel_uid, delivery_mode="every", offer_title="hidden",
                    policy_epoch=control["epoch"], event_at=datetime.now(timezone.utc))
        s.add(raw_lead)
        s.flush()
        raw_lead_id = raw_lead.id
        payment_id = payment.id
        legacy_ids = [row.id for row in legacy] + [foreign.id, wrong_generation.id]
        old_admin_id, service_id = obsolete_admin.id, service.id
        access.assign_on_approval(s, recipients[-1], "funnel")
    assert change_status(9760001, 0, "invalid")
    with db.session() as s:
        own = s.scalar(select(db.WorkerNotification.id).where(
            db.WorkerNotification.worker_id == fw,
            db.WorkerNotification.category == "funnel_invalid:9760001:0"))
    assert own
    assert not traffic_notices(funnel_uid)
    assert app._connect_traffer_notifier_sync(funnel_uid, funnel_uid)[2] == "restricted"
    assert app._set_traffer_notifier_mode_sync(funnel_uid, funnel_uid, control["bot_id"] or 0, "every")[2] == "restricted"
    assert app._read_traffer_notifier_status_sync(funnel_uid)[1] is None
    with patch.object(app, "_read_notifier_control_tx", return_value={**control, "enabled": False}):
        assert app._prepare_notifier_service_notice_sync(service_id) is False
    with patch.object(app, "_read_notifier_control_tx", return_value={**control, "enabled": True}):
        assert app._prepare_traffer_notification_batch_sync(raw_lead_id) is False
    with patch.object(app.bot, "send_message", AsyncMock()) as send:
        for notice_id in [*legacy_ids, stale]:
            assert not await app._deliver_worker_notification(notice_id), notice_id
        assert not await app._deliver_admin_notification(old_admin_id)
        await app._report_hub_forward_failure(funnel_uid, {"update_id": 90909}, "http_403")
        callback = SimpleNamespace(from_user=OWNER, data=f"pay_chat_ping:{payment_id}", answer=AsyncMock())
        await app.cb_pay_chat_ping(callback)
        assert "закрыт раздел выплат" in callback.answer.await_args.args[0]
        send.assert_not_called()
        assert await app._deliver_worker_notification(own)
        assert send.await_args.args[0] == funnel_uid
        assert "own_notice_bot" in send.await_args.args[1]
        assert "Офферы и статистика" not in send.await_args.args[1]
        assert await app._deliver_worker_notification(fresh)
        assert send.await_args.args == (later_uid, "general after downgrade")
    with db.session() as s:
        assert s.get(db.WorkerNotification, stale).status == "superseded"
        assert s.get(db.AdminNotification, old_admin_id).status == "superseded"
        assert s.get(db.NotifierControlNotice, service_id).status == "superseded"
        assert s.get(db.TrafferLeadNotification, raw_lead_id).status == "superseded"

    automation = Automation()
    automation.notice_pacer.wait = AsyncMock()
    reply_bot = SimpleNamespace(send_message=AsyncMock())
    for row, permitted in reply_jobs:
        reply_bot.send_message.reset_mock()
        await automation.process_notice(reply_bot, row)
        assert reply_bot.send_message.await_count == int(permitted), row
        with db.session() as s:
            assert s.get(ReplyNotice, row["id"]).status == ("sent" if permitted else "cancelled")

    # Audience plus actual broadcast, including a network retry for a funnel-only
    # recipient. Offer segment must continue to exclude the funnel-only audience.
    with (patch.object(app, "_get_bot_username", AsyncMock(return_value="notice_test_bot")),
          patch.object(app, "_bootstrap_current_bot_start_marks", AsyncMock())):
        general = await app._prepare_broadcast_audience("all")
        targeted = await app._prepare_broadcast_audience("inactive_clean")
        general_ids = {row.tg_id for row in general["deliverable_workers"]}
        targeted_ids = {row.tg_id for row in targeted["deliverable_workers"]}
        assert {funnel_uid, earnings_uid, full_uid, later_uid} <= general_ids
        assert not {blocked_uid, pending_uid} & general_ids
        assert {earnings_uid, full_uid} <= targeted_ids
        assert not {funnel_uid, later_uid} & targeted_ids
        calls = []

        async def send_message(chat_id, text, **kwargs):
            calls.append((chat_id, text))
            if chat_id == funnel_uid and sum(uid == funnel_uid for uid, _ in calls) <= 2:
                raise TelegramRetryAfter(method=SendMessage(chat_id=chat_id, text=text), message="test rate limit", retry_after=1)
            return SimpleNamespace(message_id=123)

        with patch.object(app, "bot", SimpleNamespace(send_message=AsyncMock(side_effect=send_message),
                                                       edit_message_text=AsyncMock())):
            await app._execute_broadcast_locked(SimpleNamespace(chat=SimpleNamespace(id=OWNER.id)),
                                                "General admin announcement", "all")
            with db.session() as s:
                retry = s.scalar(select(db.WorkerNotification.id).where(
                    db.WorkerNotification.worker_id == fw,
                    db.WorkerNotification.category == f"broadcast_retry:{OWNER.id}:all",
                    db.WorkerNotification.status == "pending"))
            assert retry
            assert await app._deliver_worker_notification(retry)
        assert (funnel_uid, "General admin announcement") in calls
        assert (later_uid, "General admin announcement") in calls
        assert (earnings_uid, app.traffic_notice("General admin announcement")) in calls
        assert not any(uid in {blocked_uid, pending_uid} for uid, _ in calls)
    print("PASS: offer notification exclusion, stale access, separate notifier, autoresponder, payout ping, general broadcast and retry")


if __name__ == "__main__":
    try:
        if os.name == "nt" and db.engine.dialect.name == "postgresql":
            asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
        check_upgrade()
        worker, other, offer = seed()
        asyncio.run(check_ui())
        check_external(worker)
        check_metrics()
        check_broadcast()
        check_scopes(worker, other, offer)
        check_link_retries()
        asyncio.run(check_notification_boundaries())
    finally:
        db.engine.dispose()
        scratch.cleanup()

