"""Photo/GIF uploads, durable copies and real Telegram request types; no network."""

# ruff: noqa: E402 -- fixture selects an isolated database before app imports.
from __future__ import annotations

import asyncio
import os
from pathlib import Path
import sys
from unittest.mock import AsyncMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import check_profile_autoresponder as fixture
from aiogram import Bot
from aiogram.exceptions import TelegramBadRequest
from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.base import StorageKey
from aiogram.methods import (
    DeleteMessage,
    EditMessageMedia,
    EditMessageText,
    SendAnimation,
    SendMessage,
    SendPhoto,
)
from aiogram.types import CallbackQuery, InputMediaAnimation, InputMediaPhoto, Message

import greeting_campaigns
import greeting_runtime
import greeting_service
import greeting_ui
from hub_features import HubFeatures
import utils
from visual_media import ANIMATION_PREFIX, split_reference, upload_reference

app, db = fixture.app, fixture.db
OWNER = 999


class API(fixture.API):
    failure = None

    async def make_request(self, bot, method, timeout=None):
        if isinstance(method, (SendAnimation, SendPhoto, EditMessageMedia)):
            self.calls.append(method)
            if self.failure:
                failure, self.failure = self.failure, None
                raise TelegramBadRequest(method=method, message=failure)
            content = method.media if isinstance(method, EditMessageMedia) else method
            animated = isinstance(method, SendAnimation) or isinstance(
                content, InputMediaAnimation
            )
            file_id = (
                content.media
                if isinstance(method, EditMessageMedia)
                else (method.animation if animated else method.photo)
            )
            media = dict(file_id=file_id, file_unique_id="unique", width=32, height=32)
            if animated:
                media["duration"] = 1
            return Message.model_validate(
                dict(
                    message_id=method.message_id
                    if isinstance(method, EditMessageMedia)
                    else len(self.calls),
                    date=int(fixture.now().timestamp()),
                    from_user=dict(id=bot.id, is_bot=True, first_name="Bot"),
                    chat=dict(id=method.chat_id, type="private"),
                    caption=content.caption,
                    **({"animation": media} if animated else {"photo": [media]}),
                ),
                context={"bot": bot},
            )
        return await super().make_request(bot, method, timeout)


async def checks():
    api = API()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    with db.session() as s, s.begin():
        worker = db.Worker(tg_id=OWNER, display_name="Owner", is_approved=True)
        offer = db.Offer(
            title="Animated offer",
            description="Test",
            channel_id=-10075001,
            price_uah=100,
            is_open=True,
        )
        s.add_all([worker, offer])
        s.flush()
        offer_id = offer.id
    state = FSMContext(
        app.dp.storage, StorageKey(bot_id=bot.id, chat_id=OWNER, user_id=OWNER)
    )
    serial = 1000

    def incoming(kind="animation", value="gif-file-id"):
        nonlocal serial
        serial += 1
        fields = dict(
            message_id=serial,
            date=int(fixture.now().timestamp()),
            chat=dict(id=OWNER, type="private"),
            from_user=dict(id=OWNER, is_bot=False, first_name="Owner"),
        )
        media = dict(file_id=value, file_unique_id="unique", width=32, height=32)
        if kind == "animation":
            media["duration"] = 1
            fields[kind] = media
        elif kind == "photo":
            fields[kind] = [media]
        elif kind == "document":
            fields[kind] = dict(
                file_id=value,
                file_unique_id="unique",
                file_name="file.bin",
                mime_type="application/octet-stream",
            )
        else:
            fields["text"] = value
        return Message.model_validate(fields, context={"bot": bot})

    gif = ANIMATION_PREFIX + "gif-file-id"
    assert upload_reference(incoming()) == gif
    assert upload_reference(incoming("photo", "old-photo")) == "old-photo"
    assert upload_reference(incoming("document")) is None
    assert split_reference(gif) == ("animation", "gif-file-id")
    assert split_reference("old-photo") == ("photo", "old-photo")

    with (
        patch.object(app, "bot", bot),
        patch.object(greeting_campaigns, "HUB_FEATURES", HubFeatures(greetings=True)),
    ):
        for slot in ("main_menu", "offers", "profile", "history"):
            await state.set_state(app.AdminInterfaceImageFlow.waiting_image)
            await state.set_data(dict(interface_image_slot=slot))
            await app.adm_images_upload_input(incoming(), state)
            assert await state.get_state() is None
            assert app._interface_image_photo_file_id(slot) == gif
            # An unsupported document is rejected without losing the
            # previous attachment or leaving the upload state.
            await state.set_state(app.AdminInterfaceImageFlow.waiting_image)
            await state.set_data(dict(interface_image_slot=slot))
            await app.adm_images_upload_input(incoming("document"), state)
            assert (
                await state.get_state()
                == app.AdminInterfaceImageFlow.waiting_image.state
            )
            assert app._interface_image_photo_file_id(slot) == gif
            app._save_interface_image_slot(slot, file_id=gif, visible=False)
            assert app._interface_image_photo_file_id(slot) is None
            app._save_interface_image_slot(slot, file_id=gif, visible=True)
        await state.clear()
        await app._answer_main_menu(incoming(), worker)
        assert isinstance(api.calls[-1], SendAnimation)
        assert api.calls[-1].animation == "gif-file-id"

        await state.set_state(app.AdminInterfaceImageFlow.waiting_image)
        await state.set_data(dict(offer_image_id=offer_id))
        await app.adm_images_upload_input(incoming(), state)
        with db.session() as s:
            stored = s.get(db.Offer, offer_id)
            assert (
                stored.image_file_id == gif and app._offer_photo_file_id(stored) == gif
            )
        assert app._offer_image_reuse_candidate(offer_id)["file_id"] == gif
        await state.set_state(app.CreateOffer.image)
        await state.set_data(dict(title="New GIF offer"))
        await app.adm_offer_create_image_input(incoming(), state)
        assert (await state.get_data())["offer_image_file_id"] == gif
        await state.set_state(app.CreateOffer.image)
        await state.set_data(
            dict(title="Copied GIF offer", offer_image_previous_id=offer_id)
        )
        callback = CallbackQuery.model_validate(
            dict(
                id="copy",
                from_user=dict(id=OWNER, is_bot=False, first_name="Owner"),
                chat_instance="1",
                data="adm_offer_create_image_previous",
                message=incoming().model_dump(),
            ),
            context={"bot": bot},
        )
        await app.adm_offer_create_image_previous(callback, state)
        assert (await state.get_data())["offer_image_file_id"] == gif
        await state.clear()
        print(
            "PASS GIF upload, visibility, all interface slots, offer drafts and reuse",
            flush=True,
        )

        shown = await utils._safe_send_photo(bot, OWNER, gif, "Animated card")
        assert shown.animation and not shown.photo
        await utils.edit_panel(bot, worker, "Photo", photo="old-photo", message=shown)
        assert isinstance(api.calls[-1], EditMessageMedia)
        assert isinstance(api.calls[-1].media, InputMediaPhoto)
        await utils.edit_panel(bot, worker, "GIF", photo=gif, message=shown)
        assert isinstance(api.calls[-1].media, InputMediaAnimation)
        assert api.calls[-1].media.media == "gif-file-id"
        before = len(api.calls)
        await utils.edit_panel(bot, worker, "Text panel", message=shown)
        assert [type(m) for m in api.calls[before:]] == [SendMessage, DeleteMessage]
        api.failure = "message is not modified"
        assert (
            await utils.edit_panel(bot, worker, "GIF", photo=gif, message=shown) is True
        )
        api.failure = "can't parse entities"
        before = len(api.calls)
        await utils._safe_send_photo(
            bot, OWNER, gif, "Broken *caption", parse_mode="Markdown"
        )
        assert [type(m) for m in api.calls[before:]] == [SendAnimation, SendAnimation]
        assert api.calls[-1].parse_mode is None
        api.failure = "wrong file identifier"
        assert (
            await utils.edit_panel(
                bot, worker, "Complete fallback", photo=gif, message=incoming("text")
            )
            is True
        )
        assert isinstance(api.calls[-1], EditMessageText)
        before = len(api.calls)
        text = "X" * 1100
        assert (
            await utils.edit_panel(
                bot, worker, text, photo=gif, message=incoming("text")
            )
            is True
        )
        assert not any(isinstance(m, SendAnimation) for m in api.calls[before:])
        assert api.calls[-1].text == text
        assert await utils.reset_panel(bot, OWNER, worker, "Reset GIF", photo=gif)
        assert isinstance(api.calls[-2], SendAnimation)
        assert isinstance(api.calls[-1], DeleteMessage)

        def media_callback(data):
            return CallbackQuery.model_validate(
                dict(
                    id=str(len(api.calls)),
                    from_user=dict(id=OWNER, is_bot=False, first_name="Owner"),
                    chat_instance="1",
                    data=data,
                    message=shown.model_dump(),
                ),
                context={"bot": bot},
            )

        # Hiding a GIF after a card was opened must also work on both refresh
        # routes. No editMessageText may be issued against the old GIF.
        with (
            patch.object(app, "_reconcile_visible_offer_links", new=AsyncMock()),
            patch.object(app, "_find_offer_id_from_keyboard", return_value=offer_id),
            patch.object(
                app,
                "_render_offer_links",
                return_value=dict(
                    text="Links without media", kb=None, photo=None, total_leads=0
                ),
            ),
        ):
            for refresh, data in (
                (app.offer_links_refresh, f"offer_links_refresh:{offer_id}"),
                (app.offer_links_refresh_noid, "offer_links_refresh"),
            ):
                before = len(api.calls)
                await refresh(media_callback(data))
                assert any(isinstance(m, DeleteMessage) for m in api.calls[before:])
                assert not any(
                    isinstance(m, EditMessageText) for m in api.calls[before:]
                )
        before = len(api.calls)
        await app.adm_link_lookup(media_callback("adm_link_lookup"), state)
        assert not any(isinstance(m, EditMessageText) for m in api.calls[before:])
        with patch.object(app, "_manual_stop_offer_and_freeze_sync") as stop:
            await app.cb_offer_stop(media_callback(f"offer_stop:{offer_id}:r:o:0"))
            stop.assert_not_called()
            assert any(
                isinstance(m, SendMessage) and "Подтверждение остановки" in m.text
                for m in api.calls[-3:]
            )
        print(
            "PASS photo/GIF/text transitions, reset, caption errors, stale files and full text",
            flush=True,
        )

        variant_id = greeting_service.save_variant(
            None, text="Hello, {name}", actor_id=OWNER
        )
        await state.set_state(greeting_ui.GreetingInput.waiting)
        await state.set_data(dict(action="variant_photo", variant_id=variant_id))
        await greeting_ui.greeting_input(incoming(), state)
        variant = next(
            v for v in greeting_service.snapshot()["variants"] if v["id"] == variant_id
        )
        assert variant["photo"] == gif
        await greeting_ui._preview(bot, OWNER, variant)
        assert (
            isinstance(api.calls[-1], SendAnimation)
            and api.calls[-1].animation == "gif-file-id"
        )
        await greeting_runtime._send(
            bot,
            dict(
                chat_id=70001,
                photo=gif,
                text="Hello",
                button_text="Open",
                button_url="https://t.me/test",
            ),
        )
        assert isinstance(api.calls[-1], SendAnimation) and api.calls[-1].reply_markup
        await state.set_state(greeting_ui.GreetingInput.waiting)
        await state.set_data(dict(action="campaign_photo", text="Campaign"))
        await greeting_ui.greeting_input(incoming(), state)
        assert (await state.get_data())["photo"] == gif
        with db.session() as s, s.begin():
            s.add(
                db.GreetingContact(
                    user_tg_id=70001,
                    first_interaction_at=fixture.now(),
                    last_interaction_at=fixture.now(),
                )
            )
        campaign_id = greeting_campaigns.create_campaign(
            text="Campaign", photo=gif, button_text="", button_url="", actor_id=OWNER
        )
        item = greeting_campaigns.claim_next()
        assert item and item["campaign_id"] == campaign_id and item["photo"] == gif
        await greeting_runtime._send(bot, dict(item, chat_id=item["user_tg_id"]))
        assert isinstance(api.calls[-1], SendAnimation)
        assert greeting_campaigns.finish_send(campaign_id, 70001, "sent", message_id=1)
        await state.set_state(greeting_ui.GreetingInput.waiting)
        await state.set_data(dict(action="variant_photo", variant_id=variant_id))
        await greeting_ui.greeting_input(incoming("text", "/remove"), state)
        assert not next(
            v for v in greeting_service.snapshot()["variants"] if v["id"] == variant_id
        )["photo"]
        print(
            "PASS greeting variant uploads/removal, preview, runtime and durable campaign GIF",
            flush=True,
        )

    await state.clear()
    await bot.session.close()
    print("ANIMATED_IMAGES_OK", flush=True)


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
        fixture.scratch.cleanup()
