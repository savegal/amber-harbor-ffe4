"""Verify photo, MP4 video, GIF animation, and document uploads across traffic UI."""

# ruff: noqa: E402 -- fixture selects an isolated database before app imports.
from __future__ import annotations

import asyncio
from base64 import b64decode
from html.parser import HTMLParser
import os
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import check_profile_autoresponder as fixture
from aiogram import Bot
from aiogram.exceptions import TelegramBadRequest
from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.base import StorageKey
from aiogram.methods import (
    DeleteMessage,
    EditMessageMedia,
    GetFile,
    SendAnimation,
    SendMessage,
    SendPhoto,
    SendVideo,
)
from aiogram.types import (
    CallbackQuery,
    File,
    InputMediaAnimation,
    InputMediaPhoto,
    InputMediaVideo,
    Message,
)

import greeting_campaigns
import greeting_runtime
import greeting_service
import greeting_ui
from hub_features import HubFeatures
import rich_ui
import utils
from visual_media import (
    ANIMATION_PREFIX,
    VIDEO_PREFIX,
    has_visual,
    input_media,
    resolve_upload_reference,
    split_reference,
    upload_reference,
    visual_label,
)

app, db = fixture.app, fixture.db
OWNER = 999


class _CheckedRichHTML(HTMLParser):
    tags = {
        "h2", "h3", "p", "b", "i", "code", "a", "blockquote", "footer",
        "details", "summary", "br", "tg-button", "tg-button-row", "tg-time",
        "img", "video", "table", "caption", "tr", "th", "td",
    }
    void = {"br", "img"}

    def __init__(self, markup: str) -> None:
        super().__init__(convert_charrefs=True)
        self.stack: list[str] = []
        self.feed(markup)
        assert not self.stack, self.stack

    def handle_starttag(self, tag, attrs):
        assert tag in self.tags, tag
        if tag not in self.void:
            self.stack.append(tag)

    def handle_endtag(self, tag):
        if tag not in self.void:
            assert self.stack and self.stack.pop() == tag, (tag, self.stack)

    def handle_startendtag(self, tag, attrs):
        self.handle_starttag(tag, attrs)
        if tag not in self.void:
            self.handle_endtag(tag)


class MediaAPI(fixture.API):
    files: dict[str, bytes] = {}
    rich_calls: list[dict] = []
    capture_rich = False

    async def make_request(self, bot, method, timeout=None):
        if self.capture_rich and getattr(method, "rich_message", None) is not None:
            self.calls.append(method)
            self.rich_calls.append(method.rich_message)
            _CheckedRichHTML(method.rich_message["html"])
            return Message.model_validate(
                dict(
                    message_id=getattr(method, "message_id", None) or len(self.calls),
                    date=int(fixture.now().timestamp()),
                    from_user=dict(id=bot.id, is_bot=True, first_name="Bot"),
                    chat=dict(id=method.chat_id, type="private"),
                    rich_message={"blocks": []},
                    reply_markup=method.reply_markup,
                ),
                context={"bot": bot},
            )
        if isinstance(method, GetFile):
            self.calls.append(method)
            content = self.files.get(method.file_id)
            if content is None:
                raise TelegramBadRequest(method=method, message="file not found")
            return File(
                file_id=method.file_id,
                file_unique_id="u-" + method.file_id,
                file_size=len(content),
                file_path="files/" + method.file_id,
            )
        if isinstance(method, (SendAnimation, SendPhoto, SendVideo, EditMessageMedia)):
            self.calls.append(method)
            content = method.media if isinstance(method, EditMessageMedia) else method
            animated = isinstance(method, SendAnimation) or isinstance(
                content, InputMediaAnimation
            )
            video = isinstance(method, SendVideo) or isinstance(
                content, InputMediaVideo
            )
            if isinstance(method, EditMessageMedia):
                file_id = str(content.media)
            elif animated:
                file_id = method.animation if isinstance(method.animation, str) else "imported-gif-id"
            elif video:
                file_id = method.video if isinstance(method.video, str) else "imported-video-id"
            else:
                file_id = method.photo if isinstance(method.photo, str) else "imported-photo-id"
            media = dict(file_id=file_id, file_unique_id="u", width=64, height=64)
            if animated or video:
                media["duration"] = 4
            payload = (
                {"animation": media}
                if animated
                else ({"video": media} if video else {"photo": [media]})
            )
            return Message.model_validate(
                dict(
                    message_id=method.message_id
                    if isinstance(method, EditMessageMedia)
                    else len(self.calls),
                    date=int(fixture.now().timestamp()),
                    from_user=dict(id=bot.id, is_bot=True, first_name="Bot"),
                    chat=dict(id=method.chat_id, type="private"),
                    caption=content.caption,
                    **payload,
                ),
                context={"bot": bot},
            )
        return await super().make_request(bot, method, timeout)


async def checks():
    api = MediaAPI()
    api.files = {
        "doc-mp4-id": b"\x00\x00\x00\x18ftypmp42\x00\x00\x00\x00mp42isom",
        "doc-gif-id": b"GIF89a\x01\x00\x01\x00\x00\x00\x00;",
        # Complete 16x12 JPEG, also valid when the optional Pillow decoder is installed.
        "doc-jpg-id": b64decode(
            "/9j/4AAQSkZJRgABAQAAAQABAAD/2wBDAAgGBgcGBQgHBwcJCQgKDBQNDAsLDBkSEw8UHRofHh0a"
            "HBwgJC4nICIsIxwcKDcpLDAxNDQ0Hyc5PTgyPC4zNDL/wAALCAAMABABAREA/8QAFQABAQAAAAAA"
            "AAAAAAAAAAAAAAj/xAAUEAEAAAAAAAAAAAAAAAAAAAAA/9oACAEBAAA/AJ/Af//Z"
        ),
        "bad-mp4-id": b"not-an-mp4-header",
        "txt-id": b"hello world",
    }
    bot = Bot(os.environ["BOT_TOKEN"], session=api)

    with db.session() as s, s.begin():
        s.add(db.Worker(tg_id=OWNER, display_name="Owner", is_approved=True))
        offer = db.Offer(
            title="Video cover offer",
            description="Test",
            channel_id=-10079001,
            price_uah=150,
            is_open=True,
        )
        s.add(offer)
        s.flush()
        offer_id = offer.id

    state = FSMContext(
        app.dp.storage, StorageKey(bot_id=bot.id, chat_id=OWNER, user_id=OWNER)
    )
    serial = 5000

    def incoming(kind="video", value="vid-file-id", *, file_name="clip.mp4", mime_type="video/mp4"):
        nonlocal serial
        serial += 1
        fields = dict(
            message_id=serial,
            date=int(fixture.now().timestamp()),
            chat=dict(id=OWNER, type="private"),
            from_user=dict(id=OWNER, is_bot=False, first_name="Owner"),
        )
        media = dict(file_id=value, file_unique_id="u", width=64, height=64)
        if kind in {"animation", "video"}:
            media["duration"] = 4
            fields[kind] = media
        elif kind == "photo":
            fields[kind] = [media]
        elif kind == "document":
            fields[kind] = dict(
                file_id=value,
                file_unique_id="u",
                file_name=file_name,
                mime_type=mime_type,
                file_size=len(api.files.get(value, b"x")),
            )
        else:
            fields["text"] = value
        return Message.model_validate(fields, context={"bot": bot})

    async def fake_download_file(file_path, destination=None, **_kwargs):
        destination.write(api.files[file_path.split("/")[-1]])
        return destination

    vid_ref = VIDEO_PREFIX + "vid-file-id"
    gif_ref = ANIMATION_PREFIX + "gif-file-id"
    assert upload_reference(incoming("video", "vid-file-id")) == vid_ref
    assert upload_reference(incoming("animation", "gif-file-id")) == gif_ref
    assert upload_reference(incoming("photo", "pic-id")) == "pic-id"
    assert split_reference(vid_ref) == ("video", "vid-file-id")
    assert visual_label(vid_ref) == "Видео"
    assert visual_label(gif_ref) == "GIF"
    assert visual_label("pic-id") == "Фото"
    assert has_visual(incoming("video")) is True
    assert isinstance(input_media(vid_ref, caption="hi"), InputMediaVideo)
    assert isinstance(input_media(gif_ref, caption="hi"), InputMediaAnimation)
    assert isinstance(input_media("pic-id", caption="hi"), InputMediaPhoto)

    # RichPanel JSON serialization check with video media must contain no Default sentinels.
    import json

    with (
        patch.object(app, "bot", bot),
        patch.object(bot, "download_file", fake_download_file),
    ):
        # 1. Document imports for MP4, GIF, JPG + clean rejection of bad/unsupported docs.
        assert (
            await resolve_upload_reference(
                bot, incoming("document", "doc-mp4-id", file_name="clip.mp4", mime_type="video/mp4")
            )
            == VIDEO_PREFIX + "imported-video-id"
        )
        assert isinstance(api.calls[-2], SendVideo)
        assert api.calls[-2].supports_streaming is True
        assert api.calls[-2].video.data == api.files["doc-mp4-id"]
        assert isinstance(api.calls[-1], DeleteMessage)
        assert (
            await resolve_upload_reference(
                bot, incoming("document", "doc-gif-id", file_name="anim.gif", mime_type="image/gif")
            )
            == ANIMATION_PREFIX + "imported-gif-id"
        )
        assert (
            await resolve_upload_reference(
                bot, incoming("document", "doc-jpg-id", file_name="cover.jpg", mime_type="image/jpeg")
            )
            == "imported-photo-id"
        )
        assert (
            await resolve_upload_reference(
                bot, incoming("document", "bad-mp4-id", file_name="bad.mp4", mime_type="video/mp4")
            )
            is None
        )
        assert (
            await resolve_upload_reference(
                bot, incoming("document", "txt-id", file_name="readme.txt", mime_type="text/plain")
            )
            is None
        )

        # 2. All interface artwork slots accept MP4 video & MP4/GIF documents, and preserve on bad file.
        for slot in ("main_menu", "offers", "profile", "history"):
            await state.set_state(app.AdminInterfaceImageFlow.waiting_image)
            await state.set_data(dict(interface_image_slot=slot))
            await app.adm_images_upload_input(incoming("video", f"{slot}-vid"), state)
            assert await state.get_state() is None
            expected = VIDEO_PREFIX + f"{slot}-vid"
            assert app._interface_image_photo_file_id(slot) == expected
            slot_text, _ = app._admin_image_slot_view(slot)
            assert "Изображение отображается" in slot_text and "Видео" in slot_text

            await state.set_state(app.AdminInterfaceImageFlow.waiting_image)
            await state.set_data(dict(interface_image_slot=slot))
            await app.adm_images_upload_input(
                incoming("document", "bad-mp4-id", file_name="fake.mp4", mime_type="video/mp4"),
                state,
            )
            assert await state.get_state() == app.AdminInterfaceImageFlow.waiting_image.state
            assert app._interface_image_photo_file_id(slot) == expected

        # Document MP4 via adm_images_upload_input works directly.
        await state.set_state(app.AdminInterfaceImageFlow.waiting_image)
        await state.set_data(dict(interface_image_slot="main_menu"))
        await app.adm_images_upload_input(
            incoming("document", "doc-mp4-id", file_name="menu.mp4", mime_type="video/mp4"),
            state,
        )
        assert await state.get_state() is None
        assert app._interface_image_photo_file_id("main_menu") == VIDEO_PREFIX + "imported-video-id"

        # 3. Offer creation & editing support video and document uploads.
        await state.set_state(app.AdminInterfaceImageFlow.waiting_image)
        await state.set_data(dict(offer_image_id=offer_id))
        await app.adm_images_upload_input(incoming("video", "offer-vid"), state)
        with db.session() as s:
            stored = s.get(db.Offer, offer_id)
            assert stored.image_file_id == VIDEO_PREFIX + "offer-vid"
        assert "Видео" in app._admin_offer_image_view(offer_id)[0]

        await state.set_state(app.CreateOffer.image)
        await state.set_data(dict(title="Draft video offer"))
        await app.adm_offer_create_image_input(
            incoming("document", "doc-mp4-id", file_name="offer.mp4", mime_type="video/mp4"),
            state,
        )
        assert (await state.get_data())["offer_image_file_id"] == VIDEO_PREFIX + "imported-video-id"
        await state.clear()

        # 4. Rendering: Offers/Profile/History/reset use inline Rich <video> banners without seconds HUD,
        # while preserving ordinary SendVideo/EditMessageMedia fallback when Rich is unavailable.
        with db.session() as s:
            worker = s.get(db.Worker, 1)

        api.capture_rich = True
        before = len(api.calls)
        assert await app._edit_main_menu_panel(worker, new_message=True) is not False
        assert api.calls[-1].__api_method__ == "sendRichMessage"
        assert all(not isinstance(call, SendVideo) for call in api.calls[before:])
        assert '<video src="tg://video?id=panel_cover"></video>' in api.rich_calls[-1]["html"]
        assert "<p><br>" not in api.rich_calls[-1]["html"]
        assert api.rich_calls[-1]["media"] == [{"id": "panel_cover", "media": {"type": "video", "media": "offers-vid"}}]

        assert await app._edit_main_menu_panel(worker) is not False
        assert getattr(api.calls[-1], "rich_message", None) is not None
        assert api.calls[-1].__api_method__ == "editMessageText"
        assert api.rich_calls[-1]["media"] == [{"id": "panel_cover", "media": {"type": "video", "media": "offers-vid"}}]

        before = len(api.calls)
        await app._reset_main_menu_panel(OWNER, worker)
        assert [call.__api_method__ for call in api.calls[before:]] == ["sendRichMessage", "deleteMessage"]
        assert api.rich_calls[-1]["media"] == [{"id": "panel_cover", "media": {"type": "video", "media": "offers-vid"}}]

        before = len(api.calls)
        assert await app._answer_main_menu(incoming("text", "/offers"), worker) is True
        assert api.calls[-1].__api_method__ == "sendRichMessage"
        assert all(not isinstance(call, SendVideo) for call in api.calls[before:])
        assert api.rich_calls[-1]["media"] == [{"id": "panel_cover", "media": {"type": "video", "media": "offers-vid"}}]

        await app._fallback_open_profile(incoming("text", "/profile"), OWNER)
        assert getattr(api.calls[-1], "rich_message", None) is not None
        assert api.rich_calls[-1]["media"] == [{"id": "panel_cover", "media": {"type": "video", "media": "profile-vid"}}]

        history_cb = CallbackQuery.model_validate(
            dict(
                id="hist-cb",
                from_user=dict(id=OWNER, is_bot=False, first_name="Owner"),
                chat_instance="1",
                data="history",
                message=incoming("text", "hist").model_dump(),
            ),
            context={"bot": bot},
        )
        await app.cb_history_page(history_cb)
        assert getattr(api.calls[-1], "rich_message", None) is not None
        assert api.rich_calls[-1]["media"] == [{"id": "panel_cover", "media": {"type": "video", "media": "history-vid"}}]

        before = len(api.calls)
        assert await utils.reset_panel(bot, OWNER, worker, "*Reset video*\n\nBody", photo=vid_ref)
        assert [call.__api_method__ for call in api.calls[before:]] == ["sendRichMessage", "deleteMessage"]
        rich_payload = api.rich_calls[-1]
        assert '<video src="tg://video?id=panel_cover"></video>' in rich_payload["html"]
        assert rich_payload["media"] == [{"id": "panel_cover", "media": {"type": "video", "media": "vid-file-id"}}]
        json.dumps(rich_payload)
        api.capture_rich = False

        await app._answer_main_menu(incoming("text", "/offers"), worker)
        assert isinstance(api.calls[-1], SendVideo)
        assert api.calls[-1].video == "offers-vid"

        shown_vid = await utils._safe_send_photo(bot, OWNER, vid_ref, "Offer card")
        assert shown_vid.video and not shown_vid.photo
        await utils.edit_panel(bot, worker, "Updated video", photo=vid_ref, message=shown_vid)
        assert isinstance(api.calls[-1], EditMessageMedia)
        assert isinstance(api.calls[-1].media, InputMediaVideo)
        before = len(api.calls)
        await utils.edit_panel(bot, worker, "Plain text screen", message=shown_vid)
        assert [type(m) for m in api.calls[before:]] == [SendMessage, DeleteMessage]
        assert await utils.reset_panel(bot, OWNER, worker, "Reset video card", photo=vid_ref)
        assert isinstance(api.calls[-2], SendVideo)
        assert isinstance(api.calls[-1], DeleteMessage)

        # 5. Greetings variants and campaigns accept MP4 videos & documents and send SendVideo.
        variant_id = greeting_service.save_variant(None, text="Hello, {name}", actor_id=OWNER)
        await state.set_state(greeting_ui.GreetingInput.waiting)
        await state.set_data(dict(action="variant_photo", variant_id=variant_id))
        await greeting_ui.greeting_input(incoming("video", "greet-vid"), state)
        variant = next(v for v in greeting_service.snapshot()["variants"] if v["id"] == variant_id)
        assert variant["photo"] == VIDEO_PREFIX + "greet-vid"
        await greeting_ui._preview(bot, OWNER, variant)
        assert isinstance(api.calls[-1], SendVideo) and api.calls[-1].video == "greet-vid"
        await greeting_runtime._send(
            bot, dict(chat_id=70002, photo=variant["photo"], text="Hi", button_text="", button_url="")
        )
        assert isinstance(api.calls[-1], SendVideo) and api.calls[-1].video == "greet-vid"

        await state.set_state(greeting_ui.GreetingInput.waiting)
        await state.set_data(dict(action="campaign_photo", text="Campaign"))
        await greeting_ui.greeting_input(
            incoming("document", "doc-mp4-id", file_name="promo.mp4", mime_type="video/mp4"),
            state,
        )
        assert (await state.get_data())["photo"] == VIDEO_PREFIX + "imported-video-id"
        with db.session() as s, s.begin():
            s.add(
                db.GreetingContact(
                    user_tg_id=70002,
                    first_interaction_at=fixture.now(),
                    last_interaction_at=fixture.now(),
                )
            )
        with patch.object(greeting_campaigns, "HUB_FEATURES", HubFeatures(greetings=True)):
            campaign_id = greeting_campaigns.create_campaign(
                text="Campaign",
                photo=VIDEO_PREFIX + "imported-video-id",
                button_text="",
                button_url="",
                actor_id=OWNER,
            )
            item = greeting_campaigns.claim_next()
            assert item and item["campaign_id"] == campaign_id
            await greeting_runtime._send(bot, dict(item, chat_id=item["user_tg_id"]))
            assert isinstance(api.calls[-1], SendVideo) and api.calls[-1].video == "imported-video-id"

    await state.clear()
    await bot.session.close()
    print(
        "VIDEO_ARTWORK_EVERYWHERE_OK: MP4 video, GIF, photo & document imports verified across UI, offers and greetings",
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
        fixture.scratch.cleanup()
