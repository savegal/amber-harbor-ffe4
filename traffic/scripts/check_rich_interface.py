"""Rich protocol, real dispatcher, access rules and lossless ordinary fallback."""
# ruff: noqa: E402 -- configure disposable storage before app imports.
from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from html.parser import HTMLParser
import os
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import check_autoresponder_regressions as fixture
from aiogram import Bot
from aiogram.exceptions import TelegramBadRequest, TelegramNetworkError
from aiogram.methods import DeleteMessage, EditMessageText, SendMessage
from aiogram.types import Message
import help_posts
import rich_ui
import utils
from autoresponder_service import AUTOMATION, ReplyError

db, app = fixture.db, fixture.fixture.app


class CheckedRich(HTMLParser):
    tags = {"h2", "h3", "p", "b", "i", "code", "a", "blockquote", "footer", "details", "summary", "br",
            "tg-button", "tg-button-row", "tg-time", "img", "video", "table", "caption", "tr", "th", "td"}
    void = {"br", "img"}

    def __init__(self, text):
        super().__init__(convert_charrefs=True)
        self.stack, self.callbacks, self.table_cols, self.has_content = [], [], [], []
        self.feed(text)
        assert not self.stack, self.stack
        assert not self.table_cols, self.table_cols
        assert len(text.encode("utf-16-le")) // 2 <= 32768

    def _mark_content(self):
        for i in range(len(self.has_content)):
            self.has_content[i] = True

    def handle_data(self, data):
        if data.strip():
            self._mark_content()

    def handle_starttag(self, tag, attrs):
        assert tag in self.tags, tag
        data = dict(attrs)
        if tag in ("img", "video"):
            self._mark_content()
        if tag == "table":
            self.table_cols.append([])
        if tag == "tr" and self.table_cols:
            self.table_cols[-1].append(0)
        if tag in ("td", "th") and self.table_cols:
            self.table_cols[-1][-1] += int(data.get("colspan", 1))
        if tag == "tg-button" and data.get("type") == "callback_data":
            assert len(data["data"].encode()) <= 64
            self.callbacks.append(data["data"].removeprefix("hb:"))
        if tag == "tg-button-row":
            assert not self.stack or self.stack[-1] != "p", "Button rows must be blocks"
        if tag not in self.void:
            self.stack.append(tag)
            self.has_content.append(False)

    def handle_endtag(self, tag):
        if tag not in self.void:
            assert self.stack and self.stack.pop() == tag, (tag, self.stack)
            non_empty = self.has_content.pop()
            if tag == "table":
                cols = self.table_cols.pop()
                assert cols and max(cols) <= 20 and len(set(cols)) == 1, cols
            if tag in ("h2", "h3", "p", "footer", "summary", "details", "blockquote", "tg-button", "td", "th", "caption"):
                assert non_empty, f"empty <{tag}>"

    def handle_startendtag(self, tag, attrs):
        self.handle_starttag(tag, attrs)
        if tag not in self.void:
            self.handle_endtag(tag)


class RichAPI(fixture.fixture.API):
    reject_rich = False
    fail_network = False

    async def make_request(self, bot, method, timeout=None):
        payload = getattr(method, "rich_message", None)
        if payload is None:
            return await super().make_request(bot, method, timeout)
        self.calls.append(method)
        if self.fail_network:
            raise TelegramNetworkError(method=method, message="Uncertain delivery")
        if self.reject_rich:
            raise TelegramBadRequest(method=method, message="Rich messages are not supported")
        CheckedRich(payload["html"])
        assert not {"text", "parse_mode"} & set(method.model_dump(exclude_none=True))
        return Message.model_validate({
            "message_id": getattr(method, "message_id", len(self.calls)),
            "date": int(fixture.now().timestamp()),
            "chat": {"id": method.chat_id, "type": "private"},
            "rich_message": {"blocks": []},
            "reply_markup": method.reply_markup,
        }, context={"bot": bot})


def rich_calls(api):
    return [call for call in api.calls if getattr(call, "rich_message", None) is not None]


def callbacks(markup):
    return {b.callback_data for row in markup.inline_keyboard for b in row if b.callback_data} if markup else set()


async def renderer_edge_cases():
    for heading in (
        "Title *first\nsecond*\nBody",
        "Title *first _nested\nitalic_*\nBody",
        "[First\nsecond](https://example.test/)\nBody",
    ):
        panel = rich_ui.markdown_card(heading, None, sections={})
        CheckedRich(panel.rich_html)
        assert "<p>Body</p>" in panel.rich_html
        assert "<br>" not in panel.rich_html.split("</h2>", 1)[0]

    worker = SimpleNamespace(id=42, tg_id=17101)
    target = SimpleNamespace(chat=SimpleNamespace(id=17101), message_id=50, photo=[object()], animation=None)
    panel = rich_ui.RichPanel("Text", "<h2>Text</h2>")

    class Bot:
        sends = 0
        unchanged = False

        async def __call__(self, method):
            if self.unchanged:
                raise TelegramBadRequest(method=method, message="message is not modified")
            self.sends += 1
            return SimpleNamespace(chat=SimpleNamespace(id=17101), message_id=51)

        async def delete_message(self, **kwargs):
            raise TelegramNetworkError(method=DeleteMessage(**kwargs), message="Cleanup network error")

    bot = Bot()
    with patch.object(db, "set_ui_state") as remember:
        assert await rich_ui.render(bot, worker, panel, None, message=target)
        assert bot.sends == 1, "Cleanup must not duplicate a confirmed send"
        remember.assert_called_once_with(42, {"chat_id": 17101, "last_message_id": 51})
        remember.reset_mock()
        target.photo = []
        bot.unchanged = True
        assert await rich_ui.render(bot, worker, panel, None, message=target)
        remember.assert_called_once_with(42, {"chat_id": 17101, "last_message_id": 50})
        assert bot.sends == 1
    with (
        patch.object(utils, "_safe_send_photo", side_effect=TelegramNetworkError(
            method=SendMessage(chat_id=17101, text="Test"), message="Cover delivery uncertain",
        )),
        patch.object(utils, "_safe_send_message") as send_text,
    ):
        try:
            await utils.edit_panel(bot, worker, "Text", photo="cover", new_message=True)
        except TelegramNetworkError:
            pass
        else:
            raise AssertionError("An uncertain cover send must not be retried as text")
        send_text.assert_not_awaited()
    print("PASS multiline headings, cleanup network failure and unchanged-panel navigation")


async def panel_delivery_failures():
    worker = SimpleNamespace(id=42, tg_id=17101)
    old = {"chat_id": 17101, "last_message_id": 50}
    target = SimpleNamespace(chat=SimpleNamespace(id=17101), message_id=50)
    sent = SimpleNamespace(chat=target.chat, message_id=51)
    panel = rich_ui.RichPanel("Text", "<h2>Text</h2>")
    failure = TelegramNetworkError(method=SendMessage(chat_id=17101, text="Test"), message="Uncertain delivery")
    api = RichAPI()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    with patch.object(db, "get_ui_state", return_value=old), patch.object(db, "set_ui_state") as remember:
        with patch.object(utils, "_delete_message_quietly", new_callable=AsyncMock) as delete:
            for content, photo, text_sends in ((panel, None, 0), ("Text", "cover", 0), ("Text", None, 1)):
                api.fail_network = True
                with (
                    patch.object(utils, "_safe_send_photo", side_effect=failure),
                    patch.object(utils, "_safe_send_message", side_effect=failure) as send,
                ):
                    assert await utils.reset_panel(bot, 17101, worker, content, photo=photo) is False
                    assert send.await_count == text_sends
                delete.assert_not_awaited()
                remember.assert_not_called()

            with (
                patch.object(utils, "_safe_edit_message", side_effect=failure),
                patch.object(utils, "_safe_send_message") as send,
            ):
                assert await utils.edit_panel(bot, worker, "Text", message=target) is False
                send.assert_not_awaited()
            target.photo = [object()]
            with (
                patch.object(utils, "_safe_edit_photo", side_effect=failure),
                patch.object(utils, "_safe_send_photo") as send,
            ):
                try:
                    await utils.edit_panel(bot, worker, "Text", photo="cover", message=target)
                except TelegramNetworkError:
                    pass
                else:
                    raise AssertionError("An uncertain cover edit must not trigger a new send")
                send.assert_not_awaited()

        api.fail_network = False
        before = len(api.calls)
        assert await utils.reset_panel(bot, 17101, worker, panel)
        assert [call.__api_method__ for call in api.calls[before:]] == ["sendRichMessage", "deleteMessage"]
        remember.assert_called_once()

        before = len(api.calls)
        remember.side_effect = OSError("Could not persist panel")
        with patch.object(utils, "_safe_send_message") as send:
            assert await utils.reset_panel(bot, 17101, worker, panel) is False
            assert [call.__api_method__ for call in api.calls[before:]] == ["sendRichMessage"]
            send.assert_not_awaited()
        remember.side_effect = None

        api.reject_rich = True
        with patch.object(utils, "_safe_send_message", return_value=sent) as send:
            full_text = "Long " * 300
            assert await utils.reset_panel(bot, 17101, worker, full_text, photo="cover")
            assert send.await_args.args[2] == full_text
    await bot.session.close()
    print("PASS panel preservation and lossless fallback after uncertain Telegram delivery")


async def checks():
    await renderer_edge_cases()
    await panel_delivery_failures()
    api = RichAPI()
    bot = Bot(os.environ["BOT_TOKEN"], session=api)
    original_bot = app.bot
    app.bot = bot
    fixture.bind(api, 17101, 27101, "rich-interface")
    wid = fixture.repo.snapshot(17101)["worker_id"]
    with db.session() as s, s.begin():
        s.add(db.Worker(tg_id=999, display_name="Owner", is_approved=True))
        offer = db.Offer(title="Проект <&> *тест*", description="Условия <script> & проверка", channel_id=-10017101, price_uah=150, is_open=True)
        s.add(offer)
        s.flush()
        offer_id = offer.id
    try:
        for key in help_posts.POSTS:
            panel = help_posts.post(key)
            CheckedRich(panel.rich_html)
            assert len(panel.encode("utf-16-le")) // 2 < 4096, key
        for actor, route in (
            (999, f"adm_w:{wid}:pg:3"),
            (999, f"adm_offer_detail:{offer_id}:sp:2"),
            (17101, f"offer_open:{offer_id}:page:3"),
            (17101, "ar:home"), (17101, "ar:help"), (17101, "ar:guide"),
            (17101, "ar:rules"), (17101, "hub:main"), (17101, "help:start"), (17101, "help:links"),
            (17101, "help:stats"), (17101, "help:payments"),
        ):
            before = len(rich_calls(api))
            await fixture.feed(bot, actor, route)
            assert len(rich_calls(api)) > before, route
        worker_call = next(c for c in rich_calls(api) if "Карточка траффера" in c.rich_message["html"])
        worker_html = worker_call.rich_message["html"]
        assert "<details>" in worker_html and "<tg-button" in worker_html
        assert "<tg-time" in worker_html
        parsed = CheckedRich(worker_html)
        access_route = f"adm_wr:{wid}:pg:3"
        assert access_route in parsed.callbacks
        picker = f"pa:view:u{wid}:pg:3"
        assert picker not in parsed.callbacks
        first = worker_call.reply_markup.inline_keyboard[0]
        assert [(b.text, b.callback_data) for b in first] == [("◈ Тип доступа", picker)]
        await fixture.feed(bot, 999, picker)
        choices = callbacks(rich_calls(api)[-1].reply_markup)
        assert {k.split(":")[4] for k in choices if ":type:" in k} == {"full", "offers", "funnel"}
        assert all(not data.startswith("adm_war:") for data in parsed.callbacks)
        assert all(not data.startswith("adm_war:") for data in callbacks(worker_call.reply_markup))
        assert "adm_workers:page:3" in callbacks(worker_call.reply_markup)
        await fixture.feed(bot, 999, access_route)
        access_call = next(call for call in reversed(api.calls)
                           if isinstance(call, (EditMessageText, SendMessage)))
        assert "Доступы и лимиты" in access_call.text
        assert any(data.startswith(f"adm_war:{wid}:") and data.endswith(":pg:3")
                   for data in callbacks(access_call.reply_markup))
        assert f"adm_w:{wid}:pg:3" in callbacks(access_call.reply_markup)
        with patch.object(app, "admin_permissions_for", return_value=frozenset({"offers.view"})):
            limited_text, limited_markup = app._build_admin_offer_detail_view(offer_id, viewer_tg_id=17101)
        assert "Цена заказчика" not in limited_text.rich_html
        assert "Экономика" not in limited_text.rich_html
        assert not any(data.startswith(("adm_offer_rename:", "offer_stop:")) for data in CheckedRich(limited_text.rich_html).callbacks)
        # Every fallback action remains reachable in the Rich representation.
        full_text, full_markup = app._build_admin_offer_detail_view(offer_id, viewer_tg_id=999, allow_private_owner_data=True)
        assert callbacks(full_markup) == set(CheckedRich(full_text.rich_html).callbacks) | callbacks(full_text.rich_markup)
        assert "&lt;script&gt;" in full_text.rich_html
        with db.session() as s, s.begin():
            subscriber = db.Offer(
                title="Подписчики на проверке", description="Проверка финала", channel_id=-10017102,
                price_uah=100, billing_basis=app.BILLING_SUBSCRIBER, join_mode="direct", is_open=False,
                stop_at=fixture.now(), finalization_status="review_required", payment_enabled=False,
            )
            queued = db.Offer(
                title="Будущий оффер", description="Ещё не запущен", channel_id=-10017103,
                price_uah=100, is_open=False, auto_start_queued=True, owner_approval_pending=True,
            )
            s.add_all([subscriber, queued])
            s.flush()
            subscriber_id, queued_id = subscriber.id, queued.id
        locked_text, locked_markup = app._build_admin_offer_detail_view(subscriber_id, viewer_tg_id=999)
        CheckedRich(locked_text.rich_html)
        assert "финальный срез подписчиков требует проверки" in locked_text.rich_html.split("<details>", 1)[0]
        assert any(getattr(b, "disabled", None) is not None for row in locked_markup.inline_keyboard for b in row)
        queued_text, _ = app._build_admin_offer_detail_view(queued_id, viewer_tg_id=999, allow_private_owner_data=True)
        CheckedRich(queued_text.rich_html)
        assert "Ожидает подтверждения владельца" in queued_text.rich_html
        print("PASS Rich cards, embedded callbacks, time entities, help and delegated privacy")

        fixture.repo.set_worker_access(999, wid, True, 0)
        for route in ("ar:home", "ar:toggle", "ar:edit:reply_text"):
            await fixture.feed(bot, 17101, route)
            last = rich_calls(api)[-1]
            assert "запретил" in last.rich_message["html"]
            assert any(getattr(b, "disabled", None) is not None and b.callback_data is None for row in last.reply_markup.inline_keyboard for b in row)
        try:
            fixture.repo.change(17101, "enabled", True)
        except ReplyError:
            pass
        else:
            raise AssertionError("Disabled UI must preserve server-side access checks")
        fixture.repo.set_worker_access(999, wid, False, 1)
        assert not fixture.repo.snapshot(17101)["enabled"]
        print("PASS restricted screen, forged callbacks and manual restart after permission restore")

        api.reject_rich = True
        await fixture.feed(bot, 17101, "ar:home")
        ordinary = next(call for call in reversed(api.calls) if isinstance(call, (EditMessageText, SendMessage)))
        assert "Автоответчик" in ordinary.text
        assert {"ar:edit:reply_text", "ar:links:0", "ar:settings", "ar:preview"} <= callbacks(ordinary.reply_markup)
        api.reject_rich = False
        with db.session() as s:
            worker = s.get(db.Worker, wid)
            text, markup = app._build_payout_selection_panel(s, wid)
            assert any(getattr(b, "disabled", None) is not None for row in markup.inline_keyboard for b in row)
        panel = rich_ui.RichPanel("Текст", "<h2>Текст</h2>")
        message = Message.model_validate({"message_id": 800, "date": 1, "chat": {"id": 17101, "type": "private"}, "text": "Панель"}, context={"bot": bot})
        await utils.edit_panel(bot, worker, panel, markup, parse_mode="HTML", message=message, photo="file-photo")
        payload = rich_calls(api)[-1].rich_message
        assert payload["media"][0]["media"]["media"] == "file-photo"
        assert payload["media"][0]["media"]["type"] == "photo"
        assert 'src="tg://photo?id=panel_cover"' in payload["html"]
        api.fail_network = True
        before = len(api.calls)
        try:
            await utils.edit_panel(bot, worker, panel, markup, parse_mode="HTML", message=message)
        except TelegramNetworkError:
            pass
        else:
            raise AssertionError("An uncertain send must not trigger a duplicate fallback")
        assert len(api.calls) == before + 1
        api.fail_network = False
        attempts = []
        with patch.object(utils, "_safe_send_photo", side_effect=TelegramBadRequest(
            method=SendMessage(chat_id=17101, text="x"), message="wrong file identifier/HTTP URL specified",
        )):
            orig_make_request = api.make_request

            async def reject_broken_cover_rich(bot_arg, method_arg, timeout=None):
                rm = getattr(method_arg, "rich_message", None)
                if isinstance(rm, dict):
                    attempts.append((method_arg.__api_method__, bool(rm.get("media"))))
                    if rm.get("media"):
                        raise TelegramBadRequest(method=method_arg, message="RICH_MESSAGE_DOCUMENT_INVALID")
                return await orig_make_request(bot_arg, method_arg, timeout)

            with patch.object(api, "make_request", side_effect=reject_broken_cover_rich):
                before_calls = len(rich_calls(api))
                await utils.edit_panel(bot, worker, panel, markup, parse_mode="HTML", message=message, photo="broken-cover-id")
                recovered = rich_calls(api)[before_calls:]
                assert len(recovered) == 1 and recovered[-1].rich_message.get("media") is None
                assert await utils.reset_panel(bot, 17101, worker, panel, markup, photo="broken-cover-id") is True
                recovered_reset = rich_calls(api)[before_calls:]
                assert len(recovered_reset) == 2 and recovered_reset[-1].rich_message.get("media") is None
        assert attempts == [
            ("editMessageText", True), ("editMessageText", False),
            ("sendRichMessage", True), ("sendRichMessage", False),
        ]
        print("PASS complete fallback, unavailable payouts, cover media and no duplicates after network error")

        attack = app._md_escape('<script>" & *bad* _name_ [x](https://x)')
        converted = rich_ui.legacy_html(attack)
        assert "<script>" not in converted and "<a " not in converted and "<b>" not in converted
        stamp = datetime(2026, 11, 5, 12, 30, tzinfo=timezone.utc)
        dates = rich_ui.markdown_card("Title\n05.11.2026 12:30", None, sections={}, times=((stamp, "05.11.2026 12:30"), (stamp, "05.11.2026 12:30")))
        CheckedRich(dates.rich_html)
        assert dates.rich_html.count("<tg-time") == 1
        native = Message.model_validate({
            "message_id": 900, "date": 1, "chat": {"id": 17101, "type": "private"},
            "rich_message": {"blocks": [
                {"type": "details", "summary": "Статистика", "blocks": [
                    {"type": "paragraph", "text": ["Всего заявок: ", {"type": "bold", "text": "123"}]},
                ]},
            ]},
        })
        assert app._extract_offer_links_total_from_text(rich_ui.panel_text(native)) == 123
        profile = fixture.repo.snapshot(17101)
        for enabled, can_reply in ((True, True), (True, False), (False, False)):
            data = {
                **profile, "enabled": enabled, "can_reply": can_reply,
                "account_name": "<&>" * 100, "reply_text": "<&>" * 1300,
                "button_url": "https://example.test/" + "&" * 2000,
                "people": 10**9, "answered": 10**8, "sent": 10**10,
            }
            large = fixture.fixture.ui.rich_dashboard(data)
            CheckedRich(large.rich_html)
            assert "<script>" not in large.rich_html and "&lt;" in large.rich_html
            assert len(large.encode("utf-16-le")) // 2 < 4096
            if enabled:
                assert any(cb.startswith("ar:run:0:") for cb in callbacks(large.rich_markup)), "Pause must remain reachable even if connection rights are lost"
        group_message = Message.model_validate({
            "message_id": 901, "date": 1,
            "chat": {"id": -10017104, "type": "supergroup", "title": "Group"},
            "from_user": {"id": 17101, "is_bot": False, "first_name": "Worker"},
            "text": "/help",
        }, context={"bot": bot})
        class State:
            async def clear(self):
                pass
        api.fail_network = False
        await app.cmd_help(group_message, State())
        assert isinstance(api.calls[-1], SendMessage) and api.calls[-1].chat_id == -10017104
        print("RICH_INTERFACE_OK")
    finally:
        app.bot = original_bot
        await bot.session.close()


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
