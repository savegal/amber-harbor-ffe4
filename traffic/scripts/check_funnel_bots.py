"""Exercise funnel routing, billing evidence and token replacement against isolated SQL."""

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch
import os
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
scratch = TemporaryDirectory(prefix="funnel-check-")
os.environ.update(
    PROXIMA_DISABLE_DOTENV="true",
    DATABASE_URL=os.environ.get("FUNNEL_TEST_DATABASE_URL") or f"sqlite:///{(Path(scratch.name) / 'check.db').as_posix()}",
    BOT_TOKEN="123456:" + "A" * 35,
    ADMIN_IDS="9000",
)

from aiogram import Bot, Dispatcher
from aiogram.client.session.base import BaseSession
from aiogram.exceptions import (
    TelegramBadRequest, TelegramForbiddenError, TelegramNetworkError, TelegramRetryAfter, TelegramUnauthorizedError,
)
from aiogram.methods import AnswerCallbackQuery, DeleteMessage, EditMessageText, GetUpdates, SendMessage, SendPhoto
from aiogram.types import Message, Update
from sqlalchemy import create_engine, select, update

import db
from autoresponder_models import ReplyAccount, ReplyLinkAutomation, ReplyProfile
from autoresponder_service import ReplyError, Repository
from funnel_dialog import (
    Screen, _clip, admin_action, admin_prompt, display_text, due_reminders, duplicate_notice,
    record_exposure, reminder_result, send_screen, viewer_action,
)
from funnel_dialog import RESTRICTED as FUNNEL_RESTRICTED
from funnel_editor import content_warning, default_words, replace_words, style_post
from funnel_hub_ui import mutate_worker, owner_mutate, register, worker_card
from funnel_models import (
    Funnel, FunnelBot, FunnelBroadcast, FunnelBroadcastDelivery, FunnelExposure, FunnelMedia,
    FunnelOutbox, FunnelTemplate, FunnelViewer,
)
from funnel_delivery import deliver_broadcast, deliver_outbox, send_payload
from funnel_runner import missing_schema_items, poll_bot, wait_for_schema
from funnel_service import change_status, check_route_status, default_config, report, report_days, report_offers, route, save_identity
from hub_features import disabled_feature_for_callback
from notifier_control import encrypt_token
from offer_tool_links import assignment, provision
from rich_ui import EditRichMessage
from traffic_link_policy import (
    RESTRICTED, access, allows_input, clean_saved_settings, clean_snapshot, known_urls,
    snapshot_references, store_subscriptions,
)
from transition_posts import snapshot_fingerprint, snapshot_json, utf16_length
from transition_runtime import clean_transition_links, record_channel_post, validate_binding_snapshot_tx


class Telegram:
    def __init__(self):
        self.calls = []

    async def create_chat_invite_link(self, **kwargs):
        self.calls.append(kwargs)
        return SimpleNamespace(invite_link=f"https://t.me/+abc{len(self.calls)}",
                               creates_join_request=kwargs["creates_join_request"])


async def click_hub_funnel():
    worker_tg_id, owner_tg_id, candidate_id = 9010, 9000, 124010
    token = f"{candidate_id}:" + "C" * 35
    with db.session() as s, s.begin():
        worker = db.Worker(tg_id=worker_tg_id, is_approved=True, display_name="Worker")
        owner = db.Worker(tg_id=owner_tg_id, is_approved=True, display_name="Owner")
        s.add_all([worker, owner])
        s.flush()
        worker_id = worker.id

    class HubAPI(BaseSession):
        def __init__(self):
            super().__init__()
            self.calls = []
            self.panels = {}
            self.rich_enabled = False

        async def make_request(self, bot, method, timeout=None):
            self.calls.append(method)
            if isinstance(method, (AnswerCallbackQuery, DeleteMessage)):
                return True
            if isinstance(method, EditRichMessage):
                if not self.rich_enabled:
                    raise TelegramBadRequest(method=method, message="Rich view is unavailable")
                reply = Message.model_validate({
                    "message_id": method.message_id, "date": 1, "chat": {"id": method.chat_id, "type": "private"},
                    "rich_message": {"blocks": []}, "reply_markup": method.reply_markup,
                })
                self.panels[method.chat_id] = reply
                return reply
            if isinstance(method, (EditMessageText, SendMessage)):
                reply = Message.model_validate({
                    "message_id": method.message_id if isinstance(method, EditMessageText) else 500 + len(self.calls),
                    "date": 1, "chat": {"id": method.chat_id, "type": "private"},
                    "text": method.text, "reply_markup": method.reply_markup,
                })
                self.panels[method.chat_id] = reply
                return reply
            raise AssertionError(f"Unexpected method: {type(method).__name__}")

        async def close(self):
            pass

        async def stream_content(self, *args, **kwargs):
            if False:
                yield b""

    class Candidate:
        @asynccontextmanager
        async def context(self):
            yield self

        async def get_me(self, **kwargs):
            return SimpleNamespace(id=candidate_id, username="clicked_funnel_bot")

        async def get_webhook_info(self, **kwargs):
            return SimpleNamespace(url="")

    api = HubAPI()
    dispatcher = Dispatcher()
    register(dispatcher, lambda tg_id: tg_id == owner_tg_id)
    serial = 0
    async with Bot(os.environ["BOT_TOKEN"], session=api).context() as bot:
        async def event(uid, *, route=None, text=None):
            nonlocal serial
            serial += 1
            actor = {"id": uid, "is_bot": False, "first_name": "Test user"}
            message = {"message_id": serial, "date": 1, "chat": {"id": uid, "type": "private"},
                       "from": actor, "text": text or "Menu"}
            if route is None:
                payload = {"message": message}
            else:
                current = api.panels.get(uid)
                if current:
                    message = current.model_dump(mode="json", by_alias=True, exclude_none=True)
                payload = {"callback_query": {"id": str(serial), "from": actor, "chat_instance": str(uid),
                                                  "message": message, "data": route}}
            await dispatcher.feed_update(bot, Update.model_validate({"update_id": serial, **payload}))

        async def press(uid, prefix):
            panel = api.panels[uid]
            route, = [item.callback_data for row in panel.reply_markup.inline_keyboard for item in row
                      if (item.callback_data or "").startswith(prefix)]
            await event(uid, route=route)

        await event(worker_tg_id, route="fb:home")
        assert "ТЕХНИЧЕСКОГО АККАУНТА" in api.panels[worker_tg_id].text
        await press(worker_tg_id, "fb:token")
        await event(worker_tg_id, text="invalid")
        assert "@BotFather" in api.panels[worker_tg_id].text
        with patch("funnel_hub_ui.create_telegram_bot", return_value=Candidate()):
            await event(worker_tg_id, text=token)
        assert "@clicked_funnel_bot" in api.panels[worker_tg_id].text
        assert any(isinstance(call, DeleteMessage) for call in api.calls)
        assert all(token not in (getattr(call, "text", "") or "") for call in api.calls)
        with db.session() as s:
            assert s.get(FunnelBot, candidate_id).ciphertext != token
        await press(worker_tg_id, "fb:pause:")
        assert "на паузе" in api.panels[worker_tg_id].text
        metrics = {
            "Запустили": [1286, 1526, 1526], "Продолжили": [546, 702, 702],
            "Завершили этапы": [130, 168, 168], "Получили напоминание": [422, 462, 462],
            "Заявки по показанной ссылке": [688, 885, 885], "Подписчики сейчас": [0, 0, 0],
        }
        with patch("funnel_hub_ui.report", return_value=metrics):
            await press(worker_tg_id, "fb:stats")
            fallback = api.panels[worker_tg_id].text
            assert "Статистика воронки" in fallback and "688 / 885 / 885" in fallback
            api.rich_enabled = True
            await event(worker_tg_id, route="fb:stats")
            panel = api.calls[-1].rich_message["html"]
            assert panel.count("<table ") == 2
            assert all(f"<th>{period}</th>" in panel for period in ("Сегодня", "7 дней", "Всё время"))
            assert "1\u00a0286" in panel and "<td>Заявки</td>" in panel and "Подписчики сейчас" not in panel
            await press(worker_tg_id, "fb:days:7")
            assert "По дням" in api.calls[-1].rich_message["html"]
            assert api.calls[-1].rich_message["html"].count("<tr>") == 8
            api.rich_enabled = False
            await press(worker_tg_id, "fb:days:30")
            assert "По дням" in api.panels[worker_tg_id].text
            await press(worker_tg_id, "fb:days:30:1")
            assert "Старше" in str(api.panels[worker_tg_id].reply_markup)

        await event(worker_tg_id, route="afb:home")
        assert api.calls[-1].show_alert and api.calls[-1].text == "Доступ владельца."
        await event(owner_tg_id, route="afb:home")
        await press(owner_tg_id, f"afb:worker:{worker_id}")
        await press(owner_tg_id, f"afb:access:{worker_id}:")
        assert "запрещён" in api.panels[owner_tg_id].text
        await press(owner_tg_id, f"afb:unlink:{worker_id}")
        await press(owner_tg_id, f"afb:detach:{worker_id}:")
        with db.session() as s:
            assert s.get(Funnel, worker_id).bot_id is None
            assert s.get(FunnelBot, candidate_id).status == "archived"
    await dispatcher.storage.close()


async def check_polling(bot_id, link_id):
    viewer = {"id": 9991, "is_bot": False, "first_name": "Viewer"}

    def message(update_id, data):
        return {"message_id": update_id, "date": 1, "chat": {"id": viewer["id"], "type": "private"},
                "from": viewer, **data}

    def photo(index, album=None):
        data = {"photo": [{"file_id": "mock-photo", "file_unique_id": "same", "width": 10, "height": 10}]}
        if album:
            data["media_group_id"] = album
        return Update.model_validate({"update_id": index, "message": message(index, data)})

    class Polling:
        def __init__(self):
            self.output = []

        @asynccontextmanager
        async def context(self):
            yield self

        async def set_my_commands(self, commands):
            assert [command.command for command in commands] == ["start"]

        async def get_updates(self, *, offset, **kwargs):
            if offset is None:
                assert kwargs["timeout"] == 1
                start = message(100, {"text": "/start"})
                callback = {"id": "go", "chat_instance": "chat", "from": viewer, "message": start,
                            "data": f"fv:next:{link_id}"}
                return [Update.model_validate(payload) for payload in (
                    {"update_id": 100, "message": start}, {"update_id": 101, "callback_query": callback},
                )] + [photo(102), *[photo(index, "duplicates") for index in range(103, 108)]]
            assert offset == 108 and kwargs["timeout"] == 10
            raise TelegramUnauthorizedError(GetUpdates(), "synthetic revoked token")

        async def send_message(self, chat_id, text, **kwargs):
            self.output.append(text)

        async def answer_callback_query(self, *args, **kwargs):
            pass

    api = Polling()
    ciphertext = encrypt_token(f"{bot_id}:" + "B" * 35, os.environ["BOT_TOKEN"])
    with patch("funnel_runner.create_telegram_bot", return_value=api):
        await poll_bot(bot_id, 1, 9001, ciphertext, None, asyncio.to_thread)
    assert api.output.count("⚠️ 5 скриншот(ов) не принято — повтор.") == 1, api.output
    with db.session() as s:
        assert s.get(FunnelBot, bot_id).offset == 108
        assert s.get(FunnelBot, bot_id).status == "invalid"


async def click_funnel_admin(bot_id, worker_id):
    owner = {"id": 9001, "is_bot": False, "first_name": "Worker"}
    api = SimpleNamespace(panel=None, message_id=600, serial=200, answers=[], edit_error=None,
                          sends=0, failure=None, finished=False)

    def event(*, text=None, prefix=None, direct=None, actor=owner, entities=None, filename=None):
        api.serial += 1
        message = {"message_id": api.serial, "date": 1, "chat": {"id": actor["id"], "type": "private"},
                   "from": actor}
        if filename:
            document = {"file_id": "comments", "file_unique_id": "comments1", "file_name": filename}
            return Update.model_validate({"update_id": api.serial, "message": {**message, "document": document}})
        if text is not None:
            return Update.model_validate({"update_id": api.serial, "message": {**message, "text": text, "entities": entities}})
        if actor == owner:
            message = api.panel.model_dump(mode="json", by_alias=True, exclude_none=True)
        data = direct if direct else button(prefix)
        return Update.model_validate({"update_id": api.serial, "callback_query": {
            "id": str(api.serial), "from": actor, "chat_instance": str(actor["id"]), "message": message, "data": data,
        }})

    def button(prefix):
        routes = [item.callback_data for row in api.panel.reply_markup.inline_keyboard for item in row
                  if item.callback_data]
        if prefix in routes:
            return prefix
        matches = [route for route in routes if route.startswith(prefix)]
        assert len(matches) == 1, (prefix, matches)
        return matches[0]

    def config():
        with db.session() as s:
            return s.get(Funnel, worker_id).config

    def edit_posts():
        yield event(prefix="fa:intro")
        copied = {b.copy_text.text for row in api.panel.reply_markup.inline_keyboard for b in row if b.copy_text}
        assert {"{offer_link}", "{offer_action}", "{tasks_hint}", "{tasks_button}"} <= copied
        yield event(text="example.org", entities=[{"type": "bold", "offset": 0, "length": 3}])
        assert FUNNEL_RESTRICTED in api.panel.text and "TikTok" not in api.panel.text
        yield event(text="  🎁 Заголовок\nТекст <b>&</b> {offer_link}  ",
                    entities=[{"type": "bold", "offset": 5, "length": 9}])
        assert config()["intro"] == "🎁 **Заголовок**\nТекст <b>&</b> {offer_link}", config()["intro"]
        yield event(prefix="fa:preview:intro:entry")
        assert "<b>Заголовок</b>" in api.panel.text and "&lt;b&gt;&amp;&lt;/b&gt;" in api.panel.text
        yield event(prefix="fa:intro:")
        yield event(prefix="fa:style:intro:plain:")
        assert "**" in config()["intro"] and "<b>Заголовок</b>" not in api.panel.text
        stale = button("fa:format:intro:plain:")
        yield event(direct=stale)
        assert config()["intro"] == "🎁 Заголовок\nТекст <b>&</b> {offer_link}"
        yield event(prefix="fa:intro")
        yield event(prefix="fa:style:intro:title:")
        yield event(prefix="fa:format:intro:title:")
        assert config()["intro"].startswith("**🎁 Заголовок**\nТекст")
        yield event(direct=stale)
        assert "уже изменились" in api.panel.text and config()["intro"].startswith("**🎁")
        yield event(prefix="fa:home")
        yield event(prefix="fa:entry")
        yield event(prefix="fa:intro")
        long = "📷 **Фото**\n" + "данные " * 45 + "<длинный текст>"
        yield event(text=long)
        yield event(prefix="fa:intro")
        yield event(prefix="fa:source:intro:")
        assert "<pre>📷 **Фото**" in api.panel.text and "&lt;длинный текст&gt;</pre>" in api.panel.text
        yield event(text="Скопировано")
        assert config()["intro"] == "Скопировано"

    def edit_comments():
        assert "по умолчанию · 1, 2, 3" in api.panel.text and "слова для поиска · 2, 3" in api.panel.text
        assert "по умолчанию" in worker_card(owner["id"], "home")[1]
        yield event(text="/start admin_comments")
        assert "Обязательно" in api.panel.text and "Этап 3" in api.panel.text
        yield event(prefix="fa:field:0:phrases:")
        assert "заменят примеры" in api.panel.text
        yield event(text="  СКИНУЛИ   В ШАПКЕ ")
        assert "пример по умолчанию" in api.panel.text and config()["stages"][0] == default_config()["stages"][0]
        yield event(text="Первый вариант\nНовая строка\nновая   строка")
        assert "Пропущено повторов · 1" in api.panel.text and "по умолчанию" not in api.panel.text
        assert button("fa:field:1:phrases:")
        yield event(prefix="fa:field:0:phrases:add:")
        assert "дополнят" in api.panel.text
        yield event(prefix="fa:variants:0:0:")
        yield event(prefix="fa:variant:0:0:")
        yield event(text="НОВАЯ строка")
        assert "уже есть" in api.panel.text
        yield event(text="Один\nДва")
        assert "одну строку" in api.panel.text
        yield event(text="Мой ответ")
        assert config()["stages"][0]["phrases"] == ["Мой ответ", "Новая строка"]
        yield event(prefix="fa:variant:0:1:")
        yield event(prefix="fa:remove_confirm:0:1:")
        assert len(config()["stages"][0]["phrases"]) == 2
        yield event(prefix="fa:remove:0:1:")
        assert config()["stages"][0]["phrases"] == ["Мой ответ"]
        yield event(text="/admin")
        for index in (1, 2):
            yield event(prefix="fa:comments")
            yield event(prefix=f"fa:field:{index}:words:")
            yield event(text="Мой запрос\nИ ещё один")
            stage = config()["stages"][index]
            assert "«Мой запрос»" in stage["text"] and "«И ещё один»" in stage["text"] and not default_words(stage)
            assert "{comment}" in stage["text"]
            yield event(prefix=f"fa:field:{index}:phrases:")
            if index == 1:
                yield event(filename="comments.csv")
                assert ".txt" in api.panel.text
                yield event(filename="comments.txt")
                assert config()["stages"][index]["phrases"] == ["Вариант этапа 2", "Второй вариант"]
                yield event(prefix="fa:field:2:phrases:")
                assert "Этап 3" in api.panel.text
            else:
                yield event(text="Вариант этапа 3")
                assert button("fa:preview")
            yield event(text="/admin")
        assert "Проверьте этапы" not in api.panel.text and "Проверьте этапы" not in worker_card(owner["id"], "home")[1]
        yield event(prefix="fa:stats:7")
        assert "Новые посетители" in api.panel.text
        yield event(prefix="fa:progress:7")
        assert "нет людей с незавершёнными заданиями" in api.panel.text
        with db.session() as s:
            link_id = s.get(FunnelViewer, (bot_id, 9901, False)).assigned_link_id
        assert "Этап 1" in viewer_action(bot_id, 1, 9901, 3, f"next:{link_id}").text
        yield event(prefix="fa:progress:7")
        assert "Этап 1 · <b>1</b>" in api.panel.text
        yield event(prefix="fa:stats:7")
        yield event(prefix="fa:days:7")
        yield event(prefix="fa:days:30")
        yield event(prefix="fa:days:30:1")
        assert "Первые запуски · Заявки" in api.panel.text
        yield event(prefix="fa:home")

    def scenario():
        yield event(direct="fa:home", actor={**owner, "id": 9002})
        assert api.answers[-1]["show_alert"] and api.panel is None
        for payload in ("admin_comments", "admin_preview"):
            yield event(text=f"/start {payload}", actor={**owner, "id": 9002})
            assert api.panel.text == "Пока недоступно."
        yield event(text="/start admin_preview")
        assert "Предпросмотр" in api.panel.text and "с другого аккаунта" in api.panel.text
        yield event(text="/admin")
        assert "Выдача включена" in api.panel.text
        assert any(b.url == "https://t.me/test_hub_bot" for row in api.panel.reply_markup.inline_keyboard for b in row)
        yield event(prefix="fa:template")
        yield event(prefix="fa:save_template:")
        assert "Шаблон сохранён" in api.panel.text
        yield event(prefix="fa:home")
        yield from edit_comments()
        previous = api.panel.message_id
        api.edit_error = TelegramBadRequest(EditMessageText(text="menu"), "message to edit not found")
        yield event(prefix="fa:entry")
        assert api.panel.message_id != previous and "Первый экран" in api.panel.text
        previous = api.panel.message_id
        yield event(prefix="fa:preview:intro:entry")
        assert api.panel.message_id == previous and "Кнопки ·" in api.panel.text
        yield event(prefix="fa:entry")
        yield from edit_posts()
        yield event(prefix="fa:intro")
        yield event(text="Приветствие https://unknown.example.org")
        assert FUNNEL_RESTRICTED in api.panel.text and "TikTok" not in api.panel.text
        yield event(text="Приветствие без ссылки")
        assert "Сохранено" in api.panel.text
        yield event(prefix="fa:intro")
        yield event(text="Новое приветствие {offer_link}")
        assert "Первый экран" in api.panel.text and "Сохранено" in api.panel.text
        assert config()["intro"] == "Новое приветствие {offer_link}"
        with db.session() as s:
            assert s.get(FunnelViewer, (bot_id, 9901, False)).config["intro"] == default_config()["intro"]
        yield event(prefix="fa:intro_button")
        yield event(prefix="fa:entry")
        assert "Первый экран" in api.panel.text and config()["intro_button"] == default_config()["intro_button"]
        yield event(prefix="fa:home")
        yield event(prefix="fa:finish")
        yield event(prefix="fa:delay")
        assert config()["delay"] == 60
        yield event(prefix="fa:set_delay:30:")
        assert "30 мин" in api.panel.text and config()["delay"] == 30
        yield event(prefix="fa:home")
        yield event(prefix="fa:stages")
        yield event(prefix="fa:new:")
        assert "Этап 4 из 4" in api.panel.text
        yield event(prefix="fa:field:3:photos:")
        yield event(prefix="fa:set_photos:3:5:")
        assert config()["stages"][3]["photos"] == 5
        yield event(prefix="fa:field:3:photos:")
        yield event(text="21")
        assert "от 0 до 20" in api.panel.text
        yield event(text="2")
        assert config()["stages"][3]["photos"] == 2
        yield event(prefix="fa:field:3:phrases:")
        yield event(text="\n".join(f"{i:02d} " + "ф" * 197 for i in range(25)))
        yield event(prefix="fa:field:3:phrases:")
        assert len(api.panel.text) < 2200 and "…" in api.panel.text
        yield event(prefix="fa:variants:3:0:")
        yield event(prefix="fa:variants:3:1:")
        yield event(prefix="fa:variant:3:8:")
        yield event(text="Исправлено")
        assert config()["stages"][3]["phrases"][8] == "Исправлено"
        yield event(prefix="fa:stage:3:")
        assert "Список не вставлен" in api.panel.text
        yield event(prefix="fa:insert:3:")
        assert config()["stages"][3]["text"].endswith("\n\n{comment}")
        yield event(prefix="fa:field:3:text:")
        assert any(b.copy_text and b.copy_text.text == "{comment}" for row in api.panel.reply_markup.inline_keyboard for b in row)
        yield event(prefix="fa:style:3:bold:")
        yield event(prefix="fa:format:3:bold:")
        assert config()["stages"][3]["text"].startswith("**") and "**{comment}**" not in config()["stages"][3]["text"]
        yield event(prefix="fa:field:3:phrases:")
        yield event(prefix="fa:stage:3:")
        yield event(prefix="fa:preview:stage:3:card:")
        assert "Предпросмотр" in api.panel.text
        yield event(prefix="fa:stage:3:")
        yield event(prefix="fa:drop_confirm:3:")
        stale_delete = button("fa:drop:3:")
        assert len(config()["stages"]) == 4
        yield event(prefix="fa:stage:3:")
        yield event(prefix="fa:move:3:up:")
        assert config()["stages"][2]["photos"] == 2 and "Этап 3 из 4" in api.panel.text
        yield event(direct=stale_delete)
        assert "Настройки уже изменились" in api.panel.text and len(config()["stages"]) == 4
        yield event(prefix="fa:stages")
        yield event(prefix="fa:stage:2:")
        yield event(prefix="fa:drop_confirm:2:")
        yield event(prefix="fa:drop:2:")
        assert len(config()["stages"]) == 3
        yield event(prefix="fa:home")
        yield event(prefix="fa:template")
        assert "Текущие настройки отличаются" in api.panel.text
        yield event(prefix="fa:reset_confirm")
        assert config()["delay"] == 30
        yield event(prefix="fa:reset:v:")
        assert config() == default_config()
        assert "Проверьте этапы" in api.panel.text
        with db.session() as s:
            assert s.get(FunnelTemplate, worker_id).config == default_config()
        yield event(prefix="fa:home")
        yield event(prefix="fa:preview")
        sends = api.sends
        yield event(prefix="fa:test")
        assert api.sends == sends + 1 and "Предпросмотр" in api.panel.text
        yield event(prefix="fv:next:")
        assert "Этап 1" in api.panel.text
        yield event(prefix="fa:preview")
        assert "Пройти как посетитель" in " ".join(
            b.text for row in api.panel.reply_markup.inline_keyboard for b in row)
        with db.session() as s:
            assert s.get(FunnelViewer, (bot_id, owner["id"], True)) is not None
            assert not s.scalar(select(FunnelExposure).where(FunnelExposure.user_id == owner["id"]))
        yield event(prefix="fa:home")
        yield event(prefix="fa:stages")
        yield event(prefix="fa:new:")
        assert len(config()["stages"]) == 4

    class Polling:
        @asynccontextmanager
        async def context(self):
            yield self

        async def set_my_commands(self, commands):
            pass

        async def get_updates(self, **kwargs):
            try:
                return [next(steps)]
            except StopIteration:
                api.finished = True
            except Exception as exc:
                api.failure = exc
            raise asyncio.CancelledError

        async def download(self, file_id, *, destination):
            assert file_id == "comments"
            destination.write("Вариант этапа 2\r\nВторой вариант".encode("utf-8-sig"))

        async def answer_callback_query(self, _id, text=None, **kwargs):
            api.answers.append({"text": text, **kwargs})

        async def edit_message_text(self, text, *, chat_id, message_id, reply_markup, **kwargs):
            if api.edit_error:
                error, api.edit_error = api.edit_error, None
                raise error
            self.show(text, chat_id, message_id, reply_markup)

        async def send_message(self, chat_id, text, *, reply_markup=None, **kwargs):
            api.message_id += 1
            api.sends += 1
            self.show(text, chat_id, api.message_id, reply_markup)

        def show(self, text, chat_id, message_id, reply_markup):
            assert len(text.encode("utf-16-le")) // 2 <= 4096
            if reply_markup:
                assert all(len((b.callback_data or "").encode()) <= 64 for row in reply_markup.inline_keyboard for b in row)
            api.panel = Message.model_validate({"chat": {"id": chat_id, "type": "private"}, "message_id": message_id,
                                                "date": 1, "text": text, "reply_markup": reply_markup})

    steps = scenario()
    ciphertext = encrypt_token(f"{bot_id}:" + "B" * 35, os.environ["BOT_TOKEN"])
    bot = Polling()
    with patch("funnel_runner.create_telegram_bot", return_value=bot):
        try:
            await asyncio.wait_for(poll_bot(bot_id, 1, owner["id"], ciphertext, None, asyncio.to_thread,
                                           hub_url="https://t.me/test_hub_bot"), timeout=120)
        except asyncio.CancelledError:
            pass
    if api.failure:
        raise api.failure
    assert api.finished
    sends = api.sends
    api.edit_error = TelegramNetworkError(EditMessageText(text="menu"), "temporary failure")
    try:
        await send_screen(bot, event(direct="fa:home"), Screen("Настройки"))
    except TelegramNetworkError:
        pass
    else:
        raise AssertionError("An uncertain edit must not trigger a replacement message")
    assert api.sends == sends
    print("PASS: admin clicks, comment lists, words, native bold, previews, reports, stale controls and templates")


async def check_subscription_links(bot_id, worker_id, offer_url):
    paid_link = "https://external.example.com/path"
    second_link = "another.example.org/click"
    reply = Repository()
    now = int(time.time())
    owner_id = 9000
    worker_tg = 9001
    snapshot = {
        "kind": "text", "text": f"🙂 Текст {offer_url}\n@random_user {second_link} Кнопка",
        "entities": [
            {"type": "bold", "offset": utf16_length("🙂 "), "length": utf16_length("Текст")},
            {"type": "text_link",
             "offset": utf16_length(f"🙂 Текст {offer_url}\n@random_user {second_link} "),
             "length": utf16_length("Кнопка"), "url": paid_link},
        ],
        "reply_markup": {"inline_keyboard": [[{"text": "Внешняя", "url": paid_link}]]},
    }

    def save_funnel_intro(text):
        args = ["intro"]
        revision, _ = admin_prompt(bot_id, 1, worker_tg, args)
        return admin_action(bot_id, 1, worker_tg, args, expected=revision, value=text)

    def can_bind():
        with db.session() as s:
            return validate_binding_snapshot_tx(s, worker_id, snapshot)[0]

    def checked_reply_rejection(field, value):
        try:
            reply.change(worker_tg, field, value)
        except ReplyError as exc:
            assert str(exc) == RESTRICTED
        else:
            raise AssertionError("External traffic link accepted without a subscription")

    store_subscriptions({})
    with db.session() as s:
        assert access(s, owner_id).active
        assert allows_input(s, s.get(db.Worker, worker_id), (offer_url,))
        owner = s.scalar(select(db.Worker).where(db.Worker.tg_id == owner_id))
        assert allows_input(s, owner, (f"{paid_link} @random_user",))
        assert validate_binding_snapshot_tx(s, owner.id, snapshot)[0]
    reply.change(owner_id, "button_url", paid_link)
    checked_reply_rejection("reply_text", second_link)
    checked_reply_rejection("reply_text", "@random_user")
    checked_reply_rejection("button_url", paid_link)
    assert save_funnel_intro(f"{{offer_link}} {paid_link}").retry_input
    assert not can_bind()

    store_subscriptions({str(worker_tg): now + 600})
    assert not save_funnel_intro(f"Оффер {{offer_link}} {paid_link} @random_user").retry_input
    revision, _ = admin_prompt(bot_id, 1, worker_tg, ["custom_url"])
    assert not admin_action(bot_id, 1, worker_tg, ["custom_url"], expected=revision, value=paid_link).retry_input
    assert can_bind()
    reply.change(worker_tg, "reply_text", f"Смотри {paid_link} и {second_link} @random_user")
    reply.change(worker_tg, "button_url", paid_link)
    paid_intro = viewer_action(bot_id, 1, 9888, 1, "start")
    assert paid_link in paid_intro.text
    assert paid_intro.markup.inline_keyboard[0][0].url == paid_link
    with db.session() as s, s.begin():
        transition = s.scalar(select(db.TransitionChannel).where(db.TransitionChannel.worker_id == worker_id))
        transition.binding_pending = False
        transition.snapshot_json = snapshot_json(snapshot)
        transition.content_fingerprint = snapshot_fingerprint(snapshot)
        transition_id = transition.id
        channel_id, message_id = transition.channel_id, transition.message_id
        current = s.get(Funnel, worker_id).config
        saved = s.get(FunnelTemplate, worker_id)
        saved.config = {**current, "stages": default_config()["stages"]}

    store_subscriptions({str(worker_tg): now - 3540}, checked_at=now)
    with db.session() as s:
        assert access(s, worker_tg, timestamp=now).grace
        assert not access(s, worker_tg, timestamp=now + 60).existing_allowed
    assert paid_link in viewer_action(bot_id, 1, 9888, 2, "start").text
    assert save_funnel_intro(f"{{offer_link}} {second_link}").retry_input
    assert clean_saved_settings() == 0
    assert reply.snapshot(worker_tg)["button_url"] == paid_link
    new_grace_link = "https://third.example.net/new"
    record_channel_post(channel_id=channel_id, message_id=message_id,
                        snapshot={**snapshot, "text": snapshot["text"] + "\n" + new_grace_link})

    class GraceTransitionAPI:
        async def edit_message_text(self, **kwargs):
            assert new_grace_link not in kwargs["text"]
            assert second_link in kwargs["text"]
            assert kwargs["reply_markup"].inline_keyboard[0][0].url == paid_link

    await clean_transition_links(GraceTransitionAPI(), 0)
    with db.session() as s:
        assert new_grace_link not in s.get(db.TransitionChannel, transition_id).snapshot_json
    store_subscriptions({str(worker_tg): now + 7200})
    assert clean_saved_settings() == 0
    assert paid_link in viewer_action(bot_id, 1, 9888, 3, "start").text

    store_subscriptions({})
    assert clean_saved_settings() == 0
    with db.session() as s:
        assert paid_link not in s.get(FunnelTemplate, worker_id).config["intro"]
        assert paid_link not in s.get(Funnel, worker_id).config["intro"]
        cleaned = clean_snapshot(snapshot, known_urls(s, worker_id), offer_url)
        assert list(snapshot_references(cleaned)) and set(snapshot_references(cleaned)) == {offer_url}
        assert cleaned["entities"] == [{"type": "bold", "offset": 3, "length": 5}]
    assert reply.snapshot(worker_tg)["button_url"] == offer_url
    assert "@random_user" not in reply.snapshot(worker_tg)["reply_text"]
    assert reply.snapshot(owner_id)["button_url"] == paid_link
    renewed = viewer_action(bot_id, 1, 9888, 4, "start")
    assert paid_link not in renewed.text and renewed.markup.inline_keyboard[0][0].url == offer_url

    class TransitionAPI:
        async def edit_message_text(self, **kwargs):
            assert kwargs["text"].startswith("🙂 Текст ")
            assert offer_url in kwargs["text"]
            assert "@random_user" not in kwargs["text"] and second_link not in kwargs["text"]
            assert len(kwargs["entities"]) == 1 and kwargs["entities"][0].type == "bold"

    await clean_transition_links(TransitionAPI(), 0)
    with db.session() as s:
        assert paid_link not in s.get(db.TransitionChannel, transition_id).snapshot_json
        assert not s.get(Funnel, worker_id).config["custom_url"]
    print("PASS: paid, grace, renewal, owner exemption and expired links in all three tools")


async def check_funnel_reminders_and_content(bot_id, worker_id, link_id):
    owner, guest = 9001, 9850
    generation = 2

    def send_admin(args, value=None):
        with db.session() as s:
            revision = s.get(Funnel, worker_id).config_version
        return admin_action(bot_id, generation, owner, args, expected=revision, value=value)

    def make_due():
        with db.session() as s, s.begin():
            viewer = s.get(FunnelViewer, (bot_id, guest, False))
            assert viewer.reminder_at is not None
            viewer.reminder_at = datetime.now(timezone.utc) - timedelta(seconds=1)

    media_id = "synthetic-photo-1"
    send_admin(["media", "intro"], dict(id=media_id, kind="photo", filename="cover.jpg",
                                      content=b"test-photo", file_id="same-bot-photo"))
    assert "Шаблон сохранён" in send_admin(["save_template"]).text
    with db.session() as s:
        assert s.get(FunnelTemplate, worker_id).config["media"]["intro"] == media_id
    intro = viewer_action(bot_id, generation, guest, 1, "start")
    assert intro.media_id == media_id

    class ReplacementMediaAPI:
        id = 123000

        async def send_photo(self, *, chat_id, photo, caption, **kwargs):
            assert chat_id == guest and photo.data == b"test-photo"
            assert "https://t.me/+abc1" in caption
            return SimpleNamespace(photo=[SimpleNamespace(file_id="restored-photo")])

    await send_payload(ReplacementMediaAPI(), guest, intro)
    make_due()
    (recipient, _, nudge), = due_reminders(bot_id, generation)
    assert recipient == guest and "Доступ ещё открыт" in nudge.text
    assert nudge.markup.inline_keyboard[0][0].callback_data == f"fv:next:{link_id}"
    assert not due_reminders(bot_id, generation)
    viewer_action(bot_id, generation, guest, 2, f"next:{link_id}")
    make_due()
    (recipient, _, nudge), = due_reminders(bot_id, generation)
    assert recipient == guest and "Осталось загрузить скриншоты" in nudge.text

    send_admin(["broadcast"], "Доступ ещё открыт. {offer_link}")
    assert "Запустить рассылку?" in send_admin(["publish_confirm"]).text
    send_admin(["publish"])
    send_admin(["publish"])
    sent = {}

    class BroadcastAPI:
        async def send_message(self, chat_id, text, **kwargs):
            assert chat_id not in sent
            sent[chat_id] = text

    await deliver_broadcast(BroadcastAPI(), bot_id, generation, asyncio.to_thread)
    assert guest in sent and "Доступ ещё открыт." in sent[guest] and "{offer_link}" not in sent[guest]
    assert owner not in sent
    with db.session() as s:
        assert s.get(FunnelBroadcast, bot_id).status == "done"
        assert s.get(FunnelBroadcast, bot_id).sent == len(sent)
    print("PASS: start and screenshot reminders, media templates and confirmed visitor broadcast")


async def check_reliability_and_delivery_edge_cases():
    import logging
    import subprocess

    rel_tg = 9099
    rel_bot = 123099
    sub_tg = 9098
    with db.session() as s, s.begin():
        rel_worker = db.Worker(tg_id=rel_tg, is_approved=True, is_blocked=False, display_name="Reliability")
        sub_worker = db.Worker(tg_id=sub_tg, is_approved=True, is_blocked=False, display_name="SubOnly")
        join_offer = db.Offer(title="RelJoin", description="", channel_id=-100000000091,
                              billing_basis="join_request", join_mode="approval_required", is_open=True)
        sub_offer = db.Offer(title="RelSub", description="", channel_id=-100000000092,
                             billing_basis="subscriber", join_mode="direct", is_open=True)
        s.add_all([rel_worker, sub_worker, join_offer, sub_offer])
        s.flush()
        rel_wid, sub_wid = rel_worker.id, sub_worker.id
        join_oid, sub_oid = join_offer.id, sub_offer.id
        link1 = db.WorkerOfferLink(
            offer_id=join_oid, worker_id=rel_wid, invite_link="https://t.me/+relOne111",
            invite_code="relOne111", link_name="Rel 1", expected_join_mode="approval_required",
            observed_join_mode="approval_required", is_active=True,
        )
        link2 = db.WorkerOfferLink(
            offer_id=join_oid, worker_id=rel_wid, invite_link="https://t.me/+relTwo222",
            invite_code="relTwo222", link_name="Rel 2", expected_join_mode="approval_required",
            observed_join_mode="approval_required", is_active=True,
        )
        sub_link = db.WorkerOfferLink(
            offer_id=sub_oid, worker_id=sub_wid, invite_link="https://t.me/+relSub333",
            invite_code="relSub333", link_name="Sub 1", expected_join_mode="direct",
            observed_join_mode="direct", is_active=True,
        )
        s.add_all([link1, link2, sub_link])
        s.flush()
        l1_id, l2_id, sub_lid = link1.id, link2.id, sub_link.id

    assert save_identity(rel_tg, rel_bot, "rel_funnel_bot", encrypt_token(f"{rel_bot}:" + "D" * 35, os.environ["BOT_TOKEN"]), 0) is None
    assert save_identity(sub_tg, 123098, "sub_funnel_bot", encrypt_token("123098:" + "E" * 35, os.environ["BOT_TOKEN"]), 0) is None
    with db.session() as s, s.begin():
        f_rel = s.get(Funnel, rel_wid)
        f_rel.auto = False
        f_rel.manual_link_id = l1_id
        cfg = default_config()
        cfg["gate"] = "offer"
        cfg["stages"] = [
            {"text": "Этап 1 {comment}", "photos": 1, "phrases": ["k1"]},
            {"text": "Этап 2 {comment}", "photos": 1, "phrases": ["k2"]},
        ]
        f_rel.config = cfg
        f_rel.config_version += 1

        f_sub = s.get(Funnel, sub_wid)
        f_sub.auto = False
        f_sub.manual_link_id = sub_lid
        sub_cfg = default_config()
        sub_cfg["stages"] = []
        f_sub.config = sub_cfg
        f_sub.config_version += 1

    # --- 1. Issue 1: transactional stage outbox, 429 retry without double-count, timeout -> uncertain, attachment rejection fallback ---
    cipher_rel = encrypt_token(f"{rel_bot}:" + "D" * 35, os.environ["BOT_TOKEN"])
    with db.session() as s, s.begin():
        v_stage = FunnelViewer(
            bot_id=rel_bot, user_id=77001, test=False,
            started_at=datetime.now(timezone.utc) - timedelta(minutes=5),
            entered_at=datetime.now(timezone.utc) - timedelta(minutes=4),
            stage=0, config=cfg, photos={}, last_update=10, last_album="",
        )
        s.add(v_stage)

    class RetryThenSendAPI:
        id = rel_bot

        def __init__(self):
            self.fail_429_once = True
            self.sent_messages = []
            self.poll_step = 0

        @asynccontextmanager
        async def context(self):
            yield self

        async def set_my_commands(self, *args, **kwargs):
            pass

        async def get_updates(self, *, offset, **kwargs):
            self.poll_step += 1
            if self.poll_step == 1:
                msg = {
                    "message_id": 20, "date": 1,
                    "chat": {"id": 77001, "type": "private"},
                    "from": {"id": 77001, "is_bot": False, "first_name": "V"},
                    "photo": [{"file_id": "p1", "file_unique_id": "uniq_p1", "width": 10, "height": 10}],
                }
                return [Update.model_validate({"update_id": 20, "message": msg})]
            if self.poll_step == 2:
                # Re-running poll loop delivers due outbox once retry_at passes.
                assert offset == 21
                with db.session() as s, s.begin():
                    for row in s.scalars(select(FunnelOutbox).where(
                        FunnelOutbox.bot_id == rel_bot, FunnelOutbox.user_id == 77001, FunnelOutbox.status == "retry",
                    )):
                        row.retry_at = datetime.now(timezone.utc) - timedelta(seconds=1)
                return []
            raise TelegramUnauthorizedError(GetUpdates(), "done")

        async def send_message(self, chat_id, text, **kwargs):
            if self.fail_429_once:
                self.fail_429_once = False
                raise TelegramRetryAfter(SendMessage(chat_id=chat_id, text=text), "flood", retry_after=2)
            self.sent_messages.append((chat_id, text, kwargs.get("reply_markup")))

    retry_api = RetryThenSendAPI()
    with patch("funnel_runner.create_telegram_bot", return_value=retry_api):
        await poll_bot(rel_bot, 1, rel_tg, cipher_rel, None, asyncio.to_thread)
    with db.session() as s:
        v_after = s.get(FunnelViewer, (rel_bot, 77001, False))
        assert v_after.stage == 1 and v_after.photos == {"uniq_p1": 0}
        out_rows = list(s.scalars(select(FunnelOutbox).where(FunnelOutbox.bot_id == rel_bot, FunnelOutbox.user_id == 77001)))
        assert len(out_rows) == 1 and out_rows[0].status == "sent"
        assert sum(1 for cid, txt, _ in retry_api.sent_messages if cid == 77001 and "Этап 2" in txt) == 1

    # Timeout -> uncertain, never auto-retried
    class TimeoutOutboxAPI:
        id = rel_bot

        def __init__(self):
            self.step = 0
            self.calls = []

        @asynccontextmanager
        async def context(self):
            yield self

        async def set_my_commands(self, *args, **kwargs):
            pass

        async def get_updates(self, *, offset, **kwargs):
            self.step += 1
            if self.step == 1:
                msg = {
                    "message_id": 21, "date": 1,
                    "chat": {"id": 77001, "type": "private"},
                    "from": {"id": 77001, "is_bot": False, "first_name": "V"},
                    "photo": [{"file_id": "p2", "file_unique_id": "uniq_p2", "width": 10, "height": 10}],
                }
                return [Update.model_validate({"update_id": 21, "message": msg})]
            raise TelegramUnauthorizedError(GetUpdates(), "done")

        async def send_message(self, chat_id, text, **kwargs):
            self.calls.append((chat_id, text))
            raise TimeoutError("ambiguous send")

    with db.session() as s, s.begin():
        s.get(FunnelBot, rel_bot).status = "online"
        s.get(FunnelBot, rel_bot).ciphertext = cipher_rel
    timeout_api = TimeoutOutboxAPI()
    with patch("funnel_runner.create_telegram_bot", return_value=timeout_api):
        await poll_bot(rel_bot, 1, rel_tg, cipher_rel, None, asyncio.to_thread)
    with db.session() as s:
        uncertain_rows = list(s.scalars(select(FunnelOutbox).where(
            FunnelOutbox.bot_id == rel_bot, FunnelOutbox.user_id == 77001, FunnelOutbox.status == "uncertain",
        )))
        assert len(uncertain_rows) == 1
    before_calls = len(timeout_api.calls)
    await deliver_outbox(timeout_api, rel_bot, 1, asyncio.to_thread)
    assert len(timeout_api.calls) == before_calls

    # Attachment rejected -> text and buttons delivered cleanly separately
    with db.session() as s, s.begin():
        s.add(FunnelMedia(
            id="bad_media_asset", worker_id=rel_wid, kind="photo", filename="bad.jpg",
            content=b"not-a-valid-jpg", file_bot_id=rel_bot, file_id="",
        ))

    class RejectMediaAPI:
        id = rel_bot

        def __init__(self):
            self.sent = []

        async def send_photo(self, **kwargs):
            raise TelegramBadRequest(SendPhoto(chat_id=1, photo="x"), "Bad Request: IMAGE_PROCESS_FAILED")

        async def send_message(self, chat_id, text, *, reply_markup=None, **kwargs):
            self.sent.append((chat_id, text, reply_markup))

    from funnel_dialog import keyboard as fn_keyboard

    reject_api = RejectMediaAPI()
    reject_markup = fn_keyboard((("Проверить", "fv:ok"),))
    ok = await send_payload(reject_api, 77001, Screen("Текст после отказа медиа", markup=reject_markup, media_id="bad_media_asset"))
    assert ok is True and len(reject_api.sent) == 1 and "Текст после отказа медиа" in reject_api.sent[0][1]
    assert reject_api.sent[0][2] is reject_markup

    # --- 2 & 5. Pause keeps reminders, link switches cleanly, gate=offer reminder includes channel + next + exposure, no-stage funnel has verify button, access revocation cancels ---
    with db.session() as s, s.begin():
        s.get(FunnelBot, rel_bot).status = "online"
        s.get(FunnelBot, rel_bot).ciphertext = cipher_rel

    intro_gate = viewer_action(rel_bot, 1, 77002, 1, "start")
    assert intro_gate.invitation[0] == l1_id
    record_exposure(rel_bot, 77002, *intro_gate.invitation)

    # Viewer 77003 finished stages on link1 AND already completed Lead on link1 while paused -> link changes to link2 -> NO duplicate final reminder!
    intro_done_user = viewer_action(rel_bot, 1, 77003, 1, "start")
    record_exposure(rel_bot, 77003, *intro_done_user.invitation)
    with db.session() as s, s.begin():
        v_done = s.get(FunnelViewer, (rel_bot, 77003, False))
        v_done.finished_at = datetime.now(timezone.utc)
        v_done.reminder_at = datetime.now(timezone.utc) - timedelta(seconds=1)
        v_done.reminder_link_id = l1_id
        v_done.reminder_kind = "final"
        s.add(db.Lead(offer_id=join_oid, worker_id=rel_wid, user_tg_id=77003,
                      invited_by_link="https://t.me/+relOne111", invited_by_code="relOne111"))
        v_need_start = s.get(FunnelViewer, (rel_bot, 77002, False))
        v_need_start.reminder_at = datetime.now(timezone.utc) + timedelta(minutes=5)

    assert mutate_worker(rel_tg, "pause:1")
    with db.session() as s:
        assert s.get(FunnelViewer, (rel_bot, 77002, False)).reminder_at is not None
        assert s.get(FunnelViewer, (rel_bot, 77003, False)).reminder_at is not None
    assert not due_reminders(rel_bot, 1)  # Paused returns [] without wiping reminder_at
    assert mutate_worker(rel_tg, f"use:{l2_id}")  # Switch offer link to l2 while paused
    assert mutate_worker(rel_tg, "pause:0")
    with db.session() as s, s.begin():
        s.get(db.WorkerOfferLink, l1_id).is_active = False
        s.get(FunnelViewer, (rel_bot, 77002, False)).reminder_at = datetime.now(timezone.utc) - timedelta(seconds=1)

    due_after_resume = due_reminders(rel_bot, 1, limit=5)
    assert len(due_after_resume) == 1 and due_after_resume[0][0] == 77002 and due_after_resume[0][1] == l2_id, due_after_resume
    nudge_77002 = due_after_resume[0][2]
    btns_77002 = [btn for row in nudge_77002.markup.inline_keyboard for btn in row]
    assert btns_77002[0].text == "Подать заявку" and btns_77002[0].url == "https://t.me/+relTwo222"
    assert btns_77002[1].callback_data == f"fv:next:{l2_id}"
    assert nudge_77002.invitation is not None and nudge_77002.invitation[0] == l2_id
    record_exposure(rel_bot, 77002, *nudge_77002.invitation)
    # Without joining via l2_id -> blocked by gate; after Lead via l2_id -> enters stage 0 cleanly!
    assert viewer_action(rel_bot, 1, 77002, 2, f"next:{l2_id}").alert
    with db.session() as s, s.begin():
        s.add(db.Lead(offer_id=join_oid, worker_id=rel_wid, user_tg_id=77002,
                      invited_by_link="https://t.me/+relTwo222", invited_by_code="relTwo222"))
    assert "Этап 1" in viewer_action(rel_bot, 1, 77002, 3, f"next:{l2_id}").text

    # Funnel without stages shows both Подать заявку/Подписаться AND ✓ Я подал заявку/✓ Я подписался
    sub_intro = viewer_action(123098, 1, 77004, 1, "start")
    assert [btn.text for row in sub_intro.markup.inline_keyboard for btn in row] == ["Подписаться", "✓ Я подписался"]
    assert sub_intro.markup.inline_keyboard[1][0].callback_data == f"fv:verify:{sub_lid}"

    # Verify access revocation clears reminders whereas pause kept them
    with db.session() as s, s.begin():
        s.get(FunnelViewer, (rel_bot, 77002, False)).reminder_at = datetime.now(timezone.utc) - timedelta(seconds=1)
    assert owner_mutate(f"access:{rel_wid}:0")
    with db.session() as s:
        assert s.get(FunnelViewer, (rel_bot, 77002, False)).reminder_at is None
    assert owner_mutate(f"access:{rel_wid}:1")

    # --- 3. Issue 3: 10 due reminders, single-claim, 429 requeues only that one viewer, rest stay untouched ---
    due_uids = list(range(77100, 77110))
    now_utc = datetime.now(timezone.utc)
    with db.session() as s, s.begin():
        for idx, uid in enumerate(due_uids):
            s.add(FunnelViewer(
                bot_id=rel_bot, user_id=uid, test=False,
                started_at=now_utc - timedelta(hours=2), entered_at=now_utc - timedelta(hours=1),
                finished_at=now_utc - timedelta(minutes=65),
                reminder_at=now_utc - timedelta(seconds=20 - idx),
                reminder_link_id=l2_id, reminder_kind="final",
                config=cfg, photos={}, last_update=1, last_album="",
            ))

    class ReminderBatchAPI:
        id = rel_bot

        def __init__(self):
            self.step = 0
            self.delivered = []
            self.fail_on_uid = 77101

        @asynccontextmanager
        async def context(self):
            yield self

        async def set_my_commands(self, *args, **kwargs):
            pass

        async def get_updates(self, **kwargs):
            self.step += 1
            if self.step == 1:
                return []
            if self.step == 2:
                with db.session() as s, s.begin():
                    row = s.get(FunnelViewer, (rel_bot, 77101, False))
                    if row and row.reminder_at:
                        row.reminder_at = datetime.now(timezone.utc) - timedelta(seconds=1)
                return []
            if self.step == 3:
                return []
            raise TelegramUnauthorizedError(GetUpdates(), "done")

        async def send_message(self, chat_id, text, **kwargs):
            if chat_id == self.fail_on_uid:
                self.fail_on_uid = None
                raise TelegramRetryAfter(SendMessage(chat_id=chat_id, text=text), "flood", retry_after=1)
            self.delivered.append(chat_id)

    rem_api = ReminderBatchAPI()
    with patch("funnel_runner.create_telegram_bot", return_value=rem_api):
        await poll_bot(rel_bot, 1, rel_tg, cipher_rel, None, asyncio.to_thread)
    # Wait: poll_bot sleeps 1s on 429 at step 1 then step 2 clears remaining 9 items + 77101!
    assert rem_api.delivered.count(77100) == 1
    assert rem_api.delivered.count(77101) == 1
    for uid in due_uids:
        assert rem_api.delivered.count(uid) == 1, (uid, rem_api.delivered)

    # Also test direct single-pass isolation of 429 in due_reminders/reminder_result (only 77121 gets requeued, 77122 stays due)
    with db.session() as s, s.begin():
        s.get(FunnelBot, rel_bot).status = "online"
        s.get(FunnelBot, rel_bot).ciphertext = cipher_rel
        for idx, uid in enumerate((77120, 77121, 77122)):
            s.add(FunnelViewer(
                bot_id=rel_bot, user_id=uid, test=False,
                started_at=now_utc - timedelta(hours=2), finished_at=now_utc - timedelta(hours=1),
                reminder_at=now_utc - timedelta(seconds=30 - idx),
                reminder_link_id=l2_id, reminder_kind="final",
                config=cfg, photos={}, last_update=1, last_album="",
            ))
    claimed_1 = due_reminders(rel_bot, 1, limit=1)
    assert len(claimed_1) == 1 and claimed_1[0][0] == 77120
    reminder_result(rel_bot, 77120, True)
    claimed_2 = due_reminders(rel_bot, 1, limit=1)
    assert len(claimed_2) == 1 and claimed_2[0][0] == 77121
    reminder_result(rel_bot, 77121, False, 30)
    with db.session() as s:
        v_121 = s.get(FunnelViewer, (rel_bot, 77121, False))
        v_122 = s.get(FunnelViewer, (rel_bot, 77122, False))
        r121 = v_121.reminder_at if v_121.reminder_at.tzinfo else v_121.reminder_at.replace(tzinfo=timezone.utc)
        r122 = v_122.reminder_at if v_122.reminder_at.tzinfo else v_122.reminder_at.replace(tzinfo=timezone.utc)
        assert r121 > now_utc + timedelta(seconds=10)
        assert r122 <= now_utc

    # --- 4. Issue 4: Per-(broadcast, recipient) tracking, skipped/retry/sent/error, grace expiry, stop broadcast ---
    with db.session() as s, s.begin():
        s.get(FunnelBot, rel_bot).status = "online"
        s.get(FunnelBot, rel_bot).ciphertext = cipher_rel
        # Test viewer must NEVER receive broadcast
        s.add(FunnelViewer(
            bot_id=rel_bot, user_id=rel_tg, test=True,
            started_at=now_utc - timedelta(hours=2), config=cfg, photos={}, last_update=1, last_album="",
        ))
        for uid in (76000, 76001, 76002, 76003, 76004):
            s.add(FunnelViewer(
                bot_id=rel_bot, user_id=uid, test=False,
                started_at=now_utc - timedelta(minutes=1), config=cfg, photos={}, last_update=1, last_album="",
            ))
    now_sec = int(time.time())
    store_subscriptions({str(rel_tg): now_sec + 600}, checked_at=now_sec)  # active subscription to save draft + publish
    with db.session() as s:
        rev = s.get(Funnel, rel_wid).config_version
    assert "Сохранено" in admin_action(rel_bot, 1, rel_tg, ["broadcast"], expected=rev, value="Инфо https://ext-draft.example.org/go").text
    with db.session() as s:
        rev = s.get(Funnel, rel_wid).config_version
    admin_action(rel_bot, 1, rel_tg, ["publish"], expected=rev)
    store_subscriptions({str(rel_tg): now_sec - 3540}, checked_at=now_sec)  # now inside grace hour

    class BroadcastPerUserAPI:
        id = rel_bot

        def __init__(self):
            self.sent = {}
            self.fail_retry_76002 = True

        async def send_message(self, chat_id, text, **kwargs):
            if chat_id == 76001:
                raise TelegramForbiddenError(SendMessage(chat_id=chat_id, text=text), "blocked")
            if chat_id == 76002 and self.fail_retry_76002:
                self.fail_retry_76002 = False
                raise TelegramRetryAfter(SendMessage(chat_id=chat_id, text=text), "flood", retry_after=1)
            self.sent[chat_id] = text

    b_api = BroadcastPerUserAPI()
    try:
        await deliver_broadcast(b_api, rel_bot, 1, asyncio.to_thread, limit=5)
    except TelegramRetryAfter:
        pass
    else:
        raise AssertionError("Expected TelegramRetryAfter on 76002")

    with db.session() as s:
        run_id = s.get(FunnelBroadcast, rel_bot).run_id
        d0 = s.get(FunnelBroadcastDelivery, (rel_bot, run_id, 76000))
        d1 = s.get(FunnelBroadcastDelivery, (rel_bot, run_id, 76001))
        d2 = s.get(FunnelBroadcastDelivery, (rel_bot, run_id, 76002))
        assert d0.status == "sent" and "https://ext-draft.example.org/go" in b_api.sent[76000]
        assert d1.status == "skipped"
        assert d2.status == "retry" and d2.retry_at is not None
        assert s.get(FunnelBroadcast, rel_bot).status == "queued"

    # Expire grace hour before retry of 76002 and send to 76003: external URL must NOT leak!
    store_subscriptions({})
    with db.session() as s, s.begin():
        s.get(FunnelBroadcastDelivery, (rel_bot, run_id, 76002)).retry_at = datetime.now(timezone.utc) - timedelta(seconds=1)
    await deliver_broadcast(b_api, rel_bot, 1, asyncio.to_thread, limit=2)  # delivers 76002 & 76003
    assert "ext-draft.example.org" not in b_api.sent[76002]
    assert "ext-draft.example.org" not in b_api.sent[76003]
    assert rel_tg not in b_api.sent and 76004 not in b_api.sent
    with db.session() as s:
        rev = s.get(Funnel, rel_wid).config_version
    admin_action(rel_bot, 1, rel_tg, ["cancel_broadcast"], expected=rev)
    with db.session() as s:
        assert s.get(FunnelBroadcast, rel_bot).status == "cancelled"
    await deliver_broadcast(b_api, rel_bot, 1, asyncio.to_thread, limit=5)
    assert 76004 not in b_api.sent

    # Missing attachment + empty text -> recorded as error, NOT counted as sent
    with db.session() as s, s.begin():
        job = s.get(FunnelBroadcast, rel_bot)
        job.run_id += 1
        err_run = job.run_id
        job.text = ""
        job.media_id = "missing_media_id"
        job.status = "queued"
        job.sent = 0
        job.started_at = datetime.now(timezone.utc) + timedelta(seconds=5)
    await deliver_broadcast(b_api, rel_bot, 1, asyncio.to_thread, limit=50)
    with db.session() as s:
        job = s.get(FunnelBroadcast, rel_bot)
        assert job.sent == 0 and job.status == "done"
        err_row = s.get(FunnelBroadcastDelivery, (rel_bot, err_run, 76000))
        assert err_row is not None and err_row.status == "error"

    # --- 6. Issue 6: Substituted long template with multiple {offer_link} splits media + paragraphs cleanly ---
    long_url = "https://t.me/+VeryLongInviteLinkForTestingParagraphSplit123456"
    long_para_1 = ("**Начало блока** " + ("слово " * 180) + f"ссылка {long_url}").strip()
    long_para_2 = ("**Второй абзац** " + ("текст " * 350) + f"еще {long_url}").strip()
    long_para_3 = ("**Финал с кнопкой** " + ("инфо " * 350) + f"**{long_url}**").strip()
    long_rendered = f"{long_para_1}\n\n{long_para_2}\n\n{long_para_3}"
    assert utf16_length(display_text(long_rendered)) > 4096

    with db.session() as s, s.begin():
        s.add(FunnelMedia(
            id="valid_photo_long", worker_id=rel_wid, kind="photo", filename="cover.jpg",
            content=b"valid-bytes", file_bot_id=rel_bot, file_id="",
        ))

    class LongPayloadAPI:
        id = rel_bot

        def __init__(self):
            self.photos = []
            self.messages = []

        async def send_photo(self, **kwargs):
            self.photos.append(kwargs)
            return SimpleNamespace(photo=[SimpleNamespace(file_id="cached-long")])

        async def send_message(self, chat_id, text, *, reply_markup=None, **kwargs):
            assert utf16_length(text) <= 4096
            assert text.count("<b>") == text.count("</b>")
            self.messages.append((text, reply_markup))

    long_api = LongPayloadAPI()
    test_markup = Screen("x").markup
    from funnel_dialog import keyboard as fn_keyboard
    test_markup = fn_keyboard((("Кнопка", long_url),))
    await send_payload(long_api, 77001, Screen(long_rendered, markup=test_markup, media_id="valid_photo_long"))
    assert len(long_api.photos) == 1 and "caption" not in long_api.photos[0] and "reply_markup" not in long_api.photos[0]
    assert len(long_api.messages) >= 2
    assert all(markup is None for _, markup in long_api.messages[:-1])
    assert long_api.messages[-1][1] is test_markup
    joined_html = "\n".join(msg for msg, _ in long_api.messages)
    assert joined_html.count(long_url) == 3
    clipped = _clip(f"Смотри {long_url} и конец", 20)
    assert "https://" not in clipped or long_url in clipped

    # --- 8. Follow-up regressions: outbox retry URL/button policy cleanup, stale broadcast claimed -> uncertain/done, broadcast remaining_text ---
    # 8a. Outbox retry after subscription + grace expire strips external URLs from BOTH text and URL buttons
    with db.session() as s, s.begin():
        v_ob = s.get(FunnelViewer, (rel_bot, 77002, False))
        v_ob.stage = 0
        v_ob.finished_at = None
        ob_stage = FunnelOutbox(
            bot_id=rel_bot,
            generation=1,
            user_id=77002,
            test=False,
            screen_kind="stage",
            stage=0,
            link_id=None,
            text="Задание https://ext-outbox.example.org/step @bad_ext_user выполни",
            markup_json={
                "inline_keyboard": [
                    [{"text": "Внешняя кнопка", "url": "https://ext-btn.example.org/click"}],
                    [{"text": "Подать заявку", "url": "https://t.me/+relTwo222"}],
                    [{"text": "✓ Готово", "callback_data": "fv:done:0:3"}],
                ]
            },
            media_id=None,
            media_sent=False,
            status="retry",
            retry_at=datetime.now(timezone.utc) - timedelta(seconds=1),
            attempts=1,
            created_at=datetime.now(timezone.utc) - timedelta(minutes=2),
            updated_at=datetime.now(timezone.utc) - timedelta(minutes=2),
        )
        s.add(ob_stage)
        s.flush()
        ob_stage_id = ob_stage.id
    store_subscriptions({})  # subscription + grace expired

    class OutboxPolicyAPI:
        id = rel_bot

        def __init__(self):
            self.sent = []

        async def send_message(self, chat_id, text, *, reply_markup=None, **kwargs):
            self.sent.append((chat_id, text, reply_markup))

    ob_policy_api = OutboxPolicyAPI()
    await deliver_outbox(ob_policy_api, rel_bot, 1, asyncio.to_thread, limit=5)
    assert len(ob_policy_api.sent) == 1
    sent_ob_text, sent_ob_markup = ob_policy_api.sent[0][1], ob_policy_api.sent[0][2]
    assert "ext-outbox.example.org" not in sent_ob_text and "@bad_ext_user" not in sent_ob_text
    ob_buttons = [b for row in sent_ob_markup.inline_keyboard for b in row]
    assert all((b.url or "").find("ext-btn.example.org") == -1 for b in ob_buttons)
    assert [b.text for b in ob_buttons] == ["Подать заявку", "✓ Готово"]
    with db.session() as s:
        ob_row = s.get(FunnelOutbox, ob_stage_id)
        assert ob_row.status == "sent" and "ext-outbox.example.org" not in ob_row.text

    # 8b & 8c. Isolated bot 123098: stale claimed broadcast recovery -> uncertain + done, and remaining_text across 429
    with db.session() as s, s.begin():
        s.get(FunnelBot, 123098).status = "online"
        v_sub_2 = FunnelViewer(
            bot_id=123098, user_id=77005, test=False,
            started_at=datetime.now(timezone.utc) - timedelta(minutes=5),
            config=sub_cfg, photos={}, last_update=1, last_album="",
        )
        s.add(v_sub_2)
        stale_ts = datetime.now(timezone.utc) - timedelta(minutes=10)
        s.add(FunnelBroadcast(
            bot_id=123098, run_id=1, generation=1,
            started_at=datetime.now(timezone.utc) - timedelta(minutes=1),
            text="Рассылка проверка", media_id=None, cursor=77005, sent=1, status="queued",
        ))
        s.add_all([
            FunnelBroadcastDelivery(
                bot_id=123098, run_id=1, user_id=77004,
                status="sent", media_sent=False, attempts=1, last_error="", updated_at=stale_ts,
            ),
            FunnelBroadcastDelivery(
                bot_id=123098, run_id=1, user_id=77005,
                status="claimed", media_sent=False, attempts=1, last_error="", updated_at=stale_ts,
            ),
        ])
    stale_check_sent = []

    class NoDupStaleAPI:
        id = 123098

        async def send_message(self, chat_id, text, **kwargs):
            stale_check_sent.append((chat_id, text))

    await deliver_broadcast(NoDupStaleAPI(), 123098, 1, asyncio.to_thread, limit=5)
    assert stale_check_sent == []
    with db.session() as s:
        assert s.get(FunnelBroadcastDelivery, (123098, 1, 77005)).status == "uncertain"
        assert s.get(FunnelBroadcast, 123098).status == "done"

    # 8c. Long split broadcast (>4096) hits 429 on chunk 1: saves remaining_text per user, doesn't resend chunk 0, cleans expired link on retry
    p0 = "**Первая часть** " + ("слово " * 550)
    p1 = "**Вторая часть** https://ext-split.example.org/tail " + ("абзац " * 200)
    with db.session() as s, s.begin():
        f_sub = s.get(Funnel, sub_wid)
        f_sub.config = {**f_sub.config, "broadcast": f"{p0}\n\n{p1}"}
        f_sub.config_version += 1
        job_sub = s.get(FunnelBroadcast, 123098)
        job_sub.run_id = 2
        job_sub.text = f"{p0}\n\n{p1}"
        job_sub.media_id = None
        job_sub.cursor = 0
        job_sub.sent = 0
        job_sub.status = "queued"
        job_sub.started_at = datetime.now(timezone.utc)
    now_sec2 = int(time.time())
    store_subscriptions({str(sub_tg): now_sec2 - 3540}, checked_at=now_sec2)  # inside grace

    class Split429BroadcastAPI:
        id = 123098

        def __init__(self):
            self.calls = []
            self.fail_on_second_chunk = True

        async def send_message(self, chat_id, text, **kwargs):
            if chat_id == 77004 and "Вторая часть" in text and self.fail_on_second_chunk:
                self.fail_on_second_chunk = False
                raise TelegramRetryAfter(SendMessage(chat_id=chat_id, text=text), "flood", retry_after=1)
            self.calls.append((chat_id, text))

    split_b_api = Split429BroadcastAPI()
    try:
        await deliver_broadcast(split_b_api, 123098, 1, asyncio.to_thread, limit=5)
    except TelegramRetryAfter:
        pass
    else:
        raise AssertionError("Expected 429 on chunk 1 of 77004")

    with db.session() as s:
        d_split = s.get(FunnelBroadcastDelivery, (123098, 2, 77004))
        assert d_split.status == "retry"
        assert d_split.remaining_text is not None
        assert "Первая часть" not in d_split.remaining_text and "Вторая часть" in d_split.remaining_text

    store_subscriptions({})  # expire grace before retry of 77004 AND delivery of 77005
    with db.session() as s, s.begin():
        s.get(FunnelBroadcastDelivery, (123098, 2, 77004)).retry_at = datetime.now(timezone.utc) - timedelta(seconds=1)
    await deliver_broadcast(split_b_api, 123098, 1, asyncio.to_thread, limit=10)
    calls_77004 = [txt for cid, txt in split_b_api.calls if cid == 77004]
    assert sum(1 for txt in calls_77004 if "Первая часть" in txt) == 1
    assert sum(1 for txt in calls_77004 if "Вторая часть" in txt) == 1
    assert all("ext-split.example.org" not in txt for txt in calls_77004)
    with db.session() as s:
        d_split = s.get(FunnelBroadcastDelivery, (123098, 2, 77004))
        assert d_split.status == "sent" and d_split.remaining_text is None
        assert s.get(FunnelBroadcast, 123098).status == "done" and s.get(FunnelBroadcast, 123098).sent == 2

    # --- 7. Issue 7: wait_for_schema detects missing new funnel tables/columns on old DB and logs them without running DDL ---
    with TemporaryDirectory(prefix="funnel-old-db-") as tmp_dir:
        old_db_path = Path(tmp_dir) / "old.db"
        upgrade_env = {
            **os.environ,
            "DATABASE_URL": f"sqlite:///{old_db_path.as_posix()}",
            "PROXIMA_DISABLE_DOTENV": "true",
        }
        seed_res = subprocess.run(
            [
                sys.executable, "-c",
                "import db; db.ensure_schema()",
            ],
            cwd=str(Path(__file__).resolve().parents[1]),
            env=upgrade_env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert seed_res.returncode == 0, seed_res.stderr or seed_res.stdout

        old_engine = create_engine(f"sqlite:///{old_db_path.as_posix()}")
        try:
            with old_engine.begin() as conn:
                for tbl in ("funnel_outbox", "funnel_broadcast_deliveries", "funnel_broadcasts", "funnel_media", "funnel_viewers"):
                    conn.exec_driver_sql(f"DROP TABLE IF EXISTS {tbl}")
                conn.exec_driver_sql(
                    "CREATE TABLE funnel_viewers ("
                    "bot_id BIGINT, user_id BIGINT, test BOOLEAN, "
                    "started_at DATETIME, entered_at DATETIME, finished_at DATETIME, "
                    "reminder_at DATETIME, reminder_link_id INTEGER, reminder_sent_at DATETIME, "
                    "stage INTEGER, config TEXT, photos TEXT, last_update BIGINT, last_album TEXT, "
                    "PRIMARY KEY (bot_id, user_id, test))"
                )
            missing = missing_schema_items(old_engine)
            assert "funnel_media" in missing and "funnel_broadcasts" in missing
            assert "funnel_broadcast_deliveries" in missing and "funnel_outbox" in missing
            assert any(item.startswith("funnel_viewers (") and "reminder_kind" in item for item in missing), missing

            records = []

            class CaptureHandler(logging.Handler):
                def emit(self, record):
                    records.append(self.format(record))

            funnels_logger = logging.getLogger("funnels")
            handler = CaptureHandler()
            funnels_logger.addHandler(handler)
            try:
                try:
                    wait_for_schema(1, target_engine=old_engine)
                except RuntimeError:
                    pass
                else:
                    raise AssertionError("wait_for_schema must fail when funnel tables are missing")
            finally:
                funnels_logger.removeHandler(handler)
            assert any("funnel_media" in entry and "funnel_broadcasts" in entry for entry in records), records
            # Runner never ran DDL itself
            assert "funnel_media" in missing_schema_items(old_engine)
        finally:
            old_engine.dispose()

        # Verify db.ensure_schema() cleanly upgrades an old pre-funnel_media DB in a separate process
        res = subprocess.run(
            [
                sys.executable, "-c",
                "import db, funnel_runner; db.ensure_schema(); missing = funnel_runner.missing_schema_items(); assert not missing, missing",
            ],
            cwd=str(Path(__file__).resolve().parents[1]),
            env=upgrade_env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert res.returncode == 0, res.stderr or res.stdout

        # Also verify column migration for funnel_broadcast_deliveries.remaining_text and funnel_outbox.updated_at
        col_engine = create_engine(f"sqlite:///{old_db_path.as_posix()}")
        try:
            with col_engine.begin() as conn:
                conn.exec_driver_sql("ALTER TABLE funnel_broadcast_deliveries DROP COLUMN remaining_text")
                conn.exec_driver_sql("ALTER TABLE funnel_outbox DROP COLUMN updated_at")
            col_missing = missing_schema_items(col_engine)
            assert any("funnel_broadcast_deliveries" in item and "remaining_text" in item for item in col_missing), col_missing
            assert any("funnel_outbox" in item and "updated_at" in item for item in col_missing), col_missing
        finally:
            col_engine.dispose()
        res_cols = subprocess.run(
            [
                sys.executable, "-c",
                "import db, funnel_runner; db.ensure_schema(); missing = funnel_runner.missing_schema_items(); assert not missing, missing",
            ],
            cwd=str(Path(__file__).resolve().parents[1]),
            env=upgrade_env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert res_cols.returncode == 0, res_cols.stderr or res_cols.stdout

    print("PASS: funnel outbox, pause/link/gate reminders, 10-reminder backoff, broadcast ledger, safe splitting and schema wait")


async def check_background_allocation():
    from autoresponder_links import LinkStore, manual_link_tx
    from autoresponder_models import ReplyLinkJob
    from funnel_runner import allocation_cycle
    from telegram_mutations import TelegramMutationGate
    import transition_runtime as transition

    class BridgeTelegram(Telegram):
        id = 9000

        async def get_chat(self, _channel):
            return SimpleNamespace(type="channel", title="Bridge", username="check_bridge")

        async def get_chat_member(self, _channel, _bot):
            return SimpleNamespace(status="administrator", can_edit_messages=True)

        async def edit_message_text(self, **kwargs):
            self.calls.append(kwargs)

    tg_id = 9988
    with db.session() as s, s.begin():
        worker = db.Worker(tg_id=tg_id, is_approved=True)
        offers = [db.Offer(title=name, description="", channel_id=-100008800000 - index)
                  for index, name in enumerate(("Первый", "Второй", "Третий"))]
        s.add_all([worker, *offers])
        s.flush()
        wid = worker.id
        offer_ids = [offer.id for offer in offers]
        links = [db.WorkerOfferLink(worker_id=wid, offer_id=offer_ids[index], invite_link=f"https://t.me/+Allocation{n}",
                                    invite_code=f"Allocation{n}", link_name=f"Allocation {n}")
                 for n, index in enumerate((0, 0, 0, 1, 2), 1)]
        s.add_all([*links, ReplyAccount(tg_id=tg_id, worker_id=wid),
                   db.LinkPermission(worker_id=wid, offer_id=offer_ids[0], max_links=3)])
        s.flush()
        for link in links:
            transition._record_link_history_tx(s, link)
        first, second, third, other, spare = [link.id for link in links]
        urls = {link.id: link.invite_link for link in links}
        snap = {"kind": "text", "text": urls[third], "entities": []}
        s.add_all([
            Funnel(worker_id=wid, bot_id=128880, auto_link_id=first, route_status="active"),
            FunnelBot(bot_id=128880, worker_id=wid, username="allocation_bot", status="online"),
            ReplyProfile(worker_id=wid, active_account_id=tg_id, button_url=urls[second]),
            ReplyLinkAutomation(worker_id=wid, enabled=True, updated_at=datetime.now(timezone.utc)),
            db.TransitionChannel(worker_id=wid, channel_id=-100008899000, message_id=5, snapshot_json=snapshot_json(snap),
                                 content_fingerprint=snapshot_fingerprint(snap), current_offer_id=offer_ids[0],
                                 current_link_id=third, current_source_url=urls[third]),
        ])

    api, db_call = BridgeTelegram(), asyncio.to_thread
    failures = {(wid, offer_ids[0]): time.monotonic() - 301}
    assert mutate_worker(tg_id, f"use:{second}")
    await allocation_cycle(api, db_call, failures)
    assert "ещё не подтверждено" in worker_card(tg_id, "home")[1]
    store = LinkStore()
    with db.session() as s, s.begin():
        alerts = s.scalars(select(db.WorkerNotification).where(
            db.WorkerNotification.worker_id == wid,
            db.WorkerNotification.category == "tool_link_allocation_delay",
        )).all()
        assert len(alerts) == 1
        job = s.scalar(select(ReplyLinkJob).where(ReplyLinkJob.worker_id == wid))
        assert job.status == "queued"
        job.status = "processing"
        job_id = job.id
    store.apply(job_id)
    with db.session() as s, s.begin():
        profile = s.get(ReplyProfile, wid)
        assert profile.button_url == urls[first]
        profile.button_url = urls[third]
        manual_link_tx(s, wid, urls[third])
    await allocation_cycle(api, db_call, failures)
    with db.session() as s, s.begin():
        job = s.scalar(select(db.TransitionJob).where(db.TransitionJob.worker_id == wid))
        assert job.status == "pending"
        job.status = "processing"
        transition_job_id = job.id
    with patch("transition_runtime.telegram_mutation_gate", TelegramMutationGate(0)):
        await transition.process_one_job(transition_job_id, bot=api, total_link_limit=100,
                                         build_link_name=lambda *_: "test", revoke_orphan=None)
    await allocation_cycle(api, db_call, failures)
    with db.session() as s, s.begin():
        completed = s.get(db.TransitionJob, transition_job_id)
        assert completed.status == "done", (completed.status, completed.last_error)
        post = transition.worker_transition_tx(s, wid)
        assert post.current_link_id == first and api.calls[-1]["text"] == urls[first]
        assert s.get(ReplyProfile, wid).button_url == urls[third]
        s.get(ReplyProfile, wid).button_url = urls[other]
        manual_link_tx(s, wid, urls[other])
        s.get(db.Offer, offer_ids[1]).is_open = False
    store.reconcile()
    await allocation_cycle(api, db_call, failures)
    with db.session() as s:
        assert s.get(ReplyLinkAutomation, wid).status == "choose_offer"
        assert s.get(ReplyLinkAutomation, wid).enabled
        assert route(s, s.get(Funnel, wid))[1].id == second
        assert transition.worker_transition_tx(s, wid).current_link_id == first
        assert s.get(ReplyProfile, wid).button_url == urls[other]
    with db.session() as s, s.begin():
        s.execute(update(db.Offer).where(db.Offer.id != offer_ids[0]).values(is_open=False))
    store.reconcile()
    with db.session() as s, s.begin():
        job = s.scalar(select(ReplyLinkJob).where(
            ReplyLinkJob.worker_id == wid, ReplyLinkJob.status == "queued",
        ))
        assert job.offer_id == offer_ids[0]
        job.status = "processing"
        job_id = job.id
    store.apply(job_id)
    with db.session() as s:
        assert s.get(ReplyProfile, wid).button_url == urls[third]
    print("PASS: full allocation cycle applies both queues and preserves independent offers")


def check_pinned_funnel_and_frozen_requests():
    from app import _freeze_offer_worker_finals
    from funnel_service import offer_breakdown
    from zoneinfo import ZoneInfo

    day = datetime(2026, 1, 12, tzinfo=ZoneInfo("Europe/Kyiv"))
    midnight = day.astimezone(timezone.utc)
    worker_tg, bot_id, visitor = 9814, 128814, 9914
    with db.session() as s, s.begin():
        worker = db.Worker(tg_id=worker_tg, is_approved=True)
        first = db.Offer(title="A", description="", channel_id=-100500001, price_uah=300,
                         start_at=midnight - timedelta(days=2))
        second = db.Offer(title="B", description="", channel_id=-100500002)
        s.add_all([worker, first, second])
        s.flush()
        wid, aid, bid, channel_id = worker.id, first.id, second.id, first.channel_id
        links = [db.WorkerOfferLink(worker_id=wid, offer_id=oid, invite_link=f"https://t.me/+Pinned{name}",
                                    invite_code=f"Pinned{name}", link_name=name)
                 for oid, name in ((aid, "A1"), (aid, "A2"), (bid, "B1"))]
        s.add_all(links)
        s.flush()
        one, two, three = [link.id for link in links]
        urls = [link.invite_link for link in links]
        s.add_all([Funnel(worker_id=wid, bot_id=bot_id, auto=False, manual_link_id=one, generation=1),
                   FunnelBot(worker_id=wid, bot_id=bot_id, username="pinned_bot", status="online")])
    intro = viewer_action(bot_id, 1, visitor, 1, "start")
    assert intro.invitation[0] == one
    shown = midnight + timedelta(minutes=2)
    record_exposure(bot_id, visitor, one, shown)
    with db.session() as s, s.begin():
        before = midnight - timedelta(minutes=1)
        s.add(db.Lead(offer_id=aid, worker_id=wid, user_tg_id=visitor, invited_by_link=urls[0],
                      invited_by_code="PinnedA1", created_at=before, attribution_observed_at=before))
        s.add(db.JoinRequestFact(ingest_key="repeat-after-display", source_event_id=1, source_channel_id=channel_id,
                                 user_tg_id=visitor, invite_link=urls[0], invite_code="PinnedA1",
                                 event_at=shown + timedelta(minutes=1)))
    assert mutate_worker(worker_tg, f"use:{two}")
    assert viewer_action(bot_id, 1, visitor, 2, f"verify:{one}").text == "✓ Готово! Спасибо."
    assert mutate_worker(worker_tg, f"use:{three}")
    assert viewer_action(bot_id, 1, visitor + 1, 1, "start").invitation[0] == three
    assert viewer_action(bot_id, 1, visitor, 3, "start").invitation[0] == one
    with db.session() as s, s.begin():
        viewer = s.get(FunnelViewer, (bot_id, visitor, False))
        viewer.finished_at = datetime.now(timezone.utc)
        viewer.reminder_at = datetime.now(timezone.utc) - timedelta(seconds=2)
        viewer.reminder_link_id = two
        viewer.reminder_kind = "final"
    assert all(item[1] != three for item in due_reminders(bot_id, 1))
    with patch("funnel_service._today_kyiv", return_value=day):
        with db.session() as s, s.begin():
            assert report(s, wid)["Заявки по показанной ссылке"] == [1, 1, 1]
            assert [row[2] for row in report_days(s, wid, 2)] == [1, 0]
            _freeze_offer_worker_finals(s, aid)
            s.get(db.Offer, aid).is_open = False
        with db.session() as s:
            assert [row[2] for row in report_days(s, wid, 2)] == [1, 0]
            assert offer_breakdown(s, wid, s.get(db.Offer, aid)) == [("A1", 1, 300)]
    unavailable = viewer_action(bot_id, 1, visitor, 4, "start")
    assert unavailable.markup.inline_keyboard[0][0].callback_data == "fv:switch"
    assert viewer_action(bot_id, 1, visitor, 5, "switch").invitation[0] == three
    gated = visitor + 2
    cfg = {**default_config(), "gate": "offer", "stages": [{"text": "Скриншоты", "photos": 2, "phrases": []}]}
    with db.session() as s, s.begin():
        s.add(FunnelViewer(bot_id=bot_id, user_id=gated, test=False, offer_id=aid, assigned_link_id=one,
                           stage=0, config=cfg, photos={"saved-photo": 0}, last_update=1,
                           started_at=shown, entered_at=shown))
    switch = viewer_action(bot_id, 1, gated, 2, "done:0:1")
    assert switch.markup.inline_keyboard[0][0].callback_data == "fv:switch"
    gate = viewer_action(bot_id, 1, gated, 3, "switch")
    assert gate.screen_kind == "switch_gate" and gate.invitation[0] == three
    record_exposure(bot_id, gated, *gate.invitation)
    assert viewer_action(bot_id, 1, gated, 4, f"resume:{three}").alert
    assert viewer_action(bot_id, 1, gated, 5, "photo", photo="ignored").screen_kind == "switch_gate"
    with db.session() as s, s.begin():
        s.add(db.Lead(offer_id=bid, worker_id=wid, user_tg_id=gated, invited_by_link=urls[2],
                      invited_by_code="PinnedB1", created_at=gate.invitation[1]))
    stage = viewer_action(bot_id, 1, gated, 6, f"resume:{three}")
    assert stage.screen_kind == "stage" and "1/2" in stage.text
    print("PASS: pinned offer, archived verification, and stable Kyiv conversion day after finalization")


def check_funnel_editor():
    cfg = default_config()
    assert "Обязательно" in content_warning(cfg, personal=True)
    cfg["stages"].reverse()
    cfg["stages"][2]["phrases"] = ["Свой", " СКИНУЛИ    В шапке "]
    assert "слова для поиска · 1, 2" in content_warning(cfg)
    assert "по умолчанию · 1, 2, 3" in content_warning(cfg)
    cfg["stages"][2]["phrases"] = []
    assert "Нет вариантов комментариев · 3" in content_warning(cfg)
    assert not content_warning({"stages": [{"text": "Обычный шаг", "phrases": []}]})
    for stage in cfg["stages"][:2]:
        text = style_post(stage["text"], "bold")
        assert style_post(text, "plain") == stage["text"]
        replaced = replace_words(text, "А\nБ\nВ")
        assert not default_words({"text": replaced})
        assert "{comment}" in replaced and "«В»" in replaced
        assert replace_words(replaced, "Другой").count("«") == 1
    assert style_post("Строка\n\nСсылка https://t.me/+abc\n{comment}", "bold") == (
        "**Строка**\n\n**Ссылка** https://t.me/+abc\n{comment}"
    )
    print("PASS: stock words and comments, multiline emphasis and substitutions")


async def run():
    check_funnel_editor()
    db.init_db()
    await click_hub_funnel()
    with db.session() as s, s.begin():
        worker = db.Worker(tg_id=9001, is_approved=True, is_blocked=False)
        other = db.Worker(tg_id=9002, is_approved=True, is_blocked=False)
        offer = db.Offer(title="Заявки", description="", channel_id=-100000000001)
        s.add_all([worker, other, offer])
        s.flush()
        wid, oid = worker.id, offer.id
    assert "ТЕХНИЧЕСКОГО АККАУНТА" in worker_card(9001, "home")[1]
    assert save_identity(9001, 123000, "first_funnel_bot", "encrypted", 0) is None
    assert save_identity(9002, 123000, "first_funnel_bot", "encrypted", 0)
    assert save_identity(9001, 123001, "other_funnel_bot", "encrypted", 0)
    assert admin_action(123000, 1, 9002, ["home"]).alert
    admin_home = admin_action(123000, 1, 9001, ["home"])
    assert not admin_home.alert
    assert "Переходник" not in admin_home.text
    assert all(btn.callback_data != "fa:transit" for row in admin_home.markup.inline_keyboard for btn in row)
    assert admin_prompt(123000, 1, 9001, ["transit"]) is None
    offline_preview = admin_action(123000, 1, 9001, ["preview", "intro"])
    assert "«ссылка оффера»" in offline_preview.text
    api = Telegram()
    await provision(api, wid, oid, asyncio.to_thread)
    check_route_status(wid)
    with db.session() as s, s.begin():
        link = route(s, s.get(Funnel, wid))[1]
        assert link and link.invite_link.endswith("+abc1")
        first_id = link.id
        account = ReplyAccount(tg_id=9001, worker_id=wid)
        s.add(account)
        s.flush()
        s.add_all([
            db.TransitionChannel(worker_id=wid, channel_id=-100000000002, channel_username="profile_bridge", message_id=7),
            ReplyProfile(worker_id=wid, active_account_id=account.tg_id, button_url=link.invite_link),
            ReplyLinkAutomation(worker_id=wid, enabled=True, updated_at=datetime.now(timezone.utc)),
        ])
    with db.session() as s:
        destinations = assignment(s, wid, s.get(db.Offer, oid))[0]
        assert {slot: row.id for slot, row in destinations.items()} == dict(
            funnel=first_id, transition=first_id, reply=first_id
        ), destinations
    with db.session() as s, s.begin():
        permission = s.scalar(select(db.LinkPermission).where(db.LinkPermission.offer_id == oid))
        permission.max_links = 2
    await provision(api, wid, oid, asyncio.to_thread)
    await provision(api, wid, oid, asyncio.to_thread)
    with db.session() as s:
        links = assignment(s, wid, s.get(db.Offer, oid))[0]
        assert links["funnel"].id == links["transition"].id != links["reply"].id
        assert len(api.calls) == 2 and api.calls[0]["creates_join_request"]
    intro = viewer_action(123000, 1, 9901, 1, "start")
    assert "profile_bridge" not in intro.text
    assert [row[0].text for row in intro.markup.inline_keyboard] == ["Подать заявку", "🚀 К заданиям"]
    record_exposure(123000, 9901, *intro.invitation)
    assert viewer_action(123000, 1, 9901, 2, f"next:{first_id + 1}").alert
    with db.session() as s, s.begin():
        s.add(db.Lead(offer_id=oid, worker_id=wid, user_tg_id=9901,
                      invited_by_link="https://t.me/+abc1", invited_by_code="abc1"))
        s.add(db.Lead(offer_id=oid, worker_id=wid, user_tg_id=9902,
                      invited_by_link="https://t.me/+abc1", invited_by_code="abc1"))
    with db.session() as s:
        assert report(s, wid)["Заявки по показанной ссылке"][-1] == 1
        assert list(report_days(s, wid, 7))[0][1:] == (1, 1)
        assert [row.title for row in report_offers(s, wid, 0)] == ["Заявки"]
        viewer = s.get(FunnelViewer, (123000, 9901, False))
        assert viewer.reminder_at is not None and not viewer.photos
    preview = viewer_action(123000, 1, 9001, 20, "start", test=True)
    assert "Предпросмотр" in preview.text
    assert "Этап 1" in viewer_action(123000, 1, 9001, 21, f"next:{first_id}", test=True).text
    assert "Этап 2" in viewer_action(123000, 1, 9001, 22, "photo", photo="first", test=True).text
    assert viewer_action(123000, 1, 9001, 23, "photo", photo="first", test=True).duplicate
    assert duplicate_notice(5) == "⚠️ 5 скриншот(ов) не принято — повтор."
    for index in range(10):
        result = viewer_action(123000, 1, 9001, 24 + index, "photo", photo=f"second{index}",
                               album="second-album", test=True)
    assert "Этап 3" in result.text
    assert viewer_action(123000, 1, 9001, 34, "photo", photo="excess",
                         album="second-album", test=True) is None
    for index in range(5):
        result = viewer_action(123000, 1, 9001, 35 + index, "photo", photo=f"third{index}", test=True)
    assert result.text == (
        "🎉 **Все задания выполнены!**\n\n"
        "⏳ Проверка займет 1–2 часа.\n"
        "После проверки бот автоматически добавит тебя в канал."
    )
    await click_funnel_admin(123000, wid)
    await check_subscription_links(123000, wid, "https://t.me/+abc1")
    check_route_status(wid)
    await check_polling(123000, first_id)
    with db.session() as s, s.begin():
        direct = db.Offer(title="Подписчики", description="", channel_id=-100000000003,
                          billing_basis="subscriber", join_mode="direct")
        s.add(direct)
        s.flush()
        direct_id = direct.id
    change_status(123000, 1, "invalid")
    change_status(123000, 1, "invalid")
    with db.session() as s:
        assert len(list(s.scalars(select(db.WorkerNotification)))) == 1
        previous_config = s.get(Funnel, wid).config
    assert save_identity(9001, 123001, "second_funnel_bot", "encrypted", 1) is None
    change_status(123000, 1, "invalid")
    with db.session() as s:
        assert s.get(FunnelBot, 123000).status == "archived"
        assert s.get(FunnelBot, 123000).ciphertext == ""
        assert report(s, wid)["Заявки по показанной ссылке"][-1] == 1
        assert route(s, s.get(Funnel, wid))[1].id == first_id
        assert s.get(Funnel, wid).config == previous_config
    with db.session() as s, s.begin():
        s.get(db.Offer, oid).is_open = False
    await provision(api, wid, direct_id, asyncio.to_thread)
    check_route_status(wid)
    assert not api.calls[-1]["creates_join_request"]
    direct_screen = viewer_action(123001, 2, 9903, 3, "start")
    assert direct_screen.markup.inline_keyboard[0][0].text == "Подписаться"
    record_exposure(123001, 9903, *direct_screen.invitation)
    direct_link = direct_screen.invitation[0]
    assert viewer_action(123001, 2, 9903, 4, f"verify:{direct_link}").alert
    with db.session() as s, s.begin():
        now = datetime.now(timezone.utc)
        s.add(db.SubscriberParticipation(
            offer_id=direct_id, channel_id=-100000000003, user_tg_id=9903,
            first_episode_id=1, current_episode_id=1, first_worker_id=wid, current_worker_id=wid,
            first_worker_offer_link_id=direct_link, current_worker_offer_link_id=direct_link,
            current_joined_at=now, source_confidence="exact", latest_event_id=1,
        ))
        viewer = s.get(FunnelViewer, (123001, 9903, False))
        viewer.finished_at = now
        viewer.reminder_at, viewer.reminder_link_id = now, direct_link
    assert not due_reminders(123001, 2)
    assert viewer_action(123001, 2, 9903, 4, f"verify:{direct_link}").text == "✓ Готово! Спасибо."
    with db.session() as s:
        from funnel_service import offer_breakdown

        assert report(s, wid)["Подписчики сейчас"][-1] == 1
        assert sum(row[1] for row in offer_breakdown(s, wid, s.get(db.Offer, direct_id))) == 1
    with db.session() as s, s.begin():
        s.get(db.Offer, oid).is_open = True
    parallel = viewer_action(123001, 2, 9904, 4, "start")
    assert parallel.markup.inline_keyboard[0][0].text == "Подписаться"
    assert mutate_worker(9001, f"use:{first_id}")
    with db.session() as s:
        assert s.get(Funnel, wid).auto
    assert viewer_action(123001, 2, 9903, 5, "start").markup.inline_keyboard[0][0].text == "Подписаться"
    assert viewer_action(123001, 2, 9905, 5, "start").markup.inline_keyboard[0][0].text == "Подать заявку"
    await check_funnel_reminders_and_content(123001, wid, first_id)
    assert mutate_worker(9001, "pause:1")
    assert "приостановлена" in viewer_action(123001, 2, 9903, 6, "start").text
    owner_mutate(f"access:{wid}:0")
    assert admin_action(123001, 2, 9001, ["home"]).alert
    assert disabled_feature_for_callback("adm_notifier") == "lead_notifier_ui"
    assert disabled_feature_for_callback("adm_wln_m:1:off") == "lead_notifier_ui"
    await check_reliability_and_delivery_edge_cases()
    await check_background_allocation()
    check_pinned_funnel_and_frozen_requests()
    print("Funnel checks passed")


if __name__ == "__main__":
    try:
        asyncio.run(run())
    finally:
        db.engine.dispose()
        scratch.cleanup()
