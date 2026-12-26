"""Focused checks for transition setup feedback and stale ready notices."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from aiogram.types import Message
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
os.environ["DATABASE_URL"] = "sqlite:///:memory:"
os.environ["APP_ENV"] = "development"
os.environ.setdefault("BOT_TOKEN", "123456:TESTTOKEN")

import app  # noqa: E402
import db  # noqa: E402
import transition_runtime as runtime  # noqa: E402


class ChannelBot:
    id = 123456

    def __init__(self, chat):
        self.chat = chat
        self.can_edit_messages = True
        self.checked_user_ids: list[int] = []

    async def get_chat(self, channel_id):
        assert channel_id == self.chat.id
        return self.chat

    async def get_me(self):
        return SimpleNamespace(id=self.id)

    async def get_chat_member(self, channel_id, user_id):
        assert channel_id == self.chat.id
        self.checked_user_ids.append(user_id)
        if user_id == self.id:
            return SimpleNamespace(
                status="administrator", can_edit_messages=self.can_edit_messages, can_invite_users=True,
            )
        return SimpleNamespace(status="left")


def main() -> int:
    start_markup = app._transition_menu_markup(None)
    start_buttons = [
        (button.text, button.callback_data)
        for row in start_markup.inline_keyboard for button in row
    ]
    assert ("→ Начать привязку", "transition:bind") in start_buttons
    assert ("▣ Открыть офферы", "offers") in start_buttons
    assert "*Если ссылки ещё нет*" in app._transition_setup_text()
    assert "*исходную* публикацию" in app._transition_setup_text()

    waiting_markup = app._transition_menu_markup({
        "id": 7, "version": 1, "post_url": "https://t.me/c/123/5",
        "auto_enabled": False, "status": "awaiting_sync",
    })
    waiting_buttons = [button.text for row in waiting_markup.inline_keyboard for button in row]
    assert "↻ Обновить состояние" in waiting_buttons

    with TemporaryDirectory(prefix="transition_onboarding_") as temp:
        engine = create_engine("sqlite:///" + (Path(temp) / "check.db").as_posix())
        Session = sessionmaker(bind=engine, expire_on_commit=False)
        db.Base.metadata.create_all(engine)
        original_session = app.session
        original_db_session = db.session
        original_runtime_session = runtime.session
        app.session = Session
        db.session = Session
        runtime.session = Session
        try:
            with Session.begin() as s:
                worker = db.Worker(tg_id=987654321, is_approved=True)
                s.add(worker)
                s.flush()
                offer = db.Offer(
                    title="Тестовый оффер", description="", channel_id=-100999,
                    price_uah=100, is_open=True, start_at=datetime.now(timezone.utc),
                )
                s.add(offer)
                s.flush()
                first_link = db.WorkerOfferLink(
                    worker_id=int(worker.id), offer_id=int(offer.id),
                    invite_link="https://t.me/+personalTest", invite_code="personalTest",
                    link_name="Тестовая ссылка", is_active=True,
                )
                s.add(first_link)
                s.flush()
                app._record_transition_link_history_tx(s, first_link)
                transition = db.TransitionChannel(
                    worker_id=int(worker.id), channel_id=-100123,
                    message_id=5, status="active",
                )
                s.add(transition)
                s.flush()
                notice = db.WorkerNotification(
                    worker_id=int(worker.id), tg_id=int(worker.tg_id),
                    category=f"transition_ready:{int(transition.id)}:5",
                    text="Публикация подтверждена", status="pending",
                )
                s.add(notice)
                s.flush()
                transition_id, notice_id = int(transition.id), int(notice.id)
                worker_id, offer_id = int(worker.id), int(offer.id)

            with Session() as s:
                worker = s.get(db.Worker, worker_id)
                app._offer_links_snapshot_cache.clear()
                panel = app._render_offer_links(None, worker, offer_id, force_refresh=True)
            buttons = [
                (button.text, button.callback_data)
                for row in panel["kb"].inline_keyboard for button in row
            ]
            assert ("≋ Настроить переходник", f"transition:menu:{offer_id}:0:0") in buttons
            # Setup instructions are on the transition screen; the phone link
            # card keeps its heading and the action that opens those instructions.
            assert "→ *Мои ссылки*" in panel["text"]

            with Session.begin() as s:
                subscriber_offer = s.get(db.Offer, offer_id)
                subscriber_offer.billing_basis = "subscriber"
                subscriber_offer.join_mode = "direct"
            app._offer_links_snapshot_cache.clear()
            app._offer_links_displayed_counts_cache.clear()
            with Session() as s:
                link = s.scalar(
                    app.select(db.WorkerOfferLink)
                    .where(db.WorkerOfferLink.offer_id == offer_id)
                )
                worker = s.get(db.Worker, worker_id)
            with patch.object(app, "_build_offer_link_attribution_snapshot", return_value={
                "links": [link], "current_total": 10, "final_total": 3,
                "has_final": True, "counts_by_link": {link.invite_link: 10},
                "earnings_by_link": {link.invite_link: 1000},
                "total_earnings_cents": 300, "breakdown_is_exact": False,
            }):
                subscriber_panel = app._render_offer_links(
                    None, worker, offer_id, force_refresh=True,
                )
            assert "Подписчиков: *3*" in subscriber_panel["text"]
            assert "Оплата за подписчиков считается отдельно" in subscriber_panel["text"]
            assert "Заявок: *10*" in subscriber_panel["text"]

            with Session.begin() as s:
                s.get(db.TransitionChannel, transition_id).message_id = 6
            assert asyncio.run(app._deliver_worker_notification(notice_id)) is False
            with Session() as s:
                assert s.get(db.WorkerNotification, notice_id).status == "superseded"

            with Session() as s:
                worker = s.get(db.Worker, worker_id)
            origin_chat = SimpleNamespace(
                id=-100777, type="channel", title="Канал другого аккаунта", username="worker_bridge",
            )
            channel_bot = ChannelBot(origin_chat)
            answers: list[tuple[str, dict]] = []

            async def answer(text: str = "", **kwargs):
                answers.append((text, kwargs))

            class StartState:
                current = None

                async def clear(self):
                    self.current = None

                async def set_state(self, value):
                    self.current = value

            start_panels = []

            async def show_start_panel(*args, **kwargs):
                start_panels.append((args, kwargs))

            start_callback = SimpleNamespace(
                data="transition:bind", from_user=SimpleNamespace(
                    id=int(worker.tg_id), username="testworker", full_name="Траффер",
                ),
                bot=object(), message=object(), answer=answer,
            )
            start_state = StartState()
            with patch.object(app, "get_or_create_worker", return_value=worker), \
                    patch.object(app, "_transition_automation_enabled", return_value=True), \
                    patch.object(app, "edit_panel", show_start_panel):
                asyncio.run(app.transition_bind_start(start_callback, start_state))
            assert start_state.current == app.TransitionBindFlow.waiting_post
            assert "Шаг 1 из 2" in start_panels[0][0][2]
            assert "перешли боту публикацию" in start_panels[0][0][2]
            answers.clear()

            timestamp = int(datetime.now(timezone.utc).timestamp())
            channel_data = {"id": origin_chat.id, "type": "channel",
                            "title": origin_chat.title, "username": origin_chat.username}
            invite = "https://t.me/+personalTest"
            preview = {"url": invite, "prefer_large_media": True}
            source_post = {"message_id": 21, "date": timestamp, "chat": channel_data,
                           "text": invite, "link_preview_options": preview}
            message = Message.model_validate({
                **source_post,
                "message_id": 22,
                "chat": {"id": worker.tg_id, "type": "private"},
                "from": {"id": worker.tg_id, "username": "testworker", "first_name": "Траффер", "is_bot": False},
                "forward_origin": {"type": "channel", "date": timestamp, "chat": channel_data, "message_id": 21},
            }, context={"bot": channel_bot})

            async def answer_forward(_message, text, **kwargs):
                await answer(text, **kwargs)

            class State:
                cleared = False

                async def get_data(self):
                    return {}

                async def clear(self):
                    self.cleared = True

            state = State()
            with patch.object(app, "get_or_create_worker", return_value=worker), \
                    patch.object(app, "_transition_automation_enabled", return_value=True), \
                    patch.object(Message, "answer", answer_forward):
                asyncio.run(app.transition_bind_receive(message, state))
            assert state.cleared and len(answers) == 1
            assert channel_bot.checked_user_ids == [channel_bot.id]
            reply_text, reply_options = answers[0]
            assert "Шаг 2 из 2" in reply_text
            reply_buttons = [
                (button.text, button.url, button.callback_data)
                for row in reply_options["reply_markup"].inline_keyboard
                for button in row
            ]
            assert (
                "→ Открыть исходную публикацию",
                "https://t.me/worker_bridge/21", None,
            ) in reply_buttons
            with Session() as s:
                original = s.get(db.TransitionChannel, transition_id)
                assert original.channel_id == -100123 and original.message_id == 6
                transition = s.scalar(app.select(db.TransitionChannel).where(
                    db.TransitionChannel.worker_id == worker_id, db.TransitionChannel.channel_id == origin_chat.id))
                assert transition.id != transition_id
                transition_id = transition.id
                assert ("↻ Проверить готовность", None, f"transition:menu:id:{transition_id}") in reply_buttons
                assert transition.status == "awaiting_sync"
                assert transition.binding_pending
                assert transition.message_id == 21
                assert json.loads(transition.snapshot_json)["link_preview_options"] == preview
                before_binding_sequence = transition.last_ingest_sequence - 1

            stale_update = runtime.record_channel_post(
                channel_id=origin_chat.id,
                message_id=21,
                snapshot={"kind": "text", "text": invite},
                ingest_sequence=before_binding_sequence,
            )
            assert stale_update.get("ready_notification_id") is None

            ready_ids = []

            async def record_ready_notice(notice_id):
                ready_ids.append(notice_id)

            async def sync_original():
                await app.on_transition_channel_post_edited(Message.model_validate({
                    **source_post, "text": invite + " ✅", "edit_date": timestamp,
                }))
                await asyncio.gather(*app._TRANSITION_READY_TASKS)

            spool = Path(temp) / "transition-inbox"
            with patch.object(runtime, "TRANSITION_POST_SPOOL_DIR", spool), \
                    patch.object(app, "_transition_automation_enabled", return_value=True), \
                    patch.object(app, "_deliver_transition_ready_notice", record_ready_notice):
                asyncio.run(sync_original())
            ready_id, = ready_ids
            assert spool.is_dir() and not list(spool.iterdir())
            with Session() as s:
                transition = s.get(db.TransitionChannel, transition_id)
                assert transition.status == "active"
                assert not transition.binding_pending
                assert json.loads(transition.snapshot_json)["link_preview_options"] == preview
                ready_notice = s.get(db.WorkerNotification, ready_id)
                assert "Публикация переходника подтверждена" in ready_notice.text

            # A channel paused by the old membership handler can be rechecked.
            with Session.begin() as s:
                transition = s.get(db.TransitionChannel, transition_id)
                transition.status = "no_rights"
                transition.status_reason = "Траффер больше не является владельцем или администратором переходника."
            rights_ok, confirmed, _message = asyncio.run(app._refresh_transition_access(
                channel_bot, transition_id, expected_worker_id=worker_id,
            ))
            assert rights_ok and confirmed
            assert channel_bot.checked_user_ids == [channel_bot.id, channel_bot.id]
            with Session() as s:
                transition = s.get(db.TransitionChannel, transition_id)
                assert transition.status == "active"
                assert transition.auto_replace_enabled

            # A newcomer can register a post before their first offer link exists.
            with Session.begin() as s:
                s.get(db.Offer, offer_id).is_open = False
                newcomer = db.Worker(tg_id=987654322, is_approved=True)
                another_worker = db.Worker(tg_id=987654323, is_approved=True)
                s.add_all([newcomer, another_worker])
                s.flush()
                newcomer_id = int(newcomer.id)
                another_worker_id = int(another_worker.id)
            newcomer_chat = SimpleNamespace(
                id=-100778, type="channel", title="Новый переходник", username="new_bridge",
            )
            newcomer_bot = ChannelBot(newcomer_chat)
            newcomer_answers: list[tuple[str, dict]] = []

            async def newcomer_answer(text: str = "", **kwargs):
                newcomer_answers.append((text, kwargs))

            newcomer_message = SimpleNamespace(
                from_user=SimpleNamespace(
                    id=987654322, username="newcomer", full_name="Новый траффер",
                ),
                bot=newcomer_bot, text="Скоро здесь появится ссылка",
                forward_origin=SimpleNamespace(
                    type="channel", chat=newcomer_chat, message_id=22,
                ),
                answer=newcomer_answer,
            )
            with Session() as s:
                newcomer = s.get(db.Worker, newcomer_id)
            with patch.object(app, "get_or_create_worker", return_value=newcomer), \
                    patch.object(app, "_transition_automation_enabled", return_value=True):
                newcomer_bot.can_edit_messages = False
                state = State()
                asyncio.run(app.transition_bind_receive(newcomer_message, state))
                assert not state.cleared
                assert "Изменение сообщений" in newcomer_answers.pop()[0]
                newcomer_bot.can_edit_messages = True
                asyncio.run(app.transition_bind_receive(newcomer_message, State()))
            assert "Публикация сохранена заранее" in newcomer_answers[0][0]
            assert any(
                button.callback_data == "offers"
                for row in newcomer_answers[0][1]["reply_markup"].inline_keyboard
                for button in row
            )
            with Session() as s:
                waiting = s.scalar(
                    app.select(db.TransitionChannel)
                    .where(db.TransitionChannel.worker_id == newcomer_id)
                )
                assert waiting.status == "awaiting_link"
                assert waiting.binding_pending
                assert not waiting.auto_replace_enabled
                pending_summary = runtime.worker_transition_summary(newcomer_id)
                pending_buttons = [
                    button.callback_data
                    for row in app._transition_menu_markup(pending_summary).inline_keyboard
                    for button in row
                ]
                assert "offers" in pending_buttons

            with patch.object(app, "get_or_create_worker", return_value=another_worker):
                asyncio.run(app.transition_bind_receive(newcomer_message, State()))
            assert "Публикация сохранена заранее" in newcomer_answers[-1][0]
            with Session() as s:
                assert runtime.confirmed_transition_channel_tx(s, newcomer_chat.id) is None
                assert runtime.worker_transition_tx(s, another_worker_id).binding_pending
            allowed, _channel_id, _reason = asyncio.run(app._validate_offer_channel_id_for_creation(
                newcomer_bot, newcomer_chat.id,
            ))
            assert allowed

            no_link_update = runtime.record_channel_post(
                channel_id=-100778, message_id=22,
                snapshot={
                    "kind": "text", "text": "Скоро здесь появится ссылка.",
                    "entities": [], "reply_markup": None,
                    "show_caption_above_media": False,
                },
            )
            assert no_link_update.get("ready_notification_id") is None
            with Session() as s:
                waiting = s.scalar(
                    app.select(db.TransitionChannel)
                    .where(db.TransitionChannel.worker_id == newcomer_id)
                )
                assert waiting.status == "awaiting_link"
                assert s.scalar(
                    app.select(db.WorkerNotification.id)
                    .where(db.WorkerNotification.worker_id == newcomer_id)
                    .where(db.WorkerNotification.category.like("transition_needs_link:%"))
                    .limit(1)
                ) is None

            with Session.begin() as s:
                s.get(db.Offer, offer_id).is_open = True
                queued_offer = db.Offer(
                    title="Запланированный оффер", channel_id=newcomer_chat.id,
                    description="", price_uah=100, is_open=False, auto_start_queued=True,
                )
                s.add(queued_offer)
                for owner_id, invite_code in (
                    (newcomer_id, "newcomerTest"), (another_worker_id, "anotherTest"),
                ):
                    link = db.WorkerOfferLink(
                        worker_id=owner_id, offer_id=offer_id,
                        invite_link=f"https://t.me/+{invite_code}", invite_code=invite_code,
                        link_name="Первая ссылка", is_active=True,
                    )
                    s.add(link)
                    s.flush()
                    app._record_transition_link_history_tx(s, link)
            linked_snapshot = {
                "kind": "text", "text": "https://t.me/+newcomerTest",
                "entities": [], "reply_markup": None, "show_caption_above_media": False,
            }
            blocked_update = runtime.record_channel_post(
                channel_id=-100778, message_id=22, snapshot=linked_snapshot,
            )
            assert blocked_update.get("ready_notification_id") is None
            assert runtime.worker_transition_summary(newcomer_id)["status"] == "binding_conflict"
            with Session.begin() as s:
                assert runtime.confirmed_transition_channel_tx(s, newcomer_chat.id) is None
                queued = s.get(db.Offer, queued_offer.id)
                queued.auto_start_queued = False
                queued.is_open = True
            active_offer_update = runtime.record_channel_post(
                channel_id=-100778, message_id=22, snapshot=linked_snapshot,
            )
            assert active_offer_update.get("ready_notification_id") is None
            with Session.begin() as s:
                assert runtime.confirmed_transition_channel_tx(s, newcomer_chat.id) is None
                s.get(db.Offer, queued_offer.id).is_open = False
            competing_sequence = runtime.new_channel_post_ingest_sequence()
            competing_update = runtime.record_channel_post(
                channel_id=-100778, message_id=22,
                snapshot=dict(linked_snapshot, text="https://t.me/+newcomerTest https://t.me/+anotherTest"),
                ingest_sequence=competing_sequence,
            )
            assert competing_update.get("ready_notification_id") is None
            out_of_order_update = runtime.record_channel_post(
                channel_id=-100778, message_id=22, snapshot=linked_snapshot,
                ingest_sequence=competing_sequence - 1,
            )
            assert out_of_order_update.get("ready_notification_id") is None
            linked_update = runtime.record_channel_post(
                channel_id=-100778, message_id=22, snapshot=linked_snapshot,
            )
            assert linked_update["ready_notification_id"] is not None
            with Session() as s:
                ready = s.scalar(
                    app.select(db.TransitionChannel)
                    .where(db.TransitionChannel.worker_id == newcomer_id)
                )
                assert ready.status == "active"
                assert ready.auto_replace_enabled
                assert not ready.binding_pending
                assert runtime.worker_transition_tx(s, another_worker_id).binding_pending
            assert runtime.worker_transition_summary(another_worker_id)["status"] == "binding_conflict"
            allowed, _channel_id, reason = asyncio.run(app._validate_offer_channel_id_for_creation(
                newcomer_bot, newcomer_chat.id,
            ))
            assert not allowed and "уже подключён как переходник" in reason
        finally:
            app.session = original_session
            db.session = original_db_session
            runtime.session = original_runtime_session
            engine.dispose()
    print("Transition onboarding feedback: OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
