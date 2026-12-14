"""A creator's channel buttons open a source metric with observed events."""
from __future__ import annotations

import asyncio
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
scratch = tempfile.TemporaryDirectory(prefix="statbot_admin_person_navigation_")
os.environ["DATABASE_URL"] = "sqlite:///" + (Path(scratch.name) / "bootstrap.db").as_posix()
os.environ["APP_ENV"] = "development"
os.environ["BOT_TOKEN"] = "123456:TESTTOKEN"

import channel_admin_service as service  # noqa: E402
import channel_admin_ui as ui  # noqa: E402
import db  # noqa: E402
from aiogram.types import CallbackQuery, Message  # noqa: E402
from sqlalchemy import create_engine, text  # noqa: E402
from sqlalchemy.orm import sessionmaker  # noqa: E402
from sqlalchemy.pool import StaticPool  # noqa: E402

pg_url = os.environ.get("CHANNEL_ADMIN_TEST_DATABASE_URL")
test_engine = create_engine(pg_url) if pg_url else create_engine(
    "sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
Session = sessionmaker(bind=test_engine)
previous_session = service.session


@contextmanager
def isolated_session():
    with Session() as s:
        yield s


class FakeMessage:
    text = ""
    markup = None

    async def answer(self, text, **kwargs):
        self.text = text
        self.markup = kwargs.get("reply_markup")


CREATOR, QUIET_ADMIN = 884001, 884002
JOIN_CHANNEL, REQUEST_CHANNEL, MIXED_CHANNEL = -100830001, -100830002, -100830003
LINK_CHANNEL = -100830004
at = datetime.now(timezone.utc)
channel_dates = {
    JOIN_CHANNEL: at - timedelta(days=2),
    REQUEST_CHANNEL: at - timedelta(days=3),
    MIXED_CHANNEL: at,
    LINK_CHANNEL: at - timedelta(days=1),
}

try:
    db.Base.metadata.create_all(test_engine)
    service.session = isolated_session
    with isolated_session() as s, s.begin():
        s.add_all(db.Offer(title="Offer channel", description="", channel_id=channel_id, start_at=seen)
                  for channel_id, seen in channel_dates.items())
        s.add(db.ChannelAdminPerson(user_tg_id=CREATOR, display_name="Creator",
            is_bot=False, confirmed_admin_ever=True, first_seen_at=at, last_seen_at=at))
        s.add(db.ChannelAdminPerson(user_tg_id=QUIET_ADMIN, display_name="Quiet admin",
            is_bot=False, confirmed_admin_ever=True, first_seen_at=at, last_seen_at=at))
        s.add(db.ChannelAdminChannel(channel_id=JOIN_CHANNEL, title="One & <Two>",
            first_seen_at=channel_dates[JOIN_CHANNEL]))
        s.add(db.ChannelAdminChannel(channel_id=MIXED_CHANNEL, title="Mixed",
            first_seen_at=channel_dates[MIXED_CHANNEL]))
        s.add(db.ChannelAdminRole(channel_id=JOIN_CHANNEL, user_tg_id=CREATOR,
            role="administrator", is_current=False, first_seen_at=at - timedelta(days=3),
            last_seen_at=at, removed_at=at))
        s.add(db.ChannelAdminRole(channel_id=REQUEST_CHANNEL, user_tg_id=CREATOR,
            role="creator", is_current=True, first_seen_at=channel_dates[REQUEST_CHANNEL], last_seen_at=at))
        s.add(db.ChannelAdminRoleHistory(channel_id=JOIN_CHANNEL, user_tg_id=CREATOR,
            old_role="administrator", new_role="", changed_at=at))
        s.add(db.ObservedInviteLink(channel_id=LINK_CHANNEL, creator_tg_id=CREATOR,
            invite_link="https://t.me/+LinkOnly", channel_title="Link catalog channel",
            first_seen_at=channel_dates[LINK_CHANNEL], last_seen_at=channel_dates[LINK_CHANNEL]))
        s.add(db.ObservedInviteLink(channel_id=JOIN_CHANNEL, creator_tg_id=CREATOR,
            invite_link="https://t.me/+AnotherLink", first_seen_at=at, last_seen_at=at))
        for index, (channel_id, kind, user_id) in enumerate((
            (JOIN_CHANNEL, "join", 884101), (JOIN_CHANNEL, "join", 884101),
            (REQUEST_CHANNEL, "request", 884101),
            (MIXED_CHANNEL, "request", 884101),
            (MIXED_CHANNEL, "join", 884101), (MIXED_CHANNEL, "join", 884102),
        )):
            s.add(db.ChannelTrafficEvent(event_key=f"{kind}:person-{index}",
                event_kind=kind, channel_id=channel_id, user_tg_id=user_id,
                event_at=channel_dates[REQUEST_CHANNEL] if channel_id == REQUEST_CHANNEL else at,
                received_at=at, admission="outside",
                source_kind="admin", source_id=CREATOR, creator_tg_id=CREATOR,
                invite_link="https://t.me/+PersonExact", invite_code="PersonExact",
                link_quality="exact"))
    card = service.person_card(CREATOR)
    assert tuple(card["activity"][k] for k in ("requests", "request_people", "joins", "join_people")) == (2, 1, 4, 2)
    assert service.person_card(QUIET_ADMIN)["activity"]["requests"] == 0
    catalog = service.person_link_channels(CREATOR)
    assert [row["channel_id"] for row in catalog["rows"]] == [LINK_CHANNEL, JOIN_CHANNEL]
    assert not catalog["rows"][0]["has_card"]
    rows = {row["offer_id"]: row for row in card["projects"]}
    assert list(rows) == [MIXED_CHANNEL, JOIN_CHANNEL, REQUEST_CHANNEL]
    assert [row["offer_id"] for row in service.person_card(CREATOR, 1, size=2)["projects"]] == [REQUEST_CHANNEL]
    roles = service.person_roles_page(CREATOR)["rows"]
    assert [row["channel_id"] for row in roles] == [JOIN_CHANNEL, REQUEST_CHANNEL]
    assert [row["id"] for row in service.channels_page()["rows"]] == [MIXED_CHANNEL, JOIN_CHANNEL]
    assert [row["id"] for row in service.projects_page(size=2)["rows"]] == [MIXED_CHANNEL, LINK_CHANNEL]
    assert [row["id"] for row in service.projects_page(page=1, size=2)["rows"]] == [JOIN_CHANNEL, REQUEST_CHANNEL]
    assert [(rows[channel]["request_events"], rows[channel]["join_events"],
             rows[channel]["audience"], rows[channel]["event_kind"])
            for channel in (JOIN_CHANNEL, REQUEST_CHANNEL, MIXED_CHANNEL)] == [
                (0, 2, 1, "join"), (1, 0, 1, "request"), (1, 2, 2, "request")]

    async def check_ui():
        target = FakeMessage()
        token = ui._STAT_KIND.set("join")
        try:
            await ui.person(target, CREATOR)
        finally:
            ui._STAT_KIND.reset(token)
        assert "Общая история заявок и вступлений." in target.text
        assert "Заявок: <b>2</b> · людей: 1" in target.text
        assert "One &amp; &lt;Two&gt;" in target.text and "Снятие замечено" in target.text
        assert "Заявок: 0 · вступлений: 2" in target.text
        assert "Заявок: 1 · вступлений: 2" in target.text
        callbacks = [button.callback_data for row in target.markup.inline_keyboard
                     for button in row if button.callback_data.startswith("ca:source:")]
        assert set(callbacks) == {
            f"ca:source:{JOIN_CHANNEL}:admin:{CREATOR}:j",
            f"ca:source:{REQUEST_CHANNEL}:admin:{CREATOR}:r",
            f"ca:source:{MIXED_CHANNEL}:admin:{CREATOR}:r",
        }
        for callback in callbacks:
            _, _, channel, kind, actor_id, metric = callback.split(":")
            token = ui._STAT_KIND.set("join" if metric == "j" else "request")
            try:
                await ui.source(target, int(channel), kind, int(actor_id))
            finally:
                ui._STAT_KIND.reset(token)
            assert "Всего обращались к источнику: <b>1</b>" in target.text
        await ui.person_links(target, CREATOR)
        assert "Link catalog channel" in target.text
        with patch.object(ui, "session", isolated_session):
            await ui.history(target, CREATOR, 0)
        assert "One &amp; &lt;Two&gt;" in target.text and "Администратор → снят" in target.text

        query = CallbackQuery.model_validate(dict(
            id="person-card", chat_instance="test", data=f"ca:person:{CREATOR}",
            from_user=dict(id=999, is_bot=False, first_name="Owner"),
            message=dict(message_id=1, date=at, chat=dict(id=999, type="private")),
        ))
        state = SimpleNamespace(get_state=AsyncMock(return_value=None))

        def unavailable(s, *_):
            s.execute(text("SELECT person_card_test_missing_column"))

        with (patch.object(service, "_person_activity", unavailable),
              patch.object(ui, "has_permission", return_value=True),
              patch.object(CallbackQuery, "answer", new_callable=AsyncMock),
              patch.object(Message, "edit_text", new_callable=AsyncMock) as edit,
              patch.object(Message, "answer", new_callable=AsyncMock) as answer):
            await ui.callback(query, state)
            edit.assert_awaited_once()
            answer.assert_not_awaited()
            body = edit.await_args.args[0]
            assert "Статистика временно недоступна" in body
            assert "One &amp; &lt;Two&gt;" in body and "Полных ссылок в каталоге: <b>2</b>" in body

    asyncio.run(check_ui())
    print("Channel administrator person/source metric navigation: OK", flush=True)
finally:
    service.session = previous_session
    test_engine.dispose()
    db.engine.dispose()
    scratch.cleanup()
