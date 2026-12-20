"""Regression checks for durable, ordered invite-link revocation on offer stop."""

from __future__ import annotations

import asyncio
import inspect
import sys
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramRetryAfter
from aiogram.methods import RevokeChatInviteLink
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker


ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app
import db
from db import Base, InviteLinkRevocation, Offer, Worker, WorkerOfferLink


def _buttons(markup) -> list[tuple[str, str]]:
    return [
        (str(button.text or ""), str(button.callback_data or ""))
        for row in getattr(markup, "inline_keyboard", [])
        for button in row
    ]


class _FakeTelegramBot:
    def __init__(self, fail_once: str):
        self.fail_once = str(fail_once)
        self.failed = False
        self.calls: list[tuple[int, str]] = []

    async def revoke_chat_invite_link(self, *, chat_id: int, invite_link: str):
        self.calls.append((int(chat_id), str(invite_link)))
        if str(invite_link) == self.fail_once and not self.failed:
            self.failed = True
            raise TimeoutError("simulated Telegram timeout")
        return object()


class _RateLimitedTelegramBot:
    def __init__(self, retry_after: int):
        self.retry_after = int(retry_after)
        self.calls: list[tuple[int, str]] = []

    async def revoke_chat_invite_link(self, *, chat_id: int, invite_link: str):
        self.calls.append((int(chat_id), str(invite_link)))
        raise TelegramRetryAfter(
            RevokeChatInviteLink(
                chat_id=int(chat_id),
                invite_link=str(invite_link),
            ),
            "simulated flood control",
            self.retry_after,
        )


class _NoPermissionTelegramBot:
    def __init__(self, errors):
        self.errors = errors
        self.calls = []

    async def revoke_chat_invite_link(self, *, chat_id: int, invite_link: str):
        self.calls.append(invite_link)
        if invite_link in self.errors:
            error, message = self.errors[invite_link]
            raise error(RevokeChatInviteLink(chat_id=chat_id, invite_link=invite_link), message)
        return object()


def main() -> int:
    with TemporaryDirectory(prefix="offer_stop_revoke_") as temp_dir:
        engine = create_engine(
            f"sqlite:///{Path(temp_dir) / 'stop_revoke.sqlite3'}",
            future=True,
        )
        Session = sessionmaker(
            bind=engine,
            autoflush=False,
            expire_on_commit=False,
        )
        Base.metadata.create_all(engine)

        original_session = app.session
        original_db_session = db.session
        original_bot = app.bot
        try:
            app.session = lambda: Session()
            db.session = lambda: Session()

            with Session.begin() as s:
                worker = Worker(
                    tg_id=77101,
                    username="ordered_revoke",
                    display_name="Ordered revoke",
                    is_approved=True,
                )
                offer = Offer(
                    title="Ordered stop revocation",
                    channel_id=-10077101,
                    price_uah=2500,
                    description="",
                    is_open=True,
                )
                s.add_all([worker, offer])
                s.flush()
                worker_id = int(worker.id)
                offer_id = int(offer.id)
                ordered_links = [
                    "https://t.me/+z-created-first",
                    "https://t.me/+a-created-second",
                    "https://t.me/+m-created-third",
                ]
                for index, invite_link in enumerate(ordered_links, start=1):
                    s.add(WorkerOfferLink(
                        worker_id=worker_id,
                        offer_id=offer_id,
                        invite_link=invite_link,
                        invite_code=f"code-{index}",
                        link_name=f"Link {index}",
                        is_active=True,
                    ))
                s.add(WorkerOfferLink(
                    worker_id=worker_id,
                    offer_id=offer_id,
                    invite_link="https://t.me/+already-revoked",
                    invite_code="old",
                    link_name="Old",
                    is_active=False,
                    revoked_at=datetime.now(timezone.utc),
                ))

            stop_result = app._manual_stop_offer_and_freeze_sync(offer_id)
            assert stop_result["status"] == "ok"
            assert stop_result["invite_links_to_revoke"] == ordered_links
            assert stop_result["revocations_queued"] == 3

            with Session() as s:
                current_offer = s.get(Offer, offer_id)
                assert current_offer is not None and not bool(current_offer.is_open)
                queued_links = list(s.scalars(
                    select(InviteLinkRevocation.invite_link)
                    .order_by(InviteLinkRevocation.id.asc())
                ).all())
                assert queued_links == ordered_links

            pending_view = app._build_admin_offer_detail_view(offer_id, page=4)
            assert pending_view is not None
            assert "Отзыв ссылок: ◌ в очереди *3* из *3*" in pending_view[0]
            assert (
                "→ Повторить отзыв ссылок",
                f"adm_offer_revoke_links:{offer_id}:sp:4",
            ) in _buttons(pending_view[1])

            fake_bot = _FakeTelegramBot(fail_once=ordered_links[1])
            app.bot = fake_bot

            async def _exercise_retries():
                first = await app._retry_invite_link_revocations(
                    limit=3,
                    chat_id=-10077101,
                    invite_links=ordered_links,
                    force=True,
                )
                assert first == {"revoked": 2, "failed": 1}
                second = await app._retry_invite_link_revocations(
                    limit=3,
                    chat_id=-10077101,
                    invite_links=ordered_links,
                    force=True,
                )
                assert second == {"revoked": 1, "failed": 0}

            asyncio.run(_exercise_retries())
            assert fake_bot.calls == [
                (-10077101, ordered_links[0]),
                (-10077101, ordered_links[1]),
                (-10077101, ordered_links[2]),
                (-10077101, ordered_links[1]),
            ]

            with Session() as s:
                assert s.scalar(select(InviteLinkRevocation.id)) is None
                stored_links = list(s.scalars(
                    select(WorkerOfferLink)
                    .where(WorkerOfferLink.offer_id == offer_id)
                    .order_by(WorkerOfferLink.id.asc())
                ).all())
                assert len(stored_links) == 4  # history is preserved, not deleted
                assert all(not bool(row.is_active) for row in stored_links)
                assert all(row.revoked_at is not None for row in stored_links)

            completed_view = app._build_admin_offer_detail_view(offer_id, page=4)
            assert completed_view is not None
            assert "Отзыв ссылок: ✓ все отозваны" in completed_view[0]
            assert not any(
                callback.startswith("adm_offer_revoke_links:")
                for _text, callback in _buttons(completed_view[1])
            )

            repeated = app._manual_stop_offer_and_freeze_sync(offer_id)
            assert repeated["status"] == "already_closed"
            with Session() as s:
                assert s.scalar(select(InviteLinkRevocation.id)) is None

            # Confirmed channel-access loss uses the same durable revocation
            # path even though Telegram may not let the bot revoke immediately.
            with Session.begin() as s:
                auto_offer = Offer(
                    title="Automatic access-loss stop",
                    channel_id=-10077102,
                    price_uah=1800,
                    description="",
                    is_open=True,
                    channel_access_failure_count=app.OFFER_ACCESS_FAILURE_CONFIRMATIONS,
                )
                s.add(auto_offer)
                s.flush()
                auto_offer_id = int(auto_offer.id)
                s.add(WorkerOfferLink(
                    worker_id=worker_id,
                    offer_id=auto_offer_id,
                    invite_link="https://t.me/+auto-access-loss",
                    invite_code="auto",
                    link_name="Auto",
                    is_active=True,
                ))
            assert app._auto_stop_offer_for_access_loss_sync(
                auto_offer_id,
                "invite_permission_lost",
            )
            with Session() as s:
                auto_offer = s.get(Offer, auto_offer_id)
                assert auto_offer is not None and not bool(auto_offer.is_open)
                auto_jobs = list(s.scalars(
                    select(InviteLinkRevocation.invite_link)
                    .where(InviteLinkRevocation.chat_id == -10077102)
                ).all())
                assert auto_jobs == ["https://t.me/+auto-access-loss"]

            # A Telegram-created link must remain recoverable even if it could
            # not be persisted as WorkerOfferLink and the first revoke timed out.
            orphan_link = "https://t.me/+durable-orphan"
            orphan_bot = _FakeTelegramBot(fail_once=orphan_link)
            app.bot = orphan_bot
            first_orphan_result = asyncio.run(
                app._queue_and_retry_invite_link_revocation(
                    -10077104,
                    orphan_link,
                )
            )
            assert not first_orphan_result
            with Session() as s:
                assert s.scalar(
                    select(InviteLinkRevocation.id)
                    .where(InviteLinkRevocation.chat_id == -10077104)
                    .where(InviteLinkRevocation.invite_link == orphan_link)
                ) is not None
            second_orphan_result = asyncio.run(
                app._queue_and_retry_invite_link_revocation(
                    -10077104,
                    orphan_link,
                )
            )
            assert second_orphan_result
            assert orphan_bot.calls == [
                (-10077104, orphan_link),
                (-10077104, orphan_link),
            ]

            # Retain blocked rows and let only a deliberate manual retry clear
            # them. Existing errors must stop immediately on upgrade as well.
            blocked_chat = -10077105
            admin_link = "https://t.me/+admin-required"
            forbidden_link = "https://t.me/+forbidden"
            legacy_link = "https://t.me/+legacy-permission-error"
            valid_link = "https://t.me/+unaffected"
            permission_links = [admin_link, forbidden_link, legacy_link, valid_link]
            with Session.begin() as s:
                assert app._queue_invite_link_revocations_tx(s, blocked_chat, permission_links) == 4
                s.flush()
                legacy = s.scalar(
                    select(InviteLinkRevocation).where(InviteLinkRevocation.invite_link == legacy_link)
                )
                legacy.last_error = "telegram_api_error: Telegram server says - Bad Request: CHAT_ADMIN_REQUIRED"
                legacy.attempts = 71
            permission_bot = _NoPermissionTelegramBot({
                admin_link: (TelegramBadRequest, "Bad Request: CHAT_ADMIN_REQUIRED"),
                forbidden_link: (TelegramForbiddenError, "Forbidden: bot was kicked from the channel chat"),
            })
            app.bot = permission_bot
            result = asyncio.run(app._retry_invite_link_revocations(chat_id=blocked_chat))
            assert result == {"revoked": 1, "failed": 2}
            assert permission_bot.calls == [admin_link, forbidden_link, valid_link]
            for force in (False, True):
                result = asyncio.run(app._retry_invite_link_revocations(chat_id=blocked_chat, force=force))
                assert result == {"revoked": 0, "failed": 0}
            assert len(permission_bot.calls) == 3
            with Session.begin() as s:
                assert app._queue_invite_link_revocations_tx(s, blocked_chat, permission_links[:-1]) == 0
                assert app._pending_invite_link_revocations_count(s, blocked_chat, permission_links) == 3
                assert app._pending_invite_link_revocations_count(s, blocked_chat, permission_links, blocked=True) == 3
                assert app._pending_invite_link_revocations_count(s, blocked_chat, permission_links, blocked=False) == 0
                blocked_jobs = s.scalars(
                    select(InviteLinkRevocation)
                    .where(InviteLinkRevocation.chat_id == blocked_chat)
                    .order_by(InviteLinkRevocation.id.asc())
                ).all()
                assert [row.attempts for row in blocked_jobs] == [1, 1, 71]
                assert all(row.next_attempt_at is None for row in blocked_jobs[:2])
            permission_bot.errors.clear()
            result = asyncio.run(app._retry_invite_link_revocations(
                chat_id=blocked_chat, invite_links=permission_links, force=True, retry_blocked=True,
            ))
            assert result == {"revoked": 3, "failed": 0}
            assert permission_bot.calls[3:] == [admin_link, forbidden_link, legacy_link]

            # One Telegram 429 pauses the rest of the selected batch instead
            # of sleeping/retrying every link and worsening flood control.
            rate_limited_links = [
                "https://t.me/+rate-one",
                "https://t.me/+rate-two",
                "https://t.me/+rate-three",
            ]
            with Session.begin() as s:
                assert app._queue_invite_link_revocations_tx(
                    s,
                    -10077103,
                    rate_limited_links,
                ) == len(rate_limited_links)
            rate_bot = _RateLimitedTelegramBot(retry_after=180)
            app.bot = rate_bot
            rate_started_at = datetime.now(timezone.utc)
            rate_result = asyncio.run(app._retry_invite_link_revocations(
                limit=len(rate_limited_links),
                chat_id=-10077103,
                invite_links=rate_limited_links,
                force=True,
            ))
            assert rate_result == {"revoked": 0, "failed": 1}
            assert rate_bot.calls == [(-10077103, rate_limited_links[0])]
            with Session() as s:
                rate_jobs = list(s.scalars(
                    select(InviteLinkRevocation)
                    .where(InviteLinkRevocation.chat_id == -10077103)
                    .order_by(InviteLinkRevocation.id.asc())
                ).all())
                assert len(rate_jobs) == len(rate_limited_links)
                assert [int(row.attempts or 0) for row in rate_jobs] == [1, 0, 0]
                assert all(row.next_attempt_at is not None for row in rate_jobs)
                assert all(
                    (
                        app._utc_aware_datetime(row.next_attempt_at)
                        - rate_started_at
                    ).total_seconds() >= 170
                    for row in rate_jobs
                )

            # Blocking a worker queues every still-active personal link across
            # all offers and channels before the access-state transaction ends.
            with Session.begin() as s:
                block_offer_one = Offer(
                    title="Block cleanup one",
                    channel_id=-10077111,
                    price_uah=100,
                    description="",
                    is_open=True,
                )
                block_offer_two = Offer(
                    title="Block cleanup two",
                    channel_id=-10077112,
                    price_uah=100,
                    description="",
                    is_open=True,
                )
                s.add_all([block_offer_one, block_offer_two])
                s.flush()
                block_links = [
                    (-10077111, int(block_offer_one.id), "https://t.me/+block-one"),
                    (-10077112, int(block_offer_two.id), "https://t.me/+block-two"),
                ]
                for _chat_id, block_offer_id, invite_link in block_links:
                    s.add(WorkerOfferLink(
                        worker_id=worker_id,
                        offer_id=block_offer_id,
                        invite_link=invite_link,
                        invite_code=invite_link.rsplit("+", 1)[-1],
                        link_name="Block cleanup",
                        is_active=True,
                    ))
                s.flush()
                plans = app._queue_worker_invite_link_revocations_tx(s, worker_id)
                planned = {
                    (int(plan["chat_id"]), invite_link)
                    for plan in plans
                    for invite_link in list(plan["invite_links"])
                }
                assert {
                    (-10077111, "https://t.me/+block-one"),
                    (-10077112, "https://t.me/+block-two"),
                }.issubset(planned)
            with Session() as s:
                for chat_id, _offer_id, invite_link in block_links:
                    assert s.scalar(
                        select(InviteLinkRevocation.id)
                        .where(InviteLinkRevocation.chat_id == chat_id)
                        .where(InviteLinkRevocation.invite_link == invite_link)
                    ) is not None

            # PostgreSQL row locks close the race with a link being persisted
            # at the same moment as an administrator stops the offer.
            assert ".with_for_update()" in inspect.getsource(
                app._manual_stop_offer_and_freeze_sync
            )
            for handler in (app.cb_offer_take, app.offer_newlink, app.adm_offer_newlink):
                handler_source = inspect.getsource(handler)
                assert ".with_for_update()" in handler_source, handler.__name__
                assert "_queue_and_retry_invite_link_revocation" in handler_source
                assert "_is_worker_active_for_actions" in handler_source
            block_source = inspect.getsource(app.adm_block_confirm)
            assert ".with_for_update()" in block_source
            assert "_queue_worker_invite_link_revocations_tx" in block_source
            revoke_source = inspect.getsource(app._revoke_chat_invite_link_safe)
            assert '"invite link is revoked"' in revoke_source
            retry_source = inspect.getsource(app._retry_invite_link_revocations)
            assert "max_retries=1" in retry_source
            assert 'failure_kind == "rate_limited"' in retry_source
        finally:
            app.session = original_session
            db.session = original_db_session
            app.bot = original_bot
            engine.dispose()

    print("OK: ordered durable offer-stop link revocation checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
