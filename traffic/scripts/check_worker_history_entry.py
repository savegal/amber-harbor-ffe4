"""Exercise the real history panels and their Telegram payloads offline."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


class Callback:
    def __init__(self, data, *, markup=None, photo=False, text=""):
        self.data = data
        self.from_user = SimpleNamespace(id=1001, username="worker", full_name="Worker")
        self.message = SimpleNamespace(
            chat=SimpleNamespace(id=1001, type="private"), message_id=11,
            text=None if photo else text, caption=text if photo else None,
            photo=[object()] if photo else None,
            reply_markup=markup,
        )
        self.answers = []

    async def answer(self, *args, **kwargs):
        self.answers.append((args, kwargs))


class State:
    def __init__(self):
        self.data = {"unfinished_wallet_form": True}

    async def get_state(self):
        return "WorkerProfileForm:wallet"

    async def clear(self):
        self.data.clear()


class PanelBot:
    def __init__(self):
        self.panels = []
        self.invalid_payloads = []

    def record(self, kind, text, markup):
        payload = markup.model_dump(exclude_none=True)
        for row in payload["inline_keyboard"]:
            for button in row:
                if button.get("style") not in {None, "primary", "success", "danger"}:
                    self.invalid_payloads.append(button)
                    raise AssertionError(f"Invalid Telegram style: {button!r}")
                assert len(button.get("callback_data", "").encode("utf-8")) <= 64
        self.panels.append((kind, text, markup))
        return SimpleNamespace(chat=SimpleNamespace(id=1001), message_id=12)

    async def edit_message_text(self, *, text, reply_markup, **_kwargs):
        return self.record("text", text, reply_markup)

    async def send_message(self, *, text, reply_markup, **_kwargs):
        return self.record("text", text, reply_markup)

    async def edit_message_media(self, *, media, reply_markup, **_kwargs):
        return self.record("photo", media.caption, reply_markup)

    async def send_photo(self, *, caption, reply_markup, **_kwargs):
        return self.record("photo", caption, reply_markup)

    async def delete_message(self, **_kwargs):
        return True


def callbacks(markup):
    return [button.callback_data for row in markup.inline_keyboard for button in row]


async def check(app, db):
    now = datetime.now(timezone.utc)
    with db.session() as s:
        worker = db.Worker(tg_id=1001, is_approved=True, display_name="Worker")
        s.add(worker)
        s.commit()
    fake_bot = PanelBot()
    ui_state = {}
    with patch.object(app, "bot", fake_bot), \
            patch.object(app, "get_or_create_worker", return_value=worker), \
            patch.object(app, "_interface_image_photo_file_id", return_value=None), \
            patch.object(db, "get_ui_state", side_effect=lambda wid: ui_state.get(wid)), \
            patch.object(db, "set_ui_state", side_effect=lambda wid, value: ui_state.update({wid: value})):
        # Even an empty history must leave an unfinished payout form.
        state = State()
        await app.cb_history(Callback("history"), state)
        assert state.data == {}
        assert fake_bot.panels[-1][1] == app.HISTORY_EMPTY_ALL

        with db.session() as s:
            offers = []
            for i in range(12):
                offer = db.Offer(
                    title=f"Closed project {i}", description="", channel_id=-10000 - i,
                    price_uah=100, is_open=False, start_at=now - timedelta(days=3),
                    stop_at=now - timedelta(days=1, minutes=i),
                )
                s.add(offer)
                s.flush()
                offers.append(offer)
                s.add(db.OfferWorkerFinal(
                    worker_id=worker.id, offer_id=offer.id, raw_leads=i + 1,
                    final_earned_cents=(i + 1) * 100, snapshot_complete=True,
                ))
            s.add_all([
                db.Offer(title="Open hidden", description="", channel_id=-20001, price_uah=100, is_open=True),
                db.Offer(title="Queued hidden", description="", channel_id=-20002, price_uah=100,
                         is_open=False, auto_start_queued=True),
            ])
            s.commit()

        state = State()
        await app.cb_history(Callback("history"), state)
        assert state.data == {}
        first_markup = fake_bot.panels[-1][2]
        assert "Проектов: *12*" in fake_bot.panels[-1][1]
        first_ids = [value for value in callbacks(first_markup) if value.startswith("hist_offer:")]
        assert len(first_ids) == 10
        assert "history:page:1" in callbacks(first_markup)
        assert "history:page:0" in callbacks(first_markup)

        refresh = Callback("history:page:0", markup=first_markup)
        await app.cb_history_page(refresh)
        assert refresh.answers[-1][0] == ("Данные обновлены",)

        await app.cb_history_page(Callback("history:page:1"))
        last_ids = [value for value in callbacks(fake_bot.panels[-1][2]) if value.startswith("hist_offer:")]
        assert len(last_ids) == 2
        assert len(set(first_ids + last_ids)) == 12

        state = State()
        await app.cb_hist_offer(Callback(first_ids[0]), state)
        assert state.data == {}
        assert "├ Заявок: *1*" in fake_bot.panels[-1][1]
        assert "history" in callbacks(fake_bot.panels[-1][2])

        # Stopping an offer keeps its link rows and marks them inactive after
        # revocation. All six URLs must remain visible across archive pages.
        archive_urls = [f"https://t.me/+archived-{i}" for i in range(6)]
        with db.session() as s:
            peer = db.Worker(tg_id=1002, is_approved=True, display_name="Peer")
            s.add(peer)
            s.flush()
            archived_offer = s.get(db.Offer, offers[0].id)
            archived_offer.customer_rate_cents = 170
            for i, url in enumerate(archive_urls):
                s.add(db.WorkerOfferLink(
                    worker_id=worker.id, offer_id=offers[0].id,
                    invite_link=url, invite_code=f"archived-{i}", link_name=f"Archive {i}",
                    is_active=False, revoked_at=now,
                ))
            # Equivalent Telegram URL forms identify the same physical link.
            # A frozen source may use a different form from the issued URL.
            s.add(db.WorkerOfferLink(
                worker_id=worker.id, offer_id=offers[0].id,
                invite_link="https://t.me/joinchat/archived-0", invite_code="archived-0",
                link_name="Old alias", is_active=False, revoked_at=now,
            ))
            s.add(db.OfferWorkerFinalLead(
                worker_id=worker.id, offer_id=offers[0].id,
                source_lead_id=50001, user_tg_id=50001,
                invited_by_link="https://t.me/joinchat/archived-0",
                worker_price_uah=100, created_at=now - timedelta(days=2),
            ))
            s.add(db.WorkerOfferLink(
                worker_id=peer.id, offer_id=offers[0].id, invite_link="https://t.me/+peer-hidden",
                invite_code="peer-hidden", link_name="Peer link", is_active=False,
            ))
            s.add(db.WorkerOfferLink(
                worker_id=worker.id, offer_id=offers[1].id, invite_link="https://t.me/+other-project-hidden",
                invite_code="other-project-hidden", link_name="Other project", is_active=True,
            ))
            s.commit()
        seen_urls = []
        for detail_page in range(2):
            await app.cb_hist_offer(Callback(f"hist_offer:{offers[0].id}:page:0:detail:{detail_page}"))
            archive_text = fake_bot.panels[-1][1]
            assert "У тебя нет ссылок" not in archive_text
            assert "Архивные ссылки" in archive_text
            assert "├ Заявок: *1*" in archive_text
            assert "peer-hidden" not in archive_text and "other-project-hidden" not in archive_text
            visible = [url for url in archive_urls if f"`{url}`" in archive_text]
            assert archive_text.count("⊘ Отозвана") == len(visible)
            for url in visible:
                expected = 1 if url == archive_urls[0] else 0
                assert f"`{url}`\nЗаявок: *{expected}*" in archive_text
            assert "Нет полных данных" not in archive_text
            assert "joinchat/archived-0" not in archive_text
            seen_urls.extend(visible)
        assert seen_urls == archive_urls

        # During a delayed revocation the archive distinguishes a still live
        # link, and refresh reads the current flag without changing earnings.
        with db.session() as s:
            from sqlalchemy import select
            link = s.scalar(select(db.WorkerOfferLink).where(db.WorkerOfferLink.invite_link == archive_urls[0]))
            link.is_active = True
            link.revoked_at = None
            s.commit()
        await app.cb_hist_offer(Callback(first_ids[0]))
        assert "○ Действует" in fake_bot.panels[-1][1]
        assert "Ссылки не сохранены" not in fake_bot.panels[-1][1]
        with db.session() as s:
            link = s.scalar(select(db.WorkerOfferLink).where(db.WorkerOfferLink.invite_link == archive_urls[0]))
            link.is_active = False
            link.revoked_at = now
            s.commit()
        refreshed_card = Callback(first_ids[0], markup=fake_bot.panels[-1][2])
        await app.cb_hist_offer(refreshed_card)
        assert "○ Действует" not in fake_bot.panels[-1][1]
        assert refreshed_card.answers[-1][0] == ("Данные обновлены",)

        await app.cb_history(Callback("history"))
        assert "Проектов: *12*" in fake_bot.panels[-1][1]

        # The same refresh row must work in sendPhoto and editMessageMedia.
        with patch.object(app, "_interface_image_photo_file_id", return_value="test-photo"):
            await app.cb_history(Callback("history"))
            assert fake_bot.panels[-1][0] == "photo"
            await app.cb_history_page(Callback("history:page:1", photo=True))
            assert fake_bot.panels[-1][0] == "photo"

        # A later offer in the same channel owns this person's current Lead.
        # The old per-link counts must continue using the frozen result.
        with db.session() as s:
            reopened = db.Offer(
                title="Reopened channel", channel_id=offers[0].channel_id, description="",
                price_uah=100, is_open=True, start_at=now,
            )
            s.add(reopened)
            s.flush()
            s.add(db.Lead(
                worker_id=worker.id, offer_id=reopened.id, user_tg_id=50001,
                source_channel_id=reopened.channel_id, invited_by_link="https://t.me/+new-campaign",
                invited_by_code="new-campaign", worker_price_uah=100,
            ))
            s.commit()
        await app.cb_hist_offer(Callback(first_ids[0]))
        assert f"`{archive_urls[0]}`\nЗаявок: *1*" in fake_bot.panels[-1][1]
        with patch.object(app, "is_owner", side_effect=lambda tg_id: tg_id == 1001):
            await app.cb_hist_offer(Callback(first_ids[0]))
            owner_card = fake_bot.panels[-1][1]
            assert "Мой заработок по цене заказчика: *1.7* руб." in owner_card
            assert f"`{archive_urls[0]}`\nЗаявок: *1*" in owner_card

        # Accepted-count corrections must change both the headline and its
        # source row, including zero. Restoring the count is also absolute.
        for accepted in (0, 1):
            previous_text = fake_bot.panels[-1][1].replace("*", "").replace("`", "")
            with db.session() as s:
                pair = app._lead_count_load_pair_snapshot(s, offers[0].id, worker.id)
                app._lead_count_apply_correction_tx(
                    s, offer_id=offers[0].id, worker_id=worker.id,
                    key_or_prefix=pair.links[0].link_key, accepted_count=accepted,
                    operation_key=f"history-count-{accepted}", admin_tg_id=999,
                    reason_code="review_clarification", comment="History regression",
                )
                s.commit()
            await app.cb_hist_offer(Callback(
                first_ids[0], markup=fake_bot.panels[-1][2], text=previous_text,
            ))
            assert f"├ Заявок: *{accepted}*" in fake_bot.panels[-1][1]
            assert f"`{archive_urls[0]}`\nЗаявок: *{accepted}*" in fake_bot.panels[-1][1]
            if accepted:
                assert "├ Заявок: *1* (+1 заявка)" in fake_bot.panels[-1][1]
                assert f"`{archive_urls[0]}`\nЗаявок: *1* (+" not in fake_bot.panels[-1][1]

        # A saved grand total without frozen source rows does not justify a
        # numeric split, even if mutable live rows happen to total the same.
        legacy_url = "https://t.me/+incomplete-history"
        with db.session() as s:
            s.add(db.WorkerOfferLink(
                worker_id=worker.id, offer_id=offers[3].id, invite_link=legacy_url,
                invite_code="incomplete-history", link_name="Legacy", is_active=False,
            ))
            for i in range(4):
                s.add(db.Lead(
                    worker_id=worker.id, offer_id=offers[3].id, user_tg_id=60000 + i,
                    source_channel_id=offers[3].channel_id, invited_by_link=legacy_url,
                    invited_by_code="incomplete-history", worker_price_uah=100,
                ))
            s.commit()
        await app.cb_hist_offer(Callback(f"hist_offer:{offers[3].id}:page:0:detail:0"))
        incomplete_card = fake_bot.panels[-1][1]
        assert "├ Заявок: *4*" in incomplete_card
        assert f"`{legacy_url}`\nЗаявок: *—*" in incomplete_card
        assert "Нет полных данных по отдельным ссылкам" in incomplete_card

        # Subscriber history uses retained subscriber units, not applications.
        with db.session() as s:
            subscriber = db.Offer(
                title="Subscriber history", description="", channel_id=-30001,
                price_uah=100, billing_basis="subscriber", join_mode="direct",
                is_open=False, finalization_status="ready", start_at=now - timedelta(days=2), stop_at=now,
            )
            s.add(subscriber)
            s.flush()
            subscriber_links = []
            for i in range(3):
                link = db.WorkerOfferLink(
                    worker_id=worker.id, offer_id=subscriber.id,
                    invite_link=f"https://t.me/+subscriber-{i}", invite_code=f"subscriber-{i}",
                    link_name=f"Subscriber {i}", is_active=False, expected_join_mode="direct",
                )
                s.add(link)
                subscriber_links.append(link)
            final = db.SubscriberProjectFinal(
                offer_id=subscriber.id, status="ready", stop_at=now, quantity=3, gross_cents=300,
            )
            s.add(final)
            s.flush()
            for i, link in enumerate((subscriber_links[0], subscriber_links[0], subscriber_links[1])):
                s.add(db.SubscriberProjectFinalLine(
                    final_id=final.id, offer_id=subscriber.id, channel_id=subscriber.channel_id,
                    user_tg_id=70000 + i, worker_id=worker.id, worker_offer_link_id=link.id,
                    membership_episode_id=70000 + i, rate_cents=100, amount_cents=100,
                    source_confidence="confirmed", joined_at=now - timedelta(days=1), final_version=1,
                ))
            s.commit()
        subscriber_callback = f"hist_offer:{subscriber.id}:page:0:detail:0"
        await app.cb_hist_offer(Callback(subscriber_callback))
        subscriber_card = fake_bot.panels[-1][1]
        assert "Подписчиков на момент остановки: *3*" in subscriber_card
        for link, count in zip(subscriber_links, (2, 1, 0)):
            assert f"`{link.invite_link}`\nПодписчиков: *{count}*" in subscriber_card
        # Refresh must read the headline, not the first link's lower count.
        assert app._extract_offer_links_total_from_text(subscriber_card) == 3
        assert app._extract_offer_links_total_from_text(subscriber_card.replace("*", "")) == 3
        subscriber_refresh = Callback(
            subscriber_callback, markup=fake_bot.panels[-1][2],
            photo=True, text=subscriber_card.replace("*", ""),
        )
        await app.cb_hist_offer(subscriber_refresh)
        assert subscriber_refresh.answers[-1][0] == ("Данные обновлены",)
        assert fake_bot.panels[-1][1] == subscriber_card
        with db.session() as s:
            s.add(db.SubscriberCountCorrection(
                operation_key="history-subscriber-correction", offer_id=subscriber.id,
                worker_id=worker.id, worker_offer_link_id=subscriber_links[1].id,
                baseline_count=1, previous_count=1, accepted_count=0,
                previous_amount_cents=100, accepted_amount_cents=0,
                correction_revision=1, reason_code="review_clarification", admin_tg_id=999,
            ))
            s.commit()
        await app.cb_hist_offer(Callback(subscriber_callback, markup=fake_bot.panels[-1][2]))
        subscriber_card = fake_bot.panels[-1][1]
        assert "Подписчиков на момент остановки: *2*" in subscriber_card
        assert f"`{subscriber_links[1].invite_link}`\nПодписчиков: *0*" in subscriber_card

        count = len(fake_bot.panels)
        worker.is_blocked = True
        blocked = Callback("history")
        await app.cb_history(blocked)
        assert blocked.answers[-1][1]["show_alert"] is True
        assert len(fake_bot.panels) == count
        worker.is_blocked = False
        worker.is_approved = False
        pending = Callback("history")
        await app.cb_history(pending)
        assert pending.answers[-1][1]["show_alert"] is True
        assert len(fake_bot.panels) == count
        assert not fake_bot.invalid_payloads
    print(f"OK: {count} real history panels; empty/list/card/refresh/pagination/photos/FSM/access; no Telegram calls")


def main():
    with TemporaryDirectory(prefix="worker_history_") as scratch:
        os.environ.update(
            DATABASE_URL="sqlite:///" + (Path(scratch) / "history.db").as_posix(),
            APP_ENV="development", ADMIN_IDS="999", BOT_TOKEN="123456:TESTTOKEN",
            NOTIFIER_BOT_TOKEN="", LEAD_NOTIFIER_BOT_TOKEN="",
        )
        import db
        db.ensure_schema()
        import app
        try:
            asyncio.run(check(app, db))
        finally:
            db.engine.dispose()
            asyncio.run(db.async_engine.dispose())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
