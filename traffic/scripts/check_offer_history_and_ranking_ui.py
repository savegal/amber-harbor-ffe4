"""Regression checks for worker offer history and deterministic offer ranking."""

from __future__ import annotations

import asyncio
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import app
import db
from db import (
    Base,
    FinancialAdjustment,
    Lead,
    Offer,
    OfferWorkerFinal,
    Worker,
    WorkerOfferLink,
)
from keyboards import kb_offer_card
from utils import TELEGRAM_MESSAGE_MAX_UTF16_UNITS


WORKER_HIDDEN_TECHNICAL_TERMS = (
    "пересеч",
    "атрибуц",
    "разбивк",
    "последней ссылк",
    "финальн",
)


def _assert_worker_view_has_no_attribution_terms(text: str) -> None:
    normalized = (text or "").casefold()
    assert all(term not in normalized for term in WORKER_HIDDEN_TECHNICAL_TERMS)


class FakeCallback:
    def __init__(self, data: str, user_id: int) -> None:
        self.data = data
        self.from_user = SimpleNamespace(
            id=user_id,
            username=f"user{user_id}",
            full_name=f"User {user_id}",
        )
        self.message = SimpleNamespace(
            chat=SimpleNamespace(id=user_id, type="private"),
            message_id=1,
            photo=None,
            animation=None,
        )

    async def answer(self, *_args, **_kwargs) -> None:
        return None


def _utf16_units(value: str) -> int:
    return len(value.encode("utf-16-le")) // 2


def main() -> int:
    with TemporaryDirectory() as temp_dir:
        engine = create_engine(f"sqlite:///{Path(temp_dir) / 'offer_ui.sqlite3'}", future=True)
        Session = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
        Base.metadata.create_all(engine)
        now = datetime.now(timezone.utc).replace(microsecond=0)

        with Session.begin() as s:
            worker = Worker(
                tg_id=1001,
                username="worker",
                display_name="Worker",
                is_approved=True,
            )
            peer_low_id = Worker(
                tg_id=1002,
                username="peer_low",
                display_name="Alpha_*[one]",
                is_approved=True,
            )
            peer_high_id = Worker(
                tg_id=1003,
                username="peer_high",
                display_name="Beta_*[two]",
                is_approved=True,
            )
            history_offer = Offer(
                title="History_*[offer]",
                channel_id=-10001,
                price_uah=10_000,
                description="",
                is_open=False,
                start_at=now - timedelta(days=3),
                stop_at=now - timedelta(days=1),
                payment_enabled=True,
                payment_enabled_at=now - timedelta(hours=12),
            )
            ranking_offer = Offer(
                title="Rank_*[offer]",
                channel_id=-10002,
                price_uah=10_000,
                description="",
                is_open=True,
            )
            s.add_all([worker, peer_low_id, peer_high_id, history_offer, ranking_offer])
            s.flush()

            history_links: list[WorkerOfferLink] = []
            history_leads: list[Lead] = []
            for index in range(10):
                link_url = f"https://t.me/+history{index:02d}"
                history_links.append(
                    WorkerOfferLink(
                        worker_id=worker.id,
                        offer_id=history_offer.id,
                        invite_link=link_url,
                        invite_code=f"history{index:02d}",
                        link_name=f"Link {index + 1}",
                    )
                )
                history_leads.append(
                    Lead(
                        worker_id=worker.id,
                        offer_id=history_offer.id,
                        user_tg_id=20_000 + index,
                        source_channel_id=history_offer.channel_id,
                        invited_by_link=link_url,
                        invited_by_code=f"history{index:02d}",
                        worker_price_uah=10_000,
                    )
                )
            s.add_all(history_links + history_leads)
            s.add(
                OfferWorkerFinal(
                    worker_id=worker.id,
                    offer_id=history_offer.id,
                    raw_leads=10,
                    final_earned_cents=100_000,
                    snapshot_complete=False,
                )
            )
            for index in range(5):
                s.add(
                    FinancialAdjustment(
                        worker_id=worker.id,
                        offer_id=history_offer.id,
                        kind="accounting_correction",
                        note=f"CURRENT_{index}_" + ("long reason " * 30),
                        amount_uah=100,
                    )
                )
            s.add_all([
                FinancialAdjustment(
                    worker_id=worker.id,
                    offer_id=history_offer.id,
                    kind="accounting_correction",
                    note="PAID_SHOULD_NOT_APPEAR",
                    amount_uah=999,
                    taken=1,
                ),
                FinancialAdjustment(
                    worker_id=worker.id,
                    offer_id=history_offer.id,
                    kind="admin_deduction",
                    note="DEDUCTION_SHOULD_NOT_APPEAR",
                    amount_uah=-500,
                ),
                Lead(
                    worker_id=peer_high_id.id,
                    offer_id=ranking_offer.id,
                    user_tg_id=30_003,
                    source_channel_id=ranking_offer.channel_id,
                    invited_by_link="rank-high",
                    invited_by_code="rank-high",
                    worker_price_uah=10_000,
                ),
                Lead(
                    worker_id=peer_low_id.id,
                    offer_id=ranking_offer.id,
                    user_tg_id=30_002,
                    source_channel_id=ranking_offer.channel_id,
                    invited_by_link="rank-low",
                    invited_by_code="rank-low",
                    worker_price_uah=10_000,
                ),
            ])

        rendered: list[tuple[str, object]] = []
        original_session = app.session
        original_worker_getter = app.get_or_create_worker
        original_edit_panel = app.edit_panel
        original_is_admin = app.is_admin
        original_top_setting = app._project_top_is_enabled
        original_async_worker_getter = app.async_get_or_create_worker
        original_has_permission = app.has_permission
        original_async_session = db.async_session
        try:
            app.session = lambda: Session()
            app.get_or_create_worker = lambda tg_id, *_args, **_kwargs: (
                worker if int(tg_id) == int(worker.tg_id) else peer_low_id
            )
            app.is_admin = lambda _tg_id: True
            app._project_top_is_enabled = lambda: True

            async def capture_panel(_bot, _worker, text, markup, **_kwargs):
                rendered.append((text, markup))

            app.edit_panel = capture_panel
            app._offer_stats_panel_cache.clear()
            app._offer_stats_snapshot_cache.clear()

            asyncio.run(
                app.cb_hist_offer(
                    FakeCallback(
                        f"hist_offer:{history_offer.id}:page:7:detail:0",
                        int(worker.tg_id),
                    )
                )
            )
            history_text, history_markup = rendered[-1]
            assert _utf16_units(history_text) <= TELEGRAM_MESSAGE_MAX_UTF16_UNITS
            assert "├ Заявок: *10*" in history_text
            assert history_text.count("Заявок: *10*") == 1
            _assert_worker_view_has_no_attribution_terms(history_text)
            assert "Дополнительные начисления и списания" in history_text
            assert "операций: *5*" in history_text
            assert "PAID_SHOULD_NOT_APPEAR" not in history_text
            assert "DEDUCTION_SHOULD_NOT_APPEAR" not in history_text
            assert r"CURRENT\_0" in history_text and r"CURRENT\_3" in history_text
            assert r"CURRENT\_4" not in history_text
            assert "history00" in history_text and "history03" in history_text
            assert "history04" not in history_text
            callbacks = [
                button.callback_data
                for row in history_markup.inline_keyboard
                for button in row
            ]
            assert f"hist_offer:{history_offer.id}:page:7:detail:1" in callbacks
            assert "history:page:7" in callbacks
            assert all(len((value or "").encode("utf-8")) <= 64 for value in callbacks)

            asyncio.run(
                app.cb_hist_offer(
                    FakeCallback(
                        f"hist_offer:{history_offer.id}:page:7:detail:2",
                        int(worker.tg_id),
                    )
                )
            )
            last_history_text = rendered[-1][0]
            assert "history08" in last_history_text and "history09" in last_history_text
            assert "├ Заявок: *10*" in last_history_text
            assert last_history_text.count("Заявок: *10*") == 1
            assert "Итого по всем ссылкам" not in last_history_text
            assert "history08` —" not in last_history_text
            assert "history09` —" not in last_history_text
            _assert_worker_view_has_no_attribution_terms(last_history_text)
            assert _utf16_units(last_history_text) <= TELEGRAM_MESSAGE_MAX_UTF16_UNITS

            asyncio.run(
                app.adm_offer_stats(
                    FakeCallback(f"adm_offer_stats:{ranking_offer.id}:page:0", 999)
                )
            )
            ranking_text = rendered[-1][0]
            assert "Rank\\_\\*\\[offer\\]" in ranking_text
            assert "Alpha\\_\\*\\[one\\]" in ranking_text
            assert "Beta\\_\\*\\[two\\]" in ranking_text
            assert ranking_text.index("Alpha\\_\\*\\[one\\]") < ranking_text.index("Beta\\_\\*\\[two\\]")

            card_top_callback = f"project_top:offer:{ranking_offer.id}:page:0:card:m"
            card_buttons = [
                (button.text, button.callback_data)
                for row in kb_offer_card(ranking_offer.id, top_callback=card_top_callback).inline_keyboard
                for button in row
            ]
            assert ("✦ Топ", card_top_callback) in card_buttons
            assert all(len((callback or "").encode("utf-8")) <= 64 for _text, callback in card_buttons)

            asyncio.run(app.cb_project_top_offer(FakeCallback(card_top_callback, int(worker.tg_id))))
            top_markup = rendered[-1][1]
            top_buttons = [
                (button.text, button.callback_data)
                for row in top_markup.inline_keyboard
                for button in row
            ]
            assert ("↻ Обновить", card_top_callback) in top_buttons
            assert ("‹ К офферу", f"offer_open:{ranking_offer.id}:from:menu") in top_buttons
            assert all(len((callback or "").encode("utf-8")) <= 64 for _text, callback in top_buttons)

            listed_card_callback = f"project_top:offer:{ranking_offer.id}:page:2:card:o"
            asyncio.run(
                app.cb_project_top_offer(FakeCallback(listed_card_callback, int(worker.tg_id)))
            )
            listed_card_buttons = [
                (button.text, button.callback_data)
                for row in rendered[-1][1].inline_keyboard
                for button in row
            ]
            assert ("↻ Обновить", listed_card_callback) in listed_card_buttons
            assert ("‹ К офферу", f"offer_open:{ranking_offer.id}:page:2") in listed_card_buttons

            asyncio.run(
                app.cb_project_top_offer(
                    FakeCallback(f"project_top:offer:{ranking_offer.id}:page:2", int(worker.tg_id))
                )
            )
            list_buttons = [
                (button.text, button.callback_data)
                for row in rendered[-1][1].inline_keyboard
                for button in row
            ]
            assert ("‹ К проектам", "project_top:offers:2") in list_buttons

            # One open offer with an image is reached directly from the menu.
            # Its card must include Top and preserve the menu return route.
            ranking_offer.image_file_id = "offer-image-id"
            ranking_offer.image_visible = True

            class _OfferAsyncSession:
                async def __aenter__(self):
                    return self

                async def __aexit__(self, *_args):
                    return None

                async def get(self, _model, offer_id):
                    return ranking_offer if offer_id == ranking_offer.id else None

            db.async_session = _OfferAsyncSession

            async def get_worker(*_args, **_kwargs):
                return worker

            app.async_get_or_create_worker = get_worker
            app.has_permission = lambda *_args: False
            card_rendered: list[tuple[str, object, dict]] = []

            async def capture_card(_bot, _worker, text, markup, **kwargs):
                card_rendered.append((text, markup, kwargs))

            app.edit_panel = capture_card
            asyncio.run(
                app.cb_offer_open(
                    FakeCallback(f"offer_open:{ranking_offer.id}:from:menu", int(worker.tg_id))
                )
            )
            _card_text, card_markup, card_options = card_rendered[-1]
            assert card_options["photo"] == "offer-image-id"
            card_buttons = [
                (button.text, button.callback_data)
                for row in card_markup.inline_keyboard
                for button in row
            ]
            assert ("✦ Топ", card_top_callback) in card_buttons
            assert ("‹ Назад", "hub:traffic") in card_buttons

            app._project_top_is_enabled = lambda: False
            asyncio.run(
                app.cb_offer_open(
                    FakeCallback(f"offer_open:{ranking_offer.id}:from:menu", int(worker.tg_id))
                )
            )
            hidden_top_buttons = [
                button.callback_data
                for row in card_rendered[-1][1].inline_keyboard
                for button in row
            ]
            assert card_top_callback not in hidden_top_buttons
        finally:
            app.session = original_session
            app.get_or_create_worker = original_worker_getter
            app.edit_panel = original_edit_panel
            app.is_admin = original_is_admin
            app._project_top_is_enabled = original_top_setting
            app.async_get_or_create_worker = original_async_worker_getter
            app.has_permission = original_has_permission
            db.async_session = original_async_session
            engine.dispose()

    print("OK: offer history and deterministic ranking UI checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
