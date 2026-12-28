"""Exercise the links dashboard, Kyiv calendar and callback return paths."""

import asyncio
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from sqlalchemy import create_engine, event
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import NullPool

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import app
import db
from db import Base, Lead, Offer, OfferWorkerFinal, OfferWorkerFinalLead, Worker, WorkerOfferLink
from worker_link_stats import offer_day_totals


def callbacks(markup):
    return {button.text: button.callback_data for row in markup.inline_keyboard for button in row}


def check_query_budget(engine, Session, worker, offer_id):
    measurements = {}
    previous = 0
    for count in (0, 5, 20, 50):
        with Session.begin() as s:
            for index in range(previous, count):
                offer = Offer(title=f"Архив {index}", channel_id=-10088000-index,
                              is_open=False, price_uah=300, description="")
                s.add(offer)
                s.flush()
                s.add(OfferWorkerFinal(offer_id=offer.id, worker_id=worker.id, raw_leads=1,
                                       final_earned_cents=300, snapshot_complete=False))
        previous = count
        statements = []

        def count_statement(_connection, _cursor, statement, *_args):
            if statement.lstrip().upper().startswith(("SELECT", "WITH")):
                statements.append(statement)

        event.listen(engine, "before_cursor_execute", count_statement)
        try:
            assert app._worker_links_landing(worker.id, None, 0)[0] == offer_id
            entry_queries = len(statements)
            # One policy snapshot and one scoped lookup, regardless of archive size.
            assert entry_queries == 2 and "settings" in statements[0].lower(), statements
            payload = app._render_offer_links(None, worker, offer_id,
                                              offer_page=app._LINKS_FROM_MAIN, force_refresh=True)
            assert "Ссылки и заявки" in payload["text"]
            measurements[count] = len(statements)
        finally:
            event.remove(engine, "before_cursor_execute", count_statement)
    assert len(set(measurements.values())) == 1, measurements
    print("SQL queries for 0, 5, 20, 50 archived offers:", measurements)


def main():
    with TemporaryDirectory(prefix="worker_links_") as temp:
        engine = create_engine(f"sqlite:///{Path(temp) / 'links.db'}", poolclass=NullPool)
        Session = sessionmaker(bind=engine, expire_on_commit=False)
        Base.metadata.create_all(engine)
        now = datetime.now(timezone.utc)
        tz = app.get_ukraine_tz()
        day_start = now.astimezone(tz).replace(hour=0, minute=0, second=0, microsecond=0).astimezone(timezone.utc)
        url = "https://t.me/+active"
        revoked = "https://t.me/+revoked"
        closed_url = "https://t.me/+archived"
        with Session.begin() as s:
            worker = Worker(tg_id=87101, display_name="Пользователь", is_approved=True)
            stranger = Worker(tg_id=87102, display_name="Другой пользователь", is_approved=True)
            s.add_all([worker, stranger])
            offers = [
                Offer(title=title, channel_id=-10087110-index, is_open=index<3,
                      price_uah=300, billing_basis="join_request", description="")
                for index,title in enumerate(("Первый", "Второй", "Без моих ссылок", "Закрытый", "Старый итог"))
            ]
            s.add_all(offers)
            s.flush()
            first, second, unrelated, closed, legacy = [offer.id for offer in offers]
            s.add_all([
                WorkerOfferLink(worker_id=worker.id, offer_id=first, invite_link=revoked, link_name="B", is_active=False),
                WorkerOfferLink(worker_id=worker.id, offer_id=first, invite_link="https://t.me/+revoked2", link_name="D", is_active=False),
                WorkerOfferLink(worker_id=worker.id, offer_id=first, invite_link="https://t.me/+revoked3", link_name="E", is_active=False),
                WorkerOfferLink(worker_id=worker.id, offer_id=first, invite_link=url, link_name="A"),
                WorkerOfferLink(worker_id=worker.id, offer_id=closed, invite_link=closed_url, link_name="C", is_active=False),
                WorkerOfferLink(worker_id=stranger.id, offer_id=unrelated,
                                invite_link="https://t.me/+foreign", link_name="Foreign"),
            ])
            for person, offer_id, source, dt, rate in (
                (1, first, url, day_start, 300),
                (2, first, url, day_start-timedelta(seconds=1), 350),
                (3, first, revoked, day_start, 250),
                (4, closed, closed_url, day_start, 900),
            ):
                s.add(Lead(offer_id=offer_id, worker_id=worker.id, user_tg_id=person,
                           invited_by_link=source, created_at=dt, worker_price_uah=rate))
            s.add_all([
                OfferWorkerFinal(offer_id=closed, worker_id=worker.id, raw_leads=1,
                                 final_earned_cents=300, snapshot_complete=True),
                OfferWorkerFinal(offer_id=legacy, worker_id=worker.id, raw_leads=1,
                                 final_earned_cents=100, snapshot_complete=False),
                OfferWorkerFinalLead(offer_id=closed, worker_id=worker.id, source_lead_id=9, user_tg_id=4,
                                     invited_by_link=closed_url, worker_price_uah=300, created_at=day_start),
            ])

        with patch.object(app, "session", Session), patch.object(db, "session", Session):
            with Session() as s:
                today = offer_day_totals(s, worker.id, [first, closed, legacy], now, tz)
                assert today[first] == {"count": 2, "earned_cents": 550, "links": {url: 1, revoked: 1}}, today
                assert today[closed] == {"count": 1, "earned_cents": 300, "links": {closed_url: 1}}, today
                assert legacy not in today
            assert app._worker_links_landing(worker.id, None, 0)[0] == first
            _, empty_panel, _ = app._worker_links_landing(999999, None, 0)
            assert "Доступные офферы" in empty_panel and "Без моих ссылок" in empty_panel
            empty = app._worker_links_landing(stranger.id, "available", 0)
            assert len([b for b in callbacks(empty[2]).values() if b.startswith("offer_links:")]) == 2
            direct = app._render_offer_links(None, worker, first, offer_page=-2)
            assert "Сегодня *1* · Всего *2*" in direct["text"], direct["text"]
            assert f"*Ссылка 1*\n{chr(96)}{url}{chr(96)}" in direct["text"]
            assert revoked not in direct["text"] and "Далее" not in callbacks(direct["kb"])
            assert "Активные ссылки · *1*" in direct["text"]
            assert "<th align=\"right\">Сегодня</th>" in direct["text"].rich_html
            assert list(callbacks(direct["kb"]).values()).count("hub:main") == 1
            assert callbacks(direct["kb"])["⌂ Главная"] == "hub:main"
            assert callbacks(direct["kb"])["≡ Закрытые офферы"] == "hub:links:archive:0"
            assert callbacks(direct["kb"])["▣ Другие офферы"] == "hub:links:available:0"
            archive = app._render_offer_links(None, worker, first, offer_page=-2, archive_from=0)
            assert "Сегодня *1* · Всего *1*" in archive["text"] and revoked in archive["text"]
            assert "Архивная ссылка 1" in archive["text"] and "Архивная ссылка 3" in archive["text"]
            assert url not in archive["text"] and "скопировать" not in archive["text"]
            assert callbacks(archive["kb"])["‹ К действующим"] == app._offer_links_callback(first, offer_page=-2)
            detail_links = app._offer_links_callback(first, offer_page=-2)
            detail = app.kb_offer_card(first, back_callback=detail_links, links_callback=detail_links)
            assert list(callbacks(detail).values()).count(detail_links) == 1
            assert app._worker_link_screen_available(worker, closed, -2)
            assert not app._worker_link_screen_available(stranger, closed, -2)
            archived = app._render_offer_links(None, worker, closed, offer_page=-4)
            assert "скопировать" not in archived["text"] and closed_url not in archived["text"]
            assert not any(route.startswith("offer_newlink:") for route in callbacks(archived["kb"]).values())
            closed_archive = app._render_offer_links(None, worker, closed, offer_page=-4, archive_from=0)
            assert closed_url in closed_archive["text"] and "Сегодня *1* · Всего *1*" in closed_archive["text"]
            empty_archive = app._render_offer_links(None, worker, legacy, offer_page=-4)
            assert "Точная разбивка за сегодня недоступна." in empty_archive["text"]
            assert "↻ Обновить" in callbacks(empty_archive["kb"])

            with Session.begin() as s:
                s.add(Lead(offer_id=second, worker_id=worker.id, user_tg_id=5,
                           invited_by_link="https://t.me/+old", created_at=day_start, worker_price_uah=300))
            _, panel, markup = app._worker_links_landing(worker.id, None, 0)
            assert "Первый" in panel and "Второй" in panel and "Без моих ссылок" not in panel
            assert "3 заявки" in panel and app._hub_money(850) in panel
            refresh, = markup.inline_keyboard[0]
            assert refresh.text == "↻ Обновить" and refresh.style == "primary"
            assert refresh.callback_data == "hub:links:work:0:refresh"
            primary = callbacks(markup)["→ Первый"]
            assert primary == f"offer_links:{first}:page:0:op:-3"
            with Session.begin() as s:
                for offer_id in (first, second, unrelated):
                    s.get(Offer, offer_id).is_open = False
            _, history, history_markup = app._worker_links_landing(worker.id, None, 0)
            assert "Закрытые офферы" in history and "Закрытый" in history
            assert callbacks(history_markup)["→ Закрытый"].endswith(":op:-4")
            with Session.begin() as s:
                s.get(Offer, first).is_open = True
                s.get(Offer, unrelated).is_open = True
                s.get(Offer, second).is_open = True
            check_query_budget(engine, Session, stranger, unrelated)
            with Session.begin() as s:
                for index in range(app.OFFER_TOTAL_LINKS_LIMIT):
                    s.add(WorkerOfferLink(worker_id=stranger.id, offer_id=second,
                                          invite_link=f"https://t.me/+limit-{index}", link_name=f"Лимит {index}"))
            limited = app._render_offer_links(None, worker, second, offer_page=-3, force_refresh=True)
            assert "Достигнут общий лимит ссылок оффера" in limited["text"]
            assert not any(route.startswith("offer_newlink:") for route in callbacks(limited["kb"]).values())

            async def navigation():
                user = SimpleNamespace(id=worker.tg_id, username="sample", full_name=worker.display_name)
                message = SimpleNamespace(message_id=20, chat=SimpleNamespace(id=worker.tg_id, type="private"),
                                          reply_markup=None, text="", caption=None)
                callback = SimpleNamespace(from_user=user, message=message, answer=AsyncMock(), data=primary)
                with patch.object(app, "get_or_create_worker", return_value=worker), \
                     patch.object(app, "edit_panel", AsyncMock()) as render, \
                     patch.object(app, "_reconcile_visible_offer_links", AsyncMock()) as network:
                    await app.offer_links_open(callback)
                    displayed = render.await_args.args[3]
                    assert callbacks(displayed)["‹ Назад"] == "hub:links:work:0"
                    callback.data = callbacks(displayed)["↻ Обновить"]
                    await app.offer_links_refresh(callback)
                    refreshed = render.await_args.args[3]
                    assert callbacks(refreshed)["‹ Назад"] == "hub:links:work:0"
                    assert callbacks(refreshed)[app.BTN_MY_STATS].endswith(f":l:{first}:0:-3")
                    callback.data = callbacks(refreshed)["≡ Архив ссылок"]
                    await app.offer_links_open(callback)
                    archive_buttons = callbacks(render.await_args.args[3])
                    assert archive_buttons["‹ К действующим"] == primary
                    callback.data = archive_buttons["↻ Обновить"]
                    await app.offer_links_refresh(callback)
                    assert callbacks(render.await_args.args[3])["‹ К действующим"] == primary
                    network.assert_not_awaited()
                    legacy_card = app._render_offer_links(None, worker, first, offer_page=-1)
                    assert callbacks(legacy_card["kb"])["↻ Обновить"].endswith(":op:-1")
                    assert callbacks(legacy_card["kb"])["‹ К офферу"] == f"offer_open:{first}:from:menu"
                    assert f"*Ссылка 1*\n{chr(96)}{url}{chr(96)}" in legacy_card["text"]
                    callback.data = callbacks(refreshed)[app.BTN_MY_STATS]
                    view = {
                        "rich_html": "<h2>Общая статистика</h2>", "fallback_html": "Общая статистика",
                        "reply_markup": app._worker_my_stats_keyboard("overview"), "list_page": 0, "total_leads": 4,
                    }
                    with patch.object(app, "_build_worker_my_stats_view_sync", return_value=view), \
                         patch.object(app, "_edit_worker_statistics_panel", AsyncMock(return_value=20)) as render_stats:
                        await app.cb_my_stats_navigation(callback)
                        stats_buttons = callbacks(render_stats.await_args.args[-1])
                        assert stats_buttons["‹ Назад"] == primary
                        assert stats_buttons["▦ Дни"].endswith(f":l:{first}:0:-3")
            asyncio.run(navigation())
        engine.dispose()
    print("OK: links dashboard, Kyiv day counts, revoked and archived results, stable refresh routes")


if __name__ == "__main__":
    main()
